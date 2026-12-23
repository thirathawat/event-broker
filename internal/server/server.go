// Package server answers clients that speak the Kafka protocol.
package server

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/thirathawat/event-broker/internal/group"
	"github.com/thirathawat/event-broker/internal/protocol"
	"github.com/thirathawat/event-broker/internal/storage"
)

// Server is a cluster of one broker.
type Server struct {
	store  *storage.Store
	groups *group.Coordinator
	self   protocol.Broker
	logger *slog.Logger
}

// New returns a server for the topics in store and the consumer groups in groups.
// Clients connect to the address in self after their first request. The server logs
// problems to logger.
func New(store *storage.Store, groups *group.Coordinator, self protocol.Broker, logger *slog.Logger) *Server {
	return &Server{store: store, groups: groups, self: self, logger: logger}
}

const (
	// acceptRetryDelay gives the system time to free resources, such as file
	// descriptors, after a failed accept.
	acceptRetryDelay = 50 * time.Millisecond
	// idleTimeout is how long a client can take to send a request or to read a
	// response. It's the default of connections.max.idle.ms in Kafka.
	idleTimeout = 10 * time.Minute
	// stopTimeout is how long clients can take to read their last response.
	stopTimeout = 5 * time.Second
)

// Serve answers the clients that connect to listener until ctx is canceled, or until
// the listener closes, which is an error. Before it returns, it closes the listener,
// lets running requests finish, except for those that wait for other clients, and
// disconnects the clients.
func (s *Server) Serve(ctx context.Context, listener net.Listener) error {
	defer context.AfterFunc(ctx, func() { listener.Close() })()
	defer listener.Close()
	limit, err := maxClients()
	if err != nil {
		return err
	}
	var connected atomic.Int64
	var clients sync.WaitGroup
	defer clients.Wait()
	clientsCtx, disconnect := context.WithCancel(ctx)
	defer disconnect()
	for {
		conn, err := listener.Accept()
		if ctx.Err() != nil {
			if err == nil {
				conn.Close()
			}
			return nil
		}
		if errors.Is(err, net.ErrClosed) {
			return err
		}
		if err != nil {
			s.logger.Error("accept connection", "error", err)
			time.Sleep(acceptRetryDelay)
			continue
		}
		if connected.Load() == limit {
			s.logger.Warn("refuse client, because too many are connected", "client", conn.RemoteAddr())
			conn.Close()
			continue
		}
		connected.Add(1)
		clients.Go(func() {
			defer connected.Add(-1)
			if err := s.serveConn(clientsCtx, conn); err != nil {
				s.logger.Info("lose connection", "client", conn.RemoteAddr(), "error", err)
			}
		})
	}
}

// maxClients returns how many clients can connect at the same time. They get half of
// the file descriptors, because the store needs some for its files, and stops if it
// can't get them.
func maxClients() (int64, error) {
	var files syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &files); err != nil {
		return 0, err
	}
	return int64(min(files.Cur, math.MaxInt32)) / 2, nil
}

// serveConn answers the requests of a client in order, until the client disconnects,
// breaks the protocol, or ctx is canceled.
func (s *Server) serveConn(ctx context.Context, conn net.Conn) error {
	defer conn.Close()
	defer context.AfterFunc(ctx, func() {
		conn.SetReadDeadline(time.Now()) //nolint:errcheck // It fails only if the connection is closed.
		time.AfterFunc(stopTimeout, func() { conn.Close() })
	})()
	r := bufio.NewReader(conn)
	for {
		if err := conn.SetDeadline(time.Now().Add(idleTimeout)); err != nil {
			return err
		}
		// After the check, only the function above changes the read deadline.
		if ctx.Err() != nil {
			return nil
		}
		frame, err := protocol.ReadFrame(r)
		if errors.Is(err, io.EOF) || ctx.Err() != nil {
			return nil
		}
		if err != nil {
			return err
		}
		response, err := s.answerFrame(ctx, frame)
		if errors.Is(err, context.Canceled) {
			return nil
		}
		if err != nil {
			return err
		}
		if response == nil {
			continue
		}
		// The request can have waited longer than the deadline.
		if err := conn.SetWriteDeadline(time.Now().Add(idleTimeout)); err != nil {
			return err
		}
		if _, err := conn.Write(response); err != nil {
			return err
		}
	}
}

// answerFrame returns the frame of the response, or nil if the client wants none.
func (s *Server) answerFrame(ctx context.Context, frame []byte) ([]byte, error) {
	header, request, err := protocol.ParseRequest(frame)
	if errors.Is(err, protocol.ErrUnsupportedVersion) && header.Key == protocol.APIVersionsKey {
		// Every client can read version 0, and learns from it which versions to use.
		header.Version = 0
		response := &protocol.APIVersionsResponse{Error: protocol.UnsupportedVersion, APIs: protocol.AdvertisedAPIs()}
		return protocol.EncodeResponse(header, response), nil
	}
	if err != nil {
		return nil, err
	}
	response, err := s.answer(ctx, request)
	if err != nil || response == nil {
		return nil, err
	}
	return protocol.EncodeResponse(header, response), nil
}

// answer returns the response to a request, or nil if the client wants none. After an
// error, the server has to disconnect the client.
func (s *Server) answer(ctx context.Context, request protocol.Message) (protocol.Message, error) {
	switch r := request.(type) {
	case *protocol.APIVersionsRequest:
		return &protocol.APIVersionsResponse{APIs: protocol.AdvertisedAPIs()}, nil
	case *protocol.MetadataRequest:
		return s.metadata(r), nil
	case *protocol.CreateTopicsRequest:
		return s.createTopics(r), nil
	case *protocol.DeleteTopicsRequest:
		return s.deleteTopics(r), nil
	case *protocol.InitProducerIDRequest:
		return s.initProducerID(r), nil
	case *protocol.ProduceRequest:
		return s.produce(r)
	case *protocol.FetchRequest:
		return s.fetch(ctx, r)
	case *protocol.ListOffsetsRequest:
		return s.listOffsets(r), nil
	case *protocol.FindCoordinatorRequest:
		return s.findCoordinator(r), nil
	case *protocol.JoinGroupRequest:
		return s.joinGroup(ctx, r)
	case *protocol.SyncGroupRequest:
		return s.syncGroup(ctx, r)
	case *protocol.HeartbeatRequest:
		return s.heartbeat(r), nil
	case *protocol.LeaveGroupRequest:
		return s.leaveGroup(r), nil
	case *protocol.OffsetCommitRequest:
		return s.commitOffsets(r), nil
	case *protocol.OffsetFetchRequest:
		return s.fetchOffsets(r), nil
	}
	return nil, fmt.Errorf("no answer for %T", request)
}
