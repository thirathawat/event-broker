package server

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/thirathawat/event-broker/internal/group"
	"github.com/thirathawat/event-broker/internal/protocol"
	"github.com/thirathawat/event-broker/internal/recordtest"
	"github.com/thirathawat/event-broker/internal/storage"
)

const testTimeout = 10 * time.Second

var advertised = protocol.Broker{ID: 1, Host: "broker.example", Port: 9092}

type testServer struct {
	address string
	store   *storage.Store
	groups  *group.Coordinator
	stop    func()
}

func startServer(t *testing.T) *testServer {
	t.Helper()
	logger := slog.New(slog.DiscardHandler)
	dir := t.TempDir()
	store, err := storage.Open(filepath.Join(dir, "data"), storage.Options{}, logger)
	if err != nil {
		t.Fatal(err)
	}
	groups, err := group.Open(filepath.Join(dir, "groups"), logger)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan error, 1)
	go func() { stopped <- New(store, groups, advertised, logger).Serve(ctx, listener) }()
	stop := func() {
		cancel()
		select {
		case err := <-stopped:
			if err != nil {
				t.Errorf("Serve: %v", err)
			}
			stopped <- nil
		case <-time.After(testTimeout):
			t.Error("Serve didn't stop")
		}
	}
	t.Cleanup(func() {
		stop()
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	return &testServer{address: listener.Addr().String(), store: store, groups: groups, stop: stop}
}

type client struct {
	net.Conn
	lastID int32
}

func (s *testServer) connect(t *testing.T) *client {
	t.Helper()
	conn, err := net.Dial("tcp", s.address)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	if err := conn.SetDeadline(time.Now().Add(testTimeout)); err != nil {
		t.Fatal(err)
	}
	return &client{Conn: conn}
}

func (c *client) send(t *testing.T, key protocol.APIKey, version int16, request protocol.Message) protocol.Header {
	t.Helper()
	c.lastID++
	header := protocol.Header{Key: key, Version: version, CorrelationID: c.lastID}
	if _, err := c.Write(protocol.EncodeRequest(header, request)); err != nil {
		t.Fatal(err)
	}
	return header
}

func (c *client) receive(t *testing.T, header protocol.Header, response protocol.Message) {
	t.Helper()
	frame, err := protocol.ReadFrame(c)
	if err != nil {
		t.Fatal(err)
	}
	if err := protocol.DecodeResponse(frame, header, response); err != nil {
		t.Fatal(err)
	}
}

func (c *client) call(t *testing.T, key protocol.APIKey, version int16, request, response protocol.Message) {
	t.Helper()
	c.receive(t, c.send(t, key, version, request), response)
}

func (c *client) checkClosed(t *testing.T) {
	t.Helper()
	// The system resets the connection if the server didn't read all requests.
	if n, err := c.Read(make([]byte, 1)); n != 0 || !errors.Is(err, io.EOF) && !errors.Is(err, syscall.ECONNRESET) {
		t.Errorf("Read = %d, %v, want the end of the connection", n, err)
	}
}

func (s *testServer) createTopic(t *testing.T, name string, partitions int) *storage.Topic {
	t.Helper()
	topic, err := s.store.CreateTopic(name, partitions)
	if err != nil {
		t.Fatal(err)
	}
	return topic
}

func batchOf(values ...string) []byte {
	return recordtest.Batch{Timestamp: 100, Values: values}.Encode()
}

func check(t *testing.T, name string, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s = %+v, want %+v", name, got, want)
	}
}

func TestAPIVersions(t *testing.T) {
	c := startServer(t).connect(t)
	for _, version := range []int16{0, 3} {
		var got protocol.APIVersionsResponse
		c.call(t, protocol.APIVersionsKey, version, &protocol.APIVersionsRequest{}, &got)
		check(t, "response", got, protocol.APIVersionsResponse{APIs: protocol.AdvertisedAPIs()})
	}
	// Clients that are newer than the broker learn its versions from version 0.
	header := c.send(t, protocol.APIVersionsKey, 5, &protocol.APIVersionsRequest{})
	header.Version = 0
	var got protocol.APIVersionsResponse
	c.receive(t, header, &got)
	want := protocol.APIVersionsResponse{Error: protocol.UnsupportedVersion, APIs: protocol.AdvertisedAPIs()}
	check(t, "response to an unsupported version", got, want)
}

func TestBrokenRequestsCloseTheConnection(t *testing.T) {
	s := startServer(t)
	unsupported := s.connect(t)
	unsupported.send(t, protocol.ProduceKey, 99, &protocol.ProduceRequest{})
	unsupported.checkClosed(t)

	broken := s.connect(t)
	if _, err := broken.Write([]byte{0, 0, 0, 1, 9}); err != nil {
		t.Fatal(err)
	}
	broken.checkClosed(t)

	tooLarge := s.connect(t)
	if _, err := tooLarge.Write(binary.BigEndian.AppendUint32(nil, 1<<31)); err != nil {
		t.Fatal(err)
	}
	tooLarge.checkClosed(t)

	s.connect(t).call(t, protocol.MetadataKey, 8, &protocol.MetadataRequest{}, &protocol.MetadataResponse{})
}

func TestServeStopsWithWaitingClients(t *testing.T) {
	s := startServer(t)
	s.createTopic(t, "orders", 1)
	idle, waiting, joining := s.connect(t), s.connect(t), s.connect(t)
	waiting.send(t, protocol.FetchKey, 11, fetchRequest(time.Hour, 1, 0))
	idle.call(t, protocol.MetadataKey, 8, &protocol.MetadataRequest{}, &protocol.MetadataResponse{})
	var joined protocol.JoinGroupResponse
	idle.call(t, protocol.JoinGroupKey, 4, joinRequest(""), &joined)
	joining.send(t, protocol.JoinGroupKey, 4, joinRequest("")) // Waits for the first member.
	heartbeat := protocol.HeartbeatResponse{}
	for heartbeat.Error != protocol.RebalanceInProgress {
		request := &protocol.HeartbeatRequest{GroupID: "g", Generation: joined.Generation, MemberID: joined.MemberID}
		idle.call(t, protocol.HeartbeatKey, 2, request, &heartbeat)
	}
	s.stop()
	idle.checkClosed(t)
	waiting.checkClosed(t)
	joining.checkClosed(t)
}

func TestServeFailsWithoutItsListener(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	listener.Close()
	if err := New(nil, nil, advertised, slog.New(slog.DiscardHandler)).Serve(t.Context(), listener); err == nil {
		t.Error("Serve succeeded, want an error")
	}
}

func TestMetadata(t *testing.T) {
	s := startServer(t)
	c := s.connect(t)
	s.createTopic(t, "b", 2)
	s.createTopic(t, "a", 1)
	a := protocol.TopicMetadata{Name: "a", Partitions: []int32{0}}
	b := protocol.TopicMetadata{Name: "b", Partitions: []int32{0, 1}}
	created := protocol.TopicMetadata{Name: "new", Partitions: []int32{0}}
	tests := []struct {
		name    string
		request protocol.MetadataRequest
		want    []protocol.TopicMetadata
	}{
		{"all", protocol.MetadataRequest{AllowTopicCreation: true}, []protocol.TopicMetadata{a, b}},
		{"none", protocol.MetadataRequest{Topics: []string{}}, []protocol.TopicMetadata{}},
		{"some", protocol.MetadataRequest{Topics: []string{"b", "new", "a/b"}}, []protocol.TopicMetadata{
			b,
			{Error: protocol.UnknownTopicOrPartition, Name: "new", Partitions: []int32{}},
			{Error: protocol.InvalidTopic, Name: "a/b", Partitions: []int32{}},
		}},
		{"create", protocol.MetadataRequest{Topics: []string{"new", "a/b"}, AllowTopicCreation: true}, []protocol.TopicMetadata{
			created,
			{Error: protocol.InvalidTopic, Name: "a/b", Partitions: []int32{}},
		}},
		{"repeated", protocol.MetadataRequest{Topics: []string{"a", "b", "a"}}, []protocol.TopicMetadata{a, b}},
		{"created", protocol.MetadataRequest{}, []protocol.TopicMetadata{a, b, created}},
	}
	for _, test := range tests {
		var got protocol.MetadataResponse
		c.call(t, protocol.MetadataKey, 8, &test.request, &got)
		check(t, test.name, got, protocol.MetadataResponse{Broker: advertised, ClusterID: clusterID, Topics: test.want})
	}
}

func TestCreateTopics(t *testing.T) {
	s := startServer(t)
	c := s.connect(t)
	s.createTopic(t, "old", 1)
	request := &protocol.CreateTopicsRequest{Topics: []protocol.NewTopic{
		{Name: "defaults", Partitions: -1, ReplicationFactor: -1},
		{Name: "three", Partitions: 3, ReplicationFactor: 1},
		{Name: "old", Partitions: 1, ReplicationFactor: 1},
		{Name: "a/b", Partitions: 1, ReplicationFactor: 1},
		{Name: "empty", Partitions: 0, ReplicationFactor: 1},
		{Name: "replicated", Partitions: 1, ReplicationFactor: 3},
		{Name: "assigned", Partitions: -1, ReplicationFactor: -1, Assignments: []protocol.ReplicaAssignment{{Brokers: []int32{1}}}},
		{Name: "compacted", Partitions: 1, ReplicationFactor: 1, Configs: []protocol.TopicConfig{{Name: "cleanup.policy", Value: new("compact")}}},
		{Name: "twice", Partitions: 1, ReplicationFactor: 1},
		{Name: "twice", Partitions: 2, ReplicationFactor: 1},
	}}
	want := []protocol.ErrorCode{
		protocol.NoError, protocol.NoError, protocol.TopicAlreadyExists, protocol.InvalidTopic, protocol.InvalidPartitions,
		protocol.InvalidReplication, protocol.InvalidAssignment, protocol.InvalidConfig, protocol.InvalidRequest, protocol.InvalidRequest,
	}
	for _, validateOnly := range []bool{true, false} {
		request.ValidateOnly = validateOnly
		var response protocol.CreateTopicsResponse
		c.call(t, protocol.CreateTopicsKey, 4, request, &response)
		var got []protocol.ErrorCode
		for i, topic := range response.Topics {
			got = append(got, topic.Error)
			if hasMessage := topic.ErrorMessage != nil; topic.Name != request.Topics[i].Name || hasMessage != (topic.Error != protocol.NoError) {
				t.Errorf("result %d = %+v, want one for %s, with a message only for an error", i, topic, request.Topics[i].Name)
			}
		}
		check(t, "errors", got, want)
		if _, ok := s.store.Topic("three"); ok == validateOnly {
			t.Errorf("topic exists: %t after a request with ValidateOnly %t", ok, validateOnly)
		}
	}
	if topic, _ := s.store.Topic("three"); len(topic.Partitions) != 3 {
		t.Errorf("topic has %d partitions, want 3", len(topic.Partitions))
	}
}

func TestDeleteTopics(t *testing.T) {
	s := startServer(t)
	s.createTopic(t, "orders", 1)
	var got protocol.DeleteTopicsResponse
	s.connect(t).call(t, protocol.DeleteTopicsKey, 3, &protocol.DeleteTopicsRequest{Names: []string{"orders", "other"}}, &got)
	check(t, "results", got.Topics, []protocol.DeletedTopic{{Name: "orders"}, {Name: "other", Error: protocol.UnknownTopicOrPartition}})
	if len(s.store.Topics()) != 0 {
		t.Error("topic still exists")
	}
}

func TestInitProducerID(t *testing.T) {
	c := startServer(t).connect(t)
	var first, second, transactional protocol.InitProducerIDResponse
	c.call(t, protocol.InitProducerIDKey, 1, &protocol.InitProducerIDRequest{}, &first)
	c.call(t, protocol.InitProducerIDKey, 1, &protocol.InitProducerIDRequest{}, &second)
	if first.Error != protocol.NoError || first.ProducerID < 0 || first.ProducerID == second.ProducerID {
		t.Errorf("responses = %+v and %+v, want different IDs", first, second)
	}
	c.call(t, protocol.InitProducerIDKey, 1, &protocol.InitProducerIDRequest{TransactionalID: new("tx")}, &transactional)
	check(t, "response with a transaction", transactional, protocol.InitProducerIDResponse{Error: protocol.InvalidRequest, ProducerID: -1})
}

func TestFindCoordinator(t *testing.T) {
	c := startServer(t).connect(t)
	var got protocol.FindCoordinatorResponse
	c.call(t, protocol.FindCoordinatorKey, 2, &protocol.FindCoordinatorRequest{Key: "g"}, &got)
	check(t, "coordinator of a group", got, protocol.FindCoordinatorResponse{Broker: advertised})
	c.call(t, protocol.FindCoordinatorKey, 2, &protocol.FindCoordinatorRequest{Key: "tx", KeyType: protocol.TransactionCoordinator}, &got)
	if got.Error != protocol.InvalidRequest || got.ErrorMessage == nil {
		t.Errorf("coordinator of a transaction = %+v, want InvalidRequest with a message", got)
	}
}

func TestClientsCreateATopicTogether(t *testing.T) {
	s := startServer(t)
	server := New(s.store, s.groups, advertised, slog.New(slog.DiscardHandler))
	for i := range 10 {
		request := &protocol.MetadataRequest{Topics: []string{fmt.Sprint("topic", i)}, AllowTopicCreation: true}
		var clients sync.WaitGroup
		for range 8 {
			clients.Go(func() {
				if got := server.metadata(request).Topics[0]; got.Error != protocol.NoError {
					t.Errorf("metadata = %+v, want the topic", got)
				}
			})
		}
		clients.Wait()
	}
}

func TestDescribeHidesDetails(t *testing.T) {
	server := New(nil, nil, advertised, slog.New(slog.DiscardHandler))
	code, message := server.describe(errors.New("open /secret: too many open files"))
	if code != protocol.StorageError || strings.Contains(*message, "secret") {
		t.Errorf("describe = %d, %q, want StorageError without details", code, *message)
	}
}

// serveInBubble serves one end of a connection with the time of a synctest bubble, and
// returns the other end.
func serveInBubble(t *testing.T, s *testServer) (c *client, cancel func(), served <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	server, conn := net.Pipe()
	done := make(chan error, 1)
	go func() {
		done <- New(s.store, s.groups, advertised, slog.New(slog.DiscardHandler)).serveConn(ctx, server)
	}()
	return &client{Conn: conn}, cancel, done
}

func TestIdleClientIsDisconnected(t *testing.T) {
	s := startServer(t)
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		_, _, served := serveInBubble(t, s)
		if err := <-served; !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Errorf("serveConn = %v, want a timeout", err)
		}
		if elapsed := time.Since(start); elapsed != idleTimeout {
			t.Errorf("client was idle for %s, want %s", elapsed, idleTimeout)
		}
	})
}

func TestLateResponseReachesTheClient(t *testing.T) {
	s := startServer(t)
	s.createTopic(t, "orders", 1)
	synctest.Test(t, func(t *testing.T) {
		c, _, served := serveInBubble(t, s)
		header := c.send(t, protocol.FetchKey, 11, fetchRequest(24*time.Hour, 1, 0))
		time.Sleep(idleTimeout + time.Minute) // The server answers a minute before the client reads.
		var got protocol.FetchResponse
		c.receive(t, header, &got)
		checkRecords(t, got.Topics[0].Partitions[0])
		c.Close()
		<-served
	})
}

func TestStopDoesNotWaitForSlowClients(t *testing.T) {
	s := startServer(t)
	synctest.Test(t, func(t *testing.T) {
		c, cancel, served := serveInBubble(t, s)
		c.send(t, protocol.MetadataKey, 8, &protocol.MetadataRequest{})
		synctest.Wait() // The server waits until the client reads the response.
		start := time.Now()
		cancel()
		<-served
		if elapsed := time.Since(start); elapsed != stopTimeout {
			t.Errorf("serveConn took %s to stop, want %s", elapsed, stopTimeout)
		}
	})
}
