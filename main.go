// Command event-broker is a message broker on a single machine that works with Kafka
// clients.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/thirathawat/event-broker/internal/group"
	"github.com/thirathawat/event-broker/internal/protocol"
	"github.com/thirathawat/event-broker/internal/server"
	"github.com/thirathawat/event-broker/internal/storage"
)

type config struct {
	listen string
	// advertised is the address that clients connect to, or nil for the address that
	// the broker listens on.
	advertised *protocol.Broker
	dir        string
	storage    storage.Options
}

func main() {
	cfg, err := parseConfig(os.Args[1:], os.Stderr)
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "event-broker:", err)
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// After the first signal, a second one ends the process at once.
	context.AfterFunc(ctx, stop)
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if err := run(ctx, cfg, logger); err != nil {
		logger.Error("stop", "error", err)
		os.Exit(1)
	}
}

const defaultRetention = 7 * 24 * time.Hour

// parseConfig reads command-line arguments. If they ask for help, it writes the usage
// to output.
func parseConfig(args []string, output io.Writer) (config, error) {
	var cfg config
	var advertise string
	flags := flag.NewFlagSet("event-broker", flag.ContinueOnError)
	// The caller reports errors, so only a request for help prints here.
	flags.SetOutput(io.Discard)
	flags.StringVar(&cfg.listen, "listen", "127.0.0.1:9092", "accept clients on this `host:port`")
	flags.StringVar(&advertise, "advertise", "", "tell clients to connect to this `host:port` (default the address of -listen)")
	flags.StringVar(&cfg.dir, "dir", "event-data", "keep the data in this `directory`")
	flags.TextVar(&cfg.storage.Sync, "sync", storage.EverySecond, "`when` to flush records to disk: everysec, always, or no")
	flags.DurationVar(&cfg.storage.Retention, "retention", defaultRetention, "keep records for this `duration`, or forever with 0")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			flags.SetOutput(output)
			flags.Usage()
		}
		return config{}, err
	}
	if flags.NArg() > 0 {
		return config{}, fmt.Errorf("unexpected argument %q", flags.Arg(0))
	}
	if cfg.storage.Retention < 0 {
		return config{}, fmt.Errorf("-retention is negative: %s", cfg.storage.Retention)
	}
	address, err := net.ResolveTCPAddr("tcp", cfg.listen)
	if err != nil {
		return config{}, fmt.Errorf("-listen: %w", err)
	}
	if advertise == "" {
		if address.IP == nil || address.IP.IsUnspecified() {
			return config{}, fmt.Errorf("-listen %s accepts clients on all addresses: choose the one for clients with -advertise", cfg.listen)
		}
		return cfg, nil
	}
	advertised, err := parseBroker(advertise)
	if err != nil {
		return config{}, fmt.Errorf("-advertise: %w", err)
	}
	cfg.advertised = &advertised
	return cfg, nil
}

// brokerID identifies the only broker of the cluster.
const brokerID = 1

func parseBroker(address string) (protocol.Broker, error) {
	host, portText, err := net.SplitHostPort(address)
	if err != nil {
		return protocol.Broker{}, err
	}
	port, err := strconv.ParseUint(portText, 10, 16)
	if err != nil || port == 0 || host == "" {
		return protocol.Broker{}, fmt.Errorf("%q needs a host and a port from 1 to 65535", address)
	}
	return protocol.Broker{ID: brokerID, Host: host, Port: int32(port)}, nil
}

// run serves clients until ctx is canceled or the broker fails.
func run(ctx context.Context, cfg config, logger *slog.Logger) (err error) {
	store, err := storage.Open(cfg.dir, cfg.storage, logger)
	if err != nil {
		return err
	}
	// If the store failed before, Close returns the reason.
	defer func() { err = errors.Join(err, store.Close()) }()
	groups, err := group.Open(filepath.Join(cfg.dir, "groups"), logger)
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", cfg.listen)
	if err != nil {
		return err
	}
	self := cfg.advertised
	if self == nil {
		listening, err := parseBroker(listener.Addr().String())
		if err != nil {
			return errors.Join(err, listener.Close())
		}
		self = &listening
	}
	logger.Info("accept clients", "topics", len(store.Topics()), "address", listener.Addr().String())
	return serve(ctx, store, groups, server.New(store, groups, *self, logger), listener)
}

// serve answers clients and maintains the data until ctx is canceled, or until the
// server or the store fails.
func serve(ctx context.Context, store *storage.Store, groups *group.Coordinator, srv *server.Server, listener net.Listener) error {
	ctx, cancel := context.WithCancel(ctx)
	var maintenance sync.WaitGroup
	defer maintenance.Wait()
	defer cancel()
	maintenance.Go(func() {
		defer cancel()
		store.Maintain(ctx)
	})
	maintenance.Go(func() { groups.Maintain(ctx) })
	return srv.Serve(ctx, listener)
}
