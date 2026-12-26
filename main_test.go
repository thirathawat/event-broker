package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/thirathawat/event-broker/internal/group"
	"github.com/thirathawat/event-broker/internal/protocol"
	"github.com/thirathawat/event-broker/internal/recordtest"
	"github.com/thirathawat/event-broker/internal/server"
	"github.com/thirathawat/event-broker/internal/storage"
)

const (
	testTimeout = 10 * time.Second
	runBroker   = "EVENT_BROKER_TEST_MAIN" // Environment variable that makes the test binary run as the broker.
)

// TestMain lets the test binary run as the broker, so that tests can start and signal
// a real process.
func TestMain(m *testing.M) {
	if os.Getenv(runBroker) != "" {
		main()
		return
	}
	os.Exit(m.Run())
}

func brokerCommand(arguments ...string) *exec.Cmd {
	command := exec.Command(os.Args[0], arguments...)
	command.Env = append(os.Environ(), runBroker+"=1")
	return command
}

type process struct {
	*exec.Cmd
	address string
}

// startProcess runs the broker on a free port and waits until it accepts clients.
func startProcess(t *testing.T, dir string, arguments ...string) *process {
	t.Helper()
	return start(t, brokerCommand(append([]string{"-listen", "127.0.0.1:0", "-dir", dir}, arguments...)...))
}

// startWithLimit is like startProcess, and sets a resource limit for the broker with
// options of the ulimit shell command.
func startWithLimit(t *testing.T, dir, limit string) *process {
	t.Helper()
	command := brokerCommand("-listen", "127.0.0.1:0", "-dir", dir)
	command.Args = append([]string{"sh", "-c", "ulimit " + limit + ` && exec "$0" "$@"`}, command.Args...)
	command.Path = "/bin/sh"
	return start(t, command)
}

func start(t *testing.T, command *exec.Cmd) *process {
	t.Helper()
	stderr, err := command.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if command.ProcessState != nil {
			return
		}
		if err := command.Process.Kill(); err != nil {
			t.Error(err)
		}
		if err := command.Wait(); command.ProcessState == nil {
			t.Error(err)
		}
	})
	log := bufio.NewReader(stderr)
	for {
		line, err := log.ReadString('\n')
		if err != nil {
			t.Fatalf("broker stopped before it was ready: %v", err)
		}
		if _, address, ok := strings.Cut(strings.TrimSpace(line), "address="); ok {
			return &process{Cmd: command, address: address}
		}
	}
}

func (p *process) connect(t *testing.T) net.Conn {
	t.Helper()
	conn, err := net.Dial("tcp", p.address)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	if err := conn.SetDeadline(time.Now().Add(testTimeout)); err != nil {
		t.Fatal(err)
	}
	return conn
}

func call(t *testing.T, conn net.Conn, key protocol.APIKey, version int16, request, response protocol.Message) {
	t.Helper()
	header := protocol.Header{Key: key, Version: version, CorrelationID: 1}
	if _, err := conn.Write(protocol.EncodeRequest(header, request)); err != nil {
		t.Fatal(err)
	}
	frame, err := protocol.ReadFrame(conn)
	if err != nil {
		t.Fatal(err)
	}
	if err := protocol.DecodeResponse(frame, header, response); err != nil {
		t.Fatal(err)
	}
}

func metadata(t *testing.T, conn net.Conn, topics ...string) protocol.MetadataResponse {
	t.Helper()
	var response protocol.MetadataResponse
	call(t, conn, protocol.MetadataKey, 8, &protocol.MetadataRequest{Topics: topics, AllowTopicCreation: true}, &response)
	return response
}

// produce appends a value to partition 0 of the topic orders.
func produce(t *testing.T, conn net.Conn, value string) protocol.ProducedPartition {
	t.Helper()
	records := recordtest.Batch{Values: []string{value}}.Encode()
	request := &protocol.ProduceRequest{
		Acks: 1,
		Topics: []protocol.ProduceTopic{
			{Name: "orders", Partitions: []protocol.ProducePartition{{Records: records}}},
		},
	}
	var response protocol.ProduceResponse
	call(t, conn, protocol.ProduceKey, 8, request, &response)
	return response.Topics[0].Partitions[0]
}

func TestBrokerStopsOnSignal(t *testing.T) {
	for _, signal := range []os.Signal{syscall.SIGTERM, os.Interrupt} {
		t.Run(signal.String(), func(t *testing.T) {
			t.Parallel()
			p := startProcess(t, t.TempDir())
			metadata(t, p.connect(t))
			if err := p.Process.Signal(signal); err != nil {
				t.Fatal(err)
			}
			if err := p.Wait(); err != nil {
				t.Errorf("broker exit = %v, want status 0", err)
			}
		})
	}
}

func TestDataSurvivesKill(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	p := startProcess(t, dir)
	conn := p.connect(t)
	metadata(t, conn, "orders")
	const confirmed = 200
	for i := range int64(confirmed) {
		if got := produce(t, conn, fmt.Sprint(i)); got.Error != protocol.NoError || got.BaseOffset != i {
			t.Fatalf("produce = %+v, want offset %d", got, i)
		}
	}
	commit := &protocol.OffsetCommitRequest{
		GroupID:    "g",
		Generation: -1,
		Topics: []protocol.OffsetCommitTopic{
			{Name: "orders", Partitions: []protocol.OffsetCommitPartition{{Offset: 7}}},
		},
	}
	var committed protocol.OffsetCommitResponse
	call(t, conn, protocol.OffsetCommitKey, 6, commit, &committed)
	if got := committed.Topics[0].Partitions[0].Error; got != protocol.NoError {
		t.Fatalf("commit = error %d, want none", got)
	}
	if err := p.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err := p.Wait(); err == nil {
		t.Fatal("broker exited with status 0 after SIGKILL")
	}

	conn = startProcess(t, dir).connect(t)
	fetch := &protocol.FetchRequest{
		MaxBytes: 1 << 20,
		Topics: []protocol.FetchTopic{
			{Name: "orders", Partitions: []protocol.FetchPartition{{MaxBytes: 1 << 20}}},
		},
	}
	var fetched protocol.FetchResponse
	call(t, conn, protocol.FetchKey, 11, fetch, &fetched)
	records := recordtest.Records(t, fetched.Topics[0].Partitions[0].Records)
	if len(records) != confirmed {
		t.Fatalf("got %d records after a restart, want %d", len(records), confirmed)
	}
	for i, got := range records {
		if want := (recordtest.Record{Offset: int64(i), Value: fmt.Sprint(i)}); got != want {
			t.Errorf("record %d = %+v, want %+v", i, got, want)
		}
	}
	var offsets protocol.OffsetFetchResponse
	call(t, conn, protocol.OffsetFetchKey, 5, &protocol.OffsetFetchRequest{GroupID: "g"}, &offsets)
	if len(offsets.Topics) != 1 || offsets.Topics[0].Partitions[0].Offset != 7 {
		t.Errorf("offsets after a restart = %+v, want 7", offsets.Topics)
	}
}

func TestFailedWriteStopsBroker(t *testing.T) {
	t.Parallel()
	// With a limit of at most 1,024 bytes per file, large writes fail as on a full disk.
	p := startWithLimit(t, t.TempDir(), "-f 1")
	conn := p.connect(t)
	metadata(t, conn, "orders")
	if got := produce(t, conn, strings.Repeat("x", 4096)); got.Error != protocol.StorageError {
		t.Errorf("produce on a full disk = %+v, want StorageError", got)
	}
	timeout := time.AfterFunc(testTimeout, func() {
		if err := p.Process.Kill(); err != nil {
			t.Error(err)
		}
	})
	defer timeout.Stop()
	if err := p.Wait(); p.ProcessState.ExitCode() != 1 {
		t.Errorf("broker exit after a failed write = %v, want status 1", err)
	}
}

func TestManyClientsDoNotStopBroker(t *testing.T) {
	t.Parallel()
	p := startWithLimit(t, t.TempDir(), "-n 64") // At most 64 open files, which include connections.
	conn := p.connect(t)
	metadata(t, conn)
	var last net.Conn
	for range 100 {
		last = p.connect(t)
	}
	if n, err := last.Read(make([]byte, 1)); n != 0 || !errors.Is(err, io.EOF) && !errors.Is(err, syscall.ECONNRESET) {
		t.Errorf("Read of one client too many = %d, %v, want a closed connection", n, err)
	}
	// The broker needs more files for a new topic.
	if got := metadata(t, conn, "orders").Topics[0].Error; got != protocol.NoError {
		t.Errorf("create a topic = error %d, want none", got)
	}
	if got := produce(t, conn, "a"); got.Error != protocol.NoError {
		t.Errorf("produce = %+v, want no error", got)
	}
}

func TestAdvertisedAddress(t *testing.T) {
	t.Parallel()
	p := startProcess(t, t.TempDir())
	if got := metadata(t, p.connect(t)).Broker; net.JoinHostPort(got.Host, fmt.Sprint(got.Port)) != p.address {
		t.Errorf("broker = %+v, want the address %s", got, p.address)
	}
	p = startProcess(t, t.TempDir(), "-advertise", "broker.example:1234")
	if got := metadata(t, p.connect(t)).Broker; got.Host != "broker.example" || got.Port != 1234 {
		t.Errorf("broker = %+v, want the address broker.example:1234", got)
	}
}

func TestSecondBrokerOnSameDirectoryFails(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	startProcess(t, dir)
	command := brokerCommand("-listen", "127.0.0.1:0", "-dir", dir)
	output, err := command.CombinedOutput()
	if command.ProcessState.ExitCode() != 1 || !strings.Contains(string(output), "another process uses") {
		t.Errorf("second broker = %v, %q, want status 1 and the reason", err, output)
	}
}

func TestInvalidArguments(t *testing.T) {
	for _, arguments := range [][]string{
		{"-nosuch"}, {"extra"}, {"-sync", "sometimes"}, {"-retention", "-1h"},
		{"-listen", "nowhere"}, {"-listen", ":9092"}, {"-listen", "0.0.0.0:9092"}, {"-listen", "[::]:9092"}, {"-listen", "0:9092"},
		{"-advertise", "broker.example"}, {"-advertise", ":9092"}, {"-advertise", "broker.example:0"},
		{"-advertise", "broker.example:70000"}, {"-advertise", "broker.example:http"},
	} {
		if got, err := parseConfig(arguments, io.Discard); err == nil {
			t.Errorf("parseConfig(%q) = %+v, want an error", arguments, got)
		}
	}
	command := brokerCommand("-nosuch")
	output, err := command.CombinedOutput()
	if command.ProcessState.ExitCode() != 2 || !strings.HasPrefix(string(output), "event-broker: ") {
		t.Errorf("broker = %v, %q, want status 2 and the reason", err, output)
	}
}

func TestHelpDescribesFlags(t *testing.T) {
	t.Parallel()
	output, err := brokerCommand("-help").CombinedOutput()
	if err != nil {
		t.Errorf("exit = %v, want status 0", err)
	}
	for _, want := range []string{"-listen host:port", "-advertise host:port", "-retention duration", "everysec", "always", "no"} {
		if !strings.Contains(string(output), want) {
			t.Errorf("output = %q, want %q", output, want)
		}
	}
}

func TestParseConfig(t *testing.T) {
	tests := map[string]struct {
		arguments []string
		want      config
	}{
		"defaults": {nil, config{
			listen:  "127.0.0.1:9092",
			dir:     "event-data",
			storage: storage.Options{Sync: storage.EverySecond, Retention: 7 * 24 * time.Hour},
		}},
		"all": {
			[]string{"-listen", ":1", "-advertise", "broker.example:2", "-dir", "d", "-sync", "always", "-retention", "0"},
			config{
				listen:     ":1",
				dir:        "d",
				storage:    storage.Options{Sync: storage.Always},
				advertised: &protocol.Broker{ID: brokerID, Host: "broker.example", Port: 2},
			},
		},
	}
	for name, test := range tests {
		if got, err := parseConfig(test.arguments, io.Discard); err != nil || !reflect.DeepEqual(got, test.want) {
			t.Errorf("%s: parseConfig = %+v, %v, want %+v", name, got, err, test.want)
		}
	}
}

func TestSecondSignalStopsBrokerAtOnce(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	p := startProcess(t, dir)
	var topics []string
	for i := range 20_000 { // Creating them takes much longer than the test.
		topics = append(topics, fmt.Sprint("topic", i))
	}
	header := protocol.Header{Key: protocol.MetadataKey, Version: 8}
	request := &protocol.MetadataRequest{Topics: topics, AllowTopicCreation: true}
	if _, err := p.connect(t).Write(protocol.EncodeRequest(header, request)); err != nil {
		t.Fatal(err)
	}
	for created := 0; created == 0; time.Sleep(time.Millisecond) {
		entries, err := os.ReadDir(filepath.Join(dir, "topics"))
		if err != nil {
			t.Fatal(err)
		}
		created = len(entries)
	}
	exited := make(chan error, 1)
	go func() { exited <- p.Wait() }()
	for timeout := time.After(testTimeout); ; {
		if err := p.Process.Signal(os.Interrupt); err != nil && !errors.Is(err, os.ErrProcessDone) {
			t.Fatal(err)
		}
		select {
		case <-exited:
			if status := p.ProcessState.Sys().(syscall.WaitStatus); !status.Signaled() {
				t.Errorf("broker exit = %s, want one by the signal", p.ProcessState)
			}
			return
		case <-timeout:
			t.Fatal("broker still runs after many signals")
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// silentListener is a listener without clients.
type silentListener struct {
	open  context.Context
	close func()
}

func (l silentListener) Accept() (net.Conn, error) {
	<-l.open.Done()
	return nil, net.ErrClosed
}

func (l silentListener) Close() error {
	l.close()
	return nil
}

func (silentListener) Addr() net.Addr { return nil }

func TestServeDeletesUnusedOffsets(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	synctest.Test(t, func(t *testing.T) {
		groups, err := group.Open(t.TempDir(), logger)
		if err != nil {
			t.Fatal(err)
		}
		store, err := storage.Open(t.TempDir(), storage.Options{Sync: storage.Never}, logger)
		if err != nil {
			t.Fatal(err)
		}
		if err := groups.Commit("g", "", group.NoGeneration, group.Offsets{{}: {Offset: 1}}); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		open, closeListener := context.WithCancel(t.Context())
		listener := silentListener{open, closeListener}
		served := make(chan error, 1)
		go func() {
			served <- serve(ctx, store, groups, server.New(store, groups, protocol.Broker{}, logger), listener)
		}()
		time.Sleep(9 * 24 * time.Hour)
		if got := groups.Offsets("g"); len(got) != 0 {
			t.Errorf("Offsets = %v, want none", got)
		}
		cancel()
		if err := errors.Join(<-served, store.Close()); err != nil {
			t.Error(err)
		}
	})
}
