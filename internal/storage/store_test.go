package storage

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

const week = 7 * 24 * time.Hour

func openStore(t *testing.T, dir string) *Store {
	t.Helper()
	s, err := Open(dir, Options{Retention: week}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		// Some tests close the store themselves.
		if err := s.Close(); err != nil && !errors.Is(err, errClosed) {
			t.Error(err)
		}
	})
	return s
}

func closeStore(t *testing.T, s *Store) {
	t.Helper()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

func createTopic(t *testing.T, s *Store, name string, partitions int) *Topic {
	t.Helper()
	topic, err := s.CreateTopic(name, partitions)
	if err != nil {
		t.Fatal(err)
	}
	return topic
}

func topicSizes(s *Store) map[string]int {
	sizes := map[string]int{}
	for _, topic := range s.Topics() {
		sizes[topic.Name] = len(topic.Partitions)
	}
	return sizes
}

func TestTopicsSurviveARestart(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	s := openStore(t, dir)
	createTopic(t, s, "orders", 3)
	createTopic(t, s, "Orders", 1)
	createTopic(t, s, "payments", 1)
	if err := s.DeleteTopic("payments"); err != nil {
		t.Fatal(err)
	}
	want := map[string]int{"orders": 3, "Orders": 1}
	if got := topicSizes(s); !reflect.DeepEqual(got, want) {
		t.Errorf("topics = %v, want %v", got, want)
	}
	closeStore(t, s)
	if got := topicSizes(openStore(t, dir)); !reflect.DeepEqual(got, want) {
		t.Errorf("topics after a restart = %v, want %v", got, want)
	}
}

func TestTopicsAreSortedByName(t *testing.T) {
	s := openStore(t, t.TempDir())
	for _, name := range []string{"b", "c", "a"} {
		createTopic(t, s, name, 1)
	}
	var got []string
	for _, topic := range s.Topics() {
		got = append(got, topic.Name)
	}
	if want := []string{"a", "b", "c"}; !reflect.DeepEqual(got, want) {
		t.Errorf("Topics = %v, want %v", got, want)
	}
}

func TestCreateTopicRejectsInvalidTopics(t *testing.T) {
	s := openStore(t, t.TempDir())
	createTopic(t, s, "orders", 1)
	tests := []struct {
		name       string
		partitions int
		want       error
	}{
		{"orders", 1, ErrTopicExists},
		{"", 1, ErrInvalidName},
		{".", 1, ErrInvalidName},
		{"..", 1, ErrInvalidName},
		{"a/b", 1, ErrInvalidName},
		{"ชื่อ", 1, ErrInvalidName},
		{strings.Repeat("a", 250), 1, ErrInvalidName},
		{"none", 0, ErrInvalidPartitions},
		{"many", MaxPartitions + 1, ErrInvalidPartitions},
	}
	for _, test := range tests {
		if err := s.CheckNewTopic(test.name, test.partitions); !errors.Is(err, test.want) {
			t.Errorf("CheckNewTopic(%q, %d) = %v, want %v", test.name, test.partitions, err, test.want)
		}
		if _, err := s.CreateTopic(test.name, test.partitions); !errors.Is(err, test.want) {
			t.Errorf("CreateTopic(%q, %d) = %v, want %v", test.name, test.partitions, err, test.want)
		}
	}
	if err := s.CheckNewTopic(strings.Repeat("a", 249), 1); err != nil {
		t.Errorf("CheckNewTopic of the longest name: %v", err)
	}
	if err := s.CheckNewTopic("a.b_c-1", MaxPartitions); err != nil {
		t.Errorf("CheckNewTopic with every kind of character: %v", err)
	}
}

func TestDeletedTopicIsGone(t *testing.T) {
	s := openStore(t, t.TempDir())
	old := createTopic(t, s, "orders", 1)
	appendValues(t, old.Partitions[0], "a")
	if err := s.DeleteTopic("orders"); err != nil {
		t.Fatal(err)
	}
	if _, ok := s.Topic("orders"); ok {
		t.Error("Topic found a deleted topic")
	}
	if err := s.DeleteTopic("orders"); !errors.Is(err, ErrUnknownTopic) {
		t.Errorf("second DeleteTopic = %v, want ErrUnknownTopic", err)
	}
	if _, err := old.Partitions[0].Append(batchOf("b")); !errors.Is(err, ErrUnknownTopic) {
		t.Errorf("Append to a deleted topic = %v, want ErrUnknownTopic", err)
	}
	if _, _, err := old.Partitions[0].Read(0, 100); !errors.Is(err, ErrUnknownTopic) {
		t.Errorf("Read from a deleted topic = %v, want ErrUnknownTopic", err)
	}
	again := createTopic(t, s, "orders", 1)
	if again.ID == old.ID {
		t.Error("new topic has the ID of the deleted one")
	}
	if _, end := again.Partitions[0].Offsets(); end != 0 {
		t.Errorf("new topic ends at offset %d, want 0", end)
	}
}

func TestOpenRemovesDirectoriesWithoutATopic(t *testing.T) {
	dir := t.TempDir()
	closeStore(t, openStore(t, dir))
	leftover := filepath.Join(dir, "topics", "0198c0de-0000-7000-8000-000000000000", "0")
	if err := os.MkdirAll(leftover, 0o700); err != nil {
		t.Fatal(err)
	}
	openStore(t, dir)
	if _, err := os.Stat(filepath.Dir(leftover)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("Stat of the leftover directory = %v, want ErrNotExist", err)
	}
}

func TestOpenRefusesIncompleteData(t *testing.T) {
	tests := map[string]func(dir, partition string) error{
		"no list of topics": func(dir, _ string) error { return os.Remove(filepath.Join(dir, "topics.json")) },
		"broken list of topics": func(dir, _ string) error {
			return os.WriteFile(filepath.Join(dir, "topics.json"), []byte("{"), 0o600)
		},
		"newer list of topics": func(dir, _ string) error {
			return os.WriteFile(filepath.Join(dir, "topics.json"), []byte(`{"version":2}`), 0o600)
		},
		"no directory of a partition": func(_, partition string) error { return os.RemoveAll(partition) },
		"no segment": func(_, partition string) error {
			return os.Remove(filepath.Join(partition, "00000000000000000000.log"))
		},
	}
	for name, damage := range tests {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			s := openStore(t, dir)
			topic := createTopic(t, s, "orders", 1)
			appendValues(t, topic.Partitions[0], "a")
			closeStore(t, s)
			if err := damage(dir, filepath.Join(dir, "topics", topic.ID.String(), "0")); err != nil {
				t.Fatal(err)
			}
			if s, err := Open(dir, Options{}, slog.New(slog.DiscardHandler)); err == nil {
				closeStore(t, s)
				t.Error("Open succeeded, want an error")
			}
			if _, err := os.Stat(filepath.Join(dir, "topics", topic.ID.String())); err != nil {
				t.Errorf("Open removed the topic: %v", err)
			}
		})
	}
}

func TestOnlyOneStoreUsesADirectory(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir)
	if _, err := Open(dir, Options{}, slog.New(slog.DiscardHandler)); err == nil {
		t.Error("second Open succeeded, want an error")
	}
	closeStore(t, s)
	openStore(t, dir)
}

func TestSyncPolicyText(t *testing.T) {
	for text, want := range map[string]SyncPolicy{"everysec": EverySecond, "always": Always, "no": Never} {
		var got SyncPolicy
		if err := got.UnmarshalText([]byte(text)); err != nil || got != want {
			t.Errorf("UnmarshalText(%q) = %v, %v, want %v", text, got, err, want)
		}
		if b, err := want.MarshalText(); err != nil || string(b) != text {
			t.Errorf("MarshalText(%d) = %q, %v, want %q", want, b, err, text)
		}
	}
	var policy SyncPolicy
	if err := policy.UnmarshalText([]byte("sometimes")); err == nil {
		t.Error("UnmarshalText accepted an unknown policy")
	}
}

// failDirectorySync makes flushes of dir fail, while files in it can still change.
func failDirectorySync(t *testing.T, dir string) (repair func()) {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("root can open the directory anyway")
	}
	setMode := func(mode os.FileMode) {
		if err := os.Chmod(dir, mode); err != nil {
			t.Fatal(err)
		}
	}
	setMode(0o300)
	return func() { setMode(0o700) }
}

func TestDataIsUsableAfterAFailedDirectorySync(t *testing.T) {
	appendToNewSegment := func(s *Store) error {
		topic, _ := s.Topic("orders")
		topic.Partitions[0].log.segmentSize = 100
		_, err := topic.Partitions[0].Append(batchOf("a value that needs another segment"))
		return err
	}
	tests := map[string]struct {
		dir    func(dir, partition string) string
		change func(s *Store) error
	}{
		"new segment": {func(_, partition string) string { return partition }, appendToNewSegment},
		"new topic": {func(dir, _ string) string { return dir }, func(s *Store) error {
			_, err := s.CreateTopic("payments", 1)
			return err
		}},
		"deleted topic": {func(dir, _ string) string { return dir }, func(s *Store) error { return s.DeleteTopic("orders") }},
		"deleted segment": {func(_, partition string) string { return partition }, func(s *Store) error {
			s.now = func() time.Time { return time.Now().Add(2 * week) }
			topic, _ := s.Topic("orders")
			return topic.Partitions[0].applyRetention(s.now())
		}},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			s, err := Open(dir, Options{Retention: week}, slog.New(slog.DiscardHandler))
			if err != nil {
				t.Fatal(err)
			}
			topic := createTopic(t, s, "orders", 1)
			appendValues(t, topic.Partitions[0], "a")
			repair := failDirectorySync(t, test.dir(dir, filepath.Join(dir, "topics", topic.ID.String(), "0")))
			if err := test.change(s); err == nil {
				t.Error("change succeeded, want an error")
			}
			repair()
			if _, err := topic.Partitions[0].Append(batchOf("b")); err == nil {
				t.Error("Append after the failure succeeded, want an error")
			}
			if err := s.DeleteTopic("orders"); err == nil {
				t.Error("DeleteTopic after the failure succeeded, want an error")
			}
			if err := s.Close(); err == nil {
				t.Error("Close didn't report the failure")
			}
			openStore(t, dir)
		})
	}
}

func isUnsynced(p *Partition) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.unsynced
}

func TestMaintain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := openStore(t, t.TempDir())
		p := createTopic(t, s, "orders", 1).Partitions[0]
		ctx, cancel := context.WithCancel(t.Context())
		stopped := make(chan struct{})
		go func() {
			s.Maintain(ctx)
			close(stopped)
		}()
		appendValues(t, p, "a")
		if !isUnsynced(p) {
			t.Error("records are flushed at once, want a flush every second")
		}
		time.Sleep(syncInterval + time.Millisecond)
		synctest.Wait()
		if isUnsynced(p) {
			t.Error("records aren't flushed after a second")
		}
		time.Sleep(week + retentionInterval)
		synctest.Wait()
		checkOffsets(t, p, 1, 1)
		cancel()
		<-stopped
	})
}

func TestMaintainStopsWhenTheStoreFails(t *testing.T) {
	want := errors.New("no space left")
	s, err := Open(t.TempDir(), Options{}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	s.fail(want)
	s.Maintain(t.Context())
	if err := s.Close(); !errors.Is(err, want) {
		t.Errorf("Close = %v, want %v", err, want)
	}
}

func TestAlwaysFlushesEveryAppend(t *testing.T) {
	s := openStore(t, t.TempDir())
	s.options.Sync = Always
	p := createTopic(t, s, "orders", 1).Partitions[0]
	appendValues(t, p, "a")
	if isUnsynced(p) {
		t.Error("records aren't flushed after Append")
	}
}

func TestClosedStoreRefusesChanges(t *testing.T) {
	dir := t.TempDir()
	closed := openStore(t, dir)
	p := createTopic(t, closed, "orders", 1).Partitions[0]
	closeStore(t, closed)
	createTopic(t, openStore(t, dir), "payments", 1)
	list, err := os.ReadFile(filepath.Join(dir, "topics.json"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := closed.CreateTopic("other", 1); !errors.Is(err, errClosed) {
		t.Errorf("CreateTopic = %v, want errClosed", err)
	}
	if err := closed.DeleteTopic("orders"); !errors.Is(err, errClosed) {
		t.Errorf("DeleteTopic = %v, want errClosed", err)
	}
	if _, err := p.Append(batchOf("a")); !errors.Is(err, errClosed) {
		t.Errorf("Append = %v, want errClosed", err)
	}
	if got, err := os.ReadFile(filepath.Join(dir, "topics.json")); err != nil || string(got) != string(list) {
		t.Errorf("list of topics = %s, %v, want %s", got, err, list)
	}
}

func TestOpenSyncsWhatACrashLeft(t *testing.T) {
	// The process stops between a change of a directory and its sync.
	tests := map[string]func(dir string) (unsynced string){
		"list of topics": func(dir string) string { return dir },
		"data directory": filepath.Dir,
	}
	for name, unsynced := range tests {
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "data")
			closeStore(t, openStore(t, dir))
			repair := failDirectorySync(t, unsynced(dir))
			defer repair()
			if s, err := Open(dir, Options{}, slog.New(slog.DiscardHandler)); err == nil {
				closeStore(t, s)
				t.Error("Open succeeded, want an error")
			}
		})
	}
}

func TestOpenSyncsANewSegment(t *testing.T) {
	data := t.TempDir()
	s := openStore(t, data)
	topic := createTopic(t, s, "orders", 1)
	appendValues(t, topic.Partitions[0], "a")
	closeStore(t, s)
	dir := filepath.Join(data, "topics", topic.ID.String(), "0")
	if err := os.WriteFile(filepath.Join(dir, segmentName(1)), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	// Listing the segments needs the same permission as the sync, so remove it after that.
	repair := func() {}
	defer func() { repair() }()
	l, _, err := openSegmentLog(dir, func(batchHeader) { repair = failDirectorySync(t, dir) })
	if err == nil {
		t.Error("openSegmentLog succeeded, want an error")
		if err := l.close(); err != nil {
			t.Error(err)
		}
	}
}

func TestCloseReportsAFlushThatFailsMeanwhile(t *testing.T) {
	s, err := Open(t.TempDir(), Options{}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	p := createTopic(t, s, "orders", 1).Partitions[0]
	want := errors.New("no space left")
	p.syncMu.Lock() // As if a flush were running.
	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	time.Sleep(20 * time.Millisecond) // Close waits for the flush now.
	s.fail(want)
	p.syncMu.Unlock()
	if err := <-closed; !errors.Is(err, want) {
		t.Errorf("Close = %v, want %v", err, want)
	}
}

func TestFailedFlushStopsChanges(t *testing.T) {
	tests := map[string]func(s *Store, p *Partition){
		"in the background": func(s *Store, _ *Partition) { s.flush() },
		"before a new segment": func(_ *Store, p *Partition) {
			p.log.segmentSize = 1
			if _, err := p.Append(batchOf("b")); err == nil {
				t.Error("Append without a flush of the old segment succeeded, want an error")
			}
		},
	}
	for name, flush := range tests {
		t.Run(name, func(t *testing.T) {
			s, err := Open(t.TempDir(), Options{}, slog.New(slog.DiscardHandler))
			if err != nil {
				t.Fatal(err)
			}
			p := createTopic(t, s, "orders", 1).Partitions[0]
			appendValues(t, p, "a")
			if err := p.log.active().file.Close(); err != nil {
				t.Fatal(err)
			}
			flush(s, p)
			if s.failure() == nil {
				t.Error("store didn't fail")
			}
			if err := s.Close(); err == nil {
				t.Error("Close didn't report the failure")
			}
		})
	}
}

func TestFailedDeletionOfASegmentStopsChanges(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir, Options{Retention: week}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	topic := createTopic(t, s, "orders", 1)
	p := topic.Partitions[0]
	appendValues(t, p, "old")
	now := time.Now().Add(week + time.Minute)
	s.now = func() time.Time { return now }
	appendValues(t, p, "new")
	repair := failDirectorySync(t, filepath.Join(dir, "topics", topic.ID.String(), "0"))
	defer repair()
	s.applyRetention()
	if s.failure() == nil {
		t.Error("store didn't fail")
	}
	if err := s.Close(); err == nil {
		t.Error("Close didn't report the failure")
	}
}
