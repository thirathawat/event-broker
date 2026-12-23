package storage

import (
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/thirathawat/event-broker/internal/recordtest"
)

// damageFile opens a store with the values, closes it, and passes the segments to
// change. It returns the directory.
func damageFile(t *testing.T, segmentSize int64, change func(files []string) error) string {
	t.Helper()
	dir := t.TempDir()
	s := openStore(t, dir)
	topic := createTopic(t, s, "orders", 1)
	topic.Partitions[0].log.segmentSize = segmentSize
	for _, value := range []string{"a", "b", "c"} {
		appendValues(t, topic.Partitions[0], value)
	}
	files := segmentFiles(t, s, topic)
	closeStore(t, s)
	if err := change(files); err != nil {
		t.Fatal(err)
	}
	return dir
}

func appendToFile(name string, b []byte) error {
	file, err := os.OpenFile(name, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	if _, err := file.Write(b); err != nil {
		return err
	}
	return file.Close()
}

func changeByte(name string, position int64) error {
	b, err := os.ReadFile(name)
	if err != nil {
		return err
	}
	b[position] ^= 1
	return os.WriteFile(name, b, 0o600)
}

func TestOpenRemovesACutTail(t *testing.T) {
	const wholeFile = 1 << 20
	size := int64(len(batchOf("a")))
	next := recordtest.Batch{BaseOffset: 3, Values: []string{"d"}}.Encode()
	skipped := recordtest.Batch{BaseOffset: 4, Values: []string{"d"}}.Encode()
	tests := map[string]struct {
		change func(name string) error
		want   int64
	}{
		"nothing cut":      {func(string) error { return nil }, 3},
		"complete batch":   {func(name string) error { return appendToFile(name, next) }, 4},
		"cut header":       {func(name string) error { return appendToFile(name, next[:20]) }, 3},
		"cut records":      {func(name string) error { return appendToFile(name, next[:size-1]) }, 3},
		"zeros":            {func(name string) error { return appendToFile(name, make([]byte, 500)) }, 3},
		"offset gap":       {func(name string) error { return appendToFile(name, skipped) }, 3},
		"damaged last":     {func(name string) error { return changeByte(name, 3*size-1) }, 2},
		"damaged in front": {func(name string) error { return changeByte(name, size-1) }, 0},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			dir := damageFile(t, wholeFile, func(files []string) error { return test.change(files[0]) })
			s := openStore(t, dir)
			topic, _ := s.Topic("orders")
			p := topic.Partitions[0]
			checkOffsets(t, p, 0, test.want)
			if got := appendValues(t, p, "new"); got != test.want {
				t.Errorf("Append = %d, want %d", got, test.want)
			}
			closeStore(t, s)
			topic, _ = openStore(t, dir).Topic("orders")
			if got := readAll(t, topic.Partitions[0]); int64(len(got)) != test.want+1 || got[test.want].Value != "new" {
				t.Errorf("records after another restart = %v, want %d with the new one", got, test.want+1)
			}
		})
	}
}

func TestOpenRefusesDamageInOlderSegments(t *testing.T) {
	const batchPerFile = 1
	tests := map[string]func(files []string) error{
		"damaged segment": func(files []string) error { return changeByte(files[1], 65) },
		"cut segment":     func(files []string) error { return os.Truncate(files[1], 10) },
		"missing segment": func(files []string) error { return os.Remove(files[1]) },
	}
	for name, change := range tests {
		t.Run(name, func(t *testing.T) {
			dir := damageFile(t, batchPerFile, change)
			if s, err := Open(dir, Options{}, slog.New(slog.DiscardHandler)); err == nil {
				closeStore(t, s)
				t.Error("Open succeeded, want an error")
			}
		})
	}
}

func TestOpenRepairsOnlyTheLastSegment(t *testing.T) {
	dir := damageFile(t, 1, func(files []string) error { return appendToFile(files[2], []byte("cut")) })
	topic, _ := openStore(t, dir).Topic("orders")
	checkOffsets(t, topic.Partitions[0], 0, 3)
}

func TestRestartKeepsTheAgeOfRecords(t *testing.T) {
	dir := damageFile(t, 1<<20, func(files []string) error {
		old := time.Now().Add(-week / 2)
		return os.Chtimes(files[0], old, old)
	})
	s := openStore(t, dir)
	topic, _ := s.Topic("orders")
	p := topic.Partitions[0]
	if !isUnsynced(p) {
		t.Error("records from before the restart count as flushed, want a flush")
	}
	s.applyRetention()
	checkOffsets(t, p, 0, 3)
	// The age of the first record is unknown, so new records go to another segment.
	appendValues(t, p, "new")
	if got := len(p.log.segments); got != 2 {
		t.Errorf("log has %d segments, want 2", got)
	}
	s.now = func() time.Time { return time.Now().Add(week/2 + time.Minute) }
	s.applyRetention()
	checkOffsets(t, p, 3, 4)
}
