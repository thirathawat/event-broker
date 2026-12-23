package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thirathawat/event-broker/internal/recordtest"
)

func batchOf(values ...string) []byte {
	return recordtest.Batch{Values: values}.Encode()
}

func appendValues(t *testing.T, p *Partition, values ...string) int64 {
	t.Helper()
	offset, err := p.Append(batchOf(values...))
	if err != nil {
		t.Fatal(err)
	}
	return offset
}

func readRecords(t *testing.T, p *Partition, offset int64, maxBytes int) []recordtest.Record {
	t.Helper()
	batches, _, err := p.Read(offset, maxBytes)
	if err != nil {
		t.Fatal(err)
	}
	return recordtest.Records(t, batches)
}

func checkOffsets(t *testing.T, p *Partition, wantStart, wantEnd int64) {
	t.Helper()
	if start, end := p.Offsets(); start != wantStart || end != wantEnd {
		t.Errorf("Offsets = %d, %d, want %d, %d", start, end, wantStart, wantEnd)
	}
}

func openPartition(t *testing.T) *Partition {
	t.Helper()
	return createTopic(t, openStore(t, t.TempDir()), "orders", 1).Partitions[0]
}

func TestAppendAndRead(t *testing.T) {
	p := openPartition(t)
	checkOffsets(t, p, 0, 0)
	if got := appendValues(t, p, "a", "b"); got != 0 {
		t.Errorf("first Append = %d, want 0", got)
	}
	if got := appendValues(t, p, "c"); got != 2 {
		t.Errorf("second Append = %d, want 2", got)
	}
	checkOffsets(t, p, 0, 3)

	all := []recordtest.Record{{Offset: 0, Value: "a"}, {Offset: 1, Value: "b"}, {Offset: 2, Value: "c"}}
	for offset, want := range [][]recordtest.Record{all, all, all[2:], nil} {
		if got := readRecords(t, p, int64(offset), 1<<20); !reflect.DeepEqual(got, want) {
			t.Errorf("Read(%d) = %v, want %v", offset, got, want)
		}
	}
	for _, offset := range []int64{-1, 4} {
		if _, _, err := p.Read(offset, 1<<20); !errors.Is(err, ErrOffsetOutOfRange) {
			t.Errorf("Read(%d) = %v, want ErrOffsetOutOfRange", offset, err)
		}
	}
}

func TestReadLimitsItsSize(t *testing.T) {
	p := openPartition(t)
	for _, value := range []string{"a", "b", "c"} {
		appendValues(t, p, value)
	}
	size := len(batchOf("a"))
	tests := map[int]int{0: 1, 1: 1, size: 1, 2*size - 1: 1, 2 * size: 2, 3*size + 1: 3}
	for maxBytes, want := range tests {
		if got := len(readRecords(t, p, 0, maxBytes)); got != want {
			t.Errorf("Read of %d bytes returned %d records, want %d", maxBytes, got, want)
		}
	}
}

func TestReadReportsMoreRecords(t *testing.T) {
	p := openPartition(t)
	size := len(batchOf("a"))
	p.log.segmentSize = int64(2 * size)
	for _, value := range []string{"a", "b", "c", "d"} { // Two are in each segment.
		appendValues(t, p, value)
	}
	tests := []struct {
		offset   int64
		maxBytes int
		want     bool
	}{{0, size, true}, {0, 1 << 20, true}, {1, 1 << 20, true}, {2, 1, true}, {2, 1 << 20, false}, {4, 1 << 20, false}}
	for _, test := range tests {
		if _, more, err := p.Read(test.offset, test.maxBytes); err != nil || more != test.want {
			t.Errorf("Read(%d, %d) reports more: %t, %v, want %t", test.offset, test.maxBytes, more, err, test.want)
		}
	}
}

func TestReadFindsEveryOffset(t *testing.T) {
	p := openPartition(t)
	p.log.segmentSize = 200_000
	const count = 300
	for i := range count {
		appendValues(t, p, fmt.Sprint(i, strings.Repeat("x", i*17%3000)))
	}
	if got := len(p.log.segments); got < 2 {
		t.Fatalf("log has %d segments, want several", got)
	}
	for offset := range int64(count) {
		got := readRecords(t, p, offset, 1)
		if len(got) != 1 || got[0].Offset != offset || !strings.HasPrefix(got[0].Value, fmt.Sprint(offset)) {
			t.Fatalf("Read(%d) = %.50v, want that record", offset, got)
		}
	}
}

func TestAppendRejectsBrokenBatches(t *testing.T) {
	const (
		countAt      = 57
		lastDeltaAt  = 23
		versionAt    = 16
		attributesAt = 22
	)
	change := func(position int, value byte) []byte {
		b := batchOf("a", "b")
		b[position] = value
		return recordtest.Seal(b)
	}
	flipped := batchOf("a", "b")
	flipped[len(flipped)-1] ^= 1
	badSize := batchOf("a")
	binary.BigEndian.PutUint32(badSize[8:], 5)
	tests := map[string]struct {
		batch []byte
		want  error
	}{
		"empty":                 {nil, ErrCorruptBatch},
		"cut header":            {batchOf("a")[:60], ErrCorruptBatch},
		"cut records":           {batchOf("a")[:62], ErrCorruptBatch},
		"wrong size":            {badSize, ErrCorruptBatch},
		"wrong checksum":        {flipped, ErrCorruptBatch},
		"old format":            {change(versionAt, 1), ErrInvalidBatch},
		"two batches":           {append(batchOf("a"), batchOf("b")...), ErrInvalidBatch},
		"no records":            {recordtest.Batch{}.Encode(), ErrInvalidBatch},
		"count without offsets": {change(countAt+3, 3), ErrInvalidBatch},
		"offsets without count": {change(lastDeltaAt+3, 9), ErrInvalidBatch},
		"transactional":         {change(attributesAt, 1<<4), ErrInvalidBatch},
		"control":               {change(attributesAt, 1<<5), ErrInvalidBatch},
		"too large":             {batchOf(strings.Repeat("x", MaxBatchSize)), ErrBatchTooLarge},
	}
	p := openPartition(t)
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			if _, err := p.Append(test.batch); !errors.Is(err, test.want) {
				t.Errorf("Append = %v, want %v", err, test.want)
			}
		})
	}
	checkOffsets(t, p, 0, 0)
	if got := appendValues(t, p, "a"); got != 0 {
		t.Errorf("Append after rejected batches = %d, want 0", got)
	}
}

func TestRecordsSurviveARestart(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir)
	p := createTopic(t, s, "orders", 1).Partitions[0]
	p.log.segmentSize = 150
	for _, value := range []string{"a", "b", "c", "d", "e"} {
		appendValues(t, p, value)
	}
	want := readAll(t, p)
	closeStore(t, s)

	s = openStore(t, dir)
	topic, ok := s.Topic("orders")
	if !ok {
		t.Fatal("topic is gone")
	}
	p = topic.Partitions[0]
	if got := readAll(t, p); !reflect.DeepEqual(got, want) || len(got) != 5 {
		t.Errorf("records after a restart = %v, want %v", got, want)
	}
	if got := appendValues(t, p, "f"); got != 5 {
		t.Errorf("Append after a restart = %d, want 5", got)
	}
}

// readAll follows the partition from its first to its last record.
func readAll(t *testing.T, p *Partition) []recordtest.Record {
	t.Helper()
	var all []recordtest.Record
	offset, end := p.Offsets()
	for offset < end {
		records := readRecords(t, p, offset, 1)
		all = append(all, records...)
		offset = records[len(records)-1].Offset + 1
	}
	return all
}

func TestOffsetForTime(t *testing.T) {
	p := openPartition(t)
	p.log.segmentSize = 150
	for i, timestamp := range []int64{100, 300, 200, 400} {
		if _, err := p.Append(recordtest.Batch{Timestamp: timestamp, Values: []string{fmt.Sprint(i), "x"}}.Encode()); err != nil {
			t.Fatal(err)
		}
	}
	tests := map[int64]TimedOffset{
		0:   {Offset: 0, Timestamp: 100},
		100: {Offset: 0, Timestamp: 100},
		101: {Offset: 2, Timestamp: 300},
		250: {Offset: 2, Timestamp: 300},
		301: {Offset: 6, Timestamp: 400},
	}
	for timestamp, want := range tests {
		if got, ok, err := p.OffsetForTime(timestamp); err != nil || !ok || got != want {
			t.Errorf("OffsetForTime(%d) = %+v, %t, %v, want %+v", timestamp, got, ok, err, want)
		}
	}
	if got, ok, err := p.OffsetForTime(401); err != nil || ok {
		t.Errorf("OffsetForTime(401) = %+v, %t, %v, want none", got, ok, err)
	}
}

func TestOffsetForTimeInOneSegment(t *testing.T) {
	p := openPartition(t)
	for _, timestamp := range []int64{100, 300} {
		if _, err := p.Append(recordtest.Batch{Timestamp: timestamp, Values: []string{"a"}}.Encode()); err != nil {
			t.Fatal(err)
		}
	}
	want := TimedOffset{Offset: 1, Timestamp: 300}
	if got, ok, err := p.OffsetForTime(200); err != nil || !ok || got != want {
		t.Errorf("OffsetForTime = %+v, %t, %v, want %+v", got, ok, err, want)
	}
}

func TestNotify(t *testing.T) {
	p := openPartition(t)
	c := make(chan struct{}, 1)
	stop := p.Notify(c)
	appendValues(t, p, "a")
	appendValues(t, p, "b")
	select {
	case <-c:
	default:
		t.Error("no notification after Append")
	}
	stop()
	appendValues(t, p, "c")
	select {
	case <-c:
		t.Error("notification after stop")
	default:
	}
}

func TestConcurrentUse(t *testing.T) {
	s := openStore(t, t.TempDir())
	p := createTopic(t, s, "orders", 1).Partitions[0]
	p.log.segmentSize = 2000
	const writers, count = 4, 100
	var tasks sync.WaitGroup
	for range writers {
		tasks.Go(func() {
			for range count {
				if _, err := p.Append(batchOf("a")); err != nil {
					t.Error(err)
				}
			}
		})
	}
	tasks.Go(func() {
		for range 20 {
			s.flush()
			s.applyRetention()
		}
	})
	tasks.Go(func() {
		for offset := int64(0); offset < writers*count; {
			batches, _, err := p.Read(offset, 500)
			if err != nil {
				t.Error(err)
				return
			}
			for _, record := range recordtest.Records(t, batches) {
				if record.Offset != offset {
					t.Errorf("read offset %d, want %d", record.Offset, offset)
				}
				offset++
			}
		}
	})
	tasks.Wait()
	checkOffsets(t, p, 0, writers*count)
}

func TestFailedWriteStopsChanges(t *testing.T) {
	s, err := Open(t.TempDir(), Options{Retention: week}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	p := createTopic(t, s, "orders", 1).Partitions[0]
	appendValues(t, p, "a")
	readOnly, err := os.Open(p.log.active().file.Name())
	if err != nil {
		t.Fatal(err)
	}
	if err := p.log.active().file.Close(); err != nil {
		t.Fatal(err)
	}
	p.log.active().file = readOnly
	if _, err := p.Append(batchOf("b")); err == nil {
		t.Fatal("Append to a read-only file succeeded")
	}
	if s.failure() == nil {
		t.Error("store didn't fail")
	}
	if _, err := s.CreateTopic("other", 1); err == nil {
		t.Error("CreateTopic after a failed write succeeded")
	}
	if _, err := p.Append(batchOf("b")); err == nil {
		t.Error("Append after a failed write succeeded")
	}
	if got := readRecords(t, p, 0, 100); len(got) != 1 {
		t.Errorf("Read after a failed write = %v, want one record", got)
	}
	if err := s.Close(); err == nil {
		t.Error("Close didn't report the failed write")
	}
}

func segmentFiles(t *testing.T, s *Store, topic *Topic) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(s.dir, "topics", topic.ID.String(), "0", "*.log"))
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func TestRetentionDeletesOldSegments(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir)
	topic := createTopic(t, s, "orders", 1)
	p := topic.Partitions[0]
	appendValues(t, p, "old", "old")

	now := time.Now()
	s.now = func() time.Time { return now.Add(week - time.Minute) }
	s.applyRetention()
	checkOffsets(t, p, 0, 2)

	s.now = func() time.Time { return now.Add(week + time.Minute) }
	s.applyRetention()
	checkOffsets(t, p, 2, 2)
	if got := segmentFiles(t, s, topic); len(got) != 1 {
		t.Errorf("files = %v, want only an empty segment", got)
	}
	if _, _, err := p.Read(0, 100); !errors.Is(err, ErrOffsetOutOfRange) {
		t.Errorf("Read of a deleted record = %v, want ErrOffsetOutOfRange", err)
	}
	closeStore(t, s)

	s = openStore(t, dir)
	topic, _ = s.Topic("orders")
	checkOffsets(t, topic.Partitions[0], 2, 2)
	if got := appendValues(t, topic.Partitions[0], "new"); got != 2 {
		t.Errorf("Append after retention = %d, want 2", got)
	}
}

func TestRetentionKeepsNewerRecords(t *testing.T) {
	s := openStore(t, t.TempDir())
	p := createTopic(t, s, "orders", 1).Partitions[0]
	appendValues(t, p, "old")
	now := time.Now()
	s.now = func() time.Time { return now.Add(week + time.Minute) }
	appendValues(t, p, "new") // Starts a segment, because the first one is a week old.
	s.applyRetention()
	checkOffsets(t, p, 1, 2)
	if got := readAll(t, p); len(got) != 1 || got[0].Value != "new" {
		t.Errorf("records = %v, want only the new one", got)
	}
}

func TestNoRetentionKeepsEverything(t *testing.T) {
	s := openStore(t, t.TempDir())
	s.options.Retention = 0
	p := createTopic(t, s, "orders", 1).Partitions[0]
	appendValues(t, p, "old")
	s.now = func() time.Time { return time.Now().Add(100 * week) }
	appendValues(t, p, "new")
	s.applyRetention()
	checkOffsets(t, p, 0, 2)
}

func TestReadOfDamagedRecordsEnds(t *testing.T) {
	tests := map[string]uint32{
		"no size":             math.MaxUint32 - 11, // -12, so the next batch is this one again.
		"larger than the log": 1 << 20,
	}
	for name, size := range tests {
		t.Run(name, func(t *testing.T) {
			p := openPartition(t)
			appendValues(t, p, "a")
			second := p.log.active().size
			appendValues(t, p, "b")
			if _, err := p.log.active().file.WriteAt(binary.BigEndian.AppendUint32(nil, size), second+batchSizeAt); err != nil {
				t.Fatal(err)
			}
			if got := readRecords(t, p, 0, 1<<20); len(got) != 1 {
				t.Errorf("Read = %v, want the record before the damage", got)
			}
			if got, _, err := p.Read(1, 1<<20); err == nil {
				t.Errorf("Read of the damaged batch = %d bytes, want an error", len(got))
			}
		})
	}
}
