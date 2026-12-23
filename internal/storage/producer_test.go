package storage

import (
	"errors"
	"math"
	"testing"
	"time"

	"github.com/thirathawat/event-broker/internal/recordtest"
)

func fromProducer(id int64, epoch int16, sequence int32, values ...string) []byte {
	producer := &recordtest.Producer{ID: id, Epoch: epoch, Sequence: sequence}
	return recordtest.Batch{Producer: producer, Values: values}.Encode()
}

func checkAppend(t *testing.T, p *Partition, batch []byte, want int64) {
	t.Helper()
	if got, err := p.Append(batch); err != nil || got != want {
		t.Errorf("Append = %d, %v, want %d", got, err, want)
	}
}

func TestRepeatedBatchIsStoredOnce(t *testing.T) {
	p := openPartition(t)
	checkAppend(t, p, fromProducer(7, 0, 0, "a", "b"), 0)
	checkAppend(t, p, fromProducer(8, 0, 0, "x"), 2)
	checkAppend(t, p, fromProducer(7, 0, 2, "c"), 3)
	checkAppend(t, p, fromProducer(7, 0, 0, "a", "b"), 0)
	checkAppend(t, p, fromProducer(7, 0, 2, "c"), 3)
	checkOffsets(t, p, 0, 4)
}

func TestRepeatedBatchIsStoredOnceAfterARestart(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir)
	checkAppend(t, createTopic(t, s, "orders", 1).Partitions[0], fromProducer(7, 0, 0, "a"), 0)
	closeStore(t, s)
	topic, _ := openStore(t, dir).Topic("orders")
	checkAppend(t, topic.Partitions[0], fromProducer(7, 0, 0, "a"), 0)
	checkAppend(t, topic.Partitions[0], fromProducer(7, 0, 1, "b"), 1)
}

func TestRepeatedBatchIsFlushedAfterARestart(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir)
	checkAppend(t, createTopic(t, s, "orders", 1).Partitions[0], fromProducer(7, 0, 0, "a"), 0)
	closeStore(t, s)
	s = openStore(t, dir)
	s.options.Sync = Always
	topic, _ := s.Topic("orders")
	checkAppend(t, topic.Partitions[0], fromProducer(7, 0, 0, "a"), 0)
	if isUnsynced(topic.Partitions[0]) {
		t.Error("batch isn't flushed after the second Append")
	}
}

func TestAppendChecksTheOrderOfAProducer(t *testing.T) {
	p := openPartition(t)
	checkAppend(t, p, fromProducer(7, 1, 0, "a", "b"), 0)
	tests := map[string]struct {
		batch []byte
		want  error
	}{
		"gap":                         {fromProducer(7, 1, 3, "d"), ErrOutOfOrderSequence},
		"part of the last batch":      {fromProducer(7, 1, 1, "b"), ErrOutOfOrderSequence},
		"old epoch":                   {fromProducer(7, 0, 2, "c"), ErrOldProducerEpoch},
		"new epoch without its start": {fromProducer(7, 2, 2, "c"), ErrOutOfOrderSequence},
	}
	for name, test := range tests {
		if _, err := p.Append(test.batch); !errors.Is(err, test.want) {
			t.Errorf("%s: Append = %v, want %v", name, err, test.want)
		}
	}
	checkAppend(t, p, fromProducer(7, 1, 2, "c"), 2)
	checkAppend(t, p, fromProducer(7, 2, 0, "d"), 3)
	checkAppend(t, p, fromProducer(9, 0, 50, "unknown producers can start anywhere"), 4)
}

func TestSequenceStartsOverAfterTheLargest(t *testing.T) {
	p := openPartition(t)
	checkAppend(t, p, fromProducer(7, 0, math.MaxInt32-1, "a", "b", "c"), 0)
	checkAppend(t, p, fromProducer(7, 0, 1, "d"), 3)
	checkAppend(t, p, fromProducer(8, 0, math.MaxInt32, "a"), 4)
	checkAppend(t, p, fromProducer(8, 0, 0, "b"), 5)
}

func TestOnlyTheLastBatchesAreRecognized(t *testing.T) {
	p := openPartition(t)
	for sequence := range int32(6) {
		checkAppend(t, p, fromProducer(7, 0, sequence, "a"), int64(sequence))
	}
	checkAppend(t, p, fromProducer(7, 0, 1, "a"), 1)
	if _, err := p.Append(fromProducer(7, 0, 0, "a")); !errors.Is(err, ErrOutOfOrderSequence) {
		t.Errorf("Append of an older batch = %v, want ErrOutOfOrderSequence", err)
	}
}

func TestInactiveProducersAreForgotten(t *testing.T) {
	s := openStore(t, t.TempDir())
	p := createTopic(t, s, "orders", 1).Partitions[0]
	checkAppend(t, p, fromProducer(7, 0, 0, "a"), 0)
	s.applyRetention()
	checkAppend(t, p, fromProducer(7, 0, 0, "a"), 0)
	s.now = func() time.Time { return time.Now().Add(25 * time.Hour) }
	s.applyRetention()
	if got := len(p.producers); got != 0 {
		t.Errorf("partition remembers %d producers, want none", got)
	}
}
