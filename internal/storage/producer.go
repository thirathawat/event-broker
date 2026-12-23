package storage

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"time"
)

// Errors about batches from producers with an identity.
var (
	ErrOutOfOrderSequence = errors.New("record batch is out of order")
	ErrOldProducerEpoch   = errors.New("producer has a newer epoch")
)

const (
	// noProducerID marks batches from producers without an identity.
	noProducerID = -1
	// rememberedBatches is how many batches a producer can have in flight at most.
	rememberedBatches = 5
	// producerLifetime is the default of producer.id.expiration.ms in Kafka.
	producerLifetime = 24 * time.Hour
)

// producerBatch tells who made a batch, and its place among the records of that
// producer in the partition.
type producerBatch struct {
	id       int64
	epoch    int16
	sequence int32 // Of the first record.
	count    int32
}

// nextSequence returns the sequence number after the batch. After the largest number
// comes 0.
func (b producerBatch) nextSequence() int32 {
	return int32((int64(b.sequence) + int64(b.count)) & math.MaxInt32)
}

// producers has the last batches of the producers of a partition. With them, a
// producer can send a batch again when it doesn't know whether the first try worked.
type producers map[int64]*producer

type producer struct {
	lastSeen time.Time
	// batches are the last ones. There is at least one.
	batches []storedBatch
}

type storedBatch struct {
	producerBatch
	offset int64
}

// find returns the offset of b if it's stored already. It fails if b can't follow the
// stored batches.
func (p producers) find(b producerBatch) (offset int64, stored bool, err error) {
	known, ok := p[b.id]
	if !ok {
		return 0, false, nil
	}
	last := known.batches[len(known.batches)-1]
	switch {
	case b.epoch < last.epoch:
		return 0, false, fmt.Errorf("%w: %d instead of %d", ErrOldProducerEpoch, last.epoch, b.epoch)
	case b.epoch > last.epoch:
		if b.sequence != 0 {
			return 0, false, fmt.Errorf("%w: a new epoch starts with %d", ErrOutOfOrderSequence, b.sequence)
		}
		return 0, false, nil
	}
	i := slices.IndexFunc(known.batches, func(s storedBatch) bool { return s.producerBatch == b })
	if i >= 0 {
		return known.batches[i].offset, true, nil
	}
	if b.sequence != last.nextSequence() {
		return 0, false, fmt.Errorf("%w: got %d, want %d", ErrOutOfOrderSequence, b.sequence, last.nextSequence())
	}
	return 0, false, nil
}

// remember adds a batch after it was stored at offset.
func (p producers) remember(b producerBatch, offset int64, now time.Time) {
	if b.id == noProducerID {
		return
	}
	known, ok := p[b.id]
	if !ok {
		known = &producer{}
		p[b.id] = known
	}
	if len(known.batches) == rememberedBatches {
		known.batches = slices.Delete(known.batches, 0, 1)
	}
	known.batches = append(known.batches, storedBatch{producerBatch: b, offset: offset})
	known.lastSeen = now
}

// forgetInactive frees the memory of producers that stopped long ago.
func (p producers) forgetInactive(now time.Time) {
	for id, known := range p {
		if now.Sub(known.lastSeen) > producerLifetime {
			delete(p, id)
		}
	}
}
