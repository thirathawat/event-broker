package storage

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrOffsetOutOfRange means that a partition doesn't have an offset, because it's
// already deleted or not written yet.
var ErrOffsetOutOfRange = errors.New("offset is out of range")

// Partition is an ordered log of records. It's safe for concurrent use. After its
// topic is deleted, Append and the methods that read records return [ErrUnknownTopic].
type Partition struct {
	store *Store

	// syncMu keeps files open while flush uses them. Lock it before mu.
	syncMu sync.Mutex

	mu        sync.RWMutex
	log       *segmentLog
	producers producers
	watchers  map[chan<- struct{}]struct{}
	unsynced  bool
	closed    bool
}

func newPartition(s *Store, log *segmentLog, known producers) *Partition {
	return &Partition{store: s, log: log, producers: known, watchers: map[chan<- struct{}]struct{}{}}
}

// Offsets returns the offset of the first record, and the one that the next record
// gets.
func (p *Partition) Offsets() (start, end int64) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.log.startOffset(), p.log.nextOffset()
}

// Append adds a record batch, and returns the offset of its first record. It sets that
// offset in b. If the same batch of a producer with an identity is among its last
// ones, Append only returns the offset from the first time.
func (p *Partition) Append(b []byte) (int64, error) {
	if len(b) > MaxBatchSize {
		return 0, fmt.Errorf("%w: %d bytes", ErrBatchTooLarge, len(b))
	}
	h, err := parseBatch(b)
	if err != nil {
		return 0, err
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.store.failure(); err != nil {
		return 0, err
	}
	if p.closed {
		return 0, ErrUnknownTopic
	}
	offset, stored, err := p.producers.find(h.producer)
	if err != nil {
		return 0, err
	}
	if stored {
		// After a restart, the first try might not be flushed yet.
		return offset, p.syncIfAlways()
	}
	now := p.store.now()
	if p.log.needsRoll(h.size, now, p.store.options.Retention) {
		if err := p.roll(); err != nil {
			return 0, err
		}
	}
	h.offset = p.log.nextOffset()
	placeBatch(b, h.offset)
	if err := p.write(b); err != nil {
		return 0, err
	}
	p.log.add(h, now)
	p.producers.remember(h.producer, h.offset, now)
	for c := range p.watchers {
		select {
		case c <- struct{}{}:
		default:
		}
	}
	return h.offset, nil
}

// write writes a batch and flushes it if the sync policy says so. After an error, the
// end of the file is unknown, so the store fails.
func (p *Partition) write(b []byte) error {
	if err := p.log.write(b); err != nil {
		p.store.fail(err)
		return err
	}
	p.unsynced = true
	return p.syncIfAlways()
}

// syncIfAlways flushes the active segment if a client has to wait for that.
func (p *Partition) syncIfAlways() error {
	if p.unsynced && p.store.options.Sync == Always {
		return p.syncActive()
	}
	return nil
}

// roll starts a new segment. It always flushes the old one, because a flush in the
// background might not be complete. The caller holds mu.
func (p *Partition) roll() error {
	if err := p.syncActive(); err != nil {
		return err
	}
	if err := p.log.roll(); err != nil {
		p.store.fail(err)
		return err
	}
	return nil
}

// syncActive flushes the active segment. The caller holds mu.
func (p *Partition) syncActive() error {
	if err := p.store.failure(); err != nil {
		return err
	}
	if err := p.log.active().file.Sync(); err != nil {
		p.store.fail(err)
		return err
	}
	p.unsynced = false
	return nil
}

// flush is like syncActive, but lets clients use the partition meanwhile.
func (p *Partition) flush() {
	p.syncMu.Lock()
	defer p.syncMu.Unlock()
	p.mu.Lock()
	file := p.log.active().file
	needed := p.unsynced && !p.closed
	p.unsynced = false
	p.mu.Unlock()
	if !needed {
		return
	}
	if err := file.Sync(); err != nil {
		p.store.fail(err)
	}
}

// Read returns whole record batches from the one with offset on. They have at most
// maxBytes, except that the first one is always there. The result is empty if offset
// is the one that the next record gets. Read reports whether there are more batches
// after the result.
func (p *Partition) Read(offset int64, maxBytes int) (batches []byte, more bool, err error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		return nil, false, ErrUnknownTopic
	}
	start, end := p.log.startOffset(), p.log.nextOffset()
	if offset < start || offset > end {
		return nil, false, fmt.Errorf("%w: %d is not from %d to %d", ErrOffsetOutOfRange, offset, start, end)
	}
	if offset == end {
		return nil, false, nil
	}
	return p.log.read(offset, maxBytes)
}

// TimedOffset is an offset with the time of the records there, in milliseconds since
// the Unix epoch.
type TimedOffset struct {
	Offset    int64
	Timestamp int64
}

// OffsetForTime returns the start of the first batch that has a record at or after
// timestamp. Its first records can be older. The timestamp in the result is the newest
// one of the batch.
func (p *Partition) OffsetForTime(timestamp int64) (offset TimedOffset, ok bool, err error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		return TimedOffset{}, false, ErrUnknownTopic
	}
	h, ok, err := p.log.findTimestamp(timestamp)
	if err != nil || !ok {
		return TimedOffset{}, false, err
	}
	return TimedOffset{Offset: h.offset, Timestamp: h.maxTimestamp}, true, nil
}

// Notify sends to c after every append until the caller calls stop. It doesn't wait for
// a receiver, so c needs a buffer to keep a notification while the receiver is busy.
func (p *Partition) Notify(c chan<- struct{}) (stop func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.watchers[c] = struct{}{}
	return func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		delete(p.watchers, c)
	}
}

// applyRetention deletes the segments whose records are all older than the retention,
// and forgets inactive producers.
func (p *Partition) applyRetention(now time.Time) error {
	p.syncMu.Lock()
	defer p.syncMu.Unlock()
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	if err := p.store.failure(); err != nil {
		return err
	}
	p.producers.forgetInactive(now)
	retention := p.store.options.Retention
	if retention == 0 {
		return nil
	}
	for p.log.expired(now.Add(-retention)) {
		if len(p.log.segments) == 1 {
			if err := p.roll(); err != nil {
				return err
			}
		}
		if err := p.log.deleteOldest(); err != nil {
			p.store.fail(err)
			return err
		}
	}
	return nil
}

// close flushes and closes the files. After the store failed, it only closes them.
func (p *Partition) close() error {
	p.syncMu.Lock()
	defer p.syncMu.Unlock()
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	var err error
	if p.unsynced && p.store.failure() == nil {
		err = p.syncActive()
	}
	return errors.Join(err, p.log.close())
}
