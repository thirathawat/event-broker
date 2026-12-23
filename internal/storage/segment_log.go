package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/thirathawat/event-broker/internal/atomicfile"
)

// segmentLog is the sequence of segments of a partition. Batches go to the last one,
// the active segment. All others are flushed to disk and don't change. There is always
// an active segment, because its name keeps the next offset when no records are left.
type segmentLog struct {
	dir         string
	segmentSize int64
	segments    []*segment
}

// defaultSegmentSize is the default of log.segment.bytes in Kafka.
const defaultSegmentSize = 1 << 30

// createSegmentLog creates dir with an empty log. The caller has to sync the parent
// directory.
func createSegmentLog(dir string) (*segmentLog, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	first, err := createSegment(dir, 0)
	if err != nil {
		return nil, err
	}
	l := &segmentLog{dir: dir, segmentSize: defaultSegmentSize, segments: []*segment{first}}
	if err := atomicfile.SyncDir(dir); err != nil {
		return nil, errors.Join(err, l.close())
	}
	return l, nil
}

// openSegmentLog reads the log in dir, and passes the header of each batch to visit.
//
// A crash can cut or damage only the end of the active segment, so openSegmentLog
// removes everything from the first damage there on, and returns how many bytes that
// were. Damage in another segment is an error.
func openSegmentLog(dir string, visit func(batchHeader)) (l *segmentLog, removed int64, err error) {
	baseOffsets, err := findSegments(dir)
	if err != nil {
		return nil, 0, err
	}
	l = &segmentLog{dir: dir, segmentSize: defaultSegmentSize}
	defer func() {
		if err != nil {
			err = errors.Join(err, l.close())
		}
	}()
	for i, baseOffset := range baseOffsets {
		path := filepath.Join(dir, segmentName(baseOffset))
		if i > 0 && l.active().nextOffset != baseOffset {
			return l, 0, fmt.Errorf("%s doesn't start at offset %d, where the previous file ends", path, l.active().nextOffset)
		}
		s, err := openSegment(path, baseOffset, visit)
		if s != nil {
			l.segments = append(l.segments, s)
		}
		if errors.Is(err, errDamaged) && i == len(baseOffsets)-1 {
			removed, err = s.removeDamage()
		}
		if err != nil {
			return l, 0, fmt.Errorf("open %s: %w", path, err)
		}
	}
	if len(l.segments) > 1 && l.active().size == 0 {
		// The process before might have stopped after it created the segment. If its name
		// isn't on disk, a power loss would remove the segment with new records.
		if err := atomicfile.SyncDir(dir); err != nil {
			return l, 0, err
		}
	}
	return l, removed, nil
}

// findSegments returns the base offsets of the segments in dir in order. There is at
// least one.
func findSegments(dir string) ([]int64, error) {
	entries, err := os.ReadDir(dir) // Sorted by name, which is also the order of the offsets.
	if err != nil {
		return nil, err
	}
	var baseOffsets []int64
	for _, entry := range entries {
		digits, ok := strings.CutSuffix(entry.Name(), segmentSuffix)
		if !ok {
			continue
		}
		baseOffset, err := strconv.ParseInt(digits, 10, 64)
		if err != nil || segmentName(baseOffset) != entry.Name() {
			return nil, fmt.Errorf("%s has no valid name", filepath.Join(dir, entry.Name()))
		}
		baseOffsets = append(baseOffsets, baseOffset)
	}
	if len(baseOffsets) == 0 {
		return nil, fmt.Errorf("%s has no records file", dir)
	}
	return baseOffsets, nil
}

func (l *segmentLog) active() *segment { return l.segments[len(l.segments)-1] }

func (l *segmentLog) startOffset() int64 { return l.segments[0].baseOffset }
func (l *segmentLog) nextOffset() int64  { return l.active().nextOffset }

// needsRoll reports whether a batch has to go to a new segment. Segments are deleted
// as a whole, so none covers more time than the retention, unless that is 0.
func (l *segmentLog) needsRoll(size int64, now time.Time, retention time.Duration) bool {
	active := l.active()
	if active.size == 0 {
		return false
	}
	return active.size+size > l.segmentSize || retention > 0 && now.Sub(active.started) > retention
}

// roll starts a new active segment. The caller has flushed the current one.
func (l *segmentLog) roll() error {
	next, err := createSegment(l.dir, l.nextOffset())
	if err != nil {
		return err
	}
	if err := atomicfile.SyncDir(l.dir); err != nil {
		return errors.Join(err, next.file.Close())
	}
	l.segments = append(l.segments, next)
	return nil
}

// write writes a batch to the end of the active segment, but doesn't add it yet.
func (l *segmentLog) write(b []byte) error {
	_, err := l.active().file.WriteAt(b, l.active().size)
	return err
}

// add makes the batch from the last write a part of the log.
func (l *segmentLog) add(h batchHeader, now time.Time) {
	active := l.active()
	if active.size == 0 {
		active.started = now
	}
	active.modified = now
	active.add(h)
}

// read is like [segment.read] for any offset in the log.
func (l *segmentLog) read(offset int64, maxBytes int) (batches []byte, more bool, err error) {
	i := sort.Search(len(l.segments), func(i int) bool { return l.segments[i].nextOffset > offset })
	batches, more, err = l.segments[i].read(offset, maxBytes)
	return batches, more || l.segments[i].nextOffset < l.nextOffset(), err
}

// findTimestamp returns the header of the first batch with a record at or after
// timestamp.
func (l *segmentLog) findTimestamp(timestamp int64) (h batchHeader, ok bool, err error) {
	for _, s := range l.segments {
		for i, b := range s.blocks {
			if b.maxTimestamp >= timestamp {
				_, h, err := s.search(i, func(h batchHeader) bool { return h.maxTimestamp >= timestamp })
				return h, err == nil, err
			}
		}
	}
	return batchHeader{}, false, nil
}

// expired reports whether the oldest segment has records, and all of them are older
// than limit.
func (l *segmentLog) expired(limit time.Time) bool {
	oldest := l.segments[0]
	return oldest.size > 0 && oldest.modified.Before(limit)
}

// deleteOldest deletes the oldest segment, which must not be the active one.
func (l *segmentLog) deleteOldest() error {
	oldest := l.segments[0]
	if err := os.Remove(oldest.file.Name()); err != nil {
		return err
	}
	l.segments = l.segments[1:]
	return errors.Join(oldest.file.Close(), atomicfile.SyncDir(l.dir))
}

func (l *segmentLog) close() error {
	var errs []error
	for _, s := range l.segments {
		errs = append(errs, s.file.Close())
	}
	return errors.Join(errs...)
}
