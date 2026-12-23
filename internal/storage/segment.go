package storage

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"time"
)

// segment is a file with consecutive record batches of a partition. The name of the
// file is the offset of its first record.
type segment struct {
	file       *os.File
	baseOffset int64
	nextOffset int64
	size       int64
	blocks     []block
	// started is the time of the first append, or zero if that was before a restart.
	started  time.Time
	modified time.Time
}

// block is a part of a segment that starts with a batch. The blocks are an index that
// keeps reads from searching the whole file.
type block struct {
	position     int64
	offset       int64
	maxTimestamp int64
}

// blockSize is the distance between the first and the last batch of a block at most.
const blockSize = 64 << 10

const segmentSuffix = ".log"

func segmentName(baseOffset int64) string {
	return fmt.Sprintf("%020d%s", baseOffset, segmentSuffix)
}

// createSegment creates an empty segment. The caller has to sync dir.
func createSegment(dir string, baseOffset int64) (*segment, error) {
	file, err := os.OpenFile(filepath.Join(dir, segmentName(baseOffset)), os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return nil, err
	}
	return &segment{file: file, baseOffset: baseOffset, nextOffset: baseOffset}, nil
}

// errDamaged means that a segment has bytes that aren't the next batch.
var errDamaged = errors.New("segment is damaged")

// openSegment reads a segment, and passes the header of each batch to visit. If the
// error is errDamaged, the segment has the batches before the damage, and size is
// where it starts.
func openSegment(path string, baseOffset int64, visit func(batchHeader)) (*segment, error) {
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	s := &segment{file: file, baseOffset: baseOffset, nextOffset: baseOffset}
	info, err := file.Stat()
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	s.modified = info.ModTime()
	err = s.load(visit)
	if err != nil && !errors.Is(err, errDamaged) {
		return nil, errors.Join(err, file.Close())
	}
	return s, err
}

func (s *segment) load(visit func(batchHeader)) error {
	r := bufio.NewReaderSize(s.file, MaxBatchSize)
	for {
		b, err := peekBatch(r)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		h, err := parseBatch(b)
		if err != nil {
			return fmt.Errorf("%w at byte %d: %w", errDamaged, s.size, err)
		}
		if h.offset != s.nextOffset {
			return fmt.Errorf("%w at byte %d: offset %d instead of %d", errDamaged, s.size, h.offset, s.nextOffset)
		}
		if _, err := r.Discard(len(b)); err != nil {
			return err
		}
		s.add(h)
		visit(h)
	}
}

// peekBatch returns the bytes of the next batch without a check of their content. The
// error is io.EOF at the end, and errDamaged if there are too few bytes for a batch.
func peekBatch(r *bufio.Reader) ([]byte, error) {
	header, err := r.Peek(batchHeaderSize)
	if errors.Is(err, io.EOF) && len(header) > 0 {
		return nil, fmt.Errorf("%w: cut header", errDamaged)
	}
	if err != nil {
		return nil, err
	}
	size := readBatchHeader(header).size
	if size < batchHeaderSize || size > MaxBatchSize {
		return nil, fmt.Errorf("%w: batch of %d bytes", errDamaged, size)
	}
	b, err := r.Peek(int(size))
	if errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("%w: cut batch", errDamaged)
	}
	return b, err
}

// removeDamage cuts the file after the batches of the segment.
func (s *segment) removeDamage() (removed int64, err error) {
	info, err := s.file.Stat()
	if err != nil {
		return 0, err
	}
	if err := s.file.Truncate(s.size); err != nil {
		return 0, err
	}
	return info.Size() - s.size, s.file.Sync()
}

// add updates the segment for a batch at its end.
func (s *segment) add(h batchHeader) {
	last := len(s.blocks) - 1
	if last < 0 || s.size-s.blocks[last].position >= blockSize {
		s.blocks = append(s.blocks, block{position: s.size, offset: h.offset, maxTimestamp: h.maxTimestamp})
	} else {
		s.blocks[last].maxTimestamp = max(s.blocks[last].maxTimestamp, h.maxTimestamp)
	}
	s.size += h.size
	s.nextOffset = h.nextOffset()
}

// read returns whole batches from the one with offset on. They have at most maxBytes,
// except that the first one is always there. The segment must have the offset. The
// function reports whether the segment has more batches after the result.
func (s *segment) read(offset int64, maxBytes int) (batches []byte, more bool, err error) {
	i := sort.Search(len(s.blocks), func(i int) bool { return s.blocks[i].offset > offset }) - 1
	position, first, err := s.search(i, func(h batchHeader) bool { return h.nextOffset() > offset })
	if err != nil {
		return nil, false, err
	}
	b := make([]byte, min(max(int64(maxBytes), first.size), s.size-position))
	if _, err := s.file.ReadAt(b, position); err != nil {
		return nil, false, err
	}
	batches = wholeBatches(b)
	return batches, position+int64(len(batches)) < s.size, nil
}

// search returns the first batch in a block that matches, and its position in the
// file. The block must have such a batch.
func (s *segment) search(blockIndex int, match func(batchHeader) bool) (int64, batchHeader, error) {
	start := s.blocks[blockIndex].position
	b := make([]byte, min(blockSize+batchHeaderSize, s.size-start))
	if _, err := s.file.ReadAt(b, start); err != nil {
		return 0, batchHeader{}, err
	}
	for at := int64(0); at+batchHeaderSize <= int64(len(b)); {
		h := readBatchHeader(b[at:])
		if h.size < batchHeaderSize || h.size > s.size-start-at {
			break
		}
		if match(h) {
			return start + at, h, nil
		}
		at += h.size
	}
	return 0, batchHeader{}, fmt.Errorf("%s changed on disk", s.file.Name())
}
