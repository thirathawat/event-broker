package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

// Errors about record batches from clients.
var (
	ErrCorruptBatch  = errors.New("corrupt record batch")
	ErrInvalidBatch  = errors.New("invalid record batch")
	ErrBatchTooLarge = errors.New("record batch is too large")
)

// MaxBatchSize is the size limit of a record batch in bytes. It's the default of
// message.max.bytes in Kafka.
const MaxBatchSize = 1<<20 + 12

// Positions of the fields of a record batch in the format of Kafka. Files have the
// same format. The offset and the leader epoch aren't part of the checksum.
const (
	batchOffsetAt        = 0
	batchSizeAt          = 8
	batchLeaderEpochAt   = 12
	batchVersionAt       = 16
	batchChecksumAt      = 17
	batchAttributesAt    = 21
	batchLastOffsetAt    = 23 // Relative to the offset of the batch.
	batchMaxTimestampAt  = 35
	batchProducerIDAt    = 43
	batchProducerEpochAt = 51
	batchSequenceAt      = 53
	batchCountAt         = 57
	batchHeaderSize      = 61

	// batchSizeEnd is where the bytes start that the size field counts.
	batchSizeEnd = 12
)

const (
	batchVersion             = 2
	transactionalAttribute   = 1 << 4
	controlAttribute         = 1 << 5
	unsupportedBatchFeatures = transactionalAttribute | controlAttribute
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// batchHeader has the properties of a record batch. The records themselves can be
// compressed, so the broker doesn't read them.
type batchHeader struct {
	offset       int64
	size         int64 // Of the whole batch in bytes.
	count        int64 // Number of records.
	maxTimestamp int64 // Milliseconds since the Unix epoch.
	producer     producerBatch
}

func (h batchHeader) nextOffset() int64 { return h.offset + h.count }

// readBatchHeader reads the header at the start of b, without a check of its values.
// The caller makes sure that b has at least batchHeaderSize bytes.
func readBatchHeader(b []byte) batchHeader {
	return batchHeader{
		offset:       int64(binary.BigEndian.Uint64(b[batchOffsetAt:])),
		size:         batchSizeEnd + int64(int32(binary.BigEndian.Uint32(b[batchSizeAt:]))),
		count:        int64(int32(binary.BigEndian.Uint32(b[batchCountAt:]))),
		maxTimestamp: int64(binary.BigEndian.Uint64(b[batchMaxTimestampAt:])),
		producer: producerBatch{
			id:       int64(binary.BigEndian.Uint64(b[batchProducerIDAt:])),
			epoch:    int16(binary.BigEndian.Uint16(b[batchProducerEpochAt:])),
			sequence: int32(binary.BigEndian.Uint32(b[batchSequenceAt:])),
			count:    int32(binary.BigEndian.Uint32(b[batchCountAt:])),
		},
	}
}

// parseBatch checks that b is exactly one record batch, and returns its header.
func parseBatch(b []byte) (batchHeader, error) {
	if len(b) < batchHeaderSize {
		return batchHeader{}, fmt.Errorf("%w: %d bytes", ErrCorruptBatch, len(b))
	}
	if version := b[batchVersionAt]; version != batchVersion {
		return batchHeader{}, fmt.Errorf("%w: format version %d", ErrInvalidBatch, version)
	}
	h := readBatchHeader(b)
	if h.size < batchHeaderSize || h.size > int64(len(b)) {
		return batchHeader{}, fmt.Errorf("%w: size %d in %d bytes", ErrCorruptBatch, h.size, len(b))
	}
	if h.size < int64(len(b)) {
		return batchHeader{}, fmt.Errorf("%w: more than one batch", ErrInvalidBatch)
	}
	if crc32.Checksum(b[batchAttributesAt:], castagnoli) != binary.BigEndian.Uint32(b[batchChecksumAt:]) {
		return batchHeader{}, fmt.Errorf("%w: wrong checksum", ErrCorruptBatch)
	}
	if binary.BigEndian.Uint16(b[batchAttributesAt:])&unsupportedBatchFeatures != 0 {
		return batchHeader{}, fmt.Errorf("%w: transactions are not supported", ErrInvalidBatch)
	}
	lastOffset := int64(int32(binary.BigEndian.Uint32(b[batchLastOffsetAt:])))
	if h.count < 1 || lastOffset != h.count-1 {
		return batchHeader{}, fmt.Errorf("%w: %d records up to relative offset %d", ErrInvalidBatch, h.count, lastOffset)
	}
	return h, nil
}

// placeBatch sets the offset of a batch, and clears its leader epoch.
func placeBatch(b []byte, offset int64) {
	binary.BigEndian.PutUint64(b[batchOffsetAt:], uint64(offset))
	binary.BigEndian.PutUint32(b[batchLeaderEpochAt:], 0)
}

// wholeBatches returns the part of b that has complete batches.
func wholeBatches(b []byte) []byte {
	var end int64
	for int64(len(b))-end >= batchHeaderSize {
		size := readBatchHeader(b[end:]).size
		if size < batchHeaderSize || size > int64(len(b))-end {
			break
		}
		end += size
	}
	return b[:end]
}
