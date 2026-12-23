// Package recordtest makes and reads record batches for tests.
package recordtest

import (
	"encoding/binary"
	"hash/crc32"
	"testing"
)

// Batch is an uncompressed record batch with one record per value.
type Batch struct {
	BaseOffset int64
	// Timestamp is the time of all records, in milliseconds since the Unix epoch.
	Timestamp int64
	// Producer is nil for a producer without an identity.
	Producer *Producer
	Values   []string
}

// Producer identifies a producer and the first record of a batch.
type Producer struct {
	ID       int64
	Epoch    int16
	Sequence int32
}

const (
	sizeAt       = 8
	sizeEnd      = 12 // The size field counts the bytes after it.
	checksumAt   = 17
	attributesAt = 21 // The checksum covers the bytes from here on.
	recordsAt    = 61
)

// Encode returns the bytes of the batch.
func (b Batch) Encode() []byte {
	producer := Producer{ID: -1, Epoch: -1, Sequence: -1}
	if b.Producer != nil {
		producer = *b.Producer
	}
	count := uint32(len(b.Values))
	out := binary.BigEndian.AppendUint64(nil, uint64(b.BaseOffset))
	out = append(out, 0, 0, 0, 0)    // Size.
	out = append(out, 0, 0, 0, 0)    // Leader epoch.
	out = append(out, 2, 0, 0, 0, 0) // Format version and checksum.
	out = append(out, 0, 0)          // Attributes.
	out = binary.BigEndian.AppendUint32(out, count-1)
	out = binary.BigEndian.AppendUint64(out, uint64(b.Timestamp))
	out = binary.BigEndian.AppendUint64(out, uint64(b.Timestamp))
	out = binary.BigEndian.AppendUint64(out, uint64(producer.ID))
	out = binary.BigEndian.AppendUint16(out, uint16(producer.Epoch))
	out = binary.BigEndian.AppendUint32(out, uint32(producer.Sequence))
	out = binary.BigEndian.AppendUint32(out, count)
	for i, value := range b.Values {
		record := []byte{0, 0} // Attributes and time difference.
		record = binary.AppendVarint(record, int64(i))
		record = binary.AppendVarint(record, -1) // No key.
		record = binary.AppendVarint(record, int64(len(value)))
		record = append(record, value...)
		record = binary.AppendVarint(record, 0) // Number of headers.
		out = binary.AppendVarint(out, int64(len(record)))
		out = append(out, record...)
	}
	return Seal(out)
}

// Seal corrects the size and the checksum of a batch after a change to its bytes.
func Seal(batch []byte) []byte {
	binary.BigEndian.PutUint32(batch[sizeAt:], uint32(len(batch)-sizeEnd))
	checksum := crc32.Checksum(batch[attributesAt:], crc32.MakeTable(crc32.Castagnoli))
	binary.BigEndian.PutUint32(batch[checksumAt:], checksum)
	return batch
}

// Record is a record read from a batch.
type Record struct {
	Offset int64
	Value  string
}

// Records reads the records of consecutive batches from [Batch.Encode].
func Records(tb testing.TB, batches []byte) []Record {
	tb.Helper()
	var records []Record
	for len(batches) > 0 {
		if len(batches) < recordsAt {
			tb.Fatalf("batch has %d bytes, want at least %d", len(batches), recordsAt)
		}
		base := int64(binary.BigEndian.Uint64(batches))
		end := sizeEnd + int(binary.BigEndian.Uint32(batches[sizeAt:]))
		if end > len(batches) {
			tb.Fatalf("batch at offset %d has %d bytes, want %d", base, len(batches), end)
		}
		content := batches[recordsAt:end]
		varint := func() int {
			v, n := binary.Varint(content)
			if n <= 0 {
				tb.Fatalf("batch at offset %d has a broken record", base)
			}
			content = content[n:]
			return int(v)
		}
		for len(content) > 0 {
			varint()              // Size.
			content = content[2:] // Attributes and time difference.
			offset := base + int64(varint())
			varint() // Key size.
			size := varint()
			records = append(records, Record{Offset: offset, Value: string(content[:size])})
			content = content[size:]
			varint() // Number of headers.
		}
		batches = batches[end:]
	}
	return records
}
