// Package protocol reads and writes the messages of the Kafka protocol.
//
// It has the message versions before the flexible encoding, which every current
// client still speaks. Only ApiVersions also has a flexible version, because
// clients send that one before they know what the broker supports.
package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strings"
	"unicode/utf8"
)

// Message is the body of a request or a response.
type Message interface {
	// fields passes the fields of a version to c in the order of the protocol.
	fields(c *codec, version int16)
}

// codec either appends the fields that it gets to b, or reads them from the start of
// b. That way, a message lists its fields only once. Appending doesn't change the
// message, so connections can share a response. After the first error, a message
// that was read is incomplete.
type codec struct {
	b        []byte
	encoding bool
	err      error
	// elements is the number of array elements read so far.
	elements int
}

// maxElements limits the array elements of a message. In memory, they can take many
// times the bytes that they have in the message.
const maxElements = 1 << 20

func encode(m Message, version int16) []byte {
	c := codec{encoding: true}
	m.fields(&c, version)
	return c.b
}

// decode reads m from all of b. Byte slices in m share the memory of b.
func decode(b []byte, m Message, version int16) error {
	c := codec{b: b}
	m.fields(&c, version)
	if c.err == nil && len(c.b) > 0 {
		c.err = fmt.Errorf("%d extra bytes", len(c.b))
	}
	return c.err
}

var errCut = errors.New("message is cut")

// take returns the next n bytes to read, or nil if there are fewer.
func (c *codec) take(n int) []byte {
	if c.err == nil && n > len(c.b) {
		c.err = errCut
	}
	if c.err != nil {
		return nil
	}
	b := c.b[:n:n]
	c.b = c.b[n:]
	return b
}

func (c *codec) bool(v *bool) {
	var b int8
	if *v {
		b = 1
	}
	c.int8(&b)
	if !c.encoding {
		*v = b != 0
	}
}

func (c *codec) int8(v *int8) {
	if c.encoding {
		c.b = append(c.b, byte(*v))
	} else if b := c.take(1); b != nil {
		*v = int8(b[0])
	}
}

func (c *codec) int16(v *int16) {
	if c.encoding {
		c.b = binary.BigEndian.AppendUint16(c.b, uint16(*v))
	} else if b := c.take(2); b != nil {
		*v = int16(binary.BigEndian.Uint16(b))
	}
}

func (c *codec) int32(v *int32) {
	if c.encoding {
		c.b = binary.BigEndian.AppendUint32(c.b, uint32(*v))
	} else if b := c.take(4); b != nil {
		*v = int32(binary.BigEndian.Uint32(b))
	}
}

func (c *codec) int64(v *int64) {
	if c.encoding {
		c.b = binary.BigEndian.AppendUint64(c.b, uint64(*v))
	} else if b := c.take(8); b != nil {
		*v = int64(binary.BigEndian.Uint64(b))
	}
}

// The unused methods are for fields that the broker has no use for. They write the
// value v, and skip the field when they read.

func (c *codec) unusedInt8(v int8)   { c.int8(&v) }
func (c *codec) unusedInt32(v int32) { c.int32(&v) }
func (c *codec) unusedInt64(v int64) { c.int64(&v) }

func (c *codec) errorCode(v *ErrorCode) { c.int16((*int16)(v)) }

func (c *codec) string(v *string) {
	if c.encoding {
		c.nullableString(&v)
		return
	}
	p := v
	c.nullableString(&p)
	if p == nil {
		c.fail(errors.New("string is null"))
		return
	}
	*v = *p
}

func (c *codec) nullableString(v **string) {
	if c.encoding {
		if *v == nil {
			c.b = binary.BigEndian.AppendUint16(c.b, math.MaxUint16)
			return
		}
		s := truncate(**v)
		c.b = binary.BigEndian.AppendUint16(c.b, uint16(len(s)))
		c.b = append(c.b, s...)
		return
	}
	var size int16
	c.int16(&size)
	if c.err != nil {
		return
	}
	if size == -1 {
		*v = nil
		return
	}
	if size < 0 {
		c.fail(fmt.Errorf("string has the size %d", size))
		return
	}
	s := strings.ToValidUTF8(string(c.take(int(size))), string(utf8.RuneError))
	*v = &s
}

// truncate cuts s to the longest string that the protocol can represent.
func truncate(s string) string {
	if len(s) <= math.MaxInt16 {
		return s
	}
	return strings.ToValidUTF8(s[:math.MaxInt16], "")
}

// bytes reads null as nil and writes nil as an empty field.
func (c *codec) bytes(v *[]byte) {
	size := int32(len(*v))
	c.int32(&size)
	if c.encoding {
		c.b = append(c.b, *v...)
		return
	}
	if size < -1 {
		c.fail(fmt.Errorf("bytes have the size %d", size))
	}
	*v = nil
	if size >= 0 {
		*v = c.take(int(size))
	}
}

// nullableArray passes the elements to element. A null array is nil, and an empty one
// isn't.
func nullableArray[T any](c *codec, v *[]T, element func(*T)) {
	count := int32(len(*v))
	if *v == nil {
		count = -1
	}
	c.int32(&count)
	if c.encoding {
		for i := range *v {
			element(&(*v)[i])
		}
		return
	}
	if count < -1 {
		c.fail(fmt.Errorf("array has the length %d", count))
	}
	if c.err != nil || count == -1 {
		*v = nil
		return
	}
	if int(count) > maxElements-c.elements {
		c.fail(fmt.Errorf("message has more than %d array elements", maxElements))
		return
	}
	c.elements += int(count)
	*v = []T{}
	for range count {
		var e T
		element(&e)
		if c.err != nil {
			return
		}
		*v = append(*v, e)
	}
}

// array is like nullableArray for arrays that are never null.
func array[T any](c *codec, v *[]T, element func(*T)) {
	if c.encoding && *v == nil {
		c.unusedInt32(0)
		return
	}
	nullableArray(c, v, element)
	if *v == nil {
		c.fail(errors.New("array is null"))
	}
}

func (c *codec) fail(err error) {
	if c.err == nil {
		c.err = err
	}
}
