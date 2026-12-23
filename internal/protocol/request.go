package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// Header identifies a request and its response.
type Header struct {
	Key     APIKey
	Version int16
	// CorrelationID is chosen by the client, and repeated in the response.
	CorrelationID int32
}

// ErrUnsupportedVersion means that the broker doesn't know the kind of a request, or
// its version.
var ErrUnsupportedVersion = errors.New("unsupported version")

// maxFrameSize is the default limit in Kafka, called socket.request.max.bytes.
const maxFrameSize = 100 << 20

// frameSizeLength is the length of the size in front of a message.
const frameSizeLength = 4

// ReadFrame reads the next message from r and returns it without its size. The error
// is [io.EOF] if r ends before the message starts.
func ReadFrame(r io.Reader) ([]byte, error) {
	var prefix [frameSizeLength]byte
	if _, err := io.ReadFull(r, prefix[:]); err != nil {
		return nil, err
	}
	size := binary.BigEndian.Uint32(prefix[:])
	if size > maxFrameSize {
		return nil, fmt.Errorf("message of %d bytes is over the limit of %d", size, maxFrameSize)
	}
	// The buffer grows with the content, so the size alone can't fill the memory.
	var frame bytes.Buffer
	_, err := io.CopyN(&frame, r, int64(size))
	if errors.Is(err, io.EOF) {
		return nil, io.ErrUnexpectedEOF
	}
	return frame.Bytes(), err
}

// ParseRequest reads a request from a frame, which it shares memory with. If the
// error is [ErrUnsupportedVersion], the header is valid.
func ParseRequest(frame []byte) (Header, Message, error) {
	c := codec{b: frame}
	header := Header{}
	c.int16((*int16)(&header.Key))
	c.int16(&header.Version)
	c.int32(&header.CorrelationID)
	if c.err != nil {
		return Header{}, nil, fmt.Errorf("read request header: %w", c.err)
	}
	if !isSupported(header.Key, header.Version) {
		return header, nil, fmt.Errorf("API %d version %d: %w", header.Key, header.Version, ErrUnsupportedVersion)
	}
	var clientID *string
	c.nullableString(&clientID)
	if c.err != nil {
		return Header{}, nil, fmt.Errorf("read client ID: %w", c.err)
	}
	request := newRequest(header.Key)
	if err := decode(c.b, request, header.Version); err != nil {
		return Header{}, nil, fmt.Errorf("read request of API %d version %d: %w", header.Key, header.Version, err)
	}
	return header, request, nil
}

// EncodeRequest returns the frame of a request, with its size.
func EncodeRequest(header Header, request Message) []byte {
	c := codec{encoding: true, b: make([]byte, frameSizeLength)}
	c.int16((*int16)(&header.Key))
	c.int16(&header.Version)
	c.int32(&header.CorrelationID)
	c.nullableString(new(*string))
	request.fields(&c, header.Version)
	return setFrameSize(c.b)
}

// EncodeResponse returns the frame of the response to the request with this header,
// with its size.
func EncodeResponse(header Header, response Message) []byte {
	c := codec{encoding: true, b: make([]byte, frameSizeLength)}
	c.int32(&header.CorrelationID)
	response.fields(&c, header.Version)
	return setFrameSize(c.b)
}

// DecodeResponse reads the response to the request with this header from a frame,
// which it shares memory with.
func DecodeResponse(frame []byte, header Header, response Message) error {
	c := codec{b: frame}
	var correlationID int32
	c.int32(&correlationID)
	if c.err != nil {
		return fmt.Errorf("read response header: %w", c.err)
	}
	if correlationID != header.CorrelationID {
		return fmt.Errorf("response has the correlation ID %d instead of %d", correlationID, header.CorrelationID)
	}
	return decode(c.b, response, header.Version)
}

// setFrameSize writes the size of a message into the space in front of it.
func setFrameSize(frame []byte) []byte {
	binary.BigEndian.PutUint32(frame, uint32(len(frame)-frameSizeLength))
	return frame
}
