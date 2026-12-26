package server

import (
	"context"
	"time"

	"github.com/thirathawat/event-broker/internal/protocol"
	"github.com/thirathawat/event-broker/internal/storage"
)

// maxFetchBytes limits the records in a response. It's the default of fetch.max.bytes
// in Kafka.
const maxFetchBytes = 55 << 20

// fetch reads records. If there are fewer than the client wants, it waits for more.
func (s *Server) fetch(ctx context.Context, r *protocol.FetchRequest) (protocol.Message, error) {
	appended := make(chan struct{}, 1)
	for _, topic := range r.Topics {
		for _, p := range topic.Partitions {
			if _, partition, err := s.findPartition(topic.Name, p.Index); err == nil {
				defer partition.Notify(appended)()
			}
		}
	}
	// The limit frees the resources of clients that disconnect meanwhile.
	timeout := time.After(min(time.Duration(r.MaxWaitMs)*time.Millisecond, idleTimeout))
	for {
		response, isReady := s.readRecords(r)
		if isReady {
			return response, nil
		}
		select {
		case <-appended:
		case <-timeout:
			return response, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// readRecords returns the records that are there now. It reports whether waiting for
// more is useless, because there are enough, a limit is reached, or a partition failed.
func (s *Server) readRecords(r *protocol.FetchRequest) (response *protocol.FetchResponse, isReady bool) {
	response = &protocol.FetchResponse{}
	maxBytes := min(int(r.MaxBytes), maxFetchBytes)
	size := 0
	isFull := false // Then, the other partitions aren't read.
	for _, topic := range r.Topics {
		fetched := protocol.FetchedTopic{Name: topic.Name}
		for _, p := range topic.Partitions {
			_, partition, err := s.findPartition(topic.Name, p.Index)
			var records []byte
			var isCut bool
			if err == nil && !isFull {
				records, isCut, err = partition.Read(p.Offset, min(int(p.MaxBytes), maxBytes-size))
			}
			if err != nil {
				fetched.Partitions = append(fetched.Partitions, protocol.FetchedPartition{
					Index:          p.Index,
					Error:          s.errorCode(err),
					HighWatermark:  -1,
					LogStartOffset: -1,
				})
				isReady = true
				continue
			}
			// The first batch of a response can be larger than the limit. Otherwise, a
			// client could never read a large batch.
			if size > 0 && size+len(records) > maxBytes {
				records, isFull = nil, true
			}
			size += len(records)
			isFull = isFull || size > 0 && size >= maxBytes
			isReady = isReady || isCut || isFull
			start, end := partition.Offsets()
			fetched.Partitions = append(fetched.Partitions, protocol.FetchedPartition{
				Index:          p.Index,
				HighWatermark:  end,
				LogStartOffset: start,
				Records:        records,
			})
		}
		response.Topics = append(response.Topics, fetched)
	}
	return response, isReady || size >= int(r.MinBytes)
}

func (s *Server) listOffsets(r *protocol.ListOffsetsRequest) *protocol.ListOffsetsResponse {
	response := &protocol.ListOffsetsResponse{}
	for _, topic := range r.Topics {
		listed := protocol.ListedTopic{Name: topic.Name}
		for _, p := range topic.Partitions {
			found, err := s.findOffset(topic.Name, p)
			if err != nil {
				found = noOffset
			}
			listed.Partitions = append(listed.Partitions, protocol.ListedPartition{
				Index:     p.Index,
				Error:     s.errorCode(err),
				Timestamp: found.Timestamp,
				Offset:    found.Offset,
			})
		}
		response.Topics = append(response.Topics, listed)
	}
	return response
}

// noOffset tells a client that no record matches.
var noOffset = storage.TimedOffset{Offset: -1, Timestamp: -1}

func (s *Server) findOffset(topic string, p protocol.ListOffsetsPartition) (storage.TimedOffset, error) {
	_, partition, err := s.findPartition(topic, p.Index)
	if err != nil {
		return storage.TimedOffset{}, err
	}
	start, end := partition.Offsets()
	switch {
	case p.Timestamp == protocol.EarliestTimestamp:
		return storage.TimedOffset{Offset: start, Timestamp: -1}, nil
	case p.Timestamp == protocol.LatestTimestamp:
		return storage.TimedOffset{Offset: end, Timestamp: -1}, nil
	case p.Timestamp < 0:
		return storage.TimedOffset{}, errTimestamp
	}
	found, ok, err := partition.OffsetForTime(p.Timestamp)
	if err == nil && !ok {
		return noOffset, nil
	}
	return found, err
}
