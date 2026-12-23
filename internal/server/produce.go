package server

import (
	"fmt"
	"math/rand/v2"

	"github.com/thirathawat/event-broker/internal/protocol"
)

// initProducerID gives a producer an identity. The IDs are random, so that they are
// unique without a counter on disk.
func (s *Server) initProducerID(r *protocol.InitProducerIDRequest) *protocol.InitProducerIDResponse {
	if r.TransactionalID != nil {
		return &protocol.InitProducerIDResponse{Error: s.errorCode(errTransactions), ProducerID: -1}
	}
	return &protocol.InitProducerIDResponse{ProducerID: rand.Int64()}
}

// noAcks means that the producer wants no response.
const noAcks = 0

func (s *Server) produce(r *protocol.ProduceRequest) (protocol.Message, error) {
	var requestErr error
	switch {
	case r.TransactionalID != nil:
		requestErr = errTransactions
	case r.Acks < -1 || r.Acks > 1:
		requestErr = errAcks
	}
	response := &protocol.ProduceResponse{}
	var firstErr error
	for _, topic := range r.Topics {
		produced := protocol.ProducedTopic{Name: topic.Name}
		for _, p := range topic.Partitions {
			result, err := protocol.ProducedPartition{}, requestErr
			if err == nil {
				result, err = s.appendRecords(topic.Name, p)
			}
			if err != nil {
				result = protocol.ProducedPartition{Index: p.Index, BaseOffset: -1, LogStartOffset: -1}
				result.Error, result.ErrorMessage = s.describe(err)
				if firstErr == nil {
					firstErr = fmt.Errorf("append to partition %d of topic %s: %w", p.Index, topic.Name, err)
				}
			}
			produced.Partitions = append(produced.Partitions, result)
		}
		response.Topics = append(response.Topics, produced)
	}
	if r.Acks == noAcks {
		// The end of the connection is the only sign that the client gets.
		return nil, firstErr
	}
	return response, nil
}

func (s *Server) appendRecords(topic string, p protocol.ProducePartition) (protocol.ProducedPartition, error) {
	_, partition, err := s.findPartition(topic, p.Index)
	if err != nil {
		return protocol.ProducedPartition{}, err
	}
	offset, err := partition.Append(p.Records)
	if err != nil {
		return protocol.ProducedPartition{}, err
	}
	start, _ := partition.Offsets()
	return protocol.ProducedPartition{Index: p.Index, BaseOffset: offset, LogStartOffset: start}, nil
}
