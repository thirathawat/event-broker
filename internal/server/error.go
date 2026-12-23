package server

import (
	"errors"

	"github.com/thirathawat/event-broker/internal/group"
	"github.com/thirathawat/event-broker/internal/protocol"
	"github.com/thirathawat/event-broker/internal/storage"
)

// Errors about features that the broker doesn't have.
var (
	errTransactions = errors.New("transactions are not supported")
	errReplication  = errors.New("replication factor must be 1, because there is only one broker")
	errAssignments  = errors.New("replica assignments are not supported")
	errConfigs      = errors.New("topic configs are not supported")
)

// Errors about requests that don't make sense.
var (
	errDuplicateTopic = errors.New("topic is in the request more than once")
	errAcks           = errors.New("acks must be -1, 0, or 1")
	errTimestamp      = errors.New("unknown special timestamp")
)

var errorCodes = []struct {
	err  error
	code protocol.ErrorCode
}{
	{errTransactions, protocol.InvalidRequest},
	{errReplication, protocol.InvalidReplication},
	{errAssignments, protocol.InvalidAssignment},
	{errConfigs, protocol.InvalidConfig},
	{errDuplicateTopic, protocol.InvalidRequest},
	{errAcks, protocol.InvalidRequiredAcks},
	{errTimestamp, protocol.InvalidRequest},

	{storage.ErrUnknownTopic, protocol.UnknownTopicOrPartition},
	{storage.ErrTopicExists, protocol.TopicAlreadyExists},
	{storage.ErrInvalidName, protocol.InvalidTopic},
	{storage.ErrInvalidPartitions, protocol.InvalidPartitions},
	{storage.ErrOffsetOutOfRange, protocol.OffsetOutOfRange},
	{storage.ErrCorruptBatch, protocol.CorruptMessage},
	{storage.ErrInvalidBatch, protocol.InvalidRecord},
	{storage.ErrBatchTooLarge, protocol.MessageTooLarge},
	{storage.ErrOutOfOrderSequence, protocol.OutOfOrderSequence},
	{storage.ErrOldProducerEpoch, protocol.InvalidProducerEpoch},

	{group.ErrInvalidGroupID, protocol.InvalidGroupID},
	{group.ErrInvalidSessionTimeout, protocol.InvalidSessionTimeout},
	{group.ErrInconsistentProtocol, protocol.InconsistentProtocol},
	{group.ErrUnknownMember, protocol.UnknownMemberID},
	{group.ErrIllegalGeneration, protocol.IllegalGeneration},
	{group.ErrRebalancing, protocol.RebalanceInProgress},
}

// describe returns the code and the message of an error for a client. The details of
// an unexpected error are only in the log.
func (s *Server) describe(err error) (protocol.ErrorCode, *string) {
	if err == nil {
		return protocol.NoError, nil
	}
	for _, known := range errorCodes {
		if errors.Is(err, known.err) {
			return known.code, new(err.Error())
		}
	}
	s.logger.Error("answer request", "error", err)
	return protocol.StorageError, new("storage error, see the log of the broker")
}

func (s *Server) errorCode(err error) protocol.ErrorCode {
	code, _ := s.describe(err)
	return code
}
