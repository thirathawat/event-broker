package protocol

// ErrorCode is the result of an operation in a response.
type ErrorCode int16

// The error codes that the broker uses.
const (
	NoError                 ErrorCode = 0
	OffsetOutOfRange        ErrorCode = 1
	CorruptMessage          ErrorCode = 2
	UnknownTopicOrPartition ErrorCode = 3
	MessageTooLarge         ErrorCode = 10
	OffsetMetadataTooLarge  ErrorCode = 12
	InvalidTopic            ErrorCode = 17
	InvalidRequiredAcks     ErrorCode = 21
	IllegalGeneration       ErrorCode = 22
	InconsistentProtocol    ErrorCode = 23
	InvalidGroupID          ErrorCode = 24
	UnknownMemberID         ErrorCode = 25
	InvalidSessionTimeout   ErrorCode = 26
	RebalanceInProgress     ErrorCode = 27
	UnsupportedVersion      ErrorCode = 35
	TopicAlreadyExists      ErrorCode = 36
	InvalidPartitions       ErrorCode = 37
	InvalidReplication      ErrorCode = 38
	InvalidAssignment       ErrorCode = 39
	InvalidConfig           ErrorCode = 40
	InvalidRequest          ErrorCode = 42
	OutOfOrderSequence      ErrorCode = 45
	InvalidProducerEpoch    ErrorCode = 47
	StorageError            ErrorCode = 56
	InvalidRecord           ErrorCode = 87
)
