package protocol

import "slices"

// APIKey is the kind of a request.
type APIKey int16

// The kinds of requests that the broker answers.
const (
	ProduceKey         APIKey = 0
	FetchKey           APIKey = 1
	ListOffsetsKey     APIKey = 2
	MetadataKey        APIKey = 3
	OffsetCommitKey    APIKey = 8
	OffsetFetchKey     APIKey = 9
	FindCoordinatorKey APIKey = 10
	JoinGroupKey       APIKey = 11
	HeartbeatKey       APIKey = 12
	LeaveGroupKey      APIKey = 13
	SyncGroupKey       APIKey = 14
	APIVersionsKey     APIKey = 18
	CreateTopicsKey    APIKey = 19
	DeleteTopicsKey    APIKey = 20
	InitProducerIDKey  APIKey = 22
)

// supportedAPIs has the versions that Apache Kafka 4.4 also has, up to the last one
// without the flexible encoding. The group APIs stop before static membership.
var supportedAPIs = []APIVersions{
	{Key: ProduceKey, Min: 3, Max: 8},
	{Key: FetchKey, Min: 4, Max: 11},
	{Key: ListOffsetsKey, Min: 1, Max: 5},
	{Key: MetadataKey, Min: 0, Max: 8},
	{Key: OffsetCommitKey, Min: 2, Max: 6},
	{Key: OffsetFetchKey, Min: 1, Max: 5},
	{Key: FindCoordinatorKey, Min: 0, Max: 2},
	{Key: JoinGroupKey, Min: 0, Max: 4},
	{Key: HeartbeatKey, Min: 0, Max: 2},
	{Key: LeaveGroupKey, Min: 0, Max: 2},
	{Key: SyncGroupKey, Min: 0, Max: 2},
	{Key: APIVersionsKey, Min: 0, Max: 3},
	{Key: CreateTopicsKey, Min: 2, Max: 4},
	{Key: DeleteTopicsKey, Min: 1, Max: 3},
	{Key: InitProducerIDKey, Min: 0, Max: 1},
}

// AdvertisedAPIs returns the versions to tell clients. They are the ones that
// [ParseRequest] reads, but those of Produce start at 0. Otherwise, older versions of
// librdkafka, such as 2.11, don't compress records. Kafka does the same.
func AdvertisedAPIs() []APIVersions {
	apis := slices.Clone(supportedAPIs)
	for i := range apis {
		if apis[i].Key == ProduceKey {
			apis[i].Min = 0
		}
	}
	return apis
}

func isSupported(key APIKey, version int16) bool {
	for _, api := range supportedAPIs {
		if api.Key == key {
			return api.Min <= version && version <= api.Max
		}
	}
	return false
}

// newRequest returns an empty request of a supported kind.
func newRequest(key APIKey) Message {
	switch key {
	case ProduceKey:
		return &ProduceRequest{}
	case FetchKey:
		return &FetchRequest{}
	case ListOffsetsKey:
		return &ListOffsetsRequest{}
	case MetadataKey:
		return &MetadataRequest{}
	case OffsetCommitKey:
		return &OffsetCommitRequest{}
	case OffsetFetchKey:
		return &OffsetFetchRequest{}
	case FindCoordinatorKey:
		return &FindCoordinatorRequest{}
	case JoinGroupKey:
		return &JoinGroupRequest{}
	case HeartbeatKey:
		return &HeartbeatRequest{}
	case LeaveGroupKey:
		return &LeaveGroupRequest{}
	case SyncGroupKey:
		return &SyncGroupRequest{}
	case APIVersionsKey:
		return &APIVersionsRequest{}
	case CreateTopicsKey:
		return &CreateTopicsRequest{}
	case DeleteTopicsKey:
		return &DeleteTopicsRequest{}
	case InitProducerIDKey:
		return &InitProducerIDRequest{}
	}
	panic("no request type for a supported API")
}
