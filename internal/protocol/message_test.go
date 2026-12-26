package protocol

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"testing"
)

// messages has an example of every message with the values in testdata/messages.json.
var messages = map[string]Message{
	"ProduceRequest": &ProduceRequest{
		TransactionalID: new("tx"),
		Acks:            -1,
		Topics:          []ProduceTopic{{Name: "orders", Partitions: []ProducePartition{{Index: 2, Records: []byte{1, 2, 3}}}}},
	},
	"ProduceResponse": &ProduceResponse{
		Topics: []ProducedTopic{{
			Name: "orders",
			Partitions: []ProducedPartition{
				{Index: 2, Error: MessageTooLarge, BaseOffset: 77, LogStartOffset: 5, ErrorMessage: new("too large")},
			},
		}},
	},
	"FetchRequest": &FetchRequest{
		MaxWaitMs: 500,
		MinBytes:  1,
		MaxBytes:  1000,
		Topics:    []FetchTopic{{Name: "orders", Partitions: []FetchPartition{{Index: 2, Offset: 77, MaxBytes: 900}}}},
	},
	"FetchResponse": &FetchResponse{
		Topics: []FetchedTopic{{
			Name: "orders",
			Partitions: []FetchedPartition{
				{Index: 2, Error: OffsetOutOfRange, HighWatermark: 80, LogStartOffset: 5, Records: []byte{1, 2, 3}},
			},
		}},
	},
	"ListOffsetsRequest": &ListOffsetsRequest{
		Topics: []ListOffsetsTopic{{Name: "orders", Partitions: []ListOffsetsPartition{{Index: 2, Timestamp: EarliestTimestamp}}}},
	},
	"ListOffsetsResponse": &ListOffsetsResponse{
		Topics: []ListedTopic{{
			Name: "orders",
			Partitions: []ListedPartition{
				{Index: 2, Error: UnknownTopicOrPartition, Timestamp: 1700000000000, Offset: 77},
			},
		}},
	},
	"MetadataRequest": &MetadataRequest{Topics: []string{"orders"}, AllowTopicCreation: true},
	"MetadataResponse": &MetadataResponse{
		Broker:    Broker{ID: 1, Host: "broker.example", Port: 9092},
		ClusterID: "cluster",
		Topics:    []TopicMetadata{{Error: UnknownTopicOrPartition, Name: "orders", Partitions: []int32{2}}},
	},
	"OffsetCommitRequest": &OffsetCommitRequest{
		GroupID:    "g",
		Generation: 4,
		MemberID:   "m",
		Topics: []OffsetCommitTopic{{
			Name: "orders",
			Partitions: []OffsetCommitPartition{
				{Index: 2, Offset: 77, LeaderEpoch: -1, Metadata: new("note")},
			},
		}},
	},
	"OffsetCommitResponse": &OffsetCommitResponse{
		Topics: []CommittedTopic{{Name: "orders", Partitions: []CommittedPartition{{Index: 2, Error: UnknownMemberID}}}},
	},
	"OffsetFetchRequest": &OffsetFetchRequest{
		GroupID: "g",
		Topics:  []OffsetFetchTopic{{Name: "orders", Partitions: []int32{2, 3}}},
	},
	"OffsetFetchResponse": &OffsetFetchResponse{
		Topics: []FetchedOffsetsTopic{{
			Name: "orders",
			Partitions: []FetchedOffset{
				{Index: 2, Offset: 77, LeaderEpoch: -1, Metadata: new("note"), Error: UnknownTopicOrPartition},
			},
		}},
		Error: InvalidGroupID,
	},
	"FindCoordinatorRequest": &FindCoordinatorRequest{Key: "g", KeyType: TransactionCoordinator},
	"FindCoordinatorResponse": &FindCoordinatorResponse{
		Error:        InvalidRequest,
		ErrorMessage: new("no"),
		Broker:       Broker{ID: 1, Host: "broker.example", Port: 9092},
	},
	"JoinGroupRequest": &JoinGroupRequest{
		GroupID:            "g",
		SessionTimeoutMs:   10_000,
		RebalanceTimeoutMs: 60_000,
		MemberID:           "m",
		ProtocolType:       "consumer",
		Protocols:          []GroupProtocol{{Name: "range", Metadata: []byte{1, 2}}},
	},
	"JoinGroupResponse": &JoinGroupResponse{
		Error:      UnknownMemberID,
		Generation: 4,
		Protocol:   "range",
		LeaderID:   "m",
		MemberID:   "m",
		Members:    []GroupMember{{ID: "m", Metadata: []byte{1, 2}}},
	},
	"HeartbeatRequest":   &HeartbeatRequest{GroupID: "g", Generation: 4, MemberID: "m"},
	"HeartbeatResponse":  &HeartbeatResponse{Error: RebalanceInProgress},
	"LeaveGroupRequest":  &LeaveGroupRequest{GroupID: "g", MemberID: "m"},
	"LeaveGroupResponse": &LeaveGroupResponse{Error: UnknownMemberID},
	"SyncGroupRequest": &SyncGroupRequest{
		GroupID:     "g",
		Generation:  4,
		MemberID:    "m",
		Assignments: []GroupAssignment{{MemberID: "m", Assignment: []byte{3, 4}}},
	},
	"SyncGroupResponse": &SyncGroupResponse{Error: RebalanceInProgress, Assignment: []byte{3, 4}},
	"ApiVersionsResponse": &APIVersionsResponse{
		Error: UnsupportedVersion,
		APIs:  []APIVersions{{Key: APIVersionsKey, Min: 0, Max: 3}},
	},
	"CreateTopicsRequest": &CreateTopicsRequest{
		Topics: []NewTopic{{
			Name:              "orders",
			Partitions:        3,
			ReplicationFactor: 1,
			Assignments:       []ReplicaAssignment{{Partition: 0, Brokers: []int32{1}}},
			Configs:           []TopicConfig{{Name: "retention.ms", Value: new("5")}},
		}},
		ValidateOnly: true,
	},
	"CreateTopicsResponse": &CreateTopicsResponse{
		Topics: []CreatedTopic{{Name: "orders", Error: TopicAlreadyExists, ErrorMessage: new("exists")}},
	},
	"DeleteTopicsRequest":    &DeleteTopicsRequest{Names: []string{"orders"}},
	"DeleteTopicsResponse":   &DeleteTopicsResponse{Topics: []DeletedTopic{{Name: "orders", Error: UnknownTopicOrPartition}}},
	"InitProducerIdRequest":  &InitProducerIDRequest{TransactionalID: new("tx")},
	"InitProducerIdResponse": &InitProducerIDResponse{Error: InvalidRequest, ProducerID: 1000},
}

// TestMessageBytes compares messages with testdata/messages.json. Its bytes come from
// a separate encoder that follows the message schemas in Apache Kafka 4.4.0.
func TestMessageBytes(t *testing.T) {
	encoded := readEncodedMessages(t)
	for name, message := range messages {
		versions := encoded[name]
		if len(versions) == 0 {
			t.Errorf("messages.json has 0 versions of %s, want at least 1", name)
		}
		newest := int16(0)
		for version, want := range versions {
			newest = max(newest, version)
			t.Run(fmt.Sprintf("%s/%d", name, version), func(t *testing.T) {
				if got := hex.EncodeToString(encode(message, version)); got != want {
					t.Errorf("encode = %s, want %s", got, want)
				}
				decoded := decodeHex(t, message, version, want)
				if got := hex.EncodeToString(encode(decoded, version)); got != want {
					t.Errorf("encode after decode = %s, want %s", got, want)
				}
			})
		}
		if got := decodeHex(t, message, newest, versions[newest]); !reflect.DeepEqual(got, message) {
			t.Errorf("decode %s version %d = %+v, want %+v", name, newest, got, message)
		}
	}
}

// readEncodedMessages returns the messages as hexadecimal text by name and version.
func readEncodedMessages(t *testing.T) map[string]map[int16]string {
	t.Helper()
	content, err := os.ReadFile("testdata/messages.json")
	if err != nil {
		t.Fatal(err)
	}
	var encoded map[string]map[int16]string
	if err := json.Unmarshal(content, &encoded); err != nil {
		t.Fatal(err)
	}
	return encoded
}

func decodeHex(t *testing.T, example Message, version int16, text string) Message {
	t.Helper()
	b, err := hex.DecodeString(text)
	if err != nil {
		t.Fatal(err)
	}
	message := reflect.New(reflect.TypeOf(example).Elem()).Interface().(Message)
	if err := decode(b, message, version); err != nil {
		t.Fatalf("decode %T version %d: %v", message, version, err)
	}
	return message
}
