package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"maps"
	"math"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
)

func TestReadFrame(t *testing.T) {
	stream := bytes.NewReader([]byte{0, 0, 0, 2, 'h', 'i', 0, 0, 0, 0})
	for _, want := range []string{"hi", ""} {
		if got, err := ReadFrame(stream); err != nil || string(got) != want {
			t.Errorf("ReadFrame = %q, %v, want %q", got, err, want)
		}
	}
	if _, err := ReadFrame(stream); !errors.Is(err, io.EOF) {
		t.Errorf("ReadFrame at the end = %v, want io.EOF", err)
	}
}

func TestReadFrameRejectsBrokenFrames(t *testing.T) {
	tests := map[string][]byte{
		"cut size":      {0, 0},
		"cut content":   {0, 0, 0, 3, 'h', 'i'},
		"no content":    {0, 0, 0, 3},
		"negative size": {0xff, 0xff, 0xff, 0xff},
		"too large":     binary.BigEndian.AppendUint32(nil, maxFrameSize+1),
	}
	for name, input := range tests {
		t.Run(name, func(t *testing.T) {
			if _, err := ReadFrame(bytes.NewReader(input)); err == nil || errors.Is(err, io.EOF) {
				t.Errorf("ReadFrame = %v, want an error other than io.EOF", err)
			}
		})
	}
}

func TestParseRequest(t *testing.T) {
	want := &HeartbeatRequest{GroupID: "g", Generation: 4, MemberID: "m"}
	frame := EncodeRequest(Header{Key: HeartbeatKey, Version: 2, CorrelationID: 7}, want)
	header, request, err := ParseRequest(frame[4:])
	if err != nil {
		t.Fatal(err)
	}
	if wantHeader := (Header{Key: HeartbeatKey, Version: 2, CorrelationID: 7}); header != wantHeader {
		t.Errorf("header = %+v, want %+v", header, wantHeader)
	}
	if !reflect.DeepEqual(request, want) {
		t.Errorf("request = %+v, want %+v", request, want)
	}
}

func TestParseRequestReadsTheClientID(t *testing.T) {
	frame := []byte{0, 12, 0, 0, 0, 0, 0, 7, 0, 3, 'a', 'p', 'p', 0, 1, 'g', 0, 0, 0, 4, 0, 1, 'm'}
	_, request, err := ParseRequest(frame)
	if err != nil {
		t.Fatal(err)
	}
	if want := (&HeartbeatRequest{GroupID: "g", Generation: 4, MemberID: "m"}); !reflect.DeepEqual(request, want) {
		t.Errorf("request = %+v, want %+v", request, want)
	}
}

func TestParseRequestReadsFlexibleAPIVersions(t *testing.T) {
	frame := []byte{0, 18, 0, 3, 0, 0, 0, 7, 0xff, 0xff, 0, 4, 'a', 'p', 'p', 2, '1', 0}
	header, request, err := ParseRequest(frame)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := request.(*APIVersionsRequest); !ok || header.CorrelationID != 7 {
		t.Errorf("ParseRequest = %+v, %T, want an APIVersionsRequest with correlation ID 7", header, request)
	}
}

func TestParseRequestReportsUnsupportedVersions(t *testing.T) {
	tests := map[string]Header{
		"unknown API":     {Key: 999, Version: 0, CorrelationID: 7},
		"version too new": {Key: APIVersionsKey, Version: 4, CorrelationID: 7},
		"version too old": {Key: ProduceKey, Version: 2, CorrelationID: 7},
	}
	for name, want := range tests {
		t.Run(name, func(t *testing.T) {
			frame := EncodeRequest(want, &APIVersionsRequest{})
			got, _, err := ParseRequest(frame[4:])
			if !errors.Is(err, ErrUnsupportedVersion) || got != want {
				t.Errorf("ParseRequest = %+v, %v, want %+v, ErrUnsupportedVersion", got, err, want)
			}
		})
	}
}

func TestParseRequestRejectsBrokenRequests(t *testing.T) {
	heartbeat := []byte{0, 12, 0, 0, 0, 0, 0, 7, 0xff, 0xff}
	metadata := []byte{0, 3, 0, 1, 0, 0, 0, 7, 0xff, 0xff}
	deleteTopics := []byte{0, 20, 0, 1, 0, 0, 0, 7, 0xff, 0xff}
	offsetFetch := []byte{0, 9, 0, 1, 0, 0, 0, 7, 0xff, 0xff, 0, 1, 'g'}
	syncGroup := []byte{0, 14, 0, 0, 0, 0, 0, 7, 0xff, 0xff, 0, 1, 'g', 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0}
	tests := map[string][]byte{
		"empty":                 {},
		"cut header":            {0, 12, 0, 0, 0},
		"cut body":              append(bytes.Clone(heartbeat), 0, 1, 'g', 0, 0),
		"extra bytes":           append(bytes.Clone(heartbeat), 0, 0, 0, 0, 0, 0, 0, 0, 9),
		"negative string size":  append(bytes.Clone(heartbeat), 0xff, 0xfe),
		"null group":            append(bytes.Clone(heartbeat), 0xff, 0xff, 0, 0, 0, 0, 0, 0),
		"array over the end":    append(bytes.Clone(metadata), 0x7f, 0xff, 0xff, 0xff),
		"negative array length": append(bytes.Clone(metadata), 0xff, 0xff, 0xff, 0xfe),
		"null array":            append(bytes.Clone(deleteTopics), 0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0),
		"null topics to fetch":  append(bytes.Clone(offsetFetch), 0xff, 0xff, 0xff, 0xff),
		"negative bytes size":   append(bytes.Clone(syncGroup), 0xff, 0xff, 0xff, 0xfe),
	}
	for name, frame := range tests {
		t.Run(name, func(t *testing.T) {
			if _, _, err := ParseRequest(frame); err == nil || errors.Is(err, ErrUnsupportedVersion) {
				t.Errorf("ParseRequest = %v, want an error about the content", err)
			}
		})
	}
}

func TestParseRequestLimitsTheElementsOfAllArrays(t *testing.T) {
	request := func(partitions int) []byte {
		topic := OffsetFetchTopic{Partitions: make([]int32, partitions)}
		message := &OffsetFetchRequest{Topics: []OffsetFetchTopic{topic, topic}}
		return EncodeRequest(Header{Key: OffsetFetchKey, Version: 5}, message)[4:]
	}
	if _, _, err := ParseRequest(request(maxElements/2 - 1)); err != nil {
		t.Errorf("ParseRequest at the limit: %v", err)
	}
	if _, _, err := ParseRequest(request(maxElements / 2)); err == nil {
		t.Error("ParseRequest over the limit succeeded, want an error")
	}
}

func TestParseRequestReplacesInvalidUTF8(t *testing.T) {
	frame := []byte{0, 12, 0, 0, 0, 0, 0, 7, 0, 1, 0xff, 0, 2, 'g', 0xff, 0, 0, 0, 4, 0, 1, 'm'}
	_, request, err := ParseRequest(frame)
	if err != nil {
		t.Fatal(err)
	}
	if want := (&HeartbeatRequest{GroupID: "g\uFFFD", Generation: 4, MemberID: "m"}); !reflect.DeepEqual(request, want) {
		t.Errorf("request = %+v, want %+v", request, want)
	}
}

func TestMetadataRequestAllowsTopicCreation(t *testing.T) {
	for _, want := range []bool{true, false} {
		var got MetadataRequest
		if err := decode(encode(&MetadataRequest{AllowTopicCreation: want}, 8), &got, 8); err != nil {
			t.Fatal(err)
		}
		if got.AllowTopicCreation != want {
			t.Errorf("AllowTopicCreation = %t, want %t", got.AllowTopicCreation, want)
		}
	}
}

func TestOffsetCommitRequestWithoutLeaderEpoch(t *testing.T) {
	want := &OffsetCommitRequest{Topics: []OffsetCommitTopic{{Partitions: []OffsetCommitPartition{{Offset: 7, LeaderEpoch: -1}}}}}
	var got OffsetCommitRequest
	if err := decode(encode(want, 5), &got, 5); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(&got, want) {
		t.Errorf("request = %+v, want %+v", got, want)
	}
}

func TestMetadataRequestTopics(t *testing.T) {
	tests := map[string]struct {
		version int16
		count   []byte
		wantAll bool
	}{
		"version 0 with none": {0, []byte{0, 0, 0, 0}, true},
		"version 1 with none": {1, []byte{0, 0, 0, 0}, false},
		"version 1 with null": {1, []byte{0xff, 0xff, 0xff, 0xff}, true},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			var request MetadataRequest
			if err := decode(test.count, &request, test.version); err != nil {
				t.Fatal(err)
			}
			if got := request.Topics == nil; got != test.wantAll {
				t.Errorf("Topics = %#v, want nil: %t", request.Topics, test.wantAll)
			}
			if !request.AllowTopicCreation {
				t.Error("AllowTopicCreation = false, want true before version 4")
			}
		})
	}
}

func TestJoinGroupRequestWithoutRebalanceTimeout(t *testing.T) {
	want := &JoinGroupRequest{SessionTimeoutMs: 9000, RebalanceTimeoutMs: 9000}
	var got JoinGroupRequest
	if err := decode(encode(want, 0), &got, 0); err != nil {
		t.Fatal(err)
	}
	if got.RebalanceTimeoutMs != 9000 {
		t.Errorf("RebalanceTimeoutMs = %d, want the session timeout 9000", got.RebalanceTimeoutMs)
	}
}

func TestResponseFrame(t *testing.T) {
	header := Header{Key: HeartbeatKey, Version: 0, CorrelationID: 7}
	want := []byte{0, 0, 0, 6, 0, 0, 0, 7, 0, 27}
	got := EncodeResponse(header, &HeartbeatResponse{Error: RebalanceInProgress})
	if !bytes.Equal(got, want) {
		t.Errorf("EncodeResponse = %v, want %v", got, want)
	}
	var response HeartbeatResponse
	if err := DecodeResponse(got[4:], header, &response); err != nil || response.Error != RebalanceInProgress {
		t.Errorf("DecodeResponse = %+v, %v, want RebalanceInProgress", response, err)
	}
	header.CorrelationID = 8
	if err := DecodeResponse(got[4:], header, &response); err == nil {
		t.Error("DecodeResponse accepted the response to another request")
	}
}

func TestEncodeCutsLongStrings(t *testing.T) {
	long := strings.Repeat("é", math.MaxInt16)
	var got CreateTopicsResponse
	b := encode(&CreateTopicsResponse{Topics: []CreatedTopic{{ErrorMessage: &long}}}, 4)
	if err := decode(b, &got, 4); err != nil {
		t.Fatal(err)
	}
	if message := *got.Topics[0].ErrorMessage; len(message) != math.MaxInt16-1 || !strings.HasPrefix(long, message) {
		t.Errorf("message has %d bytes, want the first %d", len(message), math.MaxInt16-1)
	}
}

func TestConcurrentEncoding(t *testing.T) {
	name := "orders"
	response := &MetadataResponse{Broker: Broker{Host: "broker"}, Topics: []TopicMetadata{{Name: name, Partitions: []int32{0}}}}
	request := &CreateTopicsRequest{ValidateOnly: true}
	var tasks sync.WaitGroup
	for range 4 {
		tasks.Go(func() {
			EncodeResponse(Header{Key: MetadataKey, Version: 8}, response)
			EncodeRequest(Header{Key: CreateTopicsKey, Version: 4}, request)
		})
	}
	tasks.Wait()
}

func TestAPIVersionsResponseRejectsWrongLengths(t *testing.T) {
	for name, array := range map[string][]byte{"null": {0}, "over the end": {200, 1}, "cut": {0x80}, "none": {}} {
		var response APIVersionsResponse
		if err := decode(append([]byte{0, 0}, array...), &response, 3); err == nil {
			t.Errorf("%s: decode succeeded, want an error", name)
		}
	}
}

func TestAdvertisedProduceVersionsStartAtZero(t *testing.T) {
	for _, api := range AdvertisedAPIs() {
		want := api
		for _, supported := range supportedAPIs {
			if supported.Key == api.Key {
				want = supported
			}
		}
		if api.Key == ProduceKey {
			want.Min = 0
		}
		if api != want {
			t.Errorf("AdvertisedAPIs has %+v, want %+v", api, want)
		}
	}
	if _, _, err := ParseRequest([]byte{0, 0, 0, 0, 0, 0, 0, 7}); !errors.Is(err, ErrUnsupportedVersion) {
		t.Errorf("ParseRequest of Produce version 0 = %v, want ErrUnsupportedVersion", err)
	}
}

func TestSupportedAPIsMatchTheExamples(t *testing.T) {
	names := map[APIKey]string{
		0: "Produce", 1: "Fetch", 2: "ListOffsets", 3: "Metadata", 8: "OffsetCommit", 9: "OffsetFetch",
		10: "FindCoordinator", 11: "JoinGroup", 12: "Heartbeat", 13: "LeaveGroup", 14: "SyncGroup",
		18: "ApiVersions", 19: "CreateTopics", 20: "DeleteTopics", 22: "InitProducerId",
	}
	encoded := readEncodedMessages(t)
	for _, api := range supportedAPIs {
		name, ok := names[api.Key]
		if !ok {
			t.Errorf("unexpected API %d", api.Key)
			continue
		}
		delete(names, api.Key)
		versions := slices.Sorted(maps.Keys(encoded[name+"Response"]))
		if want := (APIVersions{Key: api.Key, Min: versions[0], Max: versions[len(versions)-1]}); api != want {
			t.Errorf("%s is supported as %+v, want %+v", name, api, want)
		}
		example, ok := messages[name+"Request"]
		if got := newRequest(api.Key); ok && reflect.TypeOf(got) != reflect.TypeOf(example) {
			t.Errorf("newRequest(%d) = %T, want %T", api.Key, got, example)
		}
	}
	if len(names) > 0 {
		t.Errorf("unsupported APIs: %v", names)
	}
}

func TestSupportedVersionsAreParsable(t *testing.T) {
	for _, api := range supportedAPIs {
		for version := api.Min; version <= api.Max; version++ {
			frame := EncodeRequest(Header{Key: api.Key, Version: version}, newRequest(api.Key))
			if _, _, err := ParseRequest(frame[4:]); err != nil {
				t.Errorf("ParseRequest of API %d version %d: %v", api.Key, version, err)
			}
		}
	}
}

func FuzzParseRequest(f *testing.F) {
	for _, api := range supportedAPIs {
		f.Add(EncodeRequest(Header{Key: api.Key, Version: api.Max}, newRequest(api.Key))[4:])
	}
	f.Fuzz(func(t *testing.T, frame []byte) {
		header, request, err := ParseRequest(frame)
		if err != nil {
			return
		}
		// Unused fields and null bytes change only in the first round.
		want := EncodeRequest(header, request)
		_, second, err := ParseRequest(want[4:])
		if err != nil {
			t.Fatalf("ParseRequest after EncodeRequest: %v", err)
		}
		if got := EncodeRequest(header, second); !bytes.Equal(got, want) {
			t.Errorf("second EncodeRequest = %x, want %x", got, want)
		}
	})
}
