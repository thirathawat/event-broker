package server

import (
	"log/slog"
	"math"
	"runtime"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/thirathawat/event-broker/internal/protocol"
	"github.com/thirathawat/event-broker/internal/recordtest"
)

func produceRequest(topic string, partition int32, acks int16, records []byte) *protocol.ProduceRequest {
	return &protocol.ProduceRequest{
		Acks: acks,
		Topics: []protocol.ProduceTopic{
			{Name: topic, Partitions: []protocol.ProducePartition{{Index: partition, Records: records}}},
		},
	}
}

// produce sends records and returns the result.
func (c *client) produce(t *testing.T, request *protocol.ProduceRequest) protocol.ProducedPartition {
	t.Helper()
	var response protocol.ProduceResponse
	c.call(t, protocol.ProduceKey, 8, request, &response)
	if len(response.Topics) != 1 || len(response.Topics[0].Partitions) != 1 {
		t.Fatalf("response = %+v, want one partition", response)
	}
	return response.Topics[0].Partitions[0]
}

// fetchRequest reads partition 0 of the topic orders from offset on.
func fetchRequest(wait time.Duration, minBytes int32, offset int64) *protocol.FetchRequest {
	return &protocol.FetchRequest{
		MaxWaitMs: int32(wait.Milliseconds()),
		MinBytes:  minBytes,
		MaxBytes:  1 << 20,
		Topics: []protocol.FetchTopic{
			{Name: "orders", Partitions: []protocol.FetchPartition{{Offset: offset, MaxBytes: 1 << 20}}},
		},
	}
}

func checkRecords(t *testing.T, partition protocol.FetchedPartition, want ...recordtest.Record) {
	t.Helper()
	check(t, "error", partition.Error, protocol.NoError)
	check(t, "records", recordtest.Records(t, partition.Records), want)
}

func TestProduceAndFetch(t *testing.T) {
	s := startServer(t)
	c := s.connect(t)
	s.createTopic(t, "orders", 2)
	check(t, "first result", c.produce(t, produceRequest("orders", 0, -1, batchOf("a", "b"))), protocol.ProducedPartition{})
	check(t, "second result", c.produce(t, produceRequest("orders", 0, 1, batchOf("c"))), protocol.ProducedPartition{BaseOffset: 2})
	check(t, "other partition", c.produce(t, produceRequest("orders", 1, 1, batchOf("d"))), protocol.ProducedPartition{Index: 1})

	request := fetchRequest(0, 1, 2)
	request.Topics[0].Partitions = append(request.Topics[0].Partitions, protocol.FetchPartition{Index: 1, MaxBytes: 1 << 20})
	for _, version := range []int16{4, 11} {
		var got protocol.FetchResponse
		c.call(t, protocol.FetchKey, version, request, &got)
		partitions := got.Topics[0].Partitions
		checkRecords(t, partitions[0], recordtest.Record{Offset: 2, Value: "c"})
		checkRecords(t, partitions[1], recordtest.Record{Offset: 0, Value: "d"})
		if partitions[0].HighWatermark != 3 || partitions[1].HighWatermark != 1 || partitions[1].Index != 1 {
			t.Errorf("partitions = %+v, want the ends 3 and 1", partitions)
		}
	}
}

func TestProduceErrors(t *testing.T) {
	s := startServer(t)
	c := s.connect(t)
	s.createTopic(t, "orders", 1)
	corrupt := batchOf("a")
	corrupt[len(corrupt)-1] ^= 1
	fromProducer := func(epoch int16, sequence int32) []byte {
		return recordtest.Batch{Producer: &recordtest.Producer{ID: 7, Epoch: epoch, Sequence: sequence}, Values: []string{"a"}}.Encode()
	}
	check(t, "first batch of a producer", c.produce(t, produceRequest("orders", 0, 1, fromProducer(1, 0))).Error, protocol.NoError)
	transactional := produceRequest("orders", 0, 1, batchOf("a"))
	transactional.TransactionalID = new("tx")
	tests := map[string]struct {
		request *protocol.ProduceRequest
		want    protocol.ErrorCode
	}{
		"unknown topic":      {produceRequest("other", 0, 1, batchOf("a")), protocol.UnknownTopicOrPartition},
		"unknown partition":  {produceRequest("orders", 1, 1, batchOf("a")), protocol.UnknownTopicOrPartition},
		"negative partition": {produceRequest("orders", -1, 1, batchOf("a")), protocol.UnknownTopicOrPartition},
		"corrupt batch":      {produceRequest("orders", 0, 1, corrupt), protocol.CorruptMessage},
		"no records":         {produceRequest("orders", 0, 1, batchOf()), protocol.InvalidRecord},
		"too large":          {produceRequest("orders", 0, 1, make([]byte, 2<<20)), protocol.MessageTooLarge},
		"out of order":       {produceRequest("orders", 0, 1, fromProducer(1, 5)), protocol.OutOfOrderSequence},
		"old epoch":          {produceRequest("orders", 0, 1, fromProducer(0, 1)), protocol.InvalidProducerEpoch},
		"unknown acks":       {produceRequest("orders", 0, 2, batchOf("a")), protocol.InvalidRequiredAcks},
		"transaction":        {transactional, protocol.InvalidRequest},
	}
	for name, test := range tests {
		got := c.produce(t, test.request)
		if got.Error != test.want || got.BaseOffset != -1 || got.ErrorMessage == nil {
			t.Errorf("%s: result = %+v, want error %d with a message", name, got, test.want)
		}
	}
	topic, _ := s.store.Topic("orders")
	if _, end := topic.Partitions[0].Offsets(); end != 1 {
		t.Errorf("partition ends at %d, want 1", end)
	}
}

func TestProduceWithoutResponse(t *testing.T) {
	s := startServer(t)
	c := s.connect(t)
	s.createTopic(t, "orders", 1)
	c.send(t, protocol.ProduceKey, 8, produceRequest("orders", 0, 0, batchOf("a")))
	check(t, "result of the next request", c.produce(t, produceRequest("orders", 0, 1, batchOf("b"))).BaseOffset, int64(1))
	// Closing the connection is the only way to tell the client.
	c.send(t, protocol.ProduceKey, 8, produceRequest("other", 0, 0, batchOf("a")))
	c.checkClosed(t)
}

func TestFetchWaitsForRecords(t *testing.T) {
	s := startServer(t)
	topic := s.createTopic(t, "orders", 1)
	c := s.connect(t)
	size := int32(len(batchOf("a")))
	header := c.send(t, protocol.FetchKey, 11, fetchRequest(testTimeout, 2*size, 0))
	for _, value := range []string{"a", "b"} {
		if err := c.SetReadDeadline(time.Now().Add(20 * time.Millisecond)); err != nil {
			t.Fatal(err)
		}
		if n, err := c.Read(make([]byte, 1)); err == nil {
			t.Fatalf("response with %d bytes before there are enough records", n)
		}
		if _, err := topic.Partitions[0].Append(batchOf(value)); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.SetReadDeadline(time.Now().Add(testTimeout / 2)); err != nil {
		t.Fatal(err)
	}
	var got protocol.FetchResponse
	c.receive(t, header, &got)
	checkRecords(t, got.Topics[0].Partitions[0], recordtest.Record{Offset: 0, Value: "a"}, recordtest.Record{Offset: 1, Value: "b"})
}

func TestFetchReturnsAfterItsTime(t *testing.T) {
	s := startServer(t)
	s.createTopic(t, "orders", 1)
	c := s.connect(t)
	for _, wait := range []time.Duration{50 * time.Millisecond, 0, -time.Second} {
		start := time.Now()
		var got protocol.FetchResponse
		c.call(t, protocol.FetchKey, 11, fetchRequest(wait, 1, 0), &got)
		checkRecords(t, got.Topics[0].Partitions[0])
		if elapsed := time.Since(start); elapsed < wait {
			t.Errorf("response after %s, want at least %s", elapsed, wait)
		}
	}
}

func TestFetchDoesNotWaitWithAFullResponse(t *testing.T) {
	s := startServer(t)
	topic := s.createTopic(t, "orders", 2)
	for _, p := range topic.Partitions {
		for range 2 {
			if _, err := p.Append(batchOf("a")); err != nil {
				t.Fatal(err)
			}
		}
	}
	// A whole number of batches doesn't fill the limits.
	limit := int32(len(batchOf("a"))) * 3 / 2
	partitionLimit := fetchRequest(time.Hour, 1<<20, 0)
	partitionLimit.Topics[0].Partitions[0].MaxBytes = limit
	totalLimit := fetchRequest(time.Hour, limit, 1)
	totalLimit.MaxBytes = limit
	totalLimit.Topics[0].Partitions = append(totalLimit.Topics[0].Partitions, protocol.FetchPartition{Index: 1, Offset: 1, MaxBytes: 1 << 20})
	c := s.connect(t)
	for name, request := range map[string]*protocol.FetchRequest{"partition": partitionLimit, "total": totalLimit} {
		var got protocol.FetchResponse
		c.call(t, protocol.FetchKey, 11, request, &got)
		if n := len(recordtest.Records(t, got.Topics[0].Partitions[0].Records)); n != 1 {
			t.Errorf("%s limit: response has %d records, want 1", name, n)
		}
	}
}

func TestFetchLimitsItsTime(t *testing.T) {
	s := startServer(t)
	s.createTopic(t, "orders", 1)
	for _, maxBytes := range []int32{0, 1 << 20} {
		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			server := New(s.store, nil, advertised, slog.New(slog.DiscardHandler))
			request := fetchRequest(24*time.Hour, 1, 0)
			request.MaxBytes = maxBytes
			if _, err := server.fetch(t.Context(), request); err != nil {
				t.Fatal(err)
			}
			if elapsed := time.Since(start); elapsed != idleTimeout {
				t.Errorf("fetch of %d bytes took %s, want %s", maxBytes, elapsed, idleTimeout)
			}
		})
	}
}

func TestFetchErrorsReturnAtOnce(t *testing.T) {
	s := startServer(t)
	s.createTopic(t, "orders", 1)
	c := s.connect(t)
	unknownTopic, unknownPartition := fetchRequest(time.Hour, 1, 0), fetchRequest(time.Hour, 1, 0)
	unknownTopic.Topics[0].Name = "other"
	unknownPartition.Topics[0].Partitions[0].Index = 1
	tests := map[string]struct {
		request *protocol.FetchRequest
		want    protocol.ErrorCode
	}{
		"unknown topic":     {unknownTopic, protocol.UnknownTopicOrPartition},
		"unknown partition": {unknownPartition, protocol.UnknownTopicOrPartition},
		"after the end":     {fetchRequest(time.Hour, 1, 1), protocol.OffsetOutOfRange},
	}
	for name, test := range tests {
		var got protocol.FetchResponse
		c.call(t, protocol.FetchKey, 11, test.request, &got)
		check(t, name, got.Topics[0].Partitions[0].Error, test.want)
	}
}

func TestFetchLimitsItsSize(t *testing.T) {
	s := startServer(t)
	topic := s.createTopic(t, "orders", 3)
	for _, p := range topic.Partitions {
		for _, value := range []string{"a", "b"} {
			if _, err := p.Append(batchOf(value)); err != nil {
				t.Fatal(err)
			}
		}
	}
	size := int32(len(batchOf("a")))
	tests := []struct {
		maxBytes, partitionMaxBytes int32
		want                        []int
	}{
		{math.MaxInt32, math.MaxInt32, []int{2, 2, 2}},
		{math.MaxInt32, 1, []int{1, 1, 1}},
		{3 * size, math.MaxInt32, []int{2, 1, 0}},
		{1, math.MaxInt32, []int{1, 0, 0}},
		{0, 0, []int{1, 0, 0}},
	}
	c := s.connect(t)
	for _, test := range tests {
		request := &protocol.FetchRequest{MinBytes: 1, MaxBytes: test.maxBytes, Topics: []protocol.FetchTopic{{Name: "orders"}}}
		for i := range int32(3) {
			partition := protocol.FetchPartition{Index: i, MaxBytes: test.partitionMaxBytes}
			request.Topics[0].Partitions = append(request.Topics[0].Partitions, partition)
		}
		var response protocol.FetchResponse
		c.call(t, protocol.FetchKey, 11, request, &response)
		var got []int
		for _, partition := range response.Topics[0].Partitions {
			got = append(got, len(recordtest.Records(t, partition.Records)))
			check(t, "end", partition.HighWatermark, int64(2))
		}
		check(t, "numbers of records", got, test.want)
	}
}

func TestListOffsets(t *testing.T) {
	s := startServer(t)
	topic := s.createTopic(t, "orders", 1)
	for _, timestamp := range []int64{100, 200} {
		batch := recordtest.Batch{Timestamp: timestamp, Values: []string{"a", "b"}}.Encode()
		if _, err := topic.Partitions[0].Append(batch); err != nil {
			t.Fatal(err)
		}
	}
	tests := []struct {
		index     int32
		timestamp int64
		want      protocol.ListedPartition
	}{
		{0, protocol.EarliestTimestamp, protocol.ListedPartition{Timestamp: -1, Offset: 0}},
		{0, protocol.LatestTimestamp, protocol.ListedPartition{Timestamp: -1, Offset: 4}},
		{0, 150, protocol.ListedPartition{Timestamp: 200, Offset: 2}},
		{0, 201, protocol.ListedPartition{Timestamp: -1, Offset: -1}},
		{0, -3, protocol.ListedPartition{Error: protocol.InvalidRequest, Timestamp: -1, Offset: -1}},
		{1, 0, protocol.ListedPartition{Index: 1, Error: protocol.UnknownTopicOrPartition, Timestamp: -1, Offset: -1}},
	}
	c := s.connect(t)
	for _, test := range tests {
		request := &protocol.ListOffsetsRequest{Topics: []protocol.ListOffsetsTopic{
			{Name: "orders", Partitions: []protocol.ListOffsetsPartition{{Index: test.index, Timestamp: test.timestamp}}},
		}}
		var got protocol.ListOffsetsResponse
		c.call(t, protocol.ListOffsetsKey, 5, request, &got)
		check(t, "result", got.Topics, []protocol.ListedTopic{{Name: "orders", Partitions: []protocol.ListedPartition{test.want}}})
	}
}

func TestManyFailuresNeedLittleMemory(t *testing.T) {
	s := startServer(t)
	server := New(s.store, s.groups, advertised, slog.New(slog.DiscardHandler))
	for _, acks := range []int16{0, 1} {
		request := produceRequest(strings.Repeat("x", math.MaxInt16), 0, acks, nil)
		request.Topics[0].Partitions = make([]protocol.ProducePartition, 1000)
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		if _, err := server.produce(request); (err != nil) != (acks == 0) {
			t.Errorf("produce with acks %d = %v, want an error only without a response", acks, err)
		}
		runtime.ReadMemStats(&after)
		if got := after.TotalAlloc - before.TotalAlloc; got > 1<<20 {
			t.Errorf("produce with acks %d allocated %d bytes, want at most 1 MiB", acks, got)
		}
	}
}

func TestFullResponseReadsNoMorePartitions(t *testing.T) {
	s := startServer(t)
	topic := s.createTopic(t, "orders", 1)
	if _, err := topic.Partitions[0].Append(batchOf("a")); err != nil {
		t.Fatal(err)
	}
	request := fetchRequest(time.Hour, 1<<20, 0)
	request.MaxBytes = 1
	// Reading from this offset would be an error.
	request.Topics[0].Partitions = append(request.Topics[0].Partitions, protocol.FetchPartition{Offset: 9, MaxBytes: 1})
	var got protocol.FetchResponse
	s.connect(t).call(t, protocol.FetchKey, 11, request, &got)
	checkRecords(t, got.Topics[0].Partitions[0], recordtest.Record{Value: "a"})
	check(t, "other partition", got.Topics[0].Partitions[1], protocol.FetchedPartition{HighWatermark: 1, Records: []byte{}})
}

func TestFetchWithoutBytesStillReadsABatch(t *testing.T) {
	s := startServer(t)
	topic := s.createTopic(t, "orders", 2)
	if _, err := topic.Partitions[1].Append(batchOf("a")); err != nil {
		t.Fatal(err)
	}
	request := fetchRequest(time.Hour, 1, 0)
	request.MaxBytes = 0
	request.Topics[0].Partitions = append(request.Topics[0].Partitions, protocol.FetchPartition{Index: 1})
	var got protocol.FetchResponse
	s.connect(t).call(t, protocol.FetchKey, 11, request, &got)
	checkRecords(t, got.Topics[0].Partitions[0])
	checkRecords(t, got.Topics[0].Partitions[1], recordtest.Record{Value: "a"})
}

func TestFetchLimitsEveryResponse(t *testing.T) {
	s := startServer(t)
	topic := s.createTopic(t, "orders", 1)
	batch := batchOf(strings.Repeat("x", 1<<20-100))
	if _, err := topic.Partitions[0].Append(batch); err != nil {
		t.Fatal(err)
	}
	partitions := make([]protocol.FetchPartition, 60)
	for i := range partitions {
		partitions[i].MaxBytes = math.MaxInt32
	}
	request := &protocol.FetchRequest{MaxBytes: math.MaxInt32, Topics: []protocol.FetchTopic{{Name: "orders", Partitions: partitions}}}
	response, _ := New(s.store, s.groups, advertised, slog.New(slog.DiscardHandler)).readRecords(request)
	size := 0
	for _, p := range response.Topics[0].Partitions {
		size += len(p.Records)
	}
	if want := maxFetchBytes / len(batch) * len(batch); size != want {
		t.Errorf("response has %d bytes of records, want %d", size, want)
	}
}
