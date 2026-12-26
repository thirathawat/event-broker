package server

import (
	"testing"

	"github.com/thirathawat/event-broker/internal/protocol"
)

func joinRequest(memberID string) *protocol.JoinGroupRequest {
	return &protocol.JoinGroupRequest{
		GroupID:            "g",
		SessionTimeoutMs:   10_000,
		RebalanceTimeoutMs: 10_000,
		MemberID:           memberID,
		ProtocolType:       "consumer",
		Protocols:          []protocol.GroupProtocol{{Name: "range", Metadata: []byte("topics")}},
	}
}

func TestGroupLifecycle(t *testing.T) {
	c := startServer(t).connect(t)
	var joined protocol.JoinGroupResponse
	c.call(t, protocol.JoinGroupKey, 4, joinRequest(""), &joined)
	id := joined.MemberID
	check(t, "join", joined, protocol.JoinGroupResponse{
		Generation: 1,
		Protocol:   "range",
		LeaderID:   id,
		MemberID:   id,
		Members:    []protocol.GroupMember{{ID: id, Metadata: []byte("topics")}},
	})

	var synced protocol.SyncGroupResponse
	assignments := []protocol.GroupAssignment{{MemberID: id, Assignment: []byte("all")}}
	c.call(t, protocol.SyncGroupKey, 2, &protocol.SyncGroupRequest{GroupID: "g", Generation: 1, MemberID: id, Assignments: assignments}, &synced)
	check(t, "sync", synced, protocol.SyncGroupResponse{Assignment: []byte("all")})

	var heartbeat protocol.HeartbeatResponse
	c.call(t, protocol.HeartbeatKey, 2, &protocol.HeartbeatRequest{GroupID: "g", Generation: 1, MemberID: id}, &heartbeat)
	check(t, "heartbeat", heartbeat.Error, protocol.NoError)

	for _, want := range []protocol.ErrorCode{protocol.NoError, protocol.UnknownMemberID} {
		var left protocol.LeaveGroupResponse
		c.call(t, protocol.LeaveGroupKey, 2, &protocol.LeaveGroupRequest{GroupID: "g", MemberID: id}, &left)
		check(t, "leave", left.Error, want)
	}
}

func TestGroupErrors(t *testing.T) {
	c := startServer(t).connect(t)
	noGroup, shortSession, noProtocol := joinRequest(""), joinRequest(""), joinRequest("")
	noGroup.GroupID = ""
	shortSession.SessionTimeoutMs = 1
	noProtocol.Protocols = nil
	tests := map[string]struct {
		request *protocol.JoinGroupRequest
		want    protocol.ErrorCode
	}{
		"no group ID":    {noGroup, protocol.InvalidGroupID},
		"short session":  {shortSession, protocol.InvalidSessionTimeout},
		"no protocol":    {noProtocol, protocol.InconsistentProtocol},
		"unknown member": {joinRequest("stranger"), protocol.UnknownMemberID},
	}
	for name, test := range tests {
		var got protocol.JoinGroupResponse
		c.call(t, protocol.JoinGroupKey, 4, test.request, &got)
		check(t, name, got, protocol.JoinGroupResponse{
			Error:      test.want,
			Generation: -1,
			MemberID:   test.request.MemberID,
			Members:    []protocol.GroupMember{},
		})
	}

	var joined protocol.JoinGroupResponse
	c.call(t, protocol.JoinGroupKey, 4, joinRequest(""), &joined)
	var heartbeat protocol.HeartbeatResponse
	c.call(t, protocol.HeartbeatKey, 2, &protocol.HeartbeatRequest{GroupID: "g", Generation: 9, MemberID: joined.MemberID}, &heartbeat)
	check(t, "heartbeat", heartbeat.Error, protocol.IllegalGeneration)
	var synced protocol.SyncGroupResponse
	c.call(t, protocol.SyncGroupKey, 2, &protocol.SyncGroupRequest{GroupID: "g", Generation: 1, MemberID: "stranger"}, &synced)
	check(t, "sync", synced.Error, protocol.UnknownMemberID)
}

func commitRequest(topics ...protocol.OffsetCommitTopic) *protocol.OffsetCommitRequest {
	return &protocol.OffsetCommitRequest{GroupID: "g", Generation: -1, Topics: topics}
}

func TestCommitAndFetchOffsets(t *testing.T) {
	s := startServer(t)
	c := s.connect(t)
	s.createTopic(t, "orders", 2)
	s.createTopic(t, "payments", 1)
	note := new("note")
	request := commitRequest(
		protocol.OffsetCommitTopic{
			Name: "orders",
			Partitions: []protocol.OffsetCommitPartition{
				{Index: 1, Offset: 7, LeaderEpoch: 0, Metadata: note}, {Index: 2, Offset: 1},
			},
		},
		protocol.OffsetCommitTopic{Name: "other", Partitions: []protocol.OffsetCommitPartition{{Index: 0, Offset: 1}}},
		protocol.OffsetCommitTopic{Name: "payments", Partitions: []protocol.OffsetCommitPartition{{Index: 0, Offset: 3}}},
	)
	var committed protocol.OffsetCommitResponse
	c.call(t, protocol.OffsetCommitKey, 6, request, &committed)
	check(t, "commit", committed.Topics, []protocol.CommittedTopic{
		{Name: "orders", Partitions: []protocol.CommittedPartition{{Index: 1}, {Index: 2, Error: protocol.UnknownTopicOrPartition}}},
		{Name: "other", Partitions: []protocol.CommittedPartition{{Index: 0, Error: protocol.UnknownTopicOrPartition}}},
		{Name: "payments", Partitions: []protocol.CommittedPartition{{Index: 0}}},
	})

	saved := protocol.FetchedOffset{Index: 1, Offset: 7, Metadata: note}
	none := protocol.FetchedOffset{Index: 0, Offset: -1, LeaderEpoch: -1, Metadata: new("")}
	payment := protocol.FetchedOffset{Index: 0, Offset: 3, Metadata: new("")}
	some := []protocol.OffsetFetchTopic{{Name: "orders", Partitions: []int32{0, 1}}, {Name: "other", Partitions: []int32{0}}}
	var got protocol.OffsetFetchResponse
	c.call(t, protocol.OffsetFetchKey, 5, &protocol.OffsetFetchRequest{GroupID: "g", Topics: some}, &got)
	check(t, "some offsets", got.Topics, []protocol.FetchedOffsetsTopic{
		{Name: "orders", Partitions: []protocol.FetchedOffset{none, saved}},
		{Name: "other", Partitions: []protocol.FetchedOffset{none}},
	})
	repeated := []protocol.OffsetFetchTopic{{Name: "orders", Partitions: []int32{1, 1}}, {Name: "orders", Partitions: []int32{1}}}
	c.call(t, protocol.OffsetFetchKey, 5, &protocol.OffsetFetchRequest{GroupID: "g", Topics: repeated}, &got)
	check(t, "repeated offsets", got.Topics, []protocol.FetchedOffsetsTopic{
		{Name: "orders", Partitions: []protocol.FetchedOffset{saved}},
		{Name: "orders", Partitions: []protocol.FetchedOffset{}},
	})
	c.call(t, protocol.OffsetFetchKey, 5, &protocol.OffsetFetchRequest{GroupID: "g"}, &got)
	check(t, "all offsets", got.Topics, []protocol.FetchedOffsetsTopic{
		{Name: "orders", Partitions: []protocol.FetchedOffset{saved}},
		{Name: "payments", Partitions: []protocol.FetchedOffset{payment}},
	})

	var deleted protocol.DeleteTopicsResponse
	c.call(t, protocol.DeleteTopicsKey, 3, &protocol.DeleteTopicsRequest{Names: []string{"orders"}}, &deleted)
	if saved := s.groups.Offsets("g"); len(saved) != 1 {
		t.Errorf("group has %d offsets after the topic is deleted, want 1", len(saved))
	}
	s.createTopic(t, "orders", 2)
	c.call(t, protocol.OffsetFetchKey, 5, &protocol.OffsetFetchRequest{GroupID: "g"}, &got)
	check(t, "offsets after the topic is replaced", got.Topics, []protocol.FetchedOffsetsTopic{
		{Name: "payments", Partitions: []protocol.FetchedOffset{payment}},
	})
}

func TestCommitErrors(t *testing.T) {
	s := startServer(t)
	c := s.connect(t)
	s.createTopic(t, "orders", 1)
	topic := func(metadata string) protocol.OffsetCommitTopic {
		return protocol.OffsetCommitTopic{Name: "orders", Partitions: []protocol.OffsetCommitPartition{{Metadata: &metadata}}}
	}
	stranger := commitRequest(topic(""))
	stranger.MemberID, stranger.Generation = "stranger", 1
	tests := map[string]struct {
		request *protocol.OffsetCommitRequest
		want    protocol.ErrorCode
	}{
		"unknown member": {stranger, protocol.UnknownMemberID},
		"long metadata":  {commitRequest(topic(string(make([]byte, 5000)))), protocol.OffsetMetadataTooLarge},
	}
	for name, test := range tests {
		var got protocol.OffsetCommitResponse
		c.call(t, protocol.OffsetCommitKey, 6, test.request, &got)
		check(t, name, got.Topics[0].Partitions[0].Error, test.want)
	}
}
