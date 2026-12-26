package server

import (
	"context"
	"errors"
	"time"

	"github.com/thirathawat/event-broker/internal/group"
	"github.com/thirathawat/event-broker/internal/protocol"
	"github.com/thirathawat/event-broker/internal/storage"
)

func (s *Server) findCoordinator(r *protocol.FindCoordinatorRequest) *protocol.FindCoordinatorResponse {
	if r.KeyType == protocol.GroupCoordinator {
		return &protocol.FindCoordinatorResponse{Broker: s.self}
	}
	response := &protocol.FindCoordinatorResponse{Broker: protocol.Broker{ID: -1, Port: -1}}
	response.Error, response.ErrorMessage = s.describe(errTransactions)
	return response
}

func (s *Server) joinGroup(ctx context.Context, r *protocol.JoinGroupRequest) (protocol.Message, error) {
	request := group.JoinRequest{
		MemberID:         r.MemberID,
		SessionTimeout:   time.Duration(r.SessionTimeoutMs) * time.Millisecond,
		RebalanceTimeout: time.Duration(r.RebalanceTimeoutMs) * time.Millisecond,
		ProtocolType:     r.ProtocolType,
	}
	for _, p := range r.Protocols {
		request.Protocols = append(request.Protocols, group.Protocol(p))
	}
	generation, err := s.groups.Join(ctx, r.GroupID, request)
	if errors.Is(err, context.Canceled) {
		return nil, err
	}
	if err != nil {
		return &protocol.JoinGroupResponse{Error: s.errorCode(err), Generation: -1, MemberID: r.MemberID}, nil
	}
	response := &protocol.JoinGroupResponse{
		Generation: generation.Number,
		Protocol:   generation.Protocol,
		LeaderID:   generation.LeaderID,
		MemberID:   generation.MemberID,
	}
	for _, m := range generation.Members {
		response.Members = append(response.Members, protocol.GroupMember(m))
	}
	return response, nil
}

func (s *Server) syncGroup(ctx context.Context, r *protocol.SyncGroupRequest) (protocol.Message, error) {
	assignments := map[string][]byte{}
	for _, a := range r.Assignments {
		assignments[a.MemberID] = a.Assignment
	}
	assignment, err := s.groups.Sync(ctx, r.GroupID, r.MemberID, r.Generation, assignments)
	if errors.Is(err, context.Canceled) {
		return nil, err
	}
	return &protocol.SyncGroupResponse{Error: s.errorCode(err), Assignment: assignment}, nil
}

func (s *Server) heartbeat(r *protocol.HeartbeatRequest) *protocol.HeartbeatResponse {
	err := s.groups.Heartbeat(r.GroupID, r.MemberID, r.Generation)
	return &protocol.HeartbeatResponse{Error: s.errorCode(err)}
}

func (s *Server) leaveGroup(r *protocol.LeaveGroupRequest) *protocol.LeaveGroupResponse {
	err := s.groups.Leave(r.GroupID, r.MemberID)
	return &protocol.LeaveGroupResponse{Error: s.errorCode(err)}
}

// maxOffsetMetadataSize is the default of offset.metadata.max.bytes in Kafka.
const maxOffsetMetadataSize = 4096

// commitOffsets saves the offsets that are valid, and reports the others.
func (s *Server) commitOffsets(r *protocol.OffsetCommitRequest) *protocol.OffsetCommitResponse {
	response := &protocol.OffsetCommitResponse{}
	offsets := group.Offsets{}
	for _, topic := range r.Topics {
		committed := protocol.CommittedTopic{Name: topic.Name}
		for _, p := range topic.Partitions {
			result := protocol.CommittedPartition{Index: p.Index}
			stored, _, err := s.findPartition(topic.Name, p.Index)
			switch {
			case err != nil:
				result.Error = s.errorCode(err)
			case p.Metadata != nil && len(*p.Metadata) > maxOffsetMetadataSize:
				result.Error = protocol.OffsetMetadataTooLarge
			default:
				key := group.Partition{Topic: stored.ID, Partition: p.Index}
				offsets[key] = group.Offset{Offset: p.Offset, LeaderEpoch: p.LeaderEpoch, Metadata: p.Metadata}
			}
			committed.Partitions = append(committed.Partitions, result)
		}
		response.Topics = append(response.Topics, committed)
	}
	if err := s.groups.Commit(r.GroupID, r.MemberID, r.Generation, offsets); err != nil {
		failAll(response, s.errorCode(err))
	}
	return response
}

// failAll sets the error of all partitions.
func failAll(response *protocol.OffsetCommitResponse, code protocol.ErrorCode) {
	for _, topic := range response.Topics {
		for i := range topic.Partitions {
			topic.Partitions[i].Error = code
		}
	}
}

func (s *Server) fetchOffsets(r *protocol.OffsetFetchRequest) *protocol.OffsetFetchResponse {
	offsets := s.groups.Offsets(r.GroupID)
	response := &protocol.OffsetFetchResponse{}
	if r.Topics == nil {
		for _, topic := range s.store.Topics() {
			if fetched := savedOffsets(topic, offsets); len(fetched.Partitions) > 0 {
				response.Topics = append(response.Topics, fetched)
			}
		}
		return response
	}
	described := map[group.Partition]bool{} // Limits the size of the response.
	for _, topic := range r.Topics {
		fetched := protocol.FetchedOffsetsTopic{Name: topic.Name}
		stored, exists := s.store.Topic(topic.Name)
		for _, index := range topic.Partitions {
			offset := group.Offset{Offset: -1, LeaderEpoch: -1}
			if exists {
				key := group.Partition{Topic: stored.ID, Partition: index}
				if described[key] {
					continue
				}
				described[key] = true
				if saved, ok := offsets[key]; ok {
					offset = saved
				}
			}
			fetched.Partitions = append(fetched.Partitions, describeOffset(index, offset))
		}
		response.Topics = append(response.Topics, fetched)
	}
	return response
}

// savedOffsets returns the offsets for the partitions of a topic that have one.
func savedOffsets(topic *storage.Topic, offsets group.Offsets) protocol.FetchedOffsetsTopic {
	fetched := protocol.FetchedOffsetsTopic{Name: topic.Name}
	for i := range topic.Partitions {
		index := int32(i)
		if offset, ok := offsets[group.Partition{Topic: topic.ID, Partition: index}]; ok {
			fetched.Partitions = append(fetched.Partitions, describeOffset(index, offset))
		}
	}
	return fetched
}

func describeOffset(index int32, offset group.Offset) protocol.FetchedOffset {
	metadata := offset.Metadata
	if metadata == nil {
		metadata = new("") // As in Kafka.
	}
	return protocol.FetchedOffset{
		Index:       index,
		Offset:      offset.Offset,
		LeaderEpoch: offset.LeaderEpoch,
		Metadata:    metadata,
	}
}
