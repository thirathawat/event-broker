package server

import (
	"errors"

	"github.com/thirathawat/event-broker/internal/protocol"
	"github.com/thirathawat/event-broker/internal/storage"
)

// clusterID tells clients which cluster they are connected to.
const clusterID = "event-broker"

// defaultPartitions is the number of partitions of a topic if the client doesn't
// choose one, as in Kafka.
const defaultPartitions = 1

func (s *Server) metadata(r *protocol.MetadataRequest) *protocol.MetadataResponse {
	response := &protocol.MetadataResponse{Broker: s.self, ClusterID: clusterID}
	if r.Topics == nil {
		for _, topic := range s.store.Topics() {
			response.Topics = append(response.Topics, describeTopic(topic))
		}
		return response
	}
	find := s.findTopic
	if r.AllowTopicCreation {
		find = s.findOrCreateTopic
	}
	described := map[string]bool{} // Limits the size of the response.
	for _, name := range r.Topics {
		if described[name] {
			continue
		}
		described[name] = true
		topic, err := find(name)
		if err != nil {
			response.Topics = append(response.Topics, protocol.TopicMetadata{Error: s.errorCode(err), Name: name})
			continue
		}
		response.Topics = append(response.Topics, describeTopic(topic))
	}
	return response
}

func describeTopic(topic *storage.Topic) protocol.TopicMetadata {
	metadata := protocol.TopicMetadata{Name: topic.Name}
	for i := range topic.Partitions {
		metadata.Partitions = append(metadata.Partitions, int32(i))
	}
	return metadata
}

func (s *Server) findTopic(name string) (*storage.Topic, error) {
	if topic, ok := s.store.Topic(name); ok {
		return topic, nil
	}
	if err := s.store.CheckNewTopic(name, defaultPartitions); errors.Is(err, storage.ErrInvalidName) {
		return nil, err
	}
	return nil, storage.ErrUnknownTopic
}

func (s *Server) findOrCreateTopic(name string) (*storage.Topic, error) {
	topic, err := s.findTopic(name)
	if !errors.Is(err, storage.ErrUnknownTopic) {
		return topic, err
	}
	topic, err = s.store.CreateTopic(name, defaultPartitions)
	if errors.Is(err, storage.ErrTopicExists) { // Another client was faster.
		return s.findTopic(name)
	}
	return topic, err
}

// findPartition returns a partition with its topic.
func (s *Server) findPartition(topicName string, index int32) (*storage.Topic, *storage.Partition, error) {
	topic, ok := s.store.Topic(topicName)
	if !ok || index < 0 || int(index) >= len(topic.Partitions) {
		return nil, nil, storage.ErrUnknownTopic
	}
	return topic, topic.Partitions[index], nil
}

func (s *Server) createTopics(r *protocol.CreateTopicsRequest) *protocol.CreateTopicsResponse {
	count := map[string]int{}
	for _, topic := range r.Topics {
		count[topic.Name]++
	}
	response := &protocol.CreateTopicsResponse{}
	for _, topic := range r.Topics {
		err := errDuplicateTopic
		if count[topic.Name] == 1 {
			err = s.createTopic(topic, r.ValidateOnly)
		}
		created := protocol.CreatedTopic{Name: topic.Name}
		created.Error, created.ErrorMessage = s.describe(err)
		response.Topics = append(response.Topics, created)
	}
	return response
}

func (s *Server) createTopic(topic protocol.NewTopic, validateOnly bool) error {
	switch {
	case len(topic.Assignments) > 0:
		return errAssignments
	case len(topic.Configs) > 0:
		return errConfigs
	case topic.ReplicationFactor != 1 && topic.ReplicationFactor != -1:
		return errReplication
	}
	partitions := int(topic.Partitions)
	if partitions == -1 {
		partitions = defaultPartitions
	}
	if validateOnly {
		return s.store.CheckNewTopic(topic.Name, partitions)
	}
	_, err := s.store.CreateTopic(topic.Name, partitions)
	return err
}

func (s *Server) deleteTopics(r *protocol.DeleteTopicsRequest) *protocol.DeleteTopicsResponse {
	response := &protocol.DeleteTopicsResponse{}
	for _, name := range r.Names {
		err := s.deleteTopic(name)
		response.Topics = append(response.Topics, protocol.DeletedTopic{Name: name, Error: s.errorCode(err)})
	}
	return response
}

func (s *Server) deleteTopic(name string) error {
	topic, ok := s.store.Topic(name)
	if !ok {
		return storage.ErrUnknownTopic
	}
	if err := s.store.DeleteTopic(name); err != nil {
		return err
	}
	if err := s.groups.ForgetTopic(topic.ID); err != nil {
		// No other topic gets the ID, so the offsets only take space.
		s.logger.Warn("delete offsets of deleted topic", "topic", name, "error", err)
	}
	return nil
}
