package protocol

// CreateTopicsRequest creates topics.
type CreateTopicsRequest struct {
	Topics []NewTopic
	// ValidateOnly asks for the result without creating the topics.
	ValidateOnly bool
}

// NewTopic is a topic to create. The number of partitions and the replication factor
// are -1 for the default of the broker.
type NewTopic struct {
	Name              string
	Partitions        int32
	ReplicationFactor int16
	Assignments       []ReplicaAssignment
	Configs           []TopicConfig
}

// ReplicaAssignment places the replicas of a partition on brokers.
type ReplicaAssignment struct {
	Partition int32
	Brokers   []int32
}

// TopicConfig is a setting of a topic.
type TopicConfig struct {
	Name  string
	Value *string
}

func (r *CreateTopicsRequest) fields(c *codec, _ int16) {
	array(c, &r.Topics, func(t *NewTopic) {
		c.string(&t.Name)
		c.int32(&t.Partitions)
		c.int16(&t.ReplicationFactor)
		array(c, &t.Assignments, func(a *ReplicaAssignment) {
			c.int32(&a.Partition)
			array(c, &a.Brokers, c.int32)
		})
		array(c, &t.Configs, func(config *TopicConfig) {
			c.string(&config.Name)
			c.nullableString(&config.Value)
		})
	})
	c.unusedInt32(topicTimeoutMs)
	c.bool(&r.ValidateOnly)
}

// topicTimeoutMs is the default time for a change of topics in the protocol. The
// broker finishes the change before it answers.
const topicTimeoutMs = 60_000

// CreateTopicsResponse has the results of a [CreateTopicsRequest].
type CreateTopicsResponse struct {
	Topics []CreatedTopic
}

// CreatedTopic is the result of creating a topic.
type CreatedTopic struct {
	Name         string
	Error        ErrorCode
	ErrorMessage *string
}

func (r *CreateTopicsResponse) fields(c *codec, _ int16) {
	c.unusedInt32(0) // Throttle time.
	array(c, &r.Topics, func(t *CreatedTopic) {
		c.string(&t.Name)
		c.errorCode(&t.Error)
		c.nullableString(&t.ErrorMessage)
	})
}

// DeleteTopicsRequest deletes topics with their records.
type DeleteTopicsRequest struct {
	Names []string
}

func (r *DeleteTopicsRequest) fields(c *codec, _ int16) {
	array(c, &r.Names, c.string)
	c.unusedInt32(0) // Timeout.
}

// DeleteTopicsResponse has the results of a [DeleteTopicsRequest].
type DeleteTopicsResponse struct {
	Topics []DeletedTopic
}

// DeletedTopic is the result of deleting a topic.
type DeletedTopic struct {
	Name  string
	Error ErrorCode
}

func (r *DeleteTopicsResponse) fields(c *codec, _ int16) {
	c.unusedInt32(0) // Throttle time.
	array(c, &r.Topics, func(t *DeletedTopic) {
		c.string(&t.Name)
		c.errorCode(&t.Error)
	})
}
