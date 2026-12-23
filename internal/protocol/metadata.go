package protocol

import "math"

// MetadataRequest asks for the broker and its topics.
type MetadataRequest struct {
	// Topics is nil for all topics.
	Topics             []string
	AllowTopicCreation bool
}

func (r *MetadataRequest) fields(c *codec, version int16) {
	if version >= 1 {
		nullableArray(c, &r.Topics, c.string)
	} else {
		array(c, &r.Topics, c.string)
		if !c.encoding && len(r.Topics) == 0 {
			r.Topics = nil
		}
	}
	if version >= 4 {
		c.bool(&r.AllowTopicCreation)
	} else if !c.encoding {
		r.AllowTopicCreation = true
	}
	if version >= 8 {
		// Whether to include the authorized operations of the cluster and the topics.
		c.unusedInt8(0)
		c.unusedInt8(0)
	}
}

// Broker is the address at which clients reach a broker.
type Broker struct {
	ID   int32
	Host string
	Port int32
}

func (b *Broker) fields(c *codec) {
	c.int32(&b.ID)
	c.string(&b.Host)
	c.int32(&b.Port)
}

// MetadataResponse describes a cluster of one broker.
type MetadataResponse struct {
	Broker    Broker
	ClusterID string
	Topics    []TopicMetadata
}

// TopicMetadata describes a topic.
type TopicMetadata struct {
	Error      ErrorCode
	Name       string
	Partitions []int32
}

func (r *MetadataResponse) fields(c *codec, version int16) {
	if version >= 3 {
		c.unusedInt32(0) // Throttle time.
	}
	c.unusedInt32(1) // Number of brokers.
	r.Broker.fields(c)
	if version >= 1 {
		c.nullableString(new(*string)) // Rack.
	}
	if version >= 2 {
		c.string(&r.ClusterID)
	}
	if version >= 1 {
		c.unusedInt32(r.Broker.ID) // Controller.
	}
	array(c, &r.Topics, func(t *TopicMetadata) {
		c.errorCode(&t.Error)
		c.string(&t.Name)
		if version >= 1 {
			c.unusedInt8(0) // Not internal.
		}
		array(c, &t.Partitions, func(index *int32) { r.partition(c, version, index) })
		if version >= 8 {
			c.unusedInt32(operationsOmitted)
		}
	})
	if version >= 8 {
		c.unusedInt32(operationsOmitted)
	}
}

// operationsOmitted means that a response doesn't tell the authorized operations.
const operationsOmitted = math.MinInt32

// partition describes a partition whose only replica is the broker.
func (r *MetadataResponse) partition(c *codec, version int16, index *int32) {
	c.errorCode(new(ErrorCode))
	c.int32(index)
	c.unusedInt32(r.Broker.ID) // Leader.
	if version >= 7 {
		c.unusedInt32(leaderEpoch)
	}
	replicas := []int32{r.Broker.ID}
	array(c, &replicas, c.int32)
	inSyncReplicas := []int32{r.Broker.ID}
	array(c, &inSyncReplicas, c.int32)
	if version >= 5 {
		c.unusedInt32(0) // Number of offline replicas.
	}
}
