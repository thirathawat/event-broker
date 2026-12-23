package protocol

// Timestamps in a [ListOffsetsRequest] that ask for the ends of a partition.
const (
	LatestTimestamp   = -1
	EarliestTimestamp = -2
)

// ListOffsetsRequest finds offsets by time.
type ListOffsetsRequest struct {
	Topics []ListOffsetsTopic
}

// ListOffsetsTopic has the partitions of a topic to search.
type ListOffsetsTopic struct {
	Name       string
	Partitions []ListOffsetsPartition
}

// ListOffsetsPartition is a partition with the time to search for, in milliseconds
// since the Unix epoch.
type ListOffsetsPartition struct {
	Index     int32
	Timestamp int64
}

func (r *ListOffsetsRequest) fields(c *codec, version int16) {
	c.unusedInt32(-1) // Replica ID.
	if version >= 2 {
		c.unusedInt8(0) // Isolation level.
	}
	array(c, &r.Topics, func(t *ListOffsetsTopic) {
		c.string(&t.Name)
		array(c, &t.Partitions, func(p *ListOffsetsPartition) {
			c.int32(&p.Index)
			if version >= 4 {
				c.unusedInt32(-1) // Leader epoch.
			}
			c.int64(&p.Timestamp)
		})
	})
}

// ListOffsetsResponse has the offsets for a [ListOffsetsRequest].
type ListOffsetsResponse struct {
	Topics []ListedTopic
}

// ListedTopic has the offsets in the partitions of a topic.
type ListedTopic struct {
	Name       string
	Partitions []ListedPartition
}

// ListedPartition has the offset in a partition. Both the timestamp and the offset
// are -1 if the partition has no such record.
type ListedPartition struct {
	Index     int32
	Error     ErrorCode
	Timestamp int64
	Offset    int64
}

func (r *ListOffsetsResponse) fields(c *codec, version int16) {
	if version >= 2 {
		c.unusedInt32(0) // Throttle time.
	}
	array(c, &r.Topics, func(t *ListedTopic) {
		c.string(&t.Name)
		array(c, &t.Partitions, func(p *ListedPartition) {
			c.int32(&p.Index)
			c.errorCode(&p.Error)
			c.int64(&p.Timestamp)
			c.int64(&p.Offset)
			if version >= 4 {
				c.unusedInt32(leaderEpoch)
			}
		})
	})
}

// leaderEpoch is the epoch of every partition, because the leader never changes.
const leaderEpoch = 0
