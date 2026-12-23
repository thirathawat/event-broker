package protocol

// OffsetCommitRequest saves how far a group has read.
type OffsetCommitRequest struct {
	GroupID string
	// Generation is negative, and MemberID is empty, for a client that isn't a member.
	Generation int32
	MemberID   string
	Topics     []OffsetCommitTopic
}

// OffsetCommitTopic has the offsets for the partitions of a topic.
type OffsetCommitTopic struct {
	Name       string
	Partitions []OffsetCommitPartition
}

// OffsetCommitPartition is the next offset to read from a partition.
type OffsetCommitPartition struct {
	Index  int32
	Offset int64
	// LeaderEpoch is -1 if the client doesn't know it.
	LeaderEpoch int32
	Metadata    *string
}

func (r *OffsetCommitRequest) fields(c *codec, version int16) {
	c.string(&r.GroupID)
	c.int32(&r.Generation)
	c.string(&r.MemberID)
	if version <= 4 {
		c.unusedInt64(-1) // How long to keep the offsets.
	}
	array(c, &r.Topics, func(t *OffsetCommitTopic) {
		c.string(&t.Name)
		array(c, &t.Partitions, func(p *OffsetCommitPartition) {
			c.int32(&p.Index)
			c.int64(&p.Offset)
			if version >= 6 {
				c.int32(&p.LeaderEpoch)
			} else if !c.encoding {
				p.LeaderEpoch = -1
			}
			c.nullableString(&p.Metadata)
		})
	})
}

// OffsetCommitResponse has the result for each partition of an [OffsetCommitRequest].
type OffsetCommitResponse struct {
	Topics []CommittedTopic
}

// CommittedTopic has the results for the partitions of a topic.
type CommittedTopic struct {
	Name       string
	Partitions []CommittedPartition
}

// CommittedPartition is the result of saving an offset.
type CommittedPartition struct {
	Index int32
	Error ErrorCode
}

func (r *OffsetCommitResponse) fields(c *codec, version int16) {
	if version >= 3 {
		c.unusedInt32(0) // Throttle time.
	}
	array(c, &r.Topics, func(t *CommittedTopic) {
		c.string(&t.Name)
		array(c, &t.Partitions, func(p *CommittedPartition) {
			c.int32(&p.Index)
			c.errorCode(&p.Error)
		})
	})
}

// OffsetFetchRequest asks how far a group has read.
type OffsetFetchRequest struct {
	GroupID string
	// Topics is nil for all topics.
	Topics []OffsetFetchTopic
}

// OffsetFetchTopic has the partitions of a topic to look up.
type OffsetFetchTopic struct {
	Name       string
	Partitions []int32
}

func (r *OffsetFetchRequest) fields(c *codec, version int16) {
	c.string(&r.GroupID)
	topic := func(t *OffsetFetchTopic) {
		c.string(&t.Name)
		array(c, &t.Partitions, c.int32)
	}
	if version >= 2 {
		nullableArray(c, &r.Topics, topic)
	} else {
		array(c, &r.Topics, topic)
	}
}

// OffsetFetchResponse has the saved offsets of a group.
type OffsetFetchResponse struct {
	Topics []FetchedOffsetsTopic
	Error  ErrorCode
}

// FetchedOffsetsTopic has the saved offsets for a topic.
type FetchedOffsetsTopic struct {
	Name       string
	Partitions []FetchedOffset
}

// FetchedOffset is the next offset to read from a partition, or -1 if none is saved.
type FetchedOffset struct {
	Index       int32
	Offset      int64
	LeaderEpoch int32
	Metadata    *string
	Error       ErrorCode
}

func (r *OffsetFetchResponse) fields(c *codec, version int16) {
	if version >= 3 {
		c.unusedInt32(0) // Throttle time.
	}
	array(c, &r.Topics, func(t *FetchedOffsetsTopic) {
		c.string(&t.Name)
		array(c, &t.Partitions, func(p *FetchedOffset) {
			c.int32(&p.Index)
			c.int64(&p.Offset)
			if version >= 5 {
				c.int32(&p.LeaderEpoch)
			}
			c.nullableString(&p.Metadata)
			c.errorCode(&p.Error)
		})
	})
	if version >= 2 {
		c.errorCode(&r.Error)
	}
}
