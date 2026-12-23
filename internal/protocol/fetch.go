package protocol

// FetchRequest reads records from partitions.
type FetchRequest struct {
	// MaxWaitMs is how long to wait until there are MinBytes of records.
	MaxWaitMs int32
	MinBytes  int32
	MaxBytes  int32
	Topics    []FetchTopic
}

// FetchTopic has the partitions of a topic to read.
type FetchTopic struct {
	Name       string
	Partitions []FetchPartition
}

// FetchPartition is a partition to read from an offset on.
type FetchPartition struct {
	Index    int32
	Offset   int64
	MaxBytes int32
}

func (r *FetchRequest) fields(c *codec, version int16) {
	c.unusedInt32(-1) // Replica ID.
	c.int32(&r.MaxWaitMs)
	c.int32(&r.MinBytes)
	c.int32(&r.MaxBytes)
	c.unusedInt8(0) // Isolation level. Without transactions, all levels are the same.
	if version >= 7 {
		// The broker never opens a session, so every request has all partitions.
		c.unusedInt32(0)
		c.unusedInt32(-1)
	}
	array(c, &r.Topics, func(t *FetchTopic) {
		c.string(&t.Name)
		array(c, &t.Partitions, func(p *FetchPartition) {
			c.int32(&p.Index)
			if version >= 9 {
				c.unusedInt32(-1) // Leader epoch.
			}
			c.int64(&p.Offset)
			if version >= 5 {
				c.unusedInt64(-1) // Log start offset of a replica.
			}
			c.int32(&p.MaxBytes)
		})
	})
	if version >= 7 {
		forgotten := []FetchTopic{}
		array(c, &forgotten, func(t *FetchTopic) {
			c.string(&t.Name)
			partitions := []int32{}
			array(c, &partitions, c.int32)
		})
	}
	if version >= 11 {
		c.string(new(string)) // Rack.
	}
}

// FetchResponse has records for each partition of a [FetchRequest].
type FetchResponse struct {
	Topics []FetchedTopic
}

// FetchedTopic has records of the partitions of a topic.
type FetchedTopic struct {
	Name       string
	Partitions []FetchedPartition
}

// FetchedPartition has record batches of a partition. The first batch can start
// before the requested offset.
type FetchedPartition struct {
	Index int32
	Error ErrorCode
	// HighWatermark is the offset that the next record gets.
	HighWatermark  int64
	LogStartOffset int64
	Records        []byte
}

func (r *FetchResponse) fields(c *codec, version int16) {
	c.unusedInt32(0) // Throttle time.
	if version >= 7 {
		c.errorCode(new(ErrorCode))
		c.unusedInt32(0) // No session.
	}
	array(c, &r.Topics, func(t *FetchedTopic) {
		c.string(&t.Name)
		array(c, &t.Partitions, func(p *FetchedPartition) {
			c.int32(&p.Index)
			c.errorCode(&p.Error)
			c.int64(&p.HighWatermark)
			c.unusedInt64(p.HighWatermark) // Last stable offset.
			if version >= 5 {
				c.int64(&p.LogStartOffset)
			}
			c.unusedInt32(-1) // Aborted transactions.
			if version >= 11 {
				c.unusedInt32(-1) // Preferred replica.
			}
			c.bytes(&p.Records)
		})
	})
}
