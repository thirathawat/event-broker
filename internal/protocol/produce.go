package protocol

// ProduceRequest appends records to partitions.
type ProduceRequest struct {
	// TransactionalID is nil without a transaction.
	TransactionalID *string
	// Acks is 0 if the client wants no response.
	Acks   int16
	Topics []ProduceTopic
}

// ProduceTopic has records for the partitions of a topic.
type ProduceTopic struct {
	Name       string
	Partitions []ProducePartition
}

// ProducePartition has the record batch to append to a partition.
type ProducePartition struct {
	Index   int32
	Records []byte
}

func (r *ProduceRequest) fields(c *codec, _ int16) {
	c.nullableString(&r.TransactionalID)
	c.int16(&r.Acks)
	c.unusedInt32(0) // Timeout for replication.
	array(c, &r.Topics, func(t *ProduceTopic) {
		c.string(&t.Name)
		array(c, &t.Partitions, func(p *ProducePartition) {
			c.int32(&p.Index)
			c.bytes(&p.Records)
		})
	})
}

// ProduceResponse has the result for each partition of a [ProduceRequest].
type ProduceResponse struct {
	Topics []ProducedTopic
}

// ProducedTopic has the results for the partitions of a topic.
type ProducedTopic struct {
	Name       string
	Partitions []ProducedPartition
}

// ProducedPartition tells where the records of a partition were appended.
type ProducedPartition struct {
	Index int32
	Error ErrorCode
	// BaseOffset is the offset of the first record, or -1 after an error.
	BaseOffset     int64
	LogStartOffset int64
	ErrorMessage   *string
}

func (r *ProduceResponse) fields(c *codec, version int16) {
	array(c, &r.Topics, func(t *ProducedTopic) {
		c.string(&t.Name)
		array(c, &t.Partitions, func(p *ProducedPartition) {
			c.int32(&p.Index)
			c.errorCode(&p.Error)
			c.int64(&p.BaseOffset)
			c.unusedInt64(-1) // Append time, which the broker doesn't set.
			if version >= 5 {
				c.int64(&p.LogStartOffset)
			}
			if version >= 8 {
				c.unusedInt32(0) // Errors of single records.
				c.nullableString(&p.ErrorMessage)
			}
		})
	})
	c.unusedInt32(0) // Throttle time.
}
