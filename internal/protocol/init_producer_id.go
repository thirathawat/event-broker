package protocol

// InitProducerIDRequest asks for the identity that lets the broker detect repeated
// records of a producer.
type InitProducerIDRequest struct {
	// TransactionalID is nil without transactions.
	TransactionalID *string
}

func (r *InitProducerIDRequest) fields(c *codec, _ int16) {
	c.nullableString(&r.TransactionalID)
	c.unusedInt32(0) // Transaction timeout.
}

// InitProducerIDResponse has the identity of a producer.
type InitProducerIDResponse struct {
	Error         ErrorCode
	ProducerID    int64
	ProducerEpoch int16
}

func (r *InitProducerIDResponse) fields(c *codec, _ int16) {
	c.unusedInt32(0) // Throttle time.
	c.errorCode(&r.Error)
	c.int64(&r.ProducerID)
	c.int16(&r.ProducerEpoch)
}
