package protocol

// CoordinatorType is what a client needs a coordinator for.
type CoordinatorType int8

// The coordinator types.
const (
	GroupCoordinator       CoordinatorType = 0
	TransactionCoordinator CoordinatorType = 1
)

// FindCoordinatorRequest asks for the broker that coordinates a group or a
// transaction.
type FindCoordinatorRequest struct {
	// Key is a group ID or a transactional ID, depending on KeyType.
	Key     string
	KeyType CoordinatorType
}

func (r *FindCoordinatorRequest) fields(c *codec, version int16) {
	c.string(&r.Key)
	if version >= 1 {
		c.int8((*int8)(&r.KeyType))
	}
}

// FindCoordinatorResponse has the address of the coordinator.
type FindCoordinatorResponse struct {
	Error        ErrorCode
	ErrorMessage *string
	Broker       Broker
}

func (r *FindCoordinatorResponse) fields(c *codec, version int16) {
	if version >= 1 {
		c.unusedInt32(0) // Throttle time.
	}
	c.errorCode(&r.Error)
	if version >= 1 {
		c.nullableString(&r.ErrorMessage)
	}
	r.Broker.fields(c)
}

// JoinGroupRequest makes a client a member of a group, and starts a new generation if
// something changes.
type JoinGroupRequest struct {
	GroupID            string
	SessionTimeoutMs   int32
	RebalanceTimeoutMs int32
	// MemberID is empty for a new member.
	MemberID     string
	ProtocolType string
	// Protocols starts with the one that the member prefers.
	Protocols []GroupProtocol
}

// GroupProtocol is a way to divide partitions that a member supports.
type GroupProtocol struct {
	Name string
	// Metadata is for the leader of the group.
	Metadata []byte
}

func (r *JoinGroupRequest) fields(c *codec, version int16) {
	c.string(&r.GroupID)
	c.int32(&r.SessionTimeoutMs)
	if version >= 1 {
		c.int32(&r.RebalanceTimeoutMs)
	} else if !c.encoding {
		r.RebalanceTimeoutMs = r.SessionTimeoutMs
	}
	c.string(&r.MemberID)
	c.string(&r.ProtocolType)
	array(c, &r.Protocols, func(p *GroupProtocol) {
		c.string(&p.Name)
		c.bytes(&p.Metadata)
	})
}

// JoinGroupResponse tells a member about the new generation.
type JoinGroupResponse struct {
	Error      ErrorCode
	Generation int32
	Protocol   string
	LeaderID   string
	MemberID   string
	// Members is empty except for the leader, which divides the partitions.
	Members []GroupMember
}

// GroupMember is a member of a group with its metadata for the chosen protocol.
type GroupMember struct {
	ID       string
	Metadata []byte
}

func (r *JoinGroupResponse) fields(c *codec, version int16) {
	if version >= 2 {
		c.unusedInt32(0) // Throttle time.
	}
	c.errorCode(&r.Error)
	c.int32(&r.Generation)
	c.string(&r.Protocol)
	c.string(&r.LeaderID)
	c.string(&r.MemberID)
	array(c, &r.Members, func(m *GroupMember) {
		c.string(&m.ID)
		c.bytes(&m.Metadata)
	})
}

// SyncGroupRequest asks for the partitions of a member. The request of the leader has
// the partitions of all members.
type SyncGroupRequest struct {
	GroupID     string
	Generation  int32
	MemberID    string
	Assignments []GroupAssignment
}

// GroupAssignment has the partitions of a member, in an encoding that only clients
// know.
type GroupAssignment struct {
	MemberID   string
	Assignment []byte
}

func (r *SyncGroupRequest) fields(c *codec, _ int16) {
	c.string(&r.GroupID)
	c.int32(&r.Generation)
	c.string(&r.MemberID)
	array(c, &r.Assignments, func(a *GroupAssignment) {
		c.string(&a.MemberID)
		c.bytes(&a.Assignment)
	})
}

// SyncGroupResponse has the partitions of a member.
type SyncGroupResponse struct {
	Error      ErrorCode
	Assignment []byte
}

func (r *SyncGroupResponse) fields(c *codec, version int16) {
	if version >= 1 {
		c.unusedInt32(0) // Throttle time.
	}
	c.errorCode(&r.Error)
	c.bytes(&r.Assignment)
}

// HeartbeatRequest keeps a member in its group.
type HeartbeatRequest struct {
	GroupID    string
	Generation int32
	MemberID   string
}

func (r *HeartbeatRequest) fields(c *codec, _ int16) {
	c.string(&r.GroupID)
	c.int32(&r.Generation)
	c.string(&r.MemberID)
}

// HeartbeatResponse tells a member whether it has to join again.
type HeartbeatResponse struct {
	Error ErrorCode
}

func (r *HeartbeatResponse) fields(c *codec, version int16) {
	if version >= 1 {
		c.unusedInt32(0) // Throttle time.
	}
	c.errorCode(&r.Error)
}

// LeaveGroupRequest removes a member from its group.
type LeaveGroupRequest struct {
	GroupID  string
	MemberID string
}

func (r *LeaveGroupRequest) fields(c *codec, _ int16) {
	c.string(&r.GroupID)
	c.string(&r.MemberID)
}

// LeaveGroupResponse is the result of a [LeaveGroupRequest].
type LeaveGroupResponse struct {
	Error ErrorCode
}

func (r *LeaveGroupResponse) fields(c *codec, version int16) {
	if version >= 1 {
		c.unusedInt32(0) // Throttle time.
	}
	c.errorCode(&r.Error)
}
