package group

import (
	"bytes"
	"maps"
	"slices"
	"sync"
	"time"
	"uuid"
)

// state is the step of a group on the way to a generation with assignments.
type state int

const (
	empty   state = iota
	joining       // Waits until all members join.
	syncing       // Waits for the assignments from the leader.
	stable
)

// JoinRequest describes a client that wants to be in a group.
type JoinRequest struct {
	// MemberID is empty for a new member.
	MemberID string
	// SessionTimeout is how long a member can be silent before it is removed.
	SessionTimeout time.Duration
	// RebalanceTimeout is how long to wait for the member at each step of a new
	// generation.
	RebalanceTimeout time.Duration
	ProtocolType     string
	// Protocols starts with the one that the member prefers.
	Protocols []Protocol
}

// Protocol is a way to divide partitions. The metadata is for the leader.
type Protocol struct {
	Name     string
	Metadata []byte
}

// Generation is a set of members with assignments.
type Generation struct {
	Number   int32
	Protocol string
	LeaderID string
	// MemberID is the member that joined.
	MemberID string
	// Members is empty except for the leader.
	Members []Member
}

// Member is a member of a group with its metadata for the chosen protocol.
type Member struct {
	ID       string
	Metadata []byte
}

// group is a consumer group. The caller of its methods holds mu.
type group struct {
	id string

	mu         sync.Mutex
	deleted    bool // The coordinator has a new group with the ID, or none.
	state      state
	generation int32
	members    []*member // In the order in which they became members.
	// protocolType, protocol, and leaderID are those of the current generation.
	protocolType string
	protocol     string
	leaderID     string
	// timer limits the time that members have for the current step, or is nil.
	timer *time.Timer

	offsets Offsets
	// used is the last commit or the last time that a member left. It doesn't count
	// while there are members.
	used time.Time
	// savedUse is the time in the file, or zero without a file.
	savedUse time.Time
}

type member struct {
	id               string
	sessionTimeout   time.Duration
	rebalanceTimeout time.Duration
	protocols        []Protocol
	assignment       []byte
	hasSynced        bool // Whether the member called Sync in this generation.

	// At most one of the channels is set, while the client waits for a response.
	joined chan result[Generation]
	synced chan result[[]byte]

	// session removes the member at the deadline, unless the client waits then.
	session  *time.Timer
	deadline time.Time
	// isNew is true until the first generation with the member. Until then, the deadline
	// also counts while the client waits.
	isNew bool
}

func (m *member) isWaiting() bool { return m.joined != nil || m.synced != nil }

func (m *member) answerJoin(generation Generation, err error) {
	if m.joined != nil {
		m.joined <- result[Generation]{generation, err}
		m.joined = nil
	}
}

func (m *member) answerSync(assignment []byte, err error) {
	if m.synced != nil {
		m.synced <- result[[]byte]{assignment, err}
		m.synced = nil
	}
}

func (g *group) find(id string) *member {
	i := slices.IndexFunc(g.members, func(m *member) bool { return m.id == id })
	if i < 0 {
		return nil
	}
	return g.members[i]
}

// member returns the member with an ID if its generation is the current one.
func (g *group) member(id string, generation int32) (*member, error) {
	m := g.find(id)
	if m == nil {
		return nil, ErrUnknownMember
	}
	if generation != g.generation {
		return nil, ErrIllegalGeneration
	}
	return m, nil
}

// keepAlive starts the session timeout of a member again.
func (g *group) keepAlive(m *member) {
	if m.isWaiting() {
		return
	}
	m.deadline = time.Now().Add(m.sessionTimeout)
	m.session.Reset(m.sessionTimeout)
}

// addMember adds a member that waits for its first generation.
func (g *group) addMember() *member {
	m := &member{id: uuid.New().String(), isNew: true, deadline: time.Now().Add(newMemberTimeout)}
	m.session = time.AfterFunc(newMemberTimeout, func() { g.endSession(m) })
	g.members = append(g.members, m)
	return m
}

func (g *group) endSession(m *member) {
	g.mu.Lock()
	defer g.mu.Unlock()
	// The member might have been active while this waited for the lock.
	if !slices.Contains(g.members, m) || m.isWaiting() && !m.isNew || time.Now().Before(m.deadline) {
		return
	}
	g.remove(m)
}

// remove removes a member, and lets the others share its partitions.
func (g *group) remove(m *member) {
	g.members = slices.DeleteFunc(g.members, func(other *member) bool { return other == m })
	m.session.Stop()
	m.answerJoin(Generation{}, ErrUnknownMember)
	m.answerSync(nil, ErrUnknownMember)
	if len(g.members) == 0 {
		g.state = empty
		g.used = time.Now()
		g.stopTimer()
		return
	}
	g.rebalance()
}

// join adds or updates a member. The result is sent when the generation is complete.
func (g *group) join(request JoinRequest) (<-chan result[Generation], error) {
	m := g.find(request.MemberID)
	if m == nil && request.MemberID != "" {
		return nil, ErrUnknownMember
	}
	if !g.supports(request, m) {
		return nil, ErrInconsistentProtocol
	}
	isUnchanged := m != nil && slices.EqualFunc(m.protocols, request.Protocols, func(a, b Protocol) bool {
		return a.Name == b.Name && bytes.Equal(a.Metadata, b.Metadata)
	})
	if m == nil {
		m = g.addMember()
	}
	m.sessionTimeout = request.SessionTimeout
	m.rebalanceTimeout = request.RebalanceTimeout
	m.protocols = cloneProtocols(request.Protocols)
	g.protocolType = request.ProtocolType

	// Only the newest request of a member gets the generation.
	m.answerJoin(Generation{}, ErrRebalancing)
	m.answerSync(nil, ErrRebalancing)
	joined := make(chan result[Generation], 1)
	m.joined = joined
	// The leader joins again without a change when it wants to assign partitions again.
	if isUnchanged && (g.state == syncing || g.state == stable && m.id != g.leaderID) {
		m.answerJoin(g.current(m), nil)
		g.keepAlive(m)
		return joined, nil
	}
	g.rebalance()
	return joined, nil
}

// cloneProtocols copies protocols, because their metadata shares memory with the whole
// request.
func cloneProtocols(protocols []Protocol) []Protocol {
	clones := slices.Clone(protocols)
	for i := range clones {
		clones[i].Metadata = bytes.Clone(clones[i].Metadata)
	}
	return clones
}

// supports reports whether the group has a protocol left if a client joins. The client
// replaces the member m, unless that is nil.
func (g *group) supports(request JoinRequest, m *member) bool {
	others := slices.DeleteFunc(slices.Clone(g.members), func(other *member) bool { return other == m })
	if len(others) == 0 {
		return len(request.Protocols) > 0
	}
	common := commonProtocols(others)
	return request.ProtocolType == g.protocolType &&
		slices.ContainsFunc(request.Protocols, func(p Protocol) bool { return common[p.Name] })
}

// commonProtocols returns the names of the protocols that all members support. There
// must be a member.
func commonProtocols(members []*member) map[string]bool {
	common := protocolNames(members[0])
	for _, m := range members[1:] {
		names := protocolNames(m)
		maps.DeleteFunc(common, func(name string, _ bool) bool { return !names[name] })
	}
	return common
}

func protocolNames(m *member) map[string]bool {
	names := map[string]bool{}
	for _, p := range m.protocols {
		names[p.Name] = true
	}
	return names
}

// rebalance moves the group to a new generation after its members changed.
func (g *group) rebalance() {
	if g.state != joining {
		g.startJoin()
	}
	g.completeJoin()
}

// startJoin asks all members to join a new generation.
func (g *group) startJoin() {
	g.state = joining
	for _, m := range g.members {
		if m.synced != nil {
			m.answerSync(nil, ErrRebalancing)
			g.keepAlive(m)
		}
	}
	g.startTimer(g.endJoin)
}

// startTimer calls end, with the group locked, after the time that members have for a
// step.
func (g *group) startTimer(end func()) {
	g.stopTimer()
	var timer *time.Timer
	timer = time.AfterFunc(g.rebalanceTimeout(), func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		if g.timer == timer { // Otherwise, the step ended while this waited for the lock.
			end()
		}
	})
	g.timer = timer
}

func (g *group) stopTimer() {
	if g.timer != nil {
		g.timer.Stop()
		g.timer = nil
	}
}

// rebalanceTimeout returns the longest time that a member may need.
func (g *group) rebalanceTimeout() time.Duration {
	var timeout time.Duration
	for _, m := range g.members {
		timeout = max(timeout, m.rebalanceTimeout)
	}
	return timeout
}

// endJoin removes the members that didn't join in time.
func (g *group) endJoin() {
	g.removeAll(func(m *member) bool { return m.joined == nil })
}

// endSync removes the members that didn't call Sync in time.
func (g *group) endSync() {
	g.removeAll(func(m *member) bool { return !m.hasSynced })
}

// removeAll removes the members that are in the way of a generation. It chooses them
// before it removes the first one, because that can start the next generation.
func (g *group) removeAll(isMissing func(*member) bool) {
	missing := slices.DeleteFunc(slices.Clone(g.members), func(m *member) bool { return !isMissing(m) })
	for _, m := range missing {
		g.remove(m)
	}
}

// completeJoin starts the new generation if all members joined.
func (g *group) completeJoin() {
	if slices.ContainsFunc(g.members, func(m *member) bool { return m.joined == nil }) {
		return
	}
	g.state = syncing
	g.generation++
	g.protocol = g.chooseProtocol()
	if g.find(g.leaderID) == nil {
		g.leaderID = g.members[0].id
	}
	for _, m := range g.members {
		m.assignment = nil
		m.hasSynced = false
		m.isNew = false
		m.answerJoin(g.current(m), nil)
		g.keepAlive(m)
	}
	g.startTimer(g.endSync)
}

// chooseProtocol returns the protocol that most members prefer among those that all
// support.
func (g *group) chooseProtocol() string {
	common := commonProtocols(g.members)
	votes := map[string]int{}
	var chosen string
	for _, m := range g.members {
		// There is one, because supports rejects members without a common protocol.
		i := slices.IndexFunc(m.protocols, func(p Protocol) bool { return common[p.Name] })
		name := m.protocols[i].Name
		votes[name]++
		if votes[name] > votes[chosen] {
			chosen = name
		}
	}
	return chosen
}

// current describes the generation to a member.
func (g *group) current(m *member) Generation {
	generation := Generation{Number: g.generation, Protocol: g.protocol, LeaderID: g.leaderID, MemberID: m.id}
	if m.id != g.leaderID {
		return generation
	}
	for _, other := range g.members {
		// All members have the chosen protocol.
		i := slices.IndexFunc(other.protocols, func(p Protocol) bool { return p.Name == g.protocol })
		generation.Members = append(generation.Members, Member{ID: other.id, Metadata: other.protocols[i].Metadata})
	}
	return generation
}

// sync returns a channel that gets the assignment of a member.
func (g *group) sync(memberID string, generation int32, assignments map[string][]byte) (<-chan result[[]byte], error) {
	m, err := g.member(memberID, generation)
	if err != nil {
		return nil, err
	}
	if g.state == joining {
		g.keepAlive(m)
		return nil, ErrRebalancing
	}
	m.answerSync(nil, ErrRebalancing) // Only the newest request gets the assignment.
	synced := make(chan result[[]byte], 1)
	m.synced = synced
	m.hasSynced = true
	if g.state == syncing && memberID == g.leaderID {
		g.state = stable
		for _, other := range g.members {
			other.assignment = bytes.Clone(assignments[other.id])
		}
	}
	if g.state == stable {
		for _, other := range g.members {
			if other.synced != nil {
				other.answerSync(other.assignment, nil)
				g.keepAlive(other)
			}
		}
	}
	if !slices.ContainsFunc(g.members, func(m *member) bool { return !m.hasSynced }) {
		g.stopTimer()
	}
	return synced, nil
}

func (g *group) heartbeat(memberID string, generation int32) error {
	m, err := g.member(memberID, generation)
	if err != nil {
		return err
	}
	g.keepAlive(m)
	if g.state == joining {
		return ErrRebalancing
	}
	return nil
}

// checkCommit returns why a client can't commit offsets now, or nil if it can. Members
// can until they join the next generation, so that they can finish their work.
func (g *group) checkCommit(memberID string, generation int32) error {
	if generation < 0 && len(g.members) == 0 {
		return nil
	}
	m, err := g.member(memberID, generation)
	if err != nil {
		return err
	}
	g.keepAlive(m)
	if g.state == syncing {
		return ErrRebalancing
	}
	return nil
}

// save replaces the offsets on disk and in memory. The group was last used at used.
func (g *group) save(dir string, offsets Offsets, used time.Time) error {
	if err := writeOffsets(dir, g.id, used, offsets); err != nil {
		return err
	}
	g.offsets = offsets
	g.used = used
	g.savedUse = used
	return nil
}

// forgetTopic deletes the offsets for a topic.
func (g *group) forgetTopic(dir string, topic uuid.UUID) error {
	others := maps.Clone(g.offsets)
	maps.DeleteFunc(others, func(p Partition, _ Offset) bool { return p.Topic == topic })
	if len(others) == len(g.offsets) {
		return nil
	}
	return g.save(dir, others, g.used)
}

// usedPrecision is how old the time in the file can be. While there are members, it's
// updated about once a day, and it isn't when they leave.
const usedPrecision = 24 * time.Hour

func (g *group) deleteIfUnused(dir string) error {
	if len(g.members) > 0 {
		if len(g.offsets) > 0 && time.Since(g.savedUse) > usedPrecision-deleteInterval {
			return g.save(dir, g.offsets, time.Now())
		}
		return nil
	}
	if len(g.offsets) > 0 && time.Since(g.used) <= offsetsLifetime {
		return nil
	}
	if err := deleteOffsets(dir, g.id); err != nil {
		return err
	}
	g.deleted = true
	return nil
}
