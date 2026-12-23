// Package group coordinates consumer groups. It decides who is a member, passes the
// partitions that the leader of a group assigned to the others, and keeps the offsets
// of the groups on disk.
package group

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"
	"uuid"

	"github.com/thirathawat/event-broker/internal/atomicfile"
)

// Errors that tell a client what is wrong with its request.
var (
	ErrInvalidGroupID        = errors.New("group ID is empty")
	ErrInvalidSessionTimeout = fmt.Errorf("session timeout must be from %s to %s", minSessionTimeout, maxSessionTimeout)
	ErrInconsistentProtocol  = errors.New("no protocol that all members of the group support")
	ErrUnknownMember         = errors.New("not a member of the group")
	ErrIllegalGeneration     = errors.New("not the current generation of the group")
	ErrRebalancing           = errors.New("group is rebalancing")
)

// The limits are the defaults in Kafka.
const (
	minSessionTimeout = 6 * time.Second
	maxSessionTimeout = 30 * time.Minute
	// newMemberTimeout is how long a new member can wait for its first generation. It
	// keeps clients that disconnect and try again from filling the group.
	newMemberTimeout = 5 * time.Minute
	// offsetsLifetime is how long to keep the offsets of a group without members.
	offsetsLifetime = 7 * 24 * time.Hour
)

// NoGeneration is the generation in a commit from a client that isn't a member.
const NoGeneration = -1

// Coordinator keeps the consumer groups. It's safe for concurrent use.
type Coordinator struct {
	dir    string
	logger *slog.Logger

	// mu protects the map. Don't lock it while a group is locked.
	mu     sync.Mutex
	groups map[string]*group
}

// Open returns a coordinator with the groups whose offsets are in dir. It creates dir
// if it doesn't exist, but not its parent. Only one coordinator can use a directory at
// a time.
func Open(dir string, logger *slog.Logger) (*Coordinator, error) {
	if err := atomicfile.CreateDir(dir); err != nil {
		return nil, err
	}
	groups, err := readGroups(dir)
	if err != nil {
		return nil, err
	}
	return &Coordinator{dir: dir, logger: logger, groups: groups}, nil
}

// lockGroup returns the group with an ID and locks it. It returns nil if the group
// doesn't exist.
func (c *Coordinator) lockGroup(id string) *group {
	for {
		c.mu.Lock()
		g := c.groups[id]
		c.mu.Unlock()
		if g == nil {
			return nil
		}
		g.mu.Lock()
		if !g.deleted {
			return g
		}
		g.mu.Unlock()
	}
}

// lockOrCreateGroup is like lockGroup, but creates the group if it doesn't exist.
func (c *Coordinator) lockOrCreateGroup(id string) *group {
	for {
		c.mu.Lock()
		if c.groups[id] == nil {
			c.groups[id] = &group{id: id, used: time.Now(), offsets: Offsets{}}
		}
		c.mu.Unlock()
		if g := c.lockGroup(id); g != nil {
			return g
		}
	}
}

// Join makes a client a member of a group, or lets a member take part in the next
// generation. It returns when all other members joined too, or the slow ones are
// removed. Then the leader has to call Sync with the assignments.
func (c *Coordinator) Join(ctx context.Context, groupID string, request JoinRequest) (Generation, error) {
	if groupID == "" {
		return Generation{}, ErrInvalidGroupID
	}
	if request.SessionTimeout < minSessionTimeout || request.SessionTimeout > maxSessionTimeout {
		return Generation{}, ErrInvalidSessionTimeout
	}
	lock := c.lockOrCreateGroup
	if request.MemberID != "" {
		lock = c.lockGroup // A new group can't have the member.
	}
	g := lock(groupID)
	if g == nil {
		return Generation{}, ErrUnknownMember
	}
	joined, err := g.join(request)
	g.mu.Unlock()
	if err != nil {
		return Generation{}, err
	}
	return wait(ctx, joined)
}

// Sync returns the assignment of a member. If the member is the leader, it passes the
// assignments of all members by ID. Otherwise, Sync waits for the leader.
func (c *Coordinator) Sync(ctx context.Context, groupID, memberID string, generation int32, assignments map[string][]byte) ([]byte, error) {
	g := c.lockGroup(groupID)
	if g == nil {
		return nil, ErrUnknownMember
	}
	synced, err := g.sync(memberID, generation, assignments)
	g.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return wait(ctx, synced)
}

// Heartbeat keeps a member in its group. The error is ErrRebalancing if the member has
// to join again.
func (c *Coordinator) Heartbeat(groupID, memberID string, generation int32) error {
	g := c.lockGroup(groupID)
	if g == nil {
		return ErrUnknownMember
	}
	defer g.mu.Unlock()
	return g.heartbeat(memberID, generation)
}

// Leave removes a member from its group.
func (c *Coordinator) Leave(groupID, memberID string) error {
	g := c.lockGroup(groupID)
	if g == nil {
		return ErrUnknownMember
	}
	defer g.mu.Unlock()
	m := g.find(memberID)
	if m == nil {
		return ErrUnknownMember
	}
	g.remove(m)
	return nil
}

// Commit saves offsets of a group. When it returns, they survive a power loss. A
// client that isn't a member passes [NoGeneration], and can commit only while the group
// has no members.
func (c *Coordinator) Commit(groupID, memberID string, generation int32, offsets Offsets) error {
	if groupID == "" {
		return ErrInvalidGroupID
	}
	lock := c.lockOrCreateGroup
	if generation >= 0 {
		lock = c.lockGroup // A new group can't have the generation.
	}
	g := lock(groupID)
	if g == nil {
		return ErrUnknownMember
	}
	defer g.mu.Unlock()
	if err := g.checkCommit(memberID, generation); err != nil {
		return err
	}
	all := maps.Clone(g.offsets)
	maps.Copy(all, offsets)
	return g.save(c.dir, all, time.Now())
}

// Offsets returns the saved offsets of a group.
func (c *Coordinator) Offsets(groupID string) Offsets {
	g := c.lockGroup(groupID)
	if g == nil {
		return nil
	}
	defer g.mu.Unlock()
	return maps.Clone(g.offsets)
}

// deleteInterval gives the members of a group time to join again after a restart.
const deleteInterval = time.Hour

// Maintain deletes groups after offsetsLifetime without members and commits, until ctx
// is canceled.
func (c *Coordinator) Maintain(ctx context.Context) {
	ticker := time.NewTicker(deleteInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if err := c.deleteUnused(); err != nil {
			c.logger.Error("delete unused groups", "error", err)
		}
	}
}

func (c *Coordinator) deleteUnused() error {
	return c.forEachGroup(func(g *group) error { return g.deleteIfUnused(c.dir) })
}

// ForgetTopic deletes the offsets of all groups for a deleted topic.
func (c *Coordinator) ForgetTopic(topic uuid.UUID) error {
	return c.forEachGroup(func(g *group) error { return g.forgetTopic(c.dir, topic) })
}

// forEachGroup calls change with each group locked, and removes the groups that are
// deleted then.
func (c *Coordinator) forEachGroup(change func(*group) error) error {
	c.mu.Lock()
	ids := slices.Collect(maps.Keys(c.groups))
	c.mu.Unlock()
	var errs []error
	for _, id := range ids {
		g := c.lockGroup(id)
		if g == nil {
			continue
		}
		err := change(g)
		deleted := g.deleted
		g.mu.Unlock()
		if err != nil {
			errs = append(errs, fmt.Errorf("group %q: %w", id, err))
		}
		if deleted {
			c.mu.Lock()
			delete(c.groups, id)
			c.mu.Unlock()
		}
	}
	return errors.Join(errs...)
}

// result is the end of a wait for the other members of a group.
type result[T any] struct {
	value T
	err   error
}

func wait[T any](ctx context.Context, c <-chan result[T]) (T, error) {
	select {
	case r := <-c:
		return r.value, r.err
	case <-ctx.Done():
		var zero T
		return zero, ctx.Err()
	}
}
