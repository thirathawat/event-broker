package group

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"
	"weak"
)

const (
	sessionTimeout   = 10 * time.Second
	rebalanceTimeout = 30 * time.Second
)

func newCoordinator(t *testing.T) *Coordinator {
	t.Helper()
	c, err := Open(t.TempDir(), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func joinRequest(memberID string, protocols ...string) JoinRequest {
	if len(protocols) == 0 {
		protocols = []string{"range"}
	}
	request := JoinRequest{
		MemberID:         memberID,
		SessionTimeout:   sessionTimeout,
		RebalanceTimeout: rebalanceTimeout,
		ProtocolType:     "consumer",
	}
	for _, name := range protocols {
		request.Protocols = append(request.Protocols, Protocol{Name: name, Metadata: []byte("topics for " + name)})
	}
	return request
}

type joinResult struct {
	Generation
	err error
}

// join joins in the background.
func join(t *testing.T, c *Coordinator, request JoinRequest) <-chan joinResult {
	t.Helper()
	result := make(chan joinResult, 1)
	go func() {
		generation, err := c.Join(t.Context(), "g", request)
		result <- joinResult{generation, err}
	}()
	synctest.Wait()
	return result
}

func receive[T any](t *testing.T, name string, c <-chan T) T {
	t.Helper()
	synctest.Wait()
	select {
	case v := <-c:
		return v
	default:
		t.Fatalf("%s is still waiting", name)
		panic("unreachable")
	}
}

func checkWaiting[T any](t *testing.T, name string, c <-chan T) {
	t.Helper()
	synctest.Wait()
	select {
	case v := <-c:
		t.Fatalf("%s returned %+v, want it to wait", name, v)
	default:
	}
}

// startGroup makes a stable group with one member, and returns its ID.
func startGroup(t *testing.T, c *Coordinator) string {
	t.Helper()
	joined := receive(t, "Join", join(t, c, joinRequest("")))
	if joined.err != nil {
		t.Fatal(joined.err)
	}
	id := joined.MemberID
	if _, err := c.Sync(t.Context(), "g", id, joined.Number, map[string][]byte{id: []byte("all")}); err != nil {
		t.Fatal(err)
	}
	return id
}

func TestFirstMemberLeadsTheGroup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCoordinator(t)
		got := receive(t, "Join", join(t, c, joinRequest("", "range", "sticky")))
		if got.err != nil {
			t.Fatal(got.err)
		}
		id := got.MemberID
		want := Generation{
			Number:   1,
			Protocol: "range",
			LeaderID: id,
			MemberID: id,
			Members:  []Member{{ID: id, Metadata: []byte("topics for range")}},
		}
		if id == "" || !reflect.DeepEqual(got.Generation, want) {
			t.Errorf("Join = %+v, want %+v", got.Generation, want)
		}
		if err := c.Heartbeat("g", id, 1); err != nil {
			t.Errorf("Heartbeat before Sync: %v", err)
		}
		assignment, err := c.Sync(t.Context(), "g", id, 1, map[string][]byte{id: []byte("all")})
		if err != nil || string(assignment) != "all" {
			t.Errorf("Sync = %q, %v, want all", assignment, err)
		}
		if again, err := c.Sync(t.Context(), "g", id, 1, nil); err != nil || string(again) != "all" {
			t.Errorf("repeated Sync = %q, %v, want all", again, err)
		}
	})
}

func TestSecondMemberStartsARebalance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCoordinator(t)
		first := startGroup(t, c)
		secondJoin := join(t, c, joinRequest(""))
		checkWaiting(t, "Join of the second member", secondJoin)
		if err := c.Heartbeat("g", first, 1); !errors.Is(err, ErrRebalancing) {
			t.Errorf("Heartbeat of the first member = %v, want ErrRebalancing", err)
		}
		firstJoin := join(t, c, joinRequest(first))
		a, b := receive(t, "first Join", firstJoin), receive(t, "second Join", secondJoin)
		if a.Number != 2 || b.Number != 2 || a.LeaderID != first || b.LeaderID != first {
			t.Errorf("Join = %+v and %+v, want generation 2 led by %s", a, b, first)
		}
		if len(a.Members) != 2 || b.Members != nil {
			t.Errorf("members = %v and %v, want both only for the leader", a.Members, b.Members)
		}

		second := b.MemberID
		assigned := make(chan string, 1)
		go func() {
			assignment, err := c.Sync(t.Context(), "g", second, 2, nil)
			if err != nil {
				t.Error(err)
			}
			assigned <- string(assignment)
		}()
		checkWaiting(t, "Sync before the leader", assigned)
		assignments := map[string][]byte{first: []byte("one"), second: []byte("two")}
		if got, err := c.Sync(t.Context(), "g", first, 2, assignments); err != nil || string(got) != "one" {
			t.Errorf("Sync of the leader = %q, %v, want one", got, err)
		}
		if got := receive(t, "Sync", assigned); got != "two" {
			t.Errorf("Sync of the second member = %q, want two", got)
		}
		if err := c.Heartbeat("g", second, 2); err != nil {
			t.Errorf("Heartbeat after Sync: %v", err)
		}
	})
}

func TestJoinChoosesACommonProtocol(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCoordinator(t)
		first := receive(t, "Join", join(t, c, joinRequest("", "sticky", "range"))).MemberID
		second := join(t, c, joinRequest("", "range"))
		receive(t, "Join", join(t, c, joinRequest(first, "sticky", "range")))
		if got := receive(t, "Join", second).Protocol; got != "range" {
			t.Errorf("Protocol = %q, want range", got)
		}
		if got := receive(t, "Join", join(t, c, joinRequest("", "other"))); !errors.Is(got.err, ErrInconsistentProtocol) {
			t.Errorf("Join without a common protocol = %v, want ErrInconsistentProtocol", got.err)
		}
		if got := receive(t, "Join", join(t, c, joinRequest(first, "other"))); !errors.Is(got.err, ErrInconsistentProtocol) {
			t.Errorf("Join of a member without a common protocol = %v, want ErrInconsistentProtocol", got.err)
		}
		otherType := joinRequest("")
		otherType.ProtocolType = "connect"
		if got := receive(t, "Join", join(t, c, otherType)); !errors.Is(got.err, ErrInconsistentProtocol) {
			t.Errorf("Join with another type = %v, want ErrInconsistentProtocol", got.err)
		}
	})
}

func TestSlowMemberIsRemovedFromTheRebalance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCoordinator(t)
		slow := startGroup(t, c)
		joined := join(t, c, joinRequest(""))
		for range 6 { // The slow member is alive, but doesn't join.
			time.Sleep(rebalanceTimeout/6 - time.Millisecond)
			if err := c.Heartbeat("g", slow, 1); !errors.Is(err, ErrRebalancing) {
				t.Fatalf("Heartbeat = %v, want ErrRebalancing", err)
			}
		}
		checkWaiting(t, "Join", joined)
		time.Sleep(6 * time.Millisecond)
		got := receive(t, "Join", joined)
		if got.err != nil || got.Number != 2 || len(got.Members) != 1 || got.LeaderID != got.MemberID {
			t.Errorf("Join = %+v, want generation 2 with only the new member", got)
		}
		if err := c.Heartbeat("g", got.MemberID, 2); err != nil {
			t.Errorf("Heartbeat of the new member: %v", err)
		}
		if err := c.Heartbeat("g", slow, 1); !errors.Is(err, ErrUnknownMember) {
			t.Errorf("Heartbeat of the slow member = %v, want ErrUnknownMember", err)
		}
	})
}

func TestSilentMemberIsRemoved(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCoordinator(t)
		id := startGroup(t, c)
		time.Sleep(sessionTimeout - time.Millisecond)
		if err := c.Heartbeat("g", id, 1); err != nil {
			t.Fatalf("Heartbeat before the timeout: %v", err)
		}
		time.Sleep(sessionTimeout + time.Millisecond)
		if err := c.Heartbeat("g", id, 1); !errors.Is(err, ErrUnknownMember) {
			t.Errorf("Heartbeat after the timeout = %v, want ErrUnknownMember", err)
		}
	})
}

func TestSilentMemberStartsARebalance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCoordinator(t)
		silent := startGroup(t, c)
		joined := join(t, c, joinRequest(""))
		time.Sleep(sessionTimeout + time.Millisecond)
		got := receive(t, "Join", joined)
		if got.err != nil || slices.ContainsFunc(got.Members, func(m Member) bool { return m.ID == silent }) {
			t.Errorf("Join = %+v, want a generation without the silent member", got)
		}
	})
}

func TestLeaderThatNeverAssignsIsRemoved(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCoordinator(t)
		leader := startGroup(t, c)
		secondJoin := join(t, c, joinRequest(""))
		receive(t, "Join", join(t, c, joinRequest(leader)))
		second := receive(t, "Join", secondJoin).MemberID
		synced := make(chan error, 1)
		go func() {
			_, err := c.Sync(t.Context(), "g", second, 2, nil)
			synced <- err
		}()
		time.Sleep(sessionTimeout + time.Millisecond)
		if err := receive(t, "Sync", synced); !errors.Is(err, ErrRebalancing) {
			t.Errorf("Sync = %v, want ErrRebalancing", err)
		}
		if got := receive(t, "Join", join(t, c, joinRequest(second))); got.err != nil || got.LeaderID != second {
			t.Errorf("Join = %+v, want the second member to lead", got)
		}
	})
}

func TestMembersThatNeverSyncAreRemoved(t *testing.T) {
	tests := map[string]struct {
		leaderSyncs bool
		want        error
	}{
		"leader":   {false, ErrRebalancing},
		"follower": {true, nil},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := newCoordinator(t)
				leader := startGroup(t, c)
				secondJoin := join(t, c, joinRequest(""))
				receive(t, "Join", join(t, c, joinRequest(leader)))
				follower := receive(t, "Join", secondJoin).MemberID
				active, lazy := follower, leader
				if test.leaderSyncs {
					active, lazy = leader, follower
				}
				synced := make(chan error, 1)
				go func() {
					_, err := c.Sync(t.Context(), "g", active, 2, nil)
					synced <- err
				}()
				for range 7 { // Longer than the rebalance timeout.
					time.Sleep(sessionTimeout / 2)
					err := c.Heartbeat("g", lazy, 2)
					if err != nil && !errors.Is(err, ErrUnknownMember) {
						t.Fatal(err)
					}
					if test.leaderSyncs {
						if err := c.Heartbeat("g", active, 2); err != nil && !errors.Is(err, ErrRebalancing) {
							t.Fatal(err)
						}
					}
				}
				if err := receive(t, "Sync", synced); !errors.Is(err, test.want) {
					t.Errorf("Sync = %v, want %v", err, test.want)
				}
				if err := c.Heartbeat("g", lazy, 2); !errors.Is(err, ErrUnknownMember) {
					t.Errorf("Heartbeat of the lazy member = %v, want ErrUnknownMember", err)
				}
			})
		})
	}
}

func TestLeavingStartsARebalance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCoordinator(t)
		first := startGroup(t, c)
		secondJoin := join(t, c, joinRequest(""))
		if err := c.Leave("g", first); err != nil {
			t.Fatal(err)
		}
		if got := receive(t, "Join", secondJoin); got.err != nil || got.LeaderID != got.MemberID {
			t.Errorf("Join = %+v, want the second member to lead", got)
		}
		if err := c.Leave("g", first); !errors.Is(err, ErrUnknownMember) {
			t.Errorf("second Leave = %v, want ErrUnknownMember", err)
		}
	})
}

func TestCanceledRequestsReturn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCoordinator(t)
		id := startGroup(t, c)
		ctx, cancel := context.WithCancel(t.Context())
		canceled := make(chan error, 1)
		go func() {
			_, err := c.Join(ctx, "g", joinRequest(""))
			canceled <- err
		}()
		checkWaiting(t, "Join", canceled)
		cancel()
		if err := receive(t, "Join", canceled); !errors.Is(err, context.Canceled) {
			t.Errorf("Join = %v, want context.Canceled", err)
		}
		follower := slices.IndexFunc(receive(t, "Join", join(t, c, joinRequest(id))).Members, func(m Member) bool { return m.ID != id })
		if follower < 0 {
			t.Fatal("canceled member isn't in the group")
		}
		time.Sleep(sessionTimeout + time.Millisecond) // Nobody answers for the canceled member.
		if got := receive(t, "Join", join(t, c, joinRequest(""))); got.err != nil || len(got.Members) != 1 {
			t.Errorf("Join = %+v, want a generation with one member", got)
		}
	})
}

func TestRejoinWithoutChangesKeepsTheGeneration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCoordinator(t)
		leader := startGroup(t, c)
		secondJoin := join(t, c, joinRequest(""))
		receive(t, "Join", join(t, c, joinRequest(leader)))
		second := receive(t, "Join", secondJoin).MemberID
		// The response got lost, so the follower asks again.
		if got := receive(t, "Join", join(t, c, joinRequest(second))); got.err != nil || got.Number != 2 {
			t.Errorf("repeated Join = %+v, want generation 2", got)
		}
		if _, err := c.Sync(t.Context(), "g", leader, 2, nil); err != nil {
			t.Fatal(err)
		}
		// The leader joins again when it wants a new assignment.
		checkWaiting(t, "Join of the leader", join(t, c, joinRequest(leader)))
		if err := c.Heartbeat("g", second, 2); !errors.Is(err, ErrRebalancing) {
			t.Errorf("Heartbeat = %v, want ErrRebalancing", err)
		}
	})
}

func TestRequestsAreChecked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCoordinator(t)
		id := startGroup(t, c)
		short, long, none := joinRequest(""), joinRequest(""), joinRequest("")
		short.SessionTimeout = time.Second
		long.SessionTimeout = time.Hour
		none.Protocols = nil
		joins := map[string]struct {
			request JoinRequest
			want    error
		}{
			"short session":  {short, ErrInvalidSessionTimeout},
			"long session":   {long, ErrInvalidSessionTimeout},
			"no protocol":    {none, ErrInconsistentProtocol},
			"unknown member": {joinRequest("stranger"), ErrUnknownMember},
		}
		for name, test := range joins {
			if _, err := c.Join(t.Context(), "g", test.request); !errors.Is(err, test.want) {
				t.Errorf("Join with %s = %v, want %v", name, err, test.want)
			}
		}
		if _, err := c.Join(t.Context(), "", joinRequest("")); !errors.Is(err, ErrInvalidGroupID) {
			t.Errorf("Join without a group ID = %v, want ErrInvalidGroupID", err)
		}
		checks := []struct {
			member     string
			generation int32
			want       error
		}{{id, 0, ErrIllegalGeneration}, {id, 2, ErrIllegalGeneration}, {"stranger", 1, ErrUnknownMember}, {"", 1, ErrUnknownMember}}
		for _, test := range checks {
			if err := c.Heartbeat("g", test.member, test.generation); !errors.Is(err, test.want) {
				t.Errorf("Heartbeat(%q, %d) = %v, want %v", test.member, test.generation, err, test.want)
			}
			if _, err := c.Sync(t.Context(), "g", test.member, test.generation, nil); !errors.Is(err, test.want) {
				t.Errorf("Sync(%q, %d) = %v, want %v", test.member, test.generation, err, test.want)
			}
			err := c.Commit("g", test.member, test.generation, nil)
			if !errors.Is(err, test.want) {
				t.Errorf("Commit(%q, %d) = %v, want %v", test.member, test.generation, err, test.want)
			}
		}
		if _, err := c.Join(t.Context(), "g", joinRequest(id, "other")); err != nil {
			t.Errorf("Join of the only member with another protocol: %v", err)
		}
		if err := c.Heartbeat("other", id, 1); !errors.Is(err, ErrUnknownMember) {
			t.Errorf("Heartbeat to an unknown group = %v, want ErrUnknownMember", err)
		}
		if err := c.Heartbeat("g", id, 2); err != nil {
			t.Errorf("Heartbeat after rejected requests: %v", err)
		}
	})
}

func TestDeletedGroupsAreFreed(t *testing.T) {
	c := newCoordinator(t)
	request := joinRequest("")
	request.RebalanceTimeout = time.Hour
	joined, err := c.Join(t.Context(), "g", request)
	if err != nil {
		t.Fatal(err)
	}
	deleted := weak.Make(c.groups["g"])
	if err := c.Leave("g", joined.MemberID); err != nil {
		t.Fatal(err)
	}
	if err := c.deleteUnused(); err != nil {
		t.Fatal(err)
	}
	for range 100 { // The runtime removes stopped timers a little later.
		runtime.GC()
		if deleted.Value() == nil {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Error("deleted group is still in memory")
}

func TestNewMembersWaitForALimitedTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCoordinator(t)
		request := joinRequest("")
		request.RebalanceTimeout = time.Hour
		busy := receive(t, "Join", join(t, c, request)).MemberID
		if _, err := c.Sync(t.Context(), "g", busy, 1, nil); err != nil {
			t.Fatal(err)
		}
		joined := join(t, c, joinRequest(""))
		for start := time.Now(); time.Since(start) < newMemberTimeout; time.Sleep(sessionTimeout / 2) {
			checkWaiting(t, "Join", joined)
			if err := c.Heartbeat("g", busy, 1); !errors.Is(err, ErrRebalancing) {
				t.Fatalf("Heartbeat = %v, want ErrRebalancing", err)
			}
		}
		if got := receive(t, "Join", joined); !errors.Is(got.err, ErrUnknownMember) {
			t.Errorf("Join = %+v, want ErrUnknownMember", got)
		}
		if got := receive(t, "Join", join(t, c, joinRequest(busy))); got.err != nil || len(got.Members) != 1 {
			t.Errorf("Join = %+v, want a generation with one member", got)
		}
	})
}

func TestRejectedRequestsCreateNoGroup(t *testing.T) {
	c := newCoordinator(t)
	if _, err := c.Join(t.Context(), "g", joinRequest("stranger")); !errors.Is(err, ErrUnknownMember) {
		t.Errorf("Join = %v, want ErrUnknownMember", err)
	}
	if err := c.Commit("g", "stranger", 1, nil); !errors.Is(err, ErrUnknownMember) {
		t.Errorf("Commit = %v, want ErrUnknownMember", err)
	}
	if len(c.groups) != 0 {
		t.Errorf("coordinator has %d groups, want none", len(c.groups))
	}
}

func TestSyncDuringARebalance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCoordinator(t)
		id := startGroup(t, c)
		join(t, c, joinRequest(""))
		if _, err := c.Sync(t.Context(), "g", id, 1, nil); !errors.Is(err, ErrRebalancing) {
			t.Errorf("Sync = %v, want ErrRebalancing", err)
		}
	})
}

func TestJoinWhileGroupsAreDeleted(t *testing.T) {
	c := newCoordinator(t)
	var clients sync.WaitGroup
	done := make(chan struct{})
	for i := range 4 {
		clients.Go(func() {
			group := strconv.Itoa(i % 2)
			for range 500 {
				request := joinRequest("")
				request.RebalanceTimeout = time.Millisecond
				joined, err := c.Join(t.Context(), group, request)
				if err != nil {
					t.Error(err)
					return
				}
				// Another client can start a rebalance, which removes the member.
				if err := c.Leave(group, joined.MemberID); err != nil && !errors.Is(err, ErrUnknownMember) {
					t.Error(err)
				}
			}
		})
	}
	go func() {
		clients.Wait()
		close(done)
	}()
	for {
		if err := c.deleteUnused(); err != nil {
			t.Error(err)
		}
		select {
		case <-done:
			if err := c.deleteUnused(); err != nil || len(c.groups) != 0 {
				t.Errorf("coordinator has %d groups, %v, want none", len(c.groups), err)
			}
			return
		default:
		}
	}
}
