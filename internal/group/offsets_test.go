package group

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"
	"uuid"
)

var (
	orders   = uuid.MustParse("0198c0de-0000-7000-8000-000000000001")
	payments = uuid.MustParse("0198c0de-0000-7000-8000-000000000002")
)

func TestOffsetsSurviveARestart(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "groups")
	c, err := Open(dir, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	note := "note"
	first := Offsets{
		{Topic: orders, Partition: 0}: {Offset: 5, LeaderEpoch: 0},
		{Topic: orders, Partition: 1}: {Offset: 6, LeaderEpoch: -1, Metadata: &note},
	}
	second := Offsets{{Topic: orders, Partition: 0}: {Offset: 7}, {Topic: payments, Partition: 0}: {Offset: 1}}
	name := "a/b " + strings.Repeat("ก", 200) // Not possible as the name of a file.
	for _, offsets := range []Offsets{first, second} {
		if err := c.Commit(name, "", NoGeneration, offsets); err != nil {
			t.Fatal(err)
		}
	}
	want := Offsets{
		{Topic: orders, Partition: 0}:   {Offset: 7},
		{Topic: orders, Partition: 1}:   {Offset: 6, LeaderEpoch: -1, Metadata: &note},
		{Topic: payments, Partition: 0}: {Offset: 1},
	}
	if got := c.Offsets(name); !reflect.DeepEqual(got, want) {
		t.Errorf("Offsets = %v, want %v", got, want)
	}
	if got := c.Offsets("other"); len(got) != 0 {
		t.Errorf("Offsets of another group = %v, want none", got)
	}
	c, err = Open(dir, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	if got := c.Offsets(name); !reflect.DeepEqual(got, want) {
		t.Errorf("Offsets after a restart = %v, want %v", got, want)
	}
}

func TestOpenRefusesBrokenOffsets(t *testing.T) {
	for name, content := range map[string]string{"no JSON": "{", "newer version": `{"version":2}`} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			c, err := Open(dir, slog.New(slog.DiscardHandler))
			if err != nil {
				t.Fatal(err)
			}
			if err := c.Commit("g", "", NoGeneration, Offsets{{Topic: orders}: {Offset: 1}}); err != nil {
				t.Fatal(err)
			}
			files, err := filepath.Glob(filepath.Join(dir, "*.json"))
			if err != nil || len(files) != 1 {
				t.Fatalf("files = %v, %v, want one", files, err)
			}
			if err := os.WriteFile(files[0], []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := Open(dir, slog.New(slog.DiscardHandler)); err == nil {
				t.Error("Open succeeded, want an error")
			}
		})
	}
}

func TestOnlyMembersCommitToAnActiveGroup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCoordinator(t)
		offsets := Offsets{{Topic: orders}: {Offset: 1}}
		id := startGroup(t, c)
		if err := c.Commit("g", "", NoGeneration, offsets); !errors.Is(err, ErrUnknownMember) {
			t.Errorf("Commit of a stranger = %v, want ErrUnknownMember", err)
		}
		if err := c.Commit("g", id, 1, offsets); err != nil {
			t.Errorf("Commit of the member: %v", err)
		}
		second := join(t, c, joinRequest(""))
		if err := c.Commit("g", id, 1, offsets); err != nil {
			t.Errorf("Commit before joining the rebalance: %v", err)
		}
		receive(t, "Join", join(t, c, joinRequest(id)))
		receive(t, "Join", second)
		if err := c.Commit("g", id, 2, offsets); !errors.Is(err, ErrRebalancing) {
			t.Errorf("Commit without an assignment = %v, want ErrRebalancing", err)
		}
		if err := c.Commit("", "", NoGeneration, offsets); err == nil {
			t.Error("Commit without a group ID succeeded")
		}
	})
}

func TestEmptyGroupsAcceptOffsetsWithoutAGeneration(t *testing.T) {
	c := newCoordinator(t)
	if err := c.Commit("g", "some client", NoGeneration, Offsets{{Topic: orders}: {Offset: 1}}); err != nil {
		t.Errorf("Commit: %v", err)
	}
}

func TestOffsetsLiveAWeekAfterTheLastMemberLeaves(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCoordinator(t)
		id := startGroup(t, c)
		if err := c.Commit("g", id, 1, Offsets{{Topic: orders}: {Offset: 1}}); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go c.Maintain(ctx)
		for range 3 * 24 * time.Hour / (sessionTimeout / 2) {
			time.Sleep(sessionTimeout / 2)
			if err := c.Heartbeat("g", id, 1); err != nil {
				t.Fatal(err)
			}
		}
		if err := c.Leave("g", id); err != nil {
			t.Fatal(err)
		}
		// The restart must not lose the time at which the member left.
		restarted, err := Open(c.dir, slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatal(err)
		}
		cancel()
		go restarted.Maintain(t.Context())
		time.Sleep(offsetsLifetime - time.Minute)
		if got := restarted.Offsets("g"); len(got) != 1 {
			t.Errorf("Offsets before the week ends = %v, want one", got)
		}
		time.Sleep(usedPrecision + 2*time.Hour)
		if got := restarted.Offsets("g"); len(got) != 0 {
			t.Errorf("Offsets after the week = %v, want none", got)
		}
	})
}

func TestOldOffsetsOfUnusedGroupsAreDeleted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCoordinator(t)
		offsets := Offsets{{Topic: orders}: {Offset: 1}}
		id := startGroup(t, c)
		if err := c.Commit("g", id, 1, offsets); err != nil {
			t.Fatal(err)
		}
		if err := c.Commit("unused", "", NoGeneration, offsets); err != nil {
			t.Fatal(err)
		}
		for range 7*24*time.Hour/(sessionTimeout/2) + 1 {
			time.Sleep(sessionTimeout / 2)
			if err := c.Heartbeat("g", id, 1); err != nil {
				t.Fatal(err)
			}
		}
		if err := c.deleteUnused(); err != nil {
			t.Fatal(err)
		}
		if got := c.Offsets("unused"); len(got) != 0 {
			t.Errorf("Offsets of the unused group = %v, want none", got)
		}
		// The time without members starts when the last one leaves.
		if err := c.Leave("g", id); err != nil {
			t.Fatal(err)
		}
		time.Sleep(6 * 24 * time.Hour)
		if err := c.deleteUnused(); err != nil {
			t.Fatal(err)
		}
		if got := c.Offsets("g"); len(got) != 1 {
			t.Errorf("Offsets after 6 days = %v, want one", got)
		}
		time.Sleep(25 * time.Hour)
		if err := c.deleteUnused(); err != nil {
			t.Fatal(err)
		}
		if got := c.Offsets("g"); len(got) != 0 {
			t.Errorf("Offsets after 7 days = %v, want none", got)
		}
		files, err := os.ReadDir(c.dir)
		if err != nil || len(files) != 0 {
			t.Errorf("files = %v, %v, want none", files, err)
		}
	})
}

func TestFailedCommitKeepsTheOldOffsets(t *testing.T) {
	c := newCoordinator(t)
	old := Offsets{{Topic: orders}: {Offset: 1}}
	if err := c.Commit("g", "", NoGeneration, old); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(c.dir); err != nil {
		t.Fatal(err)
	}
	if err := c.Commit("g", "", NoGeneration, Offsets{{Topic: orders}: {Offset: 2}}); err == nil {
		t.Error("Commit without its directory succeeded, want an error")
	}
	if got := c.Offsets("g"); !reflect.DeepEqual(got, old) {
		t.Errorf("Offsets = %v, want %v", got, old)
	}
}

func TestForgetTopic(t *testing.T) {
	c := newCoordinator(t)
	both := Offsets{{Topic: orders}: {Offset: 1}, {Topic: orders, Partition: 1}: {Offset: 2}, {Topic: payments}: {Offset: 3}}
	if err := c.Commit("g", "", NoGeneration, both); err != nil {
		t.Fatal(err)
	}
	if err := c.ForgetTopic(orders); err != nil {
		t.Fatal(err)
	}
	restarted, err := Open(c.dir, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	want := Offsets{{Topic: payments}: {Offset: 3}}
	for _, coordinator := range []*Coordinator{c, restarted} {
		if got := coordinator.Offsets("g"); !reflect.DeepEqual(got, want) {
			t.Errorf("Offsets = %v, want %v", got, want)
		}
	}
}
