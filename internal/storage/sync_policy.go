package storage

import (
	"fmt"
	"strings"
)

// SyncPolicy says when records are flushed to disk, so that they survive a power
// loss. A crash of only the process loses no record under any policy.
type SyncPolicy int

// The sync policies.
const (
	EverySecond SyncPolicy = iota // [Store.Maintain] flushes them.
	Always                        // [Partition.Append] returns after the flush.
	Never                         // The operating system decides.
)

var syncPolicyNames = []string{EverySecond: "everysec", Always: "always", Never: "no"}

// MarshalText implements encoding.TextMarshaler.
func (p SyncPolicy) MarshalText() ([]byte, error) {
	return []byte(syncPolicyNames[p]), nil
}

// UnmarshalText implements encoding.TextUnmarshaler.
func (p *SyncPolicy) UnmarshalText(text []byte) error {
	for policy, name := range syncPolicyNames {
		if name == string(text) {
			*p = SyncPolicy(policy)
			return nil
		}
	}
	return fmt.Errorf("must be one of %s", strings.Join(syncPolicyNames, ", "))
}
