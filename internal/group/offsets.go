package group

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"
	"uuid"

	"github.com/thirathawat/event-broker/internal/atomicfile"
)

// Partition identifies a partition. It has the ID of the topic instead of the name, so
// that a new topic doesn't get the offsets of a deleted one.
type Partition struct {
	Topic     uuid.UUID
	Partition int32
}

// Offset is the next offset that a group reads from a partition.
type Offset struct {
	Offset      int64
	LeaderEpoch int32
	// Metadata is a note from the client.
	Metadata *string
}

// Offsets are the positions of a group.
type Offsets map[Partition]Offset

const (
	offsetsVersion = 1
	offsetsSuffix  = ".json"
)

// offsetsFile is the content of the file with the offsets of a group.
type offsetsFile struct {
	Version int    `json:"version"`
	Group   string `json:"group"`
	// Used is a time at which the group was in use. It can be usedPrecision older than
	// the last one.
	Used    time.Time     `json:"used"`
	Offsets []savedOffset `json:"offsets"`
}

type savedOffset struct {
	Topic       uuid.UUID `json:"topic"`
	Partition   int32     `json:"partition"`
	Offset      int64     `json:"offset"`
	LeaderEpoch int32     `json:"leaderEpoch"`
	Metadata    *string   `json:"metadata,omitempty"`
}

// offsetsPath returns the path of the file for a group. Its name is a hash, because
// group IDs can be longer than file names and have any characters.
func offsetsPath(dir, groupID string) string {
	hash := sha256.Sum256([]byte(groupID))
	return filepath.Join(dir, hex.EncodeToString(hash[:])+offsetsSuffix)
}

func writeOffsets(dir, groupID string, used time.Time, offsets Offsets) error {
	file := offsetsFile{Version: offsetsVersion, Group: groupID, Used: used}
	for partition, offset := range offsets {
		file.Offsets = append(file.Offsets, savedOffset{
			Topic:       partition.Topic,
			Partition:   partition.Partition,
			Offset:      offset.Offset,
			LeaderEpoch: offset.LeaderEpoch,
			Metadata:    offset.Metadata,
		})
	}
	content, err := json.Marshal(file)
	if err != nil {
		return err
	}
	return atomicfile.Write(offsetsPath(dir, groupID), content)
}

func deleteOffsets(dir, groupID string) error {
	err := os.Remove(offsetsPath(dir, groupID))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return err
}

// readGroups returns the groups with offsets in dir.
func readGroups(dir string) (map[string]*group, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	groups := map[string]*group{}
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), offsetsSuffix) {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		content, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		var file offsetsFile
		if err := json.Unmarshal(content, &file); err != nil {
			return nil, fmt.Errorf("read %s: %w", path, err)
		}
		if file.Version != offsetsVersion {
			return nil, fmt.Errorf("%s has the unsupported version %d", path, file.Version)
		}
		used := file.Used.Add(usedPrecision) // Rather delete offsets later than too early.
		groups[file.Group] = &group{id: file.Group, used: used, savedUse: file.Used, offsets: file.offsets()}
	}
	return groups, nil
}

func (f offsetsFile) offsets() Offsets {
	offsets := Offsets{}
	for _, saved := range f.Offsets {
		offsets[Partition{Topic: saved.Topic, Partition: saved.Partition}] = Offset{
			Offset:      saved.Offset,
			LeaderEpoch: saved.LeaderEpoch,
			Metadata:    saved.Metadata,
		}
	}
	return offsets
}
