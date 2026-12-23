package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"uuid"

	"github.com/thirathawat/event-broker/internal/atomicfile"
)

const (
	topicListName    = "topics.json"
	topicListVersion = 1
)

// topicList is the content of the file that lists the topics.
type topicList struct {
	Version int           `json:"version"`
	Topics  []listedTopic `json:"topics"`
}

type listedTopic struct {
	Name       string    `json:"name"`
	ID         uuid.UUID `json:"id"`
	Partitions int       `json:"partitions"`
}

// readOrCreateTopicList reads the list in dir. In a new directory, it creates an empty
// one.
func readOrCreateTopicList(dir string) ([]listedTopic, error) {
	path := filepath.Join(dir, topicListName)
	content, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, createTopicList(dir)
	}
	if err != nil {
		return nil, err
	}
	var list topicList
	if err := json.Unmarshal(content, &list); err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	if list.Version != topicListVersion {
		return nil, fmt.Errorf("%s has the unsupported version %d", path, list.Version)
	}
	return list.Topics, nil
}

func createTopicList(dir string) error {
	if _, err := os.Stat(filepath.Join(dir, topicsDirectory)); err == nil {
		return fmt.Errorf("%s is missing, but there are records", filepath.Join(dir, topicListName))
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return writeTopicList(dir, nil)
}

func writeTopicList(dir string, topics []listedTopic) error {
	content, err := json.MarshalIndent(topicList{Version: topicListVersion, Topics: topics}, "", "  ")
	if err != nil {
		return err
	}
	return atomicfile.Write(filepath.Join(dir, topicListName), append(content, '\n'))
}
