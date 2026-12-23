// Package storage keeps topics and their records in a directory.
package storage

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"syscall"
	"time"
	"uuid"

	"github.com/thirathawat/event-broker/internal/atomicfile"
)

// Errors about topics.
var (
	ErrUnknownTopic      = errors.New("topic doesn't exist")
	ErrTopicExists       = errors.New("topic already exists")
	ErrInvalidName       = fmt.Errorf("topic name must have 1 to %d letters, digits, dots, underscores, or hyphens, and not only one or two dots", maxNameLength)
	ErrInvalidPartitions = fmt.Errorf("topic must have 1 to %d partitions", MaxPartitions)
)

// errClosed is the failure of a store after [Store.Close].
var errClosed = errors.New("store is closed")

// MaxPartitions is the largest number of partitions of a topic. Each one needs an open
// file.
const MaxPartitions = 1000

const maxNameLength = 249 // The limit in Kafka.

const (
	lockName        = "lock"
	topicsDirectory = "topics"
)

// Options are the settings of a [Store].
type Options struct {
	Sync SyncPolicy
	// Retention is how long to keep records. With 0, they stay forever.
	Retention time.Duration
}

// Topic is a named list of partitions. Don't change it.
type Topic struct {
	Name string
	// ID is different for every topic, even if a deleted one had the same name.
	ID         uuid.UUID
	Partitions []*Partition
}

// Store keeps topics in a directory. It's safe for concurrent use.
//
// The directory has a list of the topics, and a file or more for each partition at
// topics/ID/PARTITION. The list decides which topics exist.
type Store struct {
	dir     string
	options Options
	logger  *slog.Logger
	now     func() time.Time
	lock    *os.File

	// failed is canceled with the first error after which it's unknown what is on disk,
	// or with errClosed.
	failed context.Context
	cancel context.CancelCauseFunc

	// changeMu keeps topic changes apart, so that mu isn't locked while they use the
	// disk. Lock it before mu.
	changeMu sync.Mutex

	mu     sync.RWMutex
	topics map[string]*Topic
}

// Open opens the store in dir. It creates dir if it doesn't exist, but not its parent.
// Only one store can use a directory at a time.
func Open(dir string, options Options, logger *slog.Logger) (*Store, error) {
	if err := atomicfile.CreateDir(dir); err != nil {
		return nil, err
	}
	lock, err := lockDirectory(dir)
	if err != nil {
		return nil, err
	}
	failed, cancel := context.WithCancelCause(context.Background())
	s := &Store{
		dir:     dir,
		options: options,
		logger:  logger,
		now:     time.Now,
		lock:    lock,
		failed:  failed,
		cancel:  cancel,
		topics:  map[string]*Topic{},
	}
	if err := s.load(); err != nil {
		return nil, errors.Join(err, s.Close())
	}
	return s, nil
}

func lockDirectory(dir string) (*os.File, error) {
	lock, err := os.OpenFile(filepath.Join(dir, lockName), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		if errors.Is(err, syscall.EWOULDBLOCK) {
			err = fmt.Errorf("another process uses %s", dir)
		}
		return nil, errors.Join(err, lock.Close())
	}
	return lock, nil
}

func (s *Store) load() error {
	list, err := readOrCreateTopicList(s.dir)
	if err != nil {
		return err
	}
	// This also syncs s.dir. If the process before stopped while it replaced the list,
	// the list that was just read might not be on disk yet.
	if err := atomicfile.CreateDir(filepath.Join(s.dir, topicsDirectory)); err != nil {
		return err
	}
	for _, listed := range list {
		topic, err := s.openTopic(listed)
		if topic != nil {
			s.topics[topic.Name] = topic
		}
		if err != nil {
			return err
		}
	}
	return s.removeLeftovers(list)
}

// openTopic opens the partitions of a topic. After an error, the topic has those that
// are open.
func (s *Store) openTopic(listed listedTopic) (*Topic, error) {
	topic := &Topic{Name: listed.Name, ID: listed.ID}
	for i := range listed.Partitions {
		known := producers{}
		log, removed, err := openSegmentLog(s.partitionDir(listed.ID, i), func(h batchHeader) {
			known.remember(h.producer, h.offset, s.now())
		})
		if err != nil {
			return topic, fmt.Errorf("open partition %d of topic %s: %w", i, listed.Name, err)
		}
		if removed > 0 {
			s.logger.Warn("remove damaged end of partition",
				"topic", listed.Name, "partition", i, "bytes", removed, "offset", log.nextOffset())
		}
		p := newPartition(s, log, known)
		p.unsynced = true // The process before might have stopped without a flush.
		topic.Partitions = append(topic.Partitions, p)
	}
	return topic, nil
}

// removeLeftovers removes the directories of topics that aren't in the list. A crash
// leaves them while a topic is created or deleted.
func (s *Store) removeLeftovers(list []listedTopic) error {
	parent := filepath.Join(s.dir, topicsDirectory)
	entries, err := os.ReadDir(parent)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		id, err := uuid.Parse(entry.Name())
		if err != nil || slices.ContainsFunc(list, func(t listedTopic) bool { return t.ID == id }) {
			continue
		}
		s.logger.Info("remove directory of a deleted or incomplete topic", "id", entry.Name())
		if err := os.RemoveAll(filepath.Join(parent, entry.Name())); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) topicDir(id uuid.UUID) string {
	return filepath.Join(s.dir, topicsDirectory, id.String())
}

func (s *Store) partitionDir(id uuid.UUID, index int) string {
	return filepath.Join(s.topicDir(id), strconv.Itoa(index))
}

// Topics returns the topics sorted by name.
func (s *Store) Topics() []*Topic {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return slices.SortedFunc(maps.Values(s.topics), func(a, b *Topic) int { return cmp.Compare(a.Name, b.Name) })
}

// Topic returns the topic with a name.
func (s *Store) Topic(name string) (*Topic, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	topic, ok := s.topics[name]
	return topic, ok
}

// CheckNewTopic returns the error that [Store.CreateTopic] would return for its
// arguments.
func (s *Store) CheckNewTopic(name string, partitions int) error {
	if !isValidName(name) {
		return ErrInvalidName
	}
	if _, ok := s.Topic(name); ok {
		return ErrTopicExists
	}
	if partitions < 1 || partitions > MaxPartitions {
		return ErrInvalidPartitions
	}
	return nil
}

func isValidName(name string) bool {
	if name == "" || name == "." || name == ".." || len(name) > maxNameLength {
		return false
	}
	for _, c := range []byte(name) {
		isLetter := 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z'
		isDigit := '0' <= c && c <= '9'
		if !isLetter && !isDigit && c != '.' && c != '_' && c != '-' {
			return false
		}
	}
	return true
}

// CreateTopic creates a topic. When it returns, the topic survives a power loss.
func (s *Store) CreateTopic(name string, partitions int) (*Topic, error) {
	s.changeMu.Lock()
	defer s.changeMu.Unlock()
	if err := s.CheckNewTopic(name, partitions); err != nil {
		return nil, err
	}
	if err := s.failure(); err != nil {
		return nil, err
	}
	topic := &Topic{Name: name, ID: uuid.New()}
	if err := s.createPartitions(topic, partitions); err != nil {
		// The next Open removes the directory if this fails too.
		return nil, errors.Join(err, topic.close(), os.RemoveAll(s.topicDir(topic.ID)))
	}
	if err := s.writeList(append(s.Topics(), topic)); err != nil {
		return nil, errors.Join(err, topic.close())
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.topics[name] = topic
	return topic, nil
}

func (s *Store) createPartitions(topic *Topic, count int) error {
	for i := range count {
		log, err := createSegmentLog(s.partitionDir(topic.ID, i))
		if err != nil {
			return err
		}
		topic.Partitions = append(topic.Partitions, newPartition(s, log, producers{}))
	}
	if err := atomicfile.SyncDir(s.topicDir(topic.ID)); err != nil {
		return err
	}
	return atomicfile.SyncDir(filepath.Join(s.dir, topicsDirectory))
}

// writeList replaces the list of topics. After an error, it's unknown which list is on
// disk, so the store fails and all files stay. The next Open removes those without a
// topic.
func (s *Store) writeList(topics []*Topic) error {
	list := make([]listedTopic, len(topics))
	for i, topic := range topics {
		list[i] = listedTopic{Name: topic.Name, ID: topic.ID, Partitions: len(topic.Partitions)}
	}
	if err := writeTopicList(s.dir, list); err != nil {
		s.fail(err)
		return err
	}
	return nil
}

// DeleteTopic deletes a topic and its records.
func (s *Store) DeleteTopic(name string) error {
	s.changeMu.Lock()
	defer s.changeMu.Unlock()
	topic, ok := s.Topic(name)
	if !ok {
		return ErrUnknownTopic
	}
	if err := s.failure(); err != nil {
		return err
	}
	others := slices.DeleteFunc(s.Topics(), func(t *Topic) bool { return t == topic })
	if err := s.writeList(others); err != nil {
		return err
	}
	s.mu.Lock()
	delete(s.topics, name)
	s.mu.Unlock()
	if err := errors.Join(topic.close(), os.RemoveAll(s.topicDir(topic.ID))); err != nil {
		// The topic is gone from the list, so the next Open removes what is left.
		s.logger.Warn("remove files of deleted topic", "topic", name, "error", err)
	}
	return nil
}

func (t *Topic) close() error {
	var errs []error
	for _, p := range t.Partitions {
		errs = append(errs, p.close())
	}
	return errors.Join(errs...)
}

const (
	syncInterval      = time.Second
	retentionInterval = time.Minute
)

// Maintain flushes records to disk as the sync policy says, and deletes old ones,
// until ctx is canceled or the store fails.
func (s *Store) Maintain(ctx context.Context) {
	flush := time.NewTicker(syncInterval)
	defer flush.Stop()
	retention := time.NewTicker(retentionInterval)
	defer retention.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.failed.Done():
			return
		case <-flush.C:
			if s.options.Sync == EverySecond {
				s.flush()
			}
		case <-retention.C:
			s.applyRetention()
		}
	}
}

func (s *Store) flush() {
	for _, topic := range s.Topics() {
		for _, p := range topic.Partitions {
			p.flush()
		}
	}
}

func (s *Store) applyRetention() {
	for _, topic := range s.Topics() {
		for i, p := range topic.Partitions {
			if err := p.applyRetention(s.now()); err != nil {
				s.logger.Error("delete old records", "topic", topic.Name, "partition", i, "error", err)
				return // The store has failed.
			}
		}
	}
}

// fail makes the store refuse changes from now on.
func (s *Store) fail(err error) { s.cancel(err) }

// failure returns the first error passed to fail.
func (s *Store) failure() error { return context.Cause(s.failed) }

// Close flushes the records and closes the files. If the store failed before, Close
// returns the reason.
func (s *Store) Close() error {
	s.changeMu.Lock()
	defer s.changeMu.Unlock()
	var errs []error
	for _, topic := range s.Topics() {
		errs = append(errs, topic.close()) // Waits for a flush, which can fail the store.
	}
	errs = append(errs, s.failure())
	s.fail(errClosed) // From now on, another store can change the directory.
	return errors.Join(append(errs, s.lock.Close())...)
}
