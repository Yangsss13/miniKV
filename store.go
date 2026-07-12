package miniKV

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"
)

const walFileName = "miniKV.wal"
const compactFileName = "miniKV.wal.compact"
const lockFileName = "miniKV.lock"
const defaultCleanupInterval = time.Second

type Options struct {
	CleanupInterval time.Duration
}

// Store 是一款轻量级嵌入式键值存储，底层采用仅追加式预写日志（WAL）实现
type Store struct {
	mu          sync.RWMutex
	data        map[string]string
	expires     map[string]time.Time
	dir         string
	wal         *os.File
	lockFile    *os.File
	closed      bool
	cleanupEvery time.Duration
	cleanerStop chan struct{}
	cleanerDone chan struct{}
}

type record struct {
	Op       string    `json:"op"`
	Key      string    `json:"key"`
	Value    string    `json:"value,omitempty"`
	ExpireAt time.Time `json:"expire_at,omitempty"`
}

func Open(dir string) (*Store, error) {
	return OpenWithOptions(dir, Options{})
}

func OpenWithOptions(dir string, opts Options) (*Store, error) {
	if opts.CleanupInterval <= 0 {
		opts.CleanupInterval = defaultCleanupInterval
	}

	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("create store dir: %w", err)
	}

	lockFile, err := acquireDirLock(dir)
	if err != nil {
		return nil, err
	}

	walPath := filepath.Join(dir, walFileName)
	wal, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		_ = releaseDirLock(dir, lockFile)
		return nil, fmt.Errorf("open wal: %w", err)
	}

	s := &Store{
		data:        make(map[string]string),
		expires:     make(map[string]time.Time),
		dir:         dir,
		wal:         wal,
		lockFile:    lockFile,
		cleanupEvery: opts.CleanupInterval,
		cleanerStop: make(chan struct{}),
		cleanerDone: make(chan struct{}),
	}

	if err := s.replay(); err != nil {
		_ = wal.Close()
		_ = releaseDirLock(dir, lockFile)
		return nil, err
	}

	if _, err := wal.Seek(0, io.SeekEnd); err != nil {
		_ = wal.Close()
		_ = releaseDirLock(dir, lockFile)
		return nil, fmt.Errorf("seek wal end: %w", err)
	}

	go s.runCleaner()

	return s, nil
}

func (s *Store) Set(key string, value string) error {
	if key == "" {
		return errors.New("key is empty")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.append(record{Op: "set", Key: key, Value: value}); err != nil {
		return err
	}
	s.data[key] = value
	delete(s.expires, key)
	return nil
}

func (s *Store) SetWithTTL(key string, value string, ttl time.Duration) error {
	if key == "" {
		return errors.New("key is empty")
	}
	if ttl <= 0 {
		return errors.New("ttl must be positive")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	expireAt := time.Now().Add(ttl)
	if err := s.append(record{Op: "set", Key: key, Value: value, ExpireAt: expireAt}); err != nil {
		return err
	}
	s.data[key] = value
	s.expires[key] = expireAt
	return nil
}

func (s *Store) Get(key string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	value, ok := s.data[key]
	if !ok {
		return "", false
	}
	if expireAt, ok := s.expires[key]; ok && time.Now().After(expireAt) {
		delete(s.data, key)
		delete(s.expires, key)
		return "", false
	}
	return value, ok
}

func (s *Store) Delete(key string) error {
	if key == "" {
		return errors.New("key is empty")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.append(record{Op: "del", Key: key}); err != nil {
		return err
	}
	delete(s.data, key)
	delete(s.expires, key)
	return nil
}

func (s *Store) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	close(s.cleanerStop)
	s.mu.Unlock()

	<-s.cleanerDone

	s.mu.Lock()
	defer s.mu.Unlock()
	walErr := s.wal.Close()
	lockErr := releaseDirLock(s.dir, s.lockFile)
	if walErr != nil {
		return walErr
	}
	return lockErr
}

func (s *Store) Compact() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return errors.New("store is closed")
	}

	now := time.Now()
	compactPath := filepath.Join(s.dir, compactFileName)
	compactFile, err := os.OpenFile(compactPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0644)
	if err != nil {
		return fmt.Errorf("open compact wal: %w", err)
	}

	encoder := json.NewEncoder(compactFile)
	for key, value := range s.data {
		expireAt, hasTTL := s.expires[key]
		if hasTTL && !now.Before(expireAt) {
			delete(s.data, key)
			delete(s.expires, key)
			continue
		}

		r := record{Op: "set", Key: key, Value: value}
		if hasTTL {
			r.ExpireAt = expireAt
		}
		if err := encoder.Encode(r); err != nil {
			_ = compactFile.Close()
			return fmt.Errorf("write compact wal: %w", err)
		}
	}
	if err := compactFile.Sync(); err != nil {
		_ = compactFile.Close()
		return fmt.Errorf("sync compact wal: %w", err)
	}
	if err := compactFile.Close(); err != nil {
		return fmt.Errorf("close compact wal: %w", err)
	}

	if err := s.wal.Close(); err != nil {
		return fmt.Errorf("close current wal: %w", err)
	}

	walPath := filepath.Join(s.dir, walFileName)
	if err := os.Rename(compactPath, walPath); err != nil {
		return fmt.Errorf("replace wal: %w", err)
	}

	wal, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return fmt.Errorf("reopen wal: %w", err)
	}
	if _, err := wal.Seek(0, io.SeekEnd); err != nil {
		_ = wal.Close()
		return fmt.Errorf("seek compacted wal end: %w", err)
	}
	s.wal = wal
	return nil
}

func (s *Store) replay() error {
	if _, err := s.wal.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("seek wal start: %w", err)
	}

	scanner := bufio.NewScanner(s.wal)
	for scanner.Scan() {
		var r record
		if err := json.Unmarshal(scanner.Bytes(), &r); err != nil {
			return fmt.Errorf("decode wal record: %w", err)
		}
		switch r.Op {
		case "set":
			if !r.ExpireAt.IsZero() && !time.Now().Before(r.ExpireAt) {
				delete(s.data, r.Key)
				delete(s.expires, r.Key)
				continue
			}
			s.data[r.Key] = r.Value
			if r.ExpireAt.IsZero() {
				delete(s.expires, r.Key)
			} else {
				s.expires[r.Key] = r.ExpireAt
			}
		case "del":
			delete(s.data, r.Key)
			delete(s.expires, r.Key)
		default:
			return fmt.Errorf("unknown wal op %q", r.Op)
		}
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("scan wal: %w", err)
	}
	return nil
}

func (s *Store) append(r record) error {
	if s.closed {
		return errors.New("store is closed")
	}

	b, err := json.Marshal(r)
	if err != nil {
		return fmt.Errorf("encode wal record: %w", err)
	}
	if _, err := s.wal.Write(append(b, '\n')); err != nil {
		return fmt.Errorf("write wal: %w", err)
	}
	if err := s.wal.Sync(); err != nil {
		return fmt.Errorf("sync wal: %w", err)
	}
	return nil
}

func (s *Store) runCleaner() {
	defer close(s.cleanerDone)

	ticker := time.NewTicker(s.cleanupEvery)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			s.cleanupExpired(time.Now())
		case <-s.cleanerStop:
			return
		}
	}
}

func (s *Store) cleanupExpired(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for key, expireAt := range s.expires {
		if !now.Before(expireAt) {
			delete(s.data, key)
			delete(s.expires, key)
		}
	}
}

func acquireDirLock(dir string) (*os.File, error) {
	lockPath := filepath.Join(dir, lockFileName)
	lockFile, err := os.OpenFile(lockPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			return nil, fmt.Errorf("store dir is already open: %s", dir)
		}
		return nil, fmt.Errorf("create store lock: %w", err)
	}
	if _, err := lockFile.WriteString(fmt.Sprintf("pid=%d\n", os.Getpid())); err != nil {
		_ = lockFile.Close()
		_ = os.Remove(lockPath)
		return nil, fmt.Errorf("write store lock: %w", err)
	}
	if err := lockFile.Sync(); err != nil {
		_ = lockFile.Close()
		_ = os.Remove(lockPath)
		return nil, fmt.Errorf("sync store lock: %w", err)
	}
	return lockFile, nil
}

func releaseDirLock(dir string, lockFile *os.File) error {
	var closeErr error
	if lockFile != nil {
		closeErr = lockFile.Close()
	}
	removeErr := os.Remove(filepath.Join(dir, lockFileName))
	if removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
		if closeErr != nil {
			return fmt.Errorf("close store lock: %v; remove store lock: %w", closeErr, removeErr)
		}
		return fmt.Errorf("remove store lock: %w", removeErr)
	}
	return closeErr
}
