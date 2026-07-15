package minikv

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"
)

const walFileName = "minikv.wal"
const compactFileName = "minikv.wal.compact"
const snapshotFileName = "minikv.snapshot"
const snapshotTmpFileName = "minikv.snapshot.tmp"
const lockFileName = "minikv.lock"
const defaultCleanupInterval = time.Second

const (
	BatchSet    = "set"
	BatchDelete = "del"
	BatchSetTTL = "set_ttl"
)

var errWALChecksumMismatch = errors.New("wal checksum mismatch")

type Options struct {
	CleanupInterval     time.Duration
	AutoCompactMinBytes int64
}

type BatchOp struct {
	Op    string
	Key   string
	Value string
	TTL   time.Duration
}

type record struct {
	Op       string    `json:"op"`
	Key      string    `json:"key"`
	Value    string    `json:"value,omitempty"`
	ExpireAt time.Time `json:"expire_at,omitempty"`
	Items    []record  `json:"items,omitempty"`
}

type walEntry struct {
	Record   record `json:"record"`
	Checksum uint32 `json:"checksum"`
}

type snapshot struct {
	Data      map[string]string    `json:"data"`
	Expires   map[string]time.Time `json:"expires,omitempty"`
	WALOffset int64                `json:"wal_offset"`
}

// Store is a small embedded key-value store backed by an append-only WAL.
type Store struct {
	mu           sync.RWMutex
	data         map[string]string
	expires      map[string]time.Time
	dir          string
	wal          *os.File
	lockFile     *os.File
	closed       bool
	cleanupEvery time.Duration
	autoCompact  int64
	cleanerStop  chan struct{}
	cleanerDone  chan struct{}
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
		data:         make(map[string]string),
		expires:      make(map[string]time.Time),
		dir:          dir,
		wal:          wal,
		lockFile:     lockFile,
		cleanupEvery: opts.CleanupInterval,
		autoCompact:  opts.AutoCompactMinBytes,
		cleanerStop:  make(chan struct{}),
		cleanerDone:  make(chan struct{}),
	}

	walOffset, err := s.loadSnapshot()
	if err != nil {
		_ = wal.Close()
		_ = releaseDirLock(dir, lockFile)
		return nil, err
	}

	if err := s.replayFrom(walOffset); err != nil {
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
	if err := s.append(record{Op: "set", Key: key, Value: value}); err != nil {
		s.mu.Unlock()
		return err
	}
	s.data[key] = value
	delete(s.expires, key)
	s.mu.Unlock()
	return s.maybeAutoCompact()
}

func (s *Store) SetWithTTL(key string, value string, ttl time.Duration) error {
	if key == "" {
		return errors.New("key is empty")
	}
	if ttl <= 0 {
		return errors.New("ttl must be positive")
	}

	expireAt := time.Now().Add(ttl)
	s.mu.Lock()
	if err := s.append(record{Op: "set", Key: key, Value: value, ExpireAt: expireAt}); err != nil {
		s.mu.Unlock()
		return err
	}
	s.data[key] = value
	s.expires[key] = expireAt
	s.mu.Unlock()
	return s.maybeAutoCompact()
}

func (s *Store) Batch(ops []BatchOp) error {
	if len(ops) == 0 {
		return nil
	}

	items := make([]record, 0, len(ops))
	now := time.Now()
	for _, op := range ops {
		if op.Key == "" {
			return errors.New("key is empty")
		}
		switch op.Op {
		case BatchSet:
			items = append(items, record{Op: "set", Key: op.Key, Value: op.Value})
		case BatchDelete:
			items = append(items, record{Op: "del", Key: op.Key})
		case BatchSetTTL:
			if op.TTL <= 0 {
				return errors.New("ttl must be positive")
			}
			items = append(items, record{
				Op:       "set",
				Key:      op.Key,
				Value:    op.Value,
				ExpireAt: now.Add(op.TTL),
			})
		default:
			return fmt.Errorf("unknown batch op %q", op.Op)
		}
	}

	s.mu.Lock()

	if err := s.append(record{Op: "batch", Items: items}); err != nil {
		s.mu.Unlock()
		return err
	}
	for _, item := range items {
		s.applyRecord(item)
	}
	s.mu.Unlock()
	return s.maybeAutoCompact()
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

	if err := s.append(record{Op: "del", Key: key}); err != nil {
		s.mu.Unlock()
		return err
	}
	delete(s.data, key)
	delete(s.expires, key)
	s.mu.Unlock()
	return s.maybeAutoCompact()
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
		b, err := encodeWALEntry(r)
		if err != nil {
			_ = compactFile.Close()
			return fmt.Errorf("encode compact wal: %w", err)
		}
		if _, err := compactFile.Write(append(b, '\n')); err != nil {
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

	snapshotPath := filepath.Join(s.dir, snapshotFileName)
	if err := os.Remove(snapshotPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove stale snapshot: %w", err)
	}
	return nil
}

func (s *Store) replay() error {
	return s.replayFrom(0)
}

func (s *Store) replayFrom(startOffset int64) error {
	if _, err := s.wal.Seek(startOffset, io.SeekStart); err != nil {
		return fmt.Errorf("seek wal start: %w", err)
	}

	stat, err := s.wal.Stat()
	if err != nil {
		return fmt.Errorf("stat wal: %w", err)
	}
	walSize := stat.Size()

	offset := startOffset
	reader := bufio.NewReader(s.wal)
	for {
		lineStart := offset
		line, err := reader.ReadBytes('\n')
		if len(line) == 0 && errors.Is(err, io.EOF) {
			break
		}
		offset += int64(len(line))
		completeLine := len(line) > 0 && line[len(line)-1] == '\n'
		if !completeLine && errors.Is(err, io.EOF) {
			if err := s.wal.Truncate(lineStart); err != nil {
				return fmt.Errorf("truncate partial wal record: %w", err)
			}
			if _, err := s.wal.Seek(lineStart, io.SeekStart); err != nil {
				return fmt.Errorf("seek truncated wal: %w", err)
			}
			break
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return fmt.Errorf("read wal: %w", err)
		}

		line = bytesTrimRightNewline(line)
		r, err := decodeWALRecord(line)
		if err != nil {
			if errors.Is(err, errWALChecksumMismatch) {
				return fmt.Errorf("decode wal record: %w", err)
			}
			if offset >= walSize {
				if err := s.wal.Truncate(lineStart); err != nil {
					return fmt.Errorf("truncate partial wal record: %w", err)
				}
				if _, err := s.wal.Seek(lineStart, io.SeekStart); err != nil {
					return fmt.Errorf("seek truncated wal: %w", err)
				}
				break
			}
			return fmt.Errorf("decode wal record: %w", err)
		}
		switch r.Op {
		case "set":
			s.applyRecord(r)
		case "batch":
			for _, item := range r.Items {
				switch item.Op {
				case "set", "del":
					s.applyRecord(item)
				default:
					return fmt.Errorf("unknown batch wal op %q", item.Op)
				}
			}
		case "del":
			s.applyRecord(r)
		default:
			return fmt.Errorf("unknown wal op %q", r.Op)
		}
		if errors.Is(err, io.EOF) {
			break
		}
	}
	return nil
}

func (s *Store) Snapshot() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return errors.New("store is closed")
	}

	walOffset, err := s.wal.Seek(0, io.SeekCurrent)
	if err != nil {
		return fmt.Errorf("get wal offset: %w", err)
	}

	now := time.Now()
	snap := snapshot{
		Data:      make(map[string]string, len(s.data)),
		Expires:   make(map[string]time.Time, len(s.expires)),
		WALOffset: walOffset,
	}
	for key, value := range s.data {
		expireAt, hasTTL := s.expires[key]
		if hasTTL && !now.Before(expireAt) {
			delete(s.data, key)
			delete(s.expires, key)
			continue
		}
		snap.Data[key] = value
		if hasTTL {
			snap.Expires[key] = expireAt
		}
	}

	b, err := json.Marshal(snap)
	if err != nil {
		return fmt.Errorf("encode snapshot: %w", err)
	}

	tmpPath := filepath.Join(s.dir, snapshotTmpFileName)
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0644)
	if err != nil {
		return fmt.Errorf("open snapshot temp file: %w", err)
	}
	if _, err := f.Write(b); err != nil {
		_ = f.Close()
		return fmt.Errorf("write snapshot: %w", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return fmt.Errorf("sync snapshot: %w", err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close snapshot: %w", err)
	}

	snapshotPath := filepath.Join(s.dir, snapshotFileName)
	if err := os.Rename(tmpPath, snapshotPath); err != nil {
		return fmt.Errorf("replace snapshot: %w", err)
	}
	return nil
}

func (s *Store) loadSnapshot() (int64, error) {
	snapshotPath := filepath.Join(s.dir, snapshotFileName)
	b, err := os.ReadFile(snapshotPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, fmt.Errorf("read snapshot: %w", err)
	}

	var snap snapshot
	if err := json.Unmarshal(b, &snap); err != nil {
		return 0, fmt.Errorf("decode snapshot: %w", err)
	}

	now := time.Now()
	for key, value := range snap.Data {
		expireAt, hasTTL := snap.Expires[key]
		if hasTTL && !now.Before(expireAt) {
			continue
		}
		s.data[key] = value
		if hasTTL {
			s.expires[key] = expireAt
		}
	}
	return snap.WALOffset, nil
}

func bytesTrimRightNewline(b []byte) []byte {
	if len(b) > 0 && b[len(b)-1] == '\n' {
		b = b[:len(b)-1]
	}
	if len(b) > 0 && b[len(b)-1] == '\r' {
		b = b[:len(b)-1]
	}
	return b
}

func (s *Store) applyRecord(r record) {
	switch r.Op {
	case "set":
		if !r.ExpireAt.IsZero() && !time.Now().Before(r.ExpireAt) {
			delete(s.data, r.Key)
			delete(s.expires, r.Key)
			return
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
	}
}

func (s *Store) append(r record) error {
	if s.closed {
		return errors.New("store is closed")
	}

	b, err := encodeWALEntry(r)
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

func (s *Store) maybeAutoCompact() error {
	if s.autoCompact <= 0 {
		return nil
	}

	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return errors.New("store is closed")
	}
	stat, err := s.wal.Stat()
	s.mu.RUnlock()
	if err != nil {
		return fmt.Errorf("stat wal for auto compact: %w", err)
	}
	if stat.Size() < s.autoCompact {
		return nil
	}
	return s.Compact()
}

func encodeWALEntry(r record) ([]byte, error) {
	payload, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	return json.Marshal(walEntry{
		Record:   r,
		Checksum: crc32.ChecksumIEEE(payload),
	})
}

func decodeWALRecord(line []byte) (record, error) {
	var entry walEntry
	if err := json.Unmarshal(line, &entry); err == nil && (entry.Record.Op != "" || entry.Checksum != 0) {
		payload, err := json.Marshal(entry.Record)
		if err != nil {
			return record{}, err
		}
		if crc32.ChecksumIEEE(payload) != entry.Checksum {
			return record{}, errWALChecksumMismatch
		}
		return entry.Record, nil
	}

	var r record
	if err := json.Unmarshal(line, &r); err != nil {
		return record{}, err
	}
	return r, nil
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
	lockFile, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, fmt.Errorf("open store lock: %w", err)
	}
	if err := lockExclusive(lockFile); err != nil {
		_ = lockFile.Close()
		if errors.Is(err, errFileLocked) {
			return nil, fmt.Errorf("store dir is already open: %s", dir)
		}
		return nil, fmt.Errorf("lock store dir: %w", err)
	}
	if err := lockFile.Truncate(0); err != nil {
		_ = unlockExclusive(lockFile)
		_ = lockFile.Close()
		return nil, fmt.Errorf("truncate store lock: %w", err)
	}
	if _, err := lockFile.Seek(0, io.SeekStart); err != nil {
		_ = unlockExclusive(lockFile)
		_ = lockFile.Close()
		return nil, fmt.Errorf("seek store lock: %w", err)
	}
	if _, err := lockFile.WriteString(fmt.Sprintf("pid=%d\n", os.Getpid())); err != nil {
		_ = unlockExclusive(lockFile)
		_ = lockFile.Close()
		return nil, fmt.Errorf("write store lock: %w", err)
	}
	if err := lockFile.Sync(); err != nil {
		_ = unlockExclusive(lockFile)
		_ = lockFile.Close()
		return nil, fmt.Errorf("sync store lock: %w", err)
	}
	return lockFile, nil
}

func releaseDirLock(_ string, lockFile *os.File) error {
	if lockFile == nil {
		return nil
	}
	unlockErr := unlockExclusive(lockFile)
	closeErr := lockFile.Close()
	if unlockErr != nil && closeErr != nil {
		return fmt.Errorf("unlock store dir: %v; close store lock: %w", unlockErr, closeErr)
	}
	if unlockErr != nil {
		return fmt.Errorf("unlock store dir: %w", unlockErr)
	}
	return closeErr
}
