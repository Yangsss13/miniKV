package minikV

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
)

const walFileName = "minikv.wal"

// Store 是一款轻量级嵌入式键值存储，底层采用仅追加式预写日志（WAL）实现
type Store struct {
	mu     sync.RWMutex
	data   map[string]string
	wal    *os.File
	closed bool
}

type record struct {
	Op    string `json:"op"`
	Key   string `json:"key"`
	Value string `json:"value,omitempty"`
}

func Open(dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("create store dir: %w", err)
	}

	walPath := filepath.Join(dir, walFileName)
	wal, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, fmt.Errorf("open wal: %w", err)
	}

	s := &Store{
		data: make(map[string]string),
		wal:  wal,
	}

	if err := s.replay(); err != nil {
		_ = wal.Close()
		return nil, err
	}

	if _, err := wal.Seek(0, io.SeekEnd); err != nil {
		_ = wal.Close()
		return nil, fmt.Errorf("seek wal end: %w", err)
	}

	return s, nil
}

func (s *Store) Set(key, value string) error {
	if key == "" {
		return errors.New("key is empty")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.append(record{Op: "set", Key: key, Value: value}); err != nil {
		return err
	}
	s.data[key] = value
	return nil
}

func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	value, ok := s.data[key]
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
	return nil
}

func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil
	}
	s.closed = true
	return s.wal.Close()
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
			s.data[r.Key] = r.Value
		case "del":
			delete(s.data, r.Key)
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
