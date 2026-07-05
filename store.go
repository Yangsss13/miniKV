package miniKv

import (
	"encoding/json"
	"errors"
	"os"
	"sync"

)

type Store struct {
	data map[string]string
	mu   sync.RWMutex
	wal  *os.File
}

type record struct {
	Op    string `json:"op"`
	Key   string `json:"key"`
	Value string `json:"value,omitempty"`
}

func NewStore() *Store {
	return &Store{
		data: make(map[string]string),
	}
}

func (s *Store) Set(key, value string) error {
	if key == "" {
		return errors.New("key is empty")
	}
	s.mu.Lock()
	s.data[key] = value
	s.mu.Unlock()
	return nil
}

func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock()
	value, ok := s.data[key]
	s.mu.RUnlock()
	return value, ok
}

func (s *Store) Delete(key string) error {
	if key == "" {
		return errors.New("key is empty")
	}
	s.mu.Lock()
	delete(s.data, key)
	s.mu.Unlock()
	return nil
}

func (s *Store) append(r record) error {
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}

	if _, err := s.wal.Write(append(b, '\n')); err != nil {
		return err
	}

	if err := s.wal.Sync(); err != nil {
		return err
	}

	return nil
}