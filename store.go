package miniKv

import "errors"

type Store struct {
	data map[string]string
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
	s.data[key] = value
	return nil
}

func (s *Store) Get(key string) (string, bool) {
	value, ok := s.data[key]
	return value, ok
}

func (s *Store) Delete(key string) error {
	if key == "" {
		return errors.New("key is empty")
	}
	delete(s.data, key)
	return nil
}
