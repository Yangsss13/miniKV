package minikV

import (
	"fmt"
	"sync"
	"testing"
)

func TestStoreSetGetDelete(t *testing.T) {
	store, err := Open(t.TempDir())
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()

	if err := store.Set("task:1", "running"); err != nil {
		t.Fatalf("set: %v", err)
	}

	value, ok := store.Get("task:1")
	if !ok {
		t.Fatal("expected key to exist")
	}
	if value != "running" {
		t.Fatalf("value = %q, want %q", value, "running")
	}

	if err := store.Delete("task:1"); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, ok := store.Get("task:1"); ok {
		t.Fatal("expected key to be deleted")
	}
}

func TestStoreRejectsEmptyKey(t *testing.T) {
	store, err := Open(t.TempDir())
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()

	if err := store.Set("", "running"); err == nil {
		t.Fatal("expected Set with empty key to fail")
	}
	if err := store.Delete(""); err == nil {
		t.Fatal("expected Delete with empty key to fail")
	}
	if err := store.Delete("not-exist"); err != nil {
		t.Fatalf("delete missing key: %v", err)
	}
}

func TestStoreRejectsWritesAfterClose(t *testing.T) {
	store, err := Open(t.TempDir())
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}

	if err := store.Set("task:1", "running"); err == nil {
		t.Fatal("expected Set after Close to fail")
	}
	if err := store.Delete("task:1"); err == nil {
		t.Fatal("expected Delete after Close to fail")
	}
}

func TestStoreRecoversFromWAL(t *testing.T) {
	dir := t.TempDir()

	store, err := Open(dir)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	if err := store.Set("task:1", "running"); err != nil {
		t.Fatalf("set task:1: %v", err)
	}
	if err := store.Set("task:2", "success"); err != nil {
		t.Fatalf("set task:2: %v", err)
	}
	if err := store.Delete("task:1"); err != nil {
		t.Fatalf("delete task:1: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}

	reopened, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	defer reopened.Close()

	if _, ok := reopened.Get("task:1"); ok {
		t.Fatal("deleted key should not recover")
	}
	value, ok := reopened.Get("task:2")
	if !ok {
		t.Fatal("expected task:2 to recover")
	}
	if value != "success" {
		t.Fatalf("value = %q, want %q", value, "success")
	}
}

func TestStoreConcurrentSetGet(t *testing.T) {
	store, err := Open(t.TempDir())
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()

	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			key := fmt.Sprintf("key:%d", i)
			value := fmt.Sprintf("value:%d", i)
			if err := store.Set(key, value); err != nil {
				t.Errorf("set %s: %v", key, err)
				return
			}
			got, ok := store.Get(key)
			if !ok || got != value {
				t.Errorf("get %s = %q, %v; want %q, true", key, got, ok, value)
			}
		}(i)
	}
	wg.Wait()
}
