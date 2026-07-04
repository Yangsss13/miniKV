package miniKv

import "testing"

func TestStoreSetGetDelete(t *testing.T) {
	store := NewStore()

	store.Set("task:1", "running")

	value, ok := store.Get("task:1")
	if !ok {
		t.Fatal("expected key to exist")
	}

	if value != "running" {
		t.Fatalf("value = %q, want %q", value, "running")
	}

	store.Delete("task:1")

	_, ok = store.Get("task:1")
	if ok {
		t.Fatal("expected key to be deleted")
	}
}
