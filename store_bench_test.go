package minikv

import (
	"fmt"
	"testing"
	"time"
)

func BenchmarkStoreSet(b *testing.B) {
	store, err := OpenWithOptions(b.TempDir(), Options{CleanupInterval: time.Hour})
	if err != nil {
		b.Fatalf("open store: %v", err)
	}
	defer store.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := store.Set(fmt.Sprintf("key:%d", i), "value"); err != nil {
			b.Fatalf("set: %v", err)
		}
	}
}

func BenchmarkStoreGet(b *testing.B) {
	store, err := OpenWithOptions(b.TempDir(), Options{CleanupInterval: time.Hour})
	if err != nil {
		b.Fatalf("open store: %v", err)
	}
	defer store.Close()

	for i := 0; i < 1000; i++ {
		if err := store.Set(fmt.Sprintf("key:%d", i), "value"); err != nil {
			b.Fatalf("set: %v", err)
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok := store.Get(fmt.Sprintf("key:%d", i%1000)); !ok {
			b.Fatal("expected key to exist")
		}
	}
}

func BenchmarkStoreSetWithTTL(b *testing.B) {
	store, err := OpenWithOptions(b.TempDir(), Options{CleanupInterval: time.Hour})
	if err != nil {
		b.Fatalf("open store: %v", err)
	}
	defer store.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := store.SetWithTTL(fmt.Sprintf("key:%d", i), "value", time.Hour); err != nil {
			b.Fatalf("set with ttl: %v", err)
		}
	}
}

func BenchmarkStoreBatch(b *testing.B) {
	store, err := OpenWithOptions(b.TempDir(), Options{CleanupInterval: time.Hour})
	if err != nil {
		b.Fatalf("open store: %v", err)
	}
	defer store.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ops := []BatchOp{
			{Op: BatchSet, Key: fmt.Sprintf("batch:%d:1", i), Value: "value:1"},
			{Op: BatchSet, Key: fmt.Sprintf("batch:%d:2", i), Value: "value:2"},
			{Op: BatchDelete, Key: fmt.Sprintf("batch:%d:old", i)},
		}
		if err := store.Batch(ops); err != nil {
			b.Fatalf("batch: %v", err)
		}
	}
}

func BenchmarkStoreCompact(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		store, err := OpenWithOptions(b.TempDir(), Options{CleanupInterval: time.Hour})
		if err != nil {
			b.Fatalf("open store: %v", err)
		}
		for j := 0; j < 100; j++ {
			key := fmt.Sprintf("key:%d", j%10)
			if err := store.Set(key, fmt.Sprintf("value:%d", j)); err != nil {
				b.Fatalf("set: %v", err)
			}
		}

		b.StartTimer()
		if err := store.Compact(); err != nil {
			b.Fatalf("compact: %v", err)
		}
		b.StopTimer()

		if err := store.Close(); err != nil {
			b.Fatalf("close store: %v", err)
		}
	}
}

func BenchmarkStoreRecoverFromFullWAL(b *testing.B) {
	dir := b.TempDir()
	store, err := OpenWithOptions(dir, Options{CleanupInterval: time.Hour})
	if err != nil {
		b.Fatalf("open store: %v", err)
	}
	for i := 0; i < 1000; i++ {
		if err := store.Set(fmt.Sprintf("key:%d", i), "value"); err != nil {
			b.Fatalf("set: %v", err)
		}
	}
	if err := store.Close(); err != nil {
		b.Fatalf("close store: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		store, err := OpenWithOptions(dir, Options{CleanupInterval: time.Hour})
		if err != nil {
			b.Fatalf("reopen store: %v", err)
		}
		if err := store.Close(); err != nil {
			b.Fatalf("close reopened store: %v", err)
		}
	}
}

func BenchmarkStoreRecoverFromSnapshot(b *testing.B) {
	dir := b.TempDir()
	store, err := OpenWithOptions(dir, Options{CleanupInterval: time.Hour})
	if err != nil {
		b.Fatalf("open store: %v", err)
	}
	for i := 0; i < 1000; i++ {
		if err := store.Set(fmt.Sprintf("key:%d", i), "value"); err != nil {
			b.Fatalf("set: %v", err)
		}
	}
	if err := store.Snapshot(); err != nil {
		b.Fatalf("snapshot: %v", err)
	}
	for i := 0; i < 10; i++ {
		if err := store.Set(fmt.Sprintf("after-snapshot:%d", i), "value"); err != nil {
			b.Fatalf("set after snapshot: %v", err)
		}
	}
	if err := store.Close(); err != nil {
		b.Fatalf("close store: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		store, err := OpenWithOptions(dir, Options{CleanupInterval: time.Hour})
		if err != nil {
			b.Fatalf("reopen store: %v", err)
		}
		if err := store.Close(); err != nil {
			b.Fatalf("close reopened store: %v", err)
		}
	}
}
