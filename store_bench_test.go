package miniKV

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
