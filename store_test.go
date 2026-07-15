package minikv

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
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

func TestStoreLocksDataDir(t *testing.T) {
	dir := t.TempDir()

	store, err := Open(dir)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}

	if second, err := Open(dir); err == nil {
		_ = second.Close()
		t.Fatal("expected second Open on same dir to fail")
	}

	if err := store.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}

	reopened, err := Open(dir)
	if err != nil {
		t.Fatalf("expected Open after Close to succeed: %v", err)
	}
	defer reopened.Close()
}

func TestStoreLockSurvivesStaleLockFile(t *testing.T) {
	dir := t.TempDir()

	lockFile, err := acquireDirLock(dir)
	if err != nil {
		t.Fatalf("acquire first lock: %v", err)
	}
	// Closing the process handle releases the OS lock even though the marker
	// file remains, which models the state left by an interrupted process.
	if err := lockFile.Close(); err != nil {
		t.Fatalf("close first lock handle: %v", err)
	}

	recovered, err := acquireDirLock(dir)
	if err != nil {
		t.Fatalf("acquire after stale marker: %v", err)
	}
	if err := releaseDirLock(dir, recovered); err != nil {
		t.Fatalf("release recovered lock: %v", err)
	}
}

func TestStoreSetWithTTL(t *testing.T) {
	store, err := Open(t.TempDir())
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()

	if err := store.SetWithTTL("task:1", "running", 30*time.Millisecond); err != nil {
		t.Fatalf("set with ttl: %v", err)
	}
	value, ok := store.Get("task:1")
	if !ok {
		t.Fatal("expected key to exist before ttl expires")
	}
	if value != "running" {
		t.Fatalf("value = %q, want %q", value, "running")
	}

	time.Sleep(50 * time.Millisecond)
	if _, ok := store.Get("task:1"); ok {
		t.Fatal("expected key to expire")
	}
}

func TestStorePeriodicallyCleansExpiredKeys(t *testing.T) {
	store, err := OpenWithOptions(t.TempDir(), Options{
		CleanupInterval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()

	if err := store.SetWithTTL("task:1", "running", 30*time.Millisecond); err != nil {
		t.Fatalf("set with ttl: %v", err)
	}

	time.Sleep(80 * time.Millisecond)

	store.mu.RLock()
	_, inData := store.data["task:1"]
	_, inExpires := store.expires["task:1"]
	store.mu.RUnlock()

	if inData || inExpires {
		t.Fatal("expected cleaner to remove expired key")
	}
}

func TestStoreSetClearsTTL(t *testing.T) {
	store, err := Open(t.TempDir())
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()

	if err := store.SetWithTTL("task:1", "running", 30*time.Millisecond); err != nil {
		t.Fatalf("set with ttl: %v", err)
	}
	if err := store.Set("task:1", "success"); err != nil {
		t.Fatalf("set: %v", err)
	}

	time.Sleep(50 * time.Millisecond)
	value, ok := store.Get("task:1")
	if !ok {
		t.Fatal("expected Set to clear old ttl")
	}
	if value != "success" {
		t.Fatalf("value = %q, want %q", value, "success")
	}
}

func TestStoreRejectsInvalidTTL(t *testing.T) {
	store, err := Open(t.TempDir())
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()

	if err := store.SetWithTTL("task:1", "running", 0); err == nil {
		t.Fatal("expected zero ttl to fail")
	}
	if err := store.SetWithTTL("task:1", "running", -time.Second); err == nil {
		t.Fatal("expected negative ttl to fail")
	}
	if err := store.SetWithTTL("", "running", time.Second); err == nil {
		t.Fatal("expected empty key to fail")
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

func TestStoreTruncatesPartialTailRecord(t *testing.T) {
	dir := t.TempDir()

	store, err := Open(dir)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	if err := store.Set("task:1", "running"); err != nil {
		t.Fatalf("set task:1: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}

	walPath := filepath.Join(dir, walFileName)
	wal, err := os.OpenFile(walPath, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatalf("open wal append: %v", err)
	}
	if _, err := wal.WriteString(`{"op":"set","key":"task:2"`); err != nil {
		_ = wal.Close()
		t.Fatalf("write partial wal: %v", err)
	}
	if err := wal.Close(); err != nil {
		t.Fatalf("close wal: %v", err)
	}

	reopened, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	defer reopened.Close()

	if value, ok := reopened.Get("task:1"); !ok || value != "running" {
		t.Fatalf("get task:1 = %q, %v; want running, true", value, ok)
	}
	if _, ok := reopened.Get("task:2"); ok {
		t.Fatal("partial tail record should be ignored")
	}

	content, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatalf("read wal: %v", err)
	}
	if strings.Contains(string(content), `"task:2"`) {
		t.Fatal("expected partial tail record to be truncated")
	}
}

func TestStoreRejectsCorruptMiddleRecord(t *testing.T) {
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
	if err := store.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}

	walPath := filepath.Join(dir, walFileName)
	lines := strings.Split(strings.TrimRight(string(mustReadFile(t, walPath)), "\n"), "\n")
	if len(lines) < 2 {
		t.Fatalf("expected at least 2 wal records, got %d", len(lines))
	}
	lines[0] = `{"op":"set","key":"task:1"`
	if err := os.WriteFile(walPath, []byte(strings.Join(lines, "\n")+"\n"), 0644); err != nil {
		t.Fatalf("write corrupt wal: %v", err)
	}

	if reopened, err := Open(dir); err == nil {
		_ = reopened.Close()
		t.Fatal("expected corrupt middle record to fail recovery")
	}
}

func TestStoreRejectsChecksumMismatch(t *testing.T) {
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
	if err := store.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}

	walPath := filepath.Join(dir, walFileName)
	lines := strings.Split(strings.TrimRight(string(mustReadFile(t, walPath)), "\n"), "\n")
	if len(lines) < 2 {
		t.Fatalf("expected at least 2 wal records, got %d", len(lines))
	}
	var entry walEntry
	if err := json.Unmarshal([]byte(lines[0]), &entry); err != nil {
		t.Fatalf("decode wal entry: %v", err)
	}
	entry.Checksum++
	corruptLine, err := json.Marshal(entry)
	if err != nil {
		t.Fatalf("encode corrupt wal entry: %v", err)
	}
	lines[0] = string(corruptLine)
	if err := os.WriteFile(walPath, []byte(strings.Join(lines, "\n")+"\n"), 0644); err != nil {
		t.Fatalf("write corrupt wal: %v", err)
	}

	if reopened, err := Open(dir); err == nil {
		_ = reopened.Close()
		t.Fatal("expected checksum mismatch to fail recovery")
	}
}

func TestStoreRecoversTTLFromWAL(t *testing.T) {
	dir := t.TempDir()

	store, err := Open(dir)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	if err := store.SetWithTTL("task:1", "running", 200*time.Millisecond); err != nil {
		t.Fatalf("set with ttl: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}

	reopened, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	defer reopened.Close()

	value, ok := reopened.Get("task:1")
	if !ok {
		t.Fatal("expected ttl key to recover before expiration")
	}
	if value != "running" {
		t.Fatalf("value = %q, want %q", value, "running")
	}

	time.Sleep(250 * time.Millisecond)
	if _, ok := reopened.Get("task:1"); ok {
		t.Fatal("expected recovered ttl key to expire")
	}
}

func TestStoreDoesNotRecoverExpiredTTL(t *testing.T) {
	dir := t.TempDir()

	store, err := Open(dir)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	if err := store.SetWithTTL("task:1", "running", 30*time.Millisecond); err != nil {
		t.Fatalf("set with ttl: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}

	time.Sleep(50 * time.Millisecond)

	reopened, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	defer reopened.Close()

	if _, ok := reopened.Get("task:1"); ok {
		t.Fatal("expired ttl key should not recover")
	}
}

func TestStoreBatchAppliesOperationsAtomically(t *testing.T) {
	dir := t.TempDir()

	store, err := Open(dir)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	if err := store.Set("old", "value"); err != nil {
		t.Fatalf("set old: %v", err)
	}

	if err := store.Batch([]BatchOp{
		{Op: BatchSet, Key: "task:1", Value: "running"},
		{Op: BatchSet, Key: "task:2", Value: "pending"},
		{Op: BatchDelete, Key: "old"},
		{Op: BatchSetTTL, Key: "task:3", Value: "temporary", TTL: 200 * time.Millisecond},
	}); err != nil {
		t.Fatalf("batch: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}

	reopened, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	defer reopened.Close()

	if value, ok := reopened.Get("task:1"); !ok || value != "running" {
		t.Fatalf("get task:1 = %q, %v; want running, true", value, ok)
	}
	if value, ok := reopened.Get("task:2"); !ok || value != "pending" {
		t.Fatalf("get task:2 = %q, %v; want pending, true", value, ok)
	}
	if _, ok := reopened.Get("old"); ok {
		t.Fatal("old key should be deleted")
	}
	if value, ok := reopened.Get("task:3"); !ok || value != "temporary" {
		t.Fatalf("get task:3 = %q, %v; want temporary, true", value, ok)
	}

	time.Sleep(250 * time.Millisecond)
	if _, ok := reopened.Get("task:3"); ok {
		t.Fatal("expected batch ttl key to expire")
	}
}

func TestStoreBatchRejectsInvalidOperation(t *testing.T) {
	store, err := Open(t.TempDir())
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()

	if err := store.Batch([]BatchOp{
		{Op: BatchSet, Key: "task:1", Value: "running"},
		{Op: BatchSet, Key: "", Value: "invalid"},
	}); err == nil {
		t.Fatal("expected invalid batch to fail")
	}

	if _, ok := store.Get("task:1"); ok {
		t.Fatal("valid operation in invalid batch should not apply")
	}
}

func TestStoreRecoversFromSnapshotAndLaterWAL(t *testing.T) {
	dir := t.TempDir()

	store, err := Open(dir)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	if err := store.Set("task:1", "running"); err != nil {
		t.Fatalf("set task:1: %v", err)
	}
	if err := store.Snapshot(); err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	if err := store.Set("task:1", "success"); err != nil {
		t.Fatalf("set task:1 success: %v", err)
	}
	if err := store.Set("task:2", "pending"); err != nil {
		t.Fatalf("set task:2: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}

	reopened, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	defer reopened.Close()

	if value, ok := reopened.Get("task:1"); !ok || value != "success" {
		t.Fatalf("get task:1 = %q, %v; want success, true", value, ok)
	}
	if value, ok := reopened.Get("task:2"); !ok || value != "pending" {
		t.Fatalf("get task:2 = %q, %v; want pending, true", value, ok)
	}
}

func TestStoreSnapshotPreservesTTL(t *testing.T) {
	dir := t.TempDir()

	store, err := Open(dir)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	if err := store.SetWithTTL("task:1", "running", 200*time.Millisecond); err != nil {
		t.Fatalf("set with ttl: %v", err)
	}
	if err := store.Snapshot(); err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}

	reopened, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	defer reopened.Close()

	if value, ok := reopened.Get("task:1"); !ok || value != "running" {
		t.Fatalf("get task:1 = %q, %v; want running, true", value, ok)
	}

	time.Sleep(250 * time.Millisecond)
	if _, ok := reopened.Get("task:1"); ok {
		t.Fatal("expected snapshot ttl key to expire")
	}
}

func TestStoreCompactRemovesStaleSnapshot(t *testing.T) {
	dir := t.TempDir()

	store, err := Open(dir)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	if err := store.Set("task:1", "running"); err != nil {
		t.Fatalf("set task:1: %v", err)
	}
	if err := store.Snapshot(); err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	if err := store.Set("task:1", "success"); err != nil {
		t.Fatalf("set task:1 success: %v", err)
	}
	if err := store.Compact(); err != nil {
		t.Fatalf("compact: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}

	if _, err := os.Stat(filepath.Join(dir, snapshotFileName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("snapshot file should be removed after compact, err=%v", err)
	}

	reopened, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	defer reopened.Close()

	if value, ok := reopened.Get("task:1"); !ok || value != "success" {
		t.Fatalf("get task:1 = %q, %v; want success, true", value, ok)
	}
}

func TestStoreCompactRewritesWALWithCurrentState(t *testing.T) {
	dir := t.TempDir()

	store, err := Open(dir)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	if err := store.Set("task:1", "pending"); err != nil {
		t.Fatalf("set task:1 pending: %v", err)
	}
	if err := store.Set("task:1", "running"); err != nil {
		t.Fatalf("set task:1 running: %v", err)
	}
	if err := store.Set("task:1", "success"); err != nil {
		t.Fatalf("set task:1 success: %v", err)
	}
	if err := store.Set("task:2", "deleted"); err != nil {
		t.Fatalf("set task:2: %v", err)
	}
	if err := store.Delete("task:2"); err != nil {
		t.Fatalf("delete task:2: %v", err)
	}

	before, err := os.Stat(filepath.Join(dir, walFileName))
	if err != nil {
		t.Fatalf("stat wal before compact: %v", err)
	}
	if err := store.Compact(); err != nil {
		t.Fatalf("compact: %v", err)
	}
	after, err := os.Stat(filepath.Join(dir, walFileName))
	if err != nil {
		t.Fatalf("stat wal after compact: %v", err)
	}
	if after.Size() >= before.Size() {
		t.Fatalf("wal size after compact = %d, want less than %d", after.Size(), before.Size())
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}

	reopened, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	defer reopened.Close()

	value, ok := reopened.Get("task:1")
	if !ok {
		t.Fatal("expected task:1 to recover")
	}
	if value != "success" {
		t.Fatalf("value = %q, want %q", value, "success")
	}
	if _, ok := reopened.Get("task:2"); ok {
		t.Fatal("deleted key should not recover after compact")
	}
}

func TestStoreCompactPreservesTTL(t *testing.T) {
	dir := t.TempDir()

	store, err := Open(dir)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	if err := store.SetWithTTL("task:1", "running", 200*time.Millisecond); err != nil {
		t.Fatalf("set with ttl: %v", err)
	}
	if err := store.Compact(); err != nil {
		t.Fatalf("compact: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}

	reopened, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	defer reopened.Close()

	if value, ok := reopened.Get("task:1"); !ok || value != "running" {
		t.Fatalf("get task:1 = %q, %v; want running, true", value, ok)
	}
	time.Sleep(250 * time.Millisecond)
	if _, ok := reopened.Get("task:1"); ok {
		t.Fatal("expected compacted ttl key to expire")
	}
}

func TestStoreAutoCompactsWhenWALExceedsThreshold(t *testing.T) {
	dir := t.TempDir()

	store, err := OpenWithOptions(dir, Options{
		AutoCompactMinBytes: 1,
	})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}

	for i := 0; i < 5; i++ {
		if err := store.Set("task:1", fmt.Sprintf("value:%d", i)); err != nil {
			t.Fatalf("set task:1: %v", err)
		}
	}

	if err := store.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}

	content := string(mustReadFile(t, filepath.Join(dir, walFileName)))
	if got := strings.Count(strings.TrimSpace(content), "\n") + 1; got != 1 {
		t.Fatalf("compacted wal records = %d, want 1", got)
	}

	reopened, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	defer reopened.Close()

	if value, ok := reopened.Get("task:1"); !ok || value != "value:4" {
		t.Fatalf("get task:1 = %q, %v; want value:4, true", value, ok)
	}
}

func TestStoreCanPersistAgentCheckpoint(t *testing.T) {
	dir := t.TempDir()

	type checkpoint struct {
		TaskID      string `json:"task_id"`
		CurrentStep int    `json:"current_step"`
		Status      string `json:"status"`
	}

	store, err := Open(dir)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}

	cp := checkpoint{
		TaskID:      "task:42",
		CurrentStep: 2,
		Status:      "running",
	}
	b, err := json.Marshal(cp)
	if err != nil {
		t.Fatalf("encode checkpoint: %v", err)
	}
	if err := store.Set("checkpoint:task:42", string(b)); err != nil {
		t.Fatalf("set checkpoint: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}

	reopened, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	defer reopened.Close()

	value, ok := reopened.Get("checkpoint:task:42")
	if !ok {
		t.Fatal("expected checkpoint to recover")
	}
	var recovered checkpoint
	if err := json.Unmarshal([]byte(value), &recovered); err != nil {
		t.Fatalf("decode checkpoint: %v", err)
	}
	if recovered != cp {
		t.Fatalf("checkpoint = %+v, want %+v", recovered, cp)
	}
}

func mustReadFile(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read file %s: %v", path, err)
	}
	return b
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
