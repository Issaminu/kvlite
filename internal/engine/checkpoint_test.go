package engine

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Issaminu/blackout/disk"
	"github.com/Issaminu/kvlite/internal/fileio"
	"github.com/Issaminu/kvlite/internal/page"
)

func TestDBCheckpointMovesCommittedWAL(t *testing.T) {
	t.Parallel()
	for _, mode := range []Sync{SyncFull, SyncNormal, SyncNone} {
		t.Run(fmt.Sprint(mode), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "db")
			db, err := Open(path, 0600, &Options{Synchronous: mode, CheckpointThresholdBytes: 1 << 30, DataPageChecksums: true})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			createBucket(t, db, testBucketName)
			value := bytes.Repeat([]byte("v"), 64<<10)
			if err := db.Put(testBucketName, []byte("key"), value); err != nil {
				t.Fatal(err)
			}
			before := db.wal.Stats()
			if db.index.Len() == 0 {
				t.Fatal("fixture has no committed WAL data")
			}
			if err := db.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			after := db.wal.Stats()
			if db.index.Len() != 0 || after.CheckpointCount != before.CheckpointCount+1 || after.CommitCount != before.CommitCount {
				t.Fatalf("checkpoint state: before=%+v after=%+v", before, after)
			}
			if err := db.Checkpoint(); err != nil || db.wal.Stats().CheckpointCount != after.CheckpointCount {
				t.Fatalf("empty checkpoint did extra work: %v", err)
			}
			// Open the main file alone, without closing or recovering the source.
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			copyPath := filepath.Join(t.TempDir(), "main-only")
			if err := os.WriteFile(copyPath, data, 0600); err != nil {
				t.Fatal(err)
			}
			copyDB, err := Open(copyPath, 0600, &Options{ReadOnly: true})
			if err != nil {
				t.Fatal(err)
			}
			defer copyDB.Close()
			if got, err := copyDB.Get(testBucketName, []byte("key")); err != nil || !bytes.Equal(got, value) {
				t.Fatalf("main file needs WAL recovery: len=%d error=%v", len(got), err)
			}
			if err := db.Put(testBucketName, []byte("key"), []byte("later")); err != nil {
				t.Fatalf("checkpoint closed the source: %v", err)
			}
		})
	}
}

func TestSyncNoneSkipsAutomaticSync(t *testing.T) {
	t.Parallel()
	for _, threshold := range []uint64{1, 1 << 30} {
		t.Run(fmt.Sprint(threshold), func(t *testing.T) {
			syncCalls := 0
			fsys := newDiskFS(1, disk.Config{OnEvent: func(event disk.Event) {
				if event.Op == "sync" || event.Op == "syncdir" {
					syncCalls++
				}
			}})
			options := &Options{Synchronous: SyncNone, CheckpointThresholdBytes: threshold}
			db, err := open(simulatedPath, 0600, options, fsys)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { db.Close() })
			simulatedPut(t, db, "key", "value")
			if threshold == 1 && db.index.Len() != 0 {
				t.Fatal("automatic checkpoint left committed WAL data")
			}
			closeWithoutCheckpoint(t, db)
			db, err = open(simulatedPath, 0600, options, fsys)
			if err != nil {
				t.Fatal(err)
			}
			if got, err := db.Get(testBucketName, []byte("key")); err != nil || string(got) != "value" {
				t.Fatalf("recovered value: %q, %v", got, err)
			}
			simulatedPut(t, db, "key", "checkpoint")
			if err := db.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			simulatedPut(t, db, "key", "close")
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			if syncCalls != 0 {
				t.Fatalf("SyncNone issued %d storage syncs", syncCalls)
			}
		})
	}
}

func TestDBCheckpointPersistsMainFile(t *testing.T) {
	t.Parallel()
	for _, mode := range []Sync{SyncFull, SyncNormal} {
		t.Run(fmt.Sprint(mode), func(t *testing.T) {
			fsys := newDiskFS(1, disk.Config{KeepChange: disk.Ratio{Num: 0, Den: 1}})
			db, err := open(simulatedPath, 0600, &Options{Synchronous: mode}, fsys)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { db.Close() })
			simulatedPut(t, db, "key", "value")
			if err := db.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			simulatedCrash(fsys, db)
			fsys.Restart(true)
			// Only the main file may supply the value after losing unsynced writes.
			if err := fsys.Remove(simulatedPath + "-wal"); err != nil && !errors.Is(err, os.ErrNotExist) {
				t.Fatal(err)
			}
			if got, err := simulatedGet(t, fsys, mode, "key"); err != nil || got != "value" {
				t.Fatalf("checkpoint did not persist the main file: %q, %v", got, err)
			}
		})
	}
}

func TestDBCheckpointNoOpAndHandleErrors(t *testing.T) {
	t.Parallel()
	memory := OpenMemory()
	if err := memory.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if err := memory.Close(); err != nil {
		t.Fatal(err)
	}
	if err := memory.Checkpoint(); !errors.Is(err, ErrDatabaseNotOpen) {
		t.Fatalf("closed memory checkpoint: %v", err)
	}
	path := filepath.Join(t.TempDir(), "db")
	db, err := Open(path, 0600, &Options{Synchronous: SyncNone})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	createBucket(t, db, testBucketName)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(); !errors.Is(err, ErrDatabaseNotOpen) {
		t.Fatalf("closed file checkpoint: %v", err)
	}
	db, err = Open(path, 0600, &Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Checkpoint(); !errors.Is(err, ErrDatabaseReadOnly) {
		t.Fatalf("read-only checkpoint: %v", err)
	}
}

func TestDBCheckpointFailures(t *testing.T) {
	t.Parallel()
	for _, step := range []string{"main", "wal"} {
		t.Run(step, func(t *testing.T) {
			fsys := newDiskFS(1, disk.Config{SyncFault: disk.Ratio{Num: 1, Den: 1}})
			fsys.SetFaults(false)
			db, err := open(simulatedPath, 0600, &Options{Synchronous: SyncNormal}, fsys)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			simulatedPut(t, db, "key", "value")
			failure := errors.New("checkpoint WAL sync failure")
			db.wal.SetSyncFileForTesting(func() error {
				if step == "wal" {
					return failure
				}
				return nil
			})
			fsys.SetFaults(true)
			err = db.Checkpoint()
			fsys.SetFaults(false)
			if err == nil {
				t.Fatal("checkpoint hid a synchronization failure")
			}
			stats, statsErr := db.Stats()
			if statsErr != nil || stats.CheckpointFailureCount != 1 || stats.LastCheckpointError == nil || stats.WALPageCount == 0 {
				t.Fatalf("failed checkpoint lost its retry state: %+v, %v", stats, statsErr)
			}
			if step == "wal" {
				if !errors.Is(err, failure) || !errors.Is(err, ErrWALWriteFailed) {
					t.Fatalf("lost WAL failure: %v", err)
				}
				if got := db.Checkpoint(); !errors.Is(got, failure) || !errors.Is(got, ErrWALWriteFailed) {
					t.Fatalf("stopped checkpoint changed failure: %v", got)
				}
				return
			}
			if err := db.Checkpoint(); err != nil {
				t.Fatalf("main sync failure could not be retried: %v", err)
			}
			if got, err := db.Get(testBucketName, []byte("key")); err != nil || string(got) != "value" {
				t.Fatalf("retry lost committed value: %q, %v", got, err)
			}
		})
	}
}

func TestDBCheckpointRetriesWALCleanup(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "db")
	db, err := Open(path, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	createBucket(t, db, testBucketName)
	if err := db.Put(testBucketName, []byte("key"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	walFile := db.wal.FileForTesting()
	truncateErr := errors.New("injected WAL truncate failure")
	db.wal.ReplaceFileForTesting(&directWriteGuard{File: walFile, err: truncateErr})
	defer db.wal.ReplaceFileForTesting(walFile)
	// A checkpoint keeps a short WAL file without a system call, so a zero threshold makes this cleanup truncate the WAL, as it does for a long one.
	db.wal.SetCheckpointThresholdBytes(0)
	err = db.Checkpoint()
	db.wal.SetCheckpointThresholdBytes(db.options.CheckpointThresholdBytes)
	if !errors.Is(err, truncateErr) {
		t.Fatalf("checkpoint cleanup: got %v, want %v", err, truncateErr)
	}
	if db.index.Len() != 0 {
		t.Fatal("fixture did not reach WAL cleanup after writing the main file")
	}
	if err := db.Checkpoint(); !errors.Is(err, truncateErr) {
		t.Fatalf("checkpoint cleanup retry: got %v, want %v", err, truncateErr)
	}
	db.wal.ReplaceFileForTesting(walFile)
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("could not retry WAL cleanup: %v", err)
	}
	info, err := os.Stat(path + "-wal")
	if err != nil || info.Size() != 0 {
		t.Fatalf("successful retry left WAL contents: %v, %v", info, err)
	}
	stats, err := db.Stats()
	if err != nil || stats.CheckpointFailureCount != 2 || stats.LastCheckpointError != nil {
		t.Fatalf("cleanup retry stats: %+v, %v", stats, err)
	}
}

// TestDBCheckpointDoesNotWaitForBackup checks that Checkpoint runs while a backup copies its snapshot.
// A checkpoint after a later commit is partial until the backup ends, and the backup keeps its state.
func TestDBCheckpointDoesNotWaitForBackup(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	db, err := Open(filepath.Join(dir, "db"), 0600, &Options{Synchronous: SyncNormal})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	createBucket(t, db, testBucketName)
	if err := db.Put(testBucketName, []byte("key"), []byte("before")); err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	backupDone := make(chan error, 1)
	go func() {
		backupDone <- db.backup(filepath.Join(dir, "backup"), func(dst io.Writer, src io.Reader) (int64, error) {
			close(entered)
			<-release
			return io.Copy(dst, src)
		}, fileio.Sync)
	}()
	<-entered
	if err := db.Put(testBucketName, []byte("key"), []byte("during")); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- db.Checkpoint() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("checkpoint waited for the backup")
	}
	if db.index.Len() == 0 {
		t.Fatal("checkpoint removed a version that the backup snapshot cannot read")
	}
	unblock()
	if err := <-backupDone; err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if db.index.Len() != 0 {
		t.Fatal("checkpoint after the backup kept WAL records")
	}
	backup, err := Open(filepath.Join(dir, "backup"), 0600, &Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer backup.Close()
	if got, err := backup.Get(testBucketName, []byte("key")); err != nil || string(got) != "before" {
		t.Fatalf("backup value: got %q, %v, want before", got, err)
	}
}

// TestDBCheckpointDoesNotWaitForView checks that a checkpoint runs while a View callback reads its snapshot.
func TestDBCheckpointDoesNotWaitForView(t *testing.T) {
	t.Parallel()
	db, err := Open(filepath.Join(t.TempDir(), "database"), 0600, &Options{Synchronous: SyncNormal, CheckpointThresholdBytes: 1 << 30})
	if err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	t.Cleanup(func() { db.Close() })
	t.Cleanup(unblock)
	createBucket(t, db, testBucketName)
	viewDone := make(chan error, 1)
	go func() { viewDone <- db.View(func(*Tx) error { close(entered); <-release; return nil }) }()
	<-entered
	if err := db.Put(testBucketName, []byte("key"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- db.Checkpoint() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("checkpoint waited for a View")
	}
	// The View still reads its older snapshot, so the checkpoint kept the newer versions in the WAL.
	if db.index.Len() == 0 {
		t.Fatal("checkpoint copied versions that the View cannot read")
	}
	unblock()
	if err := <-viewDone; err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if db.index.Len() != 0 {
		t.Fatal("checkpoint after the View ended left WAL pages")
	}
}

// TestCopyVisible_MissingLastPageKeepsVersions copies into a main file that ends before the target size.
// The copy must fail and keep every version in the index, so a later checkpoint can retry.
func TestCopyVisible_MissingLastPageKeepsVersions(t *testing.T) {
	t.Parallel()
	db, err := Open(filepath.Join(t.TempDir(), "db"), 0600, &Options{Synchronous: SyncNone})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	createBucket(t, db, testBucketName)
	db.operationMu.Lock()
	versions := db.index.Len()
	if versions == 0 {
		db.operationMu.Unlock()
		t.Fatal("fixture has no page versions")
	}
	size, err := db.logicalFileSize()
	if err != nil {
		db.operationMu.Unlock()
		t.Fatal(err)
	}
	_, err = db.copyVisible(db.committedMeta(), size+db.committedMeta().PageSize(), true)
	got := db.index.Len()
	db.operationMu.Unlock()
	if !errors.Is(err, page.ErrInvalid) {
		t.Fatalf("copy with a missing last page: got %v, want %v", err, page.ErrInvalid)
	}
	if got != versions {
		t.Fatalf("failed copy changed the index: got %d versions, want %d", got, versions)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
}

// TestCheckpointShrinksFileUnderWindowsMappings shrinks the main file with mappings that follow the Windows rules of the simulated disk.
// Windows rejects a truncate that shrinks a file while any view of the file exists, also a view that ends before the new size.
// So the checkpoint must remove every view before the truncate, and map the file again after it.
// While a read operation holds a view, the free tail must wait, and a later checkpoint and Close must still succeed.
func TestCheckpointShrinksFileUnderWindowsMappings(t *testing.T) {
	t.Parallel()
	fsys := newDiskFS(1, disk.Config{StaleMappings: true})
	db, err := open(simulatedPath, 0600, &Options{Synchronous: SyncNormal, CheckpointThresholdBytes: 1 << 40}, fsys)
	if err != nil {
		t.Fatal(err)
	}
	parked, release := newParking()
	// Close waits for a parked callback, so the release must run first: deferred calls run in reverse order.
	defer db.Close()
	defer release()
	fileSize := func() int64 {
		t.Helper()
		info, err := db.main.File.Stat()
		if err != nil {
			t.Fatal(err)
		}
		return info.Size()
	}
	logicalSize := func() int64 {
		t.Helper()
		size, err := db.logicalFileSize()
		if err != nil {
			t.Fatal(err)
		}
		return size
	}
	createBucket(t, db, testBucketName)
	grow := func() {
		t.Helper()
		if err := db.Update(func(tx *Tx) error {
			bucket, err := tx.CreateBucket([]byte("large"))
			if err != nil {
				return err
			}
			return bucket.Put([]byte("key"), bytes.Repeat([]byte("x"), 128<<10))
		}); err != nil {
			t.Fatal(err)
		}
		if err := db.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		if len(db.main.LoadMapping().Bytes()) == 0 {
			t.Fatal("test setup: the simulated file is not mapped")
		}
	}

	grow()
	if err := db.DeleteBucket([]byte("large")); err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("checkpoint that shrinks the file: %v", err)
	}
	if got, want := fileSize(), logicalSize(); got != want {
		t.Fatalf("file size after the shrink: %d, want %d", got, want)
	}
	if len(db.main.LoadMapping().Bytes()) == 0 {
		t.Fatal("the checkpoint did not map the file again after the shrink")
	}

	grow()
	if err := db.DeleteBucket([]byte("large")); err != nil {
		t.Fatal(err)
	}
	// The read pins the newest snapshot, so the checkpoint is complete, but the read can hold the current view.
	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- db.View(func(*Tx) error {
			close(started)
			<-parked
			return nil
		})
	}()
	<-started
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("checkpoint while a read holds a view: %v", err)
	}
	if fileSize() == logicalSize() || !db.mainFileHasFreeTail() {
		t.Fatal("the file shrank while a read operation held a view")
	}
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	// A commit before the next checkpoint releases the long replaced view, so only the current view, which ends before the tail, is left.
	// That view still stops the truncate under the Windows rule.
	if err := db.Put(testBucketName, []byte("key"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("checkpoint after the read ended: %v", err)
	}
	if got, want := fileSize(), logicalSize(); got != want || db.mainFileHasFreeTail() {
		t.Fatalf("file size after the read ended: %d, want %d, tail pending %t", got, want, db.mainFileHasFreeTail())
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// TestCheckpointWALCleanupFailureKeepsPendingTail fails the WAL cleanup of a complete checkpoint that could not truncate the file, because a read held a mapping.
// The main file then holds every committed page, so the free tail must stay pending, and a later checkpoint or Close must remove it.
func TestCheckpointWALCleanupFailureKeepsPendingTail(t *testing.T) {
	t.Parallel()
	fsys := newDiskFS(1, disk.Config{StaleMappings: true})
	db, err := open(simulatedPath, 0600, &Options{Synchronous: SyncNormal, CheckpointThresholdBytes: 1 << 40}, fsys)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	createBucket(t, db, testBucketName)
	if err := db.Update(func(tx *Tx) error {
		bucket, err := tx.CreateBucket([]byte("large"))
		if err != nil {
			return err
		}
		return bucket.Put([]byte("key"), bytes.Repeat([]byte("x"), 128<<10))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if err := db.DeleteBucket([]byte("large")); err != nil {
		t.Fatal(err)
	}
	// A read on the newest snapshot holds the current view, so the complete checkpoint cannot truncate the file.
	pin := db.index.PinNewest()
	walFile := db.wal.FileForTesting()
	truncateErr := errors.New("injected WAL truncate failure")
	db.wal.ReplaceFileForTesting(&directWriteGuard{File: walFile, err: truncateErr})
	db.wal.SetCheckpointThresholdBytes(0)
	err = db.Checkpoint()
	db.wal.SetCheckpointThresholdBytes(db.options.CheckpointThresholdBytes)
	db.wal.ReplaceFileForTesting(walFile)
	db.index.Unpin(pin)
	if !errors.Is(err, truncateErr) {
		t.Fatalf("checkpoint with a failed WAL cleanup: %v", err)
	}
	if !db.mainFileHasFreeTail() {
		t.Fatal("the failed WAL cleanup forgot the free tail")
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	size, err := db.logicalFileSize()
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if actual, ok := fsys.FileSize(simulatedPath); !ok || actual != size {
		t.Fatalf("file size after the retry and Close: %d, want %d", actual, size)
	}
}

// TestCheckpointKeepsWindowsViewWhileAReadIsPinned repeats a checkpoint that cannot shrink the file, because a read is pinned, under the Windows mapping rule of the simulated disk.
// Each attempt used to drop the current view and map the file again, so replaced views grew by one for each checkpoint while the read ran.
func TestCheckpointKeepsWindowsViewWhileAReadIsPinned(t *testing.T) {
	t.Parallel()
	fsys := newDiskFS(1, disk.Config{StaleMappings: true})
	db, err := open(simulatedPath, 0600, &Options{Synchronous: SyncNormal, CheckpointThresholdBytes: 1 << 40}, fsys)
	if err != nil {
		t.Fatal(err)
	}
	parked, release := newParking()
	// Close waits for a parked callback, so the release must run first: deferred calls run in reverse order.
	defer db.Close()
	defer release()
	if err := db.Update(func(tx *Tx) error {
		bucket, err := tx.CreateBucket([]byte("large"))
		if err != nil {
			return err
		}
		return bucket.Put([]byte("key"), bytes.Repeat([]byte("x"), 128<<10))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if err := db.DeleteBucket([]byte("large")); err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- db.View(func(*Tx) error {
			close(started)
			<-parked
			return nil
		})
	}()
	<-started
	for attempt := range 4 {
		if err := db.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		if !db.mainFileHasFreeTail() {
			t.Fatal("the file shrank while a read was pinned")
		}
		if got := db.main.ReplacedCount(); got > 1 {
			t.Fatalf("attempt %d: %d replaced views, want at most 1", attempt, got)
		}
	}
	if db.main.LoadMapping() == nil {
		t.Fatal("the checkpoints left no current view while the read ran")
	}
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if db.mainFileHasFreeTail() {
		t.Fatal("the free tail stayed after the read ended")
	}
}

// TestCheckpointHeldBackKeepsWindowsView repeats a checkpoint that an older snapshot holds back, so it copies no page, under the Windows mapping rule of the simulated disk.
// Such a checkpoint used to count a main-file write, so each one made the current view stale, mapped the file again, and kept the old view for the pinned read.
func TestCheckpointHeldBackKeepsWindowsView(t *testing.T) {
	t.Parallel()
	fsys := newDiskFS(1, disk.Config{StaleMappings: true})
	db, err := open(simulatedPath, 0600, &Options{Synchronous: SyncNormal, CheckpointThresholdBytes: 1 << 40}, fsys)
	if err != nil {
		t.Fatal(err)
	}
	parked, release := newParking()
	// Close waits for a parked callback, so the release must run first: deferred calls run in reverse order.
	defer db.Close()
	defer release()
	createBucket(t, db, testBucketName)
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- db.View(func(*Tx) error {
			close(started)
			<-parked
			return nil
		})
	}()
	<-started
	if err := db.Put(testBucketName, []byte("key"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	writes := db.main.Writes()
	for attempt := range 4 {
		if err := db.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		if got := db.main.Writes(); got != writes {
			t.Fatalf("attempt %d: a checkpoint that copied no page counted %d main-file writes", attempt, got-writes)
		}
		if got := db.main.ReplacedCount(); got != 0 {
			t.Fatalf("attempt %d: %d replaced views, want 0", attempt, got)
		}
	}
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// TestCloseTruncatesTailUnderALatePin closes a file with a free tail while a read pins a snapshot.
// A Get that starts after Close set closing pins for a moment before it sees the flag, and it reads no page.
// Close must still remove the free tail, under the Unix rule and under the Windows rule of the simulated disk.
func TestCloseTruncatesTailUnderALatePin(t *testing.T) {
	t.Parallel()
	for _, windows := range []bool{false, true} {
		t.Run(fmt.Sprintf("windows=%t", windows), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "database")
			var fsys *diskFS
			var db *DB
			var err error
			options := &Options{Synchronous: SyncNormal, CheckpointThresholdBytes: 1 << 40}
			if windows {
				fsys = newDiskFS(1, disk.Config{StaleMappings: true})
				path = simulatedPath
				db, err = open(path, 0600, options, fsys)
			} else {
				db, err = Open(path, 0600, options)
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := db.Update(func(tx *Tx) error {
				bucket, err := tx.CreateBucket([]byte("large"))
				if err != nil {
					return err
				}
				return bucket.Put([]byte("key"), bytes.Repeat([]byte("x"), 128<<10))
			}); err != nil {
				t.Fatal(err)
			}
			if err := db.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			if err := db.DeleteBucket([]byte("large")); err != nil {
				t.Fatal(err)
			}
			size, err := db.logicalFileSize()
			if err != nil {
				t.Fatal(err)
			}
			// Close waited for every read, and this pin comes later, as from a Get that has not seen closing yet.
			db.closing.Store(true)
			db.operationMu.Lock()
			pin := db.index.PinNewest()
			err = db.close()
			db.index.Unpin(pin)
			db.operationMu.Unlock()
			if err != nil {
				t.Fatal(err)
			}
			var actual int64
			if windows {
				actual, _ = fsys.FileSize(path)
			} else {
				info, err := os.Stat(path)
				if err != nil {
					t.Fatal(err)
				}
				actual = info.Size()
			}
			if actual != size {
				t.Fatalf("file size after Close: %d, want %d", actual, size)
			}
		})
	}
}
