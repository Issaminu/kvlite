package engine

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/Issaminu/blackout/disk"
)

func TestCheckpoint_ReturnsFreeTailPagesToOS(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name string
		mode Sync
	}{{"SyncNone", SyncNone}, {"SyncFull", SyncFull}} {
		t.Run(test.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "database")
			db, err := Open(path, 0600, &Options{Synchronous: test.mode})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if db != nil && !db.closed.Load() {
					if err := db.Close(); err != nil {
						t.Error(err)
					}
				}
			})
			if err := db.Update(func(tx *Tx) error {
				bucket, err := tx.CreateBucket([]byte("data"))
				if err != nil {
					return err
				}
				for index := range 256 {
					if err := bucket.Put(fmt.Appendf(nil, "key-%04d", index), make([]byte, 512)); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := db.checkpointWAL(); err != nil {
				t.Fatal(err)
			}
			before, err := db.main.File.Stat()
			if err != nil {
				t.Fatal(err)
			}
			lastPageBefore := db.committedMeta().LastPage()

			if err := db.Update(func(tx *Tx) error {
				bucket, err := tx.Bucket([]byte("data"))
				if err != nil {
					return err
				}
				for index := range 256 {
					if err := bucket.Delete(fmt.Appendf(nil, "key-%04d", index)); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if db.committedMeta().LastPage() >= lastPageBefore {
				t.Fatalf("last page did not decrease: before=%d after=%d", lastPageBefore, db.committedMeta().LastPage())
			}
			var retainedWAL []byte
			if test.mode == SyncFull {
				retainedWAL, err = os.ReadFile(path + "-wal")
				if err != nil {
					t.Fatal(err)
				}
			}
			if err := db.checkpointWAL(); err != nil {
				t.Fatal(err)
			}
			after, err := db.main.File.Stat()
			if err != nil {
				t.Fatal(err)
			}
			wantSize := int64(db.committedMeta().LastPage()+1) * db.committedMeta().PageSize()
			if after.Size() >= before.Size() || after.Size() != wantSize {
				t.Fatalf("file size: before=%d after=%d want=%d", before.Size(), after.Size(), wantSize)
			}
			if got := int64(len(db.main.LoadMapping().Bytes())); got != wantSize {
				t.Fatalf("mapped size: got %d, want %d", got, wantSize)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			if retainedWAL != nil {
				// Model a stop after the main file sync but before WAL cleanup.
				if err := os.WriteFile(path+"-wal", retainedWAL, 0600); err != nil {
					t.Fatal(err)
				}
			}
			db, err = Open(path, 0600, &Options{Synchronous: test.mode})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := db.Get([]byte("data"), []byte("key-0000")); !errors.Is(err, ErrKeyNotFound) {
				t.Fatalf("deleted key after reopen: got %v, want %v", err, ErrKeyNotFound)
			}
		})
	}
}

func TestOpen_MapsTheCompleteMainFile(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "database")
	db, err := Open(path, 0600, &Options{Synchronous: SyncNone})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *Tx) error {
		bucket, err := tx.CreateBucket([]byte("bucket"))
		if err != nil {
			return err
		}
		return bucket.Put([]byte("key"), []byte("value"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db, err = Open(path, 0600, &Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := len(db.main.LoadMapping().Bytes()), int(info.Size()); got != want {
		t.Fatalf("mapped length: got %d, want %d", got, want)
	}
}

func TestCheckpoint_ReplacesTheMappingAfterTheMainFileGrows(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "database")
	db, err := Open(path, 0600, &Options{
		Synchronous:              SyncNone,
		CheckpointThresholdBytes: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	before := len(db.main.LoadMapping().Bytes())
	if err := db.Update(func(tx *Tx) error {
		bucket, err := tx.CreateBucket([]byte("bucket"))
		if err != nil {
			return err
		}
		for index := range 128 {
			if err := bucket.Put([]byte{byte(index + 1)}, make([]byte, 256)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	info, err := db.main.File.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if len(db.main.LoadMapping().Bytes()) <= before {
		t.Fatalf("mapped length did not grow: before=%d after=%d", before, len(db.main.LoadMapping().Bytes()))
	}
	if got, want := len(db.main.LoadMapping().Bytes()), int(info.Size()); got != want {
		t.Fatalf("mapped length after checkpoint: got %d, want %d", got, want)
	}
	if value, err := db.Get([]byte("bucket"), []byte{128}); err != nil || len(value) != 256 {
		t.Fatalf("Get after remap: value length=%d err=%v", len(value), err)
	}
}

func TestClose_UnmapsTheMainFile(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "database")
	db, err := Open(path, 0600, &Options{
		Synchronous:              SyncNone,
		CheckpointThresholdBytes: math.MaxUint64,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(db.main.LoadMapping().Bytes()) == 0 {
		t.Fatal("Open did not map the main file")
	}

	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if db.main.LoadMapping() != nil {
		t.Fatalf("mapped bytes remain after Close: %d", len(db.main.LoadMapping().Bytes()))
	}
}

func TestCheckpoint_PreservesChangedAndUnchangedMappedEntries(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "database")
	db, err := Open(path, 0600, &Options{
		Synchronous:              SyncNone,
		CheckpointThresholdBytes: math.MaxUint64,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *Tx) error {
		bucket, err := tx.CreateBucket([]byte("bucket"))
		if err != nil {
			return err
		}
		if err := bucket.Put([]byte("changed"), []byte("old")); err != nil {
			return err
		}
		return bucket.Put([]byte("unchanged"), []byte("stable"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db, err = Open(path, 0600, &Options{
		Synchronous:              SyncNone,
		CheckpointThresholdBytes: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Put([]byte("bucket"), []byte("changed"), []byte("new")); err != nil {
		t.Fatal(err)
	}

	for key, want := range map[string]string{"changed": "new", "unchanged": "stable"} {
		value, err := db.Get([]byte("bucket"), []byte(key))
		if err != nil {
			t.Fatalf("Get %q: %v", key, err)
		}
		if string(value) != want {
			t.Fatalf("Get %q: got %q, want %q", key, value, want)
		}
	}
}

// TestMVCC_FileShrinkWaitsForOlderMapping keeps a reader on a mapping that covers free tail pages.
// The checkpoint must not truncate the main file under that mapping. The truncate runs after the reader ends.
func TestMVCC_FileShrinkWaitsForOlderMapping(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "database")
	db, err := Open(path, 0600, &Options{Synchronous: SyncNormal, CheckpointThresholdBytes: 1 << 30})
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
		for index := range 200 {
			if err := bucket.Put(fmt.Appendf(nil, "%04d", index), bytes.Repeat([]byte("x"), 1000)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	checkpoint := func() {
		t.Helper()
		db.operationMu.Lock()
		err := db.checkpointWAL()
		db.operationMu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
	}
	checkpoint()
	if err := db.DeleteBucket([]byte("large")); err != nil {
		t.Fatal(err)
	}

	entered, done := make(chan struct{}), make(chan error, 1)
	parked, release := newParking()
	defer release()
	go func() {
		done <- db.View(func(tx *Tx) error {
			close(entered)
			<-parked
			_, err := tx.Bucket(testBucketName)
			return err
		})
	}()
	<-entered
	checkpoint()
	stats, err := db.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if stats.CheckpointCount == 0 || stats.FileSize <= stats.DataSize {
		t.Fatalf("checkpoint under a long mapping: count %d, file %d, data %d", stats.CheckpointCount, stats.FileSize, stats.DataSize)
	}
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	checkpoint()
	stats, err = db.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if stats.FileSize != stats.DataSize {
		t.Fatalf("file size %d after the reader ended, want %d", stats.FileSize, stats.DataSize)
	}
}

// TestMVCC_StaleMappingReadsFileAfterCheckpointWrite uses mappings that do not show later writes, as on Windows.
// A read transaction starts while the WAL holds the newest value, and its snapshot uses a mapping that holds the older value.
// A checkpoint then copies the newest value into the main file and removes it from the index.
// The read transaction must then read the page from the file, not from its old mapping.
func TestMVCC_StaleMappingReadsFileAfterCheckpointWrite(t *testing.T) {
	t.Parallel()
	fsys := newDiskFS(1, disk.Config{StaleMappings: true})
	db, err := open(simulatedPath, 0600, &Options{Synchronous: SyncNormal, CheckpointThresholdBytes: 1 << 30}, fsys)
	if err != nil {
		t.Fatal(err)
	}
	parked, release := newParking()
	// Close waits for a parked callback, so the release must run first: deferred calls run in reverse order.
	defer db.Close()
	defer release()
	createBucket(t, db, testBucketName)
	if err := db.Put(testBucketName, []byte("key"), []byte("old")); err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if len(db.main.LoadMapping().Bytes()) == 0 {
		t.Fatal("test setup: the simulated file is not mapped")
	}
	if err := db.Put(testBucketName, []byte("key"), []byte("new")); err != nil {
		t.Fatal(err)
	}
	entered, done := make(chan struct{}), make(chan error, 1)
	go func() {
		done <- db.View(func(tx *Tx) error {
			bucket, err := tx.Bucket(testBucketName)
			if err != nil {
				return err
			}
			if got, err := bucket.Get([]byte("key")); err != nil || string(got) != "new" {
				return fmt.Errorf("read before the checkpoint: %q, %v", got, err)
			}
			close(entered)
			<-parked
			got, err := bucket.Get([]byte("key"))
			if err == nil && string(got) != "new" {
				err = fmt.Errorf("read after the checkpoint: %q, want %q", got, "new")
			}
			return err
		})
	}()
	<-entered
	// The reader's snapshot is the newest one, so this checkpoint is complete and empties the index.
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if !db.index.Empty() {
		t.Fatal("test setup: the checkpoint kept versions in the index")
	}
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
