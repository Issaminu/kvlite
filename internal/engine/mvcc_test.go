package engine

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Issaminu/kvlite/internal/btree"
	"github.com/Issaminu/kvlite/internal/fileio"
	"github.com/Issaminu/kvlite/internal/mvcc"
	"github.com/Issaminu/kvlite/internal/page"
	"github.com/Issaminu/kvlite/internal/wal"
)

// newTestMemoryDB returns a memory database handle with meta whose index holds only root.
func newTestMemoryDB(meta *page.Meta, root *btree.MutableNode) *DB {
	db := &DB{memory: true}
	db.index.SetMaxUnreadImages(int(maxImageBufferBytes / meta.PageSize()))
	db.index.Push(root.PageID(), &mvcc.PageVersion{Page: wal.CommittedPage{Header: wal.RecordHeader{Type: wal.RecordTypeNode, PageID: root.PageID(), TxID: 1}, Payload: copyImageForTest(root)}})
	db.publishSnapshot(1, meta, nil)
	return db
}

// memoryNode returns the committed node of a memory database at id, or nil.
func memoryNode(db *DB, id page.ID) *btree.MutableNode {
	version := db.index.Lookup(id, db.index.NewestTxID())
	if version == nil {
		return nil
	}
	node := btree.ImageNode(version.Page.Payload).Copy(nil, db.committedMeta().PageSize())
	node.OwnImage()
	return node
}

// activeSnapshotReaders returns the number of read operations that still pin a snapshot.
func activeSnapshotReaders(db *DB) int64 {
	db.operationMu.Lock()
	defer db.operationMu.Unlock()
	return db.index.ActiveReaders()
}

// newParking returns a channel that parks a transaction callback and a function that releases it once.
// Defer the function after the database close, so a failed assertion does not leave Close waiting for the parked callback.
func newParking() (<-chan struct{}, func()) {
	parked := make(chan struct{})
	var once sync.Once
	return parked, func() { once.Do(func() { close(parked) }) }
}

// mvccModes opens each storage mode that the MVCC tests cover.
// A small checkpoint threshold makes writes run complete and partial checkpoints while readers run.
func mvccModes(t *testing.T) map[string]func(t *testing.T) *DB {
	t.Helper()
	open := func(mode Sync) func(t *testing.T) *DB {
		return func(t *testing.T) *DB {
			db, err := Open(filepath.Join(t.TempDir(), "database"), 0600, &Options{Synchronous: mode, CheckpointThresholdBytes: 64 << 10})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := db.Close(); err != nil && !errors.Is(err, ErrDatabaseNotOpen) {
					t.Error(err)
				}
			})
			return db
		}
	}
	return map[string]func(t *testing.T) *DB{
		"SyncNormal": open(SyncNormal),
		"SyncFull":   open(SyncFull),
		"memory": func(t *testing.T) *DB {
			db := OpenMemory()
			t.Cleanup(func() { _ = db.Close() })
			return db
		},
	}
}

func accountKey(index int) []byte {
	return fmt.Appendf(nil, "account-%05d", index)
}

// accountValue stores a balance and padding, so the accounts span many leaves.
func accountValue(balance uint64) []byte {
	value := make([]byte, 120)
	binary.LittleEndian.PutUint64(value, balance)
	return value
}

// TestMVCC_TransfersKeepEachSnapshotConsistent moves money between accounts in write transactions.
// Concurrent readers must always see the same total, and a read transaction must read the same values twice.
// Large values and bucket changes make the writer split, merge, free, and reuse pages, and the small checkpoint threshold copies pages while readers run.
func TestMVCC_TransfersKeepEachSnapshotConsistent(t *testing.T) {
	t.Parallel()
	const accounts = 400
	const initialBalance = 1000
	duration := 400 * time.Millisecond
	if testing.Short() {
		duration = 100 * time.Millisecond
	}
	for name, open := range mvccModes(t) {
		t.Run(name, func(t *testing.T) {
			db := open(t)
			if err := db.Update(func(tx *Tx) error {
				bucket, err := tx.CreateBucket([]byte("accounts"))
				if err != nil {
					return err
				}
				for index := range accounts {
					if err := bucket.Put(accountKey(index), accountValue(initialBalance)); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}

			stop := make(chan struct{})
			var failed atomic.Bool
			var failures sync.Map
			fail := func(format string, arguments ...any) {
				failed.Store(true)
				failures.Store(fmt.Sprintf(format, arguments...), true)
			}
			var workers sync.WaitGroup
			var transfers, reads atomic.Int64

			workers.Go(func() {
				random := rand.New(rand.NewPCG(1, 2))
				for step := 0; ; step++ {
					select {
					case <-stop:
						return
					default:
					}
					err := db.Update(func(tx *Tx) error {
						bucket, err := tx.Bucket([]byte("accounts"))
						if err != nil {
							return err
						}
						from, to := random.IntN(accounts), random.IntN(accounts)
						fromValue, err := bucket.Get(accountKey(from))
						if err != nil {
							return err
						}
						amount := random.Uint64N(binary.LittleEndian.Uint64(fromValue) + 1)
						if err := bucket.Put(accountKey(from), accountValue(binary.LittleEndian.Uint64(fromValue)-amount)); err != nil {
							return err
						}
						toValue, err := bucket.Get(accountKey(to))
						if err != nil {
							return err
						}
						if err := bucket.Put(accountKey(to), accountValue(binary.LittleEndian.Uint64(toValue)+amount)); err != nil {
							return err
						}
						// Change the page layout without changing the total.
						switch step % 16 {
						case 3:
							scratch, err := tx.CreateBucket(fmt.Appendf(nil, "scratch-%d", step))
							if err != nil {
								return err
							}
							for index := range 40 {
								if err := scratch.Put(fmt.Appendf(nil, "%03d", index), bytes.Repeat([]byte{byte(step)}, 300)); err != nil {
									return err
								}
							}
							return bucket.Put([]byte("large"), bytes.Repeat([]byte{byte(step)}, 3*int(tx.meta.PageSize())))
						case 11:
							if err := tx.DeleteBucket(fmt.Appendf(nil, "scratch-%d", step-8)); err != nil {
								return err
							}
							return bucket.Delete([]byte("large"))
						}
						return nil
					})
					if err != nil {
						fail("transfer %d: %v", step, err)
						return
					}
					transfers.Add(1)
				}
			})

			check := func(tx *Tx, pause bool) {
				bucket, err := tx.Bucket([]byte("accounts"))
				if err != nil {
					fail("open bucket: %v", err)
					return
				}
				total := uint64(0)
				count := 0
				first := make(map[string][]byte, accounts)
				cursor, err := bucket.Cursor()
				if err != nil {
					fail("cursor: %v", err)
					return
				}
				for key, value, err := cursor.First(); key != nil || err != nil; key, value, err = cursor.Next() {
					if err != nil {
						fail("scan: %v", err)
						return
					}
					if key[0] == 'l' {
						// The large value has one byte value repeated. A mixed value means a torn read.
						if len(bytes.Trim(value, string(value[:1]))) != 0 {
							fail("large value mixes versions")
						}
						continue
					}
					total += binary.LittleEndian.Uint64(value)
					count++
					first[string(key)] = value
				}
				if count != accounts || total != accounts*initialBalance {
					fail("snapshot has %d accounts with total %d", count, total)
				}
				if pause {
					// Let many commits and checkpoints run while this snapshot is live.
					time.Sleep(20 * time.Millisecond)
				}
				for key, value := range first {
					again, err := bucket.Get([]byte(key))
					if err != nil || !bytes.Equal(again, value) {
						fail("repeat read of %s changed: %v", key, err)
						return
					}
				}
				reads.Add(1)
			}
			for reader := range 4 {
				workers.Go(func() {
					for {
						select {
						case <-stop:
							return
						default:
						}
						if err := db.View(func(tx *Tx) error {
							check(tx, reader == 0)
							return nil
						}); err != nil {
							fail("view: %v", err)
							return
						}
					}
				})
			}
			workers.Go(func() {
				for index := 0; ; index = (index + 7) % accounts {
					select {
					case <-stop:
						return
					default:
					}
					if _, err := db.Get([]byte("accounts"), accountKey(index)); err != nil {
						fail("get: %v", err)
						return
					}
				}
			})

			time.Sleep(duration)
			close(stop)
			workers.Wait()
			failures.Range(func(key, _ any) bool {
				t.Error(key)
				return true
			})
			if failed.Load() {
				t.FailNow()
			}
			if transfers.Load() == 0 || reads.Load() == 0 {
				t.Fatalf("workload made %d transfers and %d checked reads", transfers.Load(), reads.Load())
			}
			if activeSnapshotReaders(db) != 0 {
				t.Fatal("finished read operations still pin snapshots")
			}
		})
	}
}

// TestMVCC_OldSnapshotReadsFreedAndReusedPages keeps a read transaction open while a writer deletes its bucket, reuses the freed pages, and checkpoints.
// The reader must still read the old bucket, and values that it got before the writes must not change.
func TestMVCC_OldSnapshotReadsFreedAndReusedPages(t *testing.T) {
	t.Parallel()
	for name, open := range mvccModes(t) {
		t.Run(name, func(t *testing.T) {
			db := open(t)
			value := func(index int, generation string) []byte {
				return bytes.Repeat(fmt.Appendf(nil, "%s-%04d|", generation, index), 20)
			}
			fill := func(tx *Tx, name, generation string) error {
				bucket, err := tx.CreateBucket([]byte(name))
				if err != nil {
					return err
				}
				for index := range 300 {
					if err := bucket.Put(fmt.Appendf(nil, "%04d", index), value(index, generation)); err != nil {
						return err
					}
				}
				return nil
			}
			if err := db.Update(func(tx *Tx) error { return fill(tx, "old", "old") }); err != nil {
				t.Fatal(err)
			}
			if !db.memory {
				// Start from the main file, so the reader uses mapped pages.
				db.operationMu.Lock()
				err := db.checkpointWAL()
				db.operationMu.Unlock()
				if err != nil {
					t.Fatal(err)
				}
			}

			opened := make(chan struct{})
			written := make(chan error, 1)
			go func() {
				<-opened
				for round := range 6 {
					if err := db.Update(func(tx *Tx) error {
						if round == 0 {
							if err := tx.DeleteBucket([]byte("old")); err != nil {
								return err
							}
						} else if err := tx.DeleteBucket(fmt.Appendf(nil, "new-%d", round-1)); err != nil {
							return err
						}
						return fill(tx, fmt.Sprintf("new-%d", round), fmt.Sprintf("new%d", round))
					}); err != nil {
						written <- err
						return
					}
				}
				if !db.memory {
					db.operationMu.Lock()
					defer db.operationMu.Unlock()
					written <- db.checkpointWAL()
					return
				}
				written <- nil
			}()

			if err := db.View(func(tx *Tx) error {
				bucket, err := tx.Bucket([]byte("old"))
				if err != nil {
					return err
				}
				borrowed := make([][]byte, 300)
				for index := range borrowed {
					if borrowed[index], err = bucket.Get(fmt.Appendf(nil, "%04d", index)); err != nil {
						return err
					}
				}
				close(opened)
				if err := <-written; err != nil {
					return err
				}
				for index := range borrowed {
					if !bytes.Equal(borrowed[index], value(index, "old")) {
						return fmt.Errorf("value %d changed under the reader: %q", index, borrowed[index][:12])
					}
					again, err := bucket.Get(fmt.Appendf(nil, "%04d", index))
					if err != nil || !bytes.Equal(again, value(index, "old")) {
						return fmt.Errorf("value %d after writes: %v", index, err)
					}
				}
				count := 0
				return bucket.ScanRange(nil, nil, func(key, got []byte) error {
					if !bytes.Equal(got, value(count, "old")) {
						return fmt.Errorf("scan value %s changed", key)
					}
					count++
					return nil
				})
			}); err != nil {
				t.Fatal(err)
			}
			if err := db.View(func(tx *Tx) error {
				if _, err := tx.Bucket([]byte("old")); !errors.Is(err, ErrBucketNotFound) {
					return fmt.Errorf("new reader found the deleted bucket: %v", err)
				}
				bucket, err := tx.Bucket([]byte("new-5"))
				if err != nil {
					return err
				}
				got, err := bucket.Get([]byte("0007"))
				if err != nil || !bytes.Equal(got, value(7, "new5")) {
					return fmt.Errorf("new reader: %q, %v", got, err)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestMVCC_CheckpointWaitsForOlderSnapshotWithoutBlockingWriters checks the checkpoint rule.
// While an older snapshot is live, checkpoints copy only what it can read, and writers do not wait.
// The next checkpoint after the snapshot ends copies everything and clears the WAL.
func TestMVCC_CheckpointWaitsForOlderSnapshotWithoutBlockingWriters(t *testing.T) {
	t.Parallel()
	db, err := Open(filepath.Join(t.TempDir(), "database"), 0600, &Options{Synchronous: SyncNormal, CheckpointThresholdBytes: 16 << 10})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	createBucket(t, db, testBucketName)
	put := func(index int, value string) {
		t.Helper()
		if err := db.Put(testBucketName, fmt.Appendf(nil, "%04d", index), []byte(value)); err != nil {
			t.Fatal(err)
		}
	}
	for index := range 200 {
		put(index, "before")
	}
	before, err := db.Stats()
	if err != nil {
		t.Fatal(err)
	}

	entered, done := make(chan struct{}), make(chan error, 1)
	parked, release := newParking()
	defer release()
	go func() {
		done <- db.View(func(tx *Tx) error {
			close(entered)
			<-parked
			bucket, err := tx.Bucket(testBucketName)
			if err != nil {
				return err
			}
			for index := range 200 {
				got, err := bucket.Get(fmt.Appendf(nil, "%04d", index))
				if err != nil || string(got) != "before" {
					return fmt.Errorf("old snapshot key %d: %q, %v", index, got, err)
				}
			}
			return nil
		})
	}()
	<-entered
	for round := range 5 {
		for index := range 200 {
			put(index, fmt.Sprintf("after-%d", round))
		}
	}
	during, err := db.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if during.CheckpointCount != before.CheckpointCount {
		t.Fatal("a complete checkpoint ran while an older snapshot was live")
	}
	if during.WALBytesSinceCheckpoint <= 2*during.CheckpointThresholdBytes {
		t.Fatalf("WAL holds %d bytes, want more than twice the %d byte threshold", during.WALBytesSinceCheckpoint, during.CheckpointThresholdBytes)
	}
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	put(0, "last")
	after, err := db.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if after.CheckpointCount != before.CheckpointCount+1 || after.WALPageCount != 0 || after.WALSize != 0 {
		t.Fatalf("checkpoint after the old snapshot ended: count %d, WAL pages %d, WAL size %d", after.CheckpointCount-before.CheckpointCount, after.WALPageCount, after.WALSize)
	}
}

// TestMVCC_ReadsDoNotWaitForWriteCallback holds a write callback open and checks that reads finish.
func TestMVCC_ReadsDoNotWaitForWriteCallback(t *testing.T) {
	t.Parallel()
	for name, open := range mvccModes(t) {
		t.Run(name, func(t *testing.T) {
			db := open(t)
			createBucket(t, db, testBucketName)
			if err := db.Put(testBucketName, []byte("key"), []byte("committed")); err != nil {
				t.Fatal(err)
			}
			entered, done := make(chan struct{}), make(chan error, 1)
			parked, release := newParking()
			defer release()
			go func() {
				done <- db.Update(func(tx *Tx) error {
					bucket, err := tx.Bucket(testBucketName)
					if err != nil {
						return err
					}
					if err := bucket.Put([]byte("key"), []byte("pending")); err != nil {
						return err
					}
					close(entered)
					<-parked
					return nil
				})
			}()
			<-entered
			read := make(chan error, 1)
			go func() {
				got, err := db.Get(testBucketName, []byte("key"))
				if err == nil && string(got) != "committed" {
					err = fmt.Errorf("Get read %q from an uncommitted write", got)
				}
				if err == nil {
					err = db.View(func(tx *Tx) error {
						bucket, err := tx.Bucket(testBucketName)
						if err != nil {
							return err
						}
						got, err := bucket.Get([]byte("key"))
						if err == nil && string(got) != "committed" {
							err = fmt.Errorf("View read %q from an uncommitted write", got)
						}
						return err
					})
				}
				read <- err
			}()
			select {
			case err := <-read:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("read waited for a write callback")
			}
			release()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			got, err := db.Get(testBucketName, []byte("key"))
			if err != nil || string(got) != "pending" {
				t.Fatalf("Get after commit: %q, %v", got, err)
			}
		})
	}
}

// TestMVCC_OldVersionsLeaveTheIndex checks that the writer removes page versions after the snapshots that read them end.
func TestMVCC_OldVersionsLeaveTheIndex(t *testing.T) {
	t.Parallel()
	for name, open := range mvccModes(t) {
		t.Run(name, func(t *testing.T) {
			db := open(t)
			if !db.memory {
				// Keep all versions in the WAL, so only snapshot rules remove them.
				db.operationMu.Lock()
				db.wal.SetCheckpointThresholdBytes(1 << 40)
				db.operationMu.Unlock()
			}
			createBucket(t, db, testBucketName)
			for index := range 50 {
				if err := db.Put(testBucketName, fmt.Appendf(nil, "%02d", index), []byte("value")); err != nil {
					t.Fatal(err)
				}
			}
			entered, done := make(chan struct{}), make(chan error, 1)
			parked, release := newParking()
			defer release()
			go func() {
				done <- db.View(func(*Tx) error {
					close(entered)
					<-parked
					return nil
				})
			}()
			<-entered
			for round := range 100 {
				if err := db.Put(testBucketName, []byte("00"), fmt.Appendf(nil, "round-%d", round)); err != nil {
					t.Fatal(err)
				}
			}
			db.operationMu.Lock()
			pinned := db.index.VersionCount() - db.index.Len()
			db.operationMu.Unlock()
			if pinned == 0 || pinned > 10 {
				// The old snapshot keeps one older version of each changed page. Snapshots between the rounds had no readers.
				t.Fatalf("the index holds %d older versions for one old snapshot", pinned)
			}
			release()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			for range 2 {
				if err := db.Put(testBucketName, []byte("01"), []byte("again")); err != nil {
					t.Fatal(err)
				}
			}
			db.operationMu.Lock()
			older := db.index.VersionCount() - db.index.Len()
			db.operationMu.Unlock()
			// Only the snapshot of the last commit is live. It can read one older version of each page that the last commit changed.
			if older > 3 {
				t.Fatalf("the index holds %d older versions after the old snapshot ended", older)
			}
		})
	}
}

// TestMVCC_RecoveryAfterPartialCheckpoint stops the process state after partial checkpoints.
// The main file then holds the pages of an older snapshot, and the WAL holds every commit.
// Read-only and writable recovery must both return the newest committed values.
func TestMVCC_RecoveryAfterPartialCheckpoint(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "database")
	db, err := Open(path, 0600, &Options{Synchronous: SyncNormal, CheckpointThresholdBytes: 1 << 40})
	if err != nil {
		t.Fatal(err)
	}
	createBucket(t, db, testBucketName)
	// The handle that creates the database counts the checkpoint of the creation.
	created, err := db.Stats()
	if err != nil {
		t.Fatal(err)
	}
	setThreshold := func(bytes uint64) {
		db.operationMu.Lock()
		db.wal.SetCheckpointThresholdBytes(bytes)
		db.operationMu.Unlock()
	}
	put := func(value string) {
		t.Helper()
		if err := db.Update(func(tx *Tx) error {
			bucket, err := tx.Bucket(testBucketName)
			if err != nil {
				return err
			}
			for index := range 200 {
				if err := bucket.Put(fmt.Appendf(nil, "%04d", index), []byte(value)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	put("before")
	mainBefore, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	entered, done := make(chan struct{}), make(chan error, 1)
	parked, release := newParking()
	go func() {
		done <- db.View(func(*Tx) error {
			close(entered)
			<-parked
			return nil
		})
	}()
	<-entered
	// The commit starts a checkpoint. It can copy only the "before" pages, which the pinned snapshot reads.
	setThreshold(1)
	put("middle")
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	// The next commit would run a complete checkpoint, so disable automatic checkpoints first.
	setThreshold(1 << 40)
	put("after")
	stats, err := db.Stats()
	if err != nil {
		t.Fatal(err)
	}
	mainAfter, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if stats.CheckpointCount != created.CheckpointCount || bytes.Equal(mainBefore, mainAfter) {
		t.Fatalf("setup needs partial checkpoints only: complete %d, main file changed %t", stats.CheckpointCount-created.CheckpointCount, !bytes.Equal(mainBefore, mainAfter))
	}

	// Leave the files as a process exit does, without a checkpoint.
	db.operationMu.Lock()
	err = errors.Join(db.main.UnmapAll(), db.closeFiles())
	db.operationMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	for _, readOnly := range []bool{true, false} {
		reopened, err := Open(path, 0600, &Options{ReadOnly: readOnly, Synchronous: SyncNormal})
		if err != nil {
			t.Fatal(err)
		}
		for index := range 200 {
			got, err := reopened.Get(testBucketName, fmt.Appendf(nil, "%04d", index))
			if err != nil || string(got) != "after" {
				t.Fatalf("read-only %t key %d: %q, %v", readOnly, index, got, err)
			}
		}
		if err := reopened.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// TestMVCC_LongReaderCostsNoSyncForEachCommit keeps an older snapshot while writes pass the checkpoint threshold in SyncNormal.
// The first checkpoint is partial. Until the oldest snapshot changes, a later checkpoint has nothing new to copy.
// So later commits must not request a checkpoint, and must not sync the WAL for it.
func TestMVCC_LongReaderCostsNoSyncForEachCommit(t *testing.T) {
	t.Parallel()
	db, err := Open(filepath.Join(t.TempDir(), "database"), 0600, &Options{Synchronous: SyncNormal, CheckpointThresholdBytes: 16 << 10})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	createBucket(t, db, testBucketName)
	entered, done := make(chan struct{}), make(chan error, 1)
	parked, release := newParking()
	defer release()
	go func() {
		done <- db.View(func(*Tx) error {
			close(entered)
			<-parked
			return nil
		})
	}()
	<-entered
	var syncs atomic.Int64
	db.operationMu.Lock()
	db.wal.SetSyncFileForTesting(func() error {
		syncs.Add(1)
		return nil
	})
	db.operationMu.Unlock()
	for index := range 400 {
		if err := db.Put(testBucketName, fmt.Appendf(nil, "%04d", index), bytes.Repeat([]byte{byte(index)}, 100)); err != nil {
			t.Fatal(err)
		}
	}
	stats, err := db.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if stats.WALBytesSinceCheckpoint <= stats.CheckpointThresholdBytes {
		t.Fatalf("WAL holds %d bytes, want more than the %d byte threshold", stats.WALBytesSinceCheckpoint, stats.CheckpointThresholdBytes)
	}
	if got := syncs.Load(); got > 2 {
		t.Fatalf("400 commits under one older snapshot synced the WAL %d times, want at most 2", got)
	}
	db.operationMu.Lock()
	db.wal.SetSyncFileForTesting(nil)
	db.operationMu.Unlock()
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// TestMVCC_ReaderAfterCompleteCheckpointCostsNoSync starts a long read right after a complete checkpoint.
// The main file already holds every page that the read sees, so no later checkpoint can copy a page until the read ends.
// Without the checkpointedTxID rule, the first commit past the threshold started an empty checkpoint, which synced the WAL for nothing.
func TestMVCC_ReaderAfterCompleteCheckpointCostsNoSync(t *testing.T) {
	t.Parallel()
	db, err := Open(filepath.Join(t.TempDir(), "database"), 0600, &Options{Synchronous: SyncNormal, CheckpointThresholdBytes: 16 << 10})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	createBucket(t, db, testBucketName)
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	// Make the checkpoint's WAL restart/truncate durable before counting syncs so
	// the first commit of the next generation does not sync a new WAL header on 4 KiB-page hosts.
	db.operationMu.Lock()
	err = db.wal.SyncTruncate()
	db.operationMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	entered, done := make(chan struct{}), make(chan error, 1)
	parked, release := newParking()
	defer release()
	go func() {
		done <- db.View(func(*Tx) error {
			close(entered)
			<-parked
			return nil
		})
	}()
	<-entered
	var syncs atomic.Int64
	db.operationMu.Lock()
	db.wal.SetSyncFileForTesting(func() error {
		syncs.Add(1)
		return nil
	})
	db.operationMu.Unlock()
	for index := range 400 {
		if err := db.Put(testBucketName, fmt.Appendf(nil, "%04d", index), bytes.Repeat([]byte{byte(index)}, 100)); err != nil {
			t.Fatal(err)
		}
	}
	stats, err := db.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if stats.WALBytesSinceCheckpoint <= stats.CheckpointThresholdBytes {
		t.Fatalf("WAL holds %d bytes, want more than the %d byte threshold", stats.WALBytesSinceCheckpoint, stats.CheckpointThresholdBytes)
	}
	if got := syncs.Load(); got != 0 {
		t.Fatalf("400 commits under the checkpointed snapshot synced the WAL %d times, want 0", got)
	}
	db.operationMu.Lock()
	db.wal.SetSyncFileForTesting(nil)
	db.operationMu.Unlock()
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// TestMVCC_CheckpointAfterPageReuseWithAMiddleSnapshot checks a checkpoint after a freed page is reused while an older snapshot and a middle snapshot are live.
// The middle snapshot sees the page as deleted, so the checkpoint must not copy an old image of that page next to the node that reuses it.
func TestMVCC_CheckpointAfterPageReuseWithAMiddleSnapshot(t *testing.T) {
	t.Parallel()
	db, err := Open(filepath.Join(t.TempDir(), "database"), 0600, &Options{Synchronous: SyncNone, CheckpointThresholdBytes: 1 << 40})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Update(func(tx *Tx) error {
		for _, name := range []string{"a", "b"} {
			bucket, err := tx.CreateBucket([]byte(name))
			if err != nil {
				return err
			}
			if err := bucket.Put([]byte("k"), []byte("old")); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	oldest := db.index.PinNewest()
	oldestPinned := true
	defer func() {
		if oldestPinned {
			db.index.Unpin(oldest)
		}
	}()
	// Deleting bucket b frees its root page, and a large value in bucket a takes that page as a continuation page.
	if err := db.DeleteBucket([]byte("b")); err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("a"), []byte("k"), bytes.Repeat([]byte("v"), int(db.committedMeta().PageSize())+100)); err != nil {
		t.Fatal(err)
	}
	middle := db.index.PinNewest()
	defer db.index.Unpin(middle)
	// A small value frees the continuation page again, and the root of bucket c reuses it.
	if err := db.Put([]byte("a"), []byte("k"), []byte("small")); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *Tx) error {
		_, err := tx.CreateBucket([]byte("c"))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	db.index.Unpin(oldest)
	oldestPinned = false
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("checkpoint after page reuse: %v", err)
	}
}

// writeGateFile stops the first WriteAt until resume is closed.
type writeGateFile struct {
	fileio.File
	entered, resume chan struct{}
	stopped         bool
}

func (file *writeGateFile) WriteAt(data []byte, offset int64) (int, error) {
	if !file.stopped {
		file.stopped = true
		close(file.entered)
		<-file.resume
	}
	return file.File.WriteAt(data, offset)
}

// TestMVCC_CloseWaitsForTheCheckpointOfTheLastBatch checks that Close does not walk the snapshot map while the batcher still runs the checkpoint of the last batch.
// In SyncFull, the batcher returns the results before that checkpoint ends, so the writes of the callers have ended but the writer has not.
// The race detector reports the walk of Close against the snapshot removal of the checkpoint without the fix.
func TestMVCC_CloseWaitsForTheCheckpointOfTheLastBatch(t *testing.T) {
	t.Parallel()
	db, err := Open(filepath.Join(t.TempDir(), "database"), 0600, &Options{Synchronous: SyncFull, CheckpointThresholdBytes: 1 << 40})
	if err != nil {
		t.Fatal(err)
	}
	createBucket(t, db, testBucketName)
	// Pinned old snapshots give the checkpoint snapshots to remove from the map.
	var pins []readPin
	for index := range 128 {
		pins = append(pins, db.index.PinNewest())
		if err := db.Put(testBucketName, []byte("key"), []byte{byte(index)}); err != nil {
			t.Fatal(err)
		}
	}
	gate := &writeGateFile{File: db.main.File, entered: make(chan struct{}), resume: make(chan struct{})}
	db.operationMu.Lock()
	db.main.File = gate
	db.wal.SetCheckpointThresholdBytes(1)
	db.operationMu.Unlock()
	// This write returns, and its checkpoint then stops in its first main-file write.
	if err := db.Put(testBucketName, []byte("key"), []byte("last")); err != nil {
		t.Fatal(err)
	}
	<-gate.entered
	closed := make(chan error, 1)
	go func() { closed <- db.Close() }()
	for !db.closing.Load() {
		runtime.Gosched()
	}
	time.Sleep(5 * time.Millisecond)
	for _, pin := range pins[1:] {
		db.index.Unpin(pin)
	}
	close(gate.resume)
	db.index.Unpin(pins[0])
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
}
