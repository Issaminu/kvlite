package engine

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Issaminu/kvlite/internal/page"
	"github.com/Issaminu/kvlite/internal/wal"
)

// TestLeafImagePool_ReadsKeepSnapshotBytes checks the reuse of leaf image buffers under concurrent reads.
// Each write sets every key to the byte of one generation, so a read must see one byte in all values while it holds its snapshot.
// Odd generations use an Update callback, which copies the image for each change.
// Even generations use PutBatch, which changes its own image in place.
// Checkpoints between the writes remove versions without a return to the pool.
func TestLeafImagePool_ReadsKeepSnapshotBytes(t *testing.T) {
	t.Parallel()
	db, err := Open(filepath.Join(t.TempDir(), "database"), 0600, &Options{Synchronous: SyncNone})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	const keys = 200
	name := []byte("bucket")
	createBucket(t, db, name)
	key := func(index int) []byte {
		return binary.BigEndian.AppendUint64(make([]byte, 8, 16), uint64(index))
	}
	value := func(generation int) []byte {
		return bytes.Repeat([]byte{byte(generation%251 + 1)}, 100)
	}
	write := func(generation int) error {
		if generation%2 == 0 {
			batch := make([]KeyValue, keys)
			for index := range batch {
				batch[index] = KeyValue{Key: key(index), Value: value(generation)}
			}
			return db.PutBatch(name, batch)
		}
		return db.Update(func(tx *Tx) error {
			bucket, err := tx.Bucket(name)
			if err != nil {
				return err
			}
			for index := range keys {
				if err := bucket.Put(key(index), value(generation)); err != nil {
					return err
				}
			}
			return nil
		})
	}
	if err := write(0); err != nil {
		t.Fatal(err)
	}
	// The first write makes private nodes.
	// After the checkpoint, the writes read the leaves from the main file, and the image path changes them.
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}

	var stop atomic.Bool
	var failure atomic.Pointer[error]
	fail := func(err error) {
		failure.CompareAndSwap(nil, &err)
		stop.Store(true)
	}
	var readers sync.WaitGroup
	for reader := range 6 {
		readers.Go(func() {
			for round := 0; !stop.Load(); round++ {
				err := db.View(func(tx *Tx) error {
					bucket, err := tx.Bucket(name)
					if err != nil {
						return err
					}
					held := make([][]byte, 0, keys)
					for index := range keys {
						value, err := bucket.Get(key(index))
						if err != nil {
							return err
						}
						held = append(held, value)
					}
					// Keep the snapshot while the writer commits, then check the borrowed bytes again.
					if (round+reader)%3 == 0 {
						time.Sleep(time.Duration(50+reader*40) * time.Microsecond)
					}
					want := held[0][0]
					for index, value := range held {
						if bytes.Count(value, []byte{want}) != len(value) {
							return fmt.Errorf("key %d holds %v, want only byte %d", index, value[:8], want)
						}
					}
					return nil
				})
				if err != nil {
					fail(fmt.Errorf("reader %d: %w", reader, err))
				}
			}
		})
	}
	deadline := time.Now().Add(time.Second)
	for generation := 1; generation <= 2000 && time.Now().Before(deadline) && !stop.Load(); generation++ {
		if err := write(generation); err != nil {
			fail(fmt.Errorf("write of generation %d: %w", generation, err))
		}
		if generation%7 == 0 {
			if err := db.Checkpoint(); err != nil {
				fail(fmt.Errorf("checkpoint: %w", err))
			}
		}
	}
	stop.Store(true)
	readers.Wait()
	if err := failure.Load(); err != nil {
		t.Fatal(*err)
	}
}

// TestLeafImage_MainFileKeysOutOfOrderFailWrites checks that an image change of a main-file leaf makes the key-order check of the write path.
// The leaf has a valid structure, but two keys are swapped, so a write must report ErrInvalid and must not commit a new image.
func TestLeafImage_MainFileKeysOutOfOrderFailWrites(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "database")
	name := []byte("bucket")
	db, err := Open(path, 0600, &Options{Synchronous: SyncNone})
	if err != nil {
		t.Fatal(err)
	}
	createBucket(t, db, name)
	for _, key := range []string{"key-1", "key-2", "key-3"} {
		if err := db.Put(name, []byte(key), []byte("value-"+key)); err != nil {
			t.Fatal(err)
		}
	}
	var leaf page.ID
	if err := db.View(func(tx *Tx) error {
		leaf = mustBucket(t, tx, name).rootPageID
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	pageSize := db.committedMeta().PageSize()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	image := data[int64(leaf)*pageSize : int64(leaf+1)*pageSize]
	first, second := bytes.Index(image, []byte("key-1")), bytes.Index(image, []byte("key-2"))
	if first < 0 || second < 0 {
		t.Fatal("leaf does not hold the keys")
	}
	copy(image[first:], "key-2")
	copy(image[second:], "key-1")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}

	db, err = Open(path, 0600, &Options{Synchronous: SyncNone})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Put(name, []byte("key-3"), []byte("other-value")); !errors.Is(err, ErrInvalid) {
		t.Fatalf("put into a leaf with keys out of order: got error %v, want %v", err, ErrInvalid)
	}
}

// TestLeafImageWAL_RandomChangesRecover applies random changes to leaves that the image path changes, then recovers the WAL without a checkpoint.
// Same-size value changes write byte patches, other changes write entry patches, and a split writes entry operations for its left leaf.
// Both recovery modes must give the same keys and values as the model.
func TestLeafImageWAL_RandomChangesRecover(t *testing.T) {
	t.Parallel()
	name := []byte("bucket")
	seen := map[wal.RecordType]int{}
	for seed := range uint64(8) {
		random := rand.New(rand.NewPCG(seed, 1))
		path := filepath.Join(t.TempDir(), "database")
		// Small pages make many splits of leaves that already have a WAL image.
		writeEmptyDatabaseWithPageSize(t, path, 1024)
		db, err := Open(path, 0600, &Options{Synchronous: SyncNormal, CheckpointThresholdBytes: 1 << 30})
		if err != nil {
			t.Fatal(err)
		}
		createBucket(t, db, name)
		model := map[string][]byte{}
		key := func() []byte { return fmt.Appendf(nil, "key-%04d", random.IntN(1200)) }
		// value changes one byte of the current value, or makes a value of another size.
		value := func(key []byte) []byte {
			if old, ok := model[string(key)]; ok && random.IntN(2) == 0 {
				changed := bytes.Clone(old)
				changed[random.IntN(len(changed))]++
				return changed
			}
			return bytes.Repeat([]byte{byte('a' + random.IntN(26))}, 10+random.IntN(60))
		}
		var batch []KeyValue
		for range 400 {
			k := key()
			batch = append(batch, KeyValue{Key: k, Value: value(k)})
			model[string(k)] = batch[len(batch)-1].Value
		}
		if err := db.PutBatch(name, batch); err != nil {
			t.Fatal(err)
		}
		// After the checkpoint, the writes read the leaves from the main file, and the image path changes them.
		if err := db.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		for range 300 {
			switch random.IntN(4) {
			case 0:
				k := key()
				v := value(k)
				if err := db.Put(name, k, v); err != nil {
					t.Fatal(err)
				}
				model[string(k)] = v
			case 1:
				batch = batch[:0]
				for range 1 + random.IntN(20) {
					k := key()
					batch = append(batch, KeyValue{Key: k, Value: value(k)})
				}
				if err := db.PutBatch(name, batch); err != nil {
					t.Fatal(err)
				}
				for _, pair := range batch {
					model[string(pair.Key)] = pair.Value
				}
			case 2:
				k := key()
				if err := db.Delete(name, k); err != nil && !errors.Is(err, ErrKeyNotFound) {
					t.Fatal(err)
				}
				delete(model, string(k))
			case 3:
				changes := map[string][]byte{}
				if err := db.Update(func(tx *Tx) error {
					bucket, err := tx.Bucket(name)
					if err != nil {
						return err
					}
					for range 1 + random.IntN(5) {
						k := key()
						v := value(k)
						if err := bucket.Put(k, v); err != nil {
							return err
						}
						changes[string(k)] = v
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				for k, v := range changes {
					model[k] = v
				}
			}
		}
		records, err := db.wal.ReadRecords()
		if err != nil {
			t.Fatal(err)
		}
		for _, record := range records {
			seen[record.Header.Type]++
		}
		// Close the file handles without a checkpoint to test both recovery modes.
		if err := db.wal.Close(); err != nil {
			t.Fatal(err)
		}
		if err := db.main.UnmapAll(); err != nil {
			t.Fatal(err)
		}
		if err := db.main.File.Close(); err != nil {
			t.Fatal(err)
		}
		for _, readOnly := range []bool{true, false} {
			recovered, err := Open(path, 0600, &Options{ReadOnly: readOnly, Synchronous: SyncNormal})
			if err != nil {
				t.Fatalf("seed %d: open (read-only %t): %v", seed, readOnly, err)
			}
			got := map[string][]byte{}
			if err := recovered.View(func(tx *Tx) error {
				bucket, err := tx.Bucket(name)
				if err != nil {
					return err
				}
				cursor, err := bucket.Cursor()
				if err != nil {
					return err
				}
				for k, v, err := cursor.First(); k != nil || err != nil; k, v, err = cursor.Next() {
					if err != nil {
						return err
					}
					got[string(k)] = bytes.Clone(v)
				}
				return nil
			}); err != nil {
				t.Fatalf("seed %d: read (read-only %t): %v", seed, readOnly, err)
			}
			if len(got) != len(model) {
				t.Fatalf("seed %d: recovered %d keys, want %d", seed, len(got), len(model))
			}
			for k, want := range model {
				if !bytes.Equal(got[k], want) {
					t.Fatalf("seed %d: key %s: got %q, want %q", seed, k, got[k], want)
				}
			}
			if err := recovered.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
	if seen[wal.RecordTypeBytePatch] == 0 || seen[wal.RecordTypeEntryPatch] == 0 {
		t.Fatalf("record types: %v, want byte patches and entry patches", seen)
	}
}

// TestLeafImagePool_BatchReusesBuffersOfReplacedNodes runs the callbacks of one write batch on the same leaf.
// Each callback copies the leaf of the callback before it, so that node leaves the batch and its page buffer must go back to the pool.
// Each callback reads the values of the callback before it after the pool gave that buffer out again, so a reused buffer must not hold bytes that the batch still reads.
// A failed callback changes the leaf too, and the batch must keep the node of the last successful callback.
func TestLeafImagePool_BatchReusesBuffersOfReplacedNodes(t *testing.T) {
	t.Parallel()
	db, err := Open(filepath.Join(t.TempDir(), "database"), 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	const keys, callbacks, failed = 8, 6, 3
	name := []byte("bucket")
	createBucket(t, db, name)
	key := func(index int) []byte { return fmt.Appendf(nil, "key-%02d", index) }
	value := func(callback int) []byte { return bytes.Repeat([]byte{byte('a' + callback)}, 100) }
	if err := db.Update(func(tx *Tx) error {
		bucket := mustBucket(t, tx, name)
		for index := range keys {
			if err := bucket.Put(key(index), value(0)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	wantErr := errors.New("discard callback")
	pooled := make([]int, callbacks+1)
	requests := make([]*writeRequest, 0, callbacks)
	last := 0
	for callback := 1; callback <= callbacks; callback++ {
		previous := last
		if callback != failed {
			last = callback
		}
		requests = append(requests, &writeRequest{result: make(chan writeResult, 1), transaction: func(tx *Tx) error {
			pooled[callback] = len(db.imageBuffers)
			bucket := mustBucket(t, tx, name)
			for index := range keys {
				got, err := bucket.Get(key(index))
				if err != nil || !bytes.Equal(got, value(previous)) {
					return fmt.Errorf("callback %d read %q and error %v for key %d, want the value of callback %d", callback, got, err, index, previous)
				}
				if err := bucket.Put(key(index), value(callback)); err != nil {
					return err
				}
			}
			if callback == failed {
				return wantErr
			}
			return nil
		}})
	}
	db.operationMu.Lock()
	// An empty pool makes the count of returned buffers exact.
	db.imageBuffers = nil
	db.runWriteBatch(requests, false)
	db.operationMu.Unlock()
	for index, request := range requests {
		result := <-request.result
		if index+1 == failed {
			if !errors.Is(result.err, wantErr) {
				t.Fatalf("failed callback: got %v, want %v", result.err, wantErr)
			}
			continue
		}
		if result.err != nil {
			t.Fatalf("callback %d: %v", index+1, result.err)
		}
	}
	// A callback takes one buffer for its copy of the leaf and one buffer for each later change of that copy, which is one buffer for each key.
	// The buffers of the later changes come back when the callback returns, and the buffer of the replaced node comes back at the merge.
	// So a callback after two successful callbacks must find all of these buffers in the pool.
	for callback := failed + 2; callback <= callbacks; callback++ {
		if pooled[callback] != keys {
			t.Fatalf("callback %d found %d pooled buffers, want %d (per callback: %v)", callback, pooled[callback], keys, pooled[1:])
		}
	}
	for index := range keys {
		got, err := db.Get(name, key(index))
		if err != nil || !bytes.Equal(got, value(last)) {
			t.Fatalf("key %d: got %q and error %v, want the value of callback %d", index, got, err, last)
		}
	}
}
