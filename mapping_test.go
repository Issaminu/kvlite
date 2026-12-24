package kvlite

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/Issaminu/kvlite/internal/blackout/disk"
	"github.com/Issaminu/kvlite/internal/fileio"
)

func TestCheckpoint_ReturnsFreeTailPagesToOS(t *testing.T) {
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
			before, err := db.main.file.Stat()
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
			after, err := db.main.file.Stat()
			if err != nil {
				t.Fatal(err)
			}
			wantSize := int64(db.committedMeta().LastPage()+1) * db.committedMeta().PageSize()
			if after.Size() >= before.Size() || after.Size() != wantSize {
				t.Fatalf("file size: before=%d after=%d want=%d", before.Size(), after.Size(), wantSize)
			}
			if got := int64(len(db.main.mapping.Load().bytes())); got != wantSize {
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
	if got, want := len(db.main.mapping.Load().bytes()), int(info.Size()); got != want {
		t.Fatalf("mapped length: got %d, want %d", got, want)
	}
}

func TestCheckpoint_ReplacesTheMappingAfterTheMainFileGrows(t *testing.T) {
	path := filepath.Join(t.TempDir(), "database")
	db, err := Open(path, 0600, &Options{
		Synchronous:              SyncNone,
		CheckpointThresholdBytes: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	before := len(db.main.mapping.Load().bytes())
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

	info, err := db.main.file.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if len(db.main.mapping.Load().bytes()) <= before {
		t.Fatalf("mapped length did not grow: before=%d after=%d", before, len(db.main.mapping.Load().bytes()))
	}
	if got, want := len(db.main.mapping.Load().bytes()), int(info.Size()); got != want {
		t.Fatalf("mapped length after checkpoint: got %d, want %d", got, want)
	}
	if value, err := db.Get([]byte("bucket"), []byte{128}); err != nil || len(value) != 256 {
		t.Fatalf("Get after remap: value length=%d err=%v", len(value), err)
	}
}

func TestClose_UnmapsTheMainFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "database")
	db, err := Open(path, 0600, &Options{
		Synchronous:              SyncNone,
		CheckpointThresholdBytes: math.MaxUint64,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(db.main.mapping.Load().bytes()) == 0 {
		t.Fatal("Open did not map the main file")
	}

	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if db.main.mapping.Load() != nil {
		t.Fatalf("mapped bytes remain after Close: %d", len(db.main.mapping.Load().bytes()))
	}
}

func TestCheckpoint_PreservesChangedAndUnchangedMappedEntries(t *testing.T) {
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

func TestMapDirectFileRegionFallbackAndBounds(t *testing.T) {
	failure := errors.New("reserve failed")
	var calls []int
	view, backing, err := mapDirectFileRegion(nil, 97, func(_ *os.File, length int, writable bool) ([]byte, error) {
		calls = append(calls, length)
		if !writable {
			t.Fatal("WAL mapping did not request writes")
		}
		if length != 97 {
			return nil, failure
		}
		return make([]byte, length), nil
	})
	if err != nil || len(calls) != 2 || calls[0] != mappingReservationChunkSize || calls[1] != 97 || len(view) != 97 || cap(view) != 97 || len(backing) != 97 {
		t.Fatalf("reserve fallback: lengths=%v view=%d backing=%d error=%v", calls, len(view), len(backing), err)
	}
	for _, length := range []int{0, math.MaxInt} {
		calls = nil
		_, _, err := mapDirectFileRegion(nil, length, func(_ *os.File, size int, _ bool) ([]byte, error) { calls = append(calls, size); return nil, failure })
		if length == 0 {
			if !errors.Is(err, os.ErrInvalid) || len(calls) != 0 {
				t.Fatal("zero mapping reached the OS")
			}
		} else if !errors.Is(err, failure) || len(calls) != 1 || calls[0] != length {
			t.Fatal("large map length wrapped during rounding")
		}
	}
}

func TestMappedWALWriteLimit(t *testing.T) {
	if !systemMappingAllowsWrites {
		t.Skip("writable shared mappings are unavailable")
	}
	for _, size := range []int{1, mappedWALWriteLimit - 1, mappedWALWriteLimit, mappedWALWriteLimit + 1, 64 << 10} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			raw, err := os.Create(filepath.Join(t.TempDir(), "wal"))
			if err != nil {
				t.Fatal(err)
			}
			file := mapWALWrites(raw).(*mappedWALFile)
			defer file.Close()
			header := bytes.Repeat([]byte{0x31}, 20)
			if _, err = file.WriteAt(header, 0); err != nil {
				t.Fatal(err)
			}
			if len(file.backing) != 0 {
				t.Fatal("header write created a mapping")
			}
			data := bytes.Repeat([]byte{0xce}, size)
			if n, err := file.WriteAt(data, 20); err != nil || n != len(data) {
				t.Fatalf("write: %d, %v", n, err)
			}
			mapped := size <= mappedWALWriteLimit
			if (len(file.backing) != 0) != mapped {
				t.Fatalf("mapping selected=%t, want %t", len(file.backing) != 0, mapped)
			}
			info, err := file.Stat()
			if err != nil {
				t.Fatal(err)
			}
			wantSize := int64(20 + size)
			if mapped {
				wantSize = mappedWALGrowthSize
			}
			if info.Size() != wantSize {
				t.Fatalf("file length %d, want %d", info.Size(), wantSize)
			}
			got := make([]byte, 20+size)
			if _, err = file.ReadAt(got, 0); err != nil || !bytes.Equal(got, append(header, data...)) {
				t.Fatalf("readback: %v", err)
			}
			if err = file.Sync(); err != nil {
				t.Fatal(err)
			}
			if err = file.Truncate(0); err != nil {
				t.Fatal(err)
			}
			if len(file.backing) != 0 || file.fileSize != 0 {
				t.Fatal("truncate retained mapped bytes or an old file length")
			}
			if _, err = file.WriteAt(header, 0); err != nil {
				t.Fatal(err)
			}
			if _, err = file.WriteAt(data, 20); err != nil {
				t.Fatal(err)
			}
			if _, err = file.ReadAt(got, 0); err != nil || !bytes.Equal(got, append(header, data...)) {
				t.Fatalf("new generation: %v", err)
			}
			if err = file.Close(); err != nil {
				t.Fatal(err)
			}
			if len(file.backing) != 0 {
				t.Fatal("close retained the mapping")
			}
			if _, err = raw.Stat(); !errors.Is(err, os.ErrClosed) {
				t.Fatalf("file after close: %v", err)
			}
		})
	}
}

func TestMappedWALAlternatingWrites(t *testing.T) {
	if !systemMappingAllowsWrites {
		t.Skip("writable shared mappings are unavailable")
	}
	raw, err := os.Create(filepath.Join(t.TempDir(), "wal"))
	if err != nil {
		t.Fatal(err)
	}
	file := mapWALWrites(raw).(*mappedWALFile)
	defer file.Close()
	offset := int64(0)
	for _, size := range []int{20, 1024, 64 << 10, 4096, int(mappedWALGrowthSize) + 31, 2048} {
		data := bytes.Repeat([]byte{byte(offset)}, size)
		if n, err := file.WriteAt(data, offset); err != nil || n != size {
			t.Fatalf("write size %d: %d, %v", size, n, err)
		}
		got := make([]byte, size)
		if _, err = file.ReadAt(got, offset); err != nil || !bytes.Equal(got, data) {
			t.Fatalf("size %d: %v", size, err)
		}
		offset += int64(size)
	}
	if file.fileSize != 2*mappedWALGrowthSize {
		t.Fatalf("allocated length %d", file.fileSize)
	}
	before, err := file.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if n, err := file.WriteAt(nil, offset); err != nil || n != 0 {
		t.Fatalf("empty write: %d %v", n, err)
	}
	after, err := file.Stat()
	if err != nil || before.Size() != after.Size() {
		t.Fatalf("empty write changed file length: %v", err)
	}
	for _, off := range []int64{-1, math.MaxInt64} {
		if _, err = file.WriteAt([]byte("xx"), off); !errors.Is(err, os.ErrInvalid) {
			t.Fatalf("offset %d: %v", off, err)
		}
	}
}

func TestMappedWALMappingFailureUsesFileWrites(t *testing.T) {
	if !systemMappingAllowsWrites {
		t.Skip("writable shared mappings are unavailable")
	}
	path := filepath.Join(t.TempDir(), "wal")
	// A write-only descriptor supports WriteAt and file growth, but not a read/write mapping.
	raw, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	file := mapWALWrites(raw).(*mappedWALFile)
	defer file.Close()
	header := bytes.Repeat([]byte{0x31}, 20)
	if _, err = file.WriteAt(header, 0); err != nil {
		t.Fatal(err)
	}
	data := bytes.Repeat([]byte{0xce}, 256)
	if _, err = file.WriteAt(data, 20); err != nil {
		t.Fatal(err)
	}
	if !file.mappingFailed || len(file.backing) != 0 {
		t.Fatal("failed mapping did not select ordinary writes")
	}
	if _, err = file.WriteAt(data, 276); err != nil {
		t.Fatal(err)
	}
	reader, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	got := make([]byte, 512)
	if _, err = reader.ReadAt(got, 20); err != nil || !bytes.Equal(got, bytes.Repeat([]byte{0xce}, 512)) {
		t.Fatalf("fallback data: %v", err)
	}
}

func TestMappedWALTruncateFailureDropsCachedSize(t *testing.T) {
	if !systemMappingAllowsWrites {
		t.Skip("writable shared mappings are unavailable")
	}
	path := filepath.Join(t.TempDir(), "wal")
	if err := os.WriteFile(path, make([]byte, 4096), 0600); err != nil {
		t.Fatal(err)
	}
	raw, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	file := &mappedWALFile{File: raw, fileSize: 4096}
	if err = file.Truncate(0); err == nil {
		t.Fatal("truncate on a read-only descriptor succeeded")
	}
	if file.fileSize >= 0 {
		t.Fatal("failed truncate retained a cached length")
	}
	if err = raw.Close(); err != nil {
		t.Fatal(err)
	}
	// A failed truncate can have changed the file. Model that change before a retry.
	file.File, err = os.OpenFile(path, os.O_RDWR|os.O_TRUNC, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if _, err = file.WriteAt(make([]byte, 20), 0); err != nil {
		t.Fatal(err)
	}
	if _, err = file.WriteAt([]byte("new generation"), 20); err != nil {
		t.Fatal(err)
	}
	info, err := file.Stat()
	if err != nil || info.Size() != mappedWALGrowthSize {
		t.Fatalf("file length after retry: %v", err)
	}
}

func TestMappedWALUnmapFailureKeepsFileOpen(t *testing.T) {
	if !systemMappingAllowsWrites {
		t.Skip("writable shared mappings are unavailable")
	}
	raw, err := os.Create(filepath.Join(t.TempDir(), "wal"))
	if err != nil {
		t.Fatal(err)
	}
	file := mapWALWrites(raw).(*mappedWALFile)
	if _, err = file.WriteAt([]byte("mapped"), 20); err != nil {
		t.Fatal(err)
	}
	backing := file.backing
	defer func() { file.backing = backing; _ = file.Close() }()
	// Munmap requires the complete slice returned by Mmap.
	file.backing = backing[:len(backing)-1]
	if err = file.Close(); err == nil {
		t.Fatal("close accepted an incomplete mapping")
	}
	if _, err = raw.Stat(); err != nil {
		t.Fatalf("failed unmap closed the file: %v", err)
	}
	if err = file.Truncate(0); err == nil {
		t.Fatal("truncate accepted an incomplete mapping")
	}
	info, err := raw.Stat()
	if err != nil || info.Size() != mappedWALGrowthSize {
		t.Fatalf("failed unmap changed the file: %v", err)
	}
	file.backing = backing
	if err = file.Close(); err != nil {
		t.Fatal(err)
	}
	backing = nil
}

func TestMapWALWritesKeepsCustomFiles(t *testing.T) {
	raw, err := os.Create(filepath.Join(t.TempDir(), "wal"))
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	wrapped := struct{ fileio.File }{raw}
	if got := mapWALWrites(wrapped); got != wrapped {
		t.Fatal("custom file wrapper was bypassed")
	}
	if mapWALWrites(nil) != nil {
		t.Fatal("nil file changed")
	}
	if !systemMappingAllowsWrites && mapWALWrites(raw) != raw {
		t.Fatal("unsupported platform selected mapped writes")
	}
}

// TestMVCC_FileShrinkWaitsForOlderMapping keeps a reader on a mapping that covers free tail pages.
// The checkpoint must not truncate the main file under that mapping. The truncate runs after the reader ends.
func TestMVCC_FileShrinkWaitsForOlderMapping(t *testing.T) {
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
	fsys := disk.New(1, disk.Config{StaleMappings: true})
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
	if len(db.main.mapping.Load().bytes()) == 0 {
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

func TestMappedWALPreparesTheRangeAheadOfAppends(t *testing.T) {
	if !systemMappingAllowsWrites {
		t.Skip("writable shared mappings are unavailable")
	}
	raw, err := os.Create(filepath.Join(t.TempDir(), "wal"))
	if err != nil {
		t.Fatal(err)
	}
	file := mapWALWrites(raw).(*mappedWALFile)
	defer file.Close()
	record := bytes.Repeat([]byte{7}, 4096)
	// The test starts after a WAL file header, because a write at offset 0 does not use the mapping.
	const headerSize = 20
	offset := int64(headerSize)
	// Appends cross two populate boundaries; each crossing prepares the next part, and the bytes stay correct.
	for offset < 2*mappedWALPopulateSize+4096 {
		if _, err := file.WriteAt(record, offset); err != nil {
			t.Fatal(err)
		}
		end := offset + int64(len(record))
		if file.populatedEnd < end || file.populatedEnd > end+mappedWALPopulateSize {
			t.Fatalf("after an append that ends at %d, the prepared range ends at %d", end, file.populatedEnd)
		}
		if file.populatedEnd%mappedWALPopulateSize != 0 && file.populatedEnd != file.fileSize {
			t.Fatalf("prepared range end %d is not aligned", file.populatedEnd)
		}
		offset = end
	}
	got := make([]byte, len(record))
	if _, err := file.ReadAt(got, offset-int64(len(record))); err != nil || !bytes.Equal(got, record) {
		t.Fatalf("last record: %v", err)
	}
	// A truncate drops the pages, so the next append prepares the range again.
	if err := file.Truncate(0); err != nil {
		t.Fatal(err)
	}
	if file.populatedEnd != 0 {
		t.Fatalf("prepared range end after truncate: %d", file.populatedEnd)
	}
	if _, err := file.WriteAt(record, headerSize); err != nil {
		t.Fatal(err)
	}
	if file.populatedEnd != mappedWALPopulateSize {
		t.Fatalf("prepared range end after the first append of a new generation: %d", file.populatedEnd)
	}
}
