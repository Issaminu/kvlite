package engine

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/Issaminu/kvlite/internal/btree"
	"github.com/Issaminu/kvlite/internal/fileio"
	"github.com/Issaminu/kvlite/internal/freelist"
	"github.com/Issaminu/kvlite/internal/page"
	"github.com/Issaminu/kvlite/internal/wal"
)

// validatePageOwnership walks every tree page to test the bitmap against the tree.
// Normal Open checks only bitmap pages, so this test helper can find an incorrect bit on a child page.
func (db *DB) validatePageOwnership() error {
	return db.validatePageOwnershipWith(db.committedNode)
}

// validatePageOwnershipWith is validatePageOwnership with its own page reader.
func (db *DB) validatePageOwnershipWith(readNode func(page.ID) (*btree.MutableNode, error)) error {
	if db.committedAllocation() == nil || db.committedMeta() == nil {
		return ErrInvalid
	}

	visited := make(map[page.ID]struct{})
	pending := []page.ID{db.committedMeta().Root()}
	for len(pending) > 0 {
		last := len(pending) - 1
		pageID := pending[last]
		pending = pending[:last]
		if _, exists := visited[pageID]; exists {
			return fmt.Errorf("tree page %d has more than one owner: %w", pageID, ErrInvalid)
		}
		if !db.committedAllocation().Allocated(pageID) {
			return fmt.Errorf("allocation bitmap marks reachable page %d free: %w", pageID, ErrInvalid)
		}
		visited[pageID] = struct{}{}

		node, err := readNode(pageID)
		if err != nil {
			return err
		}
		for _, id := range overflowPagesForTest(node) {
			if _, exists := visited[id]; exists {
				return fmt.Errorf("continuation page %d has more than one owner: %w", id, ErrInvalid)
			}
			if !db.committedAllocation().Allocated(id) {
				return fmt.Errorf("reachable continuation page %d is free: %w", id, ErrInvalid)
			}
			visited[id] = struct{}{}
		}
		if !node.IsLeaf() {
			pending = append(pending, childrenForTest(node)...)
			continue
		}
		for index := 0; index < node.EntryCount(); index++ {
			entry := node.EntryAt(index)
			if entry.Flags()&btree.BucketLeafFlag == 0 {
				continue
			}
			rootPageID, err := page.DecodeID(entry.Value())
			if err != nil {
				return err
			}
			pending = append(pending, rootPageID)
		}
	}

	allocatedPages := db.committedAllocation().AllocatedPageCount()
	reservedPages := uint64(2 + db.committedAllocation().SegmentCount())
	if allocatedPages < reservedPages {
		return fmt.Errorf("allocation bitmap marks %d pages used, want at least %d: %w", allocatedPages, reservedPages, ErrInvalid)
	}
	if uint64(len(visited)) == allocatedPages-reservedPages {
		return nil
	}
	for pageID := freelist.FirstTreePageID; pageID <= db.committedMeta().LastPage(); pageID++ {
		if !db.committedAllocation().Allocated(pageID) || db.committedAllocation().IsSegmentPage(pageID) {
			continue
		}
		if _, reachable := visited[pageID]; !reachable {
			return fmt.Errorf("allocated tree page %d has no owner: %w", pageID, ErrInvalid)
		}
	}
	return fmt.Errorf("tree owns %d pages, allocation bitmap marks %d tree pages used: %w", len(visited), allocatedPages-reservedPages, ErrInvalid)
}

func TestReadAllocationBitmapReadsNewDatabase(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "database")
	db, err := Open(path, 0600, &Options{Synchronous: SyncNone})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	bitmap, err := db.readAllocationBitmap(db.committedMeta(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if bitmap.SegmentCount() != bitmap.SegmentsPerGroup() || bitmap.AllocatedPageCount() != uint64(page.AllocationSegmentPages(db.committedMeta().PageSize()))+3 {
		t.Fatalf("new database allocation: %d segments, %d used pages", bitmap.SegmentCount(), bitmap.AllocatedPageCount())
	}
	if bitmap.FirstFreeBit(0) != db.committedMeta().Root()+1 {
		t.Fatalf("first free bit: got %d, want %d", bitmap.FirstFreeBit(0), db.committedMeta().Root()+1)
	}
}

func TestReadAllocationBitmapReadsOnlySegmentPages(t *testing.T) {
	t.Parallel()
	const pageSize = int64(4096)
	file, err := os.Create(filepath.Join(t.TempDir(), "database"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	bitmap := freelist.NewBitmap(pageSize)
	bitmap.AddSegment()
	meta := page.NewMeta(pageSize)
	lastIndex := bitmap.SegmentCount() - 1
	meta.SetLastPage(bitmap.SegmentPageID(lastIndex))
	meta.RefreshChecksum()
	for index := range bitmap.SegmentCount() {
		pageID := bitmap.SegmentPageID(index)
		if _, err := file.WriteAt(bitmap.EncodeSegment(index), int64(pageID)*pageSize); err != nil {
			t.Fatal(err)
		}
	}
	db := &DB{main: fileio.MainFile{File: file}}
	loaded, err := db.readAllocationBitmap(meta, nil)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.SegmentCount() != 2*bitmap.SegmentsPerGroup() || !loaded.Allocated(meta.LastPage()) {
		t.Fatalf("loaded allocation: %d segments, last page %d allocated: %t", loaded.SegmentCount(), meta.LastPage(), loaded.Allocated(meta.LastPage()))
	}

	valid := bitmap.EncodeSegment(lastIndex)
	data := slices.Clone(valid)
	data[freelist.HeaderSize] ^= 1
	if _, err := file.WriteAt(data, int64(meta.LastPage())*pageSize); err != nil {
		t.Fatal(err)
	}
	if _, err := db.readAllocationBitmap(meta, nil); !errors.Is(err, ErrChecksum) {
		t.Fatalf("corrupt allocation page: got %v, want checksum error", err)
	}
	records := []wal.WALRecord{{Header: wal.RecordHeader{Type: wal.RecordTypeAllocation, PageID: meta.LastPage()}, Payload: valid}}
	if _, err := db.readAllocationBitmap(meta, records); err != nil {
		t.Fatalf("WAL allocation page did not replace damaged main page: %v", err)
	}
}

func TestReadAllocationBitmapRejectsMissingTail(t *testing.T) {
	t.Parallel()
	file, err := os.Create(filepath.Join(t.TempDir(), "database"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	meta := page.NewMeta(512)
	db := &DB{main: fileio.MainFile{File: file}}
	if _, err := db.readAllocationBitmap(meta, nil); !errors.Is(err, ErrInvalid) {
		t.Fatalf("missing allocation page: got %v, want invalid file error", err)
	}
}

func TestReadAllocationBitmapAcceptsCommittedWALTail(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "database")
	db, err := Open(path, 0600, &Options{Synchronous: SyncNormal})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	meta := page.NewMeta(db.committedMeta().PageSize())
	meta.SetLastPage(meta.Root() + 1)
	meta.RefreshChecksum()
	oldBitmap := freelist.NewBitmap(meta.PageSize())
	bitmap := freelist.NewBitmap(meta.PageSize())
	bitmap.MarkAllocated(meta.LastPage())
	records := []wal.WALRecord{
		{Header: wal.RecordHeader{Type: wal.RecordTypeAllocation, PageID: freelist.FirstSegmentID}, Payload: oldBitmap.EncodeSegment(0)},
		{Header: wal.RecordHeader{Type: wal.RecordTypeAllocation, PageID: freelist.FirstSegmentID}, Payload: bitmap.EncodeSegment(0)},
		{Header: wal.RecordHeader{Type: wal.RecordTypeNode, PageID: meta.LastPage()}},
	}
	loaded, err := db.readAllocationBitmap(meta, records)
	if err != nil {
		t.Fatal(err)
	}
	if !loaded.Allocated(meta.LastPage()) {
		t.Fatalf("WAL tail page %d is free", meta.LastPage())
	}
}

func TestAllocationBitmapSurvivesPutAndReopen(t *testing.T) {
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
			createBucket(t, db, []byte("bucket"))
			if err := db.Put([]byte("bucket"), []byte("key"), []byte("value")); err != nil {
				t.Fatal(err)
			}
			lastPage := db.committedMeta().LastPage()
			if !db.committedAllocation().Allocated(lastPage) {
				t.Fatalf("new page %d is not allocated", lastPage)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}

			reopened, err := Open(path, 0600, &Options{Synchronous: test.mode})
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			if !reopened.committedAllocation().Allocated(lastPage) {
				t.Fatalf("reopened page %d is not allocated", lastPage)
			}
			value, err := reopened.Get([]byte("bucket"), []byte("key"))
			if err != nil || !bytes.Equal(value, []byte("value")) {
				t.Fatalf("reopened value: got %q, error %v", value, err)
			}
		})
	}
}

func TestAllocationBitmapUsesCommittedWALOnReadOnlyOpen(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "database")
	db, err := Open(path, 0600, &Options{Synchronous: SyncNormal})
	if err != nil {
		t.Fatal(err)
	}
	createBucket(t, db, []byte("bucket"))
	if err := db.Put([]byte("bucket"), []byte("key"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	lastPage := db.committedMeta().LastPage()
	if _, found := db.index.PatchBase(freelist.FirstSegmentID); !found {
		t.Fatal("write did not put the allocation page in the WAL")
	}
	if err := db.main.UnmapAll(); err != nil {
		t.Fatal(err)
	}
	if err := db.closeFiles(); err != nil {
		t.Fatal(err)
	}

	readOnly, err := Open(path, 0600, &Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer readOnly.Close()
	if !readOnly.committedAllocation().Allocated(lastPage) {
		t.Fatalf("read-only open marks WAL page %d free", lastPage)
	}
	value, err := readOnly.Get([]byte("bucket"), []byte("key"))
	if err != nil || !bytes.Equal(value, []byte("value")) {
		t.Fatalf("read-only value: got %q, error %v", value, err)
	}
}

func TestOpenRejectsDamagedWALAllocationBeforeCheckpoint(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "database")
	db, err := Open(path, 0600, &Options{Synchronous: SyncNone})
	if err != nil {
		t.Fatal(err)
	}
	pageSize := db.committedMeta().PageSize()
	damaged := slices.Clone(db.committedAllocation().EncodeSegment(0))
	damaged[freelist.HeaderSize] ^= 1
	if err := db.persist(nil, []wal.AllocationRecord{{PageID: freelist.FirstSegmentID, Payload: damaged}}, nil); err != nil {
		t.Fatal(err)
	}
	if err := db.main.UnmapAll(); err != nil {
		t.Fatal(err)
	}
	if err := db.closeFiles(); err != nil {
		t.Fatal(err)
	}

	if _, err := Open(path, 0600, &Options{Synchronous: SyncNone}); !errors.Is(err, ErrChecksum) {
		t.Fatalf("open with damaged WAL allocation page: got %v, want checksum error", err)
	}
	if _, err := os.Stat(path + "-wal"); err != nil {
		t.Fatalf("failed open removed the WAL: %v", err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	mainPage := make([]byte, pageSize)
	if _, err := file.ReadAt(mainPage, int64(freelist.FirstSegmentID)*pageSize); err != nil {
		t.Fatal(err)
	}
	if err := freelist.VerifyPage(mainPage, pageSize, freelist.FirstSegmentID); err != nil {
		t.Fatalf("failed open damaged the main allocation page: %v", err)
	}
}

func TestDeleteReusesRetiredPageAfterReopen(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name string
		mode Sync
	}{{"SyncNone", SyncNone}, {"SyncNormal", SyncNormal}, {"SyncFull", SyncFull}} {
		t.Run(test.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "database")
			db, err := Open(path, 0600, &Options{Synchronous: test.mode})
			if err != nil {
				t.Fatal(err)
			}
			createBucket(t, db, []byte("data"))
			value := bytes.Repeat([]byte("v"), 300)
			if err := db.Update(func(tx *Tx) error {
				bucket, err := tx.Bucket([]byte("data"))
				if err != nil {
					return err
				}
				for key := byte(1); key <= 120; key++ {
					if err := bucket.Put([]byte{key}, value); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			createBucket(t, db, []byte("tail"))
			lastPage := db.committedMeta().LastPage()
			usedPages := db.committedAllocation().AllocatedPageCount()
			if err := db.Update(func(tx *Tx) error {
				bucket, err := tx.Bucket([]byte("data"))
				if err != nil {
					return err
				}
				for key := byte(1); key < 120; key++ {
					if err := bucket.Delete([]byte{key}); err != nil {
						return err
					}
				}
				return errDiscardTx
			}); !errors.Is(err, errDiscardTx) {
				t.Fatalf("rolled-back page retirement: got %v, want callback error", err)
			}
			if got := db.committedAllocation().AllocatedPageCount(); got != usedPages {
				t.Fatalf("used pages after rollback: got %d, want %d", got, usedPages)
			}
			if valueAfterRollback, err := db.Get([]byte("data"), []byte{1}); err != nil || !bytes.Equal(valueAfterRollback, value) {
				t.Fatalf("value after rollback: got %q, error %v", valueAfterRollback, err)
			}

			if err := db.Delete([]byte("data"), []byte{1}); err != nil {
				t.Fatal(err)
			}
			if err := db.Update(func(tx *Tx) error {
				bucket, err := tx.Bucket([]byte("data"))
				if err != nil {
					return err
				}
				for key := byte(2); key < 120; key++ {
					if err := bucket.Delete([]byte{key}); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if test.mode == SyncNormal {
				if db.index.Len() == 0 {
					t.Fatal("delete did not leave committed WAL pages for recovery")
				}
				if err := db.main.UnmapAll(); err != nil {
					t.Fatal(err)
				}
				if err := db.closeFiles(); err != nil {
					t.Fatal(err)
				}
				readOnly, err := Open(path, 0600, &Options{ReadOnly: true})
				if err != nil {
					t.Fatal(err)
				}
				if _, err := readOnly.Get([]byte("data"), []byte{1}); !errors.Is(err, ErrKeyNotFound) {
					t.Fatalf("deleted key after read-only WAL recovery: %v", err)
				}
				if err := readOnly.Close(); err != nil {
					t.Fatal(err)
				}
				db, err = Open(path, 0600, &Options{Synchronous: test.mode})
				if err != nil {
					t.Fatal(err)
				}
			}

			var freePage page.ID
			for pageID := freelist.FirstTreePageID; pageID <= lastPage; pageID++ {
				if !db.committedAllocation().Allocated(pageID) {
					freePage = pageID
					break
				}
			}
			if freePage == 0 {
				t.Fatal("delete did not retire an interior page")
			}
			if err := db.Update(func(tx *Tx) error {
				bucket, err := tx.CreateBucket([]byte("reuse"))
				if err != nil {
					return err
				}
				if got := testBucketRoot(t, bucket).PageID(); got != freePage {
					return fmt.Errorf("reused page: got %d, want %d", got, freePage)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if got := db.committedMeta().LastPage(); got != lastPage {
				t.Fatalf("last page after reuse: got %d, want %d", got, lastPage)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}

			reopened, err := Open(path, 0600, &Options{Synchronous: test.mode})
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			got, err := reopened.Get([]byte("data"), []byte{120})
			if err != nil || !bytes.Equal(got, value) {
				t.Fatalf("remaining value: got %q, error %v", got, err)
			}
			if err := reopened.View(func(tx *Tx) error {
				_, err := tx.Bucket([]byte("reuse"))
				return err
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestDeleteAPIContracts(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "database")
	db, err := Open(path, 0600, &Options{Synchronous: SyncNone})
	if err != nil {
		t.Fatal(err)
	}
	createBucket(t, db, []byte("parent"))
	if err := db.Put([]byte("parent"), []byte("key"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	walBytes := db.wal.Stats().TotalBytesWritten
	if err := db.Delete([]byte("parent"), []byte("absent")); err != nil {
		t.Fatalf("missing key: %v", err)
	}
	if got := db.wal.Stats().TotalBytesWritten; got != walBytes {
		t.Fatalf("missing-key delete wrote %d WAL bytes", got-walBytes)
	}
	if err := db.Delete([]byte("missing"), []byte("key")); !errors.Is(err, ErrBucketNotFound) {
		t.Fatalf("missing bucket: got %v, want ErrBucketNotFound", err)
	}
	if err := db.Delete([]byte("parent"), nil); !errors.Is(err, ErrKeyRequired) {
		t.Fatalf("empty key: got %v, want ErrKeyRequired", err)
	}
	if err := db.Delete([]byte("parent"), make([]byte, MaxKeySize+1)); !errors.Is(err, ErrKeyTooLarge) {
		t.Fatalf("large key: got %v, want ErrKeyTooLarge", err)
	}
	if err := db.View(func(tx *Tx) error {
		bucket, err := tx.Bucket([]byte("parent"))
		if err != nil {
			return err
		}
		if err := bucket.Delete([]byte("key")); !errors.Is(err, ErrTxNotWritable) {
			t.Fatalf("read-only transaction delete: got %v, want ErrTxNotWritable", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var closedBucket *Bucket
	if err := db.Update(func(tx *Tx) error {
		var err error
		closedBucket, err = tx.Bucket([]byte("parent"))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := closedBucket.Delete([]byte("key")); !errors.Is(err, ErrTxClosed) {
		t.Fatalf("closed transaction delete: got %v, want ErrTxClosed", err)
	}
	if err := db.Update(func(tx *Tx) error {
		parent, err := tx.Bucket([]byte("parent"))
		if err != nil {
			return err
		}
		_, err = parent.CreateBucket([]byte("child"))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Delete([]byte("parent"), []byte("child")); !errors.Is(err, ErrIncompatibleValue) {
		t.Fatalf("nested bucket key: got %v, want ErrIncompatibleValue", err)
	}
	if err := db.Update(func(tx *Tx) error {
		parent, err := tx.Bucket([]byte("parent"))
		if err != nil {
			return err
		}
		if err := parent.Delete([]byte("key")); err != nil {
			return err
		}
		return errDiscardTx
	}); !errors.Is(err, errDiscardTx) {
		t.Fatalf("rolled-back delete: got %v, want callback error", err)
	}
	if value, err := db.Get([]byte("parent"), []byte("key")); err != nil || !bytes.Equal(value, []byte("value")) {
		t.Fatalf("value after rollback: got %q, error %v", value, err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	readOnly, err := Open(path, 0600, &Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer readOnly.Close()
	if err := readOnly.Delete([]byte("parent"), []byte("key")); !errors.Is(err, ErrDatabaseReadOnly) {
		t.Fatalf("read-only delete: got %v, want ErrDatabaseReadOnly", err)
	}
}

func TestAllocationStatsCountCommittedDeleteAndReuse(t *testing.T) {
	t.Parallel()
	db, err := openDB(filepath.Join(t.TempDir(), "database"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	const count = 256
	for index := range count {
		if err := db.Put(testBucketName, fmt.Appendf(nil, "old-%04d", index), bytes.Repeat([]byte("v"), 512)); err != nil {
			t.Fatal(err)
		}
	}
	before, err := db.Stats()
	if err != nil {
		t.Fatal(err)
	}
	// An interior range guarantees reusable pages independently of leaf fill policy.
	wantErr := errors.New("discard delete")
	err = db.Update(func(tx *Tx) error {
		bucket, err := tx.Bucket(testBucketName)
		if err != nil {
			return err
		}
		for index := count / 4; index < 3*count/4; index++ {
			if err := bucket.Delete(fmt.Appendf(nil, "old-%04d", index)); err != nil {
				return err
			}
		}
		return wantErr
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("discarded delete: got %v, want %v", err, wantErr)
	}
	afterRollback, err := db.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if afterRollback.PagesRetired != before.PagesRetired || afterRollback.PagesReused != before.PagesReused || afterRollback.TailPagesReclaimed != before.TailPagesReclaimed {
		t.Fatalf("rollback changed page work: before %+v, after %+v", before, afterRollback)
	}
	if err := db.Update(func(tx *Tx) error {
		bucket, err := tx.Bucket(testBucketName)
		if err != nil {
			return err
		}
		for index := count / 4; index < 3*count/4; index++ {
			if err := bucket.Delete(fmt.Appendf(nil, "old-%04d", index)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	afterDelete, err := db.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if afterDelete.PagesRetired <= before.PagesRetired || afterDelete.ReusablePageCount == 0 {
		t.Fatalf("delete did not free pages: %+v", afterDelete)
	}
	for index := range count / 2 {
		if err := db.Put(testBucketName, fmt.Appendf(nil, "new-%04d", index), bytes.Repeat([]byte("n"), 512)); err != nil {
			t.Fatal(err)
		}
	}
	afterReuse, err := db.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if afterReuse.PagesReused <= afterDelete.PagesReused {
		t.Fatalf("new keys did not reuse free pages: %+v", afterReuse)
	}
}

func TestDeleteRemovesRetiredTreePagesFromWAL(t *testing.T) {
	t.Parallel()
	for _, checkpointBeforeDelete := range []bool{true, false} {
		name := "older WAL pages"
		if checkpointBeforeDelete {
			name = "checkpointed pages"
		}
		t.Run(name, func(t *testing.T) {
			db, err := openDB(filepath.Join(t.TempDir(), "database"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := db.Close(); err != nil {
					t.Errorf("close database: %v", err)
				}
			})
			db.wal.SetCheckpointThresholdBytes(math.MaxUint64)

			const entryCount = 256
			value := bytes.Repeat([]byte("v"), 512)
			for index := range entryCount {
				if err := db.Put(testBucketName, fmt.Appendf(nil, "key-%04d", index), value); err != nil {
					t.Fatal(err)
				}
			}
			if checkpointBeforeDelete {
				if err := db.checkpointWAL(); err != nil {
					t.Fatal(err)
				}
			}
			before, err := db.Stats()
			if err != nil {
				t.Fatal(err)
			}
			if err := db.Update(func(tx *Tx) error {
				bucket, err := tx.Bucket(testBucketName)
				if err != nil {
					return err
				}
				for index := range entryCount {
					if err := bucket.Delete(fmt.Appendf(nil, "key-%04d", index)); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			after, err := db.Stats()
			if err != nil {
				t.Fatal(err)
			}
			if after.PagesRetired <= before.PagesRetired {
				t.Fatal("delete did not retire a tree page")
			}
			for pageID, record := range db.index.CommittedRecords() {
				if record.Header.Type == wal.RecordTypeNode && !db.committedAllocation().Allocated(pageID) {
					t.Fatalf("WAL kept retired tree page %d", pageID)
				}
			}
		})
	}
}

func TestCheckRejectsReachablePageMarkedFree(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "database")
	db, err := openDB(path)
	if err != nil {
		t.Fatal(err)
	}
	for index := range 256 {
		if err := db.Put(testBucketName, fmt.Appendf(nil, "key-%04d", index), bytes.Repeat([]byte("v"), 256)); err != nil {
			t.Fatal(err)
		}
	}
	var childPageID page.ID
	if err := db.Update(func(tx *Tx) error {
		bucket, err := tx.Bucket(testBucketName)
		if err != nil {
			return err
		}
		if testBucketRoot(t, bucket).IsLeaf() {
			return errors.New("test bucket did not split")
		}
		childPageID = testBucketRoot(t, bucket).ChildAt(0)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.validatePageOwnership(); err != nil {
		t.Fatalf("check valid database: %v", err)
	}
	pageSize := db.committedMeta().PageSize()
	pagesPerSegment := db.committedAllocation().PagesPerSegment()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	segment := make([]byte, pageSize)
	if _, err := file.ReadAt(segment, int64(freelist.FirstSegmentID)*pageSize); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	freelist.ClearBit(segment[freelist.HeaderSize:], childPageID%pagesPerSegment)
	freelist.SealPage(segment)
	if _, err := file.WriteAt(segment, int64(freelist.FirstSegmentID)*pageSize); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}

	readOnly, err := Open(path, 0600, &Options{ReadOnly: true})
	if err != nil {
		t.Fatalf("open with checksum-valid bitmap: %v", err)
	}
	defer readOnly.Close()
	if err := readOnly.validatePageOwnership(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("check reachable page marked free: got %v, want ErrInvalid", err)
	}
}

func TestCheckRejectsAllocatedPageWithoutOwner(t *testing.T) {
	t.Parallel()
	db, err := openDB(filepath.Join(t.TempDir(), "database"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	const entryCount = 512
	value := bytes.Repeat([]byte("v"), 256)
	for index := range entryCount {
		if err := db.Put(testBucketName, fmt.Appendf(nil, "key-%04d", index), value); err != nil {
			t.Fatal(err)
		}
	}
	// An interior range guarantees reusable pages independently of leaf fill policy.
	if err := db.Update(func(tx *Tx) error {
		bucket, err := tx.Bucket(testBucketName)
		if err != nil {
			return err
		}
		for index := entryCount / 4; index < 3*entryCount/4; index++ {
			if err := bucket.Delete(fmt.Appendf(nil, "key-%04d", index)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.validatePageOwnership(); err != nil {
		t.Fatalf("check valid database: %v", err)
	}

	for pageID := freelist.FirstTreePageID; pageID <= db.committedMeta().LastPage(); pageID++ {
		if db.committedAllocation().Allocated(pageID) || db.committedAllocation().IsSegmentPage(pageID) {
			continue
		}
		db.committedAllocation().MarkAllocated(pageID)
		if err := db.validatePageOwnership(); !errors.Is(err, ErrInvalid) {
			t.Fatalf("check page %d with no owner: got %v, want ErrInvalid", pageID, err)
		}
		return
	}
	t.Fatal("delete did not leave an interior free page")
}

func TestAllocationReopensAndReusesPageFromSecondSegment(t *testing.T) {
	t.Parallel()
	const pageSize int64 = 4096
	path := filepath.Join(t.TempDir(), "database")
	bitmap := freelist.NewBitmap(pageSize)
	// Fill the first segment in a sparse file. This avoids writing thousands of tree pages.
	seg0 := bitmap.SegmentData(0)[freelist.HeaderSize:]
	for index := range seg0 {
		seg0[index] = 0xff
	}
	// The next logical frame is in the same physical bitmap group.
	secondPage := bitmap.PagesPerSegment()
	highPage := secondPage + 1
	// Keep a used page after secondPage so that secondPage is an interior free page.
	bitmap.MarkAllocated(highPage)

	meta := page.NewMeta(pageSize)
	meta.SetLastPage(highPage)
	meta.RefreshChecksum()
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0600)
	if err != nil {
		t.Fatal(err)
	}
	for _, offset := range []int64{0, pageSize} {
		if _, err := file.WriteAt(page.EncodeMeta(meta), offset); err != nil {
			_ = file.Close()
			t.Fatal(err)
		}
	}
	for index := range bitmap.SegmentCount() {
		pageID := bitmap.SegmentPageID(index)
		if _, err := file.WriteAt(bitmap.EncodeSegment(index), int64(pageID)*pageSize); err != nil {
			_ = file.Close()
			t.Fatal(err)
		}
	}
	root := btree.NewLeafNode(meta.Root())
	if _, err := file.WriteAt(nodeSpanForTest(root, pageSize, false), int64(meta.Root())*pageSize); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := file.Truncate(int64(highPage+1) * pageSize); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}

	db, err := Open(path, 0600, &Options{Synchronous: SyncNone})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *Tx) error {
		bucket, err := tx.CreateBucket([]byte("second-segment"))
		if err != nil {
			return err
		}
		if got := testBucketRoot(t, bucket).PageID(); got != secondPage {
			return fmt.Errorf("bucket root page: got %d, want %d", got, secondPage)
		}
		return bucket.Put([]byte("key"), []byte("value"))
	}); err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	stats, err := db.Stats()
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	if stats.PagesReused != 1 {
		_ = db.Close()
		t.Fatalf("reused pages: got %d, want 1", stats.PagesReused)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	readOnly, err := Open(path, 0600, &Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer readOnly.Close()
	value, err := readOnly.Get([]byte("second-segment"), []byte("key"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(value, []byte("value")) {
		t.Fatalf("reopened value: got %q, want value", value)
	}
}

func TestDeleteWALFailureKeepsTreeAndAllocationState(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "database")
	db, err := Open(path, 0600, &Options{Synchronous: SyncFull})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		db.wal.SetSyncFileForTesting(nil)
		if err := db.Close(); err != nil {
			t.Errorf("close database: %v", err)
		}
	})
	createBucket(t, db, testBucketName)
	const entryCount = 128
	value := bytes.Repeat([]byte("v"), 256)
	for index := range entryCount {
		if err := db.Put(testBucketName, fmt.Appendf(nil, "key-%04d", index), value); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.checkpointWAL(); err != nil {
		t.Fatal(err)
	}
	allocationBefore := slices.Clone(db.committedAllocation().EncodeSegment(0))
	lastPageBefore := db.committedMeta().LastPage()
	wantErr := errors.New("WAL sync failed")
	db.wal.SetSyncFileForTesting(func() error { return wantErr })
	err = db.Update(func(tx *Tx) error {
		bucket, err := tx.Bucket(testBucketName)
		if err != nil {
			return err
		}
		for index := range entryCount {
			if err := bucket.Delete(fmt.Appendf(nil, "key-%04d", index)); err != nil {
				return err
			}
		}
		return nil
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("delete commit: got %v, want %v", err, wantErr)
	}
	db.wal.SetSyncFileForTesting(nil)
	if !bytes.Equal(db.committedAllocation().EncodeSegment(0), allocationBefore) {
		t.Fatal("failed delete commit changed allocation state")
	}
	if db.committedMeta().LastPage() != lastPageBefore {
		t.Fatalf("last page after failed delete: got %d, want %d", db.committedMeta().LastPage(), lastPageBefore)
	}
	db = reopenAfterWALWriteFailure(t, db, path, &Options{Synchronous: SyncFull})
	for index := range entryCount {
		if _, err := db.Get(testBucketName, fmt.Appendf(nil, "key-%04d", index)); err != nil {
			t.Fatalf("read key %d after failed delete: %v", index, err)
		}
	}
}

func TestOpenRejectsCorruptAllocationSegment(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "database")
	db, err := Open(path, 0600, &Options{Synchronous: SyncNormal})
	if err != nil {
		t.Fatal(err)
	}
	pageSize := db.committedMeta().PageSize()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	offset := int64(freelist.FirstSegmentID)*pageSize + pageSize - 1
	if _, err := file.WriteAt([]byte{0xff}, offset); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}

	opened, err := Open(path, 0600, &Options{Synchronous: SyncNormal})
	if opened != nil {
		_ = opened.Close()
		t.Fatal("Open accepted a damaged allocation page")
	}
	if !errors.Is(err, ErrChecksum) {
		t.Fatalf("Open error: got %v, want ErrChecksum", err)
	}
}

func TestOpenRejectsLastPageBeyondFileAndWAL(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "database")
	db, err := Open(path, 0600, &Options{Synchronous: SyncNone})
	if err != nil {
		t.Fatal(err)
	}
	pageSize := db.committedMeta().PageSize()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	meta := page.NewMeta(pageSize)
	meta.SetLastPage(^page.ID(0))
	meta.RefreshChecksum()
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, offset := range []int64{0, pageSize} {
		if _, err := file.WriteAt(page.EncodeMeta(meta), offset); err != nil {
			_ = file.Close()
			t.Fatal(err)
		}
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}

	opened, err := Open(path, 0600, &Options{ReadOnly: true})
	if opened != nil {
		_ = opened.Close()
		t.Fatal("Open accepted an unavailable last page")
	}
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("Open error: got %v, want ErrInvalid", err)
	}
}

func TestBucketDeleteIsVisibleInsideTransactionAndAfterCommit(t *testing.T) {
	t.Parallel()
	db, err := openDB(filepath.Join(t.TempDir(), "database"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Update(func(tx *Tx) error {
		bucket, err := tx.Bucket(testBucketName)
		if err != nil {
			return err
		}
		if err := bucket.Put([]byte("key"), []byte("value")); err != nil {
			return err
		}
		if err := bucket.Delete([]byte("key")); err != nil {
			return err
		}
		if _, err := bucket.Get([]byte("key")); !errors.Is(err, ErrKeyNotFound) {
			t.Fatalf("read after delete in transaction: got %v, want ErrKeyNotFound", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Get(testBucketName, []byte("key")); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("read after commit: got %v, want ErrKeyNotFound", err)
	}
}

func TestNativeUnchangedSpansStillFinalizeRetirement(t *testing.T) {
	t.Parallel()
	db := OpenMemory()
	defer db.Close()
	var retired page.ID
	if err := db.Update(func(tx *Tx) error {
		data, err := tx.CreateBucket([]byte("data"))
		if err != nil {
			return err
		}
		if err := data.Put([]byte("key"), []byte("old")); err != nil {
			return err
		}
		temporary, err := tx.CreateBucket([]byte("temporary"))
		if err != nil {
			return err
		}
		retired = testBucketRoot(t, temporary).PageID()
		_, err = tx.CreateBucket([]byte("tail"))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	last, root := db.committedMeta().LastPage(), db.committedMeta().Root()
	if err := db.Update(func(tx *Tx) error {
		if err := tx.DeleteBucket([]byte("temporary")); err != nil {
			return err
		}
		data, err := tx.Bucket([]byte("data"))
		if err != nil {
			return err
		}
		return data.Put([]byte("key"), []byte("new"))
	}); err != nil {
		t.Fatal(err)
	}
	if db.committedAllocation().Allocated(retired) || db.committedMeta().LastPage() != last || db.committedMeta().Root() != root {
		t.Fatal("unchanged-span commit lost retirement or moved the live tail")
	}
	got, err := db.Get([]byte("data"), []byte("key"))
	if err != nil || string(got) != "new" {
		t.Fatalf("updated value=%q error=%v", got, err)
	}
	if err := db.validatePageOwnership(); err != nil {
		t.Fatal(err)
	}
}

func TestNativeNodeSpanRepairsNestedRootAndKeepsRollbackPrivate(t *testing.T) {
	t.Parallel()
	db := OpenMemory()
	defer db.Close()
	var oldHead page.ID
	if err := db.Update(func(tx *Tx) error {
		parent, err := tx.CreateBucket([]byte("parent"))
		if err != nil {
			return err
		}
		child, err := parent.CreateBucket([]byte("child"))
		if err != nil {
			return err
		}
		oldHead = testBucketRoot(t, child).PageID()
		if err := child.Put([]byte("key"), []byte("old")); err != nil {
			return err
		}
		_, err = tx.CreateBucket([]byte("blocker"))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if !db.committedAllocation().Allocated(oldHead + 1) {
		t.Fatal("fixture did not block in-place growth")
	}
	original := memoryNode(db, oldHead)
	value := bytes.Repeat([]byte{'v'}, int(db.committedMeta().PageSize())*2)
	change := func(tx *Tx) error {
		parent, err := tx.Bucket([]byte("parent"))
		if err != nil {
			return err
		}
		child, err := parent.Bucket([]byte("child"))
		if err != nil {
			return err
		}
		return child.Put([]byte("key"), value)
	}
	failure := errors.New("callback rollback")
	if err := db.Update(func(tx *Tx) error {
		if err := change(tx); err != nil {
			return err
		}
		return failure
	}); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	if original.PageID() != oldHead || string(original.EntryAt(0).Value()) != "old" {
		t.Fatal("failed callback changed committed node")
	}
	if err := db.Update(change); err != nil {
		t.Fatal(err)
	}
	if original.PageID() != oldHead || string(original.EntryAt(0).Value()) != "old" {
		t.Fatal("relocation changed the original node")
	}
	if db.committedAllocation().Allocated(oldHead) {
		t.Fatal("old span stayed allocated")
	}
	if err := db.View(func(tx *Tx) error {
		parent, err := tx.Bucket([]byte("parent"))
		if err != nil {
			return err
		}
		child, err := parent.Bucket([]byte("child"))
		if err != nil {
			return err
		}
		if err := testLoadRoot(child); err != nil {
			return err
		}
		if testBucketRoot(t, child).PageID() == oldHead {
			return errors.New("nested root pointer was not repaired")
		}
		if testBucketRoot(t, child).StoragePageCount() != nodePageCountForTest(testBucketRoot(t, child), tx.meta.PageSize()) {
			return errors.New("node span count differs")
		}
		got, err := child.Get([]byte("key"))
		if err != nil {
			return err
		}
		if !bytes.Equal(got, value) {
			return errors.New("relocated value differs")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.validatePageOwnership(); err != nil {
		t.Fatal(err)
	}
}

func TestNativeNodeSpanMovesCatalogRoot(t *testing.T) {
	t.Parallel()
	db := OpenMemory()
	defer db.Close()
	oldRoot := memoryNode(db, db.committedMeta().Root())
	name := bytes.Repeat([]byte{'n'}, btree.MaxKeySize)
	if err := db.Update(func(tx *Tx) error { _, err := tx.CreateBucket(name); return err }); err != nil {
		t.Fatal(err)
	}
	if db.committedMeta().Root() == oldRoot.PageID() {
		t.Fatal("catalog relocation did not publish its metadata root")
	}
	if oldRoot.PageID() != freelist.FirstSegmentID+page.AllocationSegmentPages(db.committedMeta().PageSize()) || oldRoot.EntryCount() != 0 {
		t.Fatal("catalog relocation changed the committed original")
	}
	if err := db.View(func(tx *Tx) error { _, err := tx.Bucket(name); return err }); err != nil {
		t.Fatal(err)
	}
	if err := db.validatePageOwnership(); err != nil {
		t.Fatal(err)
	}
}

func TestNativeNodeSpanBatchParentsStayPrivate(t *testing.T) {
	t.Parallel()
	db := OpenMemory()
	defer db.Close()
	if err := db.Update(func(tx *Tx) error {
		bucket, err := tx.CreateBucket([]byte("data"))
		if err != nil {
			return err
		}
		if err := bucket.Put([]byte("key"), []byte("old")); err != nil {
			return err
		}
		_, err = tx.CreateBucket([]byte("blocker"))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	first := newWriteTx(db, writeBatchState{meta: db.committedMeta()})
	bucket, err := first.Bucket([]byte("data"))
	if err != nil {
		t.Fatal(err)
	}
	oldHead := testBucketRoot(t, bucket).PageID()
	value := bytes.Repeat([]byte{'a'}, int(db.committedMeta().PageSize())*2)
	if err := bucket.Put([]byte("key"), value); err != nil {
		t.Fatal(err)
	}
	second := newWriteTx(db, writeBatchState{meta: first.meta, dirty: first.store.dirty, allocation: first.allocation, tree: first.tree})
	other, err := second.Bucket([]byte("data"))
	if err != nil {
		t.Fatal(err)
	}
	if err := other.Put([]byte("key"), bytes.Repeat([]byte{'b'}, len(value))); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(first.store.dirty[oldHead].EntryAt(0).Value(), value) {
		t.Fatal("later failed callback changed an earlier image")
	}
	prepared := newCommitTx(db, writeBatchState{meta: first.meta, dirty: first.store.dirty, allocation: first.allocation, tree: first.tree})
	if err := prepared.prepareCommit(); err != nil {
		t.Fatal(err)
	}
	probe := newWriteTx(db, writeBatchState{meta: prepared.meta, dirty: prepared.store.dirty, allocation: prepared.allocation, tree: prepared.tree})
	gotBucket, err := probe.Bucket([]byte("data"))
	if err != nil {
		t.Fatal(err)
	}
	got, err := gotBucket.Get([]byte("key"))
	if err != nil || !bytes.Equal(got, value) {
		t.Fatalf("prepared batch lost its parent reference: %v", err)
	}
	if testBucketRoot(t, gotBucket).PageID() == oldHead {
		t.Fatal("fixture did not relocate the bucket root")
	}
	if head, tail := prepared.store.dirty[testBucketRoot(t, gotBucket).PageID()].UnchangedEntries(); head != 0 || tail != 0 {
		t.Fatal("relocated node kept unchanged entry hints")
	}
	if string(memoryNode(db, oldHead).EntryAt(0).Value()) != "old" {
		t.Fatal("batch preparation changed committed state")
	}
}

func TestNativeNodeSpanRepairsUnchangedBranch(t *testing.T) {
	t.Parallel()
	db := OpenMemory()
	defer db.Close()
	if err := db.Update(func(tx *Tx) error {
		bucket, err := tx.CreateBucket([]byte("data"))
		if err != nil {
			return err
		}
		for index := range 12 {
			if err := bucket.Put(fmt.Appendf(nil, "%03d", index), bytes.Repeat([]byte{'s'}, int(tx.meta.PageSize())/2)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var oldHead page.ID
	var branch *btree.MutableNode
	if err := db.View(func(tx *Tx) error {
		bucket, err := tx.Bucket([]byte("data"))
		if err != nil {
			return err
		}
		if err := testLoadRoot(bucket); err != nil {
			return err
		}
		branch = testBucketRoot(t, bucket)
		if branch.IsLeaf() {
			return errors.New("fixture has no branch")
		}
		oldHead = branch.ChildAt(0)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !db.committedAllocation().Allocated(oldHead + 1) {
		t.Fatal("fixture did not block the leaf span")
	}
	value := bytes.Repeat([]byte{'g'}, int(db.committedMeta().PageSize())*2)
	if err := db.Put([]byte("data"), []byte("000"), value); err != nil {
		t.Fatal(err)
	}
	if branch.ChildAt(0) != oldHead {
		t.Fatal("repair changed a committed branch")
	}
	got, err := db.Get([]byte("data"), []byte("000"))
	if err != nil || !bytes.Equal(got, value) {
		t.Fatalf("branch child after move: %v", err)
	}
	if db.committedAllocation().Allocated(oldHead) {
		t.Fatal("moved leaf head remained allocated")
	}
	if err := db.validatePageOwnership(); err != nil {
		t.Fatal(err)
	}
}

func TestNativeNodeSpanGrowsAndShrinksInPlace(t *testing.T) {
	t.Parallel()
	db := OpenMemory()
	defer db.Close()
	name, key := []byte("data"), []byte("key")
	if err := db.Update(func(tx *Tx) error {
		bucket, err := tx.CreateBucket(name)
		if err != nil {
			return err
		}
		return bucket.Put(key, []byte("old"))
	}); err != nil {
		t.Fatal(err)
	}
	var head page.ID
	if err := db.View(func(tx *Tx) error {
		bucket, err := tx.Bucket(name)
		if err != nil {
			return err
		}
		if err := testLoadRoot(bucket); err != nil {
			return err
		}
		head = testBucketRoot(t, bucket).PageID()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	original := memoryNode(db, head)
	const extraPages = 130
	grown := bytes.Repeat([]byte("v"), int(db.committedMeta().PageSize())*extraPages)
	if err := db.Put(name, key, grown); err != nil {
		t.Fatal(err)
	}
	node := memoryNode(db, head)
	if node == nil || node.StoragePageCount() != extraPages+1 || db.committedMeta().LastPage() != head+extraPages {
		t.Fatal("growth did not extend the existing span")
	}
	if string(original.EntryAt(0).Value()) != "old" || original.StoragePageCount() != 1 {
		t.Fatal("growth changed the committed original")
	}
	for offset := page.ID(0); offset <= extraPages; offset++ {
		if !db.committedAllocation().Allocated(head + offset) {
			t.Fatal("grown span contains a free page")
		}
	}
	retiredBefore := db.stats.PagesRetired
	if err := db.Put(name, key, []byte("small")); err != nil {
		t.Fatal(err)
	}
	node = memoryNode(db, head)
	if node == nil || node.StoragePageCount() != 1 || db.committedMeta().LastPage() != head {
		t.Fatal("shrink did not retain the head and reclaim the tail")
	}
	for offset := page.ID(1); offset <= extraPages; offset++ {
		if db.committedAllocation().Allocated(head + offset) {
			t.Fatal("surplus pages remain allocated")
		}
	}
	if got := db.stats.PagesRetired - retiredBefore; got != extraPages {
		t.Fatalf("retired %d pages, want %d", got, extraPages)
	}
	got, err := db.Get(name, key)
	if err != nil || string(got) != "small" {
		t.Fatalf("shrunken value=%q error=%v", got, err)
	}
	if err := db.validatePageOwnership(); err != nil {
		t.Fatal(err)
	}
}

func TestNativeNodeSpanBatchParentChanges(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"split", "split-large-keys", "root-collapse", "split-then-delete"} {
		t.Run(name, func(t *testing.T) {
			db := OpenMemory()
			defer db.Close()
			pageSize := int(db.committedMeta().PageSize())
			keySize := pageSize / 2
			if name == "split-large-keys" {
				keySize = btree.MaxKeySize
			}
			key := func(number int) []byte {
				return fmt.Appendf(bytes.Repeat([]byte{'k'}, keySize-3), "%03d", number)
			}
			if err := db.Update(func(tx *Tx) error {
				bucket, err := tx.CreateBucket([]byte("data"))
				if err != nil {
					return err
				}
				for _, number := range []int{100, 200, 300} {
					if err := bucket.Put(key(number), bytes.Repeat([]byte{'s'}, pageSize/4)); err != nil {
						return err
					}
				}
				_, err = tx.CreateBucket([]byte("blocker"))
				return err
			}); err != nil {
				t.Fatal(err)
			}
			first := newWriteTx(db, writeBatchState{meta: db.committedMeta()})
			bucket, err := first.Bucket([]byte("data"))
			if err != nil {
				t.Fatal(err)
			}
			if testBucketRoot(t, bucket).IsLeaf() || testBucketRoot(t, bucket).ChildCount() != 3 {
				t.Fatal("fixture needs one branch with three leaf children")
			}
			oldHead := testBucketRoot(t, bucket).ChildAt(2)
			value := bytes.Repeat([]byte{'v'}, pageSize*2)
			if err := bucket.Put(key(300), value); err != nil {
				t.Fatal(err)
			}
			oldParent := testParent(t, first, oldHead)
			if oldParent == nil || oldParent.IsLeaf() {
				t.Fatal("first callback did not retain the leaf's branch parent")
			}

			second := newWriteTx(db, writeBatchState{meta: first.meta, dirty: first.store.dirty, allocation: first.allocation, tree: first.tree})
			other, err := second.Bucket([]byte("data"))
			if err != nil {
				t.Fatal(err)
			}
			if name == "root-collapse" {
				for _, number := range []int{100, 200} {
					if err := other.Delete(key(number)); err != nil {
						t.Fatal(err)
					}
				}
			} else if err := other.Put(key(150), bytes.Repeat([]byte{'n'}, pageSize/4)); err != nil {
				t.Fatal(err)
			}
			parent := testParent(t, second, oldHead)
			if parent == nil || parent.PageID() == oldParent.PageID() {
				t.Fatal("later callback did not replace the saved parent")
			}
			if testParent(t, first, oldHead).PageID() != oldParent.PageID() {
				t.Fatal("later callback changed the earlier callback's parent record")
			}
			if parent.IsLeaf() != (name == "root-collapse") {
				t.Fatal("saved parent has the wrong node type")
			}
			updated := bytes.Repeat([]byte{'w'}, len(value))
			if name == "split-then-delete" {
				if err := other.Delete(key(300)); err != nil {
					t.Fatal(err)
				}
			} else if err := other.Put(key(300), updated); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(first.store.dirty[oldHead].EntryAt(0).Value(), value) {
				t.Fatal("a write after reparenting changed an earlier callback's image")
			}
			maps.Copy(first.store.dirty, second.store.dirty)
			prepared := newCommitTx(db, writeBatchState{meta: second.meta, dirty: first.store.dirty, allocation: second.allocation, tree: second.tree})
			if err := prepared.prepareCommit(); err != nil {
				t.Fatal(err)
			}
			if _, exists := prepared.store.dirty[oldHead]; exists {
				t.Fatal("fixture did not relocate the changed leaf")
			}
			probe := newWriteTx(db, writeBatchState{meta: prepared.meta, dirty: prepared.store.dirty, allocation: prepared.allocation, tree: prepared.tree})
			visible, err := probe.Bucket([]byte("data"))
			if err != nil {
				t.Fatal(err)
			}
			got, err := visible.Get(key(300))
			if name == "split-then-delete" {
				if !errors.Is(err, ErrKeyNotFound) {
					t.Fatalf("deleted key after reparenting: %v", err)
				}
			} else if err != nil || !bytes.Equal(got, updated) {
				t.Fatalf("relocated leaf through its new parent: %v", err)
			}
			view := &DB{}
			view.publishSnapshot(1, prepared.meta, prepared.allocation.Publish())
			if err := view.validatePageOwnershipWith(probe.store.decodedNode); err != nil {
				t.Fatal(err)
			}
			if got := memoryNode(db, oldHead).EntryAt(0).Value(); !bytes.Equal(got, bytes.Repeat([]byte{'s'}, pageSize/4)) {
				t.Fatal("preparation changed the committed leaf")
			}
		})
	}
}

func TestNativeNodeSpanBatchCatalogRootCollapse(t *testing.T) {
	t.Parallel()
	db := OpenMemory()
	defer db.Close()
	key := func(number, size int) []byte {
		return append(fmt.Appendf(nil, "%03d", number), bytes.Repeat([]byte{'k'}, size-3)...)
	}
	keySize := int(db.committedMeta().PageSize()) / 2
	if err := db.Update(func(tx *Tx) error {
		for _, number := range []int{100, 200, 300} {
			if _, err := tx.CreateBucket(key(number, keySize)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	first := newWriteTx(db, writeBatchState{meta: db.committedMeta()})
	remaining := key(250, btree.MaxKeySize)
	if _, err := first.CreateBucket(remaining); err != nil {
		t.Fatal(err)
	}
	if _, err := first.CreateBucket(key(999, keySize)); err != nil {
		t.Fatal(err)
	}
	second := newWriteTx(db, writeBatchState{meta: first.meta, dirty: first.store.dirty, allocation: first.allocation, tree: first.tree})
	for _, number := range []int{100, 200, 300, 999} {
		if err := second.DeleteBucket(key(number, keySize)); err != nil {
			t.Fatal(err)
		}
	}
	oldRoot := second.meta.Root()
	if !testNode(t, &second.store, second.meta.Root()).IsLeaf() || testParent(t, second, oldRoot) != nil {
		t.Fatal("promoted catalog root kept its old branch parent")
	}
	maps.Copy(first.store.dirty, second.store.dirty)
	prepared := newCommitTx(db, writeBatchState{meta: second.meta, dirty: first.store.dirty, allocation: second.allocation, tree: second.tree})
	if err := prepared.prepareCommit(); err != nil {
		t.Fatal(err)
	}
	if prepared.meta.Root() == oldRoot {
		t.Fatal("fixture did not relocate the promoted catalog root")
	}
	probe := newWriteTx(db, writeBatchState{meta: prepared.meta, dirty: prepared.store.dirty, allocation: prepared.allocation, tree: prepared.tree})
	if _, err := probe.Bucket(remaining); err != nil {
		t.Fatal(err)
	}
	view := &DB{}
	view.publishSnapshot(1, prepared.meta, prepared.allocation.Publish())
	if err := view.validatePageOwnershipWith(probe.store.decodedNode); err != nil {
		t.Fatal(err)
	}
}

// TestAllocationBitmapOwnsNodePagesChecksAllBits covers byte and word boundaries.

func BenchmarkOpenPersistentAllocation(b *testing.B) {
	for _, segmentCount := range []int{1, 8, 64, 512} {
		b.Run(fmt.Sprintf("segments-%d", segmentCount), func(b *testing.B) {
			path, logicalBytes := benchmarkAllocationDatabase(b, segmentCount)
			b.ReportAllocs()
			for b.Loop() {
				db, err := Open(path, 0600, &Options{ReadOnly: true})
				if err != nil {
					b.Fatal(err)
				}
				if err := db.Close(); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(logicalBytes), "logical-B")
			b.ReportMetric(float64(segmentCount), "allocation-pages")
		})
	}
}

func benchmarkAllocationDatabase(b *testing.B, segmentCount int) (string, int64) {
	b.Helper()
	path := filepath.Join(b.TempDir(), "database")
	db, err := Open(path, 0600, &Options{Synchronous: SyncNone})
	if err != nil {
		b.Fatal(err)
	}
	pageSize := db.committedMeta().PageSize()
	if err := db.Close(); err != nil {
		b.Fatal(err)
	}

	bitmap := freelist.NewBitmap(pageSize)
	for bitmap.SegmentCount() < segmentCount {
		bitmap.AddSegment()
	}
	meta := page.NewMeta(pageSize)
	meta.SetLastPage(bitmap.HighestAllocated())
	meta.RefreshChecksum()
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		b.Fatal(err)
	}
	for _, offset := range []int64{0, pageSize} {
		if _, err := file.WriteAt(page.EncodeMeta(meta), offset); err != nil {
			_ = file.Close()
			b.Fatal(err)
		}
	}
	for index := range bitmap.SegmentCount() {
		pageID := bitmap.SegmentPageID(index)
		if _, err := file.WriteAt(bitmap.EncodeSegment(index), int64(pageID)*pageSize); err != nil {
			_ = file.Close()
			b.Fatal(err)
		}
	}
	logicalBytes := int64(meta.LastPage()+1) * pageSize
	if err := file.Truncate(logicalBytes); err != nil {
		_ = file.Close()
		b.Fatal(err)
	}
	if err := file.Close(); err != nil {
		b.Fatal(err)
	}
	return path, logicalBytes
}
