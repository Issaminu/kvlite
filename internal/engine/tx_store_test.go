package engine

import (
	"bytes"
	"errors"
	"fmt"
	"github.com/Issaminu/kvlite/internal/btree"
	"github.com/Issaminu/kvlite/internal/page"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func largeDeleteFixture(t *testing.T, mode Sync, checksums bool) (*DB, string, []KeyValue) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "large-delete.db")
	options := &Options{Synchronous: mode, DataPageChecksums: checksums}
	db, err := Open(path, 0600, options)
	if err != nil {
		t.Fatal(err)
	}
	createBucket(t, db, testBucketName)
	entries := make([]KeyValue, 192)
	value := bytes.Repeat([]byte("v"), 64<<10)
	for i := range entries {
		entries[i] = KeyValue{Key: fmt.Appendf(nil, "key%04d", i), Value: value}
	}
	if err := db.PutBatch(testBucketName, entries); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *Tx) error {
		_, err := mustBucket(t, tx, testBucketName).CreateBucket([]byte("zzz"))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(path, 0600, options)
	if err != nil {
		t.Fatal(err)
	}
	return db, path, entries
}

func TestLargeLeafDeleteRollbackRetirementAndRecovery(t *testing.T) {
	t.Parallel()
	for _, mode := range []Sync{SyncNone, SyncNormal, SyncFull} {
		for _, checksums := range []bool{false, true} {
			t.Run(fmt.Sprintf("mode=%d/checksums=%t", mode, checksums), func(t *testing.T) {
				db, path, entries := largeDeleteFixture(t, mode, checksums)
				defer func() { db.Close() }()
				rollback := errors.New("rollback large deletes")
				keys := [][]byte{entries[191].Key, entries[0].Key, []byte("key0048x"), entries[48].Key, entries[48].Key, entries[97].Key}
				if err := db.Update(func(tx *Tx) error {
					bucket := mustBucket(t, tx, testBucketName)
					if err := bucket.DeleteBatch(keys); err != nil {
						return err
					}
					if _, err := bucket.Get(entries[0].Key); !errors.Is(err, ErrKeyNotFound) {
						return fmt.Errorf("deleted key visible: %v", err)
					}
					if err := bucket.Put(entries[0].Key, []byte("new")); err != nil {
						return err
					}
					return rollback
				}); !errors.Is(err, rollback) {
					t.Fatalf("rollback: %v", err)
				}
				for _, i := range []int{0, 48, 97, 191} {
					if got, err := db.Get(testBucketName, entries[i].Key); err != nil || !bytes.Equal(got, entries[i].Value) {
						t.Fatalf("rollback key%d: %v", i, err)
					}
				}
				if err := db.DeleteBatch(testBucketName, [][]byte{entries[0].Key, []byte("zzz")}); !errors.Is(err, ErrIncompatibleValue) {
					t.Fatalf("bucket conflict after deletion: %v", err)
				}
				if got, err := db.Get(testBucketName, entries[0].Key); err != nil || !bytes.Equal(got, entries[0].Value) {
					t.Fatalf("failed batch changed earlier leaf: %v", err)
				}
				for _, i := range []int{0, 96, 191} {
					if err := db.Delete(testBucketName, entries[i].Key); err != nil {
						t.Fatal(err)
					}
				}
				all := make([][]byte, 0, len(entries)+2)
				for _, entrie := range slices.Backward(entries) {
					all = append(all, entrie.Key)
				}
				all = append(all, entries[48].Key, []byte("missing"))
				if err := db.Update(func(tx *Tx) error {
					bucket := mustBucket(t, tx, testBucketName)
					if err := bucket.DeleteBatch(all); err != nil {
						return err
					}
					if err := bucket.DeleteBucket([]byte("zzz")); err != nil {
						return err
					}
					return bucket.Put([]byte("fresh"), entries[0].Value)
				}); err != nil {
					t.Fatal(err)
				}
				if err := db.validatePageOwnership(); err != nil {
					t.Fatal(err)
				}
				// Copy the acknowledged files before Close checkpoints the WAL.
				recovery := filepath.Join(t.TempDir(), "recovered.db")
				for _, suffix := range []string{"", "-wal"} {
					data, err := os.ReadFile(path + suffix)
					if err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(recovery+suffix, data, 0600); err != nil {
						t.Fatal(err)
					}
				}
				recovered, err := Open(recovery, 0600, &Options{Synchronous: SyncFull})
				if err != nil {
					t.Fatal(err)
				}
				defer recovered.Close()
				if got, err := recovered.Get(testBucketName, []byte("fresh")); err != nil || !bytes.Equal(got, entries[0].Value) {
					t.Fatalf("recovered replacement: %v", err)
				}
				for _, entry := range entries {
					if _, err := recovered.Get(testBucketName, entry.Key); !errors.Is(err, ErrKeyNotFound) {
						t.Fatalf("recovered deleted key%s: %v", entry.Key, err)
					}
				}
				if err := recovered.validatePageOwnership(); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

func TestLargeLeafDeleteWALFailure(t *testing.T) {
	t.Parallel()
	for _, mode := range []Sync{SyncNormal, SyncFull} {
		t.Run(fmt.Sprint(mode), func(t *testing.T) {
			db, path, entries := largeDeleteFixture(t, mode, true)
			defer func() { _ = db.Close() }()
			injected := errors.New("large-delete WAL failure")
			var restore func()
			if mode == SyncFull {
				db.wal.SetSyncFileForTesting(func() error { return injected })
				restore = func() { db.wal.SetSyncFileForTesting(nil) }
			} else {
				writable := db.wal.FileForTesting()
				// The first commit of a handle creates the WAL file, so create it before
				// opening read-only with os.Open (O_RDONLY|O_CREATE adds GENERIC_WRITE on Windows).
				if err := os.WriteFile(path+"-wal", nil, 0600); err != nil {
					t.Fatal(err)
				}
				readOnly, err := os.Open(path + "-wal")
				if err != nil {
					t.Fatal(err)
				}
				db.wal.ReplaceFileForTesting(readOnly)
				restore = func() { db.wal.ReplaceFileForTesting(writable); _ = readOnly.Close() }
			}
			err := db.DeleteBatch(testBucketName, [][]byte{entries[0].Key, entries[48].Key, entries[191].Key})
			restore()
			if !errors.Is(err, ErrWALWriteFailed) {
				t.Fatalf("failed delete commit: %v", err)
			}
			if _, err := db.Get(testBucketName, entries[96].Key); !errors.Is(err, ErrWALWriteFailed) {
				t.Fatalf("failed handle remained usable: %v", err)
			}
			_ = db.Close()
			reopened, err := Open(path, 0600, &Options{Synchronous: mode})
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			// A failed commit can be recovered; an unrelated value must survive either outcome.
			if got, err := reopened.Get(testBucketName, entries[96].Key); err != nil || !bytes.Equal(got, entries[96].Value) {
				t.Fatalf("unrelated value after failed commit: %v", err)
			}
			if err := reopened.validatePageOwnership(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// testBucketRoot materializes a root only when a test inspects its decoded shape.
// decodedNode returns the transaction's private node, or a checked copy of the committed node that owns its bytes.
func (store *txTreeStore) decodedNode(id page.ID) (*btree.MutableNode, error) {
	if node, ok := store.privateNode(id); ok {
		return node, nil
	}
	view, err := store.ReadNode(id)
	if err != nil {
		return nil, err
	}
	return cloneViewForTest(view, store.PageSize())
}

func testBucketRoot(t *testing.T, bucket *Bucket) *btree.MutableNode {
	t.Helper()
	node, err := bucket.tx.store.decodedNode(bucket.rootPageID)
	if err != nil {
		t.Fatal(err)
	}
	node.OwnImage()
	return node
}

func testNode(t *testing.T, store *txTreeStore, id page.ID) *btree.MutableNode {
	t.Helper()
	node, err := store.decodedNode(id)
	if err != nil {
		t.Fatal(err)
	}
	return node
}
func testLoadRoot(bucket *Bucket) error {
	_, err := bucket.tx.store.ReadNode(bucket.rootPageID)
	return err
}
func testEditNode(t *testing.T, store *txTreeStore, node *btree.MutableNode) *btree.MutableNode {
	t.Helper()
	if _, ok := store.privateNode(node.PageID()); !ok {
		if store.baseDirty == nil {
			store.baseDirty = make(map[page.ID]*btree.MutableNode)
		}
		store.baseDirty[node.PageID()] = node
	}
	private, err := store.EditNode(node.PageID())
	if err != nil {
		t.Fatal(err)
	}
	return private
}
func testParent(t *testing.T, tx *Tx, id page.ID) *btree.MutableNode {
	t.Helper()
	parent, ok := tx.tree.Parent(id)
	if !ok || parent == 0 {
		return nil
	}
	return testNode(t, &tx.store, parent)
}

func testDeleteEntries(t *testing.T, store *txTreeStore, node *btree.MutableNode, first int, rest []int) *btree.MutableNode {
	t.Helper()
	private := testEditNode(t, store, node)
	private.DeleteLeafEntries(first, rest)
	return private
}

func TestWriteTransactionReadsDoNotDecodeNodes(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "read-only-nodes.db")
	db, err := Open(path, 0600, &Options{Synchronous: SyncNone})
	if err != nil {
		t.Fatal(err)
	}
	createBucket(t, db, testBucketName)
	entries := make([]KeyValue, 512)
	for index := range entries {
		entries[index] = KeyValue{Key: fmt.Appendf(nil, "key-%04d", index), Value: bytes.Repeat([]byte("v"), 128)}
	}
	if err := db.PutBatch(testBucketName, entries); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(path, 0600, &Options{Synchronous: SyncNone})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Update(func(tx *Tx) error {
		bucket, err := tx.Bucket(testBucketName)
		if err != nil {
			return err
		}
		for _, index := range []int{0, 127, 511} {
			value, err := bucket.Get(entries[index].Key)
			if err != nil || !bytes.Equal(value, entries[index].Value) {
				return fmt.Errorf("Get %d: %v", index, err)
			}
		}
		if _, err := bucket.GetBatch([][]byte{entries[511].Key, entries[0].Key, entries[127].Key}); err != nil {
			return err
		}
		cursor, err := bucket.Cursor()
		if err != nil {
			return err
		}
		if _, _, err := cursor.Last(); err != nil {
			return err
		}
		count := 0
		if err := bucket.ScanRange(nil, nil, func([]byte, []byte) error { count++; return nil }); err != nil {
			return err
		}
		if count != len(entries) {
			return fmt.Errorf("scan visited %d entries", count)
		}
		stats, err := bucket.Stats()
		if err != nil || stats.KeyN != len(entries) {
			return fmt.Errorf("statistics: %+v, %v", stats, err)
		}
		if len(tx.store.dirty) != 0 {
			return errors.New("read populated private nodes")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestReadNodeAndCheckNodeIgnoreDecodedMainFileCache(t *testing.T) {
	t.Parallel()
	for _, checksums := range []bool{false, true} {
		t.Run(fmt.Sprint(checksums), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "cache.db")
			db, err := Open(path, 0600, &Options{Synchronous: SyncNone, DataPageChecksums: checksums})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			createBucket(t, db, testBucketName)
			if err := db.Put(testBucketName, []byte("key"), []byte("value")); err != nil {
				t.Fatal(err)
			}
			if err := db.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			var id page.ID
			if err := db.View(func(tx *Tx) error {
				bucket, err := tx.Bucket(testBucketName)
				if err != nil {
					return err
				}
				id = bucket.rootPageID
				if _, err := tx.store.EditNode(id); !errors.Is(err, ErrTxNotWritable) {
					return fmt.Errorf("read-only EditNode: %v", err)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			// Damage the stored type of the committed node.
			if _, err := db.main.File.WriteAt([]byte{99, 0}, int64(id)*db.committedMeta().PageSize()); err != nil {
				t.Fatal(err)
			}
			if _, err := db.nodeReader().ReadNode(id); !errors.Is(err, ErrInvalid) {
				t.Fatalf("ReadNode hid corrupt storage: %v", err)
			}
			if _, err := db.checkNode(id); !errors.Is(err, ErrInvalid) {
				t.Fatalf("CheckNode hid corrupt storage: %v", err)
			}
		})
	}
}


// The helpers of this file read and write node images for tests, through the read path of the database.

// copyNodeForTest checks the node of a complete main-file span in data and returns a private copy of it.
func copyNodeForTest(data []byte, id page.ID, pageSize int64, checksums bool) (*btree.MutableNode, error) {
	view, err := btree.ReadNodeImage(data, id, pageSize, false, checksums)
	if err != nil {
		return nil, err
	}
	if err := view.Check(); err != nil {
		return nil, err
	}
	node := view.Copy(nil, pageSize)
	node.OwnImage()
	return node, nil
}

// copyImageForTest returns a copy of the image of node.
func copyImageForTest(node *btree.MutableNode) []byte {
	return bytes.Clone(node.Image())
}

// nodePageCountForTest returns the number of storage pages of the image of node.
func nodePageCountForTest(node *btree.MutableNode, pageSize int64) int {
	return int((int64(node.ImageSize()) + pageSize - 1) / pageSize)
}

// nodeSpanForTest returns the padded main-file span of node, with a checksum when checksums is true.
func nodeSpanForTest(node *btree.MutableNode, pageSize int64, checksums bool) []byte {
	span := make([]byte, int64(nodePageCountForTest(node, pageSize))*pageSize)
	copy(span, node.Image())
	if checksums {
		btree.SetImageChecksum(span, btree.SpanChecksum(node.Image(), int64(len(span))))
	}
	return span
}

// cloneViewForTest checks every entry of view and returns a private copy of it.
func cloneViewForTest(view btree.Node, pageSize int64) (*btree.MutableNode, error) {
	if err := view.Check(); err != nil {
		return nil, err
	}
	node := view.Copy(nil, pageSize)
	node.OwnImage()
	return node, nil
}

// childrenForTest returns the children of a branch.
func childrenForTest(node *btree.MutableNode) []page.ID {
	children := make([]page.ID, node.ChildCount())
	for index := range children {
		children[index] = node.ChildAt(index)
	}
	return children
}

// overflowPagesForTest returns the page IDs of the span of node after its head.
func overflowPagesForTest(node *btree.MutableNode) []page.ID {
	ids := make([]page.ID, node.StoragePageCount()-1)
	for index := range ids {
		ids[index] = node.PageID() + page.ID(index) + 1
	}
	return ids
}
