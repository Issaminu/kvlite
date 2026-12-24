package engine

import (
	"errors"
	"fmt"
	"io"

	"github.com/Issaminu/kvlite/internal/btree"
	"github.com/Issaminu/kvlite/internal/freelist"
	"github.com/Issaminu/kvlite/internal/mvcc"
	"github.com/Issaminu/kvlite/internal/page"
	"github.com/Issaminu/kvlite/internal/wal"
)

type snapshot = mvcc.Snapshot
type readPin = mvcc.ReadPin

// publishSnapshot makes the state of transaction txid, with meta and allocation, the newest committed state.
// The writer reads the committed state from the newest snapshot too.
// The index must already hold every page version of that transaction.
// The caller must hold the exclusive database operation lock, or own a handle that Open or OpenMemory did not return yet.
func (db *DB) publishSnapshot(txid wal.TxID, meta *page.Meta, allocation *freelist.Bitmap) {
	db.index.PublishSnapshot(&snapshot{Index: &db.index, Main: &db.main, TxID: txid, Meta: meta, Allocation: allocation})
	db.drainUnreadImages()
	// The read operations that could hold a replaced mapping can have ended, so try to unmap it.
	db.unmapReplacedMappings()
}

// beginRead starts a read operation of [DB.Get] or [DB.View] on the newest snapshot.
// A successful caller must pass the returned pin to [mvcc.Index.Unpin] when the operation ends.
//
// The read pins the newest snapshot first. The pin keeps the root, the page versions, and the mapped bytes of that snapshot unchanged, and Close waits for every pin.
// Then the read checks that the handle is open, so a read that pinned before Close set closing runs to its end.
//
// A read operation takes no lock: a writer publishes a new snapshot and never changes the pages that a live snapshot reads.
func (db *DB) beginRead() (readPin, error) {
	pin := db.index.PinNewest()
	if err := db.ensureOpen(); err != nil {
		db.index.Unpin(pin)
		return readPin{}, err
	}
	return pin, nil
}

// snapshotNodeReader returns the reader for the pages of s.
// Each concrete reader holds a single pointer so boxing it into [btree.NodeReader] allocates nothing.
func (db *DB) snapshotNodeReader(s *snapshot) btree.NodeReader {
	if db.memory {
		return memoryNodeReader{snapshot: s}
	}
	return fileNodeReader{snapshot: s}
}

// snapshotFindEntry searches one committed tree of s for Get without cursor state.
// It omits encoded keys because Get needs only the value and flags.
// The value borrows the node bytes from the reader. They stay valid while the caller keeps s pinned.
func (db *DB) snapshotFindEntry(s *snapshot, id page.ID, key []byte) (btree.Entry, bool, error) {
	return btree.FindEntry(db.snapshotNodeReader(s), id, key, false)
}

// memoryNodeReader and fileNodeReader are separate single-pointer types so their exported ReadNode method is not a method of [DB] and interface boxing allocates nothing.
type memoryNodeReader struct{ snapshot *snapshot }

func (reader memoryNodeReader) ReadNode(id page.ID) (btree.Node, error) {
	version := reader.snapshot.Index.Lookup(id, reader.snapshot.TxID)
	if version == nil {
		return btree.Node{}, fmt.Errorf("read memory page %d: %w", id, page.ErrInvalid)
	}
	return btree.ImageNode(version.Page.Payload), nil
}

// unmapReplacedMappings releases each replaced mapping of the main file that no read operation can still hold bytes of.
// The caller must hold the exclusive database operation lock.
func (db *DB) unmapReplacedMappings() {
	if db.main.ReplacedCount() == 0 {
		return
	}
	db.main.UnmapReplaced(uint64(db.index.OldestRead()))
}

// detachMappingsForShrink unmaps all main-file mappings when no reader is pinned, so Truncate is safe on both Unix and Windows.
// It reports whether zero mappings remain. The caller must hold the exclusive database operation lock.
func (db *DB) detachMappingsForShrink() bool {
	return db.main.DetachForShrink(uint64(db.index.NewestTxID()), uint64(db.index.OldestRead()))
}

// snapshotReadNodePages returns the pages of the node at pageID in the main file, as snapshot s sees them.
// A node takes one or more consecutive pages, and only the header in its first page gives the count.
// So it reads the first page, checks that the node is in the file and allocated in s, and then gets all its pages.
// Through a mapping, the second step only makes a longer slice. Without one, it is a second read, which can return a different header.
// The caller checks the header again (see [btree.ReadNodeImage]), so it finds such a change.
func snapshotReadNodePages(s *snapshot, pageID page.ID) ([]byte, error) {
	main := s.Main
	mapping := main.LoadMapping()
	meta := s.Meta
	data, err := main.ReadPages(mapping, meta.PageSize(), uint64(pageID), 1, page.ErrInvalid)
	if err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, fmt.Errorf("read node %d: %w: %w", pageID, ErrInvalid, err)
		}
		return nil, err
	}
	count, err := btree.NodeSpan(data, pageID, meta.PageSize())
	if err != nil {
		return nil, fmt.Errorf("read node %d: %w", pageID, err)
	}
	if pageID > meta.LastPage() || uint64(count) > uint64(meta.LastPage())+1-uint64(pageID) {
		return nil, ErrInvalid
	}
	if !s.Allocation.OwnsNodePages(pageID, count) {
		return nil, fmt.Errorf("node %d has free or reserved storage: %w", pageID, ErrInvalid)
	}
	if count > 1 {
		data, err = main.ReadPages(mapping, meta.PageSize(), uint64(pageID), count, page.ErrInvalid)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return nil, fmt.Errorf("read node %d (%d pages): %w: %w", pageID, count, ErrInvalid, err)
			}
			return nil, err
		}
	}
	if err := btree.CheckNodeChecksumMode(data, meta.DataPageChecksums()); err != nil {
		return nil, fmt.Errorf("read data node %d: %w", pageID, err)
	}
	return data, nil
}

// fileNodeReader reads a page from the newest index version that the snapshot can see, or else from the main file.
type fileNodeReader struct{ snapshot *snapshot }

func (reader fileNodeReader) ReadNode(id page.ID) (btree.Node, error) {
	s := reader.snapshot
	if version := s.Index.Lookup(id, s.TxID); version != nil {
		return version.Page.ReadNode(s.Meta.PageSize())
	}
	data, err := snapshotReadNodePages(s, id)
	if err != nil {
		return btree.Node{}, err
	}
	node, err := btree.ReadNodeImage(data, id, s.Meta.PageSize(), false, s.Meta.DataPageChecksums())
	if err != nil {
		return btree.Node{}, fmt.Errorf("read node %d: %w", id, err)
	}
	return node, nil
}

// nodeReader returns the reader of the newest committed state.
// Only the writer calls it, and it must keep the exclusive operation lock for the reader's entire lifetime.
func (db *DB) nodeReader() btree.NodeReader {
	return db.snapshotNodeReader(db.index.NewestSnapshot())
}

// checkNode reads a committed node and checks every entry and child reference.
// Open uses it to reject a damaged catalog root before the first transaction.
// A main-file page or a recovered WAL image also gets its stored bytes and checksum checked.
// A memory node or a WAL node from this process has no stored bytes, so only the decoded node is checked.
func (db *DB) checkNode(id page.ID) (btree.Node, error) {
	s := db.index.NewestSnapshot()
	node, err := db.snapshotNodeReader(s).ReadNode(id)
	if err != nil {
		return btree.Node{}, err
	}
	if err := node.VisitReferences(s.Meta.PageSize(), func(page.ID) error { return nil }, nil); err != nil {
		return btree.Node{}, err
	}
	return node, nil
}
