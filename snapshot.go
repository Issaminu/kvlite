package kvlite

import (
	"fmt"

	"github.com/Issaminu/kvlite/internal/btree"
	"github.com/Issaminu/kvlite/internal/page"
	"github.com/Issaminu/kvlite/internal/wal"
)

// snapshot is the committed database state after one transaction.
// A read operation pins one snapshot for its full duration and takes no database lock.
// It reads each page from the newest index version that the snapshot can see, and other pages from the main file.
//
// The writer publishes a new snapshot after each commit, and never changes a published snapshot.
// A checkpoint never changes a main-file page that a live snapshot reads. See [DB.copyVisible].
type snapshot struct {
	// db is the database that published the snapshot. All snapshots of a database point to the same DB, which owns the files and the index.
	db   *DB
	txid wal.TxID   // newest transaction that the state includes
	meta *page.Meta // committed metadata of the state
	// allocation is the allocation bitmap of the state. Only a commit changes it.
	allocation *allocationBitmap
	// reads counts the read operations on this snapshot. The index sets it when it publishes the snapshot.
	reads *readCounts
	// older and newer are the next live snapshots in each direction, or nil.
	// The writer sets them when it publishes the snapshot. After that, only [index.cleanUp] changes them.
	older, newer *snapshot
	// nextReleased links the snapshots that wait for [index.cleanUp].
	nextReleased *snapshot
}

// publishSnapshot makes the state of transaction txid, with meta and allocation, the newest committed state.
// The writer reads the committed state from the newest snapshot too.
// The index must already hold every page version of that transaction.
// The caller must hold the exclusive database operation lock, or own a handle that Open or OpenMemory did not return yet.
func (db *DB) publishSnapshot(txid wal.TxID, meta *page.Meta, allocation *allocationBitmap) {
	db.index.publishSnapshot(&snapshot{db: db, txid: txid, meta: meta, allocation: allocation})
	db.drainUnreadImages()
	// The read operations that could hold a replaced mapping can have ended, so try to unmap it.
	db.unmapReplacedMappings()
}

// beginRead starts a read operation of [DB.Get] or [DB.View] on the newest snapshot.
// A successful caller must pass the returned pin to [index.unpin] when the operation ends.
//
// The read pins the newest snapshot first. The pin keeps the root, the page versions, and the mapped bytes of that snapshot unchanged, and Close waits for every pin.
// Then the read checks that the handle is open, so a read that pinned before Close set closing runs to its end.
//
// A read operation takes no lock: a writer publishes a new snapshot and never changes the pages that a live snapshot reads.
func (db *DB) beginRead() (readPin, error) {
	pin := db.index.pinNewest()
	if err := db.ensureOpen(); err != nil {
		db.index.unpin(pin)
		return readPin{}, err
	}
	return pin, nil
}

// nodeReader returns the reader for the pages of s.
func (s *snapshot) nodeReader() btree.NodeReader {
	if s.db.memory {
		return memoryNodeReader{snapshot: s}
	}
	return fileNodeReader{snapshot: s}
}

// findEntry searches one committed tree of s for Get without cursor state.
// It omits encoded keys because Get needs only the value and flags.
// The value borrows the node bytes from the reader. They stay valid while the caller keeps s pinned.
func (s *snapshot) findEntry(id page.ID, key []byte) (btree.Entry, bool, error) {
	return btree.FindEntry(s.nodeReader(), id, key, false)
}

// memoryNodeReader and fileNodeReader are separate types, so that their exported ReadNode method is not a method of [DB].
type memoryNodeReader struct{ snapshot *snapshot }

func (reader memoryNodeReader) ReadNode(id page.ID) (btree.Node, error) {
	version := reader.snapshot.db.index.Lookup(id, reader.snapshot.txid)
	if version == nil {
		return btree.Node{}, fmt.Errorf("read memory page %d: %w", id, page.ErrInvalid)
	}
	return btree.ImageNode(version.Page.Payload), nil
}

// fileNodeReader reads a page from the newest index version that the snapshot can see, or else from the main file.
type fileNodeReader struct{ snapshot *snapshot }

func (reader fileNodeReader) ReadNode(id page.ID) (btree.Node, error) {
	s := reader.snapshot
	if version := s.db.index.Lookup(id, s.txid); version != nil {
		return version.Page.ReadNode(s.meta.PageSize())
	}
	data, err := s.db.main.readNodePages(s, id)
	if err != nil {
		return btree.Node{}, err
	}
	node, err := btree.ReadNodeImage(data, id, s.meta.PageSize(), false, s.meta.DataPageChecksums())
	if err != nil {
		return btree.Node{}, fmt.Errorf("read node %d: %w", id, err)
	}
	return node, nil
}

// nodeReader returns the reader of the newest committed state.
// Only the writer calls it, and it must keep the exclusive operation lock for the reader's entire lifetime.
func (db *DB) nodeReader() btree.NodeReader {
	return db.index.newestSnapshot().nodeReader()
}

// checkNode reads a committed node and checks every entry and child reference.
// Open uses it to reject a damaged catalog root before the first transaction.
// A main-file page or a recovered WAL image also gets its stored bytes and checksum checked.
// A memory node or a WAL node from this process has no stored bytes, so only the decoded node is checked.
func (db *DB) checkNode(id page.ID) (btree.Node, error) {
	s := db.index.newestSnapshot()
	node, err := s.nodeReader().ReadNode(id)
	if err != nil {
		return btree.Node{}, err
	}
	if err := node.VisitReferences(s.meta.PageSize(), func(page.ID) error { return nil }, nil); err != nil {
		return btree.Node{}, err
	}
	return node, nil
}
