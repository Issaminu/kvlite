package kvlite

import (
	"fmt"

	"github.com/Issaminu/kvlite/internal/btree"
	"github.com/Issaminu/kvlite/internal/page"
)

// nodeReader selects committed storage once for an operation's pinned state.
// The caller must keep the operation lock for the reader's entire lifetime.
func (db *DB) nodeReader() btree.NodeReader {
	if db.memoryNodes != nil {
		return memoryNodeReader{nodes: db.memoryNodes}
	}
	if db.wal.Stats().CommittedRecordCount != 0 {
		return walNodeReader{db: db}
	}
	return fileNodeReader{db: db}
}

// checkNode reads a committed node and checks every entry and child reference.
// Open uses it to reject a damaged catalog root before the first transaction.
// A main-file page or a recovered WAL image also gets its stored bytes and checksum checked.
// A memory node or a WAL node from this process has no stored bytes, so only the decoded node is checked.
func (db *DB) checkNode(id page.ID) (btree.Node, error) {
	node, err := db.nodeReader().ReadNode(id)
	if err != nil {
		return btree.Node{}, err
	}
	if err := node.VisitReferences(db.meta.PageSize(), func(page.ID) error { return nil }, nil); err != nil {
		return btree.Node{}, err
	}
	return node, nil
}

// findCommittedEntry searches one committed tree for Get without cursor state.
// It omits encoded keys because Get needs only the value and flags.
// The value borrows the node bytes from the reader. They stay valid while the caller holds the operation lock.
func (db *DB) findCommittedEntry(id page.ID, key []byte) (btree.Entry, bool, error) {
	return btree.FindEntry(db.nodeReader(), id, key, false)
}

// These readers keep the exported tree method off DB's public interface.
// Each implements one actual storage source; only the WAL reader has a fallback.
type memoryNodeReader struct {
	nodes map[page.ID]*btree.MutableNode
}

func (reader memoryNodeReader) ReadNode(id page.ID) (btree.Node, error) {
	node := reader.nodes[id]
	if node == nil {
		return btree.Node{}, fmt.Errorf("read memory page %d: %w", id, page.ErrInvalid)
	}
	return node.ReadOnly(), nil
}

type fileNodeReader struct{ db *DB }

func (reader fileNodeReader) ReadNode(id page.ID) (btree.Node, error) {
	db := reader.db
	data, err := db.main.readNodePages(db.meta, db.allocation, id)
	if err != nil {
		return btree.Node{}, err
	}
	node, err := btree.ReadNodeImage(data, id, db.meta.PageSize(), false, db.meta.DataPageChecksums())
	if err != nil {
		return btree.Node{}, fmt.Errorf("read node %d: %w", id, err)
	}
	return node, nil
}

type walNodeReader struct{ db *DB }

func (reader walNodeReader) ReadNode(id page.ID) (btree.Node, error) {
	if record, ok := reader.db.wal.Lookup(id); ok {
		return record.ReadNode(reader.db.meta.PageSize())
	}
	return fileNodeReader{db: reader.db}.ReadNode(id)
}
