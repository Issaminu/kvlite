package engine

import (
	"github.com/Issaminu/kvlite/internal/btree"
	"github.com/Issaminu/kvlite/internal/freelist"
	"github.com/Issaminu/kvlite/internal/page"
)

// committedNode returns a checked copy of a committed node. The copy owns its bytes.
func (db *DB) committedNode(pageID page.ID) (*btree.MutableNode, error) {
	node, err := db.checkNode(pageID)
	if err != nil {
		return nil, err
	}
	return cloneViewForTest(node, db.committedMeta().PageSize())
}

// readNodePages returns the pages of one node in the main file, through the current mapping, in the newest committed state.
func (db *DB) readNodePages(pageID page.ID) ([]byte, error) {
	return snapshotReadNodePages(db.index.NewestSnapshot(), pageID)
}

// committedMeta returns the metadata of the newest snapshot.
func (db *DB) committedMeta() *page.Meta {
	return db.index.NewestSnapshot().Meta
}

// committedAllocation returns the allocation bitmap of the newest snapshot.
func (db *DB) committedAllocation() *freelist.Bitmap {
	return db.index.NewestSnapshot().Allocation
}
