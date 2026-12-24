package kvlite

import (
	"os"

	"github.com/Issaminu/kvlite/internal/btree"
	"github.com/Issaminu/kvlite/internal/page"
	"github.com/Issaminu/kvlite/internal/wal"
)

// OpenMemory creates an empty database that stores all data in memory.
// It does no file operations and creates no write-ahead log.
// Each call creates an independent, writable database.
//
// Use the same buckets, transactions, and ordered reads as a database opened by [Open].
// A write callback runs alone. A callback error or panic discards its changes.
// Keys and values use [MaxKeySize] and [MaxValueSize].
// Large entries use the same logical page counts as file storage.
//
// The caller must call [DB.Close] when the database is no longer needed.
// Close discards all data. Data is also lost when the process ends.
// [DB.Path] returns an empty string. File sync options do not apply.
// [DB.Backup] cannot save a memory database.
func OpenMemory() *DB {
	meta := page.NewMeta(int64(os.Getpagesize()))
	root := btree.NewLeafNode(meta.Root())
	options := defaultOptions(meta.PageSize())
	db := &DB{
		memory:  true,
		options: &options,
	}
	db.index.maxUnreadImages = int(maxImageBufferBytes / meta.PageSize())
	// The index holds every page of a memory database. Transaction 1 creates the empty catalog root.
	db.index.push(root.PageID(), &pageVersion{Page: wal.CommittedPage{Header: wal.RecordHeader{Type: wal.RecordTypeNode, PageID: root.PageID(), TxID: 1}, Payload: root.Image()}})
	db.publishSnapshot(1, meta, newAllocationBitmap(meta.PageSize()))
	return db
}
