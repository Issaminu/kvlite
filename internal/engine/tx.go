package engine

import (
	"cmp"
	"fmt"
	"slices"

	"github.com/Issaminu/kvlite/internal/btree"
	"github.com/Issaminu/kvlite/internal/freelist"
	"github.com/Issaminu/kvlite/internal/mvcc"
	"github.com/Issaminu/kvlite/internal/page"
	"github.com/Issaminu/kvlite/internal/wal"
)

// Tx gives a [DB.View] or [DB.Update] callback access to one transaction. Use [Tx.Bucket] to open a top-level bucket and [Tx.DeleteBucket] to remove one. A Tx and every bucket or cursor obtained from it are valid only until the callback returns. Do not save, copy, or share them with another goroutine.
type Tx struct {
	db              *DB
	meta            *page.Meta
	store           txTreeStore
	tree            btree.Tree
	allocation      *freelist.Changes
	allocationOwned bool
	metaOwned       bool
	metaDirty       bool
	readOnly        bool
	closed          bool
	changes         uint64             // changes counts the changes to private state, so keepFailure can see whether a failed write changed the transaction.
	failure         error              // failure is the ErrTxFailed error of the first write that failed after it changed the transaction.
	managed         bool               // managed is true in a write of [DB.Put], [DB.PutBatch], [DB.Delete], [DB.DeleteBatch], or [DB.DeleteBucket], and in the commit. Such a write lends no page bytes to a caller, so it can change its own node images in place.
	spentImages     [][]byte           // spentImages holds pooled node images that this callback replaced. They go back to the pool when the callback returns.
	bucket          *Bucket            // most transactions will only interact with a single bucket, we store it here instead of the [Tx.buckets] map attribute
	firstBucket     Bucket             // firstBucket is the storage of the first top-level handle that the transaction opens, so a transaction that uses one bucket allocates no handle.
	firstBucketUsed bool               // firstBucketUsed is true after firstBucket holds a handle. A later handle gets its own storage, so a deleted handle never changes.
	buckets         map[string]*Bucket // created after a second top-level bucket so every caller in this tx observes the same in-memory state
}

// newReadTx borrows the committed state of snapshot s for a read transaction.
// The caller must keep s pinned until the transaction ends.
func newReadTx(db *DB, s *snapshot) *Tx {
	tx := &Tx{db: db, meta: s.Meta, readOnly: true}
	tx.store = txTreeStore{
		tx:        tx,
		committed: db.snapshotNodeReader(s),
	}
	tx.tree = *btree.NewTree(&tx.store)
	return tx
}

// maxSpareMapEntries is the largest map kept for the next write transaction.
// The time to clear a map depends on its largest size, so a larger map goes to the garbage collector.
const maxSpareMapEntries = 8

// maxRetainedWALNodes is the largest WAL record list, about 768 KiB, that a commit leaves for the next commit.
const maxRetainedWALNodes = 1 << 14

// newWriteTx starts one private write transaction from the committed state or earlier callbacks in the same write batch.
func newWriteTx(db *DB, state writeBatchState) *Tx {
	dirty := db.spareDirty
	if dirty != nil {
		db.spareDirty = nil
	} else {
		dirty = make(map[page.ID]*btree.MutableNode)
	}
	tx := &Tx{db: db, meta: state.meta, allocation: state.allocation}
	tx.store = txTreeStore{tx: tx, committed: db.nodeReader(), baseDirty: state.dirty, dirty: dirty}
	tx.tree = state.tree.Fork(&tx.store)
	tx.tree.SkipIdenticalPuts = db.memory || (db.options != nil && db.options.Synchronous != SyncFull)
	return tx
}

// keepSpareMaps empties the small maps of a finished write and keeps them for the next write transaction, so that it makes no new map.
func (tx *Tx) keepSpareMaps() {
	tx.keepSpareDirty()
	if parents := tx.tree.ReleaseParentStorage(); parents != nil && len(parents) <= maxSpareMapEntries {
		clear(parents)
		tx.db.spareParents = parents
	}
}

// keepSpareDirty empties the small dirty map of a finished write and keeps it for the next write transaction.
// A batch callback that changed state uses it when the batch already holds its changes, because the batch tree still uses the parent links of the callback.
func (tx *Tx) keepSpareDirty() {
	if dirty := tx.store.dirty; dirty != nil && len(dirty) <= maxSpareMapEntries {
		clear(dirty)
		tx.db.spareDirty = dirty
	}
	tx.store.dirty = nil
}

// newCommitTx returns the transaction that commits the combined state of a write batch.
// The state's changes become this transaction's own changes.
func newCommitTx(db *DB, state writeBatchState) *Tx {
	tx := &Tx{db: db, meta: state.meta, allocation: state.allocation, allocationOwned: state.allocation != nil, metaDirty: state.metaDirty}
	tx.store = txTreeStore{tx: tx, committed: db.nodeReader(), dirty: state.dirty}
	tx.tree = state.tree.Fork(&tx.store)
	return tx
}

// nodeReader returns the reader for this transaction's view of the tree.
// A read-only transaction has no private changes, so it reads its pinned snapshot directly.
// The snapshot does not change while the transaction runs, and traversal does not check empty private maps at every node.
func (tx *Tx) nodeReader() btree.NodeReader {
	if tx.readOnly {
		return tx.store.committed
	}
	return &tx.store
}

// Update runs fn in one read-write transaction. The callback can read and write buckets. A read in fn can see a write made earlier in the same fn.
//
// If fn returns nil, Update commits all changes together. Other database operations can then read them. If fn returns an error, Update discards all changes. It returns that error unless a shared WAL commit fails, as described below.
//
// A write that fails after it changed the transaction, for example because of a storage read error, stops the transaction. Every later operation in fn returns [ErrTxFailed]. Update then discards all changes and returns [ErrTxFailed], also when fn returns nil. A write that rejects its input, for example with [ErrKeyTooLarge], changes nothing, so fn can continue.
//
// If a write or sync of the write-ahead log fails during the commit, Update returns an error that matches [ErrWALWriteFailed]. The changes can be saved or lost, because the failed write can still reach storage. The DB then stops. Later transactions, reads, writes, and backups return the same error without calling fn. Close the DB and open it again. Then check the data before you repeat a change that is not safe to apply twice.
//
// Only one Update callback runs at a time. Update does not wait for [DB.View] callbacks or [DB.Get] calls, and they do not wait for Update.
// A read operation that starts before Update commits does not see the changes. A read operation that starts after Update returns nil sees them.
//
// For a file database in [SyncFull] mode, concurrent Update calls can share one WAL commit. KVLite still runs each callback alone. A later callback can read changes from an earlier successful callback in the same batch before those changes are durable. If the WAL commit fails, Update returns the commit error for each callback that changed data or ran after an earlier change in the batch. That error replaces an error that fn returned, because fn could read changes that the failed commit discards. Act outside the database only after Update returns nil. A memory database commits each callback without a log or file operations.
//
// Do not start another transaction from fn. Use the Tx passed to fn. If fn panics, Update discards its changes before the panic continues.
func (db *DB) Update(transaction func(tx *Tx) error) error {
	if !db.groupsCommits() {
		return db.updateNow(transaction)
	}
	if err := db.beginWriteOperation(); err != nil {
		return err
	}
	defer db.endOperation()
	return db.submitDurableUpdate(transaction, false)
}

// updateManaged is [DB.Update] for a callback that runs no caller code, such as the callback of [DB.Put].
// Such a callback cannot call runtime.Goexit, so a group commit runs it without a separate goroutine.
func (db *DB) updateManaged(transaction func(tx *Tx) error) error {
	if !db.groupsCommits() {
		return db.updateNow(transaction)
	}
	if err := db.beginWriteOperation(); err != nil {
		return err
	}
	defer db.endOperation()
	return db.submitDurableUpdate(transaction, true)
}

// groupsCommits reports whether Update calls share group commits: a file database in [SyncFull] mode.
func (db *DB) groupsCommits() bool {
	return !db.memory && db.options.Synchronous == SyncFull
}

// updateNow is [DB.Update] for a handle that does not group commits.
// The callback does not escape, so a caller can pass a closure that stays on its stack.
func (db *DB) updateNow(transaction func(tx *Tx) error) error {
	if err := db.beginWriteOperation(); err != nil {
		return err
	}
	defer db.endOperation()
	db.operationMu.Lock()
	defer db.operationMu.Unlock()
	return db.updateDirect(transaction)
}

func (db *DB) updateDirect(transaction func(tx *Tx) error) error {
	if err := db.writeFailure(); err != nil {
		return err
	}
	tx := newWriteTx(db, writeBatchState{meta: db.index.NewestSnapshot().Meta})
	tx.tree.UseParentStorage(db.spareParents)
	db.spareParents = nil
	defer func() {
		tx.closed = true
		tx.releaseSpentImages()
		tx.keepSpareMaps()
	}()

	err := transaction(tx)
	tx.releaseSpentImages()
	if err != nil {
		return err
	}
	// A callback can ignore a failed write and return nil. The half-changed transaction must not commit.
	if tx.failure != nil {
		return tx.failure
	}
	needsCheckpoint, err := tx.commit()
	if err != nil {
		return err
	}
	if needsCheckpoint {
		// The WAL commit succeeded. A checkpoint failure must not turn this
		// committed transaction into a reported failure.
		// The sync of the WAL truncate saves the header sync of the next commit.
		if db.checkpointWAL() == nil {
			_ = db.wal.SyncTruncate()
		}
	}

	return nil
}

// commit prepares, writes to the WAL (file mode), stages page versions in the index, and publishes the new snapshot.
// The caller holds operationMu.
// A true result requests checkpoint maintenance; the caller chooses when to acknowledge success.
func (tx *Tx) commit() (bool, error) {
	db := tx.db
	// The callback returned, so no caller holds bytes of a node, and the repair of moved nodes can change them in place.
	tx.managed = true
	if err := tx.prepareCommit(); err != nil {
		return false, err
	}
	// A large private node can share a committed image or a mapped page, which a later checkpoint or commit can change.
	for _, node := range tx.store.dirty {
		node.OwnImage()
	}

	var retired map[page.ID]struct{}
	if tx.allocationOwned {
		retired = tx.allocation.WALRetiredPages()
	}

	var txid wal.TxID
	var needsCheckpoint bool
	pageSize := tx.meta.PageSize()
	if db.memory {
		// Memory mode (no WAL file): stage dirty node images directly into the index.
		txid = db.index.NewestTxID() + 1
		db.index.PublishRetired(txid, retired)
		for id, node := range tx.store.dirty {
			record := nodeRecord(node, pageSize)
			db.index.Push(id, &mvcc.PageVersion{Page: wal.CommittedPage{Header: wal.RecordHeader{Type: wal.RecordTypeNode, PageID: id, TxID: txid}, Payload: record.Image, Pooled: record.Pooled}})
		}
	} else {
		// Step 1 (Disk I/O): write changed pages, allocation records, and metadata to the WAL file.
		nodes, encodedMeta := makeWALCommitData(db.walNodes, tx.store.dirty, tx.meta, tx.metaDirty, pageSize)
		// The next commit uses the list storage again, without the nodes of this commit.
		defer func() {
			clear(nodes)
			if cap(nodes) > 0 && cap(nodes) <= maxRetainedWALNodes {
				db.walNodes = nodes[:0]
			}
		}()
		var allocationPages []wal.AllocationRecord
		if tx.allocationOwned {
			allocationPages = tx.allocation.PageRecords()
		}
		if len(nodes) == 0 && len(allocationPages) == 0 && len(encodedMeta) == 0 {
			return false, nil
		}
		var pages []wal.CommittedPage
		var err error
		txid, pages, needsCheckpoint, err = db.wal.Commit(nodes, allocationPages, encodedMeta, db.index.PatchBase, db.index.CheckpointCanCopy())
		defer db.wal.ReleasePages()
		if err != nil {
			return false, err
		}

		// Step 2 (Index): stage the committed page versions behind the current snapshot.
		if txid != 0 {
			db.index.PublishCommit(txid, pages, retired)
		}
	}

	allocation := db.index.NewestSnapshot().Allocation
	if tx.allocationOwned {
		allocation = tx.allocation.Publish()
		db.stats.PagesReused += tx.allocation.PagesReused()
		db.stats.PagesRetired += tx.allocation.PagesRetired()
		db.stats.TailPagesReclaimed += tx.allocation.TailPagesRemoved()
	}
	if txid == 0 {
		// The WAL holds no new version: every page, the metadata page, and each allocation page equals its WAL image.
		// So the newest snapshot already reads this state, and its metadata and allocation bits equal the new ones.
		// Keep that snapshot, because a new one would need its transaction ID.
		return needsCheckpoint, nil
	}

	// Step 3 (Snapshot): flip index.newest so new readers atomically see the whole commit.
	db.publishSnapshot(txid, tx.meta, allocation)
	return needsCheckpoint, nil
}

// writableAllocation gives this callback its own allocation changes.
// A failed callback cannot change allocation work from an earlier callback in the batch.
func (tx *Tx) writableAllocation() *freelist.Changes {
	tx.writableMeta()
	if tx.allocationOwned {
		return tx.allocation
	}
	if tx.allocation != nil {
		tx.allocation = tx.allocation.Clone()
	} else {
		tx.allocation = freelist.NewChanges(tx.db.index.NewestSnapshot().Allocation)
	}
	tx.allocationOwned = true
	return tx.allocation
}

// writableMeta copies metadata before this callback can change it.
// Stable value updates keep the committed metadata without an allocation.
func (tx *Tx) writableMeta() *page.Meta {
	if !tx.metaOwned {
		meta := *tx.meta
		tx.meta = &meta
		tx.metaOwned = true
	}
	return tx.meta
}

// makeWALCommitData returns one node record for each changed data page, in page-ID order.
// Repeated node changes produce one node record.
// The order does not depend on map order, so the same changes always write the same WAL bytes.
// When metadata changed, encodedMeta contains its new image. Otherwise, encodedMeta is nil.
// nodes is reused storage for the result.
func makeWALCommitData(nodes []wal.NodeRecord, dirty map[page.ID]*btree.MutableNode, meta *page.Meta, metaDirty bool, pageSize int64) ([]wal.NodeRecord, []byte) {
	if len(dirty) == 0 && !metaDirty {
		return nil, nil
	}

	var encodedMeta []byte
	nodes = slices.Grow(nodes[:0], len(dirty))
	for _, node := range dirty {
		nodes = append(nodes, nodeRecord(node, pageSize))
	}
	if len(nodes) > 1 {
		slices.SortFunc(nodes, func(left, right wal.NodeRecord) int {
			return cmp.Compare(left.PageID(), right.PageID())
		})
	}
	if metaDirty {
		meta.AdvanceGeneration()
		meta.RefreshChecksum()
		encodedMeta = page.EncodeMeta(meta)
	}
	return nodes, encodedMeta
}

// keepSpentImage keeps image, which the callback replaced, for the pool.
// The pool takes only page buffers, and at most maxImageBufferBytes of them.
// A caller that still holds bytes of an old image keeps that image alive.
func (tx *Tx) keepSpentImage(image []byte) {
	if isPageBuffer(image, tx.meta.PageSize()) && int64(len(tx.spentImages)+1)*tx.meta.PageSize() <= maxImageBufferBytes {
		tx.spentImages = append(tx.spentImages, image)
	}
}

// releaseSpentImages gives the node images that the callback replaced back to the pool.
// The callback returned, so no caller holds their bytes.
func (tx *Tx) releaseSpentImages() {
	for _, image := range tx.spentImages {
		tx.db.returnImageBuffer(image)
	}
	tx.spentImages = nil
}

// nodeRecord returns the WAL record of the image of node, a private node that owns its image.
// An image in a page buffer goes back to the pool after no reader can read its committed version.
// Any private image with the capacity of one page can go to the pool.
func nodeRecord(node *btree.MutableNode, pageSize int64) wal.NodeRecord {
	image := node.Image()
	head, tail := node.UnchangedEntries()
	return wal.NodeRecord{Image: image, UnchangedHead: head, UnchangedTail: tail, Pooled: isPageBuffer(image, pageSize)}
}

// View runs fn in one read-only transaction. Every read in fn sees the same committed database state: the newest state when View starts. Writes through the Tx or its buckets return [ErrTxNotWritable].
//
// View callbacks run at the same time as each other and as a [DB.Update] callback. View does not wait for Update, and Update does not wait for View.
// A View callback that runs for a long time keeps the page versions of its state in memory, and a checkpoint cannot copy newer versions to the main file until it returns.
// The write-ahead log can then grow past [Options.CheckpointThresholdBytes].
//
// [DB.Close] waits until fn returns.
// After Close starts, View returns [ErrDatabaseNotOpen] without calling fn.
//
// Do not start another transaction from fn. Use the Tx passed to fn. View returns the error from fn. If fn panics, View closes the transaction before the panic continues. After [ErrWALWriteFailed] or [ErrDatabaseWriteFailed], View returns that error without calling fn.
func (db *DB) View(transaction func(tx *Tx) error) error {
	// The read operation and its pin last until fn returns.
	pin, err := db.beginRead()
	if err != nil {
		return err
	}
	defer db.index.Unpin(pin)
	if err := db.writeFailure(); err != nil {
		return err
	}
	tx := newReadTx(db, pin.Snapshot)
	defer func() { tx.closed = true }()
	return transaction(tx)
}

// Writable reports whether tx accepts writes. It returns true only inside an active [DB.Update] callback, and returns false for a [DB.View] transaction or after either callback has returned.
func (tx *Tx) Writable() bool {
	return !tx.readOnly && !tx.closed
}

func (tx *Tx) writableError() error {
	if tx.closed {
		return ErrTxClosed
	}
	if tx.readOnly {
		return ErrTxNotWritable
	}
	return tx.failure
}

// keepFailure records *err when it stopped a write after that write changed this transaction.
// changes is the value of tx.changes from before the write started.
// The private tree can then be half changed, so every later operation and the end of the callback return [ErrTxFailed].
// An error before the first change, such as a rejected key, leaves the transaction usable.
func (tx *Tx) keepFailure(changes uint64, err *error) {
	if *err != nil && tx.changes != changes && tx.failure == nil {
		tx.failure = fmt.Errorf("%w: %w", ErrTxFailed, *err)
	}
}

// putCatalogEntry writes entry to the transaction's top-level tree and records
// a replacement catalog root in the transaction metadata.
func (tx *Tx) putCatalogEntry(entry btree.Entry) error {
	newRoot, err := tx.tree.PutEntry(tx.meta.Root(), entry)
	if err != nil {
		return err
	}
	if newRoot != tx.meta.Root() {
		tx.writableMeta().SetRoot(newRoot)
		tx.metaDirty = true
	}
	return nil
}

// persist writes raw records to the WAL and stages them in the index.
// Used by database initialization and recovery tests; normal commits run inline in [Tx.commit].
func (db *DB) persist(nodes []wal.NodeRecord, allocationPages []wal.AllocationRecord, encodedMeta []byte) error {
	txid, pages, _, err := db.wal.Commit(nodes, allocationPages, encodedMeta, db.index.PatchBase, db.index.CheckpointCanCopy())
	defer db.wal.ReleasePages()
	if err != nil || txid == 0 {
		return err
	}
	db.index.PublishCommit(txid, pages, nil)
	return nil
}
