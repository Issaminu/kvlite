package kvlite

import (
	"fmt"
	"slices"

	"github.com/Issaminu/kvlite/internal/btree"
	"github.com/Issaminu/kvlite/internal/page"
)

// txTreeStore owns transaction visibility, private edits, and allocation changes.
// Parent paths and reference repair belong to Tree.
// Each changed node is a private [btree.MutableNode].
// Until the commit preparation, its storage page count is the span length of the committed node.
type txTreeStore struct {
	tx        *Tx
	committed btree.NodeReader
	baseDirty map[page.ID]*btree.MutableNode
	dirty     map[page.ID]*btree.MutableNode
}

func (store *txTreeStore) PageSize() int64 { return store.tx.meta.PageSize() }

func (store *txTreeStore) Writable() bool { return store.tx.Writable() }

// privateNode returns the changed node of id in this callback or in an earlier callback of the batch.
func (store *txTreeStore) privateNode(id page.ID) (*btree.MutableNode, bool) {
	if len(store.dirty) != 0 {
		if node, ok := store.dirty[id]; ok {
			return node, true
		}
	}
	if len(store.baseDirty) != 0 {
		if node, ok := store.baseDirty[id]; ok {
			return node, true
		}
	}
	return nil, false
}

// ReadNode resolves this callback, earlier successful batch callbacks, then committed storage.
// It makes no copy of the node.
func (store *txTreeStore) ReadNode(id page.ID) (btree.Node, error) {
	if node, ok := store.privateNode(id); ok {
		return node.ReadOnly(), nil
	}
	return store.committed.ReadNode(id)
}

// checkCommitted runs the complete node check on a committed node before the transaction copies it.
// An index version was checked when it was made or recovered, so only a main-file node needs the check.
func (store *txTreeStore) checkCommitted(node btree.Node) error {
	db := store.tx.db
	if db.index.Lookup(node.PageID(), db.index.newestTxID()) != nil {
		return nil
	}
	return node.Check()
}

// EditNode returns the private node of id that this callback can change (see [btree.Store]).
// The first edit copies the node into a page buffer of the pool.
func (store *txTreeStore) EditNode(id page.ID) (*btree.MutableNode, error) {
	if err := store.tx.writableError(); err != nil {
		return nil, err
	}
	// The caller changes the returned node, so each call is a change.
	store.tx.changes++
	if node, ok := store.dirty[id]; ok {
		if !store.tx.managed {
			// A read in this callback can hold bytes of the node, so the change goes to new storage.
			// The old storage goes back to the pool after the callback.
			store.tx.keepSpentImage(node.MoveTo(store.pageBufferFor(node.ImageSize())))
		}
		return node, nil
	}
	if earlier, ok := store.baseDirty[id]; ok {
		// A node of an earlier callback of the batch stays unchanged, because a failed callback must not change it.
		node := earlier.Copy(store.pageBufferFor(earlier.ImageSize()))
		store.dirty[id] = node
		return node, nil
	}
	view, err := store.committed.ReadNode(id)
	if err != nil {
		return nil, err
	}
	if err := store.checkCommitted(view); err != nil {
		return nil, err
	}
	// A node larger than a page shares the committed image until its first change, so it needs no page buffer.
	node := view.Copy(store.pageBufferFor(view.ImageSize()), store.PageSize())
	store.dirty[id] = node
	return node, nil
}

// pageBufferFor returns a page buffer of the pool for an image of size bytes, or nil for an image that fills a page or is larger.
// An image that fills a page has no free capacity in a page buffer, so the node shares it (see btree.MutableNode.MoveTo).
func (store *txTreeStore) pageBufferFor(size int) []byte {
	if int64(size) >= store.PageSize() {
		return nil
	}
	return store.tx.db.takeImageBuffer()
}

// StageNode records node, a new node of this callback, as the private content of its page (see [btree.Store]).
func (store *txTreeStore) StageNode(node *btree.MutableNode) {
	store.tx.changes++
	store.dirty[node.PageID()] = node
}

// ImageBuffer returns a page buffer of the pool for a new node (see [btree.Store]).
func (store *txTreeStore) ImageBuffer() []byte {
	return store.tx.db.takeImageBuffer()
}

// TakeSplitBuffer returns the split buffer of the database (see [btree.Store]).
func (store *txTreeStore) TakeSplitBuffer() []byte {
	return store.tx.db.takeSplitBuffer()
}

// ReturnSplitBuffer keeps buffer as the split buffer of the database (see [btree.Store]).
func (store *txTreeStore) ReturnSplitBuffer(buffer []byte) {
	store.tx.db.returnSplitBuffer(buffer)
}

// VisitNodeReferences visits the children or nested bucket roots of node id, and then its continuation pages.
// A private node keeps the span of the committed node until the commit preparation, so its continuation pages are the pages of that span.
func (store *txTreeStore) VisitNodeReferences(id page.ID, visit, continuation func(page.ID) error) error {
	if node, ok := store.privateNode(id); ok {
		return btree.VisitNodeReferences(node, visit, continuation)
	}
	node, err := store.committed.ReadNode(id)
	if err != nil {
		return err
	}
	return node.VisitReferences(store.PageSize(), visit, continuation)
}

func (store *txTreeStore) AllocatePage() (page.ID, error) {
	if err := store.tx.writableError(); err != nil {
		return 0, err
	}
	store.tx.changes++
	id, err := store.tx.writableAllocation().allocate(store.tx.meta.LastPage())
	if err != nil {
		return 0, err
	}
	if id > store.tx.meta.LastPage() {
		store.tx.writableMeta().SetLastPage(id)
		store.tx.metaDirty = true
	}
	return id, nil
}

// FreePage defers reuse of the entire node span until commit preparation.
func (store *txTreeStore) FreePage(id page.ID) error {
	if err := store.tx.writableError(); err != nil {
		return err
	}
	store.tx.changes++
	// A private node keeps the span of the committed node until the commit preparation.
	var count int
	if node, ok := store.privateNode(id); ok {
		count = node.StoragePageCount()
	} else {
		view, err := store.committed.ReadNode(id)
		if err != nil {
			return err
		}
		count = view.StoragePageCount(store.PageSize())
	}
	if err := store.tx.writableAllocation().retireSpan(id, count); err != nil {
		return err
	}
	delete(store.dirty, id)
	return nil
}

// spanPages returns the number of storage pages of the image of node.
func (tx *Tx) spanPages(node *btree.MutableNode) int {
	return int(btree.SpanPages(int64(node.ImageSize()), tx.meta.PageSize()))
}

// prepareCommit assigns one consecutive storage span to each changed node.
// Moved nodes and their reference changes stay private until commit.
func (tx *Tx) prepareCommit() error {
	if tx.allocation != nil {
		tx.allocation.forEachRetired(func(id page.ID) { delete(tx.store.dirty, id) })
	}
	if len(tx.store.dirty) == 0 {
		if tx.allocation != nil && len(tx.allocation.retired) != 0 {
			allocation := tx.writableAllocation()
			if allocation.finalize(tx.meta) {
				tx.metaDirty = true
			}
		}
		return nil
	}
	// Equal span lengths keep every head in place, so no parent repair is needed.
	unchangedSpans := true
	for _, node := range tx.store.dirty {
		if tx.spanPages(node) != node.StoragePageCount() {
			unchangedSpans = false
			break
		}
	}
	if !unchangedSpans {
		if err := tx.prepareSpans(); err != nil {
			return err
		}
	}
	if tx.allocation != nil && len(tx.allocation.retired) != 0 {
		allocation := tx.writableAllocation()
		if allocation.finalize(tx.meta) {
			tx.metaDirty = true
		}
	}
	return nil
}

// prepareSpans gives each changed node a consecutive span of the length of its image.
// A node that cannot grow in place moves to a new head, and its parent gets the new page ID.
// Each parent change can make more changed nodes, so it repeats until it prepared every change.
func (tx *Tx) prepareSpans() error {
	prepared := make(map[*btree.MutableNode]bool, len(tx.store.dirty))
	for {
		var pending []page.ID
		for id, node := range tx.store.dirty {
			if !prepared[node] {
				pending = append(pending, id)
			}
		}
		if len(pending) == 0 {
			return nil
		}
		slices.Sort(pending)
		moved := make(map[page.ID]page.ID)
		for _, head := range pending {
			node := tx.store.dirty[head]
			oldCount, count := node.StoragePageCount(), tx.spanPages(node)
			if oldCount <= 0 || page.ID(oldCount)-1 > ^page.ID(0)-head || count <= 0 {
				return fmt.Errorf("node %d has an invalid span: %w", head, btree.ErrInvalid)
			}
			if count > oldCount {
				allocation := tx.writableAllocation()
				if !allocation.extendSpan(head, oldCount, count, tx.meta.LastPage()) {
					newHead, err := allocation.allocateSpan(tx.meta.LastPage(), count)
					if err != nil {
						return err
					}
					if err := allocation.retireSpan(head, oldCount); err != nil {
						return err
					}
					delete(tx.store.dirty, head)
					node.SetPageID(newHead)
					tx.store.dirty[newHead] = node
					moved[head] = newHead
					head = newHead
				}
				last := head + page.ID(count) - 1
				if last > tx.meta.LastPage() {
					tx.writableMeta().SetLastPage(last)
					tx.metaDirty = true
				}
			} else if count < oldCount {
				if err := tx.writableAllocation().retireSpan(head+page.ID(count), oldCount-count); err != nil {
					return err
				}
			}
			node.SetStoragePageCount(count)
			prepared[node] = true
		}
		if len(moved) != 0 {
			if err := tx.repairMovedNodes(moved); err != nil {
				return err
			}
		}
	}
}

// repairMovedNodes delegates relationship changes to Tree and updates bucket handles.
func (tx *Tx) repairMovedNodes(moved map[page.ID]page.ID) error {
	root, err := tx.tree.RepairMoved(tx.meta.Root(), moved)
	if err != nil {
		return err
	}
	if root != tx.meta.Root() {
		tx.writableMeta().SetRoot(root)
		tx.metaDirty = true
	}
	var refresh func(*Bucket)
	refresh = func(bucket *Bucket) {
		if bucket == nil || bucket.deleted {
			return
		}
		if target, ok := moved[bucket.rootPageID]; ok {
			bucket.rootPageID = target
		}
		refresh(bucket.child)
		for _, child := range bucket.children {
			refresh(child)
		}
	}
	refresh(tx.bucket)
	for _, bucket := range tx.buckets {
		refresh(bucket)
	}
	return nil
}
