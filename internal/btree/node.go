package btree

import (
	"bytes"

	"github.com/Issaminu/kvlite/internal/page"
)

// NodeReader searches the pages visible to one database operation.
// Implementations select committed storage or a transaction's private changes.
// The caller must keep the visible tree unchanged during a traversal.
type NodeReader interface {
	// ReadNode returns the read-only node whose first storage page is id.
	// It borrows storage for the enclosing operation's lifetime. An unreadable, unallocated node returns an error, rather than a missing key.
	// Acquisition checks the header and checksum; operations check the entries they use.
	ReadNode(id page.ID) (Node, error)
}

// Node provides read-only access to one leaf or branch image.
// Its entries borrow the image's storage and remain valid only while that storage stays unchanged.
// Obtain a Node through a NodeReader, MutableNode.ReadOnly, ImageNode, or ReadNodeImage. The zero value is invalid.
type Node struct {
	image []byte
}

// EntryCount returns the number of leaf entries or branch separators.
func (view Node) EntryCount() int {
	return nodeEntryCount(view.image)
}

// IsLeaf reports whether the node contains entries rather than child references.
func (view Node) IsLeaf() bool {
	return nodeType(view.image) == NodeTypeLeaf
}

// Entry returns the checked leaf entry at index. Its bytes are read-only and borrow the node. An invalid index or descriptor returns ErrInvalid.
func (view Node) Entry(index int) (Entry, error) {
	if !view.IsLeaf() || index < 0 || index >= view.EntryCount() {
		return Entry{}, ErrInvalid
	}
	// A cursor without a path checks the entry in the same way as a cursor step.
	cursor := Cursor{leaf: view, leafCount: view.EntryCount()}
	if _, err := cursor.position(index); err != nil {
		return Entry{}, err
	}
	flags, key, value := positionEntry(view.image, &cursor.entries)
	return Entry{flags: flags, key: key, value: value}, nil
}

// Child returns the checked branch child at index, from zero through EntryCount.
// A leaf, invalid index, or invalid child reference returns ErrInvalid.
func (view Node) Child(index int) (page.ID, error) {
	if view.IsLeaf() || index < 0 || index > view.EntryCount() {
		return 0, ErrInvalid
	}
	if count := view.EntryCount(); count > 0 {
		if _, err := view.separator(min(index, count-1)); err != nil {
			return 0, err
		}
	}
	id, ok := branchChild(view.image, view.EntryCount(), index)
	if !ok {
		return 0, childError(index)
	}
	return id, nil
}

// Lookup searches one node. A leaf returns an entry and found; a branch returns the child page to search next. A missing leaf key returns found false and child zero.
// includeKey allows a leaf image to omit the matched key.
// Values remain read-only.
func (view Node) Lookup(key []byte, includeKey bool) (entry Entry, found bool, child page.ID, err error) {
	if err = validateLookupKey(key); err != nil {
		return
	}
	if view.IsLeaf() {
		_, found, err = lookupLeafBody(view.image, uint32(view.EntryCount()), key, includeKey, &entry)
	} else {
		child, err = lookupBranchBody(view.image, uint32(view.EntryCount()), key)
	}
	return
}

// lookupLeaf searches a leaf for key, which the caller has already checked.
// It returns the entry and its index when found, or the index where key would go.
func (view Node) lookupLeaf(key []byte) (index int, entry Entry, found bool, err error) {
	if !view.IsLeaf() {
		return 0, Entry{}, false, ErrNotLeafNode
	}
	index, found, err = lookupLeafBody(view.image, uint32(view.EntryCount()), key, true, &entry)
	return
}

// Copy returns a private node with the image of the view, which the caller can change.
// The image of the view is the base image of the node (see [MutableNode.UnchangedEntries]).
// The caller must have checked the view (see [Node.Check]).
// The copy uses buffer when the image fits in it.
// A larger image is shared with the view until the first change of the node, so the storage of the view must stay unchanged until then (see [MutableNode.OwnImage]).
// The storage page count of the node is the span of the view.
func (view Node) Copy(buffer []byte, pageSize int64) *MutableNode {
	node := &MutableNode{
		storageTailPages: uint32(view.StoragePageCount(pageSize) - 1),
		unchanged:        unchangedEntries{view.EntryCount(), view.EntryCount()},
	}
	node.useImage(view.image, buffer)
	return node
}

// Check runs the complete node check: each entry or separator, the key order, and each child reference.
func (view Node) Check() error {
	return checkBody(view.image, true, nil)
}

// EntryAt returns entry index of a checked leaf without checks.
// A checked leaf is a WAL image, a private node, or a node that passed [Node.Check].
// The entry borrows the node.
func (view Node) EntryAt(index int) Entry {
	return leafEntry(view.image, index)
}

// ChildAt returns child index of a checked branch without checks.
func (view Node) ChildAt(index int) page.ID {
	return branchChildID(view.image, index)
}

// SeparatorAt returns separator index of a checked branch without checks.
// It borrows the node.
func (view Node) SeparatorAt(index int) []byte {
	return branchSeparator(view.image, index)
}

// checked checks every entry of the node and returns a read-only MutableNode for work inside this package.
// The result can borrow the storage of the view, so it must not change.
// Mutations must use Store.EditNode.
func (view Node) checked(pageSize int64) (*MutableNode, error) {
	if err := checkBody(view.image, true, nil); err != nil {
		return nil, err
	}
	node := ShareImage(view.image)
	node.SetStoragePageCount(view.StoragePageCount(pageSize))
	return node, nil
}

// ImageSize returns the logical byte size, excluding storage-page padding.
func (view Node) ImageSize() int {
	return len(view.image)
}

// StoragePageCount returns the currently allocated span length, including the head.
func (view Node) StoragePageCount(pageSize int64) int {
	return int(SpanPages(int64(len(view.image)), pageSize))
}

// separator returns the checked branch separator at index.
// It borrows node storage; an invalid index or key returns ErrInvalid.
func (view Node) separator(index int) ([]byte, error) {
	if view.IsLeaf() || index < 0 || index >= view.EntryCount() {
		return nil, ErrInvalid
	}
	return checkedBranchSeparator(view.image, index)
}

func (view Node) search(key []byte) (int, bool, error) {
	if view.IsLeaf() {
		var entry Entry
		return lookupLeafBody(view.image, uint32(view.EntryCount()), key, false, &entry)
	}
	index, _, err := searchBranchBody(view.image, uint32(view.EntryCount()), key)
	return index, false, err
}

func (view Node) prepareDelete(key []byte, bucket bool) (int, bool, error) {
	index, found, err := view.search(key)
	if err != nil || !found {
		return 0, found, err
	}
	entry, err := view.Entry(index)
	if err != nil {
		return 0, false, err
	}
	if (entry.flags&BucketLeafFlag != 0) != bucket {
		return 0, false, ErrIncompatibleValue
	}
	return index, true, nil
}

// ImageNode returns the read-only node of a checked compact image: a WAL image, the image of a private node, or a node that passed [Node.Check].
func ImageNode(image []byte) Node {
	return Node{image: image}
}

// ReadOnly borrows the current image of node without permitting mutation through the result.
// The owner must keep node unchanged while the result is in use.
func (node *MutableNode) ReadOnly() Node {
	return Node{image: node.image}
}

// PageID returns the head page of this node.
func (view Node) PageID() page.ID {
	return nodePageID(view.image)
}

// VisitReferences checks and visits child nodes, then physical continuation pages.
// pageSize is the storage unit used by the reader; callbacks can stop with an error.
func (view Node) VisitReferences(pageSize int64, visit, visitContinuation func(page.ID) error) error {
	if !validPageSize(pageSize) {
		return ErrInvalid
	}
	if err := checkBody(view.image, true, visit); err != nil {
		return err
	}
	if visitContinuation != nil {
		count := uint64(view.StoragePageCount(pageSize))
		for offset := uint64(1); offset < count; offset++ {
			if err := visitContinuation(view.PageID() + page.ID(offset)); err != nil {
				return err
			}
		}
	}
	return nil
}

// visitRange visits the entries of this leaf in [start,end).
// Empty bounds are unbounded. The callback receives read-only borrowed bytes.
func (node Node) visitRange(start, end []byte, visit func(uint32, []byte, []byte) error) error {
	if !node.IsLeaf() {
		return ErrNotLeafNode
	}
	return visitLeafRange(node.image, start, end, visit)
}

// visitReverse visits this leaf's entries from largest to smallest key.
// A callback error stops iteration. The callback bytes borrow the node.
func (node Node) visitReverse(visit func(uint32, []byte, []byte) error) error {
	if !node.IsLeaf() {
		return ErrNotLeafNode
	}
	return visitLeafReverse(node.image, visit)
}

// children returns an iterator over branch children whose ranges intersect [start,end).
// Empty bounds are unbounded. reverse selects descending key order.
// The child IDs are checked before iteration.
// Bounded ranges check only the separator keys that they read; unbounded traversal does not read them.
// VisitReferences checks the full node.
func (node Node) children(start, end []byte, reverse bool) (childIterator, error) {
	if node.IsLeaf() {
		return childIterator{}, ErrNotBranchNode
	}
	count := node.EntryCount()
	image := node.image
	for index := 0; index <= count; index++ {
		if _, ok := branchChild(image, count, index); !ok {
			return childIterator{}, childError(index)
		}
	}
	first, last := 0, count
	if len(start) > 0 {
		index, _, err := node.search(start)
		if err != nil {
			return childIterator{}, err
		}
		first = index
	}
	if len(end) > 0 {
		for index := first; index < count; index++ {
			separator, err := node.separator(index)
			if err != nil {
				return childIterator{}, err
			}
			if bytes.Compare(separator, end) >= 0 {
				last = index
				break
			}
		}
	}
	step := 1
	if reverse {
		first, last, step = last, first, -1
	}
	return childIterator{ids: branchChildren(image), index: first, end: last + step, step: step}, nil
}

// childIterator holds a position in a node's immutable child list.
// It borrows node storage. Its zero value is exhausted.
type childIterator struct {
	ids              []byte
	index, end, step int
}

// next returns the next child page ID, or false when exhausted.
func (children *childIterator) next() (page.ID, bool) {
	if children.index == children.end {
		return 0, false
	}
	index := children.index
	children.index += children.step
	return childIDAt(children.ids, index), true
}
