package btree

import (
	"bytes"
	"fmt"
	"maps"
	"slices"

	"github.com/Issaminu/kvlite/internal/page"
)

// Store supplies transaction-visible nodes and owns permission to edit them.
type Store interface {
	NodeReader
	// PageSize returns the physical storage page size in bytes.
	PageSize() int64
	// Writable reports whether this transaction permits node and allocation changes.
	Writable() bool
	// EditNode returns a private writable node with the entries that ReadNode returns for the same ID. Repeated edits reuse it.
	// A read-only transaction returns an error.
	EditNode(page.ID) (*MutableNode, error)
	// AllocatePage returns a page ID that no other node uses.
	// It returns an error when the store cannot allocate a page.
	AllocatePage() (page.ID, error)
	// FreePage retires a removed tree node and all of its continuation pages.
	FreePage(page.ID) error
	// StageNode publishes a newly created private node inside the transaction.
	StageNode(*MutableNode)
	// ImageBuffer returns empty storage of one page for the image of a new node, or nil.
	ImageBuffer() []byte
	// TakeSplitBuffer returns empty storage of two pages for a leaf between a change and its split.
	TakeSplitBuffer() []byte
	// ReturnSplitBuffer gives back the storage that TakeSplitBuffer returned.
	ReturnSplitBuffer([]byte)
}

// Tree performs B+tree lookup, insertion, deletion, and repair through a [Store].
// It owns traversal paths and parent links; Store owns node versions and write permission.
type Tree struct {
	store         Store
	parents       map[page.ID]page.ID
	parentsShared bool
	readOnly      bool

	// SkipIdenticalPuts keeps an identical entry clean when the caller requires no durable rewrite.
	SkipIdenticalPuts bool
}

// treePathStep records one move from a branch node to one child node.
// parent is the branch node at the current level.
// childIndex selects the child of parent that the path follows.
type treePathStep struct {
	parent     Node
	childIndex int
}

// NewTree returns a tree that uses store for every node read, write, and page allocation.
func NewTree(store Store) *Tree {
	return &Tree{store: store, readOnly: !store.Writable()}
}

// Fork starts an independent tree traversal over a new transaction store.
// Parent links remain shared until the first change, so a failed batch callback cannot change the links retained by an earlier successful callback.
func (tree *Tree) Fork(store Store) Tree {
	return Tree{store: store, parents: tree.parents, parentsShared: true, SkipIdenticalPuts: tree.SkipIdenticalPuts, readOnly: !store.Writable()}
}

func (tree *Tree) setParent(child page.ID, parent page.ID) {
	if tree.readOnly {
		return
	}
	if previous, ok := tree.parents[child]; ok && previous == parent {
		return
	}
	if tree.parents == nil {
		tree.parents = make(map[page.ID]page.ID)
	} else if tree.parentsShared {
		copied := make(map[page.ID]page.ID, len(tree.parents)+1)
		maps.Copy(copied, tree.parents)
		tree.parents = copied
	}
	tree.parentsShared = false
	tree.parents[child] = parent
}

// Parent returns the saved owner of id. Zero identifies the catalog root.
func (tree *Tree) Parent(id page.ID) (page.ID, bool) {
	parent, ok := tree.parents[id]
	return parent, ok
}

func (tree *Tree) readChild(parent Node, index int) (Node, error) {
	id, err := parent.Child(index)
	if err != nil {
		return Node{}, err
	}
	child, err := tree.store.ReadNode(id)
	if err == nil {
		tree.setParent(id, parent.PageID())
	}
	return child, err
}

func (tree *Tree) reparentChildren(parent *MutableNode) error {
	return VisitNodeReferences(parent, func(child page.ID) error {
		tree.setParent(child, parent.PageID())
		return nil
	}, nil)
}

func (tree *Tree) recordBucketParent(parent page.ID, entry Entry) error {
	if entry.Flags()&BucketLeafFlag == 0 {
		return nil
	}
	id, err := page.DecodeID(entry.Value())
	if err != nil {
		return err
	}
	tree.setParent(id, parent)
	return nil
}

// FindEntryRef searches the tree at root without cursor state.
// Returned bytes are read-only and borrow the transaction. includeKey allows a leaf image to omit the matched key.
// A missing key returns found false.
// An empty or oversized key returns [ErrKeyRequired] or [ErrKeyTooLarge].
func (tree *Tree) FindEntryRef(root page.ID, key []byte, includeKey bool) (Entry, bool, error) {
	if err := validateLookupKey(key); err != nil {
		return Entry{}, false, err
	}
	for {
		node, err := tree.store.ReadNode(root)
		if err != nil {
			return Entry{}, false, err
		}
		entry, found, child, err := node.Lookup(key, includeKey)
		if err != nil {
			return Entry{}, false, err
		}
		if child == 0 {
			if found {
				err = tree.recordBucketParent(root, entry)
			}
			return entry, found, err
		}
		tree.setParent(child, root)
		root = child
	}
}

// validateEntry checks the key and value limits before insertion changes a node.
// Entries larger than one page use continuation pages at commit.
func (tree *Tree) validateEntry(entry Entry) error {
	if err := validateLookupKey(entry.Key()); err != nil {
		return err
	}
	if len(entry.Value()) > MaxValueSize {
		return ErrValueTooLarge
	}
	return nil
}

// PutEntry inserts or replaces entry and returns the resulting root page.
// It checks the entry limits and leaf conflicts before it asks the store for a writable node.
// The store keeps all edits private until the enclosing transaction commits.
// If page allocation fails after a node changes, the caller must discard its private transaction state.
func (tree *Tree) PutEntry(root page.ID, entry Entry) (page.ID, error) {
	return tree.PutEntries(root, []Entry{entry})
}

// PutEntries inserts or replaces entries, which must be in ascending key order, and returns the resulting root page.
// It finds each leaf once and applies all entries of that leaf, until a change moves entries to another node.
// For equal keys, the last entry supplies the stored value.
// The checks and the errors of each entry are those of PutEntry. An error can come after earlier entries changed the tree.
func (tree *Tree) PutEntries(root page.ID, entries []Entry) (page.ID, error) {
	for _, entry := range entries {
		if err := tree.validateEntry(entry); err != nil {
			return 0, err
		}
	}
	var frames [8]treePathStep
	for first := 0; first < len(entries); {
		node, path, err := tree.findLeaf(root, entries[first].key, frames[:0])
		if err != nil {
			return 0, err
		}
		upper, err := upperBound(path)
		if err != nil {
			return 0, err
		}
		// private is the writable node of the leaf, from the first entry that changes the leaf.
		var private *MutableNode
		// moved is true after a change that can move entries to another node, so the next entry needs a new search.
		for moved := false; !moved && first < len(entries) && (upper == nil || bytes.Compare(entries[first].key, upper) < 0); first++ {
			entry := entries[first]
			index, existing, found, err := node.lookupLeaf(entry.key)
			if err != nil {
				return 0, err
			}
			if found {
				if existing.flags&BucketLeafFlag != entry.flags&BucketLeafFlag {
					return 0, ErrIncompatibleValue
				}
				if tree.SkipIdenticalPuts && existing.flags == entry.flags && bytes.Equal(existing.value, entry.value) {
					continue
				}
			}
			moved = true
			// A large one-entry leaf need not change when a new neighboring key arrives.
			// This is a tree split decision independent of how either node is stored.
			if !found && entry.flags == 0 && node.EntryCount() == 1 {
				old, err := node.Entry(0)
				if err != nil {
					return 0, err
				}
				if old.flags == 0 && tree.needsOwnLeaf(old) {
					if root, err = tree.insertNeighbor(root, node, old, entry, path); err != nil {
						return 0, err
					}
					continue
				}
			}
			// A new entry after the last entry of the leaf can be an append to the tree.
			tailInsert := !found && index == node.EntryCount()
			if private == nil {
				if private, err = tree.store.EditNode(node.PageID()); err != nil {
					return 0, err
				}
			}
			// An entry that needs more than one page cannot share its leaf, so it goes into a leaf of its own.
			// The splits after a put into the leaf would give the same leaves, but each split copies the large value again.
			others := private.EntryCount()
			if found {
				others--
			}
			if others > 0 && tree.needsOwnLeaf(entry) {
				if root, err = tree.putLargeEntry(root, private, index, found, entry, path); err != nil {
					return 0, err
				}
				continue
			}
			prepared := leafInsert{entry: entry, index: index, found: found}
			pageStorage := tree.borrowSplitBuffer(private, prepared)
			private.applyInsert(prepared)
			if err := tree.recordBucketParent(private.PageID(), entry); err != nil {
				return 0, err
			}
			// A leaf that needs no split keeps its entries and its path, so the next entry can use them.
			moved = private.NeedsSplit(tree.store.PageSize())
			root, err = tree.finishPut(root, private, path, tailInsert)
			tree.returnSplitBuffer(private, pageStorage)
			if err != nil {
				return 0, err
			}
			// Refresh the read-only view so the next entry in the same leaf sees the updated image slice.
			node = private.ReadOnly()
		}
	}
	return root, nil
}

// upperBound returns the first key after the key range of the leaf at the end of path, or nil for the last leaf of the tree.
// The result borrows a node of path.
func upperBound(path []treePathStep) ([]byte, error) {
	for _, step := range slices.Backward(path) {
		if step.childIndex < step.parent.EntryCount() {
			return step.parent.separator(step.childIndex)
		}
	}
	return nil, nil
}

// borrowSplitBuffer moves leaf to the split buffer of the store when prepared makes a leaf in a page buffer split.
// The leaf needs more than a page only until the split in finishPut, so the change needs no new storage.
// On random inserts in batches of 100, the split buffer cut the time by 17% and the allocated bytes by 27%.
// It returns the page buffer of leaf, or nil when leaf does not move.
func (tree *Tree) borrowSplitBuffer(leaf *MutableNode, prepared leafInsert) []byte {
	pageSize := tree.store.PageSize()
	if !leaf.usesPageBuffer(pageSize) || !leaf.splitsAfter(prepared, pageSize) {
		return nil
	}
	return leaf.MoveTo(tree.store.TakeSplitBuffer())
}

// returnSplitBuffer moves leaf, the left node after its split, back to pageStorage, and gives the split buffer back to the store.
func (tree *Tree) returnSplitBuffer(leaf *MutableNode, pageStorage []byte) {
	if pageStorage == nil {
		return
	}
	tree.store.ReturnSplitBuffer(leaf.MoveTo(pageStorage))
}

// needsOwnLeaf reports whether entry needs more than one page, so it cannot share a leaf.
func (tree *Tree) needsOwnLeaf(entry Entry) bool {
	return int64(oneEntryLeafSize(entry)) > tree.store.PageSize()
}

// insertNeighbor puts entry in a new leaf beside node, which holds only the large entry old.
// node does not change, so its large value is not copied or rewritten.
// The new leaf goes before node when entry sorts first. The parent gets a separator for the new boundary.
func (tree *Tree) insertNeighbor(root page.ID, node Node, old, entry Entry, path []treePathStep) (page.ID, error) {
	id, err := tree.store.AllocatePage()
	if err != nil {
		return 0, err
	}
	neighbor := NewLeafNode(id)
	neighbor.insertEntry(0, entry)
	tree.store.StageNode(neighbor)
	before := bytes.Compare(entry.key, old.key) < 0
	var separator []byte
	if before {
		separator = leafSeparator(entry.key, old.key)
	} else {
		separator = leafSeparator(old.key, entry.key)
	}
	if len(path) == 0 {
		rootID, err := tree.store.AllocatePage()
		if err != nil {
			return 0, err
		}
		left, right := node.PageID(), neighbor.PageID()
		if before {
			left, right = right, left
		}
		parent := NewRootNode(rootID, left, right, separator)
		tree.store.StageNode(parent)
		tree.setParent(left, rootID)
		tree.setParent(right, rootID)
		return rootID, nil
	}
	step := path[len(path)-1]
	parent, err := tree.store.EditNode(step.parent.PageID())
	if err != nil {
		return 0, err
	}
	if before {
		parent.SetChild(step.childIndex, neighbor.PageID())
		parent.InsertSplitChild(step.childIndex, node.PageID(), separator)
	} else {
		parent.InsertSplitChild(step.childIndex, neighbor.PageID(), separator)
	}
	tree.setParent(node.PageID(), parent.PageID())
	tree.setParent(neighbor.PageID(), parent.PageID())
	return tree.finishPut(root, parent, path[:len(path)-1], false)
}

// putLargeEntry puts entry, which needs more than one page, into a leaf of its own, between the entries of leaf before and after it.
// leaf keeps the entries before the large entry, or the large entry when no entry is before it.
// The entries after the large entry, or after the replaced entry when found is true, go to a new leaf.
// The large value is copied once, into its leaf.
func (tree *Tree) putLargeEntry(root page.ID, leaf *MutableNode, index int, found bool, entry Entry, path []treePathStep) (page.ID, error) {
	after := index
	if found {
		after++
	}
	var leaves []*MutableNode
	var rest *MutableNode
	if after < leaf.EntryCount() {
		id, err := tree.store.AllocatePage()
		if err != nil {
			return 0, err
		}
		rest = NewLeafNode(id)
		rest.appendEntries(leaf, after, leaf.EntryCount())
		// Nested buckets in the moved entries now have rest as their parent.
		if err := tree.reparentChildren(rest); err != nil {
			return 0, err
		}
	}
	large := leaf
	if index > 0 {
		id, err := tree.store.AllocatePage()
		if err != nil {
			return 0, err
		}
		large = NewLeafNode(id)
		leaves = append(leaves, large)
	}
	if index < leaf.EntryCount() {
		leaf.truncate(index)
	}
	large.insertEntry(0, entry)
	// A bucket name can need more than a page, so the large entry can be a bucket entry.
	if err := tree.recordBucketParent(large.PageID(), entry); err != nil {
		return 0, err
	}
	if rest != nil {
		leaves = append(leaves, rest)
	}
	return tree.addLeavesAfter(root, leaf, leaves, path)
}

// addLeavesAfter stages leaves, new leaves that follow leaf in key order, and adds each one to the parent of leaf with the separator before it.
// A leaf without a parent gets a new root.
func (tree *Tree) addLeavesAfter(root page.ID, leaf *MutableNode, leaves []*MutableNode, path []treePathStep) (page.ID, error) {
	var parent *MutableNode
	childIndex := 0
	if len(path) == 0 {
		rootID, err := tree.store.AllocatePage()
		if err != nil {
			return 0, err
		}
		parent = newBranchNode(rootID, leaf.PageID())
		tree.store.StageNode(parent)
		tree.setParent(leaf.PageID(), rootID)
		root = rootID
	} else {
		step := path[len(path)-1]
		path = path[:len(path)-1]
		var err error
		if parent, err = tree.store.EditNode(step.parent.PageID()); err != nil {
			return 0, err
		}
		childIndex = step.childIndex
	}
	previous := leaf
	for _, next := range leaves {
		tree.store.StageNode(next)
		parent.InsertSplitChild(childIndex, next.PageID(), separatorBetween(previous, next))
		tree.setParent(next.PageID(), parent.PageID())
		previous, childIndex = next, childIndex+1
	}
	return tree.finishPut(root, parent, path, false)
}

// finishPut splits the changed node and its ancestors as needed.
func (tree *Tree) finishPut(root page.ID, node *MutableNode, path []treePathStep, tailInsert bool) (page.ID, error) {
	pageSize := tree.store.PageSize()
	if tailInsert && node.NeedsSplit(pageSize) {
		for _, step := range path {
			if step.childIndex != step.parent.EntryCount() {
				tailInsert = false
				break
			}
		}
	}
	for node.NeedsSplit(pageSize) {
		if len(path) == 0 {
			// No saved parent remains, so node is the current root.
			// Keep the left result in node and create a new root above both children.
			rightNode, separator, err := tree.splitNode(node, pageSize, tailInsert)
			if err != nil {
				return 0, err
			}
			rootPageID, err := tree.store.AllocatePage()
			if err != nil {
				return 0, err
			}
			parent := NewRootNode(rootPageID, node.PageID(), rightNode.PageID(), separator)
			root = rootPageID
			// node is already staged. Only the new right node and new root need staging.
			tree.store.StageNode(rightNode)
			tree.store.StageNode(parent)
			tree.setParent(node.PageID(), root)
			tree.setParent(rightNode.PageID(), root)
			// rightNode is child 1 of the root.
			// Split it again if one split did not make it small enough.
			if err := tree.splitChildIntoSiblings(parent, rightNode, 1, pageSize, false); err != nil {
				return 0, err
			}
			node = parent
			continue
		}

		// The last path item contains the direct parent of node.
		// Remove it because the next pass can continue with that parent.
		lastStep := len(path) - 1
		parentStep := path[lastStep]
		path = path[:lastStep]

		// A child split adds a separator and a child page ID to its parent.
		// EditNode returns a staged private parent that this operation can change.
		parent, err := tree.store.EditNode(parentStep.parent.PageID())
		if err != nil {
			return 0, err
		}
		// node is child parentStep.childIndex of parent.
		// Keep its left result in that slot and insert each new right sibling after it.
		if err := tree.splitChildIntoSiblings(parent, node, parentStep.childIndex, pageSize, tailInsert); err != nil {
			return 0, err
		}
		// New separators can make the parent too large, so check the parent next.
		node = parent
	}
	return root, nil
}

// splitNode splits a private node that is larger than one page.
// It returns a page allocation error.
// Entry validation and NeedsSplit guarantee a valid split index, so a splitIndex error is an internal tree invariant failure.
func (tree *Tree) splitNode(node *MutableNode, pageSize int64, tailInsert bool) (*MutableNode, []byte, error) {
	pageID, err := tree.store.AllocatePage()
	if err != nil {
		return nil, nil, err
	}
	index, err := tree.splitIndex(node, pageSize, tailInsert)
	if err != nil {
		panic(fmt.Sprintf("btree invariant: split node %d: %v", node.PageID(), err))
	}
	rightNode := tree.newRightNode(node, pageID)
	separator := node.splitAt(rightNode, index)
	if err := tree.reparentChildren(rightNode); err != nil {
		return nil, nil, err
	}
	return rightNode, separator, nil
}

// newRightNode returns the empty node at page id that gets the right part of a split of node.
func (tree *Tree) newRightNode(node *MutableNode, id page.ID) *MutableNode {
	if node.IsLeaf() {
		// The right leaf starts in a page buffer, so its image needs no new storage and can go back to the pool after the commit.
		return newLeafNodeIn(tree.store.ImageBuffer(), id)
	}
	// splitBranch sets the first child.
	return newBranchNode(id, 0)
}

// splitIndex returns the entry at which node splits.
// A global append keeps the earlier keys in their page when they fit in it, so only the new last entry moves.
func (tree *Tree) splitIndex(node *MutableNode, pageSize int64, tailInsert bool) (int, error) {
	last := node.EntryCount() - 1
	if tailInsert && node.IsLeaf() && (last == 1 || int64(node.ImageSize()-node.entrySize(last)) <= pageSize) {
		return last, nil
	}
	return node.chooseSplitIndex(pageSize)
}

// splitChildIntoSiblings splits one child until the right result fits or cannot split.
// A leaf with one large entry or a branch with fewer than three keys uses continuation pages.
// child must be the private node at child childIndex of parent.
// Each split keeps the left result at the current index and inserts the right result at the next index.
// parent must also be private because each split adds one separator and one child page ID to it.
func (tree *Tree) splitChildIntoSiblings(parent, child *MutableNode, childIndex int, pageSize int64, tailInsert bool) error {
	for child.NeedsSplit(pageSize) {
		rightNode, separator, err := tree.splitNode(child, pageSize, tailInsert)
		if err != nil {
			return err
		}
		tree.store.StageNode(rightNode)
		parent.InsertSplitChild(childIndex, rightNode.PageID(), separator)
		tree.setParent(rightNode.PageID(), parent.PageID())
		// If the right half is still too large, split it at its new index.
		child = rightNode
		childIndex++
	}
	return nil
}

// DeleteEntry removes one non-bucket entry from the tree rooted at root.
// It returns the replacement root and true when it removes the key.
// root must identify a node in this tree's store.
// A missing key returns root, false, and nil without changing the tree.
// An empty or oversized key returns [ErrKeyRequired] or [ErrKeyTooLarge].
// A key that identifies a nested bucket returns [ErrIncompatibleValue].
// A successful delete can replace the root and retire unused pages through
// [Store.FreePage]. If a store operation fails after mutation starts, the
// caller must discard the private store changes.
func (tree *Tree) DeleteEntry(root page.ID, key []byte) (page.ID, bool, error) {
	return tree.deleteEntry(root, key, false)
}

// DeleteEntries removes plain keys from one tree. It changes each leaf once
// for keys in that leaf and repairs the leaf before it moves to the next one.
// A missing key has no effect. Duplicate keys have the same effect as one key.
// If a key names a bucket, earlier leaves can already have changed.
// The caller must discard the transaction when it returns an error.
func (tree *Tree) DeleteEntries(root page.ID, keys [][]byte) (page.ID, bool, error) {
	for _, key := range keys {
		if err := validateLookupKey(key); err != nil {
			return root, false, err
		}
	}
	ordered := keys
	if !slices.IsSortedFunc(keys, bytes.Compare) {
		ordered = slices.Clone(keys)
		slices.SortFunc(ordered, bytes.Compare)
	}
	changed := false
	var frames [8]treePathStep
	for first := 0; first < len(ordered); {
		node, path, err := tree.findLeaf(root, ordered[first], frames[:0])
		if err != nil {
			return 0, changed, err
		}
		upper, err := upperBound(path)
		if err != nil {
			return 0, changed, err
		}
		last := first
		for last < len(ordered) && (upper == nil || bytes.Compare(ordered[last], upper) < 0) {
			last++
		}
		firstIndex, previousIndex := -1, -1
		var rest []int
		for _, key := range ordered[first:last] {
			index, found, err := node.prepareDelete(key, false)
			if err != nil {
				return root, changed, err
			}
			if !found || index == previousIndex {
				continue
			}
			if firstIndex < 0 {
				firstIndex = index
			} else {
				if rest == nil {
					rest = make([]int, 0, last-first-1)
				}
				rest = append(rest, index)
			}
			previousIndex = index
		}
		if firstIndex >= 0 {
			leaf, err := tree.store.EditNode(node.PageID())
			if err != nil {
				return 0, changed, err
			}
			leaf.DeleteLeafEntries(firstIndex, rest)
			root, err = tree.repairAfterDelete(root, leaf, path)
			if err != nil {
				return 0, changed, err
			}
			changed = true
		}
		first = last
	}
	return root, changed, nil
}

// DeleteBucketEntry removes one bucket entry and repairs its parent tree.
// The caller must release the pages owned by that bucket.
// If a store operation fails after mutation starts, the caller must discard its private store changes.
func (tree *Tree) DeleteBucketEntry(root page.ID, key []byte) (page.ID, bool, error) {
	return tree.deleteEntry(root, key, true)
}

func (tree *Tree) deleteEntry(root page.ID, key []byte, bucket bool) (page.ID, bool, error) {
	if len(key) == 0 {
		return 0, false, ErrKeyRequired
	}
	if len(key) > MaxKeySize {
		return 0, false, ErrKeyTooLarge
	}

	var frames [8]treePathStep
	node, path, err := tree.findLeaf(root, key, frames[:0])
	if err != nil {
		return root, false, err
	}

	deleteIndex, found, err := node.prepareDelete(key, bucket)
	if err != nil || !found {
		return root, found, err
	}
	leaf, err := tree.store.EditNode(node.PageID())
	if err != nil {
		return 0, false, err
	}
	leaf.DeleteLeafEntries(deleteIndex, nil)

	// Retain valid lower boundaries and repair nodes that became under-full.
	root, err = tree.repairAfterDelete(root, leaf, path)
	if err != nil {
		return 0, false, err
	}
	return root, true, nil
}

// findLeaf returns the leaf for key and the branch path from root to it.
// It appends the path to frames, so a caller can keep a short path in a stack array.
// It saves the parent of each node on that path, so that RepairMoved can find the parents later.
func (tree *Tree) findLeaf(root page.ID, key []byte, frames []treePathStep) (Node, []treePathStep, error) {
	node, err := tree.store.ReadNode(root)
	if err != nil {
		return Node{}, nil, err
	}
	leaf, path, err := findLeaf(tree.store, node, key, frames)
	if err != nil {
		return Node{}, path, err
	}
	for index, step := range path {
		child := leaf.PageID()
		if index+1 < len(path) {
			child = path[index+1].parent.PageID()
		}
		tree.setParent(child, step.parent.PageID())
	}
	return leaf, path, nil
}

// repairAfterDelete merges or redistributes under-full nodes after a deletion.
// Separators are lower bounds: deleting a minimum key leaves its old boundary valid.
// Redistribution writes the boundary that moves. Merges carry a parent boundary
// into the combined branch, so they also preserve the same routing invariant.
func (tree *Tree) repairAfterDelete(root page.ID, node *MutableNode, path []treePathStep) (page.ID, error) {
	pageSize := tree.store.PageSize()
	// Repair below one quarter of a page rather than moving entries after every delete.
	minimumSize := pageSize / 4
	for len(path) > 0 {
		last := len(path) - 1
		step := path[last]
		path = path[:last]
		if node.EntryCount() != 0 && int64(node.ImageSize()) >= minimumSize {
			return root, nil
		}
		parent, err := tree.store.EditNode(step.parent.PageID())
		if err != nil {
			return 0, err
		}
		// Remove an empty leaf without a copy or a change of its neighbor.
		if node.IsLeaf() && node.EntryCount() == 0 && parent.ChildCount() > 1 {
			parent.deleteChild(step.childIndex)
			if err := tree.store.FreePage(node.PageID()); err != nil {
				return 0, err
			}
			node = parent
			continue
		}
		var left, right *MutableNode
		if step.childIndex > 0 {
			left, err = tree.readSibling(parent, step.childIndex-1)
			if err != nil {
				return 0, err
			}
		}
		if step.childIndex+1 < parent.ChildCount() {
			right, err = tree.readSibling(parent, step.childIndex+1)
			if err != nil {
				return 0, err
			}
		}
		// Prefer a merge with the left neighbor when both fit. An empty branch must
		// merge even if the combined image needs more than one storage page.
		if left != nil && (node.EntryCount() == 0 || mergedChildrenSize(parent, step.childIndex-1, left, node) <= pageSize) {
			left, err = tree.store.EditNode(left.PageID())
			if err != nil {
				return 0, err
			}
			mergeChildren(parent, step.childIndex-1, left, node)
			if err := tree.reparentChildren(left); err != nil {
				return 0, err
			}
			if err := tree.store.FreePage(node.PageID()); err != nil {
				return 0, err
			}
			node = parent
		} else if right != nil && (node.EntryCount() == 0 || mergedChildrenSize(parent, step.childIndex, node, right) <= pageSize) {
			mergeChildren(parent, step.childIndex, node, right)
			if err := tree.reparentChildren(node); err != nil {
				return 0, err
			}
			if err := tree.store.FreePage(right.PageID()); err != nil {
				return 0, err
			}
			node = parent
		} else {
			if left == nil && right == nil {
				node = parent
				continue
			}
			useLeft, canRedistribute := chooseSiblingRedistribution(parent, step.childIndex, left, node, right, pageSize, minimumSize)
			if !canRedistribute {
				return root, nil
			}
			// node is private: it is the leaf of the delete or a parent that this repair changed.
			if !useLeft {
				right, err = tree.store.EditNode(right.PageID())
				if err != nil {
					return 0, err
				}
				if !redistributeChildren(parent, step.childIndex, node, right, pageSize, minimumSize) {
					return 0, fmt.Errorf("selected right redistribution: %w", ErrRedistributionInvalid)
				}
				if err := tree.reparentChildren(node); err != nil {
					return 0, err
				}
				if err := tree.reparentChildren(right); err != nil {
					return 0, err
				}
			} else {
				left, err = tree.store.EditNode(left.PageID())
				if err != nil {
					return 0, err
				}
				if !redistributeChildren(parent, step.childIndex-1, left, node, pageSize, minimumSize) {
					return 0, fmt.Errorf("selected left redistribution: %w", ErrRedistributionInvalid)
				}
				if err := tree.reparentChildren(left); err != nil {
					return 0, err
				}
				if err := tree.reparentChildren(node); err != nil {
					return 0, err
				}
			}
			return root, nil
		}
	}
	// A branch with one child no longer needs to be a root.
	current, err := tree.store.ReadNode(root)
	if err != nil {
		return 0, err
	}
	if !current.IsLeaf() && current.EntryCount() == 0 {
		child, err := current.Child(0)
		if err != nil {
			return 0, err
		}
		if err := tree.store.FreePage(root); err != nil {
			return 0, err
		}
		root = child
		tree.setParent(root, 0)
	}
	return root, nil
}

// readSibling returns the checked child at index for a merge or redistribution check.
// The result can borrow a committed node or an earlier callback's node, so the caller must not change it.
// To change a sibling, the caller first gets a private copy with [Store.EditNode].
func (tree *Tree) readSibling(parent *MutableNode, index int) (*MutableNode, error) {
	node, err := tree.readChild(parent.ReadOnly(), index)
	if err != nil {
		return nil, err
	}
	return node.checked(tree.store.PageSize())
}

// RepairMoved updates saved parent references after storage assigns new node heads.
// root identifies the catalog root; all other moved nodes must have a saved owner.
// It returns the relocated catalog root. The changes remain private in Store.
func (tree *Tree) RepairMoved(root page.ID, moved map[page.ID]page.ID) (page.ID, error) {
	parents := make([]page.ID, 0, len(moved))
	for old := range moved {
		parent, ok := tree.parents[old]
		if !ok || parent == 0 {
			if old != root {
				return 0, fmt.Errorf("moved node %d has no parent: %w", old, ErrInvalid)
			}
			continue
		}
		if replacement, ok := moved[parent]; ok {
			parent = replacement
		}
		parents = append(parents, parent)
	}
	slices.Sort(parents)
	for first := 0; first < len(parents); {
		last := first + 1
		for last < len(parents) && parents[last] == parents[first] {
			last++
		}
		parent, err := tree.store.EditNode(parents[first])
		if err != nil {
			return 0, err
		}
		repaired, err := parent.ReplaceReferences(moved)
		if err != nil {
			return 0, err
		}
		if repaired != last-first {
			return 0, fmt.Errorf("parent %d repaired %d moved children, want %d: %w", parent.PageID(), repaired, last-first, ErrInvalid)
		}
		first = last
	}
	// Apply the same relocation to the paths retained for subsequent preparation passes.
	for old, target := range moved {
		parent := tree.parents[old]
		if replacement, ok := moved[parent]; ok {
			parent = replacement
		}
		tree.setParent(target, parent)
	}
	for id, parent := range tree.parents {
		if replacement, ok := moved[parent]; ok {
			tree.setParent(id, replacement)
		}
	}
	if target, ok := moved[root]; ok {
		root = target
	}
	return root, nil
}

// UseParentStorage gives the tree an empty map for its parent links, so a transaction needs no new map.
// The tree owns the map until [Tree.ReleaseParentStorage].
// A nil map changes nothing.
func (tree *Tree) UseParentStorage(parents map[page.ID]page.ID) {
	if tree.parents == nil && !tree.readOnly {
		tree.parents, tree.parentsShared = parents, false
	}
}

// ReleaseParentStorage returns the map of parent links when the tree owns it, and the tree keeps no reference to it.
// It returns nil when the tree has no map or shares it with another tree.
func (tree *Tree) ReleaseParentStorage() map[page.ID]page.ID {
	if tree.parents == nil || tree.parentsShared {
		return nil
	}
	parents := tree.parents
	tree.parents = nil
	return parents
}
