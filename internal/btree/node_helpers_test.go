package btree

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"sort"

	"github.com/Issaminu/kvlite/internal/page"
)

// testNode builds a node of kind whose head page is id.
// A leaf gets entries in the given order, without a key-order check, so a test can build an invalid leaf.
// A branch gets the separators of entries and children; a missing child ID is zero.
func testNode(kind NodeType, id page.ID, entries []Entry, children []page.ID) *MutableNode {
	if kind == NodeTypeLeaf {
		node := NewLeafNode(id)
		for index, entry := range entries {
			node.insertEntry(index, entry)
		}
		return node
	}
	child := func(index int) page.ID {
		if index < len(children) {
			return children[index]
		}
		return 0
	}
	node := &MutableNode{image: newBranchImage(id, child(0))}
	for index, entry := range entries {
		node.insertChild(index+1, entry.key, child(index+1))
	}
	return node
}

// testEntries returns the entries of node.
// The entries borrow the node.
func testEntries(node *MutableNode) []Entry {
	entries := make([]Entry, node.EntryCount())
	for index := range entries {
		entries[index] = node.EntryAt(index)
	}
	return entries
}

// testChildren returns the children of a branch.
func testChildren(node *MutableNode) []page.ID {
	if node.IsLeaf() {
		return nil
	}
	children := make([]page.ID, node.ChildCount())
	for index := range children {
		children[index] = node.ChildAt(index)
	}
	return children
}

// testImageSize adds the image sizes of the header and every entry of node.
func testImageSize(node *MutableNode) int {
	size := NodeHeaderSize
	if !node.IsLeaf() {
		size += page.IDSize
	}
	for index := range node.EntryCount() {
		size += node.entrySize(index)
	}
	return size
}

// testChecksum returns the checksum field in the header of node.
func testChecksum(node *MutableNode) uint32 {
	return binary.LittleEndian.Uint32(node.image[nodeChecksumOffset:])
}

// setTestChecksum writes sum in the checksum field of the header of node.
func setTestChecksum(node *MutableNode, sum uint32) {
	binary.LittleEndian.PutUint32(node.image[nodeChecksumOffset:], sum)
}

// firstKey returns the first key of n, or nil for an empty node.
func (n *MutableNode) firstKey() []byte {
	if n.EntryCount() == 0 {
		return nil
	}
	return n.EntryAt(0).key
}

// FindEntryRef looks a key up in this leaf without copying its key or value.
// The returned entry refers to storage owned by the node.
func (n *MutableNode) FindEntryRef(key []byte) (entry Entry, found bool, err error) {
	if !n.IsLeaf() {
		err = ErrNotLeafNode
		return
	}
	entry, found, _, err = LookupNode(n, key)
	return
}

// LookupNode searches one node.
// A leaf returns an entry and a zero child page ID.
// A branch returns the selected child page ID.
// The caller must validate key.
func LookupNode(node *MutableNode, key []byte) (Entry, bool, page.ID, error) {
	if node.IsLeaf() {
		index, found, err := node.findKeyIndex(key)
		if err != nil || !found {
			return Entry{}, found, 0, err
		}
		return node.EntryAt(index), true, 0, nil
	}
	childIndex, err := node.FindChildIndex(key)
	if err != nil {
		return Entry{}, false, 0, err
	}
	childPageID := node.ChildAt(childIndex)
	if childPageID == page.Meta0ID {
		return Entry{}, false, 0, fmt.Errorf("read node child page ID %d: %w", childPageID, ErrInvalid)
	}
	return Entry{}, false, childPageID, nil
}

// Find the correct child node for this key.
// It only returns the correct child for this node, if you actually want to reach the leaf node that has the key, then this function should be called in a loop.
func (n *MutableNode) FindChildIndex(key []byte) (int, error) {
	if n.IsLeaf() {
		return -1, ErrNotBranchNode
	}
	index := sort.Search(n.EntryCount(), func(index int) bool {
		return bytes.Compare(key, n.separator(index)) < 0
	})
	return index, nil
}

// Children returns a copy of the children of a branch.
func (n *MutableNode) Children() []page.ID {
	children := make([]page.ID, n.ChildCount())
	for index := range children {
		children[index] = n.ChildAt(index)
	}
	return children
}

// OverflowPages derives the tail page IDs from the head and count.
// The returned list is private to the caller.
// The node stores no ID list.
func (n *MutableNode) OverflowPages() []page.ID {
	ids := make([]page.ID, n.StoragePageCount()-1)
	for i := range ids {
		ids[i] = n.PageID() + page.ID(i) + 1
	}
	return ids
}

// testCloneView checks every entry of view and returns a private node with its entries.
// For an image, the node shares the storage of the view until its first change.
func testCloneView(view Node, pageSize int64) (*MutableNode, error) {
	return view.checked(pageSize)
}

// testSplit changes n into the left node and returns a new right node at newPageID and its separator key.
// If n has too few entries to split, it returns [ErrNodeNotSaturated] without changing n.
func testSplit(n *MutableNode, newPageID page.ID, pageSize int64) (*MutableNode, []byte, error) {
	index, err := n.chooseSplitIndex(pageSize)
	if err != nil {
		return nil, nil, err
	}
	var right *MutableNode
	if n.IsLeaf() {
		right = NewLeafNode(newPageID)
	} else {
		right = newBranchNode(newPageID, 0)
	}
	return right, n.splitAt(right, index), nil
}
