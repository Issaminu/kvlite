package btree

import (
	"bytes"
	"sort"

	"github.com/Issaminu/kvlite/internal/page"
)

// NewRootNode creates a branch above leftNode and rightNode, copying separator.
// The child IDs identify node heads; separator is the lower bound of the right child.
func NewRootNode(pgid page.ID, leftNode, rightNode page.ID, separator []byte) *MutableNode {
	root := newBranchNode(pgid, leftNode)
	root.insertChild(1, separator, rightNode)
	return root
}

// InsertSplitChild inserts separator and rightNode immediately after the existing child at leftIndex.
// parent must be a branch node, and leftIndex must identify an existing child. It copies separator.
func (parent *MutableNode) InsertSplitChild(leftIndex int, rightNode page.ID, separator []byte) {
	parent.insertChild(leftIndex+1, separator, rightNode)
}

// findSeparatorIndex returns the index of the first separator that is not smaller than key, and whether that separator equals key.
func (n *MutableNode) findSeparatorIndex(key []byte) (int, bool, error) {
	if n.IsLeaf() {
		return 0, false, ErrNotBranchNode
	}
	count := n.EntryCount()
	index := sort.Search(count, func(index int) bool {
		return bytes.Compare(n.separator(index), key) >= 0
	})
	return index, index < count && bytes.Equal(n.separator(index), key), nil
}

// InsertOrReplaceSeparator makes child the child on the right side of the separator key.
// If n has no separator equal to key, it inserts key and child at their sorted positions.
// WAL recovery uses it to replay an entry patch. It copies key.
func (n *MutableNode) InsertOrReplaceSeparator(key []byte, child page.ID) error {
	index, found, err := n.findSeparatorIndex(key)
	if err != nil {
		return err
	}
	if found {
		n.SetChild(index+1, child)
		return nil
	}
	n.insertChild(index+1, key, child)
	return nil
}

// DeleteSeparator removes the separator key and the child on its right side.
// It returns [ErrKeyNotFound] when n has no separator equal to key.
// WAL recovery uses it to replay an entry patch.
func (n *MutableNode) DeleteSeparator(key []byte) error {
	index, found, err := n.findSeparatorIndex(key)
	if err != nil {
		return err
	}
	if !found {
		return ErrKeyNotFound
	}
	n.deleteChild(index + 1)
	return nil
}

// redistributeBranches changes the entry lists and the parent separator if both pages fit.
func redistributeBranches(parent *MutableNode, separatorIndex int, left, right *MutableNode, pageSize, minimumSize int64) bool {
	// Branch entries route searches to child pages. Put the old parent
	// key between these two groups before we select a new key for it.
	pivot, _, _ := chooseRedistribution(parent, separatorIndex, left, right, pageSize, minimumSize)
	if pivot < 0 {
		return false
	}
	all := left.Clone()
	all.appendChild(parent.separator(separatorIndex), right.ChildAt(0))
	all.appendEntries(right, 0, right.EntryCount())
	// The chosen key leaves the child pages and becomes the parent key.
	// The children on either side of it must move with their keys.
	left.truncate(0)
	left.appendEntries(all, 0, pivot)
	right.truncate(0)
	right.SetChild(0, all.ChildAt(pivot+1))
	right.appendEntries(all, pivot+1, all.EntryCount())
	parent.setSeparator(separatorIndex, all.separator(pivot))
	return true
}

// splitBranch removes the promoted separator index and moves the separators after it, with their children, into the new right branch.
func (n *MutableNode) splitBranch(right *MutableNode, index int) {
	right.SetChild(0, n.ChildAt(index+1))
	right.appendEntries(n, index+1, n.EntryCount())
	n.truncate(index)
}

// visitBranchReferences visits each child page of a branch.
func visitBranchReferences(node *MutableNode, visit func(page.ID) error) error {
	for index := range node.ChildCount() {
		if err := visit(node.ChildAt(index)); err != nil {
			return err
		}
	}
	return nil
}
