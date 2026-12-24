package btree

import (
	"github.com/Issaminu/kvlite/internal/page"
)

// BucketLeafFlag marks a leaf value that stores a nested bucket root page ID.
const BucketLeafFlag uint32 = 0x01

// NewLeafNode creates an empty private leaf at head page pgid.
func NewLeafNode(pgid page.ID) *MutableNode {
	return &MutableNode{image: newLeafImage(pgid)}
}

// newLeafNodeIn creates an empty private leaf at head page id, with its image in buffer when buffer can hold a header.
func newLeafNodeIn(buffer []byte, id page.ID) *MutableNode {
	return &MutableNode{image: newLeafImageIn(buffer, id)}
}

// findKeyIndex returns the index of key in leaf n, and true when the leaf holds key.
// For a missing key, the index is the place where key would go.
func (n *MutableNode) findKeyIndex(key []byte) (int, bool, error) {
	index, _, found, err := n.ReadOnly().lookupLeaf(key)
	return index, found, err
}

// leafInsert is a put into a leaf after the search: entry goes to index, and found is true when it replaces the entry there.
type leafInsert struct {
	entry Entry
	index int
	found bool
}

// applyInsert changes a leaf after the caller has checked the operation.
// A replacement keeps the key and changes the flags and the value.
func (n *MutableNode) applyInsert(prepared leafInsert) {
	if prepared.found {
		n.setEntry(prepared.index, prepared.entry.flags, prepared.entry.value)
		return
	}
	n.insertEntry(prepared.index, prepared.entry)
}

func (n *MutableNode) InsertEntry(entry Entry) error {
	if !n.IsLeaf() {
		return ErrNotLeafNode
	}
	index, found, err := n.findKeyIndex(entry.key)
	if err != nil {
		return err
	}
	if found && n.EntryAt(index).flags&BucketLeafFlag != entry.flags&BucketLeafFlag {
		return ErrIncompatibleValue
	}
	n.applyInsert(leafInsert{entry: entry, index: index, found: found})
	return nil
}

// DeleteLeafEntries removes selected entries from a private leaf in one pass.
// n must be a leaf owned by the caller. firstIndex and rest must contain distinct, ascending entry indexes.
func (n *MutableNode) DeleteLeafEntries(firstIndex int, rest []int) {
	if len(rest) == 0 {
		n.image = deleteLeafEntry(n.edit(firstIndex, firstIndex+1), firstIndex)
		return
	}
	// The kept entries move inside the image, so a shared image is copied first.
	n.image = deleteLeafEntries(n.editInPlace(firstIndex, rest[len(rest)-1]+1), firstIndex, rest)
}

// DeleteKey removes the leaf entry that has key. It returns [ErrKeyNotFound] when the leaf has no such entry.
// WAL recovery uses it to replay an entry patch. It removes the entry with DeleteLeafEntries, as the normal delete path does.
func (n *MutableNode) DeleteKey(key []byte) error {
	index, found, err := n.findKeyIndex(key)
	if err != nil {
		return err
	}
	if !found {
		return ErrKeyNotFound
	}
	n.DeleteLeafEntries(index, nil)
	return nil
}

// InsertOrReplaceLeafEntry inserts entry, or it replaces the entry that has the same key.
// Unlike InsertEntry, it does not compare the bucket flags of the two entries: an entry patch can replace a value with a nested bucket in one change, or the reverse.
// WAL recovery uses it to replay an entry patch. It copies the key and value bytes.
func (n *MutableNode) InsertOrReplaceLeafEntry(entry Entry) error {
	index, found, err := n.findKeyIndex(entry.key)
	if err != nil {
		return err
	}
	n.applyInsert(leafInsert{entry: entry, index: index, found: found})
	return nil
}

// leafSeparator returns the shortest prefix of rightMinimum above leftMaximum.
// Both inputs must be nonempty and leftMaximum must sort before rightMinimum.
// The result borrows rightMinimum. Leaf keys stay unchanged.
func leafSeparator(leftMaximum, rightMinimum []byte) []byte {
	common := 0
	for common < len(leftMaximum) && common < len(rightMinimum) && leftMaximum[common] == rightMinimum[common] {
		common++
	}
	return rightMinimum[:common+1]
}

// separatorBetween returns the separator of two neighbor leaves: the shortest prefix of the first key of right that sorts after the last key of left.
// It borrows right.
func separatorBetween(left, right *MutableNode) []byte {
	return leafSeparator(left.EntryAt(left.EntryCount()-1).key, right.EntryAt(0).key)
}

// redistributeLeaves changes the entry lists and the parent separator if both pages fit.
func redistributeLeaves(parent *MutableNode, separatorIndex int, left, right *MutableNode, pageSize, minimumSize int64) bool {
	split, _, _ := chooseRedistribution(parent, separatorIndex, left, right, pageSize, minimumSize)
	if split < 0 {
		return false
	}
	all := left.Clone()
	all.appendEntries(right, 0, right.EntryCount())
	left.truncate(0)
	left.appendEntries(all, 0, split)
	right.truncate(0)
	right.appendEntries(all, split, all.EntryCount())
	parent.setSeparator(separatorIndex, separatorBetween(left, right))
	return true
}

// splitLeaf moves entries from index onward into the new right leaf.
func (n *MutableNode) splitLeaf(right *MutableNode, index int) {
	right.appendEntries(n, index, n.EntryCount())
	n.truncate(index)
}

// visitLeafReferences visits roots of nested buckets stored as leaf values.
func visitLeafReferences(node *MutableNode, visit func(page.ID) error) error {
	for index := range node.EntryCount() {
		entry := node.EntryAt(index)
		if entry.flags&BucketLeafFlag == 0 {
			continue
		}
		child, err := page.DecodeID(entry.value)
		if err != nil {
			return err
		}
		if err := visit(child); err != nil {
			return err
		}
	}
	return nil
}
