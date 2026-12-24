package btree

import (
	"slices"

	"github.com/Issaminu/kvlite/internal/page"
)

// MutableNode contains one logical B+tree node.
// PageID names the head of its consecutive span.
// It holds the compact image of the node: the header and the packed body, with a zero checksum.
// Each change edits that image in place, so the image is always the stored form of the node.
type MutableNode struct {
	image []byte
	// shared is true while image is the storage of another owner, such as a committed image or a mapped page.
	// A shared image has no free capacity, so the first resize of a change builds the changed image in new storage (see resizeImage).
	// An image that fills its storage is shared too, because it has no free capacity either (see useImage).
	shared bool
	// unchanged counts the entries that equal those of the base image, the image that the node was copied from.
	// A WAL entry patch then needs only the entries between them (see [MutableNode.UnchangedEntries]).
	unchanged        unchangedEntries
	storageTailPages uint32 // Allocated pages after the head. Memory only; kept until commit preparation.
}

// unchangedEntries counts the first head entries and the last tail entries of a node that equal those of its base image.
// A new node has no base image, so both counts are zero.
type unchangedEntries struct{ head, tail int }

// UnchangedEntries returns the number of first and last entries of n that equal those of the image that n was copied from.
// The two counts can overlap.
// Both are zero for a new node.
func (n *MutableNode) UnchangedEntries() (head, tail int) {
	return n.unchanged.head, n.unchanged.tail
}

// Image returns the image of n.
// The caller must not change it.
func (n *MutableNode) Image() []byte {
	return n.image
}

// ImageSize returns the length of the image of n.
func (n *MutableNode) ImageSize() int {
	return len(n.image)
}

// newBranchNode creates a private branch at head page pgid with child as its only child.
func newBranchNode(pgid, child page.ID) *MutableNode {
	return &MutableNode{image: newBranchImage(pgid, child)}
}

// ShareImage returns a node with image, a checked node image that the node shares until its first change.
// image must stay unchanged until the node owns its image (see [MutableNode.OwnImage]).
func ShareImage(image []byte) *MutableNode {
	return &MutableNode{image: sealed(image, len(image)), shared: true}
}

// StoragePageCount returns the allocated span length, including the head.
// A private change keeps its previous span length until commit preparation.
func (n *MutableNode) StoragePageCount() int { return int(n.storageTailPages) + 1 }

// SetStoragePageCount records the allocated consecutive span length.
// count includes the head and must be positive.
func (n *MutableNode) SetStoragePageCount(count int) {
	if count < 1 {
		panic("btree: empty node span")
	}
	n.storageTailPages = uint32(count - 1)
}

// IsLeaf reports whether n stores key and value entries.
func (n *MutableNode) IsLeaf() bool {
	return nodeType(n.image) == NodeTypeLeaf
}

func (n *MutableNode) PageID() page.ID {
	return nodePageID(n.image)
}

// SetPageID moves n to the head page pgid.
// The base image belongs to the old page, so no entry counts as unchanged.
func (n *MutableNode) SetPageID(pgid page.ID) {
	setNodePageID(n.editInPlace(0, n.EntryCount()), pgid)
}

func (n *MutableNode) EntryCount() int {
	return nodeEntryCount(n.image)
}

// EntryAt returns the entry at index without copying it.
// For a branch, the entry has only the separator key.
// The entry borrows the node and remains valid until the node changes.
func (n *MutableNode) EntryAt(index int) Entry {
	if !n.IsLeaf() {
		return Entry{key: n.separator(index)}
	}
	return leafEntry(n.image, index)
}

// ChildCount returns the number of children of a branch: one more than its separators.
func (n *MutableNode) ChildCount() int {
	return n.EntryCount() + 1
}

// ChildAt returns child index of a branch.
func (n *MutableNode) ChildAt(index int) page.ID {
	return branchChildID(n.image, index)
}

// separator returns separator index of a branch.
// It borrows the node.
func (n *MutableNode) separator(index int) []byte {
	return branchSeparator(n.image, index)
}

// MoveTo moves the image of n to other storage.
// A caller can then keep bytes that it read from n, and the split buffer can hold a leaf until its split.
// An image that fits buffer with free capacity is copied into buffer.
// Another image stays, and n shares it from now on, so the next change builds the new image in new storage (see edit).
// It returns the old storage when n owned it and left it, and nil otherwise.
func (n *MutableNode) MoveTo(buffer []byte) []byte {
	old, owned := n.image, !n.shared
	n.useImage(old, buffer)
	if owned && !n.shared {
		return old
	}
	return nil
}

// useImage makes image the image of n: a copy in buffer when image fits with free capacity, and otherwise image itself, which n then shares.
// A copy that fills buffer would move to new storage at its next change (see resizeImage), so the copy would only cost time and lose the buffer.
func (n *MutableNode) useImage(image, buffer []byte) {
	if len(image) >= cap(buffer) {
		n.image, n.shared = sealed(image, len(image)), true
		return
	}
	n.image, n.shared = append(buffer[:0], image...), false
	clearNodeChecksum(n.image)
}

// OwnImage copies the image of n to storage of the node when n shares it.
// Call it before the owner of the shared storage can change or unmap it.
func (n *MutableNode) OwnImage() {
	if n.shared {
		n.image, n.shared = copyNodeImage(n.image), false
	}
}

// Copy returns a private copy of n using buffer when the image fits in it.
// It keeps the storage page count and unchanged entry hints of n so a later write-batch callback inherits them.
// A larger image is shared with n until the first change of the copy (see [MutableNode.OwnImage]).
func (n *MutableNode) Copy(buffer []byte) *MutableNode {
	copied := &MutableNode{
		storageTailPages: n.storageTailPages,
		unchanged:        n.unchanged,
	}
	copied.useImage(n.image, buffer)
	return copied
}

// Clone returns a private copy of n with the same page ID.
func (n *MutableNode) Clone() *MutableNode {
	return &MutableNode{image: copyNodeImage(n.image), unchanged: n.unchanged, storageTailPages: n.storageTailPages}
}

const (
	MaxKeySize   = 32768         // 32 KiB
	MaxValueSize = (1 << 31) - 2 // ~2 GiB
)

func validateLookupKey(key []byte) error {
	if len(key) == 0 {
		return ErrKeyRequired
	}
	if len(key) > MaxKeySize {
		return ErrKeyTooLarge
	}
	return nil
}

// NeedsSplit reports whether the node exceeds one page and has enough entries to split.
// A leaf needs two entries.
// A branch needs three keys so both results keep at least two children.
// Fewer large entries use continuation pages.
// Splitting a two-key branch would create a one-child side and make large-key inserts grow the tree by one level at each split.
// The caller must own the node.
func (n *MutableNode) NeedsSplit(pageSize int64) bool {
	minimum := 2
	if !n.IsLeaf() {
		minimum = 3
	}
	return n.EntryCount() >= minimum && int64(n.ImageSize()) > pageSize
}

// entrySize returns the bytes of entry index in the image: its descriptor, key, and value, or for a branch its descriptor, child ID, and key.
func (n *MutableNode) entrySize(index int) int {
	if n.IsLeaf() {
		return leafEntrySize(n.image, index)
	}
	return branchEntrySize(n.image, index)
}

// chooseSplitIndex selects a separator near half a page based on entry bytes while preserving valid left and right node shapes.
// A leaf keeps its separator as the first entry of the right node, while a branch promotes and removes its separator.
func (n *MutableNode) chooseSplitIndex(pageSize int64) (int, error) {
	limit := int(pageSize / 2)
	currSize := 0
	separatorIndex := -1

	for i := range n.EntryCount() {
		currSize += n.entrySize(i)
		if currSize >= limit {
			separatorIndex = i
			break
		}
	}

	if separatorIndex == -1 {
		return -1, ErrNodeNotSaturated
	}

	count := n.EntryCount()
	// The leaf separator remains in the right node, so each side must keep at least one entry.
	if n.IsLeaf() {
		if count < 2 {
			return -1, ErrNodeNotSaturated
		}
		return min(max(separatorIndex, 1), count-1), nil
	}

	if count < 2 {
		return -1, ErrNodeNotSaturated
	}
	// Removing a separator from a two-entry branch leaves one side with no separator and one child page.
	if count == 2 {
		return min(max(separatorIndex, 0), 1), nil
	}
	return min(max(separatorIndex, 1), count-2), nil
}

// splitAt moves the entries from index into right, an empty node of the same type, and returns the separator for the parent.
// A leaf keeps the separator as the first entry of right, and the result borrows right.
// A branch promotes separator index, so the result is a copy.
func (n *MutableNode) splitAt(right *MutableNode, index int) []byte {
	if n.IsLeaf() {
		n.splitLeaf(right, index)
		return separatorBetween(n, right)
	}
	separator := slices.Clone(n.separator(index))
	n.splitBranch(right, index)
	return separator
}

// splitsAfter reports whether leaf n needs a split after applyInsert(prepared): it then has two or more entries and more than pageSize bytes.
func (n *MutableNode) splitsAfter(prepared leafInsert, pageSize int64) bool {
	count := n.EntryCount()
	if !prepared.found {
		count++
	}
	return count >= 2 && int64(n.sizeAfterInsert(prepared)) > pageSize
}

// usesPageBuffer reports whether n owns an image in storage of one page, as a buffer of the image pool is.
func (n *MutableNode) usesPageBuffer(pageSize int64) bool {
	return !n.shared && int64(cap(n.image)) == pageSize
}

// ReplacedPageBuffer returns the page buffer of n after next replaced n as the private node of their page, or nil when no buffer is free.
// The buffer is free when n owns its image in storage of one page, and next owns its image too.
// A node that shares an image can share the image of n, so the buffer then stays with n.
// The caller must not use n after it gives the buffer to another node.
func (n *MutableNode) ReplacedPageBuffer(next *MutableNode, pageSize int64) []byte {
	if n == next || !n.usesPageBuffer(pageSize) || next.shared {
		return nil
	}
	return n.image
}

// redistributionScore describes the two pages that a move of entries between neighbors gives.
// The score is valid only if both pages fit.
// underfull says how many more bytes the pages need to reach the target size.
// imbalance says how far apart their sizes are.
// Smaller values are better.
type redistributionScore struct {
	underfull int64
	imbalance int64
	valid     bool
}

// chooseSiblingRedistribution decides which neighbor should share entries with node.
// It scores left with node and node with right from the entry sizes.
// It changes no node.
//
// First prefer the pair that leaves fewer bytes below the target size.
// If the pairs tie, prefer the pair with sizes closer together.
// An exact tie selects left.
// ok is false if neither pair can make two pages that fit.
func chooseSiblingRedistribution(parent *MutableNode, childIndex int, left, node, right *MutableNode, pageSize, minimumSize int64) (useLeft, ok bool) {
	leftScore := redistributionScore{}
	if left != nil {
		leftScore = scoreRedistribution(parent, childIndex-1, left, node, pageSize, minimumSize)
	}
	rightScore := redistributionScore{}
	if right != nil {
		rightScore = scoreRedistribution(parent, childIndex, node, right, pageSize, minimumSize)
	}

	if !leftScore.valid {
		return false, rightScore.valid
	}
	if !rightScore.valid {
		return true, true
	}

	if rightScore.underfull < leftScore.underfull ||
		rightScore.underfull == leftScore.underfull && rightScore.imbalance < leftScore.imbalance {
		return false, true
	}
	return true, true
}

// scoreRedistribution measures the result of one move from the entry sizes, without a change.
// separatorIndex selects the parent key between left and right.
func scoreRedistribution(parent *MutableNode, separatorIndex int, left, right *MutableNode, pageSize, minimumSize int64) redistributionScore {
	index, leftSize, rightSize := chooseRedistribution(parent, separatorIndex, left, right, pageSize, minimumSize)
	if index < 0 {
		return redistributionScore{}
	}
	underfull, imbalance := redistributionPenalty(leftSize, rightSize, minimumSize)
	return redistributionScore{underfull: underfull, imbalance: imbalance, valid: true}
}

// chooseRedistribution selects where to divide the entries that left and right share, as chooseLeafRedistribution or chooseBranchRedistribution does.
// It also returns the sizes of the two nodes.
func chooseRedistribution(parent *MutableNode, separatorIndex int, left, right *MutableNode, pageSize, minimumSize int64) (index int, leftSize, rightSize int64) {
	prefix := redistributionPrefix(parent, separatorIndex, left, right)
	if left.IsLeaf() {
		return chooseLeafRedistribution(prefix, pageSize, minimumSize)
	}
	return chooseBranchRedistribution(prefix, pageSize, minimumSize)
}

// redistributionPrefix returns prefix[i], the bytes of the first i entries of the list that left and right share: the entries of left, the parent key for branches, then the entries of right.
// separatorIndex selects the parent key between left and right.
func redistributionPrefix(parent *MutableNode, separatorIndex int, left, right *MutableNode) []int64 {
	count := left.EntryCount() + right.EntryCount()
	if !left.IsLeaf() {
		count++
	}
	prefix := make([]int64, 1, count+1)
	add := func(size int) { prefix = append(prefix, prefix[len(prefix)-1]+int64(size)) }
	for index := range left.EntryCount() {
		add(left.entrySize(index))
	}
	if !left.IsLeaf() {
		add(parent.entrySize(separatorIndex))
	}
	for index := range right.EntryCount() {
		add(right.entrySize(index))
	}
	return prefix
}

// mergedChildrenSize checks if left can hold all of right before a merge.
// It counts the bytes that the merged node would write.
// It changes no node.
// For leaves, the parent key already occurs in right.
// For branches, the parent key moves into the merged node, along with the child page IDs.
func mergedChildrenSize(parent *MutableNode, separatorIndex int, left, right *MutableNode) int64 {
	var separator []byte
	if !left.IsLeaf() {
		separator = parent.separator(separatorIndex)
	}
	return int64(joinedImageSize(left.image, right.image, separator))
}

// redistributeChildren moves entries between two adjacent pages that cannot merge.
// It chooses a place to divide their entries, then changes both pages and the parent key between them.
// It returns false without changes if no division makes two pages that fit.
//
// For leaves, the parent must store the first key in the new right page.
// For branches, the old parent key goes between the two entry lists.
// The chosen dividing key then moves from the list into the parent.
func redistributeChildren(parent *MutableNode, separatorIndex int, left, right *MutableNode, pageSize, minimumSize int64) bool {
	if left.IsLeaf() {
		return redistributeLeaves(parent, separatorIndex, left, right, pageSize, minimumSize)
	}
	return redistributeBranches(parent, separatorIndex, left, right, pageSize, minimumSize)
}

// redistributionPenalty measures how well two pages use their space.
// For a target of 64 bytes, pages of 40 and 80 bytes miss the target by 24 bytes in total.
// Their sizes differ by 40 bytes.
// Callers compare the first result before the second, so they first try to make both pages less empty.
func redistributionPenalty(leftSize, rightSize, minimumSize int64) (underfull, imbalance int64) {
	underfull = max(minimumSize-leftSize, 0) + max(minimumSize-rightSize, 0)
	return underfull, max(leftSize-rightSize, rightSize-leftSize)
}

// mergeChildren puts right into left and removes right from their parent.
// The caller first checks that all data will fit in left.
// After this call, the caller returns right's page to the store.
// mergeChildren only reads right, so right can borrow committed storage.
//
// For leaves, the parent's key is already the first key in right.
// For branches, that key exists only in the parent.
// When branches join, the key moves down between their two groups of keys.
func mergeChildren(parent *MutableNode, separatorIndex int, left, right *MutableNode) {
	if !left.IsLeaf() {
		left.appendChild(parent.separator(separatorIndex), right.ChildAt(0))
	}
	left.appendEntries(right, 0, right.EntryCount())
	// The parent no longer needs a key or a child ID for the old right page.
	parent.deleteChild(separatorIndex + 1)
}

// VisitNodeReferences visits child nodes and continuation pages separately.
// visit receives branch children or nested bucket roots. visitContinuation receives storage pages of this node; these pages are not tree children.
// Pass nil for visitContinuation when only child references are needed.
func VisitNodeReferences(node *MutableNode, visit, visitContinuation func(page.ID) error) error {
	if visitContinuation != nil {
		for offset := 1; offset < node.StoragePageCount(); offset++ {
			if err := visitContinuation(node.PageID() + page.ID(offset)); err != nil {
				return err
			}
		}
	}
	if node.IsLeaf() {
		return visitLeafReferences(node, visit)
	}
	return visitBranchReferences(node, visit)
}

// ReplaceReferences changes child or nested-bucket roots named in moved.
// It returns the number of references changed.
// The caller must own n.
func (n *MutableNode) ReplaceReferences(moved map[page.ID]page.ID) (int, error) {
	repaired := 0
	if !n.IsLeaf() {
		for index := range n.ChildCount() {
			if target, ok := moved[n.ChildAt(index)]; ok {
				n.SetChild(index, target)
				repaired++
			}
		}
		return repaired, nil
	}
	for index := range n.EntryCount() {
		entry := n.EntryAt(index)
		if entry.flags&BucketLeafFlag == 0 {
			continue
		}
		root, err := page.DecodeID(entry.value)
		if err != nil {
			return 0, err
		}
		if target, ok := moved[root]; ok {
			n.setEntry(index, entry.flags, page.EncodeID(target))
			repaired++
		}
	}
	return repaired, nil
}

// edit returns the image for a change that replaces entries [first, last), and it records that these entries changed.
// A branch entry is a separator with the child on its right side.
// The change must start with a resize of the image (see resizeImage).
func (n *MutableNode) edit(first, last int) []byte {
	n.recordChange(first, last)
	if n.shared {
		n.shared = false
		return sealed(n.image, len(n.image))
	}
	return n.image
}

// editInPlace returns the image for a change of entries [first, last) that writes bytes of the image before any resize.
// A shared image is copied first.
func (n *MutableNode) editInPlace(first, last int) []byte {
	n.recordChange(first, last)
	n.OwnImage()
	return n.image
}

// childEntries returns the entries [first, last) that a change of child index of a branch changes: the separator on its left side.
// Child zero has no separator on its left side, so the change counts for the first separator.
func (n *MutableNode) childEntries(index int) (first, last int) {
	first = max(index-1, 0)
	return first, min(first+1, n.EntryCount())
}

// recordChange records that the entries [first, last) of n change.
func (n *MutableNode) recordChange(first, last int) {
	n.unchanged.head = min(n.unchanged.head, first)
	n.unchanged.tail = min(n.unchanged.tail, n.EntryCount()-last)
}

// The methods below are the edit steps of a node.
// The layout files hold the byte layout that each one changes.

// insertEntry inserts entry at index of a leaf.
func (n *MutableNode) insertEntry(index int, entry Entry) {
	n.image = insertLeafEntry(n.edit(index, index), index, entry.flags, entry.key, entry.value)
}

// setEntry gives entry index of a leaf new flags and a new value.
func (n *MutableNode) setEntry(index int, flags uint32, value []byte) {
	n.image = setLeafEntry(n.edit(index, index+1), index, flags, value)
}

// insertChild inserts child at index of a branch, with key as the separator on its left side.
func (n *MutableNode) insertChild(index int, key []byte, child page.ID) {
	n.image = insertBranchChild(n.edit(n.childEntries(index)), index, key, child)
}

// appendChild adds child as the last child of a branch, with key as the separator on its left side.
func (n *MutableNode) appendChild(key []byte, child page.ID) {
	n.insertChild(n.ChildCount(), key, child)
}

// SetChild makes child the child at index of a branch.
func (n *MutableNode) SetChild(index int, child page.ID) {
	setBranchChild(n.editInPlace(n.childEntries(index)), index, child)
}

// deleteChild removes child index of a branch and the separator next to it: the separator on its left side, or the first separator for child zero.
func (n *MutableNode) deleteChild(index int) {
	n.image = deleteBranchChild(n.edit(n.childEntries(index)), index)
}

// setSeparator replaces separator index of a branch with key.
func (n *MutableNode) setSeparator(index int, key []byte) {
	n.image = setBranchKey(n.edit(index, index+1), index, key)
}

// appendEntries appends entries [first, last) of source to n.
// A branch entry is a separator with the child on its right side.
func (n *MutableNode) appendEntries(source *MutableNode, first, last int) {
	if first == last {
		return
	}
	count := n.EntryCount()
	if n.IsLeaf() {
		n.image = appendLeafEntries(n.edit(count, count), source.image, first, last)
	} else {
		n.image = appendBranchEntries(n.edit(count, count), source.image, first, last)
	}
}

// truncate keeps the first count entries of n.
// A branch keeps the count+1 children around them.
func (n *MutableNode) truncate(count int) {
	if n.IsLeaf() {
		n.image = truncateLeaf(n.edit(count, n.EntryCount()), count)
	} else {
		n.image = truncateBranch(n.edit(count, n.EntryCount()), count)
	}
}
