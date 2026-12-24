package btree

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"github.com/Issaminu/kvlite/internal/page"
)

// A branch body contains N descriptors, N+1 child page IDs, then N packed keys.
// Each descriptor has two little-endian uint32 fields:
//
//	[0:4] data offset from the start of the node
//	[4:8] key size
//
// The child IDs start at NodeHeaderSize + N*branchEntryDescriptorSize.
// Each child ID uses eight bytes.
// A key starts at its descriptor's data offset.
// Child i+1 is on the right side of separator key i.
// node_layout.go contains the shared header, whole-node checksum, and consecutive-page storage rules.
const branchEntryDescriptorSize = 2 * uint32Size

// branchDescriptorAt returns the offset of descriptor index of a branch image.
func branchDescriptorAt(index int) int {
	return NodeHeaderSize + index*branchEntryDescriptorSize
}

// branchChildAt returns the offset of child index of a branch image that has count separators.
func branchChildAt(count, index int) int {
	return NodeHeaderSize + count*branchEntryDescriptorSize + index*page.IDSize
}

// branchKeyStart returns the offset of separator index of a branch image.
// For index equal to the separator count, it returns the end of the image.
func branchKeyStart(image []byte, index int) int {
	if index == nodeEntryCount(image) {
		return len(image)
	}
	start, _ := branchKey(image, index)
	return int(start)
}

// putBranchDescriptor writes descriptor index of a branch image: the key starts at offset.
func putBranchDescriptor(image []byte, index, offset, keySize int) {
	at := branchDescriptorAt(index)
	fields := image[at : at+branchEntryDescriptorSize : at+branchEntryDescriptorSize]
	binary.LittleEndian.PutUint32(fields[:4], uint32(offset))
	binary.LittleEndian.PutUint32(fields[4:8], uint32(keySize))
}

// putBranchChild writes child index of a branch image.
func putBranchChild(image []byte, index int, child page.ID) {
	at := branchChildAt(nodeEntryCount(image), index)
	binary.LittleEndian.PutUint64(image[at:at+page.IDSize:at+page.IDSize], uint64(child))
}

// shiftBranchOffsets adds delta to the key offset of descriptors [first, last) of a branch image.
func shiftBranchOffsets(image []byte, first, last, delta int) {
	for index := first; index < last; index++ {
		at := branchDescriptorAt(index)
		field := image[at : at+uint32Size : at+uint32Size]
		binary.LittleEndian.PutUint32(field, uint32(int(binary.LittleEndian.Uint32(field))+delta))
	}
}

// The functions below change a branch image and keep it packed: the descriptors, the child IDs, then the keys in order.
// Separator i has child i on its left side and child i+1 on its right side.
// Each function returns the changed image, which uses new storage when the capacity of image is too small.

// insertBranchChild inserts child at index of a branch image, with key as the separator on its left side.
// index must be at least one.
func insertBranchChild(image []byte, index int, key []byte, child page.ID) []byte {
	count, keyIndex := nodeEntryCount(image), index-1
	// The key goes before key keyIndex, so the later keys move up.
	at := branchKeyStart(image, keyIndex)
	image = resizeImage(image, at, 0, len(key))
	shiftBranchOffsets(image, keyIndex, count, len(key))
	copy(image[at:], key)
	// The child ID goes into slot index, so all keys move up by one child ID.
	image = resizeImage(image, branchChildAt(count, index), 0, page.IDSize)
	shiftBranchOffsets(image, 0, count, page.IDSize)
	// The descriptor goes into slot keyIndex, so the child IDs and all keys move up by one descriptor.
	shiftBranchOffsets(image, 0, count, branchEntryDescriptorSize)
	image = resizeImage(image, branchDescriptorAt(keyIndex), 0, branchEntryDescriptorSize)
	setNodeEntryCount(image, count+1)
	putBranchDescriptor(image, keyIndex, at+page.IDSize+branchEntryDescriptorSize, len(key))
	putBranchChild(image, index, child)
	return image
}

// deleteBranchChild removes child index of a branch image and the separator next to it: the separator on its left side, or separator zero for child zero.
func deleteBranchChild(image []byte, index int) []byte {
	count, keyIndex := nodeEntryCount(image), max(index-1, 0)
	start, end := branchKey(image, keyIndex)
	// The key goes first, so the later keys move down.
	image = resizeImage(image, int(start), int(end-start), 0)
	shiftBranchOffsets(image, keyIndex+1, count, -int(end-start))
	// The child ID goes next, so all keys move down by one child ID.
	image = resizeImage(image, branchChildAt(count, index), page.IDSize, 0)
	shiftBranchOffsets(image, 0, count, -page.IDSize)
	// The descriptor goes last, so the child IDs and all keys move down by one descriptor.
	shiftBranchOffsets(image, 0, count, -branchEntryDescriptorSize)
	image = resizeImage(image, branchDescriptorAt(keyIndex), branchEntryDescriptorSize, 0)
	setNodeEntryCount(image, count-1)
	return image
}

// setBranchKey replaces separator index of a branch image with key.
func setBranchKey(image []byte, index int, key []byte) []byte {
	start, end := branchKey(image, index)
	image = resizeImage(image, int(start), int(end-start), len(key))
	shiftBranchOffsets(image, index+1, nodeEntryCount(image), len(key)-int(end-start))
	putBranchDescriptor(image, index, int(start), len(key))
	copy(image[start:], key)
	return image
}

// truncateBranch keeps the first count separators of a branch image and the count+1 children around them.
func truncateBranch(image []byte, count int) []byte {
	oldCount := nodeEntryCount(image)
	removed := oldCount - count
	image = cutImage(image, branchKeyStart(image, count))
	image = resizeImage(image, branchChildAt(oldCount, count+1), removed*page.IDSize, 0)
	// The child IDs and the directory get smaller, so the kept keys move down.
	shiftBranchOffsets(image, 0, count, -removed*(page.IDSize+branchEntryDescriptorSize))
	image = resizeImage(image, branchDescriptorAt(count), removed*branchEntryDescriptorSize, 0)
	setNodeEntryCount(image, count)
	return image
}

// appendBranchEntries appends separators [first, last) of the branch image source to a branch image, each with the child on its right side.
// source must not use the storage of image.
func appendBranchEntries(image, source []byte, first, last int) []byte {
	if first == last {
		return image
	}
	count, sourceCount, added := nodeEntryCount(image), nodeEntryCount(source), last-first
	sourceStart, sourceEnd := branchKeyStart(source, first), branchKeyStart(source, last)
	// The keys go at the end.
	at := len(image)
	image = resizeImage(image, at, 0, sourceEnd-sourceStart)
	copy(image[at:], source[sourceStart:sourceEnd])
	// The child IDs go after the existing child IDs, and the descriptors go after the existing descriptors.
	// All keys move up by their size.
	directory := added * (page.IDSize + branchEntryDescriptorSize)
	shiftBranchOffsets(image, 0, count, directory)
	children := branchChildAt(count, count+1)
	image = resizeImage(image, children, 0, added*page.IDSize)
	copy(image[children:], source[branchChildAt(sourceCount, first+1):branchChildAt(sourceCount, last+1)])
	image = resizeImage(image, branchDescriptorAt(count), 0, added*branchEntryDescriptorSize)
	copy(image[branchDescriptorAt(count):branchDescriptorAt(count+added)], source[branchDescriptorAt(first):branchDescriptorAt(last)])
	setNodeEntryCount(image, count+added)
	// The copied descriptors have the offsets of source.
	shiftBranchOffsets(image, count, count+added, at+directory-sourceStart)
	return image
}

// newBranchImage returns the image of a branch whose head page is id, with child as its only child.
func newBranchImage(id, child page.ID) []byte {
	image := newNodeImage(NodeTypeBranch, id, page.IDSize)
	putBranchChild(image, 0, child)
	return image
}

// branchKey reads the key bounds of separator index of a branch image without checks.
// The key is at image[start:end].
// The 64-bit sum of the 32-bit fields cannot overflow.
func branchKey(image []byte, index int) (start, end uint64) {
	// A constant slice length lets the compiler drop the bounds checks of the loads.
	at := NodeHeaderSize + index*branchEntryDescriptorSize
	fields := image[at : at+branchEntryDescriptorSize : at+branchEntryDescriptorSize]
	start = uint64(binary.LittleEndian.Uint32(fields[:4]))
	end = start + uint64(binary.LittleEndian.Uint32(fields[4:8]))
	return start, end
}

// branchChild reads child page ID index of a branch image that has count separators.
// ok is false for a metadata page ID.
func branchChild(image []byte, count, index int) (page.ID, bool) {
	// The child IDs follow the descriptors of the separators.
	at := NodeHeaderSize + count*branchEntryDescriptorSize + index*page.IDSize
	child := page.ID(binary.LittleEndian.Uint64(image[at : at+page.IDSize]))
	return child, !page.IsMetaID(child)
}

func childError(index int) error {
	return fmt.Errorf("read node child %d: %w", index, ErrInvalid)
}

// branchDataStart checks that count separators and count+1 child IDs fit in a branch image of imageSize bytes and returns the offset of the first key, which follows them.
func branchDataStart(imageSize uint64, count uint32) (uint64, error) {
	// Each separator has one descriptor and one child ID.
	// A branch has one more child ID than separators.
	size := uint64(count)*(branchEntryDescriptorSize+page.IDSize) + page.IDSize
	if size > imageSize-NodeHeaderSize {
		return 0, errEntryCount
	}
	return NodeHeaderSize + size, nil
}

// checkBranchBody checks every child ID and separator of one contiguous branch image.
// visit receives each child page ID. visit can be nil.
func checkBranchBody(image []byte, exact bool, visit func(page.ID) error) error {
	count, imageSize := nodeEntryCount(image), uint64(len(image))
	dataStart, err := branchDataStart(imageSize, uint32(count))
	if err != nil {
		return err
	}
	for index := range count + 1 {
		child, ok := branchChild(image, count, index)
		if !ok {
			return childError(index)
		}
		if visit != nil {
			if err := visit(child); err != nil {
				return err
			}
		}
	}
	next, previous := dataStart, []byte(nil)
	for index := range count {
		start, end := branchKey(image, index)
		if !validKey(start, end, dataStart, imageSize) {
			return entryError(index)
		}
		key := image[start:end:end]
		if !inOrder(start, next, previous, key) {
			return entryError(index)
		}
		next, previous = end, key
	}
	if exact && next != imageSize {
		return errBodySize
	}
	return nil
}

// lookupBranchBody returns the child that routes key in a contiguous branch image.
// That child is on the right side of the last separator that is not larger than key, so a key equal to a separator goes right.
// It reads only the separators on the search path.
func lookupBranchBody(image []byte, entryCount uint32, key []byte) (child page.ID, err error) {
	_, child, err = searchBranchBody(image, entryCount, key)
	return
}

func searchBranchBody(image []byte, entryCount uint32, key []byte) (int, page.ID, error) {
	dataStart, err := branchDataStart(uint64(len(image)), entryCount)
	if err != nil {
		return 0, 0, err
	}
	count, imageSize := int(entryCount), uint64(len(image))
	// Find the first separator that is larger than key.
	// Its index is also the index of the child.
	low, high := 0, count
	for low < high {
		middle := (low + high) / 2
		start, end := branchKey(image, middle)
		if !validKey(start, end, dataStart, imageSize) {
			return 0, 0, entryError(middle)
		}
		if bytes.Compare(image[start:end], key) <= 0 {
			low = middle + 1
		} else {
			high = middle
		}
	}
	child, ok := branchChild(image, count, low)
	if !ok {
		return 0, 0, childError(low)
	}
	return low, child, nil
}

// equalBranchEntries counts the equal separators of two branch images in the same way as equalLeafEntries.
// Separator i of a branch owns child i+1.
func equalBranchEntries(base, target []byte, first, other, step, limit int) int {
	baseCount, targetCount := nodeEntryCount(base), nodeEntryCount(target)
	count := 0
	for ; count < limit; count++ {
		baseIndex, targetIndex := first+count*step, other+count*step
		baseStart, baseEnd := branchKey(base, baseIndex)
		targetStart, targetEnd := branchKey(target, targetIndex)
		baseChild, _ := branchChild(base, baseCount, baseIndex+1)
		targetChild, _ := branchChild(target, targetCount, targetIndex+1)
		if baseEnd-baseStart != targetEnd-targetStart || baseChild != targetChild {
			break
		}
	}
	return equalEntryData(base, target, false, first, other, step, count)
}

// branchSeparator returns separator index of a checked branch image.
// It borrows the image.
func branchSeparator(image []byte, index int) []byte {
	start, end := branchKey(image, index)
	return image[start:end:end]
}

// branchChildID returns child index of a checked branch image.
func branchChildID(image []byte, index int) page.ID {
	child, _ := branchChild(image, nodeEntryCount(image), index)
	return child
}

// branchChildren returns the bytes of the child IDs of a branch image.
func branchChildren(image []byte) []byte {
	count := nodeEntryCount(image)
	return image[branchChildAt(count, 0):branchChildAt(count, count+1)]
}

// childIDAt returns child index of the child ID bytes that branchChildren returns.
func childIDAt(children []byte, index int) page.ID {
	at := index * page.IDSize
	return page.ID(binary.LittleEndian.Uint64(children[at : at+page.IDSize]))
}

// setBranchChild replaces child index of a branch image and clears the checksum.
func setBranchChild(image []byte, index int, child page.ID) {
	putBranchChild(image, index, child)
	clearNodeChecksum(image)
}

// branchEntrySize returns the bytes of separator index in a branch image: its descriptor, the child ID on its right side, and its key.
func branchEntrySize(image []byte, index int) int {
	start, end := branchKey(image, index)
	return branchEntryDescriptorSize + page.IDSize + int(end-start)
}

// checkedBranchSeparator checks separator index of a branch image and returns it.
// The check covers the bounds of the key, the packed order, and the key order with the separator before it.
// The separator borrows the image; an invalid separator returns ErrInvalid.
func checkedBranchSeparator(image []byte, index int) ([]byte, error) {
	count := nodeEntryCount(image)
	dataStart, err := branchDataStart(uint64(len(image)), uint32(count))
	if err != nil {
		return nil, err
	}
	start, end := branchKey(image, index)
	if !validKey(start, end, dataStart, uint64(len(image))) {
		return nil, entryError(index)
	}
	if index == 0 && start != dataStart || index+1 == count && end != uint64(len(image)) {
		return nil, entryError(index)
	}
	if index > 0 {
		previousStart, previousEnd := branchKey(image, index-1)
		if !validKey(previousStart, previousEnd, dataStart, uint64(len(image))) || previousEnd != start || bytes.Compare(image[previousStart:previousEnd], image[start:end]) >= 0 {
			return nil, entryError(index)
		}
	}
	return image[start:end:end], nil
}

// chooseBranchRedistribution finds which key should move up to the parent.
// prefix gives the sizes of the entries, as redistributionPrefix returns them.
// The keys before it stay in the left branch. The keys after it stay in the
// right branch. Each branch must keep a key, at least two children, and fit in
// one page. It returns -1 if no key gives that result.
// It also returns the sizes of the two branches.
func chooseBranchRedistribution(prefix []int64, pageSize, minimumSize int64) (best int, leftSize, rightSize int64) {
	count := len(prefix) - 1
	best = -1
	bestUnderfull, bestImbalance := int64(^uint64(0)>>1), int64(^uint64(0)>>1)
	// We need a key on each side of the key that moves up.
	for pivot := 1; pivot < count-1; pivot++ {
		// The key that moves up is in neither branch.
		left := branchImageSize(prefix[pivot])
		right := branchImageSize(prefix[count] - prefix[pivot+1])
		if left > pageSize || right > pageSize {
			continue
		}
		underfull, imbalance := redistributionPenalty(left, right, minimumSize)
		if underfull < bestUnderfull || underfull == bestUnderfull && imbalance < bestImbalance {
			best, bestUnderfull, bestImbalance = pivot, underfull, imbalance
			leftSize, rightSize = left, right
		}
	}
	return best, leftSize, rightSize
}

// branchImageSize returns the size of a branch image whose entries have entryBytes bytes.
// Each entry holds one child page ID, and a branch has one more child than entries.
func branchImageSize(entryBytes int64) int64 {
	return NodeHeaderSize + page.IDSize + entryBytes
}
