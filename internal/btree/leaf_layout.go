package btree

import (
	"bytes"
	"encoding/binary"

	"github.com/Issaminu/kvlite/internal/page"
)

// A leaf body contains N descriptors, then N packed key and value pairs.
// Each descriptor has four little-endian uint32 fields:
//
//	[0:4]   flags
//	[4:8]   data offset from the start of the node
//	[8:12]  key size
//	[12:16] value size
//
// The key begins at the data offset.
// The value follows the key.
// node_layout.go contains the node header, checksums, and the rules that leaves and branches share.
// Large nodes use one consecutive span.
const leafEntryDescriptorSize = 4 * uint32Size

// leafDescriptorAt returns the offset of descriptor index of a leaf image.
func leafDescriptorAt(index int) int {
	return NodeHeaderSize + index*leafEntryDescriptorSize
}

// leafEntryStart returns the offset of the key of entry index of a leaf image.
// For index equal to the entry count, it returns the end of the image.
func leafEntryStart(image []byte, index int) int {
	if index == nodeEntryCount(image) {
		return len(image)
	}
	_, start, _, _ := leafSpan(image, index)
	return int(start)
}

// putLeafDescriptor writes descriptor index of a leaf image: the entry has flags, and its key starts at offset.
func putLeafDescriptor(image []byte, index int, flags uint32, offset, keySize, valueSize int) {
	at := leafDescriptorAt(index)
	fields := image[at : at+leafEntryDescriptorSize : at+leafEntryDescriptorSize]
	binary.LittleEndian.PutUint32(fields[:4], flags)
	binary.LittleEndian.PutUint32(fields[4:8], uint32(offset))
	binary.LittleEndian.PutUint32(fields[8:12], uint32(keySize))
	binary.LittleEndian.PutUint32(fields[12:16], uint32(valueSize))
}

// shiftLeafOffsets adds delta to the data offset of descriptors [first, last) of a leaf image.
func shiftLeafOffsets(image []byte, first, last, delta int) {
	for index := first; index < last; index++ {
		at := leafDescriptorAt(index) + uint32Size
		field := image[at : at+uint32Size : at+uint32Size]
		binary.LittleEndian.PutUint32(field, uint32(int(binary.LittleEndian.Uint32(field))+delta))
	}
}

// The functions below change a leaf image and keep it packed: the descriptors in key order, then the keys and values in the same order.
// Each function returns the changed image, which uses new storage when the capacity of image is too small.

// insertLeafEntry inserts an entry with flags, key, and value at index of a leaf image.
func insertLeafEntry(image []byte, index int, flags uint32, key, value []byte) []byte {
	count := nodeEntryCount(image)
	at := leafEntryStart(image, index) + leafEntryDescriptorSize
	// The descriptor goes into slot index first, so all data moves up by one descriptor before the new data arrives.
	image = resizeImage(image, leafDescriptorAt(index), 0, leafEntryDescriptorSize)
	setNodeEntryCount(image, count+1)
	shiftLeafOffsets(image, 0, index, leafEntryDescriptorSize)
	// The key and value go before the data of the old entry index, so the data of the later entries moves up.
	image = resizeImage(image, at, 0, len(key)+len(value))
	shiftLeafOffsets(image, index+1, count+1, leafEntryDescriptorSize+len(key)+len(value))
	putLeafDescriptor(image, index, flags, at, len(key), len(value))
	copy(image[at:], key)
	copy(image[at+len(key):], value)
	return image
}

// setLeafEntry gives entry index of a leaf image new flags and a new value.
func setLeafEntry(image []byte, index int, flags uint32, value []byte) []byte {
	_, start, keyEnd, end := leafSpan(image, index)
	oldSize := int(end - keyEnd)
	image = resizeImage(image, int(keyEnd), oldSize, len(value))
	shiftLeafOffsets(image, index+1, nodeEntryCount(image), len(value)-oldSize)
	putLeafDescriptor(image, index, flags, int(start), int(keyEnd-start), len(value))
	copy(image[keyEnd:], value)
	return image
}

// deleteLeafEntry removes entry index from a leaf image.
func deleteLeafEntry(image []byte, index int) []byte {
	count := nodeEntryCount(image)
	_, start, _, end := leafSpan(image, index)
	// The key and value go first, so the data of the later entries moves down.
	image = resizeImage(image, int(start), int(end-start), 0)
	shiftLeafOffsets(image, index+1, count, -int(end-start))
	// The descriptor goes last, so all data moves down by one descriptor.
	shiftLeafOffsets(image, 0, count, -leafEntryDescriptorSize)
	image = resizeImage(image, leafDescriptorAt(index), leafEntryDescriptorSize, 0)
	setNodeEntryCount(image, count-1)
	return image
}

// deleteLeafEntries removes entry first and the entries in rest from a leaf image.
// first and rest must be distinct, ascending entry indexes.
func deleteLeafEntries(image []byte, first int, rest []int) []byte {
	count := nodeEntryCount(image)
	// Move the descriptors of the kept entries down.
	// A descriptor never moves up, so the loop reads each descriptor before it writes over it.
	slot, removed := first, 0
	for index := first + 1; index < count; index++ {
		if removed < len(rest) && rest[removed] == index {
			removed++
			continue
		}
		copy(image[leafDescriptorAt(slot):leafDescriptorAt(slot+1)], image[leafDescriptorAt(index):leafDescriptorAt(index+1)])
		slot++
	}
	// Move the data of the kept entries down, in key order, to follow the smaller directory.
	// The data of an entry never moves up, so it cannot write over data that did not move yet.
	offset := leafDescriptorAt(slot)
	for index := range slot {
		flags, start, keyEnd, end := leafSpan(image, index)
		copy(image[offset:], image[start:end])
		putLeafDescriptor(image, index, flags, offset, int(keyEnd-start), int(end-keyEnd))
		offset += int(end - start)
	}
	image = cutImage(image, offset)
	setNodeEntryCount(image, slot)
	return image
}

// truncateLeaf keeps the first count entries of a leaf image.
func truncateLeaf(image []byte, count int) []byte {
	removed := nodeEntryCount(image) - count
	image = cutImage(image, leafEntryStart(image, count))
	setNodeEntryCount(image, count)
	// The directory gets smaller, so the data of the kept entries moves down.
	shiftLeafOffsets(image, 0, count, -removed*leafEntryDescriptorSize)
	return resizeImage(image, leafDescriptorAt(count), removed*leafEntryDescriptorSize, 0)
}

// appendLeafEntries appends entries [first, last) of the leaf image source to a leaf image.
// source must not use the storage of image.
func appendLeafEntries(image, source []byte, first, last int) []byte {
	if first == last {
		return image
	}
	count, added := nodeEntryCount(image), last-first
	sourceStart, sourceEnd := leafEntryStart(source, first), leafEntryStart(source, last)
	// The keys and values go at the end.
	at := len(image)
	image = resizeImage(image, at, 0, sourceEnd-sourceStart)
	copy(image[at:], source[sourceStart:sourceEnd])
	// The descriptors go after the existing descriptors, so all data moves up by their size.
	directory := added * leafEntryDescriptorSize
	shiftLeafOffsets(image, 0, count, directory)
	image = resizeImage(image, leafDescriptorAt(count), 0, directory)
	copy(image[leafDescriptorAt(count):leafDescriptorAt(count+added)], source[leafDescriptorAt(first):leafDescriptorAt(last)])
	setNodeEntryCount(image, count+added)
	// The copied descriptors have the offsets of source.
	shiftLeafOffsets(image, count, count+added, at+directory-sourceStart)
	return image
}

// newLeafImage returns the image of an empty leaf whose head page is id.
func newLeafImage(id page.ID) []byte {
	return newNodeImage(NodeTypeLeaf, id, 0)
}

// newLeafImageIn returns the image of an empty leaf whose head page is id, in buffer when buffer can hold the header.
func newLeafImageIn(buffer []byte, id page.ID) []byte {
	if cap(buffer) < NodeHeaderSize {
		return newLeafImage(id)
	}
	image := buffer[:NodeHeaderSize]
	clear(image)
	initNodeHeader(image, NodeTypeLeaf, id, 0)
	return image
}

// leafSpan reads descriptor index of a leaf image without checks.
// The key is at image[start:keyEnd], and the value is at image[keyEnd:end].
// The 64-bit sums of the 32-bit fields cannot overflow.
// It makes no calls, so the compiler inlines it in each entry loop.
func leafSpan(image []byte, index int) (flags uint32, start, keyEnd, end uint64) {
	// A constant slice length lets the compiler drop the bounds checks of the loads.
	at := NodeHeaderSize + index*leafEntryDescriptorSize
	fields := image[at : at+leafEntryDescriptorSize : at+leafEntryDescriptorSize]
	flags = binary.LittleEndian.Uint32(fields[:4])
	start = uint64(binary.LittleEndian.Uint32(fields[4:8]))
	keyEnd = start + uint64(binary.LittleEndian.Uint32(fields[8:12]))
	end = keyEnd + uint64(binary.LittleEndian.Uint32(fields[12:16]))
	return flags, start, keyEnd, end
}

// validLeaf reports whether the fields that leafSpan read are valid: the key passes validKey, the value ends inside the image, and the flags and value size are valid.
// A plain value can have up to MaxValueSize bytes.
// A nested bucket entry stores an 8-byte root page ID.
// Every path that reads leaf entries uses this rule, so the node check, lookup, and the reference check accept the same leaves.
// The mapped scans of a one-page leaf check only the flags and value rule (see visitLeafRange).
func validLeaf(flags uint32, start, keyEnd, end, dataStart, imageSize uint64) bool {
	valueSize := end - keyEnd
	return validKey(start, keyEnd, dataStart, imageSize) &&
		(flags == 0 && valueSize <= MaxValueSize || flags == BucketLeafFlag && valueSize == page.IDSize) && end <= imageSize
}

// leafDataStart checks that count descriptors fit in a leaf image of imageSize bytes and returns the offset of the first key, which follows them.
func leafDataStart(imageSize uint64, count uint32) (uint64, error) {
	if uint64(count)*leafEntryDescriptorSize > imageSize-NodeHeaderSize {
		return 0, errEntryCount
	}
	return NodeHeaderSize + uint64(count)*leafEntryDescriptorSize, nil
}

// checkLeafBody checks every entry of one contiguous leaf image.
// visit receives the root page ID of each nested bucket. visit can be nil.
func checkLeafBody(image []byte, exact bool, visit func(page.ID) error) error {
	count := nodeEntryCount(image)
	dataStart, err := leafDataStart(uint64(len(image)), uint32(count))
	if err != nil {
		return err
	}
	imageSize := uint64(len(image))
	next, previous := dataStart, []byte(nil)
	for index := range count {
		flags, start, keyEnd, end := leafSpan(image, index)
		if !validLeaf(flags, start, keyEnd, end, dataStart, imageSize) {
			return entryError(index)
		}
		key := image[start:keyEnd:keyEnd]
		if !inOrder(start, next, previous, key) {
			return entryError(index)
		}
		next, previous = end, key
		// validLeaf accepts a nested bucket entry only with an 8-byte root page ID.
		if flags&BucketLeafFlag != 0 && visit != nil {
			if err := visit(page.ID(binary.LittleEndian.Uint64(image[keyEnd:end]))); err != nil {
				return err
			}
		}
	}
	if exact && next != imageSize {
		return errBodySize
	}
	return nil
}

// lookupLeafBody finds key in a contiguous leaf image with a binary search.
// It reads only the descriptors and keys on the search path.
// The index is the position of the key, or where a missing key would be inserted.
// A found entry is written into entry, which must be the zero Entry.
// Its key and value borrow image.
// Set includeKey to false to omit the key.
func lookupLeafBody(image []byte, entryCount uint32, key []byte, includeKey bool, entry *Entry) (int, bool, error) {
	dataStart, err := leafDataStart(uint64(len(image)), entryCount)
	if err != nil {
		return 0, false, err
	}
	count, imageSize := int(entryCount), uint64(len(image))
	low, high := 0, count
	for low < high {
		middle := (low + high) / 2
		flags, start, keyEnd, end := leafSpan(image, middle)
		if !validLeaf(flags, start, keyEnd, end, dataStart, imageSize) {
			return 0, false, entryError(middle)
		}
		switch comparison := bytes.Compare(image[start:keyEnd], key); {
		case comparison < 0:
			low = middle + 1
		case comparison > 0:
			high = middle
		default:
			entry.flags, entry.value = flags, image[keyEnd:end:end]
			if includeKey {
				entry.key = image[start:keyEnd:keyEnd]
			}
			return middle, true, nil
		}
	}
	// A missing key also checks the descriptor at its sorted position.
	if low < count {
		if flags, start, keyEnd, end := leafSpan(image, low); !validLeaf(flags, start, keyEnd, end, dataStart, imageSize) {
			return 0, false, entryError(low)
		}
	}
	return low, false, nil
}

func visitLeafRange(image, start, end []byte, visit func(uint32, []byte, []byte) error) error {
	count := uint32(nodeEntryCount(image))
	dataStart, err := leafDataStart(uint64(len(image)), count)
	if err != nil {
		return err
	}
	// Each entry must start where the previous entry ends and must end inside the image.
	// The flags must select a plain value or a nested bucket entry with an 8-byte root page ID, as validLeaf requires.
	// A plain value in one page cannot be larger than MaxValueSize, and checkLeafBody checked each image.
	// The scan does not check key sizes: the complete validLeaf check made the scan about 5% slower.
	// The loop values are int values: uint32 and uint64 loop values made the scan about 7% slower.
	next := int(dataStart)
	for index := range int(count) {
		flags, keyStart, keyEnd, valueEnd := leafSpan(image, index)
		if keyStart != uint64(next) || valueEnd > uint64(len(image)) || flags != 0 && (flags != BucketLeafFlag || valueEnd-keyEnd != page.IDSize) {
			return entryError(index)
		}
		next = int(valueEnd)
		key := image[int(keyStart):int(keyEnd):int(keyEnd)]
		if len(start) > 0 && bytes.Compare(key, start) < 0 {
			continue
		}
		if len(end) > 0 && bytes.Compare(key, end) >= 0 {
			return nil
		}
		if err := visit(flags, key, image[int(keyEnd):int(valueEnd):int(valueEnd)]); err != nil {
			return err
		}
	}
	return nil
}

func visitLeafReverse(image []byte, visit func(uint32, []byte, []byte) error) error {
	count := uint32(nodeEntryCount(image))
	dataStart, err := leafDataStart(uint64(len(image)), count)
	if err != nil || count == 0 {
		return err
	}
	// The first entry must start the data area, and the last entry must end inside the image.
	// Then each entry that ends where the following entry starts also ends inside the image.
	last := int(count) - 1
	_, _, _, next := leafSpan(image, last)
	if _, first, _, _ := leafSpan(image, 0); first != dataStart {
		return entryError(0)
	}
	if next > uint64(len(image)) {
		return entryError(last)
	}
	for index := last; index >= 0; index-- {
		flags, keyStart, keyEnd, valueEnd := leafSpan(image, index)
		if keyStart < dataStart || valueEnd != next || flags != 0 && (flags != BucketLeafFlag || valueEnd-keyEnd != page.IDSize) {
			return entryError(index)
		}
		next = keyStart
		if err := visit(flags, image[keyStart:keyEnd:keyEnd], image[keyEnd:valueEnd:valueEnd]); err != nil {
			return err
		}
	}
	return nil
}

// equalLeafEntries counts the equal entries of two leaf images, at most limit, from entry first of base and entry other of target in direction step.
func equalLeafEntries(base, target []byte, first, other, step, limit int) int {
	// Count the entries whose flags and sizes agree.
	// Their data then has the same length on both sides.
	count := 0
	for ; count < limit; count++ {
		baseFlags, baseStart, baseKeyEnd, baseEnd := leafSpan(base, first+count*step)
		targetFlags, targetStart, targetKeyEnd, targetEnd := leafSpan(target, other+count*step)
		if baseFlags != targetFlags || baseKeyEnd-baseStart != targetKeyEnd-targetStart || baseEnd-baseKeyEnd != targetEnd-targetKeyEnd {
			break
		}
	}
	return equalEntryData(base, target, true, first, other, step, count)
}

// leafEntry returns entry index of a checked leaf image.
// The entry borrows the image.
func leafEntry(image []byte, index int) Entry {
	flags, start, keyEnd, end := leafSpan(image, index)
	return Entry{flags: flags, key: image[start:keyEnd:keyEnd], value: image[keyEnd:end:end]}
}

// leafEntrySize returns the bytes of entry index in a leaf image: its descriptor, key, and value.
func leafEntrySize(image []byte, index int) int {
	_, start, _, end := leafSpan(image, index)
	return leafEntryDescriptorSize + int(end-start)
}

// oneEntryLeafSize returns the size of the image of a leaf that holds only entry.
func oneEntryLeafSize(entry Entry) int {
	return leafDescriptorAt(1) + len(entry.key) + len(entry.value)
}

// sizeAfterInsert returns the image size of leaf n after prepared: a new entry, or a new value for a found entry.
func (n *MutableNode) sizeAfterInsert(prepared leafInsert) int {
	if prepared.found {
		return len(n.image) - len(leafEntry(n.image, prepared.index).value) + len(prepared.entry.value)
	}
	return len(n.image) + oneEntryLeafSize(prepared.entry) - NodeHeaderSize
}

// nodeEntries keeps the checked bounds of one leaf entry.
// Adjacent moves reuse those bounds without reading the previous descriptor again.
type nodeEntries struct {
	index                      int
	valid                      bool
	flags                      uint32
	keyStart, keyEnd, valueEnd uint32
}

// positionEntry returns the flags, key, and value of the entry whose bounds checkLeafPosition checked.
// The key and value borrow the image.
// It returns three results from a pointer and builds no Entry, because a cursor step calls it for each entry, and an Entry or a nodeEntries value is kept in memory, not in registers.
func positionEntry(image []byte, position *nodeEntries) (flags uint32, key, value []byte) {
	return position.flags, image[position.keyStart:position.keyEnd:position.keyEnd], image[position.keyEnd:position.valueEnd:position.valueEnd]
}

// checkLeafPosition checks entry index of a leaf image with count entries and stores its bounds in position.
// On entry, position holds the bounds of the entry that the cursor read before.
// When it is the entry before or after index, the check compares with it and reads no other descriptor.
// A failed check leaves position unchanged.
// position is a pointer, because a cursor step calls this function for each entry, and a struct of 6 fields passed by value is copied in and out of memory.
func checkLeafPosition(image []byte, count, index int, position *nodeEntries) error {
	forward := position.valid && index == position.index+1
	backward := position.valid && index == position.index-1
	flags, start, keyEnd, end := leafSpan(image, index)
	dataStart := uint64(leafDescriptorAt(count))
	if !validLeaf(flags, start, keyEnd, end, dataStart, uint64(len(image))) {
		return entryError(index)
	}
	if index == 0 && start != dataStart || index+1 == count && end != uint64(len(image)) {
		return entryError(index)
	}
	if forward {
		if start != uint64(position.valueEnd) || bytes.Compare(image[position.keyStart:position.keyEnd], image[start:keyEnd]) >= 0 {
			return entryError(index)
		}
	} else if backward {
		if end != uint64(position.keyStart) || bytes.Compare(image[start:keyEnd], image[position.keyStart:position.keyEnd]) >= 0 {
			return entryError(index)
		}
	} else if index > 0 {
		previousFlags, previousStart, previousKeyEnd, previousEnd := leafSpan(image, index-1)
		if !validLeaf(previousFlags, previousStart, previousKeyEnd, previousEnd, dataStart, uint64(len(image))) || previousEnd != start || bytes.Compare(image[previousStart:previousKeyEnd], image[start:keyEnd]) >= 0 {
			return entryError(index)
		}
	}
	*position = nodeEntries{index: index, valid: true, flags: flags, keyStart: uint32(start), keyEnd: uint32(keyEnd), valueEnd: uint32(end)}
	return nil
}

// chooseLeafRedistribution finds where to divide the entries between two leaves.
// prefix gives the sizes of the entries, as redistributionPrefix returns them.
// It tries each place between keys. Each result must keep a key and fit in one
// page. It first prefers the fewest bytes below the target across both pages.
// It then prefers pages whose sizes are close.
// It returns -1 if no place works.
// It also returns the sizes of the two leaves.
func chooseLeafRedistribution(prefix []int64, pageSize, minimumSize int64) (best int, leftSize, rightSize int64) {
	count := len(prefix) - 1
	best = -1
	bestUnderfull, bestImbalance := int64(^uint64(0)>>1), int64(^uint64(0)>>1)
	for split := 1; split < count; split++ {
		left := leafImageSize(prefix[split])
		right := leafImageSize(prefix[count] - prefix[split])
		if left > pageSize || right > pageSize {
			continue
		}
		underfull, imbalance := redistributionPenalty(left, right, minimumSize)
		if underfull < bestUnderfull || underfull == bestUnderfull && imbalance < bestImbalance {
			best, bestUnderfull, bestImbalance = split, underfull, imbalance
			leftSize, rightSize = left, right
		}
	}
	return best, leftSize, rightSize
}

// leafImageSize returns the size of a leaf image whose entries have entryBytes bytes.
func leafImageSize(entryBytes int64) int64 {
	return NodeHeaderSize + entryBytes
}
