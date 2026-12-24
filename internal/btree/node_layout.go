package btree

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"github.com/Issaminu/kvlite/internal/checksum"
	"github.com/Issaminu/kvlite/internal/page"
)

// A node image starts with a header of NodeHeaderSize bytes.
// Fields are little-endian.
//
// [0:2] type; [2:10] head page ID; [10:14] entry count;
// [14:18] whole-span CRC32C; [18:22] logical body length.
// The header and body length determine the number of storage pages.
// Only the first page has a header.
// All following pages contain raw body bytes.
// Zero disables the data checksum.
// A calculated CRC of zero is stored as one.

// NodeHeaderSize is the size of a B+tree node header.
const NodeHeaderSize = 22

const (
	nodeTypeOffset       = 0
	nodePageIDOffset     = 2
	nodeEntryCountOffset = 10
	nodeChecksumOffset   = 14
	nodeBodyLengthOffset = 18
)

// NodeType identifies the 16-bit type field of a tree file page.
type NodeType uint16

const (
	// NodeTypeLeaf identifies a node that stores key and value entries.
	NodeTypeLeaf NodeType = 1
	// NodeTypeBranch identifies a node that stores separator keys and child page IDs.
	NodeTypeBranch NodeType = 2
)

const uint32Size = 4
const checksumZeroBlockSize = 4096

var checksumZeroBlock [checksumZeroBlockSize]byte

// nodeEntryCount returns the entry count in the header of a node image.
func nodeEntryCount(image []byte) int {
	return int(binary.LittleEndian.Uint32(image[nodeEntryCountOffset : nodeEntryCountOffset+uint32Size]))
}

// setNodeEntryCount writes the entry count in the header of a node image.
func setNodeEntryCount(image []byte, count int) {
	binary.LittleEndian.PutUint32(image[nodeEntryCountOffset:nodeEntryCountOffset+uint32Size], uint32(count))
}

// setNodePageID writes the head page ID in the header of a node image and clears its checksum.
func setNodePageID(image []byte, id page.ID) {
	binary.LittleEndian.PutUint64(image[nodePageIDOffset:nodePageIDOffset+page.IDSize], uint64(id))
	clear(image[nodeChecksumOffset : nodeChecksumOffset+uint32Size])
}

// newNodeImage returns the image of an empty node of kind whose head page is id, with bodySize zero body bytes.
func newNodeImage(kind NodeType, id page.ID, bodySize int) []byte {
	image := make([]byte, NodeHeaderSize+bodySize, NodeHeaderSize+bodySize+imageGrowthBytes)
	initNodeHeader(image, kind, id, bodySize)
	return image
}

// initNodeHeader writes the header of an empty node of kind whose head page is id and whose body has bodySize zero bytes.
// image must hold the header, with zero bytes after the fields that it writes.
func initNodeHeader(image []byte, kind NodeType, id page.ID, bodySize int) {
	binary.LittleEndian.PutUint16(image[nodeTypeOffset:nodeTypeOffset+2], uint16(kind))
	binary.LittleEndian.PutUint32(image[nodeBodyLengthOffset:nodeBodyLengthOffset+uint32Size], uint32(bodySize))
	setNodePageID(image, id)
}

// copyNodeImage returns a private copy of a node image with a zero checksum.
// The copy has room for small changes, so they need no new storage.
func copyNodeImage(image []byte) []byte {
	private := make([]byte, len(image), len(image)+imageGrowthBytes)
	copy(private, image)
	clearNodeChecksum(private)
	return private
}

// imageGrowthBytes is the minimum free capacity of a new or grown private image.
const imageGrowthBytes = 256

// maxImageGrowthBytes bounds the extra free capacity of a growing image, so a large value does not get a quarter of its size again.
const maxImageGrowthBytes = 4096

// resizeImage replaces the size bytes at offset at of a node image with room for newSize bytes.
// The bytes after them move, the header gets the new body length, and the checksum becomes zero.
// The new room is not cleared.
// It returns the changed image, which uses new storage when the capacity of image is too small.
// An image without free capacity also changes into new storage, because the node can share it (see [MutableNode.edit]).
// Then the new image is built in one pass: the bytes before at, the new room, and the bytes after the old ones.
func resizeImage(image []byte, at, size, newSize int) []byte {
	oldLength := len(image)
	length := oldLength - size + newSize
	if length > cap(image) || cap(image) == oldLength {
		// A growing image gets room for later growth, at most maxImageGrowthBytes.
		free := imageGrowthBytes
		if length > oldLength {
			free = max(free, min(length/4, maxImageGrowthBytes))
		}
		grown := make([]byte, length, length+free)
		copy(grown[:at], image[:at])
		copy(grown[at+newSize:], image[at+size:])
		image = grown
	} else {
		image = image[:max(oldLength, length)]
		copy(image[at+newSize:length], image[at+size:oldLength])
		image = image[:length]
	}
	binary.LittleEndian.PutUint32(image[nodeBodyLengthOffset:nodeBodyLengthOffset+uint32Size], uint32(length-NodeHeaderSize))
	clear(image[nodeChecksumOffset : nodeChecksumOffset+uint32Size])
	return image
}

// nodeChecksum returns the checksum field in the header of a node image.
func nodeChecksum(data []byte) uint32 {
	return binary.LittleEndian.Uint32(data[nodeChecksumOffset : nodeChecksumOffset+uint32Size])
}

// nodeImageSize returns the size of the image that the header of data describes: the header and the body length.
func nodeImageSize(data []byte) int {
	return NodeHeaderSize + int(binary.LittleEndian.Uint32(data[nodeBodyLengthOffset:nodeBodyLengthOffset+uint32Size]))
}

// joinedImageSize returns the size of the image that joins the images left and right, with separator between them for branches.
func joinedImageSize(left, right, separator []byte) int {
	size := len(left) + len(right) - NodeHeaderSize
	if nodeType(left) == NodeTypeBranch {
		// The separator comes with one descriptor.
		// The child IDs of both branches are already in their sizes.
		size += branchEntryDescriptorSize + len(separator)
	}
	return size
}

// nodePageID returns the head page ID in the header of a node image.
func nodePageID(image []byte) page.ID {
	return page.ID(binary.LittleEndian.Uint64(image[nodePageIDOffset : nodePageIDOffset+page.IDSize]))
}

// clearNodeChecksum writes a zero checksum in the header of a node image.
func clearNodeChecksum(image []byte) {
	clear(image[nodeChecksumOffset : nodeChecksumOffset+uint32Size])
}

// cutImage shortens a node image to size bytes and updates its header.
func cutImage(image []byte, size int) []byte {
	return resizeImage(image, size, len(image)-size, 0)
}

// MaxNodeImageSize bounds a logical image before a reader allocates it.
// A large leaf has one entry.
// A large branch has at most two separators.
const MaxNodeImageSize = MaxValueSize + 2*MaxKeySize + 128

// nodeType returns the node type in the header of a node image.
func nodeType(data []byte) NodeType {
	if len(data) < nodeTypeOffset+2 {
		return 0
	}
	return NodeType(binary.LittleEndian.Uint16(data[nodeTypeOffset : nodeTypeOffset+2]))
}

// pageChecksum calculates CRC32C with a format-supplied checksum offset.
// Missing bytes before pageSize are zero padding.
// The four checksum bytes are skipped.
// The caller must provide a full header with that checksum field.
// A CRC result of zero is stored as one.
// Zero marks an unchecked data page.
func pageChecksum(data []byte, pageSize int64, checksumOffset int) uint32 {
	sum := checksum.Sum32(data[:checksumOffset], data[checksumOffset+uint32Size:])
	for remaining := pageSize - int64(len(data)); remaining > 0; {
		n := min(remaining, int64(len(checksumZeroBlock)))
		sum = checksum.Update32(sum, checksumZeroBlock[:n])
		remaining -= n
	}
	if sum == 0 {
		return 1
	}
	return sum
}

// NodeSpan calculates the storage page count from the header and body length.
// It checks the header, node type, size limit, and page ID range before a caller reads the span.
func NodeSpan(data []byte, id page.ID, pageSize int64) (int, error) {
	if pageSize < NodeHeaderSize || len(data) < NodeHeaderSize {
		return 0, ErrInvalid
	}
	kind := nodeType(data)
	if kind != NodeTypeLeaf && kind != NodeTypeBranch {
		return 0, ErrInvalid
	}
	if nodePageID(data) != id {
		return 0, ErrInvalid
	}
	size := uint64(nodeImageSize(data))
	if size > MaxNodeImageSize {
		return 0, ErrInvalid
	}
	count := uint64(SpanPages(int64(size), pageSize))
	if uint64(id) > ^uint64(0)-count+1 {
		return 0, ErrInvalid
	}
	return int(count), nil
}

// CheckNodeChecksumMode checks the head type and checksum field.
// Enabled mode requires a stored checksum.
// It does not calculate the checksum.
func CheckNodeChecksumMode(data []byte, enabled bool) error {
	kind := nodeType(data)
	if len(data) < NodeHeaderSize || kind != NodeTypeLeaf && kind != NodeTypeBranch {
		return ErrInvalid
	}
	if enabled && nodeChecksum(data) == 0 {
		return page.ErrChecksum
	}
	return nil
}

// CheckNodeChecksum verifies the checksum of a complete padded node span.
func CheckNodeChecksum(data []byte, id page.ID) error {
	if err := CheckNodeChecksumMode(data, true); err != nil {
		return err
	}
	if nodePageID(data) != id {
		return ErrInvalid
	}
	return checkPageChecksum(data, int64(len(data)), nodeChecksumOffset, true)
}

func checkPageChecksum(data []byte, pageSize int64, offset int, checksums bool) error {
	if len(data) < offset+4 || int64(len(data)) > pageSize {
		return ErrInvalid
	}
	stored := binary.LittleEndian.Uint32(data[offset : offset+4])
	if checksums && stored != 0 && stored != pageChecksum(data, pageSize, offset) {
		return page.ErrChecksum
	}
	return nil
}

// plainNodeHeader checks whether a lookup can use data without more page reads or a checksum calculation.
func plainNodeHeader(data []byte, id page.ID, pageSize int64, forWAL, checksums bool) bool {
	if len(data) < NodeHeaderSize || int64(len(data)) > pageSize {
		return false
	}
	kind := nodeType(data)
	if kind != NodeTypeLeaf && kind != NodeTypeBranch || nodePageID(data) != id {
		return false
	}
	size := uint64(nodeImageSize(data))
	if size > uint64(len(data)) || forWAL && size != uint64(len(data)) {
		return false
	}
	if sum := nodeChecksum(data); sum != 0 && (forWAL || checksums) {
		return false
	}
	return true
}

// nodeImage checks the header and the span of one node in data, and it returns the logical image of the node.
// data holds the complete padded main-file span, or the compact image of a WAL record when forWAL is true.
// A main-file span gets its checksum checked when checksums is true.
func nodeImage(data []byte, id page.ID, pageSize int64, forWAL, checksums bool) ([]byte, error) {
	count, err := NodeSpan(data, id, pageSize)
	if err != nil {
		return nil, err
	}
	size, span := nodeImageSize(data), count*int(pageSize)
	if forWAL {
		if nodeChecksum(data) != 0 || len(data) != size {
			return nil, ErrInvalid
		}
		return sealed(data, size), nil
	}
	if len(data) > span || len(data) < size {
		return nil, ErrInvalid
	}
	if err := checkPageChecksum(data, int64(span), nodeChecksumOffset, checksums); err != nil {
		return nil, err
	}
	return sealed(data, size), nil
}

// checkBody checks every entry of the image of a leaf or branch, as checkLeafBody and checkBranchBody do.
func checkBody(image []byte, exact bool, visit func(page.ID) error) error {
	if nodeType(image) == NodeTypeLeaf {
		return checkLeafBody(image, exact, visit)
	}
	return checkBranchBody(image, exact, visit)
}

// ValidateWALNode checks a complete compact image.
// The WAL checksum must already be valid.
func ValidateWALNode(data []byte, id page.ID) error {
	if len(data) < NodeHeaderSize || int64(len(data)) > MaxNodeImageSize || nodeChecksum(data) != 0 || nodePageID(data) != id || page.IsMetaID(id) {
		return ErrInvalid
	}
	kind := nodeType(data)
	if kind != NodeTypeLeaf && kind != NodeTypeBranch {
		return ErrInvalid
	}
	if uint64(nodeImageSize(data)) != uint64(len(data)) {
		return ErrInvalid
	}
	return checkBody(data, true, nil)
}

// ReadCheckedNodeSpan borrows a main-file node after storage checked its span.
// data must be the complete padded span returned after NodeSpan and CheckNodeChecksumMode. checksums still verifies the actual stored bytes.
func ReadCheckedNodeSpan(data []byte, checksums bool) (Node, error) {
	if checksums {
		if err := checkPageChecksum(data, int64(len(data)), nodeChecksumOffset, true); err != nil {
			return Node{}, err
		}
	}
	size := nodeImageSize(data)
	return nodeFromImage(sealed(data, size))
}

// VerifyNodeIDAndSetChecksum seals a complete padded node span.
func VerifyNodeIDAndSetChecksum(data []byte, id page.ID, enabled bool) error {
	return verifyPageIDAndSetChecksum(data, id, NodeHeaderSize, nodeChecksumOffset, enabled)
}
func verifyPageIDAndSetChecksum(data []byte, id page.ID, headerSize, offset int, enabled bool) error {
	if len(data) < headerSize || nodePageID(data) != id {
		return ErrInvalid
	}
	var sum uint32
	if enabled {
		sum = pageChecksum(data, int64(len(data)), offset)
	}
	binary.LittleEndian.PutUint32(data[offset:offset+4], sum)
	return nil
}

// validKey reports whether a key at image[start:end] has a valid size and lies in the data area of the image.
// The data area starts at dataStart, after the descriptors, and ends at imageSize.
// Leaves and branches use the same rule.
func validKey(start, end, dataStart, imageSize uint64) bool {
	// end-start-1 < MaxKeySize also rejects an empty key, because the subtraction wraps.
	return end-start-1 < MaxKeySize && start >= dataStart && end <= imageSize
}

// inOrder reports whether an entry follows the previous entry: its key starts at next, where the previous entry ends, and is larger than the previous key.
// A key is never empty, so an empty previous key accepts the first entry.
func inOrder(start, next uint64, previous, key []byte) bool {
	return start == next && bytes.Compare(previous, key) < 0
}

// errEntryCount reports an entry count whose descriptors do not fit in the image.
var errEntryCount = fmt.Errorf("read node entry count: %w", ErrInvalid)

// entryError reports an invalid descriptor, an entry out of order, or a key out of order.
func entryError(index int) error {
	return fmt.Errorf("read node entry %d: %w", index, ErrInvalid)
}

// errBodySize reports a body that has bytes after its last entry.
var errBodySize = fmt.Errorf("read node body size: %w", ErrInvalid)

// SpanChecksum returns the checksum of a node image whose span has spanSize bytes, as if zeros filled the span after the image.
func SpanChecksum(image []byte, spanSize int64) uint32 {
	return pageChecksum(image, spanSize, nodeChecksumOffset)
}

// SetImageChecksum writes the checksum field of a node image.
func SetImageChecksum(image []byte, sum uint32) {
	binary.LittleEndian.PutUint32(image[nodeChecksumOffset:nodeChecksumOffset+uint32Size], sum)
}

// ChangedRanges returns the byte ranges [start, end) of a node image that can differ from its base image when both have the same size and the same entry count, and the first head and the last tail entries are unchanged.
// Then the header, the unchanged entries, and their data are at the same places in both images.
// A leaf has two ranges: the descriptors and the data of the other entries.
// A branch has one range: its whole body.
// It returns the ranges in an array, and the number of ranges that it uses.
func ChangedRanges(image []byte, head, tail int) (ranges [2][2]int, used int) {
	count := nodeEntryCount(image)
	if nodeType(image) != NodeTypeLeaf {
		ranges[0] = [2]int{NodeHeaderSize, len(image)}
		return ranges, 1
	}
	head = min(head, count)
	last := count - min(tail, count-head)
	ranges[0] = [2]int{leafDescriptorAt(head), leafDescriptorAt(last)}
	ranges[1] = [2]int{leafEntryStart(image, head), leafEntryStart(image, last)}
	return ranges, 2
}

// equalEntryData returns the largest j, at most count, for which the data of j entries is equal on both sides, from entry first of base and entry other of target in direction step.
// leaf selects leaf images, and otherwise branch images.
// The entries have the same sizes, and the data of consecutive entries is contiguous, so the data of a group of entries is one byte range.
// It compares groups of growing size, and then halves the group that differs, so it compares about twice the equal bytes.
func equalEntryData(base, target []byte, leaf bool, first, other, step, count int) int {
	// equalGroup reports whether entries [from, to) of the walk are equal on both sides.
	equalGroup := func(from, to int) bool {
		baseLow, baseHigh := first+from*step, first+(to-1)*step
		targetLow, targetHigh := other+from*step, other+(to-1)*step
		if step < 0 {
			baseLow, baseHigh, targetLow, targetHigh = baseHigh, baseLow, targetHigh, targetLow
		}
		baseStart, baseEnd := entryBytes(base, leaf, baseLow, baseHigh)
		targetStart, targetEnd := entryBytes(target, leaf, targetLow, targetHigh)
		return bytes.Equal(base[baseStart:baseEnd], target[targetStart:targetEnd])
	}
	// The first low entries are equal, and the result is at most high.
	low, high := 0, count
	for size := 1; low < high; size *= 2 {
		next := min(low+size, high)
		if !equalGroup(low, next) {
			high = next - 1
			break
		}
		low = next
	}
	for low < high {
		middle := (low + high + 1) / 2
		if equalGroup(low, middle) {
			low = middle
		} else {
			high = middle - 1
		}
	}
	return low
}

// entryBytes returns the byte range of the data of entries low through high of a node image.
// leaf selects a leaf image: the data of an entry is its key and value.
// The data of a branch entry is its separator.
func entryBytes(image []byte, leaf bool, low, high int) (start, end int) {
	if leaf {
		_, entryStart, _, _ := leafSpan(image, low)
		_, _, _, entryEnd := leafSpan(image, high)
		return int(entryStart), int(entryEnd)
	}
	keyStart, _ := branchKey(image, low)
	_, keyEnd := branchKey(image, high)
	return int(keyStart), int(keyEnd)
}

// CommonEntries counts the equal consecutive entries of base and target, at most limit, from entry baseIndex of base and entry targetIndex of target.
// Both are checked nodes of the same type.
// A leaf entry is equal when its flags, key, and value are equal.
// A branch entry is equal when its separator and the child on its right side are equal.
// The data of consecutive entries is contiguous, so a run of equal entries takes few byte comparisons.
func CommonEntries(base, target Node, baseIndex, targetIndex, limit int) int {
	if base.IsLeaf() {
		return equalLeafEntries(base.image, target.image, baseIndex, targetIndex, 1, limit)
	}
	return equalBranchEntries(base.image, target.image, baseIndex, targetIndex, 1, limit)
}

// ReadNodeImage checks the header and borrows its logical image.
// Node operations check the directories and entries they use.
// data contains the complete padded main-file span or compact WAL payload.
// wal selects the compact format; checksums applies only to main-file spans.
func ReadNodeImage(data []byte, id page.ID, pageSize int64, wal, checksums bool) (Node, error) {
	var image []byte
	if plainNodeHeader(data, id, pageSize, wal, checksums) {
		size := nodeImageSize(data)
		image = sealed(data, size)
	} else {
		checked, err := nodeImage(data, id, pageSize, wal, checksums)
		if err != nil {
			return Node{}, err
		}
		image = checked
	}
	return nodeFromImage(image)
}

// nodeFromImage checks that image holds the complete entry directory and returns its read-only node.
func nodeFromImage(image []byte) (Node, error) {
	// The image must hold the complete entry directory.
	// Later steps can then use EntryCount without an overflow, also where int has 32 bits.
	count := uint32(nodeEntryCount(image))
	var err error
	if nodeType(image) == NodeTypeBranch {
		_, err = branchDataStart(uint64(len(image)), count)
	} else {
		_, err = leafDataStart(uint64(len(image)), count)
	}
	if err != nil {
		return Node{}, err
	}
	// Empty nodes have no entry access through which to check unused body bytes.
	if count == 0 {
		emptySize := leafImageSize(0)
		if nodeType(image) == NodeTypeBranch {
			emptySize = branchImageSize(0)
		}
		if int64(len(image)) != emptySize {
			return Node{}, errBodySize
		}
	}
	return Node{image: image}, nil
}

// validPageSize reports whether a page of pageSize bytes can hold a node header.
func validPageSize(pageSize int64) bool {
	return pageSize >= NodeHeaderSize
}

// SpanPages returns the number of pages of pageSize bytes that an image of size bytes needs.
func SpanPages(size, pageSize int64) int64 {
	return (size + pageSize - 1) / pageSize
}

// sealed returns the first size bytes of image without free capacity.
// A resize of a sealed image always builds new storage, so the bytes of its owner never change (see resizeImage).
func sealed(image []byte, size int) []byte {
	return image[:size:size]
}
