package btree

import (
	"encoding/binary"
	"io"

	"github.com/Issaminu/kvlite/internal/fileio"
	"github.com/Issaminu/kvlite/internal/page"
)

// The functions of this file read and write node images in the ways that the tests need: complete pages, continued spans through a page reader, and padded spans with checksums.
// The database reads committed images with ReadNodeImage, and the checkpoint writes them with the WAL writer.

// testCopyNode checks one leaf or branch and returns a private copy of it.
func testCopyNode(data []byte, id page.ID, pageSize int64, readPage func(page.ID) ([]byte, error), checksums bool) (*MutableNode, error) {
	return testCopyNodeImage(data, id, pageSize, readPage, false, checksums)
}

// testCopyWALNode reads a complete compact logical image protected by its WAL record.
func testCopyWALNode(data []byte, id page.ID, pageSize int64, readPage func(page.ID) ([]byte, error)) (*MutableNode, error) {
	return testCopyNodeImage(data, id, pageSize, readPage, true, false)
}

func testCopyNodeImage(data []byte, id page.ID, pageSize int64, readPage func(page.ID) ([]byte, error), forWAL, checksums bool) (*MutableNode, error) {
	image, err := testNodeImage(data, id, pageSize, readPage, forWAL, checksums)
	if err != nil {
		return nil, err
	}
	if err := checkBody(image, true, nil); err != nil {
		return nil, err
	}
	node := &MutableNode{image: copyNodeImage(image)}
	node.SetStoragePageCount((len(image) + int(pageSize) - 1) / int(pageSize))
	return node, nil
}

// testLookupMappedNode searches a complete mapped node span, or a head with a raw-page reader.
// Its entry borrows the span.
// The caller must keep the span unchanged while it uses the entry.
func testLookupMappedNode(data []byte, id page.ID, key []byte, readPage func(page.ID) ([]byte, error), includeKey, checksums bool) (entry Entry, found bool, child page.ID, err error) {
	found, child, err = testLookupNode(data, id, key, int64(len(data)), readPage, false, includeKey, checksums, &entry)
	return
}

// testLookupWALNode searches a complete compact logical WAL image without a MutableNode.
func testLookupWALNode(data []byte, id page.ID, key []byte, pageSize int64, readPage func(page.ID) ([]byte, error), includeKey bool) (entry Entry, found bool, child page.ID, err error) {
	found, child, err = testLookupNode(data, id, key, pageSize, readPage, true, includeKey, false, &entry)
	return
}

func testLookupNode(data []byte, id page.ID, key []byte, pageSize int64, readPage func(page.ID) ([]byte, error), forWAL, includeKey, checksums bool, entry *Entry) (bool, page.ID, error) {
	if err := validateLookupKey(key); err != nil {
		return false, 0, err
	}
	if plainNodeHeader(data, id, pageSize, forWAL, checksums) {
		size := int(nodeImageSize(data))
		image := data[:size:size]
		count := uint32(nodeEntryCount(image))
		if nodeType(image) == NodeTypeBranch {
			child, e := lookupBranchBody(image, count, key)
			return false, child, e
		}
		_, found, e := lookupLeafBody(image, count, key, includeKey, entry)
		return found, 0, e
	}
	image, err := testNodeImage(data, id, pageSize, readPage, forWAL, checksums)
	if err != nil {
		return false, 0, err
	}
	if nodeType(image) == NodeTypeBranch {
		child, e := lookupBranchBody(image, uint32(nodeEntryCount(image)), key)
		return false, child, e
	}
	_, found, e := lookupLeafBody(image, uint32(nodeEntryCount(image)), key, includeKey, entry)
	return found, 0, e
}

// testVisitMappedNodeReferences checks a complete node and visits its child and storage page IDs.
func testVisitMappedNodeReferences(data []byte, id page.ID, pageSize int64, readPage func(page.ID) ([]byte, error), visit, visitContinuation func(page.ID) error, checksums bool) error {
	return testVisitNodeReferences(data, id, pageSize, readPage, visit, visitContinuation, false, checksums)
}

// testVisitWALNodeReferences checks a complete compact WAL image and visits its references.
func testVisitWALNodeReferences(data []byte, id page.ID, pageSize int64, readPage func(page.ID) ([]byte, error), visit, visitContinuation func(page.ID) error) error {
	return testVisitNodeReferences(data, id, pageSize, readPage, visit, visitContinuation, true, false)
}

func testVisitNodeReferences(data []byte, id page.ID, pageSize int64, readPage func(page.ID) ([]byte, error), visit, visitContinuation func(page.ID) error, forWAL, checksums bool) error {
	image, err := testNodeImage(data, id, pageSize, readPage, forWAL, checksums)
	if err != nil {
		return err
	}
	return (Node{image: image}).VisitReferences(pageSize, visit, visitContinuation)
}

// testCopyImage returns a copy of the image of node with a zero checksum.
func testCopyImage(node *MutableNode) []byte {
	data := make([]byte, node.ImageSize())
	testPutImage(data, node)
	return data
}

// testAppendImage appends the image of node, with a zero checksum, to data.
func testAppendImage(data []byte, node *MutableNode) []byte {
	at := len(data)
	data = append(data, node.image...)
	clearNodeChecksum(data[at:])
	return data
}

// testWriteNodeSpan writes node into a complete padded span in dst.
// The destination must have exactly testNodePageCount(node, pageSize)*pageSize bytes.
// It must not overlap the node's key or value bytes.
// The function does not retain dst.
// The node and its stored page count remain unchanged.
func testWriteNodeSpan(dst []byte, node *MutableNode, pageSize int64, checksums bool) error {
	if node == nil || pageSize < NodeHeaderSize || page.IsMetaID(node.PageID()) {
		return ErrInvalid
	}
	size := node.ImageSize()
	if size < NodeHeaderSize || int64(size) > MaxNodeImageSize {
		return ErrInvalid
	}
	count := testNodePageCount(node, pageSize)
	if count <= 0 || page.ID(count)-1 > ^page.ID(0)-node.PageID() ||
		int64(len(dst))/pageSize != int64(count) || int64(len(dst))%pageSize != 0 {
		return ErrInvalid
	}
	testPutImage(dst[:size], node)
	clear(dst[size:])
	if checksums {
		binary.LittleEndian.PutUint32(dst[nodeChecksumOffset:nodeChecksumOffset+uint32Size], pageChecksum(dst, int64(len(dst)), nodeChecksumOffset))
	}
	return nil
}

// testChecksummedImage returns a compact logical image.
// Its checksum covers the complete padded span.
func testChecksummedImage(node *MutableNode, pageSize int64) []byte {
	data := testCopyImage(node)
	span := int64(testNodePageCount(node, pageSize)) * pageSize
	binary.LittleEndian.PutUint32(data[14:18], pageChecksum(data, span, nodeChecksumOffset))
	return data
}

// testNodePageCount returns the number of consecutive pages used by node.
func testNodePageCount(node *MutableNode, pageSize int64) int {
	if pageSize < NodeHeaderSize {
		return 0
	}
	return int((int64(node.ImageSize()) + pageSize - 1) / pageSize)
}

// testNodePages returns the consecutive physical pages of node.
// Only the head has a header.
func testNodePages(node *MutableNode, pageSize int64, ids []page.ID) ([][]byte, error) {
	return testNodePagesAs(node, pageSize, ids, false, nil)
}

func testWALNodePages(node *MutableNode, pageSize int64, ids []page.ID) ([][]byte, error) {
	return testNodePagesAs(node, pageSize, ids, true, nil)
}

// testWriteNode writes the complete consecutive span. shouldPad includes its final zero padding.
func testWriteNode(w io.Writer, node *MutableNode, pageSize int64, shouldPad, dataPageChecksums bool) error {
	count := testNodePageCount(node, pageSize)
	if count == 0 {
		return ErrNodeTooLarge
	}
	data := testCopyImage(node)
	size := int64(count) * pageSize
	if dataPageChecksums {
		binary.LittleEndian.PutUint32(data[14:18], pageChecksum(data, size, nodeChecksumOffset))
	}
	if err := fileio.WriteFull(w, data); err != nil {
		return err
	}
	if shouldPad {
		for remaining := size - int64(len(data)); remaining > 0; {
			n := min(remaining, int64(len(checksumZeroBlock)))
			if err := fileio.WriteFull(w, checksumZeroBlock[:n]); err != nil {
				return err
			}
			remaining -= n
		}
	}
	return nil
}

// testVisitMappedLeafRange visits entries in the half-open range [start, end).
// It checks descriptor offsets, byte bounds, and the flags and value rule of validLeaf. checksums selects nonzero checksum checks.
// Results borrow the complete span.
// A head-only input first builds that span.
// readPage supplies continuation pages.
// Pass nil for a normal leaf.
func testVisitMappedLeafRange(data []byte, expectedPageID page.ID, start, end []byte, visit func(uint32, []byte, []byte) error, checksums bool, readPage func(page.ID) ([]byte, error)) error {
	image, err := testMappedLeafImage(data, expectedPageID, checksums, readPage)
	if err != nil {
		return err
	}
	return visitLeafRange(image, start, end, visit)
}

// testVisitMappedLeafReverse visits one mapped leaf from its largest key to its smallest key.
// It checks the same fields as testVisitMappedLeafRange.
// Results borrow the complete span.
// A head-only input first builds that span.
// checksums selects nonzero checksum checks. readPage supplies continuation pages.
// Pass nil for readPage when the leaf has no continuation pages.
func testVisitMappedLeafReverse(data []byte, expectedPageID page.ID, visit func(uint32, []byte, []byte) error, checksums bool, readPage func(page.ID) ([]byte, error)) error {
	image, err := testMappedLeafImage(data, expectedPageID, checksums, readPage)
	if err != nil {
		return err
	}
	return visitLeafReverse(image, visit)
}

// testMappedLeafImage checks the header of a mapped leaf for an ordered scan and returns one contiguous image of the leaf.
// A complete mapped span returns borrowed logical bytes.
// A head-only input needs a raw-page reader and a temporary span copy.
// A branch returns ErrNotLeafNode before any other check, so the caller can read it as a branch.
// It returns only the image: a scan that gets more results from this call is slower.
func testMappedLeafImage(data []byte, id page.ID, checksums bool, readPage func(page.ID) ([]byte, error)) ([]byte, error) {
	kind := nodeType(data)
	if kind == NodeTypeBranch {
		return nil, ErrNotLeafNode
	}
	image, err := testNodeImage(data, id, int64(len(data)), readPage, false, checksums)
	return image, err
}

func testPutImage(data []byte, node *MutableNode) {
	copy(data, node.image)
	clearNodeChecksum(data)
}

func testNodePagesAs(node *MutableNode, pageSize int64, ids []page.ID, forWAL bool, pages [][]byte) ([][]byte, error) {
	count := testNodePageCount(node, pageSize)
	if count == 0 || len(ids) != count || ids[0] != node.PageID() || page.IsMetaID(ids[0]) {
		return nil, ErrInvalid
	}
	for i, id := range ids {
		if id != ids[0]+page.ID(i) || id < ids[0] {
			return nil, ErrInvalid
		}
	}
	size := count * int(pageSize)
	if forWAL {
		size = node.ImageSize()
	}
	image := make([]byte, size)
	testPutImage(image[:node.ImageSize()], node)
	if !forWAL {
		binary.LittleEndian.PutUint32(image[14:18], pageChecksum(image, int64(size), nodeChecksumOffset))
	}
	if pages == nil {
		pages = make([][]byte, count)
	} else if len(pages) != count {
		return nil, ErrInvalid
	}
	for i := range pages {
		start := i * int(pageSize)
		end := min(size, start+int(pageSize))
		if pages[i] == nil {
			pages[i] = image[start:end:end]
		} else {
			if len(pages[i]) < end-start || int64(len(pages[i])) > pageSize {
				return nil, ErrInvalid
			}
			pages[i] = pages[i][: end-start : end-start]
			copy(pages[i], image[start:end])
		}
	}
	return pages, nil
}

// testNodeImage returns the image of the node in data, as nodeImage does.
// A caller with only the head page of a continued span supplies the other pages through readPage.
func testNodeImage(data []byte, id page.ID, pageSize int64, readPage func(page.ID) ([]byte, error), forWAL, checksums bool) ([]byte, error) {
	count, err := NodeSpan(data, id, pageSize)
	if err != nil {
		return nil, err
	}
	if !forWAL && count > 1 && len(data) < count*int(pageSize) {
		if len(data) != int(pageSize) || readPage == nil {
			return nil, ErrInvalid
		}
		span := make([]byte, count*int(pageSize))
		copy(span, data)
		for i := 1; i < count; i++ {
			part, err := readPage(id + page.ID(i))
			if err != nil {
				return nil, err
			}
			if len(part) != int(pageSize) {
				return nil, ErrInvalid
			}
			copy(span[i*int(pageSize):], part)
		}
		data = span
	}
	return nodeImage(data, id, pageSize, forWAL, checksums)
}
