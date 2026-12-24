package kvlite

import (
	"bytes"

	"github.com/Issaminu/kvlite/internal/btree"
	"github.com/Issaminu/kvlite/internal/page"
)

// The helpers of this file read and write node images for tests, through the read path of the database.

// copyNodeForTest checks the node of a complete main-file span in data and returns a private copy of it.
func copyNodeForTest(data []byte, id page.ID, pageSize int64, checksums bool) (*btree.MutableNode, error) {
	view, err := btree.ReadNodeImage(data, id, pageSize, false, checksums)
	if err != nil {
		return nil, err
	}
	if err := view.Check(); err != nil {
		return nil, err
	}
	node := view.Copy(nil, pageSize)
	node.OwnImage()
	return node, nil
}

// copyImageForTest returns a copy of the image of node.
func copyImageForTest(node *btree.MutableNode) []byte {
	return bytes.Clone(node.Image())
}

// nodePageCountForTest returns the number of storage pages of the image of node.
func nodePageCountForTest(node *btree.MutableNode, pageSize int64) int {
	return int((int64(node.ImageSize()) + pageSize - 1) / pageSize)
}

// nodeSpanForTest returns the padded main-file span of node, with a checksum when checksums is true.
func nodeSpanForTest(node *btree.MutableNode, pageSize int64, checksums bool) []byte {
	span := make([]byte, int64(nodePageCountForTest(node, pageSize))*pageSize)
	copy(span, node.Image())
	if checksums {
		btree.SetImageChecksum(span, btree.SpanChecksum(node.Image(), int64(len(span))))
	}
	return span
}

// cloneViewForTest checks every entry of view and returns a private copy of it.
func cloneViewForTest(view btree.Node, pageSize int64) (*btree.MutableNode, error) {
	if err := view.Check(); err != nil {
		return nil, err
	}
	node := view.Copy(nil, pageSize)
	node.OwnImage()
	return node, nil
}

// childrenForTest returns the children of a branch.
func childrenForTest(node *btree.MutableNode) []page.ID {
	children := make([]page.ID, node.ChildCount())
	for index := range children {
		children[index] = node.ChildAt(index)
	}
	return children
}

// overflowPagesForTest returns the page IDs of the span of node after its head.
func overflowPagesForTest(node *btree.MutableNode) []page.ID {
	ids := make([]page.ID, node.StoragePageCount()-1)
	for index := range ids {
		ids[index] = node.PageID() + page.ID(index) + 1
	}
	return ids
}
