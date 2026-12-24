package wal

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

// cloneViewForTest checks every entry of view and returns a private copy of it.
func cloneViewForTest(view btree.Node, pageSize int64) (*btree.MutableNode, error) {
	if err := view.Check(); err != nil {
		return nil, err
	}
	node := view.Copy(nil, pageSize)
	node.OwnImage()
	return node, nil
}
