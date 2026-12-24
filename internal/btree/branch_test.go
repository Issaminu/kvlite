package btree

import (
	"bytes"
	"testing"

	"github.com/Issaminu/kvlite/internal/page"
)

func TestNodeImage_UsesFixedBranchPayloadLayout(t *testing.T) {
	node := testNode(NodeTypeBranch, 0, []Entry{{key: []byte("m")}}, []page.ID{2, 3})
	// Payload layout: one 8-byte descriptor, two child page IDs, then the key.
	want := []byte{
		46, 0, 0, 0,
		1, 0, 0, 0,
		2, 0, 0, 0, 0, 0, 0, 0,
		3, 0, 0, 0, 0, 0, 0, 0,
		'm',
	}

	image := testChecksummedImage(node, testNodePageSize)
	if !bytes.Equal(image[NodeHeaderSize:], want) {
		t.Fatalf("branch payload: got %x, want %x", image[NodeHeaderSize:], want)
	}

	copied, err := testCopyNode(image, node.PageID(), testNodePageSize, nil, true)
	if err != nil {
		t.Fatalf("copy branch: %v", err)
	}
	if copied.IsLeaf() || len(testEntries(copied)) != 1 || len(testChildren(copied)) != 2 {
		t.Fatalf("copy branch shape: %+v", copied)
	}
	if !bytes.Equal(testEntries(copied)[0].key, []byte("m")) || testChildren(copied)[0] != 2 || testChildren(copied)[1] != 3 {
		t.Fatalf("copy branch data: %+v", copied)
	}
}

func TestLookupMappedNode_SelectsBranchChild(t *testing.T) {
	root := testNode(NodeTypeBranch, 8, []Entry{{key: []byte("m")}}, []page.ID{9, 10})
	data := make([]byte, testNodePageSize)
	copy(data, testChecksummedImage(root, testNodePageSize))

	_, found, child, err := testLookupMappedNode(data, root.PageID(), []byte("z"), nil, true, true)
	if err != nil {
		t.Fatal(err)
	}
	if found || child != 10 {
		t.Fatalf("branch lookup: found=%t child=%d, want false and 10", found, child)
	}
}
