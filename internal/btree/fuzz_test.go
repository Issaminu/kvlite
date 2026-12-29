package btree

import (
	"testing"

	"github.com/Issaminu/kvlite/internal/page"
)

// FuzzNodeImage reads arbitrary bytes as a node, first as a checked WAL image and then as a main-file page.
// A main-file page has no checksum by default, so its directory and entries can hold any bytes.
func FuzzNodeImage(f *testing.F) {
	const id, pageSize = page.ID(7), 512
	leaf := NewLeafNode(id)
	for _, key := range []string{"a", "bb", "ccc"} {
		if err := leaf.InsertOrReplaceLeafEntry(NewEntry(0, []byte(key), []byte("value-"+key))); err != nil {
			f.Fatal(err)
		}
	}
	branch := NewRootNode(id, 8, 9, []byte("m"))
	f.Add(append([]byte(nil), leaf.Image()...), []byte("bb"))
	f.Add(append([]byte(nil), branch.Image()...), []byte("m"))
	visit := func(uint32, []byte, []byte) error { return nil }
	f.Fuzz(func(t *testing.T, data, key []byte) {
		if ValidateWALNode(data, id) == nil {
			node, err := ReadNodeImage(data, id, pageSize, true, false)
			if err != nil {
				t.Fatalf("a valid WAL image does not open: %v", err)
			}
			if err := node.Check(); err != nil {
				t.Fatalf("a valid WAL image fails its check: %v", err)
			}
		}
		if len(data) > pageSize {
			return
		}
		padded := make([]byte, pageSize)
		copy(padded, data)
		node, err := ReadNodeImage(padded, id, pageSize, false, false)
		if err != nil {
			return
		}
		_ = node.Check()
		if nodeType(node.image) == NodeTypeLeaf {
			_ = node.visitRange(nil, nil, visit)
			_ = node.visitRange(key, nil, visit)
			_ = node.visitReverse(visit)
			return
		}
		_, _ = node.children(key, nil, false)
		_, _ = node.children(nil, nil, true)
	})
}
