package btree

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"testing"

	"github.com/Issaminu/kvlite/internal/page"
)

type memoryTreeStore struct {
	pageSize    int64
	nextID      page.ID
	nodes       map[page.ID]*MutableNode
	dirty       map[page.ID]*MutableNode
	freed       []page.ID
	allocateErr error
}

func (store *memoryTreeStore) ReadNode(id page.ID) (Node, error) {
	node := store.nodes[id]
	if node == nil {
		return Node{}, ErrKeyNotFound
	}
	return node.ReadOnly(), nil
}

func (store *memoryTreeStore) lookupNode(id page.ID) *MutableNode {
	return store.nodes[id]
}

func (store *memoryTreeStore) PageSize() int64 {
	return store.pageSize
}

func (store *memoryTreeStore) AllocatePage() (page.ID, error) {
	if store.allocateErr != nil {
		return 0, store.allocateErr
	}
	pageID := store.nextID
	store.nextID++
	return pageID, nil
}

func (store *memoryTreeStore) FreePage(pageID page.ID) error {
	store.freed = append(store.freed, pageID)
	delete(store.nodes, pageID)
	delete(store.dirty, pageID)
	return nil
}

func (store *memoryTreeStore) StageNode(node *MutableNode) {
	if store.nodes == nil {
		store.nodes = make(map[page.ID]*MutableNode)
	}
	if store.dirty == nil {
		store.dirty = make(map[page.ID]*MutableNode)
	}
	store.nodes[node.PageID()] = node
	store.dirty[node.PageID()] = node
}

func TestTreeFindEntryRef_ReturnsLeafValue(t *testing.T) {
	store := &memoryTreeStore{pageSize: 128, nextID: 2, nodes: make(map[page.ID]*MutableNode)}
	tree := newTestTree(store)
	root := NewLeafNode(1)
	if err := root.InsertEntry(NewEntry(0, []byte("key"), []byte("value"))); err != nil {
		t.Fatal(err)
	}

	entry, found, err := tree.FindEntryRef(root, []byte("key"), true)
	if err != nil {
		t.Fatal(err)
	}
	if !found || !bytes.Equal(entry.Value(), []byte("value")) {
		t.Fatalf("find reference: found=%t value=%q", found, entry.Value())
	}
}

func TestTreeAppendSplitKeepsCompletedLeavesFull(t *testing.T) {
	store := &memoryTreeStore{pageSize: 256, nextID: 3, nodes: make(map[page.ID]*MutableNode)}
	tree := newTestTree(store)
	root := NewLeafNode(2)
	store.StageNode(root)
	value := bytes.Repeat([]byte("v"), 8)
	for index := range 200 {
		var err error
		root, err = tree.PutEntry(root, NewEntry(0, fmt.Appendf(nil, "k%04d", index), value))
		if err != nil {
			t.Fatal(err)
		}
	}
	rightmost := root
	for !rightmost.IsLeaf() {
		rightmost = store.nodes[testChildren(rightmost)[len(testChildren(rightmost))-1]]
	}
	nextSize := oneEntryLeafSize(NewEntry(0, []byte("k0200"), value)) - NodeHeaderSize
	for _, node := range store.nodes {
		if node.IsLeaf() && node != rightmost && node.ImageSize()+nextSize <= int(store.pageSize) {
			t.Fatalf("completed leaf %d leaves room for another entry", node.PageID())
		}
	}
	assertTreeSeparators(t, store, root)
	for index := range 200 {
		entry, found, err := tree.FindEntryRef(root, fmt.Appendf(nil, "k%04d", index), true)
		if err != nil || !found || !bytes.Equal(entry.Value(), value) {
			t.Fatalf("find %d: found=%v error=%v", index, found, err)
		}
	}
}

func TestTreeAppendSplitRequiresNewGlobalMaximum(t *testing.T) {
	leaf := func(id page.ID, keys string) *MutableNode {
		node := NewLeafNode(id)
		for _, key := range []byte(keys) {
			if err := node.InsertEntry(NewEntry(0, []byte{key}, bytes.Repeat([]byte("v"), 8))); err != nil {
				t.Fatal(err)
			}
		}
		return node
	}
	t.Run("local maximum", func(t *testing.T) {
		left, right := leaf(2, "abcd"), leaf(3, "z")
		root := NewRootNode(1, left.PageID(), right.PageID(), []byte("z"))
		store := &memoryTreeStore{pageSize: 128, nextID: 4, nodes: map[page.ID]*MutableNode{1: root, 2: left, 3: right}}
		got, err := newTestTree(store).PutEntry(root, NewEntry(0, []byte("e"), bytes.Repeat([]byte("v"), 8)))
		if err != nil {
			t.Fatal(err)
		}
		if len(testChildren(got)) != 3 || store.nodes[testChildren(got)[0]].EntryCount() != 2 || store.nodes[testChildren(got)[1]].EntryCount() != 3 {
			t.Fatal("a non-rightmost leaf used an append split")
		}
		assertTreeSeparators(t, store, got)
	})
	t.Run("replacement", func(t *testing.T) {
		root := leaf(2, "abcdefgh")
		before := testChecksummedImage(root, testNodePageSize)
		store := &memoryTreeStore{pageSize: 256, nextID: 3, nodes: map[page.ID]*MutableNode{2: root}}
		got, err := newTestTree(store).PutEntry(root, NewEntry(0, []byte("h"), bytes.Repeat([]byte("r"), 48)))
		if err != nil {
			t.Fatal(err)
		}
		if got.IsLeaf() || store.nodes[testChildren(got)[0]].EntryCount() != 5 || store.nodes[testChildren(got)[1]].EntryCount() != 3 {
			t.Fatal("a replacement used an append split")
		}
		if !bytes.Equal(before, testChecksummedImage(root, testNodePageSize)) {
			t.Fatal("replacement split changed committed input")
		}
		assertTreeSeparators(t, store, got)
	})
}

func TestTreePutEntryReturnsAllocationError(t *testing.T) {
	allocationErr := errors.New("no page available")
	store := &memoryTreeStore{pageSize: 64, nextID: 3, nodes: make(map[page.ID]*MutableNode)}
	tree := newTestTree(store)
	root := NewLeafNode(2)
	store.StageNode(root)

	root, err := tree.PutEntry(root, NewEntry(0, []byte("a"), bytes.Repeat([]byte("v"), 16)))
	if err != nil {
		t.Fatal(err)
	}
	store.allocateErr = allocationErr
	if _, err := tree.PutEntry(root, NewEntry(0, []byte("b"), bytes.Repeat([]byte("v"), 16))); !errors.Is(err, allocationErr) {
		t.Fatalf("PutEntry error: got %v, want allocation error", err)
	}
}

// TestTreePutEntry_AcceptsKeyBeyondOnePage checks that large branch separators
// remain valid without changing the tree's page-size policy.
func TestTreePutEntry_AcceptsKeyBeyondOnePage(t *testing.T) {
	const pageSize int64 = 128
	store := &memoryTreeStore{pageSize: pageSize, nextID: 3, nodes: make(map[page.ID]*MutableNode)}
	tree := newTestTree(store)
	root := NewLeafNode(2)
	store.StageNode(root)
	for i := range 12 {
		key := bytes.Repeat([]byte{byte('a' + i)}, 256)
		var err error
		root, err = tree.PutEntry(root, NewEntry(0, key, []byte("value")))
		if err != nil {
			t.Fatal(err)
		}
	}
	for i := range 12 {
		key := bytes.Repeat([]byte{byte('a' + i)}, 256)
		entry, found, err := tree.FindEntryRef(root, key, true)
		if err != nil || !found || !bytes.Equal(entry.Value(), []byte("value")) {
			t.Fatalf("key %d: found=%t, error=%v", i, found, err)
		}
	}
	for _, node := range store.nodes {
		if node.EntryCount() == 0 {
			t.Fatal("split produced an empty node")
		}
		if !node.IsLeaf() && len(testChildren(node)) < 2 {
			t.Fatal("split produced a one-child branch")
		}
	}
}

func TestTree_PutAndFindWithoutDatabase(t *testing.T) {
	const (
		pageSize   int64   = 128 // This small page size forces several tree levels.
		rootPageID page.ID = 2   // Pages zero and one are reserved for metadata.
		firstNewID page.ID = 3   // New tree pages start after the root page.
		entryCount         = 100 // This many entries cannot fit in one 128-byte page.
	)

	store := &memoryTreeStore{
		pageSize: pageSize,
		nextID:   firstNewID,
		nodes:    make(map[page.ID]*MutableNode),
	}
	tree := newTestTree(store)
	root := NewLeafNode(rootPageID)
	store.StageNode(root)

	for index := range entryCount {
		key := fmt.Appendf(nil, "key-%03d", index)
		value := fmt.Appendf(nil, "value-%03d", index)
		var err error
		root, err = tree.PutEntry(root, NewEntry(0, key, value))
		if err != nil {
			t.Fatalf("put %q: %v", key, err)
		}
	}
	if root.IsLeaf() {
		t.Fatal("tree did not create a branch root")
	}

	for index := range entryCount {
		key := fmt.Appendf(nil, "key-%03d", index)
		want := fmt.Appendf(nil, "value-%03d", index)
		entry, found, err := tree.FindEntryRef(root, key, true)
		if err != nil {
			t.Fatalf("find %q: %v", key, err)
		}
		if !found || !bytes.Equal(entry.Value(), want) {
			t.Fatalf("find %q: found=%t value=%q, want %q", key, found, entry.Value(), want)
		}
	}
}

// TestTreePutEntry_RootSplitReturnsNewRoot catches a split that overwrites the
// old root instead of returning a new branch root above it.
func TestTreePutEntry_RootSplitReturnsNewRoot(t *testing.T) {
	const (
		pageSize   int64   = 128
		rootPageID page.ID = 1000
	)
	store := &memoryTreeStore{
		pageSize: pageSize,
		nextID:   2,
		nodes:    make(map[page.ID]*MutableNode),
	}
	tree := newTestTree(store)
	root := NewLeafNode(rootPageID)
	store.StageNode(root)

	inserted := 0
	for root.IsLeaf() {
		index := inserted
		key := fmt.Appendf(nil, "key-%02d", index)
		value := bytes.Repeat([]byte("v"), 40)
		var err error
		root, err = tree.PutEntry(root, NewEntry(0, key, value))
		if err != nil {
			t.Fatalf("put %q: %v", key, err)
		}
		inserted++
	}

	if got := root.PageID(); got == rootPageID {
		t.Fatalf("root page ID after split: got old page %d, want a new page", got)
	}
	if root.IsLeaf() {
		t.Fatal("root remains a leaf after split")
	}
	if got := testChildren(root)[0]; got != rootPageID {
		t.Fatalf("left child page ID: got %d, want old root page %d", got, rootPageID)
	}
	for index := 0; index < inserted; index++ {
		key := fmt.Appendf(nil, "key-%02d", index)
		entry, found, err := tree.FindEntryRef(root, key, true)
		if err != nil {
			t.Fatalf("find %q: %v", key, err)
		}
		if !found || !bytes.Equal(entry.Value(), bytes.Repeat([]byte("v"), 40)) {
			t.Fatalf("find %q after root split: found=%t value=%q", key, found, entry.Value())
		}
	}
}

func TestTreePutEntry_DoesNotChangeStoredInputNodes(t *testing.T) {
	left := NewLeafNode(2)
	if err := left.InsertEntry(NewEntry(0, []byte("a"), []byte("old"))); err != nil {
		t.Fatal(err)
	}
	right := NewLeafNode(3)
	if err := right.InsertEntry(NewEntry(0, []byte("z"), []byte("right"))); err != nil {
		t.Fatal(err)
	}
	root := testNode(NodeTypeBranch, 1, []Entry{{key: []byte("m")}}, []page.ID{left.PageID(), right.PageID()})
	store := &memoryTreeStore{
		pageSize: 128,
		nextID:   4,
		nodes:    map[page.ID]*MutableNode{1: root, 2: left, 3: right},
	}
	tree := newTestTree(store)
	beforeRoot := testChecksummedImage(root, testNodePageSize)
	beforeLeft := testChecksummedImage(left, testNodePageSize)

	if _, err := tree.PutEntry(root, NewEntry(0, []byte("a"), []byte("changed"))); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(testChecksummedImage(root, testNodePageSize), beforeRoot) {
		t.Fatal("write changed the input root")
	}
	if !bytes.Equal(testChecksummedImage(left, testNodePageSize), beforeLeft) {
		t.Fatal("write changed the stored input leaf")
	}
}

func TestTreePutEntry_ClonesOnlyChangedLeafWithoutSplit(t *testing.T) {
	left := NewLeafNode(2)
	if err := left.InsertEntry(NewEntry(0, []byte("a"), []byte("old"))); err != nil {
		t.Fatal(err)
	}
	right := NewLeafNode(3)
	if err := right.InsertEntry(NewEntry(0, []byte("z"), []byte("right"))); err != nil {
		t.Fatal(err)
	}
	root := testNode(NodeTypeBranch, 1, []Entry{{key: []byte("m")}}, []page.ID{left.PageID(), right.PageID()})
	store := &memoryTreeStore{
		pageSize: 4096,
		nextID:   4,
		nodes:    map[page.ID]*MutableNode{1: root, 2: left, 3: right},
		dirty:    make(map[page.ID]*MutableNode),
	}
	tree := newTestTree(store)

	if _, err := tree.PutEntry(root, NewEntry(0, []byte("a"), []byte("changed"))); err != nil {
		t.Fatal(err)
	}

	if len(store.dirty) != 1 {
		t.Fatalf("dirty node count: got %d, want 1", len(store.dirty))
	}
	if _, ok := store.dirty[left.PageID()]; !ok {
		t.Fatalf("dirty nodes do not contain changed leaf %d", left.PageID())
	}
	if _, ok := store.dirty[root.PageID()]; ok {
		t.Fatalf("unchanged root %d is dirty", root.PageID())
	}
}

type countingPutStore struct {
	*memoryTreeStore
	writes int
}

func TestTreePutIdenticalEntryKeepsNodesClean(t *testing.T) {
	for _, size := range []int{0, 128, 65536} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			store := &countingPutStore{memoryTreeStore: &memoryTreeStore{pageSize: 4096, nodes: make(map[page.ID]*MutableNode)}}
			node := NewLeafNode(2)
			value := bytes.Repeat([]byte("v"), size)
			if err := node.InsertEntry(NewEntry(0, []byte("key"), value)); err != nil {
				t.Fatal(err)
			}
			store.nodes[node.PageID()] = node
			tree := newTestTree(store)
			tree.SkipIdenticalPuts = true
			replacement := bytes.Clone(value)
			got, err := tree.PutEntry(node, NewEntry(0, []byte("key"), replacement))
			if err != nil {
				t.Fatal(err)
			}
			if got != node || store.writes != 0 || len(store.dirty) != 0 {
				t.Fatalf("identical entry changed nodes: writes=%d dirty=%d", store.writes, len(store.dirty))
			}
			if len(replacement) != 0 {
				replacement[0] = 'x'
				if testEntries(node)[0].value[0] != 'v' {
					t.Fatal("identical replacement borrowed caller bytes")
				}
			}
		})
	}
}

func TestTreePutIdenticalPrivateEntrySkipsWrite(t *testing.T) {
	store := &countingPutStore{memoryTreeStore: &memoryTreeStore{pageSize: 4096, nodes: make(map[page.ID]*MutableNode)}}
	committed := NewLeafNode(2)
	if err := committed.InsertEntry(NewEntry(0, []byte("key"), []byte("old"))); err != nil {
		t.Fatal(err)
	}
	store.nodes[committed.PageID()] = committed
	tree := newTestTree(store)
	tree.SkipIdenticalPuts = true
	private, err := tree.PutEntry(committed, NewEntry(0, []byte("key"), []byte("new")))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tree.PutEntry(private, NewEntry(0, []byte("key"), []byte("new"))); err != nil {
		t.Fatal(err)
	}
	if store.writes != 1 || string(testEntries(committed)[0].value) != "old" {
		t.Fatalf("private replacement: writes=%d committed=%q", store.writes, testEntries(committed)[0].value)
	}
}

func TestTreePutIdenticalEntryRewritesByDefault(t *testing.T) {
	store := &countingPutStore{memoryTreeStore: &memoryTreeStore{pageSize: 4096, nodes: make(map[page.ID]*MutableNode)}}
	node := NewLeafNode(2)
	if err := node.InsertEntry(NewEntry(0, []byte("key"), []byte("value"))); err != nil {
		t.Fatal(err)
	}
	store.nodes[node.PageID()] = node
	tree := newTestTree(store)
	if _, err := tree.PutEntry(node, NewEntry(0, []byte("key"), []byte("value"))); err != nil {
		t.Fatal(err)
	}
	if store.writes != 1 || len(store.dirty) != 1 {
		t.Fatalf("default identical Put stayed clean: writes=%d dirty=%d", store.writes, len(store.dirty))
	}
}

func TestTreeDeleteEntryRemovesExistingKey(t *testing.T) {
	store := &memoryTreeStore{pageSize: 256, nextID: 3, nodes: make(map[page.ID]*MutableNode)}
	tree := newTestTree(store)
	root := NewLeafNode(2)
	store.StageNode(root)
	for _, key := range []string{"a", "b", "c"} {
		var err error
		root, err = tree.PutEntry(root, NewEntry(0, []byte(key), []byte("value")))
		if err != nil {
			t.Fatal(err)
		}
	}

	root, found, err := tree.DeleteEntry(root, []byte("b"))
	if err != nil || !found {
		t.Fatalf("delete: found %t, error %v", found, err)
	}
	if _, found, err := tree.FindEntryRef(root, []byte("b"), true); err != nil || found {
		t.Fatalf("find deleted key: found %t, error %v", found, err)
	}
}

func TestTreeDeleteEntryMissingKeyDoesNotChangeTree(t *testing.T) {
	store := &memoryTreeStore{pageSize: 256, nextID: 3, nodes: make(map[page.ID]*MutableNode)}
	tree := newTestTree(store)
	root := NewLeafNode(2)
	store.StageNode(root)
	store.dirty = nil

	gotRoot, found, err := tree.DeleteEntry(root, []byte("missing"))
	if err != nil || found {
		t.Fatalf("delete: found %t, error %v", found, err)
	}
	if gotRoot != root {
		t.Fatal("missing delete replaced the root")
	}
	if len(store.dirty) != 0 {
		t.Fatal("missing delete staged a node")
	}
}

func TestTreeDeleteEntryValidatesKeyAndRejectsBucket(t *testing.T) {
	store := &memoryTreeStore{pageSize: 256, nextID: 3, nodes: make(map[page.ID]*MutableNode)}
	tree := newTestTree(store)
	root := NewLeafNode(2)
	store.StageNode(root)
	if err := root.InsertEntry(NewEntry(BucketLeafFlag, []byte("nested"), page.EncodeID(9))); err != nil {
		t.Fatal(err)
	}

	if _, _, err := tree.DeleteEntry(root, nil); !errors.Is(err, ErrKeyRequired) {
		t.Fatalf("empty key: got %v, want ErrKeyRequired", err)
	}
	largeKey := bytes.Repeat([]byte("k"), MaxKeySize+1)
	if _, _, err := tree.DeleteEntry(root, largeKey); !errors.Is(err, ErrKeyTooLarge) {
		t.Fatalf("large key: got %v, want ErrKeyTooLarge", err)
	}
	if _, _, err := tree.DeleteEntry(root, []byte("nested")); !errors.Is(err, ErrIncompatibleValue) {
		t.Fatalf("bucket key: got %v, want ErrIncompatibleValue", err)
	}
}

func TestTreeDeleteBucketEntryRejectsPlainValue(t *testing.T) {
	store := &memoryTreeStore{pageSize: 256, nextID: 3, nodes: make(map[page.ID]*MutableNode)}
	tree := newTestTree(store)
	root := NewLeafNode(2)
	store.StageNode(root)
	if err := root.InsertEntry(NewEntry(0, []byte("plain"), []byte("value"))); err != nil {
		t.Fatal(err)
	}
	if err := root.InsertEntry(NewEntry(BucketLeafFlag, []byte("nested"), page.EncodeID(9))); err != nil {
		t.Fatal(err)
	}
	if _, _, err := tree.DeleteBucketEntry(root, []byte("plain")); !errors.Is(err, ErrIncompatibleValue) {
		t.Fatalf("plain value: got %v, want ErrIncompatibleValue", err)
	}
	root, found, err := tree.DeleteBucketEntry(root, []byte("nested"))
	if err != nil || !found {
		t.Fatalf("bucket delete: found %t, error %v", found, err)
	}
	if _, found, err := tree.FindEntryRef(root, []byte("nested"), true); err != nil || found {
		t.Fatalf("deleted bucket entry: found %t, error %v", found, err)
	}
}

func TestTreeDeleteEntryDoesNotDirtyUnchangedParent(t *testing.T) {
	store := &memoryTreeStore{pageSize: 256, nextID: 5, nodes: make(map[page.ID]*MutableNode)}
	tree := newTestTree(store)
	left := NewLeafNode(3)
	right := NewLeafNode(4)
	for _, key := range []string{"a", "b", "c", "d"} {
		if err := left.InsertEntry(NewEntry(0, []byte(key), bytes.Repeat([]byte("l"), 32))); err != nil {
			t.Fatal(err)
		}
	}
	for _, key := range []string{"m", "n", "o", "p"} {
		if err := right.InsertEntry(NewEntry(0, []byte(key), bytes.Repeat([]byte("r"), 32))); err != nil {
			t.Fatal(err)
		}
	}
	root := NewRootNode(2, left.PageID(), right.PageID(), []byte("m"))
	store.StageNode(root)
	store.StageNode(left)
	store.StageNode(right)
	store.dirty = nil

	gotRoot, found, err := tree.DeleteEntry(root, []byte("o"))
	if err != nil || !found {
		t.Fatalf("delete: found %t, error %v", found, err)
	}
	if gotRoot != root {
		t.Fatal("delete replaced an unchanged root")
	}
	if _, dirty := store.dirty[root.PageID()]; dirty {
		t.Fatal("delete staged an unchanged parent")
	}
	if got := len(store.dirty); got != 1 {
		t.Fatalf("dirty node count: got %d, want 1", got)
	}
}

// TestTreeDeleteEntryDoesNotMergeCommittedParentInPlace checks a parent merge.
// Removing an empty first leaf forces repair of its under-full parent.
// The merge must change a private parent, not its committed image.
func TestTreeDeleteEntryDoesNotMergeCommittedParentInPlace(t *testing.T) {
	leaf := func(pageID page.ID, keys ...string) *MutableNode {
		node := NewLeafNode(pageID)
		for _, key := range keys {
			if err := node.InsertEntry(NewEntry(0, []byte(key), bytes.Repeat([]byte("v"), 16))); err != nil {
				t.Fatal(err)
			}
		}
		return node
	}
	branch := func(pageID page.ID, separators []string, children ...page.ID) *MutableNode {
		entries := make([]Entry, len(separators))
		for index, separator := range separators {
			entries[index] = Entry{key: []byte(separator)}
		}
		return testNode(NodeTypeBranch, pageID, entries, children)
	}
	firstKeys := []string{"a", "b", "c", "d"}

	firstKeys = []string{"a"}

	nodes := []*MutableNode{
		leaf(10, firstKeys...), leaf(11, "e", "f", "g", "h"),
		leaf(12, "i", "j", "k", "l"), leaf(13, "m", "n", "o", "p"), leaf(14, "q", "r", "s", "t"),
		branch(4, []string{"e"}, 10, 11),
		branch(5, []string{"m", "q"}, 12, 13, 14),
		branch(2, []string{"i"}, 4, 5),
	}
	store := &memoryTreeStore{pageSize: 256, nextID: 20, nodes: make(map[page.ID]*MutableNode)}
	committed := make(map[*MutableNode][]byte)
	for _, node := range nodes {
		store.nodes[node.PageID()] = node
		committed[node] = testChecksummedImage(node, testNodePageSize)
	}
	parent := store.nodes[4]
	if size := int64(parent.ImageSize()); size >= store.pageSize/4 {
		t.Fatalf("test setup: parent uses %d bytes, want an under-full parent below %d bytes", size, store.pageSize/4)
	}

	root, found, err := newTestTree(store).DeleteEntry(store.nodes[2], []byte("a"))
	if err != nil || !found {
		t.Fatalf("delete: found %t, error %v", found, err)
	}
	for node, before := range committed {
		if !bytes.Equal(testChecksummedImage(node, testNodePageSize), before) {
			t.Errorf("delete changed committed node %d in place", node.PageID())
		}
	}
	if _, dirty := store.dirty[4]; !dirty {
		t.Fatal("the parent merge did not stage a private parent")
	}
	if root.PageID() != 4 || !slices.Contains(store.freed, page.ID(5)) {
		t.Fatalf("the parent merge did not collapse the root: root=%d, freed=%v", root.PageID(), store.freed)
	}
}

func TestTreeDeleteEntryMergesAndCollapsesRoot(t *testing.T) {
	store := &memoryTreeStore{pageSize: 128, nextID: 3, nodes: make(map[page.ID]*MutableNode)}
	tree := newTestTree(store)
	root := NewLeafNode(2)
	store.StageNode(root)

	for index := range 40 {
		var err error
		root, err = tree.PutEntry(root, NewEntry(0, fmt.Appendf(nil, "key-%02d", index), bytes.Repeat([]byte("v"), 16)))
		if err != nil {
			t.Fatal(err)
		}
	}
	for index := range 39 {
		key := fmt.Appendf(nil, "key-%02d", index)
		var found bool
		var err error
		root, found, err = tree.DeleteEntry(root, key)
		if err != nil || !found {
			t.Fatalf("delete %q: found %t, error %v", key, found, err)
		}
	}
	if !root.IsLeaf() {
		t.Fatalf("root after merge: got branch page %d", root.PageID())
	}
	if len(store.freed) == 0 {
		t.Fatal("delete did not retire merged pages")
	}
}

func TestTreeDeleteEmptyLeafKeepsOtherLeavesClean(t *testing.T) {
	for _, count := range []int{2, 3} {
		for removed := range count {
			t.Run(fmt.Sprintf("children=%d/remove=%d", count, removed), func(t *testing.T) {
				store := &memoryTreeStore{pageSize: 128, nodes: make(map[page.ID]*MutableNode)}
				root := testNode(NodeTypeBranch, 2, nil, nil)
				leaves := make([]*MutableNode, count)
				for i := range count {
					leaf := NewLeafNode(page.ID(i + 3))
					key := []byte{byte('a' + i)}
					if err := leaf.InsertEntry(NewEntry(0, key, bytes.Repeat([]byte("v"), 65536))); err != nil {
						t.Fatal(err)
					}
					leaves[i] = leaf
					store.nodes[leaf.PageID()] = leaf
					if i == 0 {
						root.SetChild(0, leaf.PageID())
					} else {
						root.appendChild(key, leaf.PageID())
					}
				}
				store.nodes[root.PageID()] = root
				gotRoot, found, err := newTestTree(store).DeleteEntry(root, []byte{byte('a' + removed)})
				if err != nil || !found {
					t.Fatalf("delete: found=%t error=%v", found, err)
				}
				for i, leaf := range leaves {
					if i == removed {
						if !slices.Contains(store.freed, leaf.PageID()) {
							t.Fatal("empty leaf was not freed")
						}
						continue
					}
					if _, dirty := store.dirty[leaf.PageID()]; dirty {
						t.Fatalf("unchanged leaf %d is dirty", leaf.PageID())
					}
					entry, found, err := newTestTree(store).FindEntryRef(gotRoot, []byte{byte('a' + i)}, true)
					if err != nil || !found || !bytes.Equal(entry.Value(), testEntries(leaf)[0].value) {
						t.Fatalf("retained leaf %d: found=%t error=%v", leaf.PageID(), found, err)
					}
				}
				assertTreeSeparators(t, store, gotRoot)
			})
		}
	}
}

func TestTreeDeleteEmptyFirstLeafUpdatesAncestor(t *testing.T) {
	store := &memoryTreeStore{pageSize: 128, nodes: make(map[page.ID]*MutableNode)}
	branch := func(id page.ID, keys string, firstLeaf page.ID) *MutableNode {
		node := testNode(NodeTypeBranch, id, nil, nil)
		for i := range len(keys) {
			leaf := NewLeafNode(firstLeaf + page.ID(i))
			if err := leaf.InsertEntry(NewEntry(0, []byte{keys[i]}, bytes.Repeat([]byte("v"), 65536))); err != nil {
				t.Fatal(err)
			}
			store.nodes[leaf.PageID()] = leaf
			if i == 0 {
				node.SetChild(0, leaf.PageID())
			} else {
				node.appendChild([]byte{keys[i]}, leaf.PageID())
			}
		}
		store.nodes[id] = node
		return node
	}
	left := branch(3, "abc", 10)
	right := branch(4, "mno", 20)
	left = NewRootNode(5, left.PageID(), branch(6, "ghi", 30).PageID(), []byte("g"))
	right = NewRootNode(7, right.PageID(), branch(8, "stu", 40).PageID(), []byte("s"))
	store.nodes[left.PageID()] = left
	store.nodes[right.PageID()] = right
	root := NewRootNode(2, left.PageID(), right.PageID(), []byte("m"))
	store.nodes[root.PageID()] = root
	gotRoot, found, err := newTestTree(store).DeleteEntry(root, []byte("m"))
	if err != nil || !found {
		t.Fatalf("delete: found=%t error=%v", found, err)
	}
	wantSeparator := "n"

	wantSeparator = "m"
	if gotRoot != root {
		t.Fatal("removing the first leaf copied an unchanged ancestor")
	}
	if _, dirty := store.dirty[root.PageID()]; dirty {
		t.Fatal("removing the first leaf staged an unchanged ancestor")
	}

	if string(testEntries(gotRoot)[0].key) != wantSeparator {
		t.Fatalf("ancestor separator: got %q, want %q", testEntries(gotRoot)[0].key, wantSeparator)
	}
	if string(testEntries(root)[0].key) != "m" {
		t.Fatal("delete changed the committed ancestor in place")
	}
	for _, id := range []page.ID{10, 11, 12, 21, 22, 30, 31, 32, 40, 41, 42} {
		if _, dirty := store.dirty[id]; dirty {
			t.Fatalf("unchanged leaf %d is dirty", id)
		}
	}
	assertTreeSeparators(t, store, gotRoot)
}

func TestTreeDeleteEntryRandomOrderKeepsExactSeparators(t *testing.T) {
	store := &memoryTreeStore{pageSize: 192, nextID: 3, nodes: make(map[page.ID]*MutableNode)}
	tree := newTestTree(store)
	root := NewLeafNode(2)
	store.StageNode(root)

	const keyCount = 200
	for index := range keyCount {
		var err error
		root, err = tree.PutEntry(root, NewEntry(0, fmt.Appendf(nil, "key-%03d", index), bytes.Repeat([]byte("v"), 24)))
		if err != nil {
			t.Fatal(err)
		}
	}

	deleted := make([]bool, keyCount)
	for step := range keyCount {
		index := (step * 73) % keyCount
		key := fmt.Appendf(nil, "key-%03d", index)
		var found bool
		var err error
		root, found, err = tree.DeleteEntry(root, key)
		if err != nil || !found {
			t.Fatalf("delete %q: found %t, error %v", key, found, err)
		}
		deleted[index] = true
		assertTreeSeparators(t, store, root)
		for candidate := range keyCount {
			_, found, err := tree.FindEntryRef(root, fmt.Appendf(nil, "key-%03d", candidate), true)
			if err != nil {
				t.Fatal(err)
			}
			if found == deleted[candidate] {
				t.Fatalf("find key %d after step %d: found %t, deleted %t", candidate, step, found, deleted[candidate])
			}
		}
	}
}

func TestDeleteRepairDoesNotMergePastPageSize(t *testing.T) {
	const pageSize int64 = 256
	left := NewLeafNode(3)
	right := NewLeafNode(4)
	if err := left.InsertEntry(NewEntry(0, []byte("a"), bytes.Repeat([]byte("l"), 210))); err != nil {
		t.Fatal(err)
	}
	if err := right.InsertEntry(NewEntry(0, []byte("z"), []byte("r"))); err != nil {
		t.Fatal(err)
	}
	parent := NewRootNode(2, left.PageID(), right.PageID(), []byte("z"))

	if got := mergedChildrenSize(parent, 0, left, right); got <= pageSize {
		t.Fatalf("merged size: got %d, want more than %d", got, pageSize)
	}
	if !redistributeChildren(parent, 0, left, right, pageSize, pageSize/4) {
		t.Fatal("redistribution failed for two valid sibling pages")
	}
	if int64(left.ImageSize()) > pageSize || int64(right.ImageSize()) > pageSize {
		t.Fatalf("redistribution made an oversized page: left %d, right %d", left.ImageSize(), right.ImageSize())
	}
}

func TestDeleteRepairRedistributesByImageBytes(t *testing.T) {
	const pageSize int64 = 256
	left := NewLeafNode(3)
	right := NewLeafNode(4)
	for _, key := range []string{"a", "b", "c", "d", "e"} {
		if err := left.InsertEntry(NewEntry(0, []byte(key), bytes.Repeat([]byte("l"), 25))); err != nil {
			t.Fatal(err)
		}
	}
	if err := right.InsertEntry(NewEntry(0, []byte("z"), bytes.Repeat([]byte("r"), 25))); err != nil {
		t.Fatal(err)
	}
	parent := NewRootNode(2, left.PageID(), right.PageID(), []byte("z"))

	if !redistributeChildren(parent, 0, left, right, pageSize, pageSize/4) {
		t.Fatal("redistribution failed")
	}
	if right.EntryCount() < 3 {
		t.Fatalf("right entry count: got %d, want at least 3", right.EntryCount())
	}
	if int64(left.ImageSize()) < pageSize/4 || int64(right.ImageSize()) < pageSize/4 {
		t.Fatalf("redistribution left an avoidable underfull page: left %d, right %d", left.ImageSize(), right.ImageSize())
	}
	if got, want := parent.EntryAt(0).Key(), right.EntryAt(0).Key(); !bytes.Equal(got, want) {
		t.Fatalf("separator: got %q, want %q", got, want)
	}
}

func TestDeleteRepairSelectsSiblingThatRepairsUnderfullPage(t *testing.T) {
	const pageSize int64 = 256
	left := NewLeafNode(3)
	node := NewLeafNode(4)
	right := NewLeafNode(5)
	if err := left.InsertEntry(NewEntry(0, []byte("a"), bytes.Repeat([]byte("l"), 205))); err != nil {
		t.Fatal(err)
	}
	if err := node.InsertEntry(NewEntry(0, []byte("m"), []byte("n"))); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"z1", "z2", "z3", "z4", "z5"} {
		if err := right.InsertEntry(NewEntry(0, []byte(key), bytes.Repeat([]byte("r"), 30))); err != nil {
			t.Fatal(err)
		}
	}
	parent := testNode(NodeTypeBranch, 2, []Entry{{key: []byte("m")}, {key: []byte("z1")}}, []page.ID{left.PageID(), node.PageID(), right.PageID()})

	useLeft, ok := chooseSiblingRedistribution(parent, 1, left, node, right, pageSize, pageSize/4)
	if !ok {
		t.Fatal("no redistribution was selected")
	}
	if useLeft {
		t.Fatal("selected the left sibling that leaves the page underfull")
	}
}

func TestMergedBranchSizeMatchesImage(t *testing.T) {
	leftLeaf := NewLeafNode(30)
	rightLeaf := NewLeafNode(31)
	otherLeftLeaf := NewLeafNode(32)
	otherRightLeaf := NewLeafNode(33)
	left := NewRootNode(20, leftLeaf.PageID(), rightLeaf.PageID(), []byte("b"))
	right := NewRootNode(21, otherLeftLeaf.PageID(), otherRightLeaf.PageID(), []byte("z"))
	parent := NewRootNode(10, left.PageID(), right.PageID(), []byte("m"))

	want := mergedChildrenSize(parent, 0, left, right)
	parentCopy := parent.Clone()
	leftCopy := left.Clone()
	rightCopy := right.Clone()
	mergeChildren(parentCopy, 0, leftCopy, rightCopy)
	if got := int64(leftCopy.ImageSize()); got != want {
		t.Fatalf("merged branch size: got %d, want %d", got, want)
	}
}

func assertTreeSeparators(t *testing.T, store *memoryTreeStore, node *MutableNode) []byte {
	t.Helper()
	if node.IsLeaf() {
		if len(testEntries(node)) == 0 {
			return nil
		}
		return slices.Clone(testEntries(node)[0].key)
	}

	minimum := assertTreeSeparators(t, store, store.nodes[testChildren(node)[0]])
	for index := 1; index < len(testChildren(node)); index++ {
		childMinimum := assertTreeSeparators(t, store, store.nodes[testChildren(node)[index]])

		left := store.nodes[testChildren(node)[index-1]]
		for !left.IsLeaf() {
			left = store.nodes[testChildren(left)[len(testChildren(left))-1]]
		}
		separator := testEntries(node)[index-1].key
		if bytes.Compare(testEntries(left)[len(testEntries(left))-1].key, separator) >= 0 || bytes.Compare(separator, childMinimum) > 0 {
			t.Fatalf("branch %d separator %d does not divide its child ranges", node.PageID(), index-1)
		}

	}
	return minimum
}

func TestLeafSeparator(t *testing.T) {
	for _, pair := range [][2][]byte{
		{[]byte("account/apple"), []byte("account/banana")},
		{{0}, {0, 0}},
		{{0, 0xff}, {1, 0}},
		{{1, 0}, {1, 0, 0}},
		{{1, 2, 3}, {1, 3}},
		{bytes.Repeat([]byte{1}, 4096), append(bytes.Repeat([]byte{1}, 4096), 0)},
	} {
		left, right := pair[0], pair[1]
		separator := leafSeparator(left, right)
		if bytes.Compare(left, separator) >= 0 || bytes.Compare(separator, right) > 0 {
			t.Fatalf("%x does not divide %x and %x", separator, left, right)
		}
		if len(separator) > 1 && bytes.Compare(left, separator[:len(separator)-1]) < 0 {
			t.Fatalf("separator %x has an unnecessary byte", separator)
		}

	}
}

func TestAppendSplitSeparator(t *testing.T) {
	store := &memoryTreeStore{pageSize: 256, nextID: 3, nodes: make(map[page.ID]*MutableNode)}
	tree := newTestTree(store)
	root := NewLeafNode(2)
	store.StageNode(root)
	keys := [][]byte{
		append([]byte{'a'}, bytes.Repeat([]byte{'x'}, 64)...),
		append([]byte{'b'}, bytes.Repeat([]byte{'x'}, 64)...),
		append([]byte{'c'}, bytes.Repeat([]byte{'x'}, 64)...),
	}
	for _, key := range keys {
		var err error
		root, err = tree.PutEntry(root, NewEntry(0, key, bytes.Repeat([]byte{'v'}, 16)))
		if err != nil {
			t.Fatal(err)
		}
	}
	if root.IsLeaf() || store.nodes[testChildren(root)[0]].EntryCount() != 2 || store.nodes[testChildren(root)[1]].EntryCount() != 1 {
		t.Fatal("fixture did not use the append split")
	}
	want := keys[2]

	want = []byte{'c'}

	if !bytes.Equal(testEntries(root)[0].key, want) {
		t.Fatalf("append separator: got %q, want %q", testEntries(root)[0].key, want)
	}
	assertTreeSeparators(t, store, root)
}

func TestSeparatorBoundsAndGapInserts(t *testing.T) {
	for _, pageSize := range []int64{128, 512, 4096} {
		t.Run(fmt.Sprint(pageSize), func(t *testing.T) {
			store := &memoryTreeStore{pageSize: pageSize, nextID: 3, nodes: make(map[page.ID]*MutableNode)}
			tree := newTestTree(store)
			root := NewLeafNode(2)
			store.StageNode(root)
			reference := make(map[string][]byte)
			keys := separatorTestKeys("mixed", 512)
			random := rand.New(rand.NewSource(718))
			put := func(key []byte) {
				t.Helper()
				var err error
				root, err = tree.PutEntry(root, NewEntry(0, key, key))
				if err != nil {
					t.Fatal(err)
				}
				reference[string(key)] = slices.Clone(key)
				store.dirty = nil
			}
			for _, i := range random.Perm(len(keys)) {
				put(keys[i])
			}
			assertTreeSeparators(t, store, root)

			// Insert the artificial boundaries and keys beside them. This tests
			// the gaps that exact minimum separators did not expose before.
			var boundaries [][]byte
			for _, node := range store.nodes {
				if !node.IsLeaf() {
					for _, entry := range testEntries(node) {
						boundaries = append(boundaries, slices.Clone(entry.key))
					}
				}
			}
			for _, key := range boundaries {
				put(key)
				put(append(slices.Clone(key), 0))
				put(append(slices.Clone(key), 0xff))
			}
			checkSeparatorTree(t, tree, store, root, reference)
			for step := range 1800 {
				key := keys[random.Intn(len(keys))]
				if random.Intn(3) == 0 {
					put(key)
				} else {
					var found bool
					var err error
					root, found, err = tree.DeleteEntry(root, key)
					_, want := reference[string(key)]
					if err != nil || found != want {
						t.Fatalf("delete %x: found %t, want %t, error %v", key, found, want, err)
					}
					delete(reference, string(key))
					store.dirty = nil
				}
				if step%32 == 0 {
					checkSeparatorTree(t, tree, store, root, reference)
				}
			}
			checkSeparatorTree(t, tree, store, root, reference)
		})
	}
}

func checkSeparatorTree(t *testing.T, tree *testTree, store *memoryTreeStore, root *MutableNode, reference map[string][]byte) {
	t.Helper()
	assertTreeSeparators(t, store, root)
	keys := make([]string, 0, len(reference))
	for key := range reference {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	cursor := tree.Cursor(root)
	found, err := cursor.First()
	for i, key := range keys {
		_, actualKey, actualValue := cursor.Entry()
		if err != nil || !found || !bytes.Equal(actualKey, []byte(key)) || !bytes.Equal(actualValue, reference[key]) {
			t.Fatalf("scan entry %d: found %t, error %v", i, found, err)
		}
		found, err = cursor.Next()
	}
	if err != nil || found {
		t.Fatalf("scan end: found %t, error %v", found, err)
	}
	for _, key := range keys {
		entry, found, err := tree.FindEntryRef(root, []byte(key), true)
		if err != nil || !found || !bytes.Equal(entry.value, reference[key]) {
			t.Fatalf("lookup %x: found %t, error %v", key, found, err)
		}
		found, err = cursor.Seek([]byte(key))
		_, actualKey, _ := cursor.Entry()
		if err != nil || !found || !bytes.Equal(actualKey, []byte(key)) {
			t.Fatalf("seek %x: found %t, error %v", key, found, err)
		}
	}
}

func separatorTestKeys(kind string, count int) [][]byte {
	keys := make([][]byte, count)
	for i := range keys {
		key := make([]byte, 8)
		binary.BigEndian.PutUint64(key, uint64(i)*3+1)
		switch kind {
		case "long":
			key = append(key, bytes.Repeat([]byte{byte(i)}, 120)...)
		case "prefix":
			key = append(bytes.Repeat([]byte("account/"), 15), key...)
		case "mixed":
			key = append([]byte{0, byte(i % 4)}, key...)
			key = append(key, bytes.Repeat([]byte{byte(i)}, i%70)...)
		}
		keys[i] = key
	}
	return keys
}

func TestFenceKeepsParentCleanAfterMinimumDelete(t *testing.T) {
	store := &memoryTreeStore{pageSize: 512, nextID: 5, nodes: make(map[page.ID]*MutableNode)}
	tree := newTestTree(store)
	left, right := NewLeafNode(2), NewLeafNode(3)
	for i := range 4 {
		for _, item := range []struct {
			node *MutableNode
			side string
		}{{left, "a"}, {right, "b"}} {
			key := fmt.Appendf(nil, "account/%s/%03d", item.side, i)
			if err := item.node.InsertEntry(NewEntry(0, key, key)); err != nil {
				t.Fatal(err)
			}
		}
	}
	separator := leafSeparator(testEntries(left)[len(testEntries(left))-1].key, testEntries(right)[0].key)
	root := NewRootNode(4, left.PageID(), right.PageID(), separator)
	store.StageNode(left)
	store.StageNode(right)
	store.StageNode(root)
	store.dirty = nil
	oldRoot := root
	oldSeparator := slices.Clone(testEntries(root)[0].key)
	var err error
	root, found, err := tree.DeleteEntry(root, []byte("account/b/000"))
	if err != nil || !found {
		t.Fatalf("delete minimum: found=%t, error=%v", found, err)
	}
	assertTreeSeparators(t, store, root)

	if root != oldRoot || !bytes.Equal(testEntries(root)[0].key, oldSeparator) {
		t.Fatal("a minimum-only delete changed the saved parent fence")
	}
	if _, dirty := store.dirty[root.PageID()]; dirty {
		t.Fatal("a minimum-only delete made the parent dirty")
	}

}

func TestFenceDeletesAndRefillsOldGaps(t *testing.T) {
	for _, pageSize := range []int64{128, 512} {
		t.Run(fmt.Sprint(pageSize), func(t *testing.T) {
			store := &memoryTreeStore{pageSize: pageSize, nextID: 3, nodes: make(map[page.ID]*MutableNode)}
			tree := newTestTree(store)
			root := NewLeafNode(2)
			store.StageNode(root)
			reference := make(map[string][]byte)
			keys := separatorTestKeys("mixed", 1024)
			put := func(key []byte) {
				t.Helper()
				var err error
				root, err = tree.PutEntry(root, NewEntry(0, key, key))
				if err != nil {
					t.Fatal(err)
				}
				reference[string(key)] = slices.Clone(key)
				store.dirty = nil
			}
			remove := func(key []byte) {
				t.Helper()
				var found bool
				var err error
				root, found, err = tree.DeleteEntry(root, key)
				_, want := reference[string(key)]
				if err != nil || found != want {
					t.Fatalf("delete %x: found=%t, want=%t, error=%v", key, found, want, err)
				}
				delete(reference, string(key))
				store.dirty = nil
			}
			for _, index := range rand.New(rand.NewSource(519)).Perm(len(keys)) {
				put(keys[index])
			}
			if root.IsLeaf() || store.nodes[testChildren(root)[0]].IsLeaf() {
				t.Fatal("fixture did not force at least three tree levels")
			}
			var oldFences, rightMinima [][]byte
			for _, node := range store.nodes {
				if node.IsLeaf() {
					continue
				}
				for i, child := range testChildren(node)[1:] {
					oldFences = append(oldFences, slices.Clone(testEntries(node)[i].key))
					minimum, err := tree.subtreeMinimum(store.nodes[child])
					if err != nil {
						t.Fatal(err)
					}
					rightMinima = append(rightMinima, slices.Clone(minimum))
				}
			}
			for i, key := range rightMinima {
				remove(key)
				if i%32 == 0 {
					checkSeparatorTree(t, tree, store, root, reference)
				}
			}
			// Remove most keys from each range. This forces sibling moves,
			// first-child removal, branch merging, and ancestor repair.
			for i, key := range keys {
				if i%4 != 1 {
					remove(key)
				}
				if i%32 == 0 {
					checkSeparatorTree(t, tree, store, root, reference)
				}
			}
			for _, key := range keys {
				put(key)
			}
			for _, key := range oldFences {
				put(key)
				put(append(slices.Clone(key), 0))
				put(append(slices.Clone(key), 0xff))
			}
			checkSeparatorTree(t, tree, store, root, reference)
			remaining := make([]string, 0, len(reference))
			for key := range reference {
				remaining = append(remaining, key)
			}
			slices.Sort(remaining)
			for i, r := range slices.Backward(remaining) {
				remove([]byte(r))
				if i%32 == 0 {
					checkSeparatorTree(t, tree, store, root, reference)
				}
			}
			if !root.IsLeaf() || root.EntryCount() != 0 {
				t.Fatal("deleting all keys did not collapse to an empty leaf root")
			}
			for _, key := range oldFences {
				put(key)
			}
			checkSeparatorTree(t, tree, store, root, reference)
		})
	}
}

// subtreeMinimum finds the first key below node. The search follows the first
// child until it reaches a leaf. The returned key belongs to that leaf and
// remains valid while the leaf remains valid. An empty leaf returns nil.
func (tree *testTree) subtreeMinimum(node *MutableNode) ([]byte, error) {
	for !node.IsLeaf() {
		var err error
		node, err = tree.readChild(node, 0)
		if err != nil {
			return nil, err
		}
	}
	return node.firstKey(), nil
}

// testTree translates fixtures to the production page-ID interface.
// Assertions can inspect fixture nodes without adding representation choices to Tree.
type testTree struct {
	*Tree
	fixtures interface {
		seedNode(*MutableNode)
		lookupNode(page.ID) *MutableNode
	}
}

func newTestTree(store interface {
	Store
	seedNode(*MutableNode)
	lookupNode(page.ID) *MutableNode
}) *testTree {
	return &testTree{Tree: NewTree(store), fixtures: store}
}

func (tree *testTree) register(root *MutableNode) {
	if _, err := tree.store.ReadNode(root.PageID()); err != nil {
		tree.fixtures.seedNode(root)
	}
}
func (tree *testTree) node(id page.ID, err error) (*MutableNode, error) {
	if err != nil {
		return nil, err
	}
	if existing := tree.fixtures.lookupNode(id); existing != nil {
		return existing, nil
	}
	node, err := tree.store.ReadNode(id)
	if err != nil {
		return nil, err
	}
	return node.checked(tree.store.PageSize())
}
func (tree *testTree) PutEntry(root *MutableNode, entry Entry) (*MutableNode, error) {
	tree.register(root)
	return tree.node(tree.Tree.PutEntry(root.PageID(), entry))
}
func (tree *testTree) FindEntryRef(root *MutableNode, key []byte, includeKey bool) (Entry, bool, error) {
	tree.register(root)
	return tree.Tree.FindEntryRef(root.PageID(), key, includeKey)
}
func (tree *testTree) FindEntryRefFromPage(id page.ID, key []byte, includeKey bool) (Entry, bool, error) {
	return tree.Tree.FindEntryRef(id, key, includeKey)
}
func (tree *testTree) DeleteEntry(root *MutableNode, key []byte) (*MutableNode, bool, error) {
	tree.register(root)
	id, found, err := tree.Tree.DeleteEntry(root.PageID(), key)
	if err != nil {
		return nil, found, err
	}
	node, err := tree.node(id, nil)
	return node, found, err
}
func (tree *testTree) DeleteBucketEntry(root *MutableNode, key []byte) (*MutableNode, bool, error) {
	tree.register(root)
	id, found, err := tree.Tree.DeleteBucketEntry(root.PageID(), key)
	if err != nil {
		return nil, found, err
	}
	node, err := tree.node(id, nil)
	return node, found, err
}
func (tree *testTree) DeleteEntries(root *MutableNode, keys [][]byte) (*MutableNode, bool, error) {
	tree.register(root)
	id, found, err := tree.Tree.DeleteEntries(root.PageID(), keys)
	if err != nil {
		return nil, found, err
	}
	node, err := tree.node(id, nil)
	return node, found, err
}
func (tree *testTree) Cursor(root *MutableNode) *Cursor {
	tree.register(root)
	cursor := NewCursor(tree.store, root.PageID())
	return &cursor
}
func (tree *testTree) readChild(parent *MutableNode, index int) (*MutableNode, error) {
	node, err := tree.Tree.readChild(parent.ReadOnly(), index)
	if err != nil {
		return nil, err
	}
	return node.checked(tree.store.PageSize())
}
func (store *memoryTreeStore) EditNode(id page.ID) (*MutableNode, error) {
	node := store.nodes[id]
	if node == nil {
		return nil, ErrInvalid
	}
	if dirty, ok := store.dirty[id]; ok {
		return dirty, nil
	}
	private := node.Clone()
	store.StageNode(private)
	return private, nil
}

func (store *countingPutStore) EditNode(id page.ID) (*MutableNode, error) {
	store.writes++
	return store.memoryTreeStore.EditNode(id)
}

func (*memoryTreeStore) Writable() bool { return true }

func (store *memoryTreeStore) TakeSplitBuffer() []byte {
	return make([]byte, 0, 2*store.PageSize())
}

func (*memoryTreeStore) ReturnSplitBuffer([]byte) {}

func (*memoryTreeStore) ImageBuffer() []byte { return nil }

func (store *memoryTreeStore) seedNode(node *MutableNode) {
	if store.nodes == nil {
		store.nodes = make(map[page.ID]*MutableNode)
	}
	store.nodes[node.PageID()] = node
}

// TestTreePutLargeEntry_OwnLeafKeepsEveryKey puts values larger than a page between small entries, as new keys and as replacements, in a root leaf and in a deeper tree.
// Each large value must get its own leaf, and every key must keep its value.
func TestTreePutLargeEntry_OwnLeafKeepsEveryKey(t *testing.T) {
	const pageSize = 4096
	for _, keys := range []int{6, 400} {
		for _, position := range []int{0, 3, keys / 2, keys - 1, keys} {
			for _, replace := range []bool{false, true} {
				if replace && position == keys {
					continue
				}
				t.Run(fmt.Sprintf("keys=%d/position=%d/replace=%t", keys, position, replace), func(t *testing.T) {
					store := &memoryTreeStore{pageSize: pageSize, nextID: 1001, nodes: make(map[page.ID]*MutableNode)}
					tree := newTestTree(store)
					root := NewLeafNode(1000)
					store.StageNode(root)
					want := map[string][]byte{}
					key := func(index int) []byte { return fmt.Appendf(nil, "key-%05d", index*2) }
					var err error
					rootID := root.PageID()
					for index := range keys {
						want[string(key(index))] = []byte("small")
						if rootID, err = tree.Tree.PutEntry(rootID, NewEntry(0, key(index), []byte("small"))); err != nil {
							t.Fatal(err)
						}
					}
					large := bytes.Repeat([]byte("L"), 3*pageSize)
					largeKey := fmt.Appendf(nil, "key-%05d", position*2+1)
					if replace {
						largeKey = key(position)
					}
					want[string(largeKey)] = large
					if rootID, err = tree.Tree.PutEntry(rootID, NewEntry(0, largeKey, large)); err != nil {
						t.Fatal(err)
					}
					for k, v := range want {
						entry, found, err := tree.Tree.FindEntryRef(rootID, []byte(k), true)
						if err != nil || !found || !bytes.Equal(entry.Value(), v) {
							t.Fatalf("key %q: found=%t error=%v", k, found, err)
						}
					}
					for _, node := range store.nodes {
						if node.IsLeaf() && node.EntryCount() > 1 && node.ImageSize() > pageSize {
							t.Fatalf("leaf %d shares a large value with %d other entries", node.PageID(), node.EntryCount()-1)
						}
					}
				})
			}
		}
	}
}

// TestTreePutLargeEntry_MovesNestedBucketParents puts a large value before nested bucket entries of the same leaf.
// The entries after the large value go to a new leaf, so the parent link of each nested bucket root must name that leaf.
func TestTreePutLargeEntry_MovesNestedBucketParents(t *testing.T) {
	const pageSize = 4096
	store := &memoryTreeStore{pageSize: pageSize, nextID: 2001, nodes: make(map[page.ID]*MutableNode)}
	tree := newTestTree(store)
	root := NewLeafNode(2000)
	store.StageNode(root)
	rootID := root.PageID()
	var err error
	for index := range 4 {
		entry := NewEntry(BucketLeafFlag, fmt.Appendf(nil, "bucket-%d", index), page.EncodeID(page.ID(5000+index)))
		if rootID, err = tree.Tree.PutEntry(rootID, entry); err != nil {
			t.Fatal(err)
		}
	}
	if rootID, err = tree.Tree.PutEntry(rootID, NewEntry(0, []byte("a-large"), bytes.Repeat([]byte("L"), 3*pageSize))); err != nil {
		t.Fatal(err)
	}
	for index := range 4 {
		bucketRoot := page.ID(5000 + index)
		parent, ok := tree.Tree.Parent(bucketRoot)
		if !ok {
			t.Fatalf("bucket root %d has no parent link", bucketRoot)
		}
		entry, found, _, err := store.nodes[parent].ReadOnly().Lookup(fmt.Appendf(nil, "bucket-%d", index), true)
		if err != nil || !found || entry.flags != BucketLeafFlag {
			t.Fatalf("bucket root %d: parent %d does not hold its entry", bucketRoot, parent)
		}
	}
}

// pageBufferStore copies each edited node into a buffer of one page, as the transaction store does.
// A change that makes such a leaf larger than a page then uses the split buffer.
type pageBufferStore struct {
	memoryTreeStore
	taken, returned int
}

func (store *pageBufferStore) EditNode(id page.ID) (*MutableNode, error) {
	node := store.nodes[id]
	if node == nil {
		return nil, ErrInvalid
	}
	if dirty, ok := store.dirty[id]; ok {
		return dirty, nil
	}
	private := node.ReadOnly().Copy(make([]byte, 0, store.PageSize()), store.PageSize())
	store.StageNode(private)
	return private, nil
}

func (store *pageBufferStore) ImageBuffer() []byte {
	return make([]byte, 0, store.PageSize())
}

func (store *pageBufferStore) TakeSplitBuffer() []byte {
	store.taken++
	return store.memoryTreeStore.TakeSplitBuffer()
}

func (store *pageBufferStore) ReturnSplitBuffer(buffer []byte) {
	if int64(cap(buffer)) == 2*store.PageSize() {
		store.returned++
	}
}

// TestTreePutEntry_SplitBufferKeepsEveryKey inserts and grows entries in leaves that use page buffers, so each split goes through the split buffer.
// Each split must give the buffer back, and the left leaf must return to its page buffer.
func TestTreePutEntry_SplitBufferKeepsEveryKey(t *testing.T) {
	const pageSize = 512
	store := &pageBufferStore{memoryTreeStore: memoryTreeStore{pageSize: pageSize, nextID: 3001, nodes: make(map[page.ID]*MutableNode)}}
	tree := NewTree(store)
	rootNode := NewLeafNode(3000)
	store.seedNode(rootNode)
	root := rootNode.PageID()
	random := rand.New(rand.NewSource(5))
	want := make(map[string][]byte)
	for round := range 600 {
		key := fmt.Appendf(nil, "key-%05d", random.Intn(400))
		value := bytes.Repeat([]byte{byte(round)}, 1+random.Intn(pageSize/4))
		var err error
		if root, err = tree.PutEntry(root, NewEntry(0, key, value)); err != nil {
			t.Fatal(err)
		}
		want[string(key)] = value
		// The next put starts from committed nodes, so each put copies its leaf into a new page buffer.
		for id, node := range store.dirty {
			store.nodes[id] = node
		}
		clear(store.dirty)
	}
	if store.taken == 0 || store.returned != store.taken {
		t.Fatalf("split buffer taken %d times and returned %d times", store.taken, store.returned)
	}
	for key, value := range want {
		entry, found, err := tree.FindEntryRef(root, []byte(key), true)
		if err != nil || !found || !bytes.Equal(entry.Value(), value) {
			t.Fatalf("key %q: found=%t err=%v", key, found, err)
		}
	}
	for id, node := range store.nodes {
		if node.NeedsSplit(pageSize) {
			t.Fatalf("node %d has %d bytes", id, node.ImageSize())
		}
	}
}

// TestTreeInsertNeighbor_PrefixKeyBeforeLargeEntry puts a small entry beside a leaf that holds only a large entry.
// The new key is a prefix of the large key and has no spare capacity, so a separator that extends it past its length panics.
// It covers a root leaf and a leaf under a branch.
func TestTreeInsertNeighbor_PrefixKeyBeforeLargeEntry(t *testing.T) {
	const pageSize = 512
	for _, underBranch := range []bool{false, true} {
		store := &memoryTreeStore{pageSize: pageSize, nextID: 3001, nodes: make(map[page.ID]*MutableNode)}
		tree := NewTree(store)
		root := NewLeafNode(3000)
		store.StageNode(root)
		rootID := root.PageID()
		var err error
		if underBranch {
			if rootID, err = tree.PutEntry(rootID, NewEntry(0, []byte("zz"), []byte("small"))); err != nil {
				t.Fatal(err)
			}
		}
		large := bytes.Repeat([]byte("v"), 2*pageSize)
		if rootID, err = tree.PutEntry(rootID, NewEntry(0, []byte("ab"), large)); err != nil {
			t.Fatal(err)
		}
		key := make([]byte, 1)
		key[0] = 'a'
		if rootID, err = tree.PutEntry(rootID, NewEntry(0, key, []byte("small"))); err != nil {
			t.Fatal(err)
		}
		for _, want := range []string{"a", "ab"} {
			if _, found, err := tree.FindEntryRef(rootID, []byte(want), true); err != nil || !found {
				t.Fatalf("under branch %t: key %q: found=%t err=%v", underBranch, want, found, err)
			}
		}
	}
}

// TestTreePutEntry_SingleEntryGrowthTakesNoSplitBuffer replaces the only entry of a leaf with values of one to two pages and of more than two pages.
// Such a leaf cannot split, so it must not use the split buffer.
func TestTreePutEntry_SingleEntryGrowthTakesNoSplitBuffer(t *testing.T) {
	const pageSize = 512
	for _, size := range []int{pageSize + pageSize/2, 3 * pageSize} {
		store := &pageBufferStore{memoryTreeStore: memoryTreeStore{pageSize: pageSize, nextID: 3001, nodes: make(map[page.ID]*MutableNode)}}
		tree := NewTree(store)
		rootNode := NewLeafNode(3000)
		store.seedNode(rootNode)
		root, err := tree.PutEntry(rootNode.PageID(), NewEntry(0, []byte("key"), []byte("small")))
		if err != nil {
			t.Fatal(err)
		}
		clear(store.dirty)
		value := bytes.Repeat([]byte("v"), size)
		if root, err = tree.PutEntry(root, NewEntry(0, []byte("key"), value)); err != nil {
			t.Fatal(err)
		}
		if store.taken != 0 {
			t.Fatalf("value of %d bytes: split buffer taken %d times", size, store.taken)
		}
		if store.dirty[root].shared {
			t.Fatalf("value of %d bytes: the leaf shares the image that it owns", size)
		}
		entry, found, err := tree.FindEntryRef(root, []byte("key"), true)
		if err != nil || !found || !bytes.Equal(entry.Value(), value) {
			t.Fatalf("value of %d bytes: found=%t err=%v", size, found, err)
		}
	}
}

// TestTreePutLargeEntry_RecordsNewBucketParent puts a bucket entry whose name needs more than a page beside a small entry.
// The large-entry path must record the parent of the new bucket root, because a later move of that root needs it.
func TestTreePutLargeEntry_RecordsNewBucketParent(t *testing.T) {
	const pageSize = 4096
	store := &memoryTreeStore{pageSize: pageSize, nextID: 3001, nodes: make(map[page.ID]*MutableNode)}
	tree := newTestTree(store)
	root := NewLeafNode(3000)
	store.StageNode(root)
	rootID, err := tree.Tree.PutEntry(root.PageID(), NewEntry(0, []byte("a"), []byte("small")))
	if err != nil {
		t.Fatal(err)
	}
	const bucketRoot page.ID = 7000
	name := bytes.Repeat([]byte("b"), pageSize)
	if rootID, err = tree.Tree.PutEntry(rootID, NewEntry(BucketLeafFlag, name, page.EncodeID(bucketRoot))); err != nil {
		t.Fatal(err)
	}
	parent, ok := tree.Tree.Parent(bucketRoot)
	if !ok {
		t.Fatal("the new bucket root has no parent link")
	}
	entry, found, _, err := store.nodes[parent].ReadOnly().Lookup(name, true)
	if err != nil || !found || entry.flags != BucketLeafFlag {
		t.Fatalf("parent %d does not hold the bucket entry", parent)
	}
	if _, err := tree.Tree.RepairMoved(rootID, map[page.ID]page.ID{bucketRoot: bucketRoot + 1}); err != nil {
		t.Fatalf("repair of the moved bucket root: %v", err)
	}
}

// TestTreePutEntries_SortedRunsKeepEveryKey puts sorted runs of entries into trees with small pages.
// The runs have equal keys, keys of many leaves, many new keys for one leaf, and values larger than a page.
func TestTreePutEntries_SortedRunsKeepEveryKey(t *testing.T) {
	for _, pageSize := range []int64{128, 512, 4096} {
		t.Run(fmt.Sprint(pageSize), func(t *testing.T) {
			store := &memoryTreeStore{pageSize: pageSize, nextID: 3, nodes: make(map[page.ID]*MutableNode)}
			tree := newTestTree(store)
			root := NewLeafNode(2)
			store.StageNode(root)
			rootID := root.PageID()
			reference := make(map[string][]byte)
			keys := separatorTestKeys("mixed", 512)
			random := rand.New(rand.NewSource(1124))
			for round := range 240 {
				// Even rounds put a range of neighbor keys, and odd rounds put random keys.
				start := random.Intn(len(keys))
				run := make([]Entry, 1+random.Intn(96))
				for index := range run {
					key := keys[(start+index)%len(keys)]
					if round%2 == 1 {
						key = keys[random.Intn(len(keys))]
					}
					value := fmt.Appendf(nil, "value-%d-%d", round, index)
					if random.Intn(24) == 0 {
						value = bytes.Repeat([]byte{byte(round)}, int(2*pageSize))
					}
					run[index] = NewEntry(0, key, value)
				}
				// A stable sort keeps the order of equal keys, so the last one must win.
				slices.SortStableFunc(run, func(a, b Entry) int { return bytes.Compare(a.key, b.key) })
				for _, entry := range run {
					reference[string(entry.key)] = entry.value
				}
				var err error
				if rootID, err = tree.Tree.PutEntries(rootID, run); err != nil {
					t.Fatalf("round %d: %v", round, err)
				}
				store.dirty = nil
				if round%8 != 0 && round != 239 {
					continue
				}
				current, err := tree.node(rootID, nil)
				if err != nil {
					t.Fatal(err)
				}
				checkSeparatorTree(t, tree, store, current, reference)
				for _, node := range store.nodes {
					if node.NeedsSplit(pageSize) {
						t.Fatalf("round %d: node %d has %d entries in %d bytes", round, node.PageID(), node.EntryCount(), node.ImageSize())
					}
				}
			}
		})
	}
}

// TestTreePutEntries_EditsEachLeafOnce replaces every value of a tree in one sorted run.
// The tree must ask the store for each leaf one time, and identical values must change no node.
func TestTreePutEntries_EditsEachLeafOnce(t *testing.T) {
	store := &countingPutStore{memoryTreeStore: &memoryTreeStore{pageSize: 4096, nextID: 3, nodes: make(map[page.ID]*MutableNode)}}
	tree := newTestTree(store)
	root := NewLeafNode(2)
	store.StageNode(root)
	entries := func(value string) []Entry {
		run := make([]Entry, 600)
		for index := range run {
			run[index] = NewEntry(0, fmt.Appendf(nil, "key-%05d", index), []byte(value))
		}
		return run
	}
	rootID, err := tree.Tree.PutEntries(root.PageID(), entries("first value"))
	if err != nil {
		t.Fatal(err)
	}
	leaves := 0
	for _, node := range store.nodes {
		if node.IsLeaf() {
			leaves++
		}
	}
	if leaves < 3 {
		t.Fatalf("tree has %d leaves, want 3 or more", leaves)
	}
	store.dirty, store.writes = nil, 0
	if got, err := tree.Tree.PutEntries(rootID, entries("other value")); err != nil || got != rootID {
		t.Fatalf("replace: root %d, want %d, error %v", got, rootID, err)
	}
	if store.writes != leaves || len(store.dirty) != leaves {
		t.Fatalf("replace: %d edits of %d nodes, want one edit of each of %d leaves", store.writes, len(store.dirty), leaves)
	}
	store.dirty, store.writes = nil, 0
	tree.SkipIdenticalPuts = true
	if got, err := tree.Tree.PutEntries(rootID, entries("other value")); err != nil || got != rootID {
		t.Fatalf("identical: root %d, want %d, error %v", got, rootID, err)
	}
	if store.writes != 0 || len(store.dirty) != 0 {
		t.Fatalf("identical: %d edits of %d nodes, want none", store.writes, len(store.dirty))
	}
	// A bucket entry in the run stops the run.
	// The entries before it are in the tree.
	if _, _, err := tree.Tree.DeleteEntry(rootID, []byte("key-00300")); err != nil {
		t.Fatal(err)
	}
	if got, err := tree.Tree.PutEntry(rootID, NewEntry(BucketLeafFlag, []byte("key-00300"), page.EncodeID(900))); err != nil || got != rootID {
		t.Fatalf("bucket entry: root %d, error %v", got, err)
	}
	if _, err := tree.Tree.PutEntries(rootID, entries("last value")); !errors.Is(err, ErrIncompatibleValue) {
		t.Fatalf("run across a bucket entry: %v", err)
	}
	for index, want := range map[int]string{0: "last value", 299: "last value", 301: "other value", 599: "other value"} {
		entry, found, err := tree.Tree.FindEntryRef(rootID, fmt.Appendf(nil, "key-%05d", index), false)
		if err != nil || !found || string(entry.value) != want {
			t.Fatalf("key %d: %q, want %q, found %t, error %v", index, entry.value, want, found, err)
		}
	}
}
