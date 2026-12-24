package btree

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/Issaminu/kvlite/internal/page"
)

// TestEqualEntries_MatchesEntryComparison checks the common leading and trailing entries of a node and its changed copy against a comparison of each entry.
func TestEqualEntries_MatchesEntryComparison(t *testing.T) {
	same := func(base, target *MutableNode, baseIndex, targetIndex int) bool {
		if base.IsLeaf() {
			left, right := base.EntryAt(baseIndex), target.EntryAt(targetIndex)
			return left.flags == right.flags && bytes.Equal(left.key, right.key) && bytes.Equal(left.value, right.value)
		}
		return bytes.Equal(base.separator(baseIndex), target.separator(targetIndex)) && base.ChildAt(baseIndex+1) == target.ChildAt(targetIndex+1)
	}
	for seed := range uint64(400) {
		random := rand.New(rand.NewPCG(seed, 4))
		count := 1 + random.IntN(12)
		var base *MutableNode
		if random.IntN(2) == 0 {
			base = NewLeafNode(7)
			for index := range count {
				base.insertEntry(index, NewEntry(0, fmt.Appendf(nil, "key-%03d", index*2), bytes.Repeat([]byte{byte(random.IntN(3))}, random.IntN(4))))
			}
		} else {
			base = &MutableNode{image: newBranchImage(5, 100)}
			for index := range count {
				base.appendChild(fmt.Appendf(nil, "key-%03d", index*2), page.ID(101+index))
			}
		}
		target := base.Clone()
		index := random.IntN(count)
		switch {
		case base.IsLeaf() && random.IntN(3) == 0:
			target.DeleteLeafEntries(index, nil)
		case base.IsLeaf() && random.IntN(2) == 0:
			target.setEntry(index, 0, bytes.Repeat([]byte{byte(random.IntN(3))}, random.IntN(4)))
		case base.IsLeaf():
		case random.IntN(2) == 0:
			target.SetChild(index, 500)
		default:
			target.insertChild(index+1, fmt.Appendf(nil, "key-%03d", index*2+1), 500)
		}
		limit := min(base.EntryCount(), target.EntryCount())
		wantPrefix := 0
		for wantPrefix < limit && same(base, target, wantPrefix, wantPrefix) {
			wantPrefix++
		}
		wantSuffix := 0
		for wantSuffix < limit-wantPrefix && same(base, target, base.EntryCount()-1-wantSuffix, target.EntryCount()-1-wantSuffix) {
			wantSuffix++
		}
		if prefix, suffix := EqualEntries(base.ReadOnly(), target.ReadOnly()); prefix != wantPrefix || suffix != wantSuffix {
			t.Fatalf("seed %d: EqualEntries = %d, %d; want %d, %d", seed, prefix, suffix, wantPrefix, wantSuffix)
		}
	}
}

// EqualEntries returns the number of leading and trailing entries that two nodes of the same type have in common.
// A common leaf entry has the same flags, key, and value.
// A common branch entry has the same separator and the same child on its right side.
// The two counts do not overlap, so prefix+suffix is at most the smaller entry count.
// A WAL entry patch then needs only the entries between them.
// The data of consecutive entries is contiguous in an image, so each side needs one byte comparison after the size checks.
func EqualEntries(base, target Node) (prefix, suffix int) {
	baseCount, targetCount := base.EntryCount(), target.EntryCount()
	limit := min(baseCount, targetCount)
	baseImage, targetImage := base.image, target.image
	if base.IsLeaf() {
		prefix = equalLeafEntries(baseImage, targetImage, 0, 0, 1, limit)
		suffix = equalLeafEntries(baseImage, targetImage, baseCount-1, targetCount-1, -1, limit-prefix)
	} else {
		prefix = equalBranchEntries(baseImage, targetImage, 0, 0, 1, limit)
		suffix = equalBranchEntries(baseImage, targetImage, baseCount-1, targetCount-1, -1, limit-prefix)
	}
	return prefix, suffix
}

// TestUnchangedEntries_NeverExceedEqualEntries changes copies of random nodes with random edit steps.
// The unchanged entries that a node records must never exceed the common entries of its base image and its image, because a WAL entry patch skips them.
func TestUnchangedEntries_NeverExceedEqualEntries(t *testing.T) {
	skipped := 0
	for seed := range uint64(500) {
		random := rand.New(rand.NewPCG(seed, 9))
		count := 2 + random.IntN(14)
		var base *MutableNode
		leaf := random.IntN(2) == 0
		if leaf {
			base = NewLeafNode(7)
			for index := range count {
				base.insertEntry(index, NewEntry(0, fmt.Appendf(nil, "key-%03d", index*4), bytes.Repeat([]byte{byte(random.IntN(3))}, random.IntN(5))))
			}
		} else {
			base = &MutableNode{image: newBranchImage(5, 100)}
			for index := range count {
				base.appendChild(fmt.Appendf(nil, "key-%03d", index*4), page.ID(101+index))
			}
		}
		// A transaction copies a committed image, so the copy starts with all entries unchanged.
		node := ImageNode(base.Image()).Copy(make([]byte, 0, 4096), 4096)
		if head, tail := node.UnchangedEntries(); head != base.EntryCount() || tail != base.EntryCount() {
			t.Fatalf("seed %d: fixture has no unchanged entries", seed)
		}
		for step := range 1 + random.IntN(6) {
			if step == 2 && random.IntN(2) == 0 {
				// A later callback of a batch copies the node of an earlier callback.
				node = node.Copy(make([]byte, 0, 4096))
			}
			current := node.EntryCount()
			switch step := random.IntN(5); {
			case leaf && step == 0 && current > 1:
				node.DeleteLeafEntries(random.IntN(current), nil)
			case leaf && step == 1 && current > 0:
				node.setEntry(random.IntN(current), 0, bytes.Repeat([]byte{byte(random.IntN(3))}, random.IntN(5)))
			case leaf && step == 2:
				index := random.IntN(current + 1)
				node.insertEntry(index, NewEntry(0, fmt.Appendf(nil, "new-%03d", random.IntN(1000)), []byte("v")))
			case leaf && step == 3 && current > 2:
				node.truncate(current - 1)
			case leaf:
				node.appendEntries(base, 0, 1)
			case step == 0 && current > 1:
				node.deleteChild(random.IntN(current + 1))
			case step == 1 && current > 0:
				node.setSeparator(random.IntN(current), []byte("other"))
			case step == 2:
				node.SetChild(random.IntN(current+1), page.ID(500+random.IntN(10)))
			case step == 3:
				node.insertChild(1+random.IntN(current+1), []byte("inserted"), 600)
			default:
				node.truncate(current / 2)
			}
		}
		limit := min(base.EntryCount(), node.EntryCount())
		prefix := commonEntries(base, node, 0, 0, 1, limit)
		suffix := commonEntries(base, node, base.EntryCount()-1, node.EntryCount()-1, -1, limit)
		head, tail := node.UnchangedEntries()
		if min(head, limit) > prefix || min(tail, limit) > suffix {
			t.Fatalf("seed %d: unchanged %d, %d; common %d, %d", seed, head, tail, prefix, suffix)
		}
		skipped += min(head, limit) + min(tail, limit)
	}
	// The counts must also skip entries, or the test does not check the skip at all.
	if skipped == 0 {
		t.Fatal("no change kept an unchanged entry")
	}

}

// commonEntries counts the equal entries of base and node, at most limit, from entry first of base and entry other of node in direction step.
func commonEntries(base, node *MutableNode, first, other, step, limit int) int {
	if base.IsLeaf() {
		return equalLeafEntries(base.image, node.image, first, other, step, limit)
	}
	return equalBranchEntries(base.image, node.image, first, other, step, limit)
}

// TestChangedRanges_CoverEveryChangedByte changes copies of random leaves so that the size and the entry count stay, and checks that every changed byte is in a range of ChangedRanges.
func TestChangedRanges_CoverEveryChangedByte(t *testing.T) {
	narrowed := 0
	for seed := range uint64(500) {
		random := rand.New(rand.NewPCG(seed, 11))
		count := 2 + random.IntN(14)
		base := NewLeafNode(7)
		for index := range count {
			base.insertEntry(index, NewEntry(0, fmt.Appendf(nil, "key-%03d", index*4), bytes.Repeat([]byte{byte(random.IntN(3))}, 4)))
		}
		node := ImageNode(base.Image()).Copy(make([]byte, 0, 4096), 4096)
		if head, tail := node.UnchangedEntries(); head != count || tail != count {
			t.Fatalf("seed %d: fixture has no unchanged entries", seed)
		}
		for range 1 + random.IntN(4) {
			index := random.IntN(count)
			switch random.IntN(3) {
			case 0:
				node.setEntry(index, 0, bytes.Repeat([]byte{byte(random.IntN(4))}, len(node.EntryAt(index).value)))
				continue
			case 1:
				// Two replacements with other sizes keep the size when their changes cancel.
				other := (index + 1 + random.IntN(count-1)) % count
				if len(node.EntryAt(other).value) < 2 {
					continue
				}
				node.setEntry(index, 0, bytes.Repeat([]byte{7}, len(node.EntryAt(index).value)+2))
				node.setEntry(other, 0, bytes.Repeat([]byte{8}, len(node.EntryAt(other).value)-2))
				continue
			}
			// A delete and an insert of an entry with the same sizes keep the size and the count.
			key := slices.Clone(node.EntryAt(index).key)
			valueSize := len(node.EntryAt(index).value)
			key[len(key)-1]++
			node.DeleteLeafEntries(index, nil)
			if _, found, _ := node.findKeyIndex(key); found {
				key[len(key)-1]--
			}
			at, _, _ := node.findKeyIndex(key)
			node.insertEntry(at, NewEntry(0, key, bytes.Repeat([]byte("w"), valueSize)))
		}
		if node.ImageSize() != base.ImageSize() || node.EntryCount() != base.EntryCount() {
			t.Fatalf("seed %d: fixture changed the size or the count", seed)
		}
		head, tail := node.UnchangedEntries()
		narrowed += min(head, count) + min(tail, count)
		ranges, used := ChangedRanges(node.image, head, tail)
		for at := range node.image {
			if at >= nodeChecksumOffset && at < nodeChecksumOffset+uint32Size || base.image[at] == node.image[at] {
				continue
			}
			covered := false
			for _, span := range ranges[:used] {
				covered = covered || at >= span[0] && at < span[1]
			}
			if !covered {
				t.Fatalf("seed %d: changed byte %d is outside the ranges %v", seed, at, ranges[:used])
			}
		}
	}
	// The counts must narrow the ranges, or the test does not check the narrowing at all.
	if narrowed == 0 {
		t.Fatal("no change kept an unchanged entry")
	}
}

// TestSharedImageEdits_LeaveSourceUnchanged applies each edit step to a node that shares an image, and to a private copy of the same node.
// The shared image must stay unchanged, and both nodes must get the same image.
func TestSharedImageEdits_LeaveSourceUnchanged(t *testing.T) {
	leaf := NewLeafNode(7)
	for index := range 8 {
		leaf.insertEntry(index, NewEntry(0, fmt.Appendf(nil, "key-%03d", index*4), bytes.Repeat([]byte{byte(index)}, 1+index)))
	}
	branch := &MutableNode{image: newBranchImage(5, 100)}
	for index := range 8 {
		branch.appendChild(fmt.Appendf(nil, "key-%03d", index*4), page.ID(101+index))
	}
	steps := map[string]func(*MutableNode){
		"insert":              func(n *MutableNode) { n.insertEntry(3, NewEntry(0, []byte("key-009"), []byte("new"))) },
		"set":                 func(n *MutableNode) { n.setEntry(2, 0, []byte("longer value")) },
		"set same size":       func(n *MutableNode) { n.setEntry(2, 0, []byte("zzz")) },
		"delete":              func(n *MutableNode) { n.DeleteLeafEntries(4, nil) },
		"delete several":      func(n *MutableNode) { n.DeleteLeafEntries(1, []int{3, 6}) },
		"truncate":            func(n *MutableNode) { n.truncate(5) },
		"append":              func(n *MutableNode) { n.appendEntries(leaf, 7, 8) },
		"page ID":             func(n *MutableNode) { n.SetPageID(9) },
		"insert child":        func(n *MutableNode) { n.insertChild(3, []byte("key-009"), 500) },
		"delete child":        func(n *MutableNode) { n.deleteChild(4) },
		"set child":           func(n *MutableNode) { n.SetChild(2, 501) },
		"set separator":       func(n *MutableNode) { n.setSeparator(2, []byte("key-0099")) },
		"truncate branch":     func(n *MutableNode) { n.truncate(3) },
		"truncate to count":   func(n *MutableNode) { n.truncate(8) },
		"truncate all":        func(n *MutableNode) { n.truncate(0) },
		"truncate branch all": func(n *MutableNode) { n.truncate(0) },
		"append branch":       func(n *MutableNode) { n.appendEntries(branch, 6, 8) },
		"append child":        func(n *MutableNode) { n.appendChild([]byte("key-099"), 502) },
		"delete child zero":   func(n *MutableNode) { n.deleteChild(0) },
		"set child zero":      func(n *MutableNode) { n.SetChild(0, 503) },
	}
	for name, step := range steps {
		source := leaf
		if strings.Contains(name, "child") || strings.Contains(name, "separator") || strings.Contains(name, "branch") {
			source = branch
		}
		shared := bytes.Clone(source.image)
		before := bytes.Clone(shared)
		node := ShareImage(shared)
		private := source.Clone()
		step(node)
		step(private)
		if !bytes.Equal(shared, before) {
			t.Fatalf("%s: the edit changed the shared image", name)
		}
		if !bytes.Equal(node.image, private.image) || node.shared {
			t.Fatalf("%s: the shared node and the private node differ", name)
		}
		// A later change writes in place, so the node must not keep the shared storage.
		if len(node.image) > 0 && &node.image[:1][0] == &shared[:1][0] {
			t.Fatalf("%s: the node keeps the shared storage as its own image", name)
		}
	}
}

// TestMoveTo_CopiesFittingImagesAndSharesLargerOnes checks the three cases of MoveTo.
// An owned image that fits the buffer moves and comes back as old storage.
// A shared image that fits moves, and its source stays unchanged.
// An image that does not fit stays, and the node shares it.
func TestMoveTo_CopiesFittingImagesAndSharesLargerOnes(t *testing.T) {
	leaf := NewLeafNode(7)
	leaf.insertEntry(0, NewEntry(0, []byte("key"), []byte("value")))
	image := leaf.image
	if old := leaf.MoveTo(make([]byte, 0, 256)); &old[:1][0] != &image[:1][0] || leaf.shared || &leaf.image[:1][0] == &image[:1][0] {
		t.Fatal("an owned image that fits: MoveTo must copy it and return the old storage")
	}
	source := bytes.Clone(leaf.image)
	before := bytes.Clone(source)
	shared := ShareImage(source)
	if old := shared.MoveTo(make([]byte, 0, 256)); old != nil || shared.shared || !bytes.Equal(source, before) {
		t.Fatal("a shared image that fits: MoveTo must copy it, return nil, and keep the source")
	}
	large := leaf.image
	if old := leaf.MoveTo(make([]byte, 0, 8)); old != nil || !leaf.shared || &leaf.image[:1][0] != &large[:1][0] {
		t.Fatal("an image that does not fit: MoveTo must keep it, share it, and return nil")
	}
}

// TestFullPageImage_IsSharedNotCopied copies a leaf whose image fills one page exactly into a page buffer.
// The copy would have no free capacity, so the node shares the image, and its first change builds new storage once and keeps the source.
func TestFullPageImage_IsSharedNotCopied(t *testing.T) {
	const pageSize = 512
	leaf := NewLeafNode(7)
	for index := range 14 {
		// 14 entries of 16+3+16 bytes and the header of 22 bytes are 512 bytes.
		leaf.insertEntry(index, NewEntry(0, fmt.Appendf(nil, "k%02d", index), make([]byte, 16)))
	}
	if leaf.ImageSize() != pageSize {
		t.Fatalf("image size %d, want %d", leaf.ImageSize(), pageSize)
	}
	source := bytes.Clone(leaf.image)
	before := bytes.Clone(source)
	node := ImageNode(source).Copy(make([]byte, 0, pageSize), pageSize)
	if !node.shared {
		t.Fatal("a full page image was copied into a page buffer without free capacity")
	}
	node.setEntry(3, 0, bytes.Repeat([]byte("x"), 16))
	first := &node.image[0]
	node.setEntry(4, 0, bytes.Repeat([]byte("y"), 16))
	if !bytes.Equal(source, before) || node.shared || &node.image[0] != first {
		t.Fatal("the first change must build new storage once and keep the source")
	}
}

// TestReplacedPageBuffer_ReturnsOnlyFreeStorage checks each case of ReplacedPageBuffer.
// A node that owns a page buffer gives the buffer when the next node owns its image.
// The buffer stays when the next node shares an image, when the node itself shares its image, when its storage is not one page, and when both nodes are the same.
func TestReplacedPageBuffer_ReturnsOnlyFreeStorage(t *testing.T) {
	const pageSize = 512
	newLeaf := func(buffer []byte) *MutableNode {
		leaf := newLeafNodeIn(buffer, 7)
		leaf.insertEntry(0, NewEntry(0, []byte("key"), []byte("value")))
		return leaf
	}
	earlier := newLeaf(make([]byte, 0, pageSize))
	next := earlier.Copy(make([]byte, 0, pageSize))
	if buffer := earlier.ReplacedPageBuffer(next, pageSize); buffer == nil || &buffer[0] != &earlier.image[0] {
		t.Fatal("two nodes that own page buffers: the buffer of the earlier node must be free")
	}
	if earlier.ReplacedPageBuffer(earlier, pageSize) != nil {
		t.Fatal("the same node: the buffer must stay")
	}
	// A copy without a buffer shares the image of the earlier node.
	sharing := earlier.Copy(nil)
	if !sharing.shared || earlier.ReplacedPageBuffer(sharing, pageSize) != nil {
		t.Fatal("a next node that shares an image: the buffer must stay")
	}
	if ShareImage(bytes.Clone(earlier.image)).ReplacedPageBuffer(next, pageSize) != nil {
		t.Fatal("an earlier node that shares its image: no buffer is free")
	}
	if newLeaf(make([]byte, 0, 2*pageSize)).ReplacedPageBuffer(next, pageSize) != nil {
		t.Fatal("storage that is not one page: no buffer is free")
	}
}
