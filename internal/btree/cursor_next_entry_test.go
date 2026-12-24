package btree

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"
)

// TestCursor_NextEntryMatchesNext checks that NextEntry returns the same entries as Next and Entry, also across leaf boundaries and at the end of the tree.
func TestCursor_NextEntryMatchesNext(t *testing.T) {
	tree, root := newCursorTestTree(t, 100)
	if root.IsLeaf() {
		t.Fatal("the test tree has only one leaf")
	}
	stepped, fused := tree.Cursor(root), tree.Cursor(root)
	if flags, key, value, err := fused.NextEntry(); flags != 0 || key != nil || value != nil || err != nil {
		t.Fatalf("NextEntry without a position: %d %q %q %v", flags, key, value, err)
	}
	if found, err := stepped.Seek([]byte("key-003")); !found || err != nil {
		t.Fatalf("seek: %t %v", found, err)
	}
	if found, err := fused.Seek([]byte("key-003")); !found || err != nil {
		t.Fatalf("seek: %t %v", found, err)
	}
	for count := 4; ; count++ {
		found, err := stepped.Next()
		if err != nil {
			t.Fatal(err)
		}
		wantFlags, wantKey, wantValue := stepped.Entry()
		flags, key, value, err := fused.NextEntry()
		if err != nil {
			t.Fatal(err)
		}
		if flags != wantFlags || !bytes.Equal(key, wantKey) || !bytes.Equal(value, wantValue) || (key == nil) != !found {
			t.Fatalf("NextEntry: got %d %q %q, want %d %q %q", flags, key, value, wantFlags, wantKey, wantValue)
		}
		// Entry must return the entry that NextEntry returned.
		if entryFlags, entryKey, entryValue := fused.Entry(); entryFlags != flags || !bytes.Equal(entryKey, key) || !bytes.Equal(entryValue, value) {
			t.Fatalf("Entry after NextEntry: got %d %q %q, want %d %q %q", entryFlags, entryKey, entryValue, flags, key, value)
		}
		if !found {
			if count != 100 {
				t.Fatalf("the cursor read %d entries, want 100", count)
			}
			break
		}
	}
	if _, key, _, err := fused.NextEntry(); key != nil || err != nil {
		t.Fatalf("NextEntry after the end: %q %v", key, err)
	}
}

// TestCursor_NextEntryRejectsInvalidEntries checks that a forward step makes the same entry checks as Next.
func TestCursor_NextEntryRejectsInvalidEntries(t *testing.T) {
	const pageSize = 256
	descriptorAt := func(index int) int {
		return NodeHeaderSize + index*leafEntryDescriptorSize
	}
	damage := map[string]func(data []byte){
		"key order": func(data []byte) {
			_, start, _, _ := leafSpan(data, 2)
			data[start] = 'a'
		},
		"entry start": func(data []byte) {
			at := descriptorAt(2) + 4
			binary.LittleEndian.PutUint32(data[at:], binary.LittleEndian.Uint32(data[at:])+1)
		},
		"empty key": func(data []byte) {
			binary.LittleEndian.PutUint32(data[descriptorAt(2)+8:], 0)
		},
		"flags": func(data []byte) {
			binary.LittleEndian.PutUint32(data[descriptorAt(2):], 2)
		},
		"last entry end": func(data []byte) {
			at := descriptorAt(2) + 12
			binary.LittleEndian.PutUint32(data[at:], binary.LittleEndian.Uint32(data[at:])-1)
		},
	}
	for name, change := range damage {
		t.Run(name, func(t *testing.T) {
			original := NewLeafNode(20)
			for _, key := range []string{"a", "b", "c"} {
				if err := original.InsertEntry(NewEntry(0, []byte(key), []byte("value-"+key))); err != nil {
					t.Fatal(err)
				}
			}
			data := make([]byte, pageSize)
			if err := EncodeNodeInto(data, original, pageSize, false); err != nil {
				t.Fatal(err)
			}
			change(data)
			view, err := ReadNodeImage(data, 20, pageSize, false, false)
			if err != nil {
				t.Fatal(err)
			}
			for _, fused := range []bool{false, true} {
				cursor := Cursor{leaf: view, leafCount: view.EntryCount()}
				if found, err := cursor.position(0); !found || err != nil {
					t.Fatalf("first entry: %t %v", found, err)
				}
				step := func() ([]byte, error) {
					if fused {
						_, key, _, err := cursor.NextEntry()
						return key, err
					}
					found, err := cursor.Next()
					_, key, _ := cursor.Entry()
					if found != (key != nil) {
						t.Fatalf("Next found=%t with key %q", found, key)
					}
					return key, err
				}
				if key, err := step(); string(key) != "b" || err != nil {
					t.Fatalf("fused=%t second entry: %q %v", fused, key, err)
				}
				if key, err := step(); key != nil || !errors.Is(err, ErrInvalid) {
					t.Fatalf("fused=%t damaged entry: got %q %v, want %v", fused, key, err, ErrInvalid)
				}
				if _, key, _ := cursor.Entry(); key != nil {
					t.Fatalf("fused=%t failed step kept entry %q", fused, key)
				}
				if key, err := step(); key != nil || err != nil {
					t.Fatalf("fused=%t step after failure: %q %v", fused, key, err)
				}
			}
		})
	}
}
