package wal

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/Issaminu/kvlite/internal/btree"
	"github.com/Issaminu/kvlite/internal/checksum"
	"github.com/Issaminu/kvlite/internal/page"
)

const fuzzPageSize = 4096

func fuzzLeafImage(tb testing.TB) []byte {
	tb.Helper()
	leaf := btree.NewLeafNode(7)
	for _, key := range []string{"a", "bb", "ccc"} {
		if err := leaf.InsertOrReplaceLeafEntry(btree.NewEntry(0, []byte(key), bytes.Repeat([]byte(key), 4))); err != nil {
			tb.Fatal(err)
		}
	}
	return copyImageForTest(leaf)
}

// FuzzDecodeWALRecord reads records from arbitrary bytes. A record that decodes must encode to the same bytes.
func FuzzDecodeWALRecord(f *testing.F) {
	const seed = 99
	for _, record := range []WALRecord{
		{Header: RecordHeader{Type: RecordTypeCommit, TxID: 1}},
		{Header: RecordHeader{Type: RecordTypeNode, PageID: 7, TxID: 1}, Payload: fuzzLeafImage(f)},
	} {
		data, err := EncodeWALRecord(&record, fuzzPageSize, seed)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(data, true)
	}
	f.Fuzz(func(t *testing.T, data []byte, fixChecksum bool) {
		// A correct checksum lets the changed header reach the checks after it.
		if fixChecksum && len(data) >= HeaderSize+ChecksumSize {
			end := len(data) - ChecksumSize
			binary.LittleEndian.PutUint32(data[end:], computeRecordChecksum(seed, data[:HeaderSize], data[HeaderSize:end]))
		}
		record, err := DecodeWALRecord(bytes.NewReader(data), fuzzPageSize, seed)
		if err != nil {
			return
		}
		encoded := AppendEncodedWALRecord(nil, record, seed)
		if !bytes.HasPrefix(data, encoded) {
			t.Fatalf("decoded record encodes to %x, read from %x", encoded, data)
		}
	})
}

// FuzzParseFileHeader reads WAL file headers from arbitrary bytes.
// It must accept a header only with the right marker and a supported version.
func FuzzParseFileHeader(f *testing.F) {
	header := encodeWALFileHeader(5)
	f.Add(header[:], true)
	header[6] = 1 // a newer minor version
	f.Add(header[:], true)
	header[4] = 2 // a newer major version
	f.Add(header[:], true)
	f.Fuzz(func(t *testing.T, data []byte, fixChecksum bool) {
		// A correct checksum lets the changed header reach the checks after it.
		if fixChecksum && len(data) >= walFileHeaderSize {
			binary.LittleEndian.PutUint32(data[16:20], checksum.Sum32(data[:16]))
		}
		salt, complete, err := parseFileHeader(data)
		if err != nil || !complete {
			return
		}
		if binary.LittleEndian.Uint32(data[0:4]) != walFileMagic || !page.SupportedVersion(binary.LittleEndian.Uint32(data[4:8])) {
			t.Fatalf("accepted header %x", data[:walFileHeaderSize])
		}
		if want := binary.LittleEndian.Uint64(data[8:16]); salt != want {
			t.Fatalf("salt: got %x, want %x", salt, want)
		}
	})
}

// FuzzApplyBytePatch applies arbitrary patches. A patch must keep the size of the base and must not change the base.
func FuzzApplyBytePatch(f *testing.F) {
	f.Add([]byte("0123456789"), []byte{2, 0, 0, 0, 1, 0, 0, 0, 'x'})
	f.Fuzz(func(t *testing.T, base, patch []byte) {
		before := bytes.Clone(base)
		target, err := ApplyBytePatch(base, patch, MaxNodeImageSize)
		if !bytes.Equal(base, before) {
			t.Fatal("the patch changed its base")
		}
		if err == nil && len(target) != len(base) {
			t.Fatalf("target has %d bytes, base has %d", len(target), len(base))
		}
	})
}

// FuzzApplyEntryPatch applies arbitrary patches to a checked node image. The result must be a valid image, or an error.
func FuzzApplyEntryPatch(f *testing.F) {
	leaf := fuzzLeafImage(f)
	branch := copyImageForTest(btree.NewRootNode(9, 7, 8, []byte("m")))
	patch := appendEntryPatchDelete(appendEntryPatchSet(nil, 0, []byte("b"), []byte("value")), []byte("bb"))
	f.Add(leaf, patch)
	f.Add(branch, appendEntryPatchSet(nil, 0, []byte("p"), page.EncodeID(12)))
	f.Fuzz(func(t *testing.T, image, patch []byte) {
		if len(image) < btree.NodeHeaderSize {
			return
		}
		id := btree.ShareImage(image).PageID()
		if _, err := ValidateNodeImage(image, id, fuzzPageSize); err != nil {
			return
		}
		before := bytes.Clone(image)
		changed, err := ApplyEntryPatch(image, patch)
		if !bytes.Equal(image, before) {
			t.Fatal("the patch changed its base")
		}
		if err != nil {
			return
		}
		if _, err := ValidateNodeImage(changed, id, fuzzPageSize); err != nil {
			t.Fatalf("the patch made an invalid image: %v", err)
		}
	})
}
