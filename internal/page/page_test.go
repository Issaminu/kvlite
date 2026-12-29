package page

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"testing"
)

func TestIDCodec_UsesExactlyEightLittleEndianBytes(t *testing.T) {
	// The byte pattern makes the uint64 byte order visible in the assertion.
	const id ID = 0x0102030405060708
	want := []byte{0x08, 0x07, 0x06, 0x05, 0x04, 0x03, 0x02, 0x01}

	encoded := EncodeID(id)
	if !bytes.Equal(encoded, want) {
		t.Fatalf("encode page ID: got %x, want %x", encoded, want)
	}

	decoded, err := DecodeID(encoded)
	if err != nil {
		t.Fatalf("decode page ID: %v", err)
	}
	if decoded != id {
		t.Fatalf("decode page ID: got %x, want %x", decoded, id)
	}

	// A page ID is a uint64, so its encoding must contain exactly eight bytes.
	for _, size := range []int{7, 9} {
		if _, err := DecodeID(make([]byte, size)); !errors.Is(err, ErrInvalid) {
			t.Errorf("decode %d bytes: got %v, want ErrInvalid", size, err)
		}
	}
}

func TestMetaCodec_UsesFixedLittleEndianLayout(t *testing.T) {
	// Distinct field values make the order and width of every field visible.
	meta := &Meta{magic: 1, version: 2, pageSize: 3, pgid: 4, root: 5, generation: 6, flags: 7, checksum: 8}
	want := []byte{
		1, 0, 0, 0,
		2, 0, 0, 0,
		3, 0, 0, 0, 0, 0, 0, 0,
		4, 0, 0, 0, 0, 0, 0, 0,
		5, 0, 0, 0, 0, 0, 0, 0,
		6, 0, 0, 0, 0, 0, 0, 0,
		7, 0, 0, 0,
		8, 0, 0, 0,
	}

	encoded := EncodeMeta(meta)
	if !bytes.Equal(encoded, want) {
		t.Fatalf("encode meta: got %x, want %x", encoded, want)
	}

	decoded, err := DecodeMeta(encoded)
	if err != nil {
		t.Fatalf("decode meta: %v", err)
	}
	if *decoded != *meta {
		t.Fatalf("decode meta: got %+v, want %+v", decoded, meta)
	}

	// The eight metadata fields occupy exactly 48 bytes.
	for _, size := range []int{47, 49} {
		if _, err := DecodeMeta(make([]byte, size)); !errors.Is(err, ErrInvalid) {
			t.Errorf("decode %d bytes: got %v, want ErrInvalid", size, err)
		}
	}
}

func TestMetaChecksum_UsesCRC32C(t *testing.T) {
	meta := NewMeta(4096)
	encoded := EncodeMeta(meta)

	want := crc32.Checksum(encoded[:MetaSize-metaChecksumSize], crc32.MakeTable(crc32.Castagnoli))
	if got := binary.LittleEndian.Uint32(encoded[MetaSize-metaChecksumSize:]); got != want {
		t.Fatalf("metadata checksum: got %x, want CRC32C %x", got, want)
	}
}

func TestMetaChecksum_ProtectsDataPageMode(t *testing.T) {
	meta := NewMeta(4096)
	meta.SetDataPageChecksums(true)
	meta.RefreshChecksum()
	encoded := EncodeMeta(meta)
	decoded, err := DecodeMeta(encoded)
	if err != nil || !decoded.DataPageChecksums() || decoded.Validate() != nil {
		t.Fatalf("stored checksum mode: %v", err)
	}
	encoded[40] = 0
	decoded, err = DecodeMeta(encoded)
	if err != nil || !errors.Is(decoded.Validate(), ErrChecksum) {
		t.Fatalf("changed checksum mode: %v", err)
	}
}

func TestMetaFlags_DataPageChecksumsPreservesOtherBits(t *testing.T) {
	const otherFlag metaFlags = 1 << 31
	meta := NewMeta(4096)
	meta.flags = otherFlag
	meta.SetDataPageChecksums(true)
	if !meta.DataPageChecksums() || meta.flags != otherFlag|metaFlagDataPageChecksums {
		t.Fatalf("enable checksum bit: got flags %x", meta.flags)
	}
	meta.RefreshChecksum()
	decoded, err := DecodeMeta(EncodeMeta(meta))
	if err != nil || decoded.flags != meta.flags {
		t.Fatalf("stored flags: %v", err)
	}
	decoded.SetDataPageChecksums(false)
	if decoded.DataPageChecksums() || decoded.flags != otherFlag {
		t.Fatalf("disable checksum bit: got flags %x", decoded.flags)
	}
}

func TestMeta_TracksRootAndAllocatedPages(t *testing.T) {
	const pageSize int64 = 4096
	initialRoot := ID(2) + AllocationSegmentPages(pageSize)
	nextPage := initialRoot + 1

	meta := NewMeta(pageSize)
	if got := meta.PageSize(); got != pageSize {
		t.Fatalf("page size: got %d, want %d", got, pageSize)
	}
	if got := meta.Root(); got != initialRoot {
		t.Fatalf("initial root: got %d, want %d", got, initialRoot)
	}
	if got := meta.Generation(); got != 0 {
		t.Fatalf("initial generation: got %d, want 0", got)
	}
	if got := meta.LastPage(); got != initialRoot {
		t.Fatalf("initial last page: got %d, want %d", got, initialRoot)
	}
	meta.SetLastPage(nextPage)
	meta.SetRoot(nextPage)
	meta.AdvanceGeneration()
	meta.RefreshChecksum()
	if got := meta.Root(); got != nextPage {
		t.Fatalf("replacement root: got %d, want %d", got, nextPage)
	}
	if got := meta.Generation(); got != 1 {
		t.Fatalf("advanced generation: got %d, want 1", got)
	}
	if got := meta.LastPage(); got != nextPage {
		t.Fatalf("last page: got %d, want %d", got, nextPage)
	}
	if err := meta.Validate(); err != nil {
		t.Fatalf("validate advanced metadata: %v", err)
	}
}

func TestSupportedVersion(t *testing.T) {
	version := func(major, minor uint32) uint32 { return major | minor<<16 }
	current := majorVersion(FormatVersion)
	for major := uint32(1); major <= current; major++ {
		for _, minor := range []uint32{0, 1, 0xffff} {
			if !SupportedVersion(version(major, minor)) {
				t.Errorf("version %d.%d is not supported", major, minor)
			}
		}
	}
	if SupportedVersion(version(current+1, 0)) {
		t.Errorf("major version %d is supported", current+1)
	}
}
