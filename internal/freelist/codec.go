package freelist

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"

	"github.com/Issaminu/kvlite/internal/checksum"
	"github.com/Issaminu/kvlite/internal/page"
	"github.com/Issaminu/kvlite/internal/wal"
)

// PageRecords returns one full image per changed allocation segment after finalization.
// Each payload aliases a private segment. The caller must not change it after commit.
func (changes *Changes) PageRecords() []wal.AllocationRecord {
	indexes := make([]int, 0, len(changes.dirtySegments))
	for index := range changes.dirtySegments {
		if index < changes.segmentCount {
			indexes = append(indexes, index)
		}
	}
	slices.Sort(indexes)

	records := make([]wal.AllocationRecord, 0, len(indexes))
	for _, index := range indexes {
		final := allocationSegmentImage(changes.segment(index))
		// The committed page can have an old checksum in memory. Compare its bits
		// without changing the committed page or treating a checksum update as a change.
		if index < len(changes.base.segments) && bytes.Equal(final[HeaderSize:], changes.base.segments[index].bitmapBits()) {
			continue
		}
		records = append(records, wal.AllocationRecord{PageID: changes.base.SegmentPageID(index), Payload: final})
	}
	return records
}

// EncodeSegment refreshes the checksum and returns one owned bitmap page.
// The returned slice aliases the bitmap and must not be changed by the caller.
func (bitmap *Bitmap) EncodeSegment(index int) []byte {
	return allocationSegmentImage(&bitmap.segments[index])
}

// newAllocationSegment creates one zeroed bitmap page and its free-bit cursor.
func newAllocationSegment(pageSize int64, pageID page.ID, firstFreeBit page.ID) *Segment {
	data := encodeAllocationSegment(pageSize, pageID, nil)
	return &Segment{
		data:         data,
		firstFreeBit: firstFreeBit,
	}
}

// allocationSegmentImage refreshes the checksum and returns one owned bitmap page.
// The returned slice aliases the segment and must not be changed by the caller.
func allocationSegmentImage(segment *Segment) []byte {
	SealPage(segment.data)
	return segment.data
}

// encodeAllocationSegment returns one complete bitmap page for pageID.
// Extra bitmap bytes are discarded when bits exceeds the page payload.
func encodeAllocationSegment(pageSize int64, pageID page.ID, bits []byte) []byte {
	data := make([]byte, pageSize)
	binary.LittleEndian.PutUint32(data[allocationMagicOffset:allocationMagicOffset+allocationMagicSize], allocationSegmentMagic)
	binary.LittleEndian.PutUint64(data[allocationPageIDOffset:allocationPageIDOffset+allocationPageIDSize], uint64(pageID))
	copy(data[HeaderSize:], bits)
	SealPage(data)
	return data
}

// DecodeSegment validates data and transfers ownership of it to the returned segment.
// The caller must not change or reuse data after a successful call.
func DecodeSegment(data []byte, pageSize int64, pageID page.ID) (Segment, error) {
	if err := VerifyPage(data, pageSize, pageID); err != nil {
		return Segment{}, err
	}
	return Segment{
		data: data,
	}, nil
}

// SealPage stores a CRC32C checksum over the header fields and bitmap.
// The checksum bytes are excluded from the checksum input.
func SealPage(data []byte) {
	sum := checksum.Sum32(data[:allocationChecksumOffset], data[allocationPageIDOffset:])
	binary.LittleEndian.PutUint32(data[allocationChecksumOffset:allocationChecksumOffset+allocationChecksumSize], sum)
}

// VerifyPage checks one page's exact size, checksum, magic, and physical ID.
func VerifyPage(data []byte, pageSize int64, pageID page.ID) error {
	if int64(len(data)) != pageSize || len(data) < HeaderSize {
		return fmt.Errorf("decode allocation page size: %w", page.ErrInvalid)
	}
	storedChecksum := binary.LittleEndian.Uint32(data[allocationChecksumOffset : allocationChecksumOffset+allocationChecksumSize])
	if storedChecksum != checksum.Sum32(data[:allocationChecksumOffset], data[allocationPageIDOffset:]) {
		return fmt.Errorf("verify allocation page: %w", page.ErrChecksum)
	}
	magic := binary.LittleEndian.Uint32(data[allocationMagicOffset : allocationMagicOffset+allocationMagicSize])
	if magic != allocationSegmentMagic {
		return fmt.Errorf("decode allocation page magic: %w", page.ErrInvalid)
	}
	storedPageID := page.ID(binary.LittleEndian.Uint64(data[allocationPageIDOffset : allocationPageIDOffset+allocationPageIDSize]))
	if storedPageID != pageID {
		return fmt.Errorf("allocation page stores page %d, want %d: %w", storedPageID, pageID, page.ErrInvalid)
	}
	return nil
}
