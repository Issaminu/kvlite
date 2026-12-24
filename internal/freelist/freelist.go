package freelist

import (
	"encoding/binary"
	"fmt"
	"maps"
	"math/bits"
	"slices"

	"github.com/Issaminu/kvlite/internal/page"
)

const (
	// The two metadata pages are followed by the first group of bitmap frames.
	FirstSegmentID page.ID = page.Meta1ID + 1
	// FirstTreePageID is a lower bound. The first root follows the complete bitmap group.
	FirstTreePageID page.ID = FirstSegmentID + 1

	allocationSegmentMagic uint32 = 0x5246564B // The little-endian bytes spell "KVFR".
)

// Each allocation segment uses one page with its own header and checksum:
//
//	[0:4]  magic number
//	[4:8]  CRC32C checksum
//	[8:16] segment page ID
//
// The bitmap follows the header. A set bit marks one used database page.
const (
	allocationMagicSize    = 4
	allocationChecksumSize = 4
	allocationPageIDSize   = page.IDSize

	allocationMagicOffset    = 0
	allocationChecksumOffset = allocationMagicOffset + allocationMagicSize
	allocationPageIDOffset   = allocationChecksumOffset + allocationChecksumSize
	HeaderSize               = allocationPageIDOffset + allocationPageIDSize
)

// Segment is one encoded bitmap page and its memory-only free-page cursor.
// data contains the header and bitmap. firstFreeBit is an offset in this segment, not a database page ID.
type Segment struct {
	data         []byte
	firstFreeBit page.ID
}

// bitmapBits returns a mutable view of the bitmap bytes in data.
// The returned slice aliases data and remains valid for the lifetime of the segment.
func (segment *Segment) bitmapBits() []byte {
	return segment.data[HeaderSize:]
}

// Bitmap is the committed allocation view for one open database.
// segments contain the persistent bits. firstFreeSegment is a memory-only search cursor.
type Bitmap struct {
	pageSize         int64
	groupSegments    int // independent bitmap frames reserved together in each physical group
	segments         []Segment
	firstFreeSegment int
	spanCount        int     // request size last searched; equal or larger requests can reuse spanCursor
	spanCursor       page.ID // earlier reusable pages have no fitting run; zero restarts the search
}

// NewBitmapFromSegments creates a committed bitmap from decoded segments.
func NewBitmapFromSegments(pageSize int64, segments []Segment) *Bitmap {
	return &Bitmap{
		pageSize:      pageSize,
		groupSegments: int(page.AllocationSegmentPages(pageSize)),
		segments:      segments,
	}
}

// PageSize returns the database page size of this bitmap.
func (bitmap *Bitmap) PageSize() int64 { return bitmap.pageSize }

// SegmentCount returns the number of bitmap segments.
func (bitmap *Bitmap) SegmentCount() int { return len(bitmap.segments) }

// BitIsSet reports whether bit is marked allocated in segment.
func (segment *Segment) BitIsSet(bit page.ID) bool {
	return allocationBitIsSet(segment.bitmapBits(), bit)
}

// SegmentData returns the raw encoded bytes of segment index.
func (bitmap *Bitmap) SegmentData(index int) []byte { return bitmap.segments[index].data }

// FirstFreeBit returns the cached first-free-bit offset of segment index.
func (bitmap *Bitmap) FirstFreeBit(index int) page.ID { return bitmap.segments[index].firstFreeBit }

// Changes overlays one committed bitmap with uncommitted allocation work.
// A missing dirty segment is read from base. A dirty segment is one private bitmap page.
// Retired pages remain allocated until Finalize prepares the commit.
type Changes struct {
	base             *Bitmap          // committed read-only segments
	dirtySegments    map[int]*Segment // private segments, keyed by segment index
	segmentCount     int              // private count after segment additions or removals
	firstFreeSegment int              // private search cursor
	spanCount        int              // private span search length
	spanCursor       page.ID          // private span search cursor
	retired          map[page.ID]uint64
	obsoleteWALPages map[page.ID]struct{} // allocation pages removed from the file tail
	pagesReused      uint64
	pagesRetired     uint64
	tailPagesRemoved uint64
}

// HasRetired reports whether any tree page has been retired in this transaction.
func (changes *Changes) HasRetired() bool { return len(changes.retired) != 0 }

// DirtySegmentData returns the private raw bytes of dirty segment index, or nil if clean.
func (changes *Changes) DirtySegmentData(index int) []byte {
	if segment := changes.dirtySegments[index]; segment != nil {
		return segment.data
	}
	return nil
}

// PagesReused returns the count of pages allocated from free pages in this transaction.
func (changes *Changes) PagesReused() uint64 { return changes.pagesReused }

// PagesRetired returns the count of tree pages retired in this transaction.
func (changes *Changes) PagesRetired() uint64 { return changes.pagesRetired }

// TailPagesRemoved returns the count of pages reclaimed from the logical file tail in this transaction.
func (changes *Changes) TailPagesRemoved() uint64 { return changes.tailPagesRemoved }

// NewChanges starts an empty transaction overlay on bitmap.
// It copies only the bitmap pages that the transaction changes.
func NewChanges(bitmap *Bitmap) *Changes {
	return &Changes{
		base:             bitmap,
		segmentCount:     len(bitmap.segments),
		firstFreeSegment: bitmap.firstFreeSegment,
		spanCount:        bitmap.spanCount,
		spanCursor:       bitmap.spanCursor,
	}
}

// Clone creates an independent view for the next callback in a write batch.
// The callback can fail without changing allocation work from earlier callbacks.
func (changes *Changes) Clone() *Changes {
	dirtySegments := make(map[int]*Segment, len(changes.dirtySegments))
	for index, segment := range changes.dirtySegments {
		dirtySegments[index] = cloneAllocationSegment(segment)
	}
	return &Changes{
		base:             changes.base,
		dirtySegments:    dirtySegments,
		segmentCount:     changes.segmentCount,
		firstFreeSegment: changes.firstFreeSegment,
		spanCount:        changes.spanCount,
		spanCursor:       changes.spanCursor,
		retired:          maps.Clone(changes.retired),
		obsoleteWALPages: maps.Clone(changes.obsoleteWALPages),
		pagesReused:      changes.pagesReused,
		pagesRetired:     changes.pagesRetired,
		tailPagesRemoved: changes.tailPagesRemoved,
	}
}

func cloneAllocationSegment(segment *Segment) *Segment {
	return &Segment{
		data:         slices.Clone(segment.data),
		firstFreeBit: segment.firstFreeBit,
	}
}

// allocate returns the lowest reusable tree page at or below lastPage.
// It extends the logical file when no reusable page exists. A new segment reserves its complete storage span before the returned tree page.
func (changes *Changes) Allocate(lastPage page.ID) (page.ID, error) {
	return changes.AllocateSpan(lastPage, 1)
}

// AllocateSpan reserves consecutive pages without using any allocation storage page.
// Retired pages remain allocated until every new span has been assigned.
func (changes *Changes) AllocateSpan(lastPage page.ID, count int) (page.ID, error) {
	pagesPerGroup := changes.base.PagesPerGroup()
	reserved := page.ID(changes.base.SegmentsPerGroup())
	if count <= 0 || page.ID(count) > pagesPerGroup-reserved-2 {
		return 0, fmt.Errorf("allocate node span of %d pages: %w", count, page.ErrInvalid)
	}
	start := page.ID(0)
	if count > 1 {
		// A smaller request can fit in an earlier gap that the previous search skipped.
		if count < changes.spanCount {
			changes.spanCursor = 0
		}
		changes.spanCount = count
		start = changes.spanCursor
	}
	for {
		candidate, found := changes.findFreePage(start, lastPage)
		if !found {
			break
		}
		groupStart := candidate / pagesPerGroup * pagesPerGroup
		if pagesPerGroup-1 > ^page.ID(0)-groupStart {
			return 0, page.ErrInvalid
		}
		limit := min(lastPage, groupStart+pagesPerGroup-1)
		if page.ID(count)-1 > limit-candidate {
			if groupStart+pagesPerGroup-1 == ^page.ID(0) {
				break
			}
			start = groupStart + pagesPerGroup
			continue
		}
		free := true
		for step := page.ID(0); step < page.ID(count); step++ {
			if changes.Allocated(candidate + step) {
				start = candidate + step + 1
				free = false
				break
			}
		}
		if !free {
			continue
		}
		changes.markSpan(candidate, count, lastPage)
		if count > 1 {
			changes.spanCursor = candidate + page.ID(count)
		}
		return candidate, nil
	}

	if lastPage == ^page.ID(0) {
		return 0, fmt.Errorf("allocate after page %d: %w", lastPage, page.ErrInvalid)
	}
	candidate := lastPage + 1
	for {
		group := candidate / pagesPerGroup
		groups := page.ID(changes.segmentCount / changes.base.SegmentsPerGroup())
		if group > groups {
			return 0, page.ErrInvalid
		}
		if group == groups {
			changes.addSegment()
		}
		head := group * pagesPerGroup
		if group == 0 {
			head = FirstSegmentID
		}
		if candidate < head+reserved {
			candidate = head + reserved
		}
		bit := candidate % pagesPerGroup
		if page.ID(count) <= pagesPerGroup-bit {
			if page.ID(count)-1 > ^page.ID(0)-candidate {
				return 0, page.ErrInvalid
			}
			changes.markSpan(candidate, count, lastPage)
			if count > 1 {
				changes.spanCursor = candidate + page.ID(count)
			}
			return candidate, nil
		}
		if pagesPerGroup-bit > ^page.ID(0)-candidate {
			return 0, page.ErrInvalid
		}
		candidate += pagesPerGroup - bit
	}
}

// findFreePage searches logical bitmap frames without treating their boundaries as data gaps.
func (changes *Changes) findFreePage(start, lastPage page.ID) (page.ID, bool) {
	pagesPerSegment := changes.base.PagesPerSegment()
	first := max(changes.firstFreeSegment, changes.base.segmentIndex(start))
	for index := first; index < changes.segmentCount; index++ {
		base := page.ID(index) * pagesPerSegment
		if base > lastPage {
			break
		}
		bit := changes.segment(index).firstFreeBit
		if start > base {
			bit = max(bit, start-base)
		}
		bit = changes.findFirstFreeBit(index, bit)
		if bit < pagesPerSegment && base+bit <= lastPage {
			return base + bit, true
		}
	}
	return 0, false
}

func (changes *Changes) markSpan(head page.ID, count int, lastPage page.ID) {
	for step := page.ID(0); step < page.ID(count); step++ {
		id := head + step
		changes.markAllocated(id)
		if id <= lastPage {
			changes.pagesReused++
		}
	}
}

// extendSpan keeps a node at its current head when the following pages are free.
func (changes *Changes) ExtendSpan(head page.ID, oldCount, count int, lastPage page.ID) bool {
	if count < oldCount || count <= 0 || page.ID(count)-1 > ^page.ID(0)-head {
		return false
	}
	end := head + page.ID(count) - 1
	if head/changes.base.PagesPerGroup() != end/changes.base.PagesPerGroup() {
		return false
	}
	for step := oldCount; step < count; step++ {
		id := head + page.ID(step)
		if changes.IsSegmentPage(id) || changes.Allocated(id) {
			return false
		}
	}
	changes.markSpan(head+page.ID(oldCount), count-oldCount, lastPage)
	return true
}

// retire delays reuse of an allocated tree page until finalize prepares the commit.
// It rejects reserved pages, free pages, allocation pages, and repeated retirement.
func (changes *Changes) Retire(pageID page.ID) error {
	return changes.RetireSpan(pageID, 1)
}

// retireSpan records consecutive pages without changing their allocation bits.
// Every page retains retire's ownership checks; word masks combine their membership.
func (changes *Changes) RetireSpan(head page.ID, count int) error {
	if count <= 0 || page.ID(count)-1 > ^page.ID(0)-head {
		return fmt.Errorf("retire invalid span %d/%d: %w", head, count, page.ErrInvalid)
	}
	for offset := range count {
		id := head + page.ID(offset)
		if id < FirstTreePageID || changes.IsSegmentPage(id) {
			return fmt.Errorf("retire reserved page %d: %w", id, page.ErrInvalid)
		}
		if !changes.Allocated(id) {
			return fmt.Errorf("retire free page %d: %w", id, page.ErrInvalid)
		}
	}
	if changes.retired == nil {
		changes.retired = make(map[page.ID]uint64)
	}
	for remaining := count; remaining > 0; {
		word, offset := head/64, head%64
		width := min(remaining, 64-int(offset))
		mask := (^uint64(0) >> (64 - width)) << offset
		if overlap := changes.retired[word] & mask; overlap != 0 {
			id := word*64 + page.ID(bits.TrailingZeros64(overlap))
			return fmt.Errorf("retire page %d twice: %w", id, page.ErrInvalid)
		}
		changes.retired[word] |= mask
		changes.pagesRetired += uint64(width)
		head += page.ID(width)
		remaining -= width
	}
	return nil
}

func (changes *Changes) IsRetired(id page.ID) bool {
	return changes.retired[id/64]&(uint64(1)<<(id%64)) != 0
}

// forEachRetired visits raw page IDs while keeping word masks private to allocation changes.
func (changes *Changes) ForEachRetired(visit func(page.ID)) {
	for word, mask := range changes.retired {
		for mask != 0 {
			visit(word*64 + page.ID(bits.TrailingZeros64(mask)))
			mask &= mask - 1
		}
	}
}

func (changes *Changes) Changed() bool {
	return len(changes.dirtySegments) != 0 || len(changes.retired) != 0
}

// finalize releases retired pages and lowers metadata when the allocated tail shrinks.
// It returns true when it changes metadata's last page ID.
func (changes *Changes) Finalize(meta *page.Meta) bool {
	for word, mask := range changes.retired {
		changes.releaseWord(word, mask)
	}
	// A live data page at the file end prevents tail reclamation.
	if changes.Allocated(meta.LastPage()) && !changes.IsSegmentPage(meta.LastPage()) {
		return false
	}
	segmentCount := changes.segmentCount
	changes.dropEmptyTailSegments()
	// A removed segment can still have an old page image in the index.
	// Record its page ID so the commit can remove that image.
	for index := changes.segmentCount; index < segmentCount; index++ {
		if changes.obsoleteWALPages == nil {
			changes.obsoleteWALPages = make(map[page.ID]struct{})
		}
		changes.obsoleteWALPages[changes.base.SegmentPageID(index)] = struct{}{}
	}

	highest := changes.highestAllocated()
	if highest >= meta.LastPage() {
		return false
	}
	changes.tailPagesRemoved += uint64(meta.LastPage() - highest)
	meta.SetLastPage(highest)
	return true
}

// walRetiredPages names tree and allocation pages that must leave the WAL view at commit.
// A removed tail segment can still have an older WAL image even though it is no longer in the bitmap.
func (changes *Changes) WALRetiredPages() map[page.ID]struct{} {
	if len(changes.retired) == 0 && len(changes.obsoleteWALPages) == 0 {
		return nil
	}
	retired := make(map[page.ID]struct{}, int(changes.pagesRetired)+len(changes.obsoleteWALPages))
	changes.ForEachRetired(func(id page.ID) { retired[id] = struct{}{} })
	for pageID := range changes.obsoleteWALPages {
		retired[pageID] = struct{}{}
	}
	return retired
}

// segment returns the transaction's private segment when one exists.
// Otherwise, it returns the read-only committed segment.
func (changes *Changes) segment(index int) *Segment {
	if segment, ok := changes.dirtySegments[index]; ok {
		return segment
	}
	return &changes.base.segments[index]
}

// writableSegment returns a private mutable segment for this transaction.
// The first write copies the one bitmap page visible through segment.
func (changes *Changes) writableSegment(index int) *Segment {
	if segment, ok := changes.dirtySegments[index]; ok {
		return segment
	}
	private := cloneAllocationSegment(changes.segment(index))
	if changes.dirtySegments == nil {
		changes.dirtySegments = make(map[int]*Segment)
	}
	changes.dirtySegments[index] = private
	return private
}

func (changes *Changes) Allocated(pageID page.ID) bool {
	index := changes.base.segmentIndex(pageID)
	if index >= changes.segmentCount {
		return false
	}
	bit := pageID % changes.base.PagesPerSegment()
	return allocationBitIsSet(changes.segment(index).bitmapBits(), bit)
}

func (changes *Changes) IsSegmentPage(pageID page.ID) bool {
	return isAllocationSegmentPage(pageID, changes.base.PagesPerSegment(), page.ID(changes.segmentCount-1), page.ID(changes.base.SegmentsPerGroup()))
}

// markAllocated sets one private allocation bit and advances both free-page cursors when needed.
func (changes *Changes) markAllocated(pageID page.ID) {
	index := changes.base.segmentIndex(pageID)
	if index >= changes.segmentCount || changes.Allocated(pageID) {
		return
	}
	segment := changes.writableSegment(index)
	bit := pageID % changes.base.PagesPerSegment()
	setAllocationBit(segment.bitmapBits(), bit)
	if bit == segment.firstFreeBit {
		segment.firstFreeBit = changes.findFirstFreeBit(index, bit+1)
	}
	if index == changes.firstFreeSegment && changes.segmentFull(index) {
		changes.advanceFirstFree()
	}
}

// release clears one private allocation bit and moves both free-page cursors back when needed.
// It ignores reserved, absent, free, and allocation-segment pages.
func (changes *Changes) release(pageID page.ID) {
	index := changes.base.segmentIndex(pageID)
	if pageID < FirstTreePageID || index >= changes.segmentCount || !changes.Allocated(pageID) || changes.IsSegmentPage(pageID) {
		return
	}
	segment := changes.writableSegment(index)
	bit := pageID % changes.base.PagesPerSegment()
	ClearBit(segment.bitmapBits(), bit)
	changes.rewindFreeCursors(segment, index, pageID)
}

// releaseWord combines ordinary retired pages while retaining release's boundary guards.
func (changes *Changes) releaseWord(word page.ID, mask uint64) {
	head := word * 64
	pagesPerSegment := changes.base.PagesPerSegment()
	index := changes.base.segmentIndex(head)
	if pagesPerSegment%64 != 0 || head < FirstTreePageID || index >= changes.segmentCount || changes.IsSegmentPage(head) || changes.IsSegmentPage(head+63) {
		for mask != 0 {
			changes.release(head + page.ID(bits.TrailingZeros64(mask)))
			mask &= mask - 1
		}
		return
	}
	at := int((head % pagesPerSegment) / 8)
	current := binary.LittleEndian.Uint64(changes.segment(index).bitmapBits()[at : at+8])
	mask &= current
	if mask == 0 {
		return
	}
	segment := changes.writableSegment(index)
	binary.LittleEndian.PutUint64(segment.bitmapBits()[at:at+8], current&^mask)
	changes.rewindFreeCursors(segment, index, head+page.ID(bits.TrailingZeros64(mask)))
}

func (changes *Changes) rewindFreeCursors(segment *Segment, index int, pageID page.ID) {
	bit := pageID % changes.base.PagesPerSegment()
	if bit < segment.firstFreeBit {
		segment.firstFreeBit = bit
	}
	if index < changes.firstFreeSegment {
		changes.firstFreeSegment = index
	}
	if changes.spanCount > 1 {
		// Freeing this page can complete a span that starts up to spanCount-1 pages earlier.
		// Move the search back without checking neighbors; allocateSpan checks the bits.
		// Keep an earlier saved cursor, and clamp page IDs at zero.
		earliestStart := page.ID(0)
		if pageID >= page.ID(changes.spanCount-1) {
			earliestStart = pageID - page.ID(changes.spanCount-1)
		}
		changes.spanCursor = min(changes.spanCursor, earliestStart)
	}
}

func (changes *Changes) segmentFull(index int) bool {
	return changes.segment(index).firstFreeBit >= changes.base.PagesPerSegment()
}

func (changes *Changes) findFirstFreeBit(index int, start page.ID) page.ID {
	// Segment zero also describes metadata and its allocation span. Their bits stay set.
	if index == 0 && start < FirstTreePageID {
		start = FirstTreePageID
	}
	pagesPerSegment := changes.base.PagesPerSegment()
	if start >= pagesPerSegment {
		return pagesPerSegment
	}

	data := changes.segment(index).bitmapBits()
	byteIndex := int(start / 8)
	bitOffset := uint(start % 8)
	if bit, found := firstClearBit(data[byteIndex], bitOffset); found {
		return min(page.ID(byteIndex*8)+bit, pagesPerSegment)
	}
	for byteIndex++; byteIndex < len(data); byteIndex++ {
		if bit, found := firstClearBit(data[byteIndex], 0); found {
			return min(page.ID(byteIndex*8)+bit, pagesPerSegment)
		}
	}
	return pagesPerSegment
}

func (changes *Changes) advanceFirstFree() {
	for changes.firstFreeSegment < changes.segmentCount && changes.segmentFull(changes.firstFreeSegment) {
		changes.firstFreeSegment++
	}
}

// addSegment creates a full group of private bitmap frames and reserves their pages.
func (changes *Changes) addSegment() {
	first := changes.segmentCount
	count := changes.base.SegmentsPerGroup()
	if changes.dirtySegments == nil {
		changes.dirtySegments = make(map[int]*Segment)
	}
	for index := first; index < first+count; index++ {
		start := page.ID(0)
		if index == 0 {
			start = FirstTreePageID
		}
		changes.dirtySegments[index] = newAllocationSegment(changes.base.pageSize, changes.base.SegmentPageID(index), start)
	}
	changes.segmentCount += count
	for index := first; index < first+count; index++ {
		changes.markAllocated(changes.base.SegmentPageID(index))
	}
}

// highestAllocated returns the highest page ID whose allocation bit is set.
// It searches backward because tail reclamation needs only the final allocated page.
func (changes *Changes) highestAllocated() page.ID {
	pagesPerSegment := changes.base.PagesPerSegment()
	for index := changes.segmentCount - 1; index >= 0; index-- {
		firstPage := page.ID(index) * pagesPerSegment
		if bit, found := highestSetBit(changes.segment(index).bitmapBits()); found {
			return firstPage + page.ID(bit)
		}
	}
	return page.Meta1ID
}

// dropEmptyTailSegments removes complete tail groups that own only their bitmap frames.
// The first group always remains.
func (changes *Changes) dropEmptyTailSegments() {
	count := changes.base.SegmentsPerGroup()
	for changes.segmentCount > count {
		first := changes.segmentCount - count
		if changes.highestAllocated() != changes.base.SegmentPageID(first)+page.ID(count)-1 {
			return
		}
		changes.segmentCount -= count
		for index := first; index < first+count; index++ {
			delete(changes.dirtySegments, index)
		}
		if changes.firstFreeSegment > first {
			changes.firstFreeSegment = first
		}
	}
}

// publish returns the committed bitmap that these changes make.
// It does not change the base bitmap, because snapshots can still read it.
// Unchanged segments share their bytes with the base bitmap. A changed segment is a private copy.
// A file database must first complete its WAL commit. The caller must hold the exclusive database operation lock.
func (changes *Changes) Publish() *Bitmap {
	base := changes.base
	bitmap := &Bitmap{
		pageSize:         base.pageSize,
		groupSegments:    base.groupSegments,
		segments:         make([]Segment, changes.segmentCount),
		firstFreeSegment: changes.firstFreeSegment,
		spanCount:        changes.spanCount,
		spanCursor:       changes.spanCursor,
	}
	copy(bitmap.segments, base.segments[:min(len(base.segments), changes.segmentCount)])
	for index, segment := range changes.dirtySegments {
		if index < changes.segmentCount {
			bitmap.segments[index] = *segment
		}
	}
	return bitmap
}

// newAllocationBitmap reserves metadata, the first bitmap group, and the initial tree root.
func NewBitmap(pageSize int64) *Bitmap {
	bitmap := &Bitmap{pageSize: pageSize, groupSegments: int(page.AllocationSegmentPages(pageSize))}
	bitmap.AddSegment()
	for _, pageID := range []page.ID{page.Meta0ID, page.Meta1ID, FirstSegmentID + page.AllocationSegmentPages(pageSize)} {
		bitmap.MarkAllocated(pageID)
	}
	return bitmap
}

// pagesPerSegment returns the database pages described by one bitmap frame.
func (bitmap *Bitmap) PagesPerSegment() page.ID {
	if len(bitmap.segments) != 0 && len(bitmap.segments[0].data) > HeaderSize {
		return page.ID(len(bitmap.segments[0].data)-HeaderSize) * 8
	}
	return page.ID((bitmap.pageSize - HeaderSize) * 8)
}

func (bitmap *Bitmap) SegmentsPerGroup() int {
	if bitmap.groupSegments != 0 {
		return bitmap.groupSegments
	}
	return int(page.AllocationSegmentPages(bitmap.pageSize))
}

func (bitmap *Bitmap) PagesPerGroup() page.ID {
	return bitmap.PagesPerSegment() * page.ID(bitmap.SegmentsPerGroup())
}

// segmentIndex returns the allocation-segment index that describes pageID.
// Each bitmap covers the next pagesPerSegment page IDs, regardless of where it is stored.
func (bitmap *Bitmap) segmentIndex(pageID page.ID) int {
	pagesCoveredPerBitmap := bitmap.PagesPerSegment()
	return int(pageID / pagesCoveredPerBitmap)
}

// segmentPageID returns the file page that stores bitmap segment index.
// Each group stores its bitmap pages together, then its data pages.
// Only the first group starts after the two database metadata pages.
// With 4 KiB pages, segments 0–16 occupy file pages 2–18.
// Segment 17 starts the next group at file page 554880.
func (bitmap *Bitmap) SegmentPageID(index int) page.ID {
	bitmapsPerGroup := bitmap.SegmentsPerGroup()
	groupIndex := index / bitmapsPerGroup
	bitmapIndexInGroup := index % bitmapsPerGroup

	firstBitmapPage := page.ID(groupIndex) * bitmap.PagesPerGroup()
	if groupIndex == 0 {
		firstBitmapPage = FirstSegmentID
	}
	return firstBitmapPage + page.ID(bitmapIndexInGroup)
}

// addSegment appends one complete group of independent bitmap frames.
func (bitmap *Bitmap) AddSegment() {
	first, count := len(bitmap.segments), bitmap.SegmentsPerGroup()
	for index := first; index < first+count; index++ {
		start := page.ID(0)
		if index == 0 {
			start = FirstTreePageID
		}
		bitmap.segments = append(bitmap.segments, *newAllocationSegment(bitmap.pageSize, bitmap.SegmentPageID(index), start))
	}
	for index := first; index < first+count; index++ {
		bitmap.MarkAllocated(bitmap.SegmentPageID(index))
	}
}

func (bitmap *Bitmap) writableSegment(index int) *Segment {
	return &bitmap.segments[index]
}

func (bitmap *Bitmap) Allocated(pageID page.ID) bool {
	index := bitmap.segmentIndex(pageID)
	if index >= len(bitmap.segments) {
		return false
	}
	bit := pageID % bitmap.PagesPerSegment()
	return allocationBitIsSet(bitmap.segments[index].bitmapBits(), bit)
}

func allocationBitMask(bit page.ID) byte {
	return 1 << uint(bit%8)
}

func allocationBitIsSet(data []byte, bit page.ID) bool {
	return data[bit/8]&allocationBitMask(bit) != 0
}

func setAllocationBit(data []byte, bit page.ID) {
	data[bit/8] |= allocationBitMask(bit)
}

func ClearBit(data []byte, bit page.ID) {
	data[bit/8] &^= allocationBitMask(bit)
}

// firstClearBit returns the first zero bit at or after start.
func firstClearBit(value byte, start uint) (page.ID, bool) {
	// Invert the used bits. Then clear each candidate before start.
	candidates := ^value & (^byte(0) << start)
	if candidates == 0 {
		return 0, false
	}
	return page.ID(bits.TrailingZeros8(candidates)), true
}

// markAllocated sets one committed allocation bit and advances both free-page cursors when needed.
func (bitmap *Bitmap) MarkAllocated(pageID page.ID) {
	index := bitmap.segmentIndex(pageID)
	if index >= len(bitmap.segments) || bitmap.Allocated(pageID) {
		return
	}
	segment := bitmap.writableSegment(index)
	bit := pageID % bitmap.PagesPerSegment()
	setAllocationBit(segment.bitmapBits(), bit)
	if bit == segment.firstFreeBit {
		segment.firstFreeBit = bitmap.findFirstFreeBit(index, bit+1)
	}
	if index == bitmap.firstFreeSegment && bitmap.segmentFull(index) {
		bitmap.advanceFirstFree()
	}
}

func (bitmap *Bitmap) segmentFull(index int) bool {
	return bitmap.segments[index].firstFreeBit >= bitmap.PagesPerSegment()
}

func (bitmap *Bitmap) findFirstFreeBit(index int, start page.ID) page.ID {
	// Segment zero also describes metadata and its allocation span. Their bits stay set.
	if index == 0 && start < FirstTreePageID {
		start = FirstTreePageID
	}
	pagesPerSegment := bitmap.PagesPerSegment()
	if start >= pagesPerSegment {
		return pagesPerSegment
	}

	data := bitmap.segments[index].bitmapBits()
	byteIndex := int(start / 8)
	bitOffset := uint(start % 8)
	if bit, found := firstClearBit(data[byteIndex], bitOffset); found {
		return min(page.ID(byteIndex*8)+bit, pagesPerSegment)
	}
	for byteIndex++; byteIndex < len(data); byteIndex++ {
		if bit, found := firstClearBit(data[byteIndex], 0); found {
			return min(page.ID(byteIndex*8)+bit, pagesPerSegment)
		}
	}
	return pagesPerSegment
}

func (bitmap *Bitmap) advanceFirstFree() {
	for bitmap.firstFreeSegment < len(bitmap.segments) && bitmap.segmentFull(bitmap.firstFreeSegment) {
		bitmap.firstFreeSegment++
	}
}

func (bitmap *Bitmap) IsSegmentPage(pageID page.ID) bool {
	return isAllocationSegmentPage(pageID, bitmap.PagesPerSegment(), page.ID(len(bitmap.segments)-1), page.ID(bitmap.SegmentsPerGroup()))
}

func (bitmap *Bitmap) IsSegmentHead(pageID page.ID) bool {
	return bitmap.IsSegmentPage(pageID)
}

// isAllocationSegmentPage reports whether pageID stores a bitmap frame in an existing group.
func isAllocationSegmentPage(pageID, pagesPerSegment, lastSegment, span page.ID) bool {
	if span == 0 || pagesPerSegment == 0 {
		return false
	}
	groupPages := pagesPerSegment * span
	group := pageID / groupPages
	if group >= (lastSegment+1)/span {
		return false
	}
	head := group * groupPages
	if group == 0 {
		head = FirstSegmentID
	}
	return pageID >= head && pageID-head < span
}

// highestSetBit returns the index of the last set bit.
// Whole words let it skip empty trailing bytes with fewer loads.
func highestSetBit(data []byte) (int, bool) {
	end := len(data)
	for end >= 8 {
		start := end - 8
		if value := binary.LittleEndian.Uint64(data[start:end]); value != 0 {
			return start*8 + bits.Len64(value) - 1, true
		}
		end = start
	}
	for index := end - 1; index >= 0; index-- {
		if value := data[index]; value != 0 {
			return index*8 + bits.Len8(value) - 1, true
		}
	}
	return 0, false
}

// highestAllocated returns the highest page ID whose allocation bit is set.
func (bitmap *Bitmap) HighestAllocated() page.ID {
	pagesPerSegment := bitmap.PagesPerSegment()
	for index, segment := range slices.Backward(bitmap.segments) {
		firstPage := page.ID(index) * pagesPerSegment
		if bit, found := highestSetBit(segment.bitmapBits()); found {
			return firstPage + page.ID(bit)
		}
	}
	return page.Meta1ID
}

// ownsNodePages reports whether the count pages from head are all allocated to tree nodes.
// It checks the allocation bits without a page-by-page ID walk.
// A node must stay within one allocation region and exclude its bitmap span.
func (bitmap *Bitmap) OwnsNodePages(head page.ID, count int) bool {
	if count <= 0 || head < FirstTreePageID || page.ID(count)-1 > ^page.ID(0)-head {
		return false
	}
	end := head + page.ID(count) - 1
	capacity := bitmap.PagesPerSegment()
	index := int(head / capacity)
	bit := head % capacity
	if index >= len(bitmap.segments) || isAllocationSegmentPage(head, capacity, page.ID(len(bitmap.segments)-1), page.ID(bitmap.SegmentsPerGroup())) {
		return false
	}
	if count == 1 {
		return allocationBitIsSet(bitmap.segments[index].bitmapBits(), bit)
	}
	// A range inside one logical frame cannot cross a physical group.
	if page.ID(count) <= capacity-bit {
		return allocationRangeIsSet(bitmap.segments[index].bitmapBits(), bit, count)
	}
	if head/bitmap.PagesPerGroup() != end/bitmap.PagesPerGroup() {
		return false
	}
	for count > 0 {
		index := int(head / capacity)
		if index >= len(bitmap.segments) {
			return false
		}
		bit := head % capacity
		n := min(count, int(capacity-bit))
		if !allocationRangeIsSet(bitmap.segments[index].bitmapBits(), bit, n) {
			return false
		}
		head += page.ID(n)
		count -= n
	}
	return true
}

// allocationRangeIsSet checks a bounded run of bits in one bitmap frame.
func allocationRangeIsSet(data []byte, bit page.ID, count int) bool {
	at, shift := int(bit/8), uint(bit%8)
	if shift != 0 {
		n := min(count, 8-int(shift))
		mask := byte(((1 << n) - 1) << shift)
		if data[at]&mask != mask {
			return false
		}
		count -= n
		at++
	}
	for count >= 64 {
		if binary.LittleEndian.Uint64(data[at:at+8]) != ^uint64(0) {
			return false
		}
		at += 8
		count -= 64
	}
	for count >= 8 {
		if data[at] != 0xff {
			return false
		}
		at++
		count -= 8
	}
	if count > 0 {
		mask := byte((1 << count) - 1)
		if data[at]&mask != mask {
			return false
		}
	}
	return true
}

// allocatedPageCount returns the number of set bits across all allocation segments.
func (bitmap *Bitmap) AllocatedPageCount() uint64 {
	var count uint64
	for index := range bitmap.segments {
		for _, value := range bitmap.segments[index].bitmapBits() {
			count += uint64(bits.OnesCount8(value))
		}
	}
	return count
}

// validate checks the allocation layout against metadata and rebuilds the memory-only free-page cursors.
// It checks segment ownership, reserved pages, the root page, and the highest allocated page. It does not walk the tree.
func (bitmap *Bitmap) Validate(meta *page.Meta) error {
	if len(bitmap.segments) == 0 || bitmap.PagesPerSegment() == 0 {
		return fmt.Errorf("allocation bitmap has no segments: %w", page.ErrInvalid)
	}
	wantSegments := int(meta.LastPage()/bitmap.PagesPerGroup()+1) * bitmap.SegmentsPerGroup()
	if len(bitmap.segments) != wantSegments {
		return fmt.Errorf("allocation bitmap has %d segments, want %d: %w", len(bitmap.segments), wantSegments, page.ErrInvalid)
	}
	for index := range bitmap.segments {
		segmentPageID := bitmap.SegmentPageID(index)
		if !bitmap.Allocated(segmentPageID) {
			return fmt.Errorf("allocation segment page %d is free: %w", segmentPageID, page.ErrInvalid)
		}
		bitmap.segments[index].firstFreeBit = bitmap.findFirstFreeBit(index, 0)
	}
	if meta.Root() < FirstTreePageID || bitmap.IsSegmentPage(meta.Root()) {
		return fmt.Errorf("root uses a reserved page: %w", page.ErrInvalid)
	}
	for _, pageID := range []page.ID{page.Meta0ID, page.Meta1ID, meta.Root()} {
		if !bitmap.Allocated(pageID) {
			return fmt.Errorf("allocation bitmap marks live page %d free: %w", pageID, page.ErrInvalid)
		}
	}
	if highest := bitmap.HighestAllocated(); highest != meta.LastPage() {
		return fmt.Errorf("allocation high page %d does not match metadata page %d: %w", highest, meta.LastPage(), page.ErrInvalid)
	}
	bitmap.firstFreeSegment = 0
	bitmap.advanceFirstFree()
	return nil
}
