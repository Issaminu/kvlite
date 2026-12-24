package freelist

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"

	"github.com/Issaminu/kvlite/internal/btree"
	"github.com/Issaminu/kvlite/internal/page"
)

func TestAllocationChangesPageRecordsOnlyIncludeChangedSegments(t *testing.T) {
	bitmap := NewBitmap(4096)
	id := page.NewMeta(4096).Root() + 1
	changes := NewChanges(bitmap)
	changes.markAllocated(id)
	if got := changes.PageRecords(); len(got) != 1 || got[0].PageID != FirstSegmentID || !bytes.Equal(got[0].Payload, changes.segment(0).data) {
		t.Fatalf("changed allocation pages: got %+v", got)
	}
	if got := NewChanges(bitmap).PageRecords(); len(got) != 0 {
		t.Fatalf("unchanged allocation pages: got %+v", got)
	}
	changes.release(id)
	if got := changes.PageRecords(); len(got) != 0 {
		t.Fatalf("restored allocation page: got %+v", got)
	}
}

// TestAllocationChangesPublishKeepsTheEarlierBitmap publishes allocation changes and checks that the bitmap of the earlier commit stays unchanged.
// A snapshot reads the bitmap of its own commit while later commits publish new bitmaps.
func TestAllocationChangesPublishKeepsTheEarlierBitmap(t *testing.T) {
	earlier := NewBitmap(4096)
	segments := len(earlier.segments)
	first := page.NewMeta(4096).Root() + 1
	changes := NewChanges(earlier)
	changes.markAllocated(first)
	changes.addSegment()
	later := changes.Publish()
	if earlier.Allocated(first) || len(earlier.segments) != segments {
		t.Fatal("publish changed the earlier bitmap")
	}
	if !later.Allocated(first) || len(later.segments) != segments+earlier.SegmentsPerGroup() {
		t.Fatal("the published bitmap lost a change")
	}
}

func TestAllocationChangesCloneIsIndependent(t *testing.T) {
	bitmap := NewBitmap(4096)
	first := page.NewMeta(4096).Root() + 1
	changes := NewChanges(bitmap)
	changes.markAllocated(first)

	clone := changes.Clone()
	clone.markAllocated(first + 1)

	if bitmap.Allocated(first) {
		t.Fatal("private allocation changed the committed bitmap")
	}
	if changes.Allocated(first + 1) {
		t.Fatal("cloned allocation changed its parent")
	}
	if !clone.Allocated(first + 1) {
		t.Fatal("clone did not record its allocation")
	}
}

func TestAllocationChangesReusesFreePageAndRetiresTailPage(t *testing.T) {
	bitmap := NewBitmap(4096)
	first := page.NewMeta(4096).Root() + 1
	bitmap.MarkAllocated(first)
	bitmap.MarkAllocated(first + 1)
	changes := NewChanges(bitmap)
	changes.release(first)

	if got, err := changes.Allocate(first + 1); err != nil || got != first {
		t.Fatalf("reused page: got %d, error %v; want page %d", got, err, first)
	}
	if changes.pagesReused != 1 {
		t.Fatalf("reused pages: got %d, want 1", changes.pagesReused)
	}
	if err := changes.Retire(first + 1); err != nil {
		t.Fatal(err)
	}
	if changes.pagesRetired != 1 {
		t.Fatalf("retired pages: got %d, want 1", changes.pagesRetired)
	}
	meta := page.NewMeta(4096)
	meta.SetLastPage(first + 1)
	if !changes.Finalize(meta) {
		t.Fatal("finalize did not lower the last page")
	}
	if got := meta.LastPage(); got != first {
		t.Fatalf("last page: got %d, want %d", got, first)
	}
	if changes.tailPagesRemoved != 1 {
		t.Fatalf("removed tail pages: got %d, want 1", changes.tailPagesRemoved)
	}
	if changes.Allocated(first + 1) {
		t.Fatal("retired tail page is still allocated")
	}
}

func TestAllocationFinalizeTracksRemovedTailSegment(t *testing.T) {
	const pageSize = 4096
	bitmap := NewBitmap(pageSize)
	bitmap.AddSegment()
	firstRemoved := bitmap.SegmentsPerGroup()
	head := bitmap.SegmentPageID(firstRemoved)
	highest := head + page.ID(bitmap.SegmentsPerGroup())
	bitmap.MarkAllocated(highest)
	changes := NewChanges(bitmap)
	if err := changes.Retire(highest); err != nil {
		t.Fatal(err)
	}
	meta := page.NewMeta(pageSize)
	meta.SetLastPage(highest)
	changes.Finalize(meta)
	for index := firstRemoved; index < len(bitmap.segments); index++ {
		id := bitmap.SegmentPageID(index)
		if _, found := changes.obsoleteWALPages[id]; !found {
			t.Fatalf("removed allocation page %d was not recorded", id)
		}
	}
	if got := meta.LastPage(); got != meta.Root() {
		t.Fatalf("last page: got %d, want root %d", got, meta.Root())
	}
	clone := changes.Clone()
	delete(clone.obsoleteWALPages, head)
	if _, found := changes.obsoleteWALPages[head]; !found {
		t.Fatal("clone changed the original obsolete page set")
	}
}


func TestHighestSetBitMatchesBitWalk(t *testing.T) {
	check := func(data []byte) {
		t.Helper()
		want := -1
		for index, value := range data {
			for bit := range 8 {
				if value&(1<<bit) != 0 {
					want = index*8 + bit
				}
			}
		}
		got, found := highestSetBit(data)
		if found != (want >= 0) || found && got != want {
			t.Fatalf("length=%d: got (%d, %t), want bit %d", len(data), got, found, want)
		}
	}
	check(nil)
	for length := 0; length <= 65; length++ {
		data := make([]byte, length)
		check(data)
		for bit := range length * 8 {
			data[bit/8] |= 1 << (bit % 8)
			check(data)
			data[0] |= 1
			check(data)
			clear(data)
		}
	}
	for _, length := range []int{4080, 4081, 4096, 4097, 16368} {
		data := make([]byte, length)
		check(data)
		for _, bit := range []int{0, 1, 7, 8, 63, 64, length * 4, length*8 - 1} {
			data[bit/8] |= 1 << (bit % 8)
			check(data)
			clear(data)
		}
		for index := range data {
			data[index] = 0xff
		}
		check(data)
	}
}

func TestHighestAllocatedMatchesOverlayBitWalk(t *testing.T) {
	for _, pageSize := range []int64{64, 128, 4096} {
		t.Run(fmt.Sprint(pageSize), func(t *testing.T) {
			bitmap := &Bitmap{pageSize: pageSize, groupSegments: 1, segments: make([]Segment, 3)}
			for index := range bitmap.segments {
				bitmap.segments[index].data = make([]byte, pageSize)
			}
			pages := bitmap.PagesPerSegment()
			changes := NewChanges(bitmap)
			walk := func(count int, segment func(int) *Segment) page.ID {
				for index := count - 1; index >= 0; index-- {
					data := segment(index).bitmapBits()
					for bit := len(data)*8 - 1; bit >= 0; bit-- {
						if data[bit/8]&(1<<uint(bit%8)) != 0 {
							return page.ID(index)*pages + page.ID(bit)
						}
					}
				}
				return page.Meta1ID
			}
			check := func() {
				t.Helper()
				if got, want := bitmap.HighestAllocated(), walk(len(bitmap.segments), func(index int) *Segment { return &bitmap.segments[index] }); got != want {
					t.Fatalf("committed highest=%d, want %d", got, want)
				}
				if got, want := changes.highestAllocated(), walk(changes.segmentCount, changes.segment); got != want {
					t.Fatalf("private highest=%d, want %d", got, want)
				}
			}
			check()
			for _, id := range []page.ID{0, 1, pages - 1, pages, pages + 1, 2*pages - 1} {
				bitmap.MarkAllocated(id)
				check()
			}
			changes = NewChanges(bitmap)
			clear(changes.writableSegment(1).bitmapBits())
			check()
			if got := bitmap.HighestAllocated(); got != 2*pages-1 {
				t.Fatalf("private clear changed committed highest: %d", got)
			}
			for _, id := range []page.ID{2 * pages, 2*pages + 63, 3*pages - 1} {
				changes.markAllocated(id)
				check()
			}
			changes.segmentCount = 2
			check()
			changes.segmentCount = 4
			changes.dirtySegments[3] = &Segment{data: make([]byte, pageSize)}
			changes.markAllocated(4*pages - 1)
			check()
		})
	}
}

func TestAllocationSpanAvoidsReservedStorage(t *testing.T) {
	bitmap := NewBitmap(4096)
	changes := NewChanges(bitmap)
	last := page.NewMeta(bitmap.pageSize).LastPage()
	head, err := changes.AllocateSpan(last, 4)
	if err != nil {
		t.Fatal(err)
	}
	for step := range page.ID(4) {
		if !changes.Allocated(head+step) || changes.IsSegmentPage(head+step) {
			t.Fatal("span uses free or reserved storage")
		}
	}
	if err := changes.Retire(head + 1); err != nil {
		t.Fatal(err)
	}
	other, err := changes.Allocate(head + 3)
	if err != nil || other == head+1 {
		t.Fatalf("retired page reused before publication: %d, %v", other, err)
	}
	for index := range bitmap.segments {
		for at := range bitmap.segments[index].bitmapBits() {
			bitmap.segments[index].bitmapBits()[at] = 0xff
		}
		bitmap.segments[index].firstFreeBit = bitmap.PagesPerSegment()
	}
	changes = NewChanges(bitmap)
	boundary := bitmap.PagesPerGroup()
	head, err = changes.AllocateSpan(boundary-2, 4)
	if err != nil {
		t.Fatal(err)
	}
	if head != boundary+page.AllocationSegmentPages(bitmap.pageSize) {
		t.Fatalf("span head=%d crosses allocation storage", head)
	}
	for step := page.ID(0); step < page.AllocationSegmentPages(bitmap.pageSize); step++ {
		if !changes.Allocated(boundary+step) || !changes.IsSegmentPage(boundary+step) {
			t.Fatal("new allocation span is not reserved")
		}
	}
}

func TestAllocationSpanSearchReusesEarlierSpace(t *testing.T) {
	for _, test := range []struct {
		name       string
		firstCount int
		nextCount  int
		holeStart  page.ID
		holeCount  int
		freePage   page.ID
		want       page.ID
	}{
		{"freed page completes earlier span", 6, 6, 20, 5, 25, 20},
		{"smaller request fits earlier gap", 6, 5, 20, 5, 0, 20},
		{"freed page completes large span", 128, 128, 20, 127, 147, 20},
		{"search start cannot be negative", 128, 128, 2, 127, 1, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			bitmap := NewBitmap(16384)
			root := page.NewMeta(bitmap.pageSize).Root()
			last := root + 512
			for id := root + 1; id <= last; id++ {
				bitmap.MarkAllocated(id)
			}
			changes := NewChanges(bitmap)
			for offset := 0; offset < test.holeCount; offset++ {
				changes.release(root + test.holeStart + page.ID(offset))
			}
			head, err := changes.AllocateSpan(last, test.firstCount)
			if err != nil || head != last+1 {
				t.Fatalf("initial span: got %d, error %v; want %d", head, err, last+1)
			}
			last = head + page.ID(test.firstCount) - 1
			if test.freePage != 0 {
				changes.release(root + test.freePage)
			}
			head, err = changes.AllocateSpan(last, test.nextCount)
			if err != nil || head != root+test.want {
				t.Fatalf("earlier span: got %d, error %v; want %d", head, err, root+test.want)
			}
		})
	}

	t.Run("later release keeps earlier search position", func(t *testing.T) {
		bitmap := NewBitmap(16384)
		root := page.NewMeta(bitmap.pageSize).Root()
		last := root + 512
		for id := root + 1; id <= last; id++ {
			bitmap.MarkAllocated(id)
		}
		changes := NewChanges(bitmap)
		for _, start := range []page.ID{root + 20, root + 40} {
			for offset := range page.ID(6) {
				changes.release(start + offset)
			}
		}
		head, err := changes.AllocateSpan(last, 6)
		if err != nil || head != root+20 {
			t.Fatalf("first span: got %d, error %v; want %d", head, err, root+20)
		}
		changes.release(root + 400)
		head, err = changes.AllocateSpan(last, 6)
		if err != nil || head != root+40 {
			t.Fatalf("next span: got %d, error %v; want %d", head, err, root+40)
		}
	})
}

func TestAllocationFramesUseIndependentPageImages(t *testing.T) {
	bitmap := NewBitmap(4096)
	if len(bitmap.segments) != bitmap.SegmentsPerGroup() {
		t.Fatal("initial bitmap group has an incomplete frame count")
	}
	for index := range bitmap.segments {
		if len(bitmap.segments[index].data) != int(bitmap.pageSize) {
			t.Fatal("bitmap frame is not one page")
		}
		if err := VerifyPage(bitmap.EncodeSegment(index), bitmap.pageSize, bitmap.SegmentPageID(index)); err != nil {
			t.Fatal(err)
		}
	}
	original := slices.Clone(bitmap.segments[1].data)
	changes := NewChanges(bitmap)
	changes.markAllocated(bitmap.PagesPerSegment() + 7)
	records := changes.PageRecords()
	if len(records) != 1 || records[0].PageID != bitmap.SegmentPageID(1) || len(records[0].Payload) != int(bitmap.pageSize) {
		t.Fatal("one changed bitmap bit did not produce exactly one page image")
	}
	if !bytes.Equal(bitmap.segments[1].data, original) || &changes.segment(1).data[0] == &bitmap.segments[1].data[0] {
		t.Fatal("private frame change modified or borrowed its committed frame")
	}
	if err := VerifyPage(records[0].Payload, bitmap.pageSize, records[0].PageID); err != nil {
		t.Fatal(err)
	}
	if err := VerifyPage(append(slices.Clone(records[0].Payload), records[0].Payload...), bitmap.pageSize, records[0].PageID); !errors.Is(err, page.ErrInvalid) {
		t.Fatal("multi-page allocation record was accepted")
	}
}

func TestAllocationFinalizeKeepsInteriorRetirementAndReclaimsTail(t *testing.T) {
	bitmap := NewBitmap(4096)
	meta := page.NewMeta(bitmap.pageSize)
	root := meta.Root()
	for offset := page.ID(1); offset <= 3; offset++ {
		bitmap.MarkAllocated(root + offset)
	}
	meta.SetLastPage(root + 3)
	changes := NewChanges(bitmap)
	if err := changes.Retire(root + 1); err != nil {
		t.Fatal(err)
	}
	if changes.Finalize(meta) || meta.LastPage() != root+3 {
		t.Fatal("interior retirement moved the live data tail")
	}
	if changes.Allocated(root+1) || !changes.Allocated(root+3) {
		t.Fatal("interior retirement changed the wrong allocation bits")
	}
	if !bitmap.Allocated(root + 1) {
		t.Fatal("private retirement changed committed allocation")
	}
	bitmap = changes.Publish()
	changes = NewChanges(bitmap)
	if err := changes.Retire(root + 3); err != nil {
		t.Fatal(err)
	}
	if !changes.Finalize(meta) || meta.LastPage() != root+2 {
		t.Fatal("retired data tail was not reclaimed")
	}
	if changes.tailPagesRemoved != 1 {
		t.Fatalf("reclaimed tail=%d", changes.tailPagesRemoved)
	}
}

func TestAllocationSegmentFitsMaximumNode(t *testing.T) {
	for _, size := range []int64{64, 128, 512, 4096, 16384, 65536} {
		span := int64(page.AllocationSegmentPages(size))
		available := span*(size-HeaderSize)*8 - span - 2
		needed := (int64(btree.MaxValueSize) + int64(btree.MaxKeySize) + 128 + size - 1) / size
		if span <= 0 || available < needed {
			t.Fatalf("page size %d leaves %d pages, need %d", size, available, needed)
		}
	}
}

func TestAllocationNodeSpanCrossesLogicalFrame(t *testing.T) {
	bitmap := NewBitmap(4096)
	boundary := bitmap.PagesPerSegment()
	for index := range bitmap.segments[0].bitmapBits() {
		bitmap.segments[0].bitmapBits()[index] = 0xff
	}
	ClearBit(bitmap.segments[0].bitmapBits(), boundary-2)
	ClearBit(bitmap.segments[0].bitmapBits(), boundary-1)
	bitmap.segments[0].firstFreeBit = boundary - 2
	bitmap.MarkAllocated(boundary + 2)
	changes := NewChanges(bitmap)
	head, err := changes.AllocateSpan(boundary+2, 4)
	if err != nil || head != boundary-2 {
		t.Fatalf("cross-frame span=%d error=%v", head, err)
	}
	for offset := range page.ID(4) {
		if !changes.Allocated(head+offset) || changes.IsSegmentPage(head+offset) {
			t.Fatal("cross-frame span has invalid ownership")
		}
	}
	if changes.pagesReused != 4 || len(changes.dirtySegments) != 2 {
		t.Fatal("cross-frame allocation did not update both logical frames")
	}
	bitmap.MarkAllocated(boundary - 2)
	bitmap.MarkAllocated(boundary - 1)
	grow := NewChanges(bitmap)
	if !grow.ExtendSpan(boundary-2, 2, 4, boundary+2) {
		t.Fatal("logical frame boundary blocked in-place growth")
	}
	if len(grow.dirtySegments) != 1 || !grow.Allocated(boundary+1) {
		t.Fatal("growth did not limit copy-on-write to the changed frame")
	}
}


func TestAllocationBitmapOwnsNodePagesChecksAllBits(t *testing.T) {
	bitmap := NewBitmap(4096)
	start := page.NewMeta(4096).Root() + 1
	for _, count := range []int{1, 2, 7, 8, 9, 17, 63, 64, 65, 128, 257} {
		for offset := range page.ID(8) {
			head := start + offset
			for i := range count {
				bitmap.MarkAllocated(head + page.ID(i))
			}
			if !bitmap.OwnsNodePages(head, count) {
				t.Fatalf("allocated span %d+%d was rejected", head, count)
			}
			for i := range count {
				id := head + page.ID(i)
				segment := bitmap.writableSegment(bitmap.segmentIndex(id))
				ClearBit(segment.bitmapBits(), id%bitmap.PagesPerSegment())
				if bitmap.OwnsNodePages(head, count) {
					t.Fatalf("span accepted free tail page %d", id)
				}
				setAllocationBit(segment.bitmapBits(), id%bitmap.PagesPerSegment())
			}
		}
	}
	for _, test := range []struct {
		head  page.ID
		count int
	}{{0, 1}, {FirstSegmentID, 1}, {FirstSegmentID + 1, 1}, {bitmap.PagesPerGroup(), 1}, {start, 0}, {^page.ID(0), 1}, {^page.ID(0), 2}, {bitmap.PagesPerGroup() - 1, 2}} {
		if bitmap.OwnsNodePages(test.head, test.count) {
			t.Fatalf("invalid span %+v was accepted", test)
		}
	}
}

// Data can cross a logical bitmap frame because all metadata frames stay at the group start.
func TestAllocationBitmapOwnsNodePagesAcrossFrames(t *testing.T) {
	bitmap := NewBitmap(4096)
	head := bitmap.PagesPerSegment() - 7
	for i := range 20 {
		bitmap.MarkAllocated(head + page.ID(i))
	}
	if !bitmap.OwnsNodePages(head, 20) {
		t.Fatal("span across bitmap frames was rejected")
	}
	middle := bitmap.PagesPerSegment() + 3
	segment := bitmap.writableSegment(bitmap.segmentIndex(middle))
	ClearBit(segment.bitmapBits(), middle%bitmap.PagesPerSegment())
	if bitmap.OwnsNodePages(head, 20) {
		t.Fatal("missing bit in second frame was ignored")
	}
}

func TestReleaseWordMatchesIndividualPages(t *testing.T) {
	for _, size := range []int64{128, 4096} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			base := NewBitmap(size)
			base.AddSegment()
			checkReleaseWords(t, base)
		})
	}
	// A component fixture with a 72-bit frame exercises the scalar boundary fallback.
	t.Run("unaligned-frame", func(t *testing.T) {
		base := &Bitmap{pageSize: 25, groupSegments: 1}
		base.AddSegment()
		base.AddSegment()
		base.MarkAllocated(page.Meta0ID)
		base.MarkAllocated(page.Meta1ID)
		checkReleaseWords(t, base)
	})
}

func checkReleaseWords(t *testing.T, base *Bitmap) {
	t.Helper()
	width := base.PagesPerSegment()
	coverage := width * page.ID(len(base.segments))
	dataStart := FirstSegmentID + page.ID(base.SegmentsPerGroup())
	heads := []page.ID{0, 64, (dataStart + 63) / 64 * 64, (width - 1) / 64 * 64,
		width / 64 * 64, base.PagesPerGroup() / 64 * 64, (coverage - 1) / 64 * 64, (coverage + 63) / 64 * 64}
	for _, head := range heads {
		for bit := range page.ID(64) {
			id := head + bit
			if id < coverage && bit%3 != 0 && !base.IsSegmentPage(id) {
				base.MarkAllocated(id)
			}
		}
	}
	snapshot := make([]string, len(base.segments))
	for i := range base.segments {
		snapshot[i] = string(base.segments[i].data)
	}
	for _, head := range heads {
		for _, mask := range []uint64{0, ^uint64(0), 0x8000000000000001, 0x5555555555555555} {
			start := NewChanges(base)
			start.spanCount, start.spanCursor = 17, coverage-1
			left, right := start.Clone(), start.Clone()
			for repeat := range 2 {
				left.releaseWord(head/64, mask)
				for bit := range page.ID(64) {
					if mask&(uint64(1)<<bit) != 0 {
						right.release(head + bit)
					}
				}
				if !reflect.DeepEqual(left, right) {
					t.Fatalf("release differs at head=%d mask=%x repeat=%d", head, mask, repeat)
				}
			}
			metaLeft, metaRight := page.NewMeta(4096), page.NewMeta(4096)
			metaLeft.SetLastPage(coverage - 1)
			metaRight.SetLastPage(coverage - 1)
			for repeat := range 2 {
				left.Finalize(metaLeft)
				right.Finalize(metaRight)
				if !reflect.DeepEqual(left, right) || !reflect.DeepEqual(metaLeft, metaRight) ||
					!reflect.DeepEqual(left.WALRetiredPages(), right.WALRetiredPages()) {
					t.Fatalf("finalization differs at head=%d mask=%x repeat=%d", head, mask, repeat)
				}
			}
		}
	}
	for i := range base.segments {
		if string(base.segments[i].data) != snapshot[i] {
			t.Fatalf("release changed shared bitmap frame %d", i)
		}
	}
}

func retirementFixture(highest page.ID) *Bitmap {
	bitmap := NewBitmap(4096)
	for id := page.NewMeta(4096).Root(); id <= highest; id++ {
		bitmap.MarkAllocated(id)
	}
	return bitmap
}

func TestRetirementSpanRoundTrip(t *testing.T) {
	for _, test := range []struct{ head, count int }{{63, 2}, {64, 64}, {126, 5}, {192, 130}} {
		t.Run(fmt.Sprintf("%d/%d", test.head, test.count), func(t *testing.T) {
			head, end := page.ID(test.head), page.ID(test.head+test.count)
			base := retirementFixture(end)
			changes := NewChanges(base)
			if err := changes.RetireSpan(head, test.count); err != nil {
				t.Fatal(err)
			}
			if changes.pagesRetired != uint64(test.count) {
				t.Fatalf("retirement count: %d", changes.pagesRetired)
			}
			seen := make(map[page.ID]bool)
			changes.ForEachRetired(func(id page.ID) {
				if id < head || id >= end || seen[id] {
					t.Fatalf("invalid or repeated page: %d", id)
				}
				seen[id] = true
			})
			if len(seen) != test.count {
				t.Fatalf("visited %d pages", len(seen))
			}
			raw := changes.WALRetiredPages()
			for id := head; id < end; id++ {
				if _, ok := raw[id]; !ok || !changes.Allocated(id) || !changes.IsRetired(id) {
					t.Fatalf("retirement lost ownership or raw page %d", id)
				}
			}
			if err := changes.Retire(head); !errors.Is(err, page.ErrInvalid) {
				t.Fatalf("duplicate accepted: %v", err)
			}
			meta := page.NewMeta(4096)
			meta.SetLastPage(end)
			changes.Finalize(meta)
			changes.Finalize(meta)
			for id := head; id < end; id++ {
				if changes.Allocated(id) || !base.Allocated(id) {
					t.Fatalf("private release changed base or retained %d", id)
				}
			}
			published := NewChanges(changes.Publish())
			if id, err := published.Allocate(meta.LastPage()); err != nil || id != head {
				t.Fatalf("reuse after publication: %d, %v", id, err)
			}
		})
	}
}

func TestRetirementCloneAndFailureIsolation(t *testing.T) {
	changes := NewChanges(retirementFixture(100))
	if err := changes.Retire(65); err != nil {
		t.Fatal(err)
	}
	trial := changes.Clone()
	if err := trial.RetireSpan(60, 10); !errors.Is(err, page.ErrInvalid) {
		t.Fatalf("overlap in later word accepted: %v", err)
	}
	if changes.IsRetired(60) || changes.pagesRetired != 1 || len(changes.WALRetiredPages()) != 1 {
		t.Fatal("failed private retirement changed earlier callback")
	}
	clone := changes.Clone()
	if err := clone.Retire(66); err != nil {
		t.Fatal(err)
	}
	if err := changes.Retire(67); err != nil {
		t.Fatal(err)
	}
	if changes.IsRetired(66) || clone.IsRetired(67) {
		t.Fatal("same-word updates escaped their callback")
	}
	clone.obsoleteWALPages = map[page.ID]struct{}{FirstSegmentID: {}}
	if raw := clone.WALRetiredPages(); len(raw) != 3 {
		t.Fatalf("combined WAL retirement: %+v", raw)
	}
	empty := NewChanges(retirementFixture(100))
	if empty.WALRetiredPages() != nil {
		t.Fatal("empty WAL retirement is not nil")
	}
	empty.obsoleteWALPages = map[page.ID]struct{}{FirstSegmentID: {}}
	if raw := empty.WALRetiredPages(); len(raw) != 1 {
		t.Fatalf("allocation-only WAL retirement: %+v", raw)
	}
	invalid := NewChanges(NewBitmap(4096))
	for _, span := range []struct {
		head  page.ID
		count int
	}{{FirstSegmentID, 1}, {63, 3}, {64, 0}, {^page.ID(0), 2}} {
		if err := invalid.RetireSpan(span.head, span.count); !errors.Is(err, page.ErrInvalid) {
			t.Fatalf("invalid span accepted: %+v, %v", span, err)
		}
	}
}
