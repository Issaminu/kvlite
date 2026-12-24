package freelist

import (
	"fmt"
	"testing"

	"github.com/Issaminu/kvlite/internal/page"
)

func BenchmarkAllocationStateFirstWrite(b *testing.B) {
	for _, segmentCount := range []int{1, 8, 64, 512, 4096} {
		b.Run(fmt.Sprintf("segments-%d", segmentCount), func(b *testing.B) {
			bitmap := benchmarkAllocationBitmap(segmentCount)
			target := page.ID(segmentCount-1)*bitmap.PagesPerSegment() + 1
			if segmentCount == 1 {
				target = FirstTreePageID + 1
			}
			b.ReportAllocs()
			for b.Loop() {
				state := NewChanges(bitmap)
				state.markAllocated(target)
			}
		})
	}
}

func benchmarkAllocationBitmap(segmentCount int) *Bitmap {
	bitmap := NewBitmap(4096)
	for len(bitmap.segments) < segmentCount {
		bitmap.AddSegment()
	}
	return bitmap
}
