package mvcc

import (
	"math"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Issaminu/kvlite/internal/btree"
	"github.com/Issaminu/kvlite/internal/fileio"
	"github.com/Issaminu/kvlite/internal/freelist"
	"github.com/Issaminu/kvlite/internal/page"
	"github.com/Issaminu/kvlite/internal/wal"
)

const (
	// pageTableShift gives each page table the version chains of 512 consecutive page IDs.
	pageTableShift = 9
	pageTableSize  = 1 << pageTableShift
)

// pageVersion is one committed image of one page.
// After the index publishes a version, its image does not change.
// The index writer can change only its link to older versions.
type PageVersion struct {
	// Page is the committed image. Page.Header.TxID is the transaction that committed it.
	Page wal.CommittedPage
	// older is the next older version that a live snapshot can read, or nil.
	older atomic.Pointer[PageVersion]
	// pageDeleted is true when the transaction deleted the page.
	// Such a version is a deletion marker: it has no image.
	pageDeleted bool
}

// TxID returns the transaction that committed version.
func (version *PageVersion) TxID() wal.TxID {
	return version.Page.Header.TxID
}

// index holds the MVCC state of a database: the committed versions of each page, newest first, and the snapshots that read them.
// A file database keeps in it the versions that a checkpoint did not yet copy to the main file.
// A memory database keeps every page in it.
//
// One writer changes the index. The writer is the goroutine that holds the exclusive database operation lock.
// A read operation pins a snapshot and searches the index at the same time without a lock.
// It gets the newest version that the transaction of its snapshot or an earlier transaction committed.
// The writer publishes all versions of a transaction before it publishes the snapshot that can read them.
// It removes a version only when no live snapshot can read that version.
// Snapshot is one committed database state tracked by an [Index].
type Snapshot struct {
	Index        *Index
	Main         *fileio.MainFile
	TxID         wal.TxID
	Meta         *page.Meta
	Allocation   *freelist.Bitmap
	reads        *readCounts
	older, newer *Snapshot
	nextReleased *Snapshot
}

type Index struct {
	// directory holds one page table pointer for each range of pageTableSize page IDs.
	// Growth replaces the slice. Readers load it again for each search.
	directory atomic.Pointer[[]atomic.Pointer[pageTable]]
	// newest is the newest snapshot: the entry of the largest transaction ID in snapshots. Every read operation starts on it.
	newest atomic.Pointer[Snapshot]

	// The fields below belong to the writer.

	chainCount       int // pages that have a version chain
	deletedPageCount int // chains whose newest version is a deletion marker
	// spareCounts is a performance optimization: it keeps the read counts of removed snapshots, so that new snapshots reuse them and do not allocate new ones.
	// It keeps every removed block, not only the last one: when long reads end, many snapshots go at once, and later snapshots reuse all their blocks.
	// The garbage collector frees the blocks that no snapshot takes.
	spareCounts sync.Pool
	// oldest is the oldest live snapshot. The live snapshots form a list from oldest to newest (see [snapshot.older] and [snapshot.newer]).
	// Only [index.cleanUp] moves it forward.
	oldest atomic.Pointer[Snapshot]
	// released holds the snapshots that lost their last holder and that wait for [index.cleanUp].
	released atomic.Pointer[Snapshot]
	// cleanMu serializes [index.cleanUp] with the checkpoint steps that remove versions. A commit does not take it.
	// Every holder must call [index.cleanReleased] after it unlocks: a read that ends in the meantime leaves its snapshot in released.
	cleanMu sync.Mutex
	// unreadImages holds pooled node images that [index.cleanUp] unlinked after no live snapshot could read them.
	// cleanMu guards unreadImages; maxUnreadImages bounds its length when readers release snapshots without a writer.
	unreadImages    [][]byte
	maxUnreadImages int
	hasUnreadImages atomic.Bool
	// checkpointedTxID is the highest transaction whose pages were already copied to the main file.
	// The index holds no version <= checkpointedTxID, so a checkpoint has new work only after oldestLive() moves past it.
	checkpointedTxID wal.TxID
}

// pageTable holds the version chains of pageTableSize consecutive page IDs.
// With [index.directory], it works like a two-level CPU page table: the directory finds the page table, and the page table finds the page.
type pageTable struct {
	newest [pageTableSize]atomic.Pointer[PageVersion]
	// used marks the slots that hold a chain. Only the writer reads or changes it.
	used [pageTableSize / 64]uint64
}

// Lookup returns the newest version of pageID that snapshot can read.
// It returns nil when the index has no such version or when that version is a deletion marker.
// It is safe to call while the writer changes the index.
//
// After a complete checkpoint, the index has no page tables, and the main file holds every page.
// Every page read of a file database calls Lookup first, so that case returns here without a call.
func (index *Index) Lookup(pageID page.ID, snapshot wal.TxID) *PageVersion {
	if index.directory.Load() == nil {
		return nil
	}
	return index.lookup(pageID, snapshot)
}

// lookup is [index.Lookup] for an index with page tables.
func (index *Index) lookup(pageID page.ID, snapshot wal.TxID) *PageVersion {
	version, _ := visibleVersion(index.newestVersion(pageID), snapshot)
	if version == nil || version.pageDeleted {
		return nil
	}
	return version
}

// newestVersion returns the newest version of pageID, or nil.
func (index *Index) newestVersion(pageID page.ID) *PageVersion {
	table, slot := index.slot(pageID)
	if table == nil {
		return nil
	}
	return table.newest[slot].Load()
}

// patchBase returns the newest committed image of pageID in the index.
// It reports false when the index has no image or when the newest version is a deletion marker.
// Only the writer calls it. Readers use [index.Lookup] with their snapshot.
//
// [wal.WAL.Commit] uses this image as the patch base of a node head or an allocation page.
// The index of a file database holds only images of the current WAL generation: a complete image, maybe with later patches.
// So the first change to a page after a checkpoint has no patch base and writes a complete image.
// Recovery then never needs a main-file page as the base of a patch, because a partial checkpoint can damage that page.
// A checkpoint clears the index only after the WAL truncate succeeds, so a failed checkpoint keeps every patch base.
func (index *Index) PatchBase(pageID page.ID) (wal.CommittedPage, bool) {
	version := index.newestVersion(pageID)
	if version == nil || version.pageDeleted {
		return wal.CommittedPage{}, false
	}
	return version.Page, true
}

// VisitVisible calls visit with the newest version that snapshot can read for each page that has one, in page ID order.
// It skips deleted pages. It is safe to call while the writer changes the index.
// The caller must keep snapshot live until VisitVisible returns, so the writer keeps every version that snapshot can read.
// A checkpoint can still remove such a version, but only after it copies the version to the main file.
func (index *Index) VisitVisible(snapshot wal.TxID, visit func(page.ID, *PageVersion) error) error {
	directory := index.directory.Load()
	if directory == nil {
		return nil
	}
	for entry := range *directory {
		table := (*directory)[entry].Load()
		if table == nil {
			continue
		}
		for slot := range table.newest {
			version, _ := visibleVersion(table.newest[slot].Load(), snapshot)
			if version == nil || version.pageDeleted {
				continue
			}
			if err := visit(page.ID(entry<<pageTableShift|slot), version); err != nil {
				return err
			}
		}
	}
	return nil
}

// Len returns the number of pages whose newest version holds an image.
// Only the writer calls it.
func (index *Index) Len() int {
	return index.chainCount - index.deletedPageCount
}

// Empty reports whether no page has a version chain.
// Only the writer calls it.
func (index *Index) Empty() bool {
	return index.chainCount == 0
}

// publishCommit stages each committed page of transaction txid and deletion markers for retired pages into the index.
// Only the writer calls it, before publishing the snapshot of txid.
func (index *Index) PublishCommit(txid wal.TxID, pages []wal.CommittedPage, retired map[page.ID]struct{}) {
	index.PublishRetired(txid, retired)
	for _, committed := range pages {
		index.Push(committed.Header.PageID, &PageVersion{Page: committed})
	}
}

// publishRetired pushes a deletion marker for each retired page that already has a version chain.
func (index *Index) PublishRetired(txid wal.TxID, retired map[page.ID]struct{}) {
	for pageID := range retired {
		// A page without versions needs no deletion marker: live snapshots read its main-file image, and a checkpoint does not change that image.
		if index.newestVersion(pageID) != nil {
			index.Push(pageID, &PageVersion{Page: wal.CommittedPage{Header: wal.RecordHeader{PageID: pageID, TxID: txid}}, pageDeleted: true})
		}
	}
}

// push makes version the newest version of pageID.
// The newest snapshot reads the replaced version, and no later snapshot reads it.
// So push keeps the replaced version in the chain, and gives it to the newest snapshot to hold (see [index.cleanUp]).
// Recovery calls push before the first snapshot exists, so the chain then keeps only version.
// Only the writer calls it.
func (index *Index) Push(pageID page.ID, version *PageVersion) {
	table, slot := index.writableSlot(pageID)
	previous := table.newest[slot].Load()
	if reader := index.newest.Load(); previous != nil && reader != nil {
		version.older.Store(previous)
		reader.reads.held = append(reader.reads.held, previous)
	}
	table.newest[slot].Store(version)
	if previous == nil {
		table.used[slot/64] |= 1 << (slot % 64)
		index.chainCount++
	} else if previous.pageDeleted {
		index.deletedPageCount--
	}
	if version.pageDeleted {
		index.deletedPageCount++
	}
}

// unlink removes version from the chain of its page. No live snapshot reads version.
// It never changes the link of version itself, so a reader that holds version still reaches every older version that its snapshot needs.
// A checkpoint can remove version first. Then unlink finds no link to it and changes nothing.
// The caller must hold cleanMu.
func (index *Index) unlink(version *PageVersion) {
	table, slot := index.slot(version.Page.Header.PageID)
	if table == nil {
		return
	}
	for newer := table.newest[slot].Load(); newer != nil; newer = newer.older.Load() {
		if newer.older.Load() == version {
			newer.older.Store(version.older.Load())
			return
		}
	}
}

// visibleVersion returns the newest version in a chain with TxID <= maxTxID (including a deletion marker),
// along with the next newer version ahead of it (or nil if version is the chain head).
func visibleVersion(head *PageVersion, maxTxID wal.TxID) (version, newer *PageVersion) {
	version = head
	for version != nil && version.TxID() > maxTxID {
		newer = version
		version = version.older.Load()
	}
	return version, newer
}

// checkpointPages returns, in page ID order, the newest non-deleted version visible to maxTxID for each page.
// Only the writer calls it.
func (index *Index) CheckpointPages(maxTxID wal.TxID) []wal.CommittedPage {
	var records []wal.CommittedPage
	index.forEachChain(func(_ page.ID, table *pageTable, slot int) {
		version, _ := visibleVersion(table.newest[slot].Load(), maxTxID)
		if version == nil || version.pageDeleted {
			return
		}
		records = append(records, version.Page)
	})
	return records
}

// checkpointCanCopy reports whether a checkpoint after the next commit would have new versions to copy.
// The index holds no version <= checkpointedTxID, so while an old snapshot <= checkpointedTxID pins the copy point,
// a checkpoint has nothing new to write. The newest snapshot ends on the next commit unless a reader pins it.
// Only the writer calls it.
func (index *Index) CheckpointCanCopy() bool {
	// oldest is nil only while Open writes a new database, before the first snapshot.
	oldest := index.OldestLive()
	return oldest == nil || oldest.TxID > index.checkpointedTxID || oldest == index.newest.Load()
}

// dropUpTo removes from every chain all versions with TxID <= maxTxID (the versions a checkpoint just copied to disk).
// Only the writer calls it.
func (index *Index) DropUpTo(maxTxID wal.TxID) {
	index.cleanMu.Lock()
	defer index.cleanReleased()
	defer index.cleanMu.Unlock()
	index.checkpointedTxID = maxTxID
	// Those versions are leaving the chains, so remove them from live snapshots' held lists too.
	for s := index.oldest.Load(); s != nil; s = s.newer {
		s.reads.held = slices.DeleteFunc(s.reads.held, func(version *PageVersion) bool { return version.TxID() <= maxTxID })
	}
	index.forEachChain(func(_ page.ID, table *pageTable, slot int) {
		version, newer := visibleVersion(table.newest[slot].Load(), maxTxID)
		if version == nil {
			return
		}
		if newer == nil {
			index.clearSlot(table, slot)
			return
		}
		newer.older.Store(nil)
	})
}

// Reset removes every version. Only the writer calls it.
// A reader that still holds a version can continue to use it.
//
// It also removes the page tables, so their memory goes back to the garbage collector.
// A reader that still holds the old directory keeps it alive, and finds no version in it.
func (index *Index) Reset() {
	index.cleanMu.Lock()
	defer index.cleanReleased()
	defer index.cleanMu.Unlock()
	index.forEachChain(func(_ page.ID, table *pageTable, slot int) {
		index.clearSlot(table, slot)
	})
	index.directory.Store(nil)
}

// committedPageCount counts the physical pages that the newest images cover.
// A node includes all its tail pages. An allocation or metadata image counts as one page.
// It reads no file and decodes no node body.
// Only the writer calls it.
func (index *Index) CommittedPageCount(pageSize int64) int {
	count := 0
	index.forEachChain(func(_ page.ID, table *pageTable, slot int) {
		version := table.newest[slot].Load()
		if version.pageDeleted {
			return
		}
		record := &version.Page
		switch record.Header.Type {
		case wal.RecordTypeNode:
			if pages, err := btree.NodeSpan(record.Payload, record.Header.PageID, pageSize); err == nil {
				count += pages
			}
		case wal.RecordTypeAllocation, wal.RecordTypeMeta:
			count++
		}
	})
	return count
}

// forEachChain calls visit for each page that has a chain, in page ID order.
// visit can remove the chain that it receives.
func (index *Index) forEachChain(visit func(page.ID, *pageTable, int)) {
	directory := index.directory.Load()
	if directory == nil || index.chainCount == 0 {
		return
	}
	for entry := range *directory {
		table := (*directory)[entry].Load()
		if table == nil {
			continue
		}
		for word := range table.used {
			// Copy the word, because visit can clear bits in it.
			used := table.used[word]
			for used != 0 {
				bit := bits.TrailingZeros64(used)
				used &= used - 1
				slot := word*64 + bit
				visit(page.ID(entry<<pageTableShift|slot), table, slot)
			}
		}
	}
}

// slot returns the page table and slot of pageID, or a nil table.
// finding the slot in the directory: index = pageID / 512
// finding the slot in the pageTable: index = pageID % 512
func (index *Index) slot(pageID page.ID) (*pageTable, int) {
	directory := index.directory.Load()
	entry := uint64(pageID >> pageTableShift)
	if directory == nil || entry >= uint64(len(*directory)) {
		return nil, 0
	}
	return (*directory)[entry].Load(), int(pageID & (pageTableSize - 1))
}

// writableSlot returns the page table and slot of pageID. It creates the table, and grows the directory, when necessary.
func (index *Index) writableSlot(pageID page.ID) (*pageTable, int) {
	entry := uint64(pageID >> pageTableShift)
	directory := index.directory.Load()
	if directory == nil || entry >= uint64(len(*directory)) {
		directory = index.grow(entry)
	}
	table := (*directory)[entry].Load()
	if table == nil {
		table = new(pageTable)
		(*directory)[entry].Store(table)
	}
	return table, int(pageID & (pageTableSize - 1))
}

// grow publishes a longer directory that contains entry.
// A reader that loaded the old directory can miss only page tables that the writer creates later.
// Those tables hold only versions of later transactions, which that reader cannot read.
func (index *Index) grow(entry uint64) *[]atomic.Pointer[pageTable] {
	old := index.directory.Load()
	var length uint64
	if old != nil {
		length = uint64(len(*old))
	}
	grown := make([]atomic.Pointer[pageTable], max(entry+1, 2*length, 8))
	if old != nil {
		for i := range *old {
			grown[i].Store((*old)[i].Load())
		}
	}
	index.directory.Store(&grown)
	return &grown
}

// clearSlot removes the chain of one slot.
func (index *Index) clearSlot(table *pageTable, slot int) {
	if newest := table.newest[slot].Load(); newest != nil && newest.pageDeleted {
		index.deletedPageCount--
	}
	table.newest[slot].Store(nil)
	table.used[slot/64] &^= 1 << (slot % 64)
	index.chainCount--
}

// Snapshot lifetime:
//   - The live snapshots form a list, from index.oldest to index.newest. A read operation can use only a live snapshot.
//   - Each live snapshot has holders: the read operations that pin it, and the index while the snapshot is the newest.
//   - A snapshot holds the page versions that it reads and that no newer live snapshot reads (see [readCounts.held]).
//   - Whoever takes the last holder away calls [index.release]: a read operation that ends, or the commit that replaces the snapshot.
//     [index.cleanUp] then removes the snapshot from the list, and each held version dies or goes to the next older snapshot.
// No other code removes a snapshot, or a version that a snapshot made necessary.

// publishSnapshot adds s to the live snapshots and makes it the newest snapshot. A new read operation starts on it.
// The index must already hold every page version that s reads.
// The transaction ID of s must be larger than that of the newest snapshot.
// Only the writer calls it.
func (index *Index) PublishSnapshot(s *Snapshot) {
	// Reuse the read counts of a removed snapshot, if one is kept.
	counts, reused := index.spareCounts.Get().(*readCounts)
	if !reused {
		counts = new(readCounts)
	}
	counts.owner = s
	if reused {
		counts.open()
	}
	s.reads = counts
	replaced := index.newest.Load()
	if replaced == nil {
		index.oldest.Store(s)
	} else {
		s.older = replaced
		replaced.newer = s
	}
	index.newest.Store(s)
	// The index held the replaced snapshot only while it was newest.
	// Seal its counters now; if no readers remain, release it immediately.
	if replaced != nil && replaced.reads.close() == 0 {
		index.release(replaced)
	}
}

// oldestLive returns the oldest live snapshot, or nil before the first one exists.
func (index *Index) OldestLive() *Snapshot {
	return index.oldest.Load()
}

// newestSnapshot returns the newest snapshot, or nil before the first one exists.
// Only the writer calls it. The index holds the newest snapshot, so the writer does not need to pin it.
func (index *Index) NewestSnapshot() *Snapshot {
	return index.newest.Load()
}

// newestTxID returns the transaction ID of the newest snapshot, or zero before the first one exists.
func (index *Index) NewestTxID() wal.TxID {
	if s := index.newest.Load(); s != nil {
		return s.TxID
	}
	return 0
}

// ReadPin is one pinned read operation: its snapshot and the counter that its pin added 1 to.
type ReadPin struct {
	Snapshot *Snapshot
	counter  *readCounter
}

// pinNewest pins the newest snapshot for one read operation.
// The caller must call [index.unpin] with the returned pin when the operation ends.
//
// The read tries to increment one sharded counter of the snapshot via [readCounter.tryPin].
// If the counter was already closed by a commit, the read retries on the newer snapshot.
// If the counter was open, the commit's close sum will include this read, keeping the snapshot live until [index.unpin].
//
// Because [index.spareCounts] reuses readCounts blocks, a stalled reader can pin an open counter that now belongs
// to a newer snapshot. Re-checking index.newest catches that case, unpins cleanly, and retries.
func (index *Index) PinNewest() ReadPin {
	for {
		s := index.newest.Load()
		counter := s.reads.counter()
		if !counter.tryPin() {
			continue
		}
		pin := ReadPin{Snapshot: s, counter: counter}
		if index.newest.Load() == s {
			return pin
		}
		index.Unpin(pin)
	}
}

// unpin ends the read operation of pin.
// While the counter is still open, this reader is not in remaining and simply decrements its counter.
// Once a commit closes the counter, this reader's +1 was folded into remaining, so unpin also subtracts 1
// from remaining. The reader that brings remaining to 0 was the last holder and releases the snapshot.
func (index *Index) Unpin(pin ReadPin) {
	after := pin.counter.decrement()
	if !isClosed(after) {
		return
	}
	counts := pin.Snapshot.reads
	if counts.remaining.Add(-1) == 0 {
		index.release(counts.owner)
	}
}

// release starts the clean-up of s, which just lost its last holder. No read operation can use s again.
// It does not wait: when another goroutine cleans up at this moment, that goroutine also cleans up s.
func (index *Index) release(s *Snapshot) {
	for {
		next := index.released.Load()
		s.nextReleased = next
		if index.released.CompareAndSwap(next, s) {
			break
		}
	}
	index.cleanReleased()
}

// cleanReleased cleans up the released snapshots, unless another goroutine does that now.
// That goroutine looks at the released snapshots again after it unlocks, so it finds a snapshot that arrived while it had the lock.
func (index *Index) cleanReleased() {
	for index.released.Load() != nil && index.cleanMu.TryLock() {
		s := index.released.Swap(nil)
		for s != nil {
			next := s.nextReleased
			s.nextReleased = nil
			index.cleanUp(s)
			s = next
		}
		index.cleanMu.Unlock()
	}
}

// cleanUp removes s from the live snapshots, and it removes the page versions that only s made necessary.
// s was the newest live snapshot that read each version that it holds.
// When the next older live snapshot also reads the version, that snapshot now holds it. Otherwise no live snapshot reads it, and it leaves its chain.
// The caller must hold cleanMu.
func (index *Index) cleanUp(s *Snapshot) {
	counts := s.reads
	older, newer := s.older, s.newer
	for _, version := range counts.held {
		if older != nil && version.TxID() <= older.TxID {
			older.reads.held = append(older.reads.held, version)
		} else {
			index.unlink(version)
			if version.Page.Pooled && (index.maxUnreadImages == 0 || len(index.unreadImages) < index.maxUnreadImages) {
				index.unreadImages = append(index.unreadImages, version.Page.Payload)
				index.hasUnreadImages.Store(true)
			}
		}
	}
	newer.older = older
	if older != nil {
		older.newer = newer
	} else {
		index.oldest.Store(newer)
	}
	clear(counts.held)
	counts.held = counts.held[:0]
	index.spareCounts.Put(counts)
}

// oldestRead returns the transaction ID of the oldest snapshot that a read operation can use, or [math.MaxUint64] when no read operation is pinned.
// It is never too high. Only the writer calls it, or a caller that knows that no writer can run.
func (index *Index) OldestRead() wal.TxID {
	oldest := index.OldestLive()
	if oldest == nil || (oldest == index.newest.Load() && !oldest.reads.pinned()) {
		return math.MaxUint64
	}
	return oldest.TxID
}

// waitForNoReads waits until no read operation is pinned.
// Close calls it after it set closing, so read operations that start later unpin at once.
// Close calls it after every write and its checkpoint ended.
func (index *Index) WaitForNoReads() {
	for wait := time.Microsecond; index.OldestRead() != math.MaxUint64; wait = min(2*wait, time.Millisecond) {
		time.Sleep(wait)
	}
}

// SetMaxUnreadImages bounds how many reclaimed pooled node images cleanUp retains when no writer drains them.
func (index *Index) SetMaxUnreadImages(maxImages int) {
	index.maxUnreadImages = maxImages
}

// DrainUnreadImages passes each pooled node image reclaimed by cleanUp to visit and clears the list.
// Only the writer calls it, under its exclusive operation lock.
func (index *Index) DrainUnreadImages(visit func([]byte)) {
	if !index.hasUnreadImages.Load() {
		return
	}
	index.cleanMu.Lock()
	for _, buffer := range index.unreadImages {
		visit(buffer)
	}
	clear(index.unreadImages)
	index.unreadImages = index.unreadImages[:0]
	index.hasUnreadImages.Store(false)
	index.cleanMu.Unlock()
	// A read that ended during the drain could not clean up its snapshot.
	index.cleanReleased()
}

// CommittedRecords returns a map of the newest non-deleted committed page for every live chain.
func (index *Index) CommittedRecords() map[page.ID]wal.CommittedPage {
	records := make(map[page.ID]wal.CommittedPage, index.Len())
	index.forEachChain(func(pageID page.ID, table *pageTable, slot int) {
		if version := table.newest[slot].Load(); !version.pageDeleted {
			records[pageID] = version.Page
		}
	})
	return records
}

// VersionCount returns the total number of page versions across all chains.
func (index *Index) VersionCount() int {
	count := 0
	index.forEachChain(func(_ page.ID, table *pageTable, slot int) {
		for version := table.newest[slot].Load(); version != nil; version = version.older.Load() {
			count++
		}
	})
	return count
}

// ActiveReaders returns the number of read operations that currently pin a snapshot.
// The caller must hold the writer's exclusive lock.
func (index *Index) ActiveReaders() int64 {
	var readers int64
	index.cleanMu.Lock()
	defer index.cleanReleased()
	defer index.cleanMu.Unlock()
	for s := index.oldest.Load(); s != nil; s = s.newer {
		if s != index.newest.Load() {
			readers += max(s.reads.remaining.Load(), 1)
		} else if s.reads.pinned() {
			readers++
		}
	}
	return readers
}
