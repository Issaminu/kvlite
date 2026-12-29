package mvcc

import (
	"fmt"
	"math"
	"math/rand/v2"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/Issaminu/kvlite/internal/page"
	"github.com/Issaminu/kvlite/internal/wal"
)

func indexPage(pageID page.ID, txid wal.TxID) wal.CommittedPage {
	return wal.CommittedPage{Header: wal.RecordHeader{Type: wal.RecordTypeMeta, PageID: pageID, TxID: txid}, Payload: fmt.Append(nil, txid)}
}

func chainTxIDs(index *Index, pageID page.ID) []wal.TxID {
	var txids []wal.TxID
	for version := index.newestVersion(pageID); version != nil; version = version.older.Load() {
		txids = append(txids, version.TxID())
	}
	return txids
}

// liveTxIDs returns the transaction IDs of the live snapshots, oldest first.
func liveTxIDs(index *Index) []wal.TxID {
	var txids []wal.TxID
	for s := index.oldest.Load(); s != nil; s = s.newer {
		txids = append(txids, s.TxID)
	}
	return txids
}

// modelVersion is one version in the model of TestIndexCleanUp_MatchesModel.
type modelVersion struct {
	txid    wal.TxID
	deleted bool
}

// TestIndexCleanUp_MatchesModel runs random commits, pins, unpins, and checkpoint drops on one goroutine.
// After each step, each chain must hold its newest version and exactly the older versions that a live snapshot reads.
func TestIndexCleanUp_MatchesModel(t *testing.T) {
	for seed := range uint64(300) {
		random := rand.New(rand.NewPCG(seed, 7))
		var index Index
		const pages = 12
		model := make([][]modelVersion, pages) // newest first; never loses a version that a live snapshot reads
		type modelPin struct {
			pin  ReadPin
			txid wal.TxID
		}
		var pins []modelPin
		txid := wal.TxID(0)
		commit := func() {
			txid++
			retired := map[page.ID]struct{}{}
			var changed []wal.CommittedPage
			for pageID := range pages {
				switch random.IntN(4) {
				case 0:
					changed = append(changed, indexPage(page.ID(pageID), txid))
					model[pageID] = slices.Insert(model[pageID], 0, modelVersion{txid: txid})
				case 1:
					if len(model[pageID]) != 0 && !model[pageID][0].deleted {
						retired[page.ID(pageID)] = struct{}{}
						model[pageID] = slices.Insert(model[pageID], 0, modelVersion{txid: txid, deleted: true})
					}
				}
			}
			index.PublishCommit(txid, changed, retired)
			index.PublishSnapshot(&Snapshot{TxID: txid})
		}
		live := func() []wal.TxID {
			txids := []wal.TxID{txid}
			for _, pin := range pins {
				txids = append(txids, pin.txid)
			}
			slices.Sort(txids)
			return slices.Compact(txids)
		}
		check := func(step int, what string) {
			t.Helper()
			liveNow := live()
			if got := liveTxIDs(&index); !slices.Equal(got, liveNow) {
				t.Fatalf("seed %d step %d (%s): live snapshots %v, want %v", seed, step, what, got, liveNow)
			}
			if index.released.Load() != nil {
				t.Fatalf("seed %d step %d (%s): a released snapshot waits", seed, step, what)
			}
			held := 0
			for s := index.oldest.Load(); s != nil; s = s.newer {
				held += len(s.reads.held)
			}
			older := 0
			for pageID := range pages {
				var want []wal.TxID
				for position, version := range model[pageID] {
					if position == 0 {
						want = append(want, version.txid)
						continue
					}
					next := model[pageID][position-1].txid
					if slices.ContainsFunc(liveNow, func(s wal.TxID) bool { return version.txid <= s && s < next }) {
						want = append(want, version.txid)
						older++
					}
				}
				if got := chainTxIDs(&index, page.ID(pageID)); !slices.Equal(got, want) {
					t.Fatalf("seed %d step %d (%s): page %d chain %v, want %v (live %v, all %v)", seed, step, what, pageID, got, want, liveNow, model[pageID])
				}
				for _, s := range liveNow {
					var want *modelVersion
					for i := range model[pageID] {
						if model[pageID][i].txid <= s {
							want = &model[pageID][i]
							break
						}
					}
					got := index.Lookup(page.ID(pageID), s)
					if (got == nil) != (want == nil || want.deleted) || (got != nil && got.TxID() != want.txid) {
						t.Fatalf("seed %d step %d (%s): page %d snapshot %d reads %v, want %v", seed, step, what, pageID, s, got, want)
					}
				}
			}
			if held != older {
				t.Fatalf("seed %d step %d (%s): snapshots hold %d versions, chains keep %d older versions", seed, step, what, held, older)
			}
		}
		commit()
		for step := range 400 {
			what := ""
			switch choice := random.IntN(10); {
			case choice < 4:
				what = "commit"
				commit()
			case choice < 6:
				what = "pin"
				pins = append(pins, modelPin{pin: index.PinNewest(), txid: txid})
			case choice < 9:
				what = "unpin"
				if len(pins) != 0 {
					i := random.IntN(len(pins))
					index.Unpin(pins[i].pin)
					pins = slices.Delete(pins, i, i+1)
				}
			default:
				what = "drop"
				// A checkpoint copies the versions visible to the oldest live snapshot and drops them from the index.
				maxTxID := live()[0]
				index.DropUpTo(maxTxID)
				for pageID := range pages {
					for i, version := range model[pageID] {
						if version.txid <= maxTxID {
							model[pageID] = model[pageID][:i]
							break
						}
					}
				}
				// The model reads a dropped page from the main file, so it only checks the pages that the index still has.
				for pageID := range pages {
					if len(model[pageID]) == 0 && index.newestVersion(page.ID(pageID)) != nil {
						t.Fatalf("seed %d step %d: page %d keeps a chain after the drop", seed, step, pageID)
					}
				}
			}
			check(step, what)
		}
	}
}

// TestIndexCleanUp_ConcurrentReads runs read operations against a writer that commits all the time.
// Transaction T changes page p when T is a multiple of p+1. So a snapshot knows the version of each page that it must read.
func TestIndexCleanUp_ConcurrentReads(t *testing.T) {
	var index Index
	const pages = 16
	const commits = 30000
	commit := func(txid wal.TxID) {
		var changed []wal.CommittedPage
		for pageID := range pages {
			if txid%wal.TxID(pageID+1) == 0 {
				changed = append(changed, indexPage(page.ID(pageID), txid))
			}
		}
		index.PublishCommit(txid, changed, nil)
		index.PublishSnapshot(&Snapshot{TxID: txid})
	}
	commit(1)
	var stop atomic.Bool
	var failure atomic.Pointer[string]
	var readers sync.WaitGroup
	var reads atomic.Int64
	for reader := range 8 {
		readers.Add(1)
		go func() {
			defer readers.Done()
			random := rand.New(rand.NewPCG(uint64(reader), 1))
			for !stop.Load() {
				pin := index.PinNewest()
				s := pin.Snapshot.TxID
				for range 1 + random.IntN(40) {
					pageID := random.IntN(pages)
					want := s / wal.TxID(pageID+1) * wal.TxID(pageID+1)
					version := index.Lookup(page.ID(pageID), s)
					if (version == nil) != (want == 0) || (version != nil && version.TxID() != want) {
						message := fmt.Sprintf("snapshot %d page %d: read %v, want transaction %d", s, pageID, version, want)
						failure.CompareAndSwap(nil, &message)
					}
				}
				index.Unpin(pin)
				reads.Add(1)
			}
		}()
	}
	for txid := wal.TxID(2); txid <= commits; txid++ {
		commit(txid)
	}
	stop.Store(true)
	readers.Wait()
	if message := failure.Load(); message != nil {
		t.Fatal(*message)
	}
	commit(commits + 1)
	if got := liveTxIDs(&index); !slices.Equal(got, []wal.TxID{commits + 1}) {
		t.Fatalf("live snapshots %v after the reads ended", got)
	}
	if count := index.VersionCount(); count != pages {
		t.Fatalf("the index keeps %d versions of %d pages after the reads ended", count, pages)
	}
	t.Logf("%d read operations", reads.Load())
}

// TestIndexCleanUp_ConcurrentReadsAndCheckpoints adds checkpoint drops to the concurrent reads, with short and long read operations on more goroutines than counters.
// The test keeps the transaction of the copied version of each page in mainFile, as a checkpoint keeps the image in the main file.
// A read that finds no version in the index must find its version there.
func TestIndexCleanUp_ConcurrentReadsAndCheckpoints(t *testing.T) {
	var index Index
	const pages = 16
	const commits = 40000
	var mainFile [pages]atomic.Uint64
	commit := func(txid wal.TxID) {
		var changed []wal.CommittedPage
		for pageID := range pages {
			if txid%wal.TxID(pageID+1) == 0 {
				changed = append(changed, indexPage(page.ID(pageID), txid))
			}
		}
		index.CheckpointCanCopy()
		index.PublishCommit(txid, changed, nil)
		index.PublishSnapshot(&Snapshot{TxID: txid})
	}
	checkpoint := func() {
		maxTxID := index.OldestLive().TxID
		for _, record := range index.CheckpointPages(maxTxID) {
			mainFile[record.Header.PageID].Store(uint64(record.Header.TxID))
		}
		index.DropUpTo(maxTxID)
		if maxTxID == index.NewestTxID() {
			index.Reset()
		}
	}
	commit(1)
	var stop atomic.Bool
	var failure atomic.Pointer[string]
	var readers sync.WaitGroup
	var reads atomic.Int64
	for reader := range 48 {
		readers.Add(1)
		go func() {
			defer readers.Done()
			random := rand.New(rand.NewPCG(uint64(reader), 1))
			for !stop.Load() {
				pin := index.PinNewest()
				s := pin.Snapshot.TxID
				rounds := 1 + random.IntN(8)
				if reader%8 == 0 {
					rounds = 2000 // a long read operation
				}
				for range rounds {
					pageID := random.IntN(pages)
					want := s / wal.TxID(pageID+1) * wal.TxID(pageID+1)
					got := wal.TxID(0)
					if version := index.Lookup(page.ID(pageID), s); version != nil {
						got = version.TxID()
					} else {
						got = wal.TxID(mainFile[pageID].Load())
					}
					if got != want {
						message := fmt.Sprintf("snapshot %d page %d: read transaction %d, want %d", s, pageID, got, want)
						failure.CompareAndSwap(nil, &message)
					}
				}
				index.Unpin(pin)
				reads.Add(1)
				// Let the writer run. Without this call, 48 busy readers take almost all processor time from the one writer.
				runtime.Gosched()
			}
		}()
	}
	for txid := wal.TxID(2); txid <= commits; txid++ {
		commit(txid)
		if txid%37 == 0 {
			checkpoint()
		}
	}
	stop.Store(true)
	readers.Wait()
	if message := failure.Load(); message != nil {
		t.Fatal(*message)
	}
	commit(commits + 1)
	if got := liveTxIDs(&index); !slices.Equal(got, []wal.TxID{commits + 1}) {
		t.Fatalf("live snapshots %v after the reads ended", got)
	}
	if older := index.VersionCount() - index.Len(); older != 0 {
		t.Fatalf("the index keeps %d older versions after the reads ended", older)
	}
	t.Logf("%d read operations", reads.Load())
}

// TestIndexRelease_WhileCleanMuIsHeld ends the last read of an old snapshot while the writer drains the unread images.
// The read cannot clean up at that moment, so the drain must do it. Otherwise the snapshot stays live, and Close waits for it without end.
func TestIndexRelease_WhileCleanMuIsHeld(t *testing.T) {
	var index Index
	commit := func(txid wal.TxID) {
		committed := indexPage(1, txid)
		committed.Pooled = true
		index.PublishCommit(txid, []wal.CommittedPage{committed}, nil)
		index.PublishSnapshot(&Snapshot{TxID: txid})
	}
	commit(1)
	commit(2) // Removes the image of transaction 1, so the drain below has one image.
	pin := index.PinNewest()
	commit(3)

	drained := 0
	index.DrainUnreadImages(func([]byte) {
		if drained == 0 {
			index.Unpin(pin)
		}
		drained++
	})
	if drained == 0 {
		t.Fatal("the drain had no image, so the test did not end a read during it")
	}
	if got := liveTxIDs(&index); !slices.Equal(got, []wal.TxID{3}) {
		t.Fatalf("live snapshots after the last read ended: got %v, want [3]", got)
	}
	if oldest := index.OldestRead(); oldest != math.MaxUint64 {
		t.Fatalf("transaction %d still looks pinned after its last read ended", oldest)
	}
}
