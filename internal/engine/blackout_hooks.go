package engine

import (
	"fmt"
	"os"
	"slices"

	"github.com/Issaminu/kvlite/internal/btree"
	"github.com/Issaminu/kvlite/internal/fileio"
	"github.com/Issaminu/kvlite/internal/freelist"
	"github.com/Issaminu/kvlite/internal/page"
)

// GroupsCommits reports whether Update calls share group commits: a file database in [SyncFull] mode.
func (db *DB) GroupsCommits() bool {
	return db.groupsCommits()
}

// UpdateNow runs a write transaction directly without group-commit queueing so non-escaping closures stay on the stack.
func (db *DB) UpdateNow(transaction func(tx *Tx) error) error {
	return db.updateNow(transaction)
}

// InitCursor initializes dst as a cursor for bucket without allocating a separate Cursor struct.
func (bucket *Bucket) InitCursor(dst *Cursor) error {
	if err := bucket.liveError(); err != nil {
		return err
	}
	*dst = Cursor{
		bucket:        bucket,
		treeCursor:    btree.NewCursor(bucket.tx.nodeReader(), bucket.rootPageID),
		bucketVersion: bucket.treeVersion,
	}
	return nil
}

// OpenWithFS opens path through fsys using pageSize for a new file (zero selects the OS page size).
// Used by the Blackout simulation harness.
func OpenWithFS(path string, mode os.FileMode, options *Options, fsys fileio.FS, pageSize int) (*DB, error) {
	if options == nil {
		return open(path, mode, nil, fsys)
	}
	withPageSize := *options
	withPageSize.pageSize = int64(pageSize)
	return open(path, mode, &withPageSize, fsys)
}

// BlackoutCheckpoint copies committed WAL pages into the main file now.
func (db *DB) BlackoutCheckpoint() error {
	db.operationMu.Lock()
	defer db.operationMu.Unlock()
	return db.checkpointWAL()
}

// BlackoutCheckPages walks every reachable tree page and compares it against the allocation bitmap.
func (db *DB) BlackoutCheckPages() error {
	db.operationMu.Lock()
	defer db.operationMu.Unlock()
	s := db.index.NewestSnapshot()
	if s == nil || s.Allocation == nil || s.Meta == nil {
		return ErrInvalid
	}
	visited := make(map[page.ID]struct{})
	pending := []page.ID{s.Meta.Root()}
	pageSize := s.Meta.PageSize()
	for len(pending) > 0 {
		last := len(pending) - 1
		pageID := pending[last]
		pending = pending[:last]
		if _, exists := visited[pageID]; exists {
			return fmt.Errorf("tree page %d has more than one owner: %w", pageID, ErrInvalid)
		}
		if !s.Allocation.Allocated(pageID) {
			return fmt.Errorf("allocation bitmap marks reachable page %d free: %w", pageID, ErrInvalid)
		}
		visited[pageID] = struct{}{}

		node, err := db.checkNode(pageID)
		if err != nil {
			return err
		}
		if err := node.VisitReferences(pageSize, func(ref page.ID) error {
			pending = append(pending, ref)
			return nil
		}, func(cont page.ID) error {
			if _, exists := visited[cont]; exists {
				return fmt.Errorf("continuation page %d has more than one owner: %w", cont, ErrInvalid)
			}
			if !s.Allocation.Allocated(cont) {
				return fmt.Errorf("reachable continuation page %d is free: %w", cont, ErrInvalid)
			}
			visited[cont] = struct{}{}
			return nil
		}); err != nil {
			return err
		}
	}

	allocatedPages := s.Allocation.AllocatedPageCount()
	reservedPages := uint64(2 + s.Allocation.SegmentCount())
	if allocatedPages < reservedPages {
		return fmt.Errorf("allocation bitmap marks %d pages used, want at least %d: %w", allocatedPages, reservedPages, ErrInvalid)
	}
	if uint64(len(visited)) == allocatedPages-reservedPages {
		return nil
	}
	for pageID := freelist.FirstTreePageID; pageID <= s.Meta.LastPage(); pageID++ {
		if !s.Allocation.Allocated(pageID) || s.Allocation.IsSegmentPage(pageID) {
			continue
		}
		if _, reachable := visited[pageID]; !reachable {
			return fmt.Errorf("allocated tree page %d has no owner: %w", pageID, ErrInvalid)
		}
	}
	return fmt.Errorf("allocation bitmap count %d differs from reachable pages %d: %w", allocatedPages-reservedPages, len(visited), ErrInvalid)
}

// BlackoutBucketNames returns the names of the top-level buckets in key order.
func (db *DB) BlackoutBucketNames() ([]string, error) {
	db.operationMu.Lock()
	defer db.operationMu.Unlock()
	var names []string
	pending := []page.ID{db.index.NewestSnapshot().Meta.Root()}
	for len(pending) > 0 {
		pageID := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		node, err := db.checkNode(pageID)
		if err != nil {
			return nil, err
		}
		if !node.IsLeaf() {
			for index := 0; index <= node.EntryCount(); index++ {
				pending = append(pending, node.ChildAt(index))
			}
			continue
		}
		for index := range node.EntryCount() {
			names = append(names, string(node.EntryAt(index).Key()))
		}
	}
	slices.Sort(names)
	return names, nil
}

// BlackoutCheckpointCount returns the number of checkpoints that db completed.
func (db *DB) BlackoutCheckpointCount() uint64 {
	db.operationMu.RLock()
	defer db.operationMu.RUnlock()
	return db.wal.Stats().CheckpointCount
}

// BlackoutAbandon drops db without Close, as a crashed process does.
func (db *DB) BlackoutAbandon() {
	db.lifecycleMu.Lock()
	db.closed.Store(true)
	db.lifecycleMu.Unlock()
	db.operationMu.Lock()
	_ = db.main.UnmapAll()
	db.main.ClearMapping()
	db.operationMu.Unlock()
}

// BlackoutQuiesce waits until any active write batch and its checkpoint finish.
func (db *DB) BlackoutQuiesce() {
	db.operationMu.Lock()
	defer db.operationMu.Unlock()
}

// BlackoutBatchResult is the result of one callback in [DB.BlackoutBatch].
type BlackoutBatchResult struct {
	Err        error
	Panicked   bool
	PanicValue any
	Goexited   bool
}

// BlackoutBatch runs callbacks as one SyncFull batch through the batch executor, in order.
func (db *DB) BlackoutBatch(callbacks []func(*Tx) error) []BlackoutBatchResult {
	results := make([]BlackoutBatchResult, len(callbacks))
	if err := db.beginOperation(); err != nil {
		for index := range results {
			results[index].Err = err
		}
		return results
	}
	defer db.endOperation()
	requests := make([]*writeRequest, len(callbacks))
	for index, callback := range callbacks {
		requests[index] = &writeRequest{transaction: callback, result: make(chan writeResult, 1)}
	}
	db.operationMu.Lock()
	db.runWriteBatch(requests, false)
	db.operationMu.Unlock()
	for index, request := range requests {
		result := <-request.result
		results[index] = BlackoutBatchResult{Err: result.err, Panicked: result.panicked, PanicValue: result.panicValue, Goexited: result.goexited}
	}
	return results
}

// BlackoutDataPageChecksums reports whether db checks data-page checksums now.
func (db *DB) BlackoutDataPageChecksums() bool {
	db.operationMu.RLock()
	defer db.operationMu.RUnlock()
	return db.index.NewestSnapshot().Meta.DataPageChecksums()
}
