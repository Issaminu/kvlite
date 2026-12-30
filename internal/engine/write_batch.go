package engine

import (
	"runtime"
	"sync"

	"github.com/Issaminu/kvlite/internal/btree"
	"github.com/Issaminu/kvlite/internal/freelist"
	"github.com/Issaminu/kvlite/internal/page"
)

const (
	// defaultWriteBatchSize is the default callback limit for one durable commit.
	defaultWriteBatchSize = 100
)

// writeCallbackResultChannels reuses empty result channels after each follower callback completes.
var writeCallbackResultChannels = sync.Pool{
	New: func() any {
		return make(chan writeResult, 1)
	},
}

var writeRequestPool = sync.Pool{
	New: func() any {
		return &writeRequest{
			result: make(chan writeResult, 1),
			lead:   make(chan struct{}, 1),
		}
	},
}

type writeRequest struct {
	transaction func(*Tx) error
	managed     bool             // transaction runs no caller code, so it cannot call runtime.Goexit
	result      chan writeResult // receives the final result after the batch commits
	lead        chan struct{}    // signaled by an earlier leader to promote this caller to lead the next batch
}

type writeResult struct {
	err        error
	panicValue any
	panicked   bool
	goexited   bool
	// dependsOnCommit is true when the callback changed the batch or ran after a pending change that it could observe. A failed batch commit replaces the result of that callback, including an error that it returned, because the result can depend on that change.
	dependsOnCommit bool
}

// writeBatchState is the last state produced by successful callbacks in one batch. It stays private until the WAL commit succeeds.
type writeBatchState struct {
	meta       *page.Meta
	dirty      map[page.ID]*btree.MutableNode
	allocation *freelist.Changes
	metaDirty  bool
	tree       btree.Tree
}

// submitDurableUpdate runs transaction in a group commit and waits for its result.
// The first caller with no active leader leads the batch on its own goroutine; other callers wait in writeBatchQueue.
// It forwards a callback panic or runtime.Goexit to the caller.
// managed is true when transaction runs no caller code.
func (db *DB) submitDurableUpdate(transaction func(*Tx) error, managed bool) error {
	request := writeRequestPool.Get().(*writeRequest)
	request.transaction, request.managed = transaction, managed

	db.writeBatchMu.Lock()
	db.writeBatchQueue = append(db.writeBatchQueue, request)
	isLeader := !db.hasWriteBatchLeader
	db.hasWriteBatchLeader = true
	db.writeBatchMu.Unlock()

	var result writeResult
	if isLeader {
		result = db.leadWriteBatch(request, false)
	} else {
		select {
		case result = <-request.result:
			// An active leader ran our callback and committed our batch.
		case <-request.lead:
			// The previous leader finished and promoted us to lead the next batch.
			result = db.leadWriteBatch(request, true)
		}
	}

	request.transaction = nil
	writeRequestPool.Put(request)
	if result.panicked {
		panic(result.panicValue)
	}
	if result.goexited {
		runtime.Goexit()
	}
	return result.err
}

// leadWriteBatch drains waiting requests into one batch, runs and commits them, and passes leadership if more arrived.
func (db *DB) leadWriteBatch(own *writeRequest, promoted bool) writeResult {
	db.operationMu.Lock()
	var requests []*writeRequest
	db.writeBatchMu.Lock()
	moveQueuedRequests(&db.writeBatchQueue, &requests, db.options.MaxWriteBatchSize)
	db.writeBatchMu.Unlock()
	// is there is any sign a second writer that also exists?
	allowYield := promoted || db.lastWriteBatchShared
	needsCheckpoint := db.runWriteBatch(requests, allowYield)
	if needsCheckpoint {
		// The WAL commit is complete, so callers do not wait for main-file maintenance.
		// Keeping operationMu serializes later writes after the checkpoint, and activeOperations ensures Close waits for it.
		db.activeOperations.Add(1)
		go db.runBatchCheckpoint()
	} else {
		db.operationMu.Unlock()
	}
	db.passLeadership()
	return <-own.result
}

// runBatchCheckpoint runs the checkpoint requested by a group commit and releases operationMu when done.
func (db *DB) runBatchCheckpoint() {
	defer db.endOperation()
	defer db.operationMu.Unlock()
	if db.checkpointWAL() == nil {
		_ = db.wal.SyncTruncate()
	}
}

// passLeadership promotes the front waiting caller to lead the next batch, or clears hasWriteBatchLeader if the queue is empty.
func (db *DB) passLeadership() {
	db.writeBatchMu.Lock()
	defer db.writeBatchMu.Unlock()
	if len(db.writeBatchQueue) == 0 {
		db.hasWriteBatchLeader = false
		return
	}
	db.writeBatchQueue[0].lead <- struct{}{}
}

// moveQueuedRequests moves waiting requests from src into dst until dst reaches limit.
// The caller must hold the lock guarding src.
func moveQueuedRequests(src, dst *[]*writeRequest, limit int) {
	queue := *src
	count := min(len(queue), limit-len(*dst))
	if count <= 0 {
		return
	}
	*dst = append(*dst, queue[:count]...)
	remaining := copy(queue, queue[count:])
	clear(queue[remaining:])
	*src = queue[:remaining]
}

// runWriteBatch runs callbacks in request order and commits their combined changes as one WAL transaction. The caller must hold operationMu.
// When allowYield is true and the queue is empty before a real sync, it yields once via runtime.Gosched() so concurrent writers can join.
func (db *DB) runWriteBatch(requests []*writeRequest, allowYield bool) bool {
	if err := db.writeFailure(); err != nil {
		// Requests that waited behind a failed commit must not run on the stopped handle.
		for _, request := range requests {
			request.result <- writeResult{err: err}
		}
		return false
	}
	state := writeBatchState{meta: db.index.NewestSnapshot().Meta}
	// A single caller makes batches of one request, so the first result needs no heap storage.
	var firstResult [1]writeResult
	results := firstResult[:0]
	hasPendingWrites := false

	for index := 0; index < len(requests); index++ {
		request := requests[index]
		// Create the Tx only after earlier requests finish so it starts from their successful state. Keeping it separate also lets a failed callback discard only its own changes.
		tx := newWriteTx(db, state)
		if !hasPendingWrites {
			// No earlier callback changed state, so the batch tree has no parent links yet.
			tx.tree.UseParentStorage(db.spareParents)
			db.spareParents = nil
		}
		var result writeResult
		if request.managed {
			// The start of a goroutine and the wait for it can take longer than the callback.
			result = callWriteCallback(request.transaction, tx)
		} else {
			result = executeWriteCallback(request.transaction, tx)
		}
		tx.releaseSpentImages()
		if result.err != nil || result.panicked || result.goexited {
			// A failed callback discards its own changes. Its error can still depend on pending changes from earlier callbacks.
			result.dependsOnCommit = hasPendingWrites
			results = append(results, result)
			tx.keepSpareMaps()
		} else {
			transactionChangedState := len(tx.store.dirty) > 0 || tx.metaDirty || (tx.allocationOwned && tx.allocation.Changed())
			result.dependsOnCommit = hasPendingWrites || transactionChangedState
			results = append(results, result)
			if !transactionChangedState {
				tx.keepSpareMaps()
			} else {
				state.tree = tx.tree
				state.meta = tx.meta
				state.allocation = tx.allocation
				state.metaDirty = state.metaDirty || tx.metaDirty
				if state.dirty == nil {
					// The first callback that changes state gives its dirty map to the batch, so the batch copies nothing.
					state.dirty, tx.store.dirty = tx.store.dirty, nil
				} else {
					db.mergeCallbackNodes(state.dirty, tx.store.dirty)
					tx.keepSpareDirty()
				}
				hasPendingWrites = true
			}
		}
		if index+1 == len(requests) {
			// Admit queued requests before this batch commits.
			db.writeBatchMu.Lock()
			moveQueuedRequests(&db.writeBatchQueue, &requests, db.options.MaxWriteBatchSize)
			db.writeBatchMu.Unlock()
			if index+1 == len(requests) && allowYield && hasPendingWrites && len(requests) < db.options.MaxWriteBatchSize {
				allowYield = false
				runtime.Gosched()
				db.writeBatchMu.Lock()
				moveQueuedRequests(&db.writeBatchQueue, &requests, db.options.MaxWriteBatchSize)
				db.writeBatchMu.Unlock()
			}
		}
	}
	db.lastWriteBatchShared = len(requests) > 1

	var commitErr error
	needsCheckpoint := false
	if hasPendingWrites {
		// Callbacks have finished, so commit owns preparation and publication of their combined state.
		commitTx := newCommitTx(db, state)
		needsCheckpoint, commitErr = commitTx.commit()
		// The commit no longer reads the batch maps, so the next write transaction can use them.
		commitTx.keepSpareDirty()
		if parents := state.tree.ReleaseParentStorage(); parents != nil && len(parents) <= maxSpareMapEntries {
			clear(parents)
			db.spareParents = parents
		}
	}

	for index, request := range requests {
		result := results[index]
		// A panic or Goexit continues unchanged. It is a failure, not a result that a caller can trust.
		if commitErr != nil && result.dependsOnCommit && !result.panicked && !result.goexited {
			result.err = commitErr
		}
		request.result <- result
	}
	return needsCheckpoint && commitErr == nil
}

// mergeCallbackNodes moves the changed nodes of a successful callback into the nodes of its batch.
// A callback copies a node of an earlier callback before it changes the node, so a failed callback changes nothing in the batch.
// After the merge, only the copy is in the batch, and the callback returned, so no caller holds bytes of the earlier node.
// The page buffer of the earlier node then goes back to the pool, and the next callback copies its nodes into pooled buffers.
// Without this, each callback of a batch gets new storage for each node that it changes.
func (db *DB) mergeCallbackNodes(batch, callback map[page.ID]*btree.MutableNode) {
	pageSize := db.index.NewestSnapshot().Meta.PageSize()
	for id, node := range callback {
		if earlier, ok := batch[id]; ok {
			if buffer := earlier.ReplacedPageBuffer(node, pageSize); buffer != nil {
				db.returnImageBuffer(buffer)
			}
		}
		batch[id] = node
	}
}

// executeWriteCallback runs a follower transaction without allowing runtime.Goexit to stop the batch leader.
func executeWriteCallback(transaction func(*Tx) error, tx *Tx) writeResult {
	// A separate goroutine lets the leader detect runtime.Goexit and forward it to the caller without losing the leader.
	resultReady := writeCallbackResultChannels.Get().(chan writeResult)
	go func() {
		callbackReturned := false
		var result writeResult
		defer func() {
			if !callbackReturned {
				result = writeResult{goexited: true}
			}
			resultReady <- result
		}()

		result = callWriteCallback(transaction, tx)
		callbackReturned = true
	}()

	result := <-resultReady
	writeCallbackResultChannels.Put(resultReady)
	return result
}

// callWriteCallback closes tx after transaction returns or panics. It converts a panic into a writeResult so the original Update caller can continue it.
func callWriteCallback(transaction func(*Tx) error, tx *Tx) (result writeResult) {
	returned := false
	defer func() {
		tx.closed = true
		if !returned {
			result.panicked = true
			result.panicValue = recover()
		}
	}()

	result.err = transaction(tx)
	// A callback can ignore a failed write and return nil. The half-changed transaction must not commit.
	if result.err == nil {
		result.err = tx.failure
	}
	returned = true
	return result
}
