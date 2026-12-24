package kvlite

import (
	"os"

	"github.com/Issaminu/kvlite/internal/blackout/disk"
	"github.com/Issaminu/kvlite/internal/engine"
	"github.com/Issaminu/kvlite/internal/fileio"
)

// This file exports internals to the Blackout simulation test in blackout_test.go.
// Go compiles it only for tests, so KVLite's public API does not change.

type blackoutDiskFS struct{ *disk.FS }

func (fsys blackoutDiskFS) OpenFile(name string, flag int, perm os.FileMode) (fileio.File, error) {
	file, err := fsys.FS.OpenFile(name, flag, perm)
	if err != nil {
		return nil, err
	}
	return file, nil
}

func (fsys blackoutDiskFS) CreateTemp(dir, pattern string) (fileio.File, string, error) {
	file, name, err := fsys.FS.CreateTemp(dir, pattern)
	if err != nil {
		return nil, "", err
	}
	return file, name, nil
}

// BlackoutOpen opens the database at path through fsys.
// A new file uses mode and pageSize, so each run selects them.
func BlackoutOpen(path string, mode os.FileMode, options *Options, fsys *disk.FS, pageSize int) (*DB, error) {
	core, err := engine.OpenWithFS(path, mode, toEngineOptions(options), blackoutDiskFS{fsys}, pageSize)
	if err != nil {
		return nil, err
	}
	return &DB{core: core}, nil
}

// BlackoutCheckpoint copies the committed WAL pages into the main file now.
func BlackoutCheckpoint(db *DB) error { return db.core.BlackoutCheckpoint() }

// BlackoutCheckPages walks every tree page and compares the walk with the allocation bitmap.
func BlackoutCheckPages(db *DB) error { return db.core.BlackoutCheckPages() }

// BlackoutBucketNames returns the names of the top-level buckets in key order.
func BlackoutBucketNames(db *DB) ([]string, error) { return db.core.BlackoutBucketNames() }

// BlackoutCheckpointCount returns the number of checkpoints that db completed.
func BlackoutCheckpointCount(db *DB) uint64 { return db.core.BlackoutCheckpointCount() }

// BlackoutAbandon drops db without Close, as a crashed process does.
func BlackoutAbandon(db *DB) { db.core.BlackoutAbandon() }

// BlackoutQuiesce waits until any active write batch and its checkpoint finish.
func BlackoutQuiesce(db *DB) { db.core.BlackoutQuiesce() }

// BlackoutBatchResult is the result of one callback of [BlackoutBatch].
type BlackoutBatchResult struct {
	Err        error
	Panicked   bool
	PanicValue any
	Goexited   bool
}

// BlackoutBatch runs the callbacks as one SyncFull batch through the batch executor, in order.
func BlackoutBatch(db *DB, callbacks []func(*Tx) error) []BlackoutBatchResult {
	wrapped := make([]func(*engine.Tx) error, len(callbacks))
	for i, cb := range callbacks {
		callback := cb
		wrapped[i] = func(raw *engine.Tx) error {
			tx := Tx{core: raw}
			return callback(&tx)
		}
	}
	rawResults := db.core.BlackoutBatch(wrapped)
	results := make([]BlackoutBatchResult, len(rawResults))
	for i, r := range rawResults {
		results[i] = BlackoutBatchResult(r)
	}
	return results
}

// BlackoutDataPageChecksums reports whether db checks data-page checksums now.
func BlackoutDataPageChecksums(db *DB) bool { return db.core.BlackoutDataPageChecksums() }
