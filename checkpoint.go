package kvlite

import (
	"errors"
	"fmt"
	"math"

	"github.com/Issaminu/kvlite/internal/page"
)

// Checkpoint moves committed WAL data into the main database file and clears the WAL without closing the database.
// In [SyncFull] and [SyncNormal], it synchronizes the WAL and main file before clearing the WAL, regardless of the automatic checkpoint threshold.
// In [SyncNone], it moves the data without storage synchronization. In a memory database, it has no WAL changes to move and returns nil. Use [DB.Sync] to force storage synchronization in SyncNone.
//
// Checkpoint waits for active transaction callbacks. A WAL checkpoint also waits for active backups and blocks database operations while it runs.
// Do not call it from a View or Update callback. Writes that have not committed when checkpointing begins are not covered.
// A read-only handle returns [ErrDatabaseReadOnly], and a closed handle returns [ErrDatabaseNotOpen].
// A checkpoint error is returned and recorded in [DB.Stats]. Main-file write and sync failures can be retried; a WAL sync failure stops later data operations with [ErrWALWriteFailed].
func (db *DB) Checkpoint() error {
	if err := db.beginWriteOperation(); err != nil {
		return err
	}
	defer db.endOperation()
	db.operationMu.Lock()
	defer db.operationMu.Unlock()
	if err := db.writeFailure(); err != nil {
		return err
	}
	if db.memoryNodes != nil {
		return nil
	}
	for db.activeBackups > 0 {
		done := db.backupsDone
		db.operationMu.Unlock()
		<-done
		db.operationMu.Lock()
	}
	if err := db.writeFailure(); err != nil {
		return err
	}
	return db.checkpointWAL()
}

// checkpointWAL copies committed WAL pages into the main file.
// SyncFull and SyncNormal make the WAL and main file durable before WAL cleanup.
// SyncNone does not issue storage sync calls.
// The WAL removes its committed state only after the required steps succeed.
// A failed write or sync can be retried.
// Checkpoint failures are recorded for [DB.Stats], including WAL cleanup and mapping failures.
//
// The checkpoint refreshes the mapping before another operation can read it.
//
// The caller must hold the exclusive database operation lock.
func (db *storage) checkpointWAL() (err error) {
	return db.checkpointWALWithChecksums(db.meta.DataPageChecksums())
}

// checkpointWALWithChecksums selects data-page protection for this checkpoint.
// Checksum conversion uses true while the committed file mode remains disabled.
// The caller must hold the exclusive database operation lock.
func (db *storage) checkpointWALWithChecksums(enabled bool) (err error) {
	if db.activeBackups > 0 {
		return nil
	}
	defer func() {
		db.stats.LastCheckpointError = err
		if err != nil {
			db.stats.CheckpointFailureCount++
		}
	}()
	if db.wal.Stats().CommittedRecordCount == 0 {
		// A failed WAL truncate can leave the main file current and the overlay empty.
		// Retry that cleanup; Truncate does no file work when the WAL is already empty.
		return db.wal.Truncate()
	}
	targetSize, err := db.logicalFileSize()
	if err != nil {
		return err
	}
	// A mapping past the new end could become invalid after truncate.
	if int64(len(db.mappedFile)) > targetSize {
		if err := db.unmapMainFile(); err != nil {
			return err
		}
	}
	checkpointErr := db.wal.Checkpoint(db.file, targetSize, enabled)
	mapErr := db.refreshMainFileMapping()
	return errors.Join(checkpointErr, mapErr)
}

// logicalFileSize is the byte length through the last allocated page.
func (db *storage) logicalFileSize() (int64, error) {
	return fileSizeForMeta(db.meta)
}

// fileSizeForMeta returns the logical file size of private or committed metadata.
func fileSizeForMeta(meta *page.Meta) (int64, error) {
	pageSize := meta.PageSize()
	lastPage := uint64(meta.LastPage())
	if pageSize <= 0 || lastPage >= uint64(math.MaxInt64)/uint64(pageSize) {
		return 0, fmt.Errorf("calculate database file size: %w", page.ErrInvalid)
	}
	return int64(lastPage+1) * pageSize, nil
}
