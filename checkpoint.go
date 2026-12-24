package kvlite

import (
	"errors"
	"fmt"
	"math"

	"github.com/Issaminu/kvlite/internal/fileio"
	"github.com/Issaminu/kvlite/internal/page"
	"github.com/Issaminu/kvlite/internal/wal"
)

// Checkpoint moves committed WAL data into the main database file and clears the WAL without closing the database.
// In [SyncFull] and [SyncNormal], it synchronizes the WAL and main file before clearing the WAL, regardless of the automatic checkpoint threshold.
// In [SyncNone], it moves the data without storage synchronization. In a memory database, it has no WAL changes to move and returns nil. Use [DB.Sync] to force storage synchronization in SyncNone.
//
// Checkpoint waits for active write callbacks. A WAL checkpoint blocks writes while it runs.
// Read operations and backups continue during a WAL checkpoint. A read operation or backup that started before the last commit keeps the page versions that it reads in the WAL, so the checkpoint is then partial.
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
	if db.memory {
		return nil
	}
	return db.checkpointWAL()
}

// checkpointWAL copies committed WAL pages into the main file.
// It copies only the page versions that every live snapshot can read, so read operations continue during the checkpoint.
// When an older snapshot holds back newer versions, the checkpoint is partial: the WAL keeps all records, and a later checkpoint continues.
// SyncFull and SyncNormal make the WAL and main file durable before WAL cleanup.
// SyncNone does not issue storage sync calls.
// A failed write or sync can be retried.
// Checkpoint failures are recorded for [DB.Stats], including WAL cleanup and mapping failures.
//
// The caller must hold the exclusive database operation lock.
func (db *DB) checkpointWAL() (err error) {
	defer func() {
		db.stats.LastCheckpointError = err
		if err != nil {
			db.stats.CheckpointFailureCount++
		}
	}()
	targetSize, err := db.logicalFileSize()
	if err != nil {
		return err
	}
	defer func() {
		// Every exit maps the file again in case a shrink detached the mapping or the file grew.
		mapErr := db.main.RefreshMapping(uint64(db.index.NewestTxID()))
		db.unmapReplacedMappings()
		err = errors.Join(err, mapErr)
	}()
	if db.index.Empty() {
		// A failed WAL truncate can leave the main file current and the index empty.
		// Retry that cleanup without discarding a restarted WAL file that succeeded.
		if err := db.wal.RetryTruncate(); err != nil {
			return err
		}
		return db.shrinkMainFile(targetSize, false, true)
	}
	maxTxID, err := db.copyVisible(db.index.NewestSnapshot().Meta, targetSize, false)
	if err != nil {
		// The index keeps every version, so readers do not read the pages that the copy changed.
		return err
	}
	// A partial checkpoint stopped at the oldest live snapshot, and that snapshot keeps the newer versions in the WAL.
	// Commits do not request a new checkpoint until that snapshot ends (see [index.checkpointedTxID]).
	_, finishErr := db.finishCheckpoint(maxTxID)
	return finishErr
}

// checkpointAll copies every committed version into the main file and then clears the WAL.
// It serves a database that no live snapshot reads, such as one that Open recovers or creates.
// meta is the committed metadata: its last page gives the file length, and it selects checksums for data pages.
// checkpointAll removes a free suffix before it syncs the main file and clears the WAL.
// A main-file write, truncate, or sync failure leaves the index and the WAL available for a later retry.
// A WAL truncate failure returns an error, but the main file then holds every committed page, so the index loses its versions.
func (db *DB) checkpointAll(meta *page.Meta) error {
	targetSize, err := fileSizeForMeta(meta)
	if err != nil {
		return err
	}
	maxTxID, err := db.copyVisible(meta, targetSize, true)
	if err != nil {
		return err
	}
	_, err = db.finishCheckpoint(maxTxID)
	return err
}

// copyVisible copies committed page versions up to maxTxID into the main file, keeping them in the index until [DB.finishCheckpoint].
// When copyAll is false, maxTxID stops at the oldest live snapshot; when true (Open / recovery), it copies up to the latest WAL commit.
// When the copy reaches the latest commit and targetSize >= 0, copyVisible truncates the main file to targetSize.
func (db *DB) copyVisible(meta *page.Meta, targetSize int64, copyAll bool) (wal.TxID, error) {
	latest := db.wal.LastTxID()
	if db.index.Empty() {
		return latest, nil
	}
	checksums := meta.DataPageChecksums()
	if pageSize := meta.PageSize(); pageSize <= 0 || (targetSize >= 0 && targetSize%pageSize != 0) {
		return 0, page.ErrInvalid
	}

	maxTxID := latest
	if !copyAll {
		maxTxID = min(db.index.OldestLive().TxID, latest)
	}
	records := db.index.CheckpointPages(maxTxID)
	if len(records) != 0 {
		// Mark that the main file changed so non-coherent mappings fall back to file reads.
		db.main.MarkWritten()
		db.mainFileSynced = false
	}
	// CopyPages also syncs the WAL when records is empty, so a following truncate never removes freed pages before their commit is durable.
	if err := db.wal.CopyPages(db.main.File, records, checksums); err != nil {
		return 0, err
	}

	if maxTxID == latest && targetSize >= 0 {
		if err := db.shrinkMainFile(targetSize, copyAll, false); err != nil {
			return 0, err
		}
	}
	if db.options.Synchronous != SyncNone {
		if err := fileio.SyncData(db.main.File); err != nil {
			return 0, err
		}
		db.mainFileSynced = true
	}
	return maxTxID, nil
}

// shrinkMainFile truncates the main file down to targetSize if it is larger, and validates it is not shorter.
// When copyAll is false, it first detaches all mappings; if an active reader holds one, it skips the truncate for a later checkpoint or Close.
func (db *DB) shrinkMainFile(targetSize int64, copyAll, syncAfter bool) error {
	info, err := db.main.File.Stat()
	if err != nil {
		return err
	}
	if info.Size() < targetSize {
		return page.ErrInvalid
	}
	if info.Size() == targetSize {
		return nil
	}
	if !copyAll && !db.detachMappingsForShrink() {
		return nil
	}
	db.mainFileSynced = false
	if err := db.main.File.Truncate(targetSize); err != nil {
		return err
	}
	if syncAfter && db.options.Synchronous != SyncNone {
		if err := fileio.SyncData(db.main.File); err != nil {
			return err
		}
		db.mainFileSynced = true
	}
	return nil
}

// finishCheckpoint removes from the index all versions up to maxTxID that [DB.copyVisible] just wrote to disk.
// When maxTxID is the last commit, the checkpoint is complete: finishCheckpoint clears the WAL, resets the index, and returns true.
// The WAL keeps every record until a complete checkpoint, so recovery never depends on main-file pages that a partial checkpoint wrote.
// A WAL truncate failure returns true with the error, because the main file then holds every committed page, so the index still loses its versions.
func (db *DB) finishCheckpoint(maxTxID wal.TxID) (bool, error) {
	if db.index.Empty() {
		return true, nil
	}
	db.index.DropUpTo(maxTxID)
	if maxTxID != db.wal.LastTxID() {
		return false, nil
	}
	err := db.wal.FinishCheckpoint()
	db.index.Reset()
	return true, err
}

// mainFileHasFreeTail reports whether the main file currently extends past the last allocated page.
func (db *DB) mainFileHasFreeTail() bool {
	targetSize, err := db.logicalFileSize()
	if err != nil {
		return false
	}
	info, err := db.main.File.Stat()
	if err != nil {
		return false
	}
	return info.Size() > targetSize
}

// logicalFileSize is the byte length through the last allocated page of the newest snapshot.
func (db *DB) logicalFileSize() (int64, error) {
	return fileSizeForMeta(db.index.NewestSnapshot().Meta)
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
