package blackout

import (
	"errors"
	"os"
	"time"

	"github.com/Issaminu/kvlite/internal/blackout/disk"
)

// DefaultMaxKeySize is the default maximum key length in bytes when [Target.MaxKeySize] is zero.
const DefaultMaxKeySize = 32768

// Sync controls storage synchronization for file database writes, checkpoints, and backups.
type Sync uint8

const (
	// SyncDefault selects the engine's default sync mode (full durability).
	SyncDefault Sync = iota
	// SyncFull waits for each non-empty write transaction to reach storage before Update returns.
	SyncFull
	// SyncNormal waits until a checkpoint or Close to synchronize the WAL.
	SyncNormal
	// SyncNone uses the WAL without automatic storage synchronization.
	SyncNone
)

// Options configures [Target.Open].
type Options struct {
	ReadOnly                 bool
	DataPageChecksums        bool
	LockTimeout              time.Duration
	Synchronous              Sync
	MaxWriteBatchSize        int
	CheckpointThresholdBytes uint64
}

// DBStats holds the storage state and cumulative write counters checked by Blackout.
type DBStats struct {
	PageSize                 int
	DataSize                 int64
	FileSize                 int64
	WALSize                  int64
	WALPageCount             int
	CheckpointThresholdBytes uint64
	WALBytesWritten          uint64
	WALCommitCount           uint64
	CheckpointCount          uint64
	CheckpointFailureCount   uint64
	PagesReused              uint64
	PagesRetired             uint64
	TailPagesReclaimed       uint64
}

// BucketStats holds the entry and bucket counts checked by Blackout.
type BucketStats struct {
	KeyN    int
	BucketN int
}

// DB is the database handle interface exercised by Blackout.
type DB interface {
	Path() string
	Close() error
	View(fn func(Tx) error) error
	Update(fn func(Tx) error) error
	Get(bucket, key []byte) ([]byte, error)
	Put(bucket, key, value []byte) error
	Delete(bucket, key []byte) error
	DeleteBucket(bucket []byte) error
	Backup(path string) error
	Stats() (DBStats, error)
}

// Tx is the transaction interface exercised by Blackout.
type Tx interface {
	Writable() bool
	Bucket(name []byte) (Bucket, error)
	CreateBucket(name []byte) (Bucket, error)
	DeleteBucket(name []byte) error
}

// Bucket is the bucket interface exercised by Blackout.
type Bucket interface {
	Bucket(name []byte) (Bucket, error)
	CreateBucket(name []byte) (Bucket, error)
	DeleteBucket(name []byte) error
	Get(key []byte) ([]byte, error)
	Put(key, value []byte) error
	Delete(key []byte) error
	DeleteBatch(keys [][]byte) error
	Cursor() (Cursor, error)
	ScanRange(start, end []byte, fn func(key, value []byte) error) error
	ScanPrefix(prefix []byte, fn func(key, value []byte) error) error
	ScanReverse(fn func(key, value []byte) error) error
	Stats() (BucketStats, error)
}

// Cursor is the cursor interface exercised by Blackout.
type Cursor interface {
	First() (key, value []byte, err error)
	Last() (key, value []byte, err error)
	Seek(key []byte) (foundKey, value []byte, err error)
	Next() (key, value []byte, err error)
	Prev() (key, value []byte, err error)
}

// Default sentinel errors used when a field of [Target.Errors] is nil.
var (
	ErrBucketExists         = errors.New("bucket already exists")
	ErrBucketNameRequired   = errors.New("bucket name is required")
	ErrBucketNotFound       = errors.New("bucket not found")
	ErrChecksum             = errors.New("checksum mismatch")
	ErrCursorInvalidated    = errors.New("cursor invalidated")
	ErrDatabaseNotOpen      = errors.New("database is not open")
	ErrDatabaseReadOnly     = errors.New("database is read-only")
	ErrDatabaseWriteFailed  = errors.New("database write failed")
	ErrIncompatibleValue    = errors.New("incompatible value")
	ErrInvalid              = errors.New("invalid")
	ErrKeyNotFound          = errors.New("key not found")
	ErrKeyRequired          = errors.New("key is required")
	ErrKeyTooLarge          = errors.New("key is too large")
	ErrPathRequired         = errors.New("path is required")
	ErrScanCallbackRequired = errors.New("scan callback is required")
	ErrTxClosed             = errors.New("transaction is closed")
	ErrTxNotWritable        = errors.New("transaction is not writable")
	ErrWALWriteFailed       = errors.New("WAL write failed")
)

// Errors holds the sentinel errors that the target database returns.
// Any nil field defaults to the corresponding package-level Err* sentinel.
type Errors struct {
	BucketExists         error
	BucketNameRequired   error
	BucketNotFound       error
	Checksum             error
	CursorInvalidated    error
	DatabaseNotOpen      error
	DatabaseReadOnly     error
	DatabaseWriteFailed  error
	IncompatibleValue    error
	Invalid              error
	KeyNotFound          error
	KeyRequired          error
	KeyTooLarge          error
	PathRequired         error
	ScanCallbackRequired error
	TxClosed             error
	TxNotWritable        error
	WALWriteFailed       error
}

func (e Errors) withDefaults() Errors {
	pick := func(v, def error) error {
		if v != nil {
			return v
		}
		return def
	}
	return Errors{
		BucketExists:         pick(e.BucketExists, ErrBucketExists),
		BucketNameRequired:   pick(e.BucketNameRequired, ErrBucketNameRequired),
		BucketNotFound:       pick(e.BucketNotFound, ErrBucketNotFound),
		Checksum:             pick(e.Checksum, ErrChecksum),
		CursorInvalidated:    pick(e.CursorInvalidated, ErrCursorInvalidated),
		DatabaseNotOpen:      pick(e.DatabaseNotOpen, ErrDatabaseNotOpen),
		DatabaseReadOnly:     pick(e.DatabaseReadOnly, ErrDatabaseReadOnly),
		DatabaseWriteFailed:  pick(e.DatabaseWriteFailed, ErrDatabaseWriteFailed),
		IncompatibleValue:    pick(e.IncompatibleValue, ErrIncompatibleValue),
		Invalid:              pick(e.Invalid, ErrInvalid),
		KeyNotFound:          pick(e.KeyNotFound, ErrKeyNotFound),
		KeyRequired:          pick(e.KeyRequired, ErrKeyRequired),
		KeyTooLarge:          pick(e.KeyTooLarge, ErrKeyTooLarge),
		PathRequired:         pick(e.PathRequired, ErrPathRequired),
		ScanCallbackRequired: pick(e.ScanCallbackRequired, ErrScanCallbackRequired),
		TxClosed:             pick(e.TxClosed, ErrTxClosed),
		TxNotWritable:        pick(e.TxNotWritable, ErrTxNotWritable),
		WALWriteFailed:       pick(e.WALWriteFailed, ErrWALWriteFailed),
	}
}

// Target connects Blackout to the database engine under test.
type Target struct {
	// Open opens the database at path through fsys. A new file uses mode and pageSize.
	Open func(path string, mode os.FileMode, options *Options, fsys *disk.FS, pageSize int) (DB, error)
	// OpenMemory opens an in-memory database for the differential check.
	// When nil, the differential check is skipped.
	OpenMemory func() DB
	// Checkpoint copies the committed WAL pages into the main file now.
	Checkpoint func(db DB) error
	// CheckPages walks every tree page and requires that each reachable page is allocated once and that each allocated page is reachable.
	// It reads without the node cache, so it does not change what later operations read.
	CheckPages func(db DB) error
	// BucketNames returns the names of all top-level buckets in key order, read without the node cache.
	BucketNames func(db DB) ([]string, error)
	// CheckpointCount returns the number of checkpoints that this handle completed.
	CheckpointCount func(db DB) uint64
	// Abandon drops a handle without Close, as a crashed process does, and stops its write worker.
	Abandon func(db DB)
	// Quiesce waits until the write worker finishes its current batch, including the checkpoint after it.
	Quiesce func(db DB)
	// Batch runs the callbacks as one SyncFull WAL commit through the batch executor, in order, and returns one result for each callback.
	Batch func(db DB, callbacks []func(Tx) error) []BatchResult
	// DataPageChecksums reports whether db checks data-page checksums now.
	DataPageChecksums func(db DB) bool
	// MaxKeySize is the largest key length in bytes that the target accepts.
	// Zero defaults to [DefaultMaxKeySize].
	MaxKeySize int
	// BackupTempPrefix is the filename prefix of temporary backup files to clean up after crashes.
	BackupTempPrefix string
	// Errors holds the target's sentinel errors. Nil fields fall back to package defaults.
	Errors Errors
}

func (t Target) normalized() Target {
	if t.MaxKeySize <= 0 {
		t.MaxKeySize = DefaultMaxKeySize
	}
	t.Errors = t.Errors.withDefaults()
	return t
}
