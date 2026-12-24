package kvlite

import "github.com/Issaminu/kvlite/internal/engine"

const (
	MaxKeySize   = engine.MaxKeySize   // MaxKeySize is the largest key length in bytes. A longer key returns ErrKeyTooLarge.
	MaxValueSize = engine.MaxValueSize // MaxValueSize is the largest value length in bytes. A longer value returns ErrValueTooLarge.
)

var (
	ErrPathRequired         = engine.ErrPathRequired         // ErrPathRequired means Open or Backup received an empty path.
	ErrDatabaseNotOpen      = engine.ErrDatabaseNotOpen      // ErrDatabaseNotOpen means the DB is closed. Data operations and Checkpoint return it after Close.
	ErrDatabaseLocked       = engine.ErrDatabaseLocked       // ErrDatabaseLocked means Open did not acquire a conflicting database-file lock before the configured positive timeout expired.
	ErrInvalid              = engine.ErrInvalid              // ErrInvalid means that stored data is damaged or not valid, or that an argument such as an Options field is not valid.
	ErrVersionMismatch      = engine.ErrVersionMismatch      // ErrVersionMismatch means the database file or its write-ahead log uses a format version that this KVLite version cannot read.
	ErrChecksum             = engine.ErrChecksum             // ErrChecksum means stored bytes do not match their checksum. The data is damaged.
	ErrTxNotWritable        = engine.ErrTxNotWritable        // ErrTxNotWritable means a write was called in a read-only transaction, such as a DB.View callback.
	ErrTxClosed             = engine.ErrTxClosed             // ErrTxClosed means a Tx, Bucket, or Cursor was used after its transaction callback returned.
	ErrTxFailed             = engine.ErrTxFailed             // ErrTxFailed means a write in the transaction failed after it changed the transaction. Every later operation in that transaction returns it, and [DB.Update] discards the transaction even when its callback returns nil. The error also wraps the first failure.
	ErrDatabaseReadOnly     = engine.ErrDatabaseReadOnly     // ErrDatabaseReadOnly means a write or a change of settings was called on a DB that was opened with Options.ReadOnly.
	ErrBucketNotFound       = engine.ErrBucketNotFound       // ErrBucketNotFound means a bucket is absent or its handle was removed in the current transaction.
	ErrBucketExists         = engine.ErrBucketExists         // ErrBucketExists means CreateBucket received the name of a bucket that already exists.
	ErrBucketNameRequired   = engine.ErrBucketNameRequired   // ErrBucketNameRequired means a bucket operation received an empty bucket name.
	ErrKeyNotFound          = engine.ErrKeyNotFound          // ErrKeyNotFound means Get found no value for the key.
	ErrKeyRequired          = engine.ErrKeyRequired          // ErrKeyRequired means an operation received an empty key.
	ErrKeyTooLarge          = engine.ErrKeyTooLarge          // ErrKeyTooLarge means a key is longer than MaxKeySize.
	ErrValueTooLarge        = engine.ErrValueTooLarge        // ErrValueTooLarge means a value is longer than MaxValueSize.
	ErrIncompatibleValue    = engine.ErrIncompatibleValue    // ErrIncompatibleValue means a name belongs to the other kind of entry: a value operation found a nested bucket, or a bucket operation found a plain value.
	ErrCursorInvalidated    = engine.ErrCursorInvalidated    // ErrCursorInvalidated is returned when a bucket changes while one of its cursors is in use. Create a new cursor before traversal continues.
	ErrScanCallbackRequired = engine.ErrScanCallbackRequired // ErrScanCallbackRequired is returned when [Bucket.ScanPrefix] or [Bucket.ScanRange] receives a nil callback.
	ErrDatabaseWriteFailed  = engine.ErrDatabaseWriteFailed  // ErrDatabaseWriteFailed means a main-file write, mapping refresh, or explicit main-file/directory synchronization failed. Later transactions, reads, writes, backups, and Sync return this error. Stats, Path, and Close remain available. Close and reopen before using the data again.
	ErrWALWriteFailed       = engine.ErrWALWriteFailed       // ErrWALWriteFailed means a write or sync of the write-ahead log failed during a commit or a checkpoint. That commit, or the commits that the last sync did not make durable, can be saved or lost. The DB then returns this error from every later transaction, read, write, and backup. [DB.Stats], [DB.Path], and [DB.Close] still work. Close the DB, open it again, and check the data.
)
