package kvlite

import (
	"time"

	"github.com/Issaminu/kvlite/internal/engine"
)

// Sync controls storage synchronization for file database writes, checkpoints, and backups.
// It does not select memory storage. Use [OpenMemory] for a database with no file operations.
type Sync uint8

const (
	// SyncDefault selects KVLite's default mode, SyncFull.
	SyncDefault Sync = Sync(engine.SyncDefault)

	// SyncFull favors durability over write speed. It waits for each non-empty write transaction to reach storage before [DB.Update] returns success. Concurrent updates can share one write-ahead log append and storage synchronization. Backup syncs its file and, except on Windows, its parent directory before it returns success.
	SyncFull = Sync(engine.SyncFull)

	// SyncNormal is a middle ground between write speed and durability. It waits until a checkpoint or close to synchronize the write-ahead log, so [DB.Update] can return success while recent writes remain only in the operating system cache. A system failure can lose those writes. Backup syncs its file and, except on Windows, its parent directory before it returns success.
	SyncNormal = Sync(engine.SyncNormal)

	// SyncNone uses the WAL without automatic storage synchronization. A system crash or power failure can lose data or corrupt the database. Use this mode only when the data can be rebuilt. Use [OpenMemory] to avoid file operations.
	SyncNone = Sync(engine.SyncNone)
)

// Options configures [Open]. Open resolves the zero values described below and then copies the result, so callers can reuse or change their Options after Open returns.
type Options struct {
	// ReadOnly opens an existing database without creating or modifying its database or write-ahead log files. [DB.Update], [DB.Put], [DB.Delete], [DB.DeleteBucket], and [DB.Sync] return [ErrDatabaseReadOnly].
	ReadOnly bool

	// DataPageChecksums enables a checksum over each complete leaf or branch node, including its tail pages, in a new file.
	// The default is false. The DB file stores this choice.
	// Open uses the stored choice for an existing file and ignores this option.
	// A file cannot change this mode after it is created.
	// Without these checks, damaged key and value bytes can pass unnoticed. Metadata, allocation pages, and WAL records always retain their checksums.
	DataPageChecksums bool

	// LockTimeout limits how long [Open] waits for a conflicting database-file lock. A zero value waits until the other handle closes, a positive value returns an error that matches [ErrDatabaseLocked] after that duration, and a negative value is invalid. KVLite holds the lock for the full [DB] lifetime, not for one transaction.
	LockTimeout time.Duration

	// Synchronous selects the storage synchronization rules. All modes use the WAL. A zero value uses SyncFull.
	Synchronous Sync

	// MaxWriteBatchSize limits how many SyncFull write callbacks can share one WAL commit. A zero value uses 100. A value of 1 prevents callbacks from sharing a commit.
	MaxWriteBatchSize int

	// CheckpointThresholdBytes is the number of committed write-ahead log bytes that starts a checkpoint. A zero value uses about 1,000 operating-system pages, while a smaller value keeps the log smaller at the cost of more frequent checkpoints.
	CheckpointThresholdBytes uint64
}

func toEngineOptions(options *Options) *engine.Options {
	if options == nil {
		return nil
	}
	return &engine.Options{
		ReadOnly:                 options.ReadOnly,
		DataPageChecksums:        options.DataPageChecksums,
		LockTimeout:              options.LockTimeout,
		Synchronous:              engine.Sync(options.Synchronous),
		MaxWriteBatchSize:        options.MaxWriteBatchSize,
		CheckpointThresholdBytes: options.CheckpointThresholdBytes,
	}
}

// KeyValue holds one key and value pair for batch writes.
type KeyValue struct {
	Key   []byte
	Value []byte
}

// Stats contains storage state and cumulative write counters for one open [DB] handle.
// Obtain a reading with [DB.Stats]. Counters cover work by this handle, including checkpoints during Open.
// A memory database reports logical page sizes and counts, not Go heap use.
// Its file, WAL, and checkpoint fields are zero.
type Stats struct {
	PageSize                    int
	DataSize                    int64
	FileSize                    int64
	WALSize                     int64
	WALPageCount                int
	WALBytesSinceCheckpoint     uint64
	CheckpointThresholdBytes    uint64
	WALBytesWritten             uint64
	WALCommitCount              uint64
	CheckpointCount             uint64
	CheckpointFailureCount      uint64
	LastCheckpointError         error
	AllocatedPageCount          uint64
	ReusablePageCount           uint64
	AllocationMetadataPageCount uint64
	LastPageID                  uint64
	PagesReused                 uint64
	PagesRetired                uint64
	TailPagesReclaimed          uint64
}

// Sub returns write counters accumulated since other and keeps the current storage state and checkpoint error.
// Both readings must come from the same open DB handle, with s taken after other.
// A nil other returns s. Counters start again when a database opens.
func (s Stats) Sub(other *Stats) Stats {
	if other == nil {
		return s
	}
	result := s
	result.WALBytesWritten -= other.WALBytesWritten
	result.WALCommitCount -= other.WALCommitCount
	result.CheckpointCount -= other.CheckpointCount
	result.CheckpointFailureCount -= other.CheckpointFailureCount
	result.PagesReused -= other.PagesReused
	result.PagesRetired -= other.PagesRetired
	result.TailPagesReclaimed -= other.TailPagesReclaimed
	return result
}

// BucketStats contains page, entry, and size counts for a bucket and all its nested buckets.
// Values returned by [Bucket.Stats] are independent copies.
// In a memory database, storage byte counts describe logical pages, not Go heap use.
type BucketStats struct {
	BranchPageN int
	LeafPageN   int
	KeyN        int
	Depth       int
	BranchAlloc int
	BranchInuse int
	LeafAlloc   int
	LeafInuse   int
	BucketN     int
	KeyBytes    int
	ValueBytes  int
}

// Add adds other to s. Depth becomes the greater of the two depths.
func (s *BucketStats) Add(other BucketStats) {
	s.BranchPageN += other.BranchPageN
	s.LeafPageN += other.LeafPageN
	s.KeyN += other.KeyN
	s.Depth = max(s.Depth, other.Depth)
	s.BranchAlloc += other.BranchAlloc
	s.BranchInuse += other.BranchInuse
	s.LeafAlloc += other.LeafAlloc
	s.LeafInuse += other.LeafInuse
	s.BucketN += other.BucketN
	s.KeyBytes += other.KeyBytes
	s.ValueBytes += other.ValueBytes
}
