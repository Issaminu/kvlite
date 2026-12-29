package kvlite

import (
	"os"
	"unsafe"

	"github.com/Issaminu/kvlite/internal/engine"
)

// Compile-time check that KeyValue and engine.KeyValue have identical layout for zero-copy PutBatch forwarding.
var _ [0]struct{} = [unsafe.Sizeof(KeyValue{}) - unsafe.Sizeof(engine.KeyValue{})]struct{}{}
var _ [0]struct{} = [unsafe.Offsetof(KeyValue{}.Key) - unsafe.Offsetof(engine.KeyValue{}.Key)]struct{}{}
var _ [0]struct{} = [unsafe.Offsetof(KeyValue{}.Value) - unsafe.Offsetof(engine.KeyValue{}.Value)]struct{}{}

func asEngineKeyValues(entries []KeyValue) []engine.KeyValue {
	if len(entries) == 0 {
		return nil
	}
	return unsafe.Slice((*engine.KeyValue)(unsafe.Pointer(unsafe.SliceData(entries))), len(entries))
}

// DB is an open handle to a KVLite database in a file or in memory. Create it with [Open] or [OpenMemory].
// Its zero value is not usable, and it must not be copied. Its methods accept concurrent calls.
// Read operations run at the same time as each other and as a write callback, and each read operation sees one committed state.
// Write callbacks run one at a time.
type DB struct {
	core *engine.DB
}

// Open opens or creates a KVLite database at path.
// A nil options uses the defaults of [Options] (read-write, [SyncFull]).
func Open(path string, mode os.FileMode, options *Options) (*DB, error) {
	core, err := engine.Open(path, mode, toEngineOptions(options))
	if err != nil {
		return nil, err
	}
	return &DB{core: core}, nil
}

// OpenMemory creates an empty database that stores all data in memory.
// It does no file operations and creates no write-ahead log.
func OpenMemory() *DB {
	return &DB{core: engine.OpenMemory()}
}

// Path returns the database path passed to [Open], or an empty string for a memory database.
func (db *DB) Path() string { return db.core.Path() }

// Close flushes pending work, releases locks and mappings, and closes the database handle.
func (db *DB) Close() error { return db.core.Close() }

// Sync flushes committed database and WAL data to storage without closing the database or forcing a checkpoint.
func (db *DB) Sync() error { return db.core.Sync() }

// Checkpoint moves committed WAL data into the main database file and clears the WAL without closing the database.
func (db *DB) Checkpoint() error { return db.core.Checkpoint() }

// Backup saves one committed database state to a new file at path.
func (db *DB) Backup(path string) error { return db.core.Backup(path) }

// Stats returns storage state and cumulative write counters for this database handle.
func (db *DB) Stats() (Stats, error) {
	s, err := db.core.Stats()
	if err != nil {
		return Stats{}, err
	}
	return Stats(s), nil
}

// Put stores value under key in the top-level bucket named bucketName.
func (db *DB) Put(bucketName, key, value []byte) error {
	return db.core.Put(bucketName, key, value)
}

// PutBatch stores entries in an existing top-level bucket in one write transaction.
func (db *DB) PutBatch(bucketName []byte, entries []KeyValue) error {
	return db.core.PutBatch(bucketName, asEngineKeyValues(entries))
}

// Delete removes one plain key from an existing top-level bucket in one write transaction.
func (db *DB) Delete(bucketName, key []byte) error {
	return db.core.Delete(bucketName, key)
}

// DeleteBatch removes plain keys from an existing top-level bucket in one write transaction.
func (db *DB) DeleteBatch(bucketName []byte, keys [][]byte) error {
	return db.core.DeleteBatch(bucketName, keys)
}

// DeleteBucket removes an existing top-level bucket and all of its contents in one write transaction.
func (db *DB) DeleteBucket(bucketName []byte) error {
	return db.core.DeleteBucket(bucketName)
}

// Get returns an owned copy of the value stored under key in the top-level bucket named bucketName.
func (db *DB) Get(bucketName, key []byte) ([]byte, error) {
	return db.core.Get(bucketName, key)
}

// GetBatch returns copies of the values for keys from one committed state of the named top-level bucket.
func (db *DB) GetBatch(bucketName []byte, keys [][]byte) ([][]byte, error) {
	return db.core.GetBatch(bucketName, keys)
}

// Update runs fn in one read-write transaction.
func (db *DB) Update(fn func(tx *Tx) error) error {
	if !db.core.GroupsCommits() {
		return db.core.UpdateNow(func(raw *engine.Tx) error {
			tx := Tx{core: raw}
			return fn(&tx)
		})
	}
	return db.core.Update(func(raw *engine.Tx) error {
		tx := Tx{core: raw}
		return fn(&tx)
	})
}

// View runs fn in one read-only transaction.
func (db *DB) View(fn func(tx *Tx) error) error {
	return db.core.View(func(raw *engine.Tx) error {
		tx := Tx{core: raw}
		return fn(&tx)
	})
}

// Tx gives a [DB.View] or [DB.Update] callback access to one transaction.
// A Tx and every bucket or cursor obtained from it are valid only until the callback returns.
type Tx struct {
	core            *engine.Tx
	firstBucket     Bucket
	firstBucketUsed bool
}

func (tx *Tx) wrapBucket(raw *engine.Bucket) *Bucket {
	if !tx.firstBucketUsed {
		tx.firstBucketUsed = true
		tx.firstBucket = Bucket{core: raw}
		return &tx.firstBucket
	}
	if tx.firstBucket.core == raw {
		return &tx.firstBucket
	}
	return &Bucket{core: raw}
}

// Writable reports whether tx accepts writes.
func (tx *Tx) Writable() bool { return tx.core.Writable() }

// CreateBucket creates a new top-level bucket named bucketName.
func (tx *Tx) CreateBucket(bucketName []byte) (*Bucket, error) {
	raw, err := tx.core.CreateBucket(bucketName)
	if err != nil {
		return nil, err
	}
	return tx.wrapBucket(raw), nil
}

// Bucket returns the top-level bucket named bucketName.
func (tx *Tx) Bucket(bucketName []byte) (*Bucket, error) {
	raw, err := tx.core.Bucket(bucketName)
	if err != nil {
		return nil, err
	}
	return tx.wrapBucket(raw), nil
}

// BucketNames returns the names of all top-level buckets in key order.
// The names are copies, so the caller can keep and change them.
// To list the nested buckets of a [Bucket], use a [Cursor]: a nested bucket has a nil value.
func (tx *Tx) BucketNames() ([][]byte, error) { return tx.core.BucketNames() }

// DeleteBucket removes an existing top-level bucket and all of its contents.
func (tx *Tx) DeleteBucket(bucketName []byte) error {
	return tx.core.DeleteBucket(bucketName)
}

// Bucket represents a named collection of key/value pairs and nested buckets inside one transaction.
type Bucket struct {
	core *engine.Bucket
}

// CreateBucket creates a nested bucket named bucketName inside bucket.
func (bucket *Bucket) CreateBucket(bucketName []byte) (*Bucket, error) {
	raw, err := bucket.core.CreateBucket(bucketName)
	if err != nil {
		return nil, err
	}
	return &Bucket{core: raw}, nil
}

// Bucket returns the nested bucket named bucketName.
func (bucket *Bucket) Bucket(bucketName []byte) (*Bucket, error) {
	raw, err := bucket.core.Bucket(bucketName)
	if err != nil {
		return nil, err
	}
	return &Bucket{core: raw}, nil
}

// DeleteBucket removes an existing nested bucket and all of its contents.
func (bucket *Bucket) DeleteBucket(bucketName []byte) error {
	return bucket.core.DeleteBucket(bucketName)
}

// Put stores value under key in bucket.
func (bucket *Bucket) Put(key, value []byte) error {
	return bucket.core.Put(key, value)
}

// PutBatch stores entries in bucket in the current write transaction.
func (bucket *Bucket) PutBatch(entries []KeyValue) error {
	return bucket.core.PutBatch(asEngineKeyValues(entries))
}

// Delete removes one plain key and value from bucket.
func (bucket *Bucket) Delete(key []byte) error {
	return bucket.core.Delete(key)
}

// DeleteBatch removes plain keys from bucket in the current write transaction.
func (bucket *Bucket) DeleteBatch(keys [][]byte) error {
	return bucket.core.DeleteBatch(keys)
}

// Get returns the value stored under key in bucket.
func (bucket *Bucket) Get(key []byte) ([]byte, error) {
	return bucket.core.Get(key)
}

// GetBatch returns the values stored for keys in bucket.
func (bucket *Bucket) GetBatch(keys [][]byte) ([][]byte, error) {
	return bucket.core.GetBatch(keys)
}

// Stats counts the pages and entries in bucket and all its nested buckets.
func (bucket *Bucket) Stats() (BucketStats, error) {
	s, err := bucket.core.Stats()
	if err != nil {
		return BucketStats{}, err
	}
	return BucketStats(s), nil
}

// Cursor creates a cursor for bucket.
func (bucket *Bucket) Cursor() (*Cursor, error) {
	cursor := new(Cursor)
	if err := bucket.core.InitCursor(&cursor.core); err != nil {
		return nil, err
	}
	return cursor, nil
}

// ScanPrefix reads matching entries without changing the bucket.
func (bucket *Bucket) ScanPrefix(prefix []byte, fn func(key, value []byte) error) error {
	return bucket.core.ScanPrefix(prefix, fn)
}

// ScanRange reads entries with keys in [start, end) without changing the bucket.
func (bucket *Bucket) ScanRange(start, end []byte, fn func(key, value []byte) error) error {
	return bucket.core.ScanRange(start, end, fn)
}

// ScanReverse reads every entry in bucket from largest to smallest key.
func (bucket *Bucket) ScanReverse(fn func(key, value []byte) error) error {
	return bucket.core.ScanReverse(fn)
}

// Cursor reads the entries in one bucket in key order.
type Cursor struct {
	core engine.Cursor
}

// First moves to the entry with the smallest key.
func (cursor *Cursor) First() ([]byte, []byte, error) { return cursor.core.First() }

// Last moves to the entry with the largest key.
func (cursor *Cursor) Last() ([]byte, []byte, error) { return cursor.core.Last() }

// Seek moves to the first key that is equal to target or sorts after it.
func (cursor *Cursor) Seek(target []byte) ([]byte, []byte, error) { return cursor.core.Seek(target) }

// Next moves to the next entry in key order.
func (cursor *Cursor) Next() ([]byte, []byte, error) { return cursor.core.Next() }

// Prev moves to the previous entry in key order.
func (cursor *Cursor) Prev() ([]byte, []byte, error) { return cursor.core.Prev() }
