package engine

import (
	"bytes"

	"github.com/Issaminu/kvlite/internal/btree"
)

// Cursor reads the entries in one bucket in key order. An entry is either a key/value pair or the name of a nested bucket. Use [Cursor.First], [Cursor.Last], or [Cursor.Seek] to select a starting entry. Then use [Cursor.Next] or [Cursor.Prev] to move one entry at a time.
//
// A Cursor belongs to its bucket's transaction. Do not use it after the transaction callback returns. Do not copy it or share it with another goroutine.
//
// The returned keys and values are read-only. They are valid only until the transaction ends. Use [bytes.Clone] to keep them longer.
//
// A nested bucket is returned with a nil value. A stored empty value has a non-nil value with length zero.
//
// Do not change the bucket while a cursor is in use. A change makes the saved cursor position out of date. Removing the bucket or one of its parents also invalidates the cursor. Later movement returns [ErrCursorInvalidated]. Create a new cursor after the change if the bucket still exists.
type Cursor struct {
	bucket        *Bucket
	treeCursor    btree.Cursor
	bucketVersion uint64
}

// Cursor creates a cursor for bucket. A new cursor has no current entry. Call [Cursor.First], [Cursor.Last], or [Cursor.Seek] before [Cursor.Next] or [Cursor.Prev]. Page reads and validation happen during movement.
func (bucket *Bucket) Cursor() (*Cursor, error) {
	if err := bucket.liveError(); err != nil {
		return nil, err
	}
	return &Cursor{
		bucket:        bucket,
		treeCursor:    btree.NewCursor(bucket.tx.nodeReader(), bucket.rootPageID),
		bucketVersion: bucket.treeVersion,
	}, nil
}

// First moves to the entry with the smallest key. It returns a nil key and value when the bucket is empty.
func (cursor *Cursor) First() ([]byte, []byte, error) {
	if err := cursor.checkValid(); err != nil {
		return nil, nil, err
	}
	return cursor.result(cursor.treeCursor.First())
}

// Last moves to the entry with the largest key. It returns a nil key and value when the bucket is empty.
func (cursor *Cursor) Last() ([]byte, []byte, error) {
	if err := cursor.checkValid(); err != nil {
		return nil, nil, err
	}
	return cursor.result(cursor.treeCursor.Last())
}

// Seek moves to the first key that is equal to target or sorts after it. A nil or empty target has the same result as [Cursor.First]. Seek returns a nil key and value when no matching entry remains.
func (cursor *Cursor) Seek(target []byte) ([]byte, []byte, error) {
	if err := cursor.checkValid(); err != nil {
		return nil, nil, err
	}
	return cursor.result(cursor.treeCursor.Seek(target))
}

// Next moves to the next entry in key order. It returns a nil key and value when the cursor has no current entry or is at the end of the bucket.
func (cursor *Cursor) Next() ([]byte, []byte, error) {
	if err := cursor.checkValid(); err != nil {
		return nil, nil, err
	}
	flags, key, value, err := cursor.treeCursor.NextEntry()
	if err != nil || key == nil {
		return nil, nil, err
	}
	key, value = entryResult(flags, key, value)
	return key, value, nil
}

// Prev moves to the previous entry in key order. It returns a nil key and value when the cursor has no current entry or is at the start of the bucket.
func (cursor *Cursor) Prev() ([]byte, []byte, error) {
	if err := cursor.checkValid(); err != nil {
		return nil, nil, err
	}
	return cursor.result(cursor.treeCursor.Prev())
}

func (cursor *Cursor) checkValid() error {
	if cursor.bucket.tx.closed {
		return ErrTxClosed
	}
	if cursor.bucket.tx.failure != nil {
		return cursor.bucket.tx.failure
	}
	if err := cursor.bucket.liveError(); err != nil {
		return ErrCursorInvalidated
	}
	if cursor.bucketVersion != cursor.bucket.treeVersion {
		return ErrCursorInvalidated
	}
	return nil
}

func (cursor *Cursor) result(found bool, err error) ([]byte, []byte, error) {
	if err != nil || !found {
		return nil, nil, err
	}
	key, value := entryResult(cursor.treeCursor.Entry())
	return key, value, nil
}

// entryResult returns the key and value of a tree entry as the cursor methods return them.
// A nested bucket has a nil value, and a stored empty value has a non-nil value.
func entryResult(flags uint32, key, value []byte) ([]byte, []byte) {
	if flags&btree.BucketLeafFlag != 0 {
		return key, nil
	}
	if value == nil {
		value = []byte{}
	}
	return key, value
}

// ScanPrefix reads matching entries without changing the bucket.
//
// A key matches when it starts with prefix. For example, the prefix "user/" matches "user/1" and "user/settings". It does not match "admin/1".
//
// ScanPrefix calls fn once for each match, from the smallest key to the largest. A nil or empty prefix visits every entry in the bucket.
//
// ScanPrefix uses the transaction that owns bucket. In a [DB.Update] callback, the scan can read values written earlier in that callback. Do not change this bucket until ScanPrefix returns because a change makes the scan position out of date.
//
// The key and value passed to fn are read-only and belong to the current transaction. Use [bytes.Clone] to keep them after the transaction ends.
//
// If fn returns an error, ScanPrefix stops and returns that error. A nil fn returns [ErrScanCallbackRequired].
func (bucket *Bucket) ScanPrefix(prefix []byte, fn func(key, value []byte) error) error {
	return bucket.ScanRange(prefix, prefixRangeEnd(prefix), fn)
}

// prefixRangeEnd returns the smallest exclusive end for a prefix scan. For example, "acct/" ends at "acct0".
// It returns nil when no finite end exists, such as for an empty prefix or a prefix that contains only 0xff bytes. It does not change prefix.
func prefixRangeEnd(prefix []byte) []byte {
	end := bytes.Clone(prefix)
	for index := len(end) - 1; index >= 0; index-- {
		if end[index] == 0xff {
			continue
		}
		end[index]++
		return end[:index+1]
	}
	return nil
}

// ScanRange reads entries without changing the bucket.
//
// ScanRange starts at start and stops before end. The start key is included when it exists. The end key is never included.
//
// A nil or empty start begins at the smallest key. A nil or empty end continues through the largest key. ScanRange visits nothing when a non-empty end sorts before start or is equal to start.
//
// ScanRange calls fn once for each match, from the smallest key to the largest.
//
// ScanRange uses the transaction that owns bucket. In a [DB.Update] callback, the scan can read values written earlier in that callback. Do not change this bucket until ScanRange returns because a change makes the scan position out of date.
//
// The key and value passed to fn are read-only and belong to the current transaction. Use [bytes.Clone] to keep them after the transaction ends.
//
// If fn returns an error, ScanRange stops and returns that error. A nil fn returns [ErrScanCallbackRequired].
func (bucket *Bucket) ScanRange(start, end []byte, fn func(key, value []byte) error) error {
	if err := bucket.liveError(); err != nil {
		return err
	}
	if fn == nil {
		return ErrScanCallbackRequired
	}
	if len(end) > 0 && bytes.Compare(start, end) >= 0 {
		return nil
	}
	return btree.ScanRange(bucket.tx.nodeReader(), bucket.rootPageID, start, end, func(flags uint32, key, value []byte) error {
		if flags&btree.BucketLeafFlag != 0 {
			return fn(key, nil)
		}
		if value == nil {
			value = []byte{}
		}
		return fn(key, value)
	})
}

// ScanReverse reads all entries in the bucket from the largest key to the smallest key.
// It uses the transaction that owns bucket. Do not change the bucket until ScanReverse returns.
// The key and value passed to fn are read-only and belong to the current transaction. Use [bytes.Clone] to keep them after the transaction ends.
// A nested bucket has a nil value. A stored empty value has a non-nil value with length zero.
// If fn returns an error, ScanReverse stops and returns that error. A nil fn returns [ErrScanCallbackRequired].
func (bucket *Bucket) ScanReverse(fn func(key, value []byte) error) error {
	if err := bucket.liveError(); err != nil {
		return err
	}
	if fn == nil {
		return ErrScanCallbackRequired
	}
	return btree.ScanReverse(bucket.tx.nodeReader(), bucket.rootPageID, func(flags uint32, key, value []byte) error {
		if flags&btree.BucketLeafFlag != 0 {
			return fn(key, nil)
		}
		if value == nil {
			value = []byte{}
		}
		return fn(key, value)
	})
}
