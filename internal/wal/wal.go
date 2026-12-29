package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/rand/v2"
	"sync"
	"sync/atomic"

	"github.com/Issaminu/kvlite/internal/btree"
	"github.com/Issaminu/kvlite/internal/checksum"
	"github.com/Issaminu/kvlite/internal/fileio"
	"github.com/Issaminu/kvlite/internal/page"
)

const (
	// maxRetainedEncodingBufferBytes is the largest transaction encoding buffer kept across commits.
	// After [WAL.Commit] returns, a larger buffer moves to a [sync.Pool].
	// The next large transaction can use it again, and the garbage collector can free it.
	// So one large transaction does not retain memory.
	maxRetainedEncodingBufferBytes = 2 << 20
	// maxRetainedPendingPages is the largest pending-page list kept across commits, about 2 MiB of CommittedPage values.
	maxRetainedPendingPages = 1 << 15

	walFileMagic uint32 = 0x4c57564b // The little-endian bytes spell "KVWL".

	// walFileHeaderSize is the byte length of the WAL file header below.
	walFileHeaderSize = 20
)

// A non-empty WAL file starts with this header:
//
//	[0:4]   magic number
//	[4:8]   database format version
//	[8:16]  salt of this WAL generation
//	[16:20] CRC32C checksum of bytes [0:16]
//
// A generation starts when a commit writes at offset zero, after the WAL is created or cleared.
// A checkpoint clears the WAL but usually keeps the file, so the next generation writes over the records of the earlier one (see [WAL.restart]).
// Each generation selects a new random salt, and its checksum seed differs from the previous generation.
// Every record checksum covers that salt.
// A crash can keep new records but lose the truncate that cleared the WAL.
// Then the earlier records after them fail their checksums, and recovery stops before them.
// A power failure can also lose the new header.
// So a new generation syncs its header before its first record, unless the truncate or the header before it is already synced (see [WAL.SyncTruncate]).

type WAL struct {
	path                     string
	file                     fileio.File
	fs                       fileio.FS
	pageSize                 int64
	syncOnCommit             bool
	syncOnCheckpoint         bool
	checkpointThresholdBytes uint64
	bytesSinceCheckpoint     uint64
	totalBytesWritten        uint64
	commitCount              uint64
	checkpointCount          uint64
	nextTxid                 TxID                        // sequence number stamped on the next committed transaction
	hasUnsyncedWrites        bool                        // true when WAL bytes need a storage sync
	appendOffset             int64                       // byte offset of the next WAL append; independent of the file read/write cursor
	encodingBuffer           []byte                      // reusable transaction encoding buffer; capacity may be cleared after large commits
	largeEncodingBuffers     sync.Pool                   // *[]byte encoding buffers larger than maxRetainedEncodingBufferBytes
	checkpointBuffer         []byte                      // reusable checkpoint write storage; never shared with backup
	patchBuffer              []byte                      // reusable byte patch or entry patch; copied into encodingBuffer before reuse
	pending                  []CommittedPage             // page images of the last Commit; Commit returns them
	appendFailure            atomic.Pointer[error]       // set when an append fails after it starts to write; blocks every later commit on this WAL
	salt                     uint64                      // salt of the current generation; written in the file header
	checksumSeed             uint32                      // CRC32C checksum of salt; every record checksum starts from it
	syncFile                 func() error                // syncFile is a test hook for sync failures and call counts.
	syncDirectory            func() error                // set until the first successful Sync syncs the database directory
	create                   func() (fileio.File, error) // creates the WAL file at the first Commit when file is nil
	fileKnownEmpty           bool                        // true while the file is known to hold no bytes, so Truncate makes no system call
	truncatePending          bool                        // true after a failed Truncate until a later Truncate succeeds
	closed                   bool                        // Close succeeded; a retry of Delete after a failed remove must not close the file again
	headerSyncNeeded         bool                        // storage can still hold records of an earlier generation, so a new generation syncs its header before its records
}

// Commit appends one transaction.
// It returns the transaction ID, the committed image of each changed page, and whether the committed WAL size reached the checkpoint threshold.
// It returns transaction ID zero when the transaction changes nothing.
// The returned slice is the scratch list of the WAL: it stays valid until [WAL.ReleasePages] or the next call of Commit.
// The caller keeps the images in its index and must not change them.
// The caller must call [WAL.ReleasePages] after each Commit, also after an error, so the list does not keep images that the index later drops.
//
// nodes contains the changed data-page images.
// Each page's first change after a checkpoint uses a complete image.
// Later changes can use compact records while that image remains in the WAL.
// A node uses one complete logical image or one patch, keyed by its head page ID.
// Raw trailing pages have no separate WAL records.
// allocationPages contains complete allocation segments. A later change to a segment can also use a byte patch.
// encodedMeta contains metadata when it changed. It can be nil or empty when metadata did not change.
// Commit writes changed metadata to both metadata pages.
// When every page equals its image in the WAL, Commit writes nothing and returns transaction ID zero.
// base returns the patch base of a page: its newest committed image in the current WAL generation.
// A page without a patch base gets a complete image, so recovery never needs main-file bytes.
// When checkpointAllowed is false, Commit does not request a checkpoint, and it does not sync for one.
// The caller must not change committed nodes, allocationPages, or encodedMeta while its index holds them.
//
// Appends use [WAL.appendOffset], not the WAL file read/write cursor, so unrelated seeks on the file cannot corrupt the log.
//
// An error before the append starts, such as an oversized payload, changes nothing.
// A write or sync failure returns an error that matches [ErrWriteFailed].
// Commit then truncates the failed append and restores the pre-append byte and synchronization state, and it returns no page.
// With syncs, it also syncs the truncate (see rollbackAppend). Without syncs, or when that sync fails, the failed transaction can still reach storage.
// Every later Commit on this WAL returns the same error, because a new transaction must not build on that unknown file state.
func (wal *WAL) Commit(nodes []NodeRecord, allocationPages []AllocationRecord, encodedMeta []byte, base func(page.ID) (CommittedPage, bool), checkpointAllowed bool) (TxID, []CommittedPage, bool, error) {
	if err := wal.AppendFailure(); err != nil {
		return 0, nil, false, err
	}
	if len(nodes) == 0 && len(allocationPages) == 0 && len(encodedMeta) == 0 {
		return 0, nil, false, nil
	}

	if wal.file == nil {
		// A handle creates its WAL file at its first commit, so a session without commits creates and removes no file.
		// A create failure happens before the append starts, so it changes nothing.
		if wal.create == nil {
			return 0, nil, false, errNoWALFile
		}
		file, err := wal.create()
		if err != nil {
			return 0, nil, false, fmt.Errorf("create WAL file: %w", err)
		}
		wal.file = file
	}
	if wal.appendOffset == 0 {
		// Record checksums depend on the salt, so select it before encoding.
		wal.startGeneration()
	}
	txid := wal.nextTxid
	transaction, err := wal.encodeTransaction(nodes, allocationPages, encodedMeta, txid, base)
	if err != nil {
		return 0, nil, false, err
	}
	defer wal.releaseEncodingBuffer()
	if len(transaction) == 0 {
		// Every page equals its image in the WAL, so the WAL already holds this state.
		return 0, nil, false, nil
	}
	startOffset := wal.appendOffset
	bytesBefore := wal.bytesSinceCheckpoint
	unsyncedBefore := wal.hasUnsyncedWrites

	needsCheckpoint, err := wal.appendTransaction(transaction, checkpointAllowed)
	if err != nil {
		rollbackErr := wal.rollbackAppend(startOffset, bytesBefore, unsyncedBefore)
		return 0, nil, false, wal.stop(errors.Join(err, rollbackErr))
	}
	wal.totalBytesWritten += uint64(wal.appendOffset - startOffset)
	wal.commitCount++
	wal.nextTxid++
	return txid, wal.pending, needsCheckpoint, nil
}

// ReleasePages ends the use of the page list that the last [WAL.Commit] returned.
// It clears the references of the list, and it drops an oversized list.
func (wal *WAL) ReleasePages() {
	clear(wal.pending)
	wal.pending = wal.pending[:0]
	if cap(wal.pending) > maxRetainedPendingPages {
		wal.pending = nil
	}
}

// releaseEncodingBuffer moves an oversized transaction encoding buffer to the pool after Commit returns.
func (wal *WAL) releaseEncodingBuffer() {
	if cap(wal.encodingBuffer) > maxRetainedEncodingBufferBytes {
		buffer := wal.encodingBuffer[:0]
		wal.largeEncodingBuffers.Put(&buffer)
		wal.encodingBuffer = nil
	}
	if cap(wal.patchBuffer) > maxRetainedEncodingBufferBytes {
		wal.patchBuffer = nil
	}
}

// newEncodingBuffer returns an empty buffer with room for size bytes.
// A size above maxRetainedEncodingBufferBytes can use a pooled buffer.
func (wal *WAL) newEncodingBuffer(size int) []byte {
	if size > maxRetainedEncodingBufferBytes {
		if pooled, ok := wal.largeEncodingBuffers.Get().(*[]byte); ok && cap(*pooled) >= size {
			return (*pooled)[:0]
		}
	}
	return make([]byte, 0, size)
}

// encodeTransaction encodes changed nodes, allocation pages, optional metadata, and a commit marker after them.
// When every page equals its image in the WAL, there is no record, and it encodes nothing: recovery stops at a commit marker without records.
// It also fills wal.pending with the committed state of each page, in record order, and Commit returns it only after a successful append.
// Returned nodes retain their private node bytes, never the reusable transaction buffer.
// base returns the patch base of a page (see [WAL.Commit]).
func (wal *WAL) encodeTransaction(nodes []NodeRecord, allocationPages []AllocationRecord, encodedMeta []byte, txid TxID, base func(page.ID) (CommittedPage, bool)) ([]byte, error) {
	transactionSize := HeaderSize + ChecksumSize
	for _, record := range nodes {
		size := len(record.Image)
		if int64(size) > MaxNodeImageSize || size < btree.NodeHeaderSize || transactionSize > int(^uint(0)>>1)-(HeaderSize+size+ChecksumSize) {
			return nil, ErrRecordPayloadTooLarge
		}
		transactionSize += HeaderSize + size + ChecksumSize
	}
	for _, record := range allocationPages {
		if int64(len(record.Payload)) != wal.pageSize {
			return nil, fmt.Errorf("allocation segment %d has size %d, want %d: %w", record.PageID, len(record.Payload), wal.pageSize, page.ErrInvalid)
		}
		transactionSize += HeaderSize + len(record.Payload) + ChecksumSize
	}
	if len(encodedMeta) > 0 {
		if int64(len(encodedMeta)) > wal.pageSize {
			return nil, ErrRecordPayloadTooLarge
		}
		transactionSize += 2 * (HeaderSize + len(encodedMeta) + ChecksumSize)
	}
	transaction := wal.encodingBuffer[:0]
	if cap(transaction) < transactionSize {
		transaction = wal.newEncodingBuffer(transactionSize)
	}
	clear(wal.pending)
	wal.pending = wal.pending[:0]
	for index := range nodes {
		node := &nodes[index]
		header := RecordHeader{Type: RecordTypeNode, PageID: node.PageID(), TxID: txid}
		transaction = wal.appendNodeImageRecord(transaction, header, node, base)
		wal.pending = append(wal.pending, CommittedPage{Header: header, Payload: node.Image, Pooled: node.Pooled})
	}
	for _, record := range allocationPages {
		header := RecordHeader{Type: RecordTypeAllocation, PageID: record.PageID, TxID: txid}
		if committed, ok := base(record.PageID); ok && committed.Header.Type == RecordTypeAllocation && len(committed.Payload) == len(record.Payload) {
			transaction = wal.appendPageChange(transaction, header, committed.Payload, record.Payload)
		} else {
			transaction = appendEncodedPayloadRecord(transaction, header, record.Payload, wal.checksumSeed)
		}
		wal.pending = append(wal.pending, CommittedPage{Header: header, Payload: record.Payload})
	}
	if len(encodedMeta) > 0 {
		header := RecordHeader{Type: RecordTypeMeta, TxID: txid}
		for _, pageID := range [...]page.ID{page.Meta0ID, page.Meta1ID} {
			header.PageID = pageID
			transaction = appendEncodedPayloadRecord(transaction, header, encodedMeta, wal.checksumSeed)
			wal.pending = append(wal.pending, CommittedPage{Header: header, Payload: encodedMeta})
		}
	}
	if len(transaction) != 0 {
		transaction = appendEncodedPayloadRecord(transaction, RecordHeader{Type: RecordTypeCommit, TxID: txid}, nil, wal.checksumSeed)
	}
	wal.encodingBuffer = transaction[:0]
	return transaction, nil
}

// appendNodeImageRecord appends the smallest record that changes the newest committed image of a node into record.Image: a byte patch, an entry patch, or the complete image.
// It appends nothing when the images are equal.
// header names the complete image type.
// A changed span length and the first change after a checkpoint start with a complete image, so replay never needs main-file bytes.
//
// The newest committed image is also the patch base of the page (see [WAL.Commit]).
// A change that keeps the image size can be a byte patch: it carries only the changed bytes, and entry operations carry complete keys and values.
// Otherwise Commit compares the entries of the two images that record does not count as unchanged.
// Recovery applies a byte patch to the image that the earlier records give, and that image is equal to the committed image, because both are the canonical image of the node.
func (wal *WAL) appendNodeImageRecord(transaction []byte, header RecordHeader, record *NodeRecord, base func(page.ID) (CommittedPage, bool)) []byte {
	committed, hasBase := base(header.PageID)
	if !hasBase || committed.Header.Type != RecordTypeNode || wal.spanPages(len(committed.Payload)) != wal.spanPages(len(record.Image)) {
		return appendEncodedPayloadRecord(transaction, header, record.Image, wal.checksumSeed)
	}
	payload, kind := record.Image, RecordTypeNode
	baseNode, node := btree.ImageNode(committed.Payload), btree.ImageNode(record.Image)
	if len(committed.Payload) == len(record.Image) && baseNode.EntryCount() == node.EntryCount() && baseNode.IsLeaf() == node.IsLeaf() {
		// Only the bytes of the changed entries can differ, so the comparison skips the rest of the image.
		patch, smaller := wal.patchBuffer[:0], true
		ranges, used := btree.ChangedRanges(record.Image, record.UnchangedHead, record.UnchangedTail)
		for _, span := range ranges[:used] {
			if patch, smaller = appendLimitedByteRanges(patch, span[0], committed.Payload[span[0]:span[1]], record.Image[span[0]:span[1]], len(payload)); !smaller {
				break
			}
		}
		if smaller {
			wal.patchBuffer = patch
			if len(patch) == 0 {
				return transaction
			}
			payload, kind = patch, RecordTypeBytePatch
		}
	}
	if kind != RecordTypeBytePatch {
		if patch, smaller := appendEntryPatch(wal.patchBuffer[:0], baseNode, node, record.UnchangedHead, record.UnchangedTail, len(payload)); smaller {
			wal.patchBuffer = patch
			if len(patch) == 0 {
				return transaction
			}
			payload, kind = patch, RecordTypeEntryPatch
		}
	}
	header.Type = kind
	return appendEncodedPayloadRecord(transaction, header, payload, wal.checksumSeed)
}

// spanPages returns the number of storage pages of a node image of size bytes.
func (wal *WAL) spanPages(size int) int64 {
	return btree.SpanPages(int64(size), wal.pageSize)
}

// appendPageChange appends a record that changes the committed image of one page into image.
// The record is a byte patch when that is smaller, and otherwise the complete image. header names the complete image type.
// It appends nothing when image equals committed: the WAL then already holds the latest image of the page.
// committed must be the patch base of the page (see [WAL.Commit]), with the size of image.
func (wal *WAL) appendPageChange(transaction []byte, header RecordHeader, committed, image []byte) []byte {
	wal.patchBuffer = appendChangedBytePatchRanges(wal.patchBuffer[:0], 0, committed, image)
	if len(wal.patchBuffer) == 0 {
		return transaction
	}
	if len(wal.patchBuffer) < len(image) {
		header.Type = RecordTypeBytePatch
		return appendEncodedPayloadRecord(transaction, header, wal.patchBuffer, wal.checksumSeed)
	}
	return appendEncodedPayloadRecord(transaction, header, image, wal.checksumSeed)
}

// rollbackAppend removes bytes from a failed commit and restores the counters that describe the retained WAL prefix.
// A later open of this WAL then does not recover the failed transaction.
// A sync can store the transaction before the commit fails, for example when the directory sync fails after the file sync.
// So with syncs, rollbackAppend syncs the truncate: the caller must reopen, and a later power failure must not bring back a transaction that the reopen did not show.
func (wal *WAL) rollbackAppend(offset int64, bytesSinceCheckpoint uint64, hasUnsyncedWrites bool) error {
	if err := wal.file.Truncate(offset); err != nil {
		return fmt.Errorf("truncate failed WAL transaction: %w", err)
	}
	wal.bytesSinceCheckpoint = bytesSinceCheckpoint
	wal.hasUnsyncedWrites = hasUnsyncedWrites
	wal.appendOffset = offset
	if wal.syncOnCheckpoint {
		if err := wal.syncData(); err != nil {
			return fmt.Errorf("sync truncate of failed WAL transaction: %w", err)
		}
	}
	return nil
}

// ReadRecords validates the WAL header and reads the valid record prefix.
// It returns nil, nil when no WAL file is configured, the file is empty, or the header is incomplete or fails its checksum.
// Such a header holds no durable commit (see parseFileHeader).
// It stops at the first invalid record, including a record from an earlier generation.
// File I/O failures still return an error.
// After header validation it sets [WAL.appendOffset] to the end of the valid record prefix.
// The file can have an unused allocated suffix, which must not become an append gap.
// The caller must clear an incomplete tail before a later [WAL.Commit].
func (wal *WAL) ReadRecords() ([]WALRecord, error) {
	if wal.file == nil {
		return nil, nil
	}
	info, err := wal.file.Stat()
	if err != nil {
		return nil, err
	}
	if info.Size() == 0 {
		wal.appendOffset = 0
		wal.fileKnownEmpty = true
		return nil, nil
	}

	var data [walFileHeaderSize]byte
	headerData := data[:min(info.Size(), walFileHeaderSize)]
	if _, err := wal.file.ReadAt(headerData, 0); err != nil {
		return nil, fmt.Errorf("read WAL header: %w", err)
	}
	salt, complete, err := parseFileHeader(headerData)
	if err != nil {
		return nil, err
	}
	if !complete {
		wal.appendOffset = 0
		return nil, nil
	}
	wal.salt, wal.checksumSeed = salt, saltChecksumSeed(salt)
	wal.appendOffset = walFileHeaderSize
	// Recovered bytes can still be in the operating system cache.
	wal.hasUnsyncedWrites = true

	reader := io.NewSectionReader(wal.file, walFileHeaderSize, info.Size()-walFileHeaderSize)
	var records []WALRecord
	for {
		record, err := DecodeWALRecord(reader, wal.pageSize, wal.checksumSeed)
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, page.ErrChecksum) {
				return nil, err
			}
			break
		}
		// A checkpoint keeps the records of the earlier generation after the new ones (see [WAL.restart]).
		// Such a record passes the checksum of the new salt only by chance, and its transaction ID is always smaller, because transaction IDs only grow in one WAL file.
		if record.Header.Type > RecordTypeEntryPatch || record.Header.TxID == 0 ||
			(len(records) != 0 && record.Header.TxID < records[len(records)-1].Header.TxID) ||
			(IsCommitMarker(record) && (record.Header.PageID != 0 || len(record.Payload) != 0)) {
			break
		}
		records = append(records, *record)
		wal.appendOffset += int64(HeaderSize + len(record.Payload) + ChecksumSize)
		if record.Header.TxID >= wal.nextTxid {
			wal.nextTxid = record.Header.TxID + 1
		}
	}

	return records, nil
}

// RewriteRecords writes records again at their offsets, with the header of their generation.
// records must be the records that ReadRecords returned, in the same order.
// A failed sync of an earlier process can drop WAL writes from storage for good while the cache keeps them, as Linux can after a writeback error, and a later sync does not write them.
// ext4 and XFS keep the new content of such pages in the cache and mark the pages clean (Rebello et al., "Can Applications Recover from fsync Failures?", USENIX ATC 2020).
// Recovery reads such records from the cache, so it writes them again: the pages become dirty, and the next sync stores them.
// Btrfs puts the content on storage back into the cache instead, so there the rewrite writes the bytes on storage again.
// The bytes are the same, so a crash during the rewrite changes nothing that a reader sees.
func (wal *WAL) RewriteRecords(records []WALRecord) error {
	size := walFileHeaderSize
	for index := range records {
		size += HeaderSize + len(records[index].Payload) + ChecksumSize
	}
	header := encodeWALFileHeader(wal.salt)
	data := append(make([]byte, 0, size), header[:]...)
	for index := range records {
		data = appendEncodedPayloadRecord(data, records[index].Header, records[index].Payload, wal.checksumSeed)
	}
	if err := fileio.WriteFullAt(wal.file, data, 0); err != nil {
		return fmt.Errorf("rewrite WAL records: %w", err)
	}
	wal.hasUnsyncedWrites = true
	return nil
}

func (wal *WAL) Sync() error {
	if !wal.hasUnsyncedWrites || wal.file == nil {
		// Without a WAL file, no commit of this handle wrote a record, so nothing waits for a sync.
		wal.hasUnsyncedWrites = false
		return nil
	}

	if err := wal.syncData(); err != nil {
		return err
	}
	if wal.syncDirectory != nil {
		// A file sync does not persist a new file name. The first sync of this WAL also syncs its directory.
		if err := wal.syncDirectory(); err != nil {
			return err
		}
		wal.syncDirectory = nil
	}
	wal.hasUnsyncedWrites = false
	// A sync stores every earlier change of the file, a truncate too.
	wal.headerSyncNeeded = false
	return nil
}

// ForceSync flushes the WAL, including an earlier truncate, regardless of the synchronization mode or pending-write flag.
// A failed sync stops this WAL because earlier commits can then have an unknown storage state.
// The caller must hold its database operation lock.
func (wal *WAL) ForceSync() error {
	if err := wal.AppendFailure(); err != nil {
		return err
	}
	wal.hasUnsyncedWrites = true
	if err := wal.Sync(); err != nil {
		return wal.stop(err)
	}
	return nil
}

// syncData syncs the WAL file data.
func (wal *WAL) syncData() error {
	if wal.syncFile != nil {
		return wal.syncFile()
	}
	// Production leaves syncFile nil and syncs the WAL data directly.
	return fileio.SyncData(wal.file)
}

// SyncTruncate makes an earlier truncate or restart durable, so the first commit of the next generation need not sync its header.
// After a restart that kept records of the earlier generation, it first writes the header of the next generation, because only a stored new salt makes those records invalid.
// After a failed sync, the next commit writes the header again and syncs it before its records.
// The database calls it after an automatic checkpoint, which already does maintenance syncs.
// A writable Open that finds a WAL of an earlier process also calls it, so that storage holds the WAL state that recovery read.
// It makes no system call when no truncate or restart waits for a sync, or when the WAL does not sync.
func (wal *WAL) SyncTruncate() error {
	if !wal.headerSyncNeeded || !wal.syncOnCheckpoint {
		return nil
	}
	if wal.appendOffset != 0 || wal.fileKnownEmpty {
		wal.hasUnsyncedWrites = true
		return wal.Sync()
	}
	wal.startGeneration()
	if err := wal.writeFileHeader(); err != nil {
		return err
	}
	wal.hasUnsyncedWrites = true
	if err := wal.Sync(); err != nil {
		return err
	}
	wal.appendOffset = walFileHeaderSize
	wal.bytesSinceCheckpoint += walFileHeaderSize
	return nil
}

// restart starts the next generation at offset zero and keeps the file.
// The records of the next generation then go into disk blocks that the file already owns, and a sync of them stores no new block map of the file.
// The salt of the next generation makes every record of the earlier generation invalid, as after a truncate that storage lost (see [WAL.Truncate]).
// A WAL longer than twice the checkpoint threshold is truncated, so that one large transaction does not keep its disk space.
func (wal *WAL) restart() error {
	if wal.fileKnownEmpty || uint64(wal.appendOffset)/2 > wal.checkpointThresholdBytes {
		return wal.Truncate()
	}
	wal.appendOffset = 0
	wal.headerSyncNeeded = true
	return nil
}

// Truncate clears the WAL file and resets [WAL.appendOffset].
// It does not clear an append failure. Only a new WAL for a reopened database accepts commits again.
//
// Only truncate after the WAL contents have been ingested into the database.
// Truncate makes no system call when the file is known to be empty, for example after Open finds an empty WAL.
//
// The next commit starts a new generation at offset zero even when the truncate fails, because a failed truncate can still change the size.
// The salt of the new generation makes every old record after it invalid.
// A sync of the truncate (see [WAL.SyncTruncate]) or the header sync of the next generation makes that durable.
// So the old records need not go away.
// RetryTruncate retries a WAL truncate that failed during an earlier checkpoint.
// When no truncate failed, it does nothing and keeps a restarted WAL file intact.
func (wal *WAL) RetryTruncate() error {
	if !wal.truncatePending {
		return nil
	}
	return wal.Truncate()
}

func (wal *WAL) Truncate() error {
	wal.appendOffset = 0
	if wal.fileKnownEmpty {
		wal.truncatePending = false
		return nil
	}
	wal.headerSyncNeeded = true
	wal.truncatePending = true
	if err := wal.file.Truncate(0); err != nil {
		return err
	}
	wal.fileKnownEmpty = true
	wal.truncatePending = false
	return nil
}

// AppendFailure returns the error that stopped commits after a failed append, or nil.
// It is safe to call while the writer uses the WAL.
func (wal *WAL) AppendFailure() error {
	if failure := wal.appendFailure.Load(); failure != nil {
		return *failure
	}
	return nil
}

// stop records a failed write or sync, which stops every later commit on this WAL, and returns the error.
func (wal *WAL) stop(err error) error {
	failure := fmt.Errorf("%w: %w", ErrWriteFailed, err)
	wal.appendFailure.Store(&failure)
	return failure
}

// Delete the WAL file
// Important: only delete the file when running db.Close()
func (wal *WAL) Delete() error {
	// close the file before deletion
	err := wal.Close()
	if err != nil {
		return err
	}
	// delete the file from the disk
	err = wal.fs.Remove(wal.path)
	if errors.Is(err, fs.ErrNotExist) {
		// A failed earlier remove can still remove the name.
		// The goal of a retry is a missing file, so this is success.
		return nil
	}
	return err
}

// appendTransaction writes the file header before the first transaction.
// It writes at [WAL.appendOffset] and advances the WAL size counters.
// It requests a checkpoint, and syncs for it, only when checkpointAllowed is true.
func (wal *WAL) appendTransaction(transaction []byte, checkpointAllowed bool) (bool, error) {
	writeOffset := wal.appendOffset
	bytesWritten := len(transaction)
	// A write that fails can still leave bytes in the file.
	wal.fileKnownEmpty = false
	if writeOffset == 0 {
		if err := wal.writeFileHeader(); err != nil {
			return false, err
		}
		// A checkpoint does not sync its WAL truncate or restart, and an earlier process can have truncated this file without a sync, so storage can still hold old records.
		// Without this sync, a power failure can keep records of the new generation but lose the truncate and the new header.
		// The old header then validates a prefix of the old records, and recovery applies a state older than the main file.
		// SQLite syncs a new WAL header for the same reason (ticket ff5be73dee).
		if wal.headerSyncNeeded && wal.syncOnCheckpoint {
			wal.hasUnsyncedWrites = true
			if err := wal.Sync(); err != nil {
				return false, err
			}
		}
		writeOffset = walFileHeaderSize
		bytesWritten += walFileHeaderSize
	}
	if err := fileio.WriteFullAt(wal.file, transaction, writeOffset); err != nil {
		return false, fmt.Errorf("persist multiple records: %w", err)
	}
	wal.appendOffset = writeOffset + int64(len(transaction))
	wal.hasUnsyncedWrites = true
	wal.bytesSinceCheckpoint += uint64(bytesWritten)

	needsCheckpoint := checkpointAllowed && wal.reachedCheckpointThreshold()
	if wal.syncOnCommit || (needsCheckpoint && wal.syncOnCheckpoint) {
		if err := wal.Sync(); err != nil {
			return false, err
		}
	}

	return needsCheckpoint, nil
}

// startGeneration selects the salt for a WAL that starts again at offset zero.
// Its checksum seed differs from the previous generation, so no record of that generation passes validation.
func (wal *WAL) startGeneration() {
	previous := wal.checksumSeed
	for {
		salt := rand.Uint64()
		seed := saltChecksumSeed(salt)
		if seed != previous {
			wal.salt, wal.checksumSeed = salt, seed
			return
		}
	}
}

// saltChecksumSeed returns the CRC32C checksum of the file encoding of salt.
func saltChecksumSeed(salt uint64) uint32 {
	var data [8]byte
	binary.LittleEndian.PutUint64(data[:], salt)
	return checksum.Sum32(data[:])
}

// writeFileHeader writes the header of the current generation and clears the record header after it.
// A file that a checkpoint kept can hold a record of the earlier generation there.
// Such a record passes the checksum of the new salt only by chance, so the cleared bytes stop recovery until the first commit of the generation.
func (wal *WAL) writeFileHeader() error {
	var data [walFileHeaderSize + HeaderSize]byte
	header := encodeWALFileHeader(wal.salt)
	copy(data[:], header[:])
	if err := fileio.WriteFullAt(wal.file, data[:], 0); err != nil {
		return fmt.Errorf("persist WAL header: %w", err)
	}
	return nil
}

func encodeWALFileHeader(salt uint64) [walFileHeaderSize]byte {
	var header [walFileHeaderSize]byte
	binary.LittleEndian.PutUint32(header[0:4], walFileMagic)
	binary.LittleEndian.PutUint32(header[4:8], page.FormatVersion)
	binary.LittleEndian.PutUint64(header[8:16], salt)
	binary.LittleEndian.PutUint32(header[16:20], checksum.Sum32(header[:16]))
	return header
}

// parseFileHeader returns the salt from the header at the start of WAL file data.
// It reports false when data is shorter than a header or fails its checksum, as zeros or a torn header do.
// A crash can tear a header only before the first sync of its generation, so such a WAL holds no durable commit.
// SQLite also ignores a WAL whose header checksum fails.
// A header with a valid checksum but another magic number or format version is an error.
func parseFileHeader(data []byte) (salt uint64, complete bool, err error) {
	if len(data) < walFileHeaderSize || checksum.Sum32(data[:16]) != binary.LittleEndian.Uint32(data[16:20]) {
		return 0, false, nil
	}
	if binary.LittleEndian.Uint32(data[0:4]) != walFileMagic {
		return 0, false, fmt.Errorf("read WAL magic: %w", page.ErrInvalid)
	}
	if version := binary.LittleEndian.Uint32(data[4:8]); !page.SupportedVersion(version) {
		return 0, false, fmt.Errorf("read WAL format version %d: %w", version, page.ErrVersionMismatch)
	}
	return binary.LittleEndian.Uint64(data[8:16]), true, nil
}

// RecordChecksumSeed returns the record checksum seed of the WAL file that starts with data.
// Use it with [EncodeWALRecord] and [DecodeWALRecord].
func RecordChecksumSeed(data []byte) (uint32, error) {
	salt, complete, err := parseFileHeader(data[:min(len(data), walFileHeaderSize)])
	if err != nil {
		return 0, err
	}
	if !complete {
		return 0, fmt.Errorf("WAL header is incomplete: %w", page.ErrInvalid)
	}
	return saltChecksumSeed(salt), nil
}

func (wal *WAL) reachedCheckpointThreshold() bool {
	return wal.bytesSinceCheckpoint >= wal.checkpointThresholdBytes
}

// ReadNode borrows the node stored in a verified committed WAL record.
// pageSize is the database's physical page size. The record must remain unchanged while the result is in use.
func (record *CommittedPage) ReadNode(pageSize int64) (btree.Node, error) {
	if record.Payload == nil {
		return btree.Node{}, ErrRecordPayloadRequired
	}
	return btree.ReadNodeImage(record.Payload, record.Header.PageID, pageSize, true, false)
}
