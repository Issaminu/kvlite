package wal

import (
	"encoding/binary"
	"fmt"
	"io"
	"slices"

	"github.com/Issaminu/kvlite/internal/btree"
	"github.com/Issaminu/kvlite/internal/checksum"
	"github.com/Issaminu/kvlite/internal/fileio"
	"github.com/Issaminu/kvlite/internal/page"
)

// checkpointWriteBatchBytes bounds combined writes and retained checkpoint buffers.
// A larger single node can use temporary storage or several writes.
const checkpointWriteBatchBytes int64 = 1 << 20

type Config struct {
	Path string
	// File is the WAL file. Nil means that no WAL file exists yet: the first [WAL.Commit] creates it with Create.
	File fileio.File
	// Create creates the missing WAL file. Nil means that the WAL cannot create one, as for a read-only handle.
	Create                   func() (fileio.File, error)
	FS                       fileio.FS // FS removes the WAL file in [WAL.Delete]. Nil uses [fileio.OSFS].
	PageSize                 int64
	SyncOnCommit             bool
	SyncOnCheckpoint         bool
	CheckpointThresholdBytes uint64
	SyncDirectory            func() error // SyncDirectory makes the names of the database and WAL files durable. The first successful [WAL.Sync] calls it once. Nil means that the WAL does not sync the directory.
}

// CommittedPage is the latest committed image at a node head, allocation page, or metadata page.
// A node image can cover several consecutive physical pages. It holds Node or Payload.
// Allocation and metadata pages hold Payload.
type CommittedPage struct {
	Header RecordHeader
	// Payload holds a recovered node image, a complete allocation page, or encoded metadata.
	Payload []byte
	// Node holds an immutable committed data node from the current process. A page must not hold both Node and Payload.
	Node *btree.MutableNode
}

func New(config Config) *WAL {
	fs := config.FS
	if fs == nil {
		fs = fileio.OSFS{}
	}
	return &WAL{
		path:                     config.Path,
		file:                     config.File,
		create:                   config.Create,
		fileKnownEmpty:           config.File == nil,
		fs:                       fs,
		pageSize:                 config.PageSize,
		syncOnCommit:             config.SyncOnCommit,
		syncOnCheckpoint:         config.SyncOnCheckpoint,
		checkpointThresholdBytes: config.CheckpointThresholdBytes,
		syncDirectory:            config.SyncDirectory,
		nextTxid:                 1,
		// A new handle does not know what an earlier process left in storage.
		headerSyncNeeded: true,
	}
}

// WriteCommittedPages writes complete page images to dst without changing the WAL.
// dataPageChecksums selects checksum calculation for data pages only.
// The caller must keep pages, their nodes, and their payloads unchanged until it returns.
func WriteCommittedPages(dst io.WriterAt, pages map[page.ID]CommittedPage, pageSize int64, dataPageChecksums bool) error {
	records := make([]CommittedPage, 0, len(pages))
	for _, record := range pages {
		records = append(records, record)
	}
	// Sorting lets the writer combine adjacent pages into one I/O operation.
	slices.SortFunc(records, func(left, right CommittedPage) int {
		switch {
		case left.Header.PageID < right.Header.PageID:
			return -1
		case left.Header.PageID > right.Header.PageID:
			return 1
		default:
			return 0
		}
	})
	return writeCheckpointRecordRuns(dst, records, pageSize, dataPageChecksums, nil)
}

// CopyPages writes complete page images to mainFile for a checkpoint.
// records must be in ascending page ID order. dataPageChecksums selects checksum calculation for data pages only.
// When [Config.SyncOnCheckpoint] is true, CopyPages first syncs the WAL, so the WAL can repair a torn main-file write.
// A main-file write failure changes nothing in the WAL, and a later call can retry.
// A WAL sync failure stops the WAL like a failed append (see [WAL.Commit]), and every later call returns that error and writes nothing.
// After a failed sync, the file can lose unsynced records for good, as Linux can after a writeback error.
// Then no WAL can repair a torn main-file write.
func (wal *WAL) CopyPages(mainFile io.WriterAt, records []CommittedPage, dataPageChecksums bool) error {
	if err := wal.AppendFailure(); err != nil {
		return err
	}
	if wal.syncOnCheckpoint {
		if err := wal.Sync(); err != nil {
			return wal.stop(err)
		}
	}
	return writeCheckpointRecordRuns(mainFile, records, wal.pageSize, dataPageChecksums, &wal.checkpointBuffer)
}

// FinishCheckpoint clears the WAL after a checkpoint copied every committed page to the main file.
// A WAL truncate failure returns an error, but the main file then holds every committed page (see [WAL.Truncate]).
func (wal *WAL) FinishCheckpoint() error {
	err := wal.Truncate()
	wal.bytesSinceCheckpoint = 0
	if err != nil {
		return err
	}
	wal.checkpointCount++
	return nil
}

// checkpointRecordPages validates a complete logical image and its storage range.
func checkpointRecordPages(record *CommittedPage, pageSize int64) (int, error) {
	if pageSize <= 0 {
		return 0, page.ErrInvalid
	}
	var count int
	if record.Node != nil {
		if record.Header.Type != RecordTypeNode || page.IsMetaID(record.Header.PageID) || record.Header.PageID != record.Node.PageID() || record.Payload != nil ||
			int64(btree.WALNodeEncodedSize(record.Node)) > MaxNodeImageSize {
			return 0, page.ErrInvalid
		}
		count = btree.NodePageCount(record.Node, pageSize)
		if count == 0 || record.Node.StoragePageCount() != count {
			return 0, page.ErrInvalid
		}
	} else {
		switch record.Header.Type {
		case RecordTypeNode:
			var err error
			count, err = ValidateNodeImage(record.Payload, record.Header.PageID, pageSize)
			if err != nil {
				return 0, err
			}
		case RecordTypeAllocation:
			if int64(len(record.Payload)) != pageSize {
				return 0, page.ErrInvalid
			}
			count = 1
		case RecordTypeMeta:
			if !page.IsMetaID(record.Header.PageID) || int64(len(record.Payload)) > pageSize {
				return 0, page.ErrInvalid
			}
			count = 1
		default:
			return 0, page.ErrInvalid
		}
	}
	maxPages := uint64(int64(^uint64(0)>>1) / pageSize)
	if count <= 0 || uint64(count) > maxPages || uint64(record.Header.PageID) > maxPages-uint64(count) {
		return 0, page.ErrInvalid
	}
	return count, nil
}

// writeCheckpointRecordRuns combines adjacent complete spans into bounded writes.
// Every record names its head. Trailing pages have no separate header or record.
// All ranges are checked before the first write, including overlap after reuse.
func writeCheckpointRecordRuns(mainFile io.WriterAt, records []CommittedPage, pageSize int64, dataPageChecksums bool, reusableBuffer *[]byte) error {
	if len(records) == 0 {
		return nil
	}
	var previousEnd page.ID
	var totalBytes, largestBufferedSpan int64
	for index := range records {
		record := &records[index]
		count, err := checkpointRecordPages(record, pageSize)
		if err != nil {
			return err
		}
		if index != 0 && record.Header.PageID < previousEnd {
			return fmt.Errorf("overlapping WAL spans at page %d: %w", record.Header.PageID, page.ErrInvalid)
		}
		previousEnd = record.Header.PageID + page.ID(count)
		size := int64(count) * pageSize
		totalBytes = min(checkpointWriteBatchBytes, totalBytes+min(size, checkpointWriteBatchBytes))
		if size <= maxRetainedEncodingBufferBytes {
			largestBufferedSpan = max(largestBufferedSpan, size)
		}
	}
	bufferSize := max(totalBytes, largestBufferedSpan)
	var buffer []byte
	var startPageID page.ID
	previousEnd = 0
	flush := func() error {
		if len(buffer) == 0 {
			return nil
		}
		if err := fileio.WriteFullAt(mainFile, buffer, int64(startPageID)*pageSize); err != nil {
			return err
		}
		buffer = buffer[:0]
		return nil
	}
	for index := range records {
		record := &records[index]
		count, _ := checkpointRecordPages(record, pageSize)
		size := int64(count) * pageSize
		if len(buffer) != 0 && (record.Header.PageID != previousEnd || int64(len(buffer))+size > int64(cap(buffer))) {
			if err := flush(); err != nil {
				return err
			}
		}
		if buffer == nil && size <= bufferSize {
			if reusableBuffer != nil && bufferSize <= checkpointWriteBatchBytes {
				if int64(cap(*reusableBuffer)) < bufferSize {
					*reusableBuffer = make([]byte, 0, int(bufferSize))
				}
				buffer = (*reusableBuffer)[:0:int(bufferSize)]
			} else {
				buffer = make([]byte, 0, int(bufferSize))
			}
		}
		previousEnd = record.Header.PageID + page.ID(count)
		if size > int64(cap(buffer)) {
			if err := writeLargeCheckpointSpan(mainFile, record, pageSize, size, dataPageChecksums); err != nil {
				return err
			}
			continue
		}
		if len(buffer) == 0 {
			startPageID = record.Header.PageID
		}
		start := len(buffer)
		buffer = buffer[:start+int(size)]
		span := buffer[start:]
		clear(span)
		if record.Node != nil {
			btree.AppendEncodedWALNode(span[:0], record.Node)
		} else {
			copy(span, record.Payload)
		}
		if record.Header.Type == RecordTypeNode {
			if err := btree.VerifyNodeIDAndSetChecksum(span, record.Header.PageID, dataPageChecksums); err != nil {
				return err
			}
		}
	}
	return flush()
}

// writeLargeCheckpointSpan keeps padding and checksum storage bounded even for
// a maximum-size node. The compact image stays private and unchanged.
func writeLargeCheckpointSpan(dst io.WriterAt, record *CommittedPage, pageSize, spanSize int64, checksums bool) error {
	image := record.Payload
	if record.Node != nil {
		image = btree.EncodeWALNode(record.Node)
	}
	if record.Header.Type != RecordTypeNode {
		return page.ErrInvalid
	}
	var header [btree.NodeHeaderSize]byte
	copy(header[:], image)
	var zeros [4096]byte
	var sum uint32
	if checksums {
		sum = checksum.Sum32(image[:14], image[18:])
		for remaining := spanSize - int64(len(image)); remaining > 0; {
			n := min(remaining, int64(len(zeros)))
			sum = checksum.Update32(sum, zeros[:n])
			remaining -= n
		}
		if sum == 0 {
			sum = 1
		}
	}
	binary.LittleEndian.PutUint32(header[14:18], sum)
	writer := io.NewOffsetWriter(dst, int64(record.Header.PageID)*pageSize)
	if err := fileio.WriteFull(writer, header[:]); err != nil {
		return err
	}
	if err := fileio.WriteFull(writer, image[btree.NodeHeaderSize:]); err != nil {
		return err
	}
	for remaining := spanSize - int64(len(image)); remaining > 0; {
		n := min(remaining, int64(len(zeros)))
		if err := fileio.WriteFull(writer, zeros[:n]); err != nil {
			return err
		}
		remaining -= n
	}
	return nil
}

// LastTxID returns the ID of the last committed or recovered transaction, or zero when there is none.
func (wal *WAL) LastTxID() TxID {
	return wal.nextTxid - 1
}

type Stats struct {
	CheckpointThresholdBytes uint64
	BytesSinceCheckpoint     uint64
	TotalBytesWritten        uint64
	CommitCount              uint64
	CheckpointCount          uint64
	NextTxID                 TxID
}

func (wal *WAL) Stats() Stats {
	return Stats{
		CheckpointThresholdBytes: wal.checkpointThresholdBytes,
		BytesSinceCheckpoint:     wal.bytesSinceCheckpoint,
		TotalBytesWritten:        wal.totalBytesWritten,
		CommitCount:              wal.commitCount,
		CheckpointCount:          wal.checkpointCount,
		NextTxID:                 wal.nextTxid,
	}
}

// Size returns the current WAL file size in bytes.
// It returns zero when a read-only database has no WAL file.
func (wal *WAL) Size() (int64, error) {
	if wal.file == nil {
		return 0, nil
	}
	info, err := wal.file.Stat()
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}

func (wal *WAL) SetCheckpointThresholdBytes(threshold uint64) {
	wal.checkpointThresholdBytes = threshold
}

// SetSyncFileForTesting replaces the WAL sync operation so tests can inject
// deterministic sync failures and count sync calls. Production code does not use it.
func (wal *WAL) SetSyncFileForTesting(syncFile func() error) {
	wal.syncFile = syncFile
}

// FileForTesting exposes the WAL file for tests that inject file-operation failures.
// Production code must use WAL methods instead.
func (wal *WAL) FileForTesting() fileio.File {
	return wal.file
}

// ReplaceFileForTesting replaces the WAL file for tests that inject file-operation failures.
// Production code should not use it.
func (wal *WAL) ReplaceFileForTesting(file fileio.File) {
	wal.file = file
}

// Close closes the WAL file.
// A second call does nothing, so [WAL.Delete] can retry the removal after a failure.
func (wal *WAL) Close() error {
	if wal.file == nil || wal.closed {
		return nil
	}
	err := wal.file.Close()
	if err == nil {
		wal.closed = true
		wal.checkpointBuffer = nil
	}
	return err
}
