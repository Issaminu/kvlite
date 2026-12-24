package kvlite

import (
	"errors"
	"fmt"
	"io"
	"os"
	"slices"

	"github.com/Issaminu/kvlite/internal/btree"
	"github.com/Issaminu/kvlite/internal/fileio"
	"github.com/Issaminu/kvlite/internal/freelist"
	"github.com/Issaminu/kvlite/internal/mvcc"
	"github.com/Issaminu/kvlite/internal/page"
	"github.com/Issaminu/kvlite/internal/wal"
)

// replayWAL makes committed WAL pages visible in the selected open mode.
// meta and allocation are the recovered committed state, which no snapshot holds yet.
// It omits old allocation segments that a later commit removed from the file tail.
func (db *DB) replayWAL(committed []wal.WALRecord, meta *page.Meta, allocation *freelist.Bitmap) error {
	if len(committed) == 0 {
		return nil
	}
	var latestMetaTxID wal.TxID
	for _, record := range committed {
		if record.Header.Type == wal.RecordTypeMeta {
			latestMetaTxID = record.Header.TxID
		}
	}
	visible := committed[:0]
	for _, record := range committed {
		if record.Header.Type == wal.RecordTypeAllocation && !allocation.IsSegmentHead(record.Header.PageID) {
			pagesPerGroup := allocation.PagesPerGroup()
			frames := page.AllocationSegmentPages(meta.PageSize())
			if record.Header.PageID <= meta.LastPage() || record.Header.PageID%pagesPerGroup >= frames || record.Header.TxID >= latestMetaTxID {
				return fmt.Errorf("allocation WAL record targets page %d: %w", record.Header.PageID, page.ErrInvalid)
			}
			continue
		}
		visible = append(visible, record)
	}
	committed = visible
	if db.options.ReadOnly {
		return db.loadCommittedIntoIndex(committed, meta, allocation)
	}
	return db.ingestWalRecords(committed, meta, allocation)
}

// readOrCreateWal opens the WAL of path and reads its committed prefix.
// It also reports whether the WAL file existed before this call.
// With discard, it clears the WAL instead, because the empty main file holds no database (see open).
// syncDirectory is nil when the handle must not sync the database directory.
func (db *DB) readOrCreateWal(fsys fileio.FS, path string, pageSize int64, syncDirectory func() error, discard bool) (*wal.WAL, []wal.WALRecord, bool, error) {
	// Open supplies the resolved absolute path so symbolic links share one log.
	walPath := path + "-wal"
	var walFile fileio.File
	var err error
	var found bool

	if db.options.ReadOnly {
		walFile, err = fsys.OpenFile(walPath, os.O_RDONLY, 0)
		found = err == nil
	} else {
		// Close removes the WAL, so a cleanly closed database has none.
		// Open does not create it: the first commit does (see createWAL), so a session without commits creates and removes no file.
		walFile, err = fsys.OpenFile(walPath, os.O_RDWR, 0)
		found = err == nil
	}

	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			walFile = nil
		} else {
			return nil, nil, false, err
		}
	}

	var create func() (fileio.File, error)
	if !db.options.ReadOnly {
		if walFile != nil {
			walFile = fileio.MapWALWrites(walFile)
		}
		create = func() (fileio.File, error) { return db.createWAL(fsys, walPath) }
	}
	log := wal.New(wal.Config{
		Path:                     walPath,
		File:                     walFile,
		Create:                   create,
		FS:                       fsys,
		PageSize:                 pageSize,
		SyncOnCommit:             db.options.Synchronous == SyncFull,
		SyncOnCheckpoint:         db.options.Synchronous != SyncNone,
		CheckpointThresholdBytes: db.options.CheckpointThresholdBytes,
		SyncDirectory:            syncDirectory,
	})

	if discard {
		// The first commit of a handle syncs the WAL header before its records, and that sync also makes this truncate durable.
		// So no record of this WAL can come back after a power failure.
		if err := log.Truncate(); err != nil {
			return nil, nil, false, errors.Join(err, log.Close())
		}
		return log, nil, found, nil
	}
	records, err := log.ReadRecords()
	if err != nil {
		return nil, nil, false, errors.Join(err, log.Close())
	}

	return log, records, found, nil
}

// createWAL creates the missing WAL file of a writable handle with the permissions of the main file.
// O_EXCL creates the file and refuses an existing name in one call.
// O_CREATE without O_EXCL also creates the target of a dangling symbolic link, which O_EXCL refuses.
func (db *DB) createWAL(fsys fileio.FS, walPath string) (fileio.File, error) {
	info, err := db.main.File.Stat()
	if err != nil {
		return nil, err
	}
	file, err := fsys.OpenFile(walPath, os.O_RDWR|os.O_CREATE|os.O_EXCL, info.Mode().Perm())
	if errors.Is(err, os.ErrExist) {
		file, err = fsys.OpenFile(walPath, os.O_RDWR|os.O_CREATE, info.Mode().Perm())
	}
	if err != nil {
		return nil, err
	}
	db.directorySynced = false
	return fileio.MapWALWrites(file), nil
}

func (db *DB) ingestWalRecords(committed []wal.WALRecord, meta *page.Meta, allocation *freelist.Bitmap) error {
	committed, err := materializeWALPages(committed, meta, allocation)
	if err != nil {
		return err
	}
	for _, record := range committed {
		// No snapshot exists yet, so the index keeps only the newest image of each page.
		db.index.Push(record.Header.PageID, &mvcc.PageVersion{Page: wal.CommittedPage{Header: record.Header, Payload: record.Payload}})
	}
	return db.checkpointAll(meta)
}

func committedWALRecords(records []wal.WALRecord) []wal.WALRecord {
	committed := make([]wal.WALRecord, 0, len(records))
	pending := make([]wal.WALRecord, 0)

	for _, record := range records {
		if !wal.IsCommitMarker(&record) {
			pending = append(pending, record)
			continue
		}

		matches := len(pending) > 0 && record.Header.TxID != 0 && record.Header.PageID == 0 && len(record.Payload) == 0
		for _, candidate := range pending {
			if candidate.Header.TxID != record.Header.TxID {
				matches = false
				break
			}
		}
		if !matches {
			break
		}

		committed = append(committed, pending...)
		pending = pending[:0]
	}

	return committed
}

// metaFromCommittedRecords returns the newest valid metadata from committed WAL records. It returns nil when the records do not contain metadata.
func metaFromCommittedRecords(committed []wal.WALRecord) (*page.Meta, error) {
	// Scan backward because the newest committed transaction contains the latest metadata generation.
	for _, record := range slices.Backward(committed) {
		if record.Header.Type != wal.RecordTypeMeta || !page.IsMetaID(record.Header.PageID) {
			continue
		}
		meta, err := page.DecodeMeta(record.Payload)
		if err != nil {
			return nil, err
		}
		if err := validateMeta(meta); err != nil {
			return nil, err
		}
		return meta, nil
	}
	return nil, nil
}

// loadCommittedIntoIndex makes committed WAL pages visible to a read-only database.
// It does not change the main file.
func (db *DB) loadCommittedIntoIndex(committed []wal.WALRecord, meta *page.Meta, allocation *freelist.Bitmap) error {
	committed, err := materializeWALPages(committed, meta, allocation)
	if err != nil {
		return err
	}
	// Check all data before any record becomes visible.
	for _, record := range committed {
		if record.Header.Type != wal.RecordTypeNode {
			continue
		}
		if err := btree.ValidateWALNode(record.Payload, record.Header.PageID); err != nil {
			return err
		}
	}
	for _, record := range committed {
		// No snapshot exists yet, so the index keeps only the newest image of each page.
		db.index.Push(record.Header.PageID, &mvcc.PageVersion{Page: wal.CommittedPage{Header: record.Header, Payload: record.Payload}})
	}
	return nil
}

// isWALPageRecord reports whether recordType stores a complete image or a patch of one tree or allocation page.
func isWALPageRecord(recordType wal.RecordType) bool {
	switch recordType {
	case wal.RecordTypeNode, wal.RecordTypeBytePatch, wal.RecordTypeEntryPatch, wal.RecordTypeAllocation:
		return true
	}
	return false
}

// walPageChains returns the indexes of the page records of each page, in file order.
func walPageChains(records []wal.WALRecord) map[page.ID][]int {
	chains := make(map[page.ID][]int)
	for index, record := range records {
		if isWALPageRecord(record.Header.Type) {
			chains[record.Header.PageID] = append(chains[record.Header.PageID], index)
		}
	}
	return chains
}

// materializeWALPages rebuilds the latest complete image of each tree and allocation page from its WAL records.
// It puts one complete record at the position of the last record of each page.
// A later Delete can free a page that has older WAL records. Recovery skips that page.
// A nil allocation skips the checks that need the allocation bits.
func materializeWALPages(records []wal.WALRecord, meta *page.Meta, allocation *freelist.Bitmap) ([]wal.WALRecord, error) {
	chains := walPageChains(records)
	materialized := make([]wal.WALRecord, 0, len(records))
	for index, record := range records {
		if isWALPageRecord(record.Header.Type) {
			chain := chains[record.Header.PageID]
			if chain[len(chain)-1] != index || allocation != nil && !allocation.Allocated(record.Header.PageID) {
				continue
			}
			var err error
			if record, err = materializeWALPage(records, chain, meta.PageSize()); err != nil {
				return nil, err
			}
		}
		materialized = append(materialized, record)
	}
	return visibleWALNodeSpans(materialized, meta, allocation)
}

// visibleWALNodeSpans removes an old node whose head became a newer node's raw
// trailing page. Allocation bits alone cannot distinguish that reuse. Other
// overlaps are invalid. No node can overlap allocation metadata or free pages.
func visibleWALNodeSpans(records []wal.WALRecord, meta *page.Meta, allocation *freelist.Bitmap) ([]wal.WALRecord, error) {
	var nodes []wal.WALRecord
	for _, record := range records {
		if record.Header.Type == wal.RecordTypeNode {
			nodes = append(nodes, record)
		}
	}
	slices.SortFunc(nodes, func(left, right wal.WALRecord) int {
		if left.Header.PageID < right.Header.PageID {
			return -1
		}
		if left.Header.PageID > right.Header.PageID {
			return 1
		}
		return 0
	})
	retired := make(map[page.ID]bool)
	var end page.ID
	var txid wal.TxID
	for _, record := range nodes {
		count, err := wal.ValidateNodeImage(record.Payload, record.Header.PageID, meta.PageSize())
		if err != nil {
			return nil, err
		}
		if record.Header.PageID < end {
			if record.Header.TxID < txid {
				retired[record.Header.PageID] = true
				continue
			}
			return nil, fmt.Errorf("overlapping recovered node at page %d: %w", record.Header.PageID, page.ErrInvalid)
		}
		end = record.Header.PageID + page.ID(count)
		txid = record.Header.TxID
	}
	visible := records[:0]
	for _, record := range records {
		if record.Header.Type == wal.RecordTypeNode {
			if retired[record.Header.PageID] {
				continue
			}
			if allocation != nil {
				count, _ := btree.NodeSpan(record.Payload, record.Header.PageID, meta.PageSize())
				last := record.Header.PageID + page.ID(count) - 1
				if last > meta.LastPage() {
					return nil, page.ErrInvalid
				}
				for id := record.Header.PageID; id <= last; id++ {
					if !allocation.Allocated(id) || allocation.IsSegmentPage(id) {
						return nil, fmt.Errorf("recovered node uses unavailable page %d: %w", id, page.ErrInvalid)
					}
				}
			}
		}
		visible = append(visible, record)
	}
	return visible, nil
}

// materializeWALPage replays the records of one page, at the chain indexes, from the last complete image of the page.
// It returns one complete record of the type of that image, with the header of the last record.
// A later complete image replaces the older records of a page that was reused.
// The first change to a page after a checkpoint is a complete image (see [wal.WAL.Commit]).
// So each patch changes the image that the earlier WAL records of the page give, and byte patches and entry patches can follow each other in any order.
// Recovery never reads a main-file page as the base of a patch: a partial checkpoint can damage that page.
// A patch with no complete image of its page before it is invalid.
// pageSize is the page size of the database.
func materializeWALPage(records []wal.WALRecord, chain []int, pageSize int64) (wal.WALRecord, error) {
	last := records[chain[len(chain)-1]]
	pageID := last.Header.PageID
	first := len(chain) - 1
	for first >= 0 && records[chain[first]].Header.Type != wal.RecordTypeNode && records[chain[first]].Header.Type != wal.RecordTypeAllocation {
		first--
	}
	if first < 0 {
		return wal.WALRecord{}, fmt.Errorf("WAL patch for page %d has no complete image before it: %w", pageID, page.ErrInvalid)
	}
	base := records[chain[first]]
	image := base.Payload
	imageLimit := int64(wal.MaxNodeImageSize)
	if base.Header.Type == wal.RecordTypeAllocation {
		imageLimit = pageSize
		if int64(len(image)) != imageLimit {
			return wal.WALRecord{}, page.ErrInvalid
		}
	} else if _, err := wal.ValidateNodeImage(image, pageID, pageSize); err != nil {
		return wal.WALRecord{}, err
	}
	// An entry patch needs a checked image.
	// The base and the result of an entry patch are checked, and a byte patch can make any bytes.
	checked := true
	for _, index := range chain[first+1:] {
		record := records[index]
		switch record.Header.Type {
		case wal.RecordTypeBytePatch:
			var err error
			if image, err = wal.ApplyBytePatch(image, record.Payload, imageLimit); err != nil {
				return wal.WALRecord{}, fmt.Errorf("apply WAL byte patch for page %d: %w", pageID, err)
			}
			checked = false
		case wal.RecordTypeEntryPatch:
			if base.Header.Type != wal.RecordTypeNode {
				return wal.WALRecord{}, fmt.Errorf("WAL entry patch for allocation page %d: %w", pageID, page.ErrInvalid)
			}
			if !checked {
				if _, err := wal.ValidateNodeImage(image, pageID, pageSize); err != nil {
					return wal.WALRecord{}, fmt.Errorf("read base of WAL entry patch for page %d: %w", pageID, err)
				}
				checked = true
			}
			changed, err := wal.ApplyEntryPatch(image, record.Payload)
			if err != nil {
				return wal.WALRecord{}, fmt.Errorf("apply WAL entry patch for page %d: %w", pageID, err)
			}
			if int64(len(changed)) > imageLimit || btree.SpanPages(int64(len(changed)), pageSize) != btree.SpanPages(int64(len(image)), pageSize) {
				return wal.WALRecord{}, fmt.Errorf("WAL entry patch changes the span of node %d: %w", pageID, page.ErrInvalid)
			}
			image = changed
		}
	}
	if base.Header.Type == wal.RecordTypeNode {
		if _, err := wal.ValidateNodeImage(image, pageID, pageSize); err != nil {
			return wal.WALRecord{}, err
		}
	} else if int64(len(image)) != imageLimit {
		return wal.WALRecord{}, page.ErrInvalid
	}
	last.Header.Type, last.Payload = base.Header.Type, image
	return last, nil
}

// readAllocationBitmap reads the allocation pages named by meta.
// A committed WAL image, changed by the byte patches after it, replaces the main-file image of the same page.
// It reads every bitmap frame in the allocated groups and does not scan tree pages.
// The records must contain only committed WAL records in file order.
// The caller must not change records or their payloads while it uses the returned bitmap.
func (db *DB) readAllocationBitmap(meta *page.Meta, records []wal.WALRecord) (*freelist.Bitmap, error) {
	if err := validateMeta(meta); err != nil {
		return nil, err
	}
	info, err := db.main.File.Stat()
	if err != nil {
		return nil, err
	}
	mainPages := uint64(info.Size() / meta.PageSize())
	var availableLastPage page.ID
	if mainPages != 0 {
		availableLastPage = page.ID(mainPages - 1)
	}
	for _, record := range records {
		if isWALPageRecord(record.Header.Type) {
			last := record.Header.PageID
			if record.Header.Type == wal.RecordTypeAllocation || record.Header.Type == wal.RecordTypeNode {
				count := (int64(len(record.Payload)) + meta.PageSize() - 1) / meta.PageSize()
				if count > 0 && page.ID(count)-1 <= ^page.ID(0)-last {
					last += page.ID(count) - 1
				}
			}
			availableLastPage = max(availableLastPage, last)
		}
	}
	chains := walPageChains(records)
	if meta.LastPage() > availableLastPage {
		return nil, fmt.Errorf("metadata last page %d exceeds main-file and WAL page IDs: %w", meta.LastPage(), page.ErrInvalid)
	}

	probe := freelist.NewBitmapFromSegments(meta.PageSize(), nil)
	segmentCount := int(meta.LastPage()/probe.PagesPerGroup()+1) * probe.SegmentsPerGroup()
	segments := make([]freelist.Segment, segmentCount)
	var groupData []byte
	for index := range segments {
		pageID := probe.SegmentPageID(index)
		if index%probe.SegmentsPerGroup() == 0 {
			groupData = nil
			overlay := false
			for frame := index; frame < index+probe.SegmentsPerGroup(); frame++ {
				if _, found := chains[probe.SegmentPageID(frame)]; found {
					overlay = true
					break
				}
			}
			if !overlay {
				groupData = make([]byte, int64(probe.SegmentsPerGroup())*meta.PageSize())
				if err := fileio.ReadFull(io.NewSectionReader(db.main.File, int64(pageID)*meta.PageSize(), int64(len(groupData))), groupData); err != nil {
					return nil, fmt.Errorf("read allocation group at page %d: %w", pageID, err)
				}
			}
		}
		var data []byte
		if chain, inWAL := chains[pageID]; inWAL {
			record, err := materializeWALPage(records, chain, meta.PageSize())
			if err != nil {
				return nil, err
			}
			if record.Header.Type != wal.RecordTypeAllocation {
				return nil, fmt.Errorf("WAL record type %d for allocation page %d: %w", record.Header.Type, pageID, page.ErrInvalid)
			}
			data = record.Payload
		} else if groupData != nil {
			start := int64(index%probe.SegmentsPerGroup()) * meta.PageSize()
			end := start + meta.PageSize()
			data = groupData[start:end:end]
		} else {
			data = make([]byte, meta.PageSize())
			err = fileio.ReadFull(io.NewSectionReader(db.main.File, int64(pageID)*meta.PageSize(), int64(len(data))), data)
			if err != nil {
				return nil, fmt.Errorf("read allocation page %d: %w", pageID, err)
			}
		}
		segment, err := freelist.DecodeSegment(data, meta.PageSize(), pageID)
		if err != nil {
			return nil, fmt.Errorf("decode allocation page %d: %w", pageID, err)
		}
		segments[index] = segment
	}
	bitmap := freelist.NewBitmapFromSegments(meta.PageSize(), segments)
	if err := bitmap.Validate(meta); err != nil {
		return nil, err
	}
	return bitmap, nil
}
