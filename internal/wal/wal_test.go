package wal

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"slices"
	"testing"
	"weak"

	"github.com/Issaminu/kvlite/internal/btree"
	"github.com/Issaminu/kvlite/internal/checksum"
	"github.com/Issaminu/kvlite/internal/fileio"
	"github.com/Issaminu/kvlite/internal/page"
)

// noPatchBase gives a commit no patch base, so each page gets a complete image.
func noPatchBase(page.ID) (CommittedPage, bool) {
	return CommittedPage{}, false
}

// testPages stands in for the database index in WAL tests.
// It keeps the newest committed image of each page, which is the patch base of the next commit.
type testPages map[page.ID]CommittedPage

func (pages testPages) base(pageID page.ID) (CommittedPage, bool) {
	committed, ok := pages[pageID]
	return committed, ok
}

// commit commits one transaction to log and keeps its pages, as the database does.
// It returns a copy of the committed list, and it releases the list of the WAL, as the database does after it publishes the pages.
func (pages testPages) commit(log *WAL, nodes []NodeRecord, allocationPages []AllocationRecord, encodedMeta []byte) (TxID, []CommittedPage, bool, error) {
	txid, committed, needsCheckpoint, err := log.Commit(nodes, allocationPages, encodedMeta, pages.base, true)
	committed = slices.Clone(committed)
	log.ReleasePages()
	for _, record := range committed {
		pages[record.Header.PageID] = record
	}
	return txid, committed, needsCheckpoint, err
}

// load keeps a recovered complete image, as database recovery does.
func (pages testPages) load(record WALRecord) {
	pages[record.Header.PageID] = CommittedPage{Header: record.Header, Payload: record.Payload}
}

// checkpoint copies every kept page to mainFile and clears the WAL, as a database checkpoint that no snapshot holds back does.
// A failed copy keeps the WAL and the pages for a retry.
func (pages testPages) checkpoint(log *WAL, mainFile io.WriterAt, checksums bool) error {
	records := slices.SortedFunc(maps.Values(pages), func(left, right CommittedPage) int {
		return cmp.Compare(left.Header.PageID, right.Header.PageID)
	})
	if err := log.CopyPages(mainFile, records, checksums); err != nil {
		return err
	}
	clear(pages)
	return log.FinishCheckpoint()
}

func TestWALValidationErrors(t *testing.T) {
	if _, err := EncodedWALRecordSize(&WALRecord{Payload: make([]byte, 65)}, 64); !errors.Is(err, ErrRecordPayloadTooLarge) {
		t.Fatalf("oversized record: got %v, want ErrRecordPayloadTooLarge", err)
	}

	log := New(Config{PageSize: 64})
	if _, err := log.encodeTransaction([]NodeRecord{{}}, nil, nil, 1, noPatchBase); !errors.Is(err, ErrRecordPayloadTooLarge) {
		t.Fatalf("node without image: got %v, want ErrRecordPayloadTooLarge", err)
	}
	if _, err := readCommittedNode(log, &CommittedPage{}); !errors.Is(err, ErrRecordPayloadRequired) {
		t.Fatalf("page without payload: got %v, want ErrRecordPayloadRequired", err)
	}
}

func TestWALCommit_WritesDatabaseFormatHeader(t *testing.T) {
	walFile, err := os.CreateTemp(t.TempDir(), "wal")
	if err != nil {
		t.Fatal(err)
	}
	defer walFile.Close()

	log := New(Config{File: walFile, PageSize: 64})
	if _, _, _, err := log.Commit(nil, nil, []byte("metadata"), noPatchBase, true); err != nil {
		t.Fatal(err)
	}

	var header [walFileHeaderSize]byte
	if _, err := walFile.ReadAt(header[:], 0); err != nil {
		t.Fatal(err)
	}
	if got := binary.LittleEndian.Uint32(header[0:4]); got != walFileMagic {
		t.Fatalf("WAL magic: got %x, want %x", got, walFileMagic)
	}
	if got := binary.LittleEndian.Uint32(header[4:8]); got != page.FormatVersion {
		t.Fatalf("WAL format version: got %d, want %d", got, page.FormatVersion)
	}
}

// A header with a valid checksum but another magic number or format version is an error.
// A header that fails its checksum is torn or zero, and a crash tears a header only before its generation has a durable commit, so the WAL holds nothing.
func TestWALReadRecords_ChecksFileHeader(t *testing.T) {
	testCases := []struct {
		name    string
		change  func([]byte)
		wantErr error
	}{
		{
			name: "magic",
			change: func(header []byte) {
				header[0] ^= 0xff
				binary.LittleEndian.PutUint32(header[16:20], checksum.Sum32(header[:16]))
			},
			wantErr: page.ErrInvalid,
		},
		{
			name: "newer minor version",
			change: func(header []byte) {
				binary.LittleEndian.PutUint32(header[4:8], page.FormatVersion+1<<16)
				binary.LittleEndian.PutUint32(header[16:20], checksum.Sum32(header[:16]))
			},
		},
		{
			name: "newer major version",
			change: func(header []byte) {
				binary.LittleEndian.PutUint32(header[4:8], page.FormatVersion+1)
				binary.LittleEndian.PutUint32(header[16:20], checksum.Sum32(header[:16]))
			},
			wantErr: page.ErrVersionMismatch,
		},
		{
			name: "torn",
			change: func(header []byte) {
				clear(header[17:])
			},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			walFile, err := os.CreateTemp(t.TempDir(), "wal")
			if err != nil {
				t.Fatal(err)
			}
			defer walFile.Close()

			header := encodeWALFileHeader(1)
			testCase.change(header[:])
			if _, err := walFile.Write(header[:]); err != nil {
				t.Fatal(err)
			}

			log := New(Config{File: walFile, PageSize: 64})
			if records, err := log.ReadRecords(); !errors.Is(err, testCase.wantErr) || len(records) != 0 {
				t.Fatalf("ReadRecords: %d records, error %v, want error %v", len(records), err, testCase.wantErr)
			}
		})
	}
}

func TestWALReadRecords_IgnoresRecordsFromEarlierGeneration(t *testing.T) {
	path := t.TempDir() + "/wal"
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	log := New(Config{File: file, PageSize: 64, SyncOnCommit: true, CheckpointThresholdBytes: 1 << 20})
	// The first generation has three transactions of equal size.
	for _, value := range []string{"old-1", "old-2", "old-3"} {
		if _, _, _, err := log.Commit(nil, nil, []byte(value), noPatchBase, true); err != nil {
			t.Fatal(err)
		}
	}
	earlier, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// A checkpoint clears the WAL. The second generation has one transaction of the same size.
	if err := log.Truncate(); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := log.Commit(nil, nil, []byte("new-1"), noPatchBase, true); err != nil {
		t.Fatal(err)
	}
	current, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(current) >= len(earlier) {
		t.Fatalf("second generation size %d, want less than %d", len(current), len(earlier))
	}

	// A crash kept the new bytes but lost the truncate, so the earlier tail follows the new transaction.
	crashed := append(bytes.Clone(current), earlier[len(current):]...)
	crashPath := t.TempDir() + "/crashed-wal"
	if err := os.WriteFile(crashPath, crashed, 0600); err != nil {
		t.Fatal(err)
	}
	crashFile, err := os.Open(crashPath)
	if err != nil {
		t.Fatal(err)
	}
	defer crashFile.Close()
	records, err := New(Config{File: crashFile, PageSize: 64}).ReadRecords()
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 3 {
		t.Fatalf("recovered %d records, want the 3 records of the second generation", len(records))
	}
	newTxID := records[0].Header.TxID
	for _, record := range records {
		if record.Header.TxID != newTxID {
			t.Fatalf("recovered transaction %d from an earlier generation after transaction %d", record.Header.TxID, newTxID)
		}
	}
	if !bytes.Equal(records[0].Payload, []byte("new-1")) {
		t.Fatalf("recovered payload %q, want %q", records[0].Payload, "new-1")
	}
}

func TestWALReadRecords_ZeroFilledHeaderIsEmpty(t *testing.T) {
	header := encodeWALFileHeader(1)
	for _, test := range []struct {
		name string
		data []byte
	}{
		// A crash during the first commit of a generation can keep the file size without the written bytes.
		{name: "zero-filled", data: make([]byte, 256)},
		// A crash can also keep only part of the header.
		{name: "short", data: header[:12]},
	} {
		t.Run(test.name, func(t *testing.T) {
			path := t.TempDir() + "/wal"
			if err := os.WriteFile(path, test.data, 0600); err != nil {
				t.Fatal(err)
			}
			file, err := os.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			records, err := New(Config{File: file, PageSize: 64}).ReadRecords()
			if err != nil || len(records) != 0 {
				t.Fatalf("incomplete WAL header: got %d records and error %v, want an empty WAL", len(records), err)
			}
		})
	}
}

func TestWALCommit_NewGenerationChangesSalt(t *testing.T) {
	path := t.TempDir() + "/wal"
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	log := New(Config{File: file, PageSize: 64, CheckpointThresholdBytes: 1 << 20})
	if _, _, _, err := log.Commit(nil, nil, []byte("first"), noPatchBase, true); err != nil {
		t.Fatal(err)
	}
	first := log.checksumSeed
	// A commit after a checkpoint starts a new generation in the same WAL.
	if err := log.Truncate(); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := log.Commit(nil, nil, []byte("second"), noPatchBase, true); err != nil {
		t.Fatal(err)
	}
	second := log.checksumSeed
	if second == first {
		t.Fatalf("generation after truncate: seed %d, previous %d", second, first)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if seed, err := RecordChecksumSeed(data); err != nil || seed != second {
		t.Fatalf("file header seed: got %d and error %v, want %d", seed, err, second)
	}

	// A reopened database reads the old salt before it clears the WAL, so its next generation differs too.
	reopened := New(Config{File: file, PageSize: 64, CheckpointThresholdBytes: 1 << 20})
	if _, err := reopened.ReadRecords(); err != nil {
		t.Fatal(err)
	}
	if err := reopened.Truncate(); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := reopened.Commit(nil, nil, []byte("third"), noPatchBase, true); err != nil {
		t.Fatal(err)
	}
	if third := reopened.checksumSeed; third == second {
		t.Fatalf("generation after reopen: seed %d, previous %d", third, second)
	}
}

func TestWALCommit_DoesNotUseCurrentFilePosition(t *testing.T) {
	walFile, err := os.CreateTemp(t.TempDir(), "wal")
	if err != nil {
		t.Fatal(err)
	}
	defer walFile.Close()

	log := New(Config{
		File:                     walFile,
		PageSize:                 64,
		CheckpointThresholdBytes: 1 << 20,
	})
	first := []byte("first")
	if _, _, _, err := log.Commit(nil, nil, first, noPatchBase, true); err != nil {
		t.Fatal(err)
	}
	firstSize, err := walFile.Seek(0, io.SeekEnd)
	if err != nil {
		t.Fatal(err)
	}

	const unrelatedPosition = int64(3)
	if _, err := walFile.Seek(unrelatedPosition, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	second := []byte("second")
	if _, _, _, err := log.Commit(nil, nil, second, noPatchBase, true); err != nil {
		t.Fatal(err)
	}

	position, err := walFile.Seek(0, io.SeekCurrent)
	if err != nil {
		t.Fatal(err)
	}
	if position != unrelatedPosition {
		t.Fatalf("file position after commit: got %d, want %d", position, unrelatedPosition)
	}
	info, err := walFile.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() <= firstSize {
		t.Fatalf("WAL size after second commit: got %d, want more than %d", info.Size(), firstSize)
	}
}

func TestWALCommit_SyncFailureRestoresAppendOffset(t *testing.T) {
	walFile, err := os.CreateTemp(t.TempDir(), "wal")
	if err != nil {
		t.Fatal(err)
	}
	defer walFile.Close()

	log := New(Config{
		File:                     walFile,
		PageSize:                 64,
		SyncOnCommit:             true,
		CheckpointThresholdBytes: 1 << 20,
	})
	syncErr := errors.New("injected sync failure")
	log.syncFile = func() error { return syncErr }
	encodedMeta := []byte("value")
	if _, _, _, err := log.Commit(nil, nil, encodedMeta, noPatchBase, true); !errors.Is(err, syncErr) {
		t.Fatalf("first commit error: got %v, want %v", err, syncErr)
	}
	if log.appendOffset != 0 {
		t.Fatalf("append offset after failed commit: got %d, want 0", log.appendOffset)
	}
	if got := log.Stats().TotalBytesWritten; got != 0 {
		t.Fatalf("total WAL bytes after failed commit: got %d, want 0", got)
	}

	log.syncFile = nil
	if _, _, _, err := log.Commit(nil, nil, encodedMeta, noPatchBase, true); !errors.Is(err, ErrWriteFailed) {
		t.Fatalf("commit after failed append: got %v, want ErrWriteFailed", err)
	}

	// A reopened database gets a new WAL. It appends at the restored offset.
	reopened := New(Config{
		File:                     walFile,
		PageSize:                 64,
		SyncOnCommit:             true,
		CheckpointThresholdBytes: 1 << 20,
	})
	if _, err := reopened.ReadRecords(); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := reopened.Commit(nil, nil, encodedMeta, noPatchBase, true); err != nil {
		t.Fatal(err)
	}
	info, err := walFile.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != reopened.appendOffset {
		t.Fatalf("WAL size after retry: got %d, append offset %d", info.Size(), reopened.appendOffset)
	}
	if got := reopened.Stats().TotalBytesWritten; got != uint64(info.Size()) {
		t.Fatalf("total WAL bytes after retry: got %d, want %d", got, info.Size())
	}
}

func TestWALCommit_SyncFailureDoesNotUseFilePosition(t *testing.T) {
	walFile, err := os.CreateTemp(t.TempDir(), "wal")
	if err != nil {
		t.Fatal(err)
	}
	defer walFile.Close()

	log := New(Config{
		File:                     walFile,
		PageSize:                 64,
		SyncOnCommit:             true,
		CheckpointThresholdBytes: 1 << 20,
	})
	syncErr := errors.New("injected sync failure")
	log.syncFile = func() error { return syncErr }
	const unrelatedPosition = int64(3)
	if _, err := walFile.Seek(unrelatedPosition, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	encodedMeta := []byte("value")
	if _, _, _, err := log.Commit(nil, nil, encodedMeta, noPatchBase, true); !errors.Is(err, syncErr) {
		t.Fatalf("commit error: got %v, want %v", err, syncErr)
	}
	position, err := walFile.Seek(0, io.SeekCurrent)
	if err != nil {
		t.Fatal(err)
	}
	if position != unrelatedPosition {
		t.Fatalf("file position after rollback: got %d, want %d", position, unrelatedPosition)
	}
}

func TestWALTruncate_ResetsAppendOffset(t *testing.T) {
	walFile, err := os.CreateTemp(t.TempDir(), "wal")
	if err != nil {
		t.Fatal(err)
	}
	defer walFile.Close()

	log := New(Config{
		File:                     walFile,
		PageSize:                 64,
		CheckpointThresholdBytes: 1 << 20,
	})
	encodedMeta := []byte("value")
	if _, _, _, err := log.Commit(nil, nil, encodedMeta, noPatchBase, true); err != nil {
		t.Fatal(err)
	}
	if log.appendOffset == 0 {
		t.Fatal("commit did not advance append offset")
	}

	if err := log.Truncate(); err != nil {
		t.Fatal(err)
	}
	if log.appendOffset != 0 {
		t.Fatalf("append offset after truncate: got %d, want 0", log.appendOffset)
	}
	if _, _, _, err := log.Commit(nil, nil, encodedMeta, noPatchBase, true); err != nil {
		t.Fatal(err)
	}
	info, err := walFile.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != log.appendOffset {
		t.Fatalf("WAL size after truncate and commit: got %d, append offset %d", info.Size(), log.appendOffset)
	}
}

// A failed truncate can still change the size, so the next commit must not append at the old offset.
// It starts a new generation at offset zero and syncs the header first.
func TestWALTruncate_FailureStartsANewGeneration(t *testing.T) {
	walFile, err := os.CreateTemp(t.TempDir(), "wal")
	if err != nil {
		t.Fatal(err)
	}
	log := &WAL{file: walFile, appendOffset: 73}
	if err := walFile.Close(); err != nil {
		t.Fatal(err)
	}

	if err := log.Truncate(); err == nil {
		t.Fatal("truncate on closed WAL succeeded")
	}
	if log.appendOffset != 0 || log.fileKnownEmpty || !log.headerSyncNeeded {
		t.Fatalf("after a failed truncate: append offset %d, file known empty %t, header sync needed %t", log.appendOffset, log.fileKnownEmpty, log.headerSyncNeeded)
	}
}

// A new generation syncs its header only when storage can still hold records of an earlier generation.
// That is true for the first generation of a handle and after a truncate without a sync.
func TestWALCommit_SyncsHeaderOnlyAfterAnUnsyncedTruncate(t *testing.T) {
	walFile, err := os.CreateTemp(t.TempDir(), "wal")
	if err != nil {
		t.Fatal(err)
	}
	defer walFile.Close()
	log := New(Config{File: walFile, PageSize: 64, SyncOnCommit: true, SyncOnCheckpoint: true, CheckpointThresholdBytes: 1 << 20})
	syncs := 0
	log.SetSyncFileForTesting(func() error { syncs++; return nil })
	expectSyncs := func(step string, want int, run func() error) {
		t.Helper()
		syncs = 0
		if err := run(); err != nil {
			t.Fatalf("%s: %v", step, err)
		}
		if syncs != want {
			t.Fatalf("%s: got %d syncs, want %d", step, syncs, want)
		}
	}
	commit := func() error {
		_, _, _, err := log.Commit(nil, nil, []byte("value"), noPatchBase, true)
		return err
	}

	expectSyncs("first commit of the handle", 2, commit)
	expectSyncs("next commit", 1, commit)
	expectSyncs("sync without a truncate", 0, log.SyncTruncate)
	if err := log.Truncate(); err != nil {
		t.Fatal(err)
	}
	expectSyncs("first commit after an unsynced truncate", 2, commit)
	if err := log.Truncate(); err != nil {
		t.Fatal(err)
	}
	expectSyncs("sync of the truncate", 1, log.SyncTruncate)
	expectSyncs("first commit after a synced truncate", 1, commit)
}

// A checkpoint keeps the WAL file, so the next generation writes over blocks that the file already owns.
// A sync of such a record stores no new block map of the file.
func TestWALFinishCheckpoint_KeepsTheFileForTheNextGeneration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal")
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	log := New(Config{File: file, PageSize: 64, SyncOnCommit: true, SyncOnCheckpoint: true, CheckpointThresholdBytes: 1 << 20})
	for _, value := range []string{"old-1", "old-2", "old-3"} {
		if _, _, _, err := log.Commit(nil, nil, []byte(value), noPatchBase, true); err != nil {
			t.Fatal(err)
		}
	}
	before, err := file.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if err := log.FinishCheckpoint(); err != nil {
		t.Fatal(err)
	}
	after, err := file.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if after.Size() != before.Size() || log.appendOffset != 0 {
		t.Fatalf("after the checkpoint: file length %d, append offset %d, want length %d and offset 0", after.Size(), log.appendOffset, before.Size())
	}
	if _, _, _, err := log.Commit(nil, nil, []byte("new-1"), noPatchBase, true); err != nil {
		t.Fatal(err)
	}
	records, err := New(Config{File: file, PageSize: 64}).ReadRecords()
	if err != nil {
		t.Fatal(err)
	}
	if len(records) == 0 || !bytes.Equal(records[0].Payload, []byte("new-1")) {
		t.Fatalf("recovered %d records, want the records of the new generation first", len(records))
	}
	for _, record := range records {
		if record.Header.TxID != records[0].Header.TxID {
			t.Fatalf("recovered transaction %d of an earlier generation after transaction %d", record.Header.TxID, records[0].Header.TxID)
		}
	}
}

// A WAL longer than twice the checkpoint threshold goes back to zero length, so one large transaction does not keep its disk space.
func TestWALFinishCheckpoint_TruncatesALongFile(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "wal")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	log := New(Config{File: file, PageSize: 64, CheckpointThresholdBytes: 16})
	if _, _, _, err := log.Commit(nil, nil, bytes.Repeat([]byte{1}, 64), noPatchBase, false); err != nil {
		t.Fatal(err)
	}
	if err := log.FinishCheckpoint(); err != nil {
		t.Fatal(err)
	}
	info, err := file.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != 0 {
		t.Fatalf("file length after the checkpoint of a long WAL: %d, want 0", info.Size())
	}
}

// After a checkpoint that keeps the file, SyncTruncate writes and syncs the header of the next generation.
// The first commit then needs no header sync, and recovery ignores the records of the earlier generation.
// A failed sync leaves the header unsynced, so the first commit writes and syncs it again.
func TestWALSyncTruncate_WritesTheHeaderOfTheNextGeneration(t *testing.T) {
	for _, failSync := range []bool{false, true} {
		t.Run(fmt.Sprintf("failSync=%t", failSync), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "wal")
			file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0600)
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			log := New(Config{File: file, PageSize: 64, SyncOnCommit: true, SyncOnCheckpoint: true, CheckpointThresholdBytes: 1 << 20})
			syncs, syncErr := 0, error(nil)
			log.SetSyncFileForTesting(func() error {
				syncs++
				if syncErr != nil {
					return syncErr
				}
				return file.Sync()
			})
			commit := func(value string) {
				t.Helper()
				if _, _, _, err := log.Commit(nil, nil, []byte(value), noPatchBase, true); err != nil {
					t.Fatal(err)
				}
			}
			commit("old-1")
			commit("old-2")
			oldSalt := log.salt
			if err := log.FinishCheckpoint(); err != nil {
				t.Fatal(err)
			}
			syncs = 0
			if failSync {
				syncErr = errors.New("sync failed")
			}
			err = log.SyncTruncate()
			if (err != nil) != failSync || syncs != 1 {
				t.Fatalf("SyncTruncate: error %v after %d syncs, want 1 sync and failure %t", err, syncs, failSync)
			}
			syncErr = nil
			if !failSync {
				var header [walFileHeaderSize]byte
				if _, err := file.ReadAt(header[:], 0); err != nil {
					t.Fatal(err)
				}
				salt, complete, err := parseFileHeader(header[:])
				if err != nil || !complete || salt == oldSalt || salt != log.salt {
					t.Fatalf("header after SyncTruncate: salt %d, complete %t, error %v; old salt %d, current salt %d", salt, complete, err, oldSalt, log.salt)
				}
			}
			syncs = 0
			commit("new-1")
			if want := map[bool]int{false: 1, true: 2}[failSync]; syncs != want {
				t.Fatalf("first commit of the next generation: %d syncs, want %d", syncs, want)
			}
			records, err := New(Config{File: file, PageSize: 64}).ReadRecords()
			if err != nil {
				t.Fatal(err)
			}
			if len(records) == 0 || !bytes.Equal(records[0].Payload, []byte("new-1")) {
				t.Fatalf("recovered %d records, want the records of the new generation first", len(records))
			}
			for _, record := range records {
				if record.Header.TxID != records[0].Header.TxID {
					t.Fatalf("recovered transaction %d of an earlier generation", record.Header.TxID)
				}
			}
		})
	}
}

// A checkpoint keeps the records of the earlier generation after the new ones.
// The checksum seed of a new salt rejects such a record only with a high probability, but its transaction ID is always smaller.
// So recovery stops at the first record with a smaller transaction ID than the record before it.
func TestWALReadRecords_StopsAtAnOlderTransaction(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal")
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	log := New(Config{File: file, PageSize: 64, CheckpointThresholdBytes: 1 << 20})
	for _, value := range []string{"tx-1", "tx-2", "tx-3"} {
		if _, _, _, err := log.Commit(nil, nil, []byte(value), noPatchBase, true); err != nil {
			t.Fatal(err)
		}
	}
	// Model an old record that passes the checksum of the current salt.
	older := appendEncodedPayloadRecord(nil, RecordHeader{Type: RecordTypeMeta, TxID: 2}, []byte("tx-2"), log.checksumSeed)
	older = appendEncodedPayloadRecord(older, RecordHeader{Type: RecordTypeCommit, TxID: 2}, nil, log.checksumSeed)
	if _, err := file.WriteAt(older, log.appendOffset); err != nil {
		t.Fatal(err)
	}
	records, err := New(Config{File: file, PageSize: 64}).ReadRecords()
	if err != nil {
		t.Fatal(err)
	}
	if last := records[len(records)-1].Header.TxID; last != 3 {
		t.Fatalf("last recovered transaction %d, want 3", last)
	}
}

// The header of a generation that goes over an earlier generation also clears the record header after it.
// Until the first commit of the new generation, recovery then stops at that cleared record.
func TestWALSyncTruncate_ClearsTheFirstRecordHeader(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal")
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	log := New(Config{File: file, PageSize: 64, SyncOnCommit: true, SyncOnCheckpoint: true, CheckpointThresholdBytes: 1 << 20})
	if _, _, _, err := log.Commit(nil, nil, []byte("old-1"), noPatchBase, true); err != nil {
		t.Fatal(err)
	}
	if err := log.FinishCheckpoint(); err != nil {
		t.Fatal(err)
	}
	if err := log.SyncTruncate(); err != nil {
		t.Fatal(err)
	}
	cleared := make([]byte, HeaderSize)
	if _, err := file.ReadAt(cleared, walFileHeaderSize); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(cleared, make([]byte, HeaderSize)) {
		t.Fatalf("first record header after the new WAL header: %x, want zeros", cleared)
	}
}

// Open truncates the WAL of every writable handle.
// A WAL that was empty at open needs no system call, but a WAL with any bytes, even a torn header, does.
func TestWALTruncate_SkipsOnlyAFileKnownToBeEmpty(t *testing.T) {
	header := encodeWALFileHeader(1)
	for _, test := range []struct {
		name     string
		content  []byte
		wantCall bool
	}{
		{name: "empty"},
		{name: "torn header", content: header[:3], wantCall: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			walFile, err := os.CreateTemp(t.TempDir(), "wal")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := walFile.Write(test.content); err != nil {
				t.Fatal(err)
			}
			log := New(Config{Path: walFile.Name(), File: walFile, PageSize: 4096})
			records, err := log.ReadRecords()
			if err != nil || len(records) != 0 {
				t.Fatalf("read records: got %d records and error %v, want none", len(records), err)
			}
			// A closed file fails every system call, so Truncate returns nil only when it makes none.
			if err := walFile.Close(); err != nil {
				t.Fatal(err)
			}
			err = log.Truncate()
			if called := err != nil; called != test.wantCall {
				t.Fatalf("Truncate made a system call: %t (error %v), want %t", called, err, test.wantCall)
			}
		})
	}
}

func TestWALFailedAppendBlocksLaterCommits(t *testing.T) {
	for _, test := range []struct {
		name       string
		closedFile bool
	}{
		{name: "sync failure"},
		// A closed file fails the write and the rollback truncate.
		{name: "write and rollback failure", closedFile: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			walFile, err := os.CreateTemp(t.TempDir(), "wal")
			if err != nil {
				t.Fatal(err)
			}
			defer walFile.Close()
			log := New(Config{File: walFile, PageSize: 64, SyncOnCommit: true, CheckpointThresholdBytes: 1 << 20})
			syncErr := errors.New("injected sync failure")
			log.syncFile = func() error { return syncErr }
			if test.closedFile {
				if err := walFile.Close(); err != nil {
					t.Fatal(err)
				}
			}

			_, _, _, failure := log.Commit(nil, nil, []byte("value"), noPatchBase, true)
			if !errors.Is(failure, ErrWriteFailed) || log.AppendFailure() != failure {
				t.Fatalf("failed append: got %v, stored %v, want ErrWriteFailed", failure, log.AppendFailure())
			}
			if !test.closedFile && !errors.Is(failure, syncErr) {
				t.Fatalf("failed append: got %v, want the sync error %v", failure, syncErr)
			}
			log.syncFile = nil
			if !test.closedFile {
				if err := log.Truncate(); err != nil {
					t.Fatal(err)
				}
			}
			if _, _, _, err := log.Commit(nil, nil, []byte("value"), noPatchBase, true); err != failure {
				t.Fatalf("commit after failed append: got %v, want the first failure %v", err, failure)
			}
		})
	}
}

func TestWALCommitErrorBeforeAppendDoesNotBlockLaterCommits(t *testing.T) {
	walFile, err := os.CreateTemp(t.TempDir(), "wal")
	if err != nil {
		t.Fatal(err)
	}
	defer walFile.Close()
	log := New(Config{File: walFile, PageSize: 64, SyncOnCommit: true, CheckpointThresholdBytes: 1 << 20})

	if _, _, _, err := log.Commit(nil, nil, make([]byte, 65), noPatchBase, true); !errors.Is(err, ErrRecordPayloadTooLarge) || errors.Is(err, ErrWriteFailed) {
		t.Fatalf("oversized metadata: got %v, want only ErrRecordPayloadTooLarge", err)
	}
	if log.AppendFailure() != nil {
		t.Fatalf("encoding error stopped the WAL: %v", log.AppendFailure())
	}
	if _, _, _, err := log.Commit(nil, nil, []byte("value"), noPatchBase, true); err != nil {
		t.Fatalf("commit after encoding error: %v", err)
	}
}

func TestWALReadRecords_InitializesAppendOffsetForRecovery(t *testing.T) {
	path := t.TempDir() + "/wal"
	walFile, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		t.Fatal(err)
	}
	firstLog := New(Config{
		File:                     walFile,
		PageSize:                 64,
		CheckpointThresholdBytes: 1 << 20,
	})
	first := []byte("first")
	if _, _, _, err := firstLog.Commit(nil, nil, first, noPatchBase, true); err != nil {
		t.Fatal(err)
	}
	firstInfo, err := walFile.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if err := walFile.Close(); err != nil {
		t.Fatal(err)
	}

	reopenedFile, err := os.OpenFile(path, os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer reopenedFile.Close()
	recoveredLog := New(Config{
		File:                     reopenedFile,
		PageSize:                 64,
		CheckpointThresholdBytes: 1 << 20,
	})
	records, err := recoveredLog.ReadRecords()
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 3 {
		t.Fatalf("recovered record count: got %d, want 3", len(records))
	}
	if recoveredLog.appendOffset != firstInfo.Size() {
		t.Fatalf("recovered append offset: got %d, want %d", recoveredLog.appendOffset, firstInfo.Size())
	}

	second := []byte("second")
	if _, _, _, err := recoveredLog.Commit(nil, nil, second, noPatchBase, true); err != nil {
		t.Fatal(err)
	}
	secondInfo, err := reopenedFile.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if secondInfo.Size() <= firstInfo.Size() {
		t.Fatalf("WAL size after recovered append: got %d, want more than %d", secondInfo.Size(), firstInfo.Size())
	}
}

func TestWALReadRecords_StopsAtDamagedRecord(t *testing.T) {
	for _, name := range []string{"incomplete", "committed"} {
		t.Run(name, func(t *testing.T) {
			file, err := os.CreateTemp(t.TempDir(), "wal")
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			log := New(Config{File: file, PageSize: 4096})
			if _, _, _, err := log.Commit(nil, nil, []byte("stable"), noPatchBase, true); err != nil {
				t.Fatal(err)
			}
			start := log.appendOffset
			// Later records must stay discarded even when a complete marker follows.
			if _, _, _, err := log.Commit(nil, nil, bytes.Repeat([]byte("p"), 2020), noPatchBase, true); err != nil {
				t.Fatal(err)
			}
			if _, err := file.WriteAt([]byte("x"), start+HeaderSize); err != nil {
				t.Fatal(err)
			}
			if name == "incomplete" {
				if err := file.Truncate(log.appendOffset - HeaderSize - ChecksumSize); err != nil {
					t.Fatal(err)
				}
			}
			records, err := log.ReadRecords()
			if err != nil || len(records) != 3 || !bytes.Equal(records[0].Payload, []byte("stable")) {
				t.Fatalf("earlier committed transaction: got %+v, %v", records, err)
			}
		})
	}
}

func TestWALReadRecords_ReturnsStatError(t *testing.T) {
	walFile, err := os.CreateTemp(t.TempDir(), "wal")
	if err != nil {
		t.Fatal(err)
	}
	log := New(Config{File: walFile, PageSize: 64})
	if err := walFile.Close(); err != nil {
		t.Fatal(err)
	}

	if _, err := log.ReadRecords(); err == nil {
		t.Fatal("read records on closed WAL returned no error")
	}
}

func TestWALReadRecords_AllowsMissingReadOnlyWAL(t *testing.T) {
	log := New(Config{PageSize: 4096})
	records, err := log.ReadRecords()
	if err != nil {
		t.Fatalf("read records without WAL file: %v", err)
	}
	if records != nil {
		t.Fatalf("records without WAL file: got %v, want nil", records)
	}
}

func TestWALEncodeTransaction_ReusesBuffer(t *testing.T) {
	log := &WAL{
		pageSize: 64,
		nextTxid: 1,
	}
	encodedMeta := []byte("value")
	if _, err := log.encodeTransaction(nil, nil, encodedMeta, log.nextTxid, noPatchBase); err != nil {
		t.Fatal(err)
	}

	allocations := testing.AllocsPerRun(100, func() {
		if _, err := log.encodeTransaction(nil, nil, encodedMeta, log.nextTxid, noPatchBase); err != nil {
			panic(err)
		}
	})
	if allocations != 0 {
		t.Fatalf("allocations per warmed encoding: got %.0f, want 0", allocations)
	}
}

func TestWALEncodeTransaction_ReusesBytePatchBuffers(t *testing.T) {
	base := btree.NewLeafNode(2)
	if err := base.InsertEntry(btree.NewEntry(0, []byte("key"), []byte("old-value"))); err != nil {
		t.Fatal(err)
	}
	target := base.Clone()
	if err := target.InsertEntry(btree.NewEntry(0, []byte("key"), []byte("new-value"))); err != nil {
		t.Fatal(err)
	}

	log := New(Config{PageSize: 128})
	pages := testPages{}
	pages.load(WALRecord{Header: RecordHeader{Type: RecordTypeNode, PageID: base.PageID()}, Payload: copyImageForTest(base)})
	nodes := []NodeRecord{{Image: target.Image()}}
	if _, err := log.encodeTransaction(nodes, nil, nil, log.nextTxid, pages.base); err != nil {
		t.Fatal(err)
	}

	allocations := testing.AllocsPerRun(100, func() {
		if _, err := log.encodeTransaction(nodes, nil, nil, log.nextTxid, pages.base); err != nil {
			panic(err)
		}
	})
	if allocations != 0 {
		t.Fatalf("allocations per warmed entry-patch encoding: got %.0f, want 0", allocations)
	}
}

func TestWALCommit_EncodesSmallerBytePatchAndPublishesFinalNode(t *testing.T) {
	walFile, err := os.CreateTemp(t.TempDir(), "wal")
	if err != nil {
		t.Fatal(err)
	}
	defer walFile.Close()

	base := btree.NewLeafNode(2)
	if err := base.InsertEntry(btree.NewEntry(0, []byte("key"), []byte("old-value"))); err != nil {
		t.Fatal(err)
	}
	target := btree.NewLeafNode(2)
	if err := target.InsertEntry(btree.NewEntry(0, []byte("key"), []byte("new-value"))); err != nil {
		t.Fatal(err)
	}
	log := New(Config{File: walFile, PageSize: 128, CheckpointThresholdBytes: 1 << 20})
	pages := testPages{}
	if _, _, _, err := pages.commit(log, []NodeRecord{{Image: base.Image()}}, nil, nil); err != nil {
		t.Fatal(err)
	}
	nodes := []NodeRecord{{

		Image: target.Image(),
	}}
	if _, _, _, err := pages.commit(log, nodes, nil, nil); err != nil {
		t.Fatal(err)
	}

	decoded, err := log.ReadRecords()
	if err != nil {
		t.Fatal(err)
	}
	if len(decoded) != 4 || decoded[0].Header.Type != RecordTypeNode || decoded[2].Header.Type != RecordTypeBytePatch {
		t.Fatalf("decoded WAL records: got %+v, want a complete image followed by a byte patch", decoded)
	}
	patched, err := ApplyBytePatch(copyImageForTest(base), decoded[2].Payload, 128)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(patched, copyImageForTest(target)) {
		t.Fatal("byte patch did not rebuild the final node")
	}
	published, ok := pages.base(target.PageID())
	if !ok || !bytes.Equal(published.Payload, target.Image()) {
		t.Fatal("committed overlay did not keep the final image")
	}
}

func TestWALCommit_EncodesEntryPatchWhenEntryCountChanges(t *testing.T) {
	walFile, err := os.CreateTemp(t.TempDir(), "wal")
	if err != nil {
		t.Fatal(err)
	}
	defer walFile.Close()

	base := btree.NewLeafNode(2)
	if err := base.InsertEntry(btree.NewEntry(0, []byte("key"), []byte("old"))); err != nil {
		t.Fatal(err)
	}
	target := base.Clone()
	if err := target.InsertEntry(btree.NewEntry(0, []byte("next"), []byte("value"))); err != nil {
		t.Fatal(err)
	}
	log := New(Config{File: walFile, PageSize: 128, CheckpointThresholdBytes: 1 << 20})
	pages := testPages{}
	if _, _, _, err := pages.commit(log, []NodeRecord{{Image: base.Image()}}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := pages.commit(log, []NodeRecord{{

		Image: target.Image(),
	}}, nil, nil); err != nil {
		t.Fatal(err)
	}

	decoded, err := log.ReadRecords()
	if err != nil {
		t.Fatal(err)
	}
	if len(decoded) != 4 || decoded[2].Header.Type != RecordTypeEntryPatch {
		t.Fatalf("decoded WAL records: got %+v, want an entry patch after the complete image", decoded)
	}
	if got, want := decoded[2].Payload, appendEntryPatchSet(nil, 0, []byte("next"), []byte("value")); !bytes.Equal(got, want) {
		t.Fatalf("entry patch: got %v, want %v", got, want)
	}
	rebuilt, err := ApplyEntryPatch(base.Image(), decoded[2].Payload)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(rebuilt, target.Image()) {
		t.Fatal("entry patch did not rebuild the final node")
	}
	published, ok := pages.base(target.PageID())
	if !ok || !bytes.Equal(published.Payload, target.Image()) {
		t.Fatalf("committed overlay: got %+v, want the final image", published)
	}
}

func TestWALCommit_EncodesPatchForBranchNode(t *testing.T) {
	walFile, err := os.CreateTemp(t.TempDir(), "wal")
	if err != nil {
		t.Fatal(err)
	}
	defer walFile.Close()

	base := btree.NewRootNode(2, btree.NewLeafNode(3).PageID(), btree.NewLeafNode(4).PageID(), []byte("middle"))
	target := base.Clone()
	target.SetChild(1, 5)
	log := New(Config{File: walFile, PageSize: 128, CheckpointThresholdBytes: 1 << 20})
	pages := testPages{}
	if _, _, _, err := pages.commit(log, []NodeRecord{{Image: base.Image()}}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := pages.commit(log, []NodeRecord{{Image: target.Image()}}, nil, nil); err != nil {
		t.Fatal(err)
	}

	decoded, err := log.ReadRecords()
	if err != nil {
		t.Fatal(err)
	}
	if len(decoded) != 4 || decoded[0].Header.Type != RecordTypeNode || decoded[2].Header.Type != RecordTypeBytePatch {
		t.Fatalf("decoded WAL records: got %+v, want a complete image followed by a byte patch", decoded)
	}
	patched, err := ApplyBytePatch(copyImageForTest(base), decoded[2].Payload, 128)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(patched, copyImageForTest(target)) {
		t.Fatal("byte patch did not rebuild the final branch node")
	}
}

func TestWALCommit_DoesNotRetainLargeEncodingBuffer(t *testing.T) {
	walFile, err := os.CreateTemp(t.TempDir(), "wal")
	if err != nil {
		t.Fatal(err)
	}
	defer walFile.Close()

	const retentionLimit = maxRetainedEncodingBufferBytes
	log := New(Config{
		File:                     walFile,
		PageSize:                 4 << 20,
		CheckpointThresholdBytes: 4 << 20,
	})
	encodedMeta := make([]byte, retentionLimit+1)
	if _, _, _, err := log.Commit(nil, nil, encodedMeta, noPatchBase, true); err != nil {
		t.Fatal(err)
	}
	if capacity := cap(log.encodingBuffer); capacity > retentionLimit {
		t.Fatalf("retained encoding capacity: got %d, want at most %d", capacity, retentionLimit)
	}
}

func TestWALEncodeTransaction_ReusesLargeEncodingBuffer(t *testing.T) {
	// A garbage collection can free the pooled buffer. Stop collections so the reuse is certain.
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	const pageSize = 4096
	nodes := make([]NodeRecord, 2*maxRetainedEncodingBufferBytes/pageSize)
	for index := range nodes {
		node := btree.NewLeafNode(page.ID(3 + index))
		if err := node.InsertEntry(btree.NewEntry(0, []byte("key"), make([]byte, 3900))); err != nil {
			t.Fatal(err)
		}
		nodes[index] = NodeRecord{Image: node.Image()}
	}
	log := &WAL{pageSize: pageSize}
	first, err := log.encodeTransaction(nodes, nil, nil, 1, noPatchBase)
	if err != nil {
		t.Fatal(err)
	}
	if len(first) <= maxRetainedEncodingBufferBytes {
		t.Fatalf("transaction size: got %d, want more than %d", len(first), maxRetainedEncodingBufferBytes)
	}
	// The race detector makes sync.Pool drop some items, so try more than once.
	previous := first
	for attempt := range 20 {
		log.releaseEncodingBuffer()
		if capacity := cap(log.encodingBuffer); capacity > maxRetainedEncodingBufferBytes {
			t.Fatalf("retained encoding capacity: got %d, want at most %d", capacity, maxRetainedEncodingBufferBytes)
		}
		next, err := log.encodeTransaction(nodes, nil, nil, TxID(attempt+2), noPatchBase)
		if err != nil {
			t.Fatal(err)
		}
		if &next[0] == &previous[0] {
			return
		}
		previous = next
	}
	t.Fatal("later large transactions did not reuse the pooled encoding buffer")
}

func TestWALCommit_RetainsBenchmarkSizedEncodingBuffer(t *testing.T) {
	walFile, err := os.CreateTemp(t.TempDir(), "wal")
	if err != nil {
		t.Fatal(err)
	}
	defer walFile.Close()

	const transactionBytes = 1400 << 10
	log := New(Config{
		File:                     walFile,
		PageSize:                 transactionBytes,
		CheckpointThresholdBytes: 4 << 20,
	})
	const recordOverhead = HeaderSize + ChecksumSize
	encodedMeta := make([]byte, (transactionBytes-3*recordOverhead+1)/2)
	if _, _, _, err := log.Commit(nil, nil, encodedMeta, noPatchBase, true); err != nil {
		t.Fatal(err)
	}
	if capacity := cap(log.encodingBuffer); capacity < transactionBytes || capacity > maxRetainedEncodingBufferBytes {
		t.Fatalf("retained encoding capacity: got %d, want %d..%d", capacity, transactionBytes, maxRetainedEncodingBufferBytes)
	}
}

func TestWALCommit_ReusesAllTransactionStorage(t *testing.T) {
	walFile, err := os.CreateTemp(t.TempDir(), "wal")
	if err != nil {
		t.Fatal(err)
	}
	defer walFile.Close()

	log := New(Config{
		File:                     walFile,
		PageSize:                 64,
		CheckpointThresholdBytes: ^uint64(0),
	})
	encodedMeta := []byte("value")
	if _, _, _, err := log.Commit(nil, nil, encodedMeta, noPatchBase, true); err != nil {
		t.Fatal(err)
	}

	allocations := testing.AllocsPerRun(100, func() {
		if _, _, _, err := log.Commit(nil, nil, encodedMeta, noPatchBase, true); err != nil {
			panic(err)
		}
	})
	// Encoding and the append reuse all storage. The database index, not the WAL, allocates the new page versions.
	if allocations != 0 {
		t.Fatalf("allocations per warmed commit: got %.0f, want 0", allocations)
	}
}

func TestWALCommit_PublishesBothMetadataPages(t *testing.T) {
	walFile, err := os.CreateTemp(t.TempDir(), "wal")
	if err != nil {
		t.Fatal(err)
	}
	defer walFile.Close()

	log := New(Config{
		File:                     walFile,
		PageSize:                 64,
		CheckpointThresholdBytes: 1 << 20,
	})
	pages := testPages{}
	encodedMeta := []byte("metadata")

	_, _, needsCheckpoint, err := pages.commit(log, nil, nil, encodedMeta)
	if err != nil {
		t.Fatal(err)
	}
	if needsCheckpoint {
		t.Fatal("small transaction reached the checkpoint threshold")
	}
	stats := log.Stats()
	info, err := walFile.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if stats.TotalBytesWritten != uint64(info.Size()) {
		t.Fatalf("total WAL bytes written: got %d, want %d", stats.TotalBytesWritten, info.Size())
	}
	if got := len(pages); got != 2 {
		t.Fatalf("committed record count: got %d, want 2", got)
	}
	for _, pageID := range [...]page.ID{page.Meta0ID, page.Meta1ID} {
		record, ok := pages.base(pageID)
		if !ok || record.Header.Type != RecordTypeMeta || !bytes.Equal(record.Payload, encodedMeta) {
			t.Fatalf("metadata page %d: found=%t record=%+v", pageID, ok, record)
		}
	}
}

func TestWALCommit_WritesTreeAllocationAndMetadataTogether(t *testing.T) {
	walFile, err := os.CreateTemp(t.TempDir(), "wal")
	if err != nil {
		t.Fatal(err)
	}
	defer walFile.Close()
	mainFile, err := os.CreateTemp(t.TempDir(), "main")
	if err != nil {
		t.Fatal(err)
	}
	defer mainFile.Close()

	log := New(Config{File: walFile, PageSize: 64})
	pages := testPages{}
	image := bytes.Repeat([]byte{0x5a}, 64)
	node := btree.NewLeafNode(3)
	if _, _, _, err := pages.commit(log, []NodeRecord{{Image: node.Image()}}, []AllocationRecord{{PageID: 2, Payload: image}}, []byte("metadata")); err != nil {
		t.Fatal(err)
	}
	records, err := log.ReadRecords()
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 5 || records[0].Header.Type != RecordTypeNode || records[1].Header.Type != RecordTypeAllocation || records[1].Header.PageID != 2 || !bytes.Equal(records[1].Payload, image) || !IsCommitMarker(&records[4]) {
		t.Fatalf("WAL transaction: got %+v", records)
	}
	if committed, ok := pages.base(2); !ok || committed.Header.Type != RecordTypeAllocation || !bytes.Equal(committed.Payload, image) {
		t.Fatalf("committed allocation page: got %+v, found %t", committed, ok)
	}
	if err := pages.checkpoint(log, mainFile, true); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(image))
	if _, err := mainFile.ReadAt(got, 2*64); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, image) {
		t.Fatal("checkpoint did not write the allocation page")
	}
}

func TestWALCommit_InvalidPageDoesNotPublishOrAppend(t *testing.T) {
	walFile, err := os.CreateTemp(t.TempDir(), "wal")
	if err != nil {
		t.Fatal(err)
	}
	defer walFile.Close()

	log := New(Config{File: walFile, PageSize: 64})
	pages := testPages{}
	if _, _, _, err := pages.commit(log, nil, []AllocationRecord{{PageID: 2, Payload: make([]byte, 63)}}, nil); !errors.Is(err, page.ErrInvalid) {
		t.Fatalf("invalid allocation page error: got %v", err)
	}
	if _, ok := pages.base(2); ok {
		t.Fatal("invalid allocation page was published")
	}
	info, err := walFile.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != 0 {
		t.Fatalf("WAL file after invalid page: got %d bytes, want 0", info.Size())
	}
}

func TestWALCheckpoint_WritesCommittedPagesToMainFile(t *testing.T) {
	walFile, err := os.CreateTemp(t.TempDir(), "wal")
	if err != nil {
		t.Fatal(err)
	}
	defer walFile.Close()
	mainFile, err := os.CreateTemp(t.TempDir(), "main")
	if err != nil {
		t.Fatal(err)
	}
	defer mainFile.Close()

	log := New(Config{File: walFile, PageSize: 64})
	pages := testPages{}
	nodes := make([]NodeRecord, 0, 32)
	for index := range 32 {
		pageID := page.ID(33 - index)
		node := btree.NewLeafNode(pageID)
		if err := node.InsertEntry(btree.NewEntry(0, []byte("key"), []byte{byte(pageID)})); err != nil {
			t.Fatal(err)
		}
		nodes = append(nodes, NodeRecord{Image: node.Image()})
	}
	if _, _, _, err := pages.commit(log, nodes, nil, nil); err != nil {
		t.Fatal(err)
	}
	writtenBytes := log.Stats().TotalBytesWritten

	if err := pages.checkpoint(log, mainFile, true); err != nil {
		t.Fatal(err)
	}
	stats := log.Stats()
	if stats.TotalBytesWritten != writtenBytes {
		t.Fatalf("total WAL bytes after checkpoint: got %d, want %d", stats.TotalBytesWritten, writtenBytes)
	}
	if got := stats.CheckpointCount; got != 1 {
		t.Fatalf("checkpoint count: got %d, want 1", got)
	}
	for pageID := page.ID(2); pageID <= 33; pageID++ {
		pageContent := make([]byte, 64)
		if _, err := mainFile.ReadAt(pageContent, int64(pageID)*64); err != nil {
			t.Fatal(err)
		}
		node, err := copyNodeForTest(pageContent, pageID, 64, true)
		if err != nil {
			t.Fatalf("copy checkpoint page %d: %v", pageID, err)
		}
		entry, found, _, err := node.ReadOnly().Lookup([]byte("key"), true)
		if err != nil || !found || !bytes.Equal(entry.Value(), []byte{byte(pageID)}) {
			t.Fatalf("checkpoint page %d entry: found=%t value=%v err=%v", pageID, found, entry.Value(), err)
		}
	}
}

func TestWALRecordCodec_UsesFixedLittleEndianLayout(t *testing.T) {
	record := &WALRecord{
		Header: RecordHeader{
			Type:   RecordTypeNode,
			PageID: page.ID(1),
			TxID:   TxID(2),
		},
		Payload: []byte("xy"),
	}
	// Layout: record type, page ID, transaction ID, content length, content,
	// and the CRC32C checksum of the little-endian generation salt and all preceding bytes.
	want := []byte{
		3,
		1, 0, 0, 0, 0, 0, 0, 0,
		2, 0, 0, 0, 0, 0, 0, 0,
		2, 0, 0, 0,
		'x', 'y',
	}
	const salt uint64 = 0x0807060504030201
	salted := append([]byte{1, 2, 3, 4, 5, 6, 7, 8}, want...)
	wantChecksum := crc32.Checksum(salted, crc32.MakeTable(crc32.Castagnoli))
	want = binary.LittleEndian.AppendUint32(want, wantChecksum)

	seed := saltChecksumSeed(salt)
	encoded, err := EncodeWALRecord(record, int64(len(record.Payload)), seed)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(encoded, want) {
		t.Fatalf("encode WAL record: got %x, want %x", encoded, want)
	}

	decoded, err := DecodeWALRecord(bytes.NewReader(encoded), int64(len(record.Payload)), seed)
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Header != record.Header || !bytes.Equal(decoded.Payload, record.Payload) {
		t.Fatalf("decode WAL record: got %+v, want %+v", decoded, record)
	}
	// The seed of another generation must reject the record.
	if _, err := DecodeWALRecord(bytes.NewReader(encoded), int64(len(record.Payload)), seed+1); !errors.Is(err, page.ErrChecksum) {
		t.Fatalf("decode with another generation: got %v, want checksum error", err)
	}
}

func TestWAL_ByteCounterDoesNotWrapAtMaxInt64(t *testing.T) {
	walFile, err := os.CreateTemp(t.TempDir(), "wal")
	if err != nil {
		t.Fatal(err)
	}
	defer walFile.Close()

	const largestInt64 = 1<<63 - 1
	log := &WAL{
		file:                     walFile,
		bytesSinceCheckpoint:     largestInt64 - 1,
		checkpointThresholdBytes: largestInt64,
	}

	// Two bytes move the counter from one byte below the signed boundary to one
	// byte above it.
	needsCheckpoint, err := log.appendTransaction([]byte{0, 0}, true)
	if err != nil {
		t.Fatal(err)
	}
	if !needsCheckpoint {
		t.Fatal("WAL counter crossed MaxInt64 without starting a checkpoint")
	}
	if log.bytesSinceCheckpoint <= largestInt64 {
		t.Fatalf("WAL byte counter wrapped to %d", log.bytesSinceCheckpoint)
	}
}

func TestWAL_EncodesTransactionWithoutDatabase(t *testing.T) {
	const (
		pageSize      int64 = 64 // The record content must fit inside this page size.
		transactionID TxID  = 1  // A new WAL starts with transaction ID one.
	)

	log := &WAL{
		pageSize: pageSize,
		nextTxid: transactionID,
	}
	transaction, err := log.encodeTransaction(nil, nil, []byte("meta"), transactionID, noPatchBase)
	if err != nil {
		t.Fatal(err)
	}
	reader := bytes.NewReader(transaction)
	firstMeta, err := DecodeWALRecord(reader, pageSize, log.checksumSeed)
	if err != nil {
		t.Fatal(err)
	}
	secondMeta, err := DecodeWALRecord(reader, pageSize, log.checksumSeed)
	if err != nil {
		t.Fatal(err)
	}
	commitMarker, err := DecodeWALRecord(reader, pageSize, log.checksumSeed)
	if err != nil {
		t.Fatal(err)
	}
	if firstMeta.Header.TxID != transactionID || secondMeta.Header.TxID != transactionID || commitMarker.Header.TxID != transactionID {
		t.Fatalf("transaction IDs: first metadata=%d second metadata=%d commit=%d, want %d", firstMeta.Header.TxID, secondMeta.Header.TxID, commitMarker.Header.TxID, transactionID)
	}
	if firstMeta.Header.Type != RecordTypeMeta || firstMeta.Header.PageID != page.Meta0ID || secondMeta.Header.Type != RecordTypeMeta || secondMeta.Header.PageID != page.Meta1ID {
		t.Fatalf("metadata records: first=%+v second=%+v", firstMeta.Header, secondMeta.Header)
	}
	if !IsCommitMarker(commitMarker) {
		t.Fatal("encoded transaction does not end with a commit marker")
	}
}

func TestWALCommit_MultiPageNodeSyncFailureAndRetry(t *testing.T) {
	const pageSize int64 = 64
	original := btree.NewLeafNode(3)
	if err := original.InsertEntry(btree.NewEntry(0, []byte("key"), []byte("old"))); err != nil {
		t.Fatal(err)
	}
	final := original.Clone()
	if err := final.InsertEntry(btree.NewEntry(0, []byte("key"), make([]byte, 200))); err != nil {
		t.Fatal(err)
	}
	final.SetStoragePageCount(nodePageCountForTest(final, pageSize))
	file, err := os.CreateTemp(t.TempDir(), "wal")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	log := New(Config{File: file, PageSize: pageSize, SyncOnCommit: true})
	pages := testPages{}
	if _, _, _, err := pages.commit(log, []NodeRecord{{Image: original.Image()}}, nil, nil); err != nil {
		t.Fatal(err)
	}
	before, err := file.Stat()
	if err != nil {
		t.Fatal(err)
	}
	syncErr := errors.New("injected continuation sync failure")
	log.SetSyncFileForTesting(func() error { return syncErr })
	changes := []NodeRecord{{Image: final.Image()}}
	if _, _, _, err := pages.commit(log, changes, nil, nil); !errors.Is(err, syncErr) {
		t.Fatalf("failed commit: %v", err)
	}
	after, err := file.Stat()
	if err != nil || after.Size() != before.Size() || log.nextTxid != 2 {
		t.Fatalf("failed append was not rolled back: %v", err)
	}
	if record, ok := pages.base(final.PageID()); !ok || !bytes.Equal(record.Payload, original.Image()) || len(pages) != 1 {
		t.Fatal("failed commit changed the overlay")
	}
	log.SetSyncFileForTesting(nil)
	if _, _, _, err := pages.commit(log, changes, nil, nil); !errors.Is(err, ErrWriteFailed) {
		t.Fatalf("commit after failed append: got %v, want ErrWriteFailed", err)
	}

	// A reopened database gets a new WAL. Its retry reuses the transaction ID that the failed commit did not use.
	reopened := New(Config{File: file, PageSize: pageSize, SyncOnCommit: true})
	reopenedPages := testPages{}
	if _, err := reopened.ReadRecords(); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := reopenedPages.commit(reopened, changes, nil, nil); err != nil {
		t.Fatal(err)
	}
	records, err := reopened.ReadRecords()
	if err != nil || len(records) != 4 || reopened.nextTxid != 3 || len(reopenedPages) != 1 {
		t.Fatalf("retry: %d records, %v", len(records), err)
	}
	for _, record := range records[2 : len(records)-1] {
		if record.Header.TxID != 2 || record.Header.Type != RecordTypeNode {
			t.Fatal("retry changed the page record type or transaction ID")
		}
	}
	if !IsCommitMarker(&records[len(records)-1]) || records[len(records)-1].Header.TxID != 2 {
		t.Fatal("retry lacks its commit marker")
	}
}

func TestCommittedPageToNodeRejectsInvalidNodeImage(t *testing.T) {
	const pageSize = 64
	node := nativeLeaf(t, 3, 200, pageSize)
	for _, fault := range []string{"missing", "short", "extra", "checksum", "page-id", "page-type", "body-length"} {
		t.Run(fault, func(t *testing.T) {
			log := New(Config{PageSize: pageSize})
			image := copyImageForTest(node)
			want := btree.ErrInvalid
			switch fault {
			case "missing":
				image = nil
				want = ErrRecordPayloadRequired
			case "short":
				image = image[:len(image)-1]
			case "extra":
				image = append(image, 0)
			case "checksum":
				binary.LittleEndian.PutUint32(image[14:18], 1)
			case "page-id":
				binary.LittleEndian.PutUint64(image[2:10], uint64(node.PageID()+1))
			case "page-type":
				binary.LittleEndian.PutUint16(image[:2], 99)
			case "body-length":
				binary.LittleEndian.PutUint32(image[18:22], 0)
			}
			record := CommittedPage{Header: RecordHeader{Type: RecordTypeNode, PageID: node.PageID()}, Payload: image}
			if _, err := readCommittedNode(log, &record); !errors.Is(err, want) {
				t.Fatalf("read %s: got %v, want %v", fault, err, want)
			}

			if _, _, _, err := lookupCommittedNode(log, &record, []byte("key"), true); !errors.Is(err, want) {
				t.Fatalf("lookup %s: got %v, want %v", fault, err, want)
			}
		})
	}
}

func setNativeSpan(node *btree.MutableNode, pageSize int64) {
	node.SetStoragePageCount(nodePageCountForTest(node, pageSize))
}

func nativeLeaf(t *testing.T, id page.ID, size int, pageSize int64) *btree.MutableNode {
	t.Helper()
	node := btree.NewLeafNode(id)
	if err := node.InsertEntry(btree.NewEntry(0, []byte("key"), bytes.Repeat([]byte{'a'}, size))); err != nil {
		t.Fatal(err)
	}
	setNativeSpan(node, pageSize)
	return node
}

func TestNativeSpanOneRecordAndPatchOwnership(t *testing.T) {
	const pageSize = 4096
	file, err := os.CreateTemp(t.TempDir(), "wal")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	log := New(Config{File: file, PageSize: pageSize})
	pages := testPages{}
	base := nativeLeaf(t, 20, 65536, pageSize)
	if _, _, _, err := pages.commit(log, []NodeRecord{{Image: base.Image()}}, nil, nil); err != nil {
		t.Fatal(err)
	}
	target := base.Clone()
	value := bytes.Clone(base.EntryAt(0).Value())
	value[len(value)-1] = 'b'
	if err := target.InsertEntry(btree.NewEntry(0, []byte("key"), value)); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := pages.commit(log, []NodeRecord{{Image: target.Image()}}, nil, nil); err != nil {
		t.Fatal(err)
	}
	records, err := log.ReadRecords()
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 4 || records[0].Header.Type != RecordTypeNode || records[2].Header.Type != RecordTypeBytePatch {
		t.Fatalf("one full image then one patch: %+v", records)
	}
	if len(records[0].Payload) != base.ImageSize() || len(pages) != 1 {
		t.Fatal("node was split into page records")
	}
	for id := target.PageID() + 1; id < target.PageID()+page.ID(target.StoragePageCount()); id++ {
		if _, ok := pages.base(id); ok {
			t.Fatal("raw tail has an overlay record")
		}
	}
	image, err := ApplyBytePatch(records[0].Payload, records[2].Payload, MaxNodeImageSize)
	if err != nil || !bytes.Equal(image, copyImageForTest(target)) {
		t.Fatalf("logical patch replay: %v", err)
	}
	clear(log.encodingBuffer[:cap(log.encodingBuffer)])
	current, _ := pages.base(target.PageID())
	entry, found, _, err := lookupCommittedNode(log, &current, []byte("key"), true)
	if err != nil || !found || !bytes.Equal(entry.Value(), value) {
		t.Fatalf("published bytes changed: %v", err)
	}
	if base.EntryAt(0).Value()[len(value)-1] != 'a' {
		t.Fatal("patch changed the old node")
	}
}

func TestNativeSpanRecordBounds(t *testing.T) {
	const pageSize = 4096
	header := appendRecordHeader(nil, RecordHeader{Type: RecordTypeNode, PageID: 20, TxID: 1}, 0)
	// The size does not fit in a 32-bit int, so the test writes it into the header directly.
	binary.LittleEndian.PutUint32(header[len(header)-4:], MaxNodeImageSize+1)
	if _, err := DecodeWALRecord(bytes.NewReader(header), pageSize, 0); !errors.Is(err, page.ErrChecksum) {
		t.Fatalf("unbounded node record: %v", err)
	}
	header = appendRecordHeader(nil, RecordHeader{Type: RecordTypeNode, PageID: 20, TxID: 1}, 32<<20)
	if _, err := DecodeWALRecord(bytes.NewReader(header), pageSize, 0); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("missing large payload: %v", err)
	}
	node := nativeLeaf(t, 20, 65536, pageSize)
	image := copyImageForTest(node)
	encoded, err := EncodeWALRecord(&WALRecord{Header: RecordHeader{Type: RecordTypeNode, PageID: node.PageID(), TxID: 1}, Payload: image}, pageSize, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, reader := range []io.Reader{
		bytes.NewReader(encoded),
		io.NewSectionReader(bytes.NewReader(encoded), 0, int64(len(encoded))),
		struct{ io.Reader }{bytes.NewReader(encoded)},
	} {
		decoded, err := DecodeWALRecord(reader, pageSize, 0)
		if err != nil || !bytes.Equal(decoded.Payload, image) {
			t.Fatalf("large record round trip: %v", err)
		}
	}
	if _, err := DecodeWALRecord(struct{ io.Reader }{bytes.NewReader(header)}, pageSize, 0); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("short stream payload: %v", err)
	}
	binary.LittleEndian.PutUint32(image[18:22], 0)
	if _, err := ValidateNodeImage(image, node.PageID(), pageSize); err == nil {
		t.Fatal("image accepted a body length that omits its contents")
	}
}

func TestNativeSpanEntryPatchAndSyncFailure(t *testing.T) {
	const pageSize = 4096
	file, err := os.CreateTemp(t.TempDir(), "wal")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	log := New(Config{File: file, PageSize: pageSize, SyncOnCommit: true, SyncOnCheckpoint: true})
	pages := testPages{}
	base := nativeLeaf(t, 20, 65536, pageSize)
	if _, _, _, err := pages.commit(log, []NodeRecord{{Image: base.Image()}}, nil, nil); err != nil {
		t.Fatal(err)
	}
	target := base.Clone()
	if err := target.InsertEntry(btree.NewEntry(0, []byte("other"), []byte("new"))); err != nil {
		t.Fatal(err)
	}
	setNativeSpan(target, pageSize)
	if _, _, _, err := pages.commit(log, []NodeRecord{{Image: target.Image()}}, nil, nil); err != nil {
		t.Fatal(err)
	}
	records, err := log.ReadRecords()
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 4 || records[2].Header.Type != RecordTypeEntryPatch {
		t.Fatalf("entry insertion did not use a logical patch: %+v", records)
	}
	replayed, err := ApplyEntryPatch(records[0].Payload, records[2].Payload)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(replayed, target.Image()) {
		t.Fatal("large entry patch replay differs")
	}
	failure := errors.New("sync failed")
	log.SetSyncFileForTesting(func() error { return failure })
	changed := target.Clone()
	if err := changed.InsertEntry(btree.NewEntry(0, []byte("other"), []byte("bad"))); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := pages.commit(log, []NodeRecord{{Image: changed.Image()}}, nil, nil); !errors.Is(err, failure) {
		t.Fatalf("failed native commit: %v", err)
	}
	current, _ := pages.base(20)
	if !bytes.Equal(current.Payload, target.Image()) {
		t.Fatal("failed append published its node")
	}
	if _, _, _, err := pages.commit(log, []NodeRecord{{Image: changed.Image()}}, nil, nil); !errors.Is(err, ErrWriteFailed) {
		t.Fatal("failed append did not stop later commits")
	}
}

func TestReadRecordsAppendsBeforeUnusedFileSpace(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "wal")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	log := New(Config{File: file, PageSize: 64})
	if _, _, _, err = log.Commit(nil, nil, []byte("first"), noPatchBase, true); err != nil {
		t.Fatal(err)
	}
	prefix := log.appendOffset
	if err = file.Truncate(16 << 20); err != nil {
		t.Fatal(err)
	}
	records, err := log.ReadRecords()
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 3 || log.appendOffset != prefix {
		t.Fatalf("records=%d, appendOffset=%d, want %d", len(records), log.appendOffset, prefix)
	}
	if _, _, _, err = log.Commit(nil, nil, []byte("second"), noPatchBase, true); err != nil {
		t.Fatal(err)
	}
	records, err = log.ReadRecords()
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 6 {
		t.Fatalf("recovered %d records, want both transactions", len(records))
	}
	if string(records[3].Payload) != "second" {
		t.Fatal("later transaction was lost behind unused file space")
	}
	info, err := file.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != 16<<20 {
		t.Fatalf("read/append changed allocated length: %d", info.Size())
	}
}

func TestWALForceSyncFlushesCleanStateAndStopsOnFailure(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "wal")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	log := New(Config{File: file, PageSize: 4096})
	calls := 0
	log.SetSyncFileForTesting(func() error { calls++; return nil })
	for range 2 {
		if err := log.ForceSync(); err != nil {
			t.Fatal(err)
		}
	}
	if calls != 2 || log.headerSyncNeeded || log.hasUnsyncedWrites {
		t.Fatalf("explicit sync skipped clean state: calls=%d", calls)
	}
	failure := errors.New("forced sync failure")
	log.SetSyncFileForTesting(func() error { calls++; return failure })
	stopped := log.ForceSync()
	if !errors.Is(stopped, ErrWriteFailed) || !errors.Is(stopped, failure) {
		t.Fatalf("forced sync failure: %v", stopped)
	}
	if err := log.ForceSync(); err != stopped || calls != 3 {
		t.Fatalf("failed log retried storage: %v, calls=%d", err, calls)
	}
	if _, _, _, err := log.Commit(nil, nil, nil, noPatchBase, true); err != stopped {
		t.Fatalf("failed log accepted commit: %v", err)
	}
}

func readCommittedNode(log *WAL, record *CommittedPage) (*btree.MutableNode, error) {
	node, err := record.ReadNode(log.pageSize)
	if err != nil {
		return nil, err
	}
	return cloneViewForTest(node, log.pageSize)
}

func lookupCommittedNode(log *WAL, record *CommittedPage, key []byte, includeKey bool) (btree.Entry, bool, page.ID, error) {
	node, err := record.ReadNode(log.pageSize)
	if err != nil {
		return btree.Entry{}, false, 0, err
	}
	return node.Lookup(key, includeKey)
}

// TestReleasePagesDropsCommittedNodes checks that the page list of a Commit does not keep its nodes after the caller released it.
// Without the release, the WAL kept every node of the last commit until the next commit, also after a checkpoint, while the database was idle.
func TestReleasePagesDropsCommittedNodes(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "wal")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	main, err := os.CreateTemp(t.TempDir(), "main")
	if err != nil {
		t.Fatal(err)
	}
	defer main.Close()
	log := New(Config{File: file, PageSize: 4096})
	ref := func() weak.Pointer[btree.MutableNode] {
		node := btree.NewLeafNode(3)
		if err := node.InsertEntry(btree.NewEntry(0, []byte("key"), make([]byte, 3000))); err != nil {
			t.Fatal(err)
		}
		pages := testPages{}
		if _, _, _, err := pages.commit(log, []NodeRecord{{Image: node.Image()}}, nil, nil); err != nil {
			t.Fatal(err)
		}
		if err := pages.checkpoint(log, main, false); err != nil {
			t.Fatal(err)
		}
		return weak.Make(node)
	}()
	runtime.GC()
	runtime.GC()
	if ref.Value() != nil {
		t.Fatalf("a checkpointed node is still reachable: the WAL page list holds %d images", len(log.pending))
	}
	runtime.KeepAlive(log)
}

// TestCommitCreatesTheMissingFile checks the WAL of a handle that found no WAL file: the first Commit creates the file.
// A create failure happens before the append starts, so it changes nothing, and a later Commit can still succeed.
func TestCommitCreatesTheMissingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal")
	injected := errors.New("injected create failure")
	failCreate := true
	creates := 0
	log := New(Config{Path: path, PageSize: 4096, Create: func() (fileio.File, error) {
		creates++
		if failCreate {
			return nil, injected
		}
		return os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	}})
	defer log.Close()
	if err := log.Truncate(); err != nil {
		t.Fatalf("truncate without a file: %v", err)
	}
	if err := log.ForceSync(); err != nil {
		t.Fatalf("sync without a file: %v", err)
	}
	if size, err := log.Size(); err != nil || size != 0 {
		t.Fatalf("size without a file: %d, %v", size, err)
	}
	pages := testPages{}
	if _, _, _, err := pages.commit(log, nil, nil, []byte("first")); !errors.Is(err, injected) || errors.Is(err, ErrWriteFailed) {
		t.Fatalf("commit with a failed create: %v, want the create error without ErrWriteFailed", err)
	}
	if log.AppendFailure() != nil {
		t.Fatal("a failed create stopped the WAL")
	}
	failCreate = false
	if _, _, _, err := pages.commit(log, nil, nil, []byte("second")); err != nil {
		t.Fatalf("commit after the create works again: %v", err)
	}
	if _, _, _, err := pages.commit(log, nil, nil, []byte("third")); err != nil {
		t.Fatal(err)
	}
	if creates != 2 {
		t.Fatalf("create calls: %d, want 2 (one failure, then one file for every later commit)", creates)
	}
	records, err := log.ReadRecords()
	if err != nil || len(records) == 0 {
		t.Fatalf("records in the created file: %d, %v", len(records), err)
	}
}
