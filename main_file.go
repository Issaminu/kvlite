package kvlite

import (
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"sync/atomic"

	"github.com/Issaminu/kvlite/internal/btree"
	"github.com/Issaminu/kvlite/internal/fileio"
	"github.com/Issaminu/kvlite/internal/page"
	"github.com/Issaminu/kvlite/internal/wal"
)

// mainFile is the main file of a database: the open file, its read-only mappings, and the failure that stops writes to it.
// A database has one mainFile, and all its snapshots read through it. A memory database has no file.
// Writers, checkpoints, and maintenance hold the exclusive database operation lock, and only they change it.
// Read operations load the current mapping and the failure without a lock.
type mainFile struct {
	file fileio.File
	// mapping is the current mapping, or nil when reads use ReadAt.
	// Only the writer stores a new one, and it never changes a published one.
	mapping atomic.Pointer[fileMapping]
	// replaced holds earlier mappings that running read operations can still hold; only the writer uses them.
	replaced []replacedMapping
	// writes counts the checkpoints that wrote pages. Readers load it without a lock.
	writes atomic.Uint64
	// failure holds the failed write or explicit sync that stops later data operations.
	// Read operations load it without a lock.
	failure atomic.Pointer[error]
}

// fileMapping is one published mapping of the main file.
type fileMapping struct {
	data []byte // never empty: the writer publishes no mapping when the file has no mapped bytes
	// writes is mainFile.writes when the writer made data (see [mainFile.mappedBytes]).
	writes uint64
	// followsWrites is true when the mapping shows later writes to the file, as a shared mapping on Unix does.
	followsWrites bool
}

// bytes returns the mapped bytes of m, or nil when m is nil.
func (m *fileMapping) bytes() []byte {
	if m == nil {
		return nil
	}
	return m.data
}

// replacedMapping is a mapping that the writer replaced while newest was the transaction ID of the newest snapshot.
// A read operation on that snapshot or an older one can still read it.
type replacedMapping struct {
	data   []byte
	newest wal.TxID
}

// readPages returns count consecutive pages of size pageSize from pageID, through mapping, or with ReadAt when mapping does not hold them.
// Mapped bytes stay valid until the read operation unpins its snapshot (see [DB.unmapReplacedMappings]).
func (f *mainFile) readPages(mapping *fileMapping, pageSize int64, pageID page.ID, count int) ([]byte, error) {
	if pageSize <= 0 || uint64(pageID) > uint64(math.MaxInt64)/uint64(pageSize) {
		return nil, fmt.Errorf("read page %d offset: %w", pageID, page.ErrInvalid)
	}
	offset := int64(pageID) * pageSize
	size := int64(count) * pageSize
	if data, ok := f.mappedBytes(mapping, offset, size); ok {
		return data, nil
	}
	data := make([]byte, int(size))
	if err := f.readAt(data, offset); err != nil {
		return nil, err
	}
	return data, nil
}

// mappedBytes returns size bytes of the mapping at offset.
// It returns false when the mapping does not hold all of those bytes, or when the mapping can hold an old page.
// A mapping that does not show later writes, as on Windows, can hold an old page after a later checkpoint write.
// So after such a write, reads of that mapping use the file, which holds the page that the snapshot reads.
// The bytes that the mapping returned earlier stay unchanged, so values that a reader already holds stay valid.
func (f *mainFile) mappedBytes(mapping *fileMapping, offset, size int64) ([]byte, bool) {
	if mapping == nil || offset > int64(len(mapping.data)) || size > int64(len(mapping.data))-offset {
		return nil, false
	}
	if !mapping.followsWrites && mapping.writes != f.writes.Load() {
		return nil, false
	}
	return mapping.data[offset : offset+size : offset+size], true
}

// readAt fills data from the file at offset.
// A read that ends before data is full returns [io.ErrUnexpectedEOF].
func (f *mainFile) readAt(data []byte, offset int64) error {
	n, err := f.file.ReadAt(data, offset)
	if err != nil {
		if errors.Is(err, io.EOF) && n > 0 {
			return io.ErrUnexpectedEOF
		}
		return err
	}
	if n != len(data) {
		return io.ErrUnexpectedEOF
	}
	return nil
}

// readNodePages returns the pages of the node at pageID, as snapshot s sees them.
// A node takes one or more consecutive pages, and only the header in its first page gives the count.
// So it reads the first page, checks that the node is in the file and allocated in s, and then gets all its pages.
// Through a mapping, the second step only makes a longer slice. Without one, it is a second read, which can return a different header.
// The caller checks the header again (see [btree.ReadNodeImage]), so it finds such a change.
// Every mapping shows the same file, and a replaced mapping stays valid while a read operation that was pinned before the replacement runs (see [DB.unmapReplacedMappings]).
func (f *mainFile) readNodePages(s *snapshot, pageID page.ID) ([]byte, error) {
	mapping := f.mapping.Load()
	meta := s.meta
	data, err := f.readPages(mapping, meta.PageSize(), pageID, 1)
	if err != nil {
		return nil, err
	}
	count, err := btree.NodeSpan(data, pageID, meta.PageSize())
	if err != nil {
		return nil, fmt.Errorf("read node %d: %w", pageID, err)
	}
	if pageID > meta.LastPage() || uint64(count) > uint64(meta.LastPage())+1-uint64(pageID) {
		return nil, ErrInvalid
	}
	if !s.allocation.ownsNodePages(pageID, count) {
		return nil, fmt.Errorf("node %d has free or reserved storage: %w", pageID, ErrInvalid)
	}
	if count > 1 {
		data, err = f.readPages(mapping, meta.PageSize(), pageID, count)
		if err != nil {
			return nil, err
		}
	}
	if err := btree.CheckNodeChecksumMode(data, meta.DataPageChecksums()); err != nil {
		return nil, fmt.Errorf("read data node %d: %w", pageID, err)
	}
	return data, nil
}

// stopWrites records a failed write or sync, which stops later data operations, and returns the error.
// The caller must hold the exclusive database operation lock.
func (f *mainFile) stopWrites(err error) error {
	failure := fmt.Errorf("%w: %w", ErrDatabaseWriteFailed, err)
	f.failure.Store(&failure)
	return failure
}

// mapWholeFile maps the whole file for reads and publishes it as the current mapping.
// File reads remain available if mapping fails.
// A file of a test FS is mapped only when it implements [fileio.Mapper]. Otherwise its reads use ReadAt.
// The caller must hold the exclusive database operation lock, or own a handle that Open did not return yet.
func (f *mainFile) mapWholeFile() error {
	f.mapping.Store(nil)
	mapper, isMapper := f.file.(fileio.Mapper)
	osFile, isOSFile := f.file.(*os.File)
	if !isMapper && !isOSFile {
		return nil
	}
	info, err := f.file.Stat()
	if err != nil {
		return err
	}
	if info.Size() == 0 || info.Size() > int64(math.MaxInt) {
		return nil
	}
	var data []byte
	if isMapper {
		data, err = mapper.Map(int(info.Size()))
	} else {
		data, err = systemMapMainFile(osFile, int(info.Size()), false)
	}
	if err != nil {
		return nil
	}
	f.mapping.Store(&fileMapping{data: data, writes: f.writes.Load(), followsWrites: f.mappingFollowsWrites()})
	return nil
}

// unmap releases one read-only mapping of the file.
func (f *mainFile) unmap(data []byte) error {
	if mapper, ok := f.file.(fileio.Mapper); ok {
		return mapper.Unmap(data)
	}
	return systemUnmapMainFile(data)
}

// unmapAll releases the current mapping and every replaced mapping.
// The caller must make sure that no read operation uses them.
// It publishes no mapping, so later read operations use ReadAt.
func (f *mainFile) unmapAll() error {
	for len(f.replaced) != 0 {
		last := len(f.replaced) - 1
		if err := f.unmap(f.replaced[last].data); err != nil {
			return err
		}
		f.replaced[last] = replacedMapping{}
		f.replaced = f.replaced[:last]
	}
	if current := f.mapping.Load(); current != nil {
		if err := f.unmap(current.data); err != nil {
			return err
		}
	}
	f.mapping.Store(nil)
	return nil
}

// refreshMapping replaces the current mapping when the file size changed or a non-coherent mapping became stale after a checkpoint write.
// newest is the transaction ID of the newest snapshot, which a read operation that holds the replaced mapping can use.
// The replaced mapping stays valid until no read operation can hold its bytes (see [DB.unmapReplacedMappings]).
// The caller must hold the exclusive database operation lock.
func (f *mainFile) refreshMapping(newest wal.TxID) error {
	info, err := f.file.Stat()
	if err != nil {
		// A read operation ignores a stale non-coherent mapping (see [mainFile.mappedBytes]), so it can stay.
		return err
	}
	current := f.mapping.Load()
	if int64(len(current.bytes())) == info.Size() && (current == nil || current.followsWrites || current.writes == f.writes.Load()) {
		return nil
	}
	if current != nil {
		f.replaced = append(f.replaced, replacedMapping{data: current.data, newest: newest})
	}
	return f.mapWholeFile()
}

// unmapReplaced releases each replaced mapping that no read operation can still hold bytes of.
// oldestRead is the transaction ID of the oldest snapshot that a read operation pins, or [math.MaxUint64] when none does.
// A mapping that fails to unmap stays in the list, and a later call tries again.
// The caller must hold the exclusive database operation lock.
func (f *mainFile) unmapReplaced(oldestRead wal.TxID) {
	kept := f.replaced[:0]
	for _, replaced := range f.replaced {
		if oldestRead <= replaced.newest || f.unmap(replaced.data) != nil {
			kept = append(kept, replaced)
		}
	}
	clear(f.replaced[len(kept):])
	f.replaced = kept
}

// mappingFollowsWrites reports whether a mapping of the file shows later writes to the file.
func (f *mainFile) mappingFollowsWrites() bool {
	if mapper, ok := f.file.(fileio.Mapper); ok {
		return mapper.MappingFollowsWrites()
	}
	return systemMappingFollowsWrites
}

// unmapReplacedMappings releases each replaced mapping of the main file that no read operation can still hold bytes of.
// The caller must hold the exclusive database operation lock.
func (db *DB) unmapReplacedMappings() {
	if len(db.main.replaced) == 0 {
		return
	}
	db.main.unmapReplaced(db.index.oldestRead())
}

// detachMappingsForShrink unmaps all main-file mappings when no reader is pinned, so Truncate is safe on both Unix and Windows.
// It reports whether zero mappings remain. The caller must hold the exclusive database operation lock.
func (db *DB) detachMappingsForShrink() bool {
	db.unmapReplacedMappings()
	if db.main.mapping.Load() == nil && len(db.main.replaced) == 0 {
		return true
	}
	if len(db.main.replaced) != 0 || db.index.oldestRead() != math.MaxUint64 {
		// An active reader can hold a mapping; leave the current mapping in place instead of piling up replaced views.
		return false
	}
	if current := db.main.mapping.Swap(nil); current != nil {
		db.main.replaced = append(db.main.replaced, replacedMapping{data: current.data, newest: db.index.newestTxID()})
	}
	db.unmapReplacedMappings()
	return len(db.main.replaced) == 0
}
