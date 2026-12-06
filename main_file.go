package kvlite

import (
	"errors"
	"fmt"
	"io"
	"math"
	"os"

	"github.com/Issaminu/kvlite/internal/btree"
	"github.com/Issaminu/kvlite/internal/fileio"
	"github.com/Issaminu/kvlite/internal/page"
)

// mainFile is the main file of a database: the open file, its read-only mapping, and the failure that stops writes to it.
// A database has one mainFile. A memory database has no file.
// Writers, checkpoints, and maintenance hold the exclusive database operation lock, and only they change it.
// Read operations hold that lock shared, so the mapping does not change while they use it.
type mainFile struct {
	file fileio.File
	// mapping holds the mapped bytes of the file, or nil when reads use ReadAt.
	mapping []byte
	// failure holds the failed write or explicit sync that stops later data operations.
	failure error
}

// readPages returns count consecutive pages of size pageSize from pageID, through the mapping, or with ReadAt when the mapping does not hold them.
// Mapped bytes stay valid while the caller holds the database operation lock.
func (f *mainFile) readPages(pageSize int64, pageID page.ID, count int) ([]byte, error) {
	if pageSize <= 0 || uint64(pageID) > uint64(math.MaxInt64)/uint64(pageSize) {
		return nil, fmt.Errorf("read page %d offset: %w", pageID, page.ErrInvalid)
	}
	offset := int64(pageID) * pageSize
	size := int64(count) * pageSize
	if data, ok := f.mappedBytes(offset, size); ok {
		return data, nil
	}
	data := make([]byte, int(size))
	if err := f.readAt(data, offset); err != nil {
		return nil, err
	}
	return data, nil
}

// mappedBytes returns size bytes of the mapping at offset.
// It returns false when the mapping does not hold all of those bytes.
func (f *mainFile) mappedBytes(offset, size int64) ([]byte, bool) {
	if offset > int64(len(f.mapping)) || size > int64(len(f.mapping))-offset {
		return nil, false
	}
	return f.mapping[offset : offset+size : offset+size], true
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

// readNodePages returns the pages of the node at pageID, in the committed state of meta and allocation.
// A node takes one or more consecutive pages, and only the header in its first page gives the count.
// So it reads the first page, checks that the node is in the file and allocated, and then gets all its pages.
// Through a mapping, the second step only makes a longer slice. Without one, it is a second read, which can return a different header.
// The caller checks the header again (see [btree.ReadNodeImage]), so it finds such a change.
func (f *mainFile) readNodePages(meta *page.Meta, allocation *allocationBitmap, pageID page.ID) ([]byte, error) {
	data, err := f.readPages(meta.PageSize(), pageID, 1)
	if err != nil {
		return nil, err
	}
	count, err := btree.EncodedNodePageCount(data, pageID, meta.PageSize())
	if err != nil {
		return nil, fmt.Errorf("read node %d: %w", pageID, err)
	}
	if pageID > meta.LastPage() || uint64(count) > uint64(meta.LastPage())+1-uint64(pageID) {
		return nil, ErrInvalid
	}
	if !allocation.ownsNodePages(pageID, count) {
		return nil, fmt.Errorf("node %d has free or reserved storage: %w", pageID, ErrInvalid)
	}
	if count > 1 {
		return f.readPages(meta.PageSize(), pageID, count)
	}
	return data, nil
}

// stopWrites records a failed write or sync, which stops later data operations, and returns the error.
// The caller must hold the exclusive database operation lock.
func (f *mainFile) stopWrites(err error) error {
	f.failure = fmt.Errorf("%w: %w", ErrDatabaseWriteFailed, err)
	return f.failure
}

// mapWholeFile maps the whole file for reads.
// File reads remain available if mapping fails.
// A file of a test FS is mapped only when it implements [fileio.Mapper]. Otherwise its reads use ReadAt.
// The caller must hold the exclusive database operation lock, or own a handle that Open did not return yet.
func (f *mainFile) mapWholeFile() error {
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
	f.mapping = data
	return nil
}

// unmap releases one read-only mapping of the file.
func (f *mainFile) unmap(data []byte) error {
	if mapper, ok := f.file.(fileio.Mapper); ok {
		return mapper.Unmap(data)
	}
	return systemUnmapMainFile(data)
}

// unmapAll releases the mapping.
// The caller must make sure that no read operation uses it.
// Later reads use ReadAt, until [mainFile.mapWholeFile] maps the file again.
func (f *mainFile) unmapAll() error {
	if len(f.mapping) == 0 {
		f.mapping = nil
		return nil
	}
	if err := f.unmap(f.mapping); err != nil {
		return err
	}
	f.mapping = nil
	return nil
}

// refreshMapping replaces a mapping that cannot represent the current file.
// The caller must hold the exclusive database operation lock.
func (f *mainFile) refreshMapping() error {
	followsWrites := f.mappingFollowsWrites()
	info, err := f.file.Stat()
	if err != nil {
		// A mapping that does not show later writes can hold old file bytes after a write.
		// Remove it, so reads use the file until the next refresh.
		if !followsWrites {
			err = errors.Join(err, f.unmapAll())
		}
		return err
	}
	if followsWrites && int64(len(f.mapping)) == info.Size() {
		return nil
	}
	if err := f.unmapAll(); err != nil {
		return err
	}
	return f.mapWholeFile()
}

// mappingFollowsWrites reports whether a mapping of the file shows later writes to the file.
func (f *mainFile) mappingFollowsWrites() bool {
	if mapper, ok := f.file.(fileio.Mapper); ok {
		return mapper.MappingFollowsWrites()
	}
	return systemMappingFollowsWrites
}
