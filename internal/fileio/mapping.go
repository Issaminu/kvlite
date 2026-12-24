package fileio

import (
	"math"
	"os"
)

// mappingReservationChunkSize is the address-space reservation step. It does not extend the file.
const mappingReservationChunkSize = 1 << 30

// mapDirectFileRegion reserves address space without extending the file.
// Later file growth can reuse this mapping without changing its base address.
// Only its first length bytes can be read or written.
func mapDirectFileRegion(file *os.File, length int, mapFile func(*os.File, int, bool) ([]byte, error)) ([]byte, []byte, error) {
	if length <= 0 {
		return nil, nil, os.ErrInvalid
	}
	reserved := length
	if length <= math.MaxInt-(mappingReservationChunkSize-1) {
		reserved = (length + mappingReservationChunkSize - 1) / mappingReservationChunkSize * mappingReservationChunkSize
	}
	data, err := mapFile(file, reserved, true)
	if err != nil && reserved != length {
		data, err = mapFile(file, length, true)
	}
	if err != nil {
		return nil, nil, err
	}
	return data[:length:length], data, nil
}

const (
	// mappedWALWriteLimit applies to a complete encoded transaction buffer.
	// Larger buffers use ordinary writes, which avoid the cost of large mapped copies.
	mappedWALWriteLimit = 16 << 10
	// mappedWALGrowthSize limits file-growth calls during a WAL generation.
	// It covers the default checkpoint threshold on a host with 16 KiB OS pages.
	mappedWALGrowthSize int64 = 16 << 20
	// mappedWALPopulateSize is the part of the WAL mapping that one populate call prepares ahead of the append offset.
	// A copy into a mapped page that the process did not touch yet stops for a page fault, which costs more than the copy of one record.
	mappedWALPopulateSize int64 = 1 << 20
)

// MapWALWrites selects mapped byte writes for a writable native file.
// Custom files and platforms without writable mappings keep ordinary file I/O.
func MapWALWrites(file File) File {
	if native, ok := file.(*os.File); ok && MappingAllowsWrites {
		return &MappedWALFile{File: native, fileSize: -1}
	}
	return file
}

// MappedWALFile copies small appends into shared file bytes.
// The mapping makes WAL appends cheaper; it does not serve reads.
// Only recovery reads the WAL file, and it uses ordinary file reads.
// Each commit appends its records to the WAL.
// WriteAt enters the kernel for each commit, and that call can cost more than a complete small commit.
// A copy into the mapping enters the kernel only on the first write to each new page.
// After the copy, the bytes are in the OS page cache, the same as after WriteAt.
// A process crash therefore loses no commit, and a sync of the file makes the bytes durable.
// The WAL owns record boundaries, append offsets, and storage synchronization.
// Stat and ReadAt still expose the whole file, including unused allocated space.
// Calls must be serialized. Truncate and Close release the complete mapping first.
// All file-length changes must go through this value.
type MappedWALFile struct {
	*os.File
	backing       []byte
	fileSize      int64 // Last known file length. A negative value requires a new Stat call.
	mappingFailed bool  // A failed mapping keeps later writes on ordinary file I/O.
	populatedEnd  int64 // populatedEnd is the end of the mapped range that a populate call already prepared.
}

// Mapped reports whether file currently holds an active writable mapping.
func (file *MappedWALFile) Mapped() bool {
	return len(file.backing) != 0
}

func (file *MappedWALFile) WriteAt(data []byte, offset int64) (int, error) {
	if offset < 0 || offset > math.MaxInt64-int64(len(data)) {
		return 0, os.ErrInvalid
	}
	if len(data) == 0 {
		return 0, nil
	}
	// Offset zero writes the generation header or rewrites recovered records.
	// Keep this path ordinary, so a log of large transactions needs no mapping.
	end := offset + int64(len(data))
	if offset == 0 || len(data) > mappedWALWriteLimit || file.mappingFailed || end > int64(math.MaxInt) {
		return file.writeAt(data, offset)
	}
	if file.fileSize < 0 {
		info, err := file.File.Stat()
		if err != nil {
			return 0, err
		}
		file.fileSize = info.Size()
	}
	if file.fileSize > int64(math.MaxInt) {
		return file.writeAt(data, offset)
	}
	if end > file.fileSize {
		if end > math.MaxInt64-(mappedWALGrowthSize-1) {
			return file.writeAt(data, offset)
		}
		size := (end + mappedWALGrowthSize - 1) / mappedWALGrowthSize * mappedWALGrowthSize
		if size > int64(math.MaxInt) {
			return file.writeAt(data, offset)
		}
		// File growth must finish before a copy can touch the added bytes.
		// An error can still change the file length, so discard the cached size first.
		file.fileSize = -1
		if err := file.File.Truncate(size); err != nil {
			return 0, err
		}
		file.fileSize = size
	}
	if end > int64(len(file.backing)) {
		if err := file.unmap(); err != nil {
			return 0, err
		}
		_, backing, err := mapDirectFileRegion(file.File, int(file.fileSize), MapFile)
		if err != nil {
			file.mappingFailed = true
			return file.writeAt(data, offset)
		}
		file.backing = backing
	}
	if end > file.populatedEnd {
		// Prepare the next part of the mapping in one call, so the next records do not fault page by page.
		// The range starts at the page of the append offset: the pages before it hold records that are already written.
		// The advice needs a page-aligned start, and the prepared range can end inside a page when the file length is not page aligned, as after recovery.
		pageSize := int64(os.Getpagesize())
		start := max(file.populatedEnd, offset) / pageSize * pageSize
		limit := min(file.fileSize, (end/mappedWALPopulateSize+1)*mappedWALPopulateSize)
		populateWrites(file.backing[start:limit])
		file.populatedEnd = limit
	}
	return copy(file.backing[offset:end], data), nil
}

func (file *MappedWALFile) writeAt(data []byte, offset int64) (int, error) {
	n, err := file.File.WriteAt(data, offset)
	if err != nil {
		file.fileSize = -1
	} else if file.fileSize >= 0 {
		file.fileSize = max(file.fileSize, offset+int64(n))
	}
	return n, err
}

func (file *MappedWALFile) unmap() error {
	// A new mapping or a truncated file has no prepared pages.
	file.populatedEnd = 0
	if len(file.backing) == 0 {
		return nil
	}
	if err := UnmapFile(file.backing); err != nil {
		return err
	}
	file.backing = nil
	return nil
}

func (file *MappedWALFile) Truncate(size int64) error {
	if err := file.unmap(); err != nil {
		return err
	}
	file.fileSize = -1
	if err := file.File.Truncate(size); err != nil {
		return err
	}
	file.fileSize = size
	return nil
}

func (file *MappedWALFile) Sync() error {
	return SyncData(file.File)
}

func (file *MappedWALFile) Close() error {
	if err := file.unmap(); err != nil {
		return err
	}
	return file.File.Close()
}
