package engine

import (
	"os"

	"github.com/Issaminu/kvlite/internal/blackout/disk"
	"github.com/Issaminu/kvlite/internal/fileio"
)

// diskFS adapts *disk.FS to fileio.FS while promoting every *disk.FS method.
type diskFS struct{ *disk.FS }

var _ fileio.FS = (*diskFS)(nil)

func newDiskFS(seed uint64, config disk.Config) *diskFS {
	return &diskFS{FS: disk.New(seed, config)}
}

func (fsys *diskFS) OpenFile(name string, flag int, perm os.FileMode) (fileio.File, error) {
	file, err := fsys.FS.OpenFile(name, flag, perm)
	if err != nil {
		return nil, err
	}
	return file, nil
}

func (fsys *diskFS) CreateTemp(dir, pattern string) (fileio.File, string, error) {
	file, name, err := fsys.FS.CreateTemp(dir, pattern)
	if err != nil {
		return nil, "", err
	}
	return file, name, nil
}
