//go:build !aix && !darwin && !dragonfly && !freebsd && !linux && !netbsd && !solaris && !windows

package fileio

import (
	"errors"
	"fmt"
	"os"
)

// MapFile returns ErrUnsupported on platforms without safe memory-mapped file I/O.
// OpenBSD builds this file: it has no unified buffer cache, so a mapping can show old pages after a write to the file.
// SQLite also disables memory-mapped I/O on OpenBSD, because it is known to not work there (sqliteInt.h).
func MapFile(*os.File, int, bool) ([]byte, error) {
	return nil, fmt.Errorf("main-file mapping: %w", errors.ErrUnsupported)
}

// UnmapFile does nothing on platforms without memory-mapped file I/O.
func UnmapFile([]byte) error {
	return nil
}

const MappingFollowsWrites = false

const MappingAllowsWrites = false
