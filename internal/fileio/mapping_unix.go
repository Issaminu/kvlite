//go:build aix || darwin || dragonfly || freebsd || linux || netbsd || solaris

package fileio

import (
	"os"

	"golang.org/x/sys/unix"
)

// MapFile maps the first length bytes of file into the process address space.
func MapFile(file *os.File, length int, writable bool) ([]byte, error) {
	protection := unix.PROT_READ
	if writable {
		protection |= unix.PROT_WRITE
	}
	return unix.Mmap(int(file.Fd()), 0, length, protection, unix.MAP_SHARED)
}

// UnmapFile releases a mapping returned by [MapFile].
func UnmapFile(data []byte) error {
	return unix.Munmap(data)
}

// MappingFollowsWrites is true on systems with a unified buffer cache, where a shared mapping shows later writes to the file.
const MappingFollowsWrites = true

// MappingAllowsWrites is true on systems where the WAL can write through a shared mapping.
const MappingAllowsWrites = true
