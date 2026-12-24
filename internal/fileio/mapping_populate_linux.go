//go:build linux

package fileio

import "golang.org/x/sys/unix"

// populateWrites prepares the page table entries of a range of a shared writable mapping, so later copies into it do not fault page by page.
// A kernel before Linux 5.14 rejects the advice, and copies then fault as before.
func populateWrites(data []byte) {
	if len(data) > 0 {
		_ = unix.Madvise(data, unix.MADV_POPULATE_WRITE)
	}
}
