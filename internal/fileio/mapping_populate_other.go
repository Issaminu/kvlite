//go:build !linux

package fileio

// populateWrites does nothing on systems without a populate advice, so copies fault page by page.
func populateWrites([]byte) {}
