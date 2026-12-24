//go:build !linux

package kvlite

// systemPopulateWrites does nothing on systems without a populate advice, so copies fault page by page.
func systemPopulateWrites([]byte) {}
