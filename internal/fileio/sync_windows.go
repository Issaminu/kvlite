package fileio

import "os"

// SyncData writes file data to stable storage.
// An [*os.File] uses FlushFileBuffers, or no flush when [SkipDriveCacheFlushForTesting] is set.
// A file of another [FS] uses its Sync method.
func SyncData(file File) error {
	if osFile, ok := file.(*os.File); ok && SkipDriveCacheFlushForTesting {
		// Stat still reports a closed file, so a sync of a closed file fails as it does with the flush.
		_, err := osFile.Stat()
		return err
	}
	return file.Sync()
}
