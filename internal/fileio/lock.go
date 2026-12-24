package fileio

import (
	"errors"
	"fmt"
	"os"
	"time"
)

// ErrLocked means [LockFile] did not acquire a conflicting file lock before a positive timeout expired.
var ErrLocked = errors.New("database is locked")

// fileLockRetryInterval limits how often a waiting LockFile asks the operating system for the same lock.
const fileLockRetryInterval = 50 * time.Millisecond

// firstFileLockRetryInterval is the first delay of a waiting LockFile. Each later delay is two times longer, up to fileLockRetryInterval.
// A process that exits or crashes can release its lock some milliseconds after it ends. Short first delays let a restarted process open the file sooner.
const firstFileLockRetryInterval = time.Millisecond

// LockFile waits for a shared read-only lock or an exclusive writable lock on file.
// A zero timeout waits without a limit, while a positive timeout returns an error that matches [ErrLocked] when the lock remains unavailable.
func LockFile(file *os.File, readOnly bool, timeout time.Duration) error {
	// The zero time value represents the configured unlimited wait without a separate flag.
	var deadline time.Time
	if timeout > 0 {
		deadline = time.Now().Add(timeout)
	}
	retry := firstFileLockRetryInterval
	for {
		// tryFileLock makes one non-blocking operating-system call. A read-only handle requests a shared lock; a writable handle requests an exclusive lock.
		locked, err := tryFileLock(file, !readOnly)
		if err != nil {
			// Lock contention produces locked=false. Any returned error is an operating-system failure that another attempt cannot be expected to fix.
			return fmt.Errorf("lock database file: %w", err)
		}
		if locked {
			// The file descriptor owns the acquired lock until the caller closes this file.
			return nil
		}

		// Sleep between attempts so a waiting Open does not continuously use CPU time.
		delay := retry
		retry = min(2*retry, fileLockRetryInterval)
		// If deadline == 0, keep trying to acquire the lock indefinitely.
		if !deadline.IsZero() {
			remaining := time.Until(deadline)
			if remaining <= 0 {
				return fmt.Errorf("wait %s for database lock: %w", timeout, ErrLocked)
			}
			if remaining < delay {
				// Shorten the final sleep so the retry interval does not add avoidable time beyond the configured timeout.
				delay = remaining
			}
		}
		time.Sleep(delay)
	}
}
