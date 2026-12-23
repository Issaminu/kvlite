package kvlite

import (
	"sync/atomic"
	"unsafe"
)

// readCounters is the number of sharded reader counters per snapshot.
// Read operations on different goroutines usually hit different counters so cores do not fight over one cache line.
const readCounters = 32

// closedBit is bit 62 of a [readCounter].
// Each counter packs two fields into one atomic int64:
//   - bit 62:     1 when closed (its count was folded into [readCounts.remaining]), 0 while open.
//   - bits 0..61: the current reader count.
//
// Packing the closed flag and count into one atomic word makes "mark closed and read the count"
// a single atomic instruction. With a separate bool, a reader could decrement between the writer
// reading the count and setting closed=true, missing the decrement on remaining and leaking the snapshot.
const closedBit = 1 << 62

// readCounter is one cache-line-padded sharded reader counter.
type readCounter struct {
	val atomic.Int64
	_   [120]byte // 8 + 120 = 128 bytes: keeps each counter on its own cache line
}

// tryPin increments an open counter and reports whether it was still open.
// A false result means a commit already closed the counter, so the caller retries on the newer snapshot.
func (c *readCounter) tryPin() bool {
	return c.val.Add(1) < closedBit
}

// decrement subtracts 1 from the counter and returns the new raw value.
// Pass the result to [isClosed] so the decrement and closed-check come from a single atomic instruction
// (checking closed in a separate load would race with [readCounter.sealAndCount]).
func (c *readCounter) decrement() int64 {
	return c.val.Add(-1)
}

// isClosed reports whether a counter value returned by [readCounter.decrement] has [closedBit] set,
// meaning its count was already folded into [readCounts.remaining].
func isClosed(val int64) bool {
	return val >= closedBit
}

// sealAndCount atomically marks a non-zero counter closed and returns how many readers were counted in it.
// A counter at 0 has no readers to count and is left open: any late reader that increments it sees
// the snapshot is no longer newest and decrements it back to 0.
func (c *readCounter) sealAndCount() int64 {
	if c.val.Load() == 0 {
		return 0
	}
	return c.val.Add(closedBit) - closedBit
}

// reopen resets a closed counter back to 0 so a reused [readCounts] block can serve a new snapshot.
// Open counters are left untouched: a late reader that incremented one will decrement it back to 0.
func (c *readCounter) reopen() {
	if isClosed(c.val.Load()) {
		c.val.Store(0)
	}
}

// readCounts tracks the active readers of one snapshot so the last holder knows it is the last.
//
// While the snapshot is the newest, readers increment and decrement their own sharded [readCounter].
// When a commit replaces the snapshot, [readCounts.close] seals every non-zero counter and folds
// their sum into remaining. From then on, each finishing reader decrements remaining, and whichever
// goroutine brings remaining to 0 triggers [index.release].
type readCounts struct {
	counters [readCounters]readCounter
	// remaining is the number of active readers left after [readCounts.close].
	// It can be briefly negative while close is summing counters and already-sealed readers finish.
	remaining atomic.Int64
	// owner is the snapshot that these counts belong to. The writer sets it before opening the counters.
	owner *snapshot
	// held lists the overwritten page versions that owner still reads and no newer live snapshot reads.
	// It lives on readCounts (rather than snapshot) so spareCounts reuses its slice backing array across commits.
	// The writer appends to it while owner is newest. After that, only [index.cleanUp] and checkpoints modify it under [index.cleanMu].
	held []*pageVersion
}

// counter picks one of the 32 sharded counters for the calling goroutine so parallel reads don't fight over one cache line.
// Go gives us no goroutine ID, so we use this goroutine's stack address as a cheap stand-in ID.
// Call once per read and save the result in [readPin]: a goroutine's stack can move if it grows, so pin and unpin must reuse the exact same pointer.
func (counts *readCounts) counter() *readCounter {
	// Every goroutine lives on its own stack in memory, so a local variable's address identifies this goroutine's stack.
	var onStack byte
	// Drop the bottom 13 bits (1<<13 = 8 KiB, typical goroutine stack size) to ignore the offset inside the stack,
	// then wrap that 8 KiB stack-chunk number into slot 0..31.
	slot := (uintptr(unsafe.Pointer(&onStack)) >> 13) % readCounters
	return &counts.counters[slot]
}

// close seals every non-zero counter, folds their sum into remaining, and returns the resulting remaining count.
// A return value of 0 means no readers remain on this snapshot.
func (counts *readCounts) close() int64 {
	var readers int64
	for i := range counts.counters {
		readers += counts.counters[i].sealAndCount()
	}
	return counts.remaining.Add(readers)
}

// open prepares a recycled readCounts block for a new snapshot.
func (counts *readCounts) open() {
	for i := range counts.counters {
		counts.counters[i].reopen()
	}
}

// pinned reports whether any reader currently pins this snapshot (must be called only on the newest snapshot).
func (counts *readCounts) pinned() bool {
	for i := range counts.counters {
		if counts.counters[i].val.Load() != 0 {
			return true
		}
	}
	return false
}
