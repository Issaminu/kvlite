package blackout

import (
	"errors"
	"os"
	"slices"
	"testing"

	"github.com/Issaminu/kvlite"
	"github.com/Issaminu/kvlite/internal/blackout/disk"
	"github.com/Issaminu/kvlite/internal/fileio"
)

// TestReadCorruptionNeedsFixedChecksums requires read corruption only in a run whose data pages keep their checksums for the whole run.
// Without those checksums, KVLite cannot find a flipped bit, so the run would fail without a bug.
func TestReadCorruptionNeedsFixedChecksums(t *testing.T) {
	corrupted := false
	for seed := uint64(1); seed <= 200; seed++ {
		config := newConfig(seed)
		if config.fixedChecksums() {
			corrupted = corrupted || config.Disk.ReadCorruption != disk.Never
		} else if config.Disk.ReadCorruption != disk.Never {
			t.Fatalf("seed %d: read corruption %v without fixed data-page checksums", seed, config.Disk.ReadCorruption)
		}
	}
	if !corrupted {
		t.Fatal("no seed of 200 has read corruption")
	}
}

func TestStressGeneratesSyncNone(t *testing.T) {
	stop := errors.New("stop after observing options")
	seen := false
	for seed := uint64(1); seed <= 32; seed++ {
		target := Target{Open: func(_ string, _ os.FileMode, options *kvlite.Options, _ fileio.FS, _ int) (*kvlite.DB, error) {
			seen = seen || options.Synchronous == kvlite.SyncNone
			return nil, stop
		}}
		if err := Stress(target, seed, StressSettings{}); !errors.Is(err, stop) {
			t.Fatalf("seed %d: %v", seed, err)
		}
	}
	if !seen {
		t.Fatal("stress omitted SyncNone")
	}
}

func TestWALCoverageRequiresSuccessfulRuns(t *testing.T) {
	result := Result{Config: newConfig(1), Err: errors.New("failed run")}
	result.Stats.SyncNoneSessions = [2]int{1, 1}
	result.Stats.UnsyncedWALCrashes = 1
	for _, failed := range []bool{true, false} {
		if !failed {
			result.Err = nil
		}
		missing := MissingCoverage([]Result{result})
		for _, name := range []string{
			"SyncNone with checksums=false",
			"SyncNone with checksums=true",
			"process crash with WAL-backed SyncNone",
		} {
			if slices.Contains(missing, name) != failed {
				t.Fatalf("failed=%t: coverage for %q is incorrect", failed, name)
			}
		}
	}
}
