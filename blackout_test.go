package kvlite_test

// This file runs Blackout, KVLite's deterministic simulation test (github.com/Issaminu/blackout).
// A plain go test runs no Blackout tests. Set BLACKOUT=1 to run them:
//
//	BLACKOUT=1 go test -run '^TestBlackout' .
//
// Replay a failure with its printed seed:
//
//	go test -run 'TestBlackout$' -blackout.seed=N -blackout.trace=200 -v .

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Issaminu/blackout"
	"github.com/Issaminu/blackout/disk"
	"github.com/Issaminu/kvlite"
)

var (
	blackoutSeed        = flag.Uint64("blackout.seed", 0, "run only this Blackout seed (zero runs -blackout.seeds seeds from -blackout.start)")
	blackoutStart       = flag.Uint64("blackout.start", 1, "first Blackout seed of the range")
	blackoutSeeds       = flag.Int("blackout.seeds", 32, "number of Blackout seeds in the range")
	blackoutSteps       = flag.Int("blackout.steps", blackout.DefaultSteps, "safety-phase steps per Blackout run")
	blackoutTrace       = flag.Int("blackout.trace", 0, "with -blackout.seed, print this many of the last steps and storage events on failure")
	blackoutMaxFailures = flag.Int("blackout.max-failures", 3, "stop the seed range after this many failed seeds")
	blackoutJSON        = flag.String("blackout.json", "", "with -blackout.seed, write the result to this file as JSON (the autonomous runner reads it)")
	blackoutDeepCheck   = flag.Bool("blackout.deep-check", false, "run the slow checks after every step: the process-crash image and the memory database")
	blackoutStressSeeds = flag.Int("blackout.stress-seeds", 4, "number of seeds of TestBlackoutStress")
	blackoutStressSize  = flag.Int("blackout.stress-operations", 0, "operations of each stress client (zero means the default)")
	blackoutStressCount = flag.Int("blackout.stress-clients", 0, "goroutines of each stress run (zero means the default)")
)

// blackoutResult is the JSON that -blackout.json writes. The autonomous runner (github.com/Issaminu/blackout/supervisor) reads it.
type blackoutResult struct {
	Seed          uint64 `json:"seed"`
	Steps         int    `json:"steps"`
	Passed        bool   `json:"passed"`
	Failure       string `json:"failure,omitempty"` // first line of the report
	Report        string `json:"report,omitempty"`
	Config        string `json:"config"`
	TraceHash     string `json:"trace_hash"`
	GoVersion     string `json:"go_version"`
	GOOS          string `json:"goos"`
	GOARCH        string `json:"goarch"`
	Commits       int    `json:"commits"`
	Recoveries    int    `json:"recoveries"`
	Crashes       int    `json:"crashes"`
	PowerFailures int    `json:"power_failures"`
}

// writeBlackoutResult writes result to path through a temporary file, so a reader never sees a partial file.
func writeBlackoutResult(path string, result blackout.Result, steps int) error {
	data := blackoutResult{
		Seed:          result.Seed,
		Steps:         steps,
		Passed:        result.Err == nil,
		Config:        result.Config.String(),
		TraceHash:     fmt.Sprintf("%016x", result.TraceHash),
		GoVersion:     runtime.Version(),
		GOOS:          runtime.GOOS,
		GOARCH:        runtime.GOARCH,
		Commits:       result.Stats.Commits,
		Recoveries:    result.Stats.Recoveries,
		Crashes:       result.Stats.Disk.ProcessCrashes + result.Stats.Disk.PowerFailures,
		PowerFailures: result.Stats.Disk.PowerFailures,
	}
	if result.Err != nil {
		data.Report = result.Err.Error()
		data.Failure, _, _ = strings.Cut(data.Report, "\n")
	}
	document, err := json.MarshalIndent(data, "", "  ")
	if err != nil {
		return err
	}
	temporary := path + ".tmp"
	if err := os.WriteFile(temporary, document, 0o644); err != nil {
		return err
	}
	return os.Rename(temporary, path)
}

type kvliteDB struct{ db *kvlite.DB }

// Compile-time check that KVLite supports the baseline and every optional Blackout capability interface.
var (
	_ blackout.DB                = kvliteDB{}
	_ blackout.PathDB            = kvliteDB{}
	_ blackout.ShortcutsDB       = kvliteDB{}
	_ blackout.BackupDB          = kvliteDB{}
	_ blackout.StatsDB           = kvliteDB{}
	_ blackout.SyncDB            = kvliteDB{}
	_ blackout.Tx                = kvliteTx{}
	_ blackout.WritableTx        = kvliteTx{}
	_ blackout.Bucket            = kvliteBucket{}
	_ blackout.Deleter           = kvliteBucket{}
	_ blackout.CursorBucket      = kvliteBucket{}
	_ blackout.NestedBucket      = kvliteBucket{}
	_ blackout.DeleteBatchBucket = kvliteBucket{}
	_ blackout.PutBatchBucket    = kvliteBucket{}
	_ blackout.GetBatchBucket    = kvliteBucket{}
	_ blackout.ScannerBucket     = kvliteBucket{}
	_ blackout.StatsBucket       = kvliteBucket{}
	_ blackout.Cursor            = (*kvlite.Cursor)(nil)
)

func wrapKvliteDB(db *kvlite.DB) blackout.DB {
	if db == nil {
		return nil
	}
	return kvliteDB{db: db}
}

func unwrapKvliteDB(db blackout.DB) *kvlite.DB {
	return db.(kvliteDB).db
}

func (w kvliteDB) Path() string                           { return w.db.Path() }
func (w kvliteDB) Close() error                           { return w.db.Close() }
func (w kvliteDB) Get(bucket, key []byte) ([]byte, error) { return w.db.Get(bucket, key) }
func (w kvliteDB) Put(bucket, key, value []byte) error    { return w.db.Put(bucket, key, value) }
func (w kvliteDB) Delete(bucket, key []byte) error        { return w.db.Delete(bucket, key) }
func (w kvliteDB) DeleteBucket(bucket []byte) error       { return w.db.DeleteBucket(bucket) }
func (w kvliteDB) Backup(path string) error               { return w.db.Backup(path) }
func (w kvliteDB) View(fn func(blackout.Tx) error) error {
	return w.db.View(func(tx *kvlite.Tx) error { return fn(kvliteTx{tx: tx}) })
}
func (w kvliteDB) Update(fn func(blackout.Tx) error) error {
	return w.db.Update(func(tx *kvlite.Tx) error { return fn(kvliteTx{tx: tx}) })
}
func (w kvliteDB) Sync() error { return w.db.Sync() }
func (w kvliteDB) Stats() (blackout.DBStats, error) {
	s, err := w.db.Stats()
	if err != nil {
		return blackout.DBStats{}, err
	}
	return blackout.DBStats{
		PageSize:                 s.PageSize,
		DataSize:                 s.DataSize,
		FileSize:                 s.FileSize,
		WALSize:                  s.WALSize,
		WALPageCount:             s.WALPageCount,
		CheckpointThresholdBytes: s.CheckpointThresholdBytes,
		WALBytesWritten:          s.WALBytesWritten,
		WALCommitCount:           s.WALCommitCount,
		CheckpointCount:          s.CheckpointCount,
		CheckpointFailureCount:   s.CheckpointFailureCount,
		PagesReused:              s.PagesReused,
		PagesRetired:             s.PagesRetired,
		TailPagesReclaimed:       s.TailPagesReclaimed,
	}, nil
}

type kvliteTx struct{ tx *kvlite.Tx }

func (w kvliteTx) Writable() bool                 { return w.tx.Writable() }
func (w kvliteTx) DeleteBucket(name []byte) error { return w.tx.DeleteBucket(name) }
func (w kvliteTx) Bucket(name []byte) (blackout.Bucket, error) {
	b, err := w.tx.Bucket(name)
	if err != nil {
		return nil, err
	}
	return kvliteBucket{bucket: b}, nil
}
func (w kvliteTx) CreateBucket(name []byte) (blackout.Bucket, error) {
	b, err := w.tx.CreateBucket(name)
	if err != nil {
		return nil, err
	}
	return kvliteBucket{bucket: b}, nil
}

type kvliteBucket struct{ bucket *kvlite.Bucket }

func (w kvliteBucket) DeleteBucket(name []byte) error           { return w.bucket.DeleteBucket(name) }
func (w kvliteBucket) Get(key []byte) ([]byte, error)           { return w.bucket.Get(key) }
func (w kvliteBucket) Put(key, value []byte) error              { return w.bucket.Put(key, value) }
func (w kvliteBucket) Delete(key []byte) error                  { return w.bucket.Delete(key) }
func (w kvliteBucket) DeleteBatch(keys [][]byte) error          { return w.bucket.DeleteBatch(keys) }
func (w kvliteBucket) GetBatch(keys [][]byte) ([][]byte, error) { return w.bucket.GetBatch(keys) }
func (w kvliteBucket) PutBatch(entries []blackout.KeyValue) error {
	pairs := make([]kvlite.KeyValue, len(entries))
	for index, entry := range entries {
		pairs[index] = kvlite.KeyValue(entry)
	}
	return w.bucket.PutBatch(pairs)
}
func (w kvliteBucket) Bucket(name []byte) (blackout.Bucket, error) {
	b, err := w.bucket.Bucket(name)
	if err != nil {
		return nil, err
	}
	return kvliteBucket{bucket: b}, nil
}
func (w kvliteBucket) CreateBucket(name []byte) (blackout.Bucket, error) {
	b, err := w.bucket.CreateBucket(name)
	if err != nil {
		return nil, err
	}
	return kvliteBucket{bucket: b}, nil
}
func (w kvliteBucket) Cursor() (blackout.Cursor, error) {
	c, err := w.bucket.Cursor()
	if err != nil {
		return nil, err
	}
	return c, nil
}
func (w kvliteBucket) ScanRange(start, end []byte, fn func(key, value []byte) error) error {
	return w.bucket.ScanRange(start, end, fn)
}
func (w kvliteBucket) ScanPrefix(prefix []byte, fn func(key, value []byte) error) error {
	return w.bucket.ScanPrefix(prefix, fn)
}
func (w kvliteBucket) ScanReverse(fn func(key, value []byte) error) error {
	return w.bucket.ScanReverse(fn)
}
func (w kvliteBucket) Stats() (blackout.BucketStats, error) {
	s, err := w.bucket.Stats()
	if err != nil {
		return blackout.BucketStats{}, err
	}
	return blackout.BucketStats{KeyN: s.KeyN, BucketN: s.BucketN}, nil
}

func toKvliteOptions(options *blackout.Options) *kvlite.Options {
	if options == nil {
		return nil
	}
	return &kvlite.Options{
		ReadOnly:                 options.ReadOnly,
		DataPageChecksums:        options.DataPageChecksums,
		LockTimeout:              options.LockTimeout,
		Synchronous:              kvlite.Sync(options.Synchronous),
		MaxWriteBatchSize:        options.MaxWriteBatchSize,
		CheckpointThresholdBytes: options.CheckpointThresholdBytes,
	}
}

// target connects the Blackout engine to KVLite and the internals that export_test.go exports.
// Capabilities is intentionally nil so Blackout auto-detects every KVLite capability.
var target = blackout.Target{
	Open: func(path string, mode os.FileMode, options *blackout.Options, fsys *disk.FS, pageSize int) (blackout.DB, error) {
		db, err := kvlite.BlackoutOpen(path, mode, toKvliteOptions(options), fsys, pageSize)
		if err != nil {
			return nil, err
		}
		return wrapKvliteDB(db), nil
	},
	OpenMemory:        func() blackout.DB { return wrapKvliteDB(kvlite.OpenMemory()) },
	Checkpoint:        func(db blackout.DB) error { return kvlite.BlackoutCheckpoint(unwrapKvliteDB(db)) },
	CheckPages:        func(db blackout.DB) error { return kvlite.BlackoutCheckPages(unwrapKvliteDB(db)) },
	BucketNames:       func(db blackout.DB) ([]string, error) { return kvlite.BlackoutBucketNames(unwrapKvliteDB(db)) },
	CheckpointCount:   func(db blackout.DB) uint64 { return kvlite.BlackoutCheckpointCount(unwrapKvliteDB(db)) },
	Abandon:           func(db blackout.DB) { kvlite.BlackoutAbandon(unwrapKvliteDB(db)) },
	Quiesce:           func(db blackout.DB) { kvlite.BlackoutQuiesce(unwrapKvliteDB(db)) },
	DataPageChecksums: func(db blackout.DB) bool { return kvlite.BlackoutDataPageChecksums(unwrapKvliteDB(db)) },
	Batch: func(db blackout.DB, callbacks []func(blackout.Tx) error) []blackout.BatchResult {
		wrapped := make([]func(*kvlite.Tx) error, len(callbacks))
		for i, cb := range callbacks {
			callback := cb
			wrapped[i] = func(tx *kvlite.Tx) error { return callback(kvliteTx{tx: tx}) }
		}
		rawResults := kvlite.BlackoutBatch(unwrapKvliteDB(db), wrapped)
		results := make([]blackout.BatchResult, len(rawResults))
		for index, result := range rawResults {
			results[index] = blackout.BatchResult(result)
		}
		return results
	},
	MaxKeySize:       kvlite.MaxKeySize,
	BackupTempPrefix: ".kvlite-backup-",
	Errors: blackout.Errors{
		BucketExists:         kvlite.ErrBucketExists,
		BucketNameRequired:   kvlite.ErrBucketNameRequired,
		BucketNotFound:       kvlite.ErrBucketNotFound,
		Checksum:             kvlite.ErrChecksum,
		CursorInvalidated:    kvlite.ErrCursorInvalidated,
		DatabaseNotOpen:      kvlite.ErrDatabaseNotOpen,
		DatabaseReadOnly:     kvlite.ErrDatabaseReadOnly,
		DatabaseWriteFailed:  kvlite.ErrDatabaseWriteFailed,
		IncompatibleValue:    kvlite.ErrIncompatibleValue,
		Invalid:              kvlite.ErrInvalid,
		KeyNotFound:          kvlite.ErrKeyNotFound,
		KeyRequired:          kvlite.ErrKeyRequired,
		KeyTooLarge:          kvlite.ErrKeyTooLarge,
		PathRequired:         kvlite.ErrPathRequired,
		ScanCallbackRequired: kvlite.ErrScanCallbackRequired,
		TxClosed:             kvlite.ErrTxClosed,
		TxFailed:             kvlite.ErrTxFailed,
		TxNotWritable:        kvlite.ErrTxNotWritable,
		WALWriteFailed:       kvlite.ErrWALWriteFailed,
	},
}

// skipUnlessBlackout skips a Blackout test unless BLACKOUT=1 or a nonzero -blackout.seed asks for Blackout.
// A seed names one simulation run, so the printed replay commands and the supervisor need no other setting.
func skipUnlessBlackout(t *testing.T) {
	t.Helper()
	if os.Getenv("BLACKOUT") != "1" && *blackoutSeed == 0 {
		t.Skip("set BLACKOUT=1 to run the Blackout tests")
	}
}

func TestBlackoutAutoDetectsAllKVLiteCapabilities(t *testing.T) {
	got := blackout.DetectCapabilities(target)
	want := blackout.AllCapabilities()
	if got != want {
		t.Fatalf("DetectCapabilities(kvlite):\n got %+v\nwant %+v", got, want)
	}
}

func TestBlackout(t *testing.T) {
	skipUnlessBlackout(t)
	if *blackoutSeed != 0 {
		result := blackout.Run(target, *blackoutSeed, blackout.Settings{
			Steps:      *blackoutSteps,
			KeepTrace:  *blackoutTrace > 0,
			TraceLines: *blackoutTrace,
			DeepCheck:  *blackoutDeepCheck,
		})
		t.Logf("seed %d config: %s", result.Seed, result.Config)
		if *blackoutJSON != "" {
			if err := writeBlackoutResult(*blackoutJSON, result, *blackoutSteps); err != nil {
				t.Fatalf("write the JSON result: %v", err)
			}
		}
		if result.Err != nil {
			t.Fatal(result.Err)
		}
		return
	}
	t.Parallel()
	seeds := *blackoutSeeds
	if testing.Short() {
		seeds = min(seeds, 8)
	}
	// The seeds share no state, so each seed is a parallel subtest, and -parallel limits the seeds that run at the same time.
	var failures atomic.Int64
	for index := range seeds {
		seed := *blackoutStart + uint64(index)
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			t.Parallel()
			if failures.Load() >= int64(*blackoutMaxFailures) {
				t.Skipf("stopped after %d failed seeds", *blackoutMaxFailures)
			}
			result := blackout.Run(target, seed, blackout.Settings{Steps: *blackoutSteps, DeepCheck: *blackoutDeepCheck})
			if result.Err != nil {
				failures.Add(1)
				t.Fatal(result.Err)
			}
		})
	}
}

func TestBlackoutSyncNoneChecksumModes(t *testing.T) {
	skipUnlessBlackout(t)
	for _, checksums := range []bool{false, true} {
		t.Run(fmt.Sprintf("checksums=%t", checksums), func(t *testing.T) {
			result := blackout.Run(target, 1, blackout.Settings{Steps: 150, DeepCheck: true, Change: func(config *blackout.Config) {
				config.Sync = blackout.SyncNone
				config.Checksums = checksums
				config.OptionChanges = false
				config.PowerFailures = true // SyncNone must suppress these despite the requested policy.
				config.IOFaults = true
				config.CrashNow = disk.OneIn(4)
				config.ScheduleCrash = disk.OneIn(4)
				config.CorruptAtRest = disk.Never
				config.Disk = disk.Config{WriteFault: disk.OneIn(20), StatFault: disk.OneIn(30)}
			}})
			if result.Err != nil {
				t.Fatal(result.Err)
			}
			if result.Stats.Disk.PowerFailures != 0 {
				t.Fatal("SyncNone permitted a power failure")
			}
			if result.Stats.UnsyncedWALCrashes == 0 || result.Stats.Disk.InjectedFaults == 0 {
				t.Fatal("SyncNone omitted process crashes or I/O faults")
			}
		})
	}
}

// TestBlackoutIsDeterministic runs seeds twice and requires the same trace, so that a printed seed replays a failure.
// It is a test of Blackout itself.
func TestBlackoutIsDeterministic(t *testing.T) {
	skipUnlessBlackout(t)
	for seed := uint64(1); seed <= 4; seed++ {
		settings := blackout.Settings{Steps: 120, KeepTrace: true}
		first := blackout.Run(target, seed, settings)
		second := blackout.Run(target, seed, settings)
		if (first.Err == nil) != (second.Err == nil) {
			t.Errorf("seed %d: results differ: %v, %v", seed, first.Err, second.Err)
		}
		for index := range max(len(first.Trace), len(second.Trace)) {
			if index < len(first.Trace) && index < len(second.Trace) && first.Trace[index] == second.Trace[index] {
				continue
			}
			from := max(0, index-8)
			t.Errorf("seed %d: runs differ at event %d\nfirst run:\n%s\nsecond run:\n%s", seed, index,
				strings.Join(first.Trace[from:min(len(first.Trace), index+3)], "\n"),
				strings.Join(second.Trace[from:min(len(second.Trace), index+3)], "\n"))
			break
		}
		if first.TraceHash != second.TraceHash {
			t.Errorf("seed %d: trace hashes differ", seed)
		}
	}
}

// TestBlackoutCoverage runs seeds and requires that they reach every important case: each operation, change, scan, contract, outcome, fault, and option combination.
// A change to Blackout that makes a case unreachable fails this test, even when every seed passes.
// The test ignores failed seeds: TestBlackout reports them.
// It is a test of Blackout itself.
func TestBlackoutCoverage(t *testing.T) {
	skipUnlessBlackout(t)
	if testing.Short() {
		t.Skip("the coverage test runs many seeds")
	}
	t.Parallel()
	// Some cases, such as a failed sync that reverts the file, come from a few seeds only, so the test runs enough seeds that a change of the call sequence does not lose them.
	const seeds = 128
	results := make([]blackout.Result, seeds)
	// Run returns after all parallel subtests of the group, so the coverage check below sees every result.
	t.Run("seeds", func(t *testing.T) {
		for index := range results {
			t.Run(fmt.Sprintf("seed=%d", index+1), func(t *testing.T) {
				t.Parallel()
				results[index] = blackout.Run(target, uint64(index+1), blackout.Settings{Steps: 150})
			})
		}
	})
	for _, missing := range blackout.MissingCoverage(results) {
		t.Errorf("%d seeds did not reach: %s", seeds, missing)
	}
}

// TestBlackoutWatchdogStopsAHang runs a step that never ends in a child process.
// The watchdog must print the goroutine stacks and stop the process, so a hang is a failure, not a test that never ends.
// It is a test of Blackout itself.
func TestBlackoutWatchdogStopsAHang(t *testing.T) {
	if os.Getenv("BLACKOUT_WATCHDOG_CHILD") == "1" {
		hang := target
		hang.Open = func(string, os.FileMode, *blackout.Options, *disk.FS, int) (blackout.DB, error) { select {} }
		blackout.Run(hang, 1, blackout.Settings{StepTimeout: 100 * time.Millisecond})
		return
	}
	skipUnlessBlackout(t)
	command := exec.Command(os.Args[0], "-test.run=^TestBlackoutWatchdogStopsAHang$")
	command.Env = append(os.Environ(), "BLACKOUT_WATCHDOG_CHILD=1")
	output, err := command.CombinedOutput()
	if err == nil {
		t.Fatalf("the hung run exited cleanly:\n%s", output)
	}
	for _, want := range []string{"did not finish in 100ms", "goroutine stacks:", "TestBlackoutWatchdogStopsAHang"} {
		if !strings.Contains(string(output), want) {
			t.Errorf("the watchdog output lacks %q:\n%s", want, output)
		}
	}
}

// TestBlackoutStress runs real goroutines against one database at the same time (see [blackout.Stress]).
// The goroutine schedule does not repeat, so a failure may not replay. Run it with the race detector too:
//
//	BLACKOUT=1 go test -race -run TestBlackoutStress .
func TestBlackoutStress(t *testing.T) {
	skipUnlessBlackout(t)
	seeds := uint64(*blackoutStressSeeds)
	if testing.Short() {
		seeds = 1
	}
	for seed := uint64(1); seed <= seeds; seed++ {
		if err := blackout.Stress(target, seed, blackout.StressSettings{Clients: *blackoutStressCount, Operations: *blackoutStressSize}); err != nil {
			t.Error(err)
		}
	}
}

// TestBlackoutDetectsDurabilityDefects gives Blackout storage that lies about durability.
// Blackout must report lost data for each lie, or a passing run proves nothing.
// A seed counts only when the same seed passes without the lie, so an open KVLite bug cannot stand in for the lie.
// It is a test of Blackout itself.
func TestBlackoutDetectsDurabilityDefects(t *testing.T) {
	skipUnlessBlackout(t)
	for _, test := range []struct {
		name string
		lie  disk.SyncLie
	}{
		{"file syncs do nothing", disk.SyncLieAllFiles},
		{"main-file syncs do nothing", disk.SyncLieMainFile},
		{"directory syncs do nothing", disk.SyncLieDirectory},
	} {
		t.Run(test.name, func(t *testing.T) {
			settings := func(lie disk.SyncLie) blackout.Settings {
				return blackout.Settings{Steps: 150, Change: func(config *blackout.Config) {
					config.Sync = blackout.SyncFull
					config.PowerFailures = true
					config.CheckpointBytes = 1
					config.CrashNow = disk.OneIn(8)
					// Only crashes and power failures, so the control run does not hit open bugs of other faults.
					config.IOFaults = false
					config.OptionChanges = false
					config.CorruptAtRest = disk.Never
					config.Disk = disk.Config{SectorSize: config.Disk.SectorSize, KeepChange: config.Disk.KeepChange, InOrder: config.Disk.InOrder, SyncLie: lie}
				}}
			}
			for seed := uint64(1); seed <= 40; seed++ {
				result := blackout.Run(target, seed, settings(test.lie))
				if result.Err == nil {
					continue
				}
				if control := blackout.Run(target, seed, settings(disk.SyncLieNone)); control.Err != nil {
					continue
				}
				t.Logf("seed %d detected the defect: %s", seed, strings.SplitN(result.Err.Error(), "\n", 2)[0])
				return
			}
			t.Fatal("40 seeds did not detect the durability defect")
		})
	}
}
