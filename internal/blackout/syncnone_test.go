package blackout

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"

	"github.com/Issaminu/kvlite/internal/blackout/disk"
)

func TestSessionFaultPolicyKeepsFaultsInEveryMode(t *testing.T) {
	for _, mode := range []Sync{SyncFull, SyncNormal, SyncNone} {
		t.Run(fmt.Sprintf("sync=%s", syncNames[mode]), func(t *testing.T) {
			config := newConfig(2)
			config.OptionChanges = false
			config.Sync = mode
			config.IOFaults = true
			config.Disk = disk.Config{WriteFault: disk.Always}
			r := newRunner(Target{}, 2, config, Settings{})
			r.sessions = 1
			r.faults = true
			r.fsys.SetFaults(true)
			r.startSession()
			file, err := r.fsys.OpenFile("/probe", os.O_CREATE|os.O_RDWR, 0o600)
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			_, err = file.WriteAt([]byte("data"), 0)
			if !errors.Is(err, disk.ErrInjected) || !r.faults {
				t.Fatalf("WAL mode lost fault coverage: write=%v faults=%t", err, r.faults)
			}
		})
	}
}

func TestSessionFaultPolicyAfterSyncNone(t *testing.T) {
	for _, next := range []Sync{SyncFull, SyncNormal, SyncNone} {
		t.Run(syncNames[next], func(t *testing.T) {
			config := newConfig(2)
			config.OptionChanges = false
			config.Sync = SyncNone
			config.IOFaults = true
			config.Disk = disk.Config{WriteFault: disk.Always}
			r := newRunner(Target{}, 2, config, Settings{})
			r.sessions = 1
			r.startSession()
			file, err := r.fsys.OpenFile("/probe", os.O_CREATE|os.O_RDWR, 0o600)
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			if _, err := file.WriteAt([]byte("data"), 0); !errors.Is(err, disk.ErrInjected) {
				t.Fatalf("SyncNone lost fault coverage: %v", err)
			}
			r.config.Sync = next
			r.startSession()
			if _, err := file.WriteAt([]byte("data"), 0); !errors.Is(err, disk.ErrInjected) {
				t.Fatalf("fault coverage after SyncNone: %v", err)
			}
			if !r.tainted {
				t.Fatal("a mode change alone cleared the unsynced-data restriction")
			}
			r.crash.enabled = false
			r.startSession()
			if _, err := file.WriteAt([]byte("data"), 0); err != nil || r.faults {
				t.Fatalf("liveness must stay fault-free: write=%v faults=%t", err, r.faults)
			}
		})
	}
}

func TestSyncNoneUnexpectedMainWriteFailureIsNotAnOrdinaryAbort(t *testing.T) {
	config := newConfig(2)
	config.Sync = SyncNone
	r := newRunner(Target{}, 2, config, Settings{})
	r.session = firstSession(&config)
	mark := r.model.mark()
	r.model.apply(txMutation{kind: mutationCreateBucket, path: "data"})
	err := errors.Join(ErrDatabaseWriteFailed, disk.ErrInjected)
	r.finishCommit("update", mark, err, nil)
	if r.failure == nil {
		t.Fatal("a partial main-file write was accepted as an unchanged transaction")
	}
	if _, exists := r.model.state["data"]; exists {
		t.Fatal("failed main-file write retained unacknowledged model changes")
	}
}

// fakeSyncNoneDB is a minimal in-memory DB used to test runner model/rollback checks without a real engine.
type fakeSyncNoneDB struct {
	DB
	buckets map[string]map[string][]byte
}

func newFakeSyncNoneDB() *fakeSyncNoneDB {
	return &fakeSyncNoneDB{buckets: make(map[string]map[string][]byte)}
}

func (db *fakeSyncNoneDB) Update(fn func(Tx) error) error {
	snapshot := make(map[string]map[string][]byte, len(db.buckets))
	for name, entries := range db.buckets {
		copied := make(map[string][]byte, len(entries))
		for k, v := range entries {
			copied[k] = slices.Clone(v)
		}
		snapshot[name] = copied
	}
	if err := fn(&fakeSyncNoneTx{buckets: snapshot}); err != nil {
		return err
	}
	db.buckets = snapshot
	return nil
}

func (db *fakeSyncNoneDB) Get(bucket, key []byte) ([]byte, error) {
	entries, ok := db.buckets[string(bucket)]
	if !ok {
		return nil, ErrBucketNotFound
	}
	value, ok := entries[string(key)]
	if !ok {
		return nil, ErrKeyNotFound
	}
	return slices.Clone(value), nil
}

type fakeSyncNoneTx struct {
	buckets map[string]map[string][]byte
}

func (tx *fakeSyncNoneTx) Writable() bool                 { return true }
func (tx *fakeSyncNoneTx) DeleteBucket(name []byte) error { delete(tx.buckets, string(name)); return nil }

func (tx *fakeSyncNoneTx) CreateBucket(name []byte) (Bucket, error) {
	key := string(name)
	if _, exists := tx.buckets[key]; exists {
		return nil, ErrBucketExists
	}
	tx.buckets[key] = make(map[string][]byte)
	return &fakeSyncNoneBucket{entries: tx.buckets[key]}, nil
}

func (tx *fakeSyncNoneTx) Bucket(name []byte) (Bucket, error) {
	entries, ok := tx.buckets[string(name)]
	if !ok {
		return nil, ErrBucketNotFound
	}
	return &fakeSyncNoneBucket{entries: entries}, nil
}

type fakeSyncNoneBucket struct {
	entries map[string][]byte
}

func (b *fakeSyncNoneBucket) Bucket([]byte) (Bucket, error)                 { return nil, ErrBucketNotFound }
func (b *fakeSyncNoneBucket) CreateBucket([]byte) (Bucket, error)           { return nil, ErrInvalid }
func (b *fakeSyncNoneBucket) DeleteBucket([]byte) error                     { return ErrInvalid }
func (b *fakeSyncNoneBucket) Delete(key []byte) error                       { delete(b.entries, string(key)); return nil }
func (b *fakeSyncNoneBucket) DeleteBatch([][]byte) error                    { return ErrInvalid }
func (b *fakeSyncNoneBucket) Cursor() (Cursor, error)                       { return nil, ErrInvalid }
func (b *fakeSyncNoneBucket) ScanRange(_, _ []byte, _ func([]byte, []byte) error) error { return ErrInvalid }
func (b *fakeSyncNoneBucket) ScanPrefix(_ []byte, _ func([]byte, []byte) error) error   { return ErrInvalid }
func (b *fakeSyncNoneBucket) ScanReverse(_ func([]byte, []byte) error) error            { return ErrInvalid }
func (b *fakeSyncNoneBucket) Stats() (BucketStats, error)                   { return BucketStats{KeyN: len(b.entries), BucketN: 1}, nil }

func (b *fakeSyncNoneBucket) Put(key, value []byte) error {
	b.entries[string(key)] = slices.Clone(value)
	return nil
}

func (b *fakeSyncNoneBucket) Get(key []byte) ([]byte, error) {
	value, ok := b.entries[string(key)]
	if !ok {
		return nil, ErrKeyNotFound
	}
	return slices.Clone(value), nil
}

func TestSyncNoneHealthyWritesKeepModelAndRollbackChecks(t *testing.T) {
	config := newConfig(2)
	config.Sync = SyncNone
	config.Checksums = false
	r := newRunner(Target{}, 2, config, Settings{})
	r.session = firstSession(&config)
	db := newFakeSyncNoneDB()
	mark := r.model.mark()
	var applied []txMutation
	err := db.Update(func(tx Tx) error {
		return r.runCallback(tx, []txMutation{
			{kind: mutationCreateBucket, path: "data"},
			{kind: mutationPut, path: "data", key: "key", value: []byte("committed")},
		}, false, endReturn, &applied)
	})
	r.finishCommit("update", mark, err, applied)
	if r.failure != nil || r.model.latest != 1 || r.stats.Commits != 1 {
		t.Fatalf("healthy commit: failure=%v latest=%d commits=%d", r.failure, r.model.latest, r.stats.Commits)
	}
	err = db.Update(func(tx Tx) error {
		return r.runCallback(tx, []txMutation{
			{kind: mutationPut, path: "data", key: "key", value: []byte("aborted")},
		}, true, endReturn, &applied)
	})
	if !errors.Is(err, errAbort) || len(applied) != 0 || r.model.latest != 1 {
		t.Fatalf("callback rollback: error=%v applied=%d latest=%d", err, len(applied), r.model.latest)
	}
	value, err := db.Get([]byte("data"), []byte("key"))
	if err := r.checkValue("Get", "data", "key", value, err); err != nil {
		t.Fatalf("rollback changed the engine or model: %v", err)
	}
	if err := r.checkValue("wrong value", "data", "key", []byte("corrupt"), nil); !errors.Is(err, errCheckFailed) || r.failure == nil {
		t.Fatal("SyncNone stopped checking returned values against the model")
	}
}

func TestWALSessionKeepsPendingCrash(t *testing.T) {
	for _, mode := range []Sync{SyncFull, SyncNormal, SyncNone} {
		t.Run(syncNames[mode], func(t *testing.T) {
			config := newConfig(2)
			config.OptionChanges = false
			config.Sync = mode
			config.Disk = disk.Config{}
			r := newRunner(Target{}, 2, config, Settings{})
			r.sessions = 1
			file, err := r.fsys.OpenFile("/probe", os.O_CREATE|os.O_RDWR, 0o600)
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			r.fsys.ScheduleCrash(1)
			r.startSession()
			if _, err := file.WriteAt([]byte("data"), 0); !errors.Is(err, disk.ErrCrashed) {
				t.Fatalf("WAL mode lost its scheduled crash: %v", err)
			}
		})
	}
}
