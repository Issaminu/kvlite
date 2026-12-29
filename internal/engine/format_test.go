package engine

import (
	"bytes"
	"compress/gzip"
	"embed"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/Issaminu/kvlite/internal/checksum"
	"github.com/Issaminu/kvlite/internal/fileio"
	"github.com/Issaminu/kvlite/internal/page"
)

// changeMetaPage changes one encoded metadata page of a closed database and writes a correct checksum, as a newer KVLite release does.
func changeMetaPage(t *testing.T, path string, id page.ID, change func(meta []byte)) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	pageSize := binary.LittleEndian.Uint64(data[8:16])
	meta := data[uint64(id)*pageSize:][:page.MetaSize]
	change(meta)
	binary.LittleEndian.PutUint32(meta[44:48], checksum.Sum32(meta[:44]))
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func createClosedDB(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "format.db")
	db, err := Open(path, 0o600, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *Tx) error {
		bucket, err := tx.CreateBucket([]byte("b"))
		if err != nil {
			return err
		}
		return bucket.Put([]byte("k"), []byte("v"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}

// TestOpen_NewerMinorVersion checks that this code reads and writes a file of a newer minor version.
// It must keep the version and the flags that it does not know.
func TestOpen_NewerMinorVersion(t *testing.T) {
	const newerMinor = page.FormatVersion + 1<<16
	path := createClosedDB(t)
	for id := range page.ID(2) {
		changeMetaPage(t, path, id, func(meta []byte) {
			binary.LittleEndian.PutUint32(meta[4:8], newerMinor)
			meta[43] = 0x80 // an unknown flag
		})
	}
	for _, key := range []string{"k2", "k3"} {
		db, err := Open(path, 0o600, nil)
		if err != nil {
			t.Fatal(err)
		}
		if value, err := db.Get([]byte("b"), []byte("k")); err != nil || string(value) != "v" {
			t.Fatalf("Get: got %q, %v", value, err)
		}
		if err := db.Put([]byte("b"), []byte(key), []byte("v")); err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	pageSize := binary.LittleEndian.Uint64(data[8:16])
	for id := range uint64(2) {
		meta := data[id*pageSize:][:page.MetaSize]
		if version := binary.LittleEndian.Uint32(meta[4:8]); version != newerMinor || meta[43] != 0x80 {
			t.Fatalf("metadata page %d: got version %#x and flags %x, want version %#x and the unknown flag", id, version, meta[40:44], newerMinor)
		}
	}
}

// TestOpen_NewerMajorVersion checks that this code refuses a file of a newer major version and does not change it.
func TestOpen_NewerMajorVersion(t *testing.T) {
	path := createClosedDB(t)
	for id := range page.ID(2) {
		changeMetaPage(t, path, id, func(meta []byte) { binary.LittleEndian.PutUint32(meta[4:8], page.FormatVersion+1) })
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, readOnly := range []bool{true, false} {
		if _, err := Open(path, 0o600, &Options{ReadOnly: readOnly}); !errors.Is(err, ErrVersionMismatch) {
			t.Fatalf("Open with ReadOnly=%v: got %v, want ErrVersionMismatch", readOnly, err)
		}
	}
	if _, err := os.Stat(path + "-wal"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the failed open left a WAL file: %v", err)
	}
	if after, err := os.ReadFile(path); err != nil || !bytes.Equal(after, before) {
		t.Fatalf("the failed open changed the file (read error: %v)", err)
	}
}

// The files in testdata/format-v1 are the 1.0 file format. Every later version must open them, so never replace them.
// clean.db was closed. crashed.db and its WAL are copies of an open database, so the newest commits are only in the WAL.
//
//go:embed testdata/format-v1/*.gz
var formatV1 embed.FS

// formatKeys is the number of keys in bucket "data" of each format file.
const formatKeys = 60

func formatValue(index int) []byte {
	// Every tenth value needs several pages.
	length := 20 + index
	if index%10 == 0 {
		length = 10000 + index
	}
	return bytes.Repeat([]byte{byte(index + 1)}, length)
}

func fillFormatKeys(db *DB, first, last int) error {
	for index := first; index < last; index++ {
		if err := db.Put([]byte("data"), fmt.Appendf(nil, "key-%03d", index), formatValue(index)); err != nil {
			return err
		}
	}
	return nil
}

func checkFormatFile(t *testing.T, path string, options *Options) {
	t.Helper()
	db, err := Open(path, 0o600, options)
	if err != nil {
		t.Fatalf("open with ReadOnly=%v: %v", options.ReadOnly, err)
	}
	defer db.Close()
	if err := db.View(func(tx *Tx) error {
		data, err := tx.Bucket([]byte("data"))
		if err != nil {
			return err
		}
		for index := range formatKeys {
			key := fmt.Appendf(nil, "key-%03d", index)
			value, err := data.Get(key)
			if err != nil || !bytes.Equal(value, formatValue(index)) {
				return fmt.Errorf("%s: got %d bytes, error %w", key, len(value), err)
			}
		}
		nested, err := data.Bucket([]byte("nested"))
		if err != nil {
			return err
		}
		if value, err := nested.Get([]byte("k")); err != nil || string(value) != "nested value" {
			return fmt.Errorf("nested key: got %q, error %w", value, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.BlackoutCheckPages(); err != nil {
		t.Fatal(err)
	}
}

func TestOpen_FormatV1Files(t *testing.T) {
	for _, name := range []string{"clean.db", "crashed.db"} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), name)
			for _, suffix := range []string{"", "-wal"} {
				compressed, err := formatV1.Open("testdata/format-v1/" + name + suffix + ".gz")
				if errors.Is(err, os.ErrNotExist) && suffix != "" {
					continue
				}
				if err != nil {
					t.Fatal(err)
				}
				reader, err := gzip.NewReader(compressed)
				if err != nil {
					t.Fatal(err)
				}
				data, err := io.ReadAll(reader)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path+suffix, data, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			checkFormatFile(t, path, &Options{ReadOnly: true})
			checkFormatFile(t, path, &Options{})
		})
	}
}

// TestWriteFormatV1Files wrote the files in testdata/format-v1. Use it as the start for the files of a later format version.
func TestWriteFormatV1Files(t *testing.T) {
	directory := os.Getenv("KVLITE_WRITE_FORMAT_FILES")
	if directory == "" {
		t.Skip("set KVLITE_WRITE_FORMAT_FILES to an output directory")
	}
	save := func(from, to string) {
		data, err := os.ReadFile(from)
		if err != nil {
			t.Fatal(err)
		}
		var compressed bytes.Buffer
		writer := gzip.NewWriter(&compressed)
		if _, err := writer.Write(data); err != nil {
			t.Fatal(err)
		}
		if err := writer.Close(); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(directory, to+".gz"), compressed.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"clean.db", "crashed.db"} {
		path := filepath.Join(t.TempDir(), name)
		// Both files use 4 KiB pages. clean.db also has data-page checksums.
		db, err := OpenWithFS(path, 0o600, &Options{DataPageChecksums: name == "clean.db"}, fileio.OSFS{}, 4096)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Update(func(tx *Tx) error {
			data, err := tx.CreateBucket([]byte("data"))
			if err != nil {
				return err
			}
			nested, err := data.CreateBucket([]byte("nested"))
			if err != nil {
				return err
			}
			return nested.Put([]byte("k"), []byte("nested value"))
		}); err != nil {
			t.Fatal(err)
		}
		if err := fillFormatKeys(db, 0, formatKeys/2); err != nil {
			t.Fatal(err)
		}
		if err := db.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		if err := fillFormatKeys(db, formatKeys/2, formatKeys); err != nil {
			t.Fatal(err)
		}
		if name == "crashed.db" {
			save(path, name)
			save(path+"-wal", name+"-wal")
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		if name == "clean.db" {
			save(path, name)
		}
	}
}
