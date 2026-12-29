package engine

import (
	"compress/gzip"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func readFormatFile(tb testing.TB, name string) []byte {
	tb.Helper()
	compressed, err := formatV1.Open("testdata/format-v1/" + name + ".gz")
	if err != nil {
		tb.Fatal(err)
	}
	reader, err := gzip.NewReader(compressed)
	if err != nil {
		tb.Fatal(err)
	}
	data, err := io.ReadAll(reader)
	if err != nil {
		tb.Fatal(err)
	}
	return data
}

// damage changes data at the places that edits selects. Each edit has five bytes: a three-byte position, a length, and a new byte value.
// It also cuts the end of data when the last edit is incomplete and its first byte is odd.
func damage(data, edits []byte) []byte {
	data = append([]byte(nil), data...)
	for ; len(edits) >= 5 && len(data) > 0; edits = edits[5:] {
		position := (int(edits[0]) | int(edits[1])<<8 | int(edits[2])<<16) % len(data)
		for index := position; index < min(position+1+int(edits[3])%16, len(data)); index++ {
			data[index] = edits[4]
		}
	}
	if len(edits) > 1 && edits[0]%2 == 1 {
		data = data[:len(data)*int(edits[1])/256]
	}
	return data
}

// FuzzOpenDamagedFiles opens database files with damaged bytes, and it reads and changes all data that it finds.
// Damage can cause errors or wrong values, because crashed.db has no data-page checksums. It must not cause a panic or an endless loop.
func FuzzOpenDamagedFiles(f *testing.F) {
	main, wal, clean := readFormatFile(f, "crashed.db"), readFormatFile(f, "crashed.db-wal"), readFormatFile(f, "clean.db")
	f.Add([]byte(nil), []byte(nil), uint8(0))
	f.Add([]byte{0, 32, 1, 3, 255}, []byte(nil), uint8(1))
	f.Add([]byte(nil), []byte{20, 0, 0, 0, 7}, uint8(2))
	f.Add([]byte{1, 128}, []byte{1, 128}, uint8(3))
	// The tree pages of crashed.db and clean.db start after the metadata and allocation pages, at page 19.
	for offset := range 32 {
		position := 19*4096 + offset
		f.Add([]byte{byte(position), byte(position >> 8), byte(position >> 16), 0, 255}, []byte(nil), uint8(1+offset%2*4))
	}
	directory := f.TempDir()
	f.Fuzz(func(t *testing.T, mainEdits, walEdits []byte, mode uint8) {
		path := filepath.Join(directory, "damaged.db")
		source := main
		if mode&4 != 0 {
			source = clean
		}
		if err := os.WriteFile(path, damage(source, mainEdits), 0o600); err != nil {
			t.Fatal(err)
		}
		_ = os.Remove(path + "-wal")
		if mode&1 == 0 && mode&4 == 0 {
			if err := os.WriteFile(path+"-wal", damage(wal, walEdits), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		db, err := Open(path, 0o600, &Options{ReadOnly: mode&2 != 0, Synchronous: SyncNone})
		if err != nil {
			return
		}
		defer db.Close()
		_ = db.View(func(tx *Tx) error {
			data, err := tx.Bucket([]byte("data"))
			if err != nil {
				return err
			}
			for key := range formatKeys {
				_, _ = data.Get([]byte{'k', 'e', 'y', '-', '0', byte('0' + key/10), byte('0' + key%10)})
			}
			_, _ = data.Stats()
			_ = data.ScanReverse(func(_, _ []byte) error { return nil })
			visited := 0
			return data.ScanRange(nil, nil, func(_, _ []byte) error {
				if visited++; visited > 1<<20 {
					t.Fatal("the scan of a damaged file does not end")
				}
				return nil
			})
		})
		if mode&2 != 0 {
			return
		}
		_ = db.Put([]byte("data"), []byte("key-005"), make([]byte, 9000))
		_ = db.Delete([]byte("data"), []byte("key-010"))
		_ = db.Checkpoint()
	})
}
