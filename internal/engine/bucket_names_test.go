package engine

import (
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"testing"

	"github.com/Issaminu/kvlite/internal/btree"
)

func TestTxBucketNames(t *testing.T) {
	for _, memory := range []bool{false, true} {
		t.Run(fmt.Sprintf("memory=%t", memory), func(t *testing.T) {
			db := OpenMemory()
			if !memory {
				var err error
				if db, err = Open(filepath.Join(t.TempDir(), "test.db"), 0o600, nil); err != nil {
					t.Fatal(err)
				}
			}
			defer db.Close()

			names := func(tx *Tx) []string {
				t.Helper()
				list, err := tx.BucketNames()
				if err != nil {
					t.Fatal(err)
				}
				result := make([]string, len(list))
				for index, name := range list {
					result[index] = string(name)
					// The names are copies, so a caller can change them.
					clear(name)
				}
				return result
			}

			var saved *Tx
			if err := db.View(func(tx *Tx) error {
				saved = tx
				if got := names(tx); len(got) != 0 {
					t.Errorf("empty database: got %q", got)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := saved.BucketNames(); !errors.Is(err, ErrTxClosed) {
				t.Errorf("closed transaction: got %v, want ErrTxClosed", err)
			}

			// Enough buckets to give the catalog more than one leaf.
			var want []string
			if err := db.Update(func(tx *Tx) error {
				for index := range 1000 {
					name := fmt.Sprintf("bucket-%04d", 999-index)
					bucket, err := tx.CreateBucket([]byte(name))
					if err != nil {
						return err
					}
					want = append(want, name)
					if index == 0 {
						if _, err := bucket.CreateBucket([]byte("nested")); err != nil {
							return err
						}
						if err := bucket.Put([]byte("key"), []byte("value")); err != nil {
							return err
						}
					}
				}
				slices.Sort(want)
				if got := names(tx); !slices.Equal(got, want) {
					t.Errorf("own creates: got %d names, want %d in key order", len(got), len(want))
				}
				if err := tx.DeleteBucket([]byte(want[0])); err != nil {
					return err
				}
				want = want[1:]
				if got := names(tx); !slices.Equal(got, want) {
					t.Errorf("own delete: got %d names, want %d", len(got), len(want))
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := db.View(func(tx *Tx) error {
				// The second call also checks that the caller's change of the first result did not change the database.
				for range 2 {
					if got := names(tx); !slices.Equal(got, want) {
						t.Errorf("committed names: got %d, want %d in key order", len(got), len(want))
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestTxBucketNames_PlainValue puts a plain value in the top-level tree, as only a damaged file can have.
func TestTxBucketNames_PlainValue(t *testing.T) {
	db := OpenMemory()
	defer db.Close()
	if err := db.Update(func(tx *Tx) error {
		return tx.putCatalogEntry(btree.NewEntry(0, []byte("key"), []byte("value")))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.View(func(tx *Tx) error {
		if names, err := tx.BucketNames(); !errors.Is(err, ErrIncompatibleValue) || names != nil {
			t.Errorf("got names %q and error %v, want ErrIncompatibleValue", names, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
