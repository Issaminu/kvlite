package kvlite_test

import (
	"bytes"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/Issaminu/kvlite"
)

// TestUpdateGetBytesSurviveLaterPuts checks that a value from Get keeps its bytes after later puts change the same leaf in the same callback.
// A private node changes its image in place, so a later put must not write over bytes that a caller still holds.
func TestUpdateGetBytesSurviveLaterPuts(t *testing.T) {
	db, err := kvlite.Open(filepath.Join(t.TempDir(), "database"), 0600, &kvlite.Options{Synchronous: kvlite.SyncNone})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	err = db.Update(func(tx *kvlite.Tx) error {
		bucket, err := tx.CreateBucket([]byte("bucket"))
		if err != nil {
			return err
		}
		for i := range 20 {
			if err := bucket.Put(fmt.Appendf(nil, "key-%02d", i*2), fmt.Appendf(nil, "value-%02d", i*2)); err != nil {
				return err
			}
		}
		held, err := bucket.Get([]byte("key-20"))
		if err != nil {
			return err
		}
		want := bytes.Clone(held)
		// Each insert goes before the held entry and moves the bytes of the leaf.
		for i := range 10 {
			if err := bucket.Put(fmt.Appendf(nil, "key-%02d", i*2+1), bytes.Repeat([]byte("x"), 7)); err != nil {
				return err
			}
			if !bytes.Equal(held, want) {
				return fmt.Errorf("put %d changed held value: got %q, want %q", i, held, want)
			}
		}
		if err := bucket.Delete([]byte("key-00")); err != nil {
			return err
		}
		if !bytes.Equal(held, want) {
			return fmt.Errorf("delete changed held value: got %q, want %q", held, want)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
