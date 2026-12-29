package page

import (
	"bytes"
	"testing"
)

// FuzzDecodeMeta reads metadata from arbitrary bytes. Metadata must encode to the bytes that it came from.
func FuzzDecodeMeta(f *testing.F) {
	f.Add(EncodeMeta(NewMeta(4096)))
	f.Fuzz(func(t *testing.T, data []byte) {
		meta, err := DecodeMeta(data)
		if err != nil {
			return
		}
		if encoded := EncodeMeta(meta); !bytes.Equal(encoded, data) {
			t.Fatalf("got %x, want %x", encoded, data)
		}
		_ = meta.Validate()
	})
}
