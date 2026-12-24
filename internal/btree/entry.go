package btree

// Entry is a key, value, and kind stored together in a leaf. Its byte slices are read-only unless the caller owns them.
type Entry struct {
	flags uint32
	key   []byte
	value []byte
}

// NewEntry retains key and value until insertion, which copies them.
// flags identifies a plain value or a nested bucket root.
func NewEntry(flags uint32, key, value []byte) Entry {
	return Entry{flags: flags, key: key, value: value}
}

func (e Entry) Flags() uint32 {
	return e.flags
}

func (e Entry) Key() []byte {
	return e.key
}

func (e Entry) Value() []byte {
	return e.value
}
