package wal

import "errors"

var (
	ErrRecordPayloadTooLarge = errors.New("record payload exceeds page size")         // ErrRecordPayloadTooLarge means a record payload exceeds the configured page size.
	ErrRecordPayloadRequired = errors.New("record has no payload")                    // ErrRecordPayloadRequired means a committed page has no payload.
	ErrWriteFailed           = errors.New("WAL write failed")                         // ErrWriteFailed means a commit failed after it started to write the WAL. The WAL then rejects later commits.
	errNoWALFile             = errors.New("WAL has no file and no way to create one") // errNoWALFile means a commit on a WAL without a file and without [Config.Create].
)
