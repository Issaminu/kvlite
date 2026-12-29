package page

import "errors"

var (
	ErrInvalid         = errors.New("invalid database or argument")
	ErrVersionMismatch = errors.New("version mismatch")
	ErrChecksum        = errors.New("checksum error")
)
