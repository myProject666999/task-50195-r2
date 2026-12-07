package lsmkv

import (
	"errors"
	"fmt"
)

// Sentinel errors. Callers should use errors.Is instead of comparing values.
var (
	// ErrCorrupt is returned when a WAL, SST, or manifest fails validation.
	// The concrete *CorruptError carries the file name and byte offset.
	ErrCorrupt = errors.New("lsmkv: corrupted data")

	// ErrUnsupportedVersion is returned when a file uses a format version
	// newer than this implementation understands.
	ErrUnsupportedVersion = errors.New("lsmkv: unsupported format version")

	// ErrClosed is returned after the database has been closed.
	ErrClosed = errors.New("lsmkv: database closed")

	// ErrInvalidArgument is returned for invalid API arguments.
	ErrInvalidArgument = errors.New("lsmkv: invalid argument")
)

// CorruptError identifies a corrupt file and the offset at which validation
// failed. It never contains user keys or values.
type CorruptError struct {
	File   string
	Offset int64
	Kind   string
	Err    error
}

func (e *CorruptError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("lsmkv: corrupt data in %s at offset %d: %s: %v", e.File, e.Offset, e.Kind, e.Err)
	}
	return fmt.Sprintf("lsmkv: corrupt data in %s at offset %d: %s", e.File, e.Offset, e.Kind)
}

// Unwrap makes errors.Is(err, ErrCorrupt) true.
func (e *CorruptError) Unwrap() error { return ErrCorrupt }

// VersionError reports an unsupported on-disk format version. It never
// contains user data.
type VersionError struct {
	File      string
	Got       uint64
	Supported uint64
	Component string
}

func (e *VersionError) Error() string {
	return fmt.Sprintf("lsmkv: unsupported %s format version %d in %s (supported up to %d)",
		e.Component, e.Got, e.File, e.Supported)
}

// Unwrap makes errors.Is(err, ErrUnsupportedVersion) true.
func (e *VersionError) Unwrap() error { return ErrUnsupportedVersion }

func corruptf(file string, offset int64, kind string, err error) *CorruptError {
	return &CorruptError{File: file, Offset: offset, Kind: kind, Err: err}
}
