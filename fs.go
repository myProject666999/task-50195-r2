package lsmkv

import (
	"errors"
	"io"
	"io/fs"
	"os"
	"path"
)

// FileInfo is the subset of fs.FileInfo used by the engine.
type FileInfo = fs.FileInfo

// File is the file handle interface used by the engine. *os.File and
// *MemoryFileHandle satisfy it.
type File interface {
	io.Reader
	io.Writer
	io.Closer
	Sync() error
	Truncate(size int64) error
	Stat() (FileInfo, error)
}

// FS is the injectable file-system boundary. Every persistent file access in
// the engine goes through this interface. The production implementation is
// OSFS; tests normally use MemoryFS.
type FS interface {
	OpenFile(name string, flag int, perm os.FileMode) (File, error)
	Remove(name string) error
	Rename(oldName, newName string) error
	MkdirAll(name string, perm os.FileMode) error
	Stat(name string) (FileInfo, error)
	ReadDir(name string) ([]string, error)
	// SyncDir persists directory-entry changes (create/rename/remove) in the
	// same way that fsync(2) on a directory does.
	SyncDir(name string) error
}

// OSFS uses the operating system file system.
type OSFS struct{}

// OpenFile implements FS.
func (OSFS) OpenFile(name string, flag int, perm os.FileMode) (File, error) {
	return os.OpenFile(name, flag, perm)
}

// Remove implements FS.
func (OSFS) Remove(name string) error { return os.Remove(name) }

// Rename implements FS.
func (OSFS) Rename(oldName, newName string) error { return os.Rename(oldName, newName) }

// MkdirAll implements FS.
func (OSFS) MkdirAll(name string, perm os.FileMode) error { return os.MkdirAll(name, perm) }

// Stat implements FS.
func (OSFS) Stat(name string) (FileInfo, error) { return os.Stat(name) }

// ReadDir implements FS.
func (OSFS) ReadDir(name string) ([]string, error) {
	entries, err := os.ReadDir(name)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names, nil
}

// SyncDir implements FS.
func (OSFS) SyncDir(name string) error {
	d, err := os.Open(name)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func joinPath(elements ...string) string {
	return path.Join(elements...)
}

func dirOf(name string) string { return path.Dir(name) }

func baseName(name string) string { return path.Base(name) }

// isNotExist reports whether err indicates a missing file or directory.
func isNotExist(err error) bool {
	return errors.Is(err, fs.ErrNotExist) || os.IsNotExist(err)
}
