package lsmkv

import (
	"fmt"
	"os"
	"sync/atomic"
)

// Table is an immutable SST reader. Entries are loaded into memory at open;
// the file remains referenced for deletion accounting and diagnostics.
type Table struct {
	path     string
	name     string
	level    int
	entries  []MVCCEntry
	refCount atomic.Int64
	obsolete atomic.Bool
	fs       FS
}

func sstPathForID(dir string, id uint64) string {
	return joinPath(dir, sstDirName, fmt.Sprintf("%s%06d%s", sstNamePrefix, id, sstNameSuffix))
}

func listSSTFiles(fs FS, dir string) ([]string, error) {
	names, err := fs.ReadDir(joinPath(dir, sstDirName))
	if err != nil {
		if isNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var paths []string
	for _, name := range names {
		if len(name) > len(sstNamePrefix)+len(sstNameSuffix) &&
			startsWith(name, sstNamePrefix) && endsWith(name, sstNameSuffix) {
			paths = append(paths, joinPath(dir, sstDirName, name))
		}
	}
	return paths, nil
}

func startsWith(s, prefix string) bool { return len(s) >= len(prefix) && s[:len(prefix)] == prefix }
func endsWith(s, suffix string) bool {
	return len(s) >= len(suffix) && s[len(s)-len(suffix):] == suffix
}

// writeSST writes a complete SST, syncs it, closes it, and opens/validates it.
func writeSST(fs FS, path string, entries []MVCCEntry) (*Table, error) {
	SortEntriesForSST(entries)
	var b []byte
	b = append(b, sstMagic...)
	b = appendUvarint(b, SSTFormatVersion)
	b = appendUvarint(b, uint64(len(entries)))
	for _, e := range entries {
		b = appendString(b, string(e.Key))
		b = appendUvarint(b, e.Seq)
		b = append(b, e.Kind)
		if e.Kind == KindPut {
			b = appendString(b, string(e.Value))
		}
	}
	b = appendCRCSuffix(b)

	f, err := fs.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	writeErr := error(nil)
	if _, err := f.Write(b); err != nil {
		writeErr = err
	} else if err := f.Sync(); err != nil {
		writeErr = err
	}
	closeErr := f.Close()
	if writeErr != nil {
		return nil, writeErr
	}
	if closeErr != nil {
		return nil, closeErr
	}
	if err := fs.SyncDir(dirOf(path)); err != nil {
		return nil, err
	}
	return openSST(fs, path)
}

// openSST reads and validates an SST.
func openSST(fs FS, path string) (*Table, error) {
	data, err := readWholeFile(fs, path)
	if err != nil {
		return nil, corruptf(path, -1, "SST missing or unreadable", err)
	}
	if len(data) < len(sstMagic)+1+4 || string(data[:len(sstMagic)]) != string(sstMagic) {
		return nil, corruptf(path, 0, "bad SST magic or truncated header", nil)
	}
	pos := len(sstMagic)
	version, n := decodeUvarintAt(data, pos)
	if n <= 0 {
		return nil, corruptf(path, int64(pos), "invalid SST version", nil)
	}
	pos += n
	if version > SSTFormatVersion {
		return nil, &VersionError{File: path, Got: version, Supported: SSTFormatVersion, Component: "SST"}
	}
	payloadEnd, err := verifyTrailingCRC(data, path)
	if err != nil {
		return nil, err
	}
	payload := data[pos:payloadEnd]
	p := 0
	count, next, err := readUvarintAt(payload, p)
	if err != nil {
		return nil, sstCorrupt(path, p, err)
	}
	p = next
	if count > uint64(len(payload)) {
		return nil, corruptf(path, int64(pos+p), "SST entry count too large", nil)
	}
	entries := make([]MVCCEntry, 0, count)
	for i := uint64(0); i < count; i++ {
		key, np, err := readStringAt(payload, p)
		if err != nil {
			return nil, sstCorrupt(path, p, err)
		}
		p = np
		seq, np, err := readUvarintAt(payload, p)
		if err != nil {
			return nil, sstCorrupt(path, p, err)
		}
		p = np
		if p >= len(payload) {
			return nil, corruptf(path, int64(pos+p), "missing SST entry kind", nil)
		}
		kind := payload[p]
		p++
		if kind != KindPut && kind != KindDelete {
			return nil, corruptf(path, int64(pos+p), "unknown SST entry kind", nil)
		}
		var value []byte
		if kind == KindPut {
			val, np, err := readStringAt(payload, p)
			if err != nil {
				return nil, sstCorrupt(path, p, err)
			}
			p = np
			value = []byte(val)
		}
		entries = append(entries, MVCCEntry{Key: []byte(key), Seq: seq, Kind: kind, Value: value})
	}
	if p != len(payload) {
		return nil, corruptf(path, int64(pos+p), "SST trailing payload bytes", nil)
	}
	SortEntriesForSST(entries)
	return &Table{path: path, name: baseName(path), entries: entries, fs: fs}, nil
}

func sstCorrupt(path string, offset int, err error) error {
	if ce, ok := err.(*CorruptError); ok {
		ce.File = path
		return ce
	}
	return corruptf(path, int64(offset), "invalid SST payload", err)
}

// lookup returns the newest visible version at readSeq in this table.
func (t *Table) lookup(key []byte, readSeq uint64) (MVCCEntry, bool) {
	entries := t.entries
	idx := sortSearchKey(entries, key)
	if idx >= len(entries) || compareKeys(entries[idx].Key, key) != 0 {
		return MVCCEntry{}, false
	}
	for i := idx; i < len(entries) && compareKeys(entries[i].Key, key) == 0; i++ {
		if entries[i].Seq <= readSeq {
			return entries[i], true
		}
	}
	return MVCCEntry{}, false
}

func sortSearchKey(entries []MVCCEntry, key []byte) int {
	// Entries are sorted by key ascending, then seq descending.
	lo, hi := 0, len(entries)
	for lo < hi {
		mid := (lo + hi) / 2
		if compareKeys(entries[mid].Key, key) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

func (t *Table) versionsForKey(key []byte) []MVCCEntry {
	var out []MVCCEntry
	for _, e := range t.entries {
		if compareKeys(e.Key, key) == 0 {
			out = append(out, e)
		}
	}
	return out
}

func (t *Table) retainVersion() { t.refCount.Add(1) }

func (t *Table) releaseVersion() {
	if t.refCount.Add(-1) == 0 && t.obsolete.Load() {
		_ = t.fs.Remove(t.path)
	}
}

func (t *Table) markObsolete() {
	t.obsolete.Store(true)
	if t.refCount.Load() == 0 {
		_ = t.fs.Remove(t.path)
	}
}
