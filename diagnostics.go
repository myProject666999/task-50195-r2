package lsmkv

import "fmt"

// KeyVersion is one diagnostic version of a key and its location.
type KeyVersion struct {
	Location string
	Layer    string
	Seq      uint64
	Kind     byte
}

// DebugVersions returns all known versions of key in the active memtable,
// pending flush memtables, and current SST files, ordered by sequence. It is
// read-only and intended for tests and diagnostics. It does not return values.
func (db *DB) DebugVersions(key []byte) ([]KeyVersion, error) {
	if err := db.checkOpen(); err != nil {
		return nil, err
	}
	db.mu.RLock()
	defer db.mu.RUnlock()

	var out []KeyVersion
	addMT := func(mt *memTable, location string, layer string) {
		if mt == nil {
			return
		}
		for _, e := range mt.versionsForKey(key) {
			out = append(out, KeyVersion{
				Location: location,
				Layer:    layer,
				Seq:      e.Seq,
				Kind:     e.Kind,
			})
		}
	}
	addMT(db.active, fmt.Sprintf("memtable-%d", db.active.id), "mem")
	for _, job := range db.jobs {
		addMT(job.mt, fmt.Sprintf("memtable-%d (wal %s)", job.mt.id, baseName(job.walPath)), "mem-flush")
	}
	for _, t := range db.version.tables {
		for _, e := range t.versionsForKey(key) {
			out = append(out, KeyVersion{
				Location: t.name,
				Layer:    fmt.Sprintf("L%d", t.level),
				Seq:      e.Seq,
				Kind:     e.Kind,
			})
		}
	}
	SortKeyVersions(out)
	return out, nil
}

// SortKeyVersions sorts diagnostic records by sequence ascending.
func SortKeyVersions(vs []KeyVersion) {
	for i := 1; i < len(vs); i++ {
		for j := i; j > 0 && vs[j-1].Seq > vs[j].Seq; j-- {
			vs[j-1], vs[j] = vs[j], vs[j-1]
		}
	}
}
