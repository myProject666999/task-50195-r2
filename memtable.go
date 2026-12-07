package lsmkv

import (
	"sort"
	"sync"
	"sync/atomic"
)

// memTable is an in-memory MVCC table. It retains every version until the
// table is flushed; reads filter by snapshot sequence.
type memTable struct {
	id       uint64
	mu       sync.RWMutex
	all      []MVCCEntry
	versions map[string][]MVCCEntry
	keys     [][]byte
	size     atomic.Int64
}

func newMemTable(id uint64) *memTable {
	return &memTable{
		id:       id,
		versions: make(map[string][]MVCCEntry),
	}
}

func (m *memTable) add(e MVCCEntry) {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := cloneBytes(e.Key)
	e.Key = key
	if e.Kind == KindPut {
		e.Value = cloneBytes(e.Value)
	} else {
		e.Value = nil
	}
	m.all = append(m.all, e)
	ks := string(key)
	m.versions[ks] = append(m.versions[ks], e)
	// Maintain sorted unique key list. MemTables are bounded by the configured
	// byte threshold in tests and normal use; this keeps iterator setup simple.
	idx := sort.Search(len(m.keys), func(i int) bool {
		return compareKeys(m.keys[i], key) >= 0
	})
	if idx == len(m.keys) || compareKeys(m.keys[idx], key) != 0 {
		m.keys = append(m.keys, nil)
		copy(m.keys[idx+1:], m.keys[idx:])
		m.keys[idx] = key
	}
	m.size.Add(int64(len(key) + len(e.Value) + 8))
}

func (m *memTable) byteSize() int64 { return m.size.Load() }

// lookup returns the newest version of key with sequence <= readSeq.
func (m *memTable) lookup(key []byte, readSeq uint64) (MVCCEntry, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	vs := m.versions[string(key)]
	idx := sort.Search(len(vs), func(i int) bool { return vs[i].Seq > readSeq }) - 1
	if idx < 0 {
		return MVCCEntry{}, false
	}
	return vs[idx], true
}

// versionsForKey returns all versions of key in ascending sequence.
func (m *memTable) versionsForKey(key []byte) []MVCCEntry {
	m.mu.RLock()
	defer m.mu.RUnlock()
	vs := m.versions[string(key)]
	out := make([]MVCCEntry, len(vs))
	copy(out, vs)
	return out
}

// sortedEntries returns a copy sorted by key ascending and sequence
// descending, the order used by the merge iterator and SST writer.
func (m *memTable) sortedEntries() []MVCCEntry {
	m.mu.RLock()
	out := make([]MVCCEntry, len(m.all))
	copy(out, m.all)
	m.mu.RUnlock()
	SortEntriesForSST(out)
	return out
}

// SortEntriesForSST defines the canonical on-disk/merge order.
func SortEntriesForSST(entries []MVCCEntry) {
	sort.SliceStable(entries, func(i, j int) bool {
		c := compareKeys(entries[i].Key, entries[j].Key)
		if c != 0 {
			return c < 0
		}
		return entries[i].Seq > entries[j].Seq
	})
}
