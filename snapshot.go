package lsmkv

import "sync"

// Snapshot is a fixed MVCC read point. Writes committed after the snapshot
// sequence are invisible to it. The snapshot also pins the SST Version it
// was created from, so compaction cannot change the files its reads use.
type Snapshot struct {
	db        *DB
	seq       uint64
	view      *ReadView
	closeOnce sync.Once
}

// Seq returns the fixed visible sequence number.
func (s *Snapshot) Seq() uint64 { return s.seq }

// Get reads a key at the snapshot sequence.
func (s *Snapshot) Get(key []byte) ([]byte, bool, error) {
	if s == nil || s.view == nil {
		return nil, false, ErrClosed
	}
	e, ok := s.view.get(key)
	if !ok || e.Kind == KindDelete {
		return nil, false, nil
	}
	return cloneBytes(e.Value), true, nil
}

// NewIterator creates an iterator fixed to this snapshot. Each iterator owns
// its own retention of the snapshot's Version, so closing one iterator does
// not release the snapshot's read view.
func (s *Snapshot) NewIterator(opts ...IteratorOption) (*Iterator, error) {
	if s == nil || s.view == nil {
		return nil, ErrClosed
	}
	// Share the immutable cutoff/memtable set, but give the iterator its own
	// Version reference. Iterator.Close releases this view.
	view := &ReadView{seq: s.seq, mems: s.view.mems, version: s.view.version}
	s.view.version.retain()
	return newIterator(view, opts)
}

// Close releases the snapshot and its pinned read version.
func (s *Snapshot) Close() error {
	s.closeOnce.Do(func() {
		s.db.unregisterSnapshot(s.seq)
		s.view.release()
		s.view = nil
	})
	return nil
}

type snapshotRegistry struct {
	mu   sync.RWMutex
	seqs map[uint64]int
}

func newSnapshotRegistry() *snapshotRegistry {
	return &snapshotRegistry{seqs: make(map[uint64]int)}
}

func (r *snapshotRegistry) add(seq uint64) {
	r.mu.Lock()
	r.seqs[seq]++
	r.mu.Unlock()
}

func (r *snapshotRegistry) remove(seq uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := r.seqs[seq]
	if n <= 1 {
		delete(r.seqs, seq)
		return
	}
	r.seqs[seq] = n - 1
}

// sequences returns sorted live snapshot sequences.
func (r *snapshotRegistry) sequences() []uint64 {
	r.mu.RLock()
	out := make([]uint64, 0, len(r.seqs))
	for seq := range r.seqs {
		out = append(out, seq)
	}
	r.mu.RUnlock()
	sortUvarint(out)
	return out
}

// minSequence returns the smallest live snapshot sequence, or (false,0) if
// no snapshot is alive.
func (r *snapshotRegistry) minSequence() (uint64, bool) {
	seqs := r.sequences()
	if len(seqs) == 0 {
		return 0, false
	}
	return seqs[0], true
}

func sortUvarint(values []uint64) {
	for i := 1; i < len(values); i++ {
		for j := i; j > 0 && values[j-1] > values[j]; j-- {
			values[j-1], values[j] = values[j], values[j-1]
		}
	}
}
