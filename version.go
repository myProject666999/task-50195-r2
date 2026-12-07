package lsmkv

import "sync/atomic"

// Version is an immutable set of SST files visible to a read view. A Version
// owns one reference to each Table in its set. ReadViews additionally retain
// the Version while iterators/snapshots are alive.
type Version struct {
	tables []*Table
	refs   atomic.Int64
}

func newVersion(tables []*Table) *Version {
	v := &Version{tables: tables}
	v.refs.Store(1) // Owned by the database as the current version.
	for _, t := range tables {
		t.retainVersion()
	}
	return v
}

func (v *Version) retain() { v.refs.Add(1) }

func (v *Version) release() {
	if v.refs.Add(-1) == 0 {
		for _, t := range v.tables {
			t.releaseVersion()
		}
	}
}

// ReadView is a fixed MVCC read point. It combines the sequence cutoff, the
// memtables present when the view was created, and the immutable SST version.
type ReadView struct {
	seq     uint64
	mems    []*memTable
	version *Version
}

func (v *ReadView) release() {
	if v.version != nil {
		v.version.release()
	}
}

// get returns the newest visible entry at v.seq. A deletion is returned with
// Kind=KindDelete so callers can distinguish "absent because deleted" from
// "never written".
func (v *ReadView) get(key []byte) (MVCCEntry, bool) {
	var best MVCCEntry
	found := false
	consider := func(e MVCCEntry, ok bool) {
		if !ok {
			return
		}
		if !found || e.Seq > best.Seq {
			best = e
			found = true
		}
	}
	for _, mt := range v.mems {
		e, ok := mt.lookup(key, v.seq)
		consider(e, ok)
	}
	for _, t := range v.version.tables {
		e, ok := t.lookup(key, v.seq)
		consider(e, ok)
	}
	return best, found
}
