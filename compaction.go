package lsmkv

import (
	"fmt"
)

// Compact performs a full leveled compaction: all current SSTs from all levels
// are merged into one SST at BottomLevel. Live snapshots determine which
// versions survive. The compaction is snapshot-aware and implements the three
// deletion-marker discard conditions from the specification.
//
// Input files replaced by the manifest switch are marked obsolete but are not
// deleted until every iterator/snapshot that pinned the old Version releases
// it.
func (db *DB) Compact() error {
	if err := db.checkOpen(); err != nil {
		return err
	}
	db.compactionMu.Lock()
	defer db.compactionMu.Unlock()

	// Persist all memtables first so the file-set compaction has a complete
	// SST view.
	if err := db.Flush(); err != nil {
		return err
	}

	db.fileMu.Lock()
	defer db.fileMu.Unlock()

	db.mu.RLock()
	oldManifest := cloneManifest(db.manifest)
	oldVersion := db.version
	snapSeqs := db.snapshots.sequences()
	db.mu.RUnlock()

	var input []MVCCEntry
	for _, t := range oldVersion.tables {
		input = append(input, t.entries...)
	}
	SortEntriesForSST(input)
	kept := planFullCompaction(input, snapSeqs)

	newManifest := &ManifestData{
		Version:    ManifestFormatVersion,
		DurableSeq: oldManifest.DurableSeq,
	}
	var newTables []*Table
	if len(kept) > 0 {
		db.mu.Lock()
		db.nextSSTID++
		id := db.nextSSTID
		db.mu.Unlock()
		path := sstPathForID(db.dir, id)
		table, err := writeSST(db.fs, path, kept)
		if err != nil {
			return fmt.Errorf("write compaction output: %w", err)
		}
		table.level = BottomLevel
		minSeq, maxSeq := sequenceBounds(kept)
		newManifest.SSTs = []SSTMeta{{
			Name:   baseName(path),
			Level:  BottomLevel,
			MinSeq: minSeq,
			MaxSeq: maxSeq,
		}}
		newTables = []*Table{table}
	}

	if err := atomicWriteManifest(db.fs, db.dir, newManifest); err != nil {
		return fmt.Errorf("commit compaction manifest: %w", err)
	}
	newVersion := newVersion(newTables)

	// The old file set is no longer referenced by the manifest. Marking it
	// obsolete makes the last Version release remove each file.
	for _, t := range oldVersion.tables {
		t.markObsolete()
	}

	db.mu.Lock()
	db.manifest = newManifest
	db.version = newVersion
	db.mu.Unlock()

	// Drop the database owner reference. Existing iterators/snapshots retain
	// oldVersion and therefore keep input files readable and on disk.
	oldVersion.release()
	return nil
}

// planFullCompaction applies the snapshot retention and tombstone GC rules for
// a full merge into the bottom level where no lower level contains any key.
//
// For the smallest live snapshot sequence minSnap:
//   - every version newer than minSnap is retained;
//   - among versions at or below minSnap only the newest is a candidate;
//   - a candidate deletion is dropped when the tombstone GC conditions hold.
//
// When no snapshot exists, only the newest version per key is considered, and
// a bottom-level tombstone with no lower versions is removed.
func planFullCompaction(input []MVCCEntry, snapSeqs []uint64) []MVCCEntry {
	minSnap, hasSnapshot := minSequence(snapSeqs)
	var out []MVCCEntry
	i := 0
	for i < len(input) {
		key := input[i].Key
		j := i + 1
		for j < len(input) && compareKeys(input[j].Key, key) == 0 {
			j++
		}
		group := input[i:j] // sorted by key asc, seq desc
		out = append(out, compactKeyGroupBottom(group, minSnap, hasSnapshot)...)
		i = j
	}
	SortEntriesForSST(out)
	return out
}

func minSequence(seqs []uint64) (uint64, bool) {
	if len(seqs) == 0 {
		return 0, false
	}
	m := seqs[0]
	for _, s := range seqs[1:] {
		if s < m {
			m = s
		}
	}
	return m, true
}

func compactKeyGroupBottom(group []MVCCEntry, minSnap uint64, hasSnapshot bool) []MVCCEntry {
	if len(group) == 0 {
		return nil
	}
	if !hasSnapshot {
		newest := group[0]
		if newest.Kind == KindDelete && tombstoneCanDiscardBottom(newest.Seq, nil) {
			return nil
		}
		return []MVCCEntry{newest}
	}

	var kept []MVCCEntry
	boundaryKept := false
	for _, e := range group {
		if e.Seq > minSnap {
			// Versions newer than the oldest live snapshot are all retained.
			// A tombstone among them is still blocked when a snapshot has a
			// smaller sequence; minSnap is exactly that smallest snapshot.
			if e.Kind == KindDelete && e.Seq > minSnap {
				// Condition 3 fails: a live snapshot has sequence minSnap < e.Seq.
				kept = append(kept, e)
				continue
			}
			kept = append(kept, e)
			continue
		}
		// First entry at or below minSnap is the newest version visible to
		// the oldest snapshot.
		if !boundaryKept {
			boundaryKept = true
			if e.Kind == KindDelete && tombstoneCanDiscardBottom(e.Seq, snapSeqsBelow(minSnap)) {
				// Dropping the tombstone and all older versions yields the same
				// absent result for every snapshot at or above this sequence.
				continue
			}
			kept = append(kept, e)
		}
		// All older versions are obsolete for the snapshot horizon.
	}
	return kept
}

// snapSeqsBelow returns snapshot sequences strictly below marker. In the full
// compaction caller we only know minSnap; for boundary markers <= minSnap the
// answer is always empty because minSnap is the minimum. This helper keeps the
// three-condition predicate explicit and testable.
func snapSeqsBelow(minSnap uint64) []uint64 { return nil }

// tombstoneCanDiscardBottom checks conditions 1 and 3 for a full bottom-level
// compaction with no lower levels:
//
//  1. output is the bottom level (caller guarantees this);
//  2. no lower level has any version of the key (full merge guarantees this);
//  3. no live snapshot has sequence smaller than the tombstone sequence.
//
// `snapshotsBelow` contains exactly the live snapshot sequences < marker.
func tombstoneCanDiscardBottom(markerSeq uint64, snapshotsBelow []uint64) bool {
	return len(snapshotsBelow) == 0
}
