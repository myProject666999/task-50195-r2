package lsmkv

import (
	"fmt"
)

// rotateLocked freezes the active memtable into a flush job and installs a
// fresh active memtable/WAL segment. Callers must hold db.commitMu and db.mu
// (db.mu may be held for writing).
func (db *DB) rotateLocked() (*flushJob, error) {
	oldMT := db.active
	oldWAL := db.wal
	oldID := db.walID
	newID := oldID + 1

	newWAL, err := createWALWriter(db.fs, db.dir, newID, db.opts.SyncWrites)
	if err != nil {
		return nil, err
	}
	job := &flushJob{mt: oldMT, walPath: oldWAL.path}

	db.walID = newID
	db.wal = newWAL
	db.active = newMemTable(newID)
	db.jobs = append(db.jobs, job)

	// The old WAL receives no further appends. Its data was synced according
	// to SyncWrites on each append. Closing the handle does not remove the
	// file; the flush transaction removes it after the manifest is durable.
	_ = oldWAL.close()
	return job, nil
}

// Flush freezes the active memtable (if non-empty), flushes all pending
// memtables to SSTs, atomically updates the manifest, and removes the
// corresponding WAL files in the required order.
func (db *DB) Flush() error {
	if err := db.checkOpen(); err != nil {
		return err
	}

	db.commitMu.Lock()
	db.mu.Lock()
	var rotated *flushJob
	if db.active != nil && len(db.active.all) > 0 {
		job, err := db.rotateLocked()
		if err != nil {
			db.mu.Unlock()
			db.commitMu.Unlock()
			return fmt.Errorf("rotate memtable for flush: %w", err)
		}
		rotated = job
	}
	db.mu.Unlock()
	db.commitMu.Unlock()
	_ = rotated

	return db.flushAllJobs()
}

func (db *DB) flushAllJobs() error {
	for {
		db.mu.RLock()
		jobs := append([]*flushJob(nil), db.jobs...)
		db.mu.RUnlock()
		if len(jobs) == 0 {
			return nil
		}
		var firstErr error
		for _, job := range jobs {
			if err := job.flush(db); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		if firstErr != nil {
			return firstErr
		}
	}
}

func (j *flushJob) flush(db *DB) error {
	j.execMu.Lock()
	defer j.execMu.Unlock()
	if j.committed {
		return nil
	}
	return db.executeFlush(j)
}

func (db *DB) executeFlush(j *flushJob) error {
	// Serialize all manifest/version transitions. SST writing is performed
	// under this lock as well so compaction and flush cannot interleave their
	// file-set switches.
	db.fileMu.Lock()
	defer db.fileMu.Unlock()

	entries := j.mt.sortedEntries()
	if j.sstPath == "" {
		db.mu.Lock()
		db.nextSSTID++
		id := db.nextSSTID
		db.mu.Unlock()
		j.sstID = id
		j.sstPath = sstPathForID(db.dir, id)
	}

	table, err := writeSST(db.fs, j.sstPath, entries)
	if err != nil {
		return fmt.Errorf("write SST for flush job %s: %w", j.walPath, err)
	}

	db.mu.RLock()
	oldManifest := cloneManifest(db.manifest)
	oldVersion := db.version
	db.mu.RUnlock()

	newManifest := cloneManifest(oldManifest)
	newManifest.Version = ManifestFormatVersion
	if !manifestContainsSST(newManifest, baseName(j.sstPath)) {
		var minSeq, maxSeq uint64
		if len(entries) > 0 {
			minSeq = entries[len(entries)-1].Seq // sorted key then seq desc, not seq order
			maxSeq = entries[0].Seq
			// Entries are key-sorted, so scan for true sequence bounds.
			minSeq, maxSeq = sequenceBounds(entries)
		}
		if maxSeq > newManifest.DurableSeq {
			newManifest.DurableSeq = maxSeq
		}
		newManifest.SSTs = append(newManifest.SSTs, SSTMeta{
			Name:   baseName(j.sstPath),
			Level:  0,
			MinSeq: minSeq,
			MaxSeq: maxSeq,
		})
		if err := atomicWriteManifest(db.fs, db.dir, newManifest); err != nil {
			return fmt.Errorf("commit manifest for SST %s: %w", baseName(j.sstPath), err)
		}
	}

	tables := make([]*Table, 0, len(oldVersion.tables)+1)
	for _, t := range oldVersion.tables {
		if t.path != j.sstPath {
			tables = append(tables, t)
		}
	}
	table.level = 0
	tables = append(tables, table)
	newVersion := newVersion(tables)

	db.mu.Lock()
	db.manifest = newManifest
	db.version = newVersion
	db.mu.Unlock()

	// Drop the database owner reference to the previous version. Readers
	// that retained it keep the old files alive until they close.
	oldVersion.release()

	// Manifest and SST are durable before the WAL is removed. A failure here
	// leaves the WAL for replay; reopening skips sequences <= durableSeq.
	if err := db.fs.Remove(j.walPath); err != nil && !isNotExist(err) {
		return fmt.Errorf("remove flushed WAL %s: %w", j.walPath, err)
	}

	db.mu.Lock()
	db.removeJobLocked(j)
	db.mu.Unlock()
	j.committed = true
	return nil
}

func (db *DB) removeJobLocked(target *flushJob) {
	for i, j := range db.jobs {
		if j == target {
			db.jobs = append(db.jobs[:i], db.jobs[i+1:]...)
			return
		}
	}
}

func sequenceBounds(entries []MVCCEntry) (uint64, uint64) {
	var min, max uint64
	for i, e := range entries {
		if i == 0 || e.Seq < min {
			min = e.Seq
		}
		if e.Seq > max {
			max = e.Seq
		}
	}
	return min, max
}
