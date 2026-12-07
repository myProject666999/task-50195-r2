package lsmkv

import (
	"fmt"
	"path"
	"sync"
)

// Options configures a DB opened with Open.
type Options struct {
	// Dir is the data directory. It is created if missing.
	Dir string

	// FS is the injectable file system. nil uses OSFS.
	FS FS

	// SyncWrites makes every WAL append return only after the record has
	// been synced. When false, recent writes may be lost in a crash, but
	// recovery always observes a prefix of committed batches.
	SyncWrites bool

	// MaxMemTableBytes triggers an automatic memtable rotation/flush attempt
	// after a write when the approximate memtable size reaches it. Zero
	// disables automatic rotation; Flush remains available explicitly.
	MaxMemTableBytes int64
}

// WriteOp is one entry in an atomic batch. Kind must be KindPut or KindDelete.
type WriteOp struct {
	Kind  byte
	Key   []byte
	Value []byte
}

// PutOp builds a write operation.
func PutOp(key, value []byte) WriteOp {
	return WriteOp{Kind: KindPut, Key: key, Value: value}
}

// DeleteOp builds a delete operation (tombstone).
func DeleteOp(key []byte) WriteOp {
	return WriteOp{Kind: KindDelete, Key: key}
}

type flushJob struct {
	mt      *memTable
	walPath string

	sstPath string
	sstID   uint64

	execMu    sync.Mutex
	committed bool
}

// DB is a MVCC LSM key-value engine.
type DB struct {
	opts Options
	fs   FS
	dir  string

	mu         sync.RWMutex
	closed     bool
	nextSeq    uint64
	visibleSeq uint64
	walID      uint64
	wal        *walWriter
	active     *memTable
	jobs       []*flushJob
	version    *Version
	manifest   *ManifestData
	nextSSTID  uint64

	snapshots *snapshotRegistry

	// commitMu serializes sequence allocation and WAL appends.
	commitMu sync.Mutex
	// fileMu serializes manifest/file-set transitions.
	fileMu sync.Mutex
	// compactionMu serializes explicit compactions.
	compactionMu sync.Mutex
	// flushWg tracks asynchronous auto-flush goroutines.
	flushWg sync.WaitGroup

	closeOnce sync.Once
}

// Open opens or creates a database. All persistent access uses opts.FS.
func Open(opts Options) (*DB, error) {
	if opts.Dir == "" {
		return nil, fmt.Errorf("%w: Dir is required", ErrInvalidArgument)
	}
	fsys := opts.FS
	if fsys == nil {
		fsys = OSFS{}
	}
	dir := path.Clean(opts.Dir)
	if err := fsys.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	if err := fsys.MkdirAll(joinPath(dir, walDirName), 0o755); err != nil {
		return nil, err
	}
	if err := fsys.MkdirAll(joinPath(dir, sstDirName), 0o755); err != nil {
		return nil, err
	}

	// 1. Load and validate the manifest and every referenced SST before any
	// recovery mutation. A version/corruption error must leave files intact.
	manifest, manifestExists, err := loadManifest(fsys, dir)
	if err != nil {
		return nil, err
	}
	tables := make([]*Table, 0, len(manifest.SSTs))
	referencedSST := make(map[string]bool, len(manifest.SSTs))
	maxSSTID := uint64(0)
	for _, meta := range manifest.SSTs {
		table, err := openSST(fsys, joinPath(dir, sstDirName, meta.Name))
		if err != nil {
			return nil, err
		}
		table.level = meta.Level
		tables = append(tables, table)
		referencedSST[meta.Name] = true
		if id, ok := parseSSTID(meta.Name); ok && id > maxSSTID {
			maxSSTID = id
		}
	}

	// 2. Scan all WALs without modifying anything. The newest WAL alone may
	// have a torn tail.
	walPaths, err := listWALFiles(fsys, dir)
	if err != nil {
		return nil, err
	}
	type walLoad struct {
		path string
		id   uint64
		scan *walScan
	}
	walLoads := make([]walLoad, 0, len(walPaths))
	for i, wp := range walPaths {
		data, err := readWholeFile(fsys, wp)
		if err != nil {
			return nil, err
		}
		allowTorn := i == len(walPaths)-1
		scan, err := scanWAL(data, wp, allowTorn)
		if err != nil {
			return nil, err
		}
		id, _ := parseWALID(baseName(wp))
		walLoads = append(walLoads, walLoad{path: wp, id: id, scan: scan})
	}

	// 3. Validation succeeded. Perform allowed recovery cleanup/truncation.
	sstFiles, err := listSSTFiles(fsys, dir)
	if err != nil {
		return nil, err
	}
	for _, sp := range sstFiles {
		name := baseName(sp)
		if id, ok := parseSSTID(name); ok && id > maxSSTID {
			maxSSTID = id
		}
		if !referencedSST[name] {
			if err := fsys.Remove(sp); err != nil && !isNotExist(err) {
				return nil, err
			}
		}
	}
	if err := fsys.Remove(manifestTempPath(dir)); err != nil && !isNotExist(err) {
		return nil, err
	}

	nextSeq := manifest.DurableSeq + 1
	visibleSeq := manifest.DurableSeq
	var activeMT *memTable
	var recoveryJobs []*flushJob
	var newestWALPath string
	newestWALID := uint64(0)

	for i, wl := range walLoads {
		if wl.scan.Torn {
			if err := truncateWALFile(fsys, wl.path, wl.scan.CompleteEnd); err != nil {
				return nil, err
			}
		}
		mt := newMemTable(wl.id)
		maxRecordSeq := uint64(0)
		for _, rec := range wl.scan.Records {
			lastSeq := rec.StartSeq + uint64(len(rec.Entries)) - 1
			if len(rec.Entries) == 0 {
				lastSeq = rec.StartSeq
			}
			if lastSeq > maxRecordSeq {
				maxRecordSeq = lastSeq
			}
			for idx, we := range rec.Entries {
				seq := rec.StartSeq + uint64(idx)
				if seq <= manifest.DurableSeq {
					continue
				}
				mt.add(MVCCEntry{Kind: we.Kind, Key: we.Key, Seq: seq, Value: we.Value})
			}
		}
		if maxRecordSeq > visibleSeq {
			visibleSeq = maxRecordSeq
		}
		if maxRecordSeq+1 > nextSeq {
			nextSeq = maxRecordSeq + 1
		}
		isNewest := i == len(walLoads)-1
		if isNewest {
			activeMT = mt
			newestWALPath = wl.path
			newestWALID = wl.id
		} else if len(mt.all) > 0 {
			// Older segments containing sequences not covered by the manifest
			// are replayed as pending flush memtables.
			recoveryJobs = append(recoveryJobs, &flushJob{mt: mt, walPath: wl.path})
		} else {
			// Every entry in this older segment is already at or below the
			// manifest durable sequence. This can be the WAL left behind by a
			// crash between manifest commit and WAL deletion; complete that
			// cleanup on reopen. The newest segment is always reused as active.
			if err := fsys.Remove(wl.path); err != nil && !isNotExist(err) {
				return nil, err
			}
		}
	}
	if activeMT == nil {
		activeMT = newMemTable(1)
	}

	// 4. Open the newest WAL for append, or create segment 1.
	var wal *walWriter
	if newestWALPath == "" {
		wal, err = createWALWriter(fsys, dir, 1, opts.SyncWrites)
		if err != nil {
			return nil, err
		}
		newestWALID = 1
	} else {
		wal, err = createWALWriter(fsys, dir, newestWALID, opts.SyncWrites)
		if err != nil {
			return nil, err
		}
	}

	// 5. A brand-new database gets an empty version-2 manifest atomically.
	if !manifestExists {
		empty := &ManifestData{Version: ManifestFormatVersion}
		if err := atomicWriteManifest(fsys, dir, empty); err != nil {
			_ = wal.close()
			return nil, err
		}
		manifest = empty
	}

	db := &DB{
		opts:       opts,
		fs:         fsys,
		dir:        dir,
		nextSeq:    nextSeq,
		visibleSeq: visibleSeq,
		walID:      newestWALID,
		wal:        wal,
		active:     activeMT,
		jobs:       recoveryJobs,
		version:    newVersion(tables),
		manifest:   manifest,
		nextSSTID:  maxSSTID,
		snapshots:  newSnapshotRegistry(),
	}
	return db, nil
}

// Dir returns the data directory.
func (db *DB) Dir() string { return db.dir }

func (db *DB) checkOpen() error {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return ErrClosed
	}
	return nil
}

// Put writes one key/value as a one-entry atomic batch.
func (db *DB) Put(key, value []byte) error {
	return db.Apply([]WriteOp{PutOp(key, value)})
}

// Delete writes a deletion tombstone as a one-entry atomic batch. Deleting a
// never-written key still writes the WAL and tombstone because lower levels
// may contain the key.
func (db *DB) Delete(key []byte) error {
	return db.Apply([]WriteOp{DeleteOp(key)})
}

// Apply commits one atomic batch. Every entry receives a consecutive sequence
// number starting at the next sequence. The whole batch becomes visible to
// new snapshots only after all entries have been inserted into the memtable.
func (db *DB) Apply(ops []WriteOp) error {
	if len(ops) == 0 {
		return fmt.Errorf("%w: empty batch", ErrInvalidArgument)
	}
	for i, op := range ops {
		if op.Kind != KindPut && op.Kind != KindDelete {
			return fmt.Errorf("%w: op %d has unknown kind %d", ErrInvalidArgument, i, op.Kind)
		}
		if op.Kind == KindPut && op.Value == nil {
			// nil and empty values are both valid; nothing to do.
		}
	}
	if err := db.checkOpen(); err != nil {
		return err
	}

	db.commitMu.Lock()
	defer db.commitMu.Unlock()

	db.mu.RLock()
	if db.closed {
		db.mu.RUnlock()
		return ErrClosed
	}
	wal := db.wal
	startSeq := db.nextSeq
	db.mu.RUnlock()

	walEntries := make([]WalEntry, len(ops))
	mvccEntries := make([]MVCCEntry, len(ops))
	for i, op := range ops {
		seq := startSeq + uint64(i)
		key := cloneBytes(op.Key)
		var value []byte
		if op.Kind == KindPut {
			value = cloneBytes(op.Value)
		}
		walEntries[i] = WalEntry{Kind: op.Kind, Key: key, Value: value}
		mvccEntries[i] = MVCCEntry{Key: key, Seq: seq, Kind: op.Kind, Value: value}
	}

	// WAL is written and (depending on SyncWrites) synced before memtable
	// insertion. Sequence allocation is reserved under commitMu.
	if err := wal.append(startSeq, walEntries); err != nil {
		return fmt.Errorf("append WAL record: %w", err)
	}

	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		return ErrClosed
	}
	mt := db.active
	for _, e := range mvccEntries {
		mt.add(e)
	}
	db.nextSeq = startSeq + uint64(len(ops))
	db.visibleSeq = startSeq + uint64(len(ops)) - 1
	needRotate := db.opts.MaxMemTableBytes > 0 && mt.byteSize() >= db.opts.MaxMemTableBytes
	var autoJob *flushJob
	var rotateErr error
	if needRotate {
		autoJob, rotateErr = db.rotateLocked()
	}
	db.mu.Unlock()

	if rotateErr != nil {
		return fmt.Errorf("rotate memtable after commit: %w", rotateErr)
	}
	if autoJob != nil {
		db.flushWg.Add(1)
		go db.runJob(autoJob)
	}
	return nil
}

func (db *DB) runJob(j *flushJob) {
	defer db.flushWg.Done()
	_ = j.flush(db)
}

// Get returns the latest committed value for key. A missing key or a deletion
// returns false.
func (db *DB) Get(key []byte) ([]byte, bool, error) {
	if err := db.checkOpen(); err != nil {
		return nil, false, err
	}
	seq := db.currentVisibleSeq()
	view := db.currentView(seq)
	defer view.release()
	e, ok := view.get(key)
	if !ok || e.Kind == KindDelete {
		return nil, false, nil
	}
	return cloneBytes(e.Value), true, nil
}

func (db *DB) currentVisibleSeq() uint64 {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.visibleSeq
}

func (db *DB) currentView(seq uint64) *ReadView {
	db.mu.RLock()
	v := db.version
	v.retain()
	mems := make([]*memTable, 0, 1+len(db.jobs))
	if db.active != nil {
		mems = append(mems, db.active)
	}
	for _, j := range db.jobs {
		mems = append(mems, j.mt)
	}
	db.mu.RUnlock()
	return &ReadView{seq: seq, mems: mems, version: v}
}

// NewSnapshot creates a read-only snapshot at the last fully committed batch
// sequence.
func (db *DB) NewSnapshot() (*Snapshot, error) {
	if err := db.checkOpen(); err != nil {
		return nil, err
	}
	db.mu.RLock()
	seq := db.visibleSeq
	v := db.version
	v.retain()
	mems := make([]*memTable, 0, 1+len(db.jobs))
	if db.active != nil {
		mems = append(mems, db.active)
	}
	for _, j := range db.jobs {
		mems = append(mems, j.mt)
	}
	db.mu.RUnlock()
	view := &ReadView{seq: seq, mems: mems, version: v}
	db.snapshots.add(seq)
	return &Snapshot{db: db, seq: seq, view: view}, nil
}

func (db *DB) unregisterSnapshot(seq uint64) {
	db.snapshots.remove(seq)
}

// NewIterator creates an iterator over the latest committed read view.
func (db *DB) NewIterator(opts ...IteratorOption) (*Iterator, error) {
	if err := db.checkOpen(); err != nil {
		return nil, err
	}
	view := db.currentView(db.currentVisibleSeq())
	return newIterator(view, opts)
}

// Close closes the database. WAL data remains the recovery source.
func (db *DB) Close() error {
	var closeErr error
	db.closeOnce.Do(func() {
		db.commitMu.Lock()
		db.mu.Lock()
		db.closed = true
		wal := db.wal
		version := db.version
		db.mu.Unlock()
		db.commitMu.Unlock()

		db.flushWg.Wait()
		if wal != nil {
			closeErr = wal.close()
		}
		if version != nil {
			version.release()
		}
	})
	return closeErr
}

func parseSSTID(name string) (uint64, bool) {
	if !startsWith(name, sstNamePrefix) || !endsWith(name, sstNameSuffix) {
		return 0, false
	}
	mid := name[len(sstNamePrefix) : len(name)-len(sstNameSuffix)]
	var id uint64
	for _, c := range mid {
		if c < '0' || c > '9' {
			return 0, false
		}
		id = id*10 + uint64(c-'0')
	}
	return id, true
}
