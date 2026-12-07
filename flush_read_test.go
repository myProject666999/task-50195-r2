package lsmkv_test

import (
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"lsmkv"
)

type blockingFlushFS struct {
	lsmkv.FS
	start   chan struct{}
	release chan struct{}
	once    sync.Once
}

func (f *blockingFlushFS) OpenFile(name string, flag int, perm os.FileMode) (lsmkv.File, error) {
	h, err := f.FS.OpenFile(name, flag, perm)
	if err != nil {
		return nil, err
	}
	return &blockingFlushFile{File: h, fs: f, name: name}, nil
}

type blockingFlushFile struct {
	lsmkv.File
	fs   *blockingFlushFS
	name string
}

func (f *blockingFlushFile) Write(p []byte) (int, error) {
	if strings.Contains(f.name, "/SST/") {
		f.fs.once.Do(func() { close(f.fs.start) })
		<-f.fs.release
	}
	return f.File.Write(p)
}

func TestFrozenMemTableReadableWhileFlushBlocked(t *testing.T) {
	mem := lsmkv.NewMemoryFS()
	bf := &blockingFlushFS{
		FS:      mem,
		start:   make(chan struct{}),
		release: make(chan struct{}),
	}
	db, err := lsmkv.Open(lsmkv.Options{Dir: "/block-flush", FS: bf, SyncWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	mustPut(t, db, "frozen-key", "frozen-value")

	flushErr := make(chan error, 1)
	go func() { flushErr <- db.Flush() }()

	select {
	case <-bf.start:
	case <-time.After(5 * time.Second):
		t.Fatal("flush did not reach SST write")
	}

	// The frozen memtable is still part of the read view until the manifest
	// transaction and WAL cleanup complete.
	assertGet(t, db, "frozen-key", "frozen-value", true)
	snap, err := db.NewSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	assertSnapshotGet(t, snap, "frozen-key", "frozen-value")
	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}
	it, err := db.NewIterator()
	if err != nil {
		t.Fatal(err)
	}
	pairs := collectPairs(t, it)
	if pairs["frozen-key"] != "frozen-value" {
		t.Fatalf("iterator during blocked flush = %v", pairs)
	}

	close(bf.release)
	select {
	case err := <-flushErr:
		if err != nil {
			t.Fatalf("Flush after release: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Flush did not finish after release")
	}
	assertGet(t, db, "frozen-key", "frozen-value", true)
	closeDB(t, db)

	db2, err := lsmkv.Open(lsmkv.Options{Dir: "/block-flush", FS: mem, SyncWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	defer closeDB(t, db2)
	assertGet(t, db2, "frozen-key", "frozen-value", true)
}
