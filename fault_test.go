package lsmkv_test

import (
	"errors"
	"os"
	"strings"
	"sync"
	"testing"

	"lsmkv"
)

type faultFS struct {
	lsmkv.FS
	mem *lsmkv.MemoryFS

	mu               sync.Mutex
	failSSTWrite     bool
	crashOnSSTSync   bool
	crashOnWALRemove bool
}

func (f *faultFS) setFailSSTWrite(v bool) {
	f.mu.Lock()
	f.failSSTWrite = v
	f.mu.Unlock()
}

func (f *faultFS) OpenFile(name string, flag int, perm os.FileMode) (lsmkv.File, error) {
	h, err := f.FS.OpenFile(name, flag, perm)
	if err != nil {
		return nil, err
	}
	return &faultFile{File: h, fs: f, name: name}, nil
}

func (f *faultFS) Remove(name string) error {
	f.mu.Lock()
	crashWAL := f.crashOnWALRemove && strings.Contains(name, "/WAL/")
	f.mu.Unlock()
	if crashWAL {
		f.mem.CrashWithPrefix(0)
		return errors.New("injected crash before WAL removal")
	}
	return f.FS.Remove(name)
}

type faultFile struct {
	lsmkv.File
	fs   *faultFS
	name string
}

func (f *faultFile) Write(p []byte) (int, error) {
	f.fs.mu.Lock()
	fail := f.fs.failSSTWrite && strings.Contains(f.name, "/SST/")
	f.fs.mu.Unlock()
	if fail {
		return 0, errors.New("injected SST write failure")
	}
	return f.File.Write(p)
}

func (f *faultFile) Sync() error {
	f.fs.mu.Lock()
	crashSST := f.fs.crashOnSSTSync && strings.Contains(f.name, "/SST/")
	f.fs.mu.Unlock()
	if err := f.File.Sync(); err != nil {
		return err
	}
	if crashSST {
		f.fs.mem.CrashWithPrefix(0)
		return errors.New("injected crash after SST sync")
	}
	return nil
}

func TestFlushWriteErrorKeepsFrozenMemtableAndRetrySucceeds(t *testing.T) {
	mem := lsmkv.NewMemoryFS()
	ff := &faultFS{FS: mem, mem: mem}
	db, err := lsmkv.Open(lsmkv.Options{Dir: "/fault-write", FS: ff, SyncWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	mustPut(t, db, "f1", "v1")
	mustPut(t, db, "f2", "v2")

	ff.setFailSSTWrite(true)
	err = db.Flush()
	if err == nil || !strings.Contains(err.Error(), "injected SST write failure") {
		t.Fatalf("Flush with injected write error err = %v", err)
	}

	versions, err := db.DebugVersions([]byte("f1"))
	if err != nil {
		t.Fatal(err)
	}
	if len(versions) != 1 || versions[0].Seq != 1 || !strings.Contains(versions[0].Location, "memtable") {
		t.Fatalf("f1 lost from frozen memtable: %+v", versions)
	}

	// Subsequent writes continue into the new active WAL/memtable.
	mustPut(t, db, "f3", "v3")
	ff.setFailSSTWrite(false)
	if err := db.Flush(); err != nil {
		t.Fatalf("retry Flush after fault cleared: %v", err)
	}
	assertGet(t, db, "f1", "v1", true)
	assertGet(t, db, "f2", "v2", true)
	assertGet(t, db, "f3", "v3", true)
	closeDB(t, db)

	db2, err := lsmkv.Open(lsmkv.Options{Dir: "/fault-write", FS: mem, SyncWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	defer closeDB(t, db2)
	assertGet(t, db2, "f1", "v1", true)
	assertGet(t, db2, "f2", "v2", true)
	assertGet(t, db2, "f3", "v3", true)
}

func TestCrashAfterSSTSyncBeforeManifestRecoversWAL(t *testing.T) {
	mem := lsmkv.NewMemoryFS()
	ff := &faultFS{FS: mem, mem: mem, crashOnSSTSync: true}
	db, err := lsmkv.Open(lsmkv.Options{Dir: "/crash-sst", FS: ff, SyncWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	mustPut(t, db, "c1", "one")
	mustPut(t, db, "c2", "two")

	err = db.Flush()
	if err == nil || !strings.Contains(err.Error(), "injected crash after SST sync") {
		t.Fatalf("expected injected crash error, got %v", err)
	}
	_ = db.Close()

	db2, err := lsmkv.Open(lsmkv.Options{Dir: "/crash-sst", FS: mem, SyncWrites: true})
	if err != nil {
		t.Fatalf("reopen after SST crash: %v", err)
	}
	defer closeDB(t, db2)
	assertGet(t, db2, "c1", "one", true)
	assertGet(t, db2, "c2", "two", true)
	if err := db2.Flush(); err != nil {
		t.Fatalf("recovery flush: %v", err)
	}
	assertGet(t, db2, "c1", "one", true)
	assertGet(t, db2, "c2", "two", true)
}

func TestCrashAfterManifestBeforeWALDeleteSkipsOldWALAndContinuesSequence(t *testing.T) {
	mem := lsmkv.NewMemoryFS()
	ff := &faultFS{FS: mem, mem: mem, crashOnWALRemove: true}
	db, err := lsmkv.Open(lsmkv.Options{Dir: "/crash-manifest", FS: ff, SyncWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	mustPut(t, db, "m1", "one") // seq 1
	mustPut(t, db, "m2", "two") // seq 2

	err = db.Flush()
	if err == nil || !strings.Contains(err.Error(), "injected crash before WAL removal") {
		t.Fatalf("expected injected WAL-removal crash, got %v", err)
	}
	_ = db.Close()

	db2, err := lsmkv.Open(lsmkv.Options{Dir: "/crash-manifest", FS: mem, SyncWrites: true})
	if err != nil {
		t.Fatalf("reopen after manifest crash: %v", err)
	}
	defer closeDB(t, db2)
	assertGet(t, db2, "m1", "one", true)
	assertGet(t, db2, "m2", "two", true)

	// The fully covered old WAL is cleaned during recovery.
	if _, err := mem.Stat("/crash-manifest/WAL/wal-000001.log"); err == nil {
		t.Fatal("stale flushed WAL was not removed after manifest recovery")
	}

	mustPut(t, db2, "m3", "three")
	versions, err := db2.DebugVersions([]byte("m3"))
	if err != nil {
		t.Fatal(err)
	}
	if len(versions) != 1 || versions[0].Seq != 3 {
		t.Fatalf("post-recovery sequence = %+v, want m3 at seq 3", versions)
	}
}
