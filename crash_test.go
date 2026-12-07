package lsmkv_test

import (
	"fmt"
	"testing"

	"lsmkv"
)

func TestMemoryCrashWithSyncWritesRetainsEverySyncedWrite(t *testing.T) {
	mem := lsmkv.NewMemoryFS()
	db, err := lsmkv.Open(lsmkv.Options{Dir: "/crash-sync", FS: mem, SyncWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 6; i++ {
		mustPut(t, db, fmt.Sprintf("k%02d", i), fmt.Sprintf("v%02d", i))
	}

	// Simulate a crash without Close. All WAL records were synced.
	mem.CrashWithPrefix(0)
	_ = db.Close()

	db2, err := lsmkv.Open(lsmkv.Options{Dir: "/crash-sync", FS: mem, SyncWrites: true})
	if err != nil {
		t.Fatalf("reopen after crash: %v", err)
	}
	defer closeDB(t, db2)
	for i := 0; i < 6; i++ {
		assertGet(t, db2, fmt.Sprintf("k%02d", i), fmt.Sprintf("v%02d", i), true)
	}
}

func TestMemoryCrashWithUnsyncedPrefixRecoversWritePrefix(t *testing.T) {
	mem := lsmkv.NewMemoryFS()
	const dir = "/crash-async"
	db, err := lsmkv.Open(lsmkv.Options{Dir: dir, FS: mem, SyncWrites: false})
	if err != nil {
		t.Fatal(err)
	}
	firstRecord := lsmkv.EncodeWALRecord(1, []lsmkv.WalEntry{{
		Kind: lsmkv.KindPut, Key: []byte("p0"), Value: []byte("zero"),
	}})
	mustPut(t, db, "p0", "zero") // Encoding must equal firstRecord length/bytes.
	if got := lsmkv.EncodeWALRecord(1, []lsmkv.WalEntry{{
		Kind: lsmkv.KindPut, Key: []byte("p0"), Value: []byte("zero"),
	}}); string(got) != string(firstRecord) {
		t.Fatal("test record encoding unstable")
	}
	mustPut(t, db, "p1", "one")
	mustPut(t, db, "p2", "two")

	// Keep all of record 0 plus a 10-byte prefix of record 1. The partial
	// record must be treated as a torn tail and discarded.
	mem.CrashWithPrefix(len(firstRecord) + 10)
	_ = db.Close()

	db2, err := lsmkv.Open(lsmkv.Options{Dir: dir, FS: mem, SyncWrites: false})
	if err != nil {
		t.Fatalf("reopen after async crash: %v", err)
	}
	defer closeDB(t, db2)

	assertGet(t, db2, "p0", "zero", true)
	assertMissing(t, db2, "p1")
	assertMissing(t, db2, "p2")
	versions, err := db2.DebugVersions([]byte("p0"))
	if err != nil {
		t.Fatal(err)
	}
	if len(versions) != 1 || versions[0].Seq != 1 {
		t.Fatalf("p0 versions = %+v, want seq 1", versions)
	}
	mustPut(t, db2, "probe", "next")
	versions, err = db2.DebugVersions([]byte("probe"))
	if err != nil {
		t.Fatal(err)
	}
	if len(versions) != 1 || versions[0].Seq != 2 {
		t.Fatalf("sequence after prefix recovery = %+v, want next seq 2", versions)
	}
}

func TestMemoryFSDirectoryOperationsRollBackBeforeDirectorySync(t *testing.T) {
	mem := lsmkv.NewMemoryFS()
	if err := mem.MkdirAll("/d", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := mem.WriteFile("/d/old", []byte("old-data")); err != nil {
		t.Fatal(err)
	}
	if err := mem.SyncDir("/d"); err != nil {
		t.Fatal(err)
	}
	if err := mem.WriteFile("/d/new", []byte("new-data")); err != nil {
		t.Fatal(err)
	}
	if err := mem.Rename("/d/new", "/d/current"); err != nil {
		t.Fatal(err)
	}

	mem.CrashWithPrefix(0)
	names, err := mem.ReadDir("/d")
	if err != nil {
		t.Fatal(err)
	}
	if !equalStrings(names, []string{"old"}) {
		t.Fatalf("directory after crash = %v, want [old]", names)
	}
	data, err := mem.ReadFile("/d/old")
	if err != nil || string(data) != "old-data" {
		t.Fatalf("old file data = %q,%v", data, err)
	}
}
