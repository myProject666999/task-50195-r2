package lsmkv_test

import (
	"strings"
	"testing"

	"lsmkv"
)

func TestCompactionSnapshotRetentionScenario(t *testing.T) {
	mem := lsmkv.NewMemoryFS()
	db := openMemoryDB(t, mem, true)

	// Exact sequence from the specification.
	mustPut(t, db, "a", "1") // seq 1
	mustPut(t, db, "a", "2") // seq 2
	snap, err := db.NewSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snap.Seq() != 2 {
		t.Fatalf("snapshot seq = %d, want 2", snap.Seq())
	}
	mustDelete(t, db, "a")   // seq 3
	mustPut(t, db, "b", "4") // seq 4

	if err := db.Compact(); err != nil {
		t.Fatalf("first Compact: %v", err)
	}

	// The snapshot at seq 2 reads the seq-2 value.
	assertSnapshotGet(t, snap, "a", "2")
	// The latest view sees the seq-3 tombstone.
	assertMissing(t, db, "a")
	assertGet(t, db, "b", "4", true)

	versions, err := db.DebugVersions([]byte("a"))
	if err != nil {
		t.Fatal(err)
	}
	if len(versions) != 2 {
		t.Fatalf("after snapshot compaction a versions = %+v, want seq2 put and seq3 delete", versions)
	}
	if versions[0].Seq != 2 || versions[0].Kind != lsmkv.KindPut ||
		versions[1].Seq != 3 || versions[1].Kind != lsmkv.KindDelete {
		t.Fatalf("unexpected retained a versions: %+v", versions)
	}
	for _, v := range versions {
		if !strings.HasPrefix(v.Location, "sst-") {
			t.Fatalf("a version not in SST: %+v", v)
		}
	}
	bVersions, err := db.DebugVersions([]byte("b"))
	if err != nil {
		t.Fatal(err)
	}
	if len(bVersions) != 1 || bVersions[0].Seq != 4 || bVersions[0].Kind != lsmkv.KindPut {
		t.Fatalf("b versions = %+v", bVersions)
	}

	// Releasing the snapshot removes the last snapshot barrier. The next full
	// compaction can discard the bottom-level tombstone and all a versions.
	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Compact(); err != nil {
		t.Fatalf("second Compact: %v", err)
	}

	versions, err = db.DebugVersions([]byte("a"))
	if err != nil {
		t.Fatal(err)
	}
	if len(versions) != 0 {
		t.Fatalf("a versions after final compaction = %+v, want none", versions)
	}
	assertMissing(t, db, "a")
	assertGet(t, db, "b", "4", true)
	versions, err = db.DebugVersions([]byte("b"))
	if err != nil {
		t.Fatal(err)
	}
	if len(versions) != 1 || versions[0].Seq != 4 {
		t.Fatalf("b versions after final compaction = %+v", versions)
	}

	closeDB(t, db)

	// Reopen confirms the compacted manifest/SST state is durable.
	db2 := openMemoryDB(t, mem, true)
	defer closeDB(t, db2)
	assertMissing(t, db2, "a")
	assertGet(t, db2, "b", "4", true)
}

func TestCompactionDefersInputFileDeletionUntilIteratorClosed(t *testing.T) {
	mem := lsmkv.NewMemoryFS()
	const dir = "/pin"
	db, err := lsmkv.Open(lsmkv.Options{Dir: dir, FS: mem, SyncWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		mustPut(t, db, "hot", "v"+string(rune('0'+i/10))+string(rune('0'+i%10)))
	}
	mustPut(t, db, "other", "value")
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}

	inputPath := dir + "/SST/sst-000001.sst"
	if _, err := mem.Stat(inputPath); err != nil {
		t.Fatalf("flush did not create %s: %v", inputPath, err)
	}

	// The iterator creates and pins the current SST Version.
	it, err := db.NewIterator(lsmkv.WithRange([]byte("hot"), []byte("hot\x00")))
	if err != nil {
		t.Fatal(err)
	}
	if !it.Valid() {
		t.Fatal("range iterator over hot is not valid")
	}
	if string(it.Key()) != "hot" || string(it.Value()) != "v19" {
		t.Fatalf("pinned initial entry = %q,%q", it.Key(), it.Value())
	}

	mem.ResetRemovals()
	if err := db.Compact(); err != nil {
		t.Fatalf("Compact with open iterator: %v", err)
	}

	for _, p := range mem.RemovedPaths() {
		if strings.Contains(p, "sst-000001.sst") {
			t.Fatalf("compaction input removed while iterator open: %v", mem.RemovedPaths())
		}
	}
	if _, err := mem.Stat(inputPath); err != nil {
		t.Fatalf("input SST should still exist while iterator open: %v", err)
	}
	// The pinned iterator remains readable after the manifest switch.
	if string(it.Key()) != "hot" || string(it.Value()) != "v19" {
		t.Fatalf("pinned iterator changed: %q,%q", it.Key(), it.Value())
	}
	it.Next()
	if it.Valid() {
		t.Fatal("single hot key should be exhausted after Next")
	}
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}

	foundInputRemoval := false
	for _, p := range mem.RemovedPaths() {
		if strings.Contains(p, "sst-000001.sst") {
			foundInputRemoval = true
		}
	}
	if !foundInputRemoval {
		t.Fatalf("input SST not removed after iterator close; removals=%v", mem.RemovedPaths())
	}
	if _, err := mem.Stat(inputPath); err == nil {
		t.Fatal("input SST still exists after iterator close")
	}

	assertGet(t, db, "hot", "v19", true)
	assertGet(t, db, "other", "value", true)
	closeDB(t, db)
}
