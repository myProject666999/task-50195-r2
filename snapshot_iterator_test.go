package lsmkv_test

import (
	"strings"
	"testing"

	"lsmkv"
)

func TestSnapshotIteratorsHaveIndependentReferences(t *testing.T) {
	mem := lsmkv.NewMemoryFS()
	const dir = "/snapshot-iterator-refs"
	db, err := lsmkv.Open(lsmkv.Options{Dir: dir, FS: mem, SyncWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	mustPut(t, db, "hot", "v1")
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	inputPath := dir + "/SST/sst-000001.sst"

	snap, err := db.NewSnapshot()
	if err != nil {
		t.Fatal(err)
	}

	// Closing an iterator created from the snapshot must not release the
	// snapshot's own read-version reference.
	it1, err := snap.NewIterator()
	if err != nil {
		t.Fatal(err)
	}
	if pairs := collectPairs(t, it1); pairs["hot"] != "v1" {
		t.Fatalf("first snapshot iterator pairs = %v", pairs)
	}
	assertSnapshotGet(t, snap, "hot", "v1")

	it2, err := snap.NewIterator()
	if err != nil {
		t.Fatal(err)
	}
	if pairs := collectPairs(t, it2); pairs["hot"] != "v1" {
		t.Fatalf("second snapshot iterator pairs = %v", pairs)
	}
	assertSnapshotGet(t, snap, "hot", "v1")

	mem.ResetRemovals()
	if err := db.Compact(); err != nil {
		t.Fatal(err)
	}
	if _, err := mem.Stat(inputPath); err != nil {
		t.Fatalf("snapshot should pin compaction input: %v", err)
	}
	for _, p := range mem.RemovedPaths() {
		if strings.Contains(p, "sst-000001.sst") {
			t.Fatalf("compaction input removed while snapshot alive: %v", mem.RemovedPaths())
		}
	}
	assertSnapshotGet(t, snap, "hot", "v1")

	// A new iterator from the same snapshot still uses the pinned old view.
	it3, err := snap.NewIterator()
	if err != nil {
		t.Fatal(err)
	}
	if pairs := collectPairs(t, it3); pairs["hot"] != "v1" {
		t.Fatalf("post-compaction snapshot iterator pairs = %v", pairs)
	}

	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}
	foundRemoval := false
	for _, p := range mem.RemovedPaths() {
		if p == inputPath {
			foundRemoval = true
		}
	}
	if !foundRemoval {
		t.Fatalf("input not removed after snapshot close: %v", mem.RemovedPaths())
	}
	if _, err := mem.Stat(inputPath); err == nil {
		t.Fatal("pinned input still exists after snapshot close")
	}
	assertGet(t, db, "hot", "v1", true)
	closeDB(t, db)
}
