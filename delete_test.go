package lsmkv_test

import (
	"testing"

	"lsmkv"
)

func TestDeleteNeverWrittenKeyStillRecordsTombstone(t *testing.T) {
	mem := lsmkv.NewMemoryFS()
	db := openMemoryDB(t, mem, true)

	mustDelete(t, db, "absent")
	versions, err := db.DebugVersions([]byte("absent"))
	if err != nil {
		t.Fatal(err)
	}
	if len(versions) != 1 || versions[0].Seq != 1 || versions[0].Kind != lsmkv.KindDelete {
		t.Fatalf("absent key versions = %+v, want one seq-1 tombstone", versions)
	}
	assertMissing(t, db, "absent")

	// Flushing preserves the tombstone in an SST.
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	versions, err = db.DebugVersions([]byte("absent"))
	if err != nil {
		t.Fatal(err)
	}
	if len(versions) != 1 || versions[0].Kind != lsmkv.KindDelete || versions[0].Layer != "L0" {
		t.Fatalf("flushed tombstone = %+v", versions)
	}

	// A full compaction with no snapshots and a bottom-level tombstone with
	// no lower versions reclaims it.
	if err := db.Compact(); err != nil {
		t.Fatal(err)
	}
	versions, err = db.DebugVersions([]byte("absent"))
	if err != nil {
		t.Fatal(err)
	}
	if len(versions) != 0 {
		t.Fatalf("tombstone not reclaimed: %+v", versions)
	}
	closeDB(t, db)
}

func TestTombstoneMasksLowerLevelValueUntilCompaction(t *testing.T) {
	mem := lsmkv.NewMemoryFS()
	db := openMemoryDB(t, mem, true)
	mustPut(t, db, "legacy", "old-value") // seq 1
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}

	// The key exists in L0; deleting it writes a new WAL/memtable tombstone.
	mustDelete(t, db, "legacy") // seq 2
	assertMissing(t, db, "legacy")
	versions, err := db.DebugVersions([]byte("legacy"))
	if err != nil {
		t.Fatal(err)
	}
	if len(versions) != 2 {
		t.Fatalf("legacy versions before flush = %+v, want SST put + mem tombstone", versions)
	}

	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	assertMissing(t, db, "legacy")

	// Two L0 files now contain the old put and the tombstone. A full
	// compaction merges them and reclaims the bottom tombstone.
	if err := db.Compact(); err != nil {
		t.Fatal(err)
	}
	assertMissing(t, db, "legacy")
	versions, err = db.DebugVersions([]byte("legacy"))
	if err != nil {
		t.Fatal(err)
	}
	if len(versions) != 0 {
		t.Fatalf("legacy versions after compaction = %+v", versions)
	}
	closeDB(t, db)

	db2 := openMemoryDB(t, mem, true)
	defer closeDB(t, db2)
	assertMissing(t, db2, "legacy")
}
