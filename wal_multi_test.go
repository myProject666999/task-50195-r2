package lsmkv_test

import (
	"bytes"
	"errors"
	"testing"

	"lsmkv"
)

func TestMultipleWALsOnlyNewestMayHaveTornTail(t *testing.T) {
	mem := lsmkv.NewMemoryFS()
	raw := bytes.Join([][]byte{
		decodeHex(t, fixedRecord1Hex),
		decodeHex(t, fixedRecord2Hex),
		decodeHex(t, fixedRecord3Hex),
	}, nil)
	const dir = "/multi-wal"
	oldPath := dir + "/WAL/wal-000001.log"
	newPath := dir + "/WAL/wal-000002.log"

	// Old segment contains the first two complete records plus a truncated
	// copy of record 3. The newest segment also has a short torn prefix.
	if err := mem.WriteFile(oldPath, raw[:67]); err != nil {
		t.Fatal(err)
	}
	if err := mem.WriteFile(newPath, raw[45:67]); err != nil {
		t.Fatal(err)
	}

	_, err := lsmkv.Open(lsmkv.Options{Dir: dir, FS: mem, SyncWrites: true})
	if !errors.Is(err, lsmkv.ErrCorrupt) {
		t.Fatalf("Open with torn non-latest WAL err = %v, want ErrCorrupt", err)
	}
	var ce *lsmkv.CorruptError
	if !errors.As(err, &ce) || ce.File != oldPath || ce.Offset != 45 {
		t.Fatalf("corrupt error = %#v, want old WAL offset 45", err)
	}
	got, err := mem.ReadFile(oldPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, raw[:67]) {
		t.Fatal("failed Open modified the non-latest WAL")
	}
}

func TestNewestOfMultipleWALsTornRecoversCompleteOlderSegment(t *testing.T) {
	mem := lsmkv.NewMemoryFS()
	raw := bytes.Join([][]byte{
		decodeHex(t, fixedRecord1Hex),
		decodeHex(t, fixedRecord2Hex),
		decodeHex(t, fixedRecord3Hex),
	}, nil)
	const dir = "/multi-newest"
	oldPath := dir + "/WAL/wal-000001.log"
	newPath := dir + "/WAL/wal-000002.log"

	// Segment 1 is exactly records 1 and 2 (45 bytes). Segment 2 is the
	// truncated beginning of record 3.
	if err := mem.WriteFile(oldPath, raw[:45]); err != nil {
		t.Fatal(err)
	}
	if err := mem.WriteFile(newPath, raw[45:67]); err != nil {
		t.Fatal(err)
	}

	db, err := lsmkv.Open(lsmkv.Options{Dir: dir, FS: mem, SyncWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	defer closeDB(t, db)

	assertMissing(t, db, "k1") // seq 2 delete
	k1Versions, err := db.DebugVersions([]byte("k1"))
	if err != nil {
		t.Fatal(err)
	}
	if len(k1Versions) != 2 || k1Versions[0].Seq != 1 || k1Versions[1].Seq != 2 {
		t.Fatalf("multi-WAL recovery k1 versions = %+v", k1Versions)
	}
	if info, err := mem.Stat(newPath); err != nil || info.Size() != 0 {
		t.Fatalf("newest torn WAL size = %v err=%v, want 0", info.Size(), err)
	}

	mustPut(t, db, "next", "ok")
	versions, err := db.DebugVersions([]byte("next"))
	if err != nil {
		t.Fatal(err)
	}
	if len(versions) != 1 || versions[0].Seq != 3 {
		t.Fatalf("sequence after multi-WAL recovery = %+v, want 3", versions)
	}
}
