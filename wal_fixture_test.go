package lsmkv_test

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"testing"

	"lsmkv"
)

const (
	fixedRecord1Hex = "1000000059a38ce801000000000000000101026b31027631"
	fixedRecord2Hex = "0d00000041bc1b8602000000000000000100026b31"
	fixedRecord3Hex = "130000000504817a03000000000000000201016101780101620179"
	fixedWALPath    = "/fixture/WAL/wal-000001.log"
)

func decodeHex(t *testing.T, s string) []byte {
	t.Helper()
	b := make([]byte, len(s)/2)
	for i := range b {
		var v byte
		_, err := fmt.Sscanf(s[i*2:i*2+2], "%02x", &v)
		if err != nil {
			t.Fatalf("bad hex %q: %v", s[i*2:i*2+2], err)
		}
		b[i] = v
	}
	return b
}

func TestFixedWALRecordsMatchSpecification(t *testing.T) {
	r1 := lsmkv.EncodeWALRecord(1, []lsmkv.WalEntry{{Kind: lsmkv.KindPut, Key: []byte("k1"), Value: []byte("v1")}})
	if got := fmt.Sprintf("%x", r1); got != fixedRecord1Hex {
		t.Fatalf("record 1 mismatch:\n got %s\nwant %s", got, fixedRecord1Hex)
	}
	if len(r1) != 24 {
		t.Fatalf("record 1 length = %d, want 24", len(r1))
	}

	r2 := lsmkv.EncodeWALRecord(2, []lsmkv.WalEntry{{Kind: lsmkv.KindDelete, Key: []byte("k1")}})
	if got := fmt.Sprintf("%x", r2); got != fixedRecord2Hex {
		t.Fatalf("record 2 mismatch:\n got %s\nwant %s", got, fixedRecord2Hex)
	}
	if len(r2) != 21 {
		t.Fatalf("record 2 length = %d, want 21", len(r2))
	}

	r3 := lsmkv.EncodeWALRecord(3, []lsmkv.WalEntry{
		{Kind: lsmkv.KindPut, Key: []byte("a"), Value: []byte("x")},
		{Kind: lsmkv.KindPut, Key: []byte("b"), Value: []byte("y")},
	})
	if got := fmt.Sprintf("%x", r3); got != fixedRecord3Hex {
		t.Fatalf("record 3 mismatch:\n got %s\nwant %s", got, fixedRecord3Hex)
	}
	if len(r3) != 27 {
		t.Fatalf("record 3 length = %d, want 27", len(r3))
	}

	all := append(append(append([]byte{}, r1...), r2...), r3...)
	if len(all) != 72 {
		t.Fatalf("concatenated length = %d, want 72", len(all))
	}
}

func newFixtureDB(t *testing.T, mem *lsmkv.MemoryFS, sync bool) *lsmkv.DB {
	t.Helper()
	db, err := lsmkv.Open(lsmkv.Options{
		Dir:        "/fixture",
		FS:         mem,
		SyncWrites: sync,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestFixedConcatenatedSampleRecoversMaxSequenceFour(t *testing.T) {
	mem := lsmkv.NewMemoryFS()
	raw := bytes.Join([][]byte{
		decodeHex(t, fixedRecord1Hex),
		decodeHex(t, fixedRecord2Hex),
		decodeHex(t, fixedRecord3Hex),
	}, nil)
	if err := mem.WriteFile(fixedWALPath, raw); err != nil {
		t.Fatal(err)
	}

	db := newFixtureDB(t, mem, true)
	assertMissing(t, db, "k1") // Sequence 2 deletes k1.
	assertGet(t, db, "a", "x", true)
	assertGet(t, db, "b", "y", true)

	k1Versions, err := db.DebugVersions([]byte("k1"))
	if err != nil {
		t.Fatal(err)
	}
	if len(k1Versions) != 2 || k1Versions[0].Seq != 1 || k1Versions[0].Kind != lsmkv.KindPut ||
		k1Versions[1].Seq != 2 || k1Versions[1].Kind != lsmkv.KindDelete {
		t.Fatalf("unexpected k1 versions: %+v", k1Versions)
	}

	info, err := mem.Stat(fixedWALPath)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != 72 {
		t.Fatalf("complete WAL size = %d, want 72", info.Size())
	}
}

func TestTruncated67BytesRecoversFirstTwoAndTruncatesTo45(t *testing.T) {
	mem := lsmkv.NewMemoryFS()
	raw := bytes.Join([][]byte{
		decodeHex(t, fixedRecord1Hex),
		decodeHex(t, fixedRecord2Hex),
		decodeHex(t, fixedRecord3Hex),
	}, nil)
	truncated := raw[:67]
	if err := mem.WriteFile(fixedWALPath, truncated); err != nil {
		t.Fatal(err)
	}

	db := newFixtureDB(t, mem, true)
	assertMissing(t, db, "k1") // Record 2 (seq 2) is the k1 deletion.
	assertMissing(t, db, "a")
	assertMissing(t, db, "b")

	k1Versions, err := db.DebugVersions([]byte("k1"))
	if err != nil {
		t.Fatal(err)
	}
	if len(k1Versions) != 2 || k1Versions[0].Seq != 1 || k1Versions[1].Seq != 2 {
		t.Fatalf("truncated recovery k1 versions = %+v, want seq 1 put and seq 2 delete", k1Versions)
	}

	info, err := mem.Stat(fixedWALPath)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != 45 {
		t.Fatalf("WAL size after recovery = %d, want 45", info.Size())
	}
	got, err := mem.ReadFile(fixedWALPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, raw[:45]) {
		t.Fatal("truncated WAL does not equal first two complete records")
	}

	// The next write must allocate sequence 3.
	if err := db.Put([]byte("seqprobe"), []byte("ok")); err != nil {
		t.Fatal(err)
	}
	versions, err := db.DebugVersions([]byte("seqprobe"))
	if err != nil {
		t.Fatal(err)
	}
	if len(versions) != 1 || versions[0].Seq != 3 {
		t.Fatalf("next sequence = %+v, want seq 3", versions)
	}
}

func TestCorruptSecondRecordWithLaterBytesReturnsErrCorruptAndKeepsFile(t *testing.T) {
	mem := lsmkv.NewMemoryFS()
	raw := bytes.Join([][]byte{
		decodeHex(t, fixedRecord1Hex),
		decodeHex(t, fixedRecord2Hex),
		decodeHex(t, fixedRecord3Hex),
	}, nil)
	bad := append([]byte(nil), raw...)
	bad[36] ^= 0xff // inside record 2 body; record 3 follows.
	if err := mem.WriteFile(fixedWALPath, bad); err != nil {
		t.Fatal(err)
	}

	db, err := lsmkv.Open(lsmkv.Options{Dir: "/fixture", FS: mem, SyncWrites: true})
	if err == nil {
		_ = db.Close()
		t.Fatal("Open with corrupt second WAL record succeeded")
	}
	if !errors.Is(err, lsmkv.ErrCorrupt) {
		t.Fatalf("error %v does not wrap ErrCorrupt", err)
	}
	var ce *lsmkv.CorruptError
	if !errors.As(err, &ce) {
		t.Fatalf("error %T is not *CorruptError", err)
	}
	if !strings.Contains(ce.File, "wal-000001.log") || ce.Offset != 24 {
		t.Fatalf("CorruptError = %+v, want file and offset 24", ce)
	}
	for _, secret := range []string{"k1", "v1", "k2", "6b31", "7631", "01026b31"} {
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("corruption error contains user data %q: %v", secret, err)
		}
	}
	after, readErr := mem.ReadFile(fixedWALPath)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if !bytes.Equal(after, bad) {
		t.Fatal("failed Open modified the WAL")
	}
	if _, err := mem.Stat("/fixture/MANIFEST"); err == nil {
		t.Fatal("failed validation created a manifest")
	}
}

func TestCorruptThirdTailRecordIsTornRecovery(t *testing.T) {
	mem := lsmkv.NewMemoryFS()
	raw := bytes.Join([][]byte{
		decodeHex(t, fixedRecord1Hex),
		decodeHex(t, fixedRecord2Hex),
		decodeHex(t, fixedRecord3Hex),
	}, nil)
	bad := append([]byte(nil), raw...)
	bad[60] ^= 0xff // inside final record body; no bytes follow its claimed end.
	if err := mem.WriteFile(fixedWALPath, bad); err != nil {
		t.Fatal(err)
	}

	db := newFixtureDB(t, mem, true)
	assertMissing(t, db, "k1")
	assertMissing(t, db, "a")
	assertMissing(t, db, "b")
	k1Versions, err := db.DebugVersions([]byte("k1"))
	if err != nil {
		t.Fatal(err)
	}
	if len(k1Versions) != 2 || k1Versions[0].Seq != 1 || k1Versions[1].Seq != 2 {
		t.Fatalf("tail-corrupt recovery k1 versions = %+v", k1Versions)
	}
	info, err := mem.Stat(fixedWALPath)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != 45 {
		t.Fatalf("corrupt tail truncation size = %d, want 45", info.Size())
	}
}

func assertGet(t *testing.T, db *lsmkv.DB, key, wantValue string, wantOK bool) {
	t.Helper()
	got, ok, err := db.Get([]byte(key))
	if err != nil {
		t.Fatalf("Get(%q): %v", key, err)
	}
	if ok != wantOK {
		t.Fatalf("Get(%q) ok=%v, want %v (value=%q)", key, ok, wantOK, got)
	}
	if wantOK && string(got) != wantValue {
		t.Fatalf("Get(%q)=%q, want %q", key, got, wantValue)
	}
}

func assertMissing(t *testing.T, db *lsmkv.DB, key string) {
	t.Helper()
	got, ok, err := db.Get([]byte(key))
	if err != nil {
		t.Fatalf("Get(%q): %v", key, err)
	}
	if ok {
		t.Fatalf("Get(%q)=%q, want missing", key, got)
	}
}
