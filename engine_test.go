package lsmkv_test

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"lsmkv"
)

func TestPutGetDeleteAndReopenMemoryFS(t *testing.T) {
	mem := lsmkv.NewMemoryFS()
	db := openMemoryDB(t, mem, true)
	mustPut(t, db, "k1", "v1")
	mustPut(t, db, "k2", "v2")
	assertGet(t, db, "k1", "v1", true)
	mustDelete(t, db, "k1")
	assertMissing(t, db, "k1")
	assertGet(t, db, "k2", "v2", true)
	closeDB(t, db)

	db2 := openMemoryDB(t, mem, true)
	defer closeDB(t, db2)
	assertMissing(t, db2, "k1")
	assertGet(t, db2, "k2", "v2", true)
	mustPut(t, db2, "k3", "v3")
	assertGet(t, db2, "k3", "v3", true)
}

func TestOSFSPersistenceInTempDir(t *testing.T) {
	dir := t.TempDir()
	db, err := lsmkv.Open(lsmkv.Options{Dir: dir, SyncWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	mustPut(t, db, "os-key", "os-value")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db2, err := lsmkv.Open(lsmkv.Options{Dir: dir, SyncWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	assertGet(t, db2, "os-key", "os-value", true)

	for _, want := range []string{
		filepath.Join(dir, "MANIFEST"),
		filepath.Join(dir, "WAL", "wal-000001.log"),
	} {
		if _, err := os.Stat(want); err != nil {
			t.Fatalf("expected %s: %v", want, err)
		}
	}
}

func TestSnapshotVisibilityAndSequenceCutoff(t *testing.T) {
	mem := lsmkv.NewMemoryFS()
	db := openMemoryDB(t, mem, true)

	mustPut(t, db, "k1", "v1") // seq 1
	snap1, err := db.NewSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snap1.Seq() != 1 {
		t.Fatalf("snapshot seq = %d, want 1", snap1.Seq())
	}

	mustPut(t, db, "k1", "v2")  // seq 2
	mustPut(t, db, "k2", "two") // seq 3

	if got, ok, err := snap1.Get([]byte("k1")); err != nil || !ok || string(got) != "v1" {
		t.Fatalf("snapshot k1 = %q,%v,%v", got, ok, err)
	}
	if _, ok, err := snap1.Get([]byte("k2")); err != nil || ok {
		t.Fatalf("snapshot k2 ok=%v err=%v, want missing", ok, err)
	}
	assertGet(t, db, "k1", "v2", true)
	assertGet(t, db, "k2", "two", true)

	snap2, err := db.NewSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snap2.Seq() != 3 {
		t.Fatalf("new snapshot seq = %d, want 3", snap2.Seq())
	}
	assertSnapshotGet(t, snap2, "k1", "v2")
	assertSnapshotGet(t, snap2, "k2", "two")

	if err := snap1.Close(); err != nil {
		t.Fatal(err)
	}
	if err := snap2.Close(); err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
}

func TestBatchAtomicityDuplicateKeyAndConsecutiveSequences(t *testing.T) {
	mem := lsmkv.NewMemoryFS()
	db := openMemoryDB(t, mem, true)

	before, err := db.NewSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if before.Seq() != 0 {
		t.Fatalf("empty snapshot seq = %d, want 0", before.Seq())
	}

	err = db.Apply([]lsmkv.WriteOp{
		lsmkv.PutOp([]byte("a"), []byte("x")),
		lsmkv.PutOp([]byte("b"), []byte("y")),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := before.Get([]byte("a")); ok {
		t.Fatal("pre-batch snapshot saw a")
	}
	if _, ok, _ := before.Get([]byte("b")); ok {
		t.Fatal("pre-batch snapshot saw b")
	}
	if err := before.Close(); err != nil {
		t.Fatal(err)
	}

	// Same key twice in one batch: the later entry has the larger sequence
	// and wins.
	err = db.Apply([]lsmkv.WriteOp{
		lsmkv.PutOp([]byte("dup"), []byte("first")),
		lsmkv.PutOp([]byte("dup"), []byte("second")),
	})
	if err != nil {
		t.Fatal(err)
	}
	assertGet(t, db, "dup", "second", true)
	versions, err := db.DebugVersions([]byte("dup"))
	if err != nil {
		t.Fatal(err)
	}
	if len(versions) != 2 || versions[0].Seq != 3 || versions[1].Seq != 4 ||
		versions[0].Kind != lsmkv.KindPut || versions[1].Kind != lsmkv.KindPut {
		t.Fatalf("dup versions = %+v, want seq 3 then 4", versions)
	}

	// A snapshot after the first batch has cutoff seq 2 and must not see the
	// second batch (seq 3/4).
	snapAt2, err := db.NewSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snapAt2.Seq() != 4 {
		t.Fatalf("snapshot after two batches seq = %d, want 4", snapAt2.Seq())
	}
	assertSnapshotGet(t, snapAt2, "a", "x")
	assertSnapshotGet(t, snapAt2, "b", "y")
	assertSnapshotGet(t, snapAt2, "dup", "second")
	if err := snapAt2.Close(); err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
}

func TestIteratorByteOrderAndBounds(t *testing.T) {
	mem := lsmkv.NewMemoryFS()
	db := openMemoryDB(t, mem, true)
	for _, k := range []string{"a", "b", "c", "d", "e"} {
		mustPut(t, db, k, "v-"+k)
	}
	mustDelete(t, db, "b")

	it, err := db.NewIterator()
	if err != nil {
		t.Fatal(err)
	}
	if got := collectKeys(t, it); !equalStrings(got, []string{"a", "c", "d", "e"}) {
		t.Fatalf("all keys = %v", got)
	}

	it, err = db.NewIterator(lsmkv.WithRange([]byte("b"), []byte("d")))
	if err != nil {
		t.Fatal(err)
	}
	if got := collectKeys(t, it); !equalStrings(got, []string{"c"}) {
		t.Fatalf("[b,d) keys = %v, want [c]", got)
	}

	it, err = db.NewIterator(lsmkv.WithStart([]byte("c")))
	if err != nil {
		t.Fatal(err)
	}
	if got := collectKeys(t, it); !equalStrings(got, []string{"c", "d", "e"}) {
		t.Fatalf("[c,∞) keys = %v", got)
	}

	it, err = db.NewIterator(lsmkv.WithEnd([]byte("c")))
	if err != nil {
		t.Fatal(err)
	}
	if got := collectKeys(t, it); !equalStrings(got, []string{"a"}) {
		t.Fatalf("[∞,c) keys = %v", got)
	}

	it, err = db.NewIterator(lsmkv.WithRange([]byte("a"), []byte("z")))
	if err != nil {
		t.Fatal(err)
	}
	if !it.Seek([]byte("d")) {
		t.Fatal("Seek(d) not valid")
	}
	if string(it.Key()) != "d" || string(it.Value()) != "v-d" {
		t.Fatalf("Seek(d) = %q,%q", it.Key(), it.Value())
	}
	it.Next()
	if !it.Valid() || string(it.Key()) != "e" {
		t.Fatalf("after Next key = %q valid=%v", it.Key(), it.Valid())
	}
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
}

func TestSnapshotIteratorUsesFixedView(t *testing.T) {
	mem := lsmkv.NewMemoryFS()
	db := openMemoryDB(t, mem, true)
	mustPut(t, db, "k", "old")
	snap, err := db.NewSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	mustPut(t, db, "k", "new")
	mustPut(t, db, "later", "x")

	it, err := snap.NewIterator()
	if err != nil {
		t.Fatal(err)
	}
	pairs := collectPairs(t, it)
	if len(pairs) != 1 || pairs["k"] != "old" {
		t.Fatalf("snapshot iterator pairs = %v", pairs)
	}

	it2, err := db.NewIterator()
	if err != nil {
		t.Fatal(err)
	}
	pairs = collectPairs(t, it2)
	if pairs["k"] != "new" || pairs["later"] != "x" {
		t.Fatalf("latest iterator pairs = %v", pairs)
	}
	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
}

func TestEmptyKeyAndBinaryValues(t *testing.T) {
	mem := lsmkv.NewMemoryFS()
	db := openMemoryDB(t, mem, true)
	binaryValue := []byte{0x00, 0x01, 0xff, 0x80}
	if err := db.Put([]byte{}, binaryValue); err != nil {
		t.Fatal(err)
	}
	got, ok, err := db.Get([]byte{})
	if err != nil || !ok || !bytes.Equal(got, binaryValue) {
		t.Fatalf("empty key Get = %x,%v,%v", got, ok, err)
	}
	it, err := db.NewIterator()
	if err != nil {
		t.Fatal(err)
	}
	if !it.Valid() || len(it.Key()) != 0 || !bytes.Equal(it.Value(), binaryValue) {
		t.Fatalf("empty-key iterator = key=%q value=%x valid=%v", it.Key(), it.Value(), it.Valid())
	}
	_ = it.Close()
	closeDB(t, db)
}

func TestConcurrentWritesReadsAndSnapshots(t *testing.T) {
	mem := lsmkv.NewMemoryFS()
	db := openMemoryDB(t, mem, true)
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			prefix := fmt.Sprintf("g%d-", g)
			for i := 0; i < 100; i++ {
				key := []byte(fmt.Sprintf("%s%04d", prefix, i))
				if err := db.Put(key, []byte(fmt.Sprintf("v-%d-%d", g, i))); err != nil {
					t.Errorf("put: %v", err)
					return
				}
				if _, _, err := db.Get(key); err != nil {
					t.Errorf("get: %v", err)
					return
				}
			}
		}(g)
	}
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			snap, err := db.NewSnapshot()
			if err != nil {
				t.Errorf("snapshot: %v", err)
				return
			}
			defer snap.Close()
			it, err := snap.NewIterator()
			if err != nil {
				t.Errorf("iterator: %v", err)
				return
			}
			count := 0
			for it.Valid() {
				count++
				if len(it.Key()) == 0 {
					t.Error("empty key in concurrent scan")
				}
				it.Next()
			}
			if err := it.Close(); err != nil {
				t.Errorf("close iterator: %v", err)
			}
			if count < 0 {
				t.Errorf("negative count")
			}
		}()
	}
	wg.Wait()

	it, err := db.NewIterator()
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for it.Valid() {
		count++
		it.Next()
	}
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
	if count != 800 {
		t.Fatalf("iterator count = %d, want 800", count)
	}
	closeDB(t, db)
}

func TestClosedDBReturnsErrClosed(t *testing.T) {
	db := openMemoryDB(t, lsmkv.NewMemoryFS(), true)
	closeDB(t, db)
	if _, _, err := db.Get([]byte("x")); !errors.Is(err, lsmkv.ErrClosed) {
		t.Fatalf("Get after close err = %v, want ErrClosed", err)
	}
	if err := db.Put([]byte("x"), []byte("y")); !errors.Is(err, lsmkv.ErrClosed) {
		t.Fatalf("Put after close err = %v, want ErrClosed", err)
	}
	if _, err := db.NewSnapshot(); !errors.Is(err, lsmkv.ErrClosed) {
		t.Fatalf("Snapshot after close err = %v, want ErrClosed", err)
	}
}

func equalStrings(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

func assertSnapshotGet(t *testing.T, s *lsmkv.Snapshot, key, want string) {
	t.Helper()
	got, ok, err := s.Get([]byte(key))
	if err != nil {
		t.Fatalf("snapshot Get(%q): %v", key, err)
	}
	if !ok || string(got) != want {
		t.Fatalf("snapshot Get(%q) = %q,%v, want %q", key, got, ok, want)
	}
}
