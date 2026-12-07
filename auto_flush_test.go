package lsmkv_test

import (
	"fmt"
	"strings"
	"testing"

	"lsmkv"
)

func TestAutomaticMemTableRotationAndFlush(t *testing.T) {
	mem := lsmkv.NewMemoryFS()
	db := openMemoryDB(t, mem, true, func(o *lsmkv.Options) {
		o.MaxMemTableBytes = 64
	})

	const n = 120
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("k%04d", i)
		value := strings.Repeat("v", 24) + fmt.Sprintf("%04d", i)
		mustPut(t, db, key, value)
	}

	// Wait for and complete any threshold-triggered background flush jobs,
	// plus the current active memtable.
	if err := db.Flush(); err != nil {
		t.Fatalf("Flush after auto rotation: %v", err)
	}

	it, err := db.NewIterator()
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for it.Valid() {
		if len(it.Key()) == 0 || len(it.Value()) != 28 {
			t.Fatalf("unexpected entry key=%q valueLen=%d", it.Key(), len(it.Value()))
		}
		count++
		it.Next()
	}
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
	if count != n {
		t.Fatalf("iterator count = %d, want %d", count, n)
	}
	closeDB(t, db)

	db2 := openMemoryDB(t, mem, true)
	defer closeDB(t, db2)
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("k%04d", i)
		value := strings.Repeat("v", 24) + fmt.Sprintf("%04d", i)
		assertGet(t, db2, key, value, true)
	}
}
