package lsmkv_test

import (
	"testing"

	"lsmkv"
)

func openMemoryDB(t *testing.T, mem *lsmkv.MemoryFS, sync bool, opts ...func(*lsmkv.Options)) *lsmkv.DB {
	t.Helper()
	o := lsmkv.Options{Dir: "/testdb", FS: mem, SyncWrites: sync}
	for _, fn := range opts {
		fn(&o)
	}
	db, err := lsmkv.Open(o)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return db
}

func closeDB(t *testing.T, db *lsmkv.DB) {
	t.Helper()
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func mustPut(t *testing.T, db *lsmkv.DB, key, value string) {
	t.Helper()
	if err := db.Put([]byte(key), []byte(value)); err != nil {
		t.Fatalf("Put(%q): %v", key, err)
	}
}

func mustDelete(t *testing.T, db *lsmkv.DB, key string) {
	t.Helper()
	if err := db.Delete([]byte(key)); err != nil {
		t.Fatalf("Delete(%q): %v", key, err)
	}
}

func collectKeys(t *testing.T, it *lsmkv.Iterator) []string {
	t.Helper()
	var keys []string
	for it.Valid() {
		keys = append(keys, string(it.Key()))
		it.Next()
	}
	if err := it.Error(); err != nil {
		t.Fatalf("iterator error: %v", err)
	}
	if err := it.Close(); err != nil {
		t.Fatalf("iterator close: %v", err)
	}
	return keys
}

func collectPairs(t *testing.T, it *lsmkv.Iterator) map[string]string {
	t.Helper()
	out := make(map[string]string)
	for it.Valid() {
		out[string(it.Key())] = string(it.Value())
		it.Next()
	}
	if err := it.Error(); err != nil {
		t.Fatalf("iterator error: %v", err)
	}
	if err := it.Close(); err != nil {
		t.Fatalf("iterator close: %v", err)
	}
	return out
}
