// Package lsmkv implements a small MVCC LSM key-value engine using only the
// Go 1.27 standard library.
//
// The on-disk WAL record format is fixed by the task specification: an
// 8-byte little-endian header containing body length and CRC32-IEEE, followed
// by the body described in the repository documentation. SST and manifest
// formats are defined by this implementation and are documented in
// docs/DESIGN.md.
//
// All file access goes through the FS interface. OSFS is the production
// implementation; MemoryFS is an in-memory implementation with crash
// simulation used by the offline tests.
//
// Basic usage:
//
//	db, err := lsmkv.Open(lsmkv.Options{Dir: "/data", SyncWrites: true})
//	if err != nil {
//		log.Fatal(err)
//	}
//	defer db.Close()
//
//	if err := db.Put([]byte("key"), []byte("value")); err != nil {
//		log.Fatal(err)
//	}
//	if v, ok, err := db.Get([]byte("key")); err != nil {
//		log.Fatal(err)
//	} else if ok {
//		fmt.Println(string(v))
//	}
package lsmkv
