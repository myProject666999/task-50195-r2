package lsmkv

import (
	"bytes"
	"errors"
	"testing"
)

func TestManifestV1LoadsAndNextUpdateWritesV2(t *testing.T) {
	mem := NewMemoryFS()
	db, err := Open(Options{Dir: "/mv", FS: mem, SyncWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("k1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	current, exists, err := loadManifest(mem, "/mv")
	if err != nil || !exists {
		t.Fatalf("load current manifest exists=%v err=%v", exists, err)
	}
	if current.Version != ManifestFormatVersion || len(current.SSTs) != 1 {
		t.Fatalf("current manifest = version %d ssts %+v", current.Version, current.SSTs)
	}

	// Replace it with a version-1 manifest: no durable-sequence field.
	v1 := &ManifestData{Version: 1, SSTs: append([]SSTMeta(nil), current.SSTs...)}
	if err := mem.WriteFile(manifestPath("/mv"), encodeManifest(v1, 1)); err != nil {
		t.Fatal(err)
	}

	db2, err := Open(Options{Dir: "/mv", FS: mem, SyncWrites: true})
	if err != nil {
		t.Fatalf("open v1 manifest: %v", err)
	}
	if db2.manifest.Version != 1 {
		t.Fatalf("loaded manifest version = %d, want 1 until update", db2.manifest.Version)
	}
	if db2.manifest.DurableSeq != current.SSTs[0].MaxSeq {
		t.Fatalf("v1 durable seq = %d, want SST max %d", db2.manifest.DurableSeq, current.SSTs[0].MaxSeq)
	}
	if got, ok, err := db2.Get([]byte("k1")); err != nil || !ok || string(got) != "v1" {
		t.Fatalf("v1 recovery Get = %q,%v,%v", got, ok, err)
	}

	// The next manifest update must atomically write format version 2.
	if err := db2.Put([]byte("k2"), []byte("v2")); err != nil {
		t.Fatal(err)
	}
	if err := db2.Flush(); err != nil {
		t.Fatal(err)
	}
	if db2.manifest.Version != 2 || db2.manifest.DurableSeq != 2 {
		t.Fatalf("after update manifest = version %d durable %d", db2.manifest.Version, db2.manifest.DurableSeq)
	}
	if err := db2.Close(); err != nil {
		t.Fatal(err)
	}

	upgraded, _, err := loadManifest(mem, "/mv")
	if err != nil {
		t.Fatal(err)
	}
	if upgraded.Version != 2 {
		t.Fatalf("on-disk manifest version = %d, want 2", upgraded.Version)
	}
	if upgraded.DurableSeq != 2 || len(upgraded.SSTs) != 2 {
		t.Fatalf("upgraded manifest = %+v", upgraded)
	}
}

func TestManifestHigherVersionReturnsUnsupportedAndDoesNotChangeFile(t *testing.T) {
	mem := NewMemoryFS()
	path := manifestPath("/hv")
	data := encodeManifest(&ManifestData{Version: ManifestFormatVersion + 1}, ManifestFormatVersion+1)
	if err := mem.WriteFile(path, data); err != nil {
		t.Fatal(err)
	}
	before, err := mem.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = Open(Options{Dir: "/hv", FS: mem})
	if !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("Open err = %v, want ErrUnsupportedVersion", err)
	}
	var ve *VersionError
	if !errors.As(err, &ve) || ve.File != path {
		t.Fatalf("error %#v is not VersionError with path %s", err, path)
	}
	after, err := mem.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Fatal("Open modified a higher-version manifest")
	}
}

func TestSSTHigherVersionReturnsUnsupported(t *testing.T) {
	mem := NewMemoryFS()
	manifest := encodeManifest(&ManifestData{
		Version:    2,
		DurableSeq: 0,
		SSTs:       []SSTMeta{{Name: "sst-000001.sst", Level: 0}},
	}, 2)
	if err := mem.WriteFile(manifestPath("/sv"), manifest); err != nil {
		t.Fatal(err)
	}
	sstPath := sstPathForID("/sv", 1)
	var bad []byte
	bad = append(bad, sstMagic...)
	bad = appendUvarint(bad, SSTFormatVersion+1)
	bad = appendUvarint(bad, 0)
	bad = appendCRCSuffix(bad)
	if err := mem.WriteFile(sstPath, bad); err != nil {
		t.Fatal(err)
	}
	_, err := Open(Options{Dir: "/sv", FS: mem})
	if !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("Open err = %v, want ErrUnsupportedVersion", err)
	}
}

func TestManifestMissingSSTAndBadChecksumReturnCorrupt(t *testing.T) {
	mem := NewMemoryFS()
	manifest := encodeManifest(&ManifestData{
		Version:    2,
		DurableSeq: 1,
		SSTs:       []SSTMeta{{Name: "sst-000002.sst", Level: 0, MaxSeq: 1}},
	}, 2)
	if err := mem.WriteFile(manifestPath("/missing"), manifest); err != nil {
		t.Fatal(err)
	}
	_, err := Open(Options{Dir: "/missing", FS: mem})
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("missing SST Open err = %v, want ErrCorrupt", err)
	}
	var ce *CorruptError
	if !errors.As(err, &ce) || ce.File != sstPathForID("/missing", 2) {
		t.Fatalf("missing SST corrupt error = %#v", err)
	}

	mem2 := NewMemoryFS()
	dir := "/badchecksum"
	sstPath := sstPathForID(dir, 1)
	if _, err := writeSST(mem2, sstPath, []MVCCEntry{{Key: []byte("k"), Seq: 1, Kind: KindPut, Value: []byte("v")}}); err != nil {
		t.Fatal(err)
	}
	data, err := mem2.ReadFile(sstPath)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 0xff
	if err := mem2.WriteFile(sstPath, data); err != nil {
		t.Fatal(err)
	}
	badManifest := encodeManifest(&ManifestData{
		Version:    2,
		DurableSeq: 1,
		SSTs:       []SSTMeta{{Name: "sst-000001.sst", Level: 0, MinSeq: 1, MaxSeq: 1}},
	}, 2)
	if err := mem2.WriteFile(manifestPath(dir), badManifest); err != nil {
		t.Fatal(err)
	}
	_, err = Open(Options{Dir: dir, FS: mem2})
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("bad SST checksum Open err = %v, want ErrCorrupt", err)
	}
	if !errors.As(err, &ce) || ce.File != sstPath || ce.Offset != int64(len(data)-4) {
		t.Fatalf("bad checksum error = %#v, want file and CRC offset %d", err, len(data)-4)
	}
}

func TestOpenCleansManifestUnreferencedSST(t *testing.T) {
	mem := NewMemoryFS()
	if err := mem.WriteFile(manifestPath("/clean"), encodeManifest(&ManifestData{Version: 2}, 2)); err != nil {
		t.Fatal(err)
	}
	extra := sstPathForID("/clean", 999)
	if err := mem.WriteFile(extra, []byte("unreferenced")); err != nil {
		t.Fatal(err)
	}
	db, err := Open(Options{Dir: "/clean", FS: mem})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := mem.Stat(extra); err == nil {
		t.Fatal("unreferenced SST was not removed")
	}
	found := false
	for _, p := range mem.RemovedPaths() {
		if p == extra {
			found = true
		}
	}
	if !found {
		t.Fatalf("removal record missing %s: %v", extra, mem.RemovedPaths())
	}
}
