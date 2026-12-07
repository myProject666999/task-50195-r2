package lsmkv

import (
	"bytes"
)

// Entry kinds in the WAL and SST. The WAL wire values are fixed by the
// specification: 1 = write, 0 = delete.
const (
	KindDelete byte = 0
	KindPut    byte = 1
)

// MVCCEntry is one version of a user key. Seq is the globally ordered batch
// entry sequence number.
type MVCCEntry struct {
	Key   []byte
	Seq   uint64
	Kind  byte
	Value []byte
}

// WalEntry is one logical entry inside a WAL record. Its sequence is not
// encoded individually: it is StartSeq plus the entry index.
type WalEntry struct {
	Kind  byte
	Key   []byte
	Value []byte
}

// VersionInfo is the read-only diagnostic view of one key version.
type VersionInfo struct {
	Location string
	Layer    string
	Seq      uint64
	Kind     byte
}

func compareKeys(a, b []byte) int {
	return bytes.Compare(a, b)
}

func cloneBytes(in []byte) []byte {
	if in == nil {
		return nil
	}
	out := make([]byte, len(in))
	copy(out, in)
	return out
}

func entryMaxSeq(entries []MVCCEntry) uint64 {
	var max uint64
	for _, e := range entries {
		if e.Seq > max {
			max = e.Seq
		}
	}
	return max
}
