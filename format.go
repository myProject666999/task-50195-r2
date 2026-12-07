package lsmkv

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
)

const (
	// ManifestFormatVersion is the current manifest format. Version 1 lacks
	// the durable-sequence field; Version 2 adds it.
	ManifestFormatVersion uint64 = 2

	// SSTFormatVersion is the current SST format.
	SSTFormatVersion uint64 = 1

	manifestFileName = "MANIFEST"
	manifestTempName = "MANIFEST.tmp"
	sstDirName       = "SST"
	sstNamePrefix    = "sst-"
	sstNameSuffix    = ".sst"

	// BottomLevel is the final level produced by a full compaction.
	BottomLevel = 2
)

var manifestMagic = []byte("LSM-MAN-")
var sstMagic = []byte("LSM-SST-")

func appendUvarint(b []byte, v uint64) []byte {
	var buf [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(buf[:], v)
	return append(b, buf[:n]...)
}

func decodeUvarintAt(data []byte, pos int) (uint64, int) {
	return binary.Uvarint(data[pos:])
}

func appendString(b []byte, s string) []byte {
	b = appendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

func readUvarintAt(data []byte, pos int) (uint64, int, error) {
	if pos < 0 || pos > len(data) {
		return 0, pos, ErrCorrupt
	}
	v, n := binary.Uvarint(data[pos:])
	if n <= 0 {
		return 0, pos, corruptf("", int64(pos), "invalid uvarint", nil)
	}
	return v, pos + n, nil
}

func readStringAt(data []byte, pos int) (string, int, error) {
	n, next, err := readUvarintAt(data, pos)
	if err != nil {
		return "", pos, err
	}
	if n > uint64(len(data)-next) {
		return "", next, corruptf("", int64(next), "string length exceeds buffer", nil)
	}
	s := string(data[next : next+int(n)])
	return s, next + int(n), nil
}

func appendCRCSuffix(b []byte) []byte {
	sum := crc32.ChecksumIEEE(b)
	var crcBuf [4]byte
	binary.LittleEndian.PutUint32(crcBuf[:], sum)
	return append(b, crcBuf[:]...)
}

func verifyTrailingCRC(data []byte, name string) (int, error) {
	if len(data) < 4 {
		return 0, corruptf(name, 0, "file shorter than CRC trailer", nil)
	}
	payloadEnd := len(data) - 4
	want := binary.LittleEndian.Uint32(data[payloadEnd:])
	got := crc32.ChecksumIEEE(data[:payloadEnd])
	if want != got {
		return payloadEnd, corruptf(name, int64(payloadEnd), "overall CRC32 mismatch",
			fmt.Errorf("want %08x got %08x", want, got))
	}
	return payloadEnd, nil
}
