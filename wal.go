package lsmkv

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sort"
	"strings"
)

const (
	osORdonly = os.O_RDONLY
	osORdwr   = os.O_RDWR
	osOCreate = os.O_CREATE
	osOAppend = os.O_APPEND
	osOTrunc  = os.O_TRUNC
)

const (
	walHeaderSize = 8
	walNamePrefix = "wal-"
	walNameSuffix = ".log"
	walDirName    = "WAL"
)

// EncodeWALRecord encodes one atomic batch using the fixed wire format:
//
//	[u32 little-endian body length][u32 little-endian CRC32-IEEE(body)]
//	body = u64 little-endian start sequence
//	     | uvarint entry count
//	     | entries...
//
// It is exported so offline tests and tooling can construct the exact fixed
// sample records.
func EncodeWALRecord(startSeq uint64, entries []WalEntry) []byte {
	body := encodeWALBody(startSeq, entries)
	out := make([]byte, walHeaderSize+len(body))
	binary.LittleEndian.PutUint32(out[0:4], uint32(len(body)))
	binary.LittleEndian.PutUint32(out[4:8], crc32.ChecksumIEEE(body))
	copy(out[walHeaderSize:], body)
	return out
}

func encodeWALBody(startSeq uint64, entries []WalEntry) []byte {
	var b []byte
	var seqBuf [8]byte
	binary.LittleEndian.PutUint64(seqBuf[:], startSeq)
	b = append(b, seqBuf[:]...)
	var uv [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(uv[:], uint64(len(entries)))
	b = append(b, uv[:n]...)
	for _, e := range entries {
		b = append(b, e.Kind)
		n = binary.PutUvarint(uv[:], uint64(len(e.Key)))
		b = append(b, uv[:n]...)
		b = append(b, e.Key...)
		if e.Kind == KindPut {
			n = binary.PutUvarint(uv[:], uint64(len(e.Value)))
			b = append(b, uv[:n]...)
			b = append(b, e.Value...)
		}
	}
	return b
}

func decodeWALBody(body []byte) (uint64, []WalEntry, error) {
	if len(body) < 8 {
		return 0, nil, fmt.Errorf("body shorter than start sequence")
	}
	start := binary.LittleEndian.Uint64(body[0:8])
	pos := 8
	count, n := binary.Uvarint(body[pos:])
	if n <= 0 {
		return 0, nil, fmt.Errorf("invalid entry count uvarint")
	}
	pos += n
	if count > uint64(len(body)) {
		return 0, nil, fmt.Errorf("entry count %d exceeds body", count)
	}
	entries := make([]WalEntry, 0, count)
	for i := uint64(0); i < count; i++ {
		if pos >= len(body) {
			return 0, nil, fmt.Errorf("truncated entry %d kind", i)
		}
		kind := body[pos]
		pos++
		if kind != KindPut && kind != KindDelete {
			return 0, nil, fmt.Errorf("unknown WAL entry kind %d", kind)
		}
		keyLen, n := binary.Uvarint(body[pos:])
		if n <= 0 {
			return 0, nil, fmt.Errorf("invalid key length for entry %d", i)
		}
		pos += n
		if keyLen > uint64(len(body)-pos) {
			return 0, nil, fmt.Errorf("key length exceeds body for entry %d", i)
		}
		key := cloneBytes(body[pos : pos+int(keyLen)])
		pos += int(keyLen)
		var value []byte
		if kind == KindPut {
			valLen, n := binary.Uvarint(body[pos:])
			if n <= 0 {
				return 0, nil, fmt.Errorf("invalid value length for entry %d", i)
			}
			pos += n
			if valLen > uint64(len(body)-pos) {
				return 0, nil, fmt.Errorf("value length exceeds body for entry %d", i)
			}
			value = cloneBytes(body[pos : pos+int(valLen)])
			pos += int(valLen)
		}
		entries = append(entries, WalEntry{Kind: kind, Key: key, Value: value})
	}
	if pos != len(body) {
		return 0, nil, fmt.Errorf("%d trailing body byte(s)", len(body)-pos)
	}
	return start, entries, nil
}

type walRecord struct {
	Offset   int64
	End      int64
	StartSeq uint64
	Entries  []WalEntry
}

type walScan struct {
	Records     []walRecord
	CompleteEnd int64
	// TornOffset is the start offset of an incomplete/torn tail. It equals
	// CompleteEnd when the next record header or body is incomplete.
	TornOffset int64
	Torn       bool
}

// scanWAL parses a complete WAL image. When allowTorn is true, an incomplete
// final record or a final CRC failure with no bytes after the claimed record
// is reported as a torn tail. Any checksum failure followed by bytes is always
// corruption.
func scanWAL(data []byte, name string, allowTorn bool) (*walScan, error) {
	scan := &walScan{CompleteEnd: 0, TornOffset: -1}
	off := int64(0)
	for off < int64(len(data)) {
		recordStart := off
		if len(data)-int(off) < walHeaderSize {
			scan.Torn = true
			scan.TornOffset = recordStart
			break
		}
		bodyLen := int64(binary.LittleEndian.Uint32(data[off : off+4]))
		wantCRC := binary.LittleEndian.Uint32(data[off+4 : off+8])
		recordEnd := off + walHeaderSize + bodyLen
		if recordEnd > int64(len(data)) {
			scan.Torn = true
			scan.TornOffset = recordStart
			break
		}
		body := data[off+walHeaderSize : recordEnd]
		if gotCRC := crc32.ChecksumIEEE(body); gotCRC != wantCRC {
			if recordEnd == int64(len(data)) {
				scan.Torn = true
				scan.TornOffset = recordStart
				break
			}
			return nil, corruptf(name, recordStart, "WAL CRC32 mismatch",
				fmt.Errorf("want %08x got %08x", wantCRC, gotCRC))
		}
		start, entries, err := decodeWALBody(body)
		if err != nil {
			return nil, corruptf(name, recordStart, "invalid WAL body", err)
		}
		scan.Records = append(scan.Records, walRecord{
			Offset:   recordStart,
			End:      recordEnd,
			StartSeq: start,
			Entries:  entries,
		})
		scan.CompleteEnd = recordEnd
		off = recordEnd
	}
	if scan.Torn && !allowTorn {
		return nil, corruptf(name, scan.TornOffset, "unexpected torn tail in non-latest WAL", nil)
	}
	return scan, nil
}

func walPathForID(dir string, id uint64) string {
	return joinPath(dir, walDirName, fmt.Sprintf("%s%06d%s", walNamePrefix, id, walNameSuffix))
}

func parseWALID(name string) (uint64, bool) {
	base := baseName(name)
	if !strings.HasPrefix(base, walNamePrefix) || !strings.HasSuffix(base, walNameSuffix) {
		return 0, false
	}
	mid := base[len(walNamePrefix) : len(base)-len(walNameSuffix)]
	var id uint64
	for _, c := range mid {
		if c < '0' || c > '9' {
			return 0, false
		}
		id = id*10 + uint64(c-'0')
	}
	return id, true
}

func listWALFiles(fs FS, dir string) ([]string, error) {
	names, err := fs.ReadDir(joinPath(dir, walDirName))
	if err != nil {
		if isNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	type item struct {
		id   uint64
		path string
	}
	var items []item
	for _, name := range names {
		id, ok := parseWALID(name)
		if !ok {
			continue
		}
		items = append(items, item{id: id, path: joinPath(dir, walDirName, name)})
	}
	sort.Slice(items, func(i, j int) bool { return items[i].id < items[j].id })
	out := make([]string, len(items))
	for i, it := range items {
		out[i] = it.path
	}
	return out, nil
}

type walWriter struct {
	fs     FS
	path   string
	id     uint64
	file   File
	sync   bool
	closed bool
}

func createWALWriter(fs FS, dir string, id uint64, syncWrites bool) (*walWriter, error) {
	path := walPathForID(dir, id)
	f, err := fs.OpenFile(path, osOCreate|osORdwr|osOAppend, 0o644)
	if err != nil {
		return nil, err
	}
	if err := fs.SyncDir(joinPath(dir, walDirName)); err != nil {
		_ = f.Close()
		return nil, err
	}
	return &walWriter{fs: fs, path: path, id: id, file: f, sync: syncWrites}, nil
}

func (w *walWriter) append(startSeq uint64, entries []WalEntry) error {
	rec := EncodeWALRecord(startSeq, entries)
	if _, err := w.file.Write(rec); err != nil {
		return err
	}
	if w.sync {
		if err := w.file.Sync(); err != nil {
			return err
		}
	}
	return nil
}

func (w *walWriter) close() error {
	if w.closed {
		return nil
	}
	w.closed = true
	return w.file.Close()
}

func readWholeFile(fs FS, path string) ([]byte, error) {
	f, err := fs.OpenFile(path, osORdonly, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(f)
	if err != nil {
		return nil, err
	}
	return data, nil
}

func truncateWALFile(fs FS, path string, size int64) error {
	f, err := fs.OpenFile(path, osORdwr, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := f.Truncate(size); err != nil {
		return err
	}
	return f.Sync()
}
