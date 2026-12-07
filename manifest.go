package lsmkv

import (
	"os"
)

// SSTMeta is one manifest record for an SST file.
type SSTMeta struct {
	Name   string
	Level  int
	MinSeq uint64
	MaxSeq uint64
}

// ManifestData is the logical file-set manifest.
type ManifestData struct {
	// Version is the on-disk format version last read. When a version-1
	// manifest is loaded it remains 1 in memory until the next update, which
	// atomically writes version 2.
	Version    uint64
	DurableSeq uint64
	SSTs       []SSTMeta
}

func cloneManifest(in *ManifestData) *ManifestData {
	if in == nil {
		return &ManifestData{Version: ManifestFormatVersion}
	}
	out := &ManifestData{Version: in.Version, DurableSeq: in.DurableSeq}
	if len(in.SSTs) > 0 {
		out.SSTs = append([]SSTMeta(nil), in.SSTs...)
	}
	return out
}

func manifestPath(dir string) string { return joinPath(dir, manifestFileName) }
func manifestTempPath(dir string) string {
	return joinPath(dir, manifestTempName)
}

func encodeManifest(m *ManifestData, version uint64) []byte {
	var b []byte
	b = append(b, manifestMagic...)
	b = appendUvarint(b, version)
	if version >= ManifestFormatVersion {
		b = appendUvarint(b, m.DurableSeq)
	}
	b = appendUvarint(b, uint64(len(m.SSTs)))
	for _, s := range m.SSTs {
		b = appendString(b, s.Name)
		b = appendUvarint(b, uint64(s.Level))
		b = appendUvarint(b, s.MinSeq)
		b = appendUvarint(b, s.MaxSeq)
	}
	return appendCRCSuffix(b)
}

// decodeManifest validates the magic, version gate, and trailing checksum,
// then decodes the payload.
func decodeManifest(data []byte, name string) (*ManifestData, error) {
	if len(data) < len(manifestMagic)+1+4 {
		return nil, corruptf(name, 0, "manifest too short", nil)
	}
	if string(data[:len(manifestMagic)]) != string(manifestMagic) {
		return nil, corruptf(name, 0, "bad manifest magic", nil)
	}
	pos := len(manifestMagic)
	version, n := decodeUvarintAt(data, pos)
	if n <= 0 {
		return nil, corruptf(name, int64(pos), "invalid manifest version", nil)
	}
	pos += n
	if version > ManifestFormatVersion {
		return nil, &VersionError{
			File: name, Got: version, Supported: ManifestFormatVersion, Component: "manifest",
		}
	}
	payloadEnd, err := verifyTrailingCRC(data, name)
	if err != nil {
		return nil, err
	}
	payload := data[pos:payloadEnd]
	p := 0
	m := &ManifestData{Version: version}
	if version >= ManifestFormatVersion {
		m.DurableSeq, p, err = readUvarintAt(payload, p)
		if err != nil {
			return nil, manifestCorrupt(name, p, err)
		}
	}
	count, next, err := readUvarintAt(payload, p)
	if err != nil {
		return nil, manifestCorrupt(name, p, err)
	}
	p = next
	if count > uint64(len(payload)) {
		return nil, corruptf(name, int64(pos+p), "manifest SST count too large", nil)
	}
	for i := uint64(0); i < count; i++ {
		var meta SSTMeta
		meta.Name, p, err = readStringAt(payload, p)
		if err != nil {
			return nil, manifestCorrupt(name, p, err)
		}
		level, next, err := readUvarintAt(payload, p)
		if err != nil {
			return nil, manifestCorrupt(name, p, err)
		}
		p = next
		meta.Level = int(level)
		meta.MinSeq, p, err = readUvarintAt(payload, p)
		if err != nil {
			return nil, manifestCorrupt(name, p, err)
		}
		meta.MaxSeq, p, err = readUvarintAt(payload, p)
		if err != nil {
			return nil, manifestCorrupt(name, p, err)
		}
		m.SSTs = append(m.SSTs, meta)
	}
	if p != len(payload) {
		return nil, corruptf(name, int64(pos+p), "manifest trailing payload bytes", nil)
	}
	if version < ManifestFormatVersion {
		// Version 1 has no durable-sequence field. Recover it from the SST
		// sequence ranges listed by the manifest.
		for _, s := range m.SSTs {
			if s.MaxSeq > m.DurableSeq {
				m.DurableSeq = s.MaxSeq
			}
		}
	}
	return m, nil
}

func manifestCorrupt(name string, offset int, err error) error {
	if ce, ok := err.(*CorruptError); ok {
		ce.File = name
		if ce.Offset == 0 && offset >= 0 {
			ce.Offset = int64(offset)
		}
		return ce
	}
	return corruptf(name, int64(offset), "invalid manifest payload", err)
}

// atomicWriteManifest writes a temporary manifest, syncs it, renames it over
// the current manifest, and syncs the containing directory.
func atomicWriteManifest(fs FS, dir string, m *ManifestData) error {
	final := manifestPath(dir)
	tmp := manifestTempPath(dir)
	data := encodeManifest(m, ManifestFormatVersion)
	f, err := fs.OpenFile(tmp, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	writeErr := error(nil)
	if _, err := f.Write(data); err != nil {
		writeErr = err
	} else if err := f.Sync(); err != nil {
		writeErr = err
	}
	closeErr := f.Close()
	if writeErr != nil {
		return writeErr
	}
	if closeErr != nil {
		return closeErr
	}
	if err := fs.Rename(tmp, final); err != nil {
		return err
	}
	return fs.SyncDir(dir)
}

func loadManifest(fs FS, dir string) (*ManifestData, bool, error) {
	path := manifestPath(dir)
	data, err := readWholeFile(fs, path)
	if err != nil {
		if isNotExist(err) {
			return &ManifestData{Version: ManifestFormatVersion}, false, nil
		}
		return nil, false, err
	}
	m, err := decodeManifest(data, path)
	if err != nil {
		return nil, true, err
	}
	return m, true, nil
}

func manifestContainsSST(m *ManifestData, name string) bool {
	for _, s := range m.SSTs {
		if s.Name == name {
			return true
		}
	}
	return false
}
