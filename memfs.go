package lsmkv

import (
	"io"
	"io/fs"
	"os"
	"path"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"
)

// MemoryFS is an in-memory FS implementation for offline tests. It models the
// crash boundary required by the specification:
//
//   - File data contains all writes made through handles. File.Sync advances
//     the durable prefix.
//   - Crash retains every synced byte plus a caller-selected prefix of the
//     unsynced tail. The retained unsynced bytes are always a prefix of the
//     unsynced write stream, so recovery sees a valid write prefix.
//   - Directory create/rename/remove operations are mutable until SyncDir.
//     Crash restores every directory to its last SyncDir checkpoint.
//
// MemoryFS is safe for concurrent use.
type MemoryFS struct {
	mu          sync.Mutex
	root        *memNode
	crashPrefix int
	removals    []string
	openHandles map[*MemoryFileHandle]struct{}
}

type memNode struct {
	name     string
	dir      bool
	file     *memFile
	children map[string]*memNode
	durable  map[string]*memNode
}

type memFile struct {
	mu     sync.Mutex
	name   string
	data   []byte
	synced int
}

// MemoryFileHandle implements File over a memFile.
type MemoryFileHandle struct {
	fs     *MemoryFS
	file   *memFile
	flag   int
	pos    int64
	closed bool
}

type memoryFileInfo struct {
	name    string
	size    int64
	mode    os.FileMode
	modTime time.Time
}

func (i memoryFileInfo) Name() string       { return i.name }
func (i memoryFileInfo) Size() int64        { return i.size }
func (i memoryFileInfo) Mode() os.FileMode  { return i.mode }
func (i memoryFileInfo) ModTime() time.Time { return i.modTime }
func (i memoryFileInfo) IsDir() bool        { return i.mode&os.ModeDir != 0 }
func (i memoryFileInfo) Sys() any           { return nil }

// NewMemoryFS creates an empty in-memory file system rooted at "/".
func NewMemoryFS() *MemoryFS {
	root := &memNode{name: "/", dir: true, children: make(map[string]*memNode)}
	// The root itself is not given an initial checkpoint: callers sync the
	// directories whose entry changes matter. A directory with a checkpoint
	// rolls back to it; a directory never synced retains its current namespace
	// in this crash model (file-byte retention still models unsynced writes).
	return &MemoryFS{
		root:        root,
		openHandles: make(map[*MemoryFileHandle]struct{}),
	}
}

// SetCrashPrefix sets how many bytes of the unsynced tail survive the next
// Crash call. A negative value is treated as zero.
func (f *MemoryFS) SetCrashPrefix(n int) {
	f.mu.Lock()
	f.crashPrefix = n
	f.mu.Unlock()
}

// RemovedPaths returns a copy of every path passed to Remove, in call order.
// Tests use this to verify delayed deletion of compaction input files.
func (f *MemoryFS) RemovedPaths() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.removals...)
}

// ResetRemovals clears the removal record.
func (f *MemoryFS) ResetRemovals() {
	f.mu.Lock()
	f.removals = nil
	f.mu.Unlock()
}

// WriteFile is a test helper that creates/replaces a file and durably writes
// data to it.
func (f *MemoryFS) WriteFile(name string, data []byte) error {
	h, err := f.OpenFile(name, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := h.Write(data); err != nil {
		_ = h.Close()
		return err
	}
	if err := h.Sync(); err != nil {
		_ = h.Close()
		return err
	}
	return h.Close()
}

// ReadFile is a test helper.
func (f *MemoryFS) ReadFile(name string) ([]byte, error) {
	h, err := f.OpenFile(name, os.O_RDONLY, 0)
	if err != nil {
		return nil, err
	}
	defer h.Close()
	return io.ReadAll(h)
}

// Crash simulates a process/power crash using the current crash prefix.
func (f *MemoryFS) Crash() {
	f.mu.Lock()
	prefix := f.crashPrefix
	handles := make([]*MemoryFileHandle, 0, len(f.openHandles))
	for h := range f.openHandles {
		handles = append(handles, h)
	}
	f.crashLocked(prefix)
	f.mu.Unlock()

	// A crash closes all process handles. Handles are not reused after Crash;
	// tests open a new DB on the same MemoryFS.
	for _, h := range handles {
		_ = h.Close()
	}
}

// CrashWithPrefix is Crash with an explicit unsynced-prefix length.
func (f *MemoryFS) CrashWithPrefix(prefix int) {
	f.mu.Lock()
	f.crashPrefix = prefix
	f.mu.Unlock()
	f.Crash()
}

func (f *MemoryFS) crashLocked(prefix int) {
	if prefix < 0 {
		prefix = 0
	}
	walkNodes(f.root, func(n *memNode) {
		if n.file != nil {
			n.file.mu.Lock()
			keep := n.file.synced
			if keep > len(n.file.data) {
				keep = len(n.file.data)
			}
			extra := prefix
			if extra > len(n.file.data)-keep {
				extra = len(n.file.data) - keep
			}
			retained := make([]byte, keep+extra)
			copy(retained, n.file.data[:keep+extra])
			n.file.data = retained
			n.file.synced = len(retained)
			n.file.mu.Unlock()
		}
	})
	walkNodes(f.root, func(n *memNode) {
		if !n.dir {
			return
		}
		if n.durable != nil {
			n.children = cloneNodeMap(n.durable)
		}
		// Directories without a SyncDir checkpoint keep their current
		// children; their file data is still subject to crash prefixes.
	})
}

func cloneNodeMap(in map[string]*memNode) map[string]*memNode {
	out := make(map[string]*memNode, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func walkNodes(n *memNode, fn func(*memNode)) {
	if n == nil {
		return
	}
	fn(n)
	for _, child := range n.children {
		walkNodes(child, fn)
	}
}

func splitPath(name string) []string {
	name = path.Clean(name)
	if name == "/" || name == "." {
		if name == "/" {
			return nil
		}
		return nil
	}
	name = strings.TrimPrefix(name, "/")
	parts := strings.Split(name, "/")
	out := parts[:0]
	for _, p := range parts {
		if p != "" && p != "." {
			out = append(out, p)
		}
	}
	return out
}

func (f *MemoryFS) mkdirAllLocked(name string) *memNode {
	parts := splitPath(name)
	cur := f.root
	for _, p := range parts {
		child, ok := cur.children[p]
		if !ok || !child.dir {
			child = &memNode{name: p, dir: true, children: make(map[string]*memNode)}
			cur.children[p] = child
		}
		cur = child
	}
	return cur
}

func (f *MemoryFS) resolveLocked(name string) (*memNode, []string, error) {
	parts := splitPath(name)
	if len(parts) == 0 {
		return f.root, nil, nil
	}
	cur := f.root
	for _, p := range parts[:len(parts)-1] {
		next, ok := cur.children[p]
		if !ok {
			return nil, nil, &os.PathError{Op: "stat", Path: name, Err: fs.ErrNotExist}
		}
		if !next.dir {
			return nil, nil, &os.PathError{Op: "stat", Path: name, Err: syscall.ENOTDIR}
		}
		cur = next
	}
	base := parts[len(parts)-1]
	node, ok := cur.children[base]
	if !ok {
		return nil, parts, &os.PathError{Op: "stat", Path: name, Err: fs.ErrNotExist}
	}
	return node, parts, nil
}

// OpenFile implements FS.
func (f *MemoryFS) OpenFile(name string, flag int, perm os.FileMode) (File, error) {
	_ = perm
	f.mu.Lock()
	defer f.mu.Unlock()

	parts := splitPath(name)
	if len(parts) == 0 {
		return nil, &os.PathError{Op: "open", Path: name, Err: os.ErrInvalid}
	}
	parent := f.mkdirAllLocked(path.Dir(name))
	base := parts[len(parts)-1]

	node, exists := parent.children[base]
	if exists && node.dir {
		return nil, &os.PathError{Op: "open", Path: name, Err: syscall.EISDIR}
	}
	if !exists {
		if flag&os.O_CREATE == 0 {
			return nil, &os.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
		}
		node = &memNode{name: base, file: &memFile{name: name}}
		parent.children[base] = node
	}
	if flag&os.O_TRUNC != 0 {
		node.file.mu.Lock()
		node.file.data = nil
		node.file.synced = 0
		node.file.mu.Unlock()
	}
	h := &MemoryFileHandle{fs: f, file: node.file, flag: flag}
	f.openHandles[h] = struct{}{}
	return h, nil
}

// Remove implements FS.
func (f *MemoryFS) Remove(name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	parent, base, err := f.parentAndBaseLocked(name)
	if err != nil {
		return err
	}
	node, ok := parent.children[base]
	if !ok {
		return &os.PathError{Op: "remove", Path: name, Err: fs.ErrNotExist}
	}
	if node.dir {
		return &os.PathError{Op: "remove", Path: name, Err: syscall.EISDIR}
	}
	delete(parent.children, base)
	f.removals = append(f.removals, path.Clean(name))
	return nil
}

// Rename implements FS.
func (f *MemoryFS) Rename(oldName, newName string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	oldParent, oldBase, err := f.parentAndBaseLocked(oldName)
	if err != nil {
		return err
	}
	newParent, newBase, err := f.parentAndBaseLocked(newName)
	if err != nil {
		return err
	}
	node, ok := oldParent.children[oldBase]
	if !ok {
		return &os.PathError{Op: "rename", Path: oldName, Err: fs.ErrNotExist}
	}
	if oldParent == newParent && oldBase == newBase {
		return nil
	}
	if existing, ok := newParent.children[newBase]; ok {
		if existing.dir != node.dir {
			return &os.PathError{Op: "rename", Path: newName, Err: os.ErrExist}
		}
		delete(newParent.children, newBase)
	}
	delete(oldParent.children, oldBase)
	node.name = newBase
	newParent.children[newBase] = node
	return nil
}

// MkdirAll implements FS.
func (f *MemoryFS) MkdirAll(name string, perm os.FileMode) error {
	_ = perm
	f.mu.Lock()
	defer f.mu.Unlock()
	f.mkdirAllLocked(name)
	return nil
}

// Stat implements FS.
func (f *MemoryFS) Stat(name string) (FileInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	node, _, err := f.resolveLocked(name)
	if err != nil {
		return nil, err
	}
	if node.dir {
		return memoryFileInfo{name: node.name, mode: os.ModeDir | 0o755, modTime: time.Now()}, nil
	}
	node.file.mu.Lock()
	size := int64(len(node.file.data))
	node.file.mu.Unlock()
	return memoryFileInfo{name: node.name, size: size, mode: 0o644, modTime: time.Now()}, nil
}

// ReadDir implements FS.
func (f *MemoryFS) ReadDir(name string) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	node, _, err := f.resolveLocked(name)
	if err != nil {
		return nil, err
	}
	if !node.dir {
		return nil, &os.PathError{Op: "readdir", Path: name, Err: os.ErrInvalid}
	}
	names := make([]string, 0, len(node.children))
	for name := range node.children {
		names = append(names, name)
	}
	sort.Strings(names)
	return names, nil
}

// SyncDir implements FS.
func (f *MemoryFS) SyncDir(name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	node, _, err := f.resolveLocked(name)
	if err != nil {
		return err
	}
	if !node.dir {
		return &os.PathError{Op: "syncdir", Path: name, Err: os.ErrInvalid}
	}
	node.durable = cloneNodeMap(node.children)
	return nil
}

func (f *MemoryFS) parentAndBaseLocked(name string) (*memNode, string, error) {
	parts := splitPath(name)
	if len(parts) == 0 {
		return nil, "", &os.PathError{Op: "path", Path: name, Err: os.ErrInvalid}
	}
	parent := f.root
	for _, p := range parts[:len(parts)-1] {
		next, ok := parent.children[p]
		if !ok {
			return nil, "", &os.PathError{Op: "path", Path: name, Err: fs.ErrNotExist}
		}
		if !next.dir {
			return nil, "", &os.PathError{Op: "path", Path: name, Err: syscall.ENOTDIR}
		}
		parent = next
	}
	return parent, parts[len(parts)-1], nil
}

// Read implements File.
func (h *MemoryFileHandle) Read(p []byte) (int, error) {
	h.file.mu.Lock()
	defer h.file.mu.Unlock()
	if h.pos >= int64(len(h.file.data)) {
		return 0, io.EOF
	}
	n := copy(p, h.file.data[h.pos:])
	h.pos += int64(n)
	return n, nil
}

// Write implements File.
func (h *MemoryFileHandle) Write(p []byte) (int, error) {
	h.file.mu.Lock()
	defer h.file.mu.Unlock()
	if h.flag&os.O_APPEND != 0 {
		h.pos = int64(len(h.file.data))
	}
	if h.pos < 0 {
		h.pos = 0
	}
	end := int(h.pos) + len(p)
	if end > len(h.file.data) {
		h.file.data = append(h.file.data, make([]byte, end-len(h.file.data))...)
	}
	copy(h.file.data[h.pos:end], p)
	h.pos = int64(end)
	return len(p), nil
}

// Sync implements File.
func (h *MemoryFileHandle) Sync() error {
	h.file.mu.Lock()
	h.file.synced = len(h.file.data)
	h.file.mu.Unlock()
	return nil
}

// Truncate implements File.
func (h *MemoryFileHandle) Truncate(size int64) error {
	if size < 0 {
		return &os.PathError{Op: "truncate", Path: h.file.name, Err: os.ErrInvalid}
	}
	h.file.mu.Lock()
	defer h.file.mu.Unlock()
	if size <= int64(len(h.file.data)) {
		h.file.data = h.file.data[:size]
		if h.file.synced > int(size) {
			h.file.synced = int(size)
		}
	} else {
		h.file.data = append(h.file.data, make([]byte, size-int64(len(h.file.data)))...)
	}
	if h.pos > size {
		h.pos = size
	}
	return nil
}

// Stat implements File.
func (h *MemoryFileHandle) Stat() (FileInfo, error) {
	h.file.mu.Lock()
	size := int64(len(h.file.data))
	h.file.mu.Unlock()
	return memoryFileInfo{name: baseName(h.file.name), size: size, mode: 0o644, modTime: time.Now()}, nil
}

// Close implements File.
func (h *MemoryFileHandle) Close() error {
	h.fs.mu.Lock()
	delete(h.fs.openHandles, h)
	h.closed = true
	h.fs.mu.Unlock()
	return nil
}
