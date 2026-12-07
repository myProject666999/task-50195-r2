package lsmkv

import (
	"bytes"
	"container/heap"
)

// IteratorOptions configures a byte-order iterator. The range is left-closed
// and right-open: [Start, End). A nil bound means unbounded on that side.
type IteratorOptions struct {
	Start []byte
	End   []byte
}

// IteratorOption mutates IteratorOptions.
type IteratorOption func(*IteratorOptions)

// WithStart sets the inclusive lower bound.
func WithStart(start []byte) IteratorOption {
	return func(o *IteratorOptions) { o.Start = cloneBytes(start) }
}

// WithEnd sets the exclusive upper bound.
func WithEnd(end []byte) IteratorOption {
	return func(o *IteratorOptions) { o.End = cloneBytes(end) }
}

// WithRange sets both bounds. End is exclusive.
func WithRange(start, end []byte) IteratorOption {
	return func(o *IteratorOptions) {
		o.Start = cloneBytes(start)
		o.End = cloneBytes(end)
	}
}

func resolveIteratorOptions(opts []IteratorOption) IteratorOptions {
	var out IteratorOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&out)
		}
	}
	return out
}

type sliceCursor struct {
	entries []MVCCEntry
	pos     int
	current MVCCEntry
	has     bool
}

func newSliceCursor(entries []MVCCEntry, seekKey []byte) *sliceCursor {
	c := &sliceCursor{entries: entries}
	c.Seek(seekKey)
	return c
}

// Seek positions the cursor at the first entry whose key is >= key.
func (c *sliceCursor) Seek(key []byte) {
	if key == nil {
		c.pos = 0
	} else {
		c.pos = sortSearchEntries(c.entries, key)
	}
	c.has = false
}

func (c *sliceCursor) Next() bool {
	if c.pos >= len(c.entries) {
		c.has = false
		return false
	}
	c.current = c.entries[c.pos]
	c.pos++
	c.has = true
	return true
}

func (c *sliceCursor) Entry() MVCCEntry { return c.current }

func sortSearchEntries(entries []MVCCEntry, key []byte) int {
	lo, hi := 0, len(entries)
	for lo < hi {
		mid := (lo + hi) / 2
		if bytes.Compare(entries[mid].Key, key) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

type heapItem struct {
	entry MVCCEntry
	src   int
}

type mergeHeap struct {
	items   []heapItem
	cursors []*sliceCursor
}

func (h mergeHeap) Len() int { return len(h.items) }
func (h mergeHeap) Less(i, j int) bool {
	c := compareKeys(h.items[i].entry.Key, h.items[j].entry.Key)
	if c != 0 {
		return c < 0
	}
	// Newer sequence first for equal keys.
	return h.items[i].entry.Seq > h.items[j].entry.Seq
}
func (h mergeHeap) Swap(i, j int) { h.items[i], h.items[j] = h.items[j], h.items[i] }

func (h *mergeHeap) Push(x any) { h.items = append(h.items, x.(heapItem)) }
func (h *mergeHeap) Pop() any {
	old := h.items
	n := len(old)
	it := old[n-1]
	h.items = old[:n-1]
	return it
}

// Iterator is a fixed read-view iterator over visible key/value pairs in
// lexicographic byte order. Deleted keys are omitted.
type Iterator struct {
	view    *ReadView
	opts    IteratorOptions
	sources []*sliceCursor
	heap    mergeHeap
	cur     MVCCEntry
	valid   bool
	closed  bool
	err     error
}

func newIterator(view *ReadView, opts []IteratorOption) (*Iterator, error) {
	o := resolveIteratorOptions(opts)
	it := &Iterator{view: view, opts: o}

	// MemTables contribute a sorted copy; Table entries are immutable and
	// are referenced directly.
	for _, mt := range view.mems {
		entries := mt.sortedEntries()
		it.sources = append(it.sources, newSliceCursor(entries, o.Start))
	}
	for _, t := range view.version.tables {
		it.sources = append(it.sources, newSliceCursor(t.entries, o.Start))
	}
	it.heap.cursors = it.sources
	heap.Init(&it.heap)
	for i, c := range it.sources {
		if c.Next() {
			heap.Push(&it.heap, heapItem{entry: c.Entry(), src: i})
		}
	}
	it.nextOutput()
	return it, nil
}

// Valid reports whether the current position is usable.
func (it *Iterator) Valid() bool { return it.valid }

// Key returns the current key. The returned slice is owned by the engine and
// remains valid until the next Next/Seek or Close.
func (it *Iterator) Key() []byte { return it.cur.Key }

// Value returns the current value. The returned slice remains valid until the
// next Next/Seek or Close.
func (it *Iterator) Value() []byte { return it.cur.Value }

// Error returns any iterator error. The current in-memory/SST implementation
// has no asynchronous iteration failures.
func (it *Iterator) Error() error { return it.err }

// Next advances to the next visible key.
func (it *Iterator) Next() {
	if it.closed || !it.valid {
		it.valid = false
		return
	}
	it.drainKey(it.cur.Key)
	it.nextOutput()
}

// Seek positions at the first visible key >= target and within [Start,End).
func (it *Iterator) Seek(target []byte) bool {
	if it.closed {
		return false
	}
	seekKey := target
	if it.opts.Start != nil && compareKeys(seekKey, it.opts.Start) < 0 {
		seekKey = it.opts.Start
	}
	it.heap.items = nil
	heap.Init(&it.heap)
	for i, c := range it.sources {
		c.Seek(seekKey)
		if c.Next() {
			heap.Push(&it.heap, heapItem{entry: c.Entry(), src: i})
		}
	}
	it.nextOutput()
	return it.valid
}

// Close releases the fixed read view and any pinned SST versions.
func (it *Iterator) Close() error {
	if it.closed {
		return nil
	}
	it.closed = true
	it.valid = false
	it.view.release()
	return nil
}

func (it *Iterator) popAndAdvanceTop() {
	item := heap.Pop(&it.heap).(heapItem)
	c := it.sources[item.src]
	if c.Next() {
		heap.Push(&it.heap, heapItem{entry: c.Entry(), src: item.src})
	}
}

func (it *Iterator) drainKey(key []byte) {
	for it.heap.Len() > 0 && compareKeys(it.heap.items[0].entry.Key, key) == 0 {
		it.popAndAdvanceTop()
	}
}

func (it *Iterator) nextOutput() {
	it.valid = false
	for it.heap.Len() > 0 {
		top := it.heap.items[0]
		key := top.entry.Key
		if it.opts.End != nil && compareKeys(key, it.opts.End) >= 0 {
			it.heap.items = nil
			return
		}
		if top.entry.Seq > it.view.seq {
			it.popAndAdvanceTop()
			continue
		}
		if top.entry.Kind == KindDelete {
			// The newest visible version of this key is a tombstone. Consume
			// every version of the key from all sources.
			it.drainKey(key)
			continue
		}
		it.cur = top.entry
		it.valid = true
		return
	}
}
