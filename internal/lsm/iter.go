package lsm

import "container/heap"

// recordIter is a streaming cursor over sorted records (Key ASC, ModRevision DESC).
type recordIter interface {
	Valid() bool
	Record() Record
	Next() bool
	Err() error
}

// sliceIter adapts a pre-sorted []Record slice (e.g. MemTable snapshot) to recordIter.
type sliceIter struct {
	recs []Record
	pos  int
}

func newSliceIter(recs []Record) *sliceIter {
	return &sliceIter{recs: recs, pos: 0}
}

func (s *sliceIter) Valid() bool    { return s.pos < len(s.recs) }
func (s *sliceIter) Record() Record { return s.recs[s.pos] }
func (s *sliceIter) Err() error     { return nil }
func (s *sliceIter) Next() bool {
	s.pos++
	return s.pos < len(s.recs)
}

type mergeHeapItem struct {
	iter recordIter
	rec  Record
}

type mergeHeap []mergeHeapItem

func (h mergeHeap) Len() int { return len(h) }
func (h mergeHeap) Less(i, j int) bool {
	if h[i].rec.Key != h[j].rec.Key {
		return h[i].rec.Key < h[j].rec.Key
	}
	return h[i].rec.ModRevision > h[j].rec.ModRevision
}
func (h mergeHeap) Swap(i, j int)       { h[i], h[j] = h[j], h[i] }
func (h *mergeHeap) Push(x any)         { *h = append(*h, x.(mergeHeapItem)) }
func (h *mergeHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

// mergeIter performs a streaming O(K) k-way merge across multiple sorted recordIters
// in strict (Key ASC, ModRevision DESC) order without loading all records into RAM.
type mergeIter struct {
	h   mergeHeap
	err error
}

func newMergeIter(iters ...recordIter) *mergeIter {
	m := &mergeIter{h: make(mergeHeap, 0, len(iters))}
	for _, it := range iters {
		if it == nil {
			continue
		}
		if err := it.Err(); err != nil && m.err == nil {
			m.err = err
			continue
		}
		if it.Valid() {
			m.h = append(m.h, mergeHeapItem{iter: it, rec: it.Record()})
		}
	}
	heap.Init(&m.h)
	return m
}

func (m *mergeIter) Next() (Record, bool, error) {
	if m.err != nil {
		return Record{}, false, m.err
	}
	if len(m.h) == 0 {
		return Record{}, false, nil
	}
	top := heap.Pop(&m.h).(mergeHeapItem)
	rec := top.rec
	if top.iter.Next() && top.iter.Valid() {
		heap.Push(&m.h, mergeHeapItem{iter: top.iter, rec: top.iter.Record()})
	} else if err := top.iter.Err(); err != nil {
		m.err = err
		return Record{}, false, err
	}
	return rec, true, nil
}
