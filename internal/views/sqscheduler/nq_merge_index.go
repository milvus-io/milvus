package sqscheduler

import "sort"

type signatureBucket struct {
	first, last *stageRequest
	collision   *signatureBucket
}

type nqMembership struct {
	bucket       *signatureBucket
	prev, next   *stageRequest
	pendingReads int
}

// nqMergeIndex borrows Groups while they have merge-eligible pending reads.
// All mutations and visits are serialized by the owning pending queue.
type nqMergeIndex map[uint64]*signatureBucket

func (idx nqMergeIndex) add(r *stageRequest) {
	s := r.search
	if s == nil || s.pendingReads == 0 {
		return
	}
	b := idx[s.compat.hash]
	for ; b != nil; b = b.collision {
		first := b.first.search
		if first.compat.equal(s.compat) {
			break
		}
	}
	if b == nil {
		b = &signatureBucket{collision: idx[s.compat.hash]}
		idx[s.compat.hash] = b
	}
	s.bucket, s.prev = b, b.last
	if b.last == nil {
		b.first = r
	} else {
		b.last.search.next = r
	}
	b.last = r
}

func (idx nqMergeIndex) remove(r *stageRequest) {
	s := r.search
	b := s.bucket
	if s.prev == nil {
		b.first = s.next
	} else {
		s.prev.search.next = s.next
	}
	if s.next == nil {
		b.last = s.prev
	} else {
		s.next.search.prev = s.prev
	}
	s.bucket, s.prev, s.next = nil, nil, nil
	if b.first != nil {
		return
	}
	if idx[s.compat.hash] == b {
		if b.collision == nil {
			delete(idx, s.compat.hash)
		} else {
			idx[s.compat.hash] = b.collision
		}
		return
	}
	for p := idx[s.compat.hash]; ; p = p.collision {
		if p.collision == b {
			p.collision = b.collision
			return
		}
	}
}

// visitMatches can unlink the current candidate through visit. It emits its
// local ordinal, which can differ from the primary's after segment pruning.
func (idx nqMergeIndex) visitMatches(head *stageTask, limit int, visit func(*stageTask) bool) int {
	s := head.request.search
	if s == nil || s.bucket == nil {
		return 0
	}
	read := s.reads.Segments[head.index]
	if read.ReadIdentity == nil {
		return 0
	}
	id := read.Segment.ID()
	visited := 0
	for r := s.bucket.first; r != nil && visited < limit; {
		next := r.search.next
		if r != head.request {
			visited++
			i := findSegment(r.search.reads.Segments, head.index, id)
			if i >= 0 && r.entries[i].queued && r.search.reads.Segments[i].ReadIdentity == read.ReadIdentity && !visit(r.entries[i]) {
				return visited
			}
		}
		r = next
	}
	return visited
}

// An indexed group has at least one read. Fully overlapping groups usually
// hit the same ordinal, and disjoint ID ranges need no binary search.
func findSegment(reads []PinnedSegment, hint int, id int64) int {
	if hint < len(reads) && reads[hint].Segment.ID() == id {
		return hint
	}
	if id < reads[0].Segment.ID() || id > reads[len(reads)-1].Segment.ID() {
		return -1
	}
	i := sort.Search(len(reads), func(i int) bool { return reads[i].Segment.ID() >= id })
	if reads[i].Segment.ID() != id {
		return -1
	}
	return i
}
