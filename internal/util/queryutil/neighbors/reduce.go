// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package neighbors

import (
	"container/heap"
	"errors"
	"slices"
)

var (
	ErrLimit   = errors.New("context retrieval limit exceeded")
	ErrInvalid = errors.New("invalid context retrieval input")
)

// Limits are inclusive. MaxCandidates counts rows across all shard replies,
// including duplicates. Zero is a hard limit, not a request for defaults.
type Limits struct {
	MaxAnchors, MaxPerSide, MaxOccurrences, MaxCandidates, MaxBytes int
}

// CheckRequest can be called before issuing any shard reads.
func (l Limits) CheckRequest(n, before, after int) error {
	if min(n, before, after, l.MaxAnchors, l.MaxPerSide, l.MaxOccurrences, l.MaxCandidates, l.MaxBytes) < 0 {
		return ErrInvalid
	}
	if n > l.MaxAnchors || max(before, after) > l.MaxPerSide {
		return ErrLimit
	}
	if n > 0 {
		budget := l.MaxOccurrences / n
		if before > budget || after > budget-before {
			return ErrLimit
		}
	}
	return nil
}

// Candidate carries internal ordering and grouping data separately from the
// projected value. Group must encode the full logical partition without collisions.
type Candidate[ID comparable, T any] struct {
	ID    ID
	Group string
	Key   T
}

// Partial contains the local top K on each side, nearest first.
// Each shard must resolve versions and apply visibility before truncating.
type Partial[ID comparable, T any] struct {
	Before, After []Candidate[ID, T]
}

// Source contains one resolved anchor and all its shard responses.
// An absent map entry represents a missing or invisible anchor.
type Source[ID comparable, T any] struct {
	Anchor Candidate[ID, T]
	Shards []Partial[ID, T]
}

// Slot indexes rows in Result.Rows in the caller's declared sort order.
type Slot[ID comparable] struct {
	ID            ID
	Found         bool
	Before, After []int
}

// Result stores each selected primary key once. A projection layer can fetch
// its fields once at the pinned snapshot without exposing internal sort keys.
type Result[ID comparable] struct {
	Rows  []ID
	Slots []Slot[ID]
}

// Reduce merges scoped candidates from one snapshot. Compare must implement
// the full order including PK. Repeated keys must represent the same visible
// entity. Measure returns the encoded size of the complete projected response,
// including envelope and slot metadata. Never return a partial result on error.
func Reduce[ID comparable, T any](ids []ID, sources map[ID]Source[ID, T], before, after int, limits Limits,
	compare func(a, b Candidate[ID, T]) int, measure func(Result[ID]) (int, error)) (*Result[ID], error) {
	if err := limits.CheckRequest(len(ids), before, after); err != nil {
		return nil, err
	}
	if compare == nil || measure == nil {
		return nil, ErrInvalid
	}
	result := Result[ID]{Slots: make([]Slot[ID], len(ids))}
	positions := make(map[ID]int)
	for i, id := range ids {
		result.Slots[i].ID = id
		if _, seen := positions[id]; !seen {
			positions[id] = i
		}
	}
	remaining := limits.MaxCandidates
	for id, src := range sources {
		if _, ok := positions[id]; !ok || src.Anchor.ID != id {
			return nil, ErrInvalid
		}
		for _, part := range src.Shards {
			for _, rows := range [][]Candidate[ID, T]{part.Before, part.After} {
				if len(rows) > remaining {
					return nil, ErrLimit
				}
				remaining -= len(rows)
			}
		}
	}
	index := make(map[ID]int)
	for i, id := range ids {
		slot := &result.Slots[i]
		if first := positions[id]; first != i {
			original := result.Slots[first]
			slot.Found = original.Found
			slot.Before = slices.Clone(original.Before)
			slot.After = slices.Clone(original.After)
			continue
		}
		src, ok := sources[id]
		if !ok {
			continue
		}
		slot.Found = true
		for _, previous := range []bool{true, false} {
			k := after
			if previous {
				k = before
			}
			keys, err := src.mergeSide(k, previous, compare)
			if err != nil {
				return nil, err
			}
			refs := make([]int, len(keys))
			for j, key := range keys {
				pos, ok := index[key.ID]
				if !ok {
					pos = len(result.Rows)
					index[key.ID] = pos
					result.Rows = append(result.Rows, key.ID)
				}
				refs[j] = pos
			}
			if previous {
				slot.Before = refs
			} else {
				slot.After = refs
			}
		}
	}
	size, err := measure(result)
	if err != nil {
		return nil, err
	}
	if size < 0 {
		return nil, ErrInvalid
	}
	if size > limits.MaxBytes {
		return nil, ErrLimit
	}
	return &result, nil
}

func (src Source[ID, T]) mergeSide(k int, previous bool, compare func(a, b Candidate[ID, T]) int) ([]Candidate[ID, T], error) {
	q := runs[Candidate[ID, T]]{compare: compare, previous: previous}
	for _, part := range src.Shards {
		rows := part.After
		if previous {
			rows = part.Before
		}
		if len(rows) > k {
			return nil, ErrInvalid
		}
		prev := src.Anchor
		for _, row := range rows {
			if row.Group != src.Anchor.Group || row.ID == src.Anchor.ID || !q.nearer(prev, row) {
				return nil, ErrInvalid
			}
			prev = row
		}
		if len(rows) > 0 {
			q.rows = append(q.rows, rows)
		}
	}
	return q.take(k), nil
}

// runs keeps only the head of each nonempty shard run in the heap.
type runs[T any] struct {
	rows     [][]T
	compare  func(T, T) int
	previous bool
}

func (q runs[T]) nearer(a, b T) bool {
	if q.previous {
		return q.compare(a, b) > 0
	}
	return q.compare(a, b) < 0
}

func (q runs[T]) Len() int           { return len(q.rows) }
func (q runs[T]) Less(i, j int) bool { return q.nearer(q.rows[i][0], q.rows[j][0]) }
func (q runs[T]) Swap(i, j int)      { q.rows[i], q.rows[j] = q.rows[j], q.rows[i] }
func (q *runs[T]) Push(x any)        { q.rows = append(q.rows, x.([]T)) }
func (q *runs[T]) Pop() any {
	n := len(q.rows) - 1
	last := q.rows[n]
	q.rows[n] = nil
	q.rows = q.rows[:n]
	return last
}

func (q *runs[T]) take(k int) []T {
	heap.Init(q)
	var out []T
	for q.Len() > 0 && len(out) < k {
		head := q.rows[0][0]
		if len(out) == 0 || q.compare(out[len(out)-1], head) != 0 {
			out = append(out, head)
		}
		if len(q.rows[0]) == 1 {
			heap.Pop(q)
		} else {
			q.rows[0] = q.rows[0][1:]
			heap.Fix(q, 0)
		}
	}
	if q.previous {
		slices.Reverse(out)
	}
	return out
}
