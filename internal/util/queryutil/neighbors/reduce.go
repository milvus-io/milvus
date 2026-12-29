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
	"slices"

	"github.com/cockroachdb/errors"
)

var (
	ErrLimit   = errors.New("context retrieval limit exceeded")
	ErrInvalid = errors.New("invalid context retrieval input")
)

// Native plan validation must agree with PlanProto.cpp.
const (
	MaxAnchors     = 100
	MaxPerSide     = 32
	MaxOccurrences = 4096
	MaxGroupFields = 3
)

// Limits are inclusive. MaxCandidates counts neighbor occurrences across distinct
// anchors before deduplicating shared rows. Zero is a hard limit, not a request for defaults.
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

// Sides contains neighbors in display order. A missing map key means an invisible anchor.
type Sides[ID comparable] struct{ Before, After []ID }

// AssembleRanges shares projected rows without changing the order of overlapping windows.
func AssembleRanges[ID comparable](ids []ID, byID map[ID]Sides[ID], limits Limits) (*Result[ID], error) {
	if err := limits.CheckRequest(len(ids), 0, 0); err != nil {
		return nil, err
	}
	occurrences := limits.MaxOccurrences
	out := &Result[ID]{Slots: make([]Slot[ID], len(ids))}
	index := make(map[ID]int)
	refs := func(rows []ID) []int {
		offsets := make([]int, len(rows))
		for i, id := range rows {
			pos, ok := index[id]
			if !ok {
				pos = len(out.Rows)
				index[id] = pos
				out.Rows = append(out.Rows, id)
			}
			offsets[i] = pos
		}
		return offsets
	}
	first := make(map[ID]int, len(ids))
	remaining := limits.MaxCandidates
	for i, id := range ids {
		w, found := byID[id]
		slot := &out.Slots[i]
		slot.ID, slot.Found = id, found
		if !found {
			continue
		}
		if len(w.Before) > limits.MaxPerSide || len(w.After) > limits.MaxPerSide || len(w.Before) > occurrences || len(w.After) > occurrences-len(w.Before) {
			return nil, ErrLimit
		}
		occurrences -= len(w.Before) + len(w.After)
		if j, ok := first[id]; ok {
			slot.Before = slices.Clone(out.Slots[j].Before)
			slot.After = slices.Clone(out.Slots[j].After)
			continue
		}
		first[id] = i
		remaining -= len(w.Before) + len(w.After)
		if remaining < 0 {
			return nil, ErrLimit
		}
		slot.Before = refs(w.Before)
		slot.After = refs(w.After)
	}
	return out, nil
}
