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

package engine

import (
	"context"
	"slices"
	"sort"

	"github.com/milvus-io/milvus/internal/pkindex/codec"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
)

func (e *Engine) Write(ctx context.Context, muts []Mutation) error {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed {
		return errClosed
	}
	// RLock keeps e.active the active generation for the whole call, so the
	// batch and its bytes both go to the generation that took it
	return e.active.write(muts)
}

func (e *Engine) MultiGet(ctx context.Context, keys [][]byte) ([][]byte, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed {
		return nil, errClosed
	}
	e.commitMu.RLock()
	defer e.commitMu.RUnlock()

	out := make([][]byte, len(keys))
	if len(keys) == 0 {
		return out, nil
	}

	hasCommitted := len(e.committedRuns) > 0
	var pending []int
	if hasCommitted {
		pending = make([]int, 0, len(keys))
	}

	// Phase 1: check active generation then frozen generations newest-first.
	// Any hit (including a tombstone) resolves the key and masks older layers.
	for i, key := range keys {
		v, found, err := e.lookupGenerations(key)
		if err != nil {
			return nil, err
		}
		if found {
			out[i] = v
			continue
		}
		if hasCommitted {
			pending = append(pending, i)
		}
	}
	if len(pending) == 0 {
		return out, nil
	}

	// Phase 2: sort unresolved key indices in ascending key order without
	// mutating the caller's keys slice.
	if len(pending) > 1 {
		slices.SortFunc(pending, func(a, b int) int {
			return sst.Comparer.Compare(keys[a], keys[b])
		})
	}

	// Phase 3: walk committed runs newest-first. Each table is probed at most
	// once per MultiGet call with a single reused sstable iterator over the
	// contiguous sorted sub-slice of pending keys falling in its range.
	for _, run := range e.committedRuns {
		var (
			resolved bool
			err      error
		)
		if len(run) == 1 {
			resolved, err = probeSingleTable(run[0], keys, pending, out)
		} else {
			resolved, err = probeSortedRun(run, keys, pending, out)
		}
		if err != nil {
			return nil, err
		}
		if resolved {
			pending = compactPending(pending)
			if len(pending) == 0 {
				break
			}
		}
	}
	return out, nil
}

// lookupGenerations resolves one key across active and frozen generations,
// newest first. A tombstone returns (nil, true, nil) and masks older layers.
func (e *Engine) lookupGenerations(key []byte) ([]byte, bool, error) {
	if v, found, err := e.active.get(key); err != nil || found {
		return v, found, err
	}
	for _, g := range e.frozen {
		if v, found, err := g.get(key); err != nil || found {
			return v, found, err
		}
	}
	return nil, false, nil
}

// probeSingleTable probes one committed table for the subset of sorted pending
// keys falling within [cr.info.MinKey, cr.info.MaxKey]. Bounds are compared as
// bytes even when nil: the largest key of a non-empty table with a nil or empty
// MaxKey is the empty key, and proto3 bytes carry an empty key as nil.
func probeSingleTable(cr installedTable, keys [][]byte, pending []int, out [][]byte) (bool, error) {
	if sst.Comparer.Compare(cr.info.MinKey, cr.info.MaxKey) > 0 {
		return false, nil
	}
	lo := sort.Search(len(pending), func(i int) bool {
		return sst.Comparer.Compare(keys[pending[i]], cr.info.MinKey) >= 0
	})
	if lo == len(pending) {
		return false, nil
	}
	hi := lo + sort.Search(len(pending)-lo, func(i int) bool {
		return sst.Comparer.Compare(keys[pending[lo+i]], cr.info.MaxKey) > 0
	})
	if lo == hi {
		return false, nil
	}
	return probeTable(cr, keys, pending[lo:hi], out)
}

// probeSortedRun probes a non-overlapping ascending run of committed tables for
// sorted pending keys. Binary search locates the unique candidate table for
// each key and groups all keys hitting the same table onto one reused iterator.
func probeSortedRun(run []installedTable, keys [][]byte, pending []int, out [][]byte) (bool, error) {
	resolved := false
	ti := 0
	pi := 0
	for pi < len(pending) && ti < len(run) {
		ti += sort.Search(len(run)-ti, func(j int) bool {
			return sst.Comparer.Compare(run[ti+j].info.MaxKey, keys[pending[pi]]) >= 0
		})
		if ti == len(run) {
			break
		}
		cr := run[ti]
		if sst.Comparer.Compare(keys[pending[pi]], cr.info.MinKey) < 0 {
			pi += sort.Search(len(pending)-pi, func(j int) bool {
				return sst.Comparer.Compare(keys[pending[pi+j]], cr.info.MinKey) >= 0
			})
			continue
		}
		end := pi + 1 + sort.Search(len(pending)-(pi+1), func(j int) bool {
			return sst.Comparer.Compare(keys[pending[pi+1+j]], cr.info.MaxKey) > 0
		})
		hit, err := probeTable(cr, keys, pending[pi:end], out)
		if err != nil {
			return false, err
		}
		if hit {
			resolved = true
		}
		pi = end
		ti++
	}
	return resolved, nil
}

// probeTable probes cr for all keys referenced by sorted slice, reusing a
// single sstable iterator. Resolved entries are recorded in out and marked -1
// in slice so older layers skip them.
func probeTable(cr installedTable, keys [][]byte, slice []int, out [][]byte) (resolved bool, err error) {
	probe, err := cr.reader.NewPointProbe()
	if err != nil {
		return false, err
	}
	defer func() {
		if cerr := probe.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}()

	var (
		prevKey    []byte
		prevHasKey bool
		prevFound  bool
		prevVal    []byte
	)
	for j, idx := range slice {
		key := keys[idx]
		if prevHasKey && sst.Comparer.Compare(key, prevKey) == 0 {
			if prevFound {
				if prevVal != nil {
					out[idx] = append([]byte{}, prevVal...)
				}
				slice[j] = -1
				resolved = true
			}
			continue
		}
		v, ok, gerr := probe.GetSorted(key)
		if gerr != nil {
			return false, gerr
		}
		prevKey = key
		prevHasKey = true
		prevFound = ok
		if !ok {
			prevVal = nil
			continue
		}
		if codec.IsTombstone(v) {
			prevVal = nil
			out[idx] = nil
		} else {
			prevVal = v
			out[idx] = v
		}
		slice[j] = -1
		resolved = true
	}
	return resolved, nil
}

// compactPending removes resolved (-1) markers from pending in place while
// preserving ascending key order.
func compactPending(pending []int) []int {
	w := 0
	for _, idx := range pending {
		if idx >= 0 {
			pending[w] = idx
			w++
		}
	}
	return pending[:w]
}
