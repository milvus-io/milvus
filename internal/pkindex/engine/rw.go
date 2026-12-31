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
	"runtime"
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/pkindex/codec"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
)

const (
	// multiGetConcurrentMinTables is the minimum number of matched SSTs within
	// one non-overlapping sorted run before MultiGet fans out probeTable
	// concurrently.
	multiGetConcurrentMinTables = 2
	// multiGetConcurrentMinKeys is the minimum number of pending keys matched
	// across those SSTs before paying goroutine dispatch overhead. Keeping
	// small batches (<= 100 keys) on the sequential path avoids fan-out
	// overhead on fast warm-cache bloom misses while preserving full speedup
	// for medium/large batches.
	multiGetConcurrentMinKeys = 128
	// multiGetMaxConcurrency caps concurrent SST probes per MultiGet call so
	// large batches cannot cause unbounded goroutine fan-out.
	multiGetMaxConcurrency = 8
)

type tableProbeTask struct {
	cr    installedTable
	slice []int
}

func multiGetConcurrency(taskCount int) int {
	limit := runtime.GOMAXPROCS(0)
	if limit > multiGetMaxConcurrency {
		limit = multiGetMaxConcurrency
	}
	if limit < 1 {
		limit = 1
	}
	if taskCount < limit {
		return taskCount
	}
	return limit
}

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
	if err := ctx.Err(); err != nil {
		return nil, err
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
		if i&63 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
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
	// contiguous sorted sub-slice of pending keys falling in its range. Within
	// one non-overlapping sorted run, matched tables may be probed concurrently
	// with bounded parallelism while preserving strict newest-first order
	// across runs.
	for _, run := range e.committedRuns {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var (
			resolved bool
			err      error
		)
		if len(run) == 1 {
			resolved, err = probeSingleTable(ctx, run[0], keys, pending, out)
		} else {
			resolved, err = probeSortedRun(ctx, run, keys, pending, out)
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
func probeSingleTable(ctx context.Context, cr installedTable, keys [][]byte, pending []int, out [][]byte) (bool, error) {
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
	return probeTable(ctx, cr, keys, pending[lo:hi], out)
}

// probeSortedRun probes a non-overlapping ascending run of committed tables for
// sorted pending keys. Binary search locates the unique candidate table for
// each key and groups all keys hitting the same table onto one reused iterator.
// When enough tables and keys match, tables within the run are probed
// concurrently with bounded parallelism.
func probeSortedRun(ctx context.Context, run []installedTable, keys [][]byte, pending []int, out [][]byte) (bool, error) {
	if len(pending) < multiGetConcurrentMinKeys || len(run) < multiGetConcurrentMinTables {
		return probeSortedRunSeq(ctx, run, keys, pending, out)
	}

	var (
		taskBuf     [16]tableProbeTask
		tasks       = taskBuf[:0]
		matchedKeys int
		ti          = 0
		pi          = 0
	)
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
		tasks = append(tasks, tableProbeTask{cr: cr, slice: pending[pi:end]})
		matchedKeys += end - pi
		pi = end
		ti++
	}
	if len(tasks) == 0 {
		return false, nil
	}
	workers := 1
	if len(tasks) >= multiGetConcurrentMinTables && matchedKeys >= multiGetConcurrentMinKeys {
		workers = multiGetConcurrency(len(tasks))
	}
	if workers <= 1 {
		resolved := false
		for _, t := range tasks {
			hit, err := probeTable(ctx, t.cr, keys, t.slice, out)
			if err != nil {
				return false, err
			}
			if hit {
				resolved = true
			}
		}
		return resolved, nil
	}
	return probeTablesConcurrent(ctx, tasks, keys, out, workers)
}

func probeSortedRunSeq(ctx context.Context, run []installedTable, keys [][]byte, pending []int, out [][]byte) (bool, error) {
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
		hit, err := probeTable(ctx, cr, keys, pending[pi:end], out)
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

// probeTablesConcurrent dispatches disjoint tableProbeTasks across a bounded
// worker pool. Each task owns a distinct table and a disjoint sub-slice of
// pending (whose elements are unique indices into out), so workers write
// disjoint slots without locking.
func probeTablesConcurrent(ctx context.Context, tasks []tableProbeTask, keys [][]byte, out [][]byte, workers int) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		nextIdx  atomic.Int64
		resolved atomic.Bool
		errOnce  sync.Once
		firstErr error
	)
	recordErr := func(err error) {
		errOnce.Do(func() {
			firstErr = err
		})
		cancel()
	}

	worker := func() {
		for {
			if runCtx.Err() != nil {
				return
			}
			i := int(nextIdx.Add(1) - 1)
			if i >= len(tasks) {
				return
			}
			t := tasks[i]
			hit, err := probeTable(runCtx, t.cr, keys, t.slice, out)
			if err != nil {
				if !errors.Is(err, context.Canceled) || ctx.Err() != nil {
					recordErr(err)
				}
				return
			}
			if hit {
				resolved.Store(true)
			}
		}
	}

	var wg sync.WaitGroup
	wg.Add(workers - 1)
	for w := 0; w < workers-1; w++ {
		go func() {
			defer wg.Done()
			worker()
		}()
	}
	worker()
	wg.Wait()

	if firstErr != nil {
		return false, firstErr
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return resolved.Load(), nil
}

// probeTable probes cr for all keys referenced by sorted slice, reusing a
// single sstable iterator. Resolved entries are recorded in out and marked -1
// in slice so older layers skip them.
func probeTable(ctx context.Context, cr installedTable, keys [][]byte, slice []int, out [][]byte) (resolved bool, err error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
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
		if j > 0 && j&63 == 0 {
			if cerr := ctx.Err(); cerr != nil {
				return false, cerr
			}
		}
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
