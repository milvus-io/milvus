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

package parquet

import (
	"context"
	"math"
	"runtime"
	"sort"
	"sync"

	"github.com/apache/arrow/go/v17/parquet/file"
	"golang.org/x/sync/errgroup"

	"github.com/milvus-io/milvus/internal/util/importutilv2/common"
)

type chunkRange struct {
	start, end int64
}

type readRound struct {
	start, end int // projected chunks in [start, end)
	bytes      int64
}

type chunkWindow struct {
	mu     sync.Mutex
	offset int64
	data   []byte
}

// All projected columns advance together at row-group boundaries. Only the
// current round owns buffers, even when the decoder alternates between columns.
type roundRangeReaderAt struct {
	*common.SizingReaderAt
	ctx    context.Context
	budget int64
	ranges []chunkRange
	rounds []readRound

	mu          sync.Mutex
	activeRound int
	windows     []chunkWindow
}

func (r *roundRangeReaderAt) setParquetReader(pr *file.Reader, budget int64, leaves map[int]bool) []int64 {
	if budget <= 0 || len(leaves) == 0 {
		return nil
	}
	var ranges []chunkRange
	var rounds []readRound
	var rows []int64
	for i := 0; i < pr.NumRowGroups(); i++ {
		group := pr.MetaData().RowGroup(i)
		start := len(ranges)
		for c := range leaves {
			if c < 0 || c >= group.NumColumns() {
				return nil
			}
			col, err := group.ColumnChunk(c)
			if err != nil {
				return nil
			}
			off := col.DataPageOffset()
			if dict := col.DictionaryPageOffset(); col.HasDictionaryPage() && dict > 0 && dict < off {
				off = dict
			}
			size := col.TotalCompressedSize()
			if off < 0 || size <= 0 || size > r.FileSize()-off {
				return nil
			}
			ranges = append(ranges, chunkRange{off, off + size})
		}
		chunks := ranges[start:]
		sort.Slice(chunks, func(a, b int) bool { return chunks[a].start < chunks[b].start })
		var size int64
		for j := start; j < len(ranges); j++ {
			// Invalid or overlapping ranges cannot be served by offset lookup.
			if j > 0 && ranges[j].start < ranges[j-1].end {
				return nil
			}
			size += ranges[j].end - ranges[j].start
		}
		if len(rounds) == 0 || size > budget-rounds[len(rounds)-1].bytes {
			rounds = append(rounds, readRound{start: start})
			rows = append(rows, 0)
		}
		last := len(rounds) - 1
		if group.NumRows() < 0 || group.NumRows() > math.MaxInt64-rows[last] {
			return nil
		}
		rows[last] += group.NumRows()
		rounds[last].end = len(ranges)
		rounds[last].bytes += size
	}
	r.budget, r.ranges, r.rounds = budget, ranges, rounds
	return rows
}

func (r *roundRangeReaderAt) ReadAt(p []byte, off int64) (int, error) {
	var n int
	for n < len(p) {
		idx := sort.Search(len(r.ranges), func(i int) bool { return r.ranges[i].end > off })
		if idx == len(r.ranges) || off < r.ranges[idx].start {
			more, err := r.SizingReaderAt.ReadAt(p[n:], off)
			return n + more, err
		}
		round := sort.Search(len(r.rounds), func(i int) bool { return r.rounds[i].end > idx })
		buf, err := r.readChunk(round, idx, off, int64(len(p)-n))
		if err != nil {
			return n, err
		}
		copied := copy(p[n:], buf)
		n += copied
		off += int64(copied)
	}
	return n, nil
}

// Publish one set of windows per round. A late read must not evict the
// current round, and a refill only updates the window it started with.
func (r *roundRangeReaderAt) roundWindows(round int) ([]chunkWindow, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if round < r.activeRound {
		return nil, nil
	}
	if r.windows == nil || round != r.activeRound {
		bounds := r.rounds[round]
		r.windows = nil
		windows := make([]chunkWindow, bounds.end-bounds.start)
		if bounds.bytes <= r.budget {
			if err := r.prefetch(bounds, windows); err != nil {
				return nil, err
			}
		}
		r.activeRound, r.windows = round, windows
	}
	return r.windows, nil
}

func (r *roundRangeReaderAt) readChunk(round, idx int, off, length int64) ([]byte, error) {
	chunk := r.ranges[idx]
	length = min(length, chunk.end-off)
	windows, err := r.roundWindows(round)
	if err != nil {
		return nil, err
	}
	if windows == nil {
		return r.ReadRange(r.ctx, off, length)
	}

	// Serialize refills of the same column without blocking other columns on I/O.
	window := &windows[idx-r.rounds[round].start]
	window.mu.Lock()
	defer window.mu.Unlock()
	if delta := off - window.offset; delta >= 0 && delta < int64(len(window.data)) {
		return window.data[delta:], nil
	}
	// A row group larger than the round has one sliding window per projected
	// column. Large decoder requests can go straight to the requested range.
	window.data = nil
	share := r.budget / int64(len(windows))
	if length >= share {
		return r.ReadRange(r.ctx, off, length)
	}
	data, err := r.ReadRange(r.ctx, off, min(share, chunk.end-off))
	if err != nil {
		return nil, err
	}
	window.offset, window.data = off, data
	return data, nil
}

type readSpan struct {
	startOffset int64
	endOffset   int64
	firstSlot   int
	lastSlot    int
}

// coalesceRoundSpans merges physically contiguous column chunks within a round
// up to maxSpanBytes per S3 Range-GET so narrow columns avoid per-column
// request amplification while preserving parallel downloads on large rounds.
func coalesceRoundSpans(ranges []chunkRange, maxSpanBytes int64) []readSpan {
	if len(ranges) == 0 {
		return nil
	}
	spans := make([]readSpan, 0, len(ranges))
	cur := readSpan{
		startOffset: ranges[0].start,
		endOffset:   ranges[0].end,
		firstSlot:   0,
		lastSlot:    0,
	}
	for i := 1; i < len(ranges); i++ {
		chunk := ranges[i]
		if chunk.start == cur.endOffset && (maxSpanBytes <= 0 || chunk.end-cur.startOffset <= maxSpanBytes) {
			cur.endOffset = chunk.end
			cur.lastSlot = i
			continue
		}
		spans = append(spans, cur)
		cur = readSpan{
			startOffset: chunk.start,
			endOffset:   chunk.end,
			firstSlot:   i,
			lastSlot:    i,
		}
	}
	spans = append(spans, cur)
	return spans
}

func (r *roundRangeReaderAt) prefetch(bounds readRound, windows []chunkWindow) error {
	ranges := r.ranges[bounds.start:bounds.end]
	workers := max(1, runtime.GOMAXPROCS(0))
	maxSpanBytes := 1 + (bounds.bytes-1)/int64(workers)
	g, ctx := errgroup.WithContext(r.ctx)
	g.SetLimit(workers)
	for _, span := range coalesceRoundSpans(ranges, maxSpanBytes) {
		g.Go(func() error {
			data, err := r.ReadRange(ctx, span.startOffset, span.endOffset-span.startOffset)
			if err != nil {
				return err
			}
			for i := span.firstSlot; i <= span.lastSlot; i++ {
				chunk := ranges[i]
				windows[i] = chunkWindow{
					offset: chunk.start,
					data:   data[chunk.start-span.startOffset : chunk.end-span.startOffset],
				}
			}
			return nil
		})
	}
	return g.Wait()
}

func (r *roundRangeReaderAt) Close() error {
	r.mu.Lock()
	r.windows = nil
	r.mu.Unlock()
	return nil
}
