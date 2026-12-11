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
	"io"
	"math"
	"runtime"
	"sync"

	"github.com/apache/arrow/go/v17/parquet/file"
	"github.com/cockroachdb/errors"
	"golang.org/x/sync/errgroup"

	"github.com/milvus-io/milvus/internal/storage"
)

type rgByteRange struct {
	start int64
	end   int64
}

type rgRoundBounds struct {
	start int
	end   int
}

// roundRangeReaderAt partitions a Parquet file's row groups into byte-bounded
// rounds (each round <= roundBudget bytes, with at least one row group). Each
// round fetches its row groups in parallel into memory, serves pqarrow's column
// reads from memory for that round, and releases them before the next round.
type roundRangeReaderAt struct {
	ctx  context.Context
	base storage.FileReader
	cm   storage.ChunkManager
	path string

	fileSize        int64
	effectiveBudget int64

	mu          sync.Mutex
	pos         int64
	ranges      []rgByteRange
	roundBounds []rgRoundBounds
	rgRound     []int
	roundBufs   [][]byte
	activeRound int
}

func newRoundRangeReaderAt(ctx context.Context, cm storage.ChunkManager, path string, base storage.FileReader) *roundRangeReaderAt {
	return &roundRangeReaderAt{ctx: ctx, cm: cm, path: path, base: base}
}

func (r *roundRangeReaderAt) setParquetReader(pr *file.Reader, budget int64) []int64 {
	n := pr.NumRowGroups()
	if n == 0 || budget <= 0 {
		return nil
	}
	ranges := make([]rgByteRange, n)
	for i := 0; i < n; i++ {
		s, e, ok := rowGroupByteRange(pr, i, r.fileSize)
		if !ok || (i > 0 && s < ranges[i-1].end) {
			// Binary search requires ordered, non-overlapping groups. Fall back to ReadAt.
			return nil
		}
		ranges[i] = rgByteRange{start: s, end: e}
	}
	roundBounds, rgRound := partitionRowGroupsByBudget(ranges, budget)
	roundRows := make([]int64, len(roundBounds))
	for i, round := range rgRound {
		rows := pr.MetaData().RowGroup(i).NumRows()
		if rows < 0 || rows > math.MaxInt64-roundRows[round] {
			return nil
		}
		roundRows[round] += rows
	}
	r.mu.Lock()
	r.effectiveBudget = budget
	r.ranges = ranges
	r.roundBounds = roundBounds
	r.rgRound = rgRound
	r.mu.Unlock()
	return roundRows
}

// partitionRowGroupsByBudget groups consecutive row groups into rounds whose
// byte size stays within budget, advancing at least one row group per round.
func partitionRowGroupsByBudget(ranges []rgByteRange, budget int64) ([]rgRoundBounds, []int) {
	rgRound := make([]int, len(ranges))
	var bounds []rgRoundBounds
	start := 0
	for start < len(ranges) {
		var roundBytes int64
		end := start
		for end < len(ranges) {
			rgBytes := ranges[end].end - ranges[end].start
			if end > start && rgBytes > budget-roundBytes {
				break
			}
			roundBytes += rgBytes
			rgRound[end] = len(bounds)
			end++
		}
		bounds = append(bounds, rgRoundBounds{start: start, end: end})
		start = end
	}
	return bounds, rgRound
}

func (r *roundRangeReaderAt) Read(p []byte) (int, error) {
	n, err := r.ReadAt(p, r.pos)
	r.pos += int64(n)
	return n, err
}

func (r *roundRangeReaderAt) Seek(offset int64, whence int) (int64, error) {
	var next int64
	switch whence {
	case io.SeekStart:
		next = offset
	case io.SeekCurrent:
		next = r.pos + offset
	case io.SeekEnd:
		next, err := r.base.Seek(offset, io.SeekEnd)
		if err != nil {
			return 0, err
		}
		// Arrow seeks to the end before reading the footer via ReadAt. Some
		// object readers only populate Size after a sequential read.
		r.fileSize = next - offset
		r.pos = next
		return next, nil
	default:
		return 0, io.ErrUnexpectedEOF
	}
	if next < 0 {
		return 0, io.ErrUnexpectedEOF
	}
	r.pos = next
	return next, nil
}

func (r *roundRangeReaderAt) ReadAt(p []byte, off int64) (int, error) {
	var n int
	for n < len(p) {
		r.mu.Lock()
		rgIdx := r.findRowGroup(off)
		// A late column read must not evict and reload a newer round.
		if rgIdx < 0 || r.rgRound[rgIdx] < r.activeRound {
			r.mu.Unlock()
			more, err := r.base.ReadAt(p[n:], off)
			return n + more, err
		}
		rg := r.ranges[rgIdx]
		if rg.end-rg.start > r.effectiveBudget {
			// Leave oversized groups to the column reader's bounded range reads.
			r.roundBufs = nil
			r.mu.Unlock()
			more, err := r.base.ReadAt(p[n:], off)
			return n + more, err
		}
		if err := r.ensureRoundLocked(rgIdx); err != nil {
			r.mu.Unlock()
			return n, err
		}
		buf := r.roundBufs[rgIdx-r.roundBounds[r.activeRound].start]
		copied := copy(p[n:], buf[off-rg.start:])
		r.mu.Unlock()
		if copied == 0 {
			return n, io.ErrUnexpectedEOF
		}
		n += copied
		off += int64(copied)
	}
	return n, nil
}

func (r *roundRangeReaderAt) findRowGroup(off int64) int {
	ranges := r.ranges
	if len(ranges) == 0 {
		return -1
	}
	// Binary search since row groups are ordered by offset.
	lo, hi := 0, len(ranges)-1
	for lo <= hi {
		mid := (lo + hi) / 2
		if off < ranges[mid].start {
			hi = mid - 1
		} else if off >= ranges[mid].end {
			lo = mid + 1
		} else {
			return mid
		}
	}
	return -1
}

type rgSpan struct {
	startOffset int64
	endOffset   int64
	firstSlot   int
	lastSlot    int
}

// coalesceRoundSpans merges physically contiguous row groups within a round
// up to maxSpanBytes per S3 Range-GET so small-row-group files avoid per-RG
// request amplification while preserving parallel downloads on large rounds.
func coalesceRoundSpans(ranges []rgByteRange, maxSpanBytes int64) []rgSpan {
	if len(ranges) == 0 {
		return nil
	}
	spans := make([]rgSpan, 0, len(ranges))
	cur := rgSpan{
		startOffset: ranges[0].start,
		endOffset:   ranges[0].end,
		firstSlot:   0,
		lastSlot:    0,
	}
	for i := 1; i < len(ranges); i++ {
		rg := ranges[i]
		if rg.start == cur.endOffset && (maxSpanBytes <= 0 || rg.end-cur.startOffset <= maxSpanBytes) {
			cur.endOffset = rg.end
			cur.lastSlot = i
			continue
		}
		spans = append(spans, cur)
		cur = rgSpan{
			startOffset: rg.start,
			endOffset:   rg.end,
			firstSlot:   i,
			lastSlot:    i,
		}
	}
	spans = append(spans, cur)
	return spans
}

// Serialize cache misses so concurrent column reads share one download.
func (r *roundRangeReaderAt) ensureRoundLocked(rgIdx int) error {
	rnd := r.rgRound[rgIdx]
	if r.roundBufs != nil && r.activeRound == rnd {
		return nil
	}
	bounds := r.roundBounds[rnd]
	startRG, endRG := bounds.start, bounds.end
	ranges := r.ranges[startRG:endRG]
	r.roundBufs = nil
	loaded := make([][]byte, endRG-startRG)
	var roundBytes int64
	for _, rg := range ranges {
		roundBytes += rg.end - rg.start
	}
	workers := max(1, runtime.GOMAXPROCS(0))
	maxSpanBytes := max(int64(1), 1+(roundBytes-1)/int64(workers))
	spans := coalesceRoundSpans(ranges, maxSpanBytes)
	g, gctx := errgroup.WithContext(r.ctx)
	g.SetLimit(workers)
	for _, span := range spans {
		sp := span
		g.Go(func() error {
			if err := gctx.Err(); err != nil {
				return err
			}
			// A shared MinIO object serializes ReadAt. Each span needs its own
			// bounded GET, without opening a full-object reader first.
			expected := sp.endOffset - sp.startOffset
			spanBuf, err := r.cm.ReadAt(gctx, r.path, sp.startOffset, expected)
			if err != nil && !errors.Is(err, io.EOF) {
				return storage.ToMilvusIoError(r.path, err)
			}
			if int64(len(spanBuf)) != expected {
				return storage.ToMilvusIoError(r.path, io.ErrUnexpectedEOF)
			}
			for slot := sp.firstSlot; slot <= sp.lastSlot; slot++ {
				rg := ranges[slot]
				loaded[slot] = spanBuf[rg.start-sp.startOffset : rg.end-sp.startOffset]
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return err
	}

	r.roundBufs = loaded
	r.activeRound = rnd
	return nil
}

func (r *roundRangeReaderAt) Close() error {
	r.mu.Lock()
	r.roundBufs = nil
	r.mu.Unlock()
	return r.base.Close()
}

func rowGroupByteRange(r *file.Reader, rgIdx int, size int64) (int64, int64, bool) {
	rgMeta := r.MetaData().RowGroup(rgIdx)
	if rgMeta.NumColumns() == 0 {
		return 0, 0, false
	}
	var minOff, maxOff int64
	for c := 0; c < rgMeta.NumColumns(); c++ {
		col, err := rgMeta.ColumnChunk(c)
		if err != nil {
			return 0, 0, false
		}
		start := col.DataPageOffset()
		if start < 0 || start >= size {
			return 0, 0, false
		}
		if col.HasDictionaryPage() {
			dict := col.DictionaryPageOffset()
			if dict < 0 || dict > start {
				return 0, 0, false
			}
			start = dict
		}
		length := col.TotalCompressedSize()
		// Validate before addition to avoid overflow on malformed metadata.
		if length <= 0 || length > size-start {
			return 0, 0, false
		}
		end := start + length
		if c == 0 || start < minOff {
			minOff = start
		}
		if c == 0 || end > maxOff {
			maxOff = end
		}
	}
	return minOff, maxOff, maxOff > minOff
}
