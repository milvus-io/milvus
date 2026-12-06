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
	"runtime"
	"sync"

	"github.com/apache/arrow/go/v17/parquet/file"
	"golang.org/x/sync/errgroup"

	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/importutilv2/common"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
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
	cm   storage.ChunkManager
	path string
	base storage.FileReader

	effectiveBudget int64

	mu          sync.Mutex
	pos         int64
	ranges      []rgByteRange
	roundBounds []rgRoundBounds
	rgRound     []int
	roundOrder  []int                  // up to 2 active rounds (oldest to newest)
	roundBufs   map[int]map[int][]byte // roundIdx -> rgIdx -> contiguous bytes [start, end)
}

func newRoundRangeReaderAt(ctx context.Context, cm storage.ChunkManager, path string, base storage.FileReader) *roundRangeReaderAt {
	return &roundRangeReaderAt{
		ctx:       ctx,
		cm:        cm,
		path:      path,
		base:      base,
		roundBufs: make(map[int]map[int][]byte, 2),
	}
}

func (r *roundRangeReaderAt) setParquetReader(pr *file.Reader) {
	n := pr.NumRowGroups()
	if n <= 1 || r.cm == nil {
		return
	}
	ranges := make([]rgByteRange, n)
	for i := 0; i < n; i++ {
		s, e, ok := rowGroupByteRange(pr, i)
		if !ok {
			return
		}
		ranges[i] = rgByteRange{start: s, end: e}
	}
	rounds := max(int64(1), paramtable.Get().CommonCfg.ReadBatchCount.GetAsInt64())
	targetSize := paramtable.Get().DataCoordCfg.SegmentMaxSize.GetAsInt64() << 20
	budget := max(int64(4<<20), targetSize/rounds)
	// Up to 2 rounds can coexist at round boundaries; size each round to half the total budget.
	perRoundBudget := max(int64(4<<20), budget/2)
	roundBounds, rgRound := partitionRowGroupsByBudget(ranges, perRoundBudget)
	r.mu.Lock()
	r.effectiveBudget = budget
	r.ranges = ranges
	r.roundBounds = roundBounds
	r.rgRound = rgRound
	r.mu.Unlock()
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
			if end > start && roundBytes+rgBytes > budget {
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

func (r *roundRangeReaderAt) Size() (int64, error) {
	return r.base.Size()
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
	rgIdx := r.findRowGroup(off)
	if rgIdx < 0 {
		return r.base.ReadAt(p, off)
	}
	r.mu.Lock()
	rg := r.ranges[rgIdx]
	oversized := r.effectiveBudget > 0 && rg.end-rg.start > r.effectiveBudget
	r.mu.Unlock()
	if oversized {
		return r.base.ReadAt(p, off)
	}
	if err := r.ensureRound(rgIdx); err != nil {
		return 0, err
	}
	r.mu.Lock()
	rnd := r.rgRound[rgIdx]
	buf := r.roundBufs[rnd][rgIdx]
	rg = r.ranges[rgIdx]
	r.mu.Unlock()
	rel := off - rg.start
	if buf == nil || rel < 0 || rel >= int64(len(buf)) {
		return r.base.ReadAt(p, off)
	}
	n := copy(p, buf[rel:])
	if n == 0 {
		return r.base.ReadAt(p, off)
	}
	if n < len(p) {
		// Span across row group boundary if requested.
		more, err := r.ReadAt(p[n:], off+int64(n))
		return n + more, err
	}
	return n, nil
}

func (r *roundRangeReaderAt) findRowGroup(off int64) int {
	r.mu.Lock()
	ranges := r.ranges
	r.mu.Unlock()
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

func (r *roundRangeReaderAt) touchRoundLocked(rnd int) {
	for i, existing := range r.roundOrder {
		if existing == rnd {
			if i != len(r.roundOrder)-1 {
				copy(r.roundOrder[i:], r.roundOrder[i+1:])
				r.roundOrder[len(r.roundOrder)-1] = rnd
			}
			return
		}
	}
	r.roundOrder = append(r.roundOrder, rnd)
}

func (r *roundRangeReaderAt) ensureRound(rgIdx int) error {
	r.mu.Lock()
	rnd := r.rgRound[rgIdx]
	if r.roundBufs[rnd] != nil {
		r.touchRoundLocked(rnd)
		r.mu.Unlock()
		return nil
	}
	bounds := r.roundBounds[rnd]
	startRG, endRG := bounds.start, bounds.end
	ranges := r.ranges[startRG:endRG]
	// Evict only the oldest round when 2 rounds are already cached so crossing
	// a round boundary keeps the previous round available for trailing columns.
	for len(r.roundOrder) >= 2 {
		oldest := r.roundOrder[0]
		r.roundOrder = r.roundOrder[1:]
		delete(r.roundBufs, oldest)
	}
	r.mu.Unlock()

	loaded := make([][]byte, endRG-startRG)
	g, gctx := errgroup.WithContext(r.ctx)
	g.SetLimit(runtime.GOMAXPROCS(0))
	for i, rg := range ranges {
		slot := i
		rgRange := rg
		g.Go(func() error {
			fr, err := r.cm.Reader(gctx, r.path)
			if err != nil {
				return err
			}
			defer fr.Close()
			rr := common.NewRetryableReader(gctx, r.path, fr)
			expected := rgRange.end - rgRange.start
			buf := make([]byte, expected)
			n, err := rr.ReadAt(buf, rgRange.start)
			if err != nil && err != io.EOF {
				return err
			}
			if int64(n) < expected {
				return io.ErrUnexpectedEOF
			}
			loaded[slot] = buf[:n]
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return err
	}

	bufMap := make(map[int][]byte, len(loaded))
	for i, buf := range loaded {
		bufMap[startRG+i] = buf
	}
	r.mu.Lock()
	for len(r.roundOrder) >= 2 {
		oldest := r.roundOrder[0]
		r.roundOrder = r.roundOrder[1:]
		delete(r.roundBufs, oldest)
	}
	if r.roundBufs == nil {
		r.roundBufs = make(map[int]map[int][]byte, 2)
	}
	r.roundBufs[rnd] = bufMap
	r.touchRoundLocked(rnd)
	r.mu.Unlock()
	return nil
}

func (r *roundRangeReaderAt) Close() error {
	r.mu.Lock()
	r.roundBufs = nil
	r.roundOrder = nil
	r.mu.Unlock()
	return r.base.Close()
}

func rowGroupByteRange(r *file.Reader, rgIdx int) (int64, int64, bool) {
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
		if col.HasDictionaryPage() && col.DictionaryPageOffset() > 0 && col.DictionaryPageOffset() < start {
			start = col.DictionaryPageOffset()
		}
		end := start + col.TotalCompressedSize()
		if c == 0 || start < minOff {
			minOff = start
		}
		if c == 0 || end > maxOff {
			maxOff = end
		}
	}
	return minOff, maxOff, maxOff > minOff
}
