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

package storage

import (
	"io"
	"slices"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// sort key kinds shared by Sort and MergeSort.
const (
	keyInt64 = iota
	keyString
)

// SortTimings holds phase-level timing information from the Sort function.
type SortTimings struct {
	ReadCost time.Duration
	// FetchCost is the part of ReadCost spent inside RecordReader.Next(), i.e.
	// waiting for input to be downloaded and decoded. ReadCost - FetchCost is
	// what the read loop itself costs: retaining each record and running the
	// predicate over every row. Splitting the two tells a read that is slow
	// because of object storage from one that is slow because of the
	// per-row work, which no amount of read concurrency changes.
	FetchCost  time.Duration
	SortCost   time.Duration
	WriteCost  time.Duration
	NumBatches int
	NumRows    int
}

// Sort materializes the records from rr, stable-selects the rows for which
// predicate returns true (or all rows when nil), sorts them by sortByFieldIDs,
// and writes them out through rw in batches of roughly batchSize bytes.
// If set, onReady borrows the reordered table before the first write.
// Retain any arrays needed after the callback returns.
func Sort(batchSize uint64, schema *schemapb.CollectionSchema, rr []RecordReader,
	rw RecordWriter, predicate func(r Record, ri, i int) bool, sortByFieldIDs []int64,
	onReady func(arrow.Table, map[FieldID]int),
) (int, *SortTimings, error) {
	if predicate == nil {
		predicate = func(Record, int, int) bool { return true }
	}
	records := make([]Record, 0)
	indices := make([]rowIndex, 0)

	// Release the records on early return or when their columns take ownership.
	releaseInput := func() {
		for _, rec := range records {
			rec.Release()
		}
		clear(records)
		records = nil
	}
	defer releaseInput()

	phaseStart := time.Now()
	var fetchCost time.Duration
	for _, r := range rr {
		input := NewRecordIterator(r)
		defer input.Release()
		for {
			fetchStart := time.Now()
			rec, err := input.Next()
			fetchCost += time.Since(fetchStart)
			if err == nil {
				rec.Retain()
				ri := len(records)
				records = append(records, rec)
				for i := 0; i < rec.Len(); i++ {
					if predicate(rec, ri, i) {
						indices = append(indices, rowIndex{int32(ri), int32(i)})
					}
				}
			} else if err == io.EOF {
				break
			} else {
				return 0, nil, err
			}
		}
	}
	readCost := time.Since(phaseStart)

	if len(records) == 0 {
		return 0, &SortTimings{ReadCost: readCost, FetchCost: fetchCost}, nil
	}

	phaseStart = time.Now()
	if len(sortByFieldIDs) > 0 {
		// Pre-extract the sort key columns into flat per-record slices so the
		// comparator avoids a Column() map lookup + type assert per comparison.
		kinds := make([]int, len(sortByFieldIDs))
		int64Keys := make([][][]int64, len(sortByFieldIDs))
		stringKeys := make([][][]string, len(sortByFieldIDs))
		for fp, fid := range sortByFieldIDs {
			switch records[0].Column(fid).(type) {
			case *array.Int64:
				kinds[fp] = keyInt64
				cols := make([][]int64, len(records))
				for ri, rec := range records {
					cols[ri] = rec.Column(fid).(*array.Int64).Int64Values()
				}
				int64Keys[fp] = cols
			case *array.String:
				kinds[fp] = keyString
				cols := make([][]string, len(records))
				for ri, rec := range records {
					a := rec.Column(fid).(*array.String)
					vals := make([]string, a.Len())
					for i := range vals {
						vals[i] = a.Value(i)
					}
					cols[ri] = vals
				}
				stringKeys[fp] = cols
			default:
				return 0, nil, merr.WrapErrStorageMsg("unsupported type for sorting key")
			}
		}

		// A single int64 sort key (the common PK case) is sorted with a stable
		// LSD radix sort: O(N) instead of O(N log N) and no comparator calls.
		// Multi-field or varchar keys fall back to comparison sort.
		if len(sortByFieldIDs) == 1 && kinds[0] == keyInt64 {
			radixSortByInt64(indices, int64Keys[0])
		} else {
			slices.SortFunc(indices, func(x, y rowIndex) int {
				for fp := range sortByFieldIDs {
					switch kinds[fp] {
					case keyInt64:
						xv, yv := int64Keys[fp][x.ri][x.i], int64Keys[fp][y.ri][y.i]
						if xv != yv {
							if xv < yv {
								return -1
							}
							return 1
						}
					case keyString:
						xv, yv := stringKeys[fp][x.ri][x.i], stringKeys[fp][y.ri][y.i]
						if xv != yv {
							if xv < yv {
								return -1
							}
							return 1
						}
					}
				}
				return 0
			})
		}
	}
	sortCost := time.Since(phaseStart)

	phaseStart = time.Now()
	numBatches := len(records)
	if len(indices) > 0 {
		err := writeSortedColumns(schema, records, indices, batchSize, rw, releaseInput, onReady)
		if err != nil {
			return 0, nil, err
		}
	}
	writeCost := time.Since(phaseStart)

	timings := &SortTimings{
		ReadCost:   readCost,
		FetchCost:  fetchCost,
		SortCost:   sortCost,
		WriteCost:  writeCost,
		NumBatches: numBatches,
		NumRows:    len(indices),
	}
	return len(indices), timings, nil
}

// rowIndex addresses a single row as (record index, row-in-record index). It is
// stored by value to avoid a per-row heap allocation.
type rowIndex struct {
	ri int32
	i  int32
}

// rowHeap is a min-heap of rowIndex values. It exists instead of container/heap
// because heap.Push takes `any`, which boxes the value and costs one allocation
// per push; MergeSort pushes once per row.
type rowHeap struct {
	items []rowIndex
	less  func(x, y rowIndex) bool
}

func (h *rowHeap) len() int { return len(h.items) }

func (h *rowHeap) push(v rowIndex) {
	h.items = append(h.items, v)
	i := len(h.items) - 1
	for i > 0 {
		p := (i - 1) / 2
		if !h.less(h.items[i], h.items[p]) {
			break
		}
		h.items[i], h.items[p] = h.items[p], h.items[i]
		i = p
	}
}

func (h *rowHeap) pop() rowIndex {
	top := h.items[0]
	n := len(h.items) - 1
	h.items[0] = h.items[n]
	h.items = h.items[:n]
	i := 0
	for {
		l, r := 2*i+1, 2*i+2
		m := i
		if l < n && h.less(h.items[l], h.items[m]) {
			m = l
		}
		if r < n && h.less(h.items[r], h.items[m]) {
			m = r
		}
		if m == i {
			break
		}
		h.items[i], h.items[m] = h.items[m], h.items[i]
		i = m
	}
	return top
}

// sortKeyCol is a merge key column of the record a reader currently holds.
// int64 keys reference the arrow buffer directly; varchar keys keep the array
// pointer so Value(i) stays available without a per-comparison map lookup and
// type assert. Both are rebuilt when the reader advances to the next record.
type sortKeyCol struct {
	kind int
	i64  []int64
	str  *array.String
}

// radixSortByInt64 sorts indices in place so that keys[indices[k].ri][indices[k].i]
// is non-decreasing, using a stable LSD radix sort over the 8 bytes of the int64
// key (O(N)). The sign bit is flipped so unsigned byte ordering matches signed
// int64 ordering.
func radixSortByInt64(indices []rowIndex, keys [][]int64) {
	n := len(indices)
	if n < 2 {
		return
	}
	srcKey := make([]uint64, n)
	for i, idx := range indices {
		srcKey[i] = uint64(keys[idx.ri][idx.i]) ^ (uint64(1) << 63)
	}
	dstKey := make([]uint64, n)
	srcIdx := indices
	dstIdx := make([]rowIndex, n)
	var counts [256]int
	for shift := uint(0); shift < 64; shift += 8 {
		counts = [256]int{}
		for i := 0; i < n; i++ {
			counts[(srcKey[i]>>shift)&0xff]++
		}
		sum := 0
		for b := 0; b < 256; b++ {
			c := counts[b]
			counts[b] = sum
			sum += c
		}
		for i := 0; i < n; i++ {
			b := (srcKey[i] >> shift) & 0xff
			p := counts[b]
			counts[b]++
			dstIdx[p] = srcIdx[i]
			dstKey[p] = srcKey[i]
		}
		srcIdx, dstIdx = dstIdx, srcIdx
		srcKey, dstKey = dstKey, srcKey
	}
	// 8 passes is even, so the sorted data ends up back in the original `indices`
	// backing array; copy defensively in case the pass count ever becomes odd.
	if &srcIdx[0] != &indices[0] {
		copy(indices, srcIdx)
	}
}

func compareMergeKeys(keys [][]sortKeyCol, x, y rowIndex) int {
	for fp := 0; fp < len(keys[x.ri]); fp++ {
		cx, cy := &keys[x.ri][fp], &keys[y.ri][fp]
		switch cx.kind {
		case keyInt64:
			xv, yv := cx.i64[x.i], cy.i64[y.i]
			if xv != yv {
				if xv < yv {
					return -1
				}
				return 1
			}
		case keyString:
			xv, yv := cx.str.Value(int(x.i)), cy.str.Value(int(y.i))
			if xv != yv {
				if xv < yv {
					return -1
				}
				return 1
			}
		}
	}
	return 0
}

// MergeSort merges rows from rr, which each yield records already sorted by
// sortedByFieldIDs, into a single sorted stream written through rw in batches
// of roughly batchSize bytes. Rows for which predicate returns false are
// skipped; predicate is evaluated exactly once per row.
// Each record must provide every field in schema, including records whose
// rows are all filtered out: output columns are bound before predicate runs.
// Readers must fill absent fields with defaults or nulls as appropriate.
//
// Performance notes (vs. the earlier all-rows-in-the-queue approach):
//   - The heap holds one entry per reader rather than every in-flight row, so
//     comparisons per row drop from O(log totalRows) to O(log len(rr)) and the
//     heap stays small enough to be cache resident.
//   - Merge keys are resolved once per record in advanceRecord instead of once
//     per comparison, avoiding a Column() map lookup plus type assert per side.
//   - The heap stores rowIndex by value, removing the per-row heap allocation
//     that came from queueing *index through container/heap.
func MergeSort(batchSize uint64, schema *schemapb.CollectionSchema, rr []RecordReader,
	rw RecordWriter, predicate func(r Record, ri, i int) bool, sortedByFieldIDs []int64,
) (numRows int, err error) {
	// Fast path: no readers provided
	if len(rr) == 0 {
		return 0, nil
	}
	if predicate == nil {
		predicate = func(Record, int, int) bool { return true }
	}

	rb := NewRecordBuilder(schema)
	defer rb.Release()

	outputColumns := make([][]arrow.Array, len(rr))
	for i := range outputColumns {
		outputColumns[i] = make([]arrow.Array, len(rb.fields))
	}

	nk := len(sortedByFieldIDs)
	recs := make([]Record, len(rr))
	// keys[ri][fp] is the fp-th merge key column of the record reader ri holds.
	// Allocated once and overwritten in place on every advance; recs[ri] == nil
	// is the sole exhausted-reader sentinel. keys[ri] stays valid until
	// seedNext(ri) advances that reader again -- not merely while ri has a heap
	// entry: the main loop reads keys[ri] in compareWithLast and saveLast after
	// popping ri's only entry. Moving either of those after seedNext would be a
	// use-after-advance.
	keys := make([][]sortKeyCol, len(rr))
	for i := range keys {
		keys[i] = make([]sortKeyCol, nk)
	}
	// pos[ri] is the next row of that record to consider.
	pos := make([]int32, len(rr))
	// recNo[ri] counts the records that reader has produced. It turns an
	// out-of-order row into a (record, row) coordinate, since pos -- and so
	// idx.i -- restarts at zero on every record.
	recNo := make([]int32, len(rr))
	for i := range recNo {
		recNo[i] = -1
	}

	extractKeys := func(ri int) error {
		cols := keys[ri]
		for fp, fid := range sortedByFieldIDs {
			switch a := recs[ri].Column(fid).(type) {
			case *array.Int64:
				cols[fp] = sortKeyCol{kind: keyInt64, i64: a.Int64Values()}
			case *array.String:
				cols[fp] = sortKeyCol{kind: keyString, str: a}
			default:
				return merr.WrapErrStorageMsg("unsupported type for sorting key")
			}
		}
		return nil
	}

	// Start all inputs before waiting for the first merge head.
	inputs := make([]*RecordIterator, len(rr))
	for i, reader := range rr {
		inputs[i] = NewRecordIterator(reader)
		defer inputs[i].Release()
	}
	advanceRecord := func(ri int) error {
		rec, err := inputs[ri].Next()
		recs[ri] = rec
		if err != nil {
			clear(outputColumns[ri])
			clear(keys[ri])
			return err
		}
		pos[ri] = 0
		recNo[ri]++
		if err := extractKeys(ri); err != nil {
			return err
		}
		return rb.resolveSelectedColumns(rec, outputColumns[ri])
	}

	// compareKeys orders two rows that are both currently live in the heap.
	// sortKeyCol is 40 bytes, so take it by pointer: this runs on both sides of
	// every comparison.
	compareKeys := func(x, y rowIndex) int { return compareMergeKeys(keys, x, y) }

	h := &rowHeap{
		items: make([]rowIndex, 0, len(rr)),
		less: func(x, y rowIndex) bool {
			if c := compareKeys(x, y); c != 0 {
				return c < 0
			}
			// Equal keys break by reader index alone: a reader holds at most one
			// heap entry, since seedNext pushes a single row and is called again
			// only after that entry is popped. So x.ri != y.ri always holds here,
			// and there is no second row of the same reader to order against.
			// Stability is unaffected -- a reader's equal-key rows are re-seeded
			// in increasing pos, so they still leave the heap in input order.
			return x.ri < y.ri
		},
	}

	// seedNext pushes reader ri's next qualifying row, advancing across records
	// as needed. Every (record, row) position is evaluated by predicate exactly
	// once: pos only moves forward within a record, and is reset only when
	// advanceRecord installs a new one.
	seedNext := func(ri int) error {
		for recs[ri] != nil {
			r := recs[ri]
			for int(pos[ri]) < r.Len() {
				i := pos[ri]
				if predicate(r, ri, int(i)) {
					h.push(rowIndex{ri: int32(ri), i: i})
					return nil
				}
				pos[ri]++
			}
			if err := advanceRecord(ri); err != nil {
				if err == io.EOF {
					return nil
				}
				return err
			}
		}
		return nil
	}

	// Seed in input order regardless of read completion order.
	for i := range rr {
		if err := advanceRecord(i); err != nil {
			if err == io.EOF {
				continue
			}
			return 0, err
		}
		if err := seedNext(i); err != nil {
			return 0, err
		}
	}

	var output RecordOutput
	defer output.Wait()
	lineage, _ := rw.(interface{ RecordSourceRow(readerIndex int) })
	type sourceRun struct {
		reader, rows int
	}
	var sources []sourceRun
	writeRecord := func() error {
		rec := rb.Build()
		defer rec.Release()
		if rec.Len() > 0 {
			batchSources := sources
			sources = nil
			return output.Write(rec, func(record Record) error {
				if lineage != nil {
					for _, source := range batchSources {
						for range source.rows {
							lineage.RecordSourceRow(source.reader)
						}
					}
				}
				return rw.Write(record)
			})
		}
		return nil
	}

	// The emitted key must never decrease. It can only do so when an input
	// record is not sorted by the merge key, which this merge relies on. Detect
	// that explicitly instead of silently emitting rows out of order. The
	// previous key is kept by value because seedNext may already have advanced
	// the record it came from, and records are only borrowed from the reader.
	lastI64 := make([]int64, nk)
	// varchar keys are copied into reusable buffers rather than cloned per row:
	// the arrow buffer is only borrowed until the reader advances, but a fresh
	// string per row would reintroduce exactly the per-row allocation this
	// rewrite removes. Comparing via string(buf) does not allocate.
	lastStrBuf := make([][]byte, nk)
	hasLast := false

	compareWithLast := func(x rowIndex) int {
		for fp := 0; fp < nk; fp++ {
			cx := &keys[x.ri][fp]
			switch cx.kind {
			case keyInt64:
				xv := cx.i64[x.i]
				if xv != lastI64[fp] {
					if xv < lastI64[fp] {
						return -1
					}
					return 1
				}
			case keyString:
				xv := cx.str.Value(int(x.i))
				if xv != string(lastStrBuf[fp]) {
					if xv < string(lastStrBuf[fp]) {
						return -1
					}
					return 1
				}
			}
		}
		return 0
	}

	saveLast := func(x rowIndex) {
		for fp := 0; fp < nk; fp++ {
			cx := &keys[x.ri][fp]
			switch cx.kind {
			case keyInt64:
				lastI64[fp] = cx.i64[x.i]
			case keyString:
				lastStrBuf[fp] = append(lastStrBuf[fp][:0], cx.str.Value(int(x.i))...)
			}
		}
		hasLast = true
	}

	// Consume a run from the same reader until its next row would follow a
	// competing reader's head. Preserve stable ordering and evaluate each
	// predicate exactly once, including rows filtered out within the run.
	var selected []int
	for h.len() > 0 {
		idx := h.pop()
		ri := int(idx.ri)
		r := recs[ri]
		selected = selected[:0]
		for pos[ri] < int32(r.Len()) {
			row := rowIndex{ri: idx.ri, i: pos[ri]}
			if row.i != idx.i {
				if h.len() > 0 && h.less(h.items[0], row) {
					break
				}
				if !predicate(r, ri, int(row.i)) {
					pos[ri]++
					continue
				}
			}
			if hasLast && compareWithLast(row) < 0 {
				return 0, merr.WrapErrDataIntegrityMsg(
					"input record is not sorted by the merge key: reader %d record %d row %d out of order, merge key fields %v",
					ri, recNo[ri], row.i, sortedByFieldIDs)
			}
			saveLast(row)
			selected = append(selected, int(row.i))
			pos[ri]++
		}

		for rows := selected; len(rows) > 0; {
			remaining := batchSize - min(batchSize, rb.GetMemorySize())
			n, err := rb.selectedRowsWithin(outputColumns[ri], rows, remaining)
			if err != nil {
				return 0, err
			}
			if n > 0 {
				if err := rb.appendSelectedColumns(outputColumns[ri], rows[:n]); err != nil {
					return 0, err
				}
				if lineage != nil {
					sources = append(sources, sourceRun{reader: ri, rows: n})
				}
				numRows += n
				rows = rows[n:]
			}
			if len(rows) > 0 || rb.GetMemorySize() >= batchSize {
				if err := writeRecord(); err != nil {
					return 0, err
				}
			}
		}
		if err := seedNext(ri); err != nil {
			return 0, err
		}
	}

	// write the last batch
	if rb.GetRowNum() > 0 {
		if err := writeRecord(); err != nil {
			return 0, err
		}
	}

	if err := output.Wait(); err != nil {
		return 0, err
	}
	return numRows, nil
}
