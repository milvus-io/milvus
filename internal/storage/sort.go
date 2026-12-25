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
	"os"
	"sort"
	"strconv"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/ipc"
	"github.com/apache/arrow/go/v17/arrow/memory"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// runRowLimit is the number of rows accumulated in memory before a sorted run
// is flushed to a temporary on-disk IPC file during external (disk-spill) sort.
// It is a var (not const) so tests can lower it to exercise multi-run merges.
var runRowLimit = 1000000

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
// predicate returns true, sorts them by sortByFieldIDs, and writes them out
// through rw in batches of roughly batchSize bytes.
//
// Performance notes (vs. the naive row-at-a-time approach):
//   - The row selection is kept in a value slice ([]rowIndex) instead of a
//     []*rowIndex, avoiding one heap allocation per row.
//   - Sort keys are extracted into flat per-record slices once. A single int64
//     key (the common PK case) is then sorted with an O(N) stable LSD radix
//     sort; other keys use slices.SortFunc over the flat keys (plain slice
//     indexing, no Column() map lookup per comparison).
//   - When writing the output, each source column's array is resolved once per
//     input record rather than once per row (RecordBuilder.Append would do the
//     latter); rows are then emitted in order and flushed once the accumulated
//     batch reaches batchSize bytes.
func Sort(batchSize uint64, schema *schemapb.CollectionSchema, rr []RecordReader,
	rw RecordWriter, predicate func(r Record, ri, i int) bool, sortByFieldIDs []int64,
) (int, *SortTimings, error) {
	records := make([]Record, 0)

	type index struct {
		ri int
		i  int
	}
	phaseStart := time.Now()
	rootPath := paramtable.Get().LocalStorageCfg.Path.GetValue()
	tmpDir, err := os.MkdirTemp(rootPath, "milvus-sort-*")
	if err != nil {
		return 0, nil, merr.WrapErrIoFailedErr(err, "failed to create temp dir under %s", rootPath)
	}
	// remove entire tmpDir at the end
	defer os.RemoveAll(tmpDir)

	indices := make([]*index, 0)

	runRows := 0
	// keep a list of temp file paths (each holds a sorted run)
	tmpFiles := make([]string, 0)

	// current run builder + pk values
	alloc := memory.NewGoAllocator()

	flushRun := func() error {
		if runRows == 0 {
			return nil
		}
		type keyCmp func(x, y *index) int
		comparators := make([]keyCmp, 0, len(sortByFieldIDs))
		if len(sortByFieldIDs) > 0 {
			for _, fid := range sortByFieldIDs {
				switch records[0].Column(fid).(type) {
				case *array.Int64:
					f := func(x, y *index) int {
						xVal := records[x.ri].Column(fid).(*array.Int64).Value(x.i)
						yVal := records[y.ri].Column(fid).(*array.Int64).Value(y.i)
						if xVal < yVal {
							return -1
						}
						if xVal > yVal {
							return 1
						}
						return 0
					}
					comparators = append(comparators, f)
				case *array.String:
					f := func(x, y *index) int {
						xVal := records[x.ri].Column(fid).(*array.String).Value(x.i)
						yVal := records[y.ri].Column(fid).(*array.String).Value(y.i)
						if xVal < yVal {
							return -1
						}
						if xVal > yVal {
							return 1
						}
						return 0
					}
					comparators = append(comparators, f)
				default:
					return merr.WrapErrParameterInvalidMsg("unsupported type for sorting key")
				}
			}
		}

		if len(comparators) > 0 {
			sort.Slice(indices, func(i, j int) bool {
				x := indices[i]
				y := indices[j]
				for _, cmp := range comparators {
					c := cmp(x, y)
					if c < 0 {
						return true
					}
					if c > 0 {
						return false
					}
				}
				return false
			})
		}
		// open a temp file to write the sorted run
		tmpFile, err := os.CreateTemp(tmpDir, "run-*.arrow")
		if err != nil {
			return err
		}
		defer tmpFile.Close()
		var ipcWriter *ipc.FileWriter
		// helper to write an Arrow record to the file
		writeRecordToFile := func(rec Record) error {
			sar, ok := rec.(*simpleArrowRecord)
			if !ok {
				return merr.WrapErrServiceInternalMsg("unexpected Record type %T", rec)
			}
			arrowRec := sar.r
			if ipcWriter == nil {
				ipcWriter, err = ipc.NewFileWriter(tmpFile, ipc.WithSchema(arrowRec.Schema()))
				if err != nil {
					return err
				}
			}
			if err := ipcWriter.Write(arrowRec); err != nil {
				ipcWriter.Close()
				return err
			}
			return nil
		}

		outRB := NewRecordBuilder(schema)

		// append rows in sorted order
		for _, idx := range indices {
			if err := outRB.Append(records[idx.ri], idx.i, idx.i+1); err != nil {
				return err
			}

			// flush to file if batchSize reached
			if outRB.GetSize() >= batchSize {
				tmpRec := outRB.Build()
				if err := writeRecordToFile(tmpRec); err != nil {
					tmpRec.Release()
					return err
				}
				tmpRec.Release()
				outRB = NewRecordBuilder(schema)
			}
		}

		// flush any remaining rows
		if outRB.GetRowNum() > 0 {
			tmpRec := outRB.Build()
			if err := writeRecordToFile(tmpRec); err != nil {
				tmpRec.Release()
				return err
			}
			tmpRec.Release()
		}
		if ipcWriter != nil {
			err = ipcWriter.Close()
			if err != nil {
				return err
			}
		}
		// save temp file path
		tmpFiles = append(tmpFiles, tmpFile.Name())
		// release cgo records
		for _, rec := range records {
			rec.Release()
		}

		// reset builder and pk arrays
		indices = make([]*index, 0)
		runRows = 0
		records = make([]Record, 0)
		return nil
	}
	totalRecords := 0
	for _, r := range rr {
		for {
			rec, err := r.Next()
			if err == nil {
				rec.Retain()
				ri := len(records)
				records = append(records, rec)
				for i := 0; i < rec.Len(); i++ {
					if !predicate(rec, ri, i) {
						continue
					}
					indices = append(indices, &index{ri, i})
					runRows++
				}
				totalRecords++
				// if run reached limit, flush it
				if runRows >= runRowLimit {
					if err := flushRun(); err != nil {
						return 0, nil, err
					}
				}
			} else if err == io.EOF {
				break
			} else {
				return 0, nil, err
			}
		}
	}
	if runRows > 0 {
		if err := flushRun(); err != nil {
			return 0, nil, err
		}
	}
	readCost := time.Since(phaseStart)

	if totalRecords == 0 {
		return 0, &SortTimings{ReadCost: readCost}, nil
	}

	rdrs := make([]RecordReader, 0, len(tmpFiles))
	for _, p := range tmpFiles {
		rdr, err := newIPCFileRecordReader(p, alloc, schema)
		if err != nil {
			// close already opened readers
			for _, rrdr := range rdrs {
				rrdr.Close()
			}
			return 0, nil, err
		}
		rdrs = append(rdrs, rdr)
	}
	defer func() {
		for _, rrdr := range rdrs {
			rrdr.Close()
		}
	}()

	phaseStart = time.Now()
	// MergeSort handles both 1 or many readers
	numRows, err := MergeSort(batchSize, schema, rdrs, rw, predicate, sortByFieldIDs)
	if err != nil {
		return 0, nil, err
	}
	sortCost := time.Since(phaseStart)
	writeCost := time.Since(phaseStart)

	timings := &SortTimings{
		ReadCost:   readCost,
		SortCost:   sortCost,
		WriteCost:  writeCost,
		NumBatches: totalRecords,
		NumRows:    numRows,
	}
	return numRows, timings, nil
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

	rb := NewRecordBuilder(schema)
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

	advanceRecord := func(ri int) error {
		rec, err := rr[ri].Next()
		recs[ri] = rec // assign nil if err
		if err != nil {
			// Next invalidates the previous record, including on EOF.
			clear(outputColumns[ri])
			clear(keys[ri])
			return err
		}
		pos[ri] = 0
		recNo[ri]++
		if err := extractKeys(ri); err != nil {
			return err
		}
		for fi, field := range rb.fields {
			outputColumns[ri][fi] = rec.Column(field.FieldID)
		}
		return nil
	}

	// compareKeys orders two rows that are both currently live in the heap.
	// sortKeyCol is 40 bytes, so take it by pointer: this runs on both sides of
	// every comparison.
	compareKeys := func(x, y rowIndex) int {
		for fp := 0; fp < nk; fp++ {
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

	writeRecord := func() error {
		rec := rb.Build()
		defer rec.Release()
		if rec.Len() > 0 {
			return rw.Write(rec)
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

	for h.len() > 0 {
		idx := h.pop()

		if hasLast && compareWithLast(idx) < 0 {
			return 0, merr.WrapErrDataIntegrityMsg(
				"input record is not sorted by the merge key: reader %d record %d row %d out of order, merge key fields %v",
				idx.ri, recNo[idx.ri], idx.i, sortedByFieldIDs)
		}
		saveLast(idx)

		if err := rb.appendColumns(outputColumns[idx.ri], int(idx.i), int(idx.i)+1); err != nil {
			return 0, err
		}
		numRows++

		// Due to current arrow impl (v12), the write performance is largely dependent on the batch size,
		//	small batch size will cause write performance degradation. To work around this issue, we accumulate
		//	records and write them in batches. This requires additional memory copy.
		if rb.GetSize() >= batchSize {
			if err := writeRecord(); err != nil {
				return 0, err
			}
		}

		pos[idx.ri]++
		if err := seedNext(int(idx.ri)); err != nil {
			return 0, err
		}
	}

	// write the last batch
	if rb.GetRowNum() > 0 {
		if err := writeRecord(); err != nil {
			return 0, err
		}
	}

	return numRows, nil
}

// ipcFileRecordReader reads a temporary on-disk Arrow IPC file produced during
// external (disk-spill) sort, one batch at a time, as a RecordReader.
type ipcFileRecordReader struct {
	f            *os.File
	fr           *ipc.FileReader
	schema       *schemapb.CollectionSchema
	batchIdx     int
	totalBatches int
}

// newIPCFileRecordReader opens the temp file and prepares for sequential batch reading.
func newIPCFileRecordReader(path string, alloc memory.Allocator, schema *schemapb.CollectionSchema) (RecordReader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	fr, err := ipc.NewFileReader(f, ipc.WithAllocator(alloc))
	if err != nil {
		f.Close()
		return nil, err
	}
	return &ipcFileRecordReader{
		f:            f,
		fr:           fr,
		schema:       schema,
		batchIdx:     0,
		totalBatches: fr.NumRecords(),
	}, nil
}

// Next returns the next Arrow Record batch, or io.EOF if all batches are consumed.
func (r *ipcFileRecordReader) Next() (Record, error) {
	if r.batchIdx >= r.totalBatches {
		return nil, io.EOF
	}

	arrowRec, err := r.fr.Record(r.batchIdx)
	if err != nil {
		return nil, err
	}
	r.batchIdx++

	// build FieldID -> column index mapping
	field2col := make(map[FieldID]int)
	nameToFieldID := map[string]FieldID{}
	if r.schema != nil {
		for _, f := range r.schema.GetFields() {
			nameToFieldID[f.GetName()] = f.GetFieldID()
		}
		for _, sf := range r.schema.GetStructArrayFields() {
			for _, f := range sf.GetFields() {
				nameToFieldID[f.GetName()] = f.GetFieldID()
			}
		}
	}

	for colIdx, f := range arrowRec.Schema().Fields() {
		if id, err := strconv.Atoi(f.Name); err == nil {
			field2col[FieldID(id)] = colIdx
			continue
		}
		if fid, ok := nameToFieldID[f.Name]; ok {
			field2col[fid] = colIdx
		}
	}

	return NewSimpleArrowRecord(arrowRec, field2col), nil
}

// Close closes both the file reader and the underlying file.
func (r *ipcFileRecordReader) Close() error {
	if err := r.fr.Close(); err != nil {
		r.f.Close()
		return err
	}
	return r.f.Close()
}
