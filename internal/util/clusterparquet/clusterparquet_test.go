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

package clusterparquet

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/apache/arrow/go/v17/parquet"
	"github.com/apache/arrow/go/v17/parquet/compress"
	"github.com/apache/arrow/go/v17/parquet/file"
	"github.com/apache/arrow/go/v17/parquet/pqarrow"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestCentroidsParquet8ColSingleRowGroupAndProjection(t *testing.T) {
	ctx := context.Background()
	rows := []clusterutil.CentroidRow{
		{
			GroupID: 100, ClusterLocalID: 1, DisableVersion: 0, FromLocalID: 2,
			RowCount: 500, SumNorm: 480.5, UnsplittableHotkey: false,
			Centroid: []float32{0.6, 0.8, 0.0, 0.0},
		},
		{
			GroupID: 100, ClusterLocalID: 2, DisableVersion: 3, FromLocalID: 0,
			RowCount: 10, SumNorm: 9.8, UnsplittableHotkey: true,
			Centroid: []float32{0.0, 0.0, 1.0, 0.0},
		},
		{
			GroupID: 200, ClusterLocalID: 1, DisableVersion: 0, FromLocalID: 0,
			RowCount: 0, SumNorm: 0.0, UnsplittableHotkey: false,
			Centroid: []float32{0.0, 0.0, 0.0, 1.0},
		},
	}

	raw, err := MarshalCentroidsParquet(rows, 5, "COSINE", 4)
	require.NoError(t, err)

	// Verify physical Parquet layout: single RowGroup, 8 leaf columns, and col 7 centroid is UNCOMPRESSED + PLAIN (no dictionary).
	pr, err := file.NewParquetReader(bytes.NewReader(raw))
	require.NoError(t, err)
	require.Equal(t, 1, pr.NumRowGroups())
	rg0 := pr.MetaData().RowGroup(0)
	require.Equal(t, 8, rg0.NumColumns())
	col7, err := rg0.ColumnChunk(7)
	require.NoError(t, err)
	require.Equal(t, compress.Codecs.Uncompressed, col7.Compression())
	for _, enc := range col7.Encodings() {
		require.NotEqual(t, parquet.Encodings.RLEDict, enc)
		require.NotEqual(t, parquet.Encodings.PlainDict, enc)
	}
	require.NoError(t, pr.Close())

	// Test SizedReaderAtSeeker (zero out-of-range ReadAt calls).
	rangeRead := func(_ context.Context, off, length int64) ([]byte, error) {
		if off < 0 || length < 0 || off+length > int64(len(raw)) {
			return nil, fmt.Errorf("out-of-bounds ReadAt off=%d len=%d size=%d", off, length, len(raw))
		}
		return raw[off : off+length], nil
	}

	sr1, err := NewSizedReaderAtSeeker(ctx, int64(len(raw)), rangeRead)
	require.NoError(t, err)
	gids, cids, err := ReadCentroidsRoutingColumns(ctx, sr1, 3)
	require.NoError(t, err)
	require.Equal(t, []int64{100, 100, 200}, gids)
	require.Equal(t, []int32{1, 2, 1}, cids)

	sr2, err := NewSizedReaderAtSeeker(ctx, int64(len(raw)), rangeRead)
	require.NoError(t, err)
	topo, err := ReadCentroidsShuffleTopology(ctx, sr2, 3)
	require.NoError(t, err)
	require.Equal(t, []int32{0, 3, 0}, topo.DisableVersions)

	sr3, err := NewSizedReaderAtSeeker(ctx, int64(len(raw)), rangeRead)
	require.NoError(t, err)
	vecs, err := ReadCentroidsVectorsOnly(ctx, sr3, 3, 4)
	require.NoError(t, err)
	require.Len(t, vecs, 12)
	require.InDelta(t, 0.6, vecs[0], 1e-6)
	require.InDelta(t, 1.0, vecs[11], 1e-6)

	sr4, err := NewSizedReaderAtSeeker(ctx, int64(len(raw)), rangeRead)
	require.NoError(t, err)
	meta, gotRows, err := ReadCentroidsAll(ctx, sr4)
	require.NoError(t, err)
	require.Equal(t, int64(5), meta.SnapshotVersion)
	require.Equal(t, "COSINE", meta.MetricType)
	require.Equal(t, int64(4), meta.Dim)
	require.Equal(t, 3, meta.NumCentroids)
	require.Equal(t, rows, gotRows)
}

func TestDeltaParquet5ColAndBounded16Pool(t *testing.T) {
	ctx := context.Background()
	files := make(map[string][]byte, 20)
	paths := make([]string, 0, 20)

	// Generate 20 delta files (+1 on 15 files, -1 on 5 files -> net +10) to exercise 16-worker bounded pool.
	for idx := 0; idx < 20; idx++ {
		sign := int64(1)
		if idx%4 == 0 {
			sign = -1
		}
		dir := []float32{0.6, 0.8}
		if sign < 0 {
			dir = []float32{-0.6, -0.8}
		}
		raw, err := MarshalDeltaParquet([]clusterutil.DeltaParquetRow{
			{
				GroupID:        10,
				ClusterLocalID: 1,
				DeltaN:         sign,
				DeltaNorm:      5.0,
				DeltaCentroid:  dir,
			},
		}, "L2", 2)
		require.NoError(t, err)

		if idx == 0 {
			pr, err := file.NewParquetReader(bytes.NewReader(raw))
			require.NoError(t, err)
			col4, err := pr.MetaData().RowGroup(0).ColumnChunk(4)
			require.NoError(t, err)
			require.Equal(t, compress.Codecs.Uncompressed, col4.Compression())
			require.NoError(t, pr.Close())
		}

		p := fmt.Sprintf("delta_%02d.parquet", idx)
		files[p] = raw
		paths = append(paths, p)
	}

	var netN int64
	sum := make([]float64, 2)
	err := StreamDeltaParquetFilesBounded(
		ctx,
		paths,
		func(_ context.Context, p string) ([]byte, error) {
			return files[p], nil
		},
		"L2",
		2,
		16,
		2,
		4,
		func(batch []clusterutil.DeltaParquetRow) error {
			for _, r := range batch {
				netN += r.DeltaN
				sum[0] += r.DeltaNorm * float64(r.DeltaCentroid[0])
				sum[1] += r.DeltaNorm * float64(r.DeltaCentroid[1])
			}
			return nil
		},
	)
	require.NoError(t, err)
	require.Equal(t, int64(10), netN)
	require.InDelta(t, 30.0, sum[0], 1e-5)
	require.InDelta(t, 40.0, sum[1], 1e-5)
}

func TestMCLVParquetAndTwoStepTailRead(t *testing.T) {
	ctx := context.Background()
	// Create an MCLV with 2,500 distinct cluster IDs (> 20 KB Base64 summary) to test BOTH 1-RTT and 2-RTT tail reads!
	cids := make([]int32, 3000)
	for i := range cids {
		cids[i] = int32((i % 2500) + 1)
	}
	raw, err := MarshalMCLVParquet(77, cids)
	require.NoError(t, err)

	rangeRead := func(_ context.Context, off, length int64) ([]byte, error) {
		if off < 0 || length < 0 || off+length > int64(len(raw)) {
			return nil, fmt.Errorf("out-of-bounds ReadAt off=%d len=%d size=%d", off, length, len(raw))
		}
		return raw[off : off+length], nil
	}

	// 1. Default 16 KiB initial tail read overflows on 2,500-bucket summary (> 26 KiB Base64) -> exact 2nd ReadAt (rttCount == 2).
	gid, numRows, entries, rtt2, err := ReadMCLVSummaryTwoStep(ctx, int64(len(raw)), clusterutil.DefaultMCLVTailReadBytes, rangeRead)
	require.NoError(t, err)
	require.Equal(t, 2, rtt2)
	require.Equal(t, int64(77), gid)
	require.Equal(t, int64(3000), numRows)
	require.Len(t, entries, 2500)

	// 2. Normal segment with <= 500 distinct clusters fits within 16 KiB -> 1 RTT!
	smallCIDs := []int32{5, 1, 5, 2, 1, 5}
	smallRaw, err := MarshalMCLVParquet(88, smallCIDs)
	require.NoError(t, err)
	smallRead := func(_ context.Context, off, length int64) ([]byte, error) {
		if off < 0 || length < 0 || off+length > int64(len(smallRaw)) {
			return nil, fmt.Errorf("out-of-bounds ReadAt off=%d len=%d size=%d", off, length, len(smallRaw))
		}
		return smallRaw[off : off+length], nil
	}
	gid1, rows1, entries1, rtt1, err := ReadMCLVSummaryTwoStep(ctx, int64(len(smallRaw)), clusterutil.DefaultMCLVTailReadBytes, smallRead)
	require.NoError(t, err)
	require.Equal(t, 1, rtt1)
	require.Equal(t, int64(88), gid1)
	require.Equal(t, int64(6), rows1)
	require.Equal(t, []clusterutil.ClusterSummaryEntry{
		{ClusterID: 1, RowCount: 2},
		{ClusterID: 2, RowCount: 1},
		{ClusterID: 5, RowCount: 3},
	}, entries1)

	// Full column decode matches physical row assignments 1:1.
	gotGroup, gotCIDs, err := UnmarshalMCLVParquet(smallRaw, 6)
	require.NoError(t, err)
	require.Equal(t, int64(88), gotGroup)
	require.Equal(t, smallCIDs, gotCIDs)

	// Reject 0 or MaxInt32 in MarshalMCLVParquet.
	_, err = MarshalMCLVParquet(88, []int32{0})
	require.Error(t, err)
	_, err = MarshalMCLVParquet(88, []int32{math.MaxInt32})
	require.Error(t, err)
}

func TestStreamDeltaParquetFilesBoundedDeterministicOrder(t *testing.T) {
	ctx := context.Background()
	files := make(map[string][]byte, 8)
	paths := make([]string, 0, 8)
	for idx := 0; idx < 8; idx++ {
		raw, err := MarshalDeltaParquet([]clusterutil.DeltaParquetRow{
			{
				GroupID:        int64(idx + 1),
				ClusterLocalID: 1,
				DeltaN:         1,
				DeltaNorm:      1.0,
				DeltaCentroid:  []float32{1.0, 0.0},
			},
		}, "L2", 2)
		require.NoError(t, err)
		name := fmt.Sprintf("ordered_%02d.parquet", idx)
		files[name] = raw
		paths = append(paths, name)
	}

	var gotGroupOrder []int64
	err := StreamDeltaParquetFilesBounded(
		ctx,
		paths,
		func(_ context.Context, name string) ([]byte, error) {
			// Early files sleep LONGER than later files, forcing out-of-order completion in workers!
			var idx int
			_, _ = fmt.Sscanf(name, "ordered_%02d.parquet", &idx)
			time.Sleep(time.Duration(8-idx) * 2 * time.Millisecond)
			return files[name], nil
		},
		"L2",
		2,
		16,
		2,
		8,
		func(batch []clusterutil.DeltaParquetRow) error {
			for _, r := range batch {
				gotGroupOrder = append(gotGroupOrder, r.GroupID)
			}
			return nil
		},
	)
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2, 3, 4, 5, 6, 7, 8}, gotGroupOrder)
}

type mapChunkRangeReader map[string][]byte

func (m mapChunkRangeReader) ReadAt(ctx context.Context, filePath string, off, length int64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	raw, ok := m[filePath]
	if !ok {
		return nil, fmt.Errorf("file not found: %s", filePath)
	}
	if off < 0 || length < 0 || off+length > int64(len(raw)) {
		return nil, fmt.Errorf("out-of-bounds ReadAt(%s, %d, %d)", filePath, off, length)
	}
	return raw[off : off+length], nil
}

func TestStreamDeltaParquetCancellationErrorPropagationAndBoundedReader(t *testing.T) {
	files := make(mapChunkRangeReader, 6)
	sizes := make(map[string]int64, 6)
	paths := make([]string, 0, 6)
	for idx := 0; idx < 6; idx++ {
		raw, err := MarshalDeltaParquet([]clusterutil.DeltaParquetRow{
			{GroupID: int64(idx + 1), ClusterLocalID: 1, DeltaN: 1, DeltaNorm: 1.0, DeltaCentroid: []float32{1, 0}},
			{GroupID: int64(idx + 1), ClusterLocalID: 2, DeltaN: 2, DeltaNorm: 2.0, DeltaCentroid: []float32{0, 1}},
		}, "L2", 2)
		require.NoError(t, err)
		p := fmt.Sprintf("stream_%02d.parquet", idx)
		files[p] = raw
		sizes[p] = int64(len(raw))
		paths = append(paths, p)
	}

	// 1. Pre-canceled context must return context.Canceled immediately with 0 readFile calls (NEVER nil).
	preCtx, preCancel := context.WithCancel(context.Background())
	preCancel()
	var readCalls atomic.Int32
	err := StreamDeltaParquetFilesBounded(
		preCtx,
		paths,
		func(_ context.Context, p string) ([]byte, error) {
			readCalls.Add(1)
			return files[p], nil
		},
		"L2",
		2,
		4,
		1,
		4,
		func([]clusterutil.DeltaParquetRow) error { return nil },
	)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, readCalls.Load())

	// 2. Mid-stream cancellation after consuming the first batch must return context.Canceled (NEVER nil).
	midCtx, midCancel := context.WithCancel(context.Background())
	defer midCancel()
	consumedBatches := 0
	err = StreamDeltaParquetFilesBounded(
		midCtx,
		paths,
		func(rCtx context.Context, p string) ([]byte, error) {
			if err := rCtx.Err(); err != nil {
				return nil, err
			}
			return files[p], nil
		},
		"L2",
		2,
		4,
		1,
		4,
		func([]clusterutil.DeltaParquetRow) error {
			consumedBatches++
			if consumedBatches == 1 {
				midCancel()
			}
			return nil
		},
	)
	require.ErrorIs(t, err, context.Canceled)

	// 3. Out-of-order later-slot failure must propagate the genuine ErrDataIntegrity / storage error,
	// NEVER masked as context.Canceled by an earlier slow slot!
	sentinelErr := merr.WrapErrDataIntegrityMsg("corrupt delta object in slot 3")
	err = StreamDeltaParquetFilesBounded(
		context.Background(),
		paths,
		func(rCtx context.Context, p string) ([]byte, error) {
			if p == paths[3] {
				return nil, sentinelErr
			}
			// Slot 0..2 block until workCtx is canceled by slot 3's failure, then return rCtx.Err() (context.Canceled).
			select {
			case <-time.After(40 * time.Millisecond):
				return files[p], nil
			case <-rCtx.Done():
				return nil, rCtx.Err()
			}
		},
		"L2",
		2,
		6,
		1,
		6,
		func([]clusterutil.DeltaParquetRow) error { return nil },
	)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.False(t, errors.Is(err, context.Canceled))

	// 4. SizedReaderAtSeeker bounded streaming via StreamDeltaParquetReadersBounded (zero whole-file []byte reads).
	var totalRows int64
	err = StreamDeltaParquetReadersBounded(
		context.Background(),
		paths,
		NewSizedDeltaReaderOpener(files, sizes),
		"L2",
		2,
		4,
		1,
		4,
		func(batch []clusterutil.DeltaParquetRow) error {
			for _, r := range batch {
				totalRows += r.DeltaN
			}
			return nil
		},
	)
	require.NoError(t, err)
	require.Equal(t, int64(18), totalRows)
}

func TestCentroidsLineageValidationAndBoundsSafety(t *testing.T) {
	ctx := context.Background()

	// 1. Orphan FromLocalID (no parent 2 in group 100) rejected on Marshal.
	_, err := MarshalCentroidsParquet([]clusterutil.CentroidRow{
		{GroupID: 100, ClusterLocalID: 1, DisableVersion: 0, FromLocalID: 2, Centroid: []float32{1, 0}},
	}, 2, "L2", 2)
	require.ErrorIs(t, err, merr.ErrServiceInternal)

	// 2. Cross-group FromLocalID (parent 2 disabled in group 100, referenced from group 200) rejected on Marshal.
	_, err = MarshalCentroidsParquet([]clusterutil.CentroidRow{
		{GroupID: 100, ClusterLocalID: 1, DisableVersion: 0, FromLocalID: 0, Centroid: []float32{1, 0}},
		{GroupID: 100, ClusterLocalID: 2, DisableVersion: 1, FromLocalID: 0, Centroid: []float32{0, 1}},
		{GroupID: 200, ClusterLocalID: 1, DisableVersion: 0, FromLocalID: 2, Centroid: []float32{1, 0}},
	}, 2, "L2", 2)
	require.ErrorIs(t, err, merr.ErrServiceInternal)

	// 3. Active (non-disabled) parent in same group rejected on Marshal.
	_, err = MarshalCentroidsParquet([]clusterutil.CentroidRow{
		{GroupID: 100, ClusterLocalID: 1, DisableVersion: 0, FromLocalID: 2, Centroid: []float32{1, 0}},
		{GroupID: 100, ClusterLocalID: 2, DisableVersion: 0, FromLocalID: 0, Centroid: []float32{0, 1}},
	}, 2, "L2", 2)
	require.ErrorIs(t, err, merr.ErrServiceInternal)

	// 4. ReadCentroidsAll also rejects cross-group / missing parent on persisted Parquet bytes.
	mem := memory.DefaultAllocator
	sc := centroidsArrowSchema(2)
	bldr := array.NewRecordBuilder(mem, sc)
	defer bldr.Release()
	bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{100}, nil)
	bldr.Field(1).(*array.Int32Builder).AppendValues([]int32{1}, nil)
	bldr.Field(2).(*array.Int32Builder).AppendValues([]int32{0}, nil)
	bldr.Field(3).(*array.Int32Builder).AppendValues([]int32{2}, nil) // nonexistent parent 2
	bldr.Field(4).(*array.Int64Builder).AppendValues([]int64{10}, nil)
	bldr.Field(5).(*array.Float64Builder).AppendValues([]float64{0}, nil)
	bldr.Field(6).(*array.BooleanBuilder).AppendValues([]bool{false}, nil)
	fslB := bldr.Field(7).(*array.FixedSizeListBuilder)
	fslB.Append(true)
	fslB.ValueBuilder().(*array.Float32Builder).AppendValues([]float32{1, 0}, nil)
	rec := bldr.NewRecord()
	defer rec.Release()

	var badBuf bytes.Buffer
	fw, err := pqarrow.NewFileWriter(sc, &badBuf, centroidsWriterProperties(1), pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem), pqarrow.WithStoreSchema()))
	require.NoError(t, err)
	for _, kv := range [][2]string{
		{CentroidsKVFormatVersion, CentroidsParquetFormatVersion},
		{CentroidsKVSnapshotVersion, "2"},
		{CentroidsKVMetricType, "L2"},
		{CentroidsKVDim, "2"},
		{CentroidsKVNumCentroids, "1"},
	} {
		require.NoError(t, fw.AppendKeyValueMetadata(kv[0], kv[1]))
	}
	require.NoError(t, fw.Write(rec))
	require.NoError(t, fw.Close())

	_, _, err = ReadCentroidsAll(ctx, bytes.NewReader(badBuf.Bytes()))
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	// 5. extractFixedSizeFloat32Array bounds check on corrupted child buffer length.
	shortVals := array.NewFloat32Data(array.NewData(
		fslB.ValueBuilder().Type(), 1, []*memory.Buffer{nil, memory.NewBufferBytes(make([]byte, 4))}, nil, 0, 0,
	))
	defer shortVals.Release()
	corruptFSL := array.NewFixedSizeListData(array.NewData(
		sc.Field(7).Type, 2, []*memory.Buffer{nil}, []arrow.ArrayData{shortVals.Data()}, 0, 0,
	))
	defer corruptFSL.Release()
	_, err = extractFixedSizeFloat32Array(corruptFSL, 2)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestDeltaUnitDirectionMCLVHistogramAndPageCRCs(t *testing.T) {
	ctx := context.Background()

	// 1. F14: MarshalDeltaParquet and StreamDeltaParquetBatches reject non-unit delta_centroid when delta_norm > 0.
	_, err := MarshalDeltaParquet([]clusterutil.DeltaParquetRow{
		{GroupID: 1, ClusterLocalID: 1, DeltaN: 1, DeltaNorm: 1.0, DeltaCentroid: []float32{2.0}},
	}, "L2", 1)
	require.ErrorIs(t, err, merr.ErrServiceInternal)

	// Craft a valid-CRC Delta Parquet whose payload has delta_norm=1.0, delta_centroid=[2.0] and verify reader rejects it.
	mem := memory.DefaultAllocator
	dsc := deltaArrowSchema(1)
	db := array.NewRecordBuilder(mem, dsc)
	defer db.Release()
	db.Field(0).(*array.Int64Builder).Append(1)
	db.Field(1).(*array.Int32Builder).Append(1)
	db.Field(2).(*array.Int64Builder).Append(1)
	db.Field(3).(*array.Float64Builder).Append(1.0)
	dfsl := db.Field(4).(*array.FixedSizeListBuilder)
	dfsl.Append(true)
	dfsl.ValueBuilder().(*array.Float32Builder).Append(2.0)
	drec := db.NewRecord()
	defer drec.Release()

	var rawDeltaNoCRC bytes.Buffer
	dfw, err := pqarrow.NewFileWriter(dsc, &rawDeltaNoCRC, deltaWriterProperties(1), pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem), pqarrow.WithStoreSchema()))
	require.NoError(t, err)
	require.NoError(t, dfw.AppendKeyValueMetadata(DeltaKVFormatVersion, DeltaParquetFormatVersion))
	require.NoError(t, dfw.AppendKeyValueMetadata(DeltaKVMetricType, "L2"))
	require.NoError(t, dfw.AppendKeyValueMetadata(DeltaKVDim, "1"))
	require.NoError(t, dfw.Write(drec))
	require.NoError(t, dfw.Close())

	// Missing page CRC is rejected immediately by StreamDeltaParquetBatches.
	err = StreamDeltaParquetBatches(ctx, rawDeltaNoCRC.Bytes(), "L2", 1, 16, func([]clusterutil.DeltaParquetRow) error { return nil })
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	// Even with valid page CRCs, non-unit delta_centroid=[2.0] with delta_norm=1.0 is rejected on read.
	badUnitWithCRC, err := injectParquetPageCRCs(rawDeltaNoCRC.Bytes())
	require.NoError(t, err)
	err = StreamDeltaParquetBatches(ctx, badUnitWithCRC, "L2", 1, 16, func([]clusterutil.DeltaParquetRow) error { return nil })
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	// 2. F15: UnmarshalMCLVParquet rejects mismatch between column 0 [1, 1, 1] and footer summary [(2, 3)].
	msc := mclvArrowSchema()
	mb := array.NewRecordBuilder(mem, msc)
	defer mb.Release()
	mb.Field(0).(*array.Int32Builder).AppendValues([]int32{1, 1, 1}, nil)
	mrec := mb.NewRecord()
	defer mrec.Release()

	fakeSummary, err := clusterutil.EncodeMCLVSummaryBase64([]int32{2, 2, 2})
	require.NoError(t, err)
	var rawMCLVNoCRC bytes.Buffer
	mfw, err := pqarrow.NewFileWriter(msc, &rawMCLVNoCRC, mclvWriterProperties(3), pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem)))
	require.NoError(t, err)
	require.NoError(t, mfw.AppendKeyValueMetadata(MCLVKVFormatVersion, MCLVParquetFormatVersion))
	require.NoError(t, mfw.AppendKeyValueMetadata(MCLVKVGroupID, "7"))
	require.NoError(t, mfw.AppendKeyValueMetadata(MCLVKVNumRows, strconv.Itoa(3)))
	require.NoError(t, mfw.AppendKeyValueMetadata(MCLVKVSummary, fakeSummary))
	require.NoError(t, mfw.Write(mrec))
	require.NoError(t, mfw.Close())

	// Missing page CRC on MCLV is rejected.
	_, _, err = UnmarshalMCLVParquet(rawMCLVNoCRC.Bytes(), 3)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	// With valid page CRCs, contradictory footer summary [(2, 3)] vs column [1, 1, 1] is rejected!
	contradictoryMCLV, err := injectParquetPageCRCs(rawMCLVNoCRC.Bytes())
	require.NoError(t, err)
	_, _, err = UnmarshalMCLVParquet(contradictoryMCLV, 3)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	// 3. F16: Inspect physical Parquet page headers of MarshalDeltaParquet (all 5 columns) and MarshalMCLVParquet.
	validDelta, err := MarshalDeltaParquet([]clusterutil.DeltaParquetRow{
		{GroupID: 10, ClusterLocalID: 1, DeltaN: 3, DeltaNorm: 5.0, DeltaCentroid: []float32{0.6, 0.8}},
	}, "L2", 2)
	require.NoError(t, err)
	assertAllParquetPagesCarryValidCRC(t, validDelta, 5)

	validMCLV, err := MarshalMCLVParquet(10, []int32{1, 2, 1, 3})
	require.NoError(t, err)
	assertAllParquetPagesCarryValidCRC(t, validMCLV, 1)

	// Flipping the sign bit of +0.6 -> -0.6 in the uncompressed delta_centroid page payload (not footer stats!)
	// keeps the vector finite AND unit-norm (||[-0.6, 0.8]||_2 == 1.0), so ONLY PageHeader.crc detects the corruption!
	prDelta, err := file.NewParquetReader(bytes.NewReader(validDelta))
	require.NoError(t, err)
	col4Meta := prDelta.MetaData().RowGroups[0].Columns[4].GetMetaData()
	col4Start := int(col4Meta.GetDataPageOffset())
	col4End := col4Start + int(col4Meta.GetTotalCompressedSize())
	require.NoError(t, prDelta.Close())

	var pos06 [4]byte
	binary.LittleEndian.PutUint32(pos06[:], math.Float32bits(0.6))
	corruptedDelta := append([]byte(nil), validDelta...)
	relIdx := bytes.LastIndex(corruptedDelta[col4Start:col4End], pos06[:])
	require.Greater(t, relIdx, 0)
	corruptedDelta[col4Start+relIdx+3] ^= 0x80 // +0.6 -> -0.6 inside column 4's data page payload
	err = StreamDeltaParquetBatches(ctx, corruptedDelta, "L2", 2, 16, func([]clusterutil.DeltaParquetRow) error { return nil })
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	// Cross-verify wire-level PageHeader.crc interoperability against Arrow C++ (PyArrow page_checksum_verification=True) when available.
	if _, lookErr := exec.LookPath("python3"); lookErr == nil {
		if probe := exec.Command("python3", "-c", "import pyarrow.parquet"); probe.Run() == nil {
			tmpDir := t.TempDir()
			deltaPath := filepath.Join(tmpDir, "valid_delta.parquet")
			badDeltaPath := filepath.Join(tmpDir, "bad_delta.parquet")
			mclvPath := filepath.Join(tmpDir, "valid_mclv.parquet")
			require.NoError(t, os.WriteFile(deltaPath, validDelta, 0o600))
			require.NoError(t, os.WriteFile(badDeltaPath, corruptedDelta, 0o600))
			require.NoError(t, os.WriteFile(mclvPath, validMCLV, 0o600))

			script := `
import sys, pyarrow.parquet as pq
t1 = pq.ParquetFile(sys.argv[1], page_checksum_verification=True).read()
assert t1.num_rows == 1 and t1.num_columns == 5
t2 = pq.ParquetFile(sys.argv[3], page_checksum_verification=True).read()
assert t2.num_rows == 4 and t2.num_columns == 1
try:
    pq.ParquetFile(sys.argv[2], page_checksum_verification=True).read()
except Exception as e:
    assert "CRC" in str(e).upper() or "CHECKSUM" in str(e).upper(), f"unexpected error: {e}"
else:
    raise AssertionError("expected PyArrow CRC verification failure on corrupted delta")
`
			out, pyErr := exec.Command("python3", "-c", script, deltaPath, badDeltaPath, mclvPath).CombinedOutput() //nolint:gosec // test-only pyarrow CRC interop check on t.TempDir paths
			require.NoError(t, pyErr, "PyArrow page_checksum_verification failed: %s", string(out))
		}
	}
}

func assertAllParquetPagesCarryValidCRC(t *testing.T, raw []byte, wantCols int) {
	t.Helper()
	pr, err := file.NewParquetReader(bytes.NewReader(raw))
	require.NoError(t, err)
	defer pr.Close()

	fmd := pr.MetaData()
	require.Equal(t, 1, len(fmd.RowGroups))
	rg := fmd.RowGroups[0]
	require.Equal(t, wantCols, len(rg.Columns))

	for colIdx, cc := range rg.Columns {
		cm := cc.GetMetaData()
		require.NotNil(t, cm)
		start := cm.GetDataPageOffset()
		if cm.IsSetDictionaryPageOffset() && cm.GetDictionaryPageOffset() > 0 && cm.GetDictionaryPageOffset() < start {
			start = cm.GetDictionaryPageOffset()
		}
		end := start + cm.GetTotalCompressedSize()
		pageCount := 0
		for pos := start; pos < end; {
			hdr, complete, pErr := parseParquetPageHeader(raw[pos:end])
			require.NoError(t, pErr)
			require.True(t, complete)
			require.True(t, hdr.hasCRC, "column %d page at %d missing PageHeader.crc", colIdx, pos)
			payload := raw[pos+int64(hdr.headerLen) : pos+int64(hdr.headerLen)+int64(hdr.compressedSize)]
			require.Equal(t, int32(crc32.ChecksumIEEE(payload)), hdr.crc, "column %d page CRC mismatch", colIdx)
			pos += int64(hdr.headerLen) + int64(hdr.compressedSize)
			pageCount++
		}
		require.GreaterOrEqual(t, pageCount, 1, "column %d had 0 pages", colIdx)
	}
}

func TestParquetTransportAndContextErrorsNotWrappedAsDataIntegrity(t *testing.T) {
	ctx := context.Background()
	validDelta, err := MarshalDeltaParquet([]clusterutil.DeltaParquetRow{
		{GroupID: 10, ClusterLocalID: 1, DeltaN: 1, DeltaNorm: 1.0, DeltaCentroid: []float32{1, 0}},
	}, "L2", 2)
	require.NoError(t, err)

	validCentroids, err := MarshalCentroidsParquet([]clusterutil.CentroidRow{
		{GroupID: 10, ClusterLocalID: 1, RowCount: 5, Centroid: []float32{1, 0}},
	}, 1, "L2", 2)
	require.NoError(t, err)

	for _, tc := range []struct {
		name      string
		injectErr error
		wantIs    error
	}{
		{name: "io_failed", injectErr: merr.WrapErrIoFailed("test/path", errors.New("s3 503 slow down")), wantIs: merr.ErrIoFailed},
		{name: "deadline_exceeded", injectErr: context.DeadlineExceeded, wantIs: context.DeadlineExceeded},
		{name: "canceled", injectErr: context.Canceled, wantIs: context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// 1. Failure on initial footer read AND failure on 2nd (column) read for >128KB or forced mid-read failure.
			failImmediate := func(_ context.Context, _, _ int64) ([]byte, error) {
				return nil, tc.injectErr
			}
			srDelta, err := NewSizedReaderAtSeeker(ctx, int64(len(validDelta)), failImmediate)
			require.NoError(t, err)
			err = StreamDeltaParquetReaderBatches(ctx, srDelta, "L2", 2, 16, func([]clusterutil.DeltaParquetRow) error { return nil })
			require.ErrorIs(t, err, tc.wantIs)
			require.False(t, errors.Is(err, merr.ErrDataIntegrity), "got unexpected ErrDataIntegrity: %v", err)

			// Bounded pool preserves retryable / deadline errors without ErrDataIntegrity.
			err = StreamDeltaParquetReadersBounded(
				ctx,
				[]string{"d0.parquet"},
				func(rCtx context.Context, _ string) (parquet.ReaderAtSeeker, io.Closer, error) {
					sr, sErr := NewSizedReaderAtSeeker(rCtx, int64(len(validDelta)), failImmediate)
					return sr, io.NopCloser(nil), sErr
				},
				"L2", 2, 2, 16, 4,
				func([]clusterutil.DeltaParquetRow) error { return nil },
			)
			require.ErrorIs(t, err, tc.wantIs)
			require.False(t, errors.Is(err, merr.ErrDataIntegrity), "got unexpected ErrDataIntegrity: %v", err)

			// Centroids readers: footer read failure and column projection failure.
			for pass := 0; pass < 2; pass++ {
				makeCentroidsSR := func() *SizedReaderAtSeeker {
					var calls atomic.Int32
					sr, sErr := NewSizedReaderAtSeeker(ctx, int64(len(validCentroids)), func(_ context.Context, off, length int64) ([]byte, error) {
						c := calls.Add(1)
						if pass == 0 || c >= 2 {
							return nil, tc.injectErr
						}
						return validCentroids[off : off+length], nil
					})
					require.NoError(t, sErr)
					return sr
				}

				_, _, cErr := ReadCentroidsRoutingColumns(ctx, makeCentroidsSR(), 1)
				require.ErrorIs(t, cErr, tc.wantIs)
				require.False(t, errors.Is(cErr, merr.ErrDataIntegrity))

				_, cErr = ReadCentroidsShuffleTopology(ctx, makeCentroidsSR(), 1)
				require.ErrorIs(t, cErr, tc.wantIs)
				require.False(t, errors.Is(cErr, merr.ErrDataIntegrity))

				_, cErr = ReadCentroidsVectorsOnly(ctx, makeCentroidsSR(), 1, 2)
				require.ErrorIs(t, cErr, tc.wantIs)
				require.False(t, errors.Is(cErr, merr.ErrDataIntegrity))

				_, _, cErr = ReadCentroidsAll(ctx, makeCentroidsSR())
				require.ErrorIs(t, cErr, tc.wantIs)
				require.False(t, errors.Is(cErr, merr.ErrDataIntegrity))
			}
		})
	}

	// Sibling workCtx context.Canceled on slot 0 must NEVER overwrite parentCtx context.DeadlineExceeded recorded on slot 2.
	dlCtx, dlCancel := context.WithDeadline(context.Background(), time.Now().Add(25*time.Millisecond))
	defer dlCancel()
	slot2Started := make(chan struct{})
	err = StreamDeltaParquetFilesBounded(
		dlCtx,
		[]string{"s0.parquet", "s1.parquet", "s2.parquet"},
		func(rCtx context.Context, p string) ([]byte, error) {
			if p == "s2.parquet" {
				close(slot2Started)
				<-dlCtx.Done()
				return nil, dlCtx.Err() // context.DeadlineExceeded
			}
			<-slot2Started
			<-rCtx.Done()
			// Simulate sibling returning workCtx's context.Canceled after parentCtx deadline also expired.
			return nil, context.Canceled
		},
		"L2", 2, 4, 16, 4,
		func([]clusterutil.DeltaParquetRow) error { return nil },
	)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.False(t, errors.Is(err, merr.ErrDataIntegrity))
}

func rewriteParquetFooter(t *testing.T, raw []byte, mutate func(pr *file.Reader)) []byte {
	t.Helper()
	pr, err := file.NewParquetReader(bytes.NewReader(raw))
	require.NoError(t, err)
	defer pr.Close()

	footerLen := int(binary.LittleEndian.Uint32(raw[len(raw)-8 : len(raw)-4]))
	bodyEnd := len(raw) - 8 - footerLen
	mutate(pr)
	footerBytes, err := pr.MetaData().Serialize(context.Background())
	require.NoError(t, err)

	out := make([]byte, 0, bodyEnd+len(footerBytes)+8)
	out = append(out, raw[:bodyEnd]...)
	out = append(out, footerBytes...)
	var tail [8]byte
	binary.LittleEndian.PutUint32(tail[:4], uint32(len(footerBytes)))
	copy(tail[4:], parquetMagic)
	out = append(out, tail[:]...)
	return out
}

func TestPageCRCOverflowEmptyDeltaAndSinglePassRemoteRead(t *testing.T) {
	ctx := context.Background()
	validDelta, err := MarshalDeltaParquet([]clusterutil.DeltaParquetRow{
		{GroupID: 10, ClusterLocalID: 1, DeltaN: 2, DeltaNorm: 5.0, DeltaCentroid: []float32{0.6, 0.8}},
	}, "L2", 2)
	require.NoError(t, err)

	// 1. F4: Signed int64 overflow in ColumnMetaData.TotalCompressedSize (colStart + colLen wraps negative) must fail with ErrDataIntegrity.
	overflowDelta := rewriteParquetFooter(t, validDelta, func(pr *file.Reader) {
		cm := pr.MetaData().RowGroups[0].Columns[0].GetMetaData()
		colStart := cm.GetDataPageOffset()
		if cm.IsSetDictionaryPageOffset() && cm.GetDictionaryPageOffset() > 0 && cm.GetDictionaryPageOffset() < colStart {
			colStart = cm.GetDictionaryPageOffset()
		}
		cm.TotalCompressedSize = math.MaxInt64 - colStart + 16
	})
	prOverflow, err := file.NewParquetReader(bytes.NewReader(overflowDelta))
	require.NoError(t, err)
	require.ErrorIs(t, verifyParquetPageCRCs(ctx, bytes.NewReader(overflowDelta), prOverflow.MetaData(), true), merr.ErrDataIntegrity)
	require.NoError(t, prOverflow.Close())
	err = StreamDeltaParquetBatches(ctx, overflowDelta, "L2", 2, 16, func([]clusterutil.DeltaParquetRow) error { return nil })
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	// 2. F4: Non-positive / 0-byte ColumnChunk must fail with ErrDataIntegrity.
	zeroLenDelta := rewriteParquetFooter(t, validDelta, func(pr *file.Reader) {
		pr.MetaData().RowGroups[0].Columns[0].GetMetaData().TotalCompressedSize = 0
	})
	err = StreamDeltaParquetBatches(ctx, zeroLenDelta, "L2", 2, 16, func([]clusterutil.DeltaParquetRow) error { return nil })
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	// 3. F7: Corrupted Delta file with 0 RowGroups or mismatched NumRows must fail with ErrDataIntegrity (never silently succeed with 0 batches).
	emptyRGDelta := rewriteParquetFooter(t, validDelta, func(pr *file.Reader) {
		pr.MetaData().RowGroups = nil
		pr.MetaData().NumRows = 0
	})
	err = StreamDeltaParquetBatches(ctx, emptyRGDelta, "L2", 2, 16, func([]clusterutil.DeltaParquetRow) error { return nil })
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	inflatedRowsDelta := rewriteParquetFooter(t, validDelta, func(pr *file.Reader) {
		pr.MetaData().NumRows = 5
	})
	err = StreamDeltaParquetBatches(ctx, inflatedRowsDelta, "L2", 2, 16, func([]clusterutil.DeltaParquetRow) error { return nil })
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	// 4. F8: Remote ReadAt byte count on StreamDeltaParquetReaderBatches is ~1x file size (never 2x) for both small and multi-MiB files!
	for _, tc := range []struct {
		name string
		rows int
		dim  int
	}{
		{name: "small_10_rows", rows: 10, dim: 8},
		{name: "medium_1000_rows", rows: 1000, dim: 64},
		{name: "large_multi_mib_3000_rows", rows: 3000, dim: 256}, // > 3 MiB uncompressed vector column (> maxCoalescedRowGroupBytes)
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := make([]clusterutil.DeltaParquetRow, tc.rows)
			vec := make([]float32, tc.dim)
			vec[0] = 1.0
			for i := 0; i < tc.rows; i++ {
				in[i] = clusterutil.DeltaParquetRow{
					GroupID:        int64(i/64 + 1),
					ClusterLocalID: int32(i%64 + 1),
					DeltaN:         1,
					DeltaNorm:      1.0,
					DeltaCentroid:  vec,
				}
			}
			raw, mErr := MarshalDeltaParquet(in, "L2", int64(tc.dim))
			require.NoError(t, mErr)

			var bytesRead atomic.Int64
			sr, sErr := NewSizedReaderAtSeeker(ctx, int64(len(raw)), func(_ context.Context, off, length int64) ([]byte, error) {
				bytesRead.Add(length)
				return raw[off : off+length], nil
			})
			require.NoError(t, sErr)

			gotRows := 0
			sErr = StreamDeltaParquetReaderBatches(ctx, sr, "L2", int64(tc.dim), 512, func(batch []clusterutil.DeltaParquetRow) error {
				gotRows += len(batch)
				return nil
			})
			require.NoError(t, sErr)
			require.Equal(t, tc.rows, gotRows)
			// Single-pass verification + decode must read <= 1.05x file size (never ~2x!).
			maxAllowed := int64(float64(len(raw))*1.05) + 4096
			require.LessOrEqual(t, bytesRead.Load(), maxAllowed, "fileSize=%d bytesRead=%d", len(raw), bytesRead.Load())
		})
	}
}

func TestCentroidsStrictAscendingOrderAndTamperedHugeDimSafety(t *testing.T) {
	ctx := context.Background()
	mem := memory.DefaultAllocator

	// 1. F9: Persisted centroids.parquet with out-of-order rows (8,1), (7,2), (7,1) must be rejected by all readers.
	sc := centroidsArrowSchema(2)
	bldr := array.NewRecordBuilder(mem, sc)
	defer bldr.Release()
	bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{8, 7, 7}, nil)
	bldr.Field(1).(*array.Int32Builder).AppendValues([]int32{1, 2, 1}, nil)
	bldr.Field(2).(*array.Int32Builder).AppendValues([]int32{0, 0, 0}, nil)
	bldr.Field(3).(*array.Int32Builder).AppendValues([]int32{0, 0, 0}, nil)
	bldr.Field(4).(*array.Int64Builder).AppendValues([]int64{1, 1, 1}, nil)
	bldr.Field(5).(*array.Float64Builder).AppendValues([]float64{0, 0, 0}, nil)
	bldr.Field(6).(*array.BooleanBuilder).AppendValues([]bool{false, false, false}, nil)
	fslB := bldr.Field(7).(*array.FixedSizeListBuilder)
	for i := 0; i < 3; i++ {
		fslB.Append(true)
		fslB.ValueBuilder().(*array.Float32Builder).AppendValues([]float32{1, 0}, nil)
	}
	rec := bldr.NewRecord()
	defer rec.Release()

	var unsortedBuf bytes.Buffer
	fw, err := pqarrow.NewFileWriter(sc, &unsortedBuf, centroidsWriterProperties(3), pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem), pqarrow.WithStoreSchema()))
	require.NoError(t, err)
	for _, kv := range [][2]string{
		{CentroidsKVFormatVersion, CentroidsParquetFormatVersion},
		{CentroidsKVSnapshotVersion, "1"},
		{CentroidsKVMetricType, "L2"},
		{CentroidsKVDim, "2"},
		{CentroidsKVNumCentroids, "3"},
	} {
		require.NoError(t, fw.AppendKeyValueMetadata(kv[0], kv[1]))
	}
	require.NoError(t, fw.Write(rec))
	require.NoError(t, fw.Close())

	_, _, err = ReadCentroidsRoutingColumns(ctx, bytes.NewReader(unsortedBuf.Bytes()), 3)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	_, err = ReadCentroidsShuffleTopology(ctx, bytes.NewReader(unsortedBuf.Bytes()), 3)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	_, _, err = ReadCentroidsAll(ctx, bytes.NewReader(unsortedBuf.Bytes()))
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	// 2. F10: Small persisted centroids.parquet (10 rows of physical dim=2) with tampered footer dim=math.MaxInt32
	// must fail immediately with ErrDataIntegrity without pre-allocating ~85 GiB!
	rows := make([]clusterutil.CentroidRow, 10)
	for i := range rows {
		rows[i] = clusterutil.CentroidRow{
			GroupID:        1,
			ClusterLocalID: int32(i + 1),
			RowCount:       1,
			Centroid:       []float32{1, 0},
		}
	}
	validSmall, err := MarshalCentroidsParquet(rows, 1, "L2", 2)
	require.NoError(t, err)
	hugeDimRaw := rewriteParquetFooter(t, validSmall, func(pr *file.Reader) {
		hugeStr := strconv.Itoa(math.MaxInt32)
		for _, entry := range pr.MetaData().KeyValueMetadata() {
			if entry != nil && entry.Key == CentroidsKVDim {
				entry.Value = &hugeStr
			}
		}
	})
	_, err = ReadCentroidsVectorsOnly(ctx, bytes.NewReader(hugeDimRaw), 10, 0)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	_, _, err = ReadCentroidsAll(ctx, bytes.NewReader(hugeDimRaw))
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}
