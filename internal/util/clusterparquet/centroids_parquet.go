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
	"math"
	"strconv"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/apache/arrow/go/v17/parquet"
	"github.com/apache/arrow/go/v17/parquet/compress"
	"github.com/apache/arrow/go/v17/parquet/file"
	"github.com/apache/arrow/go/v17/parquet/pqarrow"

	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	CentroidsParquetFormatVersion = "1"

	CentroidsKVFormatVersion   = "cluster.centroids.format_version"
	CentroidsKVSnapshotVersion = "cluster.centroids.snapshot_version"
	CentroidsKVMetricType      = "cluster.centroids.metric_type"
	CentroidsKVDim             = "cluster.centroids.dim"
	CentroidsKVNumCentroids    = "cluster.centroids.num_centroids"
)

// CentroidsMeta holds the validated UTF-8 Footer metadata of centroids.parquet.
type CentroidsMeta struct {
	SnapshotVersion int64
	MetricType      string
	Dim             int64
	NumCentroids    int
}

func centroidsArrowSchema(dim int) *arrow.Schema {
	// Note: Apache Arrow Go v17 pqarrow hardcodes child Nullable=true in schema.go:361 for FIXED_SIZE_LIST
	// while inheriting outer field.Nullable in path_builder.go:400; setting Nullable=true on the Arrow
	// FixedSizeList wrapper aligns Parquet max_def_level=3 across Go and C++ while Marshal/Read enforce 0 nulls.
	return arrow.NewSchema([]arrow.Field{
		{Name: "group_id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "cluster_local_id", Type: arrow.PrimitiveTypes.Int32, Nullable: false},
		{Name: "disable_version", Type: arrow.PrimitiveTypes.Int32, Nullable: false},
		{Name: "from_local_id", Type: arrow.PrimitiveTypes.Int32, Nullable: false},
		{Name: "row_count", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "sum_norm", Type: arrow.PrimitiveTypes.Float64, Nullable: false},
		{Name: "unsplittable_hotkey", Type: arrow.FixedWidthTypes.Boolean, Nullable: false},
		{Name: "centroid", Type: arrow.FixedSizeListOf(int32(dim), arrow.PrimitiveTypes.Float32), Nullable: true},
	}, nil)
}

func centroidsWriterProperties(numRows int) *parquet.WriterProperties {
	opts := []parquet.WriterProperty{
		parquet.WithDataPageVersion(parquet.DataPageV2),
		parquet.WithMaxRowGroupLength(int64(max(1, numRows))),
		parquet.WithCompression(compress.Codecs.Zstd),
		parquet.WithDictionaryDefault(false),
		// Col 0: group_id (RLE_DICTIONARY + Zstd)
		parquet.WithDictionaryFor("group_id", true),
		// Col 1: cluster_local_id (DELTA_BINARY_PACKED + Zstd)
		parquet.WithEncodingFor("cluster_local_id", parquet.Encodings.DeltaBinaryPacked),
		// Col 2: disable_version (RLE_DICTIONARY + Zstd)
		parquet.WithDictionaryFor("disable_version", true),
		// Col 3: from_local_id (RLE_DICTIONARY + Zstd)
		parquet.WithDictionaryFor("from_local_id", true),
		// Col 4: row_count (PLAIN + Zstd)
		parquet.WithEncodingFor("row_count", parquet.Encodings.Plain),
		// Col 5: sum_norm (PLAIN + Zstd)
		parquet.WithEncodingFor("sum_norm", parquet.Encodings.Plain),
		// Col 6: unsplittable_hotkey (RLE + Zstd; Parquet BOOLEAN uses RLE/PLAIN without dictionary)
		parquet.WithEncodingFor("unsplittable_hotkey", parquet.Encodings.RLE),
	}
	// Col 7: centroid FixedSizeList<FLOAT>[dim] -> PLAIN + UNCOMPRESSED (Dictionary = false)
	for _, cp := range []parquet.ColumnPath{
		{"centroid", "list", "element"},
		{"centroid", "list", "item"},
		{"centroid"},
	} {
		opts = append(opts,
			parquet.WithDictionaryPath(cp, false),
			parquet.WithEncodingPath(cp, parquet.Encodings.Plain),
			parquet.WithCompressionPath(cp, compress.Codecs.Uncompressed),
		)
	}
	return parquet.NewWriterProperties(opts...)
}

// MarshalCentroidsParquet encodes K (> 0) ordinary-group centroid rows into a single-RowGroup
// 8-column centroids.parquet byte buffer. Rows must be strictly ascending by (GroupID, ClusterLocalID).
func MarshalCentroidsParquet(
	rows []clusterutil.CentroidRow,
	snapshotVersion int64,
	metricType string,
	dim int64,
) ([]byte, error) {
	if len(rows) == 0 || snapshotVersion <= 0 || dim <= 0 || dim > math.MaxInt32 {
		return nil, merr.WrapErrServiceInternalMsg("invalid centroids.parquet metadata K=%d ver=%d dim=%d", len(rows), snapshotVersion, dim)
	}
	metric, err := clusterutil.NormalizeMetricType(metricType)
	if err != nil {
		return nil, err
	}
	d := int(dim)
	disabledInGroup := make(map[clusterutil.ClusterKey]struct{})
	var prev clusterutil.CentroidRow
	for i, r := range rows {
		if r.GroupID <= 0 || r.ClusterLocalID <= 0 || r.ClusterLocalID == math.MaxInt32 {
			return nil, merr.WrapErrServiceInternalMsg("invalid centroid identity (%d, %d) at row %d", r.GroupID, r.ClusterLocalID, i)
		}
		if i > 0 {
			if r.GroupID < prev.GroupID || (r.GroupID == prev.GroupID && r.ClusterLocalID <= prev.ClusterLocalID) {
				return nil, merr.WrapErrServiceInternalMsg("centroids.parquet rows not strictly sorted by (group_id, cluster_local_id) at row %d", i)
			}
		}
		prev = r
		if r.DisableVersion < 0 || int64(r.DisableVersion) > snapshotVersion {
			return nil, merr.WrapErrServiceInternalMsg("invalid centroid disable_version %d at row %d", r.DisableVersion, i)
		}
		if r.DisableVersion > 0 {
			disabledInGroup[clusterutil.ClusterKey{GroupID: r.GroupID, ClusterID: r.ClusterLocalID}] = struct{}{}
		}
		if r.FromLocalID < 0 || r.FromLocalID == math.MaxInt32 || r.FromLocalID == r.ClusterLocalID {
			return nil, merr.WrapErrServiceInternalMsg("invalid centroid from_local_id %d at row %d", r.FromLocalID, i)
		}
		if r.RowCount < 0 || math.IsNaN(r.SumNorm) || math.IsInf(r.SumNorm, 0) || r.SumNorm < 0 {
			return nil, merr.WrapErrServiceInternalMsg("invalid centroid row_count/sum_norm at row %d", i)
		}
		if (metric == "L2" || metric == "IP") && r.SumNorm != 0 {
			return nil, merr.WrapErrServiceInternalMsg("L2/IP centroid sum_norm must be 0.0 at row %d, got %v", i, r.SumNorm)
		}
		if len(r.Centroid) != d {
			return nil, merr.WrapErrServiceInternalMsg("centroid vector len %d != %d at row %d", len(r.Centroid), d, i)
		}
		for j, v := range r.Centroid {
			if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
				return nil, merr.WrapErrServiceInternalMsg("non-finite centroid coordinate at (%d, %d)", i, j)
			}
		}
	}
	for i, r := range rows {
		if r.FromLocalID > 0 {
			if _, ok := disabledInGroup[clusterutil.ClusterKey{GroupID: r.GroupID, ClusterID: r.FromLocalID}]; !ok {
				return nil, merr.WrapErrServiceInternalMsg(
					"centroid (%d, %d) from_local_id %d does not reference a surviving disabled centroid in the same group (row %d)",
					r.GroupID, r.ClusterLocalID, r.FromLocalID, i,
				)
			}
		}
	}

	mem := memory.DefaultAllocator
	sc := centroidsArrowSchema(d)
	bldr := array.NewRecordBuilder(mem, sc)
	defer bldr.Release()

	gidB := bldr.Field(0).(*array.Int64Builder)
	cidB := bldr.Field(1).(*array.Int32Builder)
	disB := bldr.Field(2).(*array.Int32Builder)
	fromB := bldr.Field(3).(*array.Int32Builder)
	cntB := bldr.Field(4).(*array.Int64Builder)
	normB := bldr.Field(5).(*array.Float64Builder)
	hotB := bldr.Field(6).(*array.BooleanBuilder)
	vecListB := bldr.Field(7).(*array.FixedSizeListBuilder)
	vecValB := vecListB.ValueBuilder().(*array.Float32Builder)

	n := len(rows)
	gidB.Reserve(n)
	cidB.Reserve(n)
	disB.Reserve(n)
	fromB.Reserve(n)
	cntB.Reserve(n)
	normB.Reserve(n)
	hotB.Reserve(n)
	vecListB.Reserve(n)
	vecValB.Reserve(n * d)

	for _, r := range rows {
		gidB.UnsafeAppend(r.GroupID)
		cidB.UnsafeAppend(r.ClusterLocalID)
		disB.UnsafeAppend(r.DisableVersion)
		fromB.UnsafeAppend(r.FromLocalID)
		cntB.UnsafeAppend(r.RowCount)
		normB.UnsafeAppend(r.SumNorm)
		hotB.UnsafeAppend(r.UnsplittableHotkey)
		vecListB.Append(true)
		vecValB.AppendValues(r.Centroid, nil)
	}

	rec := bldr.NewRecord()
	defer rec.Release()

	var buf bytes.Buffer
	props := centroidsWriterProperties(n)
	arrProps := pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem), pqarrow.WithStoreSchema())
	fw, err := pqarrow.NewFileWriter(sc, &buf, props, arrProps)
	if err != nil {
		return nil, merr.Wrap(err, "create centroids.parquet writer")
	}
	for _, kv := range [][2]string{
		{CentroidsKVFormatVersion, CentroidsParquetFormatVersion},
		{CentroidsKVSnapshotVersion, strconv.FormatInt(snapshotVersion, 10)},
		{CentroidsKVMetricType, metric},
		{CentroidsKVDim, strconv.FormatInt(dim, 10)},
		{CentroidsKVNumCentroids, strconv.Itoa(n)},
	} {
		if err := fw.AppendKeyValueMetadata(kv[0], kv[1]); err != nil {
			_ = fw.Close()
			return nil, merr.Wrap(err, "append centroids.parquet footer metadata")
		}
	}
	if err := fw.Write(rec); err != nil {
		_ = fw.Close()
		return nil, merr.Wrap(err, "write centroids.parquet record")
	}
	if err := fw.Close(); err != nil {
		return nil, merr.Wrap(err, "close centroids.parquet writer")
	}
	return buf.Bytes(), nil
}

func openCentroidsParquetReader(ctx context.Context, r parquet.ReaderAtSeeker) (*pqarrow.FileReader, *trackedReaderAtSeeker, CentroidsMeta, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, nil, CentroidsMeta{}, err
		}
	}
	if r == nil {
		return nil, nil, CentroidsMeta{}, merr.WrapErrDataIntegrityMsg("nil centroids.parquet reader")
	}
	tr := newTrackedReaderAtSeeker(r)
	pr, err := file.NewParquetReader(tr)
	if err != nil {
		return nil, nil, CentroidsMeta{}, wrapParquetReadError(ctx, tr, err, "open centroids.parquet")
	}
	fmd := pr.MetaData()
	if pr.NumRowGroups() != 1 {
		_ = pr.Close()
		return nil, nil, CentroidsMeta{}, merr.WrapErrDataIntegrityMsg("centroids.parquet must contain exactly 1 RowGroup, got %d", pr.NumRowGroups())
	}
	kv := kvMetadataMap(fmd.KeyValueMetadata())
	if kv[CentroidsKVFormatVersion] != CentroidsParquetFormatVersion {
		_ = pr.Close()
		return nil, nil, CentroidsMeta{}, merr.WrapErrDataIntegrityMsg("invalid centroids.parquet format_version %q", kv[CentroidsKVFormatVersion])
	}
	snapVer, err := strconv.ParseInt(kv[CentroidsKVSnapshotVersion], 10, 64)
	if err != nil || snapVer <= 0 {
		_ = pr.Close()
		return nil, nil, CentroidsMeta{}, merr.WrapErrDataIntegrityMsg("invalid centroids.parquet snapshot_version %q", kv[CentroidsKVSnapshotVersion])
	}
	metric, err := clusterutil.NormalizeMetricType(kv[CentroidsKVMetricType])
	if err != nil {
		_ = pr.Close()
		return nil, nil, CentroidsMeta{}, merr.WrapErrDataIntegrityMsg("invalid centroids.parquet metric_type %q", kv[CentroidsKVMetricType])
	}
	dim, err := strconv.ParseInt(kv[CentroidsKVDim], 10, 64)
	if err != nil || dim <= 0 || dim > math.MaxInt32 {
		_ = pr.Close()
		return nil, nil, CentroidsMeta{}, merr.WrapErrDataIntegrityMsg("invalid centroids.parquet dim %q", kv[CentroidsKVDim])
	}
	numK, err := strconv.Atoi(kv[CentroidsKVNumCentroids])
	if err != nil || numK <= 0 || int64(numK) != fmd.NumRows {
		_ = pr.Close()
		return nil, nil, CentroidsMeta{}, merr.WrapErrDataIntegrityMsg("centroids.parquet num_centroids %q != %d", kv[CentroidsKVNumCentroids], fmd.NumRows)
	}
	fr, err := pqarrow.NewFileReader(pr, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		_ = pr.Close()
		return nil, nil, CentroidsMeta{}, wrapParquetReadError(ctx, tr, err, "create arrow centroids.parquet reader")
	}
	return fr, tr, CentroidsMeta{
		SnapshotVersion: snapVer,
		MetricType:      metric,
		Dim:             dim,
		NumCentroids:    numK,
	}, nil
}

// ReadCentroidsRoutingColumns projects ONLY columns 0..1 (group_id, cluster_local_id) from centroids.parquet
// for StreamingNode query-time routing without pulling vector coordinates or Refresh-only columns.
func ReadCentroidsRoutingColumns(ctx context.Context, r parquet.ReaderAtSeeker, expectedK int) ([]int64, []int32, error) {
	fr, tr, meta, err := openCentroidsParquetReader(ctx, r)
	if err != nil {
		return nil, nil, err
	}
	defer fr.ParquetReader().Close()
	if expectedK > 0 && meta.NumCentroids != expectedK {
		return nil, nil, merr.WrapErrDataIntegrityMsg("centroids.parquet K=%d != expected %d", meta.NumCentroids, expectedK)
	}
	tbl, err := fr.ReadRowGroups(ctx, []int{0, 1}, []int{0})
	if err != nil {
		return nil, nil, wrapParquetReadError(ctx, tr, err, "project routing columns 0..1 from centroids.parquet")
	}
	defer tbl.Release()

	gids, err := extractInt64Column(tbl.Column(0), meta.NumCentroids)
	if err != nil {
		return nil, nil, err
	}
	cids, err := extractInt32Column(tbl.Column(1), meta.NumCentroids)
	if err != nil {
		return nil, nil, err
	}
	// Validate strict ascending (group_id, cluster_local_id) identity domain via VectorTopology.
	if _, err := clusterutil.NewVectorTopology(gids, cids, nil); err != nil {
		return nil, nil, err
	}
	return gids, cids, nil
}

// ReadCentroidsShuffleTopology projects ONLY columns 0..2 (group_id, cluster_local_id, disable_version)
// from centroids.parquet for DataNode ClusterShuffle BitsetView masking.
func ReadCentroidsShuffleTopology(ctx context.Context, r parquet.ReaderAtSeeker, expectedK int) (*clusterutil.VectorTopology, error) {
	fr, tr, meta, err := openCentroidsParquetReader(ctx, r)
	if err != nil {
		return nil, err
	}
	defer fr.ParquetReader().Close()
	if expectedK > 0 && meta.NumCentroids != expectedK {
		return nil, merr.WrapErrDataIntegrityMsg("centroids.parquet K=%d != expected %d", meta.NumCentroids, expectedK)
	}
	tbl, err := fr.ReadRowGroups(ctx, []int{0, 1, 2}, []int{0})
	if err != nil {
		return nil, wrapParquetReadError(ctx, tr, err, "project shuffle columns 0..2 from centroids.parquet")
	}
	defer tbl.Release()

	gids, err := extractInt64Column(tbl.Column(0), meta.NumCentroids)
	if err != nil {
		return nil, err
	}
	cids, err := extractInt32Column(tbl.Column(1), meta.NumCentroids)
	if err != nil {
		return nil, err
	}
	dis, err := extractInt32Column(tbl.Column(2), meta.NumCentroids)
	if err != nil {
		return nil, err
	}
	return clusterutil.NewVectorTopology(gids, cids, dis)
}

// ReadCentroidsVectorsOnly projects ONLY column 7 (centroid FixedSizeList<FLOAT>[dim]) as flat K*dim float32
// for rare HNSW high-masking slot < 0 linear fallback during Shuffle.
func ReadCentroidsVectorsOnly(ctx context.Context, r parquet.ReaderAtSeeker, expectedK int, expectedDim int64) ([]float32, error) {
	fr, tr, meta, err := openCentroidsParquetReader(ctx, r)
	if err != nil {
		return nil, err
	}
	defer fr.ParquetReader().Close()
	if (expectedK > 0 && meta.NumCentroids != expectedK) || (expectedDim > 0 && meta.Dim != expectedDim) {
		return nil, merr.WrapErrDataIntegrityMsg("centroids.parquet shape (%d, %d) != expected (%d, %d)", meta.NumCentroids, meta.Dim, expectedK, expectedDim)
	}
	tbl, err := fr.ReadRowGroups(ctx, []int{7}, []int{0})
	if err != nil {
		return nil, wrapParquetReadError(ctx, tr, err, "project centroid column 7 from centroids.parquet")
	}
	defer tbl.Release()
	return extractFixedSizeFloat32Column(tbl.Column(0), meta.NumCentroids, int(meta.Dim))
}

// ReadCentroidsAll reads all 8 columns and Footer metadata of centroids.parquet for DataNode ClusterStatsRefresh.
func ReadCentroidsAll(ctx context.Context, r parquet.ReaderAtSeeker) (CentroidsMeta, []clusterutil.CentroidRow, error) {
	fr, tr, meta, err := openCentroidsParquetReader(ctx, r)
	if err != nil {
		return CentroidsMeta{}, nil, err
	}
	defer fr.ParquetReader().Close()
	tbl, err := fr.ReadRowGroups(ctx, []int{0, 1, 2, 3, 4, 5, 6, 7}, []int{0})
	if err != nil {
		return CentroidsMeta{}, nil, wrapParquetReadError(ctx, tr, err, "read all 8 columns from centroids.parquet")
	}
	defer tbl.Release()

	k := meta.NumCentroids
	d := int(meta.Dim)
	gids, err := extractInt64Column(tbl.Column(0), k)
	if err != nil {
		return CentroidsMeta{}, nil, err
	}
	cids, err := extractInt32Column(tbl.Column(1), k)
	if err != nil {
		return CentroidsMeta{}, nil, err
	}
	dis, err := extractInt32Column(tbl.Column(2), k)
	if err != nil {
		return CentroidsMeta{}, nil, err
	}
	froms, err := extractInt32Column(tbl.Column(3), k)
	if err != nil {
		return CentroidsMeta{}, nil, err
	}
	cnts, err := extractInt64Column(tbl.Column(4), k)
	if err != nil {
		return CentroidsMeta{}, nil, err
	}
	norms, err := extractFloat64Column(tbl.Column(5), k)
	if err != nil {
		return CentroidsMeta{}, nil, err
	}
	hots, err := extractBoolColumn(tbl.Column(6), k)
	if err != nil {
		return CentroidsMeta{}, nil, err
	}
	vecs, err := extractFixedSizeFloat32Column(tbl.Column(7), k, d)
	if err != nil {
		return CentroidsMeta{}, nil, err
	}
	if _, err := clusterutil.NewVectorTopology(gids, cids, dis); err != nil {
		return CentroidsMeta{}, nil, err
	}
	if len(vecs) != k*d {
		return CentroidsMeta{}, nil, merr.WrapErrDataIntegrityMsg("centroids.parquet vector length %d != %d", len(vecs), k*d)
	}

	disabledInGroup := make(map[clusterutil.ClusterKey]struct{})
	for i := 0; i < k; i++ {
		if int64(dis[i]) > meta.SnapshotVersion {
			return CentroidsMeta{}, nil, merr.WrapErrDataIntegrityMsg("centroid disable_version %d exceeds snapshot_version %d at slot %d", dis[i], meta.SnapshotVersion, i)
		}
		if dis[i] > 0 {
			disabledInGroup[clusterutil.ClusterKey{GroupID: gids[i], ClusterID: cids[i]}] = struct{}{}
		}
	}

	out := make([]clusterutil.CentroidRow, k)
	for i := 0; i < k; i++ {
		if froms[i] < 0 || froms[i] == math.MaxInt32 || froms[i] == cids[i] ||
			cnts[i] < 0 || math.IsNaN(norms[i]) || math.IsInf(norms[i], 0) || norms[i] < 0 {
			return CentroidsMeta{}, nil, merr.WrapErrDataIntegrityMsg("corrupted centroid row metadata at slot %d", i)
		}
		if (meta.MetricType == "L2" || meta.MetricType == "IP") && norms[i] != 0 {
			return CentroidsMeta{}, nil, merr.WrapErrDataIntegrityMsg("L2/IP centroid sum_norm must be 0.0 at slot %d, got %v", i, norms[i])
		}
		if froms[i] > 0 {
			if _, ok := disabledInGroup[clusterutil.ClusterKey{GroupID: gids[i], ClusterID: froms[i]}]; !ok {
				return CentroidsMeta{}, nil, merr.WrapErrDataIntegrityMsg(
					"centroid (%d, %d) from_local_id %d does not reference a surviving disabled centroid in the same group (slot %d)",
					gids[i], cids[i], froms[i], i,
				)
			}
		}
		out[i] = clusterutil.CentroidRow{
			GroupID:            gids[i],
			ClusterLocalID:     cids[i],
			DisableVersion:     dis[i],
			FromLocalID:        froms[i],
			RowCount:           cnts[i],
			SumNorm:            norms[i],
			UnsplittableHotkey: hots[i],
			Centroid:           vecs[i*d : (i+1)*d],
		}
	}
	return meta, out, nil
}

func extractInt64Column(col *arrow.Column, expected int) ([]int64, error) {
	if col == nil || col.Len() != expected {
		return nil, merr.WrapErrDataIntegrityMsg("int64 column len mismatch")
	}
	out := make([]int64, 0, expected)
	for _, chunk := range col.Data().Chunks() {
		arr, ok := chunk.(*array.Int64)
		if !ok || arr.NullN() > 0 {
			return nil, merr.WrapErrDataIntegrityMsg("unexpected null or type in int64 column")
		}
		out = append(out, arr.Int64Values()...)
	}
	return out, nil
}

func extractInt32Column(col *arrow.Column, expected int) ([]int32, error) {
	if col == nil || col.Len() != expected {
		return nil, merr.WrapErrDataIntegrityMsg("int32 column len mismatch")
	}
	out := make([]int32, 0, expected)
	for _, chunk := range col.Data().Chunks() {
		arr, ok := chunk.(*array.Int32)
		if !ok || arr.NullN() > 0 {
			return nil, merr.WrapErrDataIntegrityMsg("unexpected null or type in int32 column")
		}
		out = append(out, arr.Int32Values()...)
	}
	return out, nil
}

func extractFloat64Column(col *arrow.Column, expected int) ([]float64, error) {
	if col == nil || col.Len() != expected {
		return nil, merr.WrapErrDataIntegrityMsg("float64 column len mismatch")
	}
	out := make([]float64, 0, expected)
	for _, chunk := range col.Data().Chunks() {
		arr, ok := chunk.(*array.Float64)
		if !ok || arr.NullN() > 0 {
			return nil, merr.WrapErrDataIntegrityMsg("unexpected null or type in float64 column")
		}
		out = append(out, arr.Float64Values()...)
	}
	return out, nil
}

func extractBoolColumn(col *arrow.Column, expected int) ([]bool, error) {
	if col == nil || col.Len() != expected {
		return nil, merr.WrapErrDataIntegrityMsg("bool column len mismatch")
	}
	out := make([]bool, 0, expected)
	for _, chunk := range col.Data().Chunks() {
		arr, ok := chunk.(*array.Boolean)
		if !ok || arr.NullN() > 0 {
			return nil, merr.WrapErrDataIntegrityMsg("unexpected null or type in bool column")
		}
		for i := 0; i < arr.Len(); i++ {
			out = append(out, arr.Value(i))
		}
	}
	return out, nil
}

func extractFixedSizeFloat32Array(chunk arrow.Array, dim int) ([]float32, error) {
	if chunk == nil || chunk.NullN() > 0 || dim <= 0 {
		return nil, merr.WrapErrDataIntegrityMsg("unexpected null or dim in float32 list array")
	}
	switch arr := chunk.(type) {
	case *array.FixedSizeList:
		fslType, ok := arr.DataType().(*arrow.FixedSizeListType)
		if !ok || int(fslType.Len()) != dim {
			return nil, merr.WrapErrDataIntegrityMsg("fixed_size_list<float32> dim mismatch (want %d)", dim)
		}
		vals, ok := arr.ListValues().(*array.Float32)
		if !ok || vals.NullN() > 0 {
			return nil, merr.WrapErrDataIntegrityMsg("unexpected null or type in float32 list values")
		}
		rawVals := vals.Float32Values()
		offset := arr.Data().Offset()
		count := arr.Len()
		maxRows := len(rawVals) / dim
		if offset < 0 || count < 0 || offset > maxRows || count > maxRows-offset {
			return nil, merr.WrapErrDataIntegrityMsg(
				"out-of-bounds fixed_size_list<float32> slice (offset=%d, len=%d, dim=%d, raw=%d)",
				offset, count, dim, len(rawVals),
			)
		}
		start := offset * dim
		end := start + count*dim
		slice := rawVals[start:end]
		for _, v := range slice {
			if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
				return nil, merr.WrapErrDataIntegrityMsg("non-finite float32 coordinate in parquet vector column")
			}
		}
		return slice, nil
	case *array.List:
		vals, ok := arr.ListValues().(*array.Float32)
		if !ok || vals.NullN() > 0 {
			return nil, merr.WrapErrDataIntegrityMsg("unexpected null or type in float32 list values")
		}
		rawVals := vals.Float32Values()
		n := arr.Len()
		if n < 0 || (n > 0 && (n > math.MaxInt/dim || len(rawVals) < n*dim)) {
			return nil, merr.WrapErrDataIntegrityMsg(
				"list<float32> values buffer len %d too small for rows=%d dim=%d",
				len(rawVals), n, dim,
			)
		}
		out := make([]float32, 0, n*dim)
		for i := 0; i < n; i++ {
			s, e := arr.ValueOffsets(i)
			if s < 0 || e < s || int(e-s) != dim || e > int64(len(rawVals)) {
				return nil, merr.WrapErrDataIntegrityMsg(
					"out-of-bounds list<float32> row %d offsets=[%d, %d) dim=%d raw=%d",
					i, s, e, dim, len(rawVals),
				)
			}
			rowSlice := rawVals[s:e]
			for _, v := range rowSlice {
				if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
					return nil, merr.WrapErrDataIntegrityMsg("non-finite float32 coordinate in parquet vector column")
				}
			}
			out = append(out, rowSlice...)
		}
		return out, nil
	default:
		return nil, merr.WrapErrDataIntegrityMsg("unexpected vector column type %T", chunk)
	}
}

func extractFixedSizeFloat32Column(col *arrow.Column, expectedRows, dim int) ([]float32, error) {
	if col == nil || expectedRows < 0 || col.Len() != expectedRows || dim <= 0 {
		return nil, merr.WrapErrDataIntegrityMsg("fixed_size_list<float32> column len mismatch")
	}
	if expectedRows > 0 && expectedRows > math.MaxInt/dim {
		return nil, merr.WrapErrDataIntegrityMsg("fixed_size_list<float32> dimensions overflow (%d * %d)", expectedRows, dim)
	}
	chunks := col.Data().Chunks()
	validated := make([][]float32, 0, len(chunks))
	totalFloats := 0
	for _, chunk := range chunks {
		slice, err := extractFixedSizeFloat32Array(chunk, dim)
		if err != nil {
			return nil, err
		}
		totalFloats += len(slice)
		validated = append(validated, slice)
	}
	if totalFloats != expectedRows*dim {
		return nil, merr.WrapErrDataIntegrityMsg(
			"fixed_size_list<float32> element count %d != expected %d",
			totalFloats, expectedRows*dim,
		)
	}
	out := make([]float32, 0, totalFloats)
	for _, slice := range validated {
		out = append(out, slice...)
	}
	return out, nil
}
