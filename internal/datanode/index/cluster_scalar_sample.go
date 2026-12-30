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

package index

import (
	"cmp"
	"context"
	"math"
	"slices"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/cockroachdb/errors"
	"github.com/klauspost/compress/zstd"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/arrowconv"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// errScalarSampleBudgetReached stops reading additional sample rows once the
// in-memory read ceiling for a 4 MiB sample is reached; rows within the 4 MiB
// InsertRecord / compressed byte budget are retained and published.
var errScalarSampleBudgetReached = errors.New("scalar sample reached byte budget")

// Arrow builders double buffer capacity on growth (2 MiB -> 4 MiB -> 8 MiB), so
// allow 2x capacity headroom plus column validity/offset overhead while reading,
// then trim to exact configured maxBytes in encodeScalarSample.
func scalarSampleReadMemoryCeiling(maxBytes int) uint64 {
	return 2*uint64(maxBytes) + (256 << 10)
}

func isRefreshSampleGroup(g *clusteringpb.GroupState, segments map[int64][]*datapb.CompactionSegmentBinlogs) bool {
	return !g.GetIsNullGroup() && g.GetDisableVersion() == 0 && g.GetGroupTotalRows() > 0 && len(segments[g.GetGroupId()]) > 0
}

type scalarSampleTarget struct {
	weightedSampleSegment
	offsets []int64
}

type scalarSampleBudget struct {
	limit    int
	ratio    float64
	maxBytes int
}

func configuredScalarSampleBudget() scalarSampleBudget {
	cfg := &paramtable.Get().DataCoordCfg
	limit := min(clusterutil.MaxScalarSampleRows, cfg.ClusterIndexVectorScalarSampleRows.GetAsInt())
	ratio := cfg.ClusterIndexVectorScalarSampleRatio.GetAsFloat()
	maxBytes := min(int64(clusterutil.MaxScalarSampleBytes), cfg.ClusterIndexVectorScalarSampleMaxBytes.GetAsInt64())
	if limit <= 0 || maxBytes <= 0 || !(ratio > 0 && ratio <= 1) {
		return scalarSampleBudget{}
	}
	return scalarSampleBudget{limit: limit, ratio: ratio, maxBytes: int(maxBytes)}
}

func (b scalarSampleBudget) size(rows int64) int {
	return int(min(float64(b.limit), math.Ceil(float64(rows)*b.ratio)))
}

// Draw one offset per stratum of the concatenated physical rows. Sorting by
// segment ID keeps the sample stable across retries and request orderings.
func appendScalarSampleTargets(targets []scalarSampleTarget, segments []weightedSampleSegment,
	rows int64, quota int, seed uint64,
) []scalarSampleTarget {
	if quota == 0 {
		return targets
	}
	slices.SortFunc(segments, func(a, b weightedSampleSegment) int { return cmp.Compare(a.seg.GetSegmentID(), b.seg.GetSegmentID()) })
	rng := newSplitMix64RNG(seed)
	var start int64
	pos := 0
	for k := int64(0); k < int64(quota); k++ {
		lo, hi := k*rows/int64(quota), (k+1)*rows/int64(quota)
		row := lo + rng.int63n(hi-lo)
		for row >= start+segments[pos].rows {
			start += segments[pos].rows
			pos++
		}
		ws := segments[pos]
		if len(targets) == 0 || targets[len(targets)-1].seg != ws.seg {
			targets = append(targets, scalarSampleTarget{weightedSampleSegment: ws})
		}
		last := &targets[len(targets)-1]
		last.offsets = append(last.offsets, row-start)
	}
	return targets
}

// V=1 has no populated L2 groups. Sample the same sorted L1 inputs used for
// training, using SegmentStats for physical counts even on manifest-only V3.
func writeInitialScalarSample(ctx context.Context, cm storage.ChunkManager, req *workerpb.AnalyzeRequest,
	md *clusteringpb.ClusterStatsSnapshot, prefix string,
) error {
	budget := configuredScalarSampleBudget()
	if budget.limit == 0 || len(req.GetSegments()) == 0 {
		// Older DataCoords send only vector training metadata.
		return nil
	}
	if len(req.GetSegments()) != len(req.GetSegmentStats()) {
		return merr.WrapErrDataIntegrityMsg("inconsistent vector Init segment and training input counts")
	}
	segments := make([]weightedSampleSegment, 0, len(req.GetSegments()))
	seen := typeutil.NewSet[int64]()
	scope := md.GetScope()
	var total int64
	for _, seg := range req.GetSegments() {
		if err := ctx.Err(); err != nil {
			return err
		}
		id := seg.GetSegmentID()
		stats := req.GetSegmentStats()[id]
		rows := stats.GetNumRows()
		if rows <= 0 || seen.Contain(id) || stats.GetManifestPath() != seg.GetManifest() ||
			seg.GetCollectionID() != scope.GetCollectionId() || seg.GetPartitionID() != scope.GetPartitionId() ||
			seg.GetInsertChannel() != scope.GetChannel() {
			return merr.WrapErrDataIntegrityMsg("invalid vector Init sample segment %d", id)
		}
		seen.Insert(id)
		segments = append(segments, weightedSampleSegment{seg: seg, rows: rows})
		total += rows
	}
	targets := appendScalarSampleTargets(nil, segments, total, budget.size(total), uint64(md.GetAnalyzeVersion()))
	for i, target := range targets {
		if target.seg.GetManifest() != "" {
			continue
		}
		seg := proto.Clone(target.seg).(*datapb.CompactionSegmentBinlogs)
		root := req.GetStorageConfig().GetRootPath()
		if err := binlog.DecompressCompactionBinlogsWithRootPath(root, []*datapb.CompactionSegmentBinlogs{seg}); err != nil {
			return err
		}
		targets[i].seg = seg
	}
	reader := clusterSampleReader{cm: cm, config: req.GetStorageConfig()}
	return reader.writeScalarSample(ctx, md, prefix, req.GetSchema(), targets, time.Duration(req.GetCollectionTtlSeconds())*time.Second, time.Now())
}

// Plan a single scope-wide budget. Stratify each group's concatenated physical
// rows so even small segments can contribute without a minimum per-segment cost.
func (t *clusterRefreshTask) planScalarSample(ctx context.Context, md *clusteringpb.ClusterStatsSnapshot,
	segments map[int64][]*datapb.CompactionSegmentBinlogs,
) ([]scalarSampleTarget, error) {
	budget := configuredScalarSampleBudget()
	if budget.limit == 0 {
		return nil, nil
	}
	var total int64
	groups := make([][]weightedSampleSegment, len(md.GetGroups()))
	weights := make([]int64, len(groups))
	for i, g := range md.GetGroups() {
		if !isRefreshSampleGroup(g, segments) {
			continue
		}
		for _, seg := range segments[g.GetGroupId()] {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			rows, err := t.resolveSegmentSampleRowCount(ctx, seg, md.GetScope().GetFieldId())
			if err != nil {
				return nil, err
			}
			if rows <= 0 {
				continue
			}
			groups[i] = append(groups[i], weightedSampleSegment{seg: seg, rows: rows})
			weights[i] += rows
			total += rows
		}
	}
	var targets []scalarSampleTarget
	for i, q := range allocateLargestRemainderQuotas(weights, budget.size(total)) {
		seed := uint64(md.GetVersion())*0x9e3779b97f4a7c15 ^ uint64(md.Groups[i].GetGroupId())
		targets = appendScalarSampleTargets(targets, groups[i], weights[i], q, seed)
	}
	return targets, nil
}

type clusterSampleReader struct {
	cm            storage.ChunkManager
	config        *indexpb.StorageConfig
	pluginContext *indexcgopb.StoragePluginContext
}

func (t *clusterRefreshTask) sampleReader() clusterSampleReader {
	return clusterSampleReader{cm: t.cm, config: t.req.GetStorageConfig(), pluginContext: t.pluginContext}
}

func (t clusterSampleReader) options() []storage.RwOption {
	opts := []storage.RwOption{storage.WithDownloader(t.cm.MultiRead), storage.WithStorageConfig(t.config)}
	if t.pluginContext != nil {
		opts = append(opts, storage.WithPluginContext(t.pluginContext))
	}
	return opts
}

func (t *clusterRefreshTask) writeScalarSample(ctx context.Context, md *clusteringpb.ClusterStatsSnapshot, prefix string,
	schema *schemapb.CollectionSchema, segments map[int64][]*datapb.CompactionSegmentBinlogs, now time.Time,
) error {
	targets, err := t.planScalarSample(ctx, md, segments)
	if err != nil || len(targets) == 0 {
		return err
	}
	return t.sampleReader().writeScalarSample(ctx, md, prefix, schema, targets, time.Duration(t.req.GetCollectionTtlSeconds())*time.Second, now)
}

// writeScalarSample runs before snapshot publication. A filtered-out candidate
// leaves a hole in the budget. Refilling from the next segment would skew the
// sample towards that segment and increase the number of storage requests.
func (t clusterSampleReader) writeScalarSample(ctx context.Context, md *clusteringpb.ClusterStatsSnapshot, prefix string,
	schema *schemapb.CollectionSchema, targets []scalarSampleTarget, ttlDuration time.Duration, now time.Time,
) error {
	budget := configuredScalarSampleBudget()
	if budget.maxBytes <= 0 {
		return nil
	}
	maxBytes := budget.maxBytes
	readMemCeiling := scalarSampleReadMemoryCeiling(maxBytes)
	pk, err := typeutil.GetPrimaryFieldSchema(schema)
	if err != nil {
		return err
	}
	fields := typeutil.NewSet[int64]()
	payload := &schemapb.CollectionSchema{}
	for _, f := range schema.GetFields() {
		if f.GetFieldID() < common.StartOfUserFieldID {
			continue
		}
		// Keep only self-contained scalar layouts supported by arrowconv.
		// TEXT may hold a LOB reference owned by the source segment.
		switch f.GetDataType() {
		case schemapb.DataType_Bool, schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32,
			schemapb.DataType_Int64, schemapb.DataType_Float, schemapb.DataType_Double, schemapb.DataType_String,
			schemapb.DataType_VarChar, schemapb.DataType_JSON, schemapb.DataType_Array, schemapb.DataType_Geometry, schemapb.DataType_Timestamptz:
			fields.Insert(f.GetFieldID())
			// The reader materializes absent-column defaults. Preserve explicit NULLs.
			field := proto.Clone(f).(*schemapb.FieldSchema)
			field.DefaultValue = nil
			payload.Fields = append(payload.Fields, field)
		}
	}
	if !fields.Contain(pk.GetFieldID()) {
		return nil
	}
	builder := storage.NewRecordBuilder(payload)
	defer builder.Release()
	ttlField := resolveTTLField(schema)
	for _, target := range targets {
		if err := ctx.Err(); err != nil {
			return err
		}
		filter, err := t.sampleFilter(ctx, target.seg, pk, ttlField, ttlDuration, now)
		if err != nil {
			return err
		}
		needed := fields.Clone()
		if filter != nil {
			needed.Insert(common.TimeStampField)
			if ttlField != nil {
				needed.Insert(ttlField.GetFieldID())
			}
		}
		readSchema := buildProjectedReadSchema(schema, needed)
		err = t.readScalarOffsets(ctx, target, readSchema, needed, readMemCeiling, func(r storage.Record, row int) error {
			if filter != nil {
				var expiry arrow.Array
				if ttlField != nil {
					expiry = r.Column(ttlField.GetFieldID())
				}
				skip, err := filteredRow(pk, r.Column(pk.GetFieldID()), r.Column(common.TimeStampField), expiry, filter, row)
				if err != nil || skip {
					return err
				}
			}
			if err := builder.Append(r, row, row+1); err != nil {
				return err
			}
			if builder.GetMemorySize() > readMemCeiling {
				return errScalarSampleBudgetReached
			}
			return nil
		})
		if errors.Is(err, errScalarSampleBudgetReached) {
			break
		}
		if err != nil {
			return err
		}
	}
	if builder.GetRowNum() == 0 {
		return nil
	}
	rec := builder.Build()
	defer rec.Release()
	data, keptRows, err := encodeScalarSample(rec, payload, maxBytes)
	if err != nil || len(data) == 0 || keptRows <= 0 {
		return err
	}
	file := prefix + metautil.ClusterScalarSampleFile
	if err := t.cm.Write(ctx, file, data); err != nil {
		return err
	}
	vec := md.GetVector()
	vec.ScalarSampleFile = file
	vec.ScalarSampleFileSize = int64(len(data))
	vec.ScalarSampleRows = int32(keptRows)
	return nil
}

func buildScalarSampleInsertRecord(rec storage.Record, schema *schemapb.CollectionSchema, numRows int) (*segcorepb.InsertRecord, error) {
	sample := &segcorepb.InsertRecord{NumRows: int64(numRows)}
	full := numRows == rec.Len()
	for _, f := range schema.Fields {
		col := rec.Column(f.GetFieldID())
		arr := col
		if !full {
			arr = array.NewSlice(col, 0, int64(numRows))
		}
		chunk := arrow.NewChunked(arr.DataType(), []arrow.Array{arr})
		fd, err := arrowconv.ArrowChunkedColumnToFieldData(chunk, f)
		chunk.Release()
		if !full {
			arr.Release()
		}
		if err != nil {
			return nil, err
		}
		fd.IsDynamic = f.GetIsDynamic()
		sample.FieldsData = append(sample.FieldsData, fd)
	}
	return sample, nil
}

func encodeScalarSample(rec storage.Record, schema *schemapb.CollectionSchema, maxBytes int) ([]byte, int, error) {
	totalRows := rec.Len()
	if totalRows <= 0 || maxBytes <= 0 {
		return nil, 0, nil
	}
	encoder, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithEncoderLevel(zstd.SpeedFastest))
	if err != nil {
		return nil, 0, merr.Wrap(err, "create scalar sample encoder")
	}
	defer encoder.Close()

	tryEncode := func(n int) ([]byte, bool, error) {
		sample, err := buildScalarSampleInsertRecord(rec, schema, n)
		if err != nil {
			return nil, false, err
		}
		if proto.Size(sample) > maxBytes {
			return nil, false, nil
		}
		raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(sample)
		if err != nil {
			return nil, false, merr.Wrap(err, "marshal scalar sample")
		}
		data := encoder.EncodeAll(raw, nil)
		if len(data) > maxBytes {
			return nil, false, nil
		}
		return data, true, nil
	}

	if data, ok, err := tryEncode(totalRows); err != nil || ok {
		if !ok {
			return nil, 0, err
		}
		return data, totalRows, nil
	}

	var bestData []byte
	bestRows := 0
	lo, hi := 1, totalRows-1
	for lo <= hi {
		mid := lo + (hi-lo)/2
		data, ok, err := tryEncode(mid)
		if err != nil {
			return nil, 0, err
		}
		if ok {
			bestData = data
			bestRows = mid
			lo = mid + 1
		} else {
			hi = mid - 1
		}
	}
	return bestData, bestRows, nil
}

// readScalarOffsets owns the readers. Validate each batch before accessing
// columns by field ID, then pass the same physical row to every scalar column.
func (t clusterSampleReader) readScalarOffsets(ctx context.Context, target scalarSampleTarget,
	schema *schemapb.CollectionSchema, needed typeutil.UniqueSet, readMemCeiling uint64, visit func(storage.Record, int) error,
) error {
	seg := target.seg
	opts := append(t.options(), storage.WithCollectionID(seg.GetCollectionID()),
		storage.WithVersion(seg.GetStorageVersion()), storage.WithNeededFields(needed))
	check := func(r storage.Record) error {
		for id := range needed {
			if col, ok := storage.TryRecordColumn(r, id); !ok || col == nil || col.Len() != r.Len() {
				return merr.WrapErrDataIntegrityMsg("missing or misaligned scalar sample field %d on segment %d", id, seg.GetSegmentID())
			}
		}
		return nil
	}
	offsets := target.offsets
	if seg.GetManifest() != "" {
		reader, err := storage.NewManifestTakeReader(ctx, seg.GetManifest(), schema, opts...)
		if err != nil {
			return err
		}
		defer reader.Close()
		for batch := range slices.Chunk(offsets, 64) {
			if err := ctx.Err(); err != nil {
				return err
			}
			recs, err := reader.Take(batch, refreshTakeParallelism)
			n := 0
			for _, r := range recs {
				if err == nil {
					err = check(r)
				}
				for row := 0; err == nil && row < r.Len(); row++ {
					err = visit(r, row)
					n++
				}
				r.Release()
			}
			if err != nil {
				return err
			}
			if n != len(batch) {
				return merr.WrapErrDataIntegrityMsg("scalar sample Take returned %d rows, expected %d", n, len(batch))
			}
		}
		return nil
	}
	fbs, counts := projectedSampleChunks(seg, needed, target.rows)
	if len(fbs) == 0 {
		return merr.WrapErrDataIntegrityMsg("unaligned scalar sample binlogs on segment %d", seg.GetSegmentID())
	}
	stream := func(logs []*datapb.FieldBinlog, rows []int64) error {
		reader, err := storage.NewBinlogRecordReader(ctx, logs, schema, opts...)
		if err != nil {
			return err
		}
		defer reader.Close()
		var base int64
		for len(rows) > 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
			rec, err := reader.Next()
			if err != nil {
				return merr.Wrapf(err, "read scalar sample on segment %d", seg.GetSegmentID())
			}
			end := base + int64(rec.Len())
			if rows[0] < end {
				if err := check(rec); err != nil {
					return err
				}
				for len(rows) > 0 && rows[0] < end {
					if err := visit(rec, int(rows[0]-base)); err != nil {
						return err
					}
					rows = rows[1:]
				}
			}
			base = end
		}
		return nil
	}
	if len(counts) == 0 {
		// Old binlogs can lack EntriesNum. The V1 reader sorts its input in place.
		logs := make([]*datapb.FieldBinlog, len(fbs))
		for i, fb := range fbs {
			logs[i] = proto.Clone(fb).(*datapb.FieldBinlog)
		}
		return stream(logs, offsets)
	}
	var base int64
	for c, n := range counts {
		end := base + n
		k, _ := slices.BinarySearch(offsets, end)
		if k > 0 {
			rows := make([]int64, k)
			for i := range rows {
				rows[i] = offsets[i] - base
			}
			logs := make([]*datapb.FieldBinlog, len(fbs))
			for i, fb := range fbs {
				logs[i] = &datapb.FieldBinlog{FieldID: fb.GetFieldID(), ChildFields: fb.GetChildFields(), Format: fb.GetFormat(), Binlogs: []*datapb.Binlog{fb.GetBinlogs()[c]}}
			}
			var handled bool
			if seg.GetStorageVersion() == storage.StorageV2 && int64(k)*2 < n && t.pluginContext == nil &&
				hookutil.GetEzByCollProperties(schema.GetProperties(), seg.GetCollectionID()) == nil {
				var err error
				handled, err = t.readScalarV2RowGroups(ctx, logs, rows, schema, readMemCeiling, visit)
				if err != nil {
					return err
				}
			}
			if !handled {
				if err := stream(logs, rows); err != nil {
					return err
				}
			}
			offsets = offsets[k:]
			if len(offsets) == 0 {
				break
			}
		}
		base = end
	}
	return nil
}

// scalarColumns adapts individual Parquet columns and their aligned projection
// to the same RecordBuilder and entity filter used by the other storage versions.
type scalarColumns map[int64]arrow.Array

func (cols scalarColumns) Column(fid int64) arrow.Array { return cols[fid] }
func (cols scalarColumns) Len() int {
	for _, a := range cols {
		return a.Len()
	}
	return 0
}

func (cols scalarColumns) Retain() {
	for _, a := range cols {
		a.Retain()
	}
}

func (cols scalarColumns) Release() {
	for _, a := range cols {
		a.Release()
	}
}

func arrowDataBufferBytes(data arrow.ArrayData) uint64 {
	if data == nil {
		return 0
	}
	var total uint64
	for _, buf := range data.Buffers() {
		if buf != nil {
			total += uint64(buf.Len())
		}
	}
	for _, child := range data.Children() {
		total += arrowDataBufferBytes(child)
	}
	return total
}

func compactScalarColumnPrefix(col arrow.Array, f *schemapb.FieldSchema, kept int) (arrow.Array, uint64, error) {
	field := proto.Clone(f).(*schemapb.FieldSchema)
	field.DefaultValue = nil
	cb := storage.NewRecordBuilder(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{field}})
	defer cb.Release()
	if err := cb.Append(scalarColumns{f.GetFieldID(): col}, 0, kept); err != nil {
		return nil, 0, err
	}
	rec := cb.Build()
	defer rec.Release()
	out := rec.Column(f.GetFieldID())
	out.Retain()
	return out, arrowDataBufferBytes(out.Data()), nil
}

// Read just the hit Parquet row groups. The packed reader handles schema
// evolution and nested layouts when a flat physical projection is unavailable.
func (t clusterSampleReader) readScalarV2RowGroups(ctx context.Context, logs []*datapb.FieldBinlog,
	rows []int64, schema *schemapb.CollectionSchema, readMemCeiling uint64, visit func(storage.Record, int) error,
) (bool, error) {
	handles := make(map[int64]*v2ParquetGroupHandle)
	for _, fb := range logs {
		if len(fb.GetChildFields()) > 0 && !slices.ContainsFunc(schema.Fields, func(f *schemapb.FieldSchema) bool { return slices.Contains(fb.GetChildFields(), f.GetFieldID()) }) {
			continue
		}
		h, err := t.openV2ParquetGroupHandle(ctx, fb, fb.Binlogs[0].GetLogPath())
		if err != nil {
			return false, err
		}
		defer h.close()
		if h.pf.MetaData().Schema.NumColumns() != len(h.fieldToCol) {
			return false, nil
		}
		for fid := range h.fieldToCol {
			handles[fid] = h
		}
	}
	fieldSchemas := make(map[int64]*schemapb.FieldSchema, len(schema.Fields))
	for _, f := range schema.Fields {
		if handles[f.GetFieldID()] == nil {
			return false, nil
		}
		fieldSchemas[f.GetFieldID()] = f
	}

	cols := make(scalarColumns, len(schema.Fields))
	defer cols.Release()
	var size uint64
	budgetReached := false
	for _, f := range schema.Fields {
		fid := f.GetFieldID()
		h := handles[fid]
		field := proto.Clone(f).(*schemapb.FieldSchema)
		field.DefaultValue = nil
		b := storage.NewRecordBuilder(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{field}})
		err := readV2ParquetColumnAtSortedOffsets(ctx, h, h.fieldToCol[fid], rows, func(_ int, a arrow.Array, row int) error {
			if err := b.Append(scalarColumns{fid: a}, row, row+1); err != nil {
				return err
			}
			if size+b.GetMemorySize() > readMemCeiling {
				return errScalarSampleBudgetReached
			}
			return nil
		})
		if errors.Is(err, errScalarSampleBudgetReached) {
			budgetReached = true
			kept := b.GetRowNum() - 1
			if kept <= 0 {
				b.Release()
				return true, errScalarSampleBudgetReached
			}
			rows = rows[:kept]
			var compactedSize uint64
			for prevFid, prevCol := range cols {
				compacted, colBytes, cErr := compactScalarColumnPrefix(prevCol, fieldSchemas[prevFid], kept)
				prevCol.Release()
				if cErr != nil {
					b.Release()
					delete(cols, prevFid)
					return false, cErr
				}
				cols[prevFid] = compacted
				compactedSize += colBytes
			}
			rec := b.Build()
			b.Release()
			compactedCur, curBytes, cErr := compactScalarColumnPrefix(rec.Column(fid), f, kept)
			rec.Release()
			if cErr != nil {
				return false, cErr
			}
			cols[fid] = compactedCur
			size = compactedSize + curBytes
			continue
		}
		if err != nil {
			b.Release()
			return false, err
		}
		rec := b.Build()
		b.Release()
		col := rec.Column(fid)
		col.Retain()
		cols[fid] = col
		size += arrowDataBufferBytes(col.Data())
		rec.Release()
	}
	for row := range rows {
		if err := visit(cols, row); err != nil {
			return true, err
		}
	}
	if budgetReached {
		return true, errScalarSampleBudgetReached
	}
	return true, nil
}
