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

package queryresource

import (
	"context"
	"crypto/sha256"
	"sync"
	"sync/atomic"

	"github.com/hashicorp/golang-lru/v2/simplelru"
	"github.com/klauspost/compress/zstd"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func readScalarSample(ctx context.Context, cm storage.ChunkManager, vec *clusteringpb.VectorClusterSpec) []byte {
	file, size := vec.GetScalarSampleFile(), vec.GetScalarSampleFileSize()
	if file == "" || size <= 0 || size > clusterutil.MaxScalarSampleBytes {
		return nil
	}
	blob, err := cm.ReadAt(ctx, file, 0, size)
	if err != nil || int64(len(blob)) != size {
		mlog.Warn(ctx, "cluster scalar sample unavailable", mlog.String("path", file), mlog.Err(err))
		return nil
	}
	return blob
}

type sampleCacheKey struct {
	sampleFile    string
	schemaVersion int32
}

// The epoch owns a reference to the native projection. Sharing a snapshot's
// sampleFilter across flushes and compactions with unchanged (sampleFile, schemaVersion)
// is safe; schema revisions get a distinct sampleCacheKey.
type sampleFilter struct {
	key        sampleCacheKey
	snapshot   *clusteringpb.ClusterStatsSnapshot
	schema     *schemapb.CollectionSchema
	compressed []byte

	// Protected by clusterViewModule.mu:
	refs int

	mu         sync.RWMutex
	closed     bool
	failed     bool
	collection *segcore.CCollection
	segment    segcore.CSegment
	fields     map[int64]schemapb.DataType

	cacheMu sync.Mutex
	ratios  *simplelru.LRU[[32]byte, float64]
}

var nextSampleSegmentID atomic.Int64

func (s *sampleFilter) isUnavailable() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.closed || s.failed
}

func (s *sampleFilter) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	if s.segment != nil {
		s.segment.Release()
		s.segment = nil
	}
	if s.collection != nil {
		s.collection.Release()
		s.collection = nil
	}
	s.cacheMu.Lock()
	s.ratios = nil
	s.cacheMu.Unlock()
}

// Check the actual protobuf payload before handing any offsets to native code.
func scalarColumnRows(fd *schemapb.FieldData) int {
	col := fd.GetScalars()
	switch fd.GetType() {
	case schemapb.DataType_Int64:
		return len(col.GetLongData().GetData())
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32:
		return len(col.GetIntData().GetData())
	case schemapb.DataType_Bool:
		return len(col.GetBoolData().GetData())
	case schemapb.DataType_Float:
		return len(col.GetFloatData().GetData())
	case schemapb.DataType_Double:
		return len(col.GetDoubleData().GetData())
	case schemapb.DataType_String, schemapb.DataType_VarChar:
		return len(col.GetStringData().GetData())
	case schemapb.DataType_JSON:
		return len(col.GetJsonData().GetData())
	case schemapb.DataType_Timestamptz:
		return len(col.GetTimestamptzData().GetData())
	case schemapb.DataType_Array:
		return len(col.GetArrayData().GetData())
	case schemapb.DataType_Geometry:
		return len(col.GetGeometryData().GetData())
	}
	return 0
}

func (s *sampleFilter) build(ctx context.Context) error {
	z, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(clusterutil.MaxScalarSampleBytes))
	if err != nil {
		return err
	}
	defer z.Close()
	raw, err := z.DecodeAll(s.compressed, nil)
	if err != nil {
		return merr.Wrap(err, "decode scalar sample")
	}
	record := &segcorepb.InsertRecord{}
	if err := proto.Unmarshal(raw, record); err != nil {
		return merr.Wrap(err, "parse scalar sample")
	}
	n := int(s.snapshot.GetVector().GetScalarSampleRows())
	if n <= 0 || n > clusterutil.MaxScalarSampleRows || record.GetNumRows() != int64(n) {
		return merr.WrapErrDataIntegrityMsg("invalid scalar sample row count")
	}
	scope := s.snapshot.GetScope()
	vecID := scope.GetFieldId()
	pk, err := typeutil.GetPrimaryFieldSchema(s.schema)
	if err != nil {
		return err
	}
	fields := make(map[int64]schemapb.DataType)
	projected := &schemapb.CollectionSchema{Name: "cluster_sample", Fields: []*schemapb.FieldSchema{
		{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
		{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
	}}
	usedNames := map[string]struct{}{
		common.RowIDFieldName:     {},
		common.TimeStampFieldName: {},
	}
	for _, fd := range record.GetFieldsData() {
		id := fd.GetFieldId()
		f := typeutil.GetFieldByID(s.schema, id)
		valid := typeutil.GetFieldDataValidData(fd)
		if id < common.StartOfUserFieldID || id == vecID || f == nil || fields[id] != schemapb.DataType_None || fd.GetType() != f.GetDataType() ||
			scalarColumnRows(fd) != n || len(valid) != 0 && len(valid) != n ||
			f.GetNullable() && len(valid) != n || f.GetDataType() == schemapb.DataType_Array && f.GetElementType() != fd.GetScalars().GetArrayData().GetElementType() {
			return merr.WrapErrDataIntegrityMsg("incompatible scalar sample field %d", id)
		}
		fields[id] = f.GetDataType()
		usedNames[f.GetName()] = struct{}{}
		if f.GetIsDynamic() {
			projected.EnableDynamicField = true
		}
		projected.Fields = append(projected.Fields, f)
	}
	if _, ok := fields[pk.GetFieldID()]; !ok {
		return merr.WrapErrDataIntegrityMsg("missing scalar sample primary key")
	}

	vecName := "__cluster_sample_vector"
	if vecField := typeutil.GetFieldByID(s.schema, vecID); vecField != nil && vecField.GetName() != "" {
		if _, collision := usedNames[vecField.GetName()]; !collision {
			vecName = vecField.GetName()
		}
	}
	for {
		if _, collision := usedNames[vecName]; !collision {
			break
		}
		vecName = "_" + vecName
	}

	// FilterOnly needs a valid ANN plan. Its two-dimensional placeholder and
	// zero vectors are local to this private segment and are never searched.
	projected.Fields = append(projected.Fields, &schemapb.FieldSchema{
		FieldID: vecID, Name: vecName, DataType: schemapb.DataType_FloatVector,
		TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "2"}},
	})
	record.FieldsData = append(record.FieldsData, &schemapb.FieldData{
		FieldId: vecID, Type: schemapb.DataType_FloatVector,
		Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: 2, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: make([]float32, n*2)}}}},
	})
	// Plan creation validates index metadata even when only filtering.
	index := &segcorepb.CollectionIndexMeta{MaxIndexRowCount: int64(n), IndexMetas: []*segcorepb.FieldIndexMeta{{
		FieldID: vecID, CollectionID: scope.GetCollectionId(), IndexName: "sample_flat",
		IndexParams: []*commonpb.KeyValuePair{{Key: "index_type", Value: "FLAT"}, {Key: "metric_type", Value: "L2"}},
	}}}
	collection, err := segcore.CreateCCollection(&segcore.CreateCCollectionRequest{CollectionID: scope.GetCollectionId(), Schema: projected, IndexMeta: index})
	if err != nil {
		return err
	}
	segment, err := segcore.CreateCSegment(&segcore.CreateCSegmentRequest{Collection: collection, SegmentID: nextSampleSegmentID.Add(-1), SegmentType: segcore.SegmentTypeGrowing})
	if err != nil {
		collection.Release()
		return err
	}
	insert := &segcore.InsertRequest{RowIDs: make([]int64, n), Timestamps: make([]uint64, n), Record: record}
	for i := range n {
		insert.RowIDs[i] = int64(i + 1)
		insert.Timestamps[i] = 1
	}
	if _, err := segment.Insert(ctx, insert); err != nil {
		segment.Release()
		collection.Release()
		return err
	}
	s.segment, s.collection, s.fields = segment, collection, fields
	s.ratios, _ = simplelru.NewLRU[[32]byte, float64](4096, nil)
	return nil
}

// Restrict estimation to deterministic expressions over available scalar fields.
func (s *sampleFilter) supports(expr *planpb.Expr) bool {
	has := func(col *planpb.ColumnInfo) bool {
		dt, ok := s.fields[col.GetFieldId()]
		return ok && dt == col.GetDataType() && !col.GetIsElementLevel()
	}
	switch v := expr.GetExpr().(type) {
	case *planpb.Expr_UnaryRangeExpr:
		switch v.UnaryRangeExpr.GetOp() {
		case planpb.OpType_TextMatch, planpb.OpType_PhraseMatch, planpb.OpType_TextMatchFuzzy, planpb.OpType_RegexMatch:
			return false
		}
		return has(v.UnaryRangeExpr.GetColumnInfo())
	case *planpb.Expr_BinaryRangeExpr:
		return has(v.BinaryRangeExpr.GetColumnInfo())
	case *planpb.Expr_NullExpr:
		return has(v.NullExpr.GetColumnInfo())
	case *planpb.Expr_TermExpr:
		return has(v.TermExpr.GetColumnInfo())
	case *planpb.Expr_CompareExpr:
		return has(v.CompareExpr.GetLeftColumnInfo()) && has(v.CompareExpr.GetRightColumnInfo())
	case *planpb.Expr_JsonContainsExpr:
		return has(v.JsonContainsExpr.GetColumnInfo())
	case *planpb.Expr_ExistsExpr:
		return has(v.ExistsExpr.GetInfo())
	case *planpb.Expr_UnaryExpr:
		return s.supports(v.UnaryExpr.GetChild())
	case *planpb.Expr_BinaryExpr:
		return s.supports(v.BinaryExpr.GetLeft()) && s.supports(v.BinaryExpr.GetRight())
	}
	return false
}

func (s *sampleFilter) estimate(ctx context.Context, serialized string) (float64, bool) {
	if ctx.Err() != nil || serialized == "" {
		return 0, false
	}
	key := sha256.Sum256([]byte(serialized))

	s.mu.RLock()
	if s.closed || s.failed {
		s.mu.RUnlock()
		return 0, false
	}
	built := s.segment != nil
	if built {
		s.cacheMu.Lock()
		var ratio float64
		var ok bool
		if s.ratios != nil {
			ratio, ok = s.ratios.Get(key)
		}
		s.cacheMu.Unlock()
		if ok {
			s.mu.RUnlock()
			return ratio, true
		}
	}
	s.mu.RUnlock()

	if !built {
		s.mu.Lock()
		if s.closed || s.failed || ctx.Err() != nil {
			s.mu.Unlock()
			return 0, false
		}
		if s.segment == nil {
			if err := s.build(ctx); err != nil {
				if ctx.Err() == nil {
					s.failed = true
					mlog.Warn(ctx, "skipping unavailable cluster scalar projection", mlog.Err(err))
				}
				s.mu.Unlock()
				return 0, false
			}
		}
		s.mu.Unlock()
	}

	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed || s.failed || s.segment == nil || ctx.Err() != nil {
		return 0, false
	}
	s.cacheMu.Lock()
	if s.ratios != nil {
		if ratio, ok := s.ratios.Get(key); ok {
			s.cacheMu.Unlock()
			return ratio, true
		}
	}
	s.cacheMu.Unlock()

	expr := &planpb.Expr{}
	if proto.Unmarshal([]byte(serialized), expr) != nil || !s.supports(expr) {
		return 0, false
	}
	count, err := s.count(ctx, expr)
	n := int64(s.snapshot.GetVector().GetScalarSampleRows())
	if err != nil || count < 0 || count > n {
		return 0, false
	}
	// A finite sample cannot prove an empty scope. Bound the expansion by n.
	ratio := float64(max(int64(1), count)) / float64(n)
	mlog.Debug(ctx, "computed scalar sample selectivity", mlog.Int64("rows", n), mlog.Int64("matched", count), mlog.Float64("passRatio", ratio))
	s.cacheMu.Lock()
	if s.ratios != nil {
		s.ratios.Add(key, ratio)
	}
	s.cacheMu.Unlock()
	return ratio, true
}

func (s *sampleFilter) count(ctx context.Context, expr *planpb.Expr) (int64, error) {
	id := s.snapshot.GetScope().GetFieldId()
	plan, err := proto.Marshal(&planpb.PlanNode{Node: &planpb.PlanNode_VectorAnns{VectorAnns: &planpb.VectorANNS{
		FieldId: id, VectorType: planpb.VectorType_FloatVector, PlaceholderTag: "$0", Predicates: expr,
		QueryInfo: &planpb.QueryInfo{Topk: 1, MetricType: "L2", SearchParams: "{}"},
	}}})
	if err != nil {
		return 0, err
	}
	ph, err := proto.Marshal(&commonpb.PlaceholderGroup{Placeholders: []*commonpb.PlaceholderValue{
		{Tag: "$0", Type: commonpb.PlaceholderType_FloatVector, Values: [][]byte{make([]byte, 8)}},
	}})
	if err != nil {
		return 0, err
	}
	req, err := segcore.NewSearchRequest(s.collection, &querypb.SearchRequest{FilterOnly: true, Req: &internalpb.SearchRequest{
		CollectionID: s.collection.ID(), FieldId: id, SerializedExprPlan: plan, Topk: 1, Nq: 1, MetricType: "L2", MvccTimestamp: 2,
	}}, ph)
	if err != nil {
		return 0, err
	}
	defer req.Delete()
	result, err := s.segment.Search(ctx, req)
	if err != nil {
		return 0, err
	}
	defer result.Release()
	return result.ValidCount(), nil
}
