//go:build test && dynamic

package snview_test

import (
	"context"
	"strconv"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/sqscheduler"
	"github.com/milvus-io/milvus/internal/views/viewquery/viewquerytest"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func testGrowingScheduler(t *testing.T) *sqscheduler.SQScheduler {
	pool := sqscheduler.NewSQScheduler(715, metrics.StreamingNodeSQScheduler)
	t.Cleanup(pool.Close)
	return pool
}

func pinnedGrowingReads(t *testing.T, native *segcore.CCollection, selected []segcore.CSegment, ts uint64, identity any, release func()) *sqscheduler.PinnedSegments {
	t.Helper()
	coll, err := segments.NewCollectionFromCCollectionForViewQuery(native)
	require.NoError(t, err)
	items := make([]sqscheduler.PinnedSegment, len(selected))
	for i, seg := range selected {
		items[i] = sqscheduler.PinnedSegment{Segment: segments.NewGrowingSegmentForViewQuery(segments.ViewQueryGrowingSegmentInfo{CollectionID: 1, VChannel: "v1", ReadCollection: native}, seg), ReadIdentity: identity}
	}
	return sqscheduler.NewPinnedSegments(coll, querypb.DataScope_Streaming, ts, "v1", items, release)
}

func TestScheduledGrowingSearchAppliesBoostScorers(t *testing.T) {
	paramtable.Init()
	initcore.InitTraceConfig(paramtable.Get())
	initcore.InitExecExpressionFunctionFactory()
	storagePath := &paramtable.Get().LocalStorageCfg.Path
	previousPath := storagePath.GetValue()
	t.Cleanup(func() { paramtable.Get().Save(storagePath.Key, previousPath) })
	require.NoError(t, paramtable.Get().Save(storagePath.Key, t.TempDir()))
	require.NoError(t, initcore.InitLocalChunkManager(storagePath.GetValue()))
	require.NoError(t, initcore.InitMmapManager(paramtable.Get(), 1))
	require.NoError(t, initcore.InitTieredStorage(paramtable.Get()))
	schema := mock_segcore.GenTestCollectionSchema("sn_boost", schemapb.DataType_Int64, false)
	collection, err := segcore.CreateCCollection(&segcore.CreateCCollectionRequest{CollectionID: 1, Schema: schema, IndexMeta: mock_segcore.GenTestIndexMeta(1, schema)})
	require.NoError(t, err)
	defer collection.Release()
	segment, err := segcore.CreateCSegment(&segcore.CreateCSegmentRequest{Collection: collection, SegmentID: 1, SegmentType: segcore.SegmentTypeGrowing})
	require.NoError(t, err)
	defer segment.Release()
	insert, err := mock_segcore.GenInsertMsg(collection, 1, 1, 10)
	require.NoError(t, err)
	_, err = segment.Insert(context.Background(), &segcore.InsertRequest{RowIDs: insert.RowIDs, Timestamps: insert.Timestamps, Record: &segcorepb.InsertRecord{FieldsData: insert.FieldsData, NumRows: int64(len(insert.RowIDs))}})
	require.NoError(t, err)
	req, err := mock_segcore.GenQueryRequest(collection, []int64{1}, 1, 5, 1)
	require.NoError(t, err)
	req.Req.MvccTimestamp = 100
	scheduler := testGrowingScheduler(t)
	search := func() (*internalpb.SearchResults, error) {
		ts := req.Req.MvccTimestamp
		reads := pinnedGrowingReads(t, collection, []segcore.CSegment{segment}, ts, nil, nil)
		return viewquerytest.Search(t.Context(), scheduler, reads, req, &viewpb.QueryPlanMVCC{GrowingTimetick: ts})
	}
	base, err := search()
	require.NoError(t, err)
	plan := &planpb.PlanNode{}
	require.NoError(t, proto.Unmarshal(req.Req.SerializedExprPlan, plan))
	plan.Scorers = []*planpb.ScoreFunction{{Type: planpb.FunctionType_FunctionTypeWeight, Weight: 2.5}}
	plan.ScoreOption = &planpb.ScoreOption{BoostMode: planpb.BoostMode_BoostModeSum}
	req.Req.SerializedExprPlan, err = proto.Marshal(plan)
	require.NoError(t, err)
	ts := req.Req.MvccTimestamp
	released := false
	reads := pinnedGrowingReads(t, collection, []segcore.CSegment{segment}, ts, nil, func() { released = true })
	shard := &viewpb.ShardID{Vchannel: "v1"}
	version := &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{}}
	mvcc := &viewpb.QueryPlanMVCC{GrowingTimetick: ts}
	response, err := viewquerytest.HitReader(scheduler, reads).SearchOnView(t.Context(), &viewpb.SearchOnViewRequest{
		ShardId: shard, Version: version, Mvcc: mvcc, LegacyReq: req.Req,
		ExecutionOptions: &viewpb.SearchExecutionOptions{ReturnHitLocations: true},
	})
	boosted := response.GetLegacyResults()
	require.NoError(t, err)
	baseData, boostedData := &schemapb.SearchResultData{}, &schemapb.SearchResultData{}
	require.NoError(t, proto.Unmarshal(base.GetSlicedBlob(), baseData))
	require.NoError(t, proto.Unmarshal(boosted.GetSlicedBlob(), boostedData))
	require.NotEmpty(t, baseData.Scores)
	require.Nil(t, base.HitLocations)
	require.NotNil(t, boosted.HitLocations)
	require.True(t, released)
	require.Len(t, boosted.HitLocations.SegmentOffsets, len(boostedData.Scores))
	var pks []int64
	for _, field := range collection.Schema().GetFields() {
		if field.IsPrimaryKey {
			for _, values := range insert.FieldsData {
				if values.FieldId == field.FieldID {
					pks = values.GetScalars().GetLongData().GetData()
				}
			}
		}
	}
	require.NotEmpty(t, pks)
	for i, off := range boosted.HitLocations.SegmentOffsets {
		require.Equal(t, segment.ID(), boosted.HitLocations.SegmentIds[i])
		require.GreaterOrEqual(t, off, int64(0))
		require.Less(t, off, int64(len(pks)))
		require.Equal(t, boostedData.GetIds().GetIntId().Data[i], pks[off])
	}
	// Read back the original offsets after the Search RPC and its scheduler handle closed.
	// Delete after the Search snapshot. Even the last physical offset must
	// remain readable when the number of currently visible rows drops to zero.
	deleted := storage.NewInt64PrimaryKeys(int64(len(pks)))
	timestamps := make([]uint64, len(pks))
	for i, pk := range pks {
		deleted.Append(storage.NewInt64PrimaryKey(pk))
		timestamps[i] = ts + 1
	}
	_, err = segment.Delete(t.Context(), &segcore.DeleteRequest{PrimaryKeys: deleted, Timestamps: timestamps})
	require.NoError(t, err)
	require.Zero(t, segment.RowNum())
	require.EqualValues(t, len(pks), segcore.PhysicalRowCount(segment))
	fresh := pinnedGrowingReads(t, collection, []segcore.CSegment{segment}, ts, nil, nil)
	reader := viewquerytest.HitReader(scheduler, fresh)
	var pkID int64
	for _, field := range schema.Fields {
		if field.IsPrimaryKey {
			pkID = field.FieldID
			break
		}
	}
	request := &viewpb.ReadHitsOnViewRequest{
		ShardId: shard, Version: version, Mvcc: mvcc,
		CollectionId: req.Req.CollectionID, SchemaVersion: req.Req.SchemaVersion, OutputFieldIds: []int64{pkID},
		Segments: []*viewpb.SegmentHitOffsets{{SegmentId: segment.ID(), Offsets: boosted.HitLocations.SegmentOffsets}},
	}
	projection, err := reader.ReadHitsOnView(t.Context(), request)
	require.NoError(t, err)
	require.Equal(t, boostedData.Ids.GetIntId().Data, projection.GetLegacyResults().GetFieldsData()[0].GetScalars().GetLongData().Data)
	for _, offset := range []int64{-1, int64(len(pks))} {
		changed := proto.CloneOf(request)
		changed.Segments[0].Offsets[0] = offset
		retry := pinnedGrowingReads(t, collection, []segcore.CSegment{segment}, ts, nil, nil)
		result, err := viewquerytest.HitReader(scheduler, retry).ReadHitsOnView(t.Context(), changed)
		require.Nil(t, result)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
	}
	require.True(t, proto.Equal(baseData.GetIds(), boostedData.GetIds()))
	require.Len(t, boostedData.Scores, len(baseData.Scores))
	for i, score := range baseData.Scores {
		require.InDelta(t, score+2.5, boostedData.Scores[i], 0.001)
	}
}

func TestScheduledGrowingQueryMultiSegmentFieldRetrieval(t *testing.T) {
	// Force both offset reads through the same slot. Mockey's Origin trampoline
	// writes its function pointer on entry, so it also requires serialized calls.
	slots := &paramtable.Get().QueryNodeCfg.SearchPoolSize
	oldSlots := slots.SwapTempValue("1")
	defer slots.SwapTempValue(oldSlots)
	paramtable.Init()
	initcore.InitExecExpressionFunctionFactory()
	initcore.InitLocalChunkManager(t.TempDir())
	require.NoError(t, initcore.InitMmapManager(paramtable.Get(), 1))
	require.NoError(t, initcore.InitTieredStorage(paramtable.Get()))
	schema := &schemapb.CollectionSchema{Name: "sn_query_fields", Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "score", DataType: schemapb.DataType_Int64},
		{FieldID: 102, Name: "vector", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "4"}}},
		// Match the server schema after RootCoord appends system fields.
		{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
		{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
	}}
	collection, err := segcore.CreateCCollection(&segcore.CreateCCollectionRequest{CollectionID: 1, Schema: schema})
	require.NoError(t, err)
	defer collection.Release()
	ctx := context.Background()
	selected := make([]segcore.CSegment, 0, 2)
	for i := int64(0); i < 2; i++ {
		segment, err := segcore.CreateCSegment(&segcore.CreateCSegmentRequest{Collection: collection, SegmentID: i + 1, SegmentType: segcore.SegmentTypeGrowing})
		require.NoError(t, err)
		defer segment.Release()
		longField := func(id int64, values ...int64) *schemapb.FieldData {
			return &schemapb.FieldData{
				FieldId: id, Type: schemapb.DataType_Int64,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: values}}}},
			}
		}
		_, err = segment.Insert(ctx, &segcore.InsertRequest{RowIDs: []int64{i, i + 2}, Timestamps: []uint64{10, 10}, Record: &segcorepb.InsertRecord{
			NumRows: 2,
			FieldsData: []*schemapb.FieldData{
				longField(100, i, i+2), longField(101, i*10, (i+2)*10),
				{FieldId: 102, Type: schemapb.DataType_FloatVector, Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: 4, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: make([]float32, 8)}}}}},
			},
		}})
		require.NoError(t, err)
		selected = append(selected, segment)
	}
	t.Run("read selected hit offsets", func(t *testing.T) {
		reads := pinnedGrowingReads(t, collection, selected, 100, nil, nil)
		defer reads.Release()
		segs := reads.Selected()
		req := &viewpb.ReadHitsOnViewRequest{
			CollectionId: 1, Mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 100},
			OutputFieldIds: []int64{101, 100},
			Segments:       []*viewpb.SegmentHitOffsets{{SegmentId: 2, Offsets: []int64{1, 0, 1}}, {SegmentId: 1, Offsets: []int64{1}}},
		}
		result, err := segments.ReadSearchHitFields(ctx, req, reads.Collection, []segments.Segment{segs[1], segs[0]})
		require.NoError(t, err)
		require.EqualValues(t, 4, result.AllRetrieveCount)
		require.Len(t, result.FieldsData, 2)
		require.Equal(t, []int64{30, 10, 30, 20}, result.FieldsData[0].GetScalars().GetLongData().Data)
		require.Equal(t, []int64{3, 1, 3, 2}, result.FieldsData[1].GetScalars().GetLongData().Data)
	})
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	plan, err := planparserv2.CreateRetrievePlan(helper, "id >= 0", nil)
	require.NoError(t, err)
	plan.OutputFieldIds = []int64{100, 101, common.TimeStampField}
	expr, err := proto.Marshal(plan)
	require.NoError(t, err)
	req := &querypb.QueryRequest{Req: &internalpb.RetrieveRequest{CollectionID: 1, SerializedExprPlan: expr, OutputFieldsId: plan.OutputFieldIds, Limit: 3, MvccTimestamp: 100}, DmlChannels: []string{"v1"}}
	cfg := &paramtable.Get().CommonCfg.InterfaceZeroCopyEnabled
	old := cfg.GetValue()
	defer paramtable.Get().Save(cfg.Key, old)
	scheduler := testGrowingScheduler(t)
	query := func() (*internalpb.RetrieveResults, error) {
		reads := pinnedGrowingReads(t, collection, selected, 100, nil, nil)
		return viewquerytest.Query(ctx, scheduler, reads, req, &viewpb.QueryPlanMVCC{GrowingTimetick: 100, TransformingTimetick: 1})
	}
	for _, zeroCopy := range []bool{false, true} {
		t.Run(strconv.FormatBool(zeroCopy), func(t *testing.T) {
			require.NoError(t, paramtable.Get().Save(cfg.Key, strconv.FormatBool(zeroCopy)))
			var original func(context.Context, []segcore.CSegment, *segcore.RetrievePlan, []int32, []int64, int64) (arrow.Record, error)
			fill := mockey.Mock(segcore.FillRetrieveFieldsOrdered).Origin(&original).To(func(ctx context.Context, segments []segcore.CSegment, plan *segcore.RetrievePlan, indices []int32, offsets []int64, budget int64) (arrow.Record, error) {
				require.Len(t, segments, 1)
				return original(ctx, segments, plan, indices, offsets, budget)
			}).Build()
			defer fill.UnPatch()
			result, err := query()
			require.NoError(t, err)
			require.Equal(t, []int64{0, 1, 2}, result.GetIds().GetIntId().GetData())
			require.Len(t, result.GetFieldsData(), 3)
			require.Equal(t, []int64{0, 10, 20}, result.GetFieldsData()[1].GetScalars().GetLongData().GetData())
			require.Equal(t, []int64{10, 10, 10}, result.GetFieldsData()[2].GetScalars().GetLongData().GetData())
			if zeroCopy {
				require.EqualValues(t, 2, fill.Times(), "one Arrow read for each winning segment")
			} else {
				require.Zero(t, fill.Times())
			}
		})
	}
	t.Run("combined Arrow budget rejects before offset IO", func(t *testing.T) {
		oldArrow := cfg.SwapTempValue("true")
		defer cfg.SwapTempValue(oldArrow)
		budget := &paramtable.Get().QuotaConfig.MaxOutputSize
		// The three INT64 fields need 24 bytes per row. Two rows come
		// from the first segment, one from the second.
		oldBudget := budget.SwapTempValue("48")
		defer budget.SwapTempValue(oldBudget)
		fill := mockey.Mock(segcore.FillRetrieveFieldsOrdered).Return(nil, context.Canceled).Build()
		defer fill.UnPatch()
		_, err := query()
		require.ErrorContains(t, err, "estimated query output size")
		require.Zero(t, fill.Times())
	})
}
