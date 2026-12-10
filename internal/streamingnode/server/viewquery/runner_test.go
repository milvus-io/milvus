//go:build test && dynamic

package viewquery

import (
	"context"
	"strconv"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/sqscheduler"
	"github.com/milvus-io/milvus/internal/views/viewquery/hitpin"
	"github.com/milvus-io/milvus/internal/views/viewquery/viewquerytest"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type nativeGrowingHandle struct {
	fakeGrowingSegmentHandle
	collection *segcore.CCollection
	segment    segcore.CSegment
}

func (h nativeGrowingHandle) Collection() *segcore.CCollection { return h.collection }
func (h nativeGrowingHandle) Segment() segcore.CSegment        { return h.segment }

func testGrowingScheduler(t *testing.T) *Scheduler {
	pool := sqscheduler.NewSQScheduler(715, metrics.StreamingNodeSQScheduler)
	t.Cleanup(pool.Close)
	return NewScheduler(NewSegmentTaskExecutor(pool))
}

func TestSearchTaskRunnerUsesDirectExecutionPath(t *testing.T) {
	_, err := searchTaskRunner{}.Search(context.Background(), nil, nil, &querypb.SearchRequest{}, 1)

	require.Error(t, err)
	assert.NotContains(t, err.Error(), "not implemented")
	assert.Contains(t, err.Error(), "nil collection")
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
	scheduler := testGrowingScheduler(t)
	search := func() (*internalpb.SearchResults, error) {
		tasks := snview.NewSNSearchSegmentTasks([]snview.SNSearchSegmentTask{{
			Handle:  nativeGrowingHandle{fakeGrowingSegmentHandle: fakeGrowingSegmentHandle{id: 1}, collection: collection, segment: segment},
			Request: req.Req, MVCC: &viewpb.QueryPlanMVCC{GrowingTimetick: req.Req.MvccTimestamp}, VChannel: "v1",
		}})
		defer tasks.Release()
		return scheduler.Search(t.Context(), tasks)
	}
	base, err := search()
	require.NoError(t, err)
	plan := &planpb.PlanNode{}
	require.NoError(t, proto.Unmarshal(req.Req.SerializedExprPlan, plan))
	plan.Scorers = []*planpb.ScoreFunction{{Type: planpb.FunctionType_FunctionTypeWeight, Weight: 2.5}}
	plan.ScoreOption = &planpb.ScoreOption{BoostMode: planpb.BoostMode_BoostModeSum}
	req.Req.SerializedExprPlan, err = proto.Marshal(plan)
	require.NoError(t, err)
	pool := sqscheduler.NewSQScheduler(715, metrics.StreamingNodeSQScheduler)
	defer pool.Close()
	var store hitpin.Store
	defer store.Close()
	coll, segs, err := buildGrowingSearchTaskInputs(collection, []segcore.CSegment{segment}, req)
	require.NoError(t, err)
	handle := nativeGrowingHandle{fakeGrowingSegmentHandle: fakeGrowingSegmentHandle{id: 1}, collection: collection, segment: segment}
	reads := sqscheduler.NewSearchHitReadSet(coll, req.Scope, req.Req.MvccTimestamp, "v1", []sqscheduler.PinnedSegment{{Segment: segs[0]}}, []nativeGrowingHandle{handle}, &store)
	boosted, err := viewquerytest.Search(t.Context(), pool, reads, req, &viewpb.QueryPlanMVCC{GrowingTimetick: req.Req.MvccTimestamp})
	require.NoError(t, err)
	baseData, boostedData := &schemapb.SearchResultData{}, &schemapb.SearchResultData{}
	require.NoError(t, proto.Unmarshal(base.GetSlicedBlob(), baseData))
	require.NoError(t, proto.Unmarshal(boosted.GetSlicedBlob(), boostedData))
	require.NotEmpty(t, baseData.Scores)
	require.Nil(t, base.HitLocations)
	require.NotEmpty(t, boosted.HitLocations.GetPinToken())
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
	// Read back the pinned offsets after the Search RPC and its scheduler handle closed.
	reader := viewquerytest.HitReader(pool, reads)
	shard := &viewpb.ShardID{Vchannel: "v1"}
	var pkID int64
	for _, field := range schema.Fields {
		if field.IsPrimaryKey {
			pkID = field.FieldID
			break
		}
	}
	projection, err := reader.ReadSearchHits(t.Context(), &viewpb.ReadSearchHitsRequest{
		ShardId: shard, Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{}}, Mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: req.Req.MvccTimestamp},
		PinToken: boosted.HitLocations.PinToken, CollectionId: req.Req.CollectionID, SchemaVersion: req.Req.SchemaVersion, OutputFieldIds: []int64{pkID},
		Segments: []*viewpb.SegmentHitOffsets{{SegmentId: segment.ID(), Offsets: boosted.HitLocations.SegmentOffsets}},
	})
	require.NoError(t, err)
	require.Equal(t, boostedData.Ids.GetIntId().Data, projection.FieldsData[0].GetScalars().GetLongData().Data)
	_, err = reader.ReleaseSearchHits(t.Context(), &viewpb.ReleaseSearchHitsRequest{ShardId: shard, PinToken: boosted.HitLocations.PinToken})
	require.NoError(t, err)
	require.True(t, proto.Equal(baseData.GetIds(), boostedData.GetIds()))
	require.Len(t, boostedData.Scores, len(baseData.Scores))
	for i, score := range baseData.Scores {
		require.InDelta(t, score+2.5, boostedData.Scores[i], 0.001)
	}
}

func TestQueryTaskRunnerUsesDirectExecutionPath(t *testing.T) {
	_, err := queryTaskRunner{}.Query(context.Background(), nil, nil, &querypb.QueryRequest{}, 1)

	require.Error(t, err)
	assert.NotContains(t, err.Error(), "not implemented")
	assert.Contains(t, err.Error(), "nil collection")
}

// Exercise the real SN adapter -> QueryTask -> IgnoreNonPk -> field refill chain.
// Both segments contribute rows so enabling zero-copy used to panic while
// asserting an SN adapter to *segments.LocalSegment.
func TestScheduledGrowingQueryMultiSegmentFieldRetrieval(t *testing.T) {
	// Force both offset reads through the same slot. Mockey's Origin trampoline
	// writes its function pointer on entry, so it also requires serialized calls.
	ratio := &paramtable.Get().QueryNodeCfg.CGOPoolSizeRatio
	oldRatio := ratio.SwapTempValue("1")
	defer ratio.SwapTempValue(oldRatio)
	slots := &paramtable.Get().QueryNodeCfg.MaxReadConcurrency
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
	t.Run("read pinned hit offsets", func(t *testing.T) {
		coll, segs, err := buildGrowingTaskInputs(collection, []segcore.CSegment{selected[1], selected[0]}, 1, 0, "v1")
		require.NoError(t, err)
		req := &viewpb.ReadSearchHitsRequest{
			CollectionId: 1, Mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 100},
			OutputFieldIds: []int64{101, 100},
			Segments:       []*viewpb.SegmentHitOffsets{{SegmentId: 2, Offsets: []int64{1, 0, 1}}, {SegmentId: 1, Offsets: []int64{1}}},
		}
		result, err := segments.ReadSearchHitFields(ctx, req, coll, segs)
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
	var selection []snview.SNQuerySegmentTask
	for i, segment := range selected {
		selection = append(selection, snview.SNQuerySegmentTask{
			Handle:  nativeGrowingHandle{fakeGrowingSegmentHandle: fakeGrowingSegmentHandle{id: int64(i + 1)}, collection: collection, segment: segment},
			Request: req.Req, MVCC: &viewpb.QueryPlanMVCC{GrowingTimetick: 100, TransformingTimetick: 1}, VChannel: "v1",
		})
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
			selection := snview.NewSNQuerySegmentTasks(selection)
			defer selection.Release()
			result, err := scheduler.Query(ctx, selection)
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
		pinned := snview.NewSNQuerySegmentTasks(selection)
		defer pinned.Release()
		_, err := scheduler.Query(ctx, pinned)
		require.ErrorContains(t, err, "estimated query output size")
		require.Zero(t, fill.Times())
	})
}
