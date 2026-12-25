//go:build test && dynamic

package qnview_test

import (
	"context"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/bytedance/mockey"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/querynodev2/pkoracle"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/execution"
	"github.com/milvus-io/milvus/internal/views/execution/executiontest"
	"github.com/milvus-io/milvus/internal/views/optimizer"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/sqscheduler"
	"github.com/milvus-io/milvus/internal/views/sqscheduler/schedulertest"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	framework "github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/internal/views/viewquery/viewquerytest"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type nativeReadable struct {
	qnview.TransformSegment
	collection *segments.Collection
	read       segments.Segment
}

func (s nativeReadable) ID() int64                        { return s.read.ID() }
func (s nativeReadable) VChannel() string                 { return "v1" }
func (s nativeReadable) Collection() *segments.Collection { return s.collection }
func (s nativeReadable) QuerySegment() segments.Segment   { return s.read }

type physicalScan struct{ segment, nq int64 }

type observedSearchSegment struct {
	segments.Segment
	before func(physicalScan) error
}

func (s observedSearchSegment) Search(ctx context.Context, req *segments.SearchRequest) (*segments.SearchResult, error) {
	if err := s.before(physicalScan{s.ID(), req.GetNumOfQuery()}); err != nil {
		return nil, err
	}
	return s.Segment.Search(ctx, req)
}

func observeScans(reads *sqscheduler.PinnedSegments, before func(physicalScan) error) {
	for i, seg := range reads.Segments {
		reads.Segments[i].Segment = observedSearchSegment{Segment: seg.Segment, before: before}
	}
}

type gatedSearchSegment struct {
	segments.Segment
	started chan<- int64
	gate    <-chan struct{}
}

func (s gatedSearchSegment) Search(ctx context.Context, req *segments.SearchRequest) (*segments.SearchResult, error) {
	select {
	case s.started <- req.GetNumOfQuery():
	default:
	}
	select {
	case <-s.gate:
		return s.Segment.Search(ctx, req)
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	}
}

// Exercise native plan construction, both segment scans, cross-segment refine,
// Arrow export and the NQ split. Only the provider's pin identity is substituted.
func TestSQSchedulerNativeSearchAndQuery(t *testing.T) {
	pt := paramtable.Get()
	key := pt.QueryNodeCfg.SearchPoolSize.Key
	const oneSlot = "0.0001"
	twoSlots := strconv.FormatFloat(1.5/float64(hardware.GetCPUNum()), 'g', -1, 64)
	require.NoError(t, pt.Save(key, oneSlot))
	t.Cleanup(func() { require.NoError(t, pt.Reset(key)) })
	initcore.InitExecExpressionFunctionFactory()
	require.NoError(t, initcore.InitLocalChunkManager(t.TempDir()))
	require.NoError(t, initcore.InitMmapManager(paramtable.Get(), 1))
	require.NoError(t, initcore.InitTieredStorage(paramtable.Get()))
	schema := schedulertest.VectorSchema()
	index := &segcorepb.CollectionIndexMeta{MaxIndexRowCount: 1000, IndexMetas: []*segcorepb.FieldIndexMeta{{CollectionID: 1, FieldID: 101, IndexParams: []*commonpb.KeyValuePair{{Key: "index_type", Value: "FLAT"}, {Key: "metric_type", Value: "L2"}}}}}
	collection, err := segments.NewCollection(1, schema, index, nil)
	require.NoError(t, err)
	defer segments.DeleteCollection(collection)
	var handles []qnview.SealedSegmentHandle
	for i := int64(1); i <= 3; i++ {
		native, err := collection.CreateCSegment(t.Context(), &segcore.CreateCSegmentRequest{SegmentID: i, SegmentType: segcore.SegmentTypeGrowing})
		require.NoError(t, err)
		defer native.Release()
		_, err = native.Insert(t.Context(), &segcore.InsertRequest{RowIDs: []int64{i}, Timestamps: []uint64{1}, Record: &segcorepb.InsertRecord{NumRows: 1, FieldsData: []*schemapb.FieldData{
			{FieldId: 100, Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{i}}}}}},
			{FieldId: 101, Type: schemapb.DataType_FloatVector, Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: 2, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{float32(i), float32(i)}}}}}},
		}}})
		require.NoError(t, err)
		seg := nativeReadable{collection: collection, read: segments.NewGrowingSegmentForViewQuery(segments.ViewQueryGrowingSegmentInfo{CollectionID: 1, VChannel: "v1"}, native)}
		handles = append(handles, fakeSealedSegmentHandle{id: i, segment: seg})
	}
	allHandles := handles
	handles = handles[:2]
	keys := []qnview.SegmentReadIdentity{{Collection: &segments.Collection{}}, {Collection: &segments.Collection{}}, {Collection: &segments.Collection{}}}
	idMock := mockey.Mock(qnview.SearchReadIdentity).To(func(h qnview.SealedSegmentHandle) qnview.SegmentReadIdentity {
		return keys[h.Segment().(nativeReadable).read.ID()-1]
	}).Build()
	defer idMock.UnPatch()
	var borrows atomic.Int64
	borrow := mockey.Mock(qnview.BorrowSearchHandle).To(func(qnview.SealedSegmentHandle) func() { borrows.Add(1); return func() { borrows.Add(-1) } }).Build()
	defer borrow.UnPatch()
	mvcc := &viewpb.QueryPlanMVCC{GrowingTimetick: 3, TransformingTimetick: 2}
	scheduler := sqscheduler.NewSQScheduler(705, metrics.QueryNodeSQScheduler)
	defer scheduler.Close()
	s := sealedStageFixture{scheduler}
	blockQuery := func(t *testing.T, started chan<- int, release <-chan struct{}) <-chan error {
		helper, err := typeutil.CreateSchemaHelper(schema)
		require.NoError(t, err)
		plan, err := planparserv2.CreateRetrievePlan(helper, "id>0", nil)
		require.NoError(t, err)
		plan.OutputFieldIds = []int64{100, common.TimeStampField}
		expr, err := proto.Marshal(plan)
		require.NoError(t, err)
		var scan func(*execution.ViewQuery, context.Context, int) error
		patch := mockey.Mock((*execution.ViewQuery).Scan).Origin(&scan).To(func(q *execution.ViewQuery, ctx context.Context, i int) error {
			started <- i
			select {
			case <-release:
				return scan(q, ctx, i)
			case <-ctx.Done():
				return context.Cause(ctx)
			}
		}).Build()
		t.Cleanup(func() { patch.UnPatch() })
		done := make(chan error, 1)
		go func() {
			_, err := s.Query(t.Context(), []sealedQueryInput{{Handle: handles[0], Request: &internalpb.RetrieveRequest{CollectionID: 1, SerializedExprPlan: expr, OutputFieldsId: plan.OutputFieldIds, Limit: 2}, MVCC: mvcc}})
			done <- err
		}()
		return done
	}
	awaitDepth := func(t *testing.T, depth int) {
		t.Helper()
		pending := metrics.QueryNodeSQScheduler.PendingTasks.WithLabelValues("705")
		require.Eventually(t, func() bool { return testutil.ToFloat64(pending) == float64(depth) }, 5*time.Second, time.Millisecond)
	}
	t.Run("hybrid admission and failure", func(t *testing.T) {
		handler := qnview.NewQNQueryViewHandler(nil)
		server := framework.NewFramework(handler, optimizer.NewNoopLocalOptimizer(), scheduler)
		var pins atomic.Int64
		var beforePin func(int64)
		reads := []segments.Segment{handles[0].Segment().(nativeReadable).read, handles[1].Segment().(nativeReadable).read}
		defer mockey.Mock((*qnview.QNQueryViewHandler).OpenScope).To(func(_ *qnview.QNQueryViewHandler, _ context.Context, scope framework.ReadScope) (*framework.OpenedReadScope, error) {
			id := scope.PartitionIDs[0]
			return &framework.OpenedReadScope{Release: func() {}, Pin: func(context.Context, *viewpb.SegmentSelection) (*sqscheduler.PinnedSegments, error) {
				if beforePin != nil {
					beforePin(id)
				}
				pins.Add(1)
				seg := reads[id-1]
				return sqscheduler.NewPinnedSegments(collection, querypb.DataScope_Historical, 2, "v1", []sqscheduler.PinnedSegment{{Segment: seg}}, func() { pins.Add(-1) }), nil
			}}, nil
		}).Build().UnPatch()
		makeRequest := func() *viewpb.SearchOnViewRequest {
			parent := schedulertest.FloatANN(t, 1)
			parent.IsAdvanced = true
			for _, id := range []int64{1, 0, 2} {
				sub := schedulertest.FloatANN(t, float32(id))
				parent.SubReqs = append(parent.SubReqs, &internalpb.SubSearchRequest{Skip: id == 0, Nq: 1, Topk: 1, PartitionIDs: []int64{id}, SerializedExprPlan: sub.SerializedExprPlan, PlaceholderGroup: sub.PlaceholderGroup})
			}
			return &viewpb.SearchOnViewRequest{LegacyReq: parent, Mvcc: mvcc, ShardId: &viewpb.ShardID{Vchannel: "v1"}, Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{}}}
		}
		t.Run("prepare failure admits zero scans", func(t *testing.T) {
			release := make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			started := make(chan int, 1)
			blocker := blockQuery(t, started, release)
			receive(t, started)
			var depthAtSecondPin float64
			beforePin = func(id int64) {
				if id == 2 {
					depthAtSecondPin = testutil.ToFloat64(metrics.QueryNodeSQScheduler.PendingTasks.WithLabelValues("705"))
				}
			}
			defer func() { beforePin = nil }()
			req := makeRequest()
			req.LegacyReq.SubReqs[2].PlaceholderGroup = nil
			_, err := server.SearchOnView(t.Context(), req)
			require.Error(t, err)
			require.Zero(t, depthAtSecondPin)
			require.Zero(t, pins.Load())
			unblock()
			require.NoError(t, receive(t, blocker))
		})
		t.Run("canceled admission releases all prepared inputs", func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			beforePin = func(id int64) {
				if id == 2 {
					cancel()
				}
			}
			defer func() { beforePin = nil }()
			_, err := server.SearchOnView(ctx, makeRequest())
			require.ErrorIs(t, err, context.Canceled)
			require.Zero(t, pins.Load())
			awaitDepth(t, 0)
		})
		t.Run("caller deadline wakes hybrid search before native drain", func(t *testing.T) {
			entered := make(chan int64, 1)
			release := make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer mockey.Mock(segments.SearchSelectedSegments).To(func(ctx context.Context, _ *segments.SearchRequest, selected []segments.Segment) ([]*segments.SearchResult, error) {
				// Mockey calls through reflection, which can grow the caller stack.
				// Own the selection across blocking and Origin calls.
				selected = slices.Clone(selected)
				entered <- selected[0].ID()
				<-ctx.Done()
				<-release
				return nil, context.Cause(ctx)
			}).Build().UnPatch()
			defer unblock()
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			req := makeRequest()
			done := make(chan error, 1)
			go func() { _, err := server.SearchOnView(ctx, req); done <- err }()
			require.EqualValues(t, 1, receive(t, entered))
			require.ErrorIs(t, receive(t, done), context.DeadlineExceeded)
			require.Eventually(t, func() bool { return pins.Load() == 1 }, 5*time.Second, time.Millisecond)
			unblock()
			require.Eventually(t, func() bool { return pins.Load() == 0 }, 5*time.Second, time.Millisecond)
		})
		t.Run("a ready sibling reduces while the first scan waits", func(t *testing.T) {
			require.NoError(t, pt.Save(key, twoSlots))
			t.Cleanup(func() { require.NoError(t, pt.Save(key, oneSlot)) })
			started, gate := make(chan int64, 1), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(gate) })
			reduce := metrics.QueryNodeSQScheduler.StageQueueWait.WithLabelValues("705", "search_reduce")
			before := executiontest.HistogramSampleCount(t, reduce)
			first := reads[0]
			reads[0] = gatedSearchSegment{Segment: first, started: started, gate: gate}
			defer func() { reads[0] = first }()
			done := make(chan error, 1)
			req := makeRequest()
			go func() { _, err := server.SearchOnView(t.Context(), req); done <- err }()
			defer func() {
				unblock()
				require.NoError(t, receive(t, done))
			}()
			receive(t, started)
			require.Eventually(t, func() bool { return executiontest.HistogramSampleCount(t, reduce) > before }, 5*time.Second, time.Millisecond)
		})
		t.Run("hybrid FilterOnly status fails the handle", func(t *testing.T) {
			failure := merr.WrapErrServiceInternalMsg("filter result failed")
			defer mockey.Mock(execution.ViewFilterResult).Return(&internalpb.SearchResults{Status: merr.Status(failure)}).Build().UnPatch()
			req := makeRequest()
			req.ExecutionOptions = &viewpb.SearchExecutionOptions{FilterOnly: true}
			out, err := server.SearchOnView(t.Context(), req)
			require.Nil(t, out)
			require.ErrorContains(t, err, "filter result failed")
		})
		t.Run("subresults preserve indices across skipped search", func(t *testing.T) {
			res, err := server.SearchOnView(t.Context(), makeRequest())
			require.NoError(t, err)
			rows := res.LegacyResults.SubResults
			require.Len(t, rows, 3)
			for i, row := range rows {
				require.EqualValues(t, i, row.ReqIndex)
			}
			for i, id := range map[int]int64{0: 1, 2: 2} {
				row := rows[i]
				decoded, err := segments.DecodeSearchResults(t.Context(), []*internalpb.SearchResults{{ResultData: row.ResultData, SlicedBlob: row.SlicedBlob}})
				require.NoError(t, err)
				require.Equal(t, []int64{id}, decoded[0].GetIds().GetIntId().GetData())
			}
			require.Zero(t, pins.Load())
		})
		t.Run("metering follows pinned reads and subquery nq", func(t *testing.T) {
			req := makeRequest()
			req.LegacyReq.CollectSearchReadUsage = true
			req.LegacyReq.SearchReadFieldIds = []int64{100}
			first := req.LegacyReq.SubReqs[0]
			placeholders := &commonpb.PlaceholderGroup{}
			require.NoError(t, proto.Unmarshal(first.PlaceholderGroup, placeholders))
			vec := placeholders.Placeholders[0]
			vec.Values = append(vec.Values, vec.Values[0])
			first.PlaceholderGroup, err = proto.Marshal(placeholders)
			require.NoError(t, err)
			first.Nq = 2

			result, err := server.SearchOnView(t.Context(), req)
			require.NoError(t, err)
			usage := result.GetLegacyResults().GetSearchReadUsage()
			require.NotNil(t, usage)
			require.EqualValues(t, 3*(2*4+8), usage.GetDataBytes())

			helper, err := typeutil.CreateSchemaHelper(schema)
			require.NoError(t, err)
			queryPlan, err := planparserv2.CreateRetrievePlan(helper, "id > 100", nil)
			require.NoError(t, err)
			queryPlan.OutputFieldIds = []int64{100}
			expr, err := proto.Marshal(queryPlan)
			require.NoError(t, err)
			query := &viewpb.QueryOnViewRequest{
				ShardId: req.ShardId, Version: req.Version, Mvcc: mvcc,
				LegacyReq: &internalpb.RetrieveRequest{CollectionID: 1, PartitionIDs: []int64{2}, SerializedExprPlan: expr, OutputFieldsId: queryPlan.OutputFieldIds, Limit: 2, CollectQueryReadUsage: true},
			}
			retrieved, err := server.QueryOnView(t.Context(), query)
			require.NoError(t, err)
			require.Empty(t, retrieved.GetLegacyResults().GetIds().GetIntId().GetData())
			require.EqualValues(t, 8, retrieved.GetLegacyResults().GetCostAggregation().GetQueryReadUsage().GetDataBytes())

			filter := schedulertest.FloatANN(t, 1)
			filter.CollectSearchReadUsage = true
			filter.PartitionIDs = []int64{2}
			ann := &planpb.PlanNode{}
			require.NoError(t, proto.Unmarshal(filter.SerializedExprPlan, ann))
			ann.GetVectorAnns().Predicates = queryPlan.GetQuery().GetPredicates()
			filter.SerializedExprPlan, err = proto.Marshal(ann)
			require.NoError(t, err)
			filtered, err := server.SearchOnView(t.Context(), &viewpb.SearchOnViewRequest{
				ShardId: req.ShardId, Version: req.Version, Mvcc: mvcc, LegacyReq: filter,
				ExecutionOptions: &viewpb.SearchExecutionOptions{FilterOnly: true},
			})
			require.NoError(t, err)
			require.EqualValues(t, 8, filtered.GetLegacyResults().GetSearchReadUsage().GetDataBytes())
			require.Equal(t, []int64{0}, filtered.GetLegacyResults().GetFilterValidCounts())
		})
	})
	search := func(ctx context.Context, v float32, reverse bool) (*internalpb.SearchResults, error) {
		req := schedulertest.FloatANN(t, v)
		selection := []sealedSearchInput{{Handle: handles[0], Request: req, MVCC: mvcc}, {Handle: handles[1], Request: req, MVCC: mvcc}}
		if reverse {
			selection[0], selection[1] = selection[1], selection[0]
		}
		return s.Search(ctx, selection)
	}
	baseline := make([]*internalpb.SearchResults, 2)
	for i := range baseline {
		baseline[i], err = search(t.Context(), float32(i+1), false)
		require.NoError(t, err)
	}
	t.Run("encode in reduce when no field reads remain", func(t *testing.T) {
		req := schedulertest.FloatANN(t, 1)
		var plan planpb.PlanNode
		require.NoError(t, proto.Unmarshal(req.SerializedExprPlan, &plan))
		plan.OutputFieldIds = nil
		req.OutputFieldsId = nil
		req.SerializedExprPlan, err = proto.Marshal(&plan)
		require.NoError(t, err)
		tasks := []sealedSearchInput{{Handle: handles[0], Request: req, MVCC: mvcc}, {Handle: handles[1], Request: req, MVCC: mvcc}}
		encodes := metrics.QueryNodeSQScheduler.TaskQueueWait.WithLabelValues("705", "search_encode", "dispatched")
		before := executiontest.HistogramSampleCount(t, encodes)
		for _, zeroCopy := range []bool{false, true} {
			t.Run(strconv.FormatBool(zeroCopy), func(t *testing.T) {
				cfg := &paramtable.Get().QueryNodeCfg.EnableResultZeroCopy
				previous := cfg.SwapTempValue(strconv.FormatBool(zeroCopy))
				defer cfg.SwapTempValue(previous)
				out, err := s.Search(t.Context(), tasks)
				require.NoError(t, err)
				require.Equal(t, zeroCopy, out.GetResultData() != nil)
				data, err := segments.DecodeSearchResults(t.Context(), []*internalpb.SearchResults{out})
				require.NoError(t, err)
				require.Equal(t, []int64{1}, data[0].GetIds().GetIntId().GetData())
				require.Equal(t, baseline[0].GetChannelsMvcc(), out.GetChannelsMvcc())
				require.Equal(t, before, executiontest.HistogramSampleCount(t, encodes))
			})
		}
		// The final fetch worker assembles and encodes before returning its slot.
		_, err = search(t.Context(), 1, false)
		require.NoError(t, err)
		require.Equal(t, before, executiontest.HistogramSampleCount(t, encodes))

		t.Run("canceled between reduce and encode", func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			cause := viewerror.NewViewInvalidated("canceled after reduce")
			defer cancel(nil)
			defer mockey.Mock((*execution.ViewSearchHits).FetchCount).To(func(*execution.ViewSearchHits) int {
				cancel(cause)
				return 0
			}).Build().UnPatch()
			encode := mockey.Mock((*execution.ViewSearchHits).Results).Return(nil, cause).Build()
			defer encode.UnPatch()
			local := sqscheduler.NewSQScheduler(706, metrics.QueryNodeSQScheduler)
			out, err := (sealedStageFixture{local}).Search(ctx, tasks)
			local.Close() // Wait for physical completion before checking the encoder.
			require.Same(t, cause, err)
			require.Nil(t, out)
			require.Zero(t, encode.Times())
		})

		t.Run("canceled after field assembly", func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			cause := viewerror.NewViewInvalidated("canceled after assembly")
			defer mockey.Mock((*execution.ViewSearchHits).AssembleFields).To(func(*execution.ViewSearchHits, context.Context) error { cancel(cause); return nil }).Build().UnPatch()
			encode := mockey.Mock((*execution.ViewSearchHits).Results).Return(nil, cause).Build()
			defer encode.UnPatch()
			local := sqscheduler.NewSQScheduler(707, metrics.QueryNodeSQScheduler)
			out, err := (sealedStageFixture{local}).Search(ctx, []sealedSearchInput{
				{Handle: handles[0], Request: schedulertest.FloatANN(t, 1), MVCC: mvcc},
			})
			local.Close()
			require.Same(t, cause, err)
			require.Nil(t, out)
			require.Zero(t, encode.Times())
		})

		cause := viewerror.NewViewInvalidated("encode interrupted")
		defer mockey.Mock((*execution.ViewSearchHits).Results).Return(nil, cause).Build().UnPatch()
		out, err := s.Search(t.Context(), tasks)
		require.Same(t, cause, err)
		require.Nil(t, out)
		require.Equal(t, before, executiontest.HistogramSampleCount(t, encodes))
	})
	t.Run("locally pruned FilterOnly", func(t *testing.T) { testPKPrunedFilterOnly(t, collection, handles, scheduler) })
	t.Run("filter only returns per segment counts", func(t *testing.T) {
		req := schedulertest.FloatANN(t, 1)
		options := &viewpb.SearchExecutionOptions{FilterOnly: true}
		result, err := s.Search(t.Context(), []sealedSearchInput{{Handle: handles[0], Request: req, MVCC: mvcc, Options: options}, {Handle: handles[1], Request: req, MVCC: mvcc, Options: options}})
		require.NoError(t, err)
		require.Equal(t, []int64{1, 2}, result.GetSealedSegmentIDsSearched())
		require.Len(t, result.GetFilterValidCounts(), 2)
		require.Empty(t, result.SlicedBlob)

		// The wide RPC shares segment 1 with the narrow one and scans segment 2 alone.
		release := make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		started := make(chan int, 1)
		block := blockQuery(t, started, release)
		receive(t, started)
		hist := metrics.QueryNodeSQScheduler.SearchGroupSize.WithLabelValues("705").(prometheus.Histogram)
		var before, after dto.Metric
		require.NoError(t, hist.Write(&before))
		type reply struct {
			r   *internalpb.SearchResults
			err error
		}
		var replies []chan reply
		for _, width := range []int{2, 1} {
			req := schedulertest.FloatANN(t, 1)
			// No TTL field is configured, so these different clocks can share the scan.
			req.EntityTtlPhysicalTime = uint64(width) * 1000
			// The provider already supplied each request's pinned segments.
			if width == 1 {
				req.PartitionIDs = []int64{handles[0].PartitionID()}
			}
			var plan planpb.PlanNode
			require.NoError(t, proto.Unmarshal(req.SerializedExprPlan, &plan))
			plan.QuerynodeFunctionChains = []*schemapb.FunctionChain{{Name: "unused_in_filter_only"}}
			req.SerializedExprPlan, err = proto.Marshal(&plan)
			require.NoError(t, err)
			var tasks []sealedSearchInput
			for _, h := range handles[:width] {
				tasks = append(tasks, sealedSearchInput{Handle: h, Request: req, MVCC: mvcc, Options: options})
			}
			done := make(chan reply, 1)
			replies = append(replies, done)
			go func() { r, err := s.Search(t.Context(), tasks); done <- reply{r, err} }()
			awaitDepth(t, 1+len(replies))
		}
		unblock()
		require.NoError(t, receive(t, block))
		for i, ch := range replies {
			got := receive(t, ch)
			require.NoError(t, got.err)
			require.Equal(t, result.SealedSegmentIDsSearched[:2-i], got.r.SealedSegmentIDsSearched)
			require.Equal(t, result.FilterValidCounts[:2-i], got.r.FilterValidCounts)
		}
		require.NoError(t, hist.Write(&after))
		require.Equal(t, uint64(2), after.GetHistogram().GetSampleCount()-before.GetHistogram().GetSampleCount())
	})
	t.Run("L1 fetches winning offsets from both segments", func(t *testing.T) {
		req := schedulertest.FloatANN(t, 1)
		var plan planpb.PlanNode
		require.NoError(t, proto.Unmarshal(req.SerializedExprPlan, &plan))
		req.Topk = 2
		plan.GetVectorAnns().QueryInfo.Topk = 2
		plan.QuerynodeFunctionChains = []*schemapb.FunctionChain{{
			Name: "keep_largest_id", Stage: schemapb.FunctionChainStage_FunctionChainStageL1Rerank,
			Ops: []*schemapb.FunctionChainOp{
				{Op: "sort", Inputs: []string{"id"}, Params: map[string]*schemapb.FunctionParamValue{"desc": {Value: &schemapb.FunctionParamValue_BoolValue{BoolValue: true}}}},
				{Op: "limit", Params: map[string]*schemapb.FunctionParamValue{"limit": {Value: &schemapb.FunctionParamValue_Int64Value{Int64Value: 1}}}},
			},
		}}
		req.SerializedExprPlan, err = proto.Marshal(&plan)
		require.NoError(t, err)
		result, err := s.Search(t.Context(), []sealedSearchInput{
			{Handle: handles[0], Request: req, MVCC: mvcc}, {Handle: handles[1], Request: req, MVCC: mvcc},
		})
		require.NoError(t, err)
		data := &schemapb.SearchResultData{}
		require.NoError(t, proto.Unmarshal(result.SlicedBlob, data))
		require.Equal(t, []int64{2}, data.GetIds().GetIntId().GetData())
		require.Equal(t, []int64{2}, data.GetFieldsData()[0].GetScalars().GetLongData().GetData())
	})
	t.Run("L1 limit uses reduced rows without a fetch stage", func(t *testing.T) {
		req := schedulertest.FloatANN(t, 1)
		var plan planpb.PlanNode
		require.NoError(t, proto.Unmarshal(req.SerializedExprPlan, &plan))
		req.Topk = 2
		plan.GetVectorAnns().QueryInfo.Topk = 2
		plan.QuerynodeFunctionChains = []*schemapb.FunctionChain{{
			Name: "keep_first", Stage: schemapb.FunctionChainStage_FunctionChainStageL1Rerank,
			Ops: []*schemapb.FunctionChainOp{{Op: "limit", Params: map[string]*schemapb.FunctionParamValue{
				"limit": {Value: &schemapb.FunctionParamValue_Int64Value{Int64Value: 1}},
			}}},
		}}
		req.SerializedExprPlan, err = proto.Marshal(&plan)
		require.NoError(t, err)
		inputStages := metrics.QueryNodeSQScheduler.StageQueueWait.WithLabelValues("705", "rerank_inputs")
		before := executiontest.HistogramSampleCount(t, inputStages)
		result, err := s.Search(t.Context(), []sealedSearchInput{
			{Handle: handles[0], Request: req, MVCC: mvcc}, {Handle: handles[1], Request: req, MVCC: mvcc},
		})
		require.NoError(t, err)
		data := &schemapb.SearchResultData{}
		require.NoError(t, proto.Unmarshal(result.SlicedBlob, data))
		require.Equal(t, []int64{1}, data.GetIds().GetIntId().GetData())
		require.Equal(t, before, executiontest.HistogramSampleCount(t, inputStages))

		plan.OutputFieldIds = nil
		req.OutputFieldsId = nil
		req.SerializedExprPlan, err = proto.Marshal(&plan)
		require.NoError(t, err)
		encodes := metrics.QueryNodeSQScheduler.TaskQueueWait.WithLabelValues("705", "search_encode", "dispatched")
		before = executiontest.HistogramSampleCount(t, encodes)
		result, err = s.Search(t.Context(), []sealedSearchInput{{Handle: handles[0], Request: req, MVCC: mvcc}, {Handle: handles[1], Request: req, MVCC: mvcc}})
		require.NoError(t, err)
		require.NoError(t, proto.Unmarshal(result.SlicedBlob, data))
		require.Equal(t, []int64{1}, data.GetIds().GetIntId().GetData())
		require.Equal(t, before, executiontest.HistogramSampleCount(t, encodes))
	})
	refinedSearch := func(t *testing.T, selected []qnview.SealedSegmentHandle) (*internalpb.SearchResults, error) {
		t.Helper()
		req := schedulertest.FloatANN(t, 2)
		var plan planpb.PlanNode
		require.NoError(t, proto.Unmarshal(req.SerializedExprPlan, &plan))
		info := plan.GetVectorAnns().GetQueryInfo()
		info.SearchTopkRatio, info.RefineTopkRatio = 3, 2
		req.SerializedExprPlan, err = proto.Marshal(&plan)
		require.NoError(t, err)
		var tasks []sealedSearchInput
		for _, h := range selected {
			tasks = append(tasks, sealedSearchInput{Handle: h, Request: req, MVCC: mvcc})
		}
		return s.Search(t.Context(), tasks)
	}
	t.Run("refine stage errors preserve View identity", func(t *testing.T) {
		for _, fail := range []segcore.SearchPreparePhase{segcore.SelectRefineCandidates, segcore.FinishRefineSegment} {
			failure := viewerror.NewViewInvalidated("segment read interrupted during refine")
			var phases []segcore.SearchPreparePhase
			patch := mockey.Mock(segcore.PrepareSearchResultsPhase).To(func(_ context.Context, _ *segcore.SearchPlan, _ unsafe.Pointer, results []*segcore.SearchResult, _, _ []int64, phase segcore.SearchPreparePhase) (int64, error) {
				phases = append(phases, phase)
				if phase == segcore.SelectRefineCandidates {
					require.Len(t, results, 2)
				} else {
					require.Len(t, results, 1)
				}
				if phase == fail {
					return 0, failure
				}
				return 0, nil
			}).Build()
			result, err := refinedSearch(t, handles)
			patch.UnPatch()
			require.Nil(t, result)
			require.Same(t, failure, err)
			if fail == segcore.SelectRefineCandidates {
				require.Equal(t, []segcore.SearchPreparePhase{fail}, phases)
			} else {
				require.Equal(t, []segcore.SearchPreparePhase{segcore.SelectRefineCandidates, fail}, phases)
			}
		}
	})
	t.Run("single segment refines in the scan slot", func(t *testing.T) {
		dispatched := metrics.QueryNodeSQScheduler.TaskQueueWait
		selection := dispatched.WithLabelValues("705", "refine_selection", "dispatched")
		refine := dispatched.WithLabelValues("705", "local_refine", "dispatched")
		beforeSelection := executiontest.HistogramSampleCount(t, selection)
		beforeRefine := executiontest.HistogramSampleCount(t, refine)
		result, err := refinedSearch(t, handles[1:])
		require.NoError(t, err)
		data, err := segments.DecodeSearchResults(t.Context(), []*internalpb.SearchResults{result})
		require.NoError(t, err)
		require.Equal(t, []int64{2}, data[0].GetIds().GetIntId().GetData())
		require.Equal(t, []float32{0}, data[0].GetScores())
		require.Equal(t, beforeSelection, executiontest.HistogramSampleCount(t, selection))
		require.Equal(t, beforeRefine, executiontest.HistogramSampleCount(t, refine))
	})
	t.Run("split native refine across two segments", func(t *testing.T) {
		execution := metrics.QueryNodeSQScheduler.TaskExecution.WithLabelValues("705", "local_refine").(prometheus.Histogram)
		var before, after dto.Metric
		require.NoError(t, execution.Write(&before))
		result, err := refinedSearch(t, handles)
		require.NoError(t, err)
		require.NoError(t, execution.Write(&after))
		require.Equal(t, before.GetHistogram().GetSampleCount()+2, after.GetHistogram().GetSampleCount())
		got, want := &schemapb.SearchResultData{}, &schemapb.SearchResultData{}
		require.NoError(t, proto.Unmarshal(result.SlicedBlob, got))
		require.NoError(t, proto.Unmarshal(baseline[1].SlicedBlob, want))
		require.True(t, proto.Equal(want, got))
	})
	// Count native constructions while dispatch is blocked, independently of the number of segments.
	trackPlans := func(t *testing.T) *atomic.Int64 {
		var count atomic.Int64
		var construct func(*segments.Collection, *querypb.SearchRequest, []byte) (*segcore.SearchRequest, error)
		patch := mockey.Mock((*segments.Collection).NewSearchRequest).Origin(&construct).To(func(c *segments.Collection, req *querypb.SearchRequest, blob []byte) (*segcore.SearchRequest, error) {
			count.Add(1)
			return construct(c, req, blob)
		}).Build()
		t.Cleanup(func() { patch.UnPatch() })
		return &count
	}
	t.Run("one native plan for a wide RPC before dispatch", func(t *testing.T) {
		plans := trackPlans(t)
		entered := make(chan *segcore.SearchRequest, 2)
		resume := make(chan struct{})
		resumeScans := sync.OnceFunc(func() { close(resume) })
		scan := mockey.Mock(segments.SearchSelectedSegments).To(func(ctx context.Context, req *segments.SearchRequest, selected []segments.Segment) ([]*segments.SearchResult, error) {
			selected = slices.Clone(selected)
			entered <- req
			<-resume
			result, err := selected[0].Search(ctx, req)
			if err != nil {
				return nil, err
			}
			return []*segments.SearchResult{result}, nil
		}).Build()
		defer scan.UnPatch()
		defer resumeScans()
		release := make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		started := make(chan int, 1)
		block := blockQuery(t, started, release)
		receive(t, started)
		done := make(chan error, 1)
		go func() { _, err := search(t.Context(), 1, false); done <- err }()
		awaitDepth(t, 2)
		require.EqualValues(t, 1, plans.Load())
		require.NoError(t, pt.Save(key, twoSlots))
		t.Cleanup(func() { require.NoError(t, pt.Save(key, oneSlot)) })
		unblock()
		require.Same(t, receive(t, entered), receive(t, entered))
		resumeScans()
		require.NoError(t, receive(t, block))
		require.NoError(t, receive(t, done))
		require.EqualValues(t, 1, plans.Load())
	})
	// The fixture has one execution slot, so callbacks record scans in dispatch order.
	searchObserved := func(ctx context.Context, v float32, reverse bool, before func(physicalScan) error) (*internalpb.SearchResults, error) {
		pair := []qnview.SealedSegmentHandle{handles[0], handles[1]}
		if reverse {
			pair[0], pair[1] = pair[1], pair[0]
		}
		reads := pinnedSealedReads(pair, mvcc.GetTransformingTimetick(), true)
		observeScans(reads, before)
		return viewquerytest.Search(ctx, scheduler, reads, &querypb.SearchRequest{Req: schedulertest.FloatANN(t, v)}, mvcc)
	}
	t.Run("one combined scan for each physical segment", func(t *testing.T) {
		plans := trackPlans(t)
		var scans []physicalScan
		record := func(scan physicalScan) error {
			scans = append(scans, scan)
			return nil
		}
		release := make(chan struct{})
		started := make(chan int, 1)
		block := blockQuery(t, started, release)
		receive(t, started)
		type reply struct {
			result *internalpb.SearchResults
			err    error
		}
		var out [2]chan reply
		for i := range out {
			out[i] = make(chan reply, 1)
			go func() { r, e := searchObserved(t.Context(), float32(i+1), i == 1, record); out[i] <- reply{r, e} }()
			awaitDepth(t, 2*(i+1))
		}
		close(release)
		require.NoError(t, receive(t, block))
		for i, ch := range out {
			got := receive(t, ch)
			require.NoError(t, got.err)
			values, err := segments.DecodeSearchResults(t.Context(), []*internalpb.SearchResults{baseline[i], got.result})
			require.NoError(t, err)
			require.Equal(t, []int64{int64(i + 1)}, values[1].GetIds().GetIntId().GetData())
			require.True(t, proto.Equal(values[0], values[1]))
			require.Equal(t, map[string]uint64{"v1": 2}, got.result.GetChannelsMvcc())
		}
		require.EqualValues(t, 2, plans.Load())
		require.Equal(t, []physicalScan{{1, 2}, {2, 2}}, scans)
		require.Zero(t, borrows.Load())
	})
	for _, tc := range []struct {
		name  string
		info  *planpb.QueryInfo
		scans uint64
	}{
		{"iterator continuation", &planpb.QueryInfo{SearchIteratorV2Info: &planpb.SearchIteratorV2Info{Token: "page", BatchSize: 1, LastBound: proto.Float32(0)}}, 2},
		{"strict group by", &planpb.QueryInfo{GroupByFieldId: 100, GroupSize: 2, StrictGroupSize: true}, 2},
		{"ordinary group by", &planpb.QueryInfo{GroupByFieldId: 100, GroupSize: 2}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := schedulertest.FloatANN(t, 2)
			var plan planpb.PlanNode
			require.NoError(t, proto.Unmarshal(req.SerializedExprPlan, &plan))
			proto.Merge(plan.GetVectorAnns().GetQueryInfo(), tc.info)
			req.SerializedExprPlan, err = proto.Marshal(&plan)
			require.NoError(t, err)
			req.IsIterator = tc.info.GetSearchIteratorV2Info() != nil
			run := func() (*internalpb.SearchResults, error) {
				return s.Search(t.Context(), []sealedSearchInput{{Handle: handles[0], Request: req, MVCC: mvcc}})
			}
			control, err := run()
			require.NoError(t, err)
			scans := metrics.QueryNodeSQScheduler.TaskExecution.WithLabelValues("705", "search")
			before := executiontest.HistogramSampleCount(t, scans)
			started, gate := make(chan int, 1), make(chan struct{})
			resume := sync.OnceFunc(func() { close(gate) })
			defer resume()
			block := blockQuery(t, started, gate)
			receive(t, started)
			type reply struct {
				result *internalpb.SearchResults
				err    error
			}
			replies := make(chan reply, 2)
			for range cap(replies) {
				go func() { result, err := run(); replies <- reply{result, err} }()
			}
			awaitDepth(t, 2)
			resume()
			require.NoError(t, receive(t, block))
			for range cap(replies) {
				got := receive(t, replies)
				require.NoError(t, got.err)
				data, err := segments.DecodeSearchResults(t.Context(), []*internalpb.SearchResults{control, got.result})
				require.NoError(t, err)
				require.True(t, proto.Equal(data[0], data[1]), "independent %v, concurrent %v", data[0], data[1])
			}
			require.Equal(t, before+tc.scans, executiontest.HistogramSampleCount(t, scans))
		})
	}
	t.Run("pruned requests share individual segments and refine independent NQ ranges", func(t *testing.T) {
		// With one slot, segment 1 starts both wide followers. The last single-segment
		// request can then pass the started wide head and lead segment 3 before segment 2.
		sets := [][]int{{0}, {0, 1}, {0, 2}, {1, 2}, {2}}
		selections := make([][]sealedSearchInput, len(sets))
		expected := make([]*schemapb.SearchResultData, len(sets))
		expectedBytes := make([]uint64, len(sets))
		for i, ids := range sets {
			req := schedulertest.FloatANN(t, float32(i))
			req.CollectSearchReadUsage = true
			var plan planpb.PlanNode
			require.NoError(t, proto.Unmarshal(req.SerializedExprPlan, &plan))
			info := plan.GetVectorAnns().GetQueryInfo()
			info.SearchTopkRatio, info.RefineTopkRatio = 3, 2
			var err error
			req.SerializedExprPlan, err = proto.Marshal(&plan)
			require.NoError(t, err)
			if i == 2 {
				var ph commonpb.PlaceholderGroup
				require.NoError(t, proto.Unmarshal(req.PlaceholderGroup, &ph))
				ph.Placeholders[0].Values = append(ph.Placeholders[0].Values, typeutil.Float32ArrayToBytes([]float32{3, 3}))
				req.PlaceholderGroup, err = proto.Marshal(&ph)
				require.NoError(t, err)
				req.Nq = 2
			}
			for _, id := range ids {
				selections[i] = append(selections[i], sealedSearchInput{Handle: allHandles[id], Request: req, MVCC: mvcc})
			}
			expectedBytes[i] = uint64(req.Nq) * uint64(len(ids)) * (2 * 4)
			r, err := s.Search(t.Context(), selections[i])
			require.NoError(t, err)
			out, err := segments.DecodeSearchResults(t.Context(), []*internalpb.SearchResults{r})
			require.NoError(t, err)
			expected[i] = out[0]
		}
		started, gate := make(chan int, 1), make(chan struct{})
		resume := sync.OnceFunc(func() { close(gate) })
		defer resume()
		block := blockQuery(t, started, gate)
		receive(t, started)
		var scans []physicalScan
		run := func(in []sealedSearchInput) (*internalpb.SearchResults, error) {
			begin, err := scheduler.BeginSQ(t.Context(), sqscheduler.SQInput[sqscheduler.SQMeta]{Payload: sqscheduler.SQMeta{Operation: "search"}})
			if err != nil {
				return nil, err
			}
			h := begin.Payload
			defer h.Close()
			selected := make([]qnview.SealedSegmentHandle, len(in))
			for i := range in {
				selected[i] = in[i].Handle
			}
			reads := pinnedSealedReads(selected, mvcc.GetTransformingTimetick(), true)
			req := in[0].Request
			req.MvccTimestamp = reads.ReadTimestamp
			plan := &querypb.SearchRequest{Req: req, SegmentIDs: reads.IDs(), DmlChannels: []string{reads.VChannel}, Scope: reads.Scope}
			// Read usage needs concrete segments. Observe the same pinned reads after metering.
			prepared, err := execution.PrepareViewSearch(h.Context(), collection, plan, reads.Selected(), scheduler.NodeID())
			if err != nil {
				reads.Release()
				return nil, err
			}
			observeScans(reads, func(scan physicalScan) error {
				scans = append(scans, scan)
				return nil
			})
			future, err := h.SubmitSearches([]sqscheduler.SearchSegmentsInput{{Reads: reads, Plan: plan, Prepared: prepared}}, false)
			reads.Release()
			if err != nil {
				prepared.Release()
				return nil, err
			}
			out, err := future.Await()
			if err != nil {
				return nil, err
			}
			return out.Payload[0], nil
		}
		type reply struct {
			value *internalpb.SearchResults
			err   error
		}
		replies := make([]chan reply, len(sets))
		depth := 0
		for i := range selections {
			replies[i] = make(chan reply, 1)
			go func() { v, err := run(selections[i]); replies[i] <- reply{v, err} }()
			depth += len(selections[i])
			awaitDepth(t, depth)
		}
		resume()
		require.NoError(t, receive(t, block))
		for i, ch := range replies {
			res := receive(t, ch)
			require.NoError(t, res.err)
			require.Equal(t, expectedBytes[i], res.value.GetSearchReadUsage().GetDataBytes())
			out, err := segments.DecodeSearchResults(t.Context(), []*internalpb.SearchResults{res.value})
			require.NoError(t, err)
			require.True(t, proto.Equal(expected[i], out[0]), "group %d: %v vs %v", i, expected[i], out[0])
		}
		require.Equal(t, []physicalScan{{1, 4}, {3, 4}, {2, 2}}, scans)
		require.Zero(t, borrows.Load())
	})
	t.Run("cancel a queued member before batching", func(t *testing.T) {
		release := make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		started := make(chan int, 1)
		blocker := blockQuery(t, started, release)
		receive(t, started)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		dropped := make(chan error, 1)
		go func() { _, err := search(ctx, 1, false); dropped <- err }()
		awaitDepth(t, 2)
		survivor := make(chan *internalpb.SearchResults, 1)
		done := make(chan error, 1)
		go func() { result, err := search(t.Context(), 2, false); survivor <- result; done <- err }()
		awaitDepth(t, 4)
		cancel()
		require.ErrorIs(t, receive(t, dropped), context.Canceled)
		awaitDepth(t, 2)
		unblock()
		require.NoError(t, receive(t, blocker))
		require.NoError(t, receive(t, done))
		results, err := segments.DecodeSearchResults(t.Context(), []*internalpb.SearchResults{baseline[1], receive(t, survivor)})
		require.NoError(t, err)
		require.True(t, proto.Equal(results[0], results[1]))
		require.Zero(t, borrows.Load())
	})
	t.Run("cancel representative after freeze", func(t *testing.T) {
		release, gate := make(chan struct{}), make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		resume := sync.OnceFunc(func() { close(gate) })
		defer unblock()
		defer resume()
		started := make(chan int, 1)
		block := blockQuery(t, started, release)
		receive(t, started)
		scanNQ := make(chan int64, 1)
		original := handles
		handles = make([]qnview.SealedSegmentHandle, len(original))
		defer func() { handles = original }()
		for i, h := range original {
			seg := h.Segment().(nativeReadable)
			seg.read = gatedSearchSegment{Segment: seg.read, started: scanNQ, gate: gate}
			handles[i] = fakeSealedSegmentHandle{id: h.ID(), segment: seg}
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		a, b := make(chan error, 1), make(chan error, 1)
		go func() { _, err := search(ctx, 1, false); a <- err }()
		awaitDepth(t, 2)
		go func() { _, err := search(t.Context(), 2, true); b <- err }()
		awaitDepth(t, 4)
		unblock()
		require.EqualValues(t, 2, receive(t, scanNQ))
		cancel()
		require.ErrorIs(t, receive(t, a), context.Canceled)
		require.EqualValues(t, 4, borrows.Load())
		resume()
		require.NoError(t, receive(t, block))
		require.NoError(t, receive(t, b))
		// The surviving member can return while the canceled member releases its reads outside the scheduler lock.
		require.Eventually(t, func() bool { return borrows.Load() == 0 }, 5*time.Second, time.Millisecond)
	})
	t.Run("same logical ID with a different physical read", func(t *testing.T) {
		release := make(chan struct{})
		started := make(chan int, 1)
		blocker := blockQuery(t, started, release)
		receive(t, started)
		type reply struct {
			result *internalpb.SearchResults
			err    error
		}
		var out [2]chan reply
		for i := range out {
			req := schedulertest.FloatANN(t, 1)
			h := fakeSealedSegmentHandle{id: 1, segment: handles[i].Segment()}
			out[i] = make(chan reply, 1)
			go func() {
				r, err := s.Search(t.Context(), []sealedSearchInput{{Handle: h, Request: req, MVCC: mvcc}})
				out[i] <- reply{r, err}
			}()
			awaitDepth(t, i+1)
		}
		close(release)
		require.NoError(t, receive(t, blocker))
		for i, ch := range out {
			got := receive(t, ch)
			require.NoError(t, got.err)
			decoded, err := segments.DecodeSearchResults(t.Context(), []*internalpb.SearchResults{got.result})
			require.NoError(t, err)
			require.Equal(t, []int64{int64(i + 1)}, decoded[0].GetIds().GetIntId().GetData())
		}
	})

	t.Run("discard partial native results on view failure", func(t *testing.T) {
		cause := viewerror.NewViewInvalidated("view replaced after first segment")
		var scans []physicalScan
		got, err := searchObserved(t.Context(), 1, false, func(scan physicalScan) error {
			scans = append(scans, scan)
			if scan.segment == 2 {
				return cause
			}
			return nil
		})
		require.Same(t, cause, err)
		require.Nil(t, got)
		require.Equal(t, []physicalScan{{1, 1}, {2, 1}}, scans)
	})

	t.Run("retry the shard across the QN RPC", func(t *testing.T) {
		testScheduledShardRetry(t, scheduler, handles)
	})

	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	plan, err := planparserv2.CreateRetrievePlan(helper, "id > 0", nil)
	require.NoError(t, err)
	plan.OutputFieldIds = []int64{100, common.TimeStampField}
	expr, err := proto.Marshal(plan)
	require.NoError(t, err)
	req := &internalpb.RetrieveRequest{CollectionID: 1, SerializedExprPlan: expr, OutputFieldsId: plan.OutputFieldIds, Limit: 2}
	rows, err := s.Query(t.Context(), []sealedQueryInput{{Handle: handles[0], Request: req, MVCC: mvcc}, {Handle: handles[1], Request: req, MVCC: mvcc}})
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2}, rows.GetIds().GetIntId().GetData())

	t.Run("single segment query returns the reduce result directly", func(t *testing.T) {
		resultTasks := metrics.QueryNodeSQScheduler.TaskQueueWait.WithLabelValues("705", "query_result", "dispatched")
		before := executiontest.HistogramSampleCount(t, resultTasks)
		rows, err := s.Query(t.Context(), []sealedQueryInput{{Handle: handles[0], Request: req, MVCC: mvcc}})
		require.NoError(t, err)
		require.Equal(t, []int64{1}, rows.GetIds().GetIntId().GetData())
		require.Equal(t, before, executiontest.HistogramSampleCount(t, resultTasks))
	})
	t.Run("query propagates the first error during completion", func(t *testing.T) {
		failure := viewerror.NewViewInvalidated("read invalidated during query completion")
		finish := mockey.Mock((*execution.ViewQuery).Finish).Return(nil, failure).Build()
		defer finish.UnPatch()
		var tasks []sealedQueryInput
		for _, h := range handles {
			tasks = append(tasks, sealedQueryInput{Handle: h, Request: req, MVCC: mvcc})
			rows, err := s.Query(t.Context(), tasks)
			require.Same(t, failure, err)
			require.Nil(t, rows)
		}
		require.Equal(t, 2, finish.Times())

		reduceFailure := viewerror.NewViewInvalidated("read invalidated during query reduce")
		defer mockey.Mock((*execution.ViewQuery).Reduce).Return(reduceFailure).Build().UnPatch()
		rows, err := s.Query(t.Context(), tasks)
		require.Same(t, reduceFailure, err)
		require.Nil(t, rows)
		require.Equal(t, 2, finish.Times())
	})
}

func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(8 * time.Second):
		t.Fatal("timed out waiting for scheduler")
	}
	var v T
	return v
}

// Exercise the production QN provider and scheduler together, including the
// zero counts needed by the client's second-round segment selection.
func testPKPrunedFilterOnly(t *testing.T, collection *segments.Collection, handles []qnview.SealedSegmentHandle, scheduler *sqscheduler.SQScheduler) {
	cfg := &paramtable.Get().QueryNodeCfg.EnableSegmentFilter
	old := cfg.SwapTempValue("true")
	defer cfg.SwapTempValue(old)
	view := &viewpb.QueryViewOfQueryNode{Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 10, SegmentIds: []int64{1, 2, 3}}}}
	mgr := &qnview.SegmentResourceManager{}
	handler := qnview.NewQNQueryViewHandler(mgr)
	server := framework.NewFramework(handler, handler.LocalOptimizer(), scheduler)
	var releases int
	lease := &qnview.QueryViewLease{View: view, Meta: &viewpb.QueryViewMeta{}, Release: func() { releases++ }}
	defer mockey.Mock((*qnview.QNQueryViewHandler).AcquireReadyView).Return(lease, nil).Build().UnPatch()
	defer mockey.Mock((*qnview.SegmentResourceManager).WaitTransformVisible).Return(nil).Build().UnPatch()
	var candidates []pkoracle.PKFilterTarget
	for _, h := range handles {
		c := pkoracle.NewBloomFilterSet(h.ID(), 10, commonpb.SegmentState_Sealed)
		pk := storage.NewInt64PrimaryKey(h.ID())
		stats, err := storage.NewPrimaryKeyStats(100, int64(schemapb.DataType_Int64), 1)
		require.NoError(t, err)
		stats.Update(pk)
		c.AddHistoricalStats(&storage.PkStatistics{PkFilter: stats.BF, MinPK: pk, MaxPK: pk})
		candidates = append(candidates, c)
	}
	defer mockey.Mock((*qnview.SegmentResourceManager).SealedPKCandidates).To(func(_ *qnview.SegmentResourceManager, _ qviews.QueryViewKey, parts []*viewpb.QueryViewOfPartition) []pkoracle.PKFilterTarget {
		require.Equal(t, []int64{1, 2}, parts[0].GetSegmentIds())
		return candidates
	}).Build().UnPatch()
	var pinned []int64
	defer mockey.Mock((*qnview.SegmentResourceManager).AcquireSealedSegmentHandles).To(func(_ *qnview.SegmentResourceManager, _ context.Context, _ qviews.QueryViewKey, selected *viewpb.QueryViewOfQueryNode, _ uint64) ([]qnview.SealedSegmentHandle, error) {
		pinned = nil
		var out []qnview.SealedSegmentHandle
		for _, p := range selected.GetPartitions() {
			for _, id := range p.GetSegmentIds() {
				pinned = append(pinned, id)
				out = append(out, handles[id-1])
			}
		}
		return out, nil
	}).Build().UnPatch()
	helper, err := typeutil.CreateSchemaHelper(collection.Schema())
	require.NoError(t, err)
	for i, tc := range []struct {
		expr              string
		pins, ids, counts []int64
	}{
		{"id == 2", []int64{2}, []int64{2, 1}, []int64{1, 0}},
		{"id == -1", nil, []int64{1, 2}, []int64{0, 0}},
	} {
		req := schedulertest.FloatANN(t, 2)
		var plan planpb.PlanNode
		require.NoError(t, proto.Unmarshal(req.SerializedExprPlan, &plan))
		pred, err := planparserv2.CreateRetrievePlan(helper, tc.expr, nil)
		require.NoError(t, err)
		plan.GetVectorAnns().Predicates = pred.GetQuery().GetPredicates()
		req.SerializedExprPlan, err = proto.Marshal(&plan)
		require.NoError(t, err)
		response, err := server.SearchOnView(t.Context(), &viewpb.SearchOnViewRequest{
			ShardId: &viewpb.ShardID{Vchannel: "p0_1v0"}, Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{}}, Mvcc: &viewpb.QueryPlanMVCC{TransformingTimetick: 2},
			LegacyReq: req, ExecutionOptions: &viewpb.SearchExecutionOptions{FilterOnly: true}, SegmentSelection: &viewpb.SegmentSelection{Mode: viewpb.SegmentSelection_Exclude, SegmentIds: []int64{3}},
		})
		require.NoError(t, err)
		require.Equal(t, tc.pins, pinned)
		require.Equal(t, tc.ids, response.LegacyResults.SealedSegmentIDsSearched)
		require.Equal(t, tc.counts, response.LegacyResults.FilterValidCounts)
		require.Equal(t, i+1, releases)
	}
}
