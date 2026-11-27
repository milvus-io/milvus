//go:build test && dynamic

package viewquery

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type nativeReadable struct {
	fakeReadableSegment
	collection *segments.Collection
	read       segments.Segment
}

func (s nativeReadable) Collection() *segments.Collection { return s.collection }
func (s nativeReadable) QuerySegment() segments.Segment   { return s.read }

func floatANN(t *testing.T, value float32) *internalpb.SearchRequest {
	t.Helper()
	plan, err := proto.Marshal(&planpb.PlanNode{
		Node: &planpb.PlanNode_VectorAnns{VectorAnns: &planpb.VectorANNS{
			FieldId: 101, VectorType: planpb.VectorType_FloatVector, PlaceholderTag: "$0",
			QueryInfo: &planpb.QueryInfo{Topk: 1, MetricType: "L2", SearchParams: "{}", RoundDecimal: -1},
		}},
		OutputFieldIds: []int64{100},
	})
	require.NoError(t, err)
	data, err := proto.Marshal(&commonpb.PlaceholderGroup{Placeholders: []*commonpb.PlaceholderValue{{
		Tag: "$0", Type: commonpb.PlaceholderType_FloatVector, Values: [][]byte{typeutil.Float32ArrayToBytes([]float32{value, value})},
	}}})
	require.NoError(t, err)
	return &internalpb.SearchRequest{CollectionID: 1, DslType: commonpb.DslType_BoolExprV1, Topk: 1, Nq: 1, SerializedExprPlan: plan, PlaceholderGroup: data, OutputFieldsId: []int64{100}}
}

func vectorSchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{Name: "batch", Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "2"}}},
		{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
		{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
	}}
}

// Exercise native plan construction, both segment scans, cross-segment refine,
// Arrow export and the NQ split. Only the provider's pin identity is substituted.
func TestSegmentSQNativeSearchAndQuery(t *testing.T) {
	cfg := &paramtable.Get().QueryNodeCfg
	temporaryConfig(t, &cfg.MaxReadConcurrency, "1")
	initcore.InitExecExpressionFunctionFactory()
	require.NoError(t, initcore.InitLocalChunkManager(t.TempDir()))
	require.NoError(t, initcore.InitMmapManager(paramtable.Get(), 1))
	require.NoError(t, initcore.InitTieredStorage(paramtable.Get()))
	schema := vectorSchema()
	index := &segcorepb.CollectionIndexMeta{MaxIndexRowCount: 1000, IndexMetas: []*segcorepb.FieldIndexMeta{{CollectionID: 1, FieldID: 101, IndexParams: []*commonpb.KeyValuePair{{Key: "index_type", Value: "FLAT"}, {Key: "metric_type", Value: "L2"}}}}}
	collection, err := segments.NewCollection(1, schema, index, nil)
	require.NoError(t, err)
	defer segments.DeleteCollection(collection)
	var handles []qnview.SealedSegmentHandle
	for i := int64(1); i <= 2; i++ {
		native, err := collection.CreateCSegment(&segcore.CreateCSegmentRequest{SegmentID: i, SegmentType: segcore.SegmentTypeGrowing})
		require.NoError(t, err)
		defer native.Release()
		_, err = native.Insert(t.Context(), &segcore.InsertRequest{RowIDs: []int64{i}, Timestamps: []uint64{1}, Record: &segcorepb.InsertRecord{NumRows: 1, FieldsData: []*schemapb.FieldData{
			{FieldId: 100, Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{i}}}}}},
			{FieldId: 101, Type: schemapb.DataType_FloatVector, Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: 2, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{float32(i), float32(i)}}}}}},
		}}})
		require.NoError(t, err)
		seg := nativeReadable{fakeReadableSegment: fakeReadableSegment{id: i, vchannel: "v1"}, collection: collection, read: segments.NewGrowingSegmentForViewQuery(segments.ViewQueryGrowingSegmentInfo{CollectionID: 1, VChannel: "v1"}, native)}
		handles = append(handles, fakeSealedSegmentHandle{id: i, segment: seg})
	}
	keys := []qnview.SegmentReadIdentity{{Collection: &segments.Collection{}}, {Collection: &segments.Collection{}}}
	idMock := mockey.Mock(qnview.SearchReadIdentity).To(func(h qnview.SealedSegmentHandle) qnview.SegmentReadIdentity {
		return keys[h.Segment().(nativeReadable).read.ID()-1]
	}).Build()
	defer idMock.UnPatch()
	var borrows atomic.Int64
	borrow := mockey.Mock(qnview.BorrowSearchHandle).To(func(qnview.SealedSegmentHandle) func() { borrows.Add(1); return func() { borrows.Add(-1) } }).Build()
	defer borrow.UnPatch()
	mvcc := &viewpb.QueryPlanMVCC{GrowingTimetick: 3, TransformingTimetick: 2}
	s := NewSegmentSQScheduler(705)
	defer s.Close()
	search := func(ctx context.Context, v float32, reverse bool) (*internalpb.SearchResults, error) {
		req := floatANN(t, v)
		selection := []qnview.QNSearchSegmentTask{{Handle: handles[0], Request: req, MVCC: mvcc}, {Handle: handles[1], Request: req, MVCC: mvcc}}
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
	t.Run("one combined scan for each physical segment", func(t *testing.T) {
		var origin func(context.Context, *segments.SearchRequest, []segments.Segment) ([]*segments.SearchResult, error)
		var scans atomic.Int64
		scan := mockey.Mock(segments.SearchSelectedSegments).Origin(&origin).To(func(ctx context.Context, req *segments.SearchRequest, selected []segments.Segment) ([]*segments.SearchResult, error) {
			if req.GetNumOfQuery() == 2 && len(selected) == 1 {
				scans.Add(1)
			}
			return origin(ctx, req, selected)
		}).Build()
		defer scan.UnPatch()
		release := make(chan struct{})
		started := make(chan int, 1)
		block := launchRead(s, blockingRead(t.Context(), "query", 1, started, release))
		receive(t, started)
		type reply struct {
			result *internalpb.SearchResults
			err    error
		}
		var out [2]chan reply
		for i := range out {
			out[i] = make(chan reply, 1)
			go func() { r, e := search(t.Context(), float32(i+1), i == 1); out[i] <- reply{r, e} }()
			awaitDepth(t, s, 2*(i+1))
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
		require.EqualValues(t, 2, scans.Load())
		require.Zero(t, borrows.Load())
	})
	t.Run("cancel a queued member before batching", func(t *testing.T) {
		release := make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		started := make(chan int, 1)
		blocker := launchRead(s, blockingRead(t.Context(), "query", 1, started, release))
		receive(t, started)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		dropped := make(chan error, 1)
		go func() { _, err := search(ctx, 1, false); dropped <- err }()
		awaitDepth(t, s, 2)
		survivor := make(chan *internalpb.SearchResults, 1)
		done := make(chan error, 1)
		go func() { result, err := search(t.Context(), 2, false); survivor <- result; done <- err }()
		awaitDepth(t, s, 4)
		cancel()
		require.ErrorIs(t, receive(t, dropped), context.Canceled)
		awaitDepth(t, s, 2)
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
		started := make(chan int, 1)
		block := launchRead(s, blockingRead(t.Context(), "query", 1, started, release))
		receive(t, started)
		var origin func(context.Context, *segments.SearchRequest, []segments.Segment) ([]*segments.SearchResult, error)
		scan := mockey.Mock(segments.SearchSelectedSegments).Origin(&origin).To(func(ctx context.Context, req *segments.SearchRequest, selected []segments.Segment) ([]*segments.SearchResult, error) {
			select {
			case started <- 1:
			default:
			}
			select {
			case <-gate:
			case <-ctx.Done():
				return nil, context.Cause(ctx)
			}
			return origin(ctx, req, selected)
		}).Build()
		defer scan.UnPatch()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		a, b := make(chan error, 1), make(chan error, 1)
		go func() { _, err := search(ctx, 1, false); a <- err }()
		awaitDepth(t, s, 2)
		go func() { _, err := search(t.Context(), 2, true); b <- err }()
		awaitDepth(t, s, 4)
		close(release)
		require.NoError(t, receive(t, block))
		receive(t, started)
		cancel()
		require.ErrorIs(t, receive(t, a), context.Canceled)
		require.EqualValues(t, 2, borrows.Load())
		close(gate)
		require.NoError(t, receive(t, b))
		require.Zero(t, borrows.Load())
	})
	t.Run("same logical ID with a different physical read", func(t *testing.T) {
		release := make(chan struct{})
		started := make(chan int, 1)
		blocker := launchRead(s, blockingRead(t.Context(), "query", 1, started, release))
		receive(t, started)
		type reply struct {
			result *internalpb.SearchResults
			err    error
		}
		var out [2]chan reply
		for i := range out {
			req := floatANN(t, 1)
			h := fakeSealedSegmentHandle{id: 1, segment: handles[i].Segment()}
			out[i] = make(chan reply, 1)
			go func() {
				r, err := s.Search(t.Context(), []qnview.QNSearchSegmentTask{{Handle: h, Request: req, MVCC: mvcc}})
				out[i] <- reply{r, err}
			}()
			awaitDepth(t, s, i+1)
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
		var origin func(context.Context, *segments.SearchRequest, []segments.Segment) ([]*segments.SearchResult, error)
		cause := viewerror.NewViewInvalidated("view replaced after first segment")
		scan := mockey.Mock(segments.SearchSelectedSegments).Origin(&origin).To(func(ctx context.Context, req *segments.SearchRequest, selected []segments.Segment) ([]*segments.SearchResult, error) {
			if selected[0].ID() == 2 {
				return nil, cause
			}
			return origin(ctx, req, selected)
		}).Build()
		defer scan.UnPatch()
		got, err := search(t.Context(), 1, false)
		require.Same(t, cause, err)
		require.Nil(t, got)
		require.Equal(t, 2, scan.Times())
	})

	t.Run("retry the shard across the QN RPC", func(t *testing.T) {
		testScheduledShardRetry(t, s, handles)
	})

	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	plan, err := planparserv2.CreateRetrievePlan(helper, "id > 0", nil)
	require.NoError(t, err)
	plan.OutputFieldIds = []int64{100, common.TimeStampField}
	expr, err := proto.Marshal(plan)
	require.NoError(t, err)
	req := &internalpb.RetrieveRequest{CollectionID: 1, SerializedExprPlan: expr, OutputFieldsId: plan.OutputFieldIds, Limit: 2}
	rows, err := s.Query(t.Context(), []qnview.QNQuerySegmentTask{{Handle: handles[0], Request: req, MVCC: mvcc}, {Handle: handles[1], Request: req, MVCC: mvcc}})
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2}, rows.GetIds().GetIntId().GetData())
}

func TestSegmentSQCompatibility(t *testing.T) {
	cfg := &paramtable.Get().QueryNodeCfg
	schema := vectorSchema()
	makeReq := func() *sqRequest {
		r := newSQRequest(t.Context(), "search", 1)
		req := &querypb.SearchRequest{Req: floatANN(t, 1)}
		r.search = &scheduledSearch{req: req, compat: batchSignature(req, schema), mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 10}}
		return r
	}
	owner, other := makeReq(), makeReq()
	key := qnview.SegmentReadIdentity{Collection: &segments.Collection{}}
	owner.entries[0].readID = key
	batch := func() bool { return canBatch([]*sqRequest{owner}, other, 1, 1) }
	require.False(t, batch())
	other.entries[0].readID = key
	require.True(t, batch())
	other.search.mvcc.GrowingTimetick++
	require.False(t, batch())
	other.search.mvcc.GrowingTimetick--
	other.search.compat.Req.EntityTtlPhysicalTime++
	require.False(t, batch())
	other.search.compat.Req.EntityTtlPhysicalTime--
	deadlineCtx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	other.ctx = deadlineCtx
	require.False(t, batch())
	temporaryConfig(t, &cfg.MaxDeadlineMergeGap, "-1ms")
	require.True(t, batch())
	temporaryConfig(t, &cfg.MaxGroupNQ, "1")
	require.False(t, batch())
	temporaryConfig(t, &cfg.MaxGroupNQ, "10")
	temporaryConfig(t, &cfg.NQMergeRatio, "1")
	require.False(t, batch())
	temporaryConfig(t, &cfg.NQMergeRatio, "0")
	require.True(t, batch())
	for _, mutate := range []func(*querypb.SearchRequest){
		func(r *querypb.SearchRequest) { r.FilterOnly = true },
		func(r *querypb.SearchRequest) { r.Req.SerializedExprPlan = []byte{255} },
		func(r *querypb.SearchRequest) { r.Req.Nq = 2 },
		func(r *querypb.SearchRequest) { r.Req.PlaceholderGroup = []byte{255} },
		func(r *querypb.SearchRequest) { r.Req.IsIterator = true },
	} {
		req := proto.CloneOf(owner.search.req)
		mutate(req)
		require.Nil(t, batchSignature(req, schema))
	}
}
