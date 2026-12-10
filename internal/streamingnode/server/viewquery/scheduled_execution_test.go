//go:build test && dynamic

package viewquery

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/sqscheduler/schedulertest"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

type observedGrowingSegment struct {
	segcore.CSegment
	beforeSearch func(*segcore.SearchRequest)
}

func (s observedGrowingSegment) Search(ctx context.Context, req *segcore.SearchRequest) (*segcore.SearchResult, error) {
	s.beforeSearch(req)
	return s.CSegment.Search(ctx, req)
}

type batchGrowingHandle struct {
	nativeGrowingHandle
	version int64
	borrows *atomic.Int64
}

func (h batchGrowingHandle) SearchIdentity() snview.GrowingSearchIdentity {
	return snview.GrowingSearchIdentity{Segment: h.segment.RawPointer(), Collection: h.collection, Version: qviews.DataVersion{StreamingVersion: h.version}}
}

func (h batchGrowingHandle) Borrow() func() {
	h.borrows.Add(1)
	return func() { h.borrows.Add(-1) }
}

func TestScheduledGrowingSearchBatch(t *testing.T) {
	ratio := &paramtable.Get().QueryNodeCfg.CGOPoolSizeRatio
	oldRatio := ratio.SwapTempValue("1")
	defer ratio.SwapTempValue(oldRatio)
	cfg := &paramtable.Get().QueryNodeCfg.MaxReadConcurrency
	old := cfg.SwapTempValue("1")
	defer cfg.SwapTempValue(old)
	initcore.InitExecExpressionFunctionFactory()
	require.NoError(t, initcore.InitLocalChunkManager(t.TempDir()))
	require.NoError(t, initcore.InitMmapManager(paramtable.Get(), 1))
	require.NoError(t, initcore.InitTieredStorage(paramtable.Get()))

	s := testGrowingScheduler(t)
	mvcc := tsoutil.ComposeTS(1, 10) // Implicit entity TTL time is 1000 µs.
	type search struct {
		target                       int64
		entityTime, collectionCutoff uint64
	}
	one, two := search{target: 1}, search{target: 2}
	for _, tc := range []struct {
		name          string
		version       int64
		cancel        bool
		scans         int64
		first, second search
		secondID      int64
		withTTL       bool
	}{
		{"compatible", 1, false, 2, one, two, 2, false},
		{"different data version", 2, false, 3, one, two, 2, false},
		{"cancel representative", 1, true, 2, one, two, 2, false},
		{"implicit and explicit entity time", 1, false, 2, one, search{target: 2, entityTime: 1000}, 2, true},
		{"row 2 expires at entity time", 1, false, 3, two, search{target: 2, entityTime: 2000}, 1, true},
		{"same times without TTL field", 1, false, 2, two, search{target: 2, entityTime: 2000}, 2, false},
		{"row 1 expires at collection cutoff", 1, false, 3, one, search{target: 1, collectionCutoff: 7}, 2, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			collection, native := newGrowingBatchFixture(t, tc.withTTL)
			var scans, blockerBorrows, memberBorrows atomic.Int64
			entered, release := make(chan struct{}), make(chan struct{})
			batch, finishBatch := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			finish := sync.OnceFunc(func() { close(finishBatch) })
			segment := observedGrowingSegment{CSegment: native, beforeSearch: func(req *segcore.SearchRequest) {
				if scans.Add(1) == 1 {
					close(entered)
					<-release
				}
				if req.GetNumOfQuery() == 2 {
					close(batch)
					<-finishBatch
				}
			}}
			var workers sync.WaitGroup
			defer workers.Wait()
			defer finish()
			defer unblock()

			type reply struct {
				result *internalpb.SearchResults
				err    error
			}
			launch := func(ctx context.Context, version int64, query search, borrows *atomic.Int64) <-chan reply {
				resp := make(chan reply, 1)
				req := schedulertest.FloatANN(t, float32(query.target))
				req.EntityTtlPhysicalTime = query.entityTime
				req.CollectionTtlTimestamps = query.collectionCutoff
				var plan planpb.PlanNode
				require.NoError(t, proto.Unmarshal(req.SerializedExprPlan, &plan))
				plan.OutputFieldIds = []int64{101}
				req.OutputFieldsId = plan.OutputFieldIds
				expr, err := proto.Marshal(&plan)
				require.NoError(t, err)
				req.SerializedExprPlan = expr
				handle := batchGrowingHandle{nativeGrowingHandle: nativeGrowingHandle{fakeGrowingSegmentHandle: fakeGrowingSegmentHandle{id: 3}, collection: collection, segment: segment}, version: version, borrows: borrows}
				ts := snview.NewSNSearchSegmentTasks([]snview.SNSearchSegmentTask{{Handle: handle, Request: req, VChannel: "v1", MVCC: &viewpb.QueryPlanMVCC{GrowingTimetick: mvcc, TransformingTimetick: 1}}})
				workers.Add(1)
				go func() {
					defer workers.Done()
					defer ts.Release()
					r, err := s.Search(ctx, ts)
					resp <- reply{r, err}
				}()
				return resp
			}
			await := func(ch <-chan struct{}) {
				t.Helper()
				select {
				case <-ch:
				case <-time.After(5 * time.Second):
					t.Fatal("timed out waiting for segment execution")
				}
			}
			read := func(ch <-chan reply) reply {
				t.Helper()
				select {
				case r := <-ch:
					return r
				case <-time.After(5 * time.Second):
					t.Fatal("timed out waiting for response")
					return reply{}
				}
			}
			check := func(r reply, id int64) {
				t.Helper()
				require.NoError(t, r.err)
				rows, err := segments.DecodeSearchResults(t.Context(), []*internalpb.SearchResults{r.result})
				require.NoError(t, err)
				require.Equal(t, []int64{id}, rows[0].GetIds().GetIntId().GetData())
				require.Len(t, rows[0].FieldsData, 1)
				require.Equal(t, []float32{float32(id), float32(id)}, rows[0].FieldsData[0].GetVectors().GetFloatVector().GetData())
				require.EqualValues(t, mvcc, r.result.GetChannelsMvcc()["v1"])
			}
			pending := metrics.StreamingNodeSQScheduler.PendingTasks.WithLabelValues("715")
			waitDepth := func(n float64) {
				t.Helper()
				require.Eventually(t, func() bool { return testutil.ToFloat64(pending) == n }, 5*time.Second, time.Millisecond)
			}
			blocker := launch(t.Context(), 1, one, &blockerBorrows)
			select {
			case <-entered:
			case r := <-blocker:
				t.Fatalf("blocking search returned before its segment scan: %v", r.err)
			case <-time.After(5 * time.Second):
				t.Fatal("blocking search did not reach its scan")
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			first := launch(ctx, 1, tc.first, &memberBorrows)
			waitDepth(1)
			second := launch(t.Context(), tc.version, tc.second, &memberBorrows)
			waitDepth(2)
			require.EqualValues(t, 1, testutil.ToFloat64(metrics.StreamingNodeSQScheduler.ActiveSlots.WithLabelValues("715")))
			unblock()
			if tc.cancel {
				await(batch)
				cancel()
				require.ErrorIs(t, read(first).err, context.Canceled)
				// Both batch members keep their inputs pinned until the physical scan finishes.
				require.EqualValues(t, 2, memberBorrows.Load())
			}
			finish()
			if !tc.cancel {
				check(read(first), tc.first.target)
			}
			check(read(second), tc.secondID)
			check(read(blocker), 1)
			require.Equal(t, tc.scans, scans.Load())
			require.Zero(t, memberBorrows.Load())
			require.Zero(t, blockerBorrows.Load())
		})
	}
}

func newGrowingBatchFixture(t *testing.T, withTTL bool) (*segcore.CCollection, segcore.CSegment) {
	t.Helper()
	index := &segcorepb.CollectionIndexMeta{MaxIndexRowCount: 1000, IndexMetas: []*segcorepb.FieldIndexMeta{{CollectionID: 1, FieldID: 101, IndexParams: []*commonpb.KeyValuePair{{Key: "index_type", Value: "FLAT"}, {Key: "metric_type", Value: "L2"}}}}}
	schema := schedulertest.VectorSchema()
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: 102, Name: "expires_at", DataType: schemapb.DataType_Timestamptz})
	if withTTL {
		schema.Properties = []*commonpb.KeyValuePair{{Key: common.CollectionTTLFieldKey, Value: "expires_at"}}
	}
	collection, err := segcore.CreateCCollection(&segcore.CreateCCollectionRequest{CollectionID: 1, Schema: schema, IndexMeta: index})
	require.NoError(t, err)
	t.Cleanup(collection.Release)
	native, err := segcore.CreateCSegment(&segcore.CreateCSegmentRequest{Collection: collection, SegmentID: 3, SegmentType: segcore.SegmentTypeGrowing})
	require.NoError(t, err)
	t.Cleanup(native.Release)
	_, err = native.Insert(t.Context(), &segcore.InsertRequest{RowIDs: []int64{1, 2}, Timestamps: []uint64{7, 8}, Record: &segcorepb.InsertRecord{NumRows: 2, FieldsData: []*schemapb.FieldData{
		{FieldId: 100, Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1, 2}}}}}},
		{FieldId: 101, Type: schemapb.DataType_FloatVector, Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: 2, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{1, 1, 2, 2}}}}}},
		{FieldId: 102, Type: schemapb.DataType_Timestamptz, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_TimestamptzData{TimestamptzData: &schemapb.TimestamptzArray{Data: []int64{4000, 2000}}}}}},
	}}})
	require.NoError(t, err)
	return collection, native
}
