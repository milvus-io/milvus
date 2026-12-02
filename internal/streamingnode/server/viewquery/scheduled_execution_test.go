//go:build test && dynamic

package viewquery

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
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
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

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

	index := &segcorepb.CollectionIndexMeta{MaxIndexRowCount: 1000, IndexMetas: []*segcorepb.FieldIndexMeta{{CollectionID: 1, FieldID: 101, IndexParams: []*commonpb.KeyValuePair{{Key: "index_type", Value: "FLAT"}, {Key: "metric_type", Value: "L2"}}}}}
	collection, err := segcore.CreateCCollection(&segcore.CreateCCollectionRequest{CollectionID: 1, Schema: schedulertest.VectorSchema(), IndexMeta: index})
	require.NoError(t, err)
	defer collection.Release()
	native, err := segcore.CreateCSegment(&segcore.CreateCSegmentRequest{Collection: collection, SegmentID: 3, SegmentType: segcore.SegmentTypeGrowing})
	require.NoError(t, err)
	defer native.Release()
	_, err = native.Insert(t.Context(), &segcore.InsertRequest{RowIDs: []int64{1, 2}, Timestamps: []uint64{8, 8}, Record: &segcorepb.InsertRecord{NumRows: 2, FieldsData: []*schemapb.FieldData{
		{FieldId: 100, Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1, 2}}}}}},
		{FieldId: 101, Type: schemapb.DataType_FloatVector, Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: 2, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{1, 1, 2, 2}}}}}},
	}}})
	require.NoError(t, err)
	s := testGrowingScheduler(t)
	for _, tc := range []struct {
		name    string
		version int64
		cancel  bool
		scans   int64
	}{
		{"compatible", 1, false, 2}, {"different data version", 2, false, 3}, {"cancel representative", 1, true, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var scans, borrows atomic.Int64
			entered, release := make(chan struct{}), make(chan struct{})
			batch, finishBatch := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			finish := sync.OnceFunc(func() { close(finishBatch) })
			var original func(context.Context, *segments.SearchRequest, []segments.Segment) ([]*segments.SearchResult, error)
			scan := mockey.Mock(segments.SearchSelectedSegments).Origin(&original).To(func(ctx context.Context, req *segments.SearchRequest, selected []segments.Segment) ([]*segments.SearchResult, error) {
				if scans.Add(1) == 1 {
					close(entered)
					<-release
				}
				if req.GetNumOfQuery() == 2 {
					close(batch)
					<-finishBatch
				}
				return original(ctx, req, selected)
			}).Build()
			defer scan.UnPatch()
			var workers sync.WaitGroup
			defer workers.Wait()
			defer finish()
			defer unblock()

			type reply struct {
				result *internalpb.SearchResults
				err    error
			}
			launch := func(ctx context.Context, version int64, target float32) <-chan reply {
				resp := make(chan reply, 1)
				req := schedulertest.FloatANN(t, target)
				var plan planpb.PlanNode
				require.NoError(t, proto.Unmarshal(req.SerializedExprPlan, &plan))
				plan.OutputFieldIds = []int64{101}
				req.OutputFieldsId = plan.OutputFieldIds
				expr, err := proto.Marshal(&plan)
				require.NoError(t, err)
				req.SerializedExprPlan = expr
				handle := batchGrowingHandle{nativeGrowingHandle: nativeGrowingHandle{fakeGrowingSegmentHandle: fakeGrowingSegmentHandle{id: 3}, collection: collection, segment: native}, version: version, borrows: &borrows}
				ts := snview.NewSNSearchSegmentTasks([]snview.SNSearchSegmentTask{{Handle: handle, Request: req, VChannel: "v1", MVCC: &viewpb.QueryPlanMVCC{GrowingTimetick: 10, TransformingTimetick: 1}}})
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
				require.EqualValues(t, 10, r.result.GetChannelsMvcc()["v1"])
			}
			pending := metrics.StreamingNodeSQScheduler.PendingTasks.WithLabelValues("715")
			waitDepth := func(n float64) {
				t.Helper()
				require.Eventually(t, func() bool { return testutil.ToFloat64(pending) == n }, 5*time.Second, time.Millisecond)
			}
			blocker := launch(t.Context(), 1, 1)
			select {
			case <-entered:
			case r := <-blocker:
				t.Fatalf("blocking search returned before its segment scan: %v", r.err)
			case <-time.After(5 * time.Second):
				t.Fatal("blocking search did not reach its scan")
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			first := launch(ctx, 1, 1)
			waitDepth(1)
			second := launch(t.Context(), tc.version, 2)
			waitDepth(2)
			require.EqualValues(t, 1, testutil.ToFloat64(metrics.StreamingNodeSQScheduler.ActiveSlots.WithLabelValues("715")))
			unblock()
			if tc.cancel {
				await(batch)
				cancel()
				require.ErrorIs(t, read(first).err, context.Canceled)
				// The first scan is waiting to reduce, and the merged scan holds its representative.
				require.EqualValues(t, 2, borrows.Load())
			}
			finish()
			if !tc.cancel {
				check(read(first), 1)
			}
			check(read(second), 2)
			check(read(blocker), 1)
			require.Equal(t, tc.scans, scans.Load())
			require.Zero(t, borrows.Load())
		})
	}
}
