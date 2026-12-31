package vchannel

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/idf"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/queryresource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/segment"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func observeReplicaBM25Flush(q *ReplicaQueries, tick uint64, id int64, tf float32) {
	row := typeutil.CreateAndSortSparseFloatRow(map[uint32]float32{7: tf})
	batch := []message.ImmutableMessage{
		message.NewCreateSegmentMessageBuilderV2().WithVChannel("v1").
			WithHeader(&message.CreateSegmentMessageHeader{CollectionId: 1, PartitionId: 10, SegmentId: id, SchemaVersion: 1}).
			WithBody(&message.CreateSegmentMessageBody{}).MustBuildMutable().WithTimeTick(tick).
			IntoImmutableMessage(walimplstest.NewTestMessageID(int64(tick))),
		message.NewInsertMessageBuilderV1().WithVChannel("v1").WithHeader(&message.InsertMessageHeader{
			CollectionId: 1, Partitions: []*messagespb.PartitionSegmentAssignment{{
				PartitionId: 10, Rows: 1, SegmentAssignment: &messagespb.SegmentAssignment{SegmentId: id},
			}},
		}).WithBody(&msgpb.InsertRequest{
			CollectionID: 1, NumRows: 1, RowIDs: []int64{id}, Timestamps: []uint64{tick + 1}, Version: msgpb.InsertDataVersion_ColumnBased,
			FieldsData: []*schemapb.FieldData{{
				FieldId: 102, Type: schemapb.DataType_SparseFloatVector,
				Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Data: &schemapb.VectorField_SparseFloatVector{
					SparseFloatVector: &schemapb.SparseFloatArray{Contents: [][]byte{row}},
				}}},
			}},
		}).MustBuildMutable().WithTimeTick(tick + 1).WithLastConfirmedUseMessageID().
			IntoImmutableMessage(walimplstest.NewTestMessageID(int64(tick + 1))),
		message.NewManualFlushMessageBuilderV2().WithVChannel("v1").
			WithHeader(&message.ManualFlushMessageHeader{CollectionId: 1, SegmentIds: []int64{id}}).
			WithBody(&message.ManualFlushMessageBody{}).MustBuildMutable().WithTimeTick(tick + 2).WithLastConfirmedUseMessageID().
			IntoImmutableMessage(walimplstest.NewTestMessageID(int64(tick + 2))),
	}
	q.buffer.Observe(batch, tick+2)
	q.Observe(batch, tick+2)
}

func TestReplicaIDFDoesNotWaitForFutureShardSeal(t *testing.T) {
	for _, tc := range []struct {
		name          string
		writer        bool
		compact       int64
		sealedID      int64
		duringCapture bool
	}{
		{name: "RW", writer: true, sealedID: 1},
		{name: "RW compacted", writer: true, compact: 1, sealedID: 30},
		{name: "RO", sealedID: 1},
		{name: "RO compacted", compact: 1, sealedID: 30},
		{name: "RO concurrent capture direct", sealedID: 20, duringCapture: true},
		{name: "RO concurrent capture compacted", compact: 1, sealedID: 30, duringCapture: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			source := mockReplicaCaptureSource(t)
			vc := source.vcs[0]
			schema := &schemapb.CollectionSchema{Version: 1, Fields: []*schemapb.FieldSchema{
				{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar},
				{FieldID: 102, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector},
			}, Functions: []*schemapb.FunctionSchema{{
				Type: schemapb.FunctionType_BM25, InputFieldIds: []int64{101}, OutputFieldIds: []int64{102},
			}}}
			vc.CollectionInfo.Schemas[1].Schema = schema
			scheduler := nodescheduler.New(2)
			defer scheduler.Close()
			q := NewReplicaQueries(ctx, "p", replica.NewBuffer(30), 30)
			defer q.Close()
			if tc.writer {
				writer := newReplicaWriter(t, q, vc, 30, walsummary.NewManager(walsummary.ManagerConfig{}))
				defer q.BindWriter(writer)()
				q.SetWriter(true)
			}

			cm := storage.NewLocalChunkManager()
			expected := storage.NewBM25Stats()
			expected.Append(map[uint32]float32{7: 2})
			data, err := expected.Serialize()
			require.NoError(t, err)
			path := t.TempDir() + "/bm25"
			require.NoError(t, cm.Write(ctx, path, data))
			client := datapb.NewDataCoordClient(nil)
			rpc := mockey.Mock(mockey.GetMethod(client, "GetStreamingNodeQueryViewResources")).To(func(_ context.Context, req *datapb.GetStreamingNodeQueryViewResourcesRequest, _ ...grpc.CallOption) (*datapb.GetStreamingNodeQueryViewResourcesResponse, error) {
				resp := &datapb.GetStreamingNodeQueryViewResourcesResponse{
					Status: merr.Success(), CollectionId: 1, Vchannel: "v1", DataVersion: req.DataVersion,
				}
				if req.DataVersion.StreamingVersion >= 3 {
					resp.Bm25Resources = []*datapb.StreamingNodeBM25Resource{{
						SegmentId: tc.sealedID, PartitionId: 10, StorageVersion: storage.StorageV2,
						Bm25Binlogs: []*datapb.FieldBinlog{{FieldID: 102, Binlogs: []*datapb.Binlog{{LogPath: path}}}},
					}}
				}
				return resp, nil
			}).Build()
			t.Cleanup(func() { rpc.UnPatch() })
			load := queryresource.NewFutureLoadInfoProvider(syncutil.NewFuture[types.MixCoordClient]())
			loadPatch := mockey.Mock(mockey.GetMethod(load, "QueryViewLoadInfo")).Return(queryresource.QueryViewLoadInfo{
				PartitionIDs: []int64{10}, RequiredFields: []*viewpb.LoadFieldConfig{{FieldId: 102}},
			}, nil).Build()
			t.Cleanup(func() { loadPatch.UnPatch() })
			// Inspect the actual binding prepared by the manager, without building a second snapshot.
			var bind func(*idf.StatsManager, *viewpb.QueryViewMeta) queryresource.QueryViewResource
			var binding queryresource.QueryViewResource
			patch := mockey.Mock((*idf.StatsManager).BindView).Origin(&bind).To(func(r *idf.StatsManager, meta *viewpb.QueryViewMeta) queryresource.QueryViewResource {
				binding = bind(r, meta)
				return binding
			}).Build()
			t.Cleanup(func() { patch.UnPatch() })
			manager := queryresource.NewManager(queryresource.Config{
				Scheduler: scheduler, Dispatcher: q.dispatch, CaptureView: q.capture, NewAssignmentCheck: q.newAssignmentCheck,
				RetryFailedPreparation: q.RetryFailedPreparation, LoadInfoProvider: load,
				Builders: []queryresource.QueryRuntimeModuleBuilder{idf.NewProvider(client, idf.WithChunkManager(cm))},
			})
			q.active.Insert("v1", &queryChannel{resources: manager, refs: make(map[qviews.QueryViewKey]*snview.AcquireResource)})
			checkStats := func() {
				t.Helper()
				oracle := binding.(interface {
					BuildIDFBatch(context.Context, []queryresource.IDFRequest) ([]queryresource.IDFResult, error)
				})
				row := typeutil.CreateAndSortSparseFloatRow(map[uint32]float32{7: 1})
				got, err := oracle.BuildIDFBatch(ctx, []queryresource.IDFRequest{{FieldID: 102, TFs: &schemapb.SparseFloatArray{Contents: [][]byte{row}}}})
				require.NoError(t, err)
				require.Equal(t, []queryresource.IDFResult{{Avgdl: expected.GetAvgdl(), Vectors: [][]byte{expected.BuildIDF(row)}}}, got)
			}

			if tc.duringCapture {
				prepareReplicaIDFDuringCapture(t, q, source, tc.compact)
				checkStats()
				return
			}

			var previous qviews.QueryViewKey
			acquire := func(streaming, compact, required int64) {
				t.Helper()
				key, ready := startReplicaIDFView(q, streaming, compact, required)
				expectReplicaAdmission(t, ready, true)
				if streaming == 1 {
					previous = key
					return
				}
				dropped := make(chan bool, 1)
				q.Release(snview.ReleaseResource{Key: previous, OnDropped: func() { dropped <- true }})
				expectReplicaAdmission(t, dropped, true)
				previous = key
				checkStats()
			}

			acquire(1, 0, 0)
			observeReplicaBM25Flush(q, 31, 1, 2)
			acquire(2, 0, 0) // Only the other shard has published. Segment 1 is still growing.

			sealed := replicaTestSegment(1, 10, 3)
			sealed.Stat.CreateSegmentTimeTick, sealed.CheckpointTimeTick = 31, 33
			if tc.writer {
				module := q.recovery.Module("v1")
				module.mu.Lock()
				module.segments[1] = segment.NewSegmentViewFromMetaWithConfig(sealed, schema, module.segmentViewConfig())
				module.mu.Unlock()
			} else {
				source.segments = []*streamingpb.SegmentAssignmentMeta{sealed}
			}
			acquire(3, tc.compact, 3)
			observeReplicaBM25Flush(q, 34, 2, 6)
			expected.Append(map[uint32]float32{7: 6})
			acquire(5, 0, 3)
			if tc.writer {
				require.Zero(t, source.listSegments.Times())
			} else {
				require.Positive(t, source.listSegments.Times())
			}
		})
	}
}

func startReplicaIDFView(q *ReplicaQueries, streaming, compact, required int64) (qviews.QueryViewKey, <-chan bool) {
	meta := replicaCaptureMeta("v1", streaming)
	meta.Version.DataVersion.CompactVersion = compact
	meta.Version.QueryVersion = 1
	meta.RequiredStreamingVersion = required
	key := qviews.QueryViewKey{ShardID: qviews.NewShardIDFromQVMeta(meta), QueryViewVersion: qviews.FromProtoQueryViewVersion(meta.Version)}
	ready := make(chan bool, 1)
	q.Acquire(snview.AcquireResource{Key: key, Meta: meta, OnReady: func() { ready <- true }, OnUnrecoverable: func() { ready <- false }})
	return key, ready
}

// Two real Ready tasks share a runtime. Pause the first field's RO metadata
// capture after ListSegmentAssignment, before it takes the event lock to install.
func prepareReplicaIDFDuringCapture(t *testing.T, q *ReplicaQueries, source *replicaCaptureSource, compact int64) {
	t.Helper()
	growing := replicaTestSegment(20, 10, 0)
	growing.Stat.CreateSegmentTimeTick, growing.CheckpointTimeTick = 31, 31
	source.segments = []*streamingpb.SegmentAssignmentMeta{growing}
	observeReplicaBM25Flush(q, 31, 20, 2)

	read, resume := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(resume) })
	defer unblock()
	var baseline func(*ReplicaQueries, context.Context, string, captureScope) (captureBaseline, error)
	capture := mockey.Mock((*ReplicaQueries).captureBaseline).Origin(&baseline).To(func(r *ReplicaQueries, ctx context.Context, vc string, scope captureScope) (captureBaseline, error) {
		base, err := baseline(r, ctx, vc, scope)
		if scope == captureMetadata && err == nil && len(base.segments) == 1 && base.segments[0].SealedAtDataVersion == nil {
			close(read)
			select {
			case <-resume:
			case <-ctx.Done():
				return captureBaseline{}, ctx.Err()
			}
		}
		return base, err
	}).Build()
	t.Cleanup(func() { capture.UnPatch() })

	// Wait for the real assignment sync and its FIFO barrier. Subsequent Ready
	// retries see covered=3 and cannot repair a dropped SegmentSealed event.
	synced := make(chan struct{})
	notify := sync.OnceFunc(func() { close(synced) })
	var prepare func(*queryresource.QueryRuntime, context.Context, int64) error
	fence := mockey.Mock((*queryresource.QueryRuntime).PrepareQueryViewForVersion).Origin(&prepare).To(func(r *queryresource.QueryRuntime, ctx context.Context, required int64) error {
		err := prepare(r, ctx, required)
		if required == 3 && err == nil {
			notify()
		}
		return err
	}).Build()
	t.Cleanup(func() { fence.UnPatch() })

	_, first := startReplicaIDFView(q, 2, 0, 0)
	select {
	case <-read:
	case <-time.After(5 * time.Second):
		t.Fatal("first view did not read the growing assignment")
	}
	sealed := replicaTestSegment(20, 10, 3)
	sealed.Stat.CreateSegmentTimeTick, sealed.CheckpointTimeTick = 31, 33
	source.segments = []*streamingpb.SegmentAssignmentMeta{sealed}
	_, second := startReplicaIDFView(q, 3, compact, 3)
	select {
	case <-synced:
	case <-time.After(5 * time.Second):
		t.Fatal("second view did not apply the shard seal before installation")
	}
	unblock()
	expectReplicaAdmission(t, first, true)
	expectReplicaAdmission(t, second, true)
}
