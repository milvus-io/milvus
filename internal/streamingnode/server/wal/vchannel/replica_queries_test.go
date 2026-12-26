package vchannel

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore"
	sncatalog "github.com/milvus-io/milvus/internal/metastore/kv/streamingnode"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/idf"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/queryresource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/segment"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// The first sealed version switches ownership of the rows. A new RO can
// observe that binding in DataCoord before its local assignment changes state.
func TestReplicaViewFirstSealedVersion(t *testing.T) {
	assignment := &streamingpb.SegmentAssignmentMeta{
		Vchannel: "v1", CollectionId: 1, PartitionId: 10, SegmentId: 101,
		State:               streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING,
		SealedAtDataVersion: &viewpb.DataVersion{StreamingVersion: 2},
		CheckpointTimeTick:  30,
	}
	segments := map[int64]*streamingpb.SegmentAssignmentMeta{101: assignment}
	v := NewVChannelViewFromMeta(restoreSchemaTestMeta())
	for _, ver := range []int64{1, 2, 3} {
		meta := &viewpb.QueryViewMeta{CollectionId: 1, Vchannel: "v1", SchemaVersion: 1, Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: ver}}}
		s, err := buildReplicaView(t.Context(), meta, v, segments, nil, 40)
		require.NoError(t, err)
		require.EqualValues(t, 40, s.SegmentSnapshot.BaseGrowingTimeTick)
		if ver < 2 {
			require.Len(t, s.SegmentSnapshot.Segments, 1)
			require.EqualValues(t, 101, s.SegmentSnapshot.Segments[0].SegmentID)
			require.Empty(t, s.SegmentSnapshot.FlushedSegments)
		} else {
			require.Empty(t, s.SegmentSnapshot.Segments)
			require.Len(t, s.SegmentSnapshot.FlushedSegments, 1)
			require.EqualValues(t, 101, s.SegmentSnapshot.FlushedSegments[0].SegmentID)
			require.EqualValues(t, 40, s.DeleteReplayStartAfterTimeTick)
		}
		_, err = buildReplicaView(t.Context(), meta, nil, segments, nil, 40)
		require.Error(t, err)
	}
}

// An upgraded primary has already retired these v1 allocations. A newly opened
// reader can still encounter their original CreateSegment in its retained tail.
func TestReplicaViewReplaysMigratedSegmentTombstones(t *testing.T) {
	meta := &viewpb.QueryViewMeta{CollectionId: 1, Vchannel: "v1", SchemaVersion: 1, Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 2}}}
	segments := make(map[int64]*streamingpb.SegmentAssignmentMeta)
	var tail []message.ImmutableMessage
	for _, id := range []int64{101, 102} {
		segments[id] = &streamingpb.SegmentAssignmentMeta{RecoveryVersion: 2, CollectionId: 1, Vchannel: "v1", PartitionId: 10, SegmentId: id, CheckpointTimeTick: 30, State: streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_TOMBSTONED}
		tail = append(tail, message.NewCreateSegmentMessageBuilderV2().WithVChannel("v1").
			WithHeader(&message.CreateSegmentMessageHeader{CollectionId: 1, PartitionId: 10, SegmentId: id}).
			WithBody(&message.CreateSegmentMessageBody{}).MustBuildMutable().WithTimeTick(20).IntoImmutableMessage(walimplstest.NewTestMessageID(id)))
	}
	segments[102].SealedAtDataVersion = meta.Version.DataVersion
	s, err := buildReplicaView(t.Context(), meta, NewVChannelViewFromMeta(restoreSchemaTestMeta()), segments, tail, 40)
	require.NoError(t, err)
	require.Empty(t, s.SegmentSnapshot.Segments)
	require.Len(t, s.SegmentSnapshot.FlushedSegments, 1)
	require.EqualValues(t, 102, s.SegmentSnapshot.FlushedSegments[0].SegmentID)
}

func TestReplicaViewReplaysUpsertRowsAfterSegmentCheckpoint(t *testing.T) {
	const segmentID = 101
	meta := &viewpb.QueryViewMeta{
		CollectionId: 1, Vchannel: "v1", SchemaVersion: 1,
		Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 1}},
	}
	segments := map[int64]*streamingpb.SegmentAssignmentMeta{segmentID: {
		CollectionId: 1, Vchannel: "v1", PartitionId: 10, SegmentId: segmentID,
		State: streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING, CheckpointTimeTick: 30,
	}}
	upsert := func(tick uint64) message.ImmutableMessage {
		keys := &schemapb.LongArray{Data: []int64{42}}
		return message.NewUpsertMessageBuilderV2().WithVChannel("v1").
			WithHeader(&message.UpsertMessageHeader{CollectionId: 1, Partitions: []*message.PartitionSegmentAssignment{
				{PartitionId: 10, Rows: 1, SegmentAssignment: &messagespb.SegmentAssignment{SegmentId: segmentID}},
			}}).
			WithBody(&message.UpsertMessageBody{Rows: &messagespb.InsertRows{
				RowIdsEncoding: &messagespb.InsertRows_RowIds{RowIds: keys},
				PrimaryKeys:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: keys}},
			}}).MustBuildMutable().WithTimeTick(tick).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(int64(tick)))
	}
	tail := []message.ImmutableMessage{upsert(30), upsert(40)}
	view, err := buildReplicaView(t.Context(), meta, NewVChannelViewFromMeta(restoreSchemaTestMeta()), segments, tail, 40)
	require.NoError(t, err)
	require.Len(t, view.SegmentSnapshot.Segments, 1)
	require.Equal(t, tail[1:], view.SegmentSnapshot.Segments[0].Data.InsertMessages)
}

func TestReplicaQueryPrefixIsMonotonic(t *testing.T) {
	q := NewReplicaQueries(t.Context(), "p", replica.NewBuffer(10), 10)
	defer q.Close()
	q.Observe(nil, 15)
	q.Observe(nil, 12)
	require.EqualValues(t, 15, q.through)
}

func newTestReplicaQueries(t *testing.T, canCapture <-chan struct{}) (*ReplicaQueries, *queryresource.Manager) {
	t.Helper()
	q := NewReplicaQueries(t.Context(), "p", replica.NewBuffer(10), 10)
	t.Cleanup(q.Close)
	return q, addTestQueryChannel(q, canCapture)
}

func addTestQueryChannel(q *ReplicaQueries, canCapture <-chan struct{}) *queryresource.Manager {
	ch := &queryChannel{
		refs: make(map[qviews.QueryViewKey]*snview.AcquireResource),
		resources: queryresource.NewManager(queryresource.Config{
			Scheduler: nodescheduler.Get(), Dispatcher: q.dispatch,
			Builders: []queryresource.QueryRuntimeModuleBuilder{nil},
			CaptureView: func(ctx context.Context, _ *viewpb.QueryViewMeta, install func(walview.VChannelWALView)) error {
				if canCapture != nil {
					select {
					case <-canCapture:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				install(walview.VChannelWALView{})
				return nil
			},
		}),
	}
	q.active.Insert("v1", ch)
	return ch.resources
}

func acquireReplicaView(q *ReplicaQueries, version int64) (qviews.QueryViewKey, <-chan bool) {
	meta := &viewpb.QueryViewMeta{
		Vchannel: "v1", ReplicaId: 1, Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: version}},
	}
	key := qviews.QueryViewKey{ShardID: qviews.NewShardIDFromQVMeta(meta), QueryViewVersion: qviews.FromProtoQueryViewVersion(meta.Version)}
	outcome := make(chan bool, 1)
	q.Acquire(snview.AcquireResource{Key: key, Meta: meta, OnReady: func() { outcome <- true }, OnUnrecoverable: func() { outcome <- false }})
	return key, outcome
}

func expectReplicaAdmission(t *testing.T, result <-chan bool, ready bool) {
	t.Helper()
	select {
	case got := <-result:
		require.Equal(t, ready, got)
	case <-time.After(5 * time.Second):
		t.Fatal("query resource preparation did not report")
	}
}

func TestReplicaQueryAdmissionDuringForwardRecovery(t *testing.T) {
	q, _ := newTestReplicaQueries(t, nil)
	high, first := acquireReplicaView(q, 8)
	expectReplicaAdmission(t, first, true)
	expired, obsolete := acquireReplicaView(q, 2)
	_, third := acquireReplicaView(q, 3)
	_, fourth := acquireReplicaView(q, 4)
	q.Release(snview.ReleaseResource{Key: expired})
	q.Release(snview.ReleaseResource{Key: high})
	expectReplicaAdmission(t, third, true)
	expectReplicaAdmission(t, fourth, true)
	select {
	case <-obsolete:
		t.Fatal("a dropped pending acquisition was revived")
	default:
	}
	_, waiting := acquireReplicaView(q, 1)
	q.SetWriter(true)
	expectReplicaAdmission(t, waiting, false)
}

func TestReplicaQueryRetentionAcrossWriterLifetimes(t *testing.T) {
	canCapture := make(chan struct{})
	q, resources := newTestReplicaQueries(t, canCapture)
	key, ready := acquireReplicaView(q, 10)

	seg := &streamingpb.SegmentAssignmentMeta{
		CollectionId: 1, PartitionId: 10, SegmentId: 100, Vchannel: "v1",
		State:              streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_TOMBSTONED,
		CheckpointTimeTick: 10, SealedAtDataVersion: &viewpb.DataVersion{StreamingVersion: 11},
	}
	openWriter := func() (*PChannelRecoveryManager, func()) {
		writer, err := NewPChannelRecoveryManager(PChannelManagerConfig{
			PChannel: "p", QueryRetention: q,
			VChannelMetas: map[string]*streamingpb.VChannelMeta{"v1": restoreSchemaTestMeta()},
			Segments:      map[int64]*streamingpb.SegmentAssignmentMeta{100: seg},
		})
		require.NoError(t, err)
		t.Cleanup(writer.Close)
		module := writer.Module("v1")
		require.Nil(t, module.queryResources)
		require.Nil(t, module.queryTransformLogStream)
		require.Nil(t, module.querySealed)
		require.Nil(t, writer.queryDispatcher)
		_, owned := writer.GetQueryRuntime(key)
		require.False(t, owned)
		_, owned = writer.GetQueryReadRuntime(key)
		require.False(t, owned)
		detach := q.BindWriter(writer)
		q.SetWriter(true)
		return writer, detach
	}
	cleanup := moduleapi.CleanupContext{PhysicalTimeTick: 40}
	writer, detach := openWriter()
	require.Empty(t, writer.ConsumeCleanupSnapshots(cleanup), "the Preparing view already pins its version")
	close(canCapture)
	expectReplicaAdmission(t, ready, true)
	runtime, ok := resources.QueryRuntime(key)
	require.True(t, ok)
	require.False(t, writer.Module("v1").vchannelView.SegmentDataVersionSummary().GT(key.QueryViewVersion.DataVersion))
	detach()
	writer.Close()
	q.SetWriter(false)
	current, ok := resources.QueryRuntime(key)
	require.True(t, ok)
	require.Same(t, runtime, current)

	writer, detach = openWriter()
	defer detach()
	dropped := make(chan struct{})
	q.Release(snview.ReleaseResource{Key: key, OnDropped: func() { close(dropped) }})
	select {
	case <-dropped:
	case <-time.After(5 * time.Second):
		t.Fatal("old view did not retire")
	}
	require.False(t, q.active.Contain("v1"))
	addTestQueryChannel(q, nil) // A fresh manager has no runtime watermark of its own.
	require.Empty(t, writer.ConsumeCleanupSnapshots(cleanup))
	module := writer.Module("v1")
	require.EqualValues(t, 11, module.vchannelView.SegmentDataVersionSummary().StreamingVersion)
	_, late := acquireReplicaView(q, 10)
	expectReplicaAdmission(t, late, false)
	_, ok = q.OldestDataVersion("v1")
	require.False(t, ok)
	for _, snapshot := range writer.ConsumeDirtySnapshots() {
		snapshot.MarkPersisted()
	}
	deletes := writer.ConsumeCleanupSnapshots(cleanup)
	require.Len(t, deletes, 1)
	require.Equal(t, moduleapi.SnapshotOpDelete, deletes[0].Op())
	deletes[0].MarkPersisted()
	require.Empty(t, module.segments)
}

func TestReplicaQueryPinsDroppedChannel(t *testing.T) {
	q, _ := newTestReplicaQueries(t, nil)
	key, ready := acquireReplicaView(q, 10)
	expectReplicaAdmission(t, ready, true)
	meta := restoreSchemaTestMeta()
	meta.CollectionInfo.Schemas = meta.CollectionInfo.Schemas[1:]
	meta.State = streamingpb.VChannelState_VCHANNEL_STATE_TOMBSTONED
	meta.TransformMaterializedTimeTick = meta.CheckpointTimeTick
	writer, err := NewPChannelRecoveryManager(PChannelManagerConfig{
		PChannel: "p", QueryRetention: q, VChannelMetas: map[string]*streamingpb.VChannelMeta{"v1": meta},
	})
	require.NoError(t, err)
	t.Cleanup(writer.Close)
	detach := q.BindWriter(writer)
	defer detach()
	q.SetWriter(true)
	cleanup := moduleapi.CleanupContext{PhysicalTimeTick: 40, SummaryRetired: func(string, uint64) bool { return true }}
	require.Empty(t, writer.ConsumeCleanupSnapshots(cleanup))
	lateKey, late := acquireReplicaView(q, 11)
	expectReplicaAdmission(t, late, false)
	q.Release(snview.ReleaseResource{Key: key})
	deletes := writer.ConsumeCleanupSnapshots(cleanup)
	require.Len(t, deletes, 1)
	deletes[0].MarkPersisted()
	require.Nil(t, writer.Module("v1"))
	_, removed := acquireReplicaView(q, 12)
	expectReplicaAdmission(t, removed, false)
	q.Release(snview.ReleaseResource{Key: lateKey})
}

func TestQueryViewCapturePrefersCallerContext(t *testing.T) {
	meta := &viewpb.QueryViewMeta{Vchannel: "v1"}
	view := walview.VChannelWALView{
		CaptureQueryView: func(*viewpb.QueryViewMeta, func(walview.VChannelWALView)) bool {
			t.Fatal("replica capture fell back to the local snapshot")
			return false
		},
		CaptureQueryViewWithContext: func(ctx context.Context, target *viewpb.QueryViewMeta, install func(walview.VChannelWALView)) bool {
			require.Same(t, meta, target)
			if ctx.Err() != nil {
				return false
			}
			install(walview.VChannelWALView{VChannel: target.Vchannel})
			return true
		},
	}
	installed := 0
	install := func(v walview.VChannelWALView) { require.Equal(t, "v1", v.VChannel); installed++ }
	require.True(t, view.Capture(t.Context(), meta, install))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.False(t, view.Capture(ctx, meta, install))
	require.Equal(t, 1, installed)
}

func TestReplicaQueryCaptureReleasesPinOnShutdown(t *testing.T) {
	catalog := sncatalog.NewCataLog(nil)
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(catalog))
	defer mockey.Mock(mockey.GetMethod(catalog, "ListVChannel")).Return([]*streamingpb.VChannelMeta{restoreSchemaTestMeta()}, nil).Build().UnPatch()
	defer mockey.Mock(mockey.GetMethod(catalog, "ListSegmentAssignment")).Return([]*streamingpb.SegmentAssignmentMeta{{Vchannel: "other"}}, nil).Build().UnPatch()
	readBaseline := make(chan struct{}, 1)
	defer mockey.Mock(walsummary.ReadSnapshot).To(func(context.Context, *walsummary.Store, int64) (*walsummary.Snapshot, error) {
		readBaseline <- struct{}{}
		return &walsummary.Snapshot{}, nil
	}).Build().UnPatch()
	for _, tc := range []string{"view retired", "replica closed"} {
		t.Run(tc, func(t *testing.T) {
			ctx, cancelReplica := context.WithCancel(t.Context())
			defer cancelReplica()
			captureCtx, cancelView := context.WithCancel(t.Context())
			defer cancelView()
			buffer := replica.NewBuffer(10)
			q := NewReplicaQueries(ctx, "p", buffer, 10)
			defer q.Close()
			key := qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: "v1"}}
			_, ok := q.GetQueryReadRuntime(key)
			require.False(t, ok)
			done := make(chan error, 1)
			meta := &viewpb.QueryViewMeta{Vchannel: "v1", CollectionId: 1, SchemaVersion: 1, Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 1}}}
			go func() {
				done <- q.capture(captureCtx, meta, func(walview.VChannelWALView) { t.Error("installed a view beyond the observed prefix") })
			}()
			<-readBaseline
			buffer.Observe(nil, 30)
			buffer.Truncate(30)
			if tc == "view retired" {
				cancelView()
			} else {
				cancelReplica()
			}
			require.ErrorIs(t, <-done, context.Canceled)
			cursor, floor, err := buffer.Pin(false)
			require.NoError(t, err)
			require.EqualValues(t, 30, floor)
			cursor.Close()
			released := make(chan bool, 1)
			q.Release(snview.ReleaseResource{Key: key, OnDropped: func() { released <- true }})
			expectReplicaAdmission(t, released, true)
			buffer.Close()
			require.ErrorIs(t, q.capture(captureCtx, meta, nil), io.EOF)
		})
	}
}

func TestReplicaViewReplaysRestoreSnapshot(t *testing.T) {
	meta := &viewpb.QueryViewMeta{CollectionId: 1, Vchannel: "v1", SchemaVersion: 1, Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{}}}
	segments := map[int64]*streamingpb.SegmentAssignmentMeta{
		101: {SegmentId: 101, PartitionId: 10},
		201: {SegmentId: 201, PartitionId: 20},
	}
	creation := &message.RestoreSnapshotMessageBody{
		CollectionHeader: &message.CreateCollectionMessageHeader{CollectionId: 1, PartitionIds: []int64{20}},
		Collection: &message.CreateCollectionRequest{
			CollectionID:     1,
			PartitionIDs:     []int64{20},
			CollectionSchema: &schemapb.CollectionSchema{Name: "restored", Version: 1},
		},
	}
	restore := func(vchannel string, body *message.RestoreSnapshotMessageBody) message.ImmutableMessage {
		return message.NewRestoreSnapshotMessageBuilderV2().WithVChannel(vchannel).
			WithHeader(&message.RestoreSnapshotMessageHeader{CollectionId: 1}).WithBody(body).MustBuildMutable().
			WithTimeTick(10).WithLastConfirmed(walimplstest.NewTestMessageID(1)).IntoImmutableMessage(walimplstest.NewTestMessageID(2))
	}
	insert := message.NewInsertMessageBuilderV1().WithVChannel(meta.Vchannel).
		WithHeader(&message.InsertMessageHeader{CollectionId: 1, Partitions: []*message.PartitionSegmentAssignment{
			{PartitionId: 20, Rows: 1, SegmentAssignment: &message.SegmentAssignment{SegmentId: 201}},
		}}).WithBody(&message.InsertRequest{CollectionID: 1, PartitionID: 20, NumRows: 1}).
		MustBuildMutable().WithTimeTick(11).IntoImmutableMessage(walimplstest.NewTestMessageID(3))
	tail := []message.ImmutableMessage{restore(meta.Vchannel, creation), insert}
	for _, tc := range []struct {
		name string
		base *VChannelView
	}{
		{"creation only in WAL", nil},
		{"creation after a catalog tombstone", NewVChannelViewFromMeta(&streamingpb.VChannelMeta{
			Vchannel: meta.Vchannel, State: streamingpb.VChannelState_VCHANNEL_STATE_TOMBSTONED, CheckpointTimeTick: 5,
		})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			view, err := buildReplicaView(t.Context(), meta, tc.base, segments, tail, 30)
			require.NoError(t, err)
			require.Equal(t, "restored", view.Schema.GetName())
			require.Equal(t, "restored", view.WriteSchema.GetName())
			require.Len(t, view.SegmentSnapshot.Segments, 1)
			growing := view.SegmentSnapshot.Segments[0]
			require.EqualValues(t, 201, growing.SegmentID)
			require.Equal(t, []message.ImmutableMessage{insert}, growing.Data.InsertMessages)
		})
	}
	t.Run("creation belongs to another shard", func(t *testing.T) {
		_, err := buildReplicaView(t.Context(), meta, nil, segments, []message.ImmutableMessage{restore("v2", creation)}, 30)
		require.ErrorIs(t, err, merr.ErrServiceNotReady)
	})
	for _, tc := range []struct {
		name string
		body *message.RestoreSnapshotMessageBody
	}{
		{"creation already covered by catalog", creation},
		{"restore into an existing collection", &message.RestoreSnapshotMessageBody{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The newer catalog baseline has a different schema and partition membership.
			baseline := restoreSchemaTestMeta()
			view, err := buildReplicaView(t.Context(), meta, NewVChannelViewFromMeta(baseline), segments, []message.ImmutableMessage{restore(meta.Vchannel, tc.body)}, 30)
			require.NoError(t, err)
			require.Equal(t, baseline.CollectionInfo.Schemas[1].Schema.Fields, view.Schema.Fields)
			require.Len(t, view.SegmentSnapshot.Segments, 1)
			require.EqualValues(t, 101, view.SegmentSnapshot.Segments[0].SegmentID)
		})
	}
}

func TestReplicaViewReplaysPartitionLifecycle(t *testing.T) {
	tail := []message.ImmutableMessage{
		message.NewCreatePartitionMessageBuilderV1().WithVChannel("v1").
			WithHeader(&message.CreatePartitionMessageHeader{CollectionId: 1, PartitionId: 20}).WithBody(&message.CreatePartitionRequest{}).
			MustBuildMutable().WithTimeTick(31).IntoImmutableMessage(walimplstest.NewTestMessageID(31)),
		message.NewCreateSegmentMessageBuilderV2().WithVChannel("v1").
			WithHeader(&message.CreateSegmentMessageHeader{CollectionId: 1, PartitionId: 20, SegmentId: 201, SchemaVersion: 1}).WithBody(&message.CreateSegmentMessageBody{}).
			MustBuildMutable().WithTimeTick(32).IntoImmutableMessage(walimplstest.NewTestMessageID(32)),
		message.NewSchemaChangeMessageBuilderV2().WithVChannel("v1").
			WithHeader(&message.SchemaChangeMessageHeader{CollectionId: 1}).WithBody(&message.SchemaChangeMessageBody{Schema: &schemapb.CollectionSchema{Version: 2}}).
			MustBuildMutable().WithTimeTick(33).IntoImmutableMessage(walimplstest.NewTestMessageID(33)),
		message.NewDropPartitionMessageBuilderV1().WithVChannel("v1").
			WithHeader(&message.DropPartitionMessageHeader{CollectionId: 1, PartitionId: 10}).WithBody(&message.DropPartitionRequest{}).
			MustBuildMutable().WithTimeTick(34).IntoImmutableMessage(walimplstest.NewTestMessageID(34)),
	}
	segments := map[int64]*streamingpb.SegmentAssignmentMeta{
		101: {PartitionId: 10, SegmentId: 101, State: streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING},
		102: {PartitionId: 10, SegmentId: 102, SealedAtDataVersion: &viewpb.DataVersion{StreamingVersion: 1}},
	}
	meta := &viewpb.QueryViewMeta{CollectionId: 1, Vchannel: "v1", SchemaVersion: 1, Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 2}}}
	got, err := buildReplicaView(t.Context(), meta, NewVChannelViewFromMeta(restoreSchemaTestMeta()), segments, tail, 34)
	require.NoError(t, err)
	require.EqualValues(t, 2, got.WriteSchema.GetVersion())
	require.Empty(t, got.SegmentSnapshot.FlushedSegments)
	require.Len(t, got.SegmentSnapshot.Segments, 1)
	growing := got.SegmentSnapshot.Segments[0]
	require.EqualValues(t, 201, growing.SegmentID)
	require.EqualValues(t, 1, growing.Schema.GetVersion())
}

func TestReplicaQueryReleaseWithFullQueue(t *testing.T) {
	q, _ := newTestReplicaQueries(t, nil)
	started, resume := make(chan struct{}), make(chan struct{})
	patch := mockey.Mock((*queryresource.QueryRuntime).Initialize).To(func(_ *queryresource.QueryRuntime, ctx context.Context, _ walview.VChannelWALView) error {
		close(started)
		<-resume
		return ctx.Err()
	}).Build()
	t.Cleanup(func() { patch.UnPatch() })
	defer close(resume)
	key, _ := acquireReplicaView(q, 1)
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("initialization did not start")
	}
	// The scanner must resume on detach even while a preparing module is busy.
	for tick := uint64(11); tick < 11+1024; tick++ {
		q.Observe(nil, tick)
	}
	done := make(chan struct{})
	go func() { q.Observe(nil, 1100); close(done) }()
	select {
	case <-done:
		t.Fatal("queue did not apply backpressure")
	case <-time.After(20 * time.Millisecond):
	}
	go q.Release(snview.ReleaseResource{Key: key})
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("dropping the blocked runtime did not unblock the scanner")
	}
	require.EqualValues(t, 1100, q.through)
}

func TestWriterAssignmentFenceCoversOutOfOrderCommits(t *testing.T) {
	q := NewReplicaQueries(t.Context(), "p", replica.NewBuffer(10), 10)
	defer q.Close()
	m, err := NewPChannelRecoveryManager(PChannelManagerConfig{PChannel: "p", VChannelMetas: map[string]*streamingpb.VChannelMeta{"v1": restoreSchemaTestMeta()}})
	require.NoError(t, err)
	defer m.Close()
	detach := q.BindWriter(m)
	defer detach()
	a, b := new(segment.SegmentView), new(segment.SegmentView)
	mod := m.Module("v1")
	mod.segments = map[int64]*segment.SegmentView{8: a, 10: b}
	early, later := make(chan struct{}), make(chan struct{})
	seen := make(chan struct{}, 8)
	defer mockey.Mock((*segment.SegmentView).PublicationWait).To(func(s *segment.SegmentView, _ int64) (<-chan struct{}, error) {
		ch := early
		if s == b {
			ch = later
		}
		select {
		case <-ch:
			return nil, nil
		default:
			seen <- struct{}{}
			return ch, nil
		}
	}).Build().UnPatch()
	done := make(chan error, 1)
	go func() { done <- q.WaitForAssignments(t.Context(), "v1", 10) }()
	<-seen
	<-seen
	close(later)
	select {
	case <-done:
		t.Fatal("published 10 while 8 was pending")
	default:
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, q.WaitForAssignments(canceled, "v1", 10), context.Canceled)
	close(early)
	require.NoError(t, <-done)
	require.EqualValues(t, 10, mod.confirmedQueryStreamingVersion)
	require.NoError(t, q.WaitForAssignments(t.Context(), "v1", 8))
}

func TestReplicaAssignmentCatchupWaitsForLocalWAL(t *testing.T) {
	catalog := sncatalog.NewCataLog(nil)
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(catalog))
	q := NewReplicaQueries(t.Context(), "p", replica.NewBuffer(10), 10)
	defer q.Close()
	var covered atomic.Int64
	read := make(chan struct{}, 4)
	defer mockey.Mock(mockey.GetMethod(catalog, "ListSegmentAssignment")).To(func(_ context.Context, _ string) ([]*streamingpb.SegmentAssignmentMeta, error) {
		read <- struct{}{}
		return []*streamingpb.SegmentAssignmentMeta{
			{Vchannel: "v1", SegmentId: 1, CheckpointTimeTick: 40, SealedAtDataVersion: &viewpb.DataVersion{StreamingVersion: 8}},
			{Vchannel: "v1", SegmentId: 2, CheckpointTimeTick: 45, SealedAtDataVersion: &viewpb.DataVersion{StreamingVersion: 10}},
			{Vchannel: "v2", SegmentId: 3, CheckpointTimeTick: 90, SealedAtDataVersion: &viewpb.DataVersion{StreamingVersion: 9}},
		}, nil
	}).Build().UnPatch()
	done := make(chan error, 1)
	go func() {
		done <- q.syncAssignments(t.Context(), "v1", &covered, 10, func(walview.VChannelResourceEvent) bool { return false })
	}()
	<-read
	require.Zero(t, covered.Load())
	select {
	case <-done:
		t.Fatal("seal applied ahead of WAL")
	default:
	}
	q.Observe(nil, 45)
	require.ErrorIs(t, <-done, context.Canceled)
	require.Zero(t, covered.Load())
	var ids []int64
	require.NoError(t, q.syncAssignments(t.Context(), "v1", &covered, 10, func(e walview.VChannelResourceEvent) bool { ids = append(ids, e.SegmentSealed.SegmentID); return true }))
	require.ElementsMatch(t, []int64{1, 2}, ids)
	require.EqualValues(t, 10, covered.Load())
	require.NoError(t, q.syncAssignments(t.Context(), "v1", &covered, 8, nil))
}

type replicaSealTestCatalog struct {
	metastore.StreamingNodeCataLog
	channel     *streamingpb.VChannelMeta
	assignments atomic.Value // []*streamingpb.SegmentAssignmentMeta
	reads       atomic.Int64
	scanError   func(read int64) error
}

func (c *replicaSealTestCatalog) ListVChannel(context.Context, string) ([]*streamingpb.VChannelMeta, error) {
	return []*streamingpb.VChannelMeta{c.channel}, nil
}

func (c *replicaSealTestCatalog) ListSegmentAssignment(context.Context, string) ([]*streamingpb.SegmentAssignmentMeta, error) {
	read := c.reads.Add(1)
	if c.scanError != nil {
		if err := c.scanError(read); err != nil {
			return nil, err
		}
	}
	return c.assignments.Load().([]*streamingpb.SegmentAssignmentMeta), nil
}

type replicaSealBM25Client struct {
	datapb.DataCoordClient
	sealed *datapb.StreamingNodeBM25Resource
}

func (c replicaSealBM25Client) GetStreamingNodeQueryViewResources(_ context.Context, req *datapb.GetStreamingNodeQueryViewResourcesRequest, _ ...grpc.CallOption) (*datapb.GetStreamingNodeQueryViewResourcesResponse, error) {
	resp := &datapb.GetStreamingNodeQueryViewResourcesResponse{
		Status: merr.Success(), CollectionId: req.GetCollectionId(), Vchannel: req.GetVchannel(), DataVersion: req.GetDataVersion(),
	}
	if req.GetDataVersion().GetStreamingVersion() >= 3 {
		resp.Bm25Resources = []*datapb.StreamingNodeBM25Resource{c.sealed}
	}
	return resp, nil
}

type replicaSealLoadInfo struct{}

func (replicaSealLoadInfo) QueryViewLoadInfo(context.Context, int64, uint64) (queryresource.QueryViewLoadInfo, error) {
	return queryresource.QueryViewLoadInfo{
		PartitionIDs: []int64{10}, RequiredFields: []*viewpb.LoadFieldConfig{{FieldId: 102}},
	}, nil
}

type replicaSealIDF struct {
	*idf.Runtime
	bindings sync.Map
	delayed  chan error
}

func (r *replicaSealIDF) NewRuntime() (queryresource.QueryRuntimeModule, error) { return r, nil }

func (r *replicaSealIDF) BindView(meta *viewpb.QueryViewMeta) queryresource.QueryViewResource {
	binding := r.Runtime.BindView(meta)
	version := meta.GetVersion().GetDataVersion().GetStreamingVersion()
	r.bindings.Store(version, binding)
	if version != 2 {
		return binding
	}
	return replicaSealReadyProbe{QueryViewResource: binding, delayed: r.delayed}
}

type replicaSealReadyProbe struct {
	queryresource.QueryViewResource
	delayed chan error
}

func (b replicaSealReadyProbe) Prepare(ctx context.Context, loadInfo queryresource.LoadInfoProvider) error {
	err := b.QueryViewResource.Prepare(ctx, loadInfo)
	if err != nil {
		select {
		case b.delayed <- err:
		default:
		}
	}
	return err
}

func replicaSealTestInsert(t *testing.T, id int64, tick uint64) message.ImmutableMessage {
	t.Helper()
	return message.NewInsertMessageBuilderV1().WithVChannel("v1").WithHeader(&message.InsertMessageHeader{
		CollectionId: 1, Partitions: []*message.PartitionSegmentAssignment{
			{PartitionId: 10, Rows: 1, SegmentAssignment: &message.SegmentAssignment{SegmentId: id}},
		},
	}).WithBody(&msgpb.InsertRequest{
		CollectionID: 1, NumRows: 1, RowIDs: []int64{1}, Timestamps: []uint64{tick}, Version: msgpb.InsertDataVersion_ColumnBased,
		FieldsData: []*schemapb.FieldData{
			{FieldId: 102, Type: schemapb.DataType_SparseFloatVector, Field: &schemapb.FieldData_Vectors{
				Vectors: &schemapb.VectorField{Data: &schemapb.VectorField_SparseFloatVector{
					SparseFloatVector: &schemapb.SparseFloatArray{Contents: [][]byte{typeutil.CreateAndSortSparseFloatRow(map[uint32]float32{7: 2})}},
				}},
			}},
		},
	}).MustBuildMutable().WithTimeTick(tick).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(int64(tick)))
}

func replicaSealTestFlush(id int64, tick uint64) message.ImmutableMessage {
	return message.NewFlushMessageBuilderV2().WithVChannel("v1").
		WithHeader(&message.FlushMessageHeader{CollectionId: 1, PartitionId: 10, SegmentId: id}).
		WithBody(&message.FlushMessageBody{}).MustBuildMutable().WithTimeTick(tick).
		WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(int64(tick)))
}

func TestReplicaReadySyncsMissingSealOnDemand(t *testing.T) {
	for _, tc := range []struct {
		name        string
		required    int64
		writerRetry bool
	}{
		{name: "zero required version"},
		{name: "already covered required version", required: 1},
		{name: "writer retries catalog IO", writerRetry: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			paramtable.Init()
			params := paramtable.Get()
			lazy := &params.QueryViewCfg.IDFLazyLoadSealedStats
			prev := lazy.GetValue()
			require.NoError(t, params.Save(lazy.Key, "false"))
			t.Cleanup(func() { require.NoError(t, params.Save(lazy.Key, prev)) })
			ctx := t.Context()
			const id int64 = 100
			channel := restoreSchemaTestMeta()
			schema := channel.CollectionInfo.Schemas[1].Schema
			schema.Fields = []*schemapb.FieldSchema{
				{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar},
				{FieldID: 102, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector},
			}
			schema.Functions = []*schemapb.FunctionSchema{
				{Type: schemapb.FunctionType_BM25, InputFieldIds: []int64{101}, OutputFieldIds: []int64{102}},
			}
			catalog := &replicaSealTestCatalog{channel: channel}
			catalog.assignments.Store([]*streamingpb.SegmentAssignmentMeta(nil))
			if tc.writerRetry {
				catalog.scanError = func(read int64) error {
					if read == 1 {
						return merr.WrapErrIoFailedReason("failed to iterate segment assignments", "transient scan failure")
					}
					return nil
				}
			}
			cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
			resource.InitForTest(t, resource.OptStreamingNodeCatalog(catalog), resource.OptChunkManager(cm))
			stats := storage.NewBM25Stats()
			stats.Append(map[uint32]float32{7: 6})
			serialized, err := stats.Serialize()
			require.NoError(t, err)
			path := cm.RootPath() + "/sealed"
			require.NoError(t, cm.Write(ctx, path, serialized))
			provider := idf.NewProvider(replicaSealBM25Client{sealed: &datapb.StreamingNodeBM25Resource{
				SegmentId: id, PartitionId: 10, StorageVersion: storage.StorageV2,
				Bm25Binlogs: []*datapb.FieldBinlog{{FieldID: 102, Binlogs: []*datapb.Binlog{{LogPath: path}}}},
			}}, idf.WithChunkManager(cm))
			module, err := provider.NewRuntime()
			require.NoError(t, err)
			bm25 := &replicaSealIDF{Runtime: module.(*idf.Runtime), delayed: make(chan error, 1)}
			scheduler := nodescheduler.New(1)
			defer scheduler.Close()
			buffer := replica.NewBuffer(30)
			q := NewReplicaQueries(ctx, "p", buffer, 30)
			defer q.Close()
			if tc.writerRetry {
				// The writer can snapshot the channel from memory, but has no
				// assignment for the retained runtime's segment.
				writer := newReplicaWriter(t, q, channel, 30, nil)
				defer q.BindWriter(writer)()
				q.SetWriter(true)
			}
			var captures atomic.Int32
			mgr := queryresource.NewManager(queryresource.Config{
				Dispatcher: q.dispatch, Scheduler: scheduler, RetryFailedPreparation: q.RetryFailedPreparation,
				Builders: []queryresource.QueryRuntimeModuleBuilder{bm25}, LoadInfoProvider: replicaSealLoadInfo{},
				CaptureView: func(ctx context.Context, meta *viewpb.QueryViewMeta, install func(walview.VChannelWALView)) error {
					captures.Add(1)
					return q.captureView(ctx, meta, captureMetadata, install)
				},
			})
			q.active.Insert("v1", &queryChannel{resources: mgr, refs: make(map[qviews.QueryViewKey]*snview.AcquireResource)})
			acquire := func(version int64) chan bool {
				meta := &viewpb.QueryViewMeta{
					CollectionId: 1, ReplicaId: 1, Vchannel: "v1", SchemaVersion: 1, RequiredStreamingVersion: tc.required,
					Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: version}},
				}
				key := qviews.QueryViewKey{ShardID: qviews.NewShardIDFromQVMeta(meta), QueryViewVersion: qviews.FromProtoQueryViewVersion(meta.Version)}
				ready := make(chan bool, 1)
				q.Acquire(snview.AcquireResource{Key: key, Meta: meta, OnReady: func() { ready <- true }, OnUnrecoverable: func() { ready <- false }})
				return ready
			}
			assertOneContribution := func(version int64, avg float64) {
				t.Helper()
				binding, ok := bm25.bindings.Load(version)
				require.True(t, ok)
				oracle := binding.(interface {
					BuildIDFBatch(context.Context, []queryresource.IDFRequest) ([]queryresource.IDFResult, error)
				})
				tf := typeutil.CreateAndSortSparseFloatRow(map[uint32]float32{7: 1})
				results, err := oracle.BuildIDFBatch(ctx, []queryresource.IDFRequest{{FieldID: 102, TFs: &schemapb.SparseFloatArray{Contents: [][]byte{tf}}}})
				require.NoError(t, err)
				require.Len(t, results, 1)
				require.Equal(t, avg, results[0].Avgdl)
				require.Equal(t, [][]byte{stats.BuildIDF(tf)}, results[0].Vectors, "exactly one matching BM25 row")
			}
			expectReplicaAdmission(t, acquire(1), true)
			batch := []message.ImmutableMessage{replicaSealTestInsert(t, id, 35), replicaSealTestFlush(id, 40)}
			buffer.Observe(batch, 40)
			q.Observe(batch, 40)
			sealedAssignments := []*streamingpb.SegmentAssignmentMeta{
				{
					Vchannel: "v1", CollectionId: 1, PartitionId: 10, SegmentId: id, CheckpointTimeTick: 40,
					State: streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_TOMBSTONED, SealedAtDataVersion: &viewpb.DataVersion{StreamingVersion: 3},
				},
			}
			if tc.writerRetry {
				require.Zero(t, catalog.reads.Load(), "writer metadata captures should use memory")
				catalog.assignments.Store(sealedAssignments)
			}
			ready := acquire(2)
			select {
			case err := <-bm25.delayed:
				require.True(t, errors.Is(err, nodescheduler.ErrDelay), "%v", err)
				if tc.writerRetry {
					require.ErrorIs(t, err, merr.ErrIoFailed)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("view did not delay for the missing seal")
			}
			if !tc.writerRetry {
				require.Empty(t, ready)
				catalog.assignments.Store(sealedAssignments)
			}
			expectReplicaAdmission(t, ready, true)
			if tc.writerRetry {
				require.EqualValues(t, 2, catalog.reads.Load(), "exactly one failed scan and one retry")
			}
			assertOneContribution(2, 2)
			expectReplicaAdmission(t, acquire(3), true)
			assertOneContribution(3, 6)
			require.EqualValues(t, 1, captures.Load(), "Ready must reuse the runtime")
		})
	}
}

func TestReplicaSyncSegmentSealsRespectsWALAndAssignmentCoverage(t *testing.T) {
	ctx := t.Context()
	catalog := &replicaSealTestCatalog{channel: restoreSchemaTestMeta()}
	catalog.assignments.Store([]*streamingpb.SegmentAssignmentMeta(nil))
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(catalog))
	q := NewReplicaQueries(ctx, "p", replica.NewBuffer(30), 30)
	defer q.Close()
	var view walview.VChannelWALView
	require.NoError(t, q.captureView(ctx, &viewpb.QueryViewMeta{
		CollectionId: 1, Vchannel: "v1", SchemaVersion: 1, RequiredStreamingVersion: 1,
		Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 1}},
	}, captureMetadata, func(v walview.VChannelWALView) { view = v }))
	future := &streamingpb.SegmentAssignmentMeta{
		Vchannel: "v1", SegmentId: 100, CheckpointTimeTick: 40, SealedAtDataVersion: &viewpb.DataVersion{StreamingVersion: 3},
	}
	catalog.assignments.Store([]*streamingpb.SegmentAssignmentMeta{future})
	var seals []walview.SegmentSealedEvent
	enqueue := func(e walview.VChannelResourceEvent) bool {
		seals = append(seals, *e.SegmentSealed)
		return true
	}
	ids := []int64{100}
	q.Observe([]message.ImmutableMessage{replicaSealTestInsert(t, 100, 35)}, 35)
	require.NoError(t, view.EnqueueSegmentSeals(ctx, ids, enqueue))
	require.Empty(t, seals, "seal cannot overtake the WAL flush")
	q.Observe([]message.ImmutableMessage{replicaSealTestFlush(100, 40)}, 40)
	require.NoError(t, view.EnqueueSegmentSeals(ctx, ids, enqueue))
	require.Equal(t, []walview.SegmentSealedEvent{
		{SegmentID: 100, VChannel: "v1", SealedAtDataVersion: qviews.DataVersion{StreamingVersion: 3}},
	}, seals)

	lower := &streamingpb.SegmentAssignmentMeta{
		Vchannel: "v1", SegmentId: 101, CheckpointTimeTick: 35, SealedAtDataVersion: &viewpb.DataVersion{StreamingVersion: 2},
	}
	catalog.assignments.Store([]*streamingpb.SegmentAssignmentMeta{future, lower})
	require.NoError(t, view.SyncShardAssignments(ctx, 2, enqueue))
	require.Len(t, seals, 2)
	require.EqualValues(t, 101, seals[1].SegmentID, "learning a future seal cannot hide a lower assignment")
}

func TestReplicaSealSyncPreservesNonIOErrors(t *testing.T) {
	for _, err := range []error{
		context.Canceled,
		context.DeadlineExceeded,
		merr.WrapErrIoFailedErr(context.DeadlineExceeded, "scan interrupted"),
		merr.WrapErrDataIntegrityMsg("invalid segment assignment"),
	} {
		t.Run(err.Error(), func(t *testing.T) {
			catalog := &replicaSealTestCatalog{scanError: func(int64) error { return err }}
			resource.InitForTest(t, resource.OptStreamingNodeCatalog(catalog))
			q := NewReplicaQueries(t.Context(), "p", replica.NewBuffer(30), 30)
			defer q.Close()
			got := q.syncSegmentSeals(t.Context(), "v1", []int64{100}, nil)
			require.Equal(t, err, got)
			require.False(t, errors.Is(got, nodescheduler.ErrDelay))
		})
	}
}

func TestDemotionCancelsAssignmentFence(t *testing.T) {
	q := NewReplicaQueries(t.Context(), "p", replica.NewBuffer(10), 10)
	defer q.Close()
	bind := func() (*VChannelRecoveryModule, func()) {
		m, err := NewPChannelRecoveryManager(PChannelManagerConfig{PChannel: "p", VChannelMetas: map[string]*streamingpb.VChannelMeta{"v1": restoreSchemaTestMeta()}})
		require.NoError(t, err)
		t.Cleanup(m.Close)
		return m.Module("v1"), q.BindWriter(m)
	}
	mod, detach := bind()
	mod.segments = map[int64]*segment.SegmentView{1: new(segment.SegmentView)}
	entered := make(chan struct{}, 4)
	blocked := make(chan struct{})
	defer mockey.Mock((*segment.SegmentView).PublicationWait).To(func(_ *segment.SegmentView, _ int64) (<-chan struct{}, error) {
		entered <- struct{}{}
		return blocked, nil
	}).Build().UnPatch()
	ctx := t.Context()
	meta := &viewpb.QueryViewMeta{Vchannel: "v1", RequiredStreamingVersion: 8}
	check := q.newAssignmentCheck(meta)
	require.ErrorIs(t, check(ctx), nodescheduler.ErrDelay)
	<-entered
	done := make(chan error, 1)
	go func() { done <- q.WaitForAssignments(ctx, "v1", 8) }()
	<-entered
	detach()
	require.ErrorIs(t, <-done, context.Canceled)
	require.NoError(t, check(ctx)) // Follower preparation can resume.
	require.NoError(t, q.WaitForAssignments(ctx, "v1", 8))
	require.Zero(t, mod.confirmedQueryStreamingVersion)
	next, detachNext := bind()
	defer detachNext()
	require.NoError(t, check(ctx)) // The new writer has no outstanding commits.
	require.EqualValues(t, 8, next.confirmedQueryStreamingVersion)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, check(canceled), context.Canceled)
	meta.Vchannel = "retired"
	require.NoError(t, q.newAssignmentCheck(meta)(ctx))
	require.NoError(t, q.WaitForAssignments(ctx, meta.Vchannel, 8))
	meta.RequiredStreamingVersion = 0
	require.Nil(t, q.newAssignmentCheck(meta))
	require.NoError(t, q.WaitForAssignments(ctx, "v1", 0))
}

func TestAssignmentFencePermanentFailure(t *testing.T) {
	for _, order := range []string{"reject before wait", "reject after wait"} {
		t.Run(order, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			q := NewReplicaQueries(ctx, "p", replica.NewBuffer(10), 10)
			defer q.Close()
			m, err := NewPChannelRecoveryManager(PChannelManagerConfig{PChannel: "p", VChannelMetas: map[string]*streamingpb.VChannelMeta{"v1": restoreSchemaTestMeta()}})
			require.NoError(t, err)
			defer m.Close()
			detach := q.BindWriter(m)
			defer detach()
			mod := m.Module("v1")
			mod.segments = map[int64]*segment.SegmentView{1: new(segment.SegmentView)}
			rejected := retry.Unrecoverable(merr.ErrServiceInternal)
			wait := make(chan struct{})
			registered := make(chan struct{}, 2)
			defer mockey.Mock((*segment.SegmentView).PublicationWait).To(func(*segment.SegmentView, int64) (<-chan struct{}, error) {
				select {
				case <-wait:
					return nil, rejected
				default:
					registered <- struct{}{}
					return wait, nil
				}
			}).Build().UnPatch()
			check := q.newAssignmentCheck(&viewpb.QueryViewMeta{Vchannel: "v1", RequiredStreamingVersion: 8})
			if order == "reject before wait" {
				close(wait)
			}
			done := make(chan error, 1)
			go func() { done <- q.WaitForAssignments(ctx, "v1", 8) }()
			if order == "reject after wait" {
				require.ErrorIs(t, check(ctx), nodescheduler.ErrDelay)
				for range 2 {
					select {
					case <-registered:
					case <-ctx.Done():
						t.Fatal("missing publication waiter")
					}
				}
				close(wait)
			}
			require.ErrorIs(t, <-done, rejected)
			require.ErrorIs(t, check(ctx), rejected)
			require.ErrorIs(t, check(ctx), rejected, "a second scheduler poll must retain the failure")
			require.Zero(t, mod.confirmedQueryStreamingVersion)
		})
	}
}

func TestQueryViewYieldsWorkerForSegmentPublication(t *testing.T) {
	scheduler := nodescheduler.New(1)
	defer scheduler.Close()
	q := NewReplicaQueries(t.Context(), "p", replica.NewBuffer(30), 30)
	defer q.Close()
	lifecycle := segment.NewSegmentLifecycleWriter(nil, 1)
	defer mockey.Mock(mockey.GetMethod(lifecycle, "CommitL1SegmentWithTransformStart")).To(func(_ context.Context, meta *streamingpb.SegmentAssignmentMeta, _ uint64) (*viewpb.DataVersion, error) {
		return &viewpb.DataVersion{StreamingVersion: meta.SegmentId}, nil
	}).Build().UnPatch()
	m, err := NewPChannelRecoveryManager(PChannelManagerConfig{
		PChannel: "p", VChannelMetas: map[string]*streamingpb.VChannelMeta{"v1": restoreSchemaTestMeta()},
		QueryRetention: q, SegmentLifecycle: lifecycle, Runtime: moduleapi.Runtime{Scheduler: scheduler},
	})
	require.NoError(t, err)
	defer m.Close()
	detach := q.BindWriter(m)
	defer detach()
	mod := m.Module("v1")
	addClosing := func(id int64) *segment.SegmentView {
		s := segment.NewSegmentViewFromMetaWithConfig(&streamingpb.SegmentAssignmentMeta{
			Vchannel: "v1", CollectionId: 1, PartitionId: 10, SegmentId: id, CheckpointTimeTick: 10,
			State: streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_FLUSHED,
		}, nil, mod.segmentViewConfig())
		mod.mu.Lock()
		mod.segments[id] = s
		mod.mu.Unlock()
		return s
	}
	catalog := sncatalog.NewCataLog(nil)
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(catalog))
	defer mockey.Mock(mockey.GetMethod(catalog, "ListVChannel")).Return([]*streamingpb.VChannelMeta{restoreSchemaTestMeta()}, nil).Build().UnPatch()
	var published atomic.Value
	published.Store([]*streamingpb.SegmentAssignmentMeta(nil))
	defer mockey.Mock(mockey.GetMethod(catalog, "ListSegmentAssignment")).To(func(context.Context, string) ([]*streamingpb.SegmentAssignmentMeta, error) {
		return published.Load().([]*streamingpb.SegmentAssignmentMeta), nil
	}).Build().UnPatch()
	var captures atomic.Int32
	defer mockey.Mock(walsummary.ReadSnapshot).To(func(context.Context, *walsummary.Store, int64) (*walsummary.Snapshot, error) {
		captures.Add(1)
		return &walsummary.Snapshot{}, nil
	}).Build().UnPatch()
	delayed := make(chan int64, 1)
	manager := queryresource.NewManager(queryresource.Config{
		Scheduler: scheduler, Dispatcher: q.dispatch, Builders: []queryresource.QueryRuntimeModuleBuilder{nil},
		NewAssignmentCheck: func(meta *viewpb.QueryViewMeta) func(context.Context) error {
			check := q.newAssignmentCheck(meta)
			return func(ctx context.Context) error {
				err := check(ctx)
				if err == nodescheduler.ErrDelay {
					select {
					case delayed <- meta.RequiredStreamingVersion:
					default:
					}
				}
				return err
			}
		},
		CaptureView: q.capture,
	})
	defer manager.Close()
	first := addClosing(1)
	for version := int64(1); version <= 2; version++ {
		meta := &viewpb.QueryViewMeta{Vchannel: "v1", CollectionId: 1, SchemaVersion: 1, RequiredStreamingVersion: version, Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: version}}}
		key := qviews.QueryViewKey{ShardID: qviews.NewShardIDFromQVMeta(meta), QueryViewVersion: qviews.FromProtoQueryViewVersion(meta.Version)}
		ready := make(chan bool, 1)
		manager.AcquireLocked(snview.AcquireResource{Key: key, Meta: meta, OnReady: func() { ready <- true }}, nil)
		require.Eventually(t, func() bool {
			select {
			case waiting := <-delayed:
				return waiting == version
			default:
				return false
			}
		}, 5*time.Second, time.Millisecond)
		require.EqualValues(t, version-1, captures.Load())
		// This later flush must only gate the next registration.
		next := addClosing(version + 1)
		first.ResumePendingRecovery()
		require.Eventually(t, func() bool {
			snapshots := mod.ConsumeDirtySnapshots()
			for _, snapshot := range snapshots {
				published.Store(append(published.Load().([]*streamingpb.SegmentAssignmentMeta), snapshot.Payload().(*streamingpb.SegmentAssignmentMeta)))
				snapshot.MarkPersisted()
			}
			return len(snapshots) > 0
		}, 5*time.Second, time.Millisecond)
		expectReplicaAdmission(t, ready, true)
		require.EqualValues(t, 1, captures.Load(), "Ready must reuse the built runtime")
		first = next
	}
}

func TestReplicaSnapshotKeepsUnpublishedFlush(t *testing.T) {
	meta := &viewpb.QueryViewMeta{CollectionId: 1, Vchannel: "v1", SchemaVersion: 1, Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 10}}}
	segments := map[int64]*streamingpb.SegmentAssignmentMeta{
		1: {PartitionId: 10, SegmentId: 1, State: streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_FLUSHED},
		2: {PartitionId: 10, SegmentId: 2, State: streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_TOMBSTONED},
		3: {PartitionId: 10, SegmentId: 3, SealedAtDataVersion: &viewpb.DataVersion{StreamingVersion: 8}},
		4: {PartitionId: 10, SegmentId: 4, SealedAtDataVersion: &viewpb.DataVersion{StreamingVersion: 11}},
		5: {PartitionId: 99, SegmentId: 5},
	}
	vc := NewVChannelViewFromMeta(restoreSchemaTestMeta())
	view, err := buildReplicaView(t.Context(), meta, vc, segments, nil, 40)
	require.NoError(t, err)
	var growing []int64
	for _, s := range view.SegmentSnapshot.Segments {
		growing = append(growing, s.SegmentID)
	}
	require.ElementsMatch(t, []int64{1, 4}, growing)
	require.Len(t, view.SegmentSnapshot.FlushedSegments, 1)
	require.EqualValues(t, 3, view.SegmentSnapshot.FlushedSegments[0].SegmentID)
	meta.SchemaVersion = 999
	_, err = buildReplicaView(t.Context(), meta, vc, segments, nil, 40)
	require.Error(t, err)
}

func TestFailedCatalogReadLeavesAssignmentPrefixUnchanged(t *testing.T) {
	catalog := sncatalog.NewCataLog(nil)
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(catalog))
	q := NewReplicaQueries(t.Context(), "p", replica.NewBuffer(10), 10)
	defer q.Close()
	meta := &viewpb.QueryViewMeta{CollectionId: 1, Vchannel: "v1", RequiredStreamingVersion: 8}
	fail := mockey.Mock(mockey.GetMethod(catalog, "ListVChannel")).Return(nil, io.ErrUnexpectedEOF).Build()
	require.ErrorIs(t, q.capture(t.Context(), meta, nil), io.ErrUnexpectedEOF)
	fail.UnPatch()
	defer mockey.Mock(mockey.GetMethod(catalog, "ListVChannel")).Return(nil, nil).Build().UnPatch()
	defer mockey.Mock(mockey.GetMethod(catalog, "ListSegmentAssignment")).Return(nil, io.ErrUnexpectedEOF).Build().UnPatch()
	require.ErrorIs(t, q.capture(t.Context(), meta, nil), io.ErrUnexpectedEOF)
	var covered atomic.Int64
	require.ErrorIs(t, q.syncAssignments(t.Context(), "v1", &covered, 8, nil), io.ErrUnexpectedEOF)
	require.Zero(t, covered.Load())
}

func TestPinnedReplicaTailRetainsSegmentTombstone(t *testing.T) {
	buffer := replica.NewBuffer(90)
	defer buffer.Close()
	cursor, _, err := buffer.Pin(false)
	require.NoError(t, err)
	defer cursor.Close()
	create := message.NewCreateSegmentMessageBuilderV2().WithVChannel("v1").
		WithHeader(&message.CreateSegmentMessageHeader{CollectionId: 1, PartitionId: 10, SegmentId: 101, SchemaVersion: 1}).
		WithBody(&message.CreateSegmentMessageBody{}).MustBuildMutable().WithTimeTick(100).IntoImmutableMessage(walimplstest.NewTestMessageID(100))
	buffer.Observe([]message.ImmutableMessage{create}, 150)
	buffer.Truncate(150)
	vc := restoreSchemaTestMeta()
	version := &viewpb.DataVersion{StreamingVersion: 11}
	vc.SegmentDataVersionSummary = version
	segment := &streamingpb.SegmentAssignmentMeta{CollectionId: 1, Vchannel: "v1", PartitionId: 10, SegmentId: 101, CheckpointTimeTick: 120, SchemaVersion: 1, SealedAtDataVersion: version, State: streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_TOMBSTONED}
	assignments := map[int64]*streamingpb.SegmentAssignmentMeta{101: segment}
	manager, err := NewPChannelRecoveryManager(PChannelManagerConfig{PChannel: "p", VChannelMetas: map[string]*streamingpb.VChannelMeta{"v1": vc}, Segments: assignments})
	require.NoError(t, err)
	defer manager.Close()
	floor, _ := buffer.Floor()
	cleanup := moduleapi.CleanupContext{PhysicalTimeTick: 150, Replicated: true, ReplayFloor: floor}
	for _, snap := range manager.ConsumeCleanupSnapshots(cleanup) {
		require.NotEqual(t, moduleapi.ModuleNameSegment, snap.ModuleName())
	}
	tail, err := cursor.Window(t.Context(), 150, "")
	require.NoError(t, err)
	require.Len(t, tail, 1)
	query := &viewpb.QueryViewMeta{CollectionId: 1, Vchannel: "v1", SchemaVersion: 1, Version: &viewpb.QueryViewVersion{DataVersion: version}}
	check := func(tail []message.ImmutableMessage) {
		t.Helper()
		view, err := buildReplicaView(t.Context(), query, NewVChannelViewFromMeta(vc), assignments, tail, 150)
		require.NoError(t, err)
		for _, s := range view.SegmentSnapshot.Segments {
			require.NotNil(t, s.SealedAtDataVersion, "replayed Create must not revive sealed segment 101")
		}
	}
	check(tail)
	cursor.Close()
	cleanup.ReplayFloor, _ = buffer.Floor()
	require.EqualValues(t, 150, cleanup.ReplayFloor)
	deleted := false
	for _, snap := range manager.ConsumeCleanupSnapshots(cleanup) {
		if snap.ModuleName() == moduleapi.ModuleNameSegment {
			require.Equal(t, moduleapi.SnapshotOpDelete, snap.Op())
			snap.MarkPersisted()
			deleted = true
		}
	}
	require.True(t, deleted)
	delete(assignments, 101)
	next, _, err := buffer.Pin(false)
	require.NoError(t, err)
	defer next.Close()
	tail, err = next.Window(t.Context(), 150, "")
	require.NoError(t, err)
	require.Empty(t, tail)
	check(tail)
}

type segmentCleanupObserver func()

func (notify segmentCleanupObserver) NotifyModuleUpdated(name moduleapi.ModuleName) {
	if name == moduleapi.ModuleNameSegment {
		notify()
	}
}

func TestReplicaSealRetentionDuringCaptureAndRuntimeReuse(t *testing.T) {
	for _, tc := range []struct {
		name     string
		inFlight bool
		target   int64
	}{
		{"reused runtime", false, 11}, {"in-flight capture", true, 11}, {"skipped versions", false, 13},
	} {
		t.Run(tc.name, func(t *testing.T) {
			catalog := sncatalog.NewCataLog(nil)
			cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
			resource.InitForTest(t, resource.OptStreamingNodeCatalog(catalog), resource.OptChunkManager(cm))
			vc := restoreSchemaTestMeta()
			growing := &streamingpb.SegmentAssignmentMeta{Vchannel: "v1", CollectionId: 1, PartitionId: 10, SegmentId: 100, CheckpointTimeTick: 30, State: streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING}
			sealed := proto.CloneOf(growing)
			sealed.State = streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_TOMBSTONED
			sealed.SealedAtDataVersion = &viewpb.DataVersion{StreamingVersion: 11}
			defer mockey.Mock(mockey.GetMethod(catalog, "ListVChannel")).Return([]*streamingpb.VChannelMeta{vc}, nil).Build().UnPatch()
			gate, cancel := context.WithCancel(t.Context())
			syncStarted := make(chan struct{}, 1)
			defer mockey.Mock(mockey.GetMethod(catalog, "ListSegmentAssignment")).Return([]*streamingpb.SegmentAssignmentMeta{growing}, nil).Build().UnPatch()
			q := NewReplicaQueries(t.Context(), "p", replica.NewBuffer(30), 30)
			defer q.Close()
			defer cancel()
			captured := make(chan struct{})
			installGate, installNow := context.WithCancel(t.Context())
			defer installNow()
			mgr := queryresource.NewManager(queryresource.Config{
				Dispatcher: q.dispatch, Scheduler: nodescheduler.Get(),
				Builders: []queryresource.QueryRuntimeModuleBuilder{nil},
				CaptureView: func(ctx context.Context, meta *viewpb.QueryViewMeta, install func(walview.VChannelWALView)) error {
					return q.capture(ctx, meta, func(v walview.VChannelWALView) {
						close(captured)
						if tc.inFlight {
							select {
							case <-installGate.Done():
							case <-ctx.Done():
								return
							}
						}
						// The writer now supplies seals from memory. Pause synchronization
						// at the runtime boundary to exercise the same retention window.
						syncAssignments := v.SyncShardAssignments
						v.SyncShardAssignments = func(ctx context.Context, required int64, enqueue func(walview.VChannelResourceEvent) bool) error {
							if required > 10 {
								select {
								case syncStarted <- struct{}{}:
								default:
								}
								select {
								case <-ctx.Done():
									return ctx.Err()
								case <-gate.Done():
								}
							}
							return syncAssignments(ctx, required, enqueue)
						}
						install(v)
					})
				},
			})
			q.active.Insert("v1", &queryChannel{resources: mgr, refs: make(map[qviews.QueryViewKey]*snview.AcquireResource)})
			var notifiedVersion atomic.Int64
			onCleanup := segmentCleanupObserver(func() {
				floor, _ := q.OldestDataVersion("v1")
				notifiedVersion.Store(floor.StreamingVersion)
			})
			writer, err := NewPChannelRecoveryManager(PChannelManagerConfig{
				PChannel: "p", QueryRetention: q, Runtime: moduleapi.Runtime{Notifier: onCleanup},
				VChannelMetas: map[string]*streamingpb.VChannelMeta{"v1": vc},
				Segments:      map[int64]*streamingpb.SegmentAssignmentMeta{100: sealed},
			})
			require.NoError(t, err)
			defer writer.Close()
			detach := q.BindWriter(writer)
			defer detach()
			acquire := func(ver int64) (qviews.QueryViewKey, chan bool) {
				meta := &viewpb.QueryViewMeta{Vchannel: "v1", CollectionId: 1, ReplicaId: 1, SchemaVersion: 1, RequiredStreamingVersion: ver, Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: ver}}}
				key := qviews.QueryViewKey{ShardID: qviews.NewShardIDFromQVMeta(meta), QueryViewVersion: qviews.FromProtoQueryViewVersion(meta.Version)}
				result := make(chan bool, 1)
				q.Acquire(snview.AcquireResource{Key: key, Meta: meta, OnReady: func() { result <- true }, OnUnrecoverable: func() { result <- false }})
				return key, result
			}
			old, ready := acquire(10)
			select {
			case <-captured:
			case <-time.After(5 * time.Second):
				t.Fatal("capture did not reach install")
			}
			if !tc.inFlight {
				expectReplicaAdmission(t, ready, true)
			}
			_, next := acquire(tc.target)
			q.Release(snview.ReleaseResource{Key: old})
			cleanup := moduleapi.CleanupContext{PhysicalTimeTick: 50}
			assertHeld := func() {
				t.Helper()
				floor, ok := q.OldestDataVersion("v1")
				require.True(t, ok)
				require.Equal(t, qviews.DataVersion{}, floor)
				require.Empty(t, writer.ConsumeCleanupSnapshots(cleanup))
				require.Zero(t, writer.Module("v1").vchannelView.SegmentDataVersionSummary())
			}
			assertHeld()
			installNow()
			select {
			case <-syncStarted:
			case <-time.After(5 * time.Second):
				t.Fatal("runtime did not synchronize assignments")
			}
			assertHeld()
			cancel()
			expectReplicaAdmission(t, next, true)
			require.Equal(t, tc.target, notifiedVersion.Load(), "Ready must wake cleanup with the prepared watermark")
			covered, ok := q.OldestDataVersion("v1")
			require.True(t, ok)
			require.Equal(t, tc.target, covered.StreamingVersion)
			require.Empty(t, writer.ConsumeCleanupSnapshots(cleanup))
			require.EqualValues(t, 11, writer.Module("v1").vchannelView.SegmentDataVersionSummary().StreamingVersion)
			for _, snap := range writer.ConsumeDirtySnapshots() {
				snap.MarkPersisted()
			}
			deletes := writer.ConsumeCleanupSnapshots(cleanup)
			require.Len(t, deletes, 1)
			require.Equal(t, moduleapi.SnapshotOpDelete, deletes[0].Op())
			require.EqualValues(t, 100, deletes[0].Key().SegmentID)
		})
	}
}

type blockingRangeReader struct {
	entered chan uint64
	release chan struct{}
}

func (r *blockingRangeReader) ReadRange(ctx context.Context, _ message.MessageID, _, through uint64, _ string) ([]message.ImmutableMessage, error) {
	r.entered <- through
	select {
	case <-r.release:
		return nil, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestReplicaCaptureColdReadDoesNotBlockObserve(t *testing.T) {
	catalog := sncatalog.NewCataLog(nil)
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(catalog))
	defer mockey.Mock(mockey.GetMethod(catalog, "ListVChannel")).Return([]*streamingpb.VChannelMeta{restoreSchemaTestMeta()}, nil).Build().UnPatch()
	defer mockey.Mock(mockey.GetMethod(catalog, "ListSegmentAssignment")).Return([]*streamingpb.SegmentAssignmentMeta{{Vchannel: "v1", SegmentId: 1, CollectionId: 1, PartitionId: 10, CheckpointTimeTick: 30, State: streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING}}, nil).Build().UnPatch()
	defer mockey.Mock(walsummary.ReadSnapshot).Return(&walsummary.Snapshot{}, nil).Build().UnPatch()

	reader := &blockingRangeReader{entered: make(chan uint64, 4), release: make(chan struct{})}
	b := replica.NewBuffer(30,
		replica.WithCheckpointID(walimplstest.NewTestMessageID(30)),
		replica.WithRangeReader(reader),
		replica.WithL1MaxBytes(0),
	)
	defer b.Close()
	tickMsg := func(tt uint64) message.ImmutableMessage {
		return message.NewMutableMessageBeforeAppend(nil, map[string]string{}).WithTimeTick(tt).IntoImmutableMessage(walimplstest.NewTestMessageID(int64(tt)))
	}
	// Advance through=40 with L1MaxBytes=0 so (30, 40] is evicted and triggers L3 ReadRange.
	b.Observe([]message.ImmutableMessage{tickMsg(40)}, 40)
	q := NewReplicaQueries(t.Context(), "p", b, 40)
	defer q.Close()

	meta := &viewpb.QueryViewMeta{Vchannel: "v1", CollectionId: 1, SchemaVersion: 1, Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 1}}}
	var captured walview.VChannelWALView
	done := make(chan error, 1)
	go func() {
		done <- q.capture(t.Context(), meta, func(v walview.VChannelWALView) { captured = v })
	}()

	require.EqualValues(t, 40, <-reader.entered)
	// While capture is blocked in the initial cold ReadRange, Observe must proceed immediately.
	b.Observe([]message.ImmutableMessage{tickMsg(50)}, 50)
	observed50 := make(chan struct{})
	go func() {
		q.Observe(nil, 50)
		close(observed50)
	}()
	select {
	case <-observed50:
	case <-time.After(time.Second):
		close(reader.release)
		t.Fatal("Observe blocked while capture was running initial cold ReadRange")
	}

	// Release the initial cold read; because L1MaxBytes=0 spilled (40, 50] too,
	// the delta catch-up must ALSO run unlocked without blocking Observe.
	reader.release <- struct{}{}
	require.EqualValues(t, 50, <-reader.entered)
	b.Observe([]message.ImmutableMessage{tickMsg(60)}, 60)
	observed60 := make(chan struct{})
	go func() {
		q.Observe(nil, 60)
		close(observed60)
	}()
	select {
	case <-observed60:
	case <-time.After(time.Second):
		close(reader.release)
		t.Fatal("Observe blocked while capture was running spilled delta ReadRange")
	}
	close(reader.release)
	require.NoError(t, <-done)
	require.EqualValues(t, 60, captured.BaseGrowingTimeTick)
}
