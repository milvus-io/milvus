package vchannel

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	sncatalog "github.com/milvus-io/milvus/internal/metastore/kv/streamingnode"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type replicaCaptureSource struct {
	vcs                           []*streamingpb.VChannelMeta
	segments                      []*streamingpb.SegmentAssignmentMeta
	read                          func(context.Context, string) error
	listVC, listSegments, summary *mockey.Mocker
}

func mockReplicaCaptureSource(t *testing.T) *replicaCaptureSource {
	t.Helper()
	paramtable.Init()
	catalog := sncatalog.NewCataLog(nil)
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(catalog))
	t.Cleanup(resource.Release)
	other := restoreSchemaTestMeta()
	other.Vchannel = "v2"
	s := &replicaCaptureSource{
		vcs:  []*streamingpb.VChannelMeta{restoreSchemaTestMeta(), other},
		read: func(context.Context, string) error { return nil },
	}
	s.listVC = mockey.Mock(mockey.GetMethod(catalog, "ListVChannel")).To(func(ctx context.Context, _ string) ([]*streamingpb.VChannelMeta, error) {
		return s.vcs, s.read(ctx, "channels")
	}).Build()
	t.Cleanup(func() { s.listVC.UnPatch() })
	s.listSegments = mockey.Mock(mockey.GetMethod(catalog, "ListSegmentAssignment")).To(func(ctx context.Context, _ string) ([]*streamingpb.SegmentAssignmentMeta, error) {
		return s.segments, s.read(ctx, "segments")
	}).Build()
	t.Cleanup(func() { s.listSegments.UnPatch() })
	s.summary = mockey.Mock(walsummary.ReadSnapshot).To(func(ctx context.Context, _ *walsummary.Store, _ int64) (*walsummary.Snapshot, error) {
		return &walsummary.Snapshot{}, s.read(ctx, "summary")
	}).Build()
	t.Cleanup(func() { s.summary.UnPatch() })
	return s
}

func replicaCaptureMeta(vc string, version int64) *viewpb.QueryViewMeta {
	return &viewpb.QueryViewMeta{
		CollectionId: 1, Vchannel: vc, SchemaVersion: 1,
		Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: version}},
	}
}

type replicaCaptureResult struct {
	view walview.VChannelWALView
	err  error
}

func startReplicaCapture(ctx context.Context, q *ReplicaQueries, vc string, version int64) <-chan replicaCaptureResult {
	return startScopedCapture(ctx, q, vc, version, captureGrowing)
}

func startScopedCapture(ctx context.Context, q *ReplicaQueries, vc string, version int64, scope captureScope) <-chan replicaCaptureResult {
	done := make(chan replicaCaptureResult, 1)
	go func() {
		var result replicaCaptureResult
		result.err = q.captureViewWithMode(ctx, replicaCaptureMeta(vc, version), scope, scope == captureGrowing, func(v walview.VChannelWALView) { result.view = v })
		done <- result
	}()
	return done
}

func TestReplicaMetadataCaptureBypassesBlockedSummary(t *testing.T) {
	withReplicaCaptureBatch(t, func(t *testing.T, q *ReplicaQueries, s *replicaCaptureSource, release func()) {
		s.segments = []*streamingpb.SegmentAssignmentMeta{{Vchannel: "v1", PartitionId: 10, SegmentId: 101}}
		done := startScopedCapture(t.Context(), q, "v1", 1, captureMetadata)
		synctest.Wait()
		require.Len(t, done, 1, "metadata must finish before Summary is released")
		got := <-done
		require.NoError(t, got.err)
		require.Nil(t, got.view.TransformLogStream)
		require.Len(t, got.view.SegmentSnapshot.Segments, 1)
		require.EqualValues(t, 101, got.view.SegmentSnapshot.Segments[0].SegmentID)
		require.Equal(t, 1, s.summary.Times())
		release()
	})
}

func TestReplicaCloseDrainsBothCaptureQueues(t *testing.T) {
	for _, first := range []string{"summary", "metadata"} {
		t.Run(first+" exits first", func(t *testing.T) {
			s := mockReplicaCaptureSource(t)
			synctest.Test(t, func(t *testing.T) {
				q := NewReplicaQueries(t.Context(), "p", replica.NewBuffer(30), 30)
				defer q.Close()
				block := func(stage string, readCtx *context.Context) func() {
					finish := make(chan struct{})
					s.read = func(ctx context.Context, current string) error {
						if current == stage {
							*readCtx = ctx
							<-ctx.Done()
							<-finish // Delay I/O cleanup independently of cancellation.
						}
						return ctx.Err()
					}
					return sync.OnceFunc(func() { close(finish) })
				}
				var summaryCtx, metadataCtx context.Context
				finishSummary := block("summary", &summaryCtx)
				defer finishSummary()
				growing := startReplicaCapture(t.Context(), q, "v1", 1)
				synctest.Wait()
				require.Equal(t, 1, s.summary.Times())

				finishMetadata := block("channels", &metadataCtx)
				defer finishMetadata()
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				metadata := startScopedCapture(ctx, q, "v2", 1, captureMetadata)
				synctest.Wait()
				require.Equal(t, 2, s.listVC.Times())
				cancel()
				synctest.Wait()
				require.ErrorIs(t, (<-metadata).err, context.Canceled)
				require.ErrorIs(t, metadataCtx.Err(), context.Canceled)
				require.NoError(t, summaryCtx.Err())
				require.Empty(t, growing)
				q.buffer.Observe(nil, 40)
				q.buffer.Truncate(40)
				closed := make(chan struct{})
				go func() {
					q.Close()
					close(closed)
				}()
				if first == "summary" {
					finishSummary()
				} else {
					finishMetadata()
				}
				synctest.Wait()
				select {
				case <-closed:
					t.Fatal("Close returned before both readers exited")
				default:
				}
				finishSummary()
				finishMetadata()
				<-closed
				require.ErrorIs(t, (<-growing).err, context.Canceled)
				floor, _ := q.buffer.Floor()
				require.EqualValues(t, 40, floor)
			})
		})
	}
}

// Stop the first read after both catalog scans. Wait until every late caller
// has blocked before releasing it, without depending on the queue internals.
func withReplicaCaptureBatch(t *testing.T, run func(*testing.T, *ReplicaQueries, *replicaCaptureSource, func())) {
	t.Helper()
	s := mockReplicaCaptureSource(t)
	synctest.Test(t, func(t *testing.T) {
		q := NewReplicaQueries(t.Context(), "p", replica.NewBuffer(30), 30)
		defer q.Close()
		gate := make(chan struct{})
		s.read = func(ctx context.Context, stage string) error {
			if stage == "summary" {
				select {
				case <-gate:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return nil
		}
		first := startReplicaCapture(t.Context(), q, "v1", 1)
		synctest.Wait()
		require.Equal(t, 1, s.summary.Times())
		run(t, q, s, func() {
			synctest.Wait()
			close(gate)
			synctest.Wait()
			result := <-first
			require.NoError(t, result.err)
			require.Empty(t, result.view.SegmentSnapshot.Segments)
		})
	})
}

func TestReplicaCaptureBatch(t *testing.T) {
	withReplicaCaptureBatch(t, func(t *testing.T, q *ReplicaQueries, s *replicaCaptureSource, release func()) {
		s.segments = []*streamingpb.SegmentAssignmentMeta{
			{Vchannel: "v1", PartitionId: 10, SegmentId: 101, SealedAtDataVersion: &viewpb.DataVersion{StreamingVersion: 3}},
			{Vchannel: "v2", PartitionId: 10, SegmentId: 102, CheckpointTimeTick: 40},
		}
		slow := startReplicaCapture(t.Context(), q, "v2", 1)
		a := startReplicaCapture(t.Context(), q, "v1", 1)
		b := startReplicaCapture(t.Context(), q, "v1", 2)
		sealed := startReplicaCapture(t.Context(), q, "v1", 3)
		release()

		require.Equal(t, 2, s.listVC.Times())
		require.Equal(t, 2, s.listSegments.Times())
		require.Equal(t, 2, s.summary.Times())
		require.Empty(t, slow)
		require.Len(t, a, 1, "v2's checkpoint must not stall v1")
		left, right, latest := <-a, <-b, <-sealed
		require.NoError(t, left.err)
		require.NoError(t, right.err)
		require.NoError(t, latest.err)
		require.Len(t, left.view.SegmentSnapshot.Segments, 1)
		require.Len(t, right.view.SegmentSnapshot.Segments, 1)
		require.Len(t, latest.view.SegmentSnapshot.FlushedSegments, 1)
		left.view.SegmentSnapshot.Segments[0].Assignment.SealedAtDataVersion.StreamingVersion = 9
		require.EqualValues(t, 3, right.view.SegmentSnapshot.Segments[0].Assignment.SealedAtDataVersion.StreamingVersion)
		require.NoError(t, left.view.TransformLogStream.Close())
		require.NoError(t, right.view.TransformLogStream.Error())

		q.buffer.Observe(nil, 40)
		q.buffer.Truncate(40)
		floor, _ := q.buffer.Floor()
		require.EqualValues(t, 30, floor)
		q.Observe(nil, 40)
		got := <-slow
		require.NoError(t, got.err)
		require.EqualValues(t, 40, got.view.BaseGrowingTimeTick)
		require.Len(t, got.view.SegmentSnapshot.Segments, 1)
		require.EqualValues(t, 102, got.view.SegmentSnapshot.Segments[0].SegmentID)
		floor, _ = q.buffer.Floor()
		require.EqualValues(t, 40, floor)
	})
}

func TestReplicaCaptureBatchRetry(t *testing.T) {
	for _, stage := range []string{"channels", "segments", "summary"} {
		t.Run(stage, func(t *testing.T) {
			withReplicaCaptureBatch(t, func(t *testing.T, q *ReplicaQueries, s *replicaCaptureSource, release func()) {
				s.read = func(_ context.Context, current string) error {
					if current == stage {
						return merr.ErrServiceUnavailable
					}
					return nil
				}
				a := startReplicaCapture(t.Context(), q, "v1", 1)
				b := startReplicaCapture(t.Context(), q, "v2", 1)
				release()
				for _, result := range []replicaCaptureResult{<-a, <-b} {
					require.ErrorIs(t, result.err, merr.ErrServiceUnavailable)
					require.Empty(t, result.view.VChannel)
				}
				s.read = func(context.Context, string) error { return nil }
				result := <-startReplicaCapture(t.Context(), q, "v1", 1)
				require.NoError(t, result.err)
				require.Equal(t, "v1", result.view.VChannel)
				require.Equal(t, 3, s.listVC.Times())
			})
		})
	}
}

func TestReplicaCaptureCancellation(t *testing.T) {
	for _, action := range []string{"complete", "cancel last", "close"} {
		t.Run(action, func(t *testing.T) {
			withReplicaCaptureBatch(t, func(t *testing.T, q *ReplicaQueries, s *replicaCaptureSource, release func()) {
				var readCtx context.Context
				finish := make(chan struct{})
				resume := sync.OnceFunc(func() { close(finish) })
				defer resume()
				s.read = func(ctx context.Context, stage string) error {
					if stage == "channels" {
						readCtx = ctx
						select {
						case <-finish:
						case <-ctx.Done():
							if action == "close" {
								<-finish // Simulate I/O cleanup after cancellation.
							}
						}
					}
					return ctx.Err()
				}
				ctxA, cancelA := context.WithCancel(t.Context())
				defer cancelA()
				ctxB, cancelB := context.WithCancel(t.Context())
				defer cancelB()
				a := startReplicaCapture(ctxA, q, "v1", 1)
				b := startReplicaCapture(ctxB, q, "v2", 1)
				release()
				q.buffer.Observe(nil, 40)
				q.buffer.Truncate(40)
				cancelA()
				synctest.Wait()
				require.Len(t, a, 1, "one caller can leave during shared I/O")
				require.ErrorIs(t, (<-a).err, context.Canceled)
				require.NotNil(t, readCtx)
				require.NoError(t, readCtx.Err())
				require.Empty(t, b)
				switch action {
				case "complete":
					resume()
					require.NoError(t, (<-b).err)
				case "cancel last":
					cancelB()
					require.ErrorIs(t, (<-b).err, context.Canceled)
				case "close":
					pending := startReplicaCapture(t.Context(), q, "v1", 2)
					synctest.Wait()
					closed := make(chan bool, 1)
					go func() {
						q.Close()
						closed <- true
					}()
					synctest.Wait()
					require.Empty(t, closed, "Close must drain the active reader")
					resume()
					<-closed
					require.ErrorIs(t, (<-b).err, context.Canceled)
					require.ErrorIs(t, (<-pending).err, context.Canceled)
				}
				synctest.Wait()
				require.ErrorIs(t, readCtx.Err(), context.Canceled)
				floor, _ := q.buffer.Floor()
				require.EqualValues(t, 40, floor)
			})
		})
	}
}

func TestReplicaCaptureUnpersistedSegmentBeforeSchemaCheckpoint(t *testing.T) {
	source := mockReplicaCaptureSource(t)
	// The DDL at 30 is durable. The assignment at 21 is still missing and
	// the only known live segment would otherwise suppress inserts through 40.
	known := replicaTestSegment(2, 10, 0)
	known.CheckpointTimeTick = 40
	source.segments = []*streamingpb.SegmentAssignmentMeta{known}
	create := message.NewCreateSegmentMessageBuilderV2().WithVChannel("v1").
		WithHeader(&message.CreateSegmentMessageHeader{CollectionId: 1, PartitionId: 10, SegmentId: 1, SchemaVersion: 1}).
		WithBody(&message.CreateSegmentMessageBody{}).MustBuildMutable().WithTimeTick(21).
		WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(21))
	rows := []message.ImmutableMessage{replicaInsert(22, 1), replicaInsert(29, 1), replicaTxn(t), replicaInsert(41, 1)}
	b := replica.NewBuffer(10)
	defer b.Close()
	b.Observe(append([]message.ImmutableMessage{create}, rows...), 41)
	q := NewReplicaQueries(t.Context(), "p", b, 41)
	defer q.Close()
	for _, scope := range []captureScope{captureMetadata, captureGrowing} {
		got := <-startScopedCapture(t.Context(), q, "v1", 1, scope)
		require.NoError(t, got.err)
		require.Len(t, got.view.SegmentSnapshot.Segments, 2)
		for _, seg := range got.view.SegmentSnapshot.Segments {
			if seg.SegmentID == 1 {
				require.Equal(t, rows, seg.Data.InsertMessages)
				require.EqualValues(t, 21, seg.Assignment.GetStat().GetCreateSegmentTimeTick())
			} else {
				require.EqualValues(t, 2, seg.SegmentID)
				require.Empty(t, seg.Data.InsertMessages)
			}
		}
	}
}
