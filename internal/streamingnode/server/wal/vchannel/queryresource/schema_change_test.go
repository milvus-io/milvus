package queryresource

import (
	"context"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/growingruntime"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/util/fileresource"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestQueryRuntimeSchemaChange(t *testing.T) {
	cm, source, cached := setupTextMatchFiles(t)
	schema := mock_segcore.GenTestCollectionSchema("schema-change", schemapb.DataType_Int64, false)
	view := walview.VChannelWALView{CollectionID: 1, VChannel: "p_1v0", Schema: schema}
	makeAlter := func(filename string) message.ImmutableMessage {
		updated := proto.CloneOf(schema)
		updated.Version = 1
		updated.FileResourceIds = []int64{88003}
		updated.Fields = append(updated.Fields, remoteTextField(filename))
		return message.NewAlterCollectionMessageBuilderV2().WithVChannel(view.VChannel).
			WithHeader(&messagespb.AlterCollectionMessageHeader{
				CollectionId: view.CollectionID, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{message.FieldMaskCollectionSchema}},
			}).
			WithBody(&messagespb.AlterCollectionMessageBody{Updates: &messagespb.AlterCollectionMessageUpdates{Schema: updated}}).
			MustBuildMutable().WithTimeTick(100).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(100))
	}
	alter := makeAlter("stop.txt")

	t.Run("native", func(t *testing.T) {
		require.NoError(t, initcore.InitLocalChunkManager(t.TempDir()))
		require.NoError(t, initcore.InitMmapManager(paramtable.Get(), 1))
		var fetches atomic.Int32
		fileresource.SetResourceFetcher(cm, func(context.Context, []int64, []string) ([]*internalpb.FileResourceInfo, error) {
			fetches.Add(1)
			return []*internalpb.FileResourceInfo{{Id: 88003, Name: "terms", Path: source}}, nil
		})
		defer fileresource.SetResourceFetcher(nil, nil)
		growing, err := growingruntime.SnapshotBuilder{}.NewRuntime()
		require.NoError(t, err)
		defer growing.Close()
		ctx := t.Context()
		require.NoError(t, growing.Prepare(ctx, view))

		// Fetch succeeds, but the native stop filter cannot open this filename.
		require.Error(t, growing.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: makeAlter("other.txt")}))
		require.EqualValues(t, 1, fetches.Load())
		require.Zero(t, growing.WriteSchemaVersion())
		require.Zero(t, growing.AppliedGrowingTimeTick())
		require.Zero(t, growing.AppliedTransformTimeTick())
		require.NoFileExists(t, cached)

		require.NoError(t, growing.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: alter}))
		require.EqualValues(t, 1, growing.WriteSchemaVersion())
		require.EqualValues(t, 100, growing.AppliedGrowingTimeTick())
		// A freshly initialized filter would need to open stop.txt again.
		require.NoError(t, os.Remove(cached))
		for id := int64(1); id <= 2; id++ {
			create := message.NewCreateSegmentMessageBuilderV2().WithVChannel(view.VChannel).
				WithHeader(&message.CreateSegmentMessageHeader{CollectionId: view.CollectionID, PartitionId: 20, SegmentId: id}).
				WithBody(&message.CreateSegmentMessageBody{}).
				MustBuildMutable().WithTimeTick(uint64(100 + id)).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(100 + id))
			require.NoError(t, growing.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: create}))
			_, created := growing.Segment(id)
			require.True(t, created)
		}
		require.EqualValues(t, 2, fetches.Load())
	})

	for _, scenario := range []string{"resume", "restore", "close", "close_prepared", "catchup_failure"} {
		t.Run(scenario, func(t *testing.T) {
			entered, resume, canceled := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var fetches atomic.Int32
			fileresource.SetResourceFetcher(cm, func(ctx context.Context, ids []int64, names []string) ([]*internalpb.FileResourceInfo, error) {
				if fetches.Add(1) == 1 {
					close(entered)
					if scenario == "restore" {
						// The file lookup itself will not retry a missing resource.
						return nil, nil
					}
				}
				select {
				case <-ctx.Done():
					close(canceled)
					return nil, ctx.Err()
				case <-resume:
					return []*internalpb.FileResourceInfo{{Id: 88003, Name: "terms", Path: source}}, nil
				}
			})
			defer fileresource.SetResourceFetcher(nil, nil)
			growing, err := growingruntime.SnapshotBuilder{}.NewRuntime()
			require.NoError(t, err)
			if scenario == "catchup_failure" {
				// A later module fails after the growing module has obtained its pin.
				close(resume)
				failed := &eventApplyingModule{apply: func(context.Context, walview.VChannelResourceEvent) error {
					return merr.ErrServiceInternal
				}}
				r := NewQueryRuntime(growing, failed)
				defer r.Close()
				require.True(t, r.ObserveEvent(t.Context(), walview.VChannelResourceEvent{Message: alter}))
				require.ErrorIs(t, r.Initialize(t.Context(), view), merr.ErrServiceInternal)
				require.Equal(t, int32(1), fetches.Load())
				r.Close()
				require.NoFileExists(t, cached)
				return
			}

			d := NewDispatcher(1)
			defer d.Close()
			r, other := newQueryRuntime(d, growing), newQueryRuntime(d)
			defer r.Close()
			defer other.Close()
			unblock := sync.OnceFunc(func() { close(resume) })
			defer unblock()
			require.NoError(t, r.Initialize(t.Context(), view))
			require.NoError(t, other.Initialize(t.Context(), walview.VChannelWALView{}))

			// Queue one Ready batch so scheduling cannot separate the two barriers.
			var before atomic.Int32
			var after atomic.Bool
			r.mu.Lock()
			r.pending = []walview.VChannelResourceEvent{
				{Barrier: func() { before.Add(1) }},
				{Message: alter},
				{Barrier: func() { after.Store(true) }},
			}
			scheduled := r.markDrainScheduledLocked()
			r.mu.Unlock()
			require.True(t, scheduled)
			r.submitDrain()
			awaitResourceSignal(t, entered)
			require.EqualValues(t, 1, before.Load())
			queued, independent, advanced := make(chan struct{}), make(chan struct{}), make(chan struct{})
			require.True(t, r.ObserveEvent(t.Context(), walview.VChannelResourceEvent{Barrier: func() { close(queued) }}))
			require.True(t, other.ObserveEvent(t.Context(), walview.VChannelResourceEvent{Barrier: func() { close(independent) }}))
			go func() {
				r.Advance(qviews.DataVersion{StreamingVersion: 1})
				close(advanced)
			}()
			awaitResourceSignal(t, independent)
			awaitResourceSignal(t, advanced)
			require.Zero(t, growing.WriteSchemaVersion())
			require.False(t, after.Load())
			switch scenario {
			case "close_prepared":
				// Occupy the only worker after preparation starts. Neither the ALTER
				// nor the rest of its batch may execute on the download goroutine.
				busy, done := make(chan struct{}), make(chan struct{})
				defer close(done)
				require.True(t, other.ObserveEvent(t.Context(), walview.VChannelResourceEvent{Barrier: func() {
					close(busy)
					<-done
				}}))
				awaitResourceSignal(t, busy)
				unblock()
				require.Eventually(t, func() bool {
					r.mu.Lock()
					defer r.mu.Unlock()
					return r.resume != nil
				}, 5*time.Second, time.Millisecond)
				require.FileExists(t, cached)
				r.Close()
				require.Zero(t, growing.AppliedGrowingTimeTick())
				require.False(t, after.Load())
			case "close":
				closed := make(chan struct{})
				go func() { r.Close(); close(closed) }()
				awaitResourceSignal(t, canceled)
				awaitResourceSignal(t, closed)
				require.Zero(t, growing.AppliedGrowingTimeTick())
				require.False(t, after.Load())
				select {
				case <-queued:
					t.Fatal("a queued barrier passed a canceled ALTER")
				default:
				}
			default:
				unblock()
				awaitResourceSignal(t, queued)
				require.True(t, after.Load())
				require.EqualValues(t, 1, growing.WriteSchemaVersion())
				require.EqualValues(t, 100, growing.AppliedGrowingTimeTick())
				require.FileExists(t, cached)
				r.Close()
			}
			require.EqualValues(t, 1, before.Load(), "the prefix must never be replayed")
			want := int32(1)
			if scenario == "restore" {
				want = 2
			}
			require.Equal(t, want, fetches.Load())
			require.NoFileExists(t, cached)
		})
	}
}
