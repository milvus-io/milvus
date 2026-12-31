package l0materializer

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/flushcommon/broker"
	"github.com/milvus-io/milvus/internal/flushcommon/syncmgr"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/messageack"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
)

// Use the real materializer, SyncTask and MetaWriter so a writer swallowing
// registration failures cannot be hidden by a fake Materialize result.
func TestL0MaterializerRegistrationErrors(t *testing.T) {
	paramtable.Init()
	for _, tc := range []struct {
		name    string
		err     error
		ignored bool
	}{
		{name: "channel retired", err: merr.WrapErrChannelNotFound("v1"), ignored: true},
		{name: "WAL migrated", err: merr.WrapErrChannelMisrouted("v1")},
		{name: "no available assignment", err: merr.WrapErrChannelNotAvailable("v1")},
		{name: "RPC timeout", err: context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scheduler := nodescheduler.New(1)
			t.Cleanup(scheduler.Close)
			var tasks []nodescheduler.Task
			submit := mockey.Mock(mockey.GetMethod(scheduler, "Submit")).To(func(task nodescheduler.Task, _ ...nodescheduler.Option) nodescheduler.TaskHandle {
				tasks = append(tasks, task)
				return nil
			}).Build()
			defer submit.UnPatch()
			b := broker.NewCoordBroker(nil, 1)
			outputErr := tc.err
			registrations := 0
			var firstID int64
			var firstPath string
			save := mockey.Mock(mockey.GetMethod(b, "SaveBinlogPaths")).To(func(_ context.Context, req *datapb.SaveBinlogPathsRequest) error {
				registrations++
				require.Equal(t, datapb.SegmentLevel_L0, req.GetSegLevel())
				require.NotEmpty(t, req.GetDeltalogs())
				file := req.GetDeltalogs()[0].GetBinlogs()[0]
				if registrations == 1 {
					firstID, firstPath = req.SegmentID, file.LogPath
				} else if registrations == 2 && !tc.ignored {
					require.Equal(t, firstID, req.SegmentID)
					require.Equal(t, firstPath, file.LogPath)
				}
				return outputErr
			}).Build()
			defer save.UnPatch()
			writer := NewSyncMaterializer(storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir())), allocator.NewLocalAllocator(1, 10000), syncmgr.BrokerMetaWriter(b, 1, retry.Attempts(1)))
			updates := 0
			summary := walsummary.NewManager(walsummary.ManagerConfig{})
			config := Config{Reader: summary, VChannel: "p1_1v0", MaterializeMaxBytes: 1 << 20, Materializer: writer, Runtime: moduleapi.Runtime{Scheduler: scheduler}, OnMaterialized: func(uint64) { updates++ }}
			m := New(config)
			tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
			var roots []message.OwnedImmutableMessage
			for _, msg := range []message.ImmutableMessage{walDeleteOn(config.VChannel, 100), walFlush(config.VChannel, 110), walDeleteOn(config.VChannel, 120), walFlush(config.VChannel, 130)} {
				root := tracker.Track(msg)
				roots = append(roots, root)
				h := root.Clone()
				summary.ObserveMessage(t.Context(), msg)
				if msg.MessageType() == message.MessageTypeManualFlush {
					m.RequestFlush(h)
				}
				m.ObserveMessage(msg)
				h.Release()
			}
			require.Len(t, tasks, 1)
			err := tasks[0].Execute(context.Background())
			require.Equal(t, 1, registrations, "one bounded registration attempt")
			switch {
			case tc.ignored:
				require.NoError(t, err)
				require.Equal(t, uint64(110), m.MaterializedTimeTick())
			default:
				require.True(t, errors.Is(err, nodescheduler.ErrDelay))
				require.Zero(t, m.MaterializedTimeTick())
				require.Zero(t, updates)
				for _, root := range roots {
					require.False(t, root.IsPoisoned())
				}
				outputErr = nil
				require.NoError(t, tasks[0].Execute(context.Background()))
				require.Equal(t, uint64(110), m.MaterializedTimeTick())
			}
			for _, root := range roots {
				root.Release()
			}
			require.Equal(t, uint64(120), tracker.CompletedPoint().TimeTick)
			outputErr = nil
			require.Len(t, tasks, 2)
			require.NoError(t, tasks[1].Execute(context.Background()))
			require.Equal(t, uint64(130), tracker.CompletedPoint().TimeTick)
		})
	}
}
