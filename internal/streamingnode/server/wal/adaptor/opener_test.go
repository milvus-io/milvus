package adaptor

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/mock_metastore"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/server/wal/interceptors/shard/mock_utils"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/server/wal/mock_recovery"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/replicate/replicates"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/metricsutil"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/recovery"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/splitseed"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/mocks/streaming/mock_walimpls"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestMain(m *testing.M) {
	paramtable.Init()
	m.Run()
}

func TestOpenerAdaptorFailure(t *testing.T) {
	basicOpener := mock_walimpls.NewMockOpenerImpls(t)
	errExpected := errors.New("test")
	basicOpener.EXPECT().Open(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, boo *walimpls.OpenOption) (walimpls.WALImpls, error) {
		return nil, errExpected
	})

	catalog := mock_metastore.NewMockStreamingNodeCataLog(t)
	queryViewsPatch := mockey.Mock((*mock_metastore.MockStreamingNodeCataLog).ListQueryViews).Return(nil, nil).Build()
	t.Cleanup(func() { queryViewsPatch.UnPatch() })
	catalog.EXPECT().GetConsumeCheckpoint(mock.Anything, mock.Anything).Return(
		&streamingpb.WALCheckpoint{MessageId: &commonpb.MessageID{
			Id:      "0",
			WALName: commonpb.WALName_Test,
		}}, nil)
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(catalog))

	opener := adaptImplsToOpener(basicOpener, nil)
	l, err := opener.Open(context.Background(), &wal.OpenOption{})
	assert.ErrorIs(t, err, errExpected)
	assert.Nil(t, l)
}

func TestOpenRWWALRestoresSplitSeedBeforeRecoveringReplication(t *testing.T) {
	channel := types.PChannelInfo{
		Name:       "replicate-recovery-failure-cleanup",
		Term:       1,
		AccessMode: types.AccessModeRW,
	}
	catalog := mock_metastore.NewMockStreamingNodeCataLog(t)
	queryViewsPatch := mockey.Mock((*mock_metastore.MockStreamingNodeCataLog).ListQueryViews).Return(nil, nil).Build()
	t.Cleanup(func() { queryViewsPatch.UnPatch() })
	catalog.EXPECT().GetConsumeCheckpoint(mock.Anything, channel.Name).Return(
		&streamingpb.WALCheckpoint{MessageId: &commonpb.MessageID{
			Id:      "0",
			WALName: commonpb.WALName_Test,
		}}, nil)
	catalog.EXPECT().GetSalvageCheckpoint(mock.Anything, channel.Name).Return(nil, nil).Once()
	store := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(catalog), resource.OptChunkManager(store))

	walImpls := &firstTimeTickWALImpls{
		channel: channel,
		appendFunc: func(context.Context, message.MutableMessage) (message.MessageID, error) {
			return rmq.NewRmqID(1), nil
		},
	}
	rs := mock_recovery.NewMockRecoveryStorage(t)
	rs.EXPECT().Close().Return().Twice()
	const target = "replicate-recovery-failure-cleanup_71v1"
	seed := &streamingpb.IdempotencySeed{CollectionId: 71, TaskId: 72, SourceVchannel: "p0_71v0", SwitchTimeTick: 10}
	snapshot := &recovery.RecoverySnapshot{
		WritePathRecovery: &moduleapi.WritePathRecoveryModuleSnapshot{
			VChannels: map[string]moduleapi.VChannelWritePathRecoveryState{
				target: {
					VChannel: target, CollectionID: seed.CollectionId,
					Schema: &schemapb.CollectionSchema{Name: "split", Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}},
					Split: &streamingpb.VChannelSplitState{
						SplitTaskId: seed.TaskId, SourceVchannel: seed.SourceVchannel, TargetVchannels: []string{target, "p2_71v2"},
						PrepareTimeTick: 5, SwitchTimeTick: 10, ActivateTimeTick: 12,
					},
					Seed: &streamingpb.IdempotencySeedRef{TaskId: seed.TaskId, ExpireTs: 100},
				},
			},
			GrowingSegments: map[int64]moduleapi.SegmentWritePathRecoveryState{},
		},
		Checkpoint: &recovery.WALCheckpoint{
			MessageID: rmq.NewRmqID(1),
			TimeTick:  12,
		},
		TxnBuffer: utility.NewTxnBuffer(
			mlog.With(),
			metricsutil.NewScanMetrics(channel).NewScannerMetrics(),
		),
	}
	var recoveryComplete func(*recovery.RecoverySnapshot)
	hook := mockey.Mock(recovery.WithRecoveryComplete).To(func(f func(*recovery.RecoverySnapshot)) recovery.RecoveryStorageOption {
		recoveryComplete = f
		return nil
	}).Build()
	defer hook.UnPatch()
	mockRecoverStorage := mockey.Mock(recovery.RecoverRecoveryStorage).To(func(_ context.Context, _ recovery.RecoveryStreamBuilder, _ *utility.WALCheckpoint, barrier message.ImmutableMessage, _ ...recovery.RecoveryStorageOption) (recovery.RecoveryStorage, *recovery.RecoverySnapshot, error) {
		snapshot.RecoveryBarrier = barrier
		recoveryComplete(snapshot)
		return rs, snapshot, nil
	}).Build()
	defer mockRecoverStorage.UnPatch()

	errExpected := errors.New("replicate recovery failed")
	mockRecoverReplicateManager := mockey.Mock(replicates.RecoverReplicateManager).
		Return(nil, errExpected).
		Build()
	defer mockRecoverReplicateManager.UnPatch()

	opener := &openerAdaptorImpl{
		idAllocator:  typeutil.NewIDAllocator(),
		walInstances: typeutil.NewConcurrentMap[int64, wal.WAL](),
	}
	opt := &wal.OpenOption{Channel: channel, DisableFlusher: true}
	l, err := opener.openWriter(t.Context(), walImpls, opt, nil, nil, nil)
	require.Nil(t, l)
	require.ErrorIs(t, err, merr.ErrIoKeyNotFound)
	require.Empty(t, snapshot.SplitSeeds)
	data, err := proto.Marshal(seed)
	require.NoError(t, err)
	require.NoError(t, store.Write(t.Context(), splitseed.Key(store.RootPath(), seed.CollectionId, seed.TaskId), data))
	l, err = opener.openWriter(t.Context(), walImpls, opt, nil, nil, nil)
	require.True(t, proto.Equal(seed, snapshot.SplitSeeds[target]))
	require.ErrorIs(t, err, errExpected)
	assert.Nil(t, l)

	sealOperator := mock_utils.NewMockSealOperator(t)
	sealOperator.EXPECT().Channel().Return(channel).Maybe()
	registered := assert.NotPanics(t, func() {
		resource.Resource().SegmentStatsManager().RegisterSealOperator(sealOperator, nil, nil)
	})
	if registered {
		resource.Resource().SegmentStatsManager().UnregisterSealOperator(sealOperator)
	}
}

func TestDetermineLastConfirmedMessageID(t *testing.T) {
	txnBuffer := utility.NewTxnBuffer(mlog.With(), metricsutil.NewScanMetrics(types.PChannelInfo{}).NewScannerMetrics())
	lastConfirmedMessageID := determineLastConfirmedMessageID(rmq.NewRmqID(5), txnBuffer)
	assert.Equal(t, rmq.NewRmqID(5), lastConfirmedMessageID)
	beginMsg := message.NewBeginTxnMessageBuilderV2().
		WithVChannel("v1").
		WithHeader(&message.BeginTxnMessageHeader{}).
		WithBody(&message.BeginTxnMessageBody{}).
		MustBuildMutable().
		WithTimeTick(1).
		WithTxnContext(message.TxnContext{
			TxnID:     1,
			Keepalive: time.Hour,
		}).
		WithLastConfirmed(rmq.NewRmqID(1)).
		IntoImmutableMessage(rmq.NewRmqID(1))
	beginMsg2 := message.NewBeginTxnMessageBuilderV2().
		WithVChannel("v1").
		WithHeader(&message.BeginTxnMessageHeader{}).
		WithBody(&message.BeginTxnMessageBody{}).
		MustBuildMutable().
		WithTxnContext(message.TxnContext{
			TxnID:     2,
			Keepalive: time.Hour,
		}).
		WithTimeTick(1).
		WithLastConfirmed(rmq.NewRmqID(2)).
		IntoImmutableMessage(rmq.NewRmqID(2))

	txnBuffer.HandleImmutableMessages([]message.ImmutableMessage{
		message.MustAsImmutableBeginTxnMessageV2(beginMsg2),
	}, 4)

	lastConfirmedMessageID = determineLastConfirmedMessageID(rmq.NewRmqID(5), txnBuffer)
	assert.Equal(t, rmq.NewRmqID(2), lastConfirmedMessageID)

	txnBuffer.HandleImmutableMessages([]message.ImmutableMessage{
		message.MustAsImmutableBeginTxnMessageV2(beginMsg),
	}, 4)
	lastConfirmedMessageID = determineLastConfirmedMessageID(rmq.NewRmqID(5), txnBuffer)
	assert.Equal(t, rmq.NewRmqID(1), lastConfirmedMessageID)
}

func TestWriterOpenRequiresClaimAndPublishedCheckpoint(t *testing.T) {
	for _, stage := range []string{"claim", "load", "publish"} {
		t.Run(stage, func(t *testing.T) {
			catalog := mock_metastore.NewMockStreamingNodeCataLog(t)
			resource.InitForTest(t, resource.OptStreamingNodeCatalog(catalog))
			t.Cleanup(resource.Resource().TimeTickInspector().Close)
			expected := context.DeadlineExceeded
			switch stage {
			case "claim":
				defer mockey.Mock((*mock_metastore.MockStreamingNodeCataLog).ClaimRecoveryWriter).Return(nil, expected).Build().UnPatch()
			case "load":
				defer mockey.Mock((*mock_metastore.MockStreamingNodeCataLog).GetConsumeCheckpoint).Return(nil, expected).Build().UnPatch()
			case "publish":
				defer mockey.Mock((*mock_metastore.MockStreamingNodeCataLog).ListQueryViews).Return(nil, nil).Build().UnPatch()
				defer mockey.Mock((*mock_metastore.MockStreamingNodeCataLog).GetConsumeCheckpoint).Return(nil, nil).Build().UnPatch()
				defer mockey.Mock((*mock_metastore.MockStreamingNodeCataLog).SaveRecoverySnapshot).Return(expected).Build().UnPatch()
			}
			physical := newFirstTimeTickWALImpls(func(context.Context, message.MutableMessage) (message.MessageID, error) {
				return rmq.NewRmqID(1), nil
			})
			opener := &openerAdaptorImpl{idAllocator: typeutil.NewIDAllocator(), walInstances: typeutil.NewConcurrentMap[int64, wal.WAL]()}
			handle, err := opener.openWriter(t.Context(), physical, &wal.OpenOption{Channel: physical.Channel()}, nil, nil, nil)
			require.Nil(t, handle)
			require.ErrorIs(t, err, expected)
			if stage != "publish" {
				require.Zero(t, physical.appendCount.Load())
			}
		})
	}
}
