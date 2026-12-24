package adaptor_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/mocks/mock_metastore"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/idempotency"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/lock"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/registry"
	internaltypes "github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	_ "github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func TestWALIdempotencyAppend(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	params.Save(params.EtcdCfg.RootPath.Key, fmt.Sprintf("idempotency-wal-%d", time.Now().UnixNano()))
	params.Save(params.StreamingCfg.WALWriteAheadBufferKeepalive.Key, "500ms")
	params.Save(params.StreamingCfg.WALWriteAheadBufferCapacity.Key, "10k")
	message.RegisterDefaultWALName(message.WALNameTest)
	defer func() {
		params.Reset(params.EtcdCfg.RootPath.Key)
	}()

	initIdempotencyResourceForTest(t)

	openerBuilder := registry.MustGetBuilder(
		message.WALNameTest,
		idempotency.NewInterceptorBuilder(),
		lock.NewInterceptorBuilder(),
		timetick.NewInterceptorBuilder(),
	)
	opener, err := openerBuilder.Build()
	require.NoError(t, err)
	defer opener.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	channel := types.PChannelInfo{
		Name: fmt.Sprintf("idempotency-wal-pchannel-%d", time.Now().UnixNano()),
		Term: 1,
	}
	rwWAL, err := opener.Open(ctx, &wal.OpenOption{
		Channel:        channel,
		DisableFlusher: true,
	})
	require.NoError(t, err)

	first, err := rwWAL.Append(ctx, newIdempotencyWALAppendMessage("key-1"))
	require.NoError(t, err)
	require.NotNil(t, first)
	require.NotNil(t, first.MessageID)
	require.NotZero(t, first.TimeTick)

	duplicate, err := rwWAL.Append(ctx, newIdempotencyWALAppendMessage("key-1"))
	require.NoError(t, err)
	require.NotNil(t, duplicate)
	require.True(t, first.MessageID.EQ(duplicate.MessageID))
	require.Equal(t, first.TimeTick, duplicate.TimeTick)
	// A duplicate response is identical to the first one, position included: the
	// summary record carries the original last-confirmed, so nothing is
	// substituted and the producer client decodes it the same way either time.
	require.True(t, first.LastConfirmedMessageID.EQ(duplicate.LastConfirmedMessageID))

	second, err := rwWAL.Append(ctx, newIdempotencyWALAppendMessage("key-2"))
	require.NoError(t, err)
	require.NotNil(t, second)
	require.False(t, first.MessageID.EQ(second.MessageID))
	require.Greater(t, second.TimeTick, first.TimeTick)

	// Durable window recovery will be covered by the async RecoveryStorage
	// integration. This test exercises deduplication within one open WAL.
	rwWAL.Close()
}

// TestRecoveryStartsWALSummary verifies async recovery publishes summary
// state and reopens it under a fresh assignment term.
func TestRecoveryStartsWALSummary(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	params.Save(params.EtcdCfg.RootPath.Key, fmt.Sprintf("idempotency-chunk-%d", time.Now().UnixNano()))
	// Seal on the first record rather than at the 16MiB default.
	params.Save(params.StreamingCfg.FlushL0MaxSize.Key, "1")
	message.RegisterDefaultWALName(message.WALNameTest)
	defer func() {
		params.Reset(params.EtcdCfg.RootPath.Key)
		params.Reset(params.StreamingCfg.FlushL0MaxSize.Key)
	}()

	chunkManager := initIdempotencyResourceForTest(t)

	openerBuilder := registry.MustGetBuilder(
		message.WALNameTest,
		idempotency.NewInterceptorBuilder(),
		lock.NewInterceptorBuilder(),
		timetick.NewInterceptorBuilder(),
	)
	opener, err := openerBuilder.Build()
	require.NoError(t, err)
	defer opener.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	channel := types.PChannelInfo{
		Name: fmt.Sprintf("idempotency-chunk-pchannel-%d", time.Now().UnixNano()),
		Term: 1,
	}
	rwWAL, err := opener.Open(ctx, &wal.OpenOption{Channel: channel, DisableFlusher: true})
	require.NoError(t, err)

	first, err := rwWAL.Append(ctx, newIdempotencyWALAppendMessage("chunk-key-1"))
	require.NoError(t, err)
	_, err = rwWAL.Append(ctx, newIdempotencyWALAppendMessage("chunk-key-2"))
	require.NoError(t, err)
	rwWAL.Close()

	channel.Term++
	recoveredWAL, err := opener.Open(ctx, &wal.OpenOption{Channel: channel, DisableFlusher: true})
	require.NoError(t, err)
	defer recoveredWAL.Close()
	duplicate, err := recoveredWAL.Append(ctx, newIdempotencyWALAppendMessage("chunk-key-1"))
	require.NoError(t, err)
	require.True(t, first.MessageID.EQ(duplicate.MessageID), "recovery must restore the original result instead of appending again")
	require.Equal(t, first.TimeTick, duplicate.TimeTick)
	require.True(t, first.LastConfirmedMessageID.EQ(duplicate.LastConfirmedMessageID))
	prefix := chunkManager.RootPath() + "/"
	keys, _, err := storage.ListAllChunkWithPrefix(ctx, chunkManager, prefix, true)
	require.NoError(t, err)
	require.NotEmpty(t, keys, "async recovery publishes summary state")
}

func initIdempotencyResourceForTest(t *testing.T) storage.ChunkManager {
	params := paramtable.Get()
	path := &params.LocalStorageCfg.Path
	budget := &params.StreamingCfg.IdempotencyMaxSizePerPChannel
	oldPath := path.SwapTempValue(t.TempDir())
	// Force even one committed result to disk, on both sides of the handoff.
	oldBudget := budget.SwapTempValue("1")
	t.Cleanup(func() { path.SwapTempValue(oldPath); budget.SwapTempValue(oldBudget) })
	var consumeCheckpoint *streamingpb.WALCheckpoint
	segmentAssignments := make(map[int64]*streamingpb.SegmentAssignmentMeta)
	vchannels := make(map[string]*streamingpb.VChannelMeta)

	rc := mocks.NewMockMixCoordClient(t)
	var nextID atomic.Int64
	rc.EXPECT().AllocID(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *rootcoordpb.AllocIDRequest, opts ...grpc.CallOption) (*rootcoordpb.AllocIDResponse, error) {
		start := nextID.Add(int64(req.Count)) - int64(req.Count) + 1
		return &rootcoordpb.AllocIDResponse{Status: merr.Success(), ID: start, Count: req.Count}, nil
	}).Maybe()
	tso := atomic.Uint64{}
	tso.Store(tsoutil.ComposeTSByTime(time.Now()))
	rc.EXPECT().AllocTimestamp(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *rootcoordpb.AllocTimestampRequest, opts ...grpc.CallOption) (*rootcoordpb.AllocTimestampResponse, error) {
		start := tso.Add(uint64(req.Count)) - uint64(req.Count)
		return &rootcoordpb.AllocTimestampResponse{
			Status:    merr.Success(),
			Timestamp: start,
			Count:     req.Count,
		}, nil
	}).Maybe()
	rc.EXPECT().GetPChannelInfo(mock.Anything, mock.Anything).Return(&rootcoordpb.GetPChannelInfoResponse{
		Status: merr.Success(),
		Collections: []*rootcoordpb.CollectionInfoOnPChannel{
			{
				CollectionId: 1,
				Partitions: []*rootcoordpb.PartitionInfoOnPChannel{
					{PartitionId: 1},
				},
				Vchannel: "v1",
				State:    etcdpb.CollectionState_CollectionCreated,
			},
		},
	}, nil).Maybe()
	rc.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.DescribeCollectionRequest, opts ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
		return &milvuspb.DescribeCollectionResponse{
			Status:       merr.Success(),
			CollectionID: req.CollectionID,
			Schema:       &schemapb.CollectionSchema{Name: "idempotency_test_collection"},
		}, nil
	}).Maybe()

	catalog := mock_metastore.NewMockStreamingNodeCataLog(t)
	queryViewsPatch := mockey.Mock((*mock_metastore.MockStreamingNodeCataLog).ListQueryViews).Return(nil, nil).Build()
	t.Cleanup(func() { queryViewsPatch.UnPatch() })
	catalog.EXPECT().GetConsumeCheckpoint(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, pchannel string) (*streamingpb.WALCheckpoint, error) {
		if consumeCheckpoint == nil {
			return nil, nil
		}
		return proto.Clone(consumeCheckpoint).(*streamingpb.WALCheckpoint), nil
	})
	catalog.EXPECT().ListSegmentAssignment(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, pchannel string) ([]*streamingpb.SegmentAssignmentMeta, error) {
		values := make([]*streamingpb.SegmentAssignmentMeta, 0, len(segmentAssignments))
		for _, meta := range segmentAssignments {
			values = append(values, proto.Clone(meta).(*streamingpb.SegmentAssignmentMeta))
		}
		return values, nil
	}).Maybe()
	catalog.EXPECT().ListVChannel(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, pchannel string) ([]*streamingpb.VChannelMeta, error) {
		values := make([]*streamingpb.VChannelMeta, 0, len(vchannels))
		for _, meta := range vchannels {
			values = append(values, proto.Clone(meta).(*streamingpb.VChannelMeta))
		}
		return values, nil
	}).Maybe()
	catalog.EXPECT().GetSalvageCheckpoint(mock.Anything, mock.Anything).Return(nil, nil).Maybe()
	catalog.EXPECT().SaveRecoverySnapshot(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, pchannel string, snapshot *metastore.WALRecoverySnapshot) error {
		if snapshot == nil {
			return nil
		}
		// The consume checkpoint is the commit point of the snapshot now, not a
		// separate catalog write.
		if snapshot.ConsumeCheckpoint != nil {
			consumeCheckpoint = proto.Clone(snapshot.ConsumeCheckpoint).(*streamingpb.WALCheckpoint)
		}
		for _, meta := range snapshot.SegmentAssignments {
			segmentID := meta.GetSegmentId()
			if meta.GetState() == streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_FLUSHED {
				delete(segmentAssignments, segmentID)
				continue
			}
			segmentAssignments[segmentID] = proto.Clone(meta).(*streamingpb.SegmentAssignmentMeta)
		}
		for key, meta := range snapshot.VChannels {
			vchannelName := key
			if meta.GetVchannel() != "" {
				vchannelName = meta.GetVchannel()
			}
			if meta.GetState() == streamingpb.VChannelState_VCHANNEL_STATE_DROPPED {
				delete(vchannels, vchannelName)
				continue
			}
			vchannels[vchannelName] = proto.Clone(meta).(*streamingpb.VChannelMeta)
		}
		if snapshot.ConsumeCheckpoint != nil {
			consumeCheckpoint = proto.Clone(snapshot.ConsumeCheckpoint).(*streamingpb.WALCheckpoint)
		}
		return nil
	}).Maybe()

	fMixCoordClient := syncutil.NewFuture[internaltypes.MixCoordClient]()
	fMixCoordClient.Set(rc)
	// The root must be the raw t.TempDir(): summary chunk keys are built from the
	// chunk manager's own root and LocalChunkManager writes a key verbatim, so a
	// relative root would drop the chunk files into the package directory.
	chunkManager := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	resource.InitForTest(
		t,
		resource.OptMixCoordClient(fMixCoordClient),
		resource.OptStreamingNodeCatalog(catalog),
		resource.OptChunkManager(chunkManager),
	)
	return chunkManager
}

func newIdempotencyWALAppendMessage(key string) message.MutableMessage {
	return message.NewInsertMessageBuilderV1().
		WithVChannel("v1").
		WithHeader(&message.InsertMessageHeader{CollectionId: 1}).
		WithBody(&msgpb.InsertRequest{}).
		WithIdempotencyKey(message.IdempotencyKey(key)).
		MustBuildMutable()
}
