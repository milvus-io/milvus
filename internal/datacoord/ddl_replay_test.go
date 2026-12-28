package datacoord

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/util/ddlrequest"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestDDLReplayIndex(t *testing.T) {
	// A dropped index is no longer in current metadata. The original
	// per-channel ACK is sufficient for both outcomes.
	s := &Server{}
	op := &ddlrequest.Operation{Method: datapb.DataCoord_CreateIndex_FullMethodName}
	index := func(kind string) message.BroadcastMutableMessage {
		return message.NewCreateIndexMessageBuilderV2().WithHeader(&message.CreateIndexMessageHeader{
			IndexType: kind, CollectionId: 66, IndexId: 88,
		}).WithBody(&message.CreateIndexMessageBody{}).WithBroadcast([]string{pkTestVChannel0}).MustBuildBroadcast()
	}
	result := &types.BroadcastAppendResult{Duplicated: index(common.KVIndexType), AppendResults: map[string]*types.AppendResult{
		pkTestVChannel0: {Extra: pkAck(t, pkindexpb.CreateIndexAckResult_NOT_EMPTY)},
	}}
	success := createIndexSuccessStatus("pk_index", false, nil)
	require.NoError(t, ddlrequest.Prepare(ddlrequest.Attach(t.Context(), op), success))
	st, err := s.ReplayCreateIndex(op, result)
	require.NoError(t, err)
	require.ErrorIs(t, merr.Error(st), merr.ErrParameterInvalid)
	require.Contains(t, st.GetReason(), pkTestVChannel0)
	require.Empty(t, st.GetExtraInfo()[common.IndexNameKey])
	result.AppendResults[pkTestVChannel0].Extra = pkAck(t, pkindexpb.CreateIndexAckResult_ENABLED)
	st, err = s.ReplayCreateIndex(op, result)
	require.NoError(t, err)
	require.True(t, merr.Ok(st))
	require.Equal(t, "pk_index", st.GetExtraInfo()[common.IndexNameKey])
	result.AppendResults = nil
	_, err = s.ReplayCreateIndex(op, result)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	result.Duplicated = index("INVERTED")
	op.Prepared = nil
	st, err = s.ReplayCreateIndex(op, result)
	require.NoError(t, err)
	require.True(t, merr.Ok(st))
	warning := merr.Success("deprecated option")
	warning.ExtraInfo = map[string]string{common.IndexNameKey: "json/a/b"}
	require.NoError(t, ddlrequest.Prepare(ddlrequest.Attach(t.Context(), op), warning))
	st, err = s.ReplayCreateIndex(op, result)
	require.NoError(t, err)
	require.True(t, proto.Equal(warning, st))
	op.Prepared = []byte{0xff}
	_, err = s.ReplayCreateIndex(op, result)
	require.Error(t, err)
	result.Duplicated = message.NewDropSnapshotMessageBuilderV2().WithHeader(&message.DropSnapshotMessageHeader{}).
		WithBody(&message.DropSnapshotMessageBody{}).WithControlChannelBroadcast().MustBuildBroadcast()
	_, err = s.ReplayCreateIndex(op, result)
	require.Error(t, err)
}

func TestDDLReplayFlush(t *testing.T) {
	s := &Server{}
	ctx := t.Context()
	op := &ddlrequest.Operation{Method: datapb.DataCoord_Flush_FullMethodName}
	original := message.NewManualFlushMessageBuilderV2().WithHeader(&message.ManualFlushMessageHeader{CollectionId: 33}).
		WithBody(&message.ManualFlushMessageBody{}).WithBroadcast([]string{"v1"}).MustBuildBroadcast()
	result := &types.BroadcastAppendResult{Duplicated: original}
	_, err := s.ReplayFlush(ctx, op, result)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	before := &datapb.FlushResponse{
		Status: merr.Success(), TimeOfSeal: 1234, CollectionID: 33,
		ChannelCps: map[string]*msgpb.MsgPosition{"v1": {Timestamp: 111}},
	}
	require.NoError(t, ddlrequest.Prepare(ddlrequest.Attach(ctx, op), before))
	defer mockey.Mock((*Server).flushedSegments).To(func(_ *Server, _ context.Context, id int64) []int64 {
		require.EqualValues(t, 33, id)
		return []int64{42, 43}
	}).Build().UnPatch()
	got, err := s.ReplayFlush(ctx, op, result)
	require.NoError(t, err)
	before.FlushSegmentIDs = []int64{42, 43}
	require.True(t, proto.Equal(before, got))
	before.CollectionID = 34
	require.NoError(t, ddlrequest.Prepare(ddlrequest.Attach(ctx, op), before))
	_, err = s.ReplayFlush(ctx, op, result)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	op.Prepared = []byte{0xff}
	_, err = s.ReplayFlush(ctx, op, result)
	require.Error(t, err)

	channels := []string{"by-dev-rootcoord-dml_0", "by-dev-rootcoord-dml_1"}
	cc := message.ClusterChannels{ControlChannel: funcutil.GetControlChannel(channels[0]), Channels: channels}
	all := message.NewFlushAllMessageBuilderV2().WithHeader(&message.FlushAllMessageHeader{}).
		WithBody(&message.FlushAllMessageBody{}).WithUnreplicable().
		WithClusterLevelBroadcast(cc, message.OptBuildBroadcastAckSyncUp()).MustBuildBroadcast().WithBroadcastID(100)
	result = &types.BroadcastAppendResult{Duplicated: all, AppendResults: map[string]*types.AppendResult{}}
	for i, vchannel := range all.BroadcastHeader().VChannels {
		result.AppendResults[vchannel] = &types.AppendResult{
			MessageID:              rmq.NewRmqID(int64(i + 10)),
			LastConfirmedMessageID: rmq.NewRmqID(int64(i + 1)),
			TimeTick:               uint64(i + 99),
		}
	}
	_, err = s.ReplayFlush(ctx, op, result)
	require.Error(t, err)
	op.Method = datapb.DataCoord_FlushAll_FullMethodName
	_, err = s.ReplayFlush(ctx, op, result)
	require.Error(t, err)
	cluster := &milvuspb.ClusterInfo{ClusterId: "before-switch", Cchannel: cc.ControlChannel, Pchannels: cc.Channels}
	require.NoError(t, ddlrequest.Prepare(ddlrequest.Attach(ctx, op), cluster))
	expected := flushAllResponse(ctx, all, result, cluster)
	got, err = s.ReplayFlush(ctx, op, result)
	require.NoError(t, err)
	require.True(t, proto.Equal(expected, got))
	require.Len(t, got.(*datapb.FlushAllResponse).GetFlushAllMsgs(), 2)
	for _, channel := range channels {
		require.NotNil(t, got.(*datapb.FlushAllResponse).GetFlushAllMsgs()[channel])
	}
	delete(result.AppendResults, all.BroadcastHeader().VChannels[0])
	_, err = s.ReplayFlush(ctx, op, result)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	result.Duplicated = original
	_, err = s.ReplayFlush(ctx, op, result)
	require.Error(t, err)
}
