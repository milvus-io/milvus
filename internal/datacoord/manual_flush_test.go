package datacoord

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestManualFlushSyncCompletion(t *testing.T) {
	for _, fail := range []bool{false, true} {
		name := "success"
		if fail {
			name = "broadcast_failure"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			coll := &meta.CollectionInfo{ID: 100, DatabaseName: "db", Schema: &schemapb.CollectionSchema{Name: "coll"}, VChannelNames: []string{"v1", "v2"}}
			bc := &embeddedBroadcastAPI{}
			server := &Server{handler: &embeddedHandler{}, meta: &meta.Meta{}}
			// No allocator is installed: Flush must not allocate a separate TSO.
			server.stateCode.Store(commonpb.StateCode_Healthy)
			patchLock := mockey.Mock((*ddl.Callbacks).StartLocalFlushBroadcast).To(func(_ *ddl.Callbacks, _ context.Context, id int64) (broadcaster.BroadcastAPI, error) {
				require.Equal(t, coll.ID, id)
				return bc, nil
			}).Build()
			defer patchLock.UnPatch()
			patchClose := mockey.Mock((*embeddedBroadcastAPI).Close).Return().Build()
			defer patchClose.UnPatch()
			patchColl := mockey.Mock((*embeddedHandler).GetCollection).Return(coll, nil).Build()
			defer patchColl.UnPatch()
			// A stale or missing checkpoint cannot block the synchronous broadcast.
			patchCP := mockey.Mock((*meta.Meta).GetChannelCheckpoint).To(func(_ *meta.Meta, channel string) *msgpb.MsgPosition {
				if channel == "v1" {
					return &msgpb.MsgPosition{Timestamp: 1}
				}
				return nil
			}).Build()
			defer patchCP.UnPatch()
			reached := make(chan message.BroadcastMutableMessage, 1)
			ack := make(chan struct{})
			patchBroadcast := mockey.Mock((*embeddedBroadcastAPI).Broadcast).To(func(_ *embeddedBroadcastAPI, ctx context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
				reached <- msg
				select {
				case <-ack:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				if fail {
					return nil, status.NewOnShutdownError("broadcaster is closing")
				}
				// Broadcast results do not carry RawAppend Extra payloads.
				return &types.BroadcastAppendResult{AppendResults: map[string]*types.AppendResult{"v1": {TimeTick: 10}, "v2": {TimeTick: 20}}}, nil
			}).Build()
			defer patchBroadcast.UnPatch()
			patchSegments := mockey.Mock((*meta.Meta).GetSegmentsOfCollection).To(func(_ *meta.Meta, _ context.Context, _ int64) []*meta.SegmentInfo {
				select {
				case <-ack:
				default:
					t.Error("segment metadata read before broadcast completion")
				}
				return []*meta.SegmentInfo{
					{SegmentInfo: &datapb.SegmentInfo{ID: 1, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1}},
					{SegmentInfo: &datapb.SegmentInfo{ID: 2, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L0}},
					{SegmentInfo: &datapb.SegmentInfo{ID: 3, State: commonpb.SegmentState_Growing, Level: datapb.SegmentLevel_L1}},
				}
			}).Build()
			defer patchSegments.UnPatch()
			done := make(chan *datapb.FlushResponse, 1)
			go func() {
				resp, err := server.Flush(ctx, &datapb.FlushRequest{CollectionID: coll.ID, Base: &commonpb.MsgBase{MsgID: 42}})
				if err != nil {
					t.Error(err)
				}
				done <- resp
			}()
			var msg message.BroadcastMutableMessage
			select {
			case msg = <-reached:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			require.Equal(t, message.MessageTypeManualFlush, msg.MessageType())
			require.Equal(t, message.NewCollectionScopedIdempotencyKey(coll.ID, "42"), message.IdempotencyKeyOf(msg))
			require.True(t, msg.IsUnreplicable())
			require.Equal(t, message.BroadcastAckModeSyncUp, msg.BroadcastHeader().AckMode)
			require.ElementsMatch(t, coll.VChannelNames, msg.BroadcastHeader().VChannels)
			require.Zero(t, msg.BarrierTimeTick())
			require.Zero(t, message.MustAsBroadcastManualFlushMessageV2(msg).Header().GetFlushTs())
			select {
			case <-done:
				t.Fatal("Flush returned before consuming-side completion")
			default:
			}
			close(ack)
			var resp *datapb.FlushResponse
			select {
			case resp = <-done:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if fail {
				require.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrServiceUnavailable)
				require.True(t, resp.GetStatus().GetRetriable())
				return
			}
			require.NoError(t, merr.Error(resp.GetStatus()))
			require.Empty(t, resp.GetSegmentIDs())
			require.Equal(t, []int64{1}, resp.GetFlushSegmentIDs())
			require.Zero(t, resp.GetFlushTs())
			require.Positive(t, resp.GetTimeOfSeal())
			require.EqualValues(t, 1, resp.GetChannelCps()["v1"].GetTimestamp())
			require.Contains(t, resp.GetChannelCps(), "v2")
			require.Nil(t, resp.GetChannelCps()["v2"])
		})
	}
}

func TestManualFlushRetryUsesCurrentRPCTime(t *testing.T) {
	m := meta.NewEmptyTestMeta()
	m.AddCollection(&meta.CollectionInfo{ID: 100, VChannelNames: []string{"v1"}})
	m.Segments.SetSegment(1, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 1, CollectionID: 100, InsertChannel: "v1", State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
	}))
	server := &Server{handler: meta.NewMockHandlerWithMeta(m), meta: m}
	server.stateCode.Store(commonpb.StateCode_Healthy)
	bc := meta.NewMockBroadcastAPIImpl()
	patch := mockey.Mock((*ddl.Callbacks).StartLocalFlushBroadcast).Return(bc, nil).Build()
	defer patch.UnPatch()

	synctest.Test(t, func(t *testing.T) {
		req := &datapb.FlushRequest{CollectionID: 100, Base: &commonpb.MsgBase{MsgID: 42}}
		first, err := server.Flush(t.Context(), req)
		require.NoError(t, merr.CheckRPCCall(first, err))
		require.Equal(t, time.Now().Unix(), first.GetTimeOfSeal())

		// The first reply was lost. The retry joins the original broadcast.
		original := bc.CapturedMsg
		bc.BroadcastResult.Duplicated = original

		m.Segments.SetSegment(2, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 2, CollectionID: 100, InsertChannel: "v1", State: commonpb.SegmentState_Growing, NumOfRows: 1000,
		}))
		time.Sleep(time.Minute)
		retried, err := server.Flush(t.Context(), req)
		require.NoError(t, merr.CheckRPCCall(retried, err))
		require.Equal(t, message.IdempotencyKeyOf(original), message.IdempotencyKeyOf(bc.CapturedMsg))
		// TimeOfSeal describes this RPC even though the new writes are still growing.
		require.Equal(t, time.Now().Unix(), retried.GetTimeOfSeal())
		require.Equal(t, []int64{1}, retried.GetFlushSegmentIDs())

		// A separate Flush covers the new writes.
		bc.BroadcastResult.Duplicated = nil
		m.Segments.SetSegment(2, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 2, CollectionID: 100, InsertChannel: "v1", State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, NumOfRows: 1000,
		}))
		next, err := server.Flush(t.Context(), &datapb.FlushRequest{CollectionID: 100, Base: &commonpb.MsgBase{MsgID: 43}})
		require.NoError(t, merr.CheckRPCCall(next, err))
		require.NotEqual(t, message.IdempotencyKeyOf(original), message.IdempotencyKeyOf(bc.CapturedMsg))
		require.ElementsMatch(t, []int64{1, 2}, next.GetFlushSegmentIDs())
	})
}

func TestManualFlushWithoutMsgID(t *testing.T) {
	m := meta.NewEmptyTestMeta()
	m.AddCollection(&meta.CollectionInfo{ID: 100, VChannelNames: []string{"v1"}})
	server := &Server{handler: meta.NewMockHandlerWithMeta(m), meta: m}
	server.stateCode.Store(commonpb.StateCode_Healthy)
	bc := meta.NewMockBroadcastAPIImpl()
	patch := mockey.Mock((*ddl.Callbacks).StartLocalFlushBroadcast).Return(bc, nil).Build()
	defer patch.UnPatch()

	flush := func(base *commonpb.MsgBase) {
		t.Helper()
		bc.CapturedMsg = nil
		resp, err := server.Flush(t.Context(), &datapb.FlushRequest{CollectionID: 100, Base: base})
		require.NoError(t, merr.CheckRPCCall(resp, err))
		require.NotNil(t, bc.CapturedMsg)
		require.Empty(t, message.IdempotencyKeyOf(bc.CapturedMsg))
	}
	flush(nil)
	// A new write between independent requests must get its own flush boundary.
	m.Segments.SetSegment(1, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 1, CollectionID: 100, InsertChannel: "v1", State: commonpb.SegmentState_Growing, NumOfRows: 1000,
	}))
	flush(&commonpb.MsgBase{})
}

func TestManualFlushFailover(t *testing.T) {
	server := &Server{}
	coll := &meta.CollectionInfo{ID: 100, VChannelNames: []string{"v1"}}
	shutdown := status.NewOnShutdownError("broadcaster is closing")
	rejected := errors.Mark(shutdown, broadcaster.ErrBroadcastTaskNotCreated)
	wrappedRejected := merr.WrapErrServiceUnavailableErr(rejected, "broadcast unavailable")
	for _, tc := range []struct {
		name      string
		msgID     int64
		err       error
		cancel    bool
		wantRetry bool
		wantSame  bool
	}{
		{"rejected before registration", 42, rejected, false, true, false},
		{"already wrapped before registration", 42, wrappedRejected, false, true, true},
		{"already wrapped without ID", 0, wrappedRejected, false, true, true},
		{"shutdown after registration", 42, shutdown, false, true, false},
		{"no ID before registration", 0, rejected, false, true, false},
		{"no ID after registration", 0, shutdown, false, false, false},
		{"unclassified cancellation with live RPC", 42, context.Canceled, false, false, false},
		{"caller canceled", 42, context.Canceled, true, false, false},
		{"deadline exceeded", 42, context.DeadlineExceeded, false, false, false},
		{"unrelated unavailable", 42, merr.ErrServiceUnavailable, false, true, true},
		{"other failure", 42, merr.ErrCollectionNotFound, false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.cancel {
				cancel()
			}
			bc := meta.NewMockBroadcastAPIImpl()
			bc.BroadcastErr = tc.err
			err := server.broadcastManualFlush(ctx, bc, coll, tc.msgID)
			require.Equal(t, tc.wantRetry, merr.IsRetryableErr(err))
			if tc.wantSame {
				require.Equal(t, tc.err, err)
			}
			if tc.wantRetry {
				require.ErrorIs(t, err, merr.ErrServiceUnavailable)
			} else {
				require.ErrorIs(t, err, tc.err)
			}
		})
	}
}

func TestGetFlushStateZeroTimestamp(t *testing.T) {
	server := &Server{meta: &meta.Meta{}}
	server.stateCode.Store(commonpb.StateCode_Healthy)
	patch := mockey.Mock((*meta.Meta).GetHealthySegment).To(func(_ *meta.Meta, _ context.Context, id int64) *meta.SegmentInfo {
		if id == 1 {
			return &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{ID: id, State: commonpb.SegmentState_Growing}}
		}
		return nil
	}).Build()
	defer patch.UnPatch()
	for _, tc := range []struct {
		name     string
		segments []int64
		flushed  bool
	}{
		{"no_segments_or_checkpoint", nil, true},
		{"unflushed_segment", []int64{1}, false},
		{"retired_segment", []int64{2}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := server.GetFlushState(context.Background(), &datapb.GetFlushStateRequest{CollectionID: 100, SegmentIDs: tc.segments})
			require.NoError(t, err)
			require.NoError(t, merr.Error(resp.GetStatus()))
			require.Equal(t, tc.flushed, resp.GetFlushed())
		})
	}
}

func TestManualFlushIncludesFencedSourceAndSkipsRetiredAndPreparingTargets(t *testing.T) {
	ctx := t.Context()
	coll := &meta.CollectionInfo{
		ID:            101,
		DatabaseName:  "db",
		Schema:        &schemapb.CollectionSchema{Name: "split_coll"},
		VChannelNames: []string{"s_fenced", "s_retired", "t_preparing", "s_prep_src", "u_normal"},
		ShardInfos: []*etcdpb.CollectionShardInfo{
			{State: etcdpb.ShardState_ShardFenced},
			{State: etcdpb.ShardState_ShardRetired},
			{State: etcdpb.ShardState_ShardSplitTargetPreparing},
			{State: etcdpb.ShardState_ShardSplitSourcePreparing},
			{State: etcdpb.ShardState_ShardNormal},
		},
	}
	m := meta.NewEmptyTestMeta()
	m.Ctx = ctx
	m.MetaStore.PutCollection(coll)
	m.MetaStore.LoadChannelCheckpoints(map[string]*msgpb.MsgPosition{
		"s_fenced":   {MsgID: []byte{3}, Timestamp: 10},
		"s_prep_src": {MsgID: []byte{1}, Timestamp: 50},
		"u_normal":   {MsgID: []byte{2}, Timestamp: 60},
	})

	bc := &embeddedBroadcastAPI{}
	server := &Server{handler: &embeddedHandler{}, meta: m}
	server.stateCode.Store(commonpb.StateCode_Healthy)
	patchColl := mockey.Mock((*embeddedHandler).GetCollection).Return(coll, nil).Build()
	defer patchColl.UnPatch()

	var broadcasted []string
	patchBroadcast := mockey.Mock((*embeddedBroadcastAPI).Broadcast).To(func(_ *embeddedBroadcastAPI, _ context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
		broadcasted = append([]string(nil), msg.BroadcastHeader().VChannels...)
		return &types.BroadcastAppendResult{}, nil
	}).Build()
	defer patchBroadcast.UnPatch()

	res, err := server.flushCollection(ctx, &datapb.FlushRequest{CollectionID: coll.ID}, bc)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"s_fenced", "s_prep_src", "u_normal"}, broadcasted)
	require.Len(t, res.GetChannelCps(), 3)
	require.EqualValues(t, 10, res.GetChannelCps()["s_fenced"].GetTimestamp())
	require.EqualValues(t, 50, res.GetChannelCps()["s_prep_src"].GetTimestamp())
	require.EqualValues(t, 60, res.GetChannelCps()["u_normal"].GetTimestamp())

	// Streaming Flush returns FlushTs == 0 once AckSyncUp completes on all active/draining channels.
	stateResp, err := server.GetFlushState(ctx, &datapb.GetFlushStateRequest{CollectionID: coll.ID, FlushTs: res.GetFlushTs()})
	require.NoError(t, merr.Error(stateResp.GetStatus()))
	require.NoError(t, err)
	require.True(t, stateResp.GetFlushed())

	// Legacy non-zero FlushTs waits for s_fenced as well while it is still ShardFenced.
	stateResp, err = server.GetFlushState(ctx, &datapb.GetFlushStateRequest{CollectionID: coll.ID, FlushTs: 50})
	require.NoError(t, err)
	require.NoError(t, merr.Error(stateResp.GetStatus()))
	require.False(t, stateResp.GetFlushed())

	m.MetaStore.LoadChannelCheckpoints(map[string]*msgpb.MsgPosition{
		"s_fenced":   {MsgID: []byte{4}, Timestamp: 50},
		"s_prep_src": {MsgID: []byte{1}, Timestamp: 50},
		"u_normal":   {MsgID: []byte{2}, Timestamp: 60},
	})
	stateResp, err = server.GetFlushState(ctx, &datapb.GetFlushStateRequest{CollectionID: coll.ID, FlushTs: 50})
	require.NoError(t, err)
	require.NoError(t, merr.Error(stateResp.GetStatus()))
	require.True(t, stateResp.GetFlushed())

	stateResp, err = server.GetFlushState(ctx, &datapb.GetFlushStateRequest{CollectionID: coll.ID, FlushTs: 55})
	require.NoError(t, err)
	require.NoError(t, merr.Error(stateResp.GetStatus()))
	require.False(t, stateResp.GetFlushed())
}
