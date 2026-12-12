// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package datacoord

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/metastore"
	dckv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	snkv "github.com/milvus-io/milvus/internal/metastore/kv/streamingnode"
	"github.com/milvus-io/milvus/internal/mocks/distributed/mock_streaming"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_broadcaster"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	streamtypes "github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func splitSourceWriter(t *testing.T, s *Server, task *datapb.ShardSplitTaskInfo) func(*streamingpb.VChannelSplitState) {
	t.Helper()
	ctx := t.Context()
	sn := snkv.NewCataLog(s.meta.Catalog.(*dckv.Catalog).MetaKv)
	s.meta.StreamingNodeCatalog = sn
	src := task.SourceVchannel
	channel := funcutil.ToPhysicalChannel(src)
	writer, err := sn.ClaimRecoveryWriter(ctx, channel, 1)
	require.NoError(t, err)
	return func(state *streamingpb.VChannelSplitState) {
		t.Helper()
		base := &streamingpb.VChannelMeta{Vchannel: src, CollectionInfo: &streamingpb.CollectionInfoOfVChannel{CollectionId: task.CollectionId}, CheckpointTimeTick: 100, Split: state}
		require.NoError(t, writer.SaveRecoverySnapshot(ctx, channel, &metastore.WALRecoverySnapshot{VChannelBaseMetas: map[string]*streamingpb.VChannelMeta{src: base}}))
	}
}

func TestShardSplitPreflushRejoinsFirstLocalReceiptAfterAmbiguousBroadcast(t *testing.T) {
	s, task, _, _ := splitFixture(t)
	ctx := t.Context()
	task.State = datapb.ShardSplitTaskState_ShardSplitSyncingSecondary
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
	save := splitSourceWriter(t, s, task)
	bc := mock_broadcaster.NewMockBroadcastAPI(t)
	bc.EXPECT().Close().Return()
	open := mockey.Mock((*ddl.Callbacks).StartLocalFlushBroadcast).Return(bc, nil).Build()
	defer open.UnPatch()
	require.ErrorIs(t, s.preflushSplit(ctx, task), merr.ErrServiceNotReady)
	save(&streamingpb.VChannelSplitState{SplitTaskId: task.TaskId, State: etcdpb.ShardState_ShardPreparingSplit, SourceVchannel: task.SourceVchannel, Preflush: &streamingpb.ShardSplitPreflushCheckpoint{Round: 1, TimeTick: 53, SealedSegmentIds: []int64{11}}})
	lost := merr.WrapErrServiceUnavailableMsg("ack transport lost after source flush")
	bc.EXPECT().Broadcast(ctx, mock.Anything).Return(nil, lost).Once()
	require.ErrorIs(t, s.preflushSplit(ctx, task), lost)
	bc.EXPECT().Broadcast(ctx, mock.Anything).Return(&streamtypes.BroadcastAppendResult{}, nil).Once()
	require.ErrorIs(t, s.preflushSplit(ctx, task), merr.ErrDataIntegrity)
	require.NoError(t, s.meta.RecoverShardSplits(ctx))
	current := activeSplitTask(t, s, task.CollectionId)
	require.Zero(t, current.PreflushCount)
	checkRound := mock.MatchedBy(func(msg message.BroadcastMutableMessage) bool {
		h := message.MustAsBroadcastManualFlushMessageV2(msg).Header()
		return msg.IsUnreplicable() && msg.BroadcastHeader().AckMode == message.BroadcastAckModeSyncUp && h.GetSplitTaskId() == task.TaskId && h.GetSplitPreflushRound() == 1
	})
	bc.EXPECT().Broadcast(ctx, checkRound).Return(&streamtypes.BroadcastAppendResult{AppendResults: map[string]*streamtypes.AppendResult{task.SourceVchannel: {TimeTick: 90}}}, nil).Once()
	require.NoError(t, s.preflushSplit(ctx, current))
	saved, err := s.meta.Catalog.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.EqualValues(t, 1, saved.PreflushCount)
	require.EqualValues(t, 53, saved.PreflushTimeTick)
}

func TestShardSplitRetirementWaitsForSourceTombstoneAndPublication(t *testing.T) {
	s, task, _, _ := splitFixture(t)
	ctx := t.Context()
	task.State = datapb.ShardSplitTaskState_ShardSplitRetiringSource
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
	save := splitSourceWriter(t, s, task)
	wal := mock_streaming.NewMockWALAccesser(t)
	stream := mockey.Mock(streaming.WAL).Return(wal).Build()
	defer stream.UnPatch()
	lost := merr.WrapErrServiceUnavailableMsg("retire append response lost")
	wal.EXPECT().RawAppend(ctx, mock.MatchedBy(func(msg message.MutableMessage) bool {
		h := message.MustAsMutableRetireSplitShardMessageV2(msg).Header()
		return msg.VChannel() == task.SourceVchannel && h.GetSplitTaskId() == task.TaskId
	})).Return(nil, lost).Once()
	require.ErrorIs(t, s.retireSplitSource(ctx, task), lost)
	save(&streamingpb.VChannelSplitState{SplitTaskId: task.TaskId, State: etcdpb.ShardState_ShardRetired, SourceVchannel: task.SourceVchannel, FenceTimeTick: 50, ActivateTimeTick: 70})
	require.NoError(t, s.meta.RecoverShardSplits(ctx))
	pending := merr.WrapErrServiceUnavailableMsg("routing update still pending")
	s.SetSplitRetirePublisher(func(context.Context, *datapb.ShardSplitTaskInfo) error { return pending })
	require.ErrorIs(t, s.retireSplitSource(ctx, task), pending)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitRetiringSource, activeSplitTask(t, s, task.CollectionId).State)
	s.SetSplitRetirePublisher(func(context.Context, *datapb.ShardSplitTaskInfo) error { return nil })
	require.NoError(t, s.retireSplitSource(ctx, task))
	tasks, err := s.meta.Catalog.ListShardSplitTasks(ctx)
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitDone, tasks[0].State)
}

func TestShardSplitPrepareBroadcastAfterLostAckReplaysOnce(t *testing.T) {
	s, task, _, _ := splitFixture(t)
	ctx := t.Context()
	task.State = datapb.ShardSplitTaskState_ShardSplitPreparing
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
	bc := mock_broadcaster.NewMockBroadcastAPI(t)
	bc.EXPECT().Close().Return()
	open := mockey.Mock((*ddl.Callbacks).StartBroadcastWithCollectionID).Return(bc, nil).Build()
	defer open.UnPatch()
	var persisted message.BroadcastPrepareSplitMessageV2
	lost := merr.WrapErrServiceUnavailableMsg("prepare persisted before caller saw the reply")
	bc.EXPECT().Broadcast(ctx, mock.Anything).RunAndReturn(func(_ context.Context, msg message.BroadcastMutableMessage) (*streamtypes.BroadcastAppendResult, error) {
		persisted = message.MustAsBroadcastPrepareSplitMessageV2(msg)
		require.Equal(t, task.SourceVchannel, persisted.Header().GetSourceVchannel())
		require.Equal(t, task.TargetVchannels, persisted.Header().GetTargetVchannels())
		require.Equal(t, message.BroadcastAckModeSyncUp, msg.BroadcastHeader().AckMode)
		return nil, lost
	}).Once()
	require.ErrorIs(t, s.broadcastShardSplit(ctx, task), lost)
	require.NoError(t, s.meta.RecoverShardSplits(ctx))
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitPreparing, activeSplitTask(t, s, task.CollectionId).State)
	require.NoError(t, s.ObserveShardSplitAck(ctx, persisted, 71))
	require.NoError(t, s.ObserveShardSplitAck(ctx, persisted, 79))
	require.NoError(t, s.broadcastShardSplit(ctx, task))
	saved, err := s.meta.Catalog.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitPreSplitCompacting, saved.State)
	require.EqualValues(t, 71, saved.PrepareTimeTick)
}
