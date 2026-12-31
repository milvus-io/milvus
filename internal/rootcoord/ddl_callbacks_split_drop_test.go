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

package rootcoord

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/channel"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type dropSplitRecorder struct {
	SplitCoordinator
	beginCalls    int
	completeCalls int
	beginErr      error
	collection    int64
	err           error
}

func (r *dropSplitRecorder) BeginDroppedShardSplit(_ context.Context, collection int64) error {
	r.beginCalls++
	r.collection = collection
	return r.beginErr
}

func (r *dropSplitRecorder) CompleteDroppedShardSplit(_ context.Context, collection int64) error {
	r.completeCalls++
	r.collection = collection
	return r.err
}

func TestDropSplitUsesEachLocalWALResult(t *testing.T) {
	core := newTestCore(withValidMixCoord(), withValidProxyManager(), withTsoAllocator(withOkTso(t)))
	pending := merr.WrapErrServiceUnavailableMsg("split task cleanup failed")
	split := &dropSplitRecorder{err: pending}
	core.SetSplitCoordinator(split)
	callback := &DDLCallback{Core: core}
	channels := []string{"p_19v0", "q_19v1", "r_19v2"}
	raw := message.NewDropCollectionMessageBuilderV1().WithHeader(&message.DropCollectionMessageHeader{CollectionId: 19}).
		WithBody(&msgpb.DropCollectionRequest{CollectionID: 19, CollectionName: "split", DbName: "db"}).
		WithBroadcast(channels).MustBuildBroadcast()
	result := message.BroadcastResultDropCollectionMessageV1{
		Message: message.MustAsBroadcastDropCollectionMessageV1(raw),
		Results: map[string]*message.AppendResult{channels[0]: {TimeTick: 51}, channels[1]: {TimeTick: 49}, channels[2]: {TimeTick: 92}},
	}
	// If the coordinator loses the request before the ordinary broadcast is
	// durable, Drop has made no persistent change to the running split.
	beforeSave := merr.WrapErrServiceUnavailableMsg("broadcast task was not persisted")
	transport := mock_broadcaster.NewMockBroadcastAPI(t)
	transport.EXPECT().Broadcast(mock.Anything, raw).Return(nil, beforeSave)
	api := &splitAdmissionBroadcast{BroadcastAPI: transport, coord: split}
	_, err := api.Broadcast(t.Context(), raw)
	require.ErrorIs(t, err, beforeSave)
	require.Zero(t, split.beginCalls)

	// Once journalled, both preemption and final cleanup failures surface
	// from the replayable callback and are retried before Drop completes.
	split.beginErr = beforeSave
	require.ErrorIs(t, callback.dropCollectionV1AckCallback(t.Context(), result), beforeSave)
	require.Zero(t, split.completeCalls)
	split.beginErr = nil
	require.ErrorIs(t, callback.dropCollectionV1AckCallback(t.Context(), result), pending)
	require.EqualValues(t, 19, split.collection)
	require.Equal(t, 1, split.completeCalls)
	split.err = nil
	require.NoError(t, callback.dropCollectionV1AckCallback(t.Context(), result))
	require.Equal(t, 3, split.beginCalls)
	require.Equal(t, 2, split.completeCalls)
}

type splitOpChecker struct {
	SplitCoordinator
	checkedColl int64
	checkedOp   string
	err         error
}

func (c *splitOpChecker) CheckShardSplitOperation(_ context.Context, collection int64, op string) error {
	c.checkedColl = collection
	c.checkedOp = op
	return c.err
}

func TestSplitAdmissionBroadcastRejectsNonSchemaAlterCollection(t *testing.T) {
	checker := &splitOpChecker{err: merr.WrapErrServiceNotReadyMsg("splitting")}
	transport := mock_broadcaster.NewMockBroadcastAPI(t)
	api := &splitAdmissionBroadcast{BroadcastAPI: transport, coord: checker}

	// Non-schema property change (e.g., collection properties / load config) must be rejected.
	alterProp := message.NewAlterCollectionMessageBuilderV2().
		WithHeader(&message.AlterCollectionMessageHeader{
			CollectionId: 42,
			UpdateMask:   &fieldmaskpb.FieldMask{Paths: []string{message.FieldMaskCollectionProperties}},
		}).
		WithBody(&message.AlterCollectionMessageBody{}).
		WithBroadcast([]string{"p_42v0"}).MustBuildBroadcast()
	_, err := api.Broadcast(t.Context(), alterProp)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	require.True(t, errors.Is(err, broadcaster.ErrBroadcastTaskNotCreated))
	require.EqualValues(t, 42, checker.checkedColl)
	require.Equal(t, "AlterCollection", checker.checkedOp)

	// RenameCollection bypasses startBroadcastWithCollectionLock and checks CheckShardSplitOperation directly.
	catalog := mocks.NewRootCoordCatalog(t)
	mt := newViewTestMetaTable(t, catalog)
	coll := newViewTestCollection()
	coll.State = etcdpb.CollectionState_CollectionCreated
	mt.names.createDbIfNotExist(viewTestDBName)
	mt.aliases.createDbIfNotExist(viewTestDBName)
	mt.names.insert(viewTestDBName, coll.Name, viewTestCollID)
	mt.setCollectionLocked(coll)

	core := newTestCore(withValidMixCoord(), withValidProxyManager(), withTsoAllocator(withOkTso(t)), withMeta(mt))
	core.SetSplitCoordinator(checker)
	renameTransport := mock_broadcaster.NewMockBroadcastAPI(t)
	renameTransport.EXPECT().Close().Return().Once()
	patch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).Return(renameTransport, nil).Build()
	defer patch.UnPatch()

	err = core.broadcastAlterCollectionForRenameCollection(t.Context(), &milvuspb.RenameCollectionRequest{
		DbName:    viewTestDBName,
		OldName:   coll.Name,
		NewDBName: viewTestDBName,
		NewName:   coll.Name + "_renamed",
	})
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	require.EqualValues(t, viewTestCollID, checker.checkedColl)
	require.Equal(t, "RenameCollection", checker.checkedOp)
}

type prepareAckRecorder struct {
	SplitCoordinator
	observeCalls int
	observeErr   error
}

func (r *prepareAckRecorder) ObserveShardSplitAck(_ context.Context, _ message.BasicMessage) error {
	r.observeCalls++
	return r.observeErr
}

func TestPrepareShardSplitAckCallbackAndEdgeCases(t *testing.T) {
	ctx := t.Context()
	channel.ResetStaticPChannelStatsManager()
	channel.RecoverPChannelStatsManager(nil)

	catalog := mocks.NewRootCoordCatalog(t)
	catalog.EXPECT().AlterCollection(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, false).Return(nil).Once()
	mt := newViewTestMetaTable(t, catalog)

	src, t1, t2 := "p0_100v0", "p1_100v1", "p2_100v2"
	ctrl := funcutil.GetControlChannel("p0")
	coll := newViewTestCollection()
	coll.State = etcdpb.CollectionState_CollectionCreated
	coll.ShardsNum = 1
	coll.ShardModulus = 1
	coll.PhysicalChannelNames = []string{"p0"}
	coll.VirtualChannelNames = []string{src}
	coll.ShardInfos = map[string]*model.ShardInfo{
		src: {PChannelName: "p0", VChannelName: src, State: etcdpb.ShardState_ShardNormal, Residues: []uint32{0}},
	}
	mt.names.createDbIfNotExist(viewTestDBName)
	mt.aliases.createDbIfNotExist(viewTestDBName)
	mt.names.insert(viewTestDBName, coll.Name, viewTestCollID)
	mt.setCollectionLocked(coll)
	partCount := coll.GetPartitionNum(true)
	mt.generalCnt = partCount * int(coll.ShardsNum)

	core := newTestCore(withValidMixCoord(), withValidProxyManager(), withTsoAllocator(withOkTso(t)), withMeta(mt))
	rec := &prepareAckRecorder{}
	core.SetSplitCoordinator(rec)
	cb := &DDLCallback{Core: core}

	prepRaw := message.NewPrepareShardSplitMessageBuilderV2().
		WithHeader(&message.PrepareShardSplitMessageHeader{
			CollectionId:    viewTestCollID,
			SplitTaskId:     9001,
			SourceVchannel:  src,
			TargetVchannels: []string{t1, t2},
		}).
		WithBody(&message.PrepareShardSplitMessageBody{}).
		WithBroadcast([]string{src, t1, t2, ctrl}).
		MustBuildBroadcast()
	prepRes := message.BroadcastResultPrepareShardSplitMessageV2{
		Message: message.MustAsBroadcastPrepareShardSplitMessageV2(prepRaw),
		Results: map[string]*message.AppendResult{
			src:  {TimeTick: 120},
			t1:   {TimeTick: 130},
			t2:   {TimeTick: 135},
			ctrl: {TimeTick: 140},
		},
	}

	// Incomplete ACK is rejected.
	require.ErrorIs(t, cb.prepareShardSplitV2AckCallback(ctx, message.BroadcastResultPrepareShardSplitMessageV2{
		Message: prepRes.Message,
		Results: map[string]*message.AppendResult{t1: {TimeTick: 130}},
	}), merr.ErrDataIntegrity)

	// Prepare applies routing, keeps ShardsNum == 1 (generalCnt unchanged), and invokes ObserveShardSplitAck.
	require.NoError(t, cb.prepareShardSplitV2AckCallback(ctx, prepRes))
	require.Equal(t, 1, rec.observeCalls)
	require.Equal(t, partCount, mt.GetGeneralCount(ctx))
	require.Len(t, mt.GetPChannelInfo(ctx, "p0").GetCollections(), 1)
	require.Len(t, mt.GetPChannelInfo(ctx, "p1").GetCollections(), 1)
	require.Len(t, mt.GetPChannelInfo(ctx, "p2").GetCollections(), 1)

	updated, err := core.meta.GetCollectionByIDWithMaxTs(ctx, viewTestCollID)
	require.NoError(t, err)
	require.Equal(t, etcdpb.ShardState_ShardSplitSourcePreparing, updated.ShardInfos[src].State)
	require.Equal(t, etcdpb.ShardState_ShardSplitTargetPreparing, updated.ShardInfos[t1].State)
	require.Equal(t, etcdpb.ShardState_ShardSplitTargetPreparing, updated.ShardInfos[t2].State)

	// Idempotent replay succeeds without extra AlterCollection calls.
	require.NoError(t, cb.prepareShardSplitV2AckCallback(ctx, prepRes))
	require.Equal(t, 2, rec.observeCalls)

	// Nil splitCoordinator is guarded cleanly without panicking.
	core.SetSplitCoordinator(nil)
	require.NoError(t, cb.prepareShardSplitV2AckCallback(ctx, prepRes))
	core.SetSplitCoordinator(rec)

	// Restoring collection returns ErrServiceNotReady; RestoreFailed/Dropping short-circuit cleanly.
	restoringColl := mt.collID2Meta[viewTestCollID].Clone()
	restoringColl.State = etcdpb.CollectionState_CollectionRestoring
	mt.setCollectionLocked(restoringColl)
	require.ErrorIs(t, cb.prepareShardSplitV2AckCallback(ctx, prepRes), merr.ErrServiceNotReady)

	restoreFailedColl := mt.collID2Meta[viewTestCollID].Clone()
	restoreFailedColl.State = etcdpb.CollectionState_CollectionRestoreFailed
	mt.setCollectionLocked(restoreFailedColl)
	require.NoError(t, cb.prepareShardSplitV2AckCallback(ctx, prepRes))

	droppingColl := mt.collID2Meta[viewTestCollID].Clone()
	droppingColl.State = etcdpb.CollectionState_CollectionDropping
	mt.setCollectionLocked(droppingColl)
	require.NoError(t, cb.prepareShardSplitV2AckCallback(ctx, prepRes))
}
