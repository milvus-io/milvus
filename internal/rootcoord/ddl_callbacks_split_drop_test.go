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

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_broadcaster"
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
	require.EqualValues(t, 42, checker.checkedColl)
	require.Equal(t, "AlterCollection", checker.checkedOp)

	// RenameCollection via AlterCollection message is also rejected.
	renameMsg := message.NewAlterCollectionMessageBuilderV2().
		WithHeader(&message.AlterCollectionMessageHeader{
			CollectionId: 43,
			UpdateMask:   &fieldmaskpb.FieldMask{Paths: []string{message.FieldMaskCollectionName}},
		}).
		WithBody(&message.AlterCollectionMessageBody{}).
		WithBroadcast([]string{"p_43v0"}).MustBuildBroadcast()
	_, err = api.Broadcast(t.Context(), renameMsg)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	require.EqualValues(t, 43, checker.checkedColl)
	require.Equal(t, "AlterCollection", checker.checkedOp)
}

type switchAckRecorder struct {
	SplitCoordinator
	persistedSwitchTick uint64
	resolveErr          error
	observedTick        uint64
}

func (r *switchAckRecorder) ResolveShardSplitSwitchTimeTick(_ context.Context, _ int64, _ string) (uint64, error) {
	return r.persistedSwitchTick, r.resolveErr
}

func (r *switchAckRecorder) ObserveShardSplitAck(_ context.Context, _ message.BasicMessage, tick uint64) error {
	r.observedTick = tick
	return nil
}

func TestSwitchShardSplitAckResolvesPersistedSwitchTimeTickWithoutExtra(t *testing.T) {
	ctx := t.Context()
	catalog := mocks.NewRootCoordCatalog(t)
	catalog.EXPECT().AlterCollection(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, false).Return(nil).Times(2)
	mt := newViewTestMetaTable(t, catalog)

	core := newTestCore(withValidMixCoord(), withValidProxyManager(), withTsoAllocator(withOkTso(t)), withMeta(mt))
	rec := &switchAckRecorder{persistedSwitchTick: 500}
	core.SetSplitCoordinator(rec)

	src := "p0_100v0"
	t1 := "p1_100v1"
	t2 := "p2_100v2"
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
	_, err := mt.ApplySplitRouting(ctx, viewTestCollID, shardSplitRoutingPrepare, src, []string{t1, t2}, 100)
	require.NoError(t, err)

	raw := message.NewSwitchShardSplitMessageBuilderV2().
		WithHeader(&message.SwitchShardSplitMessageHeader{
			CollectionId:    viewTestCollID,
			SplitTaskId:     9001,
			SourceVchannel:  src,
			TargetVchannels: []string{t1, t2},
		}).
		WithBody(&message.SwitchShardSplitMessageBody{}).
		WithBroadcast([]string{src, t1, t2, ctrl}).
		MustBuildBroadcast()

	// Consume-side AckedCheckpoints never populate Extra: source persisted
	// SwitchTimeTick=500 in VChannelBase and was redelivered at 520 (Extra=nil),
	// while target T1 committed at 510 (500 < 510 < 520).
	cb := &DDLCallback{Core: core}
	ackRes := message.BroadcastResultSwitchShardSplitMessageV2{
		Message: message.MustAsBroadcastSwitchShardSplitMessageV2(raw),
		Results: map[string]*message.AppendResult{
			src:  {TimeTick: 520, Extra: nil},
			t1:   {TimeTick: 510},
			t2:   {TimeTick: 515},
			ctrl: {TimeTick: 525},
		},
	}
	rec.resolveErr = merr.WrapErrServiceUnavailableMsg("etcd timeout")
	require.ErrorIs(t, cb.switchShardSplitV2AckCallback(ctx, ackRes), merr.ErrServiceUnavailable)
	rec.resolveErr = nil

	require.NoError(t, cb.switchShardSplitV2AckCallback(ctx, ackRes))
	require.EqualValues(t, 510, rec.observedTick)

	updated, err := core.meta.GetCollectionByIDWithMaxTs(ctx, viewTestCollID)
	require.NoError(t, err)
	require.Equal(t, etcdpb.ShardState_ShardFenced, updated.ShardInfos[src].State)
	require.Equal(t, etcdpb.ShardState_ShardNormal, updated.ShardInfos[t1].State)
	require.Equal(t, etcdpb.ShardState_ShardNormal, updated.ShardInfos[t2].State)
}
