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
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/channel"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestRootCoordRejectsDDLsDuringActiveShardSplit(t *testing.T) {
	ctx := t.Context()
	catalog := mocks.NewRootCoordCatalog(t)
	mt := newViewTestMetaTable(t, catalog)
	coll := newViewTestCollection()
	coll.State = etcdpb.CollectionState_CollectionCreated
	coll.ShardModulus = 2
	coll.VirtualChannelNames = []string{"p0_100v0", "p1_100v1", "p2_100v2"}
	coll.PhysicalChannelNames = []string{"p0", "p1", "p2"}
	coll.ShardInfos = map[string]*model.ShardInfo{
		"p0_100v0": {PChannelName: "p0", VChannelName: "p0_100v0", State: etcdpb.ShardState_ShardSplitSourcePreparing},
		"p1_100v1": {PChannelName: "p1", VChannelName: "p1_100v1", State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{0}},
		"p2_100v2": {PChannelName: "p2", VChannelName: "p2_100v2", State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{1}},
	}
	mt.names.createDbIfNotExist(viewTestDBName)
	mt.aliases.createDbIfNotExist(viewTestDBName)
	mt.names.insert(viewTestDBName, coll.Name, viewTestCollID)
	mt.setCollectionLocked(coll)

	core := newTestCore(withValidMixCoord(), withValidProxyManager(), withTsoAllocator(withOkTso(t)), withMeta(mt))
	transport := mock_broadcaster.NewMockBroadcastAPI(t)
	transport.EXPECT().Close().Return().Maybe()
	patch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).Return(transport, nil).Build()
	defer patch.UnPatch()

	// RenameCollection rejected via RootCoord's own MetaTable state.
	err := core.broadcastAlterCollectionForRenameCollection(ctx, &milvuspb.RenameCollectionRequest{
		DbName:    viewTestDBName,
		OldName:   coll.Name,
		NewDBName: viewTestDBName,
		NewName:   coll.Name + "_renamed",
	})
	require.ErrorIs(t, err, merr.ErrServiceNotReady)

	// Non-schema property alter rejected.
	err = core.broadcastAlterCollectionForAlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         viewTestDBName,
		CollectionName: coll.Name,
		Properties:     []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "10"}},
	})
	require.ErrorIs(t, err, merr.ErrServiceNotReady)

	// Dynamic field toggle alter rejected.
	err = core.broadcastAlterCollectionForAlterDynamicField(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         viewTestDBName,
		CollectionName: coll.Name,
		Properties:     []*commonpb.KeyValuePair{{Key: "dynamicfield.enabled", Value: "true"}},
	}, true)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)

	// AddCollectionField, AddCollectionStructField, AlterCollectionField, AlterCollectionSchema, AlterFunction rejected.
	err = core.broadcastAlterCollectionForAddField(ctx, &milvuspb.AddCollectionFieldRequest{
		DbName:         viewTestDBName,
		CollectionName: coll.Name,
	})
	require.ErrorIs(t, err, merr.ErrServiceNotReady)

	err = core.broadcastAlterCollectionForAddStructField(ctx, &milvuspb.AddCollectionStructFieldRequest{
		DbName:         viewTestDBName,
		CollectionName: coll.Name,
	})
	require.ErrorIs(t, err, merr.ErrServiceNotReady)

	err = core.broadcastAlterCollectionV2ForAlterCollectionField(ctx, &milvuspb.AlterCollectionFieldRequest{
		DbName:         viewTestDBName,
		CollectionName: coll.Name,
	})
	require.ErrorIs(t, err, merr.ErrServiceNotReady)

	err = core.broadcastAlterCollectionSchema(ctx, &milvuspb.AlterCollectionSchemaRequest{
		DbName:         viewTestDBName,
		CollectionName: coll.Name,
		Action:         &milvuspb.AlterCollectionSchemaRequest_Action{},
	})
	require.ErrorIs(t, err, merr.ErrServiceNotReady)

	err = core.broadcastAlterCollectionForAlterFunction(ctx, &milvuspb.AlterCollectionFunctionRequest{
		DbName:         viewTestDBName,
		CollectionName: coll.Name,
	})
	require.ErrorIs(t, err, merr.ErrServiceNotReady)

	// DropPartition and TruncateCollection rejected.
	err = core.broadcastDropPartition(ctx, &milvuspb.DropPartitionRequest{
		DbName:         viewTestDBName,
		CollectionName: coll.Name,
		PartitionName:  "p1",
	})
	require.ErrorIs(t, err, merr.ErrServiceNotReady)

	err = core.broadcastTruncateCollection(ctx, &milvuspb.TruncateCollectionRequest{
		DbName:         viewTestDBName,
		CollectionName: coll.Name,
	})
	require.ErrorIs(t, err, merr.ErrServiceNotReady)

	// Normal (non-splitting) collection passes checkCollectionSplitOperation.
	require.NoError(t, checkCollectionSplitOperation(nil, "AlterCollection"))
	require.NoError(t, checkCollectionSplitOperation(&model.Collection{CollectionID: 1}, "AlterCollection"))

	// CreatePartition remains allowed during Preparing (and idempotently ignores existing partitions),
	// while post-lock alias repoint to a different collection fails closed with ErrServiceNotReady.
	existingPartName := coll.Partitions[0].PartitionName
	mt.partitionName2ID[coll.CollectionID] = map[string]int64{
		existingPartName: coll.Partitions[0].PartitionID,
	}
	existingPartID, err := core.broadcastCreatePartition(ctx, &milvuspb.CreatePartitionRequest{
		DbName:         viewTestDBName,
		CollectionName: coll.Name,
		PartitionName:  existingPartName,
	})
	require.ErrorIs(t, err, errIgnoerdCreatePartition)
	require.Equal(t, coll.Partitions[0].PartitionID, existingPartID)

	// Alias repointed between pre-lock lookup and lock acquisition is caught by startBroadcastForCollectionDDL.
	otherColl := coll.Clone()
	otherColl.CollectionID = 777
	otherColl.Name = "other_coll"
	otherColl.ShardModulus = 0
	otherColl.ShardInfos = nil
	mt.names.insert(viewTestDBName, otherColl.Name, otherColl.CollectionID)
	mt.setCollectionLocked(otherColl)
	mt.aliases.insert(viewTestDBName, "moving_alias", otherColl.CollectionID)

	patch.UnPatch()
	repointPatch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(func(_ context.Context, _ ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
		mt.aliases.remove(viewTestDBName, "moving_alias")
		mt.aliases.insert(viewTestDBName, "moving_alias", coll.CollectionID)
		return transport, nil
	}).Build()
	defer repointPatch.UnPatch()

	_, err = core.broadcastCreatePartition(ctx, &milvuspb.CreatePartitionRequest{
		DbName:         viewTestDBName,
		CollectionName: "moving_alias",
		PartitionName:  "p_new",
	})
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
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

	prepRaw := message.NewPrepareShardSplitMessageBuilderV2().
		WithHeader(&message.PrepareShardSplitMessageHeader{
			CollectionId:         viewTestCollID,
			SplitTaskId:          9001,
			SourceVchannel:       src,
			TargetVchannels:      []string{t1, t2},
			ShardModulus:         2,
			FirstTargetResidues:  []uint32{0},
			SecondTargetResidues: []uint32{1},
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

	// Incomplete ACK (malformed target count) is rejected.
	badPrepRaw := message.NewPrepareShardSplitMessageBuilderV2().
		WithHeader(&message.PrepareShardSplitMessageHeader{
			CollectionId:    viewTestCollID,
			SplitTaskId:     9001,
			SourceVchannel:  src,
			TargetVchannels: []string{t1},
		}).
		WithBody(&message.PrepareShardSplitMessageBody{}).
		WithBroadcast([]string{src, t1, ctrl}).
		MustBuildBroadcast()
	require.ErrorIs(t, core.PrepareShardSplitV2AckCallback(ctx, message.BroadcastResultPrepareShardSplitMessageV2{
		Message: message.MustAsBroadcastPrepareShardSplitMessageV2(badPrepRaw),
		Results: map[string]*message.AppendResult{src: {TimeTick: 120}, t1: {TimeTick: 130}},
	}), merr.ErrDataIntegrity)

	// Prepare applies routing and keeps ShardsNum == 1 (generalCnt unchanged).
	require.NoError(t, core.PrepareShardSplitV2AckCallback(ctx, prepRes))
	require.Equal(t, partCount, mt.GetGeneralCount(ctx))
	require.Len(t, mt.GetPChannelInfo(ctx, "p0").GetCollections(), 1)
	require.Len(t, mt.GetPChannelInfo(ctx, "p1").GetCollections(), 1)
	require.Len(t, mt.GetPChannelInfo(ctx, "p2").GetCollections(), 1)

	updated, err := core.meta.GetCollectionByIDWithMaxTs(ctx, viewTestCollID)
	require.NoError(t, err)
	require.Equal(t, etcdpb.ShardState_ShardSplitSourcePreparing, updated.ShardInfos[src].State)
	require.Equal(t, etcdpb.ShardState_ShardSplitTargetPreparing, updated.ShardInfos[t1].State)
	require.Equal(t, []uint32{0}, updated.ShardInfos[t1].Residues)
	require.Equal(t, etcdpb.ShardState_ShardSplitTargetPreparing, updated.ShardInfos[t2].State)
	require.Equal(t, []uint32{1}, updated.ShardInfos[t2].Residues)

	// Idempotent replay while CollectionCreated succeeds without extra AlterCollection calls.
	require.NoError(t, core.PrepareShardSplitV2AckCallback(ctx, prepRes))

	// DropCollection ACK callback cascades DropCollectionShardSplit on mixCoord.
	var droppedHookID int64
	core.mixCoord = &splitDropMixCoordStub{
		MixCoord: core.mixCoord,
		onDrop: func(_ context.Context, cid int64) error {
			droppedHookID = cid
			return nil
		},
	}
	catalog.EXPECT().AlterCollection(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, false).Return(nil).Once()
	catalog.EXPECT().DeleteGrantByCollectionName(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()
	dropRaw := message.NewDropCollectionMessageBuilderV1().
		WithHeader(&message.DropCollectionMessageHeader{CollectionId: viewTestCollID, DbId: 1}).
		WithBody(&msgpb.DropCollectionRequest{DbName: viewTestDBName, CollectionName: coll.Name, CollectionID: viewTestCollID}).
		WithBroadcast([]string{ctrl}).
		MustBuildBroadcast()
	ackPatch := mockey.Mock(registry.CallMessageAckCallback).Return(nil).Build()
	defer ackPatch.UnPatch()
	ddlCB := &DDLCallback{Core: core}
	require.NoError(t, ddlCB.dropCollectionV1AckCallback(ctx, message.BroadcastResultDropCollectionMessageV1{
		Message: message.MustAsBroadcastDropCollectionMessageV1(dropRaw),
		Results: map[string]*message.AppendResult{ctrl: {TimeTick: 300}},
	}))
	require.EqualValues(t, viewTestCollID, droppedHookID)

	// Restoring collection returns ErrServiceNotReady; RestoreFailed/Dropping short-circuit cleanly.
	restoringColl := mt.collID2Meta[viewTestCollID].Clone()
	restoringColl.State = etcdpb.CollectionState_CollectionRestoring
	mt.setCollectionLocked(restoringColl)
	require.ErrorIs(t, core.PrepareShardSplitV2AckCallback(ctx, prepRes), merr.ErrServiceNotReady)

	restoreFailedColl := mt.collID2Meta[viewTestCollID].Clone()
	restoreFailedColl.State = etcdpb.CollectionState_CollectionRestoreFailed
	mt.setCollectionLocked(restoreFailedColl)
	require.NoError(t, core.PrepareShardSplitV2AckCallback(ctx, prepRes))

	droppingColl := mt.collID2Meta[viewTestCollID].Clone()
	droppingColl.State = etcdpb.CollectionState_CollectionDropping
	mt.setCollectionLocked(droppingColl)
	require.NoError(t, core.PrepareShardSplitV2AckCallback(ctx, prepRes))
}

type splitDropMixCoordStub struct {
	types.MixCoord
	onDrop func(context.Context, int64) error
}

func (s *splitDropMixCoordStub) DropCollectionDataView(context.Context, int64) error { return nil }
func (s *splitDropMixCoordStub) DropCollectionShardSplit(ctx context.Context, collectionID int64) error {
	return s.onDrop(ctx, collectionID)
}
