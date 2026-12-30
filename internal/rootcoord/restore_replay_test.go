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
	"github.com/stretchr/testify/require"

	kvrootcoord "github.com/milvus-io/milvus/internal/metastore/kv/rootcoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/channel"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/internal/util/proxyutil"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func (*retirementCoord) DropCollectionDataView(context.Context, int64) error {
	panic("mock with mockey")
}

func TestRestoreReplayDropCollection(t *testing.T) {
	mockey.PatchConvey("a permanent replica failure keeps the target until replicated DropCollection", t, func() {
		ctx := t.Context()
		cb, mt, _ := replayRestoringTarget(t)
		require.NoError(t, cb.FailRestoreCollection(ctx, 100))
		channel.ResetStaticPChannelStatsManager()
		mt, err := NewMetaTable(ctx, mt.catalog, nil)
		require.NoError(t, err)
		cb.meta = mt
		coll := mt.collID2Meta[100]
		require.Equal(t, etcdpb.CollectionState_CollectionRestoreFailed, coll.State)
		require.ErrorIs(t, cb.CheckRestoreTargetAbsent(ctx, coll.DBName, coll.Name), merr.ErrParameterInvalid)
		require.Equal(t, 1, mt.availableCollectionCount)
		channels := coll.VirtualChannelNames
		control := funcutil.GetControlChannel("replica")
		raw := message.NewDropCollectionMessageBuilderV1().WithHeader(&message.DropCollectionMessageHeader{CollectionId: 100, DbId: 1}).
			WithBody(&message.DropCollectionRequest{CollectionID: 100, CollectionName: "wal_schema"}).
			WithBroadcast(append(channels, control), message.OptBuildBroadcastAckSyncUp()).MustBuildBroadcast().WithBroadcastID(11)
		result := message.BroadcastResultDropCollectionMessageV1{
			Message: message.MustAsBroadcastDropCollectionMessageV1(replicatedShard(raw, control, 200).IntoBroadcastMutableMessage()),
			Results: map[string]*message.AppendResult{control: {TimeTick: 200}, channels[0]: {TimeTick: 201}, channels[1]: {TimeTick: 202}},
		}
		sub := mockey.Mock(registry.CallMessageAckCallback).Return(nil).Build()
		drop := mockey.Mock((*retirementCoord).DropVirtualChannel).Return(&datapb.DropVirtualChannelResponse{Status: merr.Success()}, nil).Build()
		views := mockey.Mock((*retirementCoord).DropCollectionDataView).Return(merr.ErrServiceUnavailable).Build()
		refresh := mockey.Mock((*proxyutil.ProxyClientManager).RefreshPolicyInfoCache).Return(nil).Build()
		require.NotNil(t, result.Message.ReplicateHeader())
		alter := mockey.Mock((*kvrootcoord.Catalog).AlterCollection).Return(merr.ErrServiceUnavailable).Build()
		require.ErrorIs(t, cb.dropCollectionV1AckCallback(ctx, result), merr.ErrServiceUnavailable)
		require.Equal(t, etcdpb.CollectionState_CollectionRestoreFailed, mt.collID2Meta[100].State)
		require.Zero(t, views.Times())
		require.Equal(t, 1, mt.availableCollectionCount)
		alter.UnPatch()
		require.ErrorIs(t, cb.dropCollectionV1AckCallback(ctx, result), merr.ErrServiceUnavailable)
		require.Equal(t, etcdpb.CollectionState_CollectionDropping, mt.collID2Meta[100].State)
		require.Equal(t, 6, sub.Times())
		require.Equal(t, 1, views.Times())
		views.Return(nil)
		drop.Return(nil, merr.ErrServiceUnavailable)
		require.ErrorIs(t, cb.dropCollectionV1AckCallback(ctx, result), merr.ErrServiceUnavailable)
		drop.Return(&datapb.DropVirtualChannelResponse{Status: merr.Success()}, nil)
		before := drop.Times()
		require.NoError(t, cb.dropCollectionV1AckCallback(ctx, result))
		require.Equal(t, before+2, drop.Times())
		require.Equal(t, 1, refresh.Times())
		require.Zero(t, mt.availableCollectionCount)
		require.Zero(t, mt.generalCnt)
		require.NoError(t, cb.CheckRestoreTargetAbsent(ctx, coll.DBName, coll.Name))
		require.NoError(t, mt.RemoveCollection(ctx, 100, 300))
		before = views.Times()
		refresh.Return(merr.ErrServiceUnavailable) // Policy refresh is best effort.
		require.NoError(t, cb.dropCollectionV1AckCallback(ctx, result))
		require.NotContains(t, mt.collID2Meta, int64(100))
		require.Equal(t, before+1, views.Times(), "cleanup retries even after tombstone removal")
	})
}

func TestRestoreDropSerializesWithCompletion(t *testing.T) {
	mockey.PatchConvey("completion cannot overwrite a durable drop before publication", t, func() {
		ctx := t.Context()
		_, mt, _ := replayRestoringTarget(t)
		done := make(chan error, 1)
		var save func(*MetaTable, context.Context, *model.Collection, Timestamp) error
		mockey.Mock((*MetaTable).saveCollectionDroppingLocked).Origin(&save).To(func(m *MetaTable, ctx context.Context, coll *model.Collection, ts Timestamp) error {
			if err := save(m, ctx, coll, ts); err != nil {
				return err
			}
			// A shared lock here would let completion queue for the gap
			// between the catalog write and publication in collID2Meta.
			if m.ddLock.TryRLock() {
				m.ddLock.RUnlock()
				t.Fatal("drop persisted without the exclusive metadata lock")
			}
			started := make(chan struct{})
			go func() {
				close(started)
				done <- m.CompleteRestoreCollection(ctx, 100)
			}()
			<-started
			return nil
		}).Build()
		require.NoError(t, mt.DropCollection(ctx, 100, 200))
		require.ErrorIs(t, <-done, merr.ErrServiceNotReady)
		coll := mt.collID2Meta[100]
		durable, err := mt.catalog.GetCollectionByID(ctx, coll.DBID, typeutil.MaxTimestamp, 100)
		require.NoError(t, err)
		require.Equal(t, etcdpb.CollectionState_CollectionDropping, durable.State)
		require.Equal(t, durable.State, coll.State)
		require.Equal(t, durable.UpdateTimestamp, coll.UpdateTimestamp)
	})
}
