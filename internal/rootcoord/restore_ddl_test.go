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
	"testing"

	"github.com/bytedance/mockey"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	kvrootcoord "github.com/milvus-io/milvus/internal/metastore/kv/rootcoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestRestoreDDLCallbacks(t *testing.T) {
	mockey.PatchConvey("the replicated callbacks run before any side effects", t, func() {
		ctx := t.Context()
		cb, mt, _ := replayRestoringTarget(t)
		callbacks := map[string]func() error{
			"CreateCollection": func() error {
				raw := message.NewCreateCollectionMessageBuilderV1().WithHeader(&message.CreateCollectionMessageHeader{CollectionId: 100}).
					WithBody(&message.CreateCollectionRequest{}).WithBroadcast([]string{"replica_100v0"}).
					MustBuildBroadcast().OverwriteBroadcastHeader(7, message.NewExclusiveCollectionNameResourceKey("default", "target"))
				return cb.createCollectionV1AckCallback(ctx, message.BroadcastResultCreateCollectionMessageV1{Message: message.MustAsBroadcastCreateCollectionMessageV1(raw)})
			},
			"AlterCollection": func() error {
				raw := message.NewAlterCollectionMessageBuilderV2().WithHeader(&message.AlterCollectionMessageHeader{CollectionId: 100}).
					WithBody(&message.AlterCollectionMessageBody{}).WithBroadcast([]string{"replica_100v0"}).
					MustBuildBroadcast().OverwriteBroadcastHeader(7, message.NewExclusiveCollectionNameResourceKey("default", "target"))
				return cb.alterCollectionV2AckCallback(ctx, message.BroadcastResultAlterCollectionMessageV2{Message: message.MustAsBroadcastAlterCollectionMessageV2(raw)})
			},
			"AlterAlias": func() error {
				raw := message.NewAlterAliasMessageBuilderV2().WithHeader(&message.AlterAliasMessageHeader{CollectionId: 100}).
					WithBody(&message.AlterAliasMessageBody{}).WithBroadcast([]string{"replica_100v0"}).
					MustBuildBroadcast().OverwriteBroadcastHeader(7, message.NewExclusiveCollectionNameResourceKey("default", "target"))
				return cb.alterAliasV2AckCallback(ctx, message.BroadcastResultAlterAliasMessageV2{Message: message.MustAsBroadcastAlterAliasMessageV2(raw)})
			},
			"CreatePartition": func() error {
				raw := message.NewCreatePartitionMessageBuilderV1().WithHeader(&message.CreatePartitionMessageHeader{CollectionId: 100}).
					WithBody(&message.CreatePartitionRequest{}).WithBroadcast([]string{"replica_100v0"}).
					MustBuildBroadcast().OverwriteBroadcastHeader(7, message.NewExclusiveCollectionNameResourceKey("default", "target"))
				return cb.createPartitionV1AckCallback(ctx, message.BroadcastResultCreatePartitionMessageV1{Message: message.MustAsBroadcastCreatePartitionMessageV1(raw)})
			},
			"DropPartition": func() error {
				raw := message.NewDropPartitionMessageBuilderV1().WithHeader(&message.DropPartitionMessageHeader{CollectionId: 100}).
					WithBody(&message.DropPartitionRequest{}).WithBroadcast([]string{"replica_100v0"}).
					MustBuildBroadcast().OverwriteBroadcastHeader(7, message.NewExclusiveCollectionNameResourceKey("default", "target"))
				return cb.dropPartitionV1AckCallback(ctx, message.BroadcastResultDropPartitionMessageV1{Message: message.MustAsBroadcastDropPartitionMessageV1(raw)})
			},
			"TruncateCollection": func() error {
				raw := message.NewTruncateCollectionMessageBuilderV2().WithHeader(&message.TruncateCollectionMessageHeader{CollectionId: 100}).
					WithBody(&message.TruncateCollectionMessageBody{}).WithBroadcast([]string{"replica_100v0"}).
					MustBuildBroadcast().OverwriteBroadcastHeader(7, message.NewExclusiveCollectionNameResourceKey("default", "target"))
				return cb.truncateCollectionV2AckCallback(ctx, message.BroadcastResultTruncateCollectionMessageV2{Message: message.MustAsBroadcastTruncateCollectionMessageV2(raw)})
			},
		}
		for _, state := range []etcdpb.CollectionState{etcdpb.CollectionState_CollectionRestoring, etcdpb.CollectionState_CollectionRestoreFailed} {
			if state == etcdpb.CollectionState_CollectionRestoreFailed {
				require.NoError(t, cb.FailRestoreCollection(ctx, 100))
			}
			before := testutil.ToFloat64(metrics.RestoreFailedDDLSkipped)
			for name, invoke := range callbacks {
				err := invoke()
				if state == etcdpb.CollectionState_CollectionRestoring {
					require.ErrorIs(t, err, merr.ErrServiceNotReady, name)
				} else {
					require.NoError(t, err, name)
				}
			}
			expected := before
			if state == etcdpb.CollectionState_CollectionRestoreFailed {
				expected += float64(len(callbacks))
			}
			require.Equal(t, expected, testutil.ToFloat64(metrics.RestoreFailedDDLSkipped))
		}
		require.Equal(t, etcdpb.CollectionState_CollectionRestoreFailed, mt.collID2Meta[100].State)
	})
}

func TestRestoreFailureLifecycle(t *testing.T) {
	mockey.PatchConvey("failed targets remain reserved and unavailable until a normal drop", t, func() {
		cb, mt, _ := replayRestoringTarget(t)
		ctx := t.Context()
		patch := mockey.Mock((*kvrootcoord.Catalog).AlterCollection).Return(merr.ErrServiceUnavailable).Build()
		require.ErrorIs(t, cb.FailRestoreCollection(ctx, 100), merr.ErrServiceUnavailable)
		current, _ := mt.CollectionSource().GetCollection(100)
		require.True(t, current.IsRestoring())
		patch.UnPatch()
		require.NoError(t, cb.FailRestoreCollection(ctx, 100))
		require.NoError(t, cb.FailRestoreCollection(ctx, 100))
		require.ErrorIs(t, cb.CompleteRestoreCollection(ctx, 100), merr.ErrServiceNotReady)
		require.ErrorIs(t, cb.FailRestoreCollection(ctx, 101), merr.ErrCollectionNotFound)
		require.ErrorIs(t, cb.CompleteRestoreCollection(ctx, 101), merr.ErrCollectionNotFound)
		failed, _ := mt.CollectionSource().GetCollection(100)
		require.True(t, failed.IsRestoreFailed())
		require.True(t, current.IsRestoring())
		require.False(t, failed.IsCreated())
		_, err := mt.GetCollectionByName(ctx, failed.DatabaseName, failed.Schema.GetName(), ^uint64(0), false)
		require.ErrorIs(t, err, merr.ErrCollectionNotFound)
		require.ErrorIs(t, cb.CheckRestoreTargetAbsent(ctx, failed.DatabaseName, failed.Schema.GetName()), merr.ErrParameterInvalid)
		valid, err := cb.ValidateDataViewCollectionForRecovery(ctx, 100)
		require.NoError(t, err)
		require.True(t, valid)
		dropped, err := cb.IsCollectionDropped(ctx, 100)
		require.NoError(t, err)
		require.False(t, dropped)
		task := &dropCollectionTask{Core: cb.Core, Req: &milvuspb.DropCollectionRequest{DbName: failed.DatabaseName, CollectionName: failed.Schema.GetName()}}
		require.NoError(t, task.Prepare(ctx))
		require.EqualValues(t, 100, task.header.GetCollectionId())
		require.NoError(t, mt.DropCollection(ctx, 100, 300))
		require.NoError(t, cb.FailRestoreCollection(ctx, 100))
		require.NoError(t, cb.CheckRestoreTargetAbsent(ctx, failed.DatabaseName, failed.Schema.GetName()))
		require.Equal(t, etcdpb.CollectionState_CollectionDropping, mt.collID2Meta[100].State)
	})
	mt := &MetaTable{dbName2Meta: map[string]*model.Database{"other": {ID: 2, Name: "other"}}, collID2Meta: map[int64]*model.Collection{100: {CollectionID: 100, DBName: "other", State: etcdpb.CollectionState_CollectionRestoreFailed}}}
	require.ErrorIs(t, mt.CheckIfDatabaseDroppable(t.Context(), &milvuspb.DropDatabaseRequest{DbName: "other"}), merr.ErrParameterInvalid)
	mt.collID2Meta[100].State = etcdpb.CollectionState_CollectionCreated
	require.ErrorIs(t, mt.FailRestoreCollection(t.Context(), 100), merr.ErrServiceNotReady)
	mt.collID2Meta[100].State = etcdpb.CollectionState_CollectionDropped
	require.NoError(t, mt.FailRestoreCollection(t.Context(), 100))
	require.ErrorIs(t, mt.CompleteRestoreCollection(t.Context(), 100), merr.ErrServiceNotReady)
}
