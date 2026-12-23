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
	"fmt"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metacache"
	kvrootcoord "github.com/milvus-io/milvus/internal/metastore/kv/rootcoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/channel"
	"github.com/milvus-io/milvus/internal/util/proxyutil"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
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

func restoreRenameResult(id int64, tick uint64, updates *messagespb.AlterCollectionMessageUpdates, paths ...string) message.BroadcastResultAlterCollectionMessageV2 {
	msg := message.NewAlterCollectionMessageBuilderV2().WithHeader(&message.AlterCollectionMessageHeader{CollectionId: id, UpdateMask: &fieldmaskpb.FieldMask{Paths: paths}}).
		WithBody(&message.AlterCollectionMessageBody{Updates: updates}).WithBroadcast([]string{"replica_100v0"}, message.OptBuildBroadcastAckSyncUp()).MustBuildBroadcast()
	return message.BroadcastResultAlterCollectionMessageV2{Message: message.MustAsBroadcastAlterCollectionMessageV2(msg), Results: map[string]*message.AppendResult{funcutil.GetControlChannel("replica"): {TimeTick: tick}}}
}

func TestRestoreFailedMove(t *testing.T) {
	mockey.PatchConvey("moving the reserved name frees the old database", t, func() {
		ctx := t.Context()
		cb, mt, _ := replayRestoringTarget(t)
		refresh := mockey.Mock((*proxyutil.ProxyClientManager).RefreshPolicyInfoCache).Return(nil).Build()
		mt.collHooks.OnCollectionAltered(func(*metacache.CollectionInfo, *metacache.CollectionInfo) {
			t.Fatal("unavailable collection was published")
		})
		for id, name := range map[int64]string{2: "db1", 3: "db2"} {
			require.NoError(t, mt.CreateDatabase(ctx, model.NewDatabase(id, name, etcdpb.DatabaseState_DatabaseCreated, nil), 110))
		}
		first := restoreRenameResult(100, 120, &messagespb.AlterCollectionMessageUpdates{DbId: 2, DbName: "db1"}, message.FieldMaskDB)
		require.ErrorIs(t, cb.alterCollectionV2AckCallback(ctx, first), merr.ErrServiceNotReady)
		require.NoError(t, mt.FailRestoreCollection(ctx, 100))
		require.NoError(t, cb.alterCollectionV2AckCallback(ctx, first))
		require.Equal(t, 1, mt.availableCollectionCountByDB[2])
		move := restoreRenameResult(100, 130, &messagespb.AlterCollectionMessageUpdates{DbId: 3, DbName: "db2"}, message.FieldMaskDB)
		require.NoError(t, cb.alterCollectionV2AckCallback(ctx, move))
		require.NoError(t, cb.alterCollectionV2AckCallback(ctx, move))
		require.Equal(t, 3, refresh.Times())
		require.Zero(t, mt.availableCollectionCountByDB[2])
		require.Equal(t, 1, mt.availableCollectionCountByDB[3])
		require.Equal(t, 1, mt.availableCollectionCount)
		name := mt.collID2Meta[100].Name
		_, ok := mt.names.get("db1", name)
		require.False(t, ok)
		id, ok := mt.names.get("db2", name)
		require.True(t, ok)
		require.EqualValues(t, 100, id)
		require.NoError(t, mt.CheckIfDatabaseDroppable(ctx, &milvuspb.DropDatabaseRequest{DbName: "db1"}))
		require.NoError(t, mt.DropDatabase(ctx, "db1", 140))
		channel.ResetStaticPChannelStatsManager()
		recovered, err := NewMetaTable(ctx, mt.catalog, nil)
		require.NoError(t, err)
		require.Equal(t, etcdpb.CollectionState_CollectionRestoreFailed, recovered.collID2Meta[100].State)
		require.NoError(t, recovered.DropCollection(ctx, 100, 150))
		require.Zero(t, recovered.availableCollectionCount)
	})
}

func TestRestoreFailedRenameGrants(t *testing.T) {
	mockey.PatchConvey("a reused collection name keeps its new grants", t, func() {
		ctx := t.Context()
		cb, mt, _ := replayRestoringTarget(t)
		refresh := mockey.Mock((*proxyutil.ProxyClientManager).RefreshPolicyInfoCache).Return(nil).Build()
		require.NoError(t, mt.FailRestoreCollection(ctx, 100))
		old := mt.collID2Meta[100]
		grant := &milvuspb.GrantEntity{
			Role: &milvuspb.RoleEntity{Name: "reader"}, Object: &milvuspb.ObjectEntity{Name: "Collection"}, DbName: old.DBName, ObjectName: old.Name,
			Grantor: &milvuspb.GrantorEntity{User: &milvuspb.UserEntity{Name: "root"}, Privilege: &milvuspb.PrivilegeEntity{Name: "PrivilegeSearch"}},
		}
		add := func() {
			require.NoError(t, mt.OperatePrivilege(ctx, util.DefaultTenant, grant, milvuspb.OperatePrivilegeType_Grant))
		}
		check := func(names ...string) {
			grants, err := mt.SelectGrant(ctx, util.DefaultTenant, &milvuspb.GrantEntity{Role: grant.Role, DbName: old.DBName})
			require.NoError(t, err)
			var got []string
			for _, g := range grants {
				got = append(got, g.ObjectName)
			}
			require.ElementsMatch(t, names, got)
		}
		add()
		check(old.Name)
		result := restoreRenameResult(100, 200, &messagespb.AlterCollectionMessageUpdates{CollectionName: "new", Schema: &schemapb.CollectionSchema{Version: 99}, AlterLoadConfig: &message.AlterLoadConfigOfAlterCollection{}}, message.FieldMaskCollectionName, message.FieldMaskCollectionSchema)
		require.NoError(t, cb.alterCollectionV2AckCallback(ctx, result))
		require.Equal(t, 1, refresh.Times())
		require.Equal(t, old.SchemaVersion, mt.collID2Meta[100].SchemaVersion)
		check("new")
		require.NoError(t, mt.AddCollection(ctx, &model.Collection{CollectionID: 201, DBID: old.DBID, DBName: old.DBName, Name: old.Name, CreateTime: 210, State: etcdpb.CollectionState_CollectionCreated}))
		add()
		check(old.Name, "new")
		require.NoError(t, mt.DropCollection(ctx, 100, 220))
		require.NoError(t, mt.RemoveCollection(ctx, 100, 230))
		check(old.Name)
		id, ok := mt.names.get(old.DBName, old.Name)
		require.True(t, ok)
		require.EqualValues(t, 201, id)
	})
}

func TestRestoreFailedAliasRebind(t *testing.T) {
	for _, mode := range []string{"drop alias", "drop collection"} {
		mockey.PatchConvey(mode, t, func() {
			ctx := t.Context()
			cb, mt, _ := replayRestoringTarget(t)
			mockey.Mock((*proxyutil.ProxyClientManager).RefreshPolicyInfoCache).Return(nil).Build()
			require.NoError(t, mt.AddCollection(ctx, &model.Collection{CollectionID: 201, DBID: 1, DBName: "default", Name: "origin", CreateTime: 110, State: etcdpb.CollectionState_CollectionCreated}))
			control := funcutil.GetControlChannel("replica")
			bind := func(old, id int64, tick uint64) error {
				msg := message.NewAlterAliasMessageBuilderV2().WithHeader(&message.AlterAliasMessageHeader{DbId: 1, DbName: "default", Alias: "alias", CollectionId: id, OldCollectionId: old}).
					WithBody(&message.AlterAliasMessageBody{}).WithControlChannelBroadcast().MustBuildBroadcast()
				return cb.alterAliasV2AckCallback(ctx, message.BroadcastResultAlterAliasMessageV2{Message: message.MustAsBroadcastAlterAliasMessageV2(msg), Results: map[string]*message.AppendResult{control: {TimeTick: tick}}})
			}
			require.NoError(t, bind(-1, 201, 120))
			require.ErrorIs(t, bind(201, 100, 130), merr.ErrServiceNotReady)
			require.Equal(t, []string{"alias"}, mt.ListAliasesByID(ctx, 201))
			require.NoError(t, mt.FailRestoreCollection(ctx, 100))
			before := testutil.ToFloat64(metrics.RestoreFailedDDLSkipped)
			require.NoError(t, bind(201, 100, 130))
			require.Equal(t, before, testutil.ToFloat64(metrics.RestoreFailedDDLSkipped))
			require.Empty(t, mt.ListAliasesByID(ctx, 201))
			require.Equal(t, []string{"alias"}, mt.ListAliasesByID(ctx, 100))
			require.NoError(t, mt.CreateDatabase(ctx, model.NewDatabase(2, "other", etcdpb.DatabaseState_DatabaseCreated, nil), 140))
			require.NoError(t, cb.alterCollectionV2AckCallback(ctx, restoreRenameResult(201, 150, &messagespb.AlterCollectionMessageUpdates{DbId: 2, DbName: "other"}, message.FieldMaskDB)))
			if mode == "drop alias" {
				msg := message.NewDropAliasMessageBuilderV2().WithHeader(&message.DropAliasMessageHeader{DbId: 1, DbName: "default", Alias: "alias"}).WithBody(&message.DropAliasMessageBody{}).WithControlChannelBroadcast().MustBuildBroadcast()
				require.NoError(t, cb.dropAliasV2AckCallback(ctx, message.BroadcastResultDropAliasMessageV2{Message: message.MustAsBroadcastDropAliasMessageV2(msg), Results: map[string]*message.AppendResult{control: {TimeTick: 160}}}))
				require.Empty(t, mt.ListAliasesByID(ctx, 100))
			}
			require.NoError(t, mt.DropCollection(ctx, 100, 170))
			require.NoError(t, mt.RemoveCollection(ctx, 100, 180))
			_, ok := mt.aliases.get("default", "alias")
			require.False(t, ok)
			aliases, err := mt.catalog.ListAliases(ctx, 1, ^uint64(0))
			require.NoError(t, err)
			require.Empty(t, aliases)
		})
	}
}

func TestRestoreFailedResourceLifetime(t *testing.T) {
	for _, scenario := range []string{"primary", "replica"} {
		mockey.PatchConvey(scenario, t, func() {
			ctx := t.Context()
			cb, mt, _ := replayRestoringTarget(t)
			for _, id := range []int64{11, 12, 13} {
				require.NoError(t, mt.AddFileResource(ctx, &internalpb.FileResourceInfo{Id: id, Name: fmt.Sprint(id), Path: fmt.Sprint(id)}))
			}
			// A live consumer of 12 must survive both Fail and Drop.
			require.NoError(t, mt.IncFileResourceRefCnt([]int64{12}))
			require.NoError(t, mt.AddCollection(ctx, &model.Collection{CollectionID: 202, Name: "live", DBID: 1, DBName: "default", State: etcdpb.CollectionState_CollectionCreated, CreateTime: 120, FileResourceIds: []int64{12}}))
			ids := []int64{11, 12}
			if scenario == "primary" {
				task := &createCollectionTask{Core: cb.Core, fromSnapshot: true, header: &message.CreateCollectionMessageHeader{CollectionId: 201}}
				mockey.Mock((*Core).validateSchemaAnalyzerFileResources).Return(ids, nil).Build()
				require.NoError(t, task.admitCollectionAnalyzers(ctx, &schemapb.CollectionSchema{}))
				task.releaseFileResources()
				require.Zero(t, mt.fileResourceRefCnt[11])
				require.NoError(t, task.admitCollectionAnalyzers(ctx, &schemapb.CollectionSchema{}))
			}
			coll := &model.Collection{CollectionID: 201, Name: "failed", DBID: 1, DBName: "default", State: etcdpb.CollectionState_CollectionRestoring, CreateTime: 130, FileResourceIds: ids}
			require.NoError(t, mt.AddCollection(ctx, coll))
			require.NoError(t, mt.AddCollection(ctx, coll))
			require.Equal(t, 2, mt.fileResourceRefCnt[12])
			mt.RecoverFileResourceRefCnt(map[int64][]int64{201: {13}})
			require.Equal(t, 1, mt.fileResourceRefCnt[13])
			err, removed := mt.RemoveFileResource(ctx, "11", 11)
			require.ErrorIs(t, err, merr.ErrServiceUnavailable)
			require.False(t, removed)
			fail := mockey.Mock((*kvrootcoord.Catalog).AlterCollection).Return(merr.ErrServiceUnavailable).Build()
			require.ErrorIs(t, mt.FailRestoreCollection(ctx, 201), merr.ErrServiceUnavailable)
			require.Equal(t, 1, mt.fileResourceRefCnt[11])
			fail.UnPatch()
			require.NoError(t, mt.FailRestoreCollection(ctx, 201))
			require.NoError(t, mt.FailRestoreCollection(ctx, 201))
			require.Equal(t, 1, mt.fileResourceRefCnt[12])
			require.Zero(t, mt.fileResourceRefCnt[13])
			err, removed = mt.RemoveFileResource(ctx, "11", 11)
			require.NoError(t, err)
			require.True(t, removed)
			channel.ResetStaticPChannelStatsManager()
			recovered, err := NewMetaTable(ctx, mt.catalog, nil)
			require.NoError(t, err)
			recovered.RecoverFileResourceRefCnt(map[int64][]int64{201: {11, 12, 13}})
			require.Zero(t, recovered.fileResourceRefCnt[11])
			require.Zero(t, recovered.fileResourceRefCnt[13])
			require.Equal(t, 1, recovered.fileResourceRefCnt[12])
			require.NoError(t, recovered.DropCollection(ctx, 201, 220))
			require.Equal(t, 1, recovered.fileResourceRefCnt[12])
			require.NotContains(t, recovered.fileResourceRefCnt, int64(11))
		})
	}
}
