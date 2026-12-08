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
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/coordinator/snmanager"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_broadcaster"
	mockrootcoord "github.com/milvus-io/milvus/internal/rootcoord/mocks"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/balance"
	streamingbroadcaster "github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestBroadcastCreateCollectionV1RollbackFileResourcesWhenTaskNotCreated(t *testing.T) {
	mockey.PatchConvey("rollback create collection file resources when broadcast task is not created", t, func() {
		const (
			dbName         = "default"
			collectionName = "test_collection"
		)
		heldFileResourceIDs := []int64{1001}
		schemaBytes, err := proto.Marshal(&schemapb.CollectionSchema{
			Name: collectionName,
			Fields: []*schemapb.FieldSchema{
				{Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{Name: "embedding", DataType: schemapb.DataType_FloatVector},
			},
		})
		require.NoError(t, err)

		meta := mockrootcoord.NewIMetaTable(t)
		db := model.NewDefaultDatabase(nil)
		meta.EXPECT().GetDatabaseByName(mock.Anything, dbName, mock.Anything).Return(db, nil)
		meta.EXPECT().GetAvailableCollectionCount(mock.Anything, db.ID).Return(0, 0, true)
		meta.EXPECT().GetGeneralCount(mock.Anything).Return(0)
		meta.EXPECT().DescribeAlias(mock.Anything, dbName, collectionName, mock.Anything).Return("", merr.ErrAliasNotFound)
		meta.EXPECT().GetCollectionByName(mock.Anything, dbName, collectionName, mock.Anything, mock.Anything).Return(nil, merr.ErrCollectionNotFound)
		reserved := meta.EXPECT().IncFileResourceRefCnt(heldFileResourceIDs).Return(nil).Once()
		meta.EXPECT().DecFileResourceRefCnt(heldFileResourceIDs).NotBefore(reserved).Once()
		core := newTestCore(withMeta(meta), withValidIDAllocator())

		broadcastAPI := mock_broadcaster.NewMockBroadcastAPI(t)
		broadcastAPI.EXPECT().Broadcast(mock.Anything, mock.Anything).
			Return(nil, streamingbroadcaster.ErrBroadcastTaskNotCreated).Once()
		broadcastAPI.EXPECT().Close().Return().Once()

		mockey.Mock((*Core).startBroadcastWithCollectionLock).Return(broadcastAPI, nil).Build()
		mockey.Mock((*Core).validateSchemaAnalyzerFileResources).Return(heldFileResourceIDs, nil).Build()
		mockey.Mock((*snmanager.StreamingNodeManager).AllocVirtualChannels).Return([]string{"by-dev-rootcoord-dml_0_100v0"}, nil).Build()

		err = core.broadcastCreateCollectionV1(t.Context(), &milvuspb.CreateCollectionRequest{
			DbName:         dbName,
			CollectionName: collectionName,
			ShardsNum:      1,
			Schema:         schemaBytes,
		})
		require.ErrorIs(t, err, streamingbroadcaster.ErrBroadcastTaskNotCreated)
	})
}

type (
	createAdmissionBalancer    struct{ balancer.Balancer }
	createAdmissionBroadcaster struct {
		streamingbroadcaster.BroadcastAPI
	}
)
type noRawDataScanMeta struct{ IMetaTable }

func TestNoRawDataCreateCollectionCDCAdmission(t *testing.T) {
	standalone := &commonpb.ReplicateConfiguration{
		Clusters: []*commonpb.MilvusCluster{{ClusterId: "local"}},
	}
	topology := &commonpb.ReplicateConfiguration{
		CrossClusterTopology: []*commonpb.CrossClusterTopology{{SourceClusterId: "local", TargetClusterId: "remote"}},
	}
	for _, tc := range []struct {
		name          string
		mode          string
		config        *commonpb.ReplicateConfiguration
		startErr      error
		balanceErr    error
		assignmentErr error
		noAssignment  bool
		wantErr       error
	}{
		{name: "reject_topology", mode: "true", config: topology, wantErr: merr.ErrParameterInvalid},
		{name: "reject_secondary_topology", mode: "true", startErr: streamingbroadcaster.ErrNotPrimary, wantErr: merr.ErrParameterInvalid},
		{name: "allow_standalone", mode: "true", config: standalone},
		{name: "allow_ordinary_with_topology", mode: "false", config: topology},
		{name: "preserve_ordinary_secondary_error", mode: "false", startErr: streamingbroadcaster.ErrNotPrimary, wantErr: streamingbroadcaster.ErrNotPrimary},
		{name: "invalid_mode", mode: "invalid", wantErr: merr.ErrParameterInvalid},
		{name: "balance_unavailable", mode: "true", balanceErr: merr.ErrServiceNotReady, wantErr: merr.ErrServiceNotReady},
		{name: "assignment_unavailable", mode: "true", assignmentErr: merr.ErrServiceUnavailable, wantErr: merr.ErrServiceUnavailable},
		{name: "missing_assignment", mode: "true", noAssignment: true, wantErr: merr.ErrServiceNotReady},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api := &createAdmissionBroadcaster{}
			start := mockey.Mock((*Core).startBroadcastWithCollectionLock).Return(api, tc.startErr).Build()
			defer start.UnPatch()
			close := mockey.Mock((*createAdmissionBroadcaster).Close).Return().Build()
			defer close.UnPatch()
			broadcast := mockey.Mock((*createAdmissionBroadcaster).Broadcast).Return(&types.BroadcastAppendResult{}, nil).Build()
			defer broadcast.UnPatch()
			prepare := mockey.Mock((*createCollectionTask).Prepare).To(func(task *createCollectionTask, _ context.Context) error {
				task.body.VirtualChannelNames = []string{"test-dml_0_100v0"}
				return nil
			}).Build()
			defer prepare.UnPatch()
			getBalance := mockey.Mock(balance.GetWithContext).Return(&createAdmissionBalancer{}, tc.balanceErr).Build()
			defer getBalance.UnPatch()
			latest := &balancer.WatchChannelAssignmentsCallbackParam{ReplicateConfiguration: tc.config}
			if tc.noAssignment {
				latest = nil
			}
			assignment := mockey.Mock((*createAdmissionBalancer).GetLatestChannelAssignment).Return(latest, tc.assignmentErr).Build()
			defer assignment.UnPatch()

			properties := []*commonpb.KeyValuePair{{Key: common.ExternalCollectionNoRawDataModeKey, Value: tc.mode}}
			schema, err := proto.Marshal(&schemapb.CollectionSchema{Name: "test", Properties: properties})
			require.NoError(t, err)
			err = (&Core{}).broadcastCreateCollectionV1(t.Context(), &milvuspb.CreateCollectionRequest{
				CollectionName: "test", ShardsNum: 1, Schema: schema, Properties: properties,
			})
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				require.Zero(t, broadcast.Times())
				if tc.startErr == nil && tc.mode != "invalid" {
					require.Equal(t, 1, close.Times())
				}
				return
			}
			require.NoError(t, err)
			require.Equal(t, 1, broadcast.Times())
			if tc.mode == "false" {
				require.Zero(t, getBalance.Times())
			}
		})
	}
}

func TestNoRawDataCollectionMetadataScan(t *testing.T) {
	for _, tc := range []struct {
		name          string
		mode          string
		state         etcdpb.CollectionState
		dbErr         error
		collectionErr error
		wantEnabled   bool
		wantErr       error
	}{
		{name: "created_unloaded", mode: "true", wantEnabled: true},
		{name: "creating", mode: "true", state: etcdpb.CollectionState_CollectionCreating, wantEnabled: true},
		{name: "restoring", mode: "true", state: etcdpb.CollectionState_CollectionRestoring, wantEnabled: true},
		{name: "dropping_tombstone", mode: "true", state: etcdpb.CollectionState_CollectionDropping},
		{name: "dropped_tombstone", mode: "true", state: etcdpb.CollectionState_CollectionDropped},
		{name: "invalid_stored_state", mode: "true", state: etcdpb.CollectionState(99), wantErr: merr.ErrDataIntegrity},
		{name: "ordinary", mode: "false"},
		{name: "database_read_failed", dbErr: merr.ErrIoFailed, wantErr: merr.ErrIoFailed},
		{name: "collection_read_failed", collectionErr: merr.ErrIoFailed, wantErr: merr.ErrIoFailed},
		{name: "invalid_stored_mode", mode: "malformed", wantErr: merr.ErrDataIntegrity},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dbs := mockey.Mock((*noRawDataScanMeta).ListDatabases).
				Return([]*model.Database{{Name: "first"}, {Name: "second"}}, tc.dbErr).Build()
			defer dbs.UnPatch()
			list := mockey.Mock((*noRawDataScanMeta).ListCollections).To(func(_ *noRawDataScanMeta, _ context.Context, db string, ts Timestamp, onlyAvail bool) ([]*model.Collection, error) {
				require.EqualValues(t, ^uint64(0), ts)
				require.False(t, onlyAvail)
				if db == "first" {
					return nil, nil
				}
				properties := []*commonpb.KeyValuePair{{Key: common.ExternalCollectionNoRawDataModeKey, Value: tc.mode}}
				collection := &model.Collection{Name: "external", DBName: db, State: tc.state, Properties: properties}
				require.Equal(t, properties, collection.SchemaView().GetProperties())
				return []*model.Collection{collection}, tc.collectionErr
			}).Build()
			defer list.UnPatch()

			enabled, err := (&Core{meta: &noRawDataScanMeta{}}).HasNoRawDataCollections(t.Context())
			require.ErrorIs(t, err, tc.wantErr)
			require.Equal(t, tc.wantEnabled, enabled)
		})
	}
}

func TestNoRawDataRecoveredReplicationAdmission(t *testing.T) {
	for _, tc := range []struct {
		name     string
		topology bool
		enabled  bool
		metaErr  error
		wantErr  error
	}{
		{name: "incompatible_recovered_topology", topology: true, enabled: true, wantErr: merr.ErrDataIntegrity},
		{name: "ordinary_recovered_topology", topology: true},
		{name: "local_recovery_allowed", enabled: true},
		{name: "metadata_error", topology: true, metaErr: merr.ErrIoFailed, wantErr: merr.ErrIoFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := &commonpb.ReplicateConfiguration{Clusters: []*commonpb.MilvusCluster{{ClusterId: "local"}}}
			if tc.topology {
				config.CrossClusterTopology = []*commonpb.CrossClusterTopology{{SourceClusterId: "local", TargetClusterId: "remote"}}
			}
			getBalance := mockey.Mock(balance.GetWithContext).Return(&createAdmissionBalancer{}, nil).Build()
			defer getBalance.UnPatch()
			assignment := mockey.Mock((*createAdmissionBalancer).GetLatestChannelAssignment).
				Return(&balancer.WatchChannelAssignmentsCallbackParam{ReplicateConfiguration: config}, nil).Build()
			defer assignment.UnPatch()
			dbs := mockey.Mock((*noRawDataScanMeta).ListDatabases).Return([]*model.Database{{Name: "default"}}, tc.metaErr).Build()
			defer dbs.UnPatch()
			collection := &model.Collection{}
			if tc.enabled {
				collection.Properties = []*commonpb.KeyValuePair{{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"}}
			}
			list := mockey.Mock((*noRawDataScanMeta).ListCollections).Return([]*model.Collection{collection}, nil).Build()
			defer list.UnPatch()

			err := (&Core{meta: &noRawDataScanMeta{}}).ValidateRecoveredNoRawDataReplication(t.Context())
			require.ErrorIs(t, err, tc.wantErr)
			if !tc.topology {
				require.Zero(t, dbs.Times())
			}
		})
	}
}

func TestNoRawDataCreateCollectionWALAdmission(t *testing.T) {
	for _, tc := range []struct {
		name        string
		replicated  bool
		topology    bool
		invalidMode bool
		wantErr     error
	}{
		{name: "reject_replicated", replicated: true, wantErr: merr.ErrDataIntegrity},
		{name: "reject_pending_with_topology", topology: true, wantErr: merr.ErrDataIntegrity},
		{name: "reject_invalid_mode", invalidMode: true, wantErr: merr.ErrDataIntegrity},
		{name: "allow_local_replay"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := &commonpb.ReplicateConfiguration{}
			if tc.topology {
				config.CrossClusterTopology = []*commonpb.CrossClusterTopology{{SourceClusterId: "local", TargetClusterId: "remote"}}
			}
			getBalance := mockey.Mock(balance.GetWithContext).Return(&createAdmissionBalancer{}, nil).Build()
			defer getBalance.UnPatch()
			assignment := mockey.Mock((*createAdmissionBalancer).GetLatestChannelAssignment).
				Return(&balancer.WatchChannelAssignmentsCallbackParam{ReplicateConfiguration: config}, nil).Build()
			defer assignment.UnPatch()
			createShard := mockey.Mock((*DDLCallback).createCollectionShard).Return(nil).Build()
			defer createShard.UnPatch()
			caches := mockey.Mock((*DDLCallback).ExpireCaches).Return(nil).Build()
			defer caches.UnPatch()
			var saved *model.Collection
			add := mockey.Mock((*noRawDataScanMeta).AddCollection).To(func(_ *noRawDataScanMeta, _ context.Context, c *model.Collection) error {
				saved = c
				return nil
			}).Build()
			defer add.UnPatch()

			result := collectionCreationWithSchemaVersion(0)
			body := result.Message.MustBody()
			body.CollectionSchema.Properties = append(body.CollectionSchema.Properties,
				&commonpb.KeyValuePair{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"})
			if tc.invalidMode {
				body.CollectionSchema.Properties = append(body.CollectionSchema.Properties,
					&commonpb.KeyValuePair{Key: common.ExternalCollectionNoRawDataModeKey, Value: "false"})
			}
			broadcast := result.Message.BroadcastMessage()
			message.MustAsMutableCreateCollectionMessageV1(broadcast).OverwriteBody(body)
			if tc.replicated {
				part := broadcast.SplitIntoMutableMessage()[0]
				part.WithReplicateHeader(&message.ReplicateHeader{
					ClusterID: "remote", VChannel: "test-dml_0_100v0", TimeTick: 100,
					MessageID: rmq.NewRmqID(2), LastConfirmedMessageID: rmq.NewRmqID(1),
				})
				immutable := part.WithTimeTick(101).WithLastConfirmed(rmq.NewRmqID(2)).IntoImmutableMessage(rmq.NewRmqID(3))
				result.Message = message.MustAsBroadcastCreateCollectionMessageV1(immutable.IntoBroadcastMutableMessage())
			}
			err := (&DDLCallback{Core: &Core{meta: &noRawDataScanMeta{}}}).createCollectionV1AckCallback(t.Context(), result)
			require.ErrorIs(t, err, tc.wantErr)
			if tc.wantErr != nil {
				require.Nil(t, saved)
				require.Zero(t, createShard.Times())
				if tc.replicated {
					require.Zero(t, getBalance.Times())
				}
				return
			}
			require.NotNil(t, saved)
			mode, err := common.GetExternalCollectionNoRawDataMode(saved.Properties)
			require.NoError(t, err)
			require.Equal(t, "true", mode)
		})
	}
}
