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
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/broker"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/adaptor"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestDDLCallbacks_CreateSnapshotV2AckCallback_Success(t *testing.T) {
	ctx := context.Background()

	// Track if CreateSnapshotWithID was called
	createSnapshotCalled := false

	// Mock snapshotManager.CreateSnapshotWithID using mockey
	mockCreateSnapshot := mockey.Mock((*snapshot.Manager).CreateSnapshotWithID).To(func(
		sm *snapshot.Manager,
		ctx context.Context,
		snapshotID, collectionID int64,
		name, description string,
		compactionProtectionSeconds int64,
		positions []*msgpb.MsgPosition,
	) (int64, error) {
		createSnapshotCalled = true
		assert.Zero(t, snapshotID)
		assert.Equal(t, int64(100), collectionID)
		assert.Equal(t, "test_snapshot", name)
		assert.Equal(t, "test description", description)
		assert.Equal(t, int64(3600), compactionProtectionSeconds)
		assert.Len(t, positions, 2)
		assert.Equal(t, "p1_100v0", positions[0].GetChannelName())
		assert.Equal(t, uint64(100), positions[0].GetTimestamp())
		assert.Equal(t, "p2_100v1", positions[1].GetChannelName())
		assert.Equal(t, uint64(200), positions[1].GetTimestamp())
		return 1001, nil
	}).Build()
	defer mockCreateSnapshot.UnPatch()

	// Create DDLCallbacks with real snapshotManager (mocked methods)
	server := &Server{
		snapshotManager: &snapshot.Manager{},
	}
	callbacks := newDDLCallbacks(seedCollections(server))

	// Create test broadcast result using message builder
	broadcastMsg := message.NewCreateSnapshotMessageBuilderV2().
		WithHeader(&message.CreateSnapshotMessageHeader{
			CollectionId:                100,
			Name:                        "test_snapshot",
			Description:                 "test description",
			CompactionProtectionSeconds: 3600,
		}).
		WithBody(&message.CreateSnapshotMessageBody{}).
		WithBroadcast([]string{"control_channel"}).
		MustBuildBroadcast()

	// Convert to typed broadcast message
	typedMsg := message.MustAsBroadcastCreateSnapshotMessageV2(broadcastMsg)

	result := message.BroadcastResultCreateSnapshotMessageV2{
		Message: typedMsg,
		Results: map[string]*message.AppendResult{
			"p1_100v0":                       {TimeTick: 100, LastConfirmedMessageID: rmq.NewRmqID(10)},
			"p2_100v1":                       {TimeTick: 200, LastConfirmedMessageID: rmq.NewRmqID(20)},
			funcutil.GetControlChannel("p0"): {TimeTick: 999, LastConfirmedMessageID: rmq.NewRmqID(30)},
		},
	}

	// Execute
	err := callbacks.CreateSnapshotV2AckCallback(ctx, result)

	// Verify
	assert.NoError(t, err)
	assert.True(t, createSnapshotCalled)
}

func TestDDLCallbacks_CreateSnapshotV2AckCallback_WithPreAllocatedSnapshotID(t *testing.T) {
	ctx := context.Background()

	var gotSnapshotID int64
	mockCreateWithID := mockey.Mock((*snapshot.Manager).CreateSnapshotWithID).To(func(
		sm *snapshot.Manager,
		ctx context.Context,
		snapshotID int64,
		collectionID int64,
		name, description string,
		compactionProtectionSeconds int64,
		positions []*msgpb.MsgPosition,
	) (int64, error) {
		gotSnapshotID = snapshotID
		assert.Equal(t, int64(100), collectionID)
		assert.Equal(t, "test_snapshot_id", name)
		return snapshotID, nil
	}).Build()
	defer mockCreateWithID.UnPatch()

	server := &Server{snapshotManager: &snapshot.Manager{}}
	callbacks := newDDLCallbacks(seedCollections(server))

	broadcastMsg := message.NewCreateSnapshotMessageBuilderV2().
		WithHeader(&message.CreateSnapshotMessageHeader{
			CollectionId: 100,
			Name:         "test_snapshot_id",
			SnapshotId:   4242,
		}).
		WithBody(&message.CreateSnapshotMessageBody{}).
		WithBroadcast([]string{"control_channel"}, message.OptBuildBroadcastAckSyncUp()).
		WithUnreplicable().
		MustBuildBroadcast()

	result := message.BroadcastResultCreateSnapshotMessageV2{
		Message: message.MustAsBroadcastCreateSnapshotMessageV2(broadcastMsg),
	}

	assert.NoError(t, callbacks.CreateSnapshotV2AckCallback(ctx, result))
	assert.Equal(t, int64(4242), gotSnapshotID)
}

func TestDDLCallbacks_CreateSnapshotV2AckCallback_CreateError(t *testing.T) {
	ctx := context.Background()

	expectedErr := errors.New("create snapshot error")

	// Mock snapshotManager.CreateSnapshotWithID to return error
	mockCreateSnapshot := mockey.Mock((*snapshot.Manager).CreateSnapshotWithID).To(func(
		sm *snapshot.Manager,
		ctx context.Context,
		snapshotID, collectionID int64,
		name, description string,
		compactionProtectionSeconds int64,
		positions []*msgpb.MsgPosition,
	) (int64, error) {
		assert.Zero(t, snapshotID)
		return 0, expectedErr
	}).Build()
	defer mockCreateSnapshot.UnPatch()

	// Create DDLCallbacks
	server := &Server{
		snapshotManager: &snapshot.Manager{},
	}
	callbacks := newDDLCallbacks(seedCollections(server))

	// Create test broadcast result
	broadcastMsg := message.NewCreateSnapshotMessageBuilderV2().
		WithHeader(&message.CreateSnapshotMessageHeader{
			CollectionId: 100,
			Name:         "test_snapshot",
			Description:  "test description",
		}).
		WithBody(&message.CreateSnapshotMessageBody{}).
		WithBroadcast([]string{"control_channel"}).
		MustBuildBroadcast()

	typedMsg := message.MustAsBroadcastCreateSnapshotMessageV2(broadcastMsg)

	result := message.BroadcastResultCreateSnapshotMessageV2{
		Message: typedMsg,
	}

	// Execute
	err := callbacks.CreateSnapshotV2AckCallback(ctx, result)

	// Verify
	assert.Error(t, err)
	assert.Equal(t, expectedErr, err)
}

func TestDDLCallbacks_DropSnapshotV2AckCallback_Success(t *testing.T) {
	ctx := context.Background()

	// Track if DropSnapshot was called
	dropSnapshotCalled := false

	// Mock snapshotManager.DropSnapshot using mockey
	mockDropSnapshot := mockey.Mock((*snapshot.Manager).DropSnapshot).To(func(
		sm *snapshot.Manager,
		ctx context.Context,
		collectionID int64,
		name string,
	) error {
		dropSnapshotCalled = true
		assert.Equal(t, "test_snapshot", name)
		assert.Equal(t, int64(100), collectionID)
		return nil
	}).Build()
	defer mockDropSnapshot.UnPatch()

	// Create DDLCallbacks
	server := &Server{
		snapshotManager: &snapshot.Manager{},
	}
	callbacks := newDDLCallbacks(seedCollections(server))

	// Create test broadcast result
	broadcastMsg := message.NewDropSnapshotMessageBuilderV2().
		WithHeader(&message.DropSnapshotMessageHeader{
			Name:         "test_snapshot",
			CollectionId: 100,
		}).
		WithBody(&message.DropSnapshotMessageBody{}).
		WithBroadcast([]string{"control_channel"}).
		MustBuildBroadcast()

	typedMsg := message.MustAsBroadcastDropSnapshotMessageV2(broadcastMsg)

	result := message.BroadcastResultDropSnapshotMessageV2{
		Message: typedMsg,
	}

	// Execute
	err := callbacks.DropSnapshotV2AckCallback(ctx, result)

	// Verify
	assert.NoError(t, err)
	assert.True(t, dropSnapshotCalled)
}

func TestDDLCallbacks_DropSnapshotV2AckCallback_DropError(t *testing.T) {
	ctx := context.Background()

	expectedErr := errors.New("drop snapshot error")

	// Mock snapshotManager.DropSnapshot to return error
	mockDropSnapshot := mockey.Mock((*snapshot.Manager).DropSnapshot).To(func(
		sm *snapshot.Manager,
		ctx context.Context,
		collectionID int64,
		name string,
	) error {
		return expectedErr
	}).Build()
	defer mockDropSnapshot.UnPatch()

	// Create DDLCallbacks
	server := &Server{
		snapshotManager: &snapshot.Manager{},
	}
	callbacks := newDDLCallbacks(seedCollections(server))

	// Create test broadcast result
	broadcastMsg := message.NewDropSnapshotMessageBuilderV2().
		WithHeader(&message.DropSnapshotMessageHeader{
			Name:         "test_snapshot",
			CollectionId: 100,
		}).
		WithBody(&message.DropSnapshotMessageBody{}).
		WithBroadcast([]string{"control_channel"}).
		MustBuildBroadcast()

	typedMsg := message.MustAsBroadcastDropSnapshotMessageV2(broadcastMsg)

	result := message.BroadcastResultDropSnapshotMessageV2{
		Message: typedMsg,
	}

	// Execute
	err := callbacks.DropSnapshotV2AckCallback(ctx, result)

	// Verify
	assert.Error(t, err)
	assert.Equal(t, expectedErr, err)
}

func TestDDLCallbacks_DropSnapshotsByCollectionV2AckCallback_Success(t *testing.T) {
	ctx := context.Background()

	dropCalled := false
	var capturedCollectionID int64

	mockDropByCollection := mockey.Mock((*snapshot.Manager).DropSnapshotsByCollection).To(func(
		sm *snapshot.Manager,
		ctx context.Context,
		collectionID int64,
	) error {
		dropCalled = true
		capturedCollectionID = collectionID
		return nil
	}).Build()
	defer mockDropByCollection.UnPatch()

	server := &Server{
		snapshotManager: &snapshot.Manager{},
	}
	callbacks := newDDLCallbacks(seedCollections(server))

	broadcastMsg := message.NewDropSnapshotsByCollectionMessageBuilderV2().
		WithHeader(&message.DropSnapshotsByCollectionMessageHeader{
			CollectionId: 100,
		}).
		WithBody(&message.DropSnapshotsByCollectionMessageBody{}).
		WithBroadcast([]string{"control_channel"}).
		MustBuildBroadcast()

	typedMsg := message.MustAsBroadcastDropSnapshotsByCollectionMessageV2(broadcastMsg)

	result := message.BroadcastResultDropSnapshotsByCollectionMessageV2{
		Message: typedMsg,
	}

	err := callbacks.DropSnapshotsByCollectionV2AckCallback(ctx, result)

	assert.NoError(t, err)
	assert.True(t, dropCalled)
	assert.Equal(t, int64(100), capturedCollectionID)
}

func TestDDLCallbacks_DropSnapshotsByCollectionV2AckCallback_Error(t *testing.T) {
	ctx := context.Background()

	expectedErr := errors.New("drop by collection error")

	mockDropByCollection := mockey.Mock((*snapshot.Manager).DropSnapshotsByCollection).To(func(
		sm *snapshot.Manager,
		ctx context.Context,
		collectionID int64,
	) error {
		return expectedErr
	}).Build()
	defer mockDropByCollection.UnPatch()

	server := &Server{
		snapshotManager: &snapshot.Manager{},
	}
	callbacks := newDDLCallbacks(seedCollections(server))

	broadcastMsg := message.NewDropSnapshotsByCollectionMessageBuilderV2().
		WithHeader(&message.DropSnapshotsByCollectionMessageHeader{
			CollectionId: 100,
		}).
		WithBody(&message.DropSnapshotsByCollectionMessageBody{}).
		WithBroadcast([]string{"control_channel"}).
		MustBuildBroadcast()

	typedMsg := message.MustAsBroadcastDropSnapshotsByCollectionMessageV2(broadcastMsg)

	result := message.BroadcastResultDropSnapshotsByCollectionMessageV2{
		Message: typedMsg,
	}

	err := callbacks.DropSnapshotsByCollectionV2AckCallback(ctx, result)

	assert.Error(t, err)
	assert.Equal(t, expectedErr, err)
}

func TestDDLCallbacks_RestoreSnapshotV2AckCallback_Success(t *testing.T) {
	ctx := context.Background()

	// Track calls
	readSnapshotDataCalled := false
	restoreDataCalled := false
	getRestoreStateCalled := false

	// Mock snapshotManager.ReadSnapshotData
	mockReadSnapshotData := mockey.Mock((*snapshot.Manager).ReadSnapshotData).To(func(
		sm *snapshot.Manager,
		ctx context.Context,
		collectionID int64,
		name string,
	) (*snapshotstorage.SnapshotData, error) {
		readSnapshotDataCalled = true
		assert.Equal(t, "test_snapshot", name)
		return &snapshotstorage.SnapshotData{
			SnapshotInfo: &datapb.SnapshotInfo{Name: name},
		}, nil
	}).Build()
	defer mockReadSnapshotData.UnPatch()

	// Mock snapshotManager.RestoreData
	mockRestoreData := mockey.Mock((*snapshot.Manager).RestoreData).To(func(
		sm *snapshot.Manager,
		ctx context.Context,
		sourceCollectionID int64,
		snapshotName string,
		collectionID int64,
		jobID int64,
		pinID int64,
	) (int64, error) {
		restoreDataCalled = true
		assert.Equal(t, "test_snapshot", snapshotName)
		assert.Equal(t, int64(200), collectionID)
		assert.Equal(t, int64(12345), jobID) // Verify jobID is passed from header
		return jobID, nil
	}).Build()
	defer mockRestoreData.UnPatch()

	// Mock snapshotManager.GetRestoreState to return completed immediately
	mockGetRestoreState := mockey.Mock((*snapshot.Manager).GetRestoreState).To(func(
		sm *snapshot.Manager,
		ctx context.Context,
		jobID int64,
	) (*datapb.RestoreSnapshotInfo, error) {
		getRestoreStateCalled = true
		assert.Equal(t, int64(12345), jobID)
		return &datapb.RestoreSnapshotInfo{
			State:    datapb.RestoreSnapshotState_RestoreSnapshotCompleted,
			Progress: 100,
		}, nil
	}).Build()
	defer mockGetRestoreState.UnPatch()

	// Create DDLCallbacks
	server := &Server{
		snapshotManager: &snapshot.Manager{},
	}
	callbacks := newDDLCallbacks(seedCollections(server))

	// Create test broadcast result with pre-allocated jobID
	broadcastMsg := message.NewRestoreSnapshotMessageBuilderV2().
		WithHeader(&message.RestoreSnapshotMessageHeader{
			SnapshotName:       "test_snapshot",
			CollectionId:       200,
			JobId:              12345, // Pre-allocated jobID
			SourceCollectionId: 100,
		}).
		WithBody(&message.RestoreSnapshotMessageBody{}).
		WithBroadcast([]string{"control_channel"}).
		MustBuildBroadcast()

	typedMsg := message.MustAsBroadcastRestoreSnapshotMessageV2(broadcastMsg)

	result := message.BroadcastResultRestoreSnapshotMessageV2{
		Message: typedMsg,
	}

	// Execute
	err := callbacks.RestoreSnapshotV2AckCallback(ctx, result)

	// Verify
	assert.NoError(t, err)
	// restoreSnapshotV2AckCallback no longer reads snapshot data directly.
	assert.False(t, readSnapshotDataCalled)
	assert.True(t, restoreDataCalled)
	assert.False(t, getRestoreStateCalled)
}

func TestDDLCallbacks_RestoreSnapshotV2AckCallback_RestoreDataError(t *testing.T) {
	ctx := context.Background()

	expectedErr := errors.New("restore data error")

	// Mock snapshotManager.RestoreData to return error
	mockRestoreData := mockey.Mock((*snapshot.Manager).RestoreData).To(func(
		sm *snapshot.Manager,
		ctx context.Context,
		sourceCollectionID int64,
		snapshotName string,
		collectionID int64,
		jobID int64,
		pinID int64,
	) (int64, error) {
		return 0, expectedErr
	}).Build()
	defer mockRestoreData.UnPatch()

	// Create DDLCallbacks
	server := &Server{
		snapshotManager: &snapshot.Manager{},
	}
	callbacks := newDDLCallbacks(seedCollections(server))

	// Create test broadcast result
	broadcastMsg := message.NewRestoreSnapshotMessageBuilderV2().
		WithHeader(&message.RestoreSnapshotMessageHeader{
			SnapshotName:       "test_snapshot",
			CollectionId:       200,
			JobId:              12345,
			SourceCollectionId: 100,
		}).
		WithBody(&message.RestoreSnapshotMessageBody{}).
		WithBroadcast([]string{"control_channel"}).
		MustBuildBroadcast()

	typedMsg := message.MustAsBroadcastRestoreSnapshotMessageV2(broadcastMsg)

	result := message.BroadcastResultRestoreSnapshotMessageV2{
		Message: typedMsg,
	}

	// Execute
	err := callbacks.RestoreSnapshotV2AckCallback(ctx, result)

	// Verify
	assert.Error(t, err)
	assert.Equal(t, expectedErr, err)
}

func TestDDLCallbacks_RestoreSnapshotV2AckCallback_External(t *testing.T) {
	ctx := context.Background()

	restoreExternalDataCalled := false
	mockRestoreExternalData := mockey.Mock((*snapshot.Manager).RestoreExternalData).To(func(
		sm *snapshot.Manager,
		ctx context.Context,
		sourceCollectionID int64,
		snapshotName string,
		snapshotS3Location string,
		collectionID int64,
		jobID int64,
		externalSpec string,
		snapshotFingerprint string,
	) (int64, error) {
		restoreExternalDataCalled = true
		assert.Equal(t, int64(100), sourceCollectionID)
		assert.Equal(t, "test_snapshot", snapshotName)
		assert.Equal(t, "s3://bucket/files/snapshots/meta.json", snapshotS3Location)
		assert.Equal(t, int64(200), collectionID)
		assert.Equal(t, int64(12345), jobID)
		assert.Equal(t, `{"extfs":{"region":"us-west-2"}}`, externalSpec)
		assert.Empty(t, snapshotFingerprint)
		return jobID, nil
	}).Build()
	defer mockRestoreExternalData.UnPatch()

	mockRestoreData := mockey.Mock((*snapshot.Manager).RestoreData).Return(int64(0), errors.New("must not call local restore")).Build()
	defer mockRestoreData.UnPatch()

	server := &Server{
		snapshotManager: &snapshot.Manager{},
	}
	callbacks := newDDLCallbacks(seedCollections(server))

	broadcastMsg := message.NewRestoreSnapshotMessageBuilderV2().
		WithHeader(&message.RestoreSnapshotMessageHeader{
			SnapshotName:       "test_snapshot",
			CollectionId:       200,
			JobId:              12345,
			SourceCollectionId: 100,
			External:           true,
			SnapshotS3Location: "s3://bucket/files/snapshots/meta.json",
			ExternalSpec:       `{"extfs":{"region":"us-west-2"}}`,
		}).
		WithBody(&message.RestoreSnapshotMessageBody{}).
		WithBroadcast([]string{"control_channel"}).
		MustBuildBroadcast()

	err := callbacks.RestoreSnapshotV2AckCallback(ctx, message.BroadcastResultRestoreSnapshotMessageV2{
		Message: message.MustAsBroadcastRestoreSnapshotMessageV2(broadcastMsg),
	})

	assert.NoError(t, err)
	assert.True(t, restoreExternalDataCalled)
}

// newTestSnapshotMeta creates a snapshotMeta with initialized ConcurrentMaps for testing.
// If snapshots is non-nil, the entries are populated into the maps.
func newTestSnapshotMeta(snapshots map[string]*datapb.SnapshotInfo) *snapshot.SnapshotMeta {
	sm := &snapshot.SnapshotMeta{
		SnapshotID2Info:        typeutil.NewConcurrentMap[UniqueID, *datapb.SnapshotInfo](),
		SnapshotID2RefIndex:    typeutil.NewConcurrentMap[UniqueID, *snapshot.SnapshotRefIndex](),
		SnapshotName2ID:        typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[string, UniqueID]](),
		CollectionID2Snapshots: typeutil.NewConcurrentMap[UniqueID, typeutil.UniqueSet](),
	}
	for name, info := range snapshots {
		collID := info.GetCollectionId()
		nameMap, _ := sm.SnapshotName2ID.GetOrInsert(collID, typeutil.NewConcurrentMap[string, UniqueID]())
		nameMap.Insert(name, info.GetId())
		sm.SnapshotID2Info.Insert(info.GetId(), info)
	}
	return sm
}

// buildValidateTestServer creates a Server with mocked meta for ValidateRestoreSnapshotResources tests.
// snapshotFound controls whether GetSnapshot will find the snapshot.
func buildValidateTestServer(t *testing.T, snapshotFound bool) *Server {
	mockBroker := broker.NewMockBroker(t)
	var sm *snapshot.SnapshotMeta
	if snapshotFound {
		sm = newTestSnapshotMeta(map[string]*datapb.SnapshotInfo{
			"snap1": {Id: 1, Name: "snap1", CollectionId: 100},
		})
	} else {
		sm = newTestSnapshotMeta(nil)
	}
	return seedCollections(&Server{
		broker: mockBroker,
		meta: &meta.Meta{
			CompactionProtection: sm,
		},
		domainMetas: domainMetas{
			snapshotMeta: sm,
			indexMeta:    &index.IndexMeta{},
		},
	}, &meta.CollectionInfo{ID: 100, DatabaseName: "default", Schema: &schemapb.CollectionSchema{Name: "test_coll"}})
}

// buildBaseSnapshotData creates a snapshotstorage.SnapshotData with a default partition and one index.
func buildBaseSnapshotData() *snapshotstorage.SnapshotData {
	return &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{Name: "snap1", CollectionId: 100},
		Collection: &datapb.CollectionDescription{
			Partitions: map[string]int64{"_default": 1},
		},
		Indexes: []*indexpb.IndexInfo{
			{IndexID: 1001, IndexName: "vec_idx", FieldID: 100},
		},
	}
}

// setViewPartitions publishes names as collection 100's partitions.
func setViewPartitions(server *Server, names []string) {
	coll := *server.meta.GetCollection(100)
	coll.Partitions = nil
	coll.PartitionIDsByName = make(map[string]int64, len(names))
	for i, name := range names {
		coll.Partitions = append(coll.Partitions, int64(i+1))
		coll.PartitionIDsByName[name] = int64(i + 1)
	}
	server.meta.AddCollection(&coll)
}

// mockGetIndexes mocks GetIndexesForCollection to return the given indexes.
func mockGetIndexes(indexes []*model.Index) *mockey.Mocker {
	return mockey.Mock((*index.IndexMeta).GetIndexesForCollection).To(
		func(_ *index.IndexMeta, collectionID int64, indexName string) []*model.Index {
			return indexes
		}).Build()
}

func TestValidateRestoreSnapshotResources_SnapshotNotFound(t *testing.T) {
	ctx := context.Background()
	server := buildValidateTestServer(t, false) // snapshot NOT in map

	snapshotData := buildBaseSnapshotData()
	err := newDDLCallbacks(server).ValidateRestoreSnapshotResources(ctx, 100, snapshotData)

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "snap1")
	assert.Contains(t, err.Error(), "does not exist")
}

func TestValidateRestoreSnapshotResources_CollectionNotFound(t *testing.T) {
	ctx := context.Background()
	server := buildValidateTestServer(t, true)

	server.meta.DropCollection(100)

	err := newDDLCallbacks(server).ValidateRestoreSnapshotResources(ctx, 100, buildBaseSnapshotData())

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "collection 100 does not exist")
}

func TestValidateRestoreSnapshotResources_PartitionNotFound(t *testing.T) {
	ctx := context.Background()
	server := buildValidateTestServer(t, true)

	// Return partitions that do NOT include "_default"
	setViewPartitions(server, []string{"other_partition"})

	err := newDDLCallbacks(server).ValidateRestoreSnapshotResources(ctx, 100, buildBaseSnapshotData())

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "_default")
	assert.Contains(t, err.Error(), "does not exist in collection")
}

func TestValidateRestoreSnapshotResources_IndexNotFound(t *testing.T) {
	ctx := context.Background()
	server := buildValidateTestServer(t, true)

	setViewPartitions(server, []string{"_default"})
	// Return empty indexes — snapshot expects vec_idx
	m3 := mockGetIndexes([]*model.Index{})
	defer m3.UnPatch()

	err := newDDLCallbacks(server).ValidateRestoreSnapshotResources(ctx, 100, buildBaseSnapshotData())

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "index for field 100 does not exist")
	assert.Contains(t, err.Error(), "vec_idx")
}

func TestValidateRestoreSnapshotResources_IndexFieldMismatch(t *testing.T) {
	ctx := context.Background()
	server := buildValidateTestServer(t, true)

	setViewPartitions(server, []string{"_default"})
	// Index name matches but field ID does not
	m3 := mockGetIndexes([]*model.Index{
		{FieldID: 999, IndexName: "vec_idx"},
	})
	defer m3.UnPatch()

	err := newDDLCallbacks(server).ValidateRestoreSnapshotResources(ctx, 100, buildBaseSnapshotData())

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "index for field 100 does not exist")
	assert.Contains(t, err.Error(), "vec_idx")
}

func TestValidateRestoreSnapshotResources_Success(t *testing.T) {
	ctx := context.Background()
	server := buildValidateTestServer(t, true)

	setViewPartitions(server, []string{"_default"})
	m3 := mockGetIndexes([]*model.Index{
		{FieldID: 100, IndexName: "vec_idx"},
	})
	defer m3.UnPatch()

	err := newDDLCallbacks(server).ValidateRestoreSnapshotResources(ctx, 100, buildBaseSnapshotData())

	assert.NoError(t, err)
}

func TestValidateRestoreSnapshotResources_SuccessNoIndexes(t *testing.T) {
	ctx := context.Background()
	server := buildValidateTestServer(t, true)

	setViewPartitions(server, []string{"_default"})

	// No indexes in snapshot data
	snapshotData := &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{Name: "snap1", CollectionId: 100},
		Collection: &datapb.CollectionDescription{
			Partitions: map[string]int64{"_default": 1},
		},
		Indexes: []*indexpb.IndexInfo{},
	}

	err := newDDLCallbacks(server).ValidateRestoreSnapshotResources(ctx, 100, snapshotData)

	assert.NoError(t, err)
}

func TestValidateRestoreSnapshotResources_MultiplePartitionsAndIndexes(t *testing.T) {
	ctx := context.Background()
	server := buildValidateTestServer(t, true)

	setViewPartitions(server, []string{"_default", "part_a", "part_b"})
	m3 := mockGetIndexes([]*model.Index{
		{FieldID: 100, IndexName: "vec_idx"},
		{FieldID: 200, IndexName: "scalar_idx"},
	})
	defer m3.UnPatch()

	snapshotData := &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{Name: "snap1", CollectionId: 100},
		Collection: &datapb.CollectionDescription{
			Partitions: map[string]int64{
				"_default": 1,
				"part_a":   2,
				"part_b":   3,
			},
		},
		Indexes: []*indexpb.IndexInfo{
			{IndexID: 1001, IndexName: "vec_idx", FieldID: 100},
			{IndexID: 1002, IndexName: "scalar_idx", FieldID: 200},
		},
	}

	err := newDDLCallbacks(server).ValidateRestoreSnapshotResources(ctx, 100, snapshotData)

	assert.NoError(t, err)
}

type batchSnapshotAllocator struct{ allocator.Allocator }

type testBatchCatalog struct {
	metastore.GenericCatalog
	jobs map[int64]*datapb.BatchSnapshotJob
}

func (c *testBatchCatalog) List(_ context.Context, t *metastore.ModelType, _ []string, _ metastore.ListOptions) (metastore.ListResult, error) {
	if t != metastore.BatchSnapshotJobType {
		return metastore.ListResult{}, nil
	}
	out := make([]any, 0, len(c.jobs))
	for _, j := range c.jobs {
		out = append(out, proto.Clone(j).(*datapb.BatchSnapshotJob))
	}
	return metastore.ListResult{Values: out}, nil
}

func (c *testBatchCatalog) Update(_ context.Context, actions ...metastore.UpdateAction) error {
	for _, a := range actions {
		if job, ok := a.Entry.(*datapb.BatchSnapshotJob); ok {
			if c.jobs == nil {
				c.jobs = make(map[int64]*datapb.BatchSnapshotJob)
			}
			c.jobs[job.GetJobId()] = proto.Clone(job).(*datapb.BatchSnapshotJob)
		}
	}
	return nil
}

func TestDDLCallbacks_CreateAllSnapshotsReplicated(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	catalog := &testBatchCatalog{}
	jobs, err := snapshot.NewBatchSnapshotMeta(ctx, catalog)
	require.NoError(t, err)
	s := &Server{meta: meta.NewMetaWithCollections()}
	s.batchSnapshotManager = snapshot.NewBatchSnapshotManager(ctx, jobs, s.meta, nil)
	defer s.batchSnapshotManager.Close()
	c := newDDLCallbacks(s)
	control := funcutil.GetControlChannel("local0")
	body := &message.CreateAllSnapshotsMessageBody{
		Name: "nightly", Description: "backup", CompactionProtectionSeconds: 600,
		TotalCollections: 2, ExcludedRestoreIds: []int64{10, 40}, DeadlineTime: 123456789,
	}
	admission := func(id int64) message.BroadcastResultCreateAllSnapshotsMessageV2 {
		msg := message.NewCreateAllSnapshotsMessageBuilderV2().
			WithHeader(&message.CreateAllSnapshotsMessageHeader{JobId: id}).WithBody(body).
			WithClusterLevelBroadcast(message.ClusterChannels{Channels: []string{"local0", "local1"}, ControlChannel: control},
				message.OptBuildBroadcastAckBarrier()).MustBuildBroadcast()
		return message.BroadcastResultCreateAllSnapshotsMessageV2{
			Message: message.MustAsBroadcastCreateAllSnapshotsMessageV2(msg),
			Results: map[string]*message.AppendResult{
				control:  {TimeTick: 101, LastConfirmedMessageID: rmq.NewRmqID(5)},
				"local1": {TimeTick: 203, LastConfirmedMessageID: rmq.NewRmqID(7)},
			},
		}
	}
	// A replica has no reservation and uses its own physical channels.
	first := admission(42)
	require.NoError(t, c.CreateAllSnapshotsV2AckCallback(ctx, first))
	job := jobs.GetJob(42)
	require.True(t, job.GetReplicated())
	require.Equal(t, body.Name, job.SnapshotName)
	require.Equal(t, body.Description, job.Description)
	require.Equal(t, body.CompactionProtectionSeconds, job.CompactionProtectionSeconds)
	require.Equal(t, body.DeadlineTime, job.DeadlineTime)
	require.Equal(t, body.TotalCollections, job.TotalCollections)
	require.Equal(t, body.ExcludedRestoreIds, job.ExcludedRestoreIds)
	require.EqualValues(t, 101, job.CchannelFreezeTs)
	require.Len(t, job.PchannelFences, 2)
	require.Equal(t, "local1", job.PchannelFences[1].Pchannel)
	require.EqualValues(t, 203, job.PchannelFences[1].TimeTick)
	require.Equal(t, adaptor.MustGetMQWrapperIDFromMessage(rmq.NewRmqID(7)).Serialize(), job.PchannelFences[1].MsgId)
	body.Chunk = &messagespb.BatchSnapshotChunk{Last: true, Skipped: 2}
	require.ErrorIs(t, c.CreateAllSnapshotsV2AckCallback(ctx, admission(42)), merr.ErrDataIntegrity)
	page := message.NewCreateAllSnapshotsMessageBuilderV2().
		WithHeader(&message.CreateAllSnapshotsMessageHeader{JobId: 42}).
		WithBody(&message.CreateAllSnapshotsMessageBody{Chunk: body.Chunk}).WithBroadcast([]string{control}).MustBuildBroadcast()
	require.NoError(t, c.CreateAllSnapshotsV2AckCallback(ctx, message.BroadcastResultCreateAllSnapshotsMessageV2{
		Message: message.MustAsBroadcastCreateAllSnapshotsMessageV2(page),
	}))
	require.NoError(t, c.CreateAllSnapshotsV2AckCallback(ctx, first))
	require.EqualValues(t, 2, jobs.GetJob(42).SkippedCollections)
	require.Equal(t, datapb.BatchSnapshotJobState_BatchSnapshotJobCompleted, jobs.GetJob(42).State)
	body.Chunk, body.Name = nil, ""
	require.ErrorIs(t, c.CreateAllSnapshotsV2AckCallback(ctx, admission(43)), merr.ErrDataIntegrity)
	require.Nil(t, jobs.GetJob(43))
	body.Name, body.ExcludedRestoreIds = "unordered", []int64{40, 10}
	require.ErrorIs(t, c.CreateAllSnapshotsV2AckCallback(ctx, admission(43)), merr.ErrDataIntegrity)
	body.ExcludedRestoreIds = nil
	body.Name, body.TotalCollections = "empty", 0
	require.NoError(t, c.CreateAllSnapshotsV2AckCallback(ctx, admission(43)))
	empty := jobs.GetJob(43)
	require.Equal(t, datapb.BatchSnapshotJobState_BatchSnapshotJobCompleted, empty.GetState())
	require.EqualValues(t, 100, empty.Progress)
	require.Zero(t, jobs.ActiveCount())
}

func TestDDLCallbacks_CreateAllSnapshots_Fences(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	cat := &testBatchCatalog{}
	jobs, err := snapshot.NewBatchSnapshotMeta(ctx, cat)
	require.NoError(t, err)
	s := &Server{meta: meta.NewMetaWithCollections(&meta.CollectionInfo{ID: 10})}
	s.batchSnapshotManager = snapshot.NewBatchSnapshotManager(ctx, jobs, s.meta, nil)
	c := newDDLCallbacks(s)
	registry.ResetRegistration()
	defer registry.ResetRegistration()
	c.RegisterSnapshotCallbacks()
	msg := message.NewCreateAllSnapshotsMessageBuilderV2().WithUnreplicable().WithHeader(&message.CreateAllSnapshotsMessageHeader{JobId: 42}).WithBody(&message.CreateAllSnapshotsMessageBody{}).WithClusterLevelBroadcast(message.ClusterChannels{
		Channels:       []string{"p0", "p1"},
		ControlChannel: funcutil.GetControlChannel("p0"),
	}, message.OptBuildBroadcastAckMode(message.BroadcastAckModeNone)).MustBuildBroadcast()
	result := message.BroadcastResultCreateAllSnapshotsMessageV2{
		Message: message.MustAsBroadcastCreateAllSnapshotsMessageV2(msg),
		Results: map[string]*message.AppendResult{"p1": {TimeTick: 200, LastConfirmedMessageID: rmq.NewRmqID(22)}},
	}
	require.ErrorIs(t, c.CreateAllSnapshotsV2AckCallback(ctx, result), merr.ErrDataIntegrity)
	result.Results[funcutil.GetControlChannel("p0")] = &message.AppendResult{TimeTick: 100, LastConfirmedMessageID: rmq.NewRmqID(11)}
	business := result.Results["p1"]
	delete(result.Results, "p1")
	require.ErrorIs(t, c.CreateAllSnapshotsV2AckCallback(ctx, result), merr.ErrDataIntegrity)
	result.Results["p1"] = &message.AppendResult{TimeTick: 22}
	require.ErrorIs(t, c.CreateAllSnapshotsV2AckCallback(ctx, result), merr.ErrDataIntegrity)
	require.Nil(t, jobs.GetJob(42))
	require.NoError(t, s.batchSnapshotManager.ReservePreBroadcastJob(ctx, &datapb.BatchSnapshotJob{
		JobId:        42,
		SnapshotName: "batch",
		State:        datapb.BatchSnapshotJobState_BatchSnapshotJobPending,
		StartTime:    1111,
		DeadlineTime: 9999,
	}))
	result.Results["p1"] = business
	require.NoError(t, registry.CallMessageAckCallback(ctx, result.Message.BroadcastMessage(), result.Results))
	job := jobs.GetJob(42)
	require.NotNil(t, job)
	assert.Equal(t, datapb.BatchSnapshotJobState_BatchSnapshotJobPending, job.State)
	assert.EqualValues(t, 1111, job.StartTime, "ACK activation must preserve pre-broadcast StartTime")
	assert.Greater(t, job.DeadlineTime, uint64(9999), "ACK activation must replace short pre-broadcast lease with full job timeout")
	assert.EqualValues(t, 100, job.CchannelFreezeTs)
	assert.EqualValues(t, 1, job.TotalCollections)
	require.Len(t, job.PchannelFences, 2)
	assert.Equal(t, "p0", job.PchannelFences[0].Pchannel)
	assert.Equal(t, adaptor.MustGetMQWrapperIDFromMessage(rmq.NewRmqID(11)).Serialize(), job.PchannelFences[0].MsgId)
	assert.Equal(t, "p1", job.PchannelFences[1].Pchannel)
	result.Results = nil
	require.NoError(t, c.CreateAllSnapshotsV2AckCallback(ctx, result))
	assert.True(t, proto.Equal(job, jobs.GetJob(42)))
	// Checker expiration after ACK activation must NOT overwrite the activated job.
	require.NoError(t, s.batchSnapshotManager.ExpirePreBroadcastJob(ctx, 42, 10000, "expired"))
	assert.Equal(t, datapb.BatchSnapshotJobState_BatchSnapshotJobPending, jobs.GetJob(42).State)
	assert.EqualValues(t, 100, jobs.GetJob(42).CchannelFreezeTs)

	// Legacy or malformed broadcast without JobId must not fail-loop ExclusiveCluster.
	legacyMsg := message.NewCreateAllSnapshotsMessageBuilderV2().WithUnreplicable().WithHeader(&message.CreateAllSnapshotsMessageHeader{JobId: 0}).WithBody(&message.CreateAllSnapshotsMessageBody{}).WithClusterLevelBroadcast(message.ClusterChannels{
		Channels:       []string{"p0"},
		ControlChannel: funcutil.GetControlChannel("p0"),
	}, message.OptBuildBroadcastAckSyncUp()).MustBuildBroadcast()
	legacyResult := message.BroadcastResultCreateAllSnapshotsMessageV2{
		Message: message.MustAsBroadcastCreateAllSnapshotsMessageV2(legacyMsg),
	}
	require.NoError(t, c.CreateAllSnapshotsV2AckCallback(ctx, legacyResult))
	assert.Nil(t, jobs.GetJob(0))

	// Pre-broadcast reservation (no fences yet) is activated in place by AckCallback.
	require.NoError(t, s.batchSnapshotManager.ReservePreBroadcastJob(ctx, &datapb.BatchSnapshotJob{
		JobId:        43,
		SnapshotName: "pre",
		State:        datapb.BatchSnapshotJobState_BatchSnapshotJobPending,
	}))
	preMsg := message.NewCreateAllSnapshotsMessageBuilderV2().WithUnreplicable().WithHeader(&message.CreateAllSnapshotsMessageHeader{JobId: 43}).WithBody(&message.CreateAllSnapshotsMessageBody{}).WithClusterLevelBroadcast(message.ClusterChannels{
		Channels:       []string{"p0"},
		ControlChannel: funcutil.GetControlChannel("p0"),
	}, message.OptBuildBroadcastAckSyncUp()).MustBuildBroadcast()
	preResult := message.BroadcastResultCreateAllSnapshotsMessageV2{
		Message: message.MustAsBroadcastCreateAllSnapshotsMessageV2(preMsg),
		Results: map[string]*message.AppendResult{
			funcutil.GetControlChannel("p0"): {TimeTick: 150, LastConfirmedMessageID: rmq.NewRmqID(33)},
		},
	}
	require.NoError(t, c.CreateAllSnapshotsV2AckCallback(ctx, preResult))
	activated := jobs.GetJob(43)
	require.NotNil(t, activated)
	assert.EqualValues(t, 150, activated.CchannelFreezeTs)
	assert.Len(t, activated.PchannelFences, 1)

	// Replayed callback after a terminal job was recycled via watermark must NOT recreate it.
	require.NoError(t, cat.Update(ctx, metastore.SaveBatchSnapshotJob(&datapb.BatchSnapshotJob{JobId: 0, CchannelFreezeTs: 200})))
	reloadedJobs, err := snapshot.NewBatchSnapshotMeta(ctx, cat)
	require.NoError(t, err)
	c.BatchSnapshotManager = snapshot.NewBatchSnapshotManager(ctx, reloadedJobs, s.meta, nil)
	replayMsg := message.NewCreateAllSnapshotsMessageBuilderV2().WithUnreplicable().WithHeader(&message.CreateAllSnapshotsMessageHeader{JobId: 44}).WithBody(&message.CreateAllSnapshotsMessageBody{}).WithClusterLevelBroadcast(message.ClusterChannels{
		Channels:       []string{"p0"},
		ControlChannel: funcutil.GetControlChannel("p0"),
	}, message.OptBuildBroadcastAckSyncUp()).MustBuildBroadcast()
	replayResult := message.BroadcastResultCreateAllSnapshotsMessageV2{
		Message: message.MustAsBroadcastCreateAllSnapshotsMessageV2(replayMsg),
		Results: map[string]*message.AppendResult{
			funcutil.GetControlChannel("p0"): {TimeTick: 200, LastConfirmedMessageID: rmq.NewRmqID(44)},
		},
	}
	require.NoError(t, c.CreateAllSnapshotsV2AckCallback(ctx, replayResult))
	assert.Nil(t, reloadedJobs.GetJob(44), "replayed WAL callback below processed freezeTs watermark must not recreate job")

	// Late ACK arriving after an expired pre-broadcast reservation was recycled
	// (even with CchannelFreezeTs higher than any watermark) must NOT resurrect it.
	lateMsg := message.NewCreateAllSnapshotsMessageBuilderV2().WithUnreplicable().WithHeader(&message.CreateAllSnapshotsMessageHeader{JobId: 45}).WithBody(&message.CreateAllSnapshotsMessageBody{}).WithClusterLevelBroadcast(message.ClusterChannels{
		Channels:       []string{"p0"},
		ControlChannel: funcutil.GetControlChannel("p0"),
	}, message.OptBuildBroadcastAckSyncUp()).MustBuildBroadcast()
	lateResult := message.BroadcastResultCreateAllSnapshotsMessageV2{
		Message: message.MustAsBroadcastCreateAllSnapshotsMessageV2(lateMsg),
		Results: map[string]*message.AppendResult{
			funcutil.GetControlChannel("p0"): {TimeTick: 999999, LastConfirmedMessageID: rmq.NewRmqID(45)},
		},
	}
	require.NoError(t, c.CreateAllSnapshotsV2AckCallback(ctx, lateResult))
	assert.Nil(t, reloadedJobs.GetJob(45), "late ACK for missing/recycled pre-broadcast reservation must not resurrect job")
}
