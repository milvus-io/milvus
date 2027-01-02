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
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/broker"
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	kvdatacoord "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestDDLCallbacks_CreateSnapshotV2AckCallback_Success(t *testing.T) {
	ctx := context.Background()

	// Track if CreateSnapshot was called
	createSnapshotCalled := false

	defer mockey.Mock((*snapshot.Manager).GetSnapshot).Return(nil, merr.WrapErrSnapshotNotFound("test_snapshot")).Build().UnPatch()

	// Mock snapshotManager.CreateSnapshot using mockey
	mockCreateSnapshot := mockey.Mock((*snapshot.Manager).CreateSnapshot).To(func(
		sm *snapshot.Manager,
		ctx context.Context,
		collectionID int64,
		name, description string,
		compactionProtectionSeconds int64,
	) (int64, error) {
		createSnapshotCalled = true
		assert.Equal(t, int64(100), collectionID)
		assert.Equal(t, "test_snapshot", name)
		assert.Equal(t, "test description", description)
		assert.Equal(t, int64(3600), compactionProtectionSeconds)
		return 1001, nil
	}).Build()
	defer mockCreateSnapshot.UnPatch()

	// Create DDLCallbacks with real snapshotManager (mocked methods)
	server := &Server{
		snapshotManager: &snapshot.Manager{},
	}
	callbacks := newDDLCallbacks(server)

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
	}

	// Execute
	err := callbacks.CreateSnapshotV2AckCallback(ctx, result)

	// Verify
	assert.NoError(t, err)
	assert.True(t, createSnapshotCalled)
}

func TestDDLCallbacks_CreateSnapshotV2AckCallback_CreateError(t *testing.T) {
	ctx := context.Background()

	expectedErr := errors.New("create snapshot error")

	defer mockey.Mock((*snapshot.Manager).GetSnapshot).Return(nil, merr.WrapErrSnapshotNotFound("test_snapshot")).Build().UnPatch()

	// Mock snapshotManager.CreateSnapshot to return error
	mockCreateSnapshot := mockey.Mock((*snapshot.Manager).CreateSnapshot).To(func(
		sm *snapshot.Manager,
		ctx context.Context,
		collectionID int64,
		name, description string,
		compactionProtectionSeconds int64,
	) (int64, error) {
		return 0, expectedErr
	}).Build()
	defer mockCreateSnapshot.UnPatch()

	// Create DDLCallbacks
	server := &Server{
		snapshotManager: &snapshot.Manager{},
	}
	callbacks := newDDLCallbacks(server)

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

func newCreateSnapshotBroadcastResult(name string) message.BroadcastResultCreateSnapshotMessageV2 {
	return message.BroadcastResultCreateSnapshotMessageV2{
		Message: message.MustAsBroadcastCreateSnapshotMessageV2(message.NewCreateSnapshotMessageBuilderV2().
			WithHeader(&message.CreateSnapshotMessageHeader{CollectionId: 100, Name: name}).
			WithBody(&message.CreateSnapshotMessageBody{}).
			WithBroadcast([]string{"control_channel"}).
			MustBuildBroadcast()),
	}
}

// The broadcaster runs the callback again when the coordinator stops after the
// snapshot was committed but before the broadcast task was marked as done.
func TestDDLCallbacks_CreateSnapshotV2AckCallback_ReplayAfterRestart(t *testing.T) {
	ctx := context.Background()
	catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "", "")
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	result := newCreateSnapshotBroadcastResult("snap")

	nextID := int64(1000)
	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocID(mock.Anything).RunAndReturn(func(context.Context) (int64, error) {
		nextID++
		return nextID, nil
	})
	handler := meta.NewNMockHandler(t)
	handler.EXPECT().GenSnapshot(mock.Anything, int64(100)).RunAndReturn(func(context.Context, int64) (*snapshotstorage.SnapshotData, error) {
		return &snapshotstorage.SnapshotData{
			SnapshotInfo: &datapb.SnapshotInfo{CollectionId: 100},
			Collection:   &datapb.CollectionDescription{},
		}, nil
	})

	// Every start rebuilds the snapshot meta from the same catalog.
	start := func() (*ddl.Callbacks, *snapshot.SnapshotMeta) {
		snapshots, err := snapshot.NewSnapshotMeta(ctx, catalog, cm)
		require.NoError(t, err)
		t.Cleanup(snapshots.Close)
		return newDDLCallbacks(&Server{
			snapshotManager: snapshot.NewSnapshotManager(nil, snapshots, nil, alloc, handler, nil, nil, nil),
		}), snapshots
	}

	callbacks, snapshots := start()
	require.NoError(t, callbacks.CreateSnapshotV2AckCallback(ctx, result))
	created, err := snapshots.GetSnapshot(ctx, 100, "snap")
	require.NoError(t, err)

	callbacks, snapshots = start()
	require.NoError(t, callbacks.CreateSnapshotV2AckCallback(ctx, result))
	replayed, err := snapshots.GetSnapshot(ctx, 100, "snap")
	require.NoError(t, err)
	require.Equal(t, created.GetId(), replayed.GetId())

	records, err := catalog.ListSnapshots(ctx)
	require.NoError(t, err)
	require.Len(t, records, 1)

	// Other names are still created.
	require.NoError(t, callbacks.CreateSnapshotV2AckCallback(ctx, newCreateSnapshotBroadcastResult("other")))
	records, err = catalog.ListSnapshots(ctx)
	require.NoError(t, err)
	require.Len(t, records, 2)
}

func TestDDLCallbacks_CreateSnapshotV2AckCallback_LookupError(t *testing.T) {
	defer mockey.Mock((*snapshot.Manager).GetSnapshot).Return(nil, merr.ErrServiceUnavailable).Build().UnPatch()
	create := mockey.Mock((*snapshot.Manager).CreateSnapshot).Return(int64(1), nil).Build()
	defer create.UnPatch()

	callbacks := newDDLCallbacks(&Server{snapshotManager: &snapshot.Manager{}})
	err := callbacks.CreateSnapshotV2AckCallback(context.Background(), newCreateSnapshotBroadcastResult("snap"))
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.Zero(t, create.Times())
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
	callbacks := newDDLCallbacks(server)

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
	callbacks := newDDLCallbacks(server)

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
	callbacks := newDDLCallbacks(server)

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
	callbacks := newDDLCallbacks(server)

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
	callbacks := newDDLCallbacks(server)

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
	callbacks := newDDLCallbacks(server)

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
	callbacks := newDDLCallbacks(server)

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
	return &Server{
		broker: mockBroker,
		meta: &meta.Meta{
			CompactionProtection: sm,
		},
		domainMetas: domainMetas{
			snapshotMeta: sm,
			indexMeta:    &index.IndexMeta{},
		},
	}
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

// mockDescribeCollection mocks DescribeCollectionInternal to return success.
func mockDescribeCollection() *mockey.Mocker {
	return mockey.Mock(mockey.GetMethod(&broker.MockBroker{}, "DescribeCollectionInternal")).To(
		func(_ *broker.MockBroker, ctx context.Context, collectionID int64) (*milvuspb.DescribeCollectionResponse, error) {
			return &milvuspb.DescribeCollectionResponse{
				Status:         merr.Success(),
				CollectionID:   collectionID,
				CollectionName: "test_coll",
				DbName:         "default",
			}, nil
		}).Build()
}

// mockShowPartitions mocks ShowPartitions to return the given partition names.
func mockShowPartitions(names []string) *mockey.Mocker {
	return mockey.Mock(mockey.GetMethod(&broker.MockBroker{}, "ShowPartitions")).To(
		func(_ *broker.MockBroker, ctx context.Context, collectionID int64) (*milvuspb.ShowPartitionsResponse, error) {
			ids := make([]int64, len(names))
			for i := range names {
				ids[i] = int64(i + 1)
			}
			return &milvuspb.ShowPartitionsResponse{
				Status:         merr.Success(),
				PartitionNames: names,
				PartitionIDs:   ids,
			}, nil
		}).Build()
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

	m := mockey.Mock(mockey.GetMethod(&broker.MockBroker{}, "DescribeCollectionInternal")).To(
		func(_ *broker.MockBroker, ctx context.Context, collectionID int64) (*milvuspb.DescribeCollectionResponse, error) {
			return nil, errors.New("collection gone")
		}).Build()
	defer m.UnPatch()

	err := newDDLCallbacks(server).ValidateRestoreSnapshotResources(ctx, 100, buildBaseSnapshotData())

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "collection 100 does not exist")
}

func TestValidateRestoreSnapshotResources_ShowPartitionsError(t *testing.T) {
	ctx := context.Background()
	server := buildValidateTestServer(t, true)

	m1 := mockDescribeCollection()
	defer m1.UnPatch()

	m2 := mockey.Mock(mockey.GetMethod(&broker.MockBroker{}, "ShowPartitions")).To(
		func(_ *broker.MockBroker, ctx context.Context, collectionID int64) (*milvuspb.ShowPartitionsResponse, error) {
			return nil, errors.New("rpc failure")
		}).Build()
	defer m2.UnPatch()

	err := newDDLCallbacks(server).ValidateRestoreSnapshotResources(ctx, 100, buildBaseSnapshotData())

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "failed to get partitions")
}

func TestValidateRestoreSnapshotResources_PartitionNotFound(t *testing.T) {
	ctx := context.Background()
	server := buildValidateTestServer(t, true)

	m1 := mockDescribeCollection()
	defer m1.UnPatch()
	// Return partitions that do NOT include "_default"
	m2 := mockShowPartitions([]string{"other_partition"})
	defer m2.UnPatch()

	err := newDDLCallbacks(server).ValidateRestoreSnapshotResources(ctx, 100, buildBaseSnapshotData())

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "_default")
	assert.Contains(t, err.Error(), "does not exist in collection")
}

func TestValidateRestoreSnapshotResources_IndexNotFound(t *testing.T) {
	ctx := context.Background()
	server := buildValidateTestServer(t, true)

	m1 := mockDescribeCollection()
	defer m1.UnPatch()
	m2 := mockShowPartitions([]string{"_default"})
	defer m2.UnPatch()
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

	m1 := mockDescribeCollection()
	defer m1.UnPatch()
	m2 := mockShowPartitions([]string{"_default"})
	defer m2.UnPatch()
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

	m1 := mockDescribeCollection()
	defer m1.UnPatch()
	m2 := mockShowPartitions([]string{"_default"})
	defer m2.UnPatch()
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

	m1 := mockDescribeCollection()
	defer m1.UnPatch()
	m2 := mockShowPartitions([]string{"_default"})
	defer m2.UnPatch()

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

	m1 := mockDescribeCollection()
	defer m1.UnPatch()
	m2 := mockShowPartitions([]string{"_default", "part_a", "part_b"})
	defer m2.UnPatch()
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
