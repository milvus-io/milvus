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

package snapshot

import (
	"context"
	"fmt"
	"path"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/broker"
	"github.com/milvus-io/milvus/internal/datacoord/copysegment"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/metacache"
	catalogmocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type restoreAllocatorTarget struct {
	allocator.Allocator
}

func (*restoreAllocatorTarget) AllocN(int64) (int64, int64, error) {
	panic("AllocN must be patched in tests")
}

type restoreWALAccesserTarget struct {
	streaming.WALAccesser
}

// --- Test CreateSnapshot ---

func TestSnapshotManager_CreateSnapshot_Success(t *testing.T) {
	ctx := context.Background()

	// Setup mocks
	mockAllocator := allocator.NewMockAllocator(t)
	mockHandler := meta.NewNMockHandler(t)

	// Mock allocator to return snapshot ID
	mockAllocator.EXPECT().AllocID(mock.Anything).Return(int64(1001), nil).Once()

	// Mock handler to generate snapshot data
	snapshotData := &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{
			CollectionId: 100,
		},
		Segments: []*datapb.SegmentDescription{
			{SegmentId: 1, NumOfRows: 100},
		},
	}
	mockHandler.EXPECT().GenSnapshot(mock.Anything, int64(100), mock.Anything).Return(snapshotData, nil).Once()

	// Mock snapshotMeta methods using mockey
	mockGetSnapshot := mockey.Mock((*SnapshotMeta).GetSnapshot).To(func(sm *SnapshotMeta, ctx context.Context, collectionID int64, name string) (*datapb.SnapshotInfo, error) {
		return nil, errors.New("not found") // Name doesn't exist
	}).Build()
	defer mockGetSnapshot.UnPatch()

	mockSaveSnapshot := mockey.Mock((*SnapshotMeta).SaveSnapshot).To(func(sm *SnapshotMeta, ctx context.Context, data *snapshotstorage.SnapshotData) error {
		// Verify snapshot data was set correctly
		assert.Equal(t, int64(1001), data.SnapshotInfo.Id)
		assert.Equal(t, "test_snapshot", data.SnapshotInfo.Name)
		assert.Equal(t, "test description", data.SnapshotInfo.Description)
		return nil
	}).Build()
	defer mockSaveSnapshot.UnPatch()

	// Create snapshot manager. We need a properly-initialized snapshotMeta so that
	// the unconditional SetSnapshotPending / ClearSnapshotPending calls (required for
	// GenSnapshot → SaveSnapshot atomicity) don't panic on uninitialized maps.
	sm := NewSnapshotManager(
		nil,                             // meta
		CreateTestSnapshotMetaLoaded(t), // snapshotMeta
		nil,                             // copySegmentMeta
		mockAllocator,
		mockHandler,
		nil, // broker
		nil, // getChannelsFunc
		nil, // indexEngineVersionManager
	)

	// Execute
	snapshotID, err := sm.CreateSnapshot(ctx, 100, "test_snapshot", "test description", 0, nil)

	// Verify
	assert.NoError(t, err)
	assert.Equal(t, int64(1001), snapshotID)
}

func TestSnapshotManager_CreateSnapshot_DrainsIndexGC(t *testing.T) {
	const collectionID, otherCollectionID, buildID int64 = 100, 200, 5
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	metadata := CreateTestSnapshotMetaLoaded(t)
	t.Cleanup(metadata.LoaderCancel)
	catalog := catalogmocks.NewDataCoordCatalog(t)
	metadata.catalog = catalog
	catalog.EXPECT().SaveSnapshot(mock.Anything, mock.Anything).Return(nil).Times(4)
	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocID(mock.Anything).Return(int64(1), nil).Once()
	alloc.EXPECT().AllocID(mock.Anything).Return(int64(2), nil).Once()
	handler := meta.NewNMockHandler(t)
	var deleteFinished atomic.Bool
	handler.EXPECT().GenSnapshot(mock.Anything, collectionID, mock.Anything).
		Run(func(_ context.Context, _ int64, _ []*msgpb.MsgPosition) {
			assert.True(t, deleteFinished.Load(), "snapshot selection must wait for the active deletion")
		}).Return(&snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{CollectionId: collectionID},
		Collection:   &datapb.CollectionDescription{Schema: &schemapb.CollectionSchema{Name: "source"}},
		Segments: []*datapb.SegmentDescription{{
			SegmentId: 3, IndexFiles: []*indexpb.IndexFilePathInfo{{BuildID: buildID}},
		}},
	}, nil).Once()
	handler.EXPECT().GenSnapshot(mock.Anything, otherCollectionID, mock.Anything).Return(&snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{CollectionId: otherCollectionID},
		Collection:   &datapb.CollectionDescription{Schema: &schemapb.CollectionSchema{Name: "other"}},
	}, nil).Once()
	manager := NewSnapshotManager(nil, metadata, nil, alloc, handler, nil, nil, nil)

	release, ok := metadata.TryGuardIndexGC(collectionID)
	require.True(t, ok)
	release = sync.OnceFunc(release)
	defer release()
	create := func(id int64) <-chan error {
		result := make(chan error, 1)
		go func() {
			_, err := manager.CreateSnapshot(ctx, id, "snap", "", 0, nil)
			result <- err
		}()
		return result
	}
	result := create(collectionID)
	require.Eventually(t, func() bool { return metadata.IsCollectionCompactionBlocked(collectionID) }, time.Second, time.Millisecond)
	_, ok = metadata.TryGuardIndexGC(collectionID)
	require.False(t, ok, "new deletes must be deferred while the snapshot drains the active deletion")
	select {
	case err := <-create(otherCollectionID):
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("snapshot in another collection was blocked by the active deletion")
	}
	deleteFinished.Store(true)
	release()
	select {
	case err := <-result:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("snapshot did not finish after the active deletion drained")
	}
	require.False(t, metadata.IsCollectionCompactionBlocked(collectionID))
	require.True(t, metadata.IsBuildIDGCBlocked(collectionID, buildID))
}

func TestSnapshotManager_CreateSnapshot_CancelsIndexGCWait(t *testing.T) {
	const collectionID int64 = 100
	metadata := CreateTestSnapshotMetaLoaded(t)
	t.Cleanup(metadata.LoaderCancel)
	manager := NewSnapshotManager(nil, metadata, nil, allocator.NewMockAllocator(t), meta.NewNMockHandler(t), nil, nil, nil)
	release, ok := metadata.TryGuardIndexGC(collectionID)
	require.True(t, ok)
	defer release()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := manager.CreateSnapshot(ctx, collectionID, "snap", "", 0, nil)
		result <- err
	}()
	require.Eventually(t, func() bool { return metadata.IsCollectionCompactionBlocked(collectionID) }, time.Second, time.Millisecond)
	cancel()
	select {
	case err := <-result:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("snapshot did not cancel while the deletion was active")
	}
	require.False(t, metadata.IsCollectionCompactionBlocked(collectionID))
	releaseNext, ok := metadata.TryGuardIndexGC(collectionID)
	require.True(t, ok, "canceling the snapshot must unblock new deletes")
	releaseNext()
}

func TestSnapshotManager_CreateSnapshot_WithCompactionProtection(t *testing.T) {
	ctx := context.Background()

	// Setup mocks
	mockAllocator := allocator.NewMockAllocator(t)
	mockHandler := meta.NewNMockHandler(t)

	mockAllocator.EXPECT().AllocID(mock.Anything).Return(int64(2001), nil).Once()

	snapshotData := &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{
			CollectionId: 100,
		},
		Segments: []*datapb.SegmentDescription{
			{SegmentId: 1, NumOfRows: 100},
		},
	}
	mockHandler.EXPECT().GenSnapshot(mock.Anything, int64(100), mock.Anything).Return(snapshotData, nil).Once()

	mockGetSnapshot := mockey.Mock((*SnapshotMeta).GetSnapshot).To(func(sm *SnapshotMeta, ctx context.Context, collectionID int64, name string) (*datapb.SnapshotInfo, error) {
		return nil, errors.New("not found")
	}).Build()
	defer mockGetSnapshot.UnPatch()

	mockSaveSnapshot := mockey.Mock((*SnapshotMeta).SaveSnapshot).To(func(sm *SnapshotMeta, ctx context.Context, data *snapshotstorage.SnapshotData) error {
		// Verify compaction expire time is set
		assert.True(t, data.SnapshotInfo.CompactionExpireTime > 0)
		return nil
	}).Build()
	defer mockSaveSnapshot.UnPatch()

	snapshotMetaInstance := CreateTestSnapshotMetaLoaded(t)

	sm := NewSnapshotManager(
		nil,
		snapshotMetaInstance,
		nil,
		mockAllocator,
		mockHandler,
		nil,
		nil,
		nil, // indexEngineVersionManager
	)

	snapshotID, err := sm.CreateSnapshot(ctx, 100, "protected_snap", "with protection", 3600, nil)

	// Verify snapshot pending intent is cleared after CreateSnapshot completes
	assert.False(t, snapshotMetaInstance.IsCollectionCompactionBlocked(100))
	assert.NoError(t, err)
	assert.Equal(t, int64(2001), snapshotID)
}

func TestSnapshotManager_CreateSnapshot_DuplicateName(t *testing.T) {
	ctx := context.Background()

	// Mock snapshotMeta.GetSnapshot to return existing snapshot
	mockGetSnapshot := mockey.Mock((*SnapshotMeta).GetSnapshot).To(func(sm *SnapshotMeta, ctx context.Context, collectionID int64, name string) (*datapb.SnapshotInfo, error) {
		return &datapb.SnapshotInfo{Id: 1, Name: name}, nil // Name already exists
	}).Build()
	defer mockGetSnapshot.UnPatch()

	sm := NewSnapshotManager(
		nil,
		&SnapshotMeta{},
		nil,
		nil,
		nil,
		nil,
		nil,
		nil, /* indexEngineVersionManager */
	)

	// Execute
	snapshotID, err := sm.CreateSnapshot(ctx, 100, "existing_snapshot", "description", 0, nil)

	// Verify
	assert.Error(t, err)
	assert.Equal(t, int64(0), snapshotID)
	assert.True(t, errors.Is(err, merr.ErrParameterInvalid))
	assert.Contains(t, err.Error(), "already exists")
}

func TestSnapshotManager_CreateSnapshot_AllocatorError(t *testing.T) {
	ctx := context.Background()

	// Setup mocks
	mockAllocator := allocator.NewMockAllocator(t)
	expectedErr := errors.New("allocator error")
	mockAllocator.EXPECT().AllocID(mock.Anything).Return(int64(0), expectedErr).Once()

	// Mock snapshotMeta.GetSnapshot to return not found
	mockGetSnapshot := mockey.Mock((*SnapshotMeta).GetSnapshot).To(func(sm *SnapshotMeta, ctx context.Context, collectionID int64, name string) (*datapb.SnapshotInfo, error) {
		return nil, errors.New("not found")
	}).Build()
	defer mockGetSnapshot.UnPatch()

	sm := NewSnapshotManager(
		nil,
		CreateTestSnapshotMetaLoaded(t),
		nil,
		mockAllocator,
		nil,
		nil,
		nil,
		nil, /* indexEngineVersionManager */
	)

	// Execute
	snapshotID, err := sm.CreateSnapshot(ctx, 100, "test_snapshot", "description", 0, nil)

	// Verify
	assert.Error(t, err)
	assert.Equal(t, int64(0), snapshotID)
	assert.Equal(t, expectedErr, err)
}

func TestSnapshotManager_CreateSnapshot_GenSnapshotError(t *testing.T) {
	ctx := context.Background()

	// Setup mocks
	mockAllocator := allocator.NewMockAllocator(t)
	mockHandler := meta.NewNMockHandler(t)

	mockAllocator.EXPECT().AllocID(mock.Anything).Return(int64(1001), nil).Once()

	expectedErr := errors.New("gen snapshot error")
	mockHandler.EXPECT().GenSnapshot(mock.Anything, int64(100), mock.Anything).Return(nil, expectedErr).Once()

	// Mock snapshotMeta.GetSnapshot to return not found
	mockGetSnapshot := mockey.Mock((*SnapshotMeta).GetSnapshot).To(func(sm *SnapshotMeta, ctx context.Context, collectionID int64, name string) (*datapb.SnapshotInfo, error) {
		return nil, errors.New("not found")
	}).Build()
	defer mockGetSnapshot.UnPatch()

	sm := NewSnapshotManager(
		nil,
		CreateTestSnapshotMetaLoaded(t),
		nil,
		mockAllocator,
		mockHandler,
		nil,
		nil,
		nil, // indexEngineVersionManager
	)

	// Execute
	snapshotID, err := sm.CreateSnapshot(ctx, 100, "test_snapshot", "description", 0, nil)

	// Verify
	assert.Error(t, err)
	assert.Equal(t, int64(0), snapshotID)
	assert.Equal(t, expectedErr, err)
}

func TestSnapshotManager_CreateSnapshot_SaveError(t *testing.T) {
	ctx := context.Background()

	// Setup mocks
	mockAllocator := allocator.NewMockAllocator(t)
	mockHandler := meta.NewNMockHandler(t)

	mockAllocator.EXPECT().AllocID(mock.Anything).Return(int64(1001), nil).Once()

	snapshotData := &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{CollectionId: 100},
	}
	mockHandler.EXPECT().GenSnapshot(mock.Anything, int64(100), mock.Anything).Return(snapshotData, nil).Once()

	// Mock snapshotMeta methods
	mockGetSnapshot := mockey.Mock((*SnapshotMeta).GetSnapshot).To(func(sm *SnapshotMeta, ctx context.Context, collectionID int64, name string) (*datapb.SnapshotInfo, error) {
		return nil, errors.New("not found")
	}).Build()
	defer mockGetSnapshot.UnPatch()

	expectedErr := errors.New("save error")
	mockSaveSnapshot := mockey.Mock((*SnapshotMeta).SaveSnapshot).To(func(sm *SnapshotMeta, ctx context.Context, data *snapshotstorage.SnapshotData) error {
		return expectedErr
	}).Build()
	defer mockSaveSnapshot.UnPatch()

	sm := NewSnapshotManager(
		nil,
		CreateTestSnapshotMetaLoaded(t),
		nil,
		mockAllocator,
		mockHandler,
		nil,
		nil,
		nil, // indexEngineVersionManager
	)

	// Execute
	snapshotID, err := sm.CreateSnapshot(ctx, 100, "test_snapshot", "description", 0, nil)

	// Verify
	assert.Error(t, err)
	assert.Equal(t, int64(0), snapshotID)
	assert.Equal(t, expectedErr, err)
}

func TestSnapshotManager_CreateSnapshot_ClearsSnapshotPendingOnGenSnapshotError(t *testing.T) {
	ctx := context.Background()

	mockAllocator := allocator.NewMockAllocator(t)
	mockHandler := meta.NewNMockHandler(t)

	mockAllocator.EXPECT().AllocID(mock.Anything).Return(int64(1001), nil).Once()

	expectedErr := errors.New("gen snapshot error")
	mockHandler.EXPECT().GenSnapshot(mock.Anything, int64(100), mock.Anything).Return(nil, expectedErr).Once()

	mockGetSnapshot := mockey.Mock((*SnapshotMeta).GetSnapshot).To(func(sm *SnapshotMeta, ctx context.Context, collectionID int64, name string) (*datapb.SnapshotInfo, error) {
		return nil, errors.New("not found")
	}).Build()
	defer mockGetSnapshot.UnPatch()

	snapshotMetaInstance := CreateTestSnapshotMetaLoaded(t)

	sm := NewSnapshotManager(
		nil,
		snapshotMetaInstance,
		nil,
		mockAllocator,
		mockHandler,
		nil,
		nil,
		nil, // indexEngineVersionManager
	)

	_, err := sm.CreateSnapshot(ctx, 100, "test_snap", "desc", 3600, nil)
	assert.Error(t, err)

	// Verify snapshot pending intent is cleared even on error
	assert.False(t, snapshotMetaInstance.IsCollectionCompactionBlocked(100))
}

func TestSnapshotManager_CreateSnapshot_ClearsSnapshotPendingOnSaveError(t *testing.T) {
	ctx := context.Background()

	mockAllocator := allocator.NewMockAllocator(t)
	mockHandler := meta.NewNMockHandler(t)

	mockAllocator.EXPECT().AllocID(mock.Anything).Return(int64(1001), nil).Once()

	snapshotData := &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{CollectionId: 100},
	}
	mockHandler.EXPECT().GenSnapshot(mock.Anything, int64(100), mock.Anything).Return(snapshotData, nil).Once()

	mockGetSnapshot := mockey.Mock((*SnapshotMeta).GetSnapshot).To(func(sm *SnapshotMeta, ctx context.Context, collectionID int64, name string) (*datapb.SnapshotInfo, error) {
		return nil, errors.New("not found")
	}).Build()
	defer mockGetSnapshot.UnPatch()

	expectedErr := errors.New("save error")
	mockSaveSnapshot := mockey.Mock((*SnapshotMeta).SaveSnapshot).To(func(sm *SnapshotMeta, ctx context.Context, data *snapshotstorage.SnapshotData) error {
		// While inside SaveSnapshot, snapshot pending should be active
		assert.True(t, sm.IsCollectionCompactionBlocked(data.SnapshotInfo.GetCollectionId()))
		return expectedErr
	}).Build()
	defer mockSaveSnapshot.UnPatch()

	snapshotMetaInstance := CreateTestSnapshotMetaLoaded(t)

	sm := NewSnapshotManager(
		nil,
		snapshotMetaInstance,
		nil,
		mockAllocator,
		mockHandler,
		nil,
		nil,
		nil, // indexEngineVersionManager
	)

	_, err := sm.CreateSnapshot(ctx, 100, "test_snap", "desc", 3600, nil)
	assert.Error(t, err)

	// Verify snapshot pending intent is cleared after save failure
	assert.False(t, snapshotMetaInstance.IsCollectionCompactionBlocked(100))
}

// Regression for PR #48227 review comment #4: even when the user requests zero
// long-term compaction protection, CreateSnapshot must hold SetSnapshotPending
// across the GenSnapshot → SaveSnapshot window. Otherwise concurrent compaction
// could drop segments that the in-flight snapshot is about to reference, leaving
// the snapshot immediately broken. Before the fix the SetSnapshotPending call was
// gated on compactionProtectionSeconds > 0.
func TestSnapshotManager_CreateSnapshot_PendingHeldEvenWithoutLongTermProtection(t *testing.T) {
	ctx := context.Background()

	mockAllocator := allocator.NewMockAllocator(t)
	mockHandler := meta.NewNMockHandler(t)

	mockAllocator.EXPECT().AllocID(mock.Anything).Return(int64(1001), nil).Once()

	snapshotData := &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{CollectionId: 100},
		Segments:     []*datapb.SegmentDescription{{SegmentId: 1}},
	}
	mockHandler.EXPECT().GenSnapshot(mock.Anything, int64(100), mock.Anything).Return(snapshotData, nil).Once()

	mockGetSnapshot := mockey.Mock((*SnapshotMeta).GetSnapshot).To(func(sm *SnapshotMeta, ctx context.Context, collectionID int64, name string) (*datapb.SnapshotInfo, error) {
		return nil, errors.New("not found")
	}).Build()
	defer mockGetSnapshot.UnPatch()

	snapshotMetaInstance := CreateTestSnapshotMetaLoaded(t)

	// While SaveSnapshot is in flight, the collection MUST be marked as blocked so
	// concurrent compaction commits see the TOCTOU guard and back off. We observe
	// this by intercepting SaveSnapshot and asserting the block is visible at that point.
	mockSaveSnapshot := mockey.Mock((*SnapshotMeta).SaveSnapshot).To(func(sm *SnapshotMeta, ctx context.Context, data *snapshotstorage.SnapshotData) error {
		assert.True(t, sm.IsCollectionCompactionBlocked(data.SnapshotInfo.GetCollectionId()),
			"collection must be blocked during SaveSnapshot even with protection=0")
		return nil
	}).Build()
	defer mockSaveSnapshot.UnPatch()

	sm := NewSnapshotManager(
		nil,
		snapshotMetaInstance,
		nil,
		mockAllocator,
		mockHandler,
		nil,
		nil,
		nil, // indexEngineVersionManager
	)

	_, err := sm.CreateSnapshot(ctx, 100, "test_snap", "desc", 0, nil) // compactionProtectionSeconds = 0
	assert.NoError(t, err)

	// After CreateSnapshot returns, the deferred ClearSnapshotPending must have run.
	assert.False(t, snapshotMetaInstance.IsCollectionCompactionBlocked(100),
		"block must be released once CreateSnapshot finishes")
}

func TestSnapshotManager_CreateSnapshot_ClearsSnapshotPendingOnAllocError(t *testing.T) {
	ctx := context.Background()

	mockAllocator := allocator.NewMockAllocator(t)
	expectedErr := errors.New("alloc error")
	mockAllocator.EXPECT().AllocID(mock.Anything).Return(int64(0), expectedErr).Once()

	mockGetSnapshot := mockey.Mock((*SnapshotMeta).GetSnapshot).To(func(sm *SnapshotMeta, ctx context.Context, collectionID int64, name string) (*datapb.SnapshotInfo, error) {
		return nil, errors.New("not found")
	}).Build()
	defer mockGetSnapshot.UnPatch()

	snapshotMetaInstance := CreateTestSnapshotMetaLoaded(t)

	sm := NewSnapshotManager(
		nil,
		snapshotMetaInstance,
		nil,
		mockAllocator,
		nil,
		nil,
		nil,
		nil, // indexEngineVersionManager
	)

	_, err := sm.CreateSnapshot(ctx, 100, "test_snap", "desc", 3600, nil)
	assert.Error(t, err)

	// Verify snapshot pending intent is cleared after alloc failure
	assert.False(t, snapshotMetaInstance.IsCollectionCompactionBlocked(100))
}

// --- Test DropSnapshot ---

func TestSnapshotManager_DropSnapshot_Success(t *testing.T) {
	ctx := context.Background()

	// Mock GetSnapshot to return existing snapshot
	mockGetSnapshot := mockey.Mock((*SnapshotMeta).GetSnapshot).To(func(sm *SnapshotMeta, ctx context.Context, collectionID int64, name string) (*datapb.SnapshotInfo, error) {
		return &datapb.SnapshotInfo{Id: 1, Name: name}, nil
	}).Build()
	defer mockGetSnapshot.UnPatch()

	mockDropSnapshot := mockey.Mock((*SnapshotMeta).DropSnapshot).To(func(sm *SnapshotMeta, ctx context.Context, collectionID int64, name string) error {
		assert.Equal(t, "test_snapshot", name)
		return nil
	}).Build()
	defer mockDropSnapshot.UnPatch()

	sm := NewSnapshotManager(
		nil,
		&SnapshotMeta{},
		nil,
		nil,
		nil,
		nil,
		nil,
		nil, /* indexEngineVersionManager */
	)

	// Execute
	err := sm.DropSnapshot(ctx, int64(100), "test_snapshot")

	// Verify
	assert.NoError(t, err)
}

func TestSnapshotManager_DropSnapshot_NotFound_Idempotent(t *testing.T) {
	ctx := context.Background()

	// Mock GetSnapshot to return not found (snapshot doesn't exist)
	mockGetSnapshot := mockey.Mock((*SnapshotMeta).GetSnapshot).To(func(sm *SnapshotMeta, ctx context.Context, collectionID int64, name string) (*datapb.SnapshotInfo, error) {
		return nil, merr.WrapErrSnapshotNotFound(name, fmt.Sprintf("collection %d", collectionID))
	}).Build()
	defer mockGetSnapshot.UnPatch()

	sm := NewSnapshotManager(
		nil,
		&SnapshotMeta{},
		nil,
		nil,
		nil,
		nil,
		nil,
		nil, /* indexEngineVersionManager */
	)

	// Execute - should succeed even if snapshot doesn't exist (idempotent)
	err := sm.DropSnapshot(ctx, int64(100), "nonexistent_snapshot")

	// Verify
	assert.NoError(t, err)
}

func TestSnapshotManager_DropSnapshot_Error(t *testing.T) {
	ctx := context.Background()

	// Mock GetSnapshot to return existing snapshot
	mockGetSnapshot := mockey.Mock((*SnapshotMeta).GetSnapshot).To(func(sm *SnapshotMeta, ctx context.Context, collectionID int64, name string) (*datapb.SnapshotInfo, error) {
		return &datapb.SnapshotInfo{Id: 1, Name: name}, nil
	}).Build()
	defer mockGetSnapshot.UnPatch()

	expectedErr := errors.New("drop error")
	mockDropSnapshot := mockey.Mock((*SnapshotMeta).DropSnapshot).To(func(sm *SnapshotMeta, ctx context.Context, collectionID int64, name string) error {
		return expectedErr
	}).Build()
	defer mockDropSnapshot.UnPatch()

	sm := NewSnapshotManager(
		nil,
		&SnapshotMeta{},
		nil,
		nil,
		nil,
		nil,
		nil,
		nil, /* indexEngineVersionManager */
	)

	// Execute
	err := sm.DropSnapshot(ctx, int64(100), "test_snapshot")

	// Verify
	assert.Error(t, err)
	assert.Equal(t, expectedErr, err)
}

// --- Test GetSnapshot ---

func TestSnapshotManager_GetSnapshot_Success(t *testing.T) {
	ctx := context.Background()

	expectedInfo := &datapb.SnapshotInfo{
		Id:           1001,
		Name:         "test_snapshot",
		CollectionId: 100,
	}

	mockGetSnapshot := mockey.Mock((*SnapshotMeta).GetSnapshot).To(func(sm *SnapshotMeta, ctx context.Context, collectionID int64, name string) (*datapb.SnapshotInfo, error) {
		assert.Equal(t, "test_snapshot", name)
		return expectedInfo, nil
	}).Build()
	defer mockGetSnapshot.UnPatch()

	sm := NewSnapshotManager(
		nil,
		&SnapshotMeta{},
		nil,
		nil,
		nil,
		nil,
		nil,
		nil, /* indexEngineVersionManager */
	)

	// Execute
	info, err := sm.GetSnapshot(ctx, int64(100), "test_snapshot")

	// Verify
	assert.NoError(t, err)
	assert.Equal(t, expectedInfo, info)
}

func TestSnapshotManager_GetSnapshot_NotFound(t *testing.T) {
	ctx := context.Background()

	expectedErr := errors.New("snapshot not found")
	mockGetSnapshot := mockey.Mock((*SnapshotMeta).GetSnapshot).To(func(sm *SnapshotMeta, ctx context.Context, collectionID int64, name string) (*datapb.SnapshotInfo, error) {
		return nil, expectedErr
	}).Build()
	defer mockGetSnapshot.UnPatch()

	sm := NewSnapshotManager(
		nil,
		&SnapshotMeta{},
		nil,
		nil,
		nil,
		nil,
		nil,
		nil, /* indexEngineVersionManager */
	)

	// Execute
	info, err := sm.GetSnapshot(ctx, int64(100), "nonexistent")

	// Verify
	assert.Error(t, err)
	assert.Nil(t, info)
	assert.Equal(t, expectedErr, err)
}

// --- Test DescribeSnapshot ---

func TestSnapshotManager_DescribeSnapshot_Success(t *testing.T) {
	ctx := context.Background()

	expectedData := &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{
			Id:           1001,
			Name:         "test_snapshot",
			CollectionId: 100,
		},
		Segments: []*datapb.SegmentDescription{
			{SegmentId: 1, NumOfRows: 100},
		},
	}

	mockReadSnapshotData := mockey.Mock((*SnapshotMeta).ReadSnapshotData).To(func(sm *SnapshotMeta, ctx context.Context, collectionID int64, name string, includeSegments bool) (*snapshotstorage.SnapshotData, error) {
		assert.Equal(t, "test_snapshot", name)
		assert.False(t, includeSegments)
		return expectedData, nil
	}).Build()
	defer mockReadSnapshotData.UnPatch()

	sm := NewSnapshotManager(
		nil,
		&SnapshotMeta{},
		nil,
		nil,
		nil,
		nil,
		nil,
		nil, /* indexEngineVersionManager */
	)

	// Execute
	data, err := sm.DescribeSnapshot(ctx, int64(100), "test_snapshot")

	// Verify
	assert.NoError(t, err)
	assert.Equal(t, expectedData, data)
}

func TestSnapshotManager_DescribeSnapshot_NotFound(t *testing.T) {
	ctx := context.Background()

	expectedErr := errors.New("snapshot not found")
	mockReadSnapshotData := mockey.Mock((*SnapshotMeta).ReadSnapshotData).To(func(sm *SnapshotMeta, ctx context.Context, collectionID int64, name string, includeSegments bool) (*snapshotstorage.SnapshotData, error) {
		return nil, expectedErr
	}).Build()
	defer mockReadSnapshotData.UnPatch()

	sm := NewSnapshotManager(
		nil,
		&SnapshotMeta{},
		nil,
		nil,
		nil,
		nil,
		nil,
		nil, /* indexEngineVersionManager */
	)

	// Execute
	data, err := sm.DescribeSnapshot(ctx, int64(100), "nonexistent")

	// Verify
	assert.Error(t, err)
	assert.Nil(t, data)
	assert.Equal(t, expectedErr, err)
}

// --- Test ListSnapshots ---

func TestSnapshotManager_ListSnapshots_Success(t *testing.T) {
	ctx := context.Background()

	expectedSnapshots := []*datapb.SnapshotSummary{{Name: "snapshot1"}, {Name: "snapshot2"}, {Name: "snapshot3"}}

	mockListSnapshots := mockey.Mock((*SnapshotMeta).ListSnapshots).To(func(sm *SnapshotMeta, ctx context.Context, collectionID, partitionID int64) ([]*datapb.SnapshotSummary, error) {
		assert.Equal(t, int64(100), collectionID)
		assert.Equal(t, int64(0), partitionID)
		return expectedSnapshots, nil
	}).Build()
	defer mockListSnapshots.UnPatch()

	sm := NewSnapshotManager(
		nil,
		&SnapshotMeta{},
		nil,
		nil,
		nil,
		nil,
		nil,
		nil, /* indexEngineVersionManager */
	)

	// Execute
	snapshots, err := sm.ListSnapshots(ctx, 100, 0, 0)

	// Verify
	assert.NoError(t, err)
	assert.Equal(t, expectedSnapshots, snapshots)
}

func TestSnapshotManager_ListSnapshots_Error(t *testing.T) {
	ctx := context.Background()

	expectedErr := errors.New("list error")
	mockListSnapshots := mockey.Mock((*SnapshotMeta).ListSnapshots).To(func(sm *SnapshotMeta, ctx context.Context, collectionID, partitionID int64) ([]*datapb.SnapshotSummary, error) {
		return nil, expectedErr
	}).Build()
	defer mockListSnapshots.UnPatch()

	sm := NewSnapshotManager(
		nil,
		&SnapshotMeta{},
		nil,
		nil,
		nil,
		nil,
		nil,
		nil, /* indexEngineVersionManager */
	)

	// Execute
	snapshots, err := sm.ListSnapshots(ctx, 100, 0, 0)

	// Verify
	assert.Error(t, err)
	assert.Nil(t, snapshots)
	assert.Equal(t, expectedErr, err)
}

// --- Test GetRestoreState ---

func TestSnapshotManager_GetRestoreState_Success(t *testing.T) {
	ctx := context.Background()

	// Create a real copy segment job for testing
	testJob := &copysegment.Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:          2001,
			SnapshotName:   "test_snapshot",
			CollectionId:   100,
			State:          datapb.CopySegmentJobState_CopySegmentJobExecuting,
			TotalSegments:  10,
			CopiedSegments: 5,
			StartTs:        1000000000,
			CompleteTs:     0,
		},
	}

	// Mock copySegmentMeta.GetJob using mockey
	mockGetJob := mockey.Mock((*copysegment.Meta).GetJob).To(func(csm *copysegment.Meta, ctx context.Context, jobID int64) copysegment.CopySegmentJob {
		if jobID == 2001 {
			return testJob
		}
		return nil
	}).Build()
	defer mockGetJob.UnPatch()

	sm := NewSnapshotManager(
		nil,
		nil,
		&copysegment.Meta{},
		nil,
		nil,
		nil,
		nil,
		nil, // indexEngineVersionManager
	)

	// Execute
	info, err := sm.GetRestoreState(ctx, 2001)

	// Verify
	assert.NoError(t, err)
	assert.NotNil(t, info)
	assert.Equal(t, int64(2001), info.GetJobId())
	assert.Equal(t, "test_snapshot", info.GetSnapshotName())
	assert.Equal(t, datapb.RestoreSnapshotState_RestoreSnapshotExecuting, info.GetState())
	assert.Equal(t, int32(50), info.GetProgress()) // 5/10 * 100 = 50%
}

func TestSnapshotManager_GetRestoreState_NotFound(t *testing.T) {
	ctx := context.Background()

	mockGetJob := mockey.Mock((*copysegment.Meta).GetJob).To(func(csm *copysegment.Meta, ctx context.Context, jobID int64) copysegment.CopySegmentJob {
		return nil
	}).Build()
	defer mockGetJob.UnPatch()

	sm := NewSnapshotManager(
		nil,
		nil,
		&copysegment.Meta{},
		nil,
		nil,
		nil,
		nil,
		nil, // indexEngineVersionManager
	)

	// Execute
	info, err := sm.GetRestoreState(ctx, 9999)

	// Verify
	assert.Error(t, err)
	assert.Nil(t, info)
}

// --- Test ListRestoreJobs ---

func TestSnapshotManager_ListRestoreJobs_Success(t *testing.T) {
	ctx := context.Background()

	testJobs := []copysegment.CopySegmentJob{
		&copysegment.Job{
			CopySegmentJob: &datapb.CopySegmentJob{
				JobId:          1,
				SnapshotName:   "snapshot1",
				CollectionId:   100,
				State:          datapb.CopySegmentJobState_CopySegmentJobCompleted,
				TotalSegments:  10,
				CopiedSegments: 10,
			},
		},
		&copysegment.Job{
			CopySegmentJob: &datapb.CopySegmentJob{
				JobId:          2,
				SnapshotName:   "snapshot2",
				CollectionId:   200,
				State:          datapb.CopySegmentJobState_CopySegmentJobPending,
				TotalSegments:  5,
				CopiedSegments: 0,
			},
		},
	}

	mockGetJobBy := mockey.Mock((*copysegment.Meta).GetJobBy).To(func(csm *copysegment.Meta, ctx context.Context, filters ...copysegment.CopySegmentJobFilter) []copysegment.CopySegmentJob {
		return testJobs
	}).Build()
	defer mockGetJobBy.UnPatch()

	sm := NewSnapshotManager(
		&meta.Meta{},
		nil,
		&copysegment.Meta{},
		nil,
		nil,
		nil,
		nil,
		nil, // indexEngineVersionManager
	)

	// Execute - no filter
	jobs, err := sm.ListRestoreJobs(ctx, 0, 0)

	// Verify
	assert.NoError(t, err)
	assert.Len(t, jobs, 2)
}

func TestSnapshotManager_ListRestoreJobs_FilterByCollectionID(t *testing.T) {
	ctx := context.Background()

	testJobs := []copysegment.CopySegmentJob{
		&copysegment.Job{
			CopySegmentJob: &datapb.CopySegmentJob{
				JobId:          1,
				SnapshotName:   "snapshot1",
				CollectionId:   100,
				State:          datapb.CopySegmentJobState_CopySegmentJobCompleted,
				TotalSegments:  10,
				CopiedSegments: 10,
			},
		},
		&copysegment.Job{
			CopySegmentJob: &datapb.CopySegmentJob{
				JobId:          2,
				SnapshotName:   "snapshot2",
				CollectionId:   200,
				State:          datapb.CopySegmentJobState_CopySegmentJobPending,
				TotalSegments:  5,
				CopiedSegments: 0,
			},
		},
		&copysegment.Job{
			CopySegmentJob: &datapb.CopySegmentJob{
				JobId:          3,
				SnapshotName:   "snapshot3",
				CollectionId:   100,
				State:          datapb.CopySegmentJobState_CopySegmentJobExecuting,
				TotalSegments:  8,
				CopiedSegments: 4,
			},
		},
	}

	mockGetJobBy := mockey.Mock((*copysegment.Meta).GetJobBy).To(func(csm *copysegment.Meta, ctx context.Context, filters ...copysegment.CopySegmentJobFilter) []copysegment.CopySegmentJob {
		return testJobs
	}).Build()
	defer mockGetJobBy.UnPatch()

	sm := NewSnapshotManager(
		&meta.Meta{},
		nil,
		&copysegment.Meta{},
		nil,
		nil,
		nil,
		nil,
		nil, // indexEngineVersionManager
	)

	// Execute - filter by collection ID 100
	jobs, err := sm.ListRestoreJobs(ctx, 100, 0)

	// Verify - should return 2 jobs for collection 100
	assert.NoError(t, err)
	assert.Len(t, jobs, 2)
	for _, job := range jobs {
		assert.Equal(t, int64(100), job.GetCollectionId())
	}

	// Execute - filter by collection ID 200
	jobs, err = sm.ListRestoreJobs(ctx, 200, 0)

	// Verify - should return 1 job for collection 200
	assert.NoError(t, err)
	assert.Len(t, jobs, 1)
	assert.Equal(t, int64(200), jobs[0].GetCollectionId())
	assert.Equal(t, int64(2), jobs[0].GetJobId())

	// Execute - filter by non-existent collection ID
	jobs, err = sm.ListRestoreJobs(ctx, 999, 0)

	// Verify - should return 0 jobs
	assert.NoError(t, err)
	assert.Len(t, jobs, 0)
}

// --- Test ListRestoreJobs with dbID filtering ---

func TestSnapshotManager_ListRestoreJobs_FilterByDbID(t *testing.T) {
	ctx := context.Background()

	testJobs := []copysegment.CopySegmentJob{
		&copysegment.Job{CopySegmentJob: &datapb.CopySegmentJob{
			JobId: 1, SnapshotName: "snap1", CollectionId: 100,
			State: datapb.CopySegmentJobState_CopySegmentJobCompleted, TotalSegments: 10, CopiedSegments: 10,
		}},
		&copysegment.Job{CopySegmentJob: &datapb.CopySegmentJob{
			JobId: 2, SnapshotName: "snap2", CollectionId: 200,
			State: datapb.CopySegmentJobState_CopySegmentJobPending, TotalSegments: 5, CopiedSegments: 0,
		}},
		&copysegment.Job{CopySegmentJob: &datapb.CopySegmentJob{
			JobId: 3, SnapshotName: "snap3", CollectionId: 300,
			State: datapb.CopySegmentJobState_CopySegmentJobExecuting, TotalSegments: 8, CopiedSegments: 4,
		}},
	}

	mockGetJobBy := mockey.Mock((*copysegment.Meta).GetJobBy).To(func(csm *copysegment.Meta, ctx context.Context, filters ...copysegment.CopySegmentJobFilter) []copysegment.CopySegmentJob {
		return testJobs
	}).Build()
	defer mockGetJobBy.UnPatch()

	// Build meta with collections in different databases
	ms := metacache.NewMetaStore(nil)
	m := &meta.Meta{
		MetaStore: ms,
	}
	m.AddCollection(&meta.CollectionInfo{ID: 100, DatabaseID: 1})
	m.AddCollection(&meta.CollectionInfo{ID: 200, DatabaseID: 1})
	m.AddCollection(&meta.CollectionInfo{ID: 300, DatabaseID: 2})

	sm := NewSnapshotManager(m, nil, &copysegment.Meta{}, nil, nil, nil, nil, nil)

	t.Run("dbID_filter", func(t *testing.T) {
		// dbID=1 should return jobs for collections 100 and 200
		jobs, err := sm.ListRestoreJobs(ctx, 0, 1)
		assert.NoError(t, err)
		assert.Len(t, jobs, 2)
		assert.Equal(t, int64(1), jobs[0].GetJobId())
		assert.Equal(t, int64(2), jobs[1].GetJobId())
	})

	t.Run("dbID_filter_different_db", func(t *testing.T) {
		// dbID=2 should return job for collection 300
		jobs, err := sm.ListRestoreJobs(ctx, 0, 2)
		assert.NoError(t, err)
		assert.Len(t, jobs, 1)
		assert.Equal(t, int64(3), jobs[0].GetJobId())
	})

	t.Run("dbID_filter_no_match", func(t *testing.T) {
		// dbID=999 should return empty
		jobs, err := sm.ListRestoreJobs(ctx, 0, 999)
		assert.NoError(t, err)
		assert.Len(t, jobs, 0)
	})

	t.Run("collectionID_takes_priority", func(t *testing.T) {
		// When collectionID is set, dbID is ignored
		jobs, err := sm.ListRestoreJobs(ctx, 100, 1)
		assert.NoError(t, err)
		assert.Len(t, jobs, 1)
		assert.Equal(t, int64(1), jobs[0].GetJobId())
	})
}

// --- Test Helper Functions ---

func TestSnapshotManager_ConvertJobState(t *testing.T) {
	sm := &Manager{}

	tests := []struct {
		input    datapb.CopySegmentJobState
		expected datapb.RestoreSnapshotState
	}{
		{datapb.CopySegmentJobState_CopySegmentJobPending, datapb.RestoreSnapshotState_RestoreSnapshotPending},
		{datapb.CopySegmentJobState_CopySegmentJobExecuting, datapb.RestoreSnapshotState_RestoreSnapshotExecuting},
		{datapb.CopySegmentJobState_CopySegmentJobCompleted, datapb.RestoreSnapshotState_RestoreSnapshotCompleted},
		{datapb.CopySegmentJobState_CopySegmentJobFailed, datapb.RestoreSnapshotState_RestoreSnapshotFailed},
		{datapb.CopySegmentJobState(999), datapb.RestoreSnapshotState_RestoreSnapshotNone}, // Unknown state
	}

	for _, tt := range tests {
		result := sm.convertJobState(tt.input)
		assert.Equal(t, tt.expected, result)
	}
}

func TestSnapshotManager_CalculateProgress(t *testing.T) {
	sm := &Manager{}

	tests := []struct {
		name           string
		totalSegments  int64
		copiedSegments int64
		expected       int32
	}{
		{"0% progress", 10, 0, 0},
		{"50% progress", 10, 5, 50},
		{"100% progress", 10, 10, 100},
		{"zero total", 0, 0, 100}, // No segments to copy means 100% complete
		{"partial progress", 3, 1, 33},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			job := &copysegment.Job{
				CopySegmentJob: &datapb.CopySegmentJob{
					TotalSegments:  tt.totalSegments,
					CopiedSegments: tt.copiedSegments,
				},
			}
			result := sm.calculateProgress(job)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestSnapshotManager_CalculateTimeCost(t *testing.T) {
	sm := &Manager{}

	tests := []struct {
		name       string
		startTs    uint64
		completeTs uint64
		expected   uint64
	}{
		{"completed job", 1000000000, 2000000000, 1000}, // 1 second = 1000 ms
		{"not started", 0, 0, 0},
		{"in progress", 1000000000, 0, 0},
		{"5 seconds", 1000000000, 6000000000, 5000},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			job := &copysegment.Job{
				CopySegmentJob: &datapb.CopySegmentJob{
					StartTs:    tt.startTs,
					CompleteTs: tt.completeTs,
				},
			}
			result := sm.calculateTimeCost(job)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestSnapshotManager_BuildRestoreInfo(t *testing.T) {
	sm := &Manager{}

	job := &copysegment.Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:          1001,
			SnapshotName:   "snapshot1",
			CollectionId:   100,
			State:          datapb.CopySegmentJobState_CopySegmentJobCompleted,
			TotalSegments:  10,
			CopiedSegments: 10,
			StartTs:        1000000000,
			CompleteTs:     3000000000,
		},
	}

	result := sm.buildRestoreInfo(job)

	assert.Equal(t, int64(1001), result.GetJobId())
	assert.Equal(t, "snapshot1", result.GetSnapshotName())
	assert.Equal(t, int64(100), result.GetCollectionId())
	assert.Equal(t, datapb.RestoreSnapshotState_RestoreSnapshotCompleted, result.GetState())
	assert.Equal(t, int32(100), result.GetProgress())
	assert.Equal(t, uint64(2000), result.GetTimeCost()) // 2 seconds = 2000 ms
}

// --- Test BuildChannelMapping ---

func TestSnapshotManager_BuildChannelMapping_Success(t *testing.T) {
	ctx := context.Background()

	// Test pchannel-based mapping with VirtualChannelNames
	// Snapshot vchannels: dml_0_100v0, dml_1_100v1 (collectionID=100)
	// Target vchannels: dml_0_200v0, dml_1_200v1 (collectionID=200)
	// Mapping should be based on pchannel: dml_0 -> dml_0, dml_1 -> dml_1
	snapshotData := &snapshotstorage.SnapshotData{
		Collection: &datapb.CollectionDescription{
			VirtualChannelNames: []string{"dml_1_100v1", "dml_0_100v0"},
		},
		Segments: []*datapb.SegmentDescription{
			{SegmentId: 1, ChannelName: "dml_0_100v0"},
			{SegmentId: 2, ChannelName: "dml_1_100v1"},
		},
	}

	// Mock getChannelsByCollectionID - target collection has same pchannels
	getChannelsFunc := func(ctx context.Context, collectionID int64) ([]meta.RWChannel, error) {
		return []meta.RWChannel{
			&meta.ChannelMeta{Name: "dml_1_200v1"},
			&meta.ChannelMeta{Name: "dml_0_200v0"},
		}, nil
	}

	sm := &Manager{
		getChannelsByCollectionID: getChannelsFunc,
	}

	originalChannels := append([]string(nil), snapshotData.Collection.GetVirtualChannelNames()...)

	// Execute
	mapping, err := sm.buildChannelMapping(ctx, snapshotData, 200)

	// Verify
	assert.NoError(t, err)
	assert.Len(t, mapping, 2)
	// Mapping by pchannel: dml_0_100v0 -> dml_0_200v0, dml_1_100v1 -> dml_1_200v1
	assert.Equal(t, "dml_0_200v0", mapping["dml_0_100v0"])
	assert.Equal(t, "dml_1_200v1", mapping["dml_1_100v1"])
	assert.Equal(t, originalChannels, snapshotData.Collection.GetVirtualChannelNames())
}

func TestSnapshotManager_BuildChannelMapping_EmptySegments(t *testing.T) {
	ctx := context.Background()

	snapshotData := &snapshotstorage.SnapshotData{
		Segments: []*datapb.SegmentDescription{},
	}

	sm := &Manager{}

	// Execute
	mapping, err := sm.buildChannelMapping(ctx, snapshotData, 100)

	// Verify
	assert.NoError(t, err)
	assert.Empty(t, mapping)
}

func TestSnapshotManager_BuildChannelMapping_CountMismatch(t *testing.T) {
	ctx := context.Background()

	// Snapshot has 2 vchannels but target only has 1
	snapshotData := &snapshotstorage.SnapshotData{
		Collection: &datapb.CollectionDescription{
			VirtualChannelNames: []string{"dml_0_100v0", "dml_1_100v1"},
		},
		Segments: []*datapb.SegmentDescription{
			{SegmentId: 1, ChannelName: "dml_0_100v0"},
			{SegmentId: 2, ChannelName: "dml_1_100v1"},
		},
	}

	// Mock getChannelsByCollectionID - returns different count
	getChannelsFunc := func(ctx context.Context, collectionID int64) ([]meta.RWChannel, error) {
		return []meta.RWChannel{
			&meta.ChannelMeta{Name: "dml_0_200v0"},
		}, nil
	}

	sm := &Manager{
		getChannelsByCollectionID: getChannelsFunc,
	}

	// Execute
	mapping, err := sm.buildChannelMapping(ctx, snapshotData, 200)

	// Verify
	assert.Error(t, err)
	assert.Nil(t, mapping)
	assert.Contains(t, err.Error(), "channel count mismatch")
}

func TestSnapshotManager_BuildChannelMapping_GetChannelsError(t *testing.T) {
	ctx := context.Background()

	snapshotData := &snapshotstorage.SnapshotData{
		Collection: &datapb.CollectionDescription{
			VirtualChannelNames: []string{"dml_0_100v0"},
		},
		Segments: []*datapb.SegmentDescription{
			{SegmentId: 1, ChannelName: "dml_0_100v0"},
		},
	}

	expectedErr := errors.New("get channels error")
	getChannelsFunc := func(ctx context.Context, collectionID int64) ([]meta.RWChannel, error) {
		return nil, expectedErr
	}

	sm := &Manager{
		getChannelsByCollectionID: getChannelsFunc,
	}

	// Execute
	mapping, err := sm.buildChannelMapping(ctx, snapshotData, 200)

	// Verify
	assert.Error(t, err)
	assert.Nil(t, mapping)
	assert.Equal(t, expectedErr, err)
}

// --- Test RestoreSnapshot ---

func TestRestoreSnapshot_ValidationFailsCloseBroadcasterBeforeRollback(t *testing.T) {
	ctx := context.Background()

	// Track call order
	var callOrder []string

	// Mock snapshotMeta.GetSnapshot (Phase 0 TOCTOU re-check) to succeed.
	mGet := mockey.Mock((*SnapshotMeta).PinSnapshot).Return(int64(42), 1, nil).Build()
	defer mGet.UnPatch()
	mUnpin := mockey.Mock((*SnapshotMeta).UnpinSnapshot).Return(int64(0), "", 0, nil).Build()
	defer mUnpin.UnPatch()

	// Mock ReadSnapshotData
	m1 := mockey.Mock((*SnapshotMeta).ReadSnapshotData).Return(&snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{Name: "snap1"},
		Segments:     []*datapb.SegmentDescription{},
		Indexes:      nil,
	}, nil).Build()
	defer m1.UnPatch()

	// Mock validateCMEKCompatibility
	m2 := mockey.Mock((*Manager).validateCMEKCompatibility).Return(nil).Build()
	defer m2.UnPatch()

	// Mock RestoreCollection
	m3 := mockey.Mock((*Manager).RestoreCollection).Return(int64(200), nil).Build()
	defer m3.UnPatch()

	// Mock RestoreIndexes
	m4 := mockey.Mock((*Manager).RestoreIndexes).Return(nil).Build()
	defer m4.UnPatch()

	mockAlloc := &restoreAllocatorTarget{}
	mAlloc := mockey.Mock((*restoreAllocatorTarget).AllocID).Return(int64(999), nil).Build()
	defer mAlloc.UnPatch()

	sm := &Manager{
		Broker:          &restoreBrokerTarget{},
		meta:            NewRestoreAbsentTargetMeta(),
		Allocator:       mockAlloc,
		snapshotMeta:    &SnapshotMeta{},
		copySegmentMeta: &copysegment.Meta{},
	}

	// Phase 0 lock holder (no-op; only tracks acquire/release).
	phase0Lock := &mockBroadcastAPI{closeFn: func() { callOrder = append(callOrder, "phase0_close") }}
	startRestoreLock := func(ctx context.Context, sourceCollectionID int64, snapshotName, targetDbName, targetCollectionName string) (broadcaster.BroadcastAPI, error) {
		callOrder = append(callOrder, "phase0_lock")
		return phase0Lock, nil
	}

	// Mock broadcaster that tracks Close calls
	closeCalled := 0
	mockBroadcaster := &mockBroadcastAPI{
		closeFn: func() {
			closeCalled++
			callOrder = append(callOrder, "close")
		},
	}

	startBroadcaster := func(ctx context.Context, collectionID int64, snapshotName string) (broadcaster.BroadcastAPI, error) {
		callOrder = append(callOrder, "start_broadcaster")
		return mockBroadcaster, nil
	}

	rollbackCalled := false
	rollback := func(ctx context.Context, dbName, collName string) error {
		rollbackCalled = true
		callOrder = append(callOrder, "rollback")
		return nil
	}

	validateResources := func(ctx context.Context, collectionID int64, snapshotData *snapshotstorage.SnapshotData) error {
		callOrder = append(callOrder, "validate")
		return errors.New("partition missing")
	}

	// Execute
	jobID, err := sm.RestoreSnapshot(ctx, int64(100), "snap1", "target_coll", "default",
		startRestoreLock, startBroadcaster, rollback, validateResources)

	// Verify
	assert.Error(t, err)
	assert.Equal(t, int64(0), jobID)
	assert.Contains(t, err.Error(), "resource validation failed")
	assert.True(t, rollbackCalled)

	// Key assertion: Close must happen BEFORE rollback (Phase 4 broadcaster).
	// Phase 0 lock is acquired first and released before Phase 1.
	assert.Equal(t, []string{"phase0_lock", "phase0_close", "start_broadcaster", "validate", "close", "rollback"}, callOrder)

	// Phase 4 broadcaster closed exactly once (not double-closed by defer)
	assert.Equal(t, 1, closeCalled)

	// Ref count was claimed and released on the failure path.
}

func TestRestoreSnapshot_ValidationFailsRollbackAlsoFails(t *testing.T) {
	ctx := context.Background()

	mGet := mockey.Mock((*SnapshotMeta).PinSnapshot).Return(int64(42), 1, nil).Build()
	defer mGet.UnPatch()
	mUnpin := mockey.Mock((*SnapshotMeta).UnpinSnapshot).Return(int64(0), "", 0, nil).Build()
	defer mUnpin.UnPatch()

	m1 := mockey.Mock((*SnapshotMeta).ReadSnapshotData).Return(&snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{Name: "snap1"},
		Segments:     []*datapb.SegmentDescription{},
	}, nil).Build()
	defer m1.UnPatch()

	m2 := mockey.Mock((*Manager).validateCMEKCompatibility).Return(nil).Build()
	defer m2.UnPatch()

	m3 := mockey.Mock((*Manager).RestoreCollection).Return(int64(200), nil).Build()
	defer m3.UnPatch()

	m4 := mockey.Mock((*Manager).RestoreIndexes).Return(nil).Build()
	defer m4.UnPatch()

	mockAlloc := &restoreAllocatorTarget{}
	mAlloc := mockey.Mock((*restoreAllocatorTarget).AllocID).Return(int64(999), nil).Build()
	defer mAlloc.UnPatch()

	sm := &Manager{
		Broker:          &restoreBrokerTarget{},
		meta:            NewRestoreAbsentTargetMeta(),
		Allocator:       mockAlloc,
		snapshotMeta:    &SnapshotMeta{},
		copySegmentMeta: &copysegment.Meta{},
	}

	phase0Lock := &mockBroadcastAPI{closeFn: func() {}}
	startRestoreLock := func(ctx context.Context, sourceCollectionID int64, snapshotName, targetDbName, targetCollectionName string) (broadcaster.BroadcastAPI, error) {
		return phase0Lock, nil
	}

	closeCalled := 0
	mockBcast := &mockBroadcastAPI{closeFn: func() { closeCalled++ }}

	startBroadcaster := func(ctx context.Context, collectionID int64, snapshotName string) (broadcaster.BroadcastAPI, error) {
		return mockBcast, nil
	}
	rollback := func(ctx context.Context, dbName, collName string) error {
		return errors.New("rollback failed too")
	}
	validateResources := func(ctx context.Context, collectionID int64, snapshotData *snapshotstorage.SnapshotData) error {
		return errors.New("validation error")
	}

	jobID, err := sm.RestoreSnapshot(ctx, int64(100), "snap1", "target", "default",
		startRestoreLock, startBroadcaster, rollback, validateResources)

	assert.Error(t, err)
	assert.Equal(t, int64(0), jobID)
	assert.Contains(t, err.Error(), "resource validation failed")
	// Phase 4 broadcaster closed once despite rollback also failing
	assert.Equal(t, 1, closeCalled)
	// Ref count released on failure
}

func TestRestoreSnapshot_ValidationPassesThenBroadcastSucceeds(t *testing.T) {
	ctx := context.Background()

	mGet := mockey.Mock((*SnapshotMeta).PinSnapshot).Return(int64(42), 1, nil).Build()
	defer mGet.UnPatch()
	unpinCalls := 0
	mUnpin := mockey.Mock((*SnapshotMeta).UnpinSnapshot).To(
		func(_ *SnapshotMeta, _ context.Context, _ int64) (int64, string, int, error) {
			unpinCalls++
			return 0, "", 0, nil
		}).Build()
	defer mUnpin.UnPatch()

	m1 := mockey.Mock((*SnapshotMeta).ReadSnapshotData).Return(&snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{Name: "snap1"},
		Segments:     []*datapb.SegmentDescription{},
	}, nil).Build()
	defer m1.UnPatch()

	m2 := mockey.Mock((*Manager).validateCMEKCompatibility).Return(nil).Build()
	defer m2.UnPatch()

	m3 := mockey.Mock((*Manager).RestoreCollection).Return(int64(200), nil).Build()
	defer m3.UnPatch()

	m4 := mockey.Mock((*Manager).RestoreIndexes).Return(nil).Build()
	defer m4.UnPatch()

	mockAlloc := &restoreAllocatorTarget{}
	mAlloc := mockey.Mock((*restoreAllocatorTarget).AllocID).Return(int64(999), nil).Build()
	defer mAlloc.UnPatch()

	sm := &Manager{
		Broker:          &restoreBrokerTarget{},
		meta:            NewRestoreAbsentTargetMeta(),
		Allocator:       mockAlloc,
		snapshotMeta:    &SnapshotMeta{},
		copySegmentMeta: &copysegment.Meta{},
	}

	phase0Lock := &mockBroadcastAPI{closeFn: func() {}}
	startRestoreLock := func(ctx context.Context, sourceCollectionID int64, snapshotName, targetDbName, targetCollectionName string) (broadcaster.BroadcastAPI, error) {
		return phase0Lock, nil
	}

	closeCalled := 0
	broadcastCalled := false
	mockBcast := &mockBroadcastAPI{
		closeFn:     func() { closeCalled++ },
		broadcastFn: func() { broadcastCalled = true },
	}

	startBroadcaster := func(ctx context.Context, collectionID int64, snapshotName string) (broadcaster.BroadcastAPI, error) {
		return mockBcast, nil
	}
	rollback := func(ctx context.Context, dbName, collName string) error {
		t.Fatal("rollback should not be called on success")
		return nil
	}
	validateResources := func(ctx context.Context, collectionID int64, snapshotData *snapshotstorage.SnapshotData) error {
		return nil // validation passes
	}

	// Mock streaming.WAL().ControlChannel() since Broadcast builds a message using it
	oldWAL := streaming.WAL()
	mockWAL := &restoreWALAccesserTarget{}
	mControl := mockey.Mock((*restoreWALAccesserTarget).ControlChannel).Return("control_channel").Build()
	defer mControl.UnPatch()
	streaming.SetWALForTest(mockWAL)
	defer streaming.SetWALForTest(oldWAL)

	jobID, err := sm.RestoreSnapshot(ctx, int64(100), "snap1", "target", "default",
		startRestoreLock, startBroadcaster, rollback, validateResources)

	assert.NoError(t, err)
	assert.Equal(t, int64(999), jobID)
	assert.True(t, broadcastCalled)
	// Close called once by defer (normal cleanup)
	assert.Equal(t, 1, closeCalled)
	// On success path, the pin ownership is transferred to the copy-segment
	// job; the defer must NOT unpin. The job's terminal-transition hook will
	// release the pin via UpdateJobStateAndReleaseRef.
	assert.Equal(t, 0, unpinCalls, "success path must not unpin — ownership transferred to job")
}

// TestRestoreSnapshot_PinTTLReadFromParamtable verifies that the restore pin TTL is
// sourced from Params.DataCoordCfg.SnapshotRestorePinTTLSeconds, guarding against a
// future regression where the TTL is hardcoded to 0 (which would disable the orphan-pin
// safety net on crash-between-Pin-and-Broadcast).
func TestRestoreSnapshot_PinTTLReadFromParamtable(t *testing.T) {
	ctx := context.Background()

	var capturedTTL int64 = -1
	mPin := mockey.Mock((*SnapshotMeta).PinSnapshot).To(
		func(_ *SnapshotMeta, _ context.Context, _ int64, _ string, ttl int64) (int64, int, error) {
			capturedTTL = ttl
			return int64(42), 1, nil
		}).Build()
	defer mPin.UnPatch()
	mUnpin := mockey.Mock((*SnapshotMeta).UnpinSnapshot).Return(int64(0), "", 0, nil).Build()
	defer mUnpin.UnPatch()

	// Fail early so we only exercise Phase 0.
	mRead := mockey.Mock((*SnapshotMeta).ReadSnapshotData).Return(nil, errors.New("stop here")).Build()
	defer mRead.UnPatch()

	sm := &Manager{
		Broker:          &restoreBrokerTarget{},
		meta:            NewRestoreAbsentTargetMeta(),
		Allocator:       &restoreAllocatorTarget{},
		snapshotMeta:    &SnapshotMeta{},
		copySegmentMeta: &copysegment.Meta{},
	}
	phase0Lock := &mockBroadcastAPI{closeFn: func() {}}
	startRestoreLock := func(ctx context.Context, _ int64, _, _, _ string) (broadcaster.BroadcastAPI, error) {
		return phase0Lock, nil
	}
	startBroadcaster := func(ctx context.Context, _ int64, _ string) (broadcaster.BroadcastAPI, error) {
		t.Fatal("not reached")
		return nil, nil
	}
	rollback := func(ctx context.Context, _, _ string) error { return nil }
	validate := func(ctx context.Context, _ int64, _ *snapshotstorage.SnapshotData) error { return nil }

	_, err := sm.RestoreSnapshot(ctx, int64(100), "snap", "target", "default",
		startRestoreLock, startBroadcaster, rollback, validate)
	assert.Error(t, err)

	expected := Params.DataCoordCfg.SnapshotRestorePinTTLSeconds.GetAsInt64()
	assert.Equal(t, expected, capturedTTL, "PinSnapshot must be invoked with TTL from paramtable")
	assert.Greater(t, capturedTTL, int64(0), "default TTL must be > 0 to enable orphan-pin self-heal")
}

// TestRestoreSnapshot_FailurePathUnpinsWithCorrectPinID verifies that when restore
// Phase 0 successfully pins the source snapshot but a later phase fails, the
// deferred Unpin is invoked exactly once with the same pinID returned by PinSnapshot.
// This guards the pin/unpin linkage that replaces the previous ref-count mechanism.
func TestRestoreSnapshot_FailurePathUnpinsWithCorrectPinID(t *testing.T) {
	ctx := context.Background()

	const expectedPinID int64 = 7777

	mPin := mockey.Mock((*SnapshotMeta).PinSnapshot).Return(expectedPinID, 1, nil).Build()
	defer mPin.UnPatch()

	var unpinCalls []int64
	mUnpin := mockey.Mock((*SnapshotMeta).UnpinSnapshot).To(func(_ *SnapshotMeta, _ context.Context, pinID int64) (int64, string, int, error) {
		unpinCalls = append(unpinCalls, pinID)
		return 0, "", 0, nil
	}).Build()
	defer mUnpin.UnPatch()

	// Fail in Phase 1 (ReadSnapshotData) so the defer executes the pin release.
	m1 := mockey.Mock((*SnapshotMeta).ReadSnapshotData).Return(nil, errors.New("read failed")).Build()
	defer m1.UnPatch()

	sm := &Manager{
		Broker:          &restoreBrokerTarget{},
		meta:            NewRestoreAbsentTargetMeta(),
		Allocator:       &restoreAllocatorTarget{},
		snapshotMeta:    &SnapshotMeta{},
		copySegmentMeta: &copysegment.Meta{},
	}

	phase0Lock := &mockBroadcastAPI{closeFn: func() {}}
	startRestoreLock := func(ctx context.Context, sourceCollectionID int64, snapshotName, targetDbName, targetCollectionName string) (broadcaster.BroadcastAPI, error) {
		return phase0Lock, nil
	}
	startBroadcaster := func(ctx context.Context, collectionID int64, snapshotName string) (broadcaster.BroadcastAPI, error) {
		t.Fatal("startBroadcaster should not be reached")
		return nil, nil
	}
	rollback := func(ctx context.Context, dbName, collName string) error {
		t.Fatal("rollback should not be reached (pre-Phase 2 failure)")
		return nil
	}
	validateResources := func(ctx context.Context, collectionID int64, snapshotData *snapshotstorage.SnapshotData) error {
		return nil
	}

	jobID, err := sm.RestoreSnapshot(ctx, int64(100), "snap1", "target", "default",
		startRestoreLock, startBroadcaster, rollback, validateResources)

	assert.Error(t, err)
	assert.Equal(t, int64(0), jobID)
	// Defer unpinned exactly once with the exact pinID that PinSnapshot returned.
	assert.Equal(t, []int64{expectedPinID}, unpinCalls, "failure path must unpin with the pinID from PinSnapshot")
}

// TestRestoreSnapshot_PostPhase2FailurePathsUnpinAndRollback drives each phase
// past Phase 0 pin success and then fails it, asserting: (a) the deferred Unpin
// is invoked once with the correct pinID, (b) if a target collection was created,
// rollback is invoked. This tightens RestoreSnapshot failure-path coverage.
func TestRestoreSnapshot_PostPhase2FailurePathsUnpinAndRollback(t *testing.T) {
	cases := []struct {
		name            string
		setup           func() []*mockey.Mocker
		expectRollback  bool
		expectErrString string
	}{
		{
			name: "restore_collection_fails",
			setup: func() []*mockey.Mocker {
				m := []*mockey.Mocker{
					mockey.Mock((*SnapshotMeta).ReadSnapshotData).Return(&snapshotstorage.SnapshotData{SnapshotInfo: &datapb.SnapshotInfo{Name: "s"}}, nil).Build(),
					mockey.Mock((*Manager).validateCMEKCompatibility).Return(nil).Build(),
					mockey.Mock((*Manager).RestoreCollection).Return(int64(0), errors.New("rc fail")).Build(),
				}
				return m
			},
			expectRollback:  false, // collection not yet created
			expectErrString: "failed to restore collection",
		},
		{
			name: "restore_indexes_fails",
			setup: func() []*mockey.Mocker {
				return []*mockey.Mocker{
					mockey.Mock((*SnapshotMeta).ReadSnapshotData).Return(&snapshotstorage.SnapshotData{SnapshotInfo: &datapb.SnapshotInfo{Name: "s"}}, nil).Build(),
					mockey.Mock((*Manager).validateCMEKCompatibility).Return(nil).Build(),
					mockey.Mock((*Manager).RestoreCollection).Return(int64(200), nil).Build(),
					mockey.Mock((*Manager).RestoreIndexes).Return(errors.New("idx fail")).Build(),
				}
			},
			expectRollback:  true, // collection created, must roll back
			expectErrString: "failed to restore indexes",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			const pinID int64 = 9000

			mPin := mockey.Mock((*SnapshotMeta).PinSnapshot).Return(pinID, 1, nil).Build()
			defer mPin.UnPatch()

			unpinCalls := []int64{}
			mUnpin := mockey.Mock((*SnapshotMeta).UnpinSnapshot).To(
				func(_ *SnapshotMeta, _ context.Context, p int64) (int64, string, int, error) {
					unpinCalls = append(unpinCalls, p)
					return 0, "", 0, nil
				}).Build()
			defer mUnpin.UnPatch()

			mockers := tc.setup()
			defer func() {
				for _, m := range mockers {
					m.UnPatch()
				}
			}()

			sm := &Manager{
				Broker:          &restoreBrokerTarget{},
				meta:            NewRestoreAbsentTargetMeta(),
				Allocator:       &restoreAllocatorTarget{},
				snapshotMeta:    &SnapshotMeta{},
				copySegmentMeta: &copysegment.Meta{},
			}
			phase0Lock := &mockBroadcastAPI{closeFn: func() {}}
			startRestoreLock := func(ctx context.Context, _ int64, _, _, _ string) (broadcaster.BroadcastAPI, error) {
				return phase0Lock, nil
			}
			startBroadcaster := func(ctx context.Context, _ int64, _ string) (broadcaster.BroadcastAPI, error) {
				return &mockBroadcastAPI{closeFn: func() {}}, nil
			}
			rollbackCalled := 0
			rollback := func(ctx context.Context, _, _ string) error {
				rollbackCalled++
				return nil
			}
			validate := func(ctx context.Context, _ int64, _ *snapshotstorage.SnapshotData) error { return nil }

			_, err := sm.RestoreSnapshot(ctx, int64(100), "s", "target", "default",
				startRestoreLock, startBroadcaster, rollback, validate)

			assert.Error(t, err)
			assert.Contains(t, err.Error(), tc.expectErrString)
			assert.Equal(t, []int64{pinID}, unpinCalls, "failure path must unpin once with correct pinID")
			if tc.expectRollback {
				assert.Equal(t, 1, rollbackCalled, "rollback must run when target collection was already created")
			} else {
				assert.Equal(t, 0, rollbackCalled, "rollback must not run before collection is created")
			}
		})
	}
}

// TestRestoreSnapshot_AllocIDFailureUnpinsAndRollsBack verifies that if jobID
// allocation fails AFTER indexes are restored, the deferred Unpin fires and the
// target collection is rolled back.
func TestRestoreSnapshot_AllocIDFailureUnpinsAndRollsBack(t *testing.T) {
	ctx := context.Background()
	const pinID int64 = 1234

	mPin := mockey.Mock((*SnapshotMeta).PinSnapshot).Return(pinID, 1, nil).Build()
	defer mPin.UnPatch()
	unpinCalls := []int64{}
	mUnpin := mockey.Mock((*SnapshotMeta).UnpinSnapshot).To(
		func(_ *SnapshotMeta, _ context.Context, p int64) (int64, string, int, error) {
			unpinCalls = append(unpinCalls, p)
			return 0, "", 0, nil
		}).Build()
	defer mUnpin.UnPatch()

	m1 := mockey.Mock((*SnapshotMeta).ReadSnapshotData).Return(&snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{Name: "s"},
	}, nil).Build()
	defer m1.UnPatch()
	m2 := mockey.Mock((*Manager).validateCMEKCompatibility).Return(nil).Build()
	defer m2.UnPatch()
	m3 := mockey.Mock((*Manager).RestoreCollection).Return(int64(200), nil).Build()
	defer m3.UnPatch()
	m4 := mockey.Mock((*Manager).RestoreIndexes).Return(nil).Build()
	defer m4.UnPatch()

	mockAlloc := &restoreAllocatorTarget{}
	mAlloc := mockey.Mock((*restoreAllocatorTarget).AllocID).Return(int64(0), errors.New("alloc fail")).Build()
	defer mAlloc.UnPatch()

	sm := &Manager{
		Broker:          &restoreBrokerTarget{},
		meta:            NewRestoreAbsentTargetMeta(),
		Allocator:       mockAlloc,
		snapshotMeta:    &SnapshotMeta{},
		copySegmentMeta: &copysegment.Meta{},
	}
	phase0Lock := &mockBroadcastAPI{closeFn: func() {}}
	startRestoreLock := func(ctx context.Context, _ int64, _, _, _ string) (broadcaster.BroadcastAPI, error) {
		return phase0Lock, nil
	}
	startBroadcaster := func(ctx context.Context, _ int64, _ string) (broadcaster.BroadcastAPI, error) {
		t.Fatal("startBroadcaster must not be called if AllocID fails first")
		return nil, nil
	}
	rollbackCalled := 0
	rollback := func(ctx context.Context, _, _ string) error {
		rollbackCalled++
		return nil
	}
	validate := func(ctx context.Context, _ int64, _ *snapshotstorage.SnapshotData) error { return nil }

	_, err := sm.RestoreSnapshot(ctx, int64(100), "s", "target", "default",
		startRestoreLock, startBroadcaster, rollback, validate)

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "failed to allocate job ID")
	assert.Equal(t, []int64{pinID}, unpinCalls)
	assert.Equal(t, 1, rollbackCalled)
}

// TestCreateRestoreJob_PropagatesPinID is a direct unit test for createRestoreJob
// (previously only exercised indirectly via mocked RestoreData paths). Verifies
// that the pinID parameter is persisted into CopySegmentJob.PinId — critical for
// the terminal-transition Unpin wiring in UpdateJobStateAndReleaseRef.
func TestCreateRestoreJob_PropagatesPinID(t *testing.T) {
	ctx := context.Background()
	const expectedPinID int64 = 314159

	// Use empty validSegments via empty snapshotstorage.SnapshotData.Segments so we skip the
	// per-segment heavy path (GetSegment / AddSegment / channel checkpoint).
	snapshotData := &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{Name: "snap1", CollectionId: 100},
		Segments:     []*datapb.SegmentDescription{},
	}

	mockAlloc := allocator.NewMockAllocator(t)

	mockHandler := meta.NewNMockHandler(t)
	mockHandler.EXPECT().GetCollection(mock.Anything, int64(200)).Return(&meta.CollectionInfo{
		StartPositions: nil,
	}, nil)

	var captured *datapb.CopySegmentJob
	mAddJob := mockey.Mock((*copysegment.Meta).AddJob).To(
		func(_ *copysegment.Meta, _ context.Context, job copysegment.CopySegmentJob) error {
			captured = job.(*copysegment.Job).CopySegmentJob
			return nil
		}).Build()
	defer mAddJob.UnPatch()

	sm := &Manager{
		meta:            &meta.Meta{},
		Allocator:       mockAlloc,
		handler:         mockHandler,
		copySegmentMeta: &copysegment.Meta{},
	}

	err := sm.createRestoreJob(ctx, int64(200), map[string]string{}, map[int64]int64{}, snapshotData, int64(42), expectedPinID, false, "", "", "")
	assert.NoError(t, err)
	require.NotNil(t, captured, "AddJob must be invoked")
	assert.Equal(t, expectedPinID, captured.GetPinId(), "PinId must be propagated verbatim to the persisted job")
	assert.Equal(t, int64(42), captured.GetJobId())
	assert.Equal(t, int64(200), captured.GetCollectionId())
	assert.Equal(t, "snap1", captured.GetSnapshotName())
	assert.Equal(t, int64(100), captured.GetSourceCollectionId())
}

func TestCreateRestoreJob_PreRegistersTargetSegmentsAsImporting(t *testing.T) {
	ctx := context.Background()

	snapshotData := &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{Name: "snap1", CollectionId: 100},
		Collection:   &datapb.CollectionDescription{},
		Segments: []*datapb.SegmentDescription{{
			SegmentId:      11,
			PartitionId:    10,
			SegmentLevel:   datapb.SegmentLevel_L1,
			ChannelName:    "src-ch",
			NumOfRows:      123,
			StorageVersion: 3,
			IsSorted:       true,
		}},
	}

	catalog := catalogmocks.NewDataCoordCatalog(t)
	catalog.EXPECT().AddSegment(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, seg *datapb.SegmentInfo) error {
		assert.Equal(t, int64(2001), seg.GetID())
		assert.Equal(t, int64(200), seg.GetCollectionID())
		assert.Equal(t, int64(20), seg.GetPartitionID())
		assert.Equal(t, "dst-ch", seg.GetInsertChannel())
		assert.Equal(t, commonpb.SegmentState_Importing, seg.GetState())
		assert.True(t, seg.GetIsImporting())
		assert.Equal(t, int64(3), seg.GetStorageVersion())
		return nil
	}).Once()
	catalog.EXPECT().SaveChannelCheckpoint(mock.Anything, "dst-ch", mock.Anything).Return(nil).Once()

	ms := metacache.NewMetaStore(catalog)
	mt := &meta.Meta{Ctx: ctx, Catalog: catalog, Segments: meta.NewSegmentsInfo(ms), MetaStore: ms, ChannelSync: meta.NewChannelSync()}
	mt.Segments.SetSegment(11, meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 11}))

	var err error

	mockAlloc := allocator.NewMockAllocator(t)
	mockAlloc.EXPECT().AllocN(int64(1)).Return(int64(2001), int64(2002), nil)

	mockHandler := meta.NewNMockHandler(t)
	mockHandler.EXPECT().GetCollection(mock.Anything, int64(200)).Return(&meta.CollectionInfo{StartPositions: []*commonpb.KeyDataPair{{Key: "dst-ch", Data: []byte{1}}}}, nil)

	addJobCalled := false
	mAddJob := mockey.Mock((*copysegment.Meta).AddJob).To(
		func(_ *copysegment.Meta, _ context.Context, _ copysegment.CopySegmentJob) error {
			addJobCalled = true
			return nil
		}).Build()
	defer mAddJob.UnPatch()

	sm := &Manager{
		meta:            mt,
		Allocator:       mockAlloc,
		handler:         mockHandler,
		copySegmentMeta: &copysegment.Meta{},
	}

	err = sm.createRestoreJob(ctx, int64(200), map[string]string{"src-ch": "dst-ch"}, map[int64]int64{10: 20}, snapshotData, int64(42), int64(7), false, "", "", "")
	require.NoError(t, err)
	assert.True(t, addJobCalled)
}

func TestCreateRestoreJob_ExternalPersistsSourceLocationAndSkipsLocalSegmentLookup(t *testing.T) {
	ctx := context.Background()
	const snapshotLocation = "s3://bucket/files/snapshots/meta.json"

	snapshotData := &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{Name: "snap1", CollectionId: 100},
		Collection:   &datapb.CollectionDescription{},
		Segments: []*datapb.SegmentDescription{
			{SegmentId: 10, PartitionId: 20, ChannelName: "source-channel", NumOfRows: 99},
		},
	}

	getSegmentCalled := false
	mGetSegment := mockey.Mock((*meta.Meta).GetSegment).To(func(_ *meta.Meta, _ context.Context, _ int64) *meta.SegmentInfo {
		getSegmentCalled = true
		return nil
	}).Build()
	defer mGetSegment.UnPatch()
	mAddSegment := mockey.Mock((*meta.Meta).AddSegment).Return(nil).Build()
	defer mAddSegment.UnPatch()
	mUpdateCheckpoint := mockey.Mock((*meta.Meta).UpdateChannelCheckpoint).Return(nil).Build()
	defer mUpdateCheckpoint.UnPatch()

	var captured *datapb.CopySegmentJob
	mAddJob := mockey.Mock((*copysegment.Meta).AddJob).To(
		func(_ *copysegment.Meta, _ context.Context, job copysegment.CopySegmentJob) error {
			captured = job.(*copysegment.Job).CopySegmentJob
			return nil
		}).Build()
	defer mAddJob.UnPatch()
	alloc := &restoreAllocatorTarget{}
	mockAllocN := mockey.Mock((*restoreAllocatorTarget).AllocN).Return(typeutil.UniqueID(1000), typeutil.UniqueID(1001), nil).Build()
	defer mockAllocN.UnPatch()

	sm := &Manager{
		meta:            &meta.Meta{},
		Allocator:       alloc,
		handler:         meta.NewMockHandler(),
		copySegmentMeta: &copysegment.Meta{},
	}

	expectedFingerprint, err := snapshotstorage.SnapshotFingerprint(snapshotData)
	require.NoError(t, err)
	err = sm.createRestoreJob(ctx, int64(200), map[string]string{"source-channel": "target-channel"}, map[int64]int64{20: 30}, snapshotData, int64(42), int64(7), true, snapshotLocation, `{"extfs":{"region":"us-west-2"}}`, expectedFingerprint)
	assert.NoError(t, err)
	assert.False(t, getSegmentCalled, "external restore must not require source segments in local meta")
	require.NotNil(t, captured, "AddJob must be invoked")
	assert.True(t, captured.GetExternal())
	assert.Equal(t, snapshotLocation, captured.GetSnapshotS3Location())
	assert.Equal(t, `{"extfs":{"region":"us-west-2"}}`, captured.GetExternalSpec())
	assert.Equal(t, expectedFingerprint, captured.GetSnapshotFingerprint())
	assert.Equal(t, int64(1), captured.GetTotalSegments())
	assert.Len(t, captured.GetIdMappings(), 1)
}

// TestSnapshotManager_HasActivePins_Delegation verifies the manager-layer wrapper
// delegates to snapshotMeta.HasActivePins and propagates both result and error.
func TestSnapshotManager_HasActivePins_Delegation(t *testing.T) {
	ctx := context.Background()

	// Case 1: delegation returns (true, nil)
	mTrue := mockey.Mock((*SnapshotMeta).HasActivePins).Return(true, nil).Build()
	sm := &Manager{snapshotMeta: &SnapshotMeta{}}
	active, err := sm.HasActivePins(ctx, 100, "snap")
	assert.NoError(t, err)
	assert.True(t, active)
	mTrue.UnPatch()

	// Case 2: delegation returns (false, err)
	mErr := mockey.Mock((*SnapshotMeta).HasActivePins).Return(false, errors.New("not found")).Build()
	active, err = sm.HasActivePins(ctx, 100, "snap")
	assert.Error(t, err)
	assert.False(t, active)
	mErr.UnPatch()
}

// TestCreateRestoreJob_AllocNFailurePropagates verifies that segment-ID
// allocation failures are propagated and no job is persisted.
func TestCreateRestoreJob_AllocNFailurePropagates(t *testing.T) {
	ctx := context.Background()
	snapshotData := &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{Name: "snap1", CollectionId: 100},
		Segments:     []*datapb.SegmentDescription{{SegmentId: 11}},
	}

	mockAlloc := &restoreAllocatorTarget{}
	alloc := mockey.Mock((*restoreAllocatorTarget).AllocN).To(func(_ *restoreAllocatorTarget, count int64) (int64, int64, error) {
		require.EqualValues(t, 1, count)
		return 0, 0, errors.New("alloc segment IDs failed")
	}).Build()
	defer alloc.UnPatch()

	addJobCalled := false
	mAddJob := mockey.Mock((*copysegment.Meta).AddJob).To(
		func(_ *copysegment.Meta, _ context.Context, _ copysegment.CopySegmentJob) error {
			addJobCalled = true
			return nil
		}).Build()
	defer mAddJob.UnPatch()

	sm := &Manager{
		meta:            &meta.Meta{},
		Allocator:       mockAlloc,
		copySegmentMeta: &copysegment.Meta{},
	}

	err := sm.createRestoreJob(ctx, int64(200), nil, nil, snapshotData, int64(42), int64(7), true, "", "", "")
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "alloc segment IDs failed")
	assert.False(t, addJobCalled, "AddJob must not be called when segment-ID allocation fails")
}

// TestRestoreSnapshot_StartBroadcasterFailureUnpinsAndRollsBack verifies
// failure at the startBroadcaster step (Phase 4) still triggers defer-unpin
// and rollback of the target collection.
func TestRestoreSnapshot_StartBroadcasterFailureUnpinsAndRollsBack(t *testing.T) {
	ctx := context.Background()
	const pinID int64 = 555

	mPin := mockey.Mock((*SnapshotMeta).PinSnapshot).Return(pinID, 1, nil).Build()
	defer mPin.UnPatch()
	unpinCalls := []int64{}
	mUnpin := mockey.Mock((*SnapshotMeta).UnpinSnapshot).To(
		func(_ *SnapshotMeta, _ context.Context, p int64) (int64, string, int, error) {
			unpinCalls = append(unpinCalls, p)
			return 0, "", 0, nil
		}).Build()
	defer mUnpin.UnPatch()

	m1 := mockey.Mock((*SnapshotMeta).ReadSnapshotData).Return(&snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{Name: "s"},
	}, nil).Build()
	defer m1.UnPatch()
	m2 := mockey.Mock((*Manager).validateCMEKCompatibility).Return(nil).Build()
	defer m2.UnPatch()
	m3 := mockey.Mock((*Manager).RestoreCollection).Return(int64(200), nil).Build()
	defer m3.UnPatch()
	m4 := mockey.Mock((*Manager).RestoreIndexes).Return(nil).Build()
	defer m4.UnPatch()

	mockAlloc := &restoreAllocatorTarget{}
	mAlloc := mockey.Mock((*restoreAllocatorTarget).AllocID).Return(int64(77), nil).Build()
	defer mAlloc.UnPatch()

	sm := &Manager{
		Broker:          &restoreBrokerTarget{},
		meta:            NewRestoreAbsentTargetMeta(),
		Allocator:       mockAlloc,
		snapshotMeta:    &SnapshotMeta{},
		copySegmentMeta: &copysegment.Meta{},
	}
	phase0Lock := &mockBroadcastAPI{closeFn: func() {}}
	startRestoreLock := func(ctx context.Context, _ int64, _, _, _ string) (broadcaster.BroadcastAPI, error) {
		return phase0Lock, nil
	}
	startBroadcaster := func(ctx context.Context, _ int64, _ string) (broadcaster.BroadcastAPI, error) {
		return nil, errors.New("broadcaster init fail")
	}
	rollbackCalled := 0
	rollback := func(ctx context.Context, _, _ string) error {
		rollbackCalled++
		return nil
	}
	validate := func(ctx context.Context, _ int64, _ *snapshotstorage.SnapshotData) error { return nil }

	_, err := sm.RestoreSnapshot(ctx, int64(100), "s", "target", "default",
		startRestoreLock, startBroadcaster, rollback, validate)

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "failed to start broadcaster")
	assert.Equal(t, []int64{pinID}, unpinCalls)
	assert.Equal(t, 1, rollbackCalled)
}

func TestFinishRestoreSnapshot_BroadcastFailureRollbackBoundary(t *testing.T) {
	oldWAL := streaming.WAL()
	fakeWAL := &restoreWALAccesserTarget{}
	mockControlChannel := mockey.Mock((*restoreWALAccesserTarget).ControlChannel).
		Return("control_channel").Build()
	defer mockControlChannel.UnPatch()
	streaming.SetWALForTest(fakeWAL)
	defer streaming.SetWALForTest(oldWAL)

	mockRestoreCollection := mockey.Mock((*Manager).RestoreCollection).Return(int64(200), nil).Build()
	defer mockRestoreCollection.UnPatch()
	mockRestoreIndexes := mockey.Mock((*Manager).RestoreIndexes).Return(nil).Build()
	defer mockRestoreIndexes.UnPatch()
	alloc := &copysegment.EmbeddedAllocator{}
	mockAlloc := mockey.Mock((*copysegment.EmbeddedAllocator).AllocID).Return(typeutil.UniqueID(999), nil).Build()
	defer mockAlloc.UnPatch()

	tests := []struct {
		name          string
		broadcastErr  error
		wantJobID     int64
		wantRollback  bool
		wantErr       bool
		wantErrorText string
	}{
		{
			name:          "task not created rolls back",
			broadcastErr:  errors.Mark(errors.New("broadcast rejected"), broadcaster.ErrBroadcastTaskNotCreated),
			wantRollback:  true,
			wantErr:       true,
			wantErrorText: "failed to broadcast restore message",
		},
		{
			name:         "registered task is accepted",
			broadcastErr: errors.New("ack wait canceled"),
			wantJobID:    999,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rollbackCalls := 0
			api := &mockBroadcastAPI{broadcastErr: tt.broadcastErr}
			sm := &Manager{Allocator: alloc}

			jobID, err := sm.finishRestoreSnapshot(
				context.Background(),
				mlog.With(),
				&snapshotstorage.SnapshotData{SnapshotInfo: &datapb.SnapshotInfo{Name: "snapshot"}},
				"snapshot",
				100,
				"target",
				"default",
				0,
				false,
				"",
				"",
				nil,
				func(context.Context, int64, string) (broadcaster.BroadcastAPI, error) { return api, nil },
				func(context.Context, string, string) error {
					rollbackCalls++
					return nil
				},
				func(context.Context, int64, *snapshotstorage.SnapshotData) error { return nil },
			)

			if tt.wantErr {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErrorText)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tt.wantJobID, jobID)
			if tt.wantRollback {
				assert.Equal(t, 1, rollbackCalls)
			} else {
				assert.Zero(t, rollbackCalls)
			}
		})
	}
}

// mockBroadcastAPI implements broadcaster.BroadcastAPI for testing.
type mockBroadcastAPI struct {
	closeFn      func()
	broadcastFn  func()
	broadcastErr error
}

func (m *mockBroadcastAPI) Broadcast(ctx context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
	if m.broadcastFn != nil {
		m.broadcastFn()
	}
	return &types.BroadcastAppendResult{}, m.broadcastErr
}

func (m *mockBroadcastAPI) Close() {
	if m.closeFn != nil {
		m.closeFn()
	}
}

// Ensure mockBroadcastAPI satisfies the broadcaster.BroadcastAPI interface.
var _ broadcaster.BroadcastAPI = (*mockBroadcastAPI)(nil)

// --- Test NewSnapshotManager ---

func TestNewSnapshotManager(t *testing.T) {
	mockAllocator := allocator.NewMockAllocator(t)
	mockHandler := meta.NewNMockHandler(t)
	mockBroker := broker.NewMockBroker(t)
	getChannelsFunc := func(ctx context.Context, collectionID int64) ([]meta.RWChannel, error) {
		return nil, nil
	}

	sm := NewSnapshotManager(
		nil,
		nil,
		nil,
		mockAllocator,
		mockHandler,
		mockBroker,
		getChannelsFunc,
		nil, // indexEngineVersionManager
	)

	assert.NotNil(t, sm)
}

func TestSnapshotManager_RestoreIndexes_FMINDEXNilVersionManager(t *testing.T) {
	ctx := context.Background()
	const collectionID = int64(100)

	mockAllocator := allocator.NewMockAllocator(t)
	mockAllocator.EXPECT().AllocID(mock.Anything).Return(int64(1001), nil).Once()

	mockBroker := broker.NewMockBroker(t)

	sm := NewSnapshotManager(
		meta.NewMetaWithCollections(&meta.CollectionInfo{ID: collectionID, DatabaseName: "default"}),
		nil,
		nil,
		mockAllocator,
		nil,
		mockBroker,
		nil,
		nil, // indexEngineVersionManager
	)

	broadcasterCalled := false
	startBroadcaster := func(context.Context, int64, string) (broadcaster.BroadcastAPI, error) {
		broadcasterCalled = true
		return nil, nil
	}

	err := sm.RestoreIndexes(ctx, &snapshotstorage.SnapshotData{
		Indexes: []*indexpb.IndexInfo{
			{
				IndexName: "fm_idx",
				FieldID:   101,
				IndexParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: "FMINDEX"},
				},
			},
		},
	}, collectionID, startBroadcaster, "snapshot")

	assert.ErrorIs(t, err, merr.ErrServiceNotReady)
	assert.False(t, broadcasterCalled)
}

// --- Test ReadSnapshotData ---

func TestSnapshotManager_ReadSnapshotData_Success(t *testing.T) {
	ctx := context.Background()

	expectedData := &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{
			Id:   1001,
			Name: "test_snapshot",
		},
	}

	// Mock snapshotMeta.ReadSnapshotData
	mockRead := mockey.Mock((*SnapshotMeta).ReadSnapshotData).To(func(
		sm *SnapshotMeta,
		ctx context.Context,
		collectionID int64,
		snapshotName string,
		includeSegments bool,
	) (*snapshotstorage.SnapshotData, error) {
		assert.Equal(t, "test_snapshot", snapshotName)
		assert.True(t, includeSegments)
		return expectedData, nil
	}).Build()
	defer mockRead.UnPatch()

	sm := &Manager{
		snapshotMeta: &SnapshotMeta{},
	}

	result, err := sm.ReadSnapshotData(ctx, int64(100), "test_snapshot")

	assert.NoError(t, err)
	assert.Equal(t, expectedData, result)
}

func TestSnapshotManager_ReadSnapshotData_NotFound(t *testing.T) {
	ctx := context.Background()

	expectedErr := errors.New("snapshot not found")

	// Mock snapshotMeta.ReadSnapshotData to return error
	mockRead := mockey.Mock((*SnapshotMeta).ReadSnapshotData).To(func(
		sm *SnapshotMeta,
		ctx context.Context,
		collectionID int64,
		snapshotName string,
		includeSegments bool,
	) (*snapshotstorage.SnapshotData, error) {
		return nil, expectedErr
	}).Build()
	defer mockRead.UnPatch()

	sm := &Manager{
		snapshotMeta: &SnapshotMeta{},
	}

	result, err := sm.ReadSnapshotData(ctx, int64(100), "nonexistent")

	assert.Error(t, err)
	assert.Nil(t, result)
	assert.Equal(t, expectedErr, err)
}

// --- Test RestoreData ---

func TestSnapshotManager_RestoreData_Success(t *testing.T) {
	ctx := context.Background()

	snapshotData := &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{
			Id:   1001,
			Name: "test_snapshot",
		},
		Collection: &datapb.CollectionDescription{
			Partitions: map[string]int64{"_default": 1},
		},
		Segments: []*datapb.SegmentDescription{},
	}

	// Mock ReadSnapshotData to return snapshot data
	mockReadSnapshotData := mockey.Mock((*Manager).ReadSnapshotData).To(func(
		sm *Manager,
		ctx context.Context,
		collectionID int64,
		name string,
	) (*snapshotstorage.SnapshotData, error) {
		assert.Equal(t, "test_snapshot", name)
		return snapshotData, nil
	}).Build()
	defer mockReadSnapshotData.UnPatch()

	// Mock copySegmentMeta.GetJob to return nil (job doesn't exist)
	mockGetJob := mockey.Mock((*copysegment.Meta).GetJob).To(func(
		cm *copysegment.Meta,
		ctx context.Context,
		jobID int64,
	) copysegment.CopySegmentJob {
		return nil
	}).Build()
	defer mockGetJob.UnPatch()

	// Mock buildPartitionMapping
	mockBuildPartition := mockey.Mock((*Manager).buildPartitionMapping).To(func(
		sm *Manager,
		ctx context.Context,
		snapshotData *snapshotstorage.SnapshotData,
		collectionID int64,
	) (map[int64]int64, error) {
		return map[int64]int64{1: 10}, nil
	}).Build()
	defer mockBuildPartition.UnPatch()

	// Mock buildChannelMapping
	mockBuildChannel := mockey.Mock((*Manager).buildChannelMapping).To(func(
		sm *Manager,
		ctx context.Context,
		snapshotData *snapshotstorage.SnapshotData,
		targetCollectionID int64,
	) (map[string]string, error) {
		return map[string]string{"ch1": "ch2"}, nil
	}).Build()
	defer mockBuildChannel.UnPatch()

	// Mock createRestoreJob
	mockCreateJob := mockey.Mock((*Manager).createRestoreJob).To(func(
		sm *Manager,
		ctx context.Context,
		collectionID int64,
		channelMapping map[string]string,
		partitionMapping map[int64]int64,
		snapshotData *snapshotstorage.SnapshotData,
		jobID int64,
		pinID int64,
		external bool,
		snapshotS3Location string,
		externalSpec string,
		snapshotFingerprint string,
		publication ...*restorePublication,
	) error {
		assert.Equal(t, int64(200), collectionID)
		assert.Equal(t, int64(12345), jobID)
		assert.False(t, external)
		assert.Empty(t, snapshotS3Location)
		assert.Empty(t, externalSpec)
		assert.Empty(t, snapshotFingerprint)
		return nil
	}).Build()
	defer mockCreateJob.UnPatch()

	sm := &Manager{
		copySegmentMeta: &copysegment.Meta{},
	}

	jobID, err := sm.RestoreData(ctx, int64(100), snapshotData.SnapshotInfo.GetName(), 200, 12345, int64(0))

	assert.NoError(t, err)
	assert.Equal(t, int64(12345), jobID)
}

func TestSnapshotManager_RestoreData_Idempotent(t *testing.T) {
	ctx := context.Background()

	snapshotData := &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{
			Id:   1001,
			Name: "test_snapshot",
		},
	}

	// Mock copySegmentMeta.GetJob to return existing job (idempotency case)
	mockGetJob := mockey.Mock((*copysegment.Meta).GetJob).To(func(
		cm *copysegment.Meta,
		ctx context.Context,
		jobID int64,
	) copysegment.CopySegmentJob {
		// Return a non-nil job to indicate it already exists
		return &copysegment.Job{
			CopySegmentJob: &datapb.CopySegmentJob{
				JobId: jobID,
			},
		}
	}).Build()
	defer mockGetJob.UnPatch()

	sm := &Manager{
		copySegmentMeta: &copysegment.Meta{},
	}

	// Should return immediately without creating a new job
	jobID, err := sm.RestoreData(ctx, int64(100), snapshotData.SnapshotInfo.GetName(), 200, 12345, int64(0))

	assert.NoError(t, err)
	assert.Equal(t, int64(12345), jobID)
}

func TestSnapshotManager_RestoreData_PartitionMappingError(t *testing.T) {
	ctx := context.Background()

	snapshotData := &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{
			Id:   1001,
			Name: "test_snapshot",
		},
	}

	expectedErr := errors.New("partition mapping error")

	// Mock ReadSnapshotData to return snapshot data
	mockReadSnapshotData := mockey.Mock((*Manager).ReadSnapshotData).To(func(
		sm *Manager,
		ctx context.Context,
		collectionID int64,
		name string,
	) (*snapshotstorage.SnapshotData, error) {
		assert.Equal(t, "test_snapshot", name)
		return snapshotData, nil
	}).Build()
	defer mockReadSnapshotData.UnPatch()

	// Mock copySegmentMeta.GetJob to return nil
	mockGetJob := mockey.Mock((*copysegment.Meta).GetJob).To(func(
		cm *copysegment.Meta,
		ctx context.Context,
		jobID int64,
	) copysegment.CopySegmentJob {
		return nil
	}).Build()
	defer mockGetJob.UnPatch()

	// Mock buildPartitionMapping to return error
	mockBuildPartition := mockey.Mock((*Manager).buildPartitionMapping).To(func(
		sm *Manager,
		ctx context.Context,
		snapshotData *snapshotstorage.SnapshotData,
		collectionID int64,
	) (map[int64]int64, error) {
		return nil, expectedErr
	}).Build()
	defer mockBuildPartition.UnPatch()

	sm := &Manager{
		copySegmentMeta: &copysegment.Meta{},
	}

	jobID, err := sm.RestoreData(ctx, int64(100), snapshotData.SnapshotInfo.GetName(), 200, 12345, int64(0))

	assert.Error(t, err)
	assert.Equal(t, int64(0), jobID)
	assert.Contains(t, err.Error(), "partition mapping failed")
}

func TestSnapshotManager_RestoreData_ChannelMappingError(t *testing.T) {
	ctx := context.Background()

	snapshotData := &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{
			Id:   1001,
			Name: "test_snapshot",
		},
	}

	expectedErr := errors.New("channel mapping error")

	// Mock ReadSnapshotData to return snapshot data
	mockReadSnapshotData := mockey.Mock((*Manager).ReadSnapshotData).To(func(
		sm *Manager,
		ctx context.Context,
		collectionID int64,
		name string,
	) (*snapshotstorage.SnapshotData, error) {
		assert.Equal(t, "test_snapshot", name)
		return snapshotData, nil
	}).Build()
	defer mockReadSnapshotData.UnPatch()

	// Mock copySegmentMeta.GetJob to return nil
	mockGetJob := mockey.Mock((*copysegment.Meta).GetJob).To(func(
		cm *copysegment.Meta,
		ctx context.Context,
		jobID int64,
	) copysegment.CopySegmentJob {
		return nil
	}).Build()
	defer mockGetJob.UnPatch()

	// Mock buildPartitionMapping
	mockBuildPartition := mockey.Mock((*Manager).buildPartitionMapping).To(func(
		sm *Manager,
		ctx context.Context,
		snapshotData *snapshotstorage.SnapshotData,
		collectionID int64,
	) (map[int64]int64, error) {
		return map[int64]int64{1: 10}, nil
	}).Build()
	defer mockBuildPartition.UnPatch()

	// Mock buildChannelMapping to return error
	mockBuildChannel := mockey.Mock((*Manager).buildChannelMapping).To(func(
		sm *Manager,
		ctx context.Context,
		snapshotData *snapshotstorage.SnapshotData,
		targetCollectionID int64,
	) (map[string]string, error) {
		return nil, expectedErr
	}).Build()
	defer mockBuildChannel.UnPatch()

	sm := &Manager{
		copySegmentMeta: &copysegment.Meta{},
	}

	jobID, err := sm.RestoreData(ctx, int64(100), snapshotData.SnapshotInfo.GetName(), 200, 12345, int64(0))

	assert.Error(t, err)
	assert.Equal(t, int64(0), jobID)
	assert.Contains(t, err.Error(), "channel mapping failed")
}

func TestSnapshotManager_RestoreData_CreateJobError(t *testing.T) {
	ctx := context.Background()

	snapshotData := &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{
			Id:   1001,
			Name: "test_snapshot",
		},
	}

	expectedErr := errors.New("create job error")

	// Mock ReadSnapshotData to return snapshot data
	mockReadSnapshotData := mockey.Mock((*Manager).ReadSnapshotData).To(func(
		sm *Manager,
		ctx context.Context,
		collectionID int64,
		name string,
	) (*snapshotstorage.SnapshotData, error) {
		assert.Equal(t, "test_snapshot", name)
		return snapshotData, nil
	}).Build()
	defer mockReadSnapshotData.UnPatch()

	// Mock copySegmentMeta.GetJob to return nil
	mockGetJob := mockey.Mock((*copysegment.Meta).GetJob).To(func(
		cm *copysegment.Meta,
		ctx context.Context,
		jobID int64,
	) copysegment.CopySegmentJob {
		return nil
	}).Build()
	defer mockGetJob.UnPatch()

	// Mock buildPartitionMapping
	mockBuildPartition := mockey.Mock((*Manager).buildPartitionMapping).To(func(
		sm *Manager,
		ctx context.Context,
		snapshotData *snapshotstorage.SnapshotData,
		collectionID int64,
	) (map[int64]int64, error) {
		return map[int64]int64{1: 10}, nil
	}).Build()
	defer mockBuildPartition.UnPatch()

	// Mock buildChannelMapping
	mockBuildChannel := mockey.Mock((*Manager).buildChannelMapping).To(func(
		sm *Manager,
		ctx context.Context,
		snapshotData *snapshotstorage.SnapshotData,
		targetCollectionID int64,
	) (map[string]string, error) {
		return map[string]string{"ch1": "ch2"}, nil
	}).Build()
	defer mockBuildChannel.UnPatch()

	// Mock createRestoreJob to return error
	mockCreateJob := mockey.Mock((*Manager).createRestoreJob).To(func(
		sm *Manager,
		ctx context.Context,
		collectionID int64,
		channelMapping map[string]string,
		partitionMapping map[int64]int64,
		snapshotData *snapshotstorage.SnapshotData,
		jobID int64,
		pinID int64,
		external bool,
		snapshotS3Location string,
		externalSpec string,
		snapshotFingerprint string,
		publication ...*restorePublication,
	) error {
		assert.False(t, external)
		assert.Empty(t, snapshotS3Location)
		assert.Empty(t, externalSpec)
		assert.Empty(t, snapshotFingerprint)
		return expectedErr
	}).Build()
	defer mockCreateJob.UnPatch()

	sm := &Manager{
		copySegmentMeta: &copysegment.Meta{},
	}

	jobID, err := sm.RestoreData(ctx, int64(100), snapshotData.SnapshotInfo.GetName(), 200, 12345, int64(0))

	assert.Error(t, err)
	assert.Equal(t, int64(0), jobID)
	assert.Contains(t, err.Error(), "restore job creation failed")
}

func TestSnapshotManager_RestoreData_ReadSnapshotDataError(t *testing.T) {
	ctx := context.Background()

	expectedErr := errors.New("snapshot read error")

	// Mock copySegmentMeta.GetJob to return nil
	mockGetJob := mockey.Mock((*copysegment.Meta).GetJob).To(func(
		cm *copysegment.Meta,
		ctx context.Context,
		jobID int64,
	) copysegment.CopySegmentJob {
		return nil
	}).Build()
	defer mockGetJob.UnPatch()

	// Mock ReadSnapshotData to return error
	mockReadSnapshotData := mockey.Mock((*Manager).ReadSnapshotData).To(func(
		sm *Manager,
		ctx context.Context,
		collectionID int64,
		name string,
	) (*snapshotstorage.SnapshotData, error) {
		assert.Equal(t, "test_snapshot", name)
		return nil, expectedErr
	}).Build()
	defer mockReadSnapshotData.UnPatch()

	sm := &Manager{
		copySegmentMeta: &copysegment.Meta{},
	}

	jobID, err := sm.RestoreData(ctx, int64(100), "test_snapshot", 200, 12345, int64(0))

	assert.Error(t, err)
	assert.Equal(t, int64(0), jobID)
	assert.Contains(t, err.Error(), "failed to read snapshot data")
}

// --- Test buildPartitionMapping ---

func TestSnapshotManager_BuildPartitionMapping_Success(t *testing.T) {
	ctx := context.Background()

	snapshotData := &snapshotstorage.SnapshotData{
		Collection: &datapb.CollectionDescription{
			Partitions: map[string]int64{
				"_default": 1,
				"part1":    2,
				"part2":    3,
			},
		},
	}

	sm := &Manager{
		meta: meta.NewMetaWithCollections(&meta.CollectionInfo{
			ID:                 200,
			Partitions:         []int64{10, 20, 30},
			PartitionIDsByName: map[string]int64{"_default": 10, "part1": 20, "part2": 30},
		}),
	}

	result, err := sm.buildPartitionMapping(ctx, snapshotData, 200)

	assert.NoError(t, err)
	assert.NotNil(t, result)
	assert.Equal(t, int64(10), result[1]) // _default: 1 -> 10
	assert.Equal(t, int64(20), result[2]) // part1: 2 -> 20
	assert.Equal(t, int64(30), result[3]) // part2: 3 -> 30
}

func TestSnapshotManager_BuildPartitionMapping_CollectionNotFound(t *testing.T) {
	ctx := context.Background()

	snapshotData := &snapshotstorage.SnapshotData{
		Collection: &datapb.CollectionDescription{
			Partitions: map[string]int64{"_default": 1},
		},
	}

	sm := &Manager{meta: meta.NewMetaWithCollections()}

	result, err := sm.buildPartitionMapping(ctx, snapshotData, 200)

	assert.ErrorIs(t, err, merr.ErrCollectionNotFound)
	assert.Nil(t, result)
}

// A snapshot partition must not map onto a Dropping partition that still
// holds its name.
func TestSnapshotManager_BuildPartitionMapping_DroppingPartition(t *testing.T) {
	ctx := context.Background()

	snapshotData := &snapshotstorage.SnapshotData{
		Collection: &datapb.CollectionDescription{
			Partitions: map[string]int64{"_default": 1, "part1": 2},
		},
	}

	sm := &Manager{
		meta: meta.NewMetaWithCollections(&meta.CollectionInfo{
			ID:                 200,
			Partitions:         []int64{10},
			DroppingPartitions: []int64{20},
			PartitionIDsByName: map[string]int64{"_default": 10, "part1": 20},
		}),
	}

	result, err := sm.buildPartitionMapping(ctx, snapshotData, 200)

	assert.ErrorIs(t, err, merr.ErrDataIntegrity)
	assert.Nil(t, result)
}

// --- Test validateCMEKCompatibility ---

func TestSnapshotManager_ValidateCMEKCompatibility_NonEncryptedSnapshot(t *testing.T) {
	ctx := context.Background()

	// Non-encrypted snapshot (no cipher.ezID in properties)
	snapshotData := &snapshotstorage.SnapshotData{
		Collection: &datapb.CollectionDescription{
			Schema: &schemapb.CollectionSchema{
				Properties: []*commonpb.KeyValuePair{
					{Key: "other_key", Value: "other_value"},
				},
			},
		},
	}

	// Target database: non-encrypted database
	sm := &Manager{
		meta: meta.NewMetaWithDatabases(&metacache.DatabaseInfo{
			Name:       "target_db",
			Properties: []*commonpb.KeyValuePair{},
		}),
	}

	// Should pass - non-encrypted snapshot to non-encrypted database
	err := sm.validateCMEKCompatibility(ctx, snapshotData, "target_db")

	assert.NoError(t, err)
}

func TestSnapshotManager_ValidateCMEKCompatibility_SameEZDatabase(t *testing.T) {
	ctx := context.Background()

	// Encrypted snapshot with ezID = 12345
	snapshotData := &snapshotstorage.SnapshotData{
		Collection: &datapb.CollectionDescription{
			Schema: &schemapb.CollectionSchema{
				Properties: []*commonpb.KeyValuePair{
					{Key: "cipher.ezID", Value: "12345"},
				},
			},
		},
	}

	// Target database: same ezID
	sm := &Manager{
		meta: meta.NewMetaWithDatabases(&metacache.DatabaseInfo{
			Name: "target_db",
			Properties: []*commonpb.KeyValuePair{
				{Key: "cipher.ezID", Value: "12345"},
				{Key: "cipher.key", Value: "encrypted_root_key"},
			},
		}),
	}

	// Should pass - same encryption zone
	err := sm.validateCMEKCompatibility(ctx, snapshotData, "target_db")

	assert.NoError(t, err)
}

func TestSnapshotManager_ValidateCMEKCompatibility_NonEncryptedDatabase(t *testing.T) {
	ctx := context.Background()

	// Encrypted snapshot with ezID = 12345
	snapshotData := &snapshotstorage.SnapshotData{
		Collection: &datapb.CollectionDescription{
			Schema: &schemapb.CollectionSchema{
				Properties: []*commonpb.KeyValuePair{
					{Key: "cipher.ezID", Value: "12345"},
				},
			},
		},
	}

	// Target database: non-encrypted database
	sm := &Manager{
		meta: meta.NewMetaWithDatabases(&metacache.DatabaseInfo{
			Name:       "target_db",
			Properties: []*commonpb.KeyValuePair{
				// No cipher.enabled property or set to false
			},
		}),
	}

	// Should fail - cannot restore encrypted snapshot to non-encrypted database
	err := sm.validateCMEKCompatibility(ctx, snapshotData, "target_db")

	assert.Error(t, err)
	assert.True(t, errors.Is(err, merr.ErrParameterInvalid))
	assert.Contains(t, err.Error(), "non-encrypted database")
}

func TestSnapshotManager_ValidateCMEKCompatibility_DifferentEZDatabase(t *testing.T) {
	ctx := context.Background()

	// Encrypted snapshot with ezID = 12345
	snapshotData := &snapshotstorage.SnapshotData{
		Collection: &datapb.CollectionDescription{
			Schema: &schemapb.CollectionSchema{
				Properties: []*commonpb.KeyValuePair{
					{Key: "cipher.ezID", Value: "12345"},
				},
			},
		},
	}

	// Target database: different ezID (67890)
	sm := &Manager{
		meta: meta.NewMetaWithDatabases(&metacache.DatabaseInfo{
			Name: "target_db",
			Properties: []*commonpb.KeyValuePair{
				{Key: "cipher.enabled", Value: "true"},
				{Key: "cipher.ezID", Value: "67890"},
				{Key: "cipher.key", Value: "test-root-key"},
			},
		}),
	}

	// Should fail - different encryption zone
	err := sm.validateCMEKCompatibility(ctx, snapshotData, "target_db")

	assert.Error(t, err)
	assert.True(t, errors.Is(err, merr.ErrParameterInvalid))
	assert.Contains(t, err.Error(), "different encryption zone")
	assert.Contains(t, err.Error(), "12345")
	assert.Contains(t, err.Error(), "67890")
}

func TestSnapshotManager_ValidateCMEKCompatibility_DatabaseNotFound(t *testing.T) {
	ctx := context.Background()

	// Encrypted snapshot with ezID = 12345
	snapshotData := &snapshotstorage.SnapshotData{
		Collection: &datapb.CollectionDescription{
			Schema: &schemapb.CollectionSchema{
				Properties: []*commonpb.KeyValuePair{
					{Key: "cipher.ezID", Value: "12345"},
				},
			},
		},
	}

	// The target database does not exist.
	sm := &Manager{meta: meta.NewMetaWithDatabases()}

	err := sm.validateCMEKCompatibility(ctx, snapshotData, "target_db")

	assert.ErrorIs(t, err, merr.ErrDatabaseNotFound)
	assert.Contains(t, err.Error(), "failed to describe target database")
}

func TestSnapshotManager_ValidateCMEKCompatibility_NonEncryptedToEncrypted(t *testing.T) {
	ctx := context.Background()

	// Non-encrypted snapshot (no cipher.ezID in properties)
	snapshotData := &snapshotstorage.SnapshotData{
		Collection: &datapb.CollectionDescription{
			Schema: &schemapb.CollectionSchema{
				Properties: []*commonpb.KeyValuePair{
					{Key: "other_key", Value: "other_value"},
				},
			},
		},
	}

	// Target database: encrypted database
	sm := &Manager{
		meta: meta.NewMetaWithDatabases(&metacache.DatabaseInfo{
			Name: "target_db",
			Properties: []*commonpb.KeyValuePair{
				{Key: "cipher.enabled", Value: "true"},
				{Key: "cipher.ezID", Value: "12345"},
				{Key: "cipher.key", Value: "test-root-key"},
			},
		}),
	}

	// Should fail - cannot restore non-encrypted collection to CMEK-encrypted database
	err := sm.validateCMEKCompatibility(ctx, snapshotData, "target_db")

	assert.Error(t, err)
	assert.True(t, errors.Is(err, merr.ErrParameterInvalid))
	assert.Contains(t, err.Error(), "cannot restore non-encrypted collection to CMEK-encrypted database")
}

// --- Test RestoreCollection ---

func TestSnapshotManager_RestoreCollection_SchemaNameAndDbName(t *testing.T) {
	ctx := context.Background()

	// Snapshot data with original collection name and db name
	snapshotData := &snapshotstorage.SnapshotData{
		Collection: &datapb.CollectionDescription{
			Schema: &schemapb.CollectionSchema{
				Name:   "original_collection",
				DbName: "original_db",
				Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				},
			},
			NumShards:        2,
			ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
			Partitions:       map[string]int64{"_default": 1},
		},
	}

	targetCollectionName := "target_collection"
	targetDbName := "target_db"

	// Capture the CreateCollectionRequest to verify schema modifications
	var capturedReq *milvuspb.CreateCollectionRequest

	m := meta.NewMetaWithCollections()
	mockBroker := broker.NewMockBroker(t)
	mockBroker.EXPECT().CreateCollection(mock.Anything, mock.Anything).Run(func(ctx context.Context, req *milvuspb.CreateCollectionRequest) {
		capturedReq = req
		// RootCoord publishes the new collection before CreateCollection returns.
		m.AddCollection(&meta.CollectionInfo{
			ID: 12345, DatabaseName: req.GetDbName(), Schema: &schemapb.CollectionSchema{Name: req.GetCollectionName()},
		})
	}).Return(nil)

	sm := &Manager{
		Broker: mockBroker,
		meta:   m,
	}

	collectionID, err := sm.RestoreCollection(ctx, snapshotData, targetCollectionName, targetDbName)

	assert.NoError(t, err)
	assert.Equal(t, int64(12345), collectionID)

	// Verify the schema in the request has updated Name and DbName
	assert.NotNil(t, capturedReq)
	assert.Equal(t, targetDbName, capturedReq.DbName)
	assert.Equal(t, targetCollectionName, capturedReq.CollectionName)

	// Unmarshal and verify the schema bytes
	var schema schemapb.CollectionSchema
	err = proto.Unmarshal(capturedReq.Schema, &schema)
	assert.NoError(t, err)
	assert.Equal(t, targetCollectionName, schema.Name, "schema.Name should be updated to target collection name")
	assert.Equal(t, targetDbName, schema.DbName, "schema.DbName should be updated to target database name")
}

func TestSnapshotManager_RestoreCollection_PreservesMetadata(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		name := "current snapshot"
		if legacy {
			name = "snapshot created before metadata fix"
		}
		t.Run(name, func(t *testing.T) {
			sourceProperties := []*commonpb.KeyValuePair{
				{Key: common.CollectionTTLConfigKey, Value: "360"},
				{Key: common.CollectionAutoCompactionKey, Value: "false"},
				{Key: common.MmapEnabledKey, Value: "false"},
				{Key: common.AllowInsertAutoIDKey, Value: "false"},
			}
			schemaProperties := common.CloneKeyValuePairs(sourceProperties)
			schemaProperties = append(schemaProperties, &commonpb.KeyValuePair{
				Key:   common.ConsistencyLevel,
				Value: strconv.Itoa(int(commonpb.ConsistencyLevel_Bounded)),
			})

			collection := &datapb.CollectionDescription{
				Schema: &schemapb.CollectionSchema{
					Name:       "original_collection",
					DbName:     "original_db",
					Properties: schemaProperties,
					Fields: []*schemapb.FieldSchema{
						{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
					},
				},
				NumShards: 1,
			}
			if !legacy {
				collection.ConsistencyLevel = commonpb.ConsistencyLevel_Bounded
				collection.Properties = common.CloneKeyValuePairs(sourceProperties)
			}

			originalCollectionProperties := common.CloneKeyValuePairs(collection.GetProperties())
			originalSchemaProperties := common.CloneKeyValuePairs(collection.GetSchema().GetProperties())

			var capturedReq *milvuspb.CreateCollectionRequest
			m := meta.NewMetaWithCollections()
			fakeBroker := &meta.EmbeddedBroker{}
			mockCreateCollection := mockey.Mock((*meta.EmbeddedBroker).CreateCollection).To(
				func(_ *meta.EmbeddedBroker, _ context.Context, req *milvuspb.CreateCollectionRequest) error {
					capturedReq = proto.Clone(req).(*milvuspb.CreateCollectionRequest)
					m.AddCollection(&meta.CollectionInfo{
						ID: 12345, DatabaseName: req.GetDbName(), Schema: &schemapb.CollectionSchema{Name: req.GetCollectionName()},
					})
					return nil
				}).Build()
			defer mockCreateCollection.UnPatch()

			sm := &Manager{Broker: fakeBroker, meta: m}
			collectionID, err := sm.RestoreCollection(
				context.Background(),
				&snapshotstorage.SnapshotData{Collection: collection},
				"target_collection",
				"target_db",
			)

			require.NoError(t, err)
			assert.Equal(t, int64(12345), collectionID)
			require.NotNil(t, capturedReq)

			requestProperties := common.KeyValuePairs(capturedReq.GetProperties()).ToMap()
			for _, property := range sourceProperties {
				assert.Equal(t, property.GetValue(), requestProperties[property.GetKey()])
			}
			assert.Equal(t, "true", requestProperties[util.PreserveFieldIdsKey])

			if legacy {
				assert.Equal(t, strconv.Itoa(int(commonpb.ConsistencyLevel_Bounded)), requestProperties[common.ConsistencyLevel])
			} else {
				assert.Equal(t, commonpb.ConsistencyLevel_Bounded, capturedReq.GetConsistencyLevel())
			}

			assert.Equal(t, originalCollectionProperties, common.KeyValuePairs(collection.GetProperties()))
			assert.Equal(t, originalSchemaProperties, common.KeyValuePairs(collection.GetSchema().GetProperties()))
		})
	}
}

// --- Test DropSnapshotsByCollection ---

func TestSnapshotManager_DropSnapshotsByCollection_Success(t *testing.T) {
	ctx := context.Background()

	mockDrop := mockey.Mock((*SnapshotMeta).DropSnapshotsByCollection).To(
		func(sm *SnapshotMeta, ctx context.Context, collectionID int64) ([]string, error) {
			assert.Equal(t, int64(100), collectionID)
			return nil, nil
		},
	).Build()
	defer mockDrop.UnPatch()

	sm := NewSnapshotManager(
		nil,
		&SnapshotMeta{},
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
	)

	err := sm.DropSnapshotsByCollection(ctx, 100)
	assert.NoError(t, err)
}

func TestSnapshotManager_DropSnapshotsByCollection_Error(t *testing.T) {
	ctx := context.Background()

	expectedErr := errors.New("drop failed")
	mockDrop := mockey.Mock((*SnapshotMeta).DropSnapshotsByCollection).Return([]string(nil), expectedErr).Build()
	defer mockDrop.UnPatch()

	sm := NewSnapshotManager(
		nil,
		&SnapshotMeta{},
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
	)

	err := sm.DropSnapshotsByCollection(ctx, 200)
	assert.Error(t, err)
	assert.Equal(t, expectedErr, err)
}

func TestSnapshotManager_DropSnapshotsByCollection_NoSnapshots(t *testing.T) {
	ctx := context.Background()

	// When no snapshots exist for the collection, snapshotMeta returns nil
	mockDrop := mockey.Mock((*SnapshotMeta).DropSnapshotsByCollection).Return([]string(nil), nil).Build()
	defer mockDrop.UnPatch()

	sm := NewSnapshotManager(
		nil,
		&SnapshotMeta{},
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
	)

	err := sm.DropSnapshotsByCollection(ctx, 999)
	assert.NoError(t, err)
}

func TestSnapshotManager_ExportSnapshot_SubmitsJob(t *testing.T) {
	ctx := context.Background()
	manager := &SnapshotExportManager{}
	mockSubmit := mockey.Mock((*SnapshotExportManager).Submit).To(
		func(
			_ *SnapshotExportManager,
			gotCtx context.Context,
			collectionID int64,
			snapshotName string,
			dbName string,
			collectionName string,
			targetPath string,
			externalSpec string,
		) (int64, error) {
			assert.Equal(t, ctx, gotCtx)
			assert.Equal(t, int64(100), collectionID)
			assert.Equal(t, "snapshot-1", snapshotName)
			assert.Equal(t, "default", dbName)
			assert.Equal(t, "collection-1", collectionName)
			assert.Equal(t, "s3://foreign-bucket/export-root", targetPath)
			assert.Equal(t, `{"extfs":{"region":"us-west-2"}}`, externalSpec)
			return 9001, nil
		}).Build()
	defer mockSubmit.UnPatch()

	sm := &Manager{ExportManager: manager}
	jobID, err := sm.ExportSnapshot(
		ctx,
		100,
		"snapshot-1",
		"default",
		"collection-1",
		"s3://foreign-bucket/export-root",
		`{"extfs":{"region":"us-west-2"}}`,
	)

	require.NoError(t, err)
	assert.Equal(t, int64(9001), jobID)
}

func TestSnapshotManager_ExportSnapshot_RequiresManager(t *testing.T) {
	_, err := (&Manager{}).ExportSnapshot(
		context.Background(),
		100,
		"snapshot-1",
		"default",
		"collection-1",
		"s3://foreign-bucket/export-root",
		"",
	)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "snapshot export manager is not initialized")
}

func TestSnapshotExportManager_LockTargetSerializesEquivalentRoots(t *testing.T) {
	manager := NewSnapshotExportManager(context.Background(), nil, nil)
	target := snapshotExportTarget{bucket: "shared-bucket", root: "export-root"}
	unlockFirst, err := manager.lockTarget(context.Background(), target)
	require.NoError(t, err)

	acquiredSecond := make(chan struct{})
	releaseSecond := make(chan struct{})
	secondDone := make(chan struct{})
	go func() {
		defer close(secondDone)
		unlockSecond, lockErr := manager.lockTarget(context.Background(), target)
		if lockErr != nil {
			return
		}
		close(acquiredSecond)
		<-releaseSecond
		unlockSecond()
	}()

	select {
	case <-acquiredSecond:
		require.FailNow(t, "equivalent export roots must be serialized")
	case <-time.After(50 * time.Millisecond):
	}

	unlockFirst()
	select {
	case <-acquiredSecond:
	case <-time.After(time.Second):
		require.FailNow(t, "second export did not acquire the released target lock")
	}
	close(releaseSecond)
	<-secondDone
}

func TestNamespacedSnapshotExportTarget(t *testing.T) {
	const namespace = "550e8400-e29b-41d4-a716-446655440000"
	tests := []struct {
		name       string
		targetPath string
		expected   string
	}{
		{
			name:       "object key",
			targetPath: "backup/root/",
			expected:   "backup/root/exports/" + namespace,
		},
		{
			name:       "S3 URI",
			targetPath: "s3://bucket/backup/root",
			expected:   "s3://bucket/backup/root/exports/" + namespace,
		},
		{
			name:       "endpoint URI",
			targetPath: "https://minio.example.com/bucket/backup/root/",
			expected:   "https://minio.example.com/bucket/backup/root/exports/" + namespace,
		},
		{
			name:       "GCS URI",
			targetPath: "gs://bucket/backup/root",
			expected:   "gs://bucket/backup/root/exports/" + namespace,
		},
		{
			name:       "Azure URI",
			targetPath: "azure://account.blob.core.windows.net/container/backup/root",
			expected:   "azure://account.blob.core.windows.net/container/backup/root/exports/" + namespace,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.expected, namespacedSnapshotExportTarget(test.targetPath, namespace))
		})
	}
}

func TestSnapshotExportManager_SubmitDurableJob(t *testing.T) {
	t.Run("accepted job outlives submission context", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		events := make([]string, 0, 5)

		mockValidate := mockey.Mock(snapshotstorage.ValidateForeignStorageRequest).To(
			func(*objectstorage.Config, snapshotstorage.Direction, string, string) error {
				events = append(events, "validate")
				return nil
			}).Build()
		defer mockValidate.UnPatch()
		mockGetSnapshot := mockey.Mock((*SnapshotMeta).GetSnapshot).To(
			func(*SnapshotMeta, context.Context, int64, string) (*datapb.SnapshotInfo, error) {
				events = append(events, "lookup")
				return &datapb.SnapshotInfo{Id: 1, CollectionId: 100, Name: "snapshot-1"}, nil
			}).Build()
		defer mockGetSnapshot.UnPatch()
		mockPin := mockey.Mock((*SnapshotMeta).PinSnapshot).To(
			func(*SnapshotMeta, context.Context, int64, string, int64) (int64, int, error) {
				events = append(events, "pin")
				return 7001, 1, nil
			}).Build()
		defer mockPin.UnPatch()
		allocatorTarget := &restoreAllocatorTarget{}
		mockAlloc := mockey.Mock((*restoreAllocatorTarget).AllocID).To(
			func(*restoreAllocatorTarget, context.Context) (typeutil.UniqueID, error) {
				events = append(events, "allocate")
				return 9001, nil
			}).Build()
		defer mockAlloc.UnPatch()

		catalog := newSnapshotExportCatalogFake()
		mt, err := NewSnapshotExportMeta(context.Background(), catalog)
		require.NoError(t, err)
		catalog.beforeSave = func(*datapb.ExportSnapshotJob) {
			events = append(events, "persist")
			cancel()
		}
		snapshotMeta := &SnapshotMeta{}
		snapshotManager := &Manager{snapshotMeta: snapshotMeta, Allocator: allocatorTarget}
		manager := NewSnapshotExportManager(context.Background(), mt, snapshotManager)

		jobID, err := manager.Submit(
			ctx,
			100,
			"snapshot-1",
			"default",
			"collection-1",
			"s3://target-bucket/export-root",
			`{"extfs":{"access_key_id":"AK","access_key_value":"SK"}}`,
		)

		require.NoError(t, err)
		assert.Equal(t, int64(9001), jobID)
		assert.ErrorIs(t, ctx.Err(), context.Canceled)
		assert.Equal(t, []string{"validate", "lookup", "allocate", "pin", "persist"}, events)
		job, ok := mt.GetJob(jobID)
		require.True(t, ok)
		assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobPending, job.GetState())
		assert.Equal(t, int64(7001), job.GetPinId())
		assert.NotEmpty(t, job.GetExternalSpec())
		const targetPrefix = "s3://target-bucket/export-root/exports/"
		require.True(t, strings.HasPrefix(job.GetTargetS3Path(), targetPrefix))
		_, parseErr := uuid.Parse(strings.TrimPrefix(job.GetTargetS3Path(), targetPrefix))
		require.NoError(t, parseErr)

		reloadedMeta, err := NewSnapshotExportMeta(context.Background(), catalog)
		require.NoError(t, err)
		reloadedJob, ok := reloadedMeta.GetJob(jobID)
		require.True(t, ok)
		assert.Equal(t, job.GetTargetS3Path(), reloadedJob.GetTargetS3Path())
	})

	t.Run("persistence failure releases pin with live context", func(t *testing.T) {
		mockValidate := mockey.Mock(snapshotstorage.ValidateForeignStorageRequest).Return(nil).Build()
		defer mockValidate.UnPatch()
		mockGetSnapshot := mockey.Mock((*SnapshotMeta).GetSnapshot).Return(
			&datapb.SnapshotInfo{Id: 1, CollectionId: 100, Name: "snapshot-1"}, nil).Build()
		defer mockGetSnapshot.UnPatch()
		mockPin := mockey.Mock((*SnapshotMeta).PinSnapshot).Return(int64(7001), 1, nil).Build()
		defer mockPin.UnPatch()
		cleanupCalled := false
		mockUnpin := mockey.Mock((*SnapshotMeta).UnpinSnapshot).To(
			func(_ *SnapshotMeta, cleanupCtx context.Context, pinID int64) (int64, string, int, error) {
				cleanupCalled = true
				assert.NoError(t, cleanupCtx.Err())
				assert.Equal(t, int64(7001), pinID)
				return 100, "snapshot-1", 0, nil
			}).Build()
		defer mockUnpin.UnPatch()
		allocatorTarget := &restoreAllocatorTarget{}
		mockAlloc := mockey.Mock((*restoreAllocatorTarget).AllocID).Return(typeutil.UniqueID(9001), nil).Build()
		defer mockAlloc.UnPatch()

		catalog := newSnapshotExportCatalogFake()
		catalog.saveErr = errors.New("etcd unavailable")
		mt, err := NewSnapshotExportMeta(context.Background(), catalog)
		require.NoError(t, err)
		snapshotManager := &Manager{snapshotMeta: &SnapshotMeta{}, Allocator: allocatorTarget}
		manager := NewSnapshotExportManager(context.Background(), mt, snapshotManager)

		jobID, err := manager.Submit(
			context.Background(),
			100,
			"snapshot-1",
			"default",
			"collection-1",
			"s3://target-bucket/export-root",
			"",
		)

		require.Error(t, err)
		assert.Zero(t, jobID)
		assert.True(t, cleanupCalled)
		_, ok := mt.GetJob(9001)
		assert.False(t, ok)
	})
}

func TestSnapshotExportManager_SubmitSeparatesMatchingClusterLocalIDs(t *testing.T) {
	mockValidate := mockey.Mock(snapshotstorage.ValidateForeignStorageRequest).Return(nil).Build()
	defer mockValidate.UnPatch()
	mockGetSnapshot := mockey.Mock((*SnapshotMeta).GetSnapshot).Return(
		&datapb.SnapshotInfo{Id: 1, CollectionId: 100, Name: "snapshot-1"}, nil).Build()
	defer mockGetSnapshot.UnPatch()
	mockPin := mockey.Mock((*SnapshotMeta).PinSnapshot).Return(int64(7001), 1, nil).Build()
	defer mockPin.UnPatch()
	mockAlloc := mockey.Mock((*restoreAllocatorTarget).AllocID).Return(typeutil.UniqueID(9001), nil).Build()
	defer mockAlloc.UnPatch()

	newManager := func() (*SnapshotExportManager, *snapshotExportMeta) {
		mt, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake())
		require.NoError(t, err)
		manager := NewSnapshotExportManager(context.Background(), mt, &Manager{
			snapshotMeta: &SnapshotMeta{},
			Allocator:    &restoreAllocatorTarget{},
		})
		return manager, mt
	}
	managerA, metaA := newManager()
	managerB, metaB := newManager()

	jobIDA, err := managerA.Submit(
		context.Background(), 100, "snapshot-1", "default", "collection-1", "s3://bucket/export-root", "")
	require.NoError(t, err)
	jobIDB, err := managerB.Submit(
		context.Background(), 100, "snapshot-1", "default", "collection-1", "s3://bucket/export-root", "")
	require.NoError(t, err)
	assert.Equal(t, jobIDA, jobIDB)

	jobA, ok := metaA.GetJob(jobIDA)
	require.True(t, ok)
	jobB, ok := metaB.GetJob(jobIDB)
	require.True(t, ok)
	assert.NotEqual(t, jobA.GetTargetS3Path(), jobB.GetTargetS3Path())
	assert.True(t, strings.HasPrefix(jobA.GetTargetS3Path(), "s3://bucket/export-root/exports/"))
	assert.True(t, strings.HasPrefix(jobB.GetTargetS3Path(), "s3://bucket/export-root/exports/"))
}

func waitForSnapshotExportJobState(
	t *testing.T,
	mt *snapshotExportMeta,
	jobID int64,
	state datapb.ExportSnapshotJobState,
) *datapb.ExportSnapshotJob {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		job, ok := mt.GetJob(jobID)
		if ok && job.GetState() == state {
			return job
		}
		time.Sleep(10 * time.Millisecond)
	}
	job, _ := mt.GetJob(jobID)
	require.Equal(t, state, job.GetState())
	return job
}

func preparePublishingSnapshotExportJob(
	t *testing.T,
	targetCM storage.ChunkManager,
	targetRoot string,
	jobID int64,
) *datapb.ExportSnapshotJob {
	t.Helper()
	snapshot := createTestSnapshotDataForMeta()
	snapshot.Segments = nil
	snapshot.SegmentIDs = nil
	snapshot.Indexes = nil
	snapshot.BuildIDs = nil
	_, metadataPath := snapshotstorage.GetSnapshotPaths(
		targetRoot,
		snapshot.SnapshotInfo.GetCollectionId(),
		snapshot.SnapshotInfo.GetId(),
	)
	plan := &snapshotExportPlan{
		targetRoot:  targetRoot,
		metadataURI: metadataPath,
		mappings:    map[string]string{},
	}
	totalBytes, err := prepareSnapshotExportPlanWithSize(context.Background(), targetCM, snapshot, plan)
	require.NoError(t, err)
	return &datapb.ExportSnapshotJob{
		JobId:               jobID,
		SnapshotName:        snapshot.SnapshotInfo.GetName(),
		CollectionId:        snapshot.SnapshotInfo.GetCollectionId(),
		DbName:              "default",
		CollectionName:      snapshot.Collection.GetSchema().GetName(),
		TargetS3Path:        targetRoot,
		State:               datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing,
		Progress:            99,
		StartTime:           uint64(time.Now().Add(-time.Second).UnixMilli()),
		DeadlineTime:        uint64(time.Now().Add(-time.Millisecond).UnixMilli()),
		SnapshotMetadataUri: metadataPath,
		TotalBytes:          totalBytes,
	}
}

func TestSnapshotExportManager_ExecutesAndPublishesDurableResult(t *testing.T) {
	ctx := context.Background()
	sourceCM := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	targetRoot := path.Join(t.TempDir(), "export-root")
	targetCM := storage.NewLocalChunkManager(objectstorage.RootPath(path.Dir(targetRoot)))
	sourcePath := path.Join(sourceCM.RootPath(), "files/insert_log/100/1/1001/1/1")
	require.NoError(t, sourceCM.Write(ctx, sourcePath, []byte("binlog")))

	snapshot := createTestSnapshotDataForMeta()
	snapshot.SnapshotInfo.S3Location = path.Join(sourceCM.RootPath(), "snapshots/100/metadata/1.json")
	snapshot.SegmentIDs = []int64{1001}
	snapshot.Indexes = nil
	snapshot.Segments[0].Binlogs = []*datapb.FieldBinlog{{
		FieldID: 1,
		Binlogs: []*datapb.Binlog{{LogID: 1, LogPath: sourcePath}},
	}}
	clearSegmentNonInsertFiles(snapshot.Segments[0])

	copier := newSnapshotExporterCopierMock(t, func(copyCtx context.Context, _, src, _, dst string) error {
		data, err := sourceCM.Read(copyCtx, src)
		if err != nil {
			return err
		}
		return targetCM.Write(copyCtx, dst, data)
	})
	mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(&snapshotstorage.ResolvedForeignStorage{
		ForeignBucket:        "target-bucket",
		ForeignCM:            targetCM,
		ForeignStorageConfig: &indexpb.StorageConfig{},
		Copier:               copier,
	}, nil).Build()
	defer mockResolve.UnPatch()
	mockRead := mockey.Mock((*Manager).ReadSnapshotData).Return(snapshot, nil).Build()
	defer mockRead.UnPatch()
	mockUnpin := mockey.Mock((*SnapshotMeta).UnpinSnapshot).Return(int64(100), "snapshot-1", 0, nil).Build()
	defer mockUnpin.UnPatch()

	job := &datapb.ExportSnapshotJob{
		JobId:          9001,
		SnapshotName:   "snapshot-1",
		CollectionId:   100,
		DbName:         "default",
		CollectionName: "collection-1",
		TargetS3Path:   targetRoot,
		ExternalSpec:   `{"extfs":{"access_key_id":"AK","access_key_value":"SK"}}`,
		State:          datapb.ExportSnapshotJobState_ExportSnapshotJobPending,
		StartTime:      uint64(time.Now().UnixMilli()),
		DeadlineTime:   uint64(time.Now().Add(time.Minute).UnixMilli()),
		PinId:          7001,
	}
	catalog := newSnapshotExportCatalogFake(job)
	mt, err := NewSnapshotExportMeta(ctx, catalog)
	require.NoError(t, err)
	snapshotManager := &Manager{snapshotMeta: &SnapshotMeta{chunkManager: sourceCM}}
	manager := NewSnapshotExportManager(ctx, mt, snapshotManager)
	manager.Start()
	defer manager.Close()

	completed := waitForSnapshotExportJobState(t, mt, job.GetJobId(), datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted)
	assert.Equal(t, int32(100), completed.GetProgress())
	assert.Equal(t, int64(1), completed.GetTotalFiles())
	assert.Equal(t, int64(1), completed.GetCopiedFiles())
	assert.Empty(t, completed.GetExternalSpec())
	assert.NotEmpty(t, completed.GetSnapshotMetadataUri())
	exists, err := targetCM.Exist(ctx, completed.GetSnapshotMetadataUri())
	require.NoError(t, err)
	assert.True(t, exists)
	manifestDir, metadataPath := snapshotstorage.GetSnapshotPaths(
		targetRoot,
		snapshot.SnapshotInfo.GetCollectionId(),
		snapshot.SnapshotInfo.GetId(),
	)
	exportedPaths := []string{
		path.Join(targetRoot, snapshotstorage.ExportedSnapshotFilesPath, "files/insert_log/100/1/1001/1/1"),
		snapshotstorage.GetSegmentManifestPath(manifestDir, snapshot.Segments[0].GetSegmentId()),
		metadataPath,
	}
	var expectedTotalBytes int64
	for _, exportedPath := range exportedPaths {
		size, err := targetCM.Size(ctx, exportedPath)
		require.NoError(t, err)
		expectedTotalBytes += size
	}
	assert.Equal(t, expectedTotalBytes, completed.GetTotalBytes())

	info, err := manager.GetJobInfo(job.GetJobId())
	require.NoError(t, err)
	assert.Equal(t, int32(100), info.GetProgress())
	assert.Equal(t, completed.GetSnapshotMetadataUri(), info.GetSnapshotMetadataUri())
	assert.Equal(t, completed.GetTotalBytes(), info.GetTotalBytes())
}

func TestSnapshotExportManager_ReplaysUncheckpointedBatchAfterRestart(t *testing.T) {
	copyConcurrencyKey := Params.DataCoordCfg.SnapshotExportCopyConcurrency.Key
	Params.Save(copyConcurrencyKey, "1")
	defer Params.Reset(copyConcurrencyKey)

	ctx := context.Background()
	sourceCM := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	targetRoot := path.Join(t.TempDir(), "export-root")
	targetCM := storage.NewLocalChunkManager(objectstorage.RootPath(path.Dir(targetRoot)))
	sourcePaths := []string{
		path.Join(sourceCM.RootPath(), "files/insert_log/100/1/1001/1/1"),
		path.Join(sourceCM.RootPath(), "files/insert_log/100/1/1001/1/2"),
	}
	for index, sourcePath := range sourcePaths {
		require.NoError(t, sourceCM.Write(ctx, sourcePath, []byte(fmt.Sprintf("binlog-%d", index))))
	}

	snapshot := createTestSnapshotDataForMeta()
	snapshot.SnapshotInfo.S3Location = path.Join(sourceCM.RootPath(), "snapshots/100/metadata/1.json")
	snapshot.SegmentIDs = []int64{1001}
	snapshot.Indexes = nil
	snapshot.Segments[0].Binlogs = []*datapb.FieldBinlog{{
		FieldID: 1,
		Binlogs: []*datapb.Binlog{
			{LogID: 1, LogPath: sourcePaths[0]},
			{LogID: 2, LogPath: sourcePaths[1]},
		},
	}}
	clearSegmentNonInsertFiles(snapshot.Segments[0])

	firstCopyDone := make(chan struct{})
	var phase atomic.Int32
	var firstPhaseCalls atomic.Int32
	var recoveryCalls atomic.Int32
	copier := newSnapshotExporterCopierMock(t, func(copyCtx context.Context, _, src, _, dst string) error {
		if phase.Load() == 0 {
			if firstPhaseCalls.Add(1) == 1 {
				data, err := sourceCM.Read(copyCtx, src)
				if err != nil {
					return err
				}
				if err := targetCM.Write(copyCtx, dst, data); err != nil {
					return err
				}
				close(firstCopyDone)
				return nil
			}
			<-copyCtx.Done()
			return copyCtx.Err()
		}

		recoveryCalls.Add(1)
		data, err := sourceCM.Read(copyCtx, src)
		if err != nil {
			return err
		}
		return targetCM.Write(copyCtx, dst, data)
	})
	mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(&snapshotstorage.ResolvedForeignStorage{
		ForeignBucket:        "target-bucket",
		ForeignCM:            targetCM,
		ForeignStorageConfig: &indexpb.StorageConfig{},
		Copier:               copier,
	}, nil).Build()
	defer mockResolve.UnPatch()
	mockRead := mockey.Mock((*Manager).ReadSnapshotData).Return(snapshot, nil).Build()
	defer mockRead.UnPatch()

	job := &datapb.ExportSnapshotJob{
		JobId:          9001,
		SnapshotName:   "snapshot-1",
		CollectionId:   100,
		DbName:         "default",
		CollectionName: "collection-1",
		TargetS3Path:   targetRoot,
		State:          datapb.ExportSnapshotJobState_ExportSnapshotJobPending,
		StartTime:      uint64(time.Now().UnixMilli()),
		DeadlineTime:   uint64(time.Now().Add(time.Minute).UnixMilli()),
	}
	catalog := newSnapshotExportCatalogFake(job)
	mt, err := NewSnapshotExportMeta(ctx, catalog)
	require.NoError(t, err)
	snapshotManager := &Manager{snapshotMeta: &SnapshotMeta{chunkManager: sourceCM}}

	firstManager := NewSnapshotExportManager(ctx, mt, snapshotManager)
	firstManager.Start()
	select {
	case <-firstCopyDone:
	case <-time.After(3 * time.Second):
		require.FailNow(t, "first export copy did not complete")
	}
	firstManager.Close()

	interrupted, ok := mt.GetJob(job.GetJobId())
	require.True(t, ok)
	assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, interrupted.GetState())
	assert.Equal(t, int64(0), interrupted.GetCopyCursor())
	assert.Equal(t, int64(0), interrupted.GetCopiedFiles())
	assert.Equal(t, int32(5), interrupted.GetProgress())

	phase.Store(1)
	recoveredManager := NewSnapshotExportManager(ctx, mt, snapshotManager)
	recoveredManager.Start()
	defer recoveredManager.Close()
	completed := waitForSnapshotExportJobState(
		t,
		mt,
		job.GetJobId(),
		datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted,
	)
	assert.Equal(t, int64(2), completed.GetTotalFiles())
	assert.Equal(t, int64(2), completed.GetCopiedFiles())
	assert.Equal(t, int32(100), completed.GetProgress())
	assert.Equal(t, int32(2), recoveryCalls.Load())
}

func TestSnapshotExportManager_PlanPersistenceAndMismatch(t *testing.T) {
	ctx := context.Background()
	job := &datapb.ExportSnapshotJob{
		JobId: 9001,
		State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting,
	}
	catalog := newSnapshotExportCatalogFake(job)
	mt, err := NewSnapshotExportMeta(ctx, catalog)
	require.NoError(t, err)
	manager := NewSnapshotExportManager(ctx, mt, nil)
	plan := &snapshotExportPlan{
		version:             snapshotExportPlanVersion,
		fingerprint:         "plan-a",
		snapshotFingerprint: "snapshot-a",
		items: []snapshotExportPlanItem{
			{sourcePath: "source-a", destinationPath: "target-a", fileType: snapshotstorage.SnapshotFileTypeInsertBinlog},
		},
	}

	catalog.saveErr = errors.New("etcd unavailable")
	_, err = manager.persistOrValidatePlan(ctx, job.GetJobId(), plan)
	require.Error(t, err)
	assert.ErrorIs(t, err, errSnapshotExportJobPersistence)
	unchanged, ok := mt.GetJob(job.GetJobId())
	require.True(t, ok)
	assert.Empty(t, unchanged.GetPlanFingerprint())

	catalog.saveErr = nil
	persisted, err := manager.persistOrValidatePlan(ctx, job.GetJobId(), plan)
	require.NoError(t, err)
	assert.Equal(t, int32(5), persisted.GetProgress())
	assert.Equal(t, int64(1), persisted.GetTotalFiles())

	changedPlan := *plan
	changedPlan.fingerprint = "plan-b"
	_, err = manager.persistOrValidatePlan(ctx, job.GetJobId(), &changedPlan)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "plan changed")
}

func TestSnapshotExportManager_GetJobInfoHidesUnpublishedMetadata(t *testing.T) {
	job := &datapb.ExportSnapshotJob{
		JobId:               9001,
		SnapshotName:        "snapshot-1",
		State:               datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing,
		Progress:            99,
		SnapshotMetadataUri: "s3://bucket/root/snapshots/100/metadata/1.json",
		TotalBytes:          128,
		StartTime:           uint64(time.Now().Add(-time.Second).UnixMilli()),
	}
	mt, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(job))
	require.NoError(t, err)
	manager := NewSnapshotExportManager(context.Background(), mt, nil)

	info, err := manager.GetJobInfo(job.GetJobId())
	require.NoError(t, err)
	assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing, info.GetState())
	assert.Empty(t, info.GetSnapshotMetadataUri())
	assert.Zero(t, info.GetTotalBytes())
	assert.GreaterOrEqual(t, info.GetTimeCost(), uint64(1000))
}

func TestSnapshotExportManager_TimeoutDoesNotScheduleJob(t *testing.T) {
	job := &datapb.ExportSnapshotJob{
		JobId:        9001,
		ExternalSpec: `{"extfs":{"access_key_value":"secret"}}`,
		State:        datapb.ExportSnapshotJobState_ExportSnapshotJobPending,
		StartTime:    uint64(time.Now().Add(-time.Hour).UnixMilli()),
		DeadlineTime: uint64(time.Now().Add(-time.Second).UnixMilli()),
	}
	catalog := newSnapshotExportCatalogFake(job)
	mt, err := NewSnapshotExportMeta(context.Background(), catalog)
	require.NoError(t, err)
	manager := NewSnapshotExportManager(context.Background(), mt, nil)

	manager.reconcile()

	failed, ok := mt.GetJob(job.GetJobId())
	require.True(t, ok)
	assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobFailed, failed.GetState())
	assert.Equal(t, "snapshot export job timed out", failed.GetReason())
	assert.Empty(t, failed.GetExternalSpec())
	manager.runningMu.Lock()
	assert.Empty(t, manager.running)
	manager.runningMu.Unlock()
}

func TestSnapshotExportManager_DoesNotPublishAfterDeadline(t *testing.T) {
	job := &datapb.ExportSnapshotJob{
		JobId:        9001,
		State:        datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting,
		DeadlineTime: uint64(time.Now().Add(-time.Second).UnixMilli()),
	}
	catalog := newSnapshotExportCatalogFake(job)
	mt, err := NewSnapshotExportMeta(context.Background(), catalog)
	require.NoError(t, err)

	manager := NewSnapshotExportManager(context.Background(), mt, nil)
	err = manager.executeJob(context.Background(), job.GetJobId())
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.True(t, manager.failJob(job.GetJobId(), "snapshot export job timed out"))

	failed, ok := mt.GetJob(job.GetJobId())
	require.True(t, ok)
	assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobFailed, failed.GetState())
}

func TestSnapshotExportManager_CompletesPublishingAfterOriginalDeadline(t *testing.T) {
	targetRoot := path.Join(t.TempDir(), "export-root")
	targetCM := storage.NewLocalChunkManager(objectstorage.RootPath(path.Dir(targetRoot)))
	job := preparePublishingSnapshotExportJob(t, targetCM, targetRoot, 9001)
	mt, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(job))
	require.NoError(t, err)
	mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(&snapshotstorage.ResolvedForeignStorage{
		ForeignBucket: "target-bucket",
		ForeignCM:     targetCM,
	}, nil).Build()
	defer mockResolve.UnPatch()
	mockRead := mockey.Mock((*Manager).ReadSnapshotData).To(
		func(*Manager, context.Context, int64, string) (*snapshotstorage.SnapshotData, error) {
			require.FailNow(t, "Publishing must not read the source snapshot")
			return nil, nil
		}).Build()
	defer mockRead.UnPatch()
	manager := NewSnapshotExportManager(context.Background(), mt, nil)

	manager.wg.Add(1)
	manager.runJob(context.Background(), job.GetJobId())

	completed, ok := mt.GetJob(job.GetJobId())
	require.True(t, ok)
	assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted, completed.GetState())
	assert.Equal(t, int32(100), completed.GetProgress())
	assert.Equal(t, job.GetTotalBytes(), completed.GetTotalBytes())
	assert.Equal(t, job.GetSnapshotMetadataUri(), completed.GetSnapshotMetadataUri())
}

func TestSnapshotExportManager_ReplaysPublishingAfterCompletionPersistenceFailure(t *testing.T) {
	targetRoot := path.Join(t.TempDir(), "export-root")
	targetCM := storage.NewLocalChunkManager(objectstorage.RootPath(path.Dir(targetRoot)))
	job := preparePublishingSnapshotExportJob(t, targetCM, targetRoot, 9001)
	job.ExternalSpec = `{"extfs":{"access_key_id":"AK","access_key_value":"SK"}}`
	catalog := newSnapshotExportCatalogFake(job)
	mt, err := NewSnapshotExportMeta(context.Background(), catalog)
	require.NoError(t, err)
	manager := NewSnapshotExportManager(context.Background(), mt, nil)
	mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(&snapshotstorage.ResolvedForeignStorage{
		ForeignBucket: "target-bucket",
		ForeignCM:     targetCM,
	}, nil).Build()
	defer mockResolve.UnPatch()
	mockRead := mockey.Mock((*Manager).ReadSnapshotData).To(
		func(*Manager, context.Context, int64, string) (*snapshotstorage.SnapshotData, error) {
			require.FailNow(t, "Publishing recovery must not read the source snapshot")
			return nil, nil
		}).Build()
	defer mockRead.UnPatch()
	catalog.saveErr = errors.New("catalog unavailable")
	manager.wg.Add(1)
	manager.runJob(context.Background(), job.GetJobId())

	publishing, ok := mt.GetJob(job.GetJobId())
	require.True(t, ok)
	assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing, publishing.GetState())
	assert.Equal(t, int32(99), publishing.GetProgress())
	assert.Equal(t, job.GetSnapshotMetadataUri(), publishing.GetSnapshotMetadataUri())
	assert.Equal(t, job.GetTotalBytes(), publishing.GetTotalBytes())
	assert.NotEmpty(t, publishing.GetExternalSpec())
	finalData, err := targetCM.Read(context.Background(), job.GetSnapshotMetadataUri())
	require.NoError(t, err)
	assert.NotEmpty(t, finalData)
	catalog.mu.Lock()
	catalog.saveErr = nil
	catalog.mu.Unlock()
	manager.wg.Add(1)
	manager.runJob(context.Background(), job.GetJobId())

	completed, ok := mt.GetJob(job.GetJobId())
	require.True(t, ok)
	assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted, completed.GetState())
	assert.Equal(t, int32(100), completed.GetProgress())
	assert.Equal(t, job.GetTotalBytes(), completed.GetTotalBytes())
	assert.Empty(t, completed.GetExternalSpec())
}

func TestSnapshotExportManager_PublishingStagingFailures(t *testing.T) {
	t.Run("missing staging fails the job", func(t *testing.T) {
		targetRoot := path.Join(t.TempDir(), "export-root")
		targetCM := storage.NewLocalChunkManager(objectstorage.RootPath(path.Dir(targetRoot)))
		job := preparePublishingSnapshotExportJob(t, targetCM, targetRoot, 9001)
		require.NoError(t, targetCM.Remove(
			context.Background(),
			snapshotstorage.GetSnapshotStagingMetadataPath(targetRoot),
		))
		mt, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(job))
		require.NoError(t, err)
		manager := NewSnapshotExportManager(context.Background(), mt, nil)
		mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(&snapshotstorage.ResolvedForeignStorage{
			ForeignBucket: "target-bucket",
			ForeignCM:     targetCM,
		}, nil).Build()
		defer mockResolve.UnPatch()

		manager.wg.Add(1)
		manager.runJob(context.Background(), job.GetJobId())

		failed, ok := mt.GetJob(job.GetJobId())
		require.True(t, ok)
		assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobFailed, failed.GetState())
		assert.Contains(t, failed.GetReason(), "staged snapshot metadata object is missing")
	})

	t.Run("transient staging read remains publishing", func(t *testing.T) {
		targetRoot := path.Join(t.TempDir(), "export-root")
		targetCM := storage.NewLocalChunkManager(objectstorage.RootPath(path.Dir(targetRoot)))
		job := preparePublishingSnapshotExportJob(t, targetCM, targetRoot, 9002)
		stagingPath := snapshotstorage.GetSnapshotStagingMetadataPath(targetRoot)
		var origin func(*storage.LocalChunkManager, context.Context, string) ([]byte, error)
		mockRead := mockey.Mock((*storage.LocalChunkManager).Read).To(
			func(manager *storage.LocalChunkManager, readCtx context.Context, objectPath string) ([]byte, error) {
				if objectPath == stagingPath {
					return nil, merr.WrapErrIoTooManyRequests(objectPath, errors.New("object store throttled"))
				}
				return origin(manager, readCtx, objectPath)
			}).Origin(&origin).Build()
		defer mockRead.UnPatch()
		mt, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(job))
		require.NoError(t, err)
		manager := NewSnapshotExportManager(context.Background(), mt, nil)
		mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(&snapshotstorage.ResolvedForeignStorage{
			ForeignBucket: "target-bucket",
			ForeignCM:     targetCM,
		}, nil).Build()
		defer mockResolve.UnPatch()

		manager.wg.Add(1)
		manager.runJob(context.Background(), job.GetJobId())

		current, ok := mt.GetJob(job.GetJobId())
		require.True(t, ok)
		assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing, current.GetState())
		assert.Empty(t, current.GetReason())
	})

	t.Run("corrupt staging fails the job", func(t *testing.T) {
		targetRoot := path.Join(t.TempDir(), "export-root")
		targetCM := storage.NewLocalChunkManager(objectstorage.RootPath(path.Dir(targetRoot)))
		job := preparePublishingSnapshotExportJob(t, targetCM, targetRoot, 9003)
		require.NoError(t, targetCM.Write(
			context.Background(),
			snapshotstorage.GetSnapshotStagingMetadataPath(targetRoot),
			[]byte("{"),
		))
		mt, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(job))
		require.NoError(t, err)
		manager := NewSnapshotExportManager(context.Background(), mt, nil)
		mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(&snapshotstorage.ResolvedForeignStorage{
			ForeignBucket: "target-bucket",
			ForeignCM:     targetCM,
		}, nil).Build()
		defer mockResolve.UnPatch()

		manager.wg.Add(1)
		manager.runJob(context.Background(), job.GetJobId())

		failed, ok := mt.GetJob(job.GetJobId())
		require.True(t, ok)
		assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobFailed, failed.GetState())
		assert.Contains(t, failed.GetReason(), "invalid staged snapshot metadata")
	})
}

func TestSnapshotExportManager_TimeoutStopsLateCopyCheckpoint(t *testing.T) {
	ctx := context.Background()
	sourceCM := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	targetRoot := path.Join(t.TempDir(), "export-root")
	targetCM := storage.NewLocalChunkManager(objectstorage.RootPath(path.Dir(targetRoot)))
	sourcePath := path.Join(sourceCM.RootPath(), "files/insert_log/100/1/1001/1/1")
	require.NoError(t, sourceCM.Write(ctx, sourcePath, []byte("binlog")))

	snapshot := createTestSnapshotDataForMeta()
	snapshot.SnapshotInfo.S3Location = path.Join(sourceCM.RootPath(), "snapshots/100/metadata/1.json")
	snapshot.SegmentIDs = []int64{1001}
	snapshot.Indexes = nil
	snapshot.Segments[0].Binlogs = []*datapb.FieldBinlog{{
		FieldID: 1,
		Binlogs: []*datapb.Binlog{{LogID: 1, LogPath: sourcePath}},
	}}
	clearSegmentNonInsertFiles(snapshot.Segments[0])

	copyStarted := make(chan struct{})
	releaseCopy := make(chan struct{})
	copier := newSnapshotExporterCopierMock(t, func(_ context.Context, _, src, _, dst string) error {
		close(copyStarted)
		<-releaseCopy
		data, err := sourceCM.Read(context.Background(), src)
		if err != nil {
			return err
		}
		return targetCM.Write(context.Background(), dst, data)
	})
	mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(&snapshotstorage.ResolvedForeignStorage{
		ForeignBucket:        "target-bucket",
		ForeignCM:            targetCM,
		ForeignStorageConfig: &indexpb.StorageConfig{},
		Copier:               copier,
	}, nil).Build()
	defer mockResolve.UnPatch()
	mockRead := mockey.Mock((*Manager).ReadSnapshotData).Return(snapshot, nil).Build()
	defer mockRead.UnPatch()

	job := &datapb.ExportSnapshotJob{
		JobId:          9001,
		SnapshotName:   "snapshot-1",
		CollectionId:   100,
		DbName:         "default",
		CollectionName: "collection-1",
		TargetS3Path:   targetRoot,
		State:          datapb.ExportSnapshotJobState_ExportSnapshotJobPending,
		StartTime:      uint64(time.Now().UnixMilli()),
		DeadlineTime:   uint64(time.Now().Add(100 * time.Millisecond).UnixMilli()),
	}
	mt, err := NewSnapshotExportMeta(ctx, newSnapshotExportCatalogFake(job))
	require.NoError(t, err)
	manager := NewSnapshotExportManager(
		ctx,
		mt,
		&Manager{snapshotMeta: &SnapshotMeta{chunkManager: sourceCM}},
	)
	manager.Start()
	defer manager.Close()
	releaseBlockedCopy := func() {
		select {
		case <-releaseCopy:
		default:
			close(releaseCopy)
		}
	}
	defer releaseBlockedCopy()

	select {
	case <-copyStarted:
	case <-time.After(time.Second):
		require.FailNow(t, "snapshot export copy did not start")
	}
	failed := waitForSnapshotExportJobState(
		t,
		mt,
		job.GetJobId(),
		datapb.ExportSnapshotJobState_ExportSnapshotJobFailed,
	)
	assert.Equal(t, int64(1), failed.GetTotalFiles())
	assert.Zero(t, failed.GetCopyCursor())
	assert.Zero(t, failed.GetCopiedFiles())
	assert.Equal(t, int32(5), failed.GetProgress())
	assert.Empty(t, failed.GetSnapshotMetadataUri())

	releaseBlockedCopy()
	manager.Close()
	latest, ok := mt.GetJob(job.GetJobId())
	require.True(t, ok)
	assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobFailed, latest.GetState())
	assert.Zero(t, latest.GetCopyCursor())
	_, metadataPath := snapshotstorage.GetSnapshotPaths(targetRoot, 100, 1)
	metadataExists, err := targetCM.Exist(ctx, metadataPath)
	require.NoError(t, err)
	assert.False(t, metadataExists)
}

func TestSnapshotExportManager_PersistenceFailureWaitsForReconcileTick(t *testing.T) {
	job := &datapb.ExportSnapshotJob{
		JobId:        9001,
		State:        datapb.ExportSnapshotJobState_ExportSnapshotJobPending,
		StartTime:    uint64(time.Now().UnixMilli()),
		DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli()),
	}
	mt, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(job))
	require.NoError(t, err)

	var attempts atomic.Int32
	firstAttempt := make(chan struct{})
	mockExecute := mockey.Mock((*SnapshotExportManager).executeJob).To(
		func(*SnapshotExportManager, context.Context, int64) error {
			if attempts.Add(1) == 1 {
				close(firstAttempt)
			}
			return errSnapshotExportJobPersistence
		}).Build()
	defer mockExecute.UnPatch()

	manager := NewSnapshotExportManager(context.Background(), mt, nil)
	manager.Start()
	select {
	case <-firstAttempt:
	case <-time.After(time.Second):
		require.FailNow(t, "snapshot export worker did not start")
	}
	time.Sleep(100 * time.Millisecond)
	manager.Close()

	assert.Equal(t, int32(1), attempts.Load())
	current, ok := mt.GetJob(job.GetJobId())
	require.True(t, ok)
	assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, current.GetState())
}

func TestSnapshotExportManager_ConcurrencyAndShutdownRecovery(t *testing.T) {
	key := Params.DataCoordCfg.SnapshotExportMaxConcurrentJobs.Key
	Params.Save(key, "1")
	defer Params.Reset(key)
	now := time.Now()
	catalog := newSnapshotExportCatalogFake(
		&datapb.ExportSnapshotJob{
			JobId:        9001,
			State:        datapb.ExportSnapshotJobState_ExportSnapshotJobPending,
			StartTime:    uint64(now.UnixMilli()),
			DeadlineTime: uint64(now.Add(time.Minute).UnixMilli()),
		},
		&datapb.ExportSnapshotJob{
			JobId:        9002,
			State:        datapb.ExportSnapshotJobState_ExportSnapshotJobPending,
			StartTime:    uint64(now.Add(time.Millisecond).UnixMilli()),
			DeadlineTime: uint64(now.Add(time.Minute).UnixMilli()),
		},
	)
	mt, err := NewSnapshotExportMeta(context.Background(), catalog)
	require.NoError(t, err)
	started := make(chan int64, 2)
	mockExecute := mockey.Mock((*SnapshotExportManager).executeJob).To(
		func(_ *SnapshotExportManager, workerCtx context.Context, jobID int64) error {
			started <- jobID
			<-workerCtx.Done()
			return workerCtx.Err()
		}).Build()
	defer mockExecute.UnPatch()
	manager := NewSnapshotExportManager(context.Background(), mt, nil)
	manager.Start()

	select {
	case jobID := <-started:
		assert.Equal(t, int64(9001), jobID)
	case <-time.After(time.Second):
		require.FailNow(t, "snapshot export worker did not start")
	}
	select {
	case <-started:
		require.FailNow(t, "job concurrency limit was exceeded")
	case <-time.After(100 * time.Millisecond):
	}

	manager.Close()
	first, ok := mt.GetJob(9001)
	require.True(t, ok)
	assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, first.GetState())
	second, ok := mt.GetJob(9002)
	require.True(t, ok)
	assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobPending, second.GetState())
}

func TestSnapshotExportManager_TerminalCleanupAndRetention(t *testing.T) {
	key := Params.DataCoordCfg.SnapshotExportJobRetention.Key
	Params.Save(key, "0")
	defer Params.Reset(key)
	job := &datapb.ExportSnapshotJob{
		JobId:     9001,
		State:     datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted,
		StartTime: uint64(time.Now().Add(-time.Minute).UnixMilli()),
		EndTime:   uint64(time.Now().Add(-time.Second).UnixMilli()),
		PinId:     7001,
	}
	catalog := newSnapshotExportCatalogFake(job)
	mt, err := NewSnapshotExportMeta(context.Background(), catalog)
	require.NoError(t, err)
	var attempts atomic.Int32
	mockUnpin := mockey.Mock((*SnapshotMeta).UnpinSnapshot).To(
		func(*SnapshotMeta, context.Context, int64) (int64, string, int, error) {
			if attempts.Add(1) == 1 {
				return 100, "snapshot-1", 0, errors.New("etcd unavailable")
			}
			return 100, "snapshot-1", 0, nil
		}).Build()
	defer mockUnpin.UnPatch()
	manager := NewSnapshotExportManager(
		context.Background(),
		mt,
		&Manager{snapshotMeta: &SnapshotMeta{}},
	)

	manager.cleanupTerminalJob(job, uint64(time.Now().UnixMilli()))
	stillPinned, ok := mt.GetJob(job.GetJobId())
	require.True(t, ok)
	assert.Equal(t, int64(7001), stillPinned.GetPinId())

	manager.cleanupTerminalJob(stillPinned, uint64(time.Now().UnixMilli()))
	cleaned, ok := mt.GetJob(job.GetJobId())
	require.True(t, ok)
	assert.Zero(t, cleaned.GetPinId())

	manager.cleanupTerminalJob(cleaned, uint64(time.Now().UnixMilli()))
	_, ok = mt.GetJob(job.GetJobId())
	assert.False(t, ok)
}

func TestSnapshotExportManager_Observability(t *testing.T) {
	t.Run("metrics follow lifecycle transitions", func(t *testing.T) {
		activeBefore := testutil.ToFloat64(metrics.DataCoordSnapshotExportActiveJobs)
		completedCounter := metrics.DataCoordSnapshotExportTerminalJobs.WithLabelValues("completed")
		failedCounter := metrics.DataCoordSnapshotExportTerminalJobs.WithLabelValues("failed")
		completedBefore := testutil.ToFloat64(completedCounter)
		failedBefore := testutil.ToFloat64(failedCounter)

		now := time.Now()
		job := &datapb.ExportSnapshotJob{
			JobId:        9001,
			State:        datapb.ExportSnapshotJobState_ExportSnapshotJobPending,
			StartTime:    uint64(now.UnixMilli()),
			DeadlineTime: uint64(now.Add(time.Minute).UnixMilli()),
		}
		mt, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(job))
		require.NoError(t, err)
		started := make(chan struct{})
		mockExecute := mockey.Mock((*SnapshotExportManager).executeJob).To(
			func(_ *SnapshotExportManager, ctx context.Context, _ int64) error {
				close(started)
				<-ctx.Done()
				return ctx.Err()
			}).Build()
		defer mockExecute.UnPatch()

		manager := NewSnapshotExportManager(context.Background(), mt, nil)
		manager.Start()
		select {
		case <-started:
		case <-time.After(time.Second):
			require.FailNow(t, "snapshot export worker did not start")
		}
		assert.Equal(t, activeBefore+1, testutil.ToFloat64(metrics.DataCoordSnapshotExportActiveJobs))
		manager.Close()
		assert.Equal(t, activeBefore, testutil.ToFloat64(metrics.DataCoordSnapshotExportActiveJobs))

		observeSnapshotExportTerminal(&datapb.ExportSnapshotJob{
			State:     datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted,
			StartTime: 100,
			EndTime:   200,
		})
		observeSnapshotExportTerminal(&datapb.ExportSnapshotJob{
			State:     datapb.ExportSnapshotJobState_ExportSnapshotJobFailed,
			StartTime: 100,
			EndTime:   200,
		})
		assert.Equal(t, completedBefore+1, testutil.ToFloat64(completedCounter))
		assert.Equal(t, failedBefore+1, testutil.ToFloat64(failedCounter))
	})

	t.Run("worker span derives from lifecycle context", func(t *testing.T) {
		exporter := tracetest.NewInMemoryExporter()
		provider := sdktrace.NewTracerProvider(
			sdktrace.WithSyncer(exporter),
			sdktrace.WithSampler(sdktrace.AlwaysSample()),
		)
		previousProvider := otel.GetTracerProvider()
		otel.SetTracerProvider(provider)
		defer func() {
			otel.SetTracerProvider(previousProvider)
			require.NoError(t, provider.Shutdown(context.Background()))
		}()

		lifecycleCtx, lifecycleSpan := otel.Tracer("snapshot-export-test").Start(
			context.Background(),
			"snapshot-export-lifecycle",
		)
		parentSpanID := lifecycleSpan.SpanContext().SpanID()
		job := &datapb.ExportSnapshotJob{
			JobId: 9002,
			State: datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted,
		}
		mt, err := NewSnapshotExportMeta(lifecycleCtx, newSnapshotExportCatalogFake(job))
		require.NoError(t, err)
		manager := NewSnapshotExportManager(lifecycleCtx, mt, nil)
		manager.wg.Add(1)
		manager.runJob(manager.ctx, job.GetJobId())
		lifecycleSpan.End()

		var workerSpan tracetest.SpanStub
		for _, span := range exporter.GetSpans() {
			if span.Name == "DataCoord-ExportSnapshotJob" {
				workerSpan = span
				break
			}
		}
		require.Equal(t, "DataCoord-ExportSnapshotJob", workerSpan.Name)
		assert.Equal(t, parentSpanID, workerSpan.Parent.SpanID())
		var observedJobID int64
		for _, attr := range workerSpan.Attributes {
			if string(attr.Key) == "jobID" {
				observedJobID = attr.Value.AsInt64()
			}
		}
		assert.Equal(t, job.GetJobId(), observedJobID)
	})

	t.Run("failure log uses context and redacts reason", func(t *testing.T) {
		logs := mlog.CaptureGlobalLogs(t, &mlog.Config{
			Level:             "warn",
			Format:            "text",
			DisableCaller:     true,
			DisableTimestamp:  true,
			DisableStacktrace: true,
		})

		const secret = "SNAPSHOT_EXPORT_SECRET"
		externalSpec := `{"extfs":{"access_key_value":"` + secret + `"}}`
		job := &datapb.ExportSnapshotJob{
			JobId:        9003,
			State:        datapb.ExportSnapshotJobState_ExportSnapshotJobPending,
			ExternalSpec: externalSpec,
		}
		mt, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(job))
		require.NoError(t, err)
		manager := NewSnapshotExportManager(context.Background(), mt, nil)
		reason := sanitizeSnapshotExportReason(errors.New("copy failed with "+secret), externalSpec)

		require.True(t, manager.failJob(job.GetJobId(), reason))
		output := logs.String()
		assert.Contains(t, output, "snapshot export job failed")
		assert.Contains(t, output, "<redacted>")
		assert.NotContains(t, output, secret)
		assert.NotContains(t, output, externalSpec)
		assert.NotContains(t, output, "_ctx_nil")
	})
}

func TestSanitizeSnapshotExportReason(t *testing.T) {
	secret := "SUPERSECRET"
	sas := "sv=2024-08-04&sig=SECRETSAS&sp=r"
	externalSpec := `{"extfs":{"access_key_id":"AKIAEXAMPLE","access_key_value":"` + secret + `","source_sas_token":"` + sas + `"}}`
	err := errors.New("copy failed for AKIAEXAMPLE using " + secret +
		" from https://src.blob.core.windows.net/c/o?" + sas + strings.Repeat("x", snapshotExportFailureReasonLimit))

	reason := sanitizeSnapshotExportReason(err, externalSpec)

	assert.NotContains(t, reason, "AKIAEXAMPLE")
	assert.NotContains(t, reason, secret)
	assert.NotContains(t, reason, "SECRETSAS")
	assert.LessOrEqual(t, len(reason), snapshotExportFailureReasonLimit)

	truncated := sanitizeSnapshotExportReason(
		errors.New(strings.Repeat("x", snapshotExportFailureReasonLimit+1)),
		"",
	)
	assert.Len(t, truncated, snapshotExportFailureReasonLimit)
}

func TestSnapshotExportManager_SubmitFailurePaths(t *testing.T) {
	t.Run("missing target path", func(t *testing.T) {
		manager := NewSnapshotExportManager(context.Background(), nil, nil)
		jobID, err := manager.Submit(context.Background(), 100, "snapshot-1", "default", "collection-1", "", "")
		require.Error(t, err)
		assert.Zero(t, jobID)
	})

	t.Run("storage validation fails", func(t *testing.T) {
		expected := errors.New("invalid target")
		mockValidate := mockey.Mock(snapshotstorage.ValidateForeignStorageRequest).Return(expected).Build()
		defer mockValidate.UnPatch()
		manager := NewSnapshotExportManager(context.Background(), nil, nil)
		jobID, err := manager.Submit(context.Background(), 100, "snapshot-1", "default", "collection-1", "target", "")
		require.ErrorIs(t, err, expected)
		assert.Zero(t, jobID)
	})

	t.Run("snapshot lookup fails", func(t *testing.T) {
		expected := errors.New("snapshot missing")
		mockValidate := mockey.Mock(snapshotstorage.ValidateForeignStorageRequest).Return(nil).Build()
		defer mockValidate.UnPatch()
		mockGetSnapshot := mockey.Mock((*SnapshotMeta).GetSnapshot).Return((*datapb.SnapshotInfo)(nil), expected).Build()
		defer mockGetSnapshot.UnPatch()
		manager := NewSnapshotExportManager(context.Background(), nil, &Manager{snapshotMeta: &SnapshotMeta{}})
		jobID, err := manager.Submit(context.Background(), 100, "snapshot-1", "default", "collection-1", "target", "")
		require.ErrorIs(t, err, expected)
		assert.Zero(t, jobID)
	})

	t.Run("job allocation fails", func(t *testing.T) {
		expected := errors.New("allocator unavailable")
		mockValidate := mockey.Mock(snapshotstorage.ValidateForeignStorageRequest).Return(nil).Build()
		defer mockValidate.UnPatch()
		mockGetSnapshot := mockey.Mock((*SnapshotMeta).GetSnapshot).Return(&datapb.SnapshotInfo{Id: 1}, nil).Build()
		defer mockGetSnapshot.UnPatch()
		allocatorTarget := &restoreAllocatorTarget{}
		mockAlloc := mockey.Mock((*restoreAllocatorTarget).AllocID).Return(typeutil.UniqueID(0), expected).Build()
		defer mockAlloc.UnPatch()
		manager := NewSnapshotExportManager(context.Background(), nil, &Manager{
			snapshotMeta: &SnapshotMeta{},
			Allocator:    allocatorTarget,
		})
		jobID, err := manager.Submit(context.Background(), 100, "snapshot-1", "default", "collection-1", "target", "")
		require.ErrorIs(t, err, expected)
		assert.Zero(t, jobID)
	})

	t.Run("source pin fails", func(t *testing.T) {
		expected := errors.New("pin unavailable")
		mockValidate := mockey.Mock(snapshotstorage.ValidateForeignStorageRequest).Return(nil).Build()
		defer mockValidate.UnPatch()
		mockGetSnapshot := mockey.Mock((*SnapshotMeta).GetSnapshot).Return(&datapb.SnapshotInfo{Id: 1}, nil).Build()
		defer mockGetSnapshot.UnPatch()
		allocatorTarget := &restoreAllocatorTarget{}
		mockAlloc := mockey.Mock((*restoreAllocatorTarget).AllocID).Return(typeutil.UniqueID(9001), nil).Build()
		defer mockAlloc.UnPatch()
		mockPin := mockey.Mock((*SnapshotMeta).PinSnapshot).Return(int64(0), 0, expected).Build()
		defer mockPin.UnPatch()
		manager := NewSnapshotExportManager(context.Background(), nil, &Manager{
			snapshotMeta: &SnapshotMeta{},
			Allocator:    allocatorTarget,
		})
		jobID, err := manager.Submit(context.Background(), 100, "snapshot-1", "default", "collection-1", "target", "")
		require.ErrorIs(t, err, expected)
		assert.Zero(t, jobID)
	})

	t.Run("persistence failure reports cleanup failure", func(t *testing.T) {
		mockValidate := mockey.Mock(snapshotstorage.ValidateForeignStorageRequest).Return(nil).Build()
		defer mockValidate.UnPatch()
		mockGetSnapshot := mockey.Mock((*SnapshotMeta).GetSnapshot).Return(&datapb.SnapshotInfo{Id: 1}, nil).Build()
		defer mockGetSnapshot.UnPatch()
		allocatorTarget := &restoreAllocatorTarget{}
		mockAlloc := mockey.Mock((*restoreAllocatorTarget).AllocID).Return(typeutil.UniqueID(9001), nil).Build()
		defer mockAlloc.UnPatch()
		mockPin := mockey.Mock((*SnapshotMeta).PinSnapshot).Return(int64(7001), 1, nil).Build()
		defer mockPin.UnPatch()
		cleanupErr := errors.New("unpin unavailable")
		mockUnpin := mockey.Mock((*SnapshotMeta).UnpinSnapshot).Return(int64(0), "", 0, cleanupErr).Build()
		defer mockUnpin.UnPatch()
		catalog := newSnapshotExportCatalogFake()
		catalog.saveErr = errors.New("catalog unavailable")
		mt, err := NewSnapshotExportMeta(context.Background(), catalog)
		require.NoError(t, err)
		manager := NewSnapshotExportManager(context.Background(), mt, &Manager{
			snapshotMeta: &SnapshotMeta{},
			Allocator:    allocatorTarget,
		})
		jobID, err := manager.Submit(context.Background(), 100, "snapshot-1", "default", "collection-1", "target", "")
		require.Error(t, err)
		assert.Zero(t, jobID)
	})

	t.Run("export deadline extends source pin ttl", func(t *testing.T) {
		restoreTTLKey := Params.DataCoordCfg.SnapshotRestorePinTTLSeconds.Key
		timeoutKey := Params.DataCoordCfg.SnapshotExportJobTimeout.Key
		Params.Save(restoreTTLKey, "300")
		defer Params.Reset(restoreTTLKey)
		Params.Save(timeoutKey, "2")
		defer Params.Reset(timeoutKey)
		mockValidate := mockey.Mock(snapshotstorage.ValidateForeignStorageRequest).Return(nil).Build()
		defer mockValidate.UnPatch()
		mockGetSnapshot := mockey.Mock((*SnapshotMeta).GetSnapshot).Return(&datapb.SnapshotInfo{Id: 1}, nil).Build()
		defer mockGetSnapshot.UnPatch()
		allocatorTarget := &restoreAllocatorTarget{}
		mockAlloc := mockey.Mock((*restoreAllocatorTarget).AllocID).Return(typeutil.UniqueID(9001), nil).Build()
		defer mockAlloc.UnPatch()
		var pinTTL int64
		mockPin := mockey.Mock((*SnapshotMeta).PinSnapshot).To(
			func(_ *SnapshotMeta, _ context.Context, _ int64, _ string, ttl int64) (int64, int, error) {
				pinTTL = ttl
				return 7001, 1, nil
			}).Build()
		defer mockPin.UnPatch()
		mt, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake())
		require.NoError(t, err)
		manager := NewSnapshotExportManager(context.Background(), mt, &Manager{
			snapshotMeta: &SnapshotMeta{},
			Allocator:    allocatorTarget,
		})
		jobID, err := manager.Submit(context.Background(), 100, "snapshot-1", "default", "collection-1", "target", "")
		require.NoError(t, err)
		assert.Equal(t, int64(9001), jobID)
		assert.Equal(t, int64(302), pinTTL)
	})
}

func TestSnapshotExportManager_GetJobInfoVariants(t *testing.T) {
	completed := &datapb.ExportSnapshotJob{
		JobId:               9001,
		State:               datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted,
		StartTime:           200,
		EndTime:             100,
		SnapshotMetadataUri: "s3://bucket/root/snapshots/100/metadata/1.json",
	}
	failed := &datapb.ExportSnapshotJob{
		JobId:               9002,
		State:               datapb.ExportSnapshotJobState_ExportSnapshotJobFailed,
		StartTime:           uint64(time.Now().Add(-time.Second).UnixMilli()),
		SnapshotMetadataUri: "must-not-be-visible",
	}
	mt, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(completed, failed))
	require.NoError(t, err)
	manager := NewSnapshotExportManager(context.Background(), mt, nil)

	completedInfo, err := manager.GetJobInfo(completed.GetJobId())
	require.NoError(t, err)
	assert.Zero(t, completedInfo.GetTimeCost())
	assert.Equal(t, completed.GetSnapshotMetadataUri(), completedInfo.GetSnapshotMetadataUri())

	failedInfo, err := manager.GetJobInfo(failed.GetJobId())
	require.NoError(t, err)
	assert.GreaterOrEqual(t, failedInfo.GetTimeCost(), uint64(1000))
	assert.Empty(t, failedInfo.GetSnapshotMetadataUri())

	_, err = manager.GetJobInfo(9999)
	require.Error(t, err)
}

func TestSnapshotExportManager_RunJobFailurePaths(t *testing.T) {
	t.Run("execution failure becomes sanitized terminal job", func(t *testing.T) {
		job := &datapb.ExportSnapshotJob{
			JobId:        9001,
			ExternalSpec: `{"extfs":{"access_key_value":"SECRET"}}`,
			State:        datapb.ExportSnapshotJobState_ExportSnapshotJobPending,
			DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli()),
		}
		mt, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(job))
		require.NoError(t, err)
		mockExecute := mockey.Mock((*SnapshotExportManager).executeJob).Return(errors.New("copy failed with SECRET")).Build()
		defer mockExecute.UnPatch()
		manager := NewSnapshotExportManager(context.Background(), mt, nil)
		manager.wg.Add(1)
		manager.runJob(context.Background(), job.GetJobId())

		failed, ok := mt.GetJob(job.GetJobId())
		require.True(t, ok)
		assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobFailed, failed.GetState())
		assert.NotContains(t, failed.GetReason(), "SECRET")
		assert.Empty(t, failed.GetExternalSpec())
	})

	t.Run("transition persistence failure leaves job pending", func(t *testing.T) {
		job := &datapb.ExportSnapshotJob{
			JobId:        9001,
			State:        datapb.ExportSnapshotJobState_ExportSnapshotJobPending,
			DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli()),
		}
		catalog := newSnapshotExportCatalogFake(job)
		mt, err := NewSnapshotExportMeta(context.Background(), catalog)
		require.NoError(t, err)
		catalog.saveErr = errors.New("catalog unavailable")
		manager := NewSnapshotExportManager(context.Background(), mt, nil)
		manager.wg.Add(1)
		manager.runJob(context.Background(), job.GetJobId())

		pending, ok := mt.GetJob(job.GetJobId())
		require.True(t, ok)
		assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobPending, pending.GetState())
	})

	t.Run("terminal job is not executed again", func(t *testing.T) {
		job := &datapb.ExportSnapshotJob{JobId: 9001, State: datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted}
		mt, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(job))
		require.NoError(t, err)
		manager := NewSnapshotExportManager(context.Background(), mt, nil)
		manager.wg.Add(1)
		manager.runJob(context.Background(), job.GetJobId())
	})

	t.Run("canceled worker does not mutate pending job", func(t *testing.T) {
		job := &datapb.ExportSnapshotJob{JobId: 9001, State: datapb.ExportSnapshotJobState_ExportSnapshotJobPending}
		mt, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(job))
		require.NoError(t, err)
		manager := NewSnapshotExportManager(context.Background(), mt, nil)
		workerCtx, cancel := context.WithCancel(context.Background())
		cancel()
		manager.wg.Add(1)
		manager.runJob(workerCtx, job.GetJobId())
		pending, ok := mt.GetJob(job.GetJobId())
		require.True(t, ok)
		assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobPending, pending.GetState())
	})
}

func TestSnapshotExportManager_HelperBranches(t *testing.T) {
	assert.Equal(t, int32(5), snapshotExportCopyProgress(0, 0))
	assert.Equal(t, int32(95), snapshotExportCopyProgress(2, 1))

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	assert.ErrorIs(t, snapshotExportAdvanceError(canceledCtx, &datapb.ExportSnapshotJob{}), context.Canceled)
	assert.ErrorIs(t, ensureSnapshotExportCanAdvance(context.Background(), &datapb.ExportSnapshotJob{}), errSnapshotExportJobStopped)
	assert.ErrorIs(t, ensureSnapshotExportCanPublish(context.Background(), &datapb.ExportSnapshotJob{}), errSnapshotExportJobStopped)
	assert.NoError(t, ensureSnapshotExportCanPublish(context.Background(), &datapb.ExportSnapshotJob{
		State: datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing,
	}))
	assert.ErrorIs(t, ensureSnapshotExportCanPublish(canceledCtx, &datapb.ExportSnapshotJob{
		State: datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing,
	}), context.Canceled)

	mt, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake())
	require.NoError(t, err)
	manager := NewSnapshotExportManager(context.Background(), mt, nil)
	lockCtx, cancelLock := context.WithCancel(context.Background())
	cancelLock()
	_, err = manager.lockTarget(lockCtx, snapshotExportTarget{bucket: "bucket", root: "root"})
	require.ErrorIs(t, err, context.Canceled)
	assert.Empty(t, manager.targetLocks)

	target := snapshotExportTarget{bucket: "bucket", root: "root"}
	current := &snapshotExportTargetLock{semaphore: make(chan struct{}, 1), refs: 1}
	manager.targetLocks[target] = current
	manager.releaseTargetLockRef(target, &snapshotExportTargetLock{})
	assert.Same(t, current, manager.targetLocks[target])

	noDeadlineCtx, noDeadlineCancel := manager.withJobDeadline(context.Background(), 9999)
	defer noDeadlineCancel()
	_, hasDeadline := noDeadlineCtx.Deadline()
	assert.False(t, hasDeadline)

	assert.Equal(t, "", sanitizeSnapshotExportReason(nil, ""))
	assert.Equal(t, "copy failed: <redacted>", sanitizeSnapshotExportReason(errors.New("copy failed: {"), "{"))
	observeSnapshotExportTerminal(nil)
	observeSnapshotExportTerminal(&datapb.ExportSnapshotJob{State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting})

	timedOut := &datapb.ExportSnapshotJob{DeadlineTime: uint64(time.Now().Add(-time.Second).UnixMilli())}
	assert.Equal(t, "snapshot export job timed out", manager.snapshotExportFailureReason(timedOut, errors.New("other"), ""))
	publishing := &datapb.ExportSnapshotJob{
		State:        datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing,
		DeadlineTime: timedOut.GetDeadlineTime(),
	}
	assert.Equal(t, "other", manager.snapshotExportFailureReason(publishing, errors.New("other"), ""))
}

func TestSnapshotExportManager_ReconcileAndTargetLockBranches(t *testing.T) {
	t.Run("wake triggers reconciliation", func(t *testing.T) {
		mt, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake())
		require.NoError(t, err)
		manager := NewSnapshotExportManager(context.Background(), mt, nil)
		manager.Wake()
		manager.Wake()
		manager.Start()
		manager.Wake()
		time.Sleep(20 * time.Millisecond)
		manager.Close()
	})

	t.Run("terminal jobs are reconciled", func(t *testing.T) {
		job := &datapb.ExportSnapshotJob{
			JobId:        9001,
			State:        datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted,
			ExternalSpec: `{"extfs":{"access_key_value":"SECRET"}}`,
		}
		mt, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(job))
		require.NoError(t, err)
		manager := NewSnapshotExportManager(context.Background(), mt, nil)

		manager.reconcile()

		updated, ok := mt.GetJob(job.GetJobId())
		require.True(t, ok)
		assert.Empty(t, updated.GetExternalSpec())
	})

	t.Run("expired locked job is not scheduled", func(t *testing.T) {
		job := &datapb.ExportSnapshotJob{
			JobId:        9001,
			State:        datapb.ExportSnapshotJobState_ExportSnapshotJobPending,
			DeadlineTime: uint64(time.Now().Add(-time.Second).UnixMilli()),
		}
		mt, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(job))
		require.NoError(t, err)
		manager := NewSnapshotExportManager(context.Background(), mt, nil)
		mt.locks.Lock(job.GetJobId())
		manager.reconcile()
		mt.locks.Unlock(job.GetJobId())
		assert.Empty(t, manager.running)
	})

	t.Run("publishing job remains schedulable after deadline", func(t *testing.T) {
		job := &datapb.ExportSnapshotJob{
			JobId:        9001,
			State:        datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing,
			DeadlineTime: uint64(time.Now().Add(-time.Second).UnixMilli()),
		}
		mt, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(job))
		require.NoError(t, err)
		started := make(chan struct{})
		mockExecute := mockey.Mock((*SnapshotExportManager).executeJob).To(
			func(*SnapshotExportManager, context.Context, int64) error {
				close(started)
				return errSnapshotExportJobPersistence
			}).Build()
		defer mockExecute.UnPatch()
		manager := NewSnapshotExportManager(context.Background(), mt, nil)

		manager.reconcile()
		select {
		case <-started:
		case <-time.After(time.Second):
			require.FailNow(t, "publishing snapshot export job was not scheduled")
		}
		manager.Close()
		current, ok := mt.GetJob(job.GetJobId())
		require.True(t, ok)
		assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing, current.GetState())
	})

	t.Run("waiting target lock observes cancellation", func(t *testing.T) {
		manager := NewSnapshotExportManager(context.Background(), nil, nil)
		target := snapshotExportTarget{bucket: "bucket", root: "root"}
		unlock, err := manager.lockTarget(context.Background(), target)
		require.NoError(t, err)
		ctx, cancel := context.WithCancel(context.Background())
		result := make(chan error, 1)
		go func() {
			_, lockErr := manager.lockTarget(ctx, target)
			result <- lockErr
		}()
		time.Sleep(20 * time.Millisecond)
		cancel()
		require.ErrorIs(t, <-result, context.Canceled)
		unlock()
		assert.Empty(t, manager.targetLocks)
	})
}

func TestSnapshotExportManager_ExecuteJobErrorBranches(t *testing.T) {
	newManager := func(t *testing.T, job *datapb.ExportSnapshotJob) (*SnapshotExportManager, *snapshotExportMeta, *snapshotExportCatalogFake) {
		t.Helper()
		catalog := newSnapshotExportCatalogFake(job)
		mt, err := NewSnapshotExportMeta(context.Background(), catalog)
		require.NoError(t, err)
		manager := NewSnapshotExportManager(context.Background(), mt, &Manager{snapshotMeta: &SnapshotMeta{}})
		return manager, mt, catalog
	}
	newJob := func() *datapb.ExportSnapshotJob {
		return &datapb.ExportSnapshotJob{
			JobId:        9001,
			CollectionId: 100,
			SnapshotName: "snapshot-1",
			TargetS3Path: "s3://bucket/export-root",
			State:        datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting,
			DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli()),
		}
	}
	resolved := &snapshotstorage.ResolvedForeignStorage{ForeignBucket: "bucket"}
	snapshot := &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{Id: 1, CollectionId: 100, Name: "snapshot-1"},
	}
	newPlan := func(items ...snapshotExportPlanItem) *snapshotExportPlan {
		return &snapshotExportPlan{
			version:             snapshotExportPlanVersion,
			fingerprint:         "plan-fingerprint",
			snapshotFingerprint: "snapshot-fingerprint",
			metadataURI:         "s3://bucket/export-root/snapshots/100/metadata/1.json",
			items:               items,
		}
	}

	t.Run("missing job", func(t *testing.T) {
		manager, _, _ := newManager(t, nil)
		err := manager.executeJob(context.Background(), 9001)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "not found")
	})

	t.Run("non-executing job", func(t *testing.T) {
		job := newJob()
		job.State = datapb.ExportSnapshotJobState_ExportSnapshotJobPending
		manager, _, _ := newManager(t, job)
		require.ErrorIs(t, manager.executeJob(context.Background(), job.GetJobId()), errSnapshotExportJobStopped)
	})

	t.Run("storage resolution failure", func(t *testing.T) {
		expected := errors.New("storage unavailable")
		mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).Return((*snapshotstorage.ResolvedForeignStorage)(nil), expected).Build()
		defer mockResolve.UnPatch()
		job := newJob()
		manager, _, _ := newManager(t, job)
		require.ErrorIs(t, manager.executeJob(context.Background(), job.GetJobId()), expected)
	})

	t.Run("snapshot read failure", func(t *testing.T) {
		expected := errors.New("snapshot unavailable")
		mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(resolved, nil).Build()
		defer mockResolve.UnPatch()
		mockRead := mockey.Mock((*Manager).ReadSnapshotData).Return((*snapshotstorage.SnapshotData)(nil), expected).Build()
		defer mockRead.UnPatch()
		job := newJob()
		manager, _, _ := newManager(t, job)
		require.ErrorIs(t, manager.executeJob(context.Background(), job.GetJobId()), expected)
	})

	t.Run("plan build failure", func(t *testing.T) {
		expected := errors.New("plan unavailable")
		mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(resolved, nil).Build()
		defer mockResolve.UnPatch()
		mockRead := mockey.Mock((*Manager).ReadSnapshotData).Return(snapshot, nil).Build()
		defer mockRead.UnPatch()
		mockBuild := mockey.Mock(buildSnapshotExportPlan).Return((*snapshotExportPlan)(nil), expected).Build()
		defer mockBuild.UnPatch()
		job := newJob()
		manager, _, _ := newManager(t, job)
		require.ErrorIs(t, manager.executeJob(context.Background(), job.GetJobId()), expected)
	})

	t.Run("copy cursor conflict", func(t *testing.T) {
		mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(resolved, nil).Build()
		defer mockResolve.UnPatch()
		mockRead := mockey.Mock((*Manager).ReadSnapshotData).Return(snapshot, nil).Build()
		defer mockRead.UnPatch()
		plan := newPlan(snapshotExportPlanItem{sourcePath: "source", destinationPath: "target"})
		mockBuild := mockey.Mock(buildSnapshotExportPlan).Return(plan, nil).Build()
		defer mockBuild.UnPatch()
		job := newJob()
		manager, mt, _ := newManager(t, job)
		mockCopy := mockey.Mock(copySnapshotExportPlan).To(
			func(context.Context, storage.CrossBucketCopier, string, string, []snapshotExportPlanItem, int) error {
				_, _, err := mt.UpdateJob(context.Background(), job.GetJobId(), func(latest *datapb.ExportSnapshotJob) (bool, error) {
					latest.CopyCursor = 1
					latest.CopiedFiles = 1
					return false, nil
				})
				return err
			}).Build()
		defer mockCopy.UnPatch()

		err := manager.executeJob(context.Background(), job.GetJobId())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "copy cursor changed")
	})

	t.Run("terminal transition blocks checkpoint", func(t *testing.T) {
		mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(resolved, nil).Build()
		defer mockResolve.UnPatch()
		mockRead := mockey.Mock((*Manager).ReadSnapshotData).Return(snapshot, nil).Build()
		defer mockRead.UnPatch()
		plan := newPlan(snapshotExportPlanItem{sourcePath: "source", destinationPath: "target"})
		mockBuild := mockey.Mock(buildSnapshotExportPlan).Return(plan, nil).Build()
		defer mockBuild.UnPatch()
		job := newJob()
		manager, mt, _ := newManager(t, job)
		mockCopy := mockey.Mock(copySnapshotExportPlan).To(
			func(context.Context, storage.CrossBucketCopier, string, string, []snapshotExportPlanItem, int) error {
				_, _, err := mt.UpdateJob(context.Background(), job.GetJobId(), func(latest *datapb.ExportSnapshotJob) (bool, error) {
					latest.State = datapb.ExportSnapshotJobState_ExportSnapshotJobFailed
					return false, nil
				})
				return err
			}).Build()
		defer mockCopy.UnPatch()

		require.ErrorIs(t, manager.executeJob(context.Background(), job.GetJobId()), errSnapshotExportJobStopped)
	})

	t.Run("finalization progress persistence failure", func(t *testing.T) {
		mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(resolved, nil).Build()
		defer mockResolve.UnPatch()
		mockRead := mockey.Mock((*Manager).ReadSnapshotData).Return(snapshot, nil).Build()
		defer mockRead.UnPatch()
		mockBuild := mockey.Mock(buildSnapshotExportPlan).Return(newPlan(), nil).Build()
		defer mockBuild.UnPatch()
		mockPrepare := mockey.Mock(prepareSnapshotExportPlanWithSize).Return(int64(128), nil).Build()
		defer mockPrepare.UnPatch()
		job := newJob()
		manager, _, catalog := newManager(t, job)
		expected := errors.New("catalog unavailable")
		catalog.beforeSave = func(saved *datapb.ExportSnapshotJob) {
			if saved.GetPlanFingerprint() != "" && saved.GetProgress() == 5 {
				catalog.mu.Lock()
				catalog.saveErr = expected
				catalog.mu.Unlock()
			}
		}

		err := manager.executeJob(context.Background(), job.GetJobId())
		require.Error(t, err)
		require.ErrorIs(t, err, errSnapshotExportJobPersistence)
	})

	t.Run("metadata URI change blocks completion", func(t *testing.T) {
		mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(resolved, nil).Build()
		defer mockResolve.UnPatch()
		mockRead := mockey.Mock((*Manager).ReadSnapshotData).Return(snapshot, nil).Build()
		defer mockRead.UnPatch()
		plan := newPlan()
		mockBuild := mockey.Mock(buildSnapshotExportPlan).Return(plan, nil).Build()
		defer mockBuild.UnPatch()
		job := newJob()
		manager, mt, _ := newManager(t, job)
		mockPrepare := mockey.Mock(prepareSnapshotExportPlanWithSize).Return(int64(128), nil).Build()
		defer mockPrepare.UnPatch()
		mockCommit := mockey.Mock(commitSnapshotExportMetadata).To(
			func(context.Context, storage.ChunkManager, string, string) error {
				_, _, err := mt.UpdateJob(context.Background(), job.GetJobId(), func(latest *datapb.ExportSnapshotJob) (bool, error) {
					latest.SnapshotMetadataUri = "other-metadata"
					return false, nil
				})
				return err
			}).Build()
		defer mockCommit.UnPatch()

		err := manager.executeJob(context.Background(), job.GetJobId())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "metadata URI changed")
	})

	t.Run("terminal transition blocks metadata publication", func(t *testing.T) {
		mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(resolved, nil).Build()
		defer mockResolve.UnPatch()
		mockRead := mockey.Mock((*Manager).ReadSnapshotData).Return(snapshot, nil).Build()
		defer mockRead.UnPatch()
		job := newJob()
		manager, mt, _ := newManager(t, job)
		mockBuild := mockey.Mock(buildSnapshotExportPlan).To(
			func(
				context.Context,
				storage.ChunkManager,
				storage.ChunkManager,
				string,
				string,
				*snapshotstorage.SnapshotData,
				string,
				*indexpb.StorageConfig,
			) (*snapshotExportPlan, error) {
				_, _, err := mt.UpdateJob(context.Background(), job.GetJobId(), func(latest *datapb.ExportSnapshotJob) (bool, error) {
					latest.State = datapb.ExportSnapshotJobState_ExportSnapshotJobFailed
					return false, nil
				})
				return newPlan(), err
			}).Build()
		defer mockBuild.UnPatch()
		prepareCalls := 0
		mockPrepare := mockey.Mock(prepareSnapshotExportPlanWithSize).To(
			func(context.Context, storage.ChunkManager, *snapshotstorage.SnapshotData, *snapshotExportPlan) (int64, error) {
				prepareCalls++
				return 0, nil
			}).Build()
		defer mockPrepare.UnPatch()

		require.ErrorIs(t, manager.executeJob(context.Background(), job.GetJobId()), errSnapshotExportJobStopped)
		assert.Zero(t, prepareCalls)
	})
}

func TestSnapshotExportManager_PersistenceAndCleanupBranches(t *testing.T) {
	t.Run("persist plan rejects stopped and invalid checkpoint jobs", func(t *testing.T) {
		plan := &snapshotExportPlan{
			version:             snapshotExportPlanVersion,
			fingerprint:         "plan",
			snapshotFingerprint: "snapshot",
			items:               []snapshotExportPlanItem{{sourcePath: "source", destinationPath: "target"}},
		}
		stopped := &datapb.ExportSnapshotJob{JobId: 9001, State: datapb.ExportSnapshotJobState_ExportSnapshotJobFailed}
		mt, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(stopped))
		require.NoError(t, err)
		manager := NewSnapshotExportManager(context.Background(), mt, nil)
		_, err = manager.persistOrValidatePlan(context.Background(), stopped.GetJobId(), plan)
		require.ErrorIs(t, err, errSnapshotExportJobStopped)

		invalid := &datapb.ExportSnapshotJob{
			JobId:               9002,
			State:               datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting,
			PlanVersion:         plan.version,
			PlanFingerprint:     plan.fingerprint,
			SnapshotFingerprint: plan.snapshotFingerprint,
			TotalFiles:          1,
			CopyCursor:          2,
			CopiedFiles:         2,
		}
		mt, err = NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(invalid))
		require.NoError(t, err)
		manager = NewSnapshotExportManager(context.Background(), mt, nil)
		_, err = manager.persistOrValidatePlan(context.Background(), invalid.GetJobId(), plan)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "checkpoint is invalid")

		publishing := &datapb.ExportSnapshotJob{
			JobId:               9003,
			State:               datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing,
			TargetS3Path:        "target",
			TotalFiles:          1,
			CopyCursor:          1,
			CopiedFiles:         1,
			SnapshotMetadataUri: "target/snapshots/100/metadata/1.json",
			TotalBytes:          128,
		}
		mt, err = NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(publishing))
		require.NoError(t, err)
		manager = NewSnapshotExportManager(context.Background(), mt, nil)
		_, err = manager.persistOrValidatePlan(context.Background(), publishing.GetJobId(), plan)
		require.ErrorIs(t, err, errSnapshotExportJobStopped)
		require.NoError(t, validateSnapshotExportPublishingJob(context.Background(), publishing))

		incomplete := proto.Clone(publishing).(*datapb.ExportSnapshotJob)
		incomplete.CopyCursor = 0
		incomplete.CopiedFiles = 0
		require.ErrorContains(t, validateSnapshotExportPublishingJob(context.Background(), incomplete), "incomplete copy plan")

		missingPaths := proto.Clone(publishing).(*datapb.ExportSnapshotJob)
		missingPaths.SnapshotMetadataUri = ""
		require.ErrorContains(t, validateSnapshotExportPublishingJob(context.Background(), missingPaths), "missing its target paths")

		missingSize := proto.Clone(publishing).(*datapb.ExportSnapshotJob)
		missingSize.TotalBytes = 0
		require.ErrorContains(t, validateSnapshotExportPublishingJob(context.Background(), missingSize), "no prepared bundle size")
	})

	t.Run("failure update handles terminal lock and persistence cases", func(t *testing.T) {
		terminal := &datapb.ExportSnapshotJob{JobId: 9001, State: datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted}
		mt, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(terminal))
		require.NoError(t, err)
		manager := NewSnapshotExportManager(context.Background(), mt, nil)
		assert.False(t, manager.failJob(terminal.GetJobId(), "ignored"))

		pending := &datapb.ExportSnapshotJob{JobId: 9002, State: datapb.ExportSnapshotJobState_ExportSnapshotJobPending}
		mt, err = NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(pending))
		require.NoError(t, err)
		manager = NewSnapshotExportManager(context.Background(), mt, nil)
		mt.locks.Lock(pending.GetJobId())
		assert.False(t, manager.tryFailJob(pending.GetJobId(), "busy"))
		mt.locks.Unlock(pending.GetJobId())

		publishing := &datapb.ExportSnapshotJob{
			JobId: 9003,
			State: datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing,
		}
		mt, err = NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(publishing))
		require.NoError(t, err)
		manager = NewSnapshotExportManager(context.Background(), mt, nil)
		assert.False(t, manager.tryFailJob(publishing.GetJobId(), "snapshot export job timed out"))
		current, ok := mt.GetJob(publishing.GetJobId())
		require.True(t, ok)
		assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing, current.GetState())

		catalog := newSnapshotExportCatalogFake(pending)
		catalog.saveErr = errors.New("catalog unavailable")
		mt, err = NewSnapshotExportMeta(context.Background(), catalog)
		require.NoError(t, err)
		manager = NewSnapshotExportManager(context.Background(), mt, nil)
		assert.False(t, manager.failJob(pending.GetJobId(), "failed"))
	})

	t.Run("terminal cleanup clears credentials and handles stale state", func(t *testing.T) {
		job := &datapb.ExportSnapshotJob{
			JobId:        9001,
			State:        datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted,
			ExternalSpec: `{"extfs":{"access_key_value":"SECRET"}}`,
		}
		mt, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(job))
		require.NoError(t, err)
		manager := NewSnapshotExportManager(context.Background(), mt, nil)
		manager.cleanupTerminalJob(job, uint64(time.Now().UnixMilli()))
		updated, ok := mt.GetJob(job.GetJobId())
		require.True(t, ok)
		assert.Empty(t, updated.GetExternalSpec())

		stale := proto.Clone(job).(*datapb.ExportSnapshotJob)
		manager.cleanupTerminalJob(stale, uint64(time.Now().UnixMilli()))

		failingJob := proto.Clone(job).(*datapb.ExportSnapshotJob)
		failingJob.JobId = 9002
		catalog := newSnapshotExportCatalogFake(failingJob)
		catalog.saveErr = errors.New("catalog unavailable")
		mt, err = NewSnapshotExportMeta(context.Background(), catalog)
		require.NoError(t, err)
		manager = NewSnapshotExportManager(context.Background(), mt, nil)
		manager.cleanupTerminalJob(failingJob, uint64(time.Now().UnixMilli()))
		updated, ok = mt.GetJob(failingJob.GetJobId())
		require.True(t, ok)
		assert.NotEmpty(t, updated.GetExternalSpec())
	})

	t.Run("terminal cleanup handles stale and failed pin persistence", func(t *testing.T) {
		mockUnpin := mockey.Mock((*SnapshotMeta).UnpinSnapshot).Return(int64(100), "snapshot-1", 0, nil).Build()
		defer mockUnpin.UnPatch()
		current := &datapb.ExportSnapshotJob{JobId: 9001, State: datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted}
		mt, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(current))
		require.NoError(t, err)
		manager := NewSnapshotExportManager(context.Background(), mt, &Manager{snapshotMeta: &SnapshotMeta{}})
		stale := proto.Clone(current).(*datapb.ExportSnapshotJob)
		stale.PinId = 7001
		manager.cleanupTerminalJob(stale, uint64(time.Now().UnixMilli()))

		pinned := &datapb.ExportSnapshotJob{JobId: 9002, State: datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted, PinId: 7002}
		catalog := newSnapshotExportCatalogFake(pinned)
		catalog.saveErr = errors.New("catalog unavailable")
		mt, err = NewSnapshotExportMeta(context.Background(), catalog)
		require.NoError(t, err)
		manager = NewSnapshotExportManager(context.Background(), mt, &Manager{snapshotMeta: &SnapshotMeta{}})
		manager.cleanupTerminalJob(pinned, uint64(time.Now().UnixMilli()))
		updated, ok := mt.GetJob(pinned.GetJobId())
		require.True(t, ok)
		assert.Equal(t, int64(7002), updated.GetPinId())
	})

	t.Run("terminal retention keeps recent jobs and preserves drop failures", func(t *testing.T) {
		now := uint64(time.Now().UnixMilli())
		recent := &datapb.ExportSnapshotJob{
			JobId:   9001,
			State:   datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted,
			EndTime: now,
		}
		mt, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(recent))
		require.NoError(t, err)
		manager := NewSnapshotExportManager(context.Background(), mt, nil)
		manager.cleanupTerminalJob(recent, now)
		_, ok := mt.GetJob(recent.GetJobId())
		assert.True(t, ok)

		expired := &datapb.ExportSnapshotJob{
			JobId:   9002,
			State:   datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted,
			EndTime: 1,
		}
		catalog := newSnapshotExportCatalogFake(expired)
		catalog.dropErr = errors.New("catalog unavailable")
		mt, err = NewSnapshotExportMeta(context.Background(), catalog)
		require.NoError(t, err)
		manager = NewSnapshotExportManager(context.Background(), mt, nil)
		manager.cleanupTerminalJob(expired, now)
		_, ok = mt.GetJob(expired.GetJobId())
		assert.True(t, ok)
	})
}

func TestSnapshotManager_RestoreExternalData_PermanentReadErrorCreatesFailedJob(t *testing.T) {
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(&snapshotstorage.ResolvedForeignStorage{
		ForeignCM:            cm,
		ForeignStorageConfig: &indexpb.StorageConfig{},
	}, nil).Build()
	defer mockResolve.UnPatch()
	copyMeta := &copysegment.Meta{}
	mockGetJob := mockey.Mock((*copysegment.Meta).GetJob).Return(nil).Build()
	defer mockGetJob.UnPatch()
	var persisted copysegment.CopySegmentJob
	mockAddJob := mockey.Mock((*copysegment.Meta).AddJob).To(
		func(_ *copysegment.Meta, _ context.Context, job copysegment.CopySegmentJob) error {
			persisted = job
			return nil
		}).Build()
	defer mockAddJob.UnPatch()

	sm := &Manager{snapshotMeta: &SnapshotMeta{}, copySegmentMeta: copyMeta}
	jobID, err := sm.RestoreExternalData(
		context.Background(),
		100,
		"snapshot-1",
		"s3://foreign-bucket/root/snapshots/100/metadata/1.json",
		200,
		300,
		"",
		"",
	)

	require.NoError(t, err)
	assert.Equal(t, int64(300), jobID)
	require.NotNil(t, persisted)
	assert.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, persisted.GetState())
	assert.Equal(t, int64(200), persisted.GetCollectionId())
	assert.Equal(t, "snapshot-1", persisted.GetSnapshotName())
	assert.Contains(t, persisted.GetReason(), "key not found")
	assert.Contains(t, persisted.GetReason(), "root/snapshots/100/metadata/1.json")
	assert.Greater(t, persisted.GetCleanupTs(), uint64(0))
}

func TestSnapshotManager_RestoreExternalData_TransientReadErrorRemainsRetryable(t *testing.T) {
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(&snapshotstorage.ResolvedForeignStorage{
		ForeignCM:            cm,
		ForeignStorageConfig: &indexpb.StorageConfig{},
	}, nil).Build()
	defer mockResolve.UnPatch()
	readErr := merr.WrapErrIoTooManyRequests("snapshot metadata", errors.New("throttled"))
	mockRead := mockey.Mock((*SnapshotMeta).ReadAndValidateExternalSnapshotDataWithChunkManager).Return(nil, readErr).Build()
	defer mockRead.UnPatch()
	copyMeta := &copysegment.Meta{}
	mockGetJob := mockey.Mock((*copysegment.Meta).GetJob).Return(nil).Build()
	defer mockGetJob.UnPatch()
	addJobCalled := false
	mockAddJob := mockey.Mock((*copysegment.Meta).AddJob).To(
		func(_ *copysegment.Meta, _ context.Context, _ copysegment.CopySegmentJob) error {
			addJobCalled = true
			return nil
		}).Build()
	defer mockAddJob.UnPatch()

	sm := &Manager{snapshotMeta: &SnapshotMeta{}, copySegmentMeta: copyMeta}
	jobID, err := sm.RestoreExternalData(
		context.Background(),
		100,
		"snapshot-1",
		"s3://foreign-bucket/root/snapshots/100/metadata/1.json",
		200,
		300,
		"",
		"",
	)

	require.Error(t, err)
	assert.ErrorIs(t, err, merr.ErrIoTooManyRequests)
	assert.Zero(t, jobID)
	assert.False(t, addJobCalled)
}

func TestSnapshotManager_RestoreExternalData_DataIntegrityCreatesFailedJob(t *testing.T) {
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(&snapshotstorage.ResolvedForeignStorage{
		ForeignCM:            cm,
		ForeignStorageConfig: &indexpb.StorageConfig{},
	}, nil).Build()
	defer mockResolve.UnPatch()
	readErr := merr.WrapErrDataIntegrityMsg("invalid snapshot metadata")
	mockRead := mockey.Mock((*SnapshotMeta).ReadAndValidateExternalSnapshotDataWithChunkManager).Return(nil, readErr).Build()
	defer mockRead.UnPatch()
	copyMeta := &copysegment.Meta{}
	mockGetJob := mockey.Mock((*copysegment.Meta).GetJob).Return(nil).Build()
	defer mockGetJob.UnPatch()
	var persisted copysegment.CopySegmentJob
	mockAddJob := mockey.Mock((*copysegment.Meta).AddJob).To(
		func(_ *copysegment.Meta, _ context.Context, job copysegment.CopySegmentJob) error {
			persisted = job
			return nil
		}).Build()
	defer mockAddJob.UnPatch()

	sm := &Manager{snapshotMeta: &SnapshotMeta{}, copySegmentMeta: copyMeta}
	jobID, err := sm.RestoreExternalData(
		context.Background(),
		100,
		"snapshot-1",
		"s3://foreign-bucket/root/snapshots/100/metadata/1.json",
		200,
		300,
		"",
		"",
	)

	require.NoError(t, err)
	assert.Equal(t, int64(300), jobID)
	require.NotNil(t, persisted)
	assert.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, persisted.GetState())
	assert.Contains(t, persisted.GetReason(), "invalid snapshot metadata")
}

func TestSnapshotManager_RestoreExternalData_FingerprintMismatchCreatesFailedJob(t *testing.T) {
	snapshotData := createTestSnapshotDataForMeta()
	snapshotData.SnapshotInfo.Name = "snapshot-1"
	snapshotData.SnapshotInfo.CollectionId = 100
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(&snapshotstorage.ResolvedForeignStorage{
		ForeignCM:            cm,
		ForeignStorageConfig: &indexpb.StorageConfig{},
	}, nil).Build()
	defer mockResolve.UnPatch()
	mockRead := mockey.Mock((*SnapshotMeta).ReadAndValidateExternalSnapshotDataWithChunkManager).
		Return(snapshotData, nil).Build()
	defer mockRead.UnPatch()
	copyMeta := &copysegment.Meta{}
	mockGetJob := mockey.Mock((*copysegment.Meta).GetJob).Return(nil).Build()
	defer mockGetJob.UnPatch()
	var persisted copysegment.CopySegmentJob
	mockAddJob := mockey.Mock((*copysegment.Meta).AddJob).To(
		func(_ *copysegment.Meta, _ context.Context, job copysegment.CopySegmentJob) error {
			persisted = job
			return nil
		}).Build()
	defer mockAddJob.UnPatch()

	sm := &Manager{snapshotMeta: &SnapshotMeta{}, copySegmentMeta: copyMeta}
	jobID, err := sm.RestoreExternalData(
		context.Background(),
		100,
		"snapshot-1",
		"s3://foreign-bucket/root/snapshots/100/metadata/1.json",
		200,
		300,
		"",
		"preflight-fingerprint",
	)

	require.NoError(t, err)
	assert.Equal(t, int64(300), jobID)
	require.NotNil(t, persisted)
	assert.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, persisted.GetState())
	assert.Contains(t, persisted.GetReason(), "fingerprint mismatch")
}

func TestSnapshotManager_RestoreExternalData_DeterministicMappingErrorsCreateFailedJob(t *testing.T) {
	tests := []struct {
		name             string
		snapshotData     *snapshotstorage.SnapshotData
		targetPartitions map[string]int64
		targetChannels   []meta.RWChannel
		reason           string
	}{
		{
			name: "missing target partition",
			snapshotData: &snapshotstorage.SnapshotData{
				SnapshotInfo: &datapb.SnapshotInfo{Name: "snapshot-1", CollectionId: 100},
				Collection: &datapb.CollectionDescription{
					Partitions:          map[string]int64{"source-partition": 10},
					VirtualChannelNames: []string{"source-channel"},
				},
				Segments: []*datapb.SegmentDescription{{
					SegmentId:   1,
					PartitionId: 10,
					ChannelName: "source-channel",
				}},
			},
			targetPartitions: map[string]int64{"other-partition": 20},
			targetChannels:   []meta.RWChannel{&meta.ChannelMeta{Name: "target-channel"}},
			reason:           "partition mapping failed",
		},
		{
			name: "channel count mismatch",
			snapshotData: &snapshotstorage.SnapshotData{
				SnapshotInfo: &datapb.SnapshotInfo{Name: "snapshot-1", CollectionId: 100},
				Collection: &datapb.CollectionDescription{
					Partitions:          map[string]int64{"source-partition": 10},
					VirtualChannelNames: []string{"source-channel-1", "source-channel-2"},
				},
				Segments: []*datapb.SegmentDescription{{
					SegmentId:   1,
					PartitionId: 10,
					ChannelName: "source-channel-1",
				}},
			},
			targetPartitions: map[string]int64{"source-partition": 20},
			targetChannels:   []meta.RWChannel{&meta.ChannelMeta{Name: "target-channel"}},
			reason:           "channel mapping failed",
		},
		{
			name: "segment channel missing from mapping",
			snapshotData: &snapshotstorage.SnapshotData{
				SnapshotInfo: &datapb.SnapshotInfo{Name: "snapshot-1", CollectionId: 100},
				Collection: &datapb.CollectionDescription{
					Partitions:          map[string]int64{"source-partition": 10},
					VirtualChannelNames: []string{"declared-channel"},
				},
				Segments: []*datapb.SegmentDescription{{
					SegmentId:   1,
					PartitionId: 10,
					ChannelName: "missing-channel",
				}},
			},
			targetPartitions: map[string]int64{"source-partition": 20},
			targetChannels:   []meta.RWChannel{&meta.ChannelMeta{Name: "target-channel"}},
			reason:           "restore job creation failed",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
			mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(&snapshotstorage.ResolvedForeignStorage{
				ForeignCM:            cm,
				ForeignStorageConfig: &indexpb.StorageConfig{},
			}, nil).Build()
			defer mockResolve.UnPatch()
			mockRead := mockey.Mock((*SnapshotMeta).ReadAndValidateExternalSnapshotDataWithChunkManager).
				Return(test.snapshotData, nil).
				Build()
			defer mockRead.UnPatch()

			fakeBroker := &restoreBrokerTarget{}
			target := &meta.CollectionInfo{ID: 200, PartitionIDsByName: test.targetPartitions}
			for _, id := range test.targetPartitions {
				target.Partitions = append(target.Partitions, id)
			}

			alloc := &restoreAllocatorTarget{}
			mockAllocN := mockey.Mock((*restoreAllocatorTarget).AllocN).
				Return(typeutil.UniqueID(1000), typeutil.UniqueID(1001), nil).
				Build()
			defer mockAllocN.UnPatch()

			copyMeta := &copysegment.Meta{}
			mockGetJob := mockey.Mock((*copysegment.Meta).GetJob).Return(nil).Build()
			defer mockGetJob.UnPatch()
			var persisted copysegment.CopySegmentJob
			mockAddJob := mockey.Mock((*copysegment.Meta).AddJob).To(
				func(_ *copysegment.Meta, _ context.Context, job copysegment.CopySegmentJob) error {
					persisted = job
					return nil
				}).Build()
			defer mockAddJob.UnPatch()

			sm := &Manager{
				meta:            meta.NewMetaWithCollections(target),
				snapshotMeta:    &SnapshotMeta{},
				copySegmentMeta: copyMeta,
				Allocator:       alloc,
				Broker:          fakeBroker,
				getChannelsByCollectionID: func(context.Context, int64) ([]meta.RWChannel, error) {
					return test.targetChannels, nil
				},
			}
			jobID, err := sm.RestoreExternalData(
				context.Background(),
				100,
				"snapshot-1",
				"s3://foreign-bucket/root/snapshots/100/metadata/1.json",
				200,
				300,
				"",
				"",
			)

			require.NoError(t, err)
			assert.Equal(t, int64(300), jobID)
			require.NotNil(t, persisted)
			assert.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, persisted.GetState())
			assert.Contains(t, persisted.GetReason(), test.reason)
		})
	}
}

func TestRestoreExternalSnapshot_RejectsUnsupportedExternalSpecBeforeBroadcast(t *testing.T) {
	ctx := context.Background()
	unsupportedSpec := `{"extfs":{"cloud_provider":"aws","role_arn":"arn:aws:iam::1:role/snapshot"}}`
	snapshotURI := "s3://foreign-bucket/root/snapshots/100/metadata/1.json"

	broadcastCalled := false
	sm := &Manager{}
	_, err := sm.RestoreExternalSnapshot(
		ctx,
		snapshotURI,
		"target_collection",
		"target_db",
		unsupportedSpec,
		func(context.Context, string, string) (broadcaster.BroadcastAPI, error) {
			return meta.NewMockBroadcastAPIImpl(), nil
		},
		func(context.Context, int64, string) (broadcaster.BroadcastAPI, error) {
			broadcastCalled = true
			return meta.NewMockBroadcastAPIImpl(), nil
		},
		func(context.Context, string, string) error {
			return nil
		},
		func(context.Context, int64, *snapshotstorage.SnapshotData) error {
			return nil
		},
	)

	require.Error(t, err)
	assert.False(t, broadcastCalled)
}

func TestRestoreExternalSnapshot_RejectsObjectKeyBeforeLock(t *testing.T) {
	ctx := context.Background()
	mockReadExternal := mockey.Mock((*SnapshotMeta).ReadAndValidateExternalSnapshotDataWithChunkManager).
		Return(nil, errors.New("object key reached metadata read")).Build()
	defer mockReadExternal.UnPatch()

	lockCalled := false
	broadcastCalled := false
	sm := &Manager{snapshotMeta: &SnapshotMeta{}}

	_, err := sm.RestoreExternalSnapshot(
		ctx,
		"export-root/snapshots/100/metadata/1.json",
		"target_collection",
		"target_db",
		"",
		func(context.Context, string, string) (broadcaster.BroadcastAPI, error) {
			lockCalled = true
			return meta.NewMockBroadcastAPIImpl(), nil
		},
		func(context.Context, int64, string) (broadcaster.BroadcastAPI, error) {
			broadcastCalled = true
			return meta.NewMockBroadcastAPIImpl(), nil
		},
		func(context.Context, string, string) error {
			return nil
		},
		func(context.Context, int64, *snapshotstorage.SnapshotData) error {
			return nil
		},
	)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "complete URI")
	assert.False(t, lockCalled)
	assert.False(t, broadcastCalled)
}

func TestRestoreExternalSnapshot_BroadcastCarriesExternalSpec(t *testing.T) {
	ctx := context.Background()
	sourceCM := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	foreignSpec := `{"extfs":{"region":"us-west-2"}}`
	snapshotURI := "s3://foreign-bucket/root/snapshots/s1/metadata/1.json"
	snapshotData := createTestSnapshotDataForMeta()
	snapshotData.SnapshotInfo.Name = "snapshot-1"
	snapshotData.SnapshotInfo.CollectionId = 100
	foreignStorageConfig := &indexpb.StorageConfig{
		BucketName: "foreign-bucket",
		RootPath:   "root",
	}

	mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).To(
		func(
			_ context.Context,
			_ *objectstorage.Config,
			direction snapshotstorage.Direction,
			foreignURI string,
			externalSpec string,
		) (*snapshotstorage.ResolvedForeignStorage, error) {
			assert.Equal(t, snapshotstorage.DirectionRestore, direction)
			assert.Equal(t, snapshotURI, foreignURI)
			assert.Equal(t, foreignSpec, externalSpec)
			return &snapshotstorage.ResolvedForeignStorage{
				ForeignBucket:        "foreign-bucket",
				ForeignCM:            sourceCM,
				ForeignStorageConfig: foreignStorageConfig,
			}, nil
		}).Build()
	defer mockResolve.UnPatch()

	mockReadExternal := mockey.Mock((*SnapshotMeta).ReadAndValidateExternalSnapshotDataWithChunkManager).To(
		func(
			_ *SnapshotMeta,
			_ context.Context,
			gotCM storage.ChunkManager,
			gotURI string,
			includeSegments bool,
			gotStorageConfig *indexpb.StorageConfig,
		) (*snapshotstorage.SnapshotData, error) {
			assert.Same(t, sourceCM, gotCM)
			assert.Equal(t, snapshotURI, gotURI)
			assert.True(t, includeSegments)
			assert.Same(t, foreignStorageConfig, gotStorageConfig)
			return snapshotData, nil
		}).Build()
	defer mockReadExternal.UnPatch()

	mockValidateCMEK := mockey.Mock((*Manager).validateCMEKCompatibility).Return(nil).Build()
	defer mockValidateCMEK.UnPatch()
	phase0Lock := meta.NewMockBroadcastAPIImpl()
	mockRestoreCollection := mockey.Mock((*Manager).RestoreCollection).To(
		func(
			_ *Manager,
			_ context.Context,
			_ *snapshotstorage.SnapshotData,
			_, _ string,
		) (int64, error) {
			assert.True(t, phase0Lock.CloseCalled.Load())
			return 200, nil
		}).Build()
	defer mockRestoreCollection.UnPatch()
	mockRestoreIndexes := mockey.Mock((*Manager).RestoreIndexes).Return(nil).Build()
	defer mockRestoreIndexes.UnPatch()
	alloc := &restoreAllocatorTarget{}
	mockAllocID := mockey.Mock((*restoreAllocatorTarget).AllocID).Return(typeutil.UniqueID(77), nil).Build()
	defer mockAllocID.UnPatch()

	capture := &meta.CaptureBroadcastAPI{}
	targetBroker := &restoreBrokerTarget{}
	sm := &Manager{
		meta:         NewRestoreAbsentTargetMeta(),
		snapshotMeta: &SnapshotMeta{},
		Allocator:    alloc,
		Broker:       targetBroker,
	}
	streaming.SetupNoopWALForTest()

	jobID, err := sm.RestoreExternalSnapshot(
		ctx,
		snapshotURI,
		"target_collection",
		"target_db",
		foreignSpec,
		func(context.Context, string, string) (broadcaster.BroadcastAPI, error) {
			return phase0Lock, nil
		},
		func(context.Context, int64, string) (broadcaster.BroadcastAPI, error) {
			return capture, nil
		},
		func(context.Context, string, string) error {
			return nil
		},
		func(context.Context, int64, *snapshotstorage.SnapshotData) error {
			return nil
		},
	)
	require.NoError(t, err)
	assert.Equal(t, int64(77), jobID)
	assert.True(t, phase0Lock.CloseCalled.Load())
	require.NotNil(t, capture.Captured)

	restoreMsg := message.MustAsBroadcastRestoreSnapshotMessageV2(capture.Captured)
	header := restoreMsg.Header()
	assert.Equal(t, "snapshot-1", header.GetSnapshotName())
	assert.Equal(t, int64(200), header.GetCollectionId())
	assert.Equal(t, int64(77), header.GetJobId())
	assert.Equal(t, int64(100), header.GetSourceCollectionId())
	assert.True(t, header.GetExternal())
	assert.Equal(t, snapshotURI, header.GetSnapshotS3Location())
	assert.Equal(t, foreignSpec, header.GetExternalSpec())
	expectedFingerprint, err := snapshotstorage.SnapshotFingerprint(snapshotData)
	require.NoError(t, err)
	assert.Equal(t, expectedFingerprint, header.GetSnapshotFingerprint())
	formattedHeader := protojson.Format(header)
	assert.NotContains(t, formattedHeader, "secret_access_key")
	assert.NotContains(t, formattedHeader, "credential_json")
	assert.NotContains(t, formattedHeader, "sas")
	assert.NotContains(t, formattedHeader, "role_arn")
}

func TestRestoreExternalSnapshot_RejectsExistingTargetUnderNameLock(t *testing.T) {
	ctx := context.Background()
	snapshotURI := "s3://foreign-bucket/root/snapshots/s1/metadata/1.json"
	phase0Lock := meta.NewMockBroadcastAPIImpl()

	mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(
		&snapshotstorage.ResolvedForeignStorage{
			ForeignCM:            storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir())),
			ForeignStorageConfig: &indexpb.StorageConfig{BucketName: "foreign-bucket", RootPath: "root"},
		},
		nil,
	).Build()
	defer mockResolve.UnPatch()

	targetBroker := &restoreBrokerTarget{}
	mockLookupTarget := mockey.Mock((*meta.Meta).GetCollectionByName).To(
		func(_ *meta.Meta, dbName, collectionName string) *meta.CollectionInfo {
			assert.Equal(t, "target_db", dbName)
			assert.Equal(t, "target_collection", collectionName)
			assert.False(t, phase0Lock.CloseCalled.Load())
			return &meta.CollectionInfo{ID: 200}
		}).Build()
	defer mockLookupTarget.UnPatch()

	readCalled := false
	mockReadExternal := mockey.Mock((*SnapshotMeta).ReadAndValidateExternalSnapshotDataWithChunkManager).To(
		func(
			_ *SnapshotMeta,
			_ context.Context,
			_ storage.ChunkManager,
			_ string,
			_ bool,
			_ *indexpb.StorageConfig,
		) (*snapshotstorage.SnapshotData, error) {
			readCalled = true
			return nil, merr.WrapErrDataIntegrityMsg("external metadata should not be read")
		}).Build()
	defer mockReadExternal.UnPatch()

	sm := &Manager{
		meta:         NewRestoreAbsentTargetMeta(),
		snapshotMeta: &SnapshotMeta{},
		Broker:       targetBroker,
	}
	_, err := sm.RestoreExternalSnapshot(
		ctx,
		snapshotURI,
		"target_collection",
		"target_db",
		"",
		func(context.Context, string, string) (broadcaster.BroadcastAPI, error) {
			return phase0Lock, nil
		},
		nil,
		nil,
		nil,
	)

	require.Error(t, err)
	assert.True(t, errors.Is(err, merr.ErrParameterInvalid))
	assert.Contains(t, err.Error(), "already exists")
	assert.False(t, readCalled)
	assert.True(t, phase0Lock.CloseCalled.Load())
}

func TestRestoreTargetLock_KeyScope(t *testing.T) {
	sm := &Manager{}
	unlock := sm.lockRestoreTarget("", "target")
	defer unlock()
	assert.False(t, sm.restoreTargetLock.TryLock(restoreTarget{dbName: util.DefaultDBName, collectionName: "target"}))
	for _, key := range []restoreTarget{
		{dbName: "other_db", collectionName: "target"},
		{dbName: util.DefaultDBName, collectionName: "other_target"},
	} {
		require.True(t, sm.restoreTargetLock.TryLock(key))
		sm.restoreTargetLock.Unlock(key)
	}
}

func TestRestoreSnapshot_AdmissionFailureReleasesLocks(t *testing.T) {
	for _, tc := range []struct {
		name      string
		absent    bool
		dbMissing bool
		lockErr   error
		pinErr    error
		want      error
	}{
		{name: "existing target", want: merr.ErrParameterInvalid},
		{name: "database missing", dbMissing: true, want: merr.ErrDatabaseNotFound},
		{name: "phase zero lock failure", lockErr: merr.ErrServiceUnavailable, want: merr.ErrServiceUnavailable},
		{name: "pin failure", absent: true, pinErr: merr.ErrSnapshotNotFound, want: merr.ErrSnapshotNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			closed := 0
			m := meta.NewMetaWithDatabases()
			if !tc.dbMissing {
				m = meta.NewMetaWithDatabases(&metacache.DatabaseInfo{Name: "default"})
			}
			mLookup := mockey.Mock((*meta.Meta).GetCollectionByName).To(
				func(*meta.Meta, string, string) *meta.CollectionInfo {
					assert.Zero(t, closed, "admission must hold the phase zero lock")
					if tc.absent {
						return nil
					}
					return &meta.CollectionInfo{ID: 200}
				}).Build()
			defer mLookup.UnPatch()
			mPin := mockey.Mock((*SnapshotMeta).PinSnapshot).Return(int64(0), 0, tc.pinErr).Build()
			defer mPin.UnPatch()
			sm := &Manager{Broker: &restoreBrokerTarget{}, meta: m, snapshotMeta: &SnapshotMeta{}}
			jobID, err := sm.RestoreSnapshot(context.Background(), 100, "snap", "target", "default",
				func(context.Context, int64, string, string, string) (broadcaster.BroadcastAPI, error) {
					if tc.lockErr != nil {
						return nil, tc.lockErr
					}
					return &mockBroadcastAPI{closeFn: func() { closed++ }}, nil
				}, nil, nil, nil)
			require.ErrorIs(t, err, tc.want)
			assert.Zero(t, jobID)
			if tc.lockErr == nil {
				assert.Equal(t, 1, closed)
			}
			if tc.pinErr == nil {
				assert.Zero(t, mPin.Times())
			}
			key := restoreTarget{dbName: "default", collectionName: "target"}
			require.True(t, sm.restoreTargetLock.TryLock(key), "failure must release the target lock")
			sm.restoreTargetLock.Unlock(key)
		})
	}
}

// Exercise the real admission and submission path, including both entry points.
// The first submission (or rollback) is held open while the second request runs.
func TestRestoreSnapshot_ConcurrentTargetAdmission(t *testing.T) {
	for _, tc := range []struct {
		name             string
		firstExternal    bool
		secondExternal   bool
		secondDB         string
		secondCollection string
		rollback         bool
		ackTimeout       bool
	}{
		{name: "internal internal"},
		{name: "internal external", secondExternal: true},
		{name: "external internal", firstExternal: true},
		{name: "external external", firstExternal: true, secondExternal: true},
		{name: "different database", secondDB: "other_db"},
		{name: "different collection", secondCollection: "other_target"},
		{name: "retry after rollback", rollback: true},
		{name: "registered broadcast survives ack timeout", ackTimeout: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			var mu sync.Mutex
			targets := make(map[restoreTarget]int64)
			var creates, jobs, broadcasts, pins, unpins atomic.Int32
			var phase0Calls atomic.Int32
			snapshotData := createTestSnapshotDataForMeta()
			firstBlocked := make(chan struct{})
			releaseFirst := make(chan struct{})
			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(releaseFirst) }) }
			defer release()
			blockFirst := func() {
				close(firstBlocked)
				select {
				case <-releaseFirst:
				case <-ctx.Done():
				}
			}
			mLookup := mockey.Mock((*meta.Meta).GetCollectionByName).To(
				func(_ *meta.Meta, db, coll string) *meta.CollectionInfo {
					mu.Lock()
					defer mu.Unlock()
					if id, ok := targets[restoreTarget{dbName: db, collectionName: coll}]; ok {
						return &meta.CollectionInfo{ID: id}
					}
					return nil
				}).Build()
			defer mLookup.UnPatch()
			mCreate := mockey.Mock((*Manager).RestoreCollection).To(
				func(_ *Manager, _ context.Context, _ *snapshotstorage.SnapshotData, coll, db string) (int64, error) {
					id := int64(creates.Add(1))
					mu.Lock()
					targets[restoreTarget{dbName: db, collectionName: coll}] = id
					mu.Unlock()
					return id, nil
				}).Build()
			defer mCreate.UnPatch()
			mIndexes := mockey.Mock((*Manager).RestoreIndexes).To(
				func(_ *Manager, _ context.Context, _ *snapshotstorage.SnapshotData, id int64, _ StartBroadcasterFunc, _ string) error {
					if tc.rollback && id == 1 {
						return merr.ErrServiceUnavailable
					}
					return nil
				}).Build()
			defer mIndexes.UnPatch()
			mPin := mockey.Mock((*SnapshotMeta).PinSnapshot).To(
				func(*SnapshotMeta, context.Context, int64, string, int64) (int64, int, error) {
					return int64(pins.Add(1)), 1, nil
				}).Build()
			defer mPin.UnPatch()
			mUnpin := mockey.Mock((*SnapshotMeta).UnpinSnapshot).To(
				func(*SnapshotMeta, context.Context, int64) (int64, string, int, error) {
					unpins.Add(1)
					return 0, "", 0, nil
				}).Build()
			defer mUnpin.UnPatch()
			mRead := mockey.Mock((*SnapshotMeta).ReadSnapshotData).Return(snapshotData, nil).Build()
			defer mRead.UnPatch()
			mCMEK := mockey.Mock((*Manager).validateCMEKCompatibility).Return(nil).Build()
			defer mCMEK.UnPatch()
			mResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(&snapshotstorage.ResolvedForeignStorage{}, nil).Build()
			defer mResolve.UnPatch()
			mReadExternal := mockey.Mock((*SnapshotMeta).ReadAndValidateExternalSnapshotDataWithChunkManager).Return(snapshotData, nil).Build()
			defer mReadExternal.UnPatch()
			mAlloc := mockey.Mock((*restoreAllocatorTarget).AllocID).To(
				func(*restoreAllocatorTarget, context.Context) (int64, error) { return int64(jobs.Add(1)), nil }).Build()
			defer mAlloc.UnPatch()
			oldWAL := streaming.WAL()
			mControl := mockey.Mock((*restoreWALAccesserTarget).ControlChannel).Return("control_channel").Build()
			defer mControl.UnPatch()
			streaming.SetWALForTest(&restoreWALAccesserTarget{})
			defer streaming.SetWALForTest(oldWAL)
			sm := &Manager{
				Broker: &restoreBrokerTarget{}, meta: NewRestoreAbsentTargetMeta(),
				Allocator: &restoreAllocatorTarget{}, snapshotMeta: &SnapshotMeta{},
			}
			startPhase0 := func() (broadcaster.BroadcastAPI, error) {
				phase0Calls.Add(1)
				return &mockBroadcastAPI{closeFn: func() {}}, nil
			}
			startBroadcast := func(_ context.Context, id int64, _ string) (broadcaster.BroadcastAPI, error) {
				api := &mockBroadcastAPI{closeFn: func() {}, broadcastFn: func() {
					broadcasts.Add(1)
					if id == 1 {
						blockFirst()
					}
				}}
				if tc.ackTimeout && id == 1 {
					api.broadcastErr = context.DeadlineExceeded
				}
				return api, nil
			}
			rollback := func(_ context.Context, db, coll string) error {
				blockFirst()
				mu.Lock()
				delete(targets, restoreTarget{dbName: db, collectionName: coll})
				mu.Unlock()
				return nil
			}
			validate := func(context.Context, int64, *snapshotstorage.SnapshotData) error { return nil }
			type result struct {
				id  int64
				err error
			}
			call := func(external bool, db, coll string) result {
				if external {
					id, err := sm.RestoreExternalSnapshot(ctx, "s3://bucket/snapshot.json", coll, db, "",
						func(context.Context, string, string) (broadcaster.BroadcastAPI, error) { return startPhase0() }, startBroadcast, rollback, validate)
					return result{id, err}
				}
				id, err := sm.RestoreSnapshot(ctx, 100, "snap", coll, db,
					func(context.Context, int64, string, string, string) (broadcaster.BroadcastAPI, error) {
						return startPhase0()
					}, startBroadcast, rollback, validate)
				return result{id, err}
			}
			await := func(ch <-chan result) result {
				select {
				case r := <-ch:
					return r
				case <-ctx.Done():
					t.Fatal("restore did not finish")
					return result{}
				}
			}
			var workers sync.WaitGroup
			defer func() {
				cancel()
				release()
				workers.Wait()
			}()
			first := make(chan result, 1)
			workers.Add(1)
			go func() {
				defer workers.Done()
				first <- call(tc.firstExternal, "default", "target")
			}()
			select {
			case <-firstBlocked:
			case <-ctx.Done():
				t.Fatal("first restore did not reach submission or rollback")
			}
			db, coll := "default", "target"
			if tc.secondDB != "" {
				db = tc.secondDB
			}
			if tc.secondCollection != "" {
				coll = tc.secondCollection
			}
			independent := db != "default" || coll != "target"
			second := make(chan result, 1)
			started := make(chan struct{})
			workers.Add(1)
			go func() {
				defer workers.Done()
				close(started)
				second <- call(tc.secondExternal, db, coll)
			}()
			<-started
			var secondResult result
			if independent {
				secondResult = await(second)
				require.NoError(t, secondResult.err, "different targets must progress while the first is blocked")
			} else {
				select {
				case <-second:
					t.Fatal("same-target restore returned before the first released its lock")
				case <-time.After(100 * time.Millisecond):
				}
				assert.Equal(t, int32(1), phase0Calls.Load(), "second request must wait outside Phase 0")
			}
			release()
			firstResult := await(first)
			if !independent {
				secondResult = await(second)
			}
			if tc.rollback {
				require.ErrorIs(t, firstResult.err, merr.ErrServiceUnavailable)
				require.NoError(t, secondResult.err)
				assert.Equal(t, int32(1), unpins.Load())
			} else {
				require.NoError(t, firstResult.err)
				assert.NotZero(t, firstResult.id)
				assert.Zero(t, unpins.Load())
				if !independent {
					require.ErrorIs(t, secondResult.err, merr.ErrParameterInvalid)
					assert.Zero(t, secondResult.id)
				}
			}
			wantJobs := int32(1)
			if independent {
				wantJobs = 2
			}
			assert.Equal(t, wantJobs, jobs.Load())
			assert.Equal(t, wantJobs, broadcasts.Load())
			wantCreates := wantJobs
			if tc.rollback {
				wantCreates++
			}
			assert.Equal(t, wantCreates, creates.Load())
			wantPins := int32(0)
			if !tc.firstExternal {
				wantPins++
			}
			if (independent || tc.rollback) && !tc.secondExternal {
				wantPins++
			}
			assert.Equal(t, wantPins, pins.Load(), "rejected requests must not pin the source")
		})
	}
}

func TestRestoreExternalSnapshot_SerializesSameTarget(t *testing.T) {
	ctx := context.Background()
	snapshotURI := "s3://foreign-bucket/root/snapshots/s1/metadata/1.json"
	snapshotData := createTestSnapshotDataForMeta()
	foreignCM := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	firstResolveEntered := make(chan struct{})
	releaseFirstResolve := make(chan struct{})
	secondResolveEntered := make(chan struct{}, 1)
	var resolveCalls atomic.Int32

	mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).To(
		func(
			_ context.Context,
			_ *objectstorage.Config,
			_ snapshotstorage.Direction,
			_ string,
			_ string,
		) (*snapshotstorage.ResolvedForeignStorage, error) {
			if resolveCalls.Add(1) == 1 {
				close(firstResolveEntered)
				<-releaseFirstResolve
			} else {
				secondResolveEntered <- struct{}{}
			}
			return &snapshotstorage.ResolvedForeignStorage{
				ForeignCM:            foreignCM,
				ForeignStorageConfig: &indexpb.StorageConfig{BucketName: "foreign-bucket", RootPath: "root"},
			}, nil
		}).Build()
	defer mockResolve.UnPatch()

	mockValidateTarget := mockey.Mock((*Manager).validateRestoreTargetAbsent).Return(nil).Build()
	defer mockValidateTarget.UnPatch()
	mockReadExternal := mockey.Mock((*SnapshotMeta).ReadAndValidateExternalSnapshotDataWithChunkManager).
		Return(snapshotData, nil).Build()
	defer mockReadExternal.UnPatch()
	mockValidateCMEK := mockey.Mock((*Manager).validateCMEKCompatibility).Return(nil).Build()
	defer mockValidateCMEK.UnPatch()
	mockFinishRestore := mockey.Mock((*Manager).finishRestoreSnapshot).Return(int64(77), nil).Build()
	defer mockFinishRestore.UnPatch()

	sm := &Manager{snapshotMeta: &SnapshotMeta{}}
	callRestore := func() error {
		_, err := sm.RestoreExternalSnapshot(
			ctx,
			snapshotURI,
			"target_collection",
			"target_db",
			"",
			func(context.Context, string, string) (broadcaster.BroadcastAPI, error) {
				return meta.NewMockBroadcastAPIImpl(), nil
			},
			nil,
			nil,
			nil,
		)
		return err
	}

	firstResult := make(chan error, 1)
	go func() { firstResult <- callRestore() }()
	<-firstResolveEntered

	secondResult := make(chan error, 1)
	secondStarted := make(chan struct{})
	go func() {
		close(secondStarted)
		secondResult <- callRestore()
	}()
	<-secondStarted
	select {
	case <-secondResolveEntered:
		require.FailNow(t, "second restore reached storage resolution before the first restore completed")
	case <-time.After(100 * time.Millisecond):
	}

	close(releaseFirstResolve)
	require.NoError(t, <-firstResult)
	require.NoError(t, <-secondResult)
	assert.Equal(t, int32(2), resolveCalls.Load())
}

// --- Test getDBCollectionIDs ---

func TestSnapshotManager_getDBCollectionIDs(t *testing.T) {
	ms := metacache.NewMetaStore(nil)
	m := &meta.Meta{
		MetaStore: ms,
	}
	m.AddCollection(&meta.CollectionInfo{ID: 1, DatabaseID: 10})
	m.AddCollection(&meta.CollectionInfo{ID: 2, DatabaseID: 10})
	m.AddCollection(&meta.CollectionInfo{ID: 3, DatabaseID: 20})
	m.AddCollection(&meta.CollectionInfo{ID: 4, DatabaseID: 10})
	m.AddCollection(&meta.CollectionInfo{ID: 5, DatabaseID: 30})

	sm := &Manager{
		meta: m,
	}

	// Filter for dbID=10, should get collections 1, 2, 4
	result := sm.getDBCollectionIDs(10)
	assert.Len(t, result, 3)
	assert.Contains(t, result, int64(1))
	assert.Contains(t, result, int64(2))
	assert.Contains(t, result, int64(4))

	// Filter for dbID=20, should get collection 3 only
	result = sm.getDBCollectionIDs(20)
	assert.Len(t, result, 1)
	assert.Contains(t, result, int64(3))

	// Filter for dbID=30, should get collection 5 only
	result = sm.getDBCollectionIDs(30)
	assert.Len(t, result, 1)
	assert.Contains(t, result, int64(5))
}

func TestSnapshotManager_getDBCollectionIDs_EmptyResult(t *testing.T) {
	ms := metacache.NewMetaStore(nil)
	m := &meta.Meta{
		MetaStore: ms,
	}
	m.AddCollection(&meta.CollectionInfo{ID: 1, DatabaseID: 10})
	m.AddCollection(&meta.CollectionInfo{ID: 2, DatabaseID: 20})

	sm := &Manager{
		meta: m,
	}

	// No collections for dbID=999
	result := sm.getDBCollectionIDs(999)
	assert.Empty(t, result)
	assert.Len(t, result, 0)
}

// --- Test PinSnapshotData ---

func TestSnapshotManager_PinSnapshotData_Success(t *testing.T) {
	ctx := context.Background()

	mockPin := mockey.Mock((*SnapshotMeta).PinSnapshot).Return(int64(5001), 1, nil).Build()
	defer mockPin.UnPatch()

	sm := &Manager{
		snapshotMeta: &SnapshotMeta{},
	}

	pinID, err := sm.PinSnapshotData(ctx, 100, "test_snap", 0)
	assert.NoError(t, err)
	assert.Equal(t, int64(5001), pinID)
}

func TestSnapshotManager_PinSnapshotData_Error(t *testing.T) {
	ctx := context.Background()

	mockPin := mockey.Mock((*SnapshotMeta).PinSnapshot).Return(int64(0), 0, errors.New("snapshot not found")).Build()
	defer mockPin.UnPatch()

	sm := &Manager{
		snapshotMeta: &SnapshotMeta{},
	}

	_, err := sm.PinSnapshotData(ctx, 100, "nonexistent", 0)
	assert.Error(t, err)
}

// --- Test UnpinSnapshotData ---

func TestSnapshotManager_UnpinSnapshotData_Success(t *testing.T) {
	ctx := context.Background()

	mockUnpin := mockey.Mock((*SnapshotMeta).UnpinSnapshot).Return(int64(0), "", 0, nil).Build()
	defer mockUnpin.UnPatch()

	sm := &Manager{
		snapshotMeta: &SnapshotMeta{},
	}

	err := sm.UnpinSnapshotData(ctx, 5001)
	assert.NoError(t, err)
}

func TestSnapshotManager_UnpinSnapshotData_Error(t *testing.T) {
	ctx := context.Background()

	mockUnpin := mockey.Mock((*SnapshotMeta).UnpinSnapshot).Return(int64(0), "", 0, errors.New("not pinned")).Build()
	defer mockUnpin.UnPatch()

	sm := &Manager{
		snapshotMeta: &SnapshotMeta{},
	}

	err := sm.UnpinSnapshotData(ctx, 99999)
	assert.Error(t, err)
}

func TestRestoreSnapshot_PinOwnershipOnFailure(t *testing.T) {
	for _, tc := range []struct {
		name     string
		cmekErr  error
		unpinErr error
		jobID    int64
	}{
		{name: "cleanup updates source pin gauge"},
		{name: "cleanup error preserves original error", unpinErr: merr.ErrServiceUnavailable},
		{name: "CMEK failure releases source pin", cmekErr: merr.ErrParameterInvalid},
		{name: "registered job retains source pin", jobID: 77},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mPin := mockey.Mock((*SnapshotMeta).PinSnapshot).Return(int64(42), 1, nil).Build()
			defer mPin.UnPatch()
			mUnpin := mockey.Mock((*SnapshotMeta).UnpinSnapshot).Return(int64(100), "snap", 0, tc.unpinErr).Build()
			defer mUnpin.UnPatch()
			mRead := mockey.Mock((*SnapshotMeta).ReadSnapshotData).Return(createTestSnapshotDataForMeta(), nil).Build()
			defer mRead.UnPatch()
			mCMEK := mockey.Mock((*Manager).validateCMEKCompatibility).Return(tc.cmekErr).Build()
			defer mCMEK.UnPatch()
			// Exercise the orchestrator's ownership contract when its submission
			// dependency reports a job ID alongside an error.
			mFinish := mockey.Mock((*Manager).finishRestoreSnapshot).Return(tc.jobID, merr.ErrServiceInternal).Build()
			defer mFinish.UnPatch()
			sm := &Manager{Broker: &restoreBrokerTarget{}, meta: NewRestoreAbsentTargetMeta(), snapshotMeta: &SnapshotMeta{}}
			_, err := sm.RestoreSnapshot(context.Background(), 100, "snap", "target", "default",
				func(context.Context, int64, string, string, string) (broadcaster.BroadcastAPI, error) {
					return &mockBroadcastAPI{closeFn: func() {}}, nil
				}, nil, nil, nil)
			if tc.cmekErr != nil {
				require.ErrorIs(t, err, tc.cmekErr)
				assert.Zero(t, mFinish.Times())
			} else {
				require.ErrorIs(t, err, merr.ErrServiceInternal)
			}
			if tc.jobID != 0 {
				assert.Zero(t, mUnpin.Times())
			} else {
				assert.Equal(t, 1, mUnpin.Times())
			}
			key := restoreTarget{dbName: "default", collectionName: "target"}
			require.True(t, sm.restoreTargetLock.TryLock(key))
			sm.restoreTargetLock.Unlock(key)
		})
	}
}

func TestRestoreExternalSnapshot_PreparationFailuresReleaseLocks(t *testing.T) {
	for _, stage := range []string{"empty URI", "phase zero lock", "snapshot read", "CMEK", "nameless snapshot"} {
		t.Run(stage, func(t *testing.T) {
			uri := "s3://bucket/snapshot.json"
			if stage == "empty URI" {
				uri = ""
			}
			data := createTestSnapshotDataForMeta()
			if stage == "nameless snapshot" {
				data.SnapshotInfo.Name = ""
			}
			mResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(&snapshotstorage.ResolvedForeignStorage{}, nil).Build()
			defer mResolve.UnPatch()
			var readErr, cmekErr error
			if stage == "snapshot read" {
				readErr = merr.ErrDataIntegrity
			}
			if stage == "CMEK" {
				cmekErr = merr.ErrParameterInvalid
			}
			mRead := mockey.Mock((*SnapshotMeta).ReadAndValidateExternalSnapshotDataWithChunkManager).Return(data, readErr).Build()
			defer mRead.UnPatch()
			mCMEK := mockey.Mock((*Manager).validateCMEKCompatibility).Return(cmekErr).Build()
			defer mCMEK.UnPatch()
			closed := 0
			mFinish := mockey.Mock((*Manager).finishRestoreSnapshot).To(
				func(_ *Manager, _ context.Context, _ *mlog.Logger, _ *snapshotstorage.SnapshotData,
					name string, _ int64, _, _ string, _ int64, _ bool, _, _ string,
					_ *indexpb.StorageConfig,
					_ StartBroadcasterFunc, _ RollbackFunc, _ ValidateResourcesFunc,
				) (int64, error) {
					assert.Equal(t, uri, name)
					assert.Equal(t, 1, closed, "DDL lock must be released before collection creation")
					return 77, nil
				}).Build()
			defer mFinish.UnPatch()
			sm := &Manager{Broker: &restoreBrokerTarget{}, meta: NewRestoreAbsentTargetMeta(), snapshotMeta: &SnapshotMeta{}}
			id, err := sm.RestoreExternalSnapshot(context.Background(), uri, "target", "default", "",
				func(context.Context, string, string) (broadcaster.BroadcastAPI, error) {
					if stage == "phase zero lock" {
						return nil, merr.ErrServiceUnavailable
					}
					return &mockBroadcastAPI{closeFn: func() { closed++ }}, nil
				}, nil, nil, nil)
			switch stage {
			case "nameless snapshot":
				require.NoError(t, err)
				assert.Equal(t, int64(77), id)
			case "empty URI", "CMEK":
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
			case "phase zero lock":
				require.ErrorIs(t, err, merr.ErrServiceUnavailable)
			case "snapshot read":
				require.ErrorIs(t, err, merr.ErrDataIntegrity)
			}
			if stage != "empty URI" {
				key := restoreTarget{dbName: "default", collectionName: "target"}
				require.True(t, sm.restoreTargetLock.TryLock(key))
				sm.restoreTargetLock.Unlock(key)
			}
			if stage != "empty URI" && stage != "phase zero lock" {
				assert.Equal(t, 1, closed)
			}
		})
	}
}

func TestSnapshotManager_ValidateRestoreTargetAbsent(t *testing.T) {
	tests := []struct {
		name    string
		db      string
		coll    string
		wantErr error
	}{
		{"absent", "db1", "new", nil},
		{"existing name", "db1", "taken", merr.ErrParameterInvalid},
		{"database missing", "db2", "new", merr.ErrDatabaseNotFound},
		// RootCoord accepts the name of a collection that is being dropped.
		{"dropping collection's name", "db1", "dropping", nil},
	}
	m := meta.NewMetaWithDatabases(&metacache.DatabaseInfo{Name: "db1"})
	m.AddCollection(&meta.CollectionInfo{ID: 1, DatabaseName: "db1", Schema: &schemapb.CollectionSchema{Name: "taken"}})
	m.AddCollection(&meta.CollectionInfo{
		ID: 2, DatabaseName: "db1", Schema: &schemapb.CollectionSchema{Name: "dropping"},
		State: etcdpb.CollectionState_CollectionDropping,
	})
	sm := &Manager{meta: m}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := sm.validateRestoreTargetAbsent(context.Background(), tc.db, tc.coll)
			if tc.wantErr == nil {
				assert.NoError(t, err)
			} else {
				assert.ErrorIs(t, err, tc.wantErr)
			}
		})
	}
}

func TestSnapshotManager_ListSnapshots_SummaryOrder(t *testing.T) {
	mt := CreateTestSnapshotMetaLoaded(t)
	for i, info := range []*datapb.SnapshotInfo{
		{Name: "old", CreateTs: 0},
		{Name: "b", CreateTs: 200},
		{Name: "a", CreateTs: 200},
		{Name: "middle", CreateTs: 100},
	} {
		info.Id = int64(i + 1)
		info.CollectionId = 100
		InsertTestSnapshot(mt, info, nil, nil)
	}
	manager := NewSnapshotManager(nil, mt, nil, nil, nil, nil, nil, nil)
	infos, err := manager.ListSnapshots(context.Background(), 100, 0, 0)
	require.NoError(t, err)
	assert.Equal(t, []string{"a", "b", "middle", "old"}, snapshotSummaryNames(infos))
	infos, err = manager.ListSnapshots(context.Background(), 999, 0, 0)
	require.NoError(t, err)
	assert.Empty(t, infos)
}

func TestSnapshotManager_ListSnapshots_DeterministicComparisons(t *testing.T) {
	for _, input := range [][]*datapb.SnapshotSummary{
		{{Name: "old"}, {Name: "b", CreateTs: 200}, {Name: "a", CreateTs: 200}},
		{{Name: "a", CreateTs: 200}, {Name: "b", CreateTs: 200}, {Name: "old"}},
	} {
		patch := mockey.Mock((*SnapshotMeta).ListSnapshots).Return(input, nil).Build()
		manager := NewSnapshotManager(nil, &SnapshotMeta{}, nil, nil, nil, nil, nil, nil)
		infos, err := manager.ListSnapshots(context.Background(), 100, 0, 0)
		patch.UnPatch()
		require.NoError(t, err)
		assert.Equal(t, []string{"a", "b", "old"}, snapshotSummaryNames(infos))
	}
}

func TestSnapshotManager_RestoreExternalData_PermanentReadErrorRedactsJobLogsAndPreservesCreatesCollection(t *testing.T) {
	sink := mlog.CaptureGlobalLogs(t, &mlog.Config{Level: "debug"})

	secretKey := "test-access-id"
	secretVal := "test-access-value"
	externalSpec := `{"extfs":{"access_key_id":"` + secretKey + `","access_key_value":"` + secretVal + `"}}`

	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(&snapshotstorage.ResolvedForeignStorage{
		ForeignCM:            cm,
		ForeignStorageConfig: &indexpb.StorageConfig{},
	}, nil).Build()
	defer mockResolve.UnPatch()

	rawErr := merr.WrapErrIoPermissionDenied(
		"root/snapshots/100/metadata/1.json",
		errors.New("S3 403 InvalidAccessKeyId access_key_id="+secretKey+" access_key_value="+secretVal),
	)
	mockReadSnapshot := mockey.Mock((*snapshotstorage.SnapshotReader).ReadSnapshot).Return(nil, rawErr).Build()
	defer mockReadSnapshot.UnPatch()

	var captured *datapb.CopySegmentJob
	mockGetJob := mockey.Mock((*copysegment.Meta).GetJob).Return(nil).Build()
	defer mockGetJob.UnPatch()
	mockAddJob := mockey.Mock((*copysegment.Meta).AddJob).To(
		func(_ *copysegment.Meta, _ context.Context, job copysegment.CopySegmentJob) error {
			captured = job.(*copysegment.Job).CopySegmentJob
			return nil
		}).Build()
	defer mockAddJob.UnPatch()

	sm := &Manager{
		snapshotMeta:    &SnapshotMeta{},
		copySegmentMeta: &copysegment.Meta{},
	}

	jobID, err := sm.restoreData(
		context.Background(),
		100,
		"snap1",
		"s3://bucket/root/snapshots/100/metadata/1.json",
		200,
		701,
		0,
		true,
		externalSpec,
		"",
		&restorePublication{createsCollection: true},
	)
	require.NoError(t, err)
	assert.Equal(t, int64(701), jobID)
	require.NotNil(t, captured)
	assert.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, captured.GetState())
	assert.True(t, captured.GetCreatesCollection())
	assert.NotContains(t, captured.GetReason(), secretKey)
	assert.NotContains(t, captured.GetReason(), secretVal)
	assert.Contains(t, captured.GetReason(), "<redacted>")

	info := sm.buildRestoreInfo(&copysegment.Job{CopySegmentJob: captured})
	assert.NotContains(t, info.GetReason(), secretKey)
	assert.NotContains(t, info.GetReason(), secretVal)

	logs := sink.String()
	assert.NotContains(t, logs, secretKey)
	assert.NotContains(t, logs, secretVal)
}

func TestSnapshotManager_RestoreExternalData_TransientReadErrorRedactsChainAndLogs(t *testing.T) {
	sink := mlog.CaptureGlobalLogs(t, &mlog.Config{Level: "debug"})

	secretKey := "test-access-id"
	secretVal := "test-access-value"
	externalSpec := `{"extfs":{"access_key_id":"` + secretKey + `","access_key_value":"` + secretVal + `"}}`

	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(&snapshotstorage.ResolvedForeignStorage{
		ForeignCM:            cm,
		ForeignStorageConfig: &indexpb.StorageConfig{},
	}, nil).Build()
	defer mockResolve.UnPatch()

	transientErr := merr.WrapErrIoTooManyRequests("s3://bucket/path", errors.New("503 timeout access_key_id="+secretKey+" access_key_value="+secretVal))
	mockReadSnapshot := mockey.Mock((*snapshotstorage.SnapshotReader).ReadSnapshot).Return(nil, transientErr).Build()
	defer mockReadSnapshot.UnPatch()

	mockGetJob := mockey.Mock((*copysegment.Meta).GetJob).Return(nil).Build()
	defer mockGetJob.UnPatch()

	sm := &Manager{
		snapshotMeta:    &SnapshotMeta{},
		copySegmentMeta: &copysegment.Meta{},
	}

	jobID, err := sm.RestoreExternalData(
		context.Background(),
		100,
		"snap1",
		"s3://bucket/root/snapshots/100/metadata/1.json",
		200,
		702,
		externalSpec,
		"",
	)
	require.Error(t, err)
	assert.Zero(t, jobID)
	assert.True(t, errors.Is(err, merr.ErrIoTooManyRequests))
	assert.Equal(t, merr.Code(merr.ErrIoTooManyRequests), merr.Code(err))
	assert.True(t, merr.IsRetryableErr(err))

	wrappedForAck := merr.Wrap(err, "ack callback failed")
	mlog.Warn(context.Background(), "ack callback retry", mlog.Err(wrappedForAck))

	status := merr.Status(wrappedForAck)
	for _, surface := range []string{
		err.Error(),
		fmt.Sprintf("%+v", err),
		errors.Cause(err).Error(),
		wrappedForAck.Error(),
		fmt.Sprintf("%+v", wrappedForAck),
		status.GetReason(),
		status.GetDetail(),
		sink.String(),
	} {
		assert.NotContains(t, surface, secretKey)
		assert.NotContains(t, surface, secretVal)
	}
	assert.Contains(t, err.Error(), "<redacted>")
}

func TestSnapshotManager_RestoreExternalSnapshot_PreflightRedactsReadError(t *testing.T) {
	sink := mlog.CaptureGlobalLogs(t, &mlog.Config{Level: "debug"})

	secretKey := "preflight-access-id"
	secretVal := "preflight-access-value"
	externalSpec := `{"extfs":{"access_key_id":"` + secretKey + `","access_key_value":"` + secretVal + `"}}`

	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(&snapshotstorage.ResolvedForeignStorage{
		ForeignCM:            cm,
		ForeignStorageConfig: &indexpb.StorageConfig{},
	}, nil).Build()
	defer mockResolve.UnPatch()

	rawErr := merr.WrapErrIoPermissionDenied("root/snapshots/100/metadata/1.json", errors.New("403 ak="+secretKey+" sk="+secretVal))
	mockReadSnapshot := mockey.Mock((*snapshotstorage.SnapshotReader).ReadSnapshot).Return(nil, rawErr).Build()
	defer mockReadSnapshot.UnPatch()

	sm := &Manager{
		snapshotMeta: &SnapshotMeta{},
	}
	mockAbsent := mockey.Mock((*Manager).validateRestoreTargetAbsent).Return(nil).Build()
	defer mockAbsent.UnPatch()

	_, err := sm.RestoreExternalSnapshot(
		context.Background(),
		"s3://bucket/root/snapshots/100/metadata/1.json",
		"target_coll",
		"default",
		externalSpec,
		func(_ context.Context, _, _ string) (broadcaster.BroadcastAPI, error) {
			return &mockBroadcastAPI{closeFn: func() {}}, nil
		},
		nil,
		nil,
		nil,
	)
	require.Error(t, err)
	assert.True(t, errors.Is(err, merr.ErrIoPermissionDenied))
	for _, surface := range []string{
		err.Error(),
		fmt.Sprintf("%+v", merr.Wrap(err, "rpc failed")),
		merr.Status(err).GetReason(),
		sink.String(),
	} {
		assert.NotContains(t, surface, secretKey)
		assert.NotContains(t, surface, secretVal)
	}
	assert.Contains(t, err.Error(), "<redacted>")
}
