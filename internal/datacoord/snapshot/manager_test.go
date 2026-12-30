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
	"io"
	"maps"
	"net/url"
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
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/broker"
	"github.com/milvus-io/milvus/internal/datacoord/copysegment"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	kvdatacoord "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	catalogmocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/rootcoord"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	internaltypes "github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type restoreAllocatorTarget struct {
	allocator.Allocator
}

func (*restoreAllocatorTarget) AllocN(int64) (int64, int64, error) {
	panic("AllocN must be patched in tests")
}

// --- Test CreateSnapshot ---

func TestSnapshotManager_CreateSnapshot_ConcurrentCollections(t *testing.T) {
	const firstCollection int64 = 100
	for _, tc := range []struct {
		name       string
		collection int64
		snapshot   string
		wantWait   bool
		wantDup    bool
	}{
		{name: "same name across collections", collection: 200, snapshot: "backup"},
		{name: "different names within collection", collection: firstCollection, snapshot: "other", wantWait: true},
		{name: "duplicate within collection", collection: firstCollection, snapshot: "backup", wantWait: true, wantDup: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var nextID atomic.Int64
			defer mockey.Mock((*restoreAllocatorTarget).AllocID).To(func(context.Context) (int64, error) {
				return nextID.Add(1), nil
			}).Build().UnPatch()
			defer mockey.Mock((*meta.MockHandler).GenSnapshot).To(func(_ context.Context, id int64, _ []*msgpb.MsgPosition) (*snapshotstorage.SnapshotData, error) {
				return &snapshotstorage.SnapshotData{
					SnapshotInfo: &datapb.SnapshotInfo{CollectionId: id},
					Collection:   &datapb.CollectionDescription{},
				}, nil
			}).Build().UnPatch()

			committing, release := make(chan struct{}), make(chan struct{})
			defer mockey.Mock((*kvdatacoord.Catalog).SaveSnapshot).To(func(_ context.Context, info *datapb.SnapshotInfo) error {
				if info.GetId() == 1 && info.GetState() == datapb.SnapshotState_SnapshotStateCommitted {
					close(committing)
					<-release
				}
				return nil
			}).Build().UnPatch()

			sm := NewSnapshotManager(nil, CreateTestSnapshotMetaLoaded(t), nil, &restoreAllocatorTarget{}, &meta.MockHandler{}, nil, nil, nil)
			var workers sync.WaitGroup
			unblock := sync.OnceFunc(func() { close(release) })
			defer workers.Wait()
			defer unblock()
			create := func(collection int64, name string) <-chan error {
				done := make(chan error, 1)
				workers.Go(func() {
					_, err := sm.CreateSnapshot(t.Context(), collection, name, "", 0, nil)
					done <- err
				})
				return done
			}

			first := create(firstCollection, "backup")
			select {
			case <-committing:
			case err := <-first:
				t.Fatalf("first snapshot returned before catalog commit: %v", err)
			}
			second := create(tc.collection, tc.snapshot)
			if tc.wantWait {
				select {
				case err := <-second:
					t.Fatalf("same-collection snapshot returned before the first commit: %v", err)
				case <-time.After(100 * time.Millisecond):
				}
				require.True(t, sm.snapshotMeta.IsCollectionCompactionBlocked(firstCollection))
				unblock()
			}
			select {
			case err := <-second:
				if tc.wantDup {
					require.ErrorIs(t, err, merr.ErrParameterInvalid)
				} else {
					require.NoError(t, err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("second snapshot did not finish")
			}
			unblock()
			require.NoError(t, <-first)
		})
	}
}

func TestSnapshotManager_CreateSnapshot_Success(t *testing.T) {
	ctx := context.Background()

	// Setup mocks
	mockAllocator := &restoreAllocatorTarget{}
	mockHandler := &meta.MockHandler{}

	// Mock allocator to return snapshot ID
	defer mockey.Mock((*restoreAllocatorTarget).AllocID).Return(int64(1001), nil).Build().UnPatch()

	// Mock handler to generate snapshot data
	snapshotData := &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{
			CollectionId: 100,
		},
		Segments: []*datapb.SegmentDescription{
			{SegmentId: 1, NumOfRows: 100},
		},
	}
	defer mockey.Mock((*meta.MockHandler).GenSnapshot).Return(snapshotData, nil).Build().UnPatch()

	// Mock snapshotMeta methods using mockey
	mockGetSnapshot := mockey.Mock((*SnapshotMeta).GetSnapshot).To(func(sm *SnapshotMeta, ctx context.Context, collectionID int64, name string) (*datapb.SnapshotInfo, error) {
		return nil, merr.WrapErrSnapshotNotFound(name) // Name doesn't exist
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
	catalog := &snapshotRegistrationCatalogTarget{}
	metadata.catalog = catalog
	save := mockey.Mock((*snapshotRegistrationCatalogTarget).Update).Return(nil).Build()
	defer save.UnPatch()
	alloc := &restoreAllocatorTarget{}
	var nextID atomic.Int64
	defer mockey.Mock((*restoreAllocatorTarget).AllocID).To(func(context.Context) (int64, error) {
		return nextID.Add(1), nil
	}).Build().UnPatch()
	handler := &snapshotRestoreHandlerTarget{}
	var deleteFinished atomic.Bool
	defer mockey.Mock((*snapshotRestoreHandlerTarget).GenSnapshot).To(func(_ context.Context, id int64, _ []*msgpb.MsgPosition) (*snapshotstorage.SnapshotData, error) {
		data := &snapshotstorage.SnapshotData{
			SnapshotInfo: &datapb.SnapshotInfo{CollectionId: id},
			Collection:   &datapb.CollectionDescription{Schema: &schemapb.CollectionSchema{Name: "source"}},
		}
		if id == collectionID {
			assert.True(t, deleteFinished.Load(), "snapshot selection must wait for the active deletion")
			data.Segments = []*datapb.SegmentDescription{{
				SegmentId: 3, IndexFiles: []*indexpb.IndexFilePathInfo{{BuildID: buildID}},
			}}
		}
		return data, nil
	}).Build().UnPatch()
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
	require.Equal(t, 4, save.Times())
	require.EqualValues(t, 2, nextID.Load())
}

func TestSnapshotManager_CreateSnapshot_CancelsIndexGCWait(t *testing.T) {
	const collectionID int64 = 100
	for _, test := range []struct {
		name         string
		gcCollection int64
	}{
		{name: "collection", gcCollection: collectionID},
		{name: "orphan", gcCollection: -1},
	} {
		t.Run(test.name, func(t *testing.T) {
			metadata := CreateTestSnapshotMetaLoaded(t)
			t.Cleanup(metadata.LoaderCancel)
			manager := NewSnapshotManager(nil, metadata, nil, allocator.NewMockAllocator(t), meta.NewNMockHandler(t), nil, nil, nil)
			release, ok := metadata.TryGuardIndexGC(test.gcCollection)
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
			releaseNext, ok := metadata.TryGuardIndexGC(test.gcCollection)
			require.True(t, ok, "canceling the snapshot must unblock new deletes")
			releaseNext()
		})
	}
}

func TestSnapshotManager_CreateSnapshot_WithCompactionProtection(t *testing.T) {
	ctx := context.Background()

	// Setup mocks
	mockAllocator := &restoreAllocatorTarget{}
	mockHandler := &meta.MockHandler{}

	defer mockey.Mock((*restoreAllocatorTarget).AllocID).Return(int64(2001), nil).Build().UnPatch()

	snapshotData := &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{
			CollectionId: 100,
		},
		Segments: []*datapb.SegmentDescription{
			{SegmentId: 1, NumOfRows: 100},
		},
	}
	defer mockey.Mock((*meta.MockHandler).GenSnapshot).Return(snapshotData, nil).Build().UnPatch()

	mockGetSnapshot := mockey.Mock((*SnapshotMeta).GetSnapshot).To(func(sm *SnapshotMeta, ctx context.Context, collectionID int64, name string) (*datapb.SnapshotInfo, error) {
		return nil, merr.WrapErrSnapshotNotFound(name)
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
	mockAllocator := &restoreAllocatorTarget{}
	expectedErr := errors.New("allocator error")
	defer mockey.Mock((*restoreAllocatorTarget).AllocID).Return(int64(0), expectedErr).Build().UnPatch()

	// Mock snapshotMeta.GetSnapshot to return not found
	mockGetSnapshot := mockey.Mock((*SnapshotMeta).GetSnapshot).To(func(sm *SnapshotMeta, ctx context.Context, collectionID int64, name string) (*datapb.SnapshotInfo, error) {
		return nil, merr.WrapErrSnapshotNotFound(name)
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
	mockAllocator := &restoreAllocatorTarget{}
	mockHandler := &meta.MockHandler{}

	defer mockey.Mock((*restoreAllocatorTarget).AllocID).Return(int64(1001), nil).Build().UnPatch()

	expectedErr := errors.New("gen snapshot error")
	defer mockey.Mock((*meta.MockHandler).GenSnapshot).Return(nil, expectedErr).Build().UnPatch()

	// Mock snapshotMeta.GetSnapshot to return not found
	mockGetSnapshot := mockey.Mock((*SnapshotMeta).GetSnapshot).To(func(sm *SnapshotMeta, ctx context.Context, collectionID int64, name string) (*datapb.SnapshotInfo, error) {
		return nil, merr.WrapErrSnapshotNotFound(name)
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
	mockAllocator := &restoreAllocatorTarget{}
	mockHandler := &meta.MockHandler{}

	defer mockey.Mock((*restoreAllocatorTarget).AllocID).Return(int64(1001), nil).Build().UnPatch()

	snapshotData := &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{CollectionId: 100},
	}
	defer mockey.Mock((*meta.MockHandler).GenSnapshot).Return(snapshotData, nil).Build().UnPatch()

	// Mock snapshotMeta methods
	mockGetSnapshot := mockey.Mock((*SnapshotMeta).GetSnapshot).To(func(sm *SnapshotMeta, ctx context.Context, collectionID int64, name string) (*datapb.SnapshotInfo, error) {
		return nil, merr.WrapErrSnapshotNotFound(name)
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

	mockAllocator := &restoreAllocatorTarget{}
	mockHandler := &meta.MockHandler{}

	defer mockey.Mock((*restoreAllocatorTarget).AllocID).Return(int64(1001), nil).Build().UnPatch()

	expectedErr := errors.New("gen snapshot error")
	defer mockey.Mock((*meta.MockHandler).GenSnapshot).Return(nil, expectedErr).Build().UnPatch()

	mockGetSnapshot := mockey.Mock((*SnapshotMeta).GetSnapshot).To(func(sm *SnapshotMeta, ctx context.Context, collectionID int64, name string) (*datapb.SnapshotInfo, error) {
		return nil, merr.WrapErrSnapshotNotFound(name)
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

	mockAllocator := &restoreAllocatorTarget{}
	mockHandler := &meta.MockHandler{}

	defer mockey.Mock((*restoreAllocatorTarget).AllocID).Return(int64(1001), nil).Build().UnPatch()

	snapshotData := &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{CollectionId: 100},
	}
	defer mockey.Mock((*meta.MockHandler).GenSnapshot).Return(snapshotData, nil).Build().UnPatch()

	mockGetSnapshot := mockey.Mock((*SnapshotMeta).GetSnapshot).To(func(sm *SnapshotMeta, ctx context.Context, collectionID int64, name string) (*datapb.SnapshotInfo, error) {
		return nil, merr.WrapErrSnapshotNotFound(name)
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

	mockAllocator := &restoreAllocatorTarget{}
	mockHandler := &meta.MockHandler{}

	defer mockey.Mock((*restoreAllocatorTarget).AllocID).Return(int64(1001), nil).Build().UnPatch()

	snapshotData := &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{CollectionId: 100},
		Segments:     []*datapb.SegmentDescription{{SegmentId: 1}},
	}
	defer mockey.Mock((*meta.MockHandler).GenSnapshot).Return(snapshotData, nil).Build().UnPatch()

	mockGetSnapshot := mockey.Mock((*SnapshotMeta).GetSnapshot).To(func(sm *SnapshotMeta, ctx context.Context, collectionID int64, name string) (*datapb.SnapshotInfo, error) {
		return nil, merr.WrapErrSnapshotNotFound(name)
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

	mockAllocator := &restoreAllocatorTarget{}
	expectedErr := errors.New("alloc error")
	defer mockey.Mock((*restoreAllocatorTarget).AllocID).Return(int64(0), expectedErr).Build().UnPatch()

	mockGetSnapshot := mockey.Mock((*SnapshotMeta).GetSnapshot).To(func(sm *SnapshotMeta, ctx context.Context, collectionID int64, name string) (*datapb.SnapshotInfo, error) {
		return nil, merr.WrapErrSnapshotNotFound(name)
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

// Proxy authorizes a restore job through the collection its snapshot was
// taken from, so that collection must be reported, except for an external
// snapshot, whose recorded collection ID belongs to another cluster.
func TestSnapshotManager_BuildRestoreInfo_Source(t *testing.T) {
	sm := &Manager{}

	local := sm.buildRestoreInfo(&copysegment.Job{CopySegmentJob: &datapb.CopySegmentJob{
		JobId: 1, CollectionId: 200, SourceCollectionId: 100,
	}})
	assert.Equal(t, int64(100), local.GetSourceCollectionId())
	assert.False(t, local.GetExternal())

	external := sm.buildRestoreInfo(&copysegment.Job{CopySegmentJob: &datapb.CopySegmentJob{
		JobId: 2, CollectionId: 200, SourceCollectionId: 100, External: true,
	}})
	assert.Zero(t, external.GetSourceCollectionId())
	assert.True(t, external.GetExternal())
	assert.Equal(t, int64(200), external.GetCollectionId())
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

// TestCreateRestoreJob_PropagatesPinID is a direct unit test for createRestoreJob
// (previously only exercised indirectly via mocked RestoreData paths). Verifies
// that the pinID parameter is persisted into copysegment.CopySegmentJob.PinId — critical for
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

type snapshotRegistrationCatalogTarget struct{ metastore.GenericCatalog }

func TestCreateRestoreJob_PreRegistersTargetSegmentsAsImporting(t *testing.T) {
	for _, registrationFails := range []bool{false, true} {
		t.Run(strconv.FormatBool(registrationFails), func(t *testing.T) {
			ctx := context.Background()
			snapshotData := &snapshotstorage.SnapshotData{
				SnapshotInfo: &datapb.SnapshotInfo{Name: "snap1", CollectionId: 100},
				Collection:   &datapb.CollectionDescription{},
				Segments: []*datapb.SegmentDescription{{
					SegmentId: 11, PartitionId: 10, SegmentLevel: datapb.SegmentLevel_L1,
					ChannelName: "src-ch", NumOfRows: 123, StorageVersion: 3, IsSorted: true,
				}},
			}
			catalog := &snapshotRegistrationCatalogTarget{}
			ms := metacache.NewMetaStore(catalog)
			mt := &meta.Meta{Ctx: ctx, Catalog: catalog, Segments: meta.NewSegmentsInfo(ms), MetaStore: ms, ChannelSync: meta.NewChannelSync()}
			mt.Segments.SetSegment(11, meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 11}))
			expectedErr := merr.WrapErrServiceUnavailable("registration failed")
			var writes, checkpoints int
			addSegment := func(seg *datapb.SegmentInfo) error {
				writes++
				require.Equal(t, int64(2001), seg.GetID())
				require.Equal(t, int64(200), seg.GetCollectionID())
				require.Equal(t, int64(20), seg.GetPartitionID())
				require.Equal(t, "dst-ch", seg.GetInsertChannel())
				require.Equal(t, commonpb.SegmentState_Importing, seg.GetState())
				require.True(t, seg.GetIsImporting())
				require.Equal(t, int64(3), seg.GetStorageVersion())
				require.Equal(t, int64(123), seg.GetNumOfRows())
				require.Nil(t, mt.Segments.GetSegment(2001))
				if registrationFails {
					return expectedErr
				}
				return nil
			}
			defer mockey.Mock((*snapshotRegistrationCatalogTarget).Update).To(func(_ context.Context, actions ...metastore.UpdateAction) error {
				if segments := catalogmocks.SegmentsOf(actions); len(segments) != 0 {
					require.Len(t, segments, 1)
					return addSegment(segments[0])
				}
				require.True(t, metastore.Writes(actions, metastore.ChannelCheckpointType))
				checkpoints++
				require.Equal(t, "dst-ch", actions[0].Entry.(*msgpb.MsgPosition).GetChannelName())
				return nil
			}).Build().UnPatch()
			defer mockey.Mock((*restoreAllocatorTarget).AllocN).Return(int64(2001), int64(2002), nil).Build().UnPatch()
			defer mockey.Mock((*snapshotRestoreHandlerTarget).GetCollection).Return(&meta.CollectionInfo{
				StartPositions: []*commonpb.KeyDataPair{{Key: "dst-ch", Data: []byte{1}}},
			}, nil).Build().UnPatch()
			addJobCalled := false
			defer mockey.Mock((*copysegment.Meta).AddJob).To(func(_ context.Context, _ copysegment.CopySegmentJob) error {
				addJobCalled = true
				target := mt.GetSegment(ctx, 2001)
				require.NotNil(t, target)
				require.True(t, target.GetIsImporting())
				require.Equal(t, commonpb.SegmentState_Importing, target.GetState())
				return nil
			}).Build().UnPatch()
			sm := &Manager{meta: mt, Allocator: &restoreAllocatorTarget{}, handler: &snapshotRestoreHandlerTarget{}, copySegmentMeta: &copysegment.Meta{}}
			err := sm.createRestoreJob(ctx, 200, map[string]string{"src-ch": "dst-ch"}, map[int64]int64{10: 20}, snapshotData, 42, 7, false, "", "", "")
			require.Equal(t, 1, writes)
			if registrationFails {
				require.ErrorIs(t, err, expectedErr)
				require.False(t, addJobCalled)
				require.Zero(t, checkpoints)
				require.Nil(t, mt.GetSegment(ctx, 2001))
			} else {
				require.NoError(t, err)
				require.True(t, addJobCalled)
				require.Equal(t, 1, checkpoints)
			}
		})
	}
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
		meta.NewMetaWithCollections(&meta.CollectionInfo{
			ID:           collectionID,
			DatabaseName: "default",
			Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar}},
			},
		}),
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

func TestSnapshotManager_RestoreIndexes_ElementNullableNilVersionManager(t *testing.T) {
	ctx := context.Background()
	const collectionID = int64(100)

	mockAllocator := allocator.NewMockAllocator(t)
	mockAllocator.EXPECT().AllocID(mock.Anything).Return(int64(1001), nil).Once()

	mockBroker := broker.NewMockBroker(t)

	sm := NewSnapshotManager(
		meta.NewMetaWithCollections(&meta.CollectionInfo{
			ID:           collectionID,
			DatabaseName: "default",
			Schema: &schemapb.CollectionSchema{
				StructArrayFields: []*schemapb.StructArrayFieldSchema{
					{
						FieldID: 100,
						Name:    "items",
						Fields: []*schemapb.FieldSchema{
							{
								FieldID:         101,
								Name:            "items[scores]",
								DataType:        schemapb.DataType_Array,
								ElementType:     schemapb.DataType_Int64,
								ElementNullable: true,
							},
						},
					},
				},
			},
		}),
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
				IndexName: "scores_idx",
				FieldID:   101,
				IndexParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: "INVERTED"},
				},
			},
		},
	}, collectionID, startBroadcaster, "snapshot")

	assert.ErrorIs(t, err, merr.ErrServiceNotReady)
	assert.False(t, broadcasterCalled)
}

func TestSnapshotManager_RestoreIndexes_MultiIndexPerFieldGate(t *testing.T) {
	ctx := context.Background()
	const collectionID = int64(100)

	newSM := func(t *testing.T) *Manager {
		mockBroker := broker.NewMockBroker(t)
		mockAllocator := allocator.NewMockAllocator(t)
		mockAllocator.EXPECT().AllocID(mock.Anything).Return(int64(1001), nil).Maybe()
		catalog := catalogmocks.NewGenericCatalog(t)
		metaStore := metacache.NewMetaStore(catalog)
		metaStore.PutCollection(&metacache.CollectionInfo{
			ID:           collectionID,
			DatabaseName: "default",
			Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{{FieldID: 101, Name: "scalar", DataType: schemapb.DataType_Int64}},
			},
		})
		return NewSnapshotManager(&meta.Meta{MetaStore: metaStore}, nil, nil, mockAllocator, nil, mockBroker, nil, nil)
	}

	// a snapshot that carries two indexes on one field: the same gate CreateIndex
	// applies has to hold here, or a restore would hand a segment with two indexes on
	// one field to a QueryNode that cannot load it
	twoIndexes := &snapshotstorage.SnapshotData{
		Indexes: []*indexpb.IndexInfo{
			{IndexName: "scalar_inverted", FieldID: 101, IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "INVERTED"}}},
			{IndexName: "scalar_bitmap", FieldID: 101, IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "BITMAP"}}},
		},
	}
	broadcasterCalled := false
	startBroadcaster := func(context.Context, int64, string) (broadcaster.BroadcastAPI, error) {
		broadcasterCalled = true
		return nil, merr.WrapErrServiceInternal("fixture stops the restore here")
	}

	t.Run("pending software upgrade gate (auto) refuses the restore as invalid", func(t *testing.T) {
		setMultiScalarIndex(t, "auto")
		broadcasterCalled = false
		sm := newSM(t)
		err := sm.RestoreIndexes(ctx, twoIndexes, collectionID, startBroadcaster, "snapshot")
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "creating multiple indexes on same field is not supported")
		assert.False(t, broadcasterCalled, "must be refused before broadcasting")
	})

	t.Run("switch off refuses the restore the way it always did", func(t *testing.T) {
		setMultiScalarIndex(t, "false")
		broadcasterCalled = false
		sm := newSM(t)
		err := sm.RestoreIndexes(ctx, twoIndexes, collectionID, startBroadcaster, "snapshot")
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "creating multiple indexes on same field is not supported")
		assert.False(t, broadcasterCalled, "must be refused before broadcasting")
	})

	t.Run("switch on allows the restore past the gate", func(t *testing.T) {
		setMultiScalarIndex(t, "true")
		broadcasterCalled = false
		sm := newSM(t)
		err := sm.RestoreIndexes(ctx, twoIndexes, collectionID, startBroadcaster, "snapshot")
		assert.True(t, broadcasterCalled)
		assert.NotErrorIs(t, err, merr.ErrParameterInvalid)
		assert.NotErrorIs(t, err, merr.ErrServiceNotReady)
	})

	t.Run("a single index per field is never gated", func(t *testing.T) {
		setMultiScalarIndex(t, "false")
		sm := newSM(t)
		broadcasterCalled = false
		err := sm.RestoreIndexes(ctx, &snapshotstorage.SnapshotData{
			Indexes: []*indexpb.IndexInfo{
				{IndexName: "scalar_inverted", FieldID: 101, IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "INVERTED"}}},
			},
		}, collectionID, startBroadcaster, "snapshot")
		assert.True(t, broadcasterCalled)
		assert.NotErrorIs(t, err, merr.ErrParameterInvalid)
		assert.NotErrorIs(t, err, merr.ErrServiceNotReady)
	})

	t.Run("later index preparation failure prevents broadcasting earlier indexes", func(t *testing.T) {
		setMultiScalarIndex(t, "true")
		mockBroker := broker.NewMockBroker(t)
		mockAllocator := allocator.NewMockAllocator(t)
		mockAllocator.EXPECT().AllocID(mock.Anything).Return(int64(2001), nil).Once()
		mockAllocator.EXPECT().AllocID(mock.Anything).Return(int64(2002), nil).Once()
		catalog := catalogmocks.NewGenericCatalog(t)
		metaStore := metacache.NewMetaStore(catalog)
		metaStore.PutCollection(&metacache.CollectionInfo{
			ID:           collectionID,
			DatabaseName: "default",
			Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{FieldID: 101, Name: "scalar", DataType: schemapb.DataType_Int64},
					{FieldID: 102, Name: "vec", DataType: schemapb.DataType_FloatVector},
				},
			},
		})
		sm := NewSnapshotManager(&meta.Meta{MetaStore: metaStore}, nil, nil, mockAllocator, nil, mockBroker, nil, nil)
		broadcasterCalled = false
		err := sm.RestoreIndexes(ctx, &snapshotstorage.SnapshotData{
			Indexes: []*indexpb.IndexInfo{
				{IndexName: "scalar_inverted", FieldID: 101, IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "INVERTED"}}},
				{IndexName: "vec_hidden", FieldID: 102, IndexParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: common.AutoIndexName},
					{Key: common.IndexVisibleKey, Value: "false"},
				}},
			},
		}, collectionID, startBroadcaster, "snapshot")
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), common.IndexVisibleKey)
		assert.False(t, broadcasterCalled, "must not broadcast earlier index when a later index fails preparation")
	})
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

func TestSnapshotManager_ValidateCMEKCompatibility_DatabaseNotFound(t *testing.T) {
	sm := &Manager{meta: meta.NewMetaWithDatabases()}
	data := &snapshotstorage.SnapshotData{Collection: &datapb.CollectionDescription{Schema: &schemapb.CollectionSchema{}}}
	err := sm.validateCMEKCompatibility(data, "target_db")
	require.ErrorIs(t, err, merr.ErrDatabaseNotFound)
	require.ErrorContains(t, err, "failed to describe target database")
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
	manager := newSnapshotExportManagerWithWorkers(t, context.Background(), nil, nil)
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
		meta, err := NewSnapshotExportMeta(context.Background(), catalog)
		require.NoError(t, err)
		catalog.beforeSave = func(*snapshotExportJobView) {
			events = append(events, "persist")
			cancel()
		}
		snapshotMeta := &SnapshotMeta{}
		snapshotManager := &Manager{snapshotMeta: snapshotMeta, Allocator: allocatorTarget}
		manager := newSnapshotExportManagerWithWorkers(t, context.Background(), meta, snapshotManager)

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
		job, ok := meta.GetJob(jobID)
		require.True(t, ok)
		assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobPending, job.record.GetState())
		assert.Equal(t, int64(7001), job.record.GetPinId())
		assert.NotEmpty(t, job.record.GetExternalSpec())
		const targetPrefix = "s3://target-bucket/export-root/exports/"
		require.True(t, strings.HasPrefix(job.record.GetTargetS3Path(), targetPrefix))
		_, parseErr := uuid.Parse(strings.TrimPrefix(job.record.GetTargetS3Path(), targetPrefix))
		require.NoError(t, parseErr)

		reloadedMeta, err := NewSnapshotExportMeta(context.Background(), catalog)
		require.NoError(t, err)
		reloadedJob, ok := reloadedMeta.GetJob(jobID)
		require.True(t, ok)
		assert.Equal(t, job.record.GetTargetS3Path(), reloadedJob.record.GetTargetS3Path())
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
		meta, err := NewSnapshotExportMeta(context.Background(), catalog)
		require.NoError(t, err)
		snapshotManager := &Manager{snapshotMeta: &SnapshotMeta{}, Allocator: allocatorTarget}
		manager := newSnapshotExportManagerWithWorkers(t, context.Background(), meta, snapshotManager)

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
		_, ok := meta.GetJob(9001)
		assert.False(t, ok)
	})

	t.Run("uncertain persistence failure drops landed orphan before releasing pin", func(t *testing.T) {
		mockValidate := mockey.Mock(snapshotstorage.ValidateForeignStorageRequest).Return(nil).Build()
		defer mockValidate.UnPatch()
		mockGetSnapshot := mockey.Mock((*SnapshotMeta).GetSnapshot).Return(
			&datapb.SnapshotInfo{Id: 1, CollectionId: 100, Name: "snapshot-1"}, nil).Build()
		defer mockGetSnapshot.UnPatch()
		mockPin := mockey.Mock((*SnapshotMeta).PinSnapshot).Return(int64(7001), 1, nil).Build()
		defer mockPin.UnPatch()
		allocatorTarget := &restoreAllocatorTarget{}
		mockAlloc := mockey.Mock((*restoreAllocatorTarget).AllocID).Return(typeutil.UniqueID(9001), nil).Build()
		defer mockAlloc.UnPatch()

		catalog := newSnapshotExportCatalogFake()
		// Simulate an ambiguous etcd write that actually landed in storage before failing.
		mockSave := mockey.Mock((*snapshotExportCatalogFake).SaveExportSnapshotJob).To(
			func(c *snapshotExportCatalogFake, _ context.Context, job *datapb.ExportSnapshotJob) error {
				c.mu.Lock()
				c.jobs[job.GetJobId()] = proto.Clone(job).(*datapb.ExportSnapshotJob)
				c.mu.Unlock()
				return errors.New("etcd rpc timeout after commit")
			}).Build()
		defer mockSave.UnPatch()

		var unpinObservedOrphan bool
		unpinCalled := false
		mockUnpin := mockey.Mock((*SnapshotMeta).UnpinSnapshot).To(
			func(_ *SnapshotMeta, _ context.Context, pinID int64) (int64, string, int, error) {
				unpinCalled = true
				assert.Equal(t, int64(7001), pinID)
				catalog.mu.Lock()
				_, unpinObservedOrphan = catalog.jobs[9001]
				catalog.mu.Unlock()
				return 100, "snapshot-1", 0, nil
			}).Build()
		defer mockUnpin.UnPatch()

		meta, err := NewSnapshotExportMeta(context.Background(), catalog)
		require.NoError(t, err)
		snapshotManager := &Manager{snapshotMeta: &SnapshotMeta{}, Allocator: allocatorTarget}
		manager := newSnapshotExportManagerWithWorkers(t, context.Background(), meta, snapshotManager)

		jobID, err := manager.Submit(
			context.Background(),
			100,
			"snapshot-1",
			"default",
			"collection-1",
			"s3://target-bucket/export-root",
			`{"extfs":{"access_key_id":"AK","access_key_value":"SK"}}`,
		)
		require.Error(t, err)
		assert.Zero(t, jobID)
		assert.True(t, unpinCalled)
		assert.False(t, unpinObservedOrphan, "orphan job must be removed from catalog before releasing its source pin")
		reloaded, err := NewSnapshotExportMeta(context.Background(), catalog)
		require.NoError(t, err)
		assert.Empty(t, reloaded.GetJobs())
	})

	t.Run("uncertain persistence failure skips unpin when drop fails", func(t *testing.T) {
		mockValidate := mockey.Mock(snapshotstorage.ValidateForeignStorageRequest).Return(nil).Build()
		defer mockValidate.UnPatch()
		mockGetSnapshot := mockey.Mock((*SnapshotMeta).GetSnapshot).Return(
			&datapb.SnapshotInfo{Id: 1, CollectionId: 100, Name: "snapshot-1"}, nil).Build()
		defer mockGetSnapshot.UnPatch()
		mockPin := mockey.Mock((*SnapshotMeta).PinSnapshot).Return(int64(7001), 1, nil).Build()
		defer mockPin.UnPatch()
		unpinCalled := false
		mockUnpin := mockey.Mock((*SnapshotMeta).UnpinSnapshot).To(
			func(_ *SnapshotMeta, _ context.Context, _ int64) (int64, string, int, error) {
				unpinCalled = true
				return 100, "snapshot-1", 0, nil
			}).Build()
		defer mockUnpin.UnPatch()
		allocatorTarget := &restoreAllocatorTarget{}
		mockAlloc := mockey.Mock((*restoreAllocatorTarget).AllocID).Return(typeutil.UniqueID(9001), nil).Build()
		defer mockAlloc.UnPatch()

		catalog := newSnapshotExportCatalogFake()
		catalog.saveErr = errors.New("etcd unavailable")
		catalog.dropErr = errors.New("etcd still unavailable")
		meta, err := NewSnapshotExportMeta(context.Background(), catalog)
		require.NoError(t, err)
		snapshotManager := &Manager{snapshotMeta: &SnapshotMeta{}, Allocator: allocatorTarget}
		manager := newSnapshotExportManagerWithWorkers(t, context.Background(), meta, snapshotManager)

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
		assert.False(t, unpinCalled, "must not release source pin while catalog presence of job is still uncertain")
	})

	t.Run("prepareWorkerRequest resolves only the held generation", func(t *testing.T) {
		nowMs := time.Now().UnixMilli()
		for _, tc := range []struct {
			name string
			info *datapb.SnapshotInfo
		}{
			{
				name: "active pin on a retired generation",
				info: &datapb.SnapshotInfo{
					Id: 1, CollectionId: 100, Name: "snapshot-1", S3Location: "files/snapshots/100/metadata/1.json",
					State: datapb.SnapshotState_SnapshotStateDeleting, PinIds: []int64{7001},
				},
			},
			{
				name: "missing pin",
				info: &datapb.SnapshotInfo{Id: 1, CollectionId: 100, Name: "snapshot-1", S3Location: "files/snapshots/100/metadata/1.json"},
			},
			{
				name: "expired pin",
				info: &datapb.SnapshotInfo{
					Id:            1,
					CollectionId:  100,
					Name:          "snapshot-1",
					S3Location:    "files/snapshots/100/metadata/1.json",
					PinIds:        []int64{7001},
					PinExpireAtMs: map[int64]int64{7001: nowMs - 1000},
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				sm := CreateTestSnapshotMeta(t)
				t.Cleanup(sm.Close)
				sm.pinMu.Lock()
				sm.swapSnapshotInfoLocked(nil, tc.info)
				sm.pinMu.Unlock()
				InsertTestSnapshot(sm, &datapb.SnapshotInfo{
					Id: 2, CollectionId: 100, Name: "snapshot-1", S3Location: "files/snapshots/100/metadata/2.json",
					State: datapb.SnapshotState_SnapshotStateCommitted,
				}, nil, nil)
				job := &snapshotExportJobView{
					record: &datapb.ExportSnapshotJob{
						JobId:        9001,
						CollectionId: 100,
						SnapshotName: "snapshot-1",
						TargetS3Path: "s3://target-bucket/export-root",
						State:        datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting,
						DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli()),
						PinId:        7001,
					},
				}
				meta, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(job))
				require.NoError(t, err)
				manager := newSnapshotExportManagerWithWorkers(t, t.Context(), meta, &Manager{snapshotMeta: sm})
				prepared, err := manager.prepareWorkerRequest(t.Context(), job)
				if tc.info.GetState() == datapb.SnapshotState_SnapshotStateDeleting {
					require.NoError(t, err)
					require.EqualValues(t, 1, prepared.record.GetCopyRequest().GetSnapshotId())
					require.Equal(t, tc.info.GetS3Location(), prepared.record.GetCopyRequest().GetSnapshotMetadataPath())
					return
				}
				require.Error(t, err)
				assert.Contains(t, err.Error(), "pin 7001 is no longer active")
			})
		}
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
		meta, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake())
		require.NoError(t, err)
		manager := newSnapshotExportManagerWithWorkers(t, context.Background(), meta, &Manager{
			snapshotMeta: &SnapshotMeta{},
			Allocator:    &restoreAllocatorTarget{},
		})
		return manager, meta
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
	assert.NotEqual(t, jobA.record.GetTargetS3Path(), jobB.record.GetTargetS3Path())
	assert.True(t, strings.HasPrefix(jobA.record.GetTargetS3Path(), "s3://bucket/export-root/exports/"))
	assert.True(t, strings.HasPrefix(jobB.record.GetTargetS3Path(), "s3://bucket/export-root/exports/"))
}

func waitForSnapshotExportJobState(
	t *testing.T,
	meta *snapshotExportMeta,
	jobID int64,
	state datapb.ExportSnapshotJobState,
) *snapshotExportJobView {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		job, ok := meta.GetJob(jobID)
		if ok && job.record.GetState() == state {
			return job
		}
		time.Sleep(10 * time.Millisecond)
	}
	job, _ := meta.GetJob(jobID)
	require.Equal(t, state, job.record.GetState())
	return job
}

func preparePublishingSnapshotExportJob(
	t *testing.T,
	targetCM storage.ChunkManager,
	targetRoot string,
	jobID int64,
) *snapshotExportJobView {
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
	info := proto.Clone(snapshot.SnapshotInfo).(*datapb.SnapshotInfo)
	info.PinIds, info.PinExpireAtMs = nil, nil
	info.S3Location = metadataPath
	err := snapshotstorage.NewSnapshotWriter(targetCM).PrepareMetadataWithStaging(context.Background(), &datapb.SnapshotMetadata{
		FormatVersion: snapshotstorage.SnapshotFormatVersion, SnapshotInfo: info, Collection: snapshot.Collection,
		Layout: datapb.SnapshotLayout_SnapshotLayoutSelfContained,
	}, metadataPath, snapshotstorage.GetSnapshotStagingMetadataPath(targetRoot))
	require.NoError(t, err)
	return &snapshotExportJobView{
		record: &datapb.ExportSnapshotJob{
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
			TotalBytes:          0,
		},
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
	snapshot.SnapshotInfo.PinIds = []int64{7001}
	snapshot.SegmentIDs = []int64{1001}
	snapshot.Indexes = nil
	snapshot.Segments[0].Binlogs = []*datapb.FieldBinlog{{
		FieldID: 1,
		Binlogs: []*datapb.Binlog{{LogID: 1, LogPath: sourcePath}},
	}}
	clearSegmentNonInsertFiles(snapshot.Segments[0])

	targetStore := newSnapshotExporterStoreMock(t, func(copyCtx context.Context, _, src, _, dst string) error {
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
		TargetStore:          targetStore,
	}, nil).Build()
	defer mockResolve.UnPatch()
	mockRead := mockey.Mock((*Manager).ReadSnapshotData).Return(snapshot, nil).Build()
	defer mockRead.UnPatch()
	mockUnpin := mockey.Mock((*SnapshotMeta).UnpinSnapshot).Return(int64(100), "snapshot-1", 0, nil).Build()
	defer mockUnpin.UnPatch()

	job := &snapshotExportJobView{
		record: &datapb.ExportSnapshotJob{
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
		},
	}
	catalog := newSnapshotExportCatalogFake(job)
	meta, err := NewSnapshotExportMeta(ctx, catalog)
	require.NoError(t, err)
	snapshotManager := &Manager{snapshotMeta: &SnapshotMeta{chunkManager: sourceCM}}
	manager := newSnapshotExportManagerWithWorkers(t, ctx, meta, snapshotManager)
	manager.Start()
	defer manager.Close()

	completed := waitForSnapshotExportJobState(t, meta, job.record.GetJobId(), datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted)
	assert.Equal(t, int32(100), completed.record.GetProgress())
	assert.Equal(t, int64(2), completed.record.GetTotalFiles())
	assert.Equal(t, int64(2), completed.record.GetCopiedFiles())
	assert.Empty(t, completed.record.GetExternalSpec())
	assert.NotEmpty(t, completed.record.GetSnapshotMetadataUri())
	exists, err := targetCM.Exist(ctx, completed.record.GetSnapshotMetadataUri())
	require.NoError(t, err)
	assert.True(t, exists)
	targetRoot = completed.record.GetTargetS3Path()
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
		if exportedPath == exportedPaths[0] {
			expectedTotalBytes += size
		}
	}
	assert.Equal(t, expectedTotalBytes, completed.record.GetTotalBytes())

	info, err := manager.GetJobInfo(job.record.GetJobId())
	require.NoError(t, err)
	assert.Equal(t, int32(100), info.GetProgress())
	assert.Equal(t, completed.record.GetSnapshotMetadataUri(), info.GetSnapshotMetadataUri())
	assert.Equal(t, completed.record.GetTotalBytes(), info.GetTotalBytes())
}

func TestSnapshotExportManager_ReplaysGenerationAfterWorkerLoss(t *testing.T) {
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
	snapshot.SnapshotInfo.PinIds = []int64{7001}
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
	targetStore := newSnapshotExporterStoreMock(t, func(copyCtx context.Context, _, src, _, dst string) error {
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
	defer mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(&snapshotstorage.ResolvedForeignStorage{
		ForeignBucket:        "target-bucket",
		ForeignCM:            targetCM,
		ForeignStorageConfig: &indexpb.StorageConfig{},
		TargetStore:          targetStore,
	}, nil).Build().UnPatch()
	defer mockey.Mock((*Manager).ReadSnapshotData).Return(snapshot, nil).Build().UnPatch()

	job := &snapshotExportJobView{
		record: &datapb.ExportSnapshotJob{
			JobId:          9001,
			SnapshotName:   "snapshot-1",
			CollectionId:   100,
			DbName:         "default",
			CollectionName: "collection-1",
			TargetS3Path:   targetRoot,
			State:          datapb.ExportSnapshotJobState_ExportSnapshotJobPending,
			StartTime:      uint64(time.Now().UnixMilli()),
			DeadlineTime:   uint64(time.Now().Add(time.Minute).UnixMilli()),
		},
	}
	catalog := newSnapshotExportCatalogFake(job)
	meta, err := NewSnapshotExportMeta(ctx, catalog)
	require.NoError(t, err)
	snapshotManager := &Manager{snapshotMeta: &SnapshotMeta{chunkManager: sourceCM}}

	firstManager := newSnapshotExportManagerWithWorkers(t, ctx, meta, snapshotManager)
	firstManager.Start()
	select {
	case <-firstCopyDone:
	case <-time.After(3 * time.Second):
		require.FailNow(t, "first export copy did not complete")
	}
	firstManager.Close()

	interrupted, ok := meta.GetJob(job.record.GetJobId())
	require.True(t, ok)
	assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, interrupted.record.GetState())
	assert.Equal(t, int64(0), interrupted.record.GetCopyCursor())
	assert.Equal(t, int64(0), interrupted.record.GetCopiedFiles())
	assert.Equal(t, int32(5), interrupted.record.GetProgress())

	phase.Store(1)
	recoveredManager := newSnapshotExportManagerWithWorkers(t, ctx, meta, snapshotManager)
	recoveredManager.Start()
	defer recoveredManager.Close()
	completed := waitForSnapshotExportJobState(
		t,
		meta,
		job.record.GetJobId(),
		datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted,
	)
	assert.Equal(t, int64(3), completed.record.GetTotalFiles())
	assert.Equal(t, int64(3), completed.record.GetCopiedFiles())
	assert.Equal(t, int32(100), completed.record.GetProgress())
	assert.Equal(t, int32(2), recoveryCalls.Load(), "recovery copies data; Avro is generated separately")
}

func TestSnapshotExportManager_GetJobInfoHidesUnpublishedMetadata(t *testing.T) {
	job := &snapshotExportJobView{
		record: &datapb.ExportSnapshotJob{
			JobId:               9001,
			SnapshotName:        "snapshot-1",
			State:               datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing,
			Progress:            99,
			SnapshotMetadataUri: "s3://bucket/root/snapshots/100/metadata/1.json",
			TotalBytes:          128,
			StartTime:           uint64(time.Now().Add(-time.Second).UnixMilli()),
		},
	}
	meta, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(job))
	require.NoError(t, err)
	manager := newSnapshotExportManagerWithWorkers(t, context.Background(), meta, nil)

	info, err := manager.GetJobInfo(job.record.GetJobId())
	require.NoError(t, err)
	assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing, info.GetState())
	assert.Empty(t, info.GetSnapshotMetadataUri())
	assert.Zero(t, info.GetTotalBytes())
	assert.GreaterOrEqual(t, info.GetTimeCost(), uint64(1000))
}

func TestSnapshotExportManager_TimeoutDoesNotScheduleJob(t *testing.T) {
	job := &snapshotExportJobView{
		record: &datapb.ExportSnapshotJob{
			JobId:        9001,
			ExternalSpec: `{"extfs":{"access_key_value":"secret"}}`,
			State:        datapb.ExportSnapshotJobState_ExportSnapshotJobPending,
			StartTime:    uint64(time.Now().Add(-time.Hour).UnixMilli()),
			DeadlineTime: uint64(time.Now().Add(-time.Second).UnixMilli()),
		},
	}
	catalog := newSnapshotExportCatalogFake(job)
	meta, err := NewSnapshotExportMeta(context.Background(), catalog)
	require.NoError(t, err)
	manager := newSnapshotExportManagerWithWorkers(t, context.Background(), meta, nil)

	manager.checker.check()

	failed, ok := meta.GetJob(job.record.GetJobId())
	require.True(t, ok)
	assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobFailed, failed.record.GetState())
	assert.Equal(t, "snapshot export job timed out", failed.record.GetReason())
	assert.Empty(t, failed.record.GetExternalSpec())
	manager.runningMu.Lock()
	assert.Empty(t, manager.running)
	manager.runningMu.Unlock()
}

func TestSnapshotExportManager_DoesNotPublishAfterDeadline(t *testing.T) {
	job := &snapshotExportJobView{
		record: &datapb.ExportSnapshotJob{
			JobId:        9001,
			State:        datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting,
			DeadlineTime: uint64(time.Now().Add(-time.Second).UnixMilli()),
		},
	}
	catalog := newSnapshotExportCatalogFake(job)
	meta, err := NewSnapshotExportMeta(context.Background(), catalog)
	require.NoError(t, err)

	manager := newSnapshotExportManagerWithWorkers(t, context.Background(), meta, nil)
	err = manager.executeJob(context.Background(), job.record.GetJobId())
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.True(t, manager.failJob(job.record.GetJobId(), "snapshot export job timed out"))

	failed, ok := meta.GetJob(job.record.GetJobId())
	require.True(t, ok)
	assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobFailed, failed.record.GetState())
}

func TestSnapshotExportManager_ReplaysPublishingAfterCompletionPersistenceFailure(t *testing.T) {
	targetRoot := path.Join(t.TempDir(), "export-root")
	targetCM := storage.NewLocalChunkManager(objectstorage.RootPath(path.Dir(targetRoot)))
	job := preparePublishingSnapshotExportJob(t, targetCM, targetRoot, 9001)
	job.record.ExternalSpec = `{"extfs":{"access_key_id":"AK","access_key_value":"SK"}}`
	job.record.CopyRequest = &datapb.SnapshotExportCopyRequest{SourceStorageConfig: &indexpb.StorageConfig{Address: "frozen-endpoint", BucketName: "frozen-bucket", AccessKeyID: "frozen-key", SecretAccessKey: "frozen-secret"}, ExternalSpec: "frozen-spec"}
	catalog := newSnapshotExportCatalogFake(job)
	meta, err := NewSnapshotExportMeta(context.Background(), catalog)
	require.NoError(t, err)
	manager := newSnapshotExportManagerWithWorkers(t, context.Background(), meta, nil)
	defer mockey.Mock(snapshotstorage.ResolveForeignStorage).To(func(_ context.Context, cfg *objectstorage.Config, direction snapshotstorage.Direction, target, spec string) (*snapshotstorage.ResolvedForeignStorage, error) {
		require.Equal(t, "frozen-endpoint", cfg.Address)
		require.Equal(t, "frozen-bucket", cfg.BucketName)
		require.Equal(t, "frozen-key", cfg.AccessKeyID)
		require.Equal(t, "frozen-secret", cfg.SecretAccessKeyID)
		require.Equal(t, "frozen-spec", spec)
		require.Equal(t, job.record.GetTargetS3Path(), target)
		require.Equal(t, snapshotstorage.DirectionExport, direction)
		return &snapshotstorage.ResolvedForeignStorage{ForeignCM: targetCM}, nil
	}).Build().UnPatch()
	mockRead := mockey.Mock((*Manager).ReadSnapshotData).To(
		func(*Manager, context.Context, int64, string) (*snapshotstorage.SnapshotData, error) {
			require.FailNow(t, "Publishing recovery must not read the source snapshot")
			return nil, nil
		}).Build()
	defer mockRead.UnPatch()
	catalog.saveErr = errors.New("catalog unavailable")
	manager.wg.Add(1)
	manager.runJob(context.Background(), job.record.GetJobId())

	publishing, ok := meta.GetJob(job.record.GetJobId())
	require.True(t, ok)
	assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing, publishing.record.GetState())
	assert.Equal(t, int32(99), publishing.record.GetProgress())
	assert.Equal(t, job.record.GetSnapshotMetadataUri(), publishing.record.GetSnapshotMetadataUri())
	assert.Equal(t, job.record.GetTotalBytes(), publishing.record.GetTotalBytes())
	assert.NotEmpty(t, publishing.record.GetExternalSpec())
	finalData, err := targetCM.Read(context.Background(), job.record.GetSnapshotMetadataUri())
	require.NoError(t, err)
	assert.NotEmpty(t, finalData)
	catalog.mu.Lock()
	catalog.saveErr = nil
	catalog.mu.Unlock()
	manager.wg.Add(1)
	manager.runJob(context.Background(), job.record.GetJobId())

	completed, ok := meta.GetJob(job.record.GetJobId())
	require.True(t, ok)
	assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted, completed.record.GetState())
	assert.Equal(t, int32(100), completed.record.GetProgress())
	assert.Equal(t, job.record.GetTotalBytes(), completed.record.GetTotalBytes())
	assert.Empty(t, completed.record.GetExternalSpec())
	require.Nil(t, completed.record.GetCopyRequest())
	assert.Equal(t, job.record.GetSnapshotMetadataUri(), completed.record.GetSnapshotMetadataUri())
}

func TestSnapshotExportManager_PublishingStagingFailures(t *testing.T) {
	// SnapshotWriter tests missing/corrupt objects and provider failures.
	// The manager only distinguishes permanent failure from retryable publication.
	for _, permanent := range []bool{false, true} {
		t.Run(fmt.Sprintf("permanent-%t", permanent), func(t *testing.T) {
			targetRoot := path.Join(t.TempDir(), "export-root")
			targetCM := storage.NewLocalChunkManager(objectstorage.RootPath(path.Dir(targetRoot)))
			job := preparePublishingSnapshotExportJob(t, targetCM, targetRoot, 9001)
			meta, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(job))
			require.NoError(t, err)
			manager := newSnapshotExportManagerWithWorkers(t, context.Background(), meta, nil)
			defer mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(&snapshotstorage.ResolvedForeignStorage{
				ForeignBucket: "target-bucket", ForeignCM: targetCM,
			}, nil).Build().UnPatch()
			failure := merr.ErrIoTooManyRequests
			if permanent {
				failure = merr.ErrDataIntegrity
			}
			defer mockey.Mock((*snapshotstorage.SnapshotWriter).CommitStagedMetadata).Return(int64(0), failure).Build().UnPatch()
			manager.wg.Add(1)
			manager.runJob(context.Background(), job.record.GetJobId())
			current, ok := meta.GetJob(job.record.GetJobId())
			require.True(t, ok)
			if permanent {
				require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobFailed, current.record.State)
				require.NotEmpty(t, current.record.Reason)
			} else {
				require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing, current.record.State)
				require.Empty(t, current.record.Reason)
			}
		})
	}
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
	snapshot.SnapshotInfo.PinIds = []int64{7001}
	snapshot.SegmentIDs = []int64{1001}
	snapshot.Indexes = nil
	snapshot.Segments[0].Binlogs = []*datapb.FieldBinlog{{
		FieldID: 1,
		Binlogs: []*datapb.Binlog{{LogID: 1, LogPath: sourcePath}},
	}}
	clearSegmentNonInsertFiles(snapshot.Segments[0])

	copyStarted := make(chan struct{})
	releaseCopy := make(chan struct{})
	targetStore := newSnapshotExporterStoreMock(t, func(_ context.Context, _, src, _, dst string) error {
		if src == sourcePath {
			close(copyStarted)
			<-releaseCopy
		}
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
		TargetStore:          targetStore,
	}, nil).Build()
	defer mockResolve.UnPatch()
	mockRead := mockey.Mock((*Manager).ReadSnapshotData).Return(snapshot, nil).Build()
	defer mockRead.UnPatch()

	job := &snapshotExportJobView{
		record: &datapb.ExportSnapshotJob{
			JobId:          9001,
			SnapshotName:   "snapshot-1",
			CollectionId:   100,
			DbName:         "default",
			CollectionName: "collection-1",
			TargetS3Path:   targetRoot,
			State:          datapb.ExportSnapshotJobState_ExportSnapshotJobPending,
			StartTime:      uint64(time.Now().UnixMilli()),
			DeadlineTime:   uint64(time.Now().Add(time.Minute).UnixMilli()),
		},
	}
	meta, err := NewSnapshotExportMeta(ctx, newSnapshotExportCatalogFake(job))
	require.NoError(t, err)
	manager := newSnapshotExportManagerWithWorkers(t,
		ctx,
		meta,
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
	case <-time.After(5 * time.Second):
		require.FailNow(t, "snapshot export copy did not start")
	}
	// Expire only after copying starts; fixture setup must not consume the deadline.
	_, _, err = meta.UpdateJob(ctx, job.record.GetJobId(), func(latest *snapshotExportJobView) (bool, error) {
		latest.record.DeadlineTime = uint64(time.Now().Add(-time.Second).UnixMilli())
		return false, nil
	})
	require.NoError(t, err)
	manager.Wake()
	failed := waitForSnapshotExportJobState(
		t,
		meta,
		job.record.GetJobId(),
		datapb.ExportSnapshotJobState_ExportSnapshotJobFailed,
	)
	assert.Zero(t, failed.record.GetTotalFiles(), "intermediate totals are volatile")
	assert.Zero(t, failed.record.GetCopyCursor())
	assert.Zero(t, failed.record.GetCopiedFiles())
	assert.Equal(t, int32(5), failed.record.GetProgress())
	assert.Empty(t, failed.record.GetSnapshotMetadataUri())

	releaseBlockedCopy()
	manager.Close()
	latest, ok := meta.GetJob(job.record.GetJobId())
	require.True(t, ok)
	assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobFailed, latest.record.GetState())
	assert.Zero(t, latest.record.GetCopyCursor())
	_, metadataPath := snapshotstorage.GetSnapshotPaths(targetRoot, 100, 1)
	metadataExists, err := targetCM.Exist(ctx, metadataPath)
	require.NoError(t, err)
	assert.False(t, metadataExists)
}

func TestSnapshotExportManager_PersistenceFailureWaitsForReconcileTick(t *testing.T) {
	job := &snapshotExportJobView{
		record: &datapb.ExportSnapshotJob{
			JobId:        9001,
			State:        datapb.ExportSnapshotJobState_ExportSnapshotJobPending,
			StartTime:    uint64(time.Now().UnixMilli()),
			DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli()),
		},
	}
	meta, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(job))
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

	manager := newSnapshotExportManagerWithWorkers(t, context.Background(), meta, nil)
	manager.Start()
	select {
	case <-firstAttempt:
	case <-time.After(time.Second):
		require.FailNow(t, "snapshot export worker did not start")
	}
	time.Sleep(100 * time.Millisecond)
	manager.Close()

	assert.Equal(t, int32(1), attempts.Load())
	current, ok := meta.GetJob(job.record.GetJobId())
	require.True(t, ok)
	assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, current.record.GetState())
}

func TestSnapshotExportManager_ConcurrencyAndShutdownRecovery(t *testing.T) {
	key := Params.DataCoordCfg.SnapshotExportMaxConcurrentJobs.Key
	defer Params.Reset(key)

	t.Run("enforces max concurrent limit", func(t *testing.T) {
		Params.Save(key, "1")
		now := time.Now()
		catalog := newSnapshotExportCatalogFake(
			&snapshotExportJobView{
				record: &datapb.ExportSnapshotJob{
					JobId:        9001,
					State:        datapb.ExportSnapshotJobState_ExportSnapshotJobPending,
					StartTime:    uint64(now.UnixMilli()),
					DeadlineTime: uint64(now.Add(time.Minute).UnixMilli()),
				},
			},
			&snapshotExportJobView{
				record: &datapb.ExportSnapshotJob{
					JobId:        9002,
					State:        datapb.ExportSnapshotJobState_ExportSnapshotJobPending,
					StartTime:    uint64(now.Add(time.Millisecond).UnixMilli()),
					DeadlineTime: uint64(now.Add(time.Minute).UnixMilli()),
				},
			},
		)
		meta, err := NewSnapshotExportMeta(context.Background(), catalog)
		require.NoError(t, err)
		started := make(chan int64, 2)
		mockExecute := mockey.Mock((*SnapshotExportManager).executeJob).To(
			func(_ *SnapshotExportManager, workerCtx context.Context, jobID int64) error {
				started <- jobID
				<-workerCtx.Done()
				return workerCtx.Err()
			}).Build()
		defer mockExecute.UnPatch()
		manager := newSnapshotExportManagerWithWorkers(t, context.Background(), meta, nil)
		defer manager.Close()
		manager.Start()

		select {
		case jobID := <-started:
			assert.Equal(t, int64(9001), jobID)
		case <-time.After(time.Second):
			require.FailNow(t, "snapshot export worker did not start")
		}
		manager.checker.check()
		select {
		case <-started:
			require.FailNow(t, "job concurrency limit was exceeded")
		case <-time.After(100 * time.Millisecond):
		}

		manager.Close()
		first, ok := meta.GetJob(9001)
		require.True(t, ok)
		assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, first.record.GetState())
		second, ok := meta.GetJob(9002)
		require.True(t, ok)
		assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobPending, second.record.GetState())
	})

	t.Run("prioritizes publishing and executing jobs ahead of pending", func(t *testing.T) {
		Params.Save(key, "1")
		now := time.Now()
		catalog := newSnapshotExportCatalogFake(
			&snapshotExportJobView{
				record: &datapb.ExportSnapshotJob{
					JobId:        9101,
					State:        datapb.ExportSnapshotJobState_ExportSnapshotJobPending,
					StartTime:    uint64(now.UnixMilli()),
					DeadlineTime: uint64(now.Add(time.Minute).UnixMilli()),
				},
			},
			&snapshotExportJobView{
				record: &datapb.ExportSnapshotJob{
					JobId:        9102,
					State:        datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing,
					StartTime:    uint64(now.Add(time.Millisecond).UnixMilli()),
					DeadlineTime: uint64(now.Add(time.Minute).UnixMilli()),
				},
			},
		)
		meta, err := NewSnapshotExportMeta(context.Background(), catalog)
		require.NoError(t, err)
		started := make(chan int64, 2)
		mockExecute := mockey.Mock((*SnapshotExportManager).executeJob).To(
			func(_ *SnapshotExportManager, workerCtx context.Context, jobID int64) error {
				started <- jobID
				<-workerCtx.Done()
				return workerCtx.Err()
			}).Build()
		defer mockExecute.UnPatch()
		manager := newSnapshotExportManagerWithWorkers(t, context.Background(), meta, nil)
		defer manager.Close()
		manager.Start()

		select {
		case jobID := <-started:
			assert.Equal(t, int64(9102), jobID)
		case <-time.After(time.Second):
			require.FailNow(t, "publishing snapshot export worker did not start")
		}
		select {
		case <-started:
			require.FailNow(t, "job concurrency limit was exceeded")
		case <-time.After(100 * time.Millisecond):
		}
		manager.Close()
		pending, ok := meta.GetJob(9101)
		require.True(t, ok)
		assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobPending, pending.record.GetState())
	})

	t.Run("concurrent execution and shutdown recovery", func(t *testing.T) {
		Params.Save(key, "2")
		now := time.Now()
		catalog := newSnapshotExportCatalogFake(
			&snapshotExportJobView{
				record: &datapb.ExportSnapshotJob{
					JobId:        9001,
					State:        datapb.ExportSnapshotJobState_ExportSnapshotJobPending,
					StartTime:    uint64(now.UnixMilli()),
					DeadlineTime: uint64(now.Add(time.Minute).UnixMilli()),
				},
			},
			&snapshotExportJobView{
				record: &datapb.ExportSnapshotJob{
					JobId:        9002,
					State:        datapb.ExportSnapshotJobState_ExportSnapshotJobPending,
					StartTime:    uint64(now.Add(time.Millisecond).UnixMilli()),
					DeadlineTime: uint64(now.Add(time.Minute).UnixMilli()),
				},
			},
		)
		meta, err := NewSnapshotExportMeta(context.Background(), catalog)
		require.NoError(t, err)
		started := make(chan int64, 2)
		var attempts atomic.Int32
		mockExecute := mockey.Mock((*SnapshotExportManager).executeJob).To(
			func(_ *SnapshotExportManager, workerCtx context.Context, jobID int64) error {
				attempts.Add(1)
				started <- jobID
				<-workerCtx.Done()
				return workerCtx.Err()
			}).Build()
		defer mockExecute.UnPatch()
		manager := newSnapshotExportManagerWithWorkers(t, context.Background(), meta, nil)
		defer manager.Close()
		manager.Start()

		waitForBothJobs := func() {
			t.Helper()
			var jobIDs []int64
			for range 2 {
				select {
				case jobID := <-started:
					jobIDs = append(jobIDs, jobID)
				case <-time.After(time.Second):
					require.FailNow(t, "snapshot export jobs did not run concurrently")
				}
			}
			assert.ElementsMatch(t, []int64{9001, 9002}, jobIDs)
		}
		waitForBothJobs()
		// Reconciliation must not start another runner for an active job.
		manager.checker.check()
		manager.checker.check()
		assert.Equal(t, int32(2), attempts.Load())
		manager.runningMu.Lock()
		assert.Len(t, manager.running, 2)
		manager.runningMu.Unlock()

		manager.Close()
		for _, jobID := range []int64{9001, 9002} {
			job, ok := meta.GetJob(jobID)
			require.True(t, ok)
			assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, job.record.GetState())
		}
		assert.Empty(t, manager.running)

		// Reload durable Executing jobs and resume both after coordinator restart.
		recoveredMeta, err := NewSnapshotExportMeta(context.Background(), catalog)
		require.NoError(t, err)
		recovered := newSnapshotExportManagerWithWorkers(t, context.Background(), recoveredMeta, nil)
		defer recovered.Close()
		recovered.Start()
		waitForBothJobs()
		assert.Equal(t, int32(4), attempts.Load())
		recovered.Close()
		assert.Empty(t, recovered.running)
	})
}

func newPinnedSnapshotExport(t *testing.T, job *snapshotExportJobView) (*SnapshotExportManager, *snapshotExportCatalogFake, *snapshotPinTestCatalog) {
	t.Helper()
	ctx := context.Background()
	source := &datapb.SnapshotInfo{
		Id: 1, CollectionId: 100, Name: "test_snapshot", State: datapb.SnapshotState_SnapshotStateCommitted,
	}
	snapCatalog := &snapshotPinTestCatalog{GenericCatalog: newRestoreTestCatalog(t, source)}
	snapshots, err := NewSnapshotMeta(ctx, snapCatalog, nil)
	require.NoError(t, err)
	t.Cleanup(snapshots.Close)
	pinID, _, err := snapshots.PinSnapshot(ctx, source.CollectionId, source.Name, 600)
	require.NoError(t, err)
	job.record.CollectionId, job.record.SnapshotName, job.record.PinId = source.CollectionId, source.Name, pinID
	jobs := newSnapshotExportCatalogFake(job)
	m, _ := newSnapshotExportWorkerTestManager(t, jobs)
	m.snapshotManager = &Manager{snapshotMeta: snapshots}
	return m, jobs, snapCatalog
}

func TestSnapshotExportManager_TerminalCleanupAndRetention(t *testing.T) {
	key := Params.DataCoordCfg.SnapshotExportJobRetention.Key
	Params.Save(key, "60")
	defer Params.Reset(key)
	defer mockey.Mock((*SnapshotMeta).generatePinID).Return(int64(7001), nil).Build().UnPatch()
	job := &snapshotExportJobView{
		record: &datapb.ExportSnapshotJob{
			JobId:     9001,
			State:     datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted,
			StartTime: 1000,
			EndTime:   2000,
		},
	}
	manager, _, _ := newPinnedSnapshotExport(t, job)
	meta := manager.meta
	failedSave := mockey.Mock((*snapshotPinTestCatalog).Update).Return(rpctypes.ErrNoSpace).Build()
	manager.checker.recycleJob(job, uint64(time.Now().UnixMilli()))
	// Re-invoking with the stale pre-upgrade snapshot hits the already-persisted CleanupTime skip branch.
	manager.checker.recycleJob(job, uint64(time.Now().UnixMilli()))
	failedSave.UnPatch()
	stillPinned, ok := meta.GetJob(job.record.GetJobId())
	require.True(t, ok)
	require.Equal(t, int64(7001), stillPinned.record.GetPinId())
	require.True(t, manager.snapshotManager.snapshotMeta.IsPinActive(7001))
	hidden, err := manager.GetJobInfo(9001)
	require.NoError(t, err)
	require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing, hidden.GetState())
	require.Equal(t, uint64(1000), hidden.GetTimeCost())

	before := time.Now().Truncate(time.Millisecond)
	manager.checker.recycleJob(stillPinned, uint64(time.Now().UnixMilli()))
	cleaned, ok := meta.GetJob(job.record.GetJobId())
	require.True(t, ok)
	require.Zero(t, cleaned.record.GetPinId())
	require.Equal(t, uint64(2000), cleaned.record.GetEndTime())
	require.WithinRange(t, time.UnixMilli(int64(cleaned.record.GetCleanupTime())), before.Add(time.Minute), time.Now().Add(time.Minute))

	manager.checker.recycleJob(cleaned, cleaned.record.GetCleanupTime()-1)
	_, ok = meta.GetJob(job.record.GetJobId())
	require.True(t, ok)
	manager.checker.recycleJob(cleaned, cleaned.record.GetCleanupTime())
	_, ok = meta.GetJob(job.record.GetJobId())
	assert.False(t, ok)
}

func TestSnapshotExportChecker_LegacyJobWithoutEndTime(t *testing.T) {
	job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{
		JobId: 1, State: datapb.ExportSnapshotJobState_ExportSnapshotJobFailed,
	}}
	catalog := newSnapshotExportCatalogFake(job)
	m, meta := newSnapshotExportWorkerTestManager(t, catalog)

	m.checker.check()

	_, exists := meta.GetJob(1)
	require.True(t, exists)
	require.Contains(t, catalog.jobs, int64(1))
}

func TestSnapshotExportManager_TerminalVisibilityUntilUnpin(t *testing.T) {
	ctx := context.Background()
	Params.Save(Params.DataCoordCfg.SnapshotRestorePinTTLSeconds.Key, "600")
	defer Params.Reset(Params.DataCoordCfg.SnapshotRestorePinTTLSeconds.Key)
	Params.Save(Params.DataCoordCfg.SnapshotExportJobTimeout.Key, "30")
	defer Params.Reset(Params.DataCoordCfg.SnapshotExportJobTimeout.Key)
	Params.Save(Params.DataCoordCfg.SnapshotExportJobRetention.Key, "60")
	defer Params.Reset(Params.DataCoordCfg.SnapshotExportJobRetention.Key)
	for _, tc := range []struct {
		name           string
		terminal       datapb.ExportSnapshotJobState
		hidden         datapb.ExportSnapshotJobState
		progress       int32
		hiddenProgress int32
		copied         int64
		reason         string
	}{
		{
			name: "completed", terminal: datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted,
			hidden: datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing, progress: 100, hiddenProgress: 99, copied: 8,
		},
		{
			name: "failed", terminal: datapb.ExportSnapshotJobState_ExportSnapshotJobFailed,
			hidden: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, progress: 50, hiddenProgress: 50, copied: 4, reason: "copy failed",
		},
		{
			name: "failed at 100 percent", terminal: datapb.ExportSnapshotJobState_ExportSnapshotJobFailed,
			hidden: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, progress: 100, hiddenProgress: 99, copied: 8, reason: "publication failed",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var target storage.ChunkManager
			var job *snapshotExportJobView
			if tc.terminal == datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted {
				root := path.Join(t.TempDir(), "export")
				target = storage.NewLocalChunkManager(objectstorage.RootPath(path.Dir(root)))
				job = preparePublishingSnapshotExportJob(t, target, root, 1)
			} else {
				job = &snapshotExportJobView{
					record: &datapb.ExportSnapshotJob{
						JobId: 1, State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting,
						Progress: tc.progress, StartTime: uint64(time.Now().Add(-time.Second).UnixMilli()),
					},
					copyTasks: []*datapb.SnapshotExportCopyTask{{TaskId: 2, SegmentEnd: 1}},
				}
			}
			job.record.TotalFiles, job.record.CopiedFiles, job.record.CopyCursor = 8, tc.copied, tc.copied
			job.record.TotalBytes = 1234
			m, catalog, _ := newPinnedSnapshotExport(t, job)
			snapshots := m.snapshotManager.snapshotMeta
			expireAt, present := snapshots.PinExpireAtMs(job.record.PinId)
			require.True(t, present)
			require.Greater(t, expireAt, int64(0))
			if tc.terminal == datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted {
				require.NoError(t, m.completeSnapshotExportPublication(ctx, job, target, job.record.TargetS3Path))
			} else {
				require.True(t, m.failJob(1, tc.reason))
			}
			saved := catalog.jobs[1]
			require.Equal(t, tc.terminal, saved.GetState())
			require.Equal(t, uint64(expireAt)+uint64(time.Minute.Milliseconds()), saved.GetCleanupTime())
			require.True(t, snapshots.IsPinActive(job.record.PinId))
			pinnedBeforeCleanup, err := snapshots.HasActivePins(ctx, 100, job.record.SnapshotName)
			require.NoError(t, err)
			require.True(t, pinnedBeforeCleanup)
			hidden, err := m.GetJobInfo(1)
			require.NoError(t, err)
			require.Equal(t, tc.hidden, hidden.GetState())
			require.Equal(t, tc.hiddenProgress, hidden.GetProgress())
			require.Empty(t, hidden.GetSnapshotMetadataUri())
			require.Zero(t, hidden.GetTotalBytes())
			require.Empty(t, hidden.GetReason())
			require.Equal(t, tc.copied, hidden.GetCopiedFiles())
			require.EqualValues(t, 8, hidden.GetTotalFiles())
			require.Equal(t, saved.GetEndTime()-saved.GetStartTime(), hidden.GetTimeCost())

			before := time.Now().Truncate(time.Millisecond)
			m.inspector.inspectCleanup()
			m.checker.check()
			require.Zero(t, catalog.jobs[1].GetPinId())
			require.WithinRange(t, time.UnixMilli(int64(catalog.jobs[1].GetCleanupTime())), before.Add(time.Minute), time.Now().Add(time.Minute))
			require.Less(t, catalog.jobs[1].GetCleanupTime(), saved.GetCleanupTime())
			visible, err := m.GetJobInfo(1)
			require.NoError(t, err)
			require.Equal(t, tc.terminal, visible.GetState())
			require.Equal(t, tc.progress, visible.GetProgress())
			require.Equal(t, tc.reason, visible.GetReason())
			require.Equal(t, tc.copied, visible.GetCopiedFiles())
			require.EqualValues(t, 8, visible.GetTotalFiles())
			require.Equal(t, hidden.GetTimeCost(), visible.GetTimeCost())
			if tc.terminal == datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted {
				require.Equal(t, job.record.SnapshotMetadataUri, visible.GetSnapshotMetadataUri())
				require.EqualValues(t, 1234, visible.GetTotalBytes())
			} else {
				require.Empty(t, visible.GetSnapshotMetadataUri())
				require.Zero(t, visible.GetTotalBytes())
			}
			pinned, err := snapshots.HasActivePins(ctx, 100, job.record.SnapshotName)
			require.NoError(t, err)
			require.False(t, pinned)
			defer mockey.Mock((*snapshotstorage.SnapshotWriter).Drop).Return(nil).Build().UnPatch()
			require.NoError(t, snapshots.DropSnapshot(ctx, 100, job.record.SnapshotName))
		})
	}
}

func TestSnapshotExportManager_HiddenFailedPreservesShardProgress(t *testing.T) {
	newCompletedTasks := func() []*datapb.SnapshotExportCopyTask {
		return []*datapb.SnapshotExportCopyTask{
			{TaskId: 2, SegmentStart: 0, SegmentEnd: 1, Result: &datapb.SnapshotExportCopyResponse{TaskId: 2, State: datapb.ImportTaskStateV2_Completed, CopiedFiles: 40, TotalFiles: 40}},
			{TaskId: 3, SegmentStart: 1, SegmentEnd: 2, Result: &datapb.SnapshotExportCopyResponse{TaskId: 3, State: datapb.ImportTaskStateV2_Completed, CopiedFiles: 60, TotalFiles: 60}},
		}
	}
	for _, tc := range []struct {
		name           string
		recordState    datapb.ExportSnapshotJobState
		recordProgress int32
		recordCopied   int64
		recordTotal    int64
		copyTasks      func() []*datapb.SnapshotExportCopyTask
		hiddenProgress int32
		hiddenCopied   int64
		hiddenTotal    int64
		reason         string
	}{
		{
			name:           "finalization failed after shards completed",
			recordState:    datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting,
			recordProgress: 5,
			copyTasks:      newCompletedTasks,
			hiddenProgress: 95,
			hiddenCopied:   100,
			hiddenTotal:    100,
			reason:         "snapshot export job timed out",
		},
		{
			name:           "executing failed before shard results",
			recordState:    datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting,
			recordProgress: 5,
			copyTasks: func() []*datapb.SnapshotExportCopyTask {
				return []*datapb.SnapshotExportCopyTask{{TaskId: 2, SegmentEnd: 1}}
			},
			hiddenProgress: 5,
			reason:         "copy failed",
		},
		{
			name:           "publishing failed keeps finalized progress",
			recordState:    datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing,
			recordProgress: 99,
			recordCopied:   100,
			recordTotal:    100,
			copyTasks:      newCompletedTasks,
			hiddenProgress: 99,
			hiddenCopied:   100,
			hiddenTotal:    100,
			reason:         "publication timed out",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job := &snapshotExportJobView{
				record: &datapb.ExportSnapshotJob{
					JobId:       1,
					State:       tc.recordState,
					Progress:    tc.recordProgress,
					CopiedFiles: tc.recordCopied,
					TotalFiles:  tc.recordTotal,
					CopyCursor:  tc.recordCopied,
					StartTime:   uint64(time.Now().Add(-time.Second).UnixMilli()),
				},
				copyTasks: tc.copyTasks(),
			}
			m, _, _ := newPinnedSnapshotExport(t, job)
			require.True(t, m.failJob(1, tc.reason))

			hidden, err := m.GetJobInfo(1)
			require.NoError(t, err)
			require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, hidden.GetState())
			require.Equal(t, tc.hiddenProgress, hidden.GetProgress())
			require.Equal(t, tc.hiddenCopied, hidden.GetCopiedFiles())
			require.Equal(t, tc.hiddenTotal, hidden.GetTotalFiles())
			require.Empty(t, hidden.GetReason())

			m.inspector.inspectCleanup()
			m.checker.check()

			visible, err := m.GetJobInfo(1)
			require.NoError(t, err)
			require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobFailed, visible.GetState())
			require.Equal(t, tc.recordProgress, visible.GetProgress())
			require.Equal(t, tc.recordCopied, visible.GetCopiedFiles())
			require.Equal(t, tc.recordTotal, visible.GetTotalFiles())
			require.Equal(t, tc.reason, visible.GetReason())
		})
	}
}

func TestSnapshotExportManager_TimeoutWaitsForSourceRead(t *testing.T) {
	for _, tc := range []struct {
		name     string
		finalize bool
	}{
		{"preparing without tasks", false},
		{"finalizing after worker drain", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req, result := snapshotPreparedTaskFixture(1)
			req.TaskId = 0
			req.DeadlineTime = uint64(time.Now().Add(time.Minute).UnixMilli())
			job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{
				JobId: req.JobId, State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting,
				CopyRequest: req, DeadlineTime: req.DeadlineTime, CopyPlanComplete: tc.finalize,
			}}
			if tc.finalize {
				job.copyTasks = []*datapb.SnapshotExportCopyTask{{TaskId: result.TaskId, SegmentEnd: 1, Result: result}}
			}
			m, _, _ := newPinnedSnapshotExport(t, job)
			snapshots := m.snapshotManager.snapshotMeta
			defer mockey.Mock(storage.NewRemoteChunkManager).Return(&storage.RemoteChunkManager{}, nil).Build().UnPatch()
			resolved := &snapshotstorage.ResolvedForeignStorage{
				ForeignCM:            &struct{ storage.ChunkManager }{},
				ForeignBucket:        "bucket",
				ForeignStorageConfig: snapshotExportStorageConfig("bucket"),
			}
			defer mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(resolved, nil).Build().UnPatch()
			started := make(chan context.Context, 1)
			release := make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer mockey.Mock((*storage.RemoteChunkManager).Read).To(func(ctx context.Context, key string) ([]byte, error) {
				assert.Equal(t, req.SnapshotMetadataPath, key)
				started <- ctx
				<-release
				return nil, ctx.Err()
			}).Build().UnPatch()
			defer m.Close()
			defer unblock()

			m.checker.check()
			var readCtx context.Context
			select {
			case readCtx = <-started:
			case <-time.After(5 * time.Second):
				t.Fatal("source metadata read did not start")
			}
			updateSnapshotExportJob(t, m.ctx, m.meta, req.JobId, func(latest *snapshotExportJobView) {
				latest.record.DeadlineTime = uint64(time.Now().Add(-time.Second).UnixMilli())
			})
			m.checker.check()
			failed, ok := m.meta.GetJob(req.JobId)
			require.True(t, ok)
			require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobFailed, failed.record.State)
			require.ErrorIs(t, readCtx.Err(), context.Canceled)
			require.True(t, m.isRunning(req.JobId))
			if tc.finalize {
				require.Len(t, failed.copyTasks, 1)
				require.Zero(t, failed.copyTasks[0].NodeId)
				m.inspector.inspectCleanup()
				_, drained := m.inspector.drained.Load(req.JobId)
				require.True(t, drained)
				require.Len(t, m.wakeCh, 1)
				<-m.wakeCh
			} else {
				require.Empty(t, failed.copyTasks)
			}
			m.checker.check()
			require.True(t, snapshots.IsPinActive(job.record.PinId))
			hidden, err := m.GetJobInfo(req.JobId)
			require.NoError(t, err)
			require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, hidden.GetState())
			require.Empty(t, hidden.GetReason())
			if tc.finalize {
				require.EqualValues(t, 95, hidden.GetProgress())
				require.EqualValues(t, 1, hidden.GetCopiedFiles())
				require.EqualValues(t, 1, hidden.GetTotalFiles())
			}

			unblock()
			select {
			case <-m.wakeCh:
			case <-time.After(5 * time.Second):
				t.Fatal("terminal runner did not wake the checker on exit")
			}
			require.False(t, m.isRunning(req.JobId))
			m.checker.check()
			require.False(t, snapshots.IsPinActive(job.record.PinId))
			visible, err := m.GetJobInfo(req.JobId)
			require.NoError(t, err)
			require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobFailed, visible.GetState())
			require.Equal(t, "snapshot export job timed out", visible.GetReason())
		})
	}
}

func TestSnapshotExportManager_WorkerFailureCancelsRunner(t *testing.T) {
	req, _ := snapshotRangeTaskFixture(1)
	job := &snapshotExportJobView{
		record:    &datapb.ExportSnapshotJob{JobId: req.JobId, State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, CopyRequest: req},
		copyTasks: []*datapb.SnapshotExportCopyTask{{TaskId: req.TaskId, NodeId: 10, SegmentEnd: 1}},
	}
	m, _, _ := newPinnedSnapshotExport(t, job)
	started := make(chan context.Context, 1)
	defer mockey.Mock((*SnapshotExportManager).copyOnWorker).To(func(ctx context.Context, _ *snapshotExportJobView) error {
		started <- ctx
		<-ctx.Done()
		return ctx.Err()
	}).Build().UnPatch()
	defer m.Close()
	require.True(t, m.tryStartJob(req.JobId, 1))
	select {
	case ctx := <-started:
		require.False(t, m.updateFailedJob(req.JobId, "stale failure", false, false, req.TaskId+1))
		require.NoError(t, ctx.Err())
		worker := &snapshotExportCopyTask{manager: m, request: req}
		worker.fail(merr.ErrServiceUnavailable)
		require.ErrorIs(t, ctx.Err(), context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("runner did not start")
	}
	m.wg.Wait()
	failed, ok := m.meta.GetJob(req.JobId)
	require.True(t, ok)
	require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobFailed, failed.record.State)
	require.True(t, m.snapshotManager.snapshotMeta.IsPinActive(job.record.PinId))
}

func TestSnapshotExportManager_StartWakesCleanupBeforeTicker(t *testing.T) {
	ctx := context.Background()
	source := &datapb.SnapshotInfo{
		Id: 1, CollectionId: 100, Name: "test_snapshot", State: datapb.SnapshotState_SnapshotStateCommitted,
	}
	snapCatalog := &snapshotPinTestCatalog{GenericCatalog: newRestoreTestCatalog(t, source)}
	snapshots, err := NewSnapshotMeta(ctx, snapCatalog, nil)
	require.NoError(t, err)
	defer snapshots.Close()
	pinID, _, err := snapshots.PinSnapshot(ctx, source.CollectionId, source.Name, 600)
	require.NoError(t, err)

	root := path.Join(t.TempDir(), "export")
	target := storage.NewLocalChunkManager(objectstorage.RootPath(path.Dir(root)))
	job := preparePublishingSnapshotExportJob(t, target, root, 1)
	job.record.CollectionId, job.record.SnapshotName, job.record.PinId = source.CollectionId, source.Name, pinID
	job.copyTasks = []*datapb.SnapshotExportCopyTask{{TaskId: 2, SegmentEnd: 1}}

	jobs := newSnapshotExportCatalogFake()
	m, _ := newSnapshotExportWorkerTestManager(t, jobs)
	m.snapshotManager = &Manager{snapshotMeta: snapshots}
	initialCheckDone := make(chan struct{})
	checkOnce := sync.OnceFunc(func() { close(initialCheckDone) })
	var origCheck func(*snapshotExportChecker)
	defer mockey.Mock((*snapshotExportChecker).check).Origin(&origCheck).To(func(c *snapshotExportChecker) {
		origCheck(c)
		checkOnce()
	}).Build().UnPatch()
	initialCleanupDone := make(chan struct{})
	cleanupOnce := sync.OnceFunc(func() { close(initialCleanupDone) })
	var origCleanup func(*snapshotExportInspector)
	defer mockey.Mock((*snapshotExportInspector).inspectCleanup).Origin(&origCleanup).To(func(i *snapshotExportInspector) {
		origCleanup(i)
		cleanupOnce()
	}).Build().UnPatch()
	start := time.Now()
	m.Start()
	defer m.Close()

	select {
	case <-initialCheckDone:
	case <-time.After(5 * time.Second):
		t.Fatal("initial checker scan did not finish")
	}
	select {
	case <-initialCleanupDone:
	case <-time.After(5 * time.Second):
		t.Fatal("initial cleanup scan did not finish")
	}

	require.NoError(t, m.meta.CreateJob(ctx, job))

	require.NoError(t, m.completeSnapshotExportPublication(ctx, job, target, job.record.TargetS3Path))
	require.Eventually(t, func() bool {
		info, infoErr := m.GetJobInfo(1)
		return infoErr == nil && info.GetState() == datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted
	}, 600*time.Millisecond, 5*time.Millisecond)
	require.Less(t, time.Since(start), snapshotExportReconcileInterval)
	defer mockey.Mock((*snapshotstorage.SnapshotWriter).Drop).Return(nil).Build().UnPatch()
	require.NoError(t, snapshots.DropSnapshot(ctx, source.CollectionId, source.Name))
}

func TestSnapshotExportManager_DeleteOnlyGCWithoutSpace(t *testing.T) {
	t.Run("pin released but job save failed", func(t *testing.T) {
		Params.Save(Params.DataCoordCfg.SnapshotExportJobRetention.Key, "60")
		defer Params.Reset(Params.DataCoordCfg.SnapshotExportJobRetention.Key)
		job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{
			JobId: 1, State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting,
		}}
		m, catalog, snapCatalog := newPinnedSnapshotExport(t, job)
		require.True(t, m.failJob(1, "copy failed"))
		failed, ok := m.meta.GetJob(1)
		require.True(t, ok)
		cutoff := failed.record.GetCleanupTime()
		require.Greater(t, cutoff, failed.record.GetEndTime())
		catalog.saveErr = rpctypes.ErrNoSpace
		m.checker.recycleJob(failed, cutoff)
		require.False(t, m.snapshotManager.snapshotMeta.IsPinActive(job.record.PinId))
		visible, err := m.GetJobInfo(1)
		require.NoError(t, err)
		require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobFailed, visible.GetState())
		require.Equal(t, "copy failed", visible.GetReason())

		m.Close()
		reloadedSnapshots, err := NewSnapshotMeta(context.Background(), snapCatalog, nil)
		require.NoError(t, err)
		defer reloadedSnapshots.Close()
		require.False(t, reloadedSnapshots.IsPinActive(job.record.PinId))
		restarted, meta := newSnapshotExportTestManager(t, context.Background(), catalog, &Manager{snapshotMeta: reloadedSnapshots})
		defer restarted.Close()
		stale, ok := meta.GetJob(1)
		require.True(t, ok)
		require.Equal(t, job.record.PinId, stale.record.GetPinId())
		require.Equal(t, cutoff, stale.record.GetCleanupTime())
		restarted.checker.recycleJob(stale, cutoff-1)
		_, ok = meta.GetJob(1)
		require.True(t, ok)
		restarted.checker.recycleJob(stale, cutoff)
		_, ok = meta.GetJob(1)
		require.False(t, ok)
		require.Empty(t, catalog.jobs)
	})

	t.Run("hot-reloaded lower TTL preserves real pin expiry retention", func(t *testing.T) {
		Params.Save(Params.DataCoordCfg.SnapshotExportJobRetention.Key, "60")
		defer Params.Reset(Params.DataCoordCfg.SnapshotExportJobRetention.Key)
		Params.Save(Params.DataCoordCfg.SnapshotRestorePinTTLSeconds.Key, "600")
		defer Params.Reset(Params.DataCoordCfg.SnapshotRestorePinTTLSeconds.Key)
		Params.Save(Params.DataCoordCfg.SnapshotExportJobTimeout.Key, "30")
		defer Params.Reset(Params.DataCoordCfg.SnapshotExportJobTimeout.Key)
		job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{
			JobId: 1, State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting,
		}}
		m, _, _ := newPinnedSnapshotExport(t, job)
		expireAt, present := m.snapshotManager.snapshotMeta.PinExpireAtMs(job.record.PinId)
		require.True(t, present)

		Params.Save(Params.DataCoordCfg.SnapshotRestorePinTTLSeconds.Key, "300")
		Params.Save(Params.DataCoordCfg.SnapshotExportJobTimeout.Key, "10")
		require.Equal(t, 310*time.Second, snapshotExportPinTTL(10*time.Second))
		require.True(t, m.failJob(1, "copy failed"))
		failed, ok := m.meta.GetJob(1)
		require.True(t, ok)
		expectedCutoff := uint64(expireAt) + uint64(time.Minute.Milliseconds())
		require.Equal(t, expectedCutoff, failed.record.GetCleanupTime())
		require.Greater(t, failed.record.GetCleanupTime(), failed.record.GetEndTime()+uint64((370*time.Second).Milliseconds()))
	})

	t.Run("legacy job with expired pin preserves retention after expiry", func(t *testing.T) {
		Params.Save(Params.DataCoordCfg.SnapshotExportJobRetention.Key, "60")
		defer Params.Reset(Params.DataCoordCfg.SnapshotExportJobRetention.Key)
		const (
			endTimeMs   = uint64(1000)
			pinExpireMs = int64(20_000)
			retentionMs = uint64(60_000)
			cutoff      = uint64(pinExpireMs) + retentionMs
		)
		source := &datapb.SnapshotInfo{
			Id: 1, CollectionId: 100, Name: "legacy-expired", State: datapb.SnapshotState_SnapshotStateCommitted,
			PinIds: []int64{7001}, PinExpireAtMs: map[int64]int64{7001: pinExpireMs},
		}
		catalog := &snapshotPinTestCatalog{GenericCatalog: newRestoreTestCatalog(t, source)}
		snapshots, err := NewSnapshotMeta(context.Background(), catalog, nil)
		require.NoError(t, err)
		defer snapshots.Close()
		job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{
			JobId: 1, State: datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted, PinId: 7001, EndTime: endTimeMs,
			SnapshotMetadataUri: "s3://bucket/export/metadata.json",
		}}
		m, meta := newSnapshotExportTestManager(t, context.Background(), newSnapshotExportCatalogFake(job), &Manager{snapshotMeta: snapshots})
		defer m.Close()
		save := mockey.Mock((*snapshotPinTestCatalog).Update).Return(rpctypes.ErrNoSpace).Build()
		defer save.UnPatch()

		m.checker.recycleJob(job, cutoff-1)
		require.Equal(t, 1, save.Times())
		_, ok := meta.GetJob(1)
		require.True(t, ok)
		visible, err := m.GetJobInfo(1)
		require.NoError(t, err)
		require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted, visible.GetState())
		require.Equal(t, "s3://bucket/export/metadata.json", visible.GetSnapshotMetadataUri())

		m.checker.recycleJob(job, cutoff)
		_, ok = meta.GetJob(1)
		require.False(t, ok)
	})

	t.Run("legacy expired pin persists cleanup deadline before unpin and survives save failure", func(t *testing.T) {
		Params.Save(Params.DataCoordCfg.SnapshotExportJobRetention.Key, "60")
		defer Params.Reset(Params.DataCoordCfg.SnapshotExportJobRetention.Key)
		const (
			endTimeMs   = uint64(1000)
			pinExpireMs = int64(20_000)
			retentionMs = uint64(60_000)
			cutoff      = uint64(pinExpireMs) + retentionMs
		)
		newExpiredFixture := func(t *testing.T) (*SnapshotExportManager, *snapshotExportCatalogFake, *snapshotPinTestCatalog, *snapshotExportJobView) {
			source := &datapb.SnapshotInfo{
				Id: 1, CollectionId: 100, Name: "legacy-expired-unpin", State: datapb.SnapshotState_SnapshotStateCommitted,
				PinIds: []int64{7001}, PinExpireAtMs: map[int64]int64{7001: pinExpireMs},
			}
			snapCatalog := &snapshotPinTestCatalog{GenericCatalog: newRestoreTestCatalog(t, source)}
			snapshots, err := NewSnapshotMeta(context.Background(), snapCatalog, nil)
			require.NoError(t, err)
			t.Cleanup(func() { snapshots.Close() })
			job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{
				JobId: 1, State: datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted, PinId: 7001, EndTime: endTimeMs,
				SnapshotMetadataUri: "s3://bucket/export/metadata.json",
			}}
			jobCatalog := newSnapshotExportCatalogFake(job)
			m, _ := newSnapshotExportTestManager(t, context.Background(), jobCatalog, &Manager{snapshotMeta: snapshots})
			t.Cleanup(func() { m.Close() })
			return m, jobCatalog, snapCatalog, job
		}

		// Case 1: pre-unpin save fails under NOSPACE -> skip unpin so PinExpireAtMs stays intact,
		// retain before cutoff, and allow DELETE-only GC at cutoff.
		m1, catalog1, _, job1 := newExpiredFixture(t)
		catalog1.saveErr = rpctypes.ErrNoSpace
		m1.checker.recycleJob(job1, cutoff-1)
		expireAt, present := m1.snapshotManager.snapshotMeta.PinExpireAtMs(7001)
		require.True(t, present)
		require.Equal(t, pinExpireMs, expireAt)
		_, ok := m1.meta.GetJob(1)
		require.True(t, ok)
		m1.checker.recycleJob(job1, cutoff)
		_, ok = m1.meta.GetJob(1)
		require.False(t, ok)
		require.Empty(t, catalog1.jobs)

		// Case 2: pre-unpin save succeeds, UnpinSnapshot removes PinExpireAtMs, then post-unpin
		// save fails with NOSPACE -> after restart, persisted CleanupTime preserves retention until cutoff.
		m2, catalog2, snapCatalog2, job2 := newExpiredFixture(t)
		var origUnpin func(*SnapshotMeta, context.Context, int64) (int64, string, int, error)
		unpinHook := mockey.Mock((*SnapshotMeta).UnpinSnapshot).Origin(&origUnpin).To(
			func(sm *SnapshotMeta, ctx context.Context, id int64) (int64, string, int, error) {
				collID, snapName, remaining, err := origUnpin(sm, ctx, id)
				if err == nil && snapName != "" {
					catalog2.saveErr = rpctypes.ErrNoSpace
				}
				return collID, snapName, remaining, err
			}).Build()
		m2.checker.recycleJob(job2, cutoff-1)
		unpinHook.UnPatch()

		_, present = m2.snapshotManager.snapshotMeta.PinExpireAtMs(7001)
		require.False(t, present)

		reloadedSnapshots, err := NewSnapshotMeta(context.Background(), snapCatalog2, nil)
		require.NoError(t, err)
		defer reloadedSnapshots.Close()
		restarted, meta := newSnapshotExportTestManager(t, context.Background(), catalog2, &Manager{snapshotMeta: reloadedSnapshots})
		defer restarted.Close()
		stale, ok := meta.GetJob(1)
		require.True(t, ok)
		require.Equal(t, int64(7001), stale.record.GetPinId())
		require.Equal(t, cutoff, stale.record.GetCleanupTime())

		restarted.checker.recycleJob(stale, cutoff-1)
		_, ok = meta.GetJob(1)
		require.True(t, ok)
		visible, err := restarted.GetJobInfo(1)
		require.NoError(t, err)
		require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted, visible.GetState())
		require.Equal(t, "s3://bucket/export/metadata.json", visible.GetSnapshotMetadataUri())

		restarted.checker.recycleJob(stale, cutoff)
		_, ok = meta.GetJob(1)
		require.False(t, ok)
		require.Empty(t, catalog2.jobs)

		// Case 3: independent snapshot GC sweeps expired pin while pre-unpin job save fails ->
		// observed expiry survives across retries without reverting to EndTime + retention.
		m3, catalog3, snapCatalog3, job3 := newExpiredFixture(t)
		var origSave func(*snapshotExportCatalogFake, context.Context, *datapb.ExportSnapshotJob) error
		saveHook := mockey.Mock((*snapshotExportCatalogFake).SaveExportSnapshotJob).Origin(&origSave).To(
			func(f *snapshotExportCatalogFake, ctx context.Context, rec *datapb.ExportSnapshotJob) error {
				if f == catalog3 {
					_ = m3.snapshotManager.snapshotMeta.CleanExpiredPinsForCollection(ctx, 100)
					return context.DeadlineExceeded
				}
				return origSave(f, ctx, rec)
			}).Build()
		m3.checker.recycleJob(job3, uint64(pinExpireMs)+5_000)
		saveHook.UnPatch()

		_, present = m3.snapshotManager.snapshotMeta.PinExpireAtMs(7001)
		require.False(t, present, "independent snapshot GC should have swept expired pin")
		_, ok = m3.meta.GetJob(1)
		require.True(t, ok, "job must not be dropped early when pin expiry was observed before sweep")

		catalog3.saveErr = rpctypes.ErrNoSpace
		m3.checker.recycleJob(job3, cutoff-1)
		_, ok = m3.meta.GetJob(1)
		require.True(t, ok)
		visible3, err := m3.GetJobInfo(1)
		require.NoError(t, err)
		require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted, visible3.GetState())
		require.Equal(t, "s3://bucket/export/metadata.json", visible3.GetSnapshotMetadataUri())

		// Restart after snapshot GC already swept the pin while legacy job still has CleanupTime==0 under NOSPACE:
		// retention counts once from first post-restart observation without resetting on retries.
		reloadedSnapshots3, err := NewSnapshotMeta(context.Background(), snapCatalog3, nil)
		require.NoError(t, err)
		defer reloadedSnapshots3.Close()
		_, present = reloadedSnapshots3.PinExpireAtMs(7001)
		require.False(t, present)
		restarted3, meta3 := newSnapshotExportTestManager(t, context.Background(), catalog3, &Manager{snapshotMeta: reloadedSnapshots3})
		defer restarted3.Close()
		stale3, ok := meta3.GetJob(1)
		require.True(t, ok)
		require.Zero(t, stale3.record.GetCleanupTime())
		beforeRestart := uint64(time.Now().UnixMilli())
		restarted3.checker.recycleJob(stale3, beforeRestart)
		afterRestart := uint64(time.Now().UnixMilli())
		_, ok = meta3.GetJob(1)
		require.True(t, ok)
		cachedVal, cached := restarted3.checker.legacyCleanupDeadlines.Load(int64(1))
		require.True(t, cached)
		restartCutoff := cachedVal.(uint64)
		require.GreaterOrEqual(t, restartCutoff, beforeRestart+retentionMs)
		require.LessOrEqual(t, restartCutoff, afterRestart+retentionMs)

		restarted3.checker.recycleJob(stale3, restartCutoff-1)
		_, ok = meta3.GetJob(1)
		require.True(t, ok)
		visibleRestart3, err := restarted3.GetJobInfo(1)
		require.NoError(t, err)
		require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted, visibleRestart3.GetState())

		restarted3.checker.recycleJob(stale3, restartCutoff)
		_, ok = meta3.GetJob(1)
		require.False(t, ok)
		require.Empty(t, catalog3.jobs)

		// Verify original checker also drops at cutoff and cleans its cached deadline.
		m3.checker.recycleJob(job3, cutoff)
		_, ok = m3.meta.GetJob(1)
		require.False(t, ok)
		_, stillCached := m3.checker.legacyCleanupDeadlines.Load(int64(1))
		require.False(t, stillCached)

		// Case 4: multi-job check() where an earlier job blocks past pin expiry + GC sweep ->
		// later legacy job starts retention from its actual observation time (t+5s -> t+65s),
		// not the stale scan-start time (t=0 -> t+60s).
		t0 := time.Now().Add(-10 * time.Second).Truncate(time.Millisecond)
		var fakeNowMs atomic.Int64
		fakeNowMs.Store(t0.UnixMilli())

		pinExpireAt := t0.Add(3 * time.Second).UnixMilli()
		source4 := &datapb.SnapshotInfo{
			Id: 1, CollectionId: 100, Name: "legacy-scan-lag", State: datapb.SnapshotState_SnapshotStateCommitted,
			PinIds: []int64{7002}, PinExpireAtMs: map[int64]int64{7002: pinExpireAt},
		}
		snapCatalog4 := &snapshotPinTestCatalog{GenericCatalog: newRestoreTestCatalog(t, source4)}
		snapshots4, err := NewSnapshotMeta(context.Background(), snapCatalog4, nil)
		require.NoError(t, err)
		defer snapshots4.Close()
		blockerJob := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{
			JobId: 1, State: datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted,
			StartTime: 100, EndTime: 1000, ExternalSpec: `{"secret":"redact"}`,
		}}
		legacyJob := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{
			JobId: 2, State: datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted,
			StartTime: 200, EndTime: 1000, PinId: 7002,
			SnapshotMetadataUri: "s3://bucket/export/metadata2.json",
		}}
		catalog4 := newSnapshotExportCatalogFake(blockerJob, legacyJob)
		m4, meta4 := newSnapshotExportTestManager(t, context.Background(), catalog4, &Manager{snapshotMeta: snapshots4})
		defer m4.Close()
		m4.checker.nowFn = func() time.Time {
			return time.UnixMilli(fakeNowMs.Load())
		}

		var origSave4 func(*snapshotExportCatalogFake, context.Context, *datapb.ExportSnapshotJob) error
		saveHook4 := mockey.Mock((*snapshotExportCatalogFake).SaveExportSnapshotJob).Origin(&origSave4).To(
			func(f *snapshotExportCatalogFake, ctx context.Context, rec *datapb.ExportSnapshotJob) error {
				if f == catalog4 && rec.GetJobId() == 1 {
					// Advance clock across pin expiry (t+3s) and GC sweep (t+4s), finishing blocker at t+5s.
					fakeNowMs.Store(t0.Add(4 * time.Second).UnixMilli())
					_ = snapshots4.CleanExpiredPinsForCollection(ctx, 100)
					fakeNowMs.Store(t0.Add(5 * time.Second).UnixMilli())
					catalog4.saveErr = rpctypes.ErrNoSpace
				}
				return origSave4(f, ctx, rec)
			}).Build()
		m4.checker.check()
		saveHook4.UnPatch()

		_, present = snapshots4.PinExpireAtMs(7002)
		require.False(t, present)
		_, ok = meta4.GetJob(2)
		require.True(t, ok)

		// At t+60s (stale scan-start + retention), job 2 must still be retained and visible.
		fakeNowMs.Store(t0.Add(60 * time.Second).UnixMilli())
		m4.checker.check()
		_, ok = meta4.GetJob(2)
		require.True(t, ok)
		visible4, err := m4.GetJobInfo(2)
		require.NoError(t, err)
		require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted, visible4.GetState())
		require.Equal(t, "s3://bucket/export/metadata2.json", visible4.GetSnapshotMetadataUri())

		// At t+65s-1ms, still retained; at t+65s (observed t+5s + 60s retention), deleted.
		fakeNowMs.Store(t0.Add(65*time.Second - time.Millisecond).UnixMilli())
		m4.checker.check()
		_, ok = meta4.GetJob(2)
		require.True(t, ok)

		fakeNowMs.Store(t0.Add(65 * time.Second).UnixMilli())
		m4.checker.check()
		_, ok = meta4.GetJob(2)
		require.False(t, ok)
		_, stillCached4 := m4.checker.legacyCleanupDeadlines.Load(int64(2))
		require.False(t, stillCached4)
	})

	t.Run("legacy active pin persists cleanup deadline before unpin and survives repeated save failure", func(t *testing.T) {
		Params.Save(Params.DataCoordCfg.SnapshotExportJobRetention.Key, "60")
		defer Params.Reset(Params.DataCoordCfg.SnapshotExportJobRetention.Key)
		job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{
			JobId:               1,
			State:               datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted,
			StartTime:           1000,
			EndTime:             2000,
			SnapshotMetadataUri: "s3://bucket/export/metadata.json",
		}}
		m, catalog, snapCatalog := newPinnedSnapshotExport(t, job)
		pinID := job.record.GetPinId()
		expireAt, present := m.snapshotManager.snapshotMeta.PinExpireAtMs(pinID)
		require.True(t, present)
		expectedCutoff := uint64(expireAt) + uint64(time.Minute.Milliseconds())

		// Pre-unpin cleanup deadline persistence failure keeps the active pin intact.
		catalog.saveErr = rpctypes.ErrNoSpace
		m.checker.recycleJob(job, uint64(time.Now().UnixMilli()))
		require.True(t, m.snapshotManager.snapshotMeta.IsPinActive(pinID))
		saved, ok := m.meta.GetJob(1)
		require.True(t, ok)
		require.Zero(t, saved.record.GetCleanupTime())

		// Persist deadline, release pin, then fail post-unpin job update with NOSPACE.
		catalog.saveErr = nil
		var origUnpin func(*SnapshotMeta, context.Context, int64) (int64, string, int, error)
		unpinHook := mockey.Mock((*SnapshotMeta).UnpinSnapshot).Origin(&origUnpin).To(
			func(sm *SnapshotMeta, ctx context.Context, id int64) (int64, string, int, error) {
				collID, snapName, remaining, err := origUnpin(sm, ctx, id)
				if err == nil && snapName != "" {
					catalog.saveErr = rpctypes.ErrNoSpace
				}
				return collID, snapName, remaining, err
			}).Build()
		m.checker.recycleJob(saved, uint64(time.Now().UnixMilli()))
		unpinHook.UnPatch()

		require.False(t, m.snapshotManager.snapshotMeta.IsPinActive(pinID))
		visible, err := m.GetJobInfo(1)
		require.NoError(t, err)
		require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted, visible.GetState())
		require.Equal(t, "s3://bucket/export/metadata.json", visible.GetSnapshotMetadataUri())

		// Reload both catalogs under persistent NOSPACE; job survives until conservative cutoff.
		m.Close()
		reloadedSnapshots, err := NewSnapshotMeta(context.Background(), snapCatalog, nil)
		require.NoError(t, err)
		defer reloadedSnapshots.Close()
		require.False(t, reloadedSnapshots.IsPinActive(pinID))
		restarted, meta := newSnapshotExportTestManager(t, context.Background(), catalog, &Manager{snapshotMeta: reloadedSnapshots})
		defer restarted.Close()
		stale, ok := meta.GetJob(1)
		require.True(t, ok)
		require.Equal(t, pinID, stale.record.GetPinId())
		require.Equal(t, expectedCutoff, stale.record.GetCleanupTime())

		restarted.checker.recycleJob(stale, expectedCutoff-1)
		_, ok = meta.GetJob(1)
		require.True(t, ok)
		visibleAfterRestart, err := restarted.GetJobInfo(1)
		require.NoError(t, err)
		require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted, visibleAfterRestart.GetState())

		restarted.checker.recycleJob(stale, expectedCutoff)
		_, ok = meta.GetJob(1)
		require.False(t, ok)
		require.Empty(t, catalog.jobs)
	})

	t.Run("expired pin cannot be removed", func(t *testing.T) {
		source := &datapb.SnapshotInfo{
			Id: 1, CollectionId: 100, Name: "expired", State: datapb.SnapshotState_SnapshotStateCommitted,
			PinIds: []int64{7001}, PinExpireAtMs: map[int64]int64{7001: 1},
		}
		catalog := &snapshotPinTestCatalog{GenericCatalog: newRestoreTestCatalog(t, source)}
		snapshots, err := NewSnapshotMeta(context.Background(), catalog, nil)
		require.NoError(t, err)
		defer snapshots.Close()
		job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{
			JobId: 1, State: datapb.ExportSnapshotJobState_ExportSnapshotJobFailed, PinId: 7001, EndTime: 1, CleanupTime: 1000,
		}}
		m, meta := newSnapshotExportTestManager(t, context.Background(), newSnapshotExportCatalogFake(job), &Manager{snapshotMeta: snapshots})
		defer m.Close()
		save := mockey.Mock((*snapshotPinTestCatalog).Update).Return(rpctypes.ErrNoSpace).Build()
		defer save.UnPatch()
		m.checker.recycleJob(job, 999)
		require.Equal(t, 1, save.Times())
		_, ok := meta.GetJob(1)
		require.True(t, ok)
		m.checker.recycleJob(job, 1000)
		_, ok = meta.GetJob(1)
		require.False(t, ok)
	})
}

func TestSnapshotExportManager_Observability(t *testing.T) {
	t.Run("metrics follow lifecycle transitions", func(t *testing.T) {
		activeBefore := testutil.ToFloat64(metrics.DataCoordSnapshotExportActiveJobs)
		completedCounter := metrics.DataCoordSnapshotExportTerminalJobs.WithLabelValues("completed")
		failedCounter := metrics.DataCoordSnapshotExportTerminalJobs.WithLabelValues("failed")
		completedBefore := testutil.ToFloat64(completedCounter)
		failedBefore := testutil.ToFloat64(failedCounter)

		now := time.Now()
		job := &snapshotExportJobView{
			record: &datapb.ExportSnapshotJob{
				JobId:        9001,
				State:        datapb.ExportSnapshotJobState_ExportSnapshotJobPending,
				StartTime:    uint64(now.UnixMilli()),
				DeadlineTime: uint64(now.Add(time.Minute).UnixMilli()),
			},
		}
		meta, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(job))
		require.NoError(t, err)
		started := make(chan struct{})
		mockExecute := mockey.Mock((*SnapshotExportManager).executeJob).To(
			func(_ *SnapshotExportManager, ctx context.Context, _ int64) error {
				close(started)
				<-ctx.Done()
				return ctx.Err()
			}).Build()
		defer mockExecute.UnPatch()

		manager := newSnapshotExportManagerWithWorkers(t, context.Background(), meta, nil)
		manager.Start()
		select {
		case <-started:
		case <-time.After(time.Second):
			require.FailNow(t, "snapshot export worker did not start")
		}
		assert.Equal(t, activeBefore+1, testutil.ToFloat64(metrics.DataCoordSnapshotExportActiveJobs))
		manager.Close()
		assert.Equal(t, activeBefore, testutil.ToFloat64(metrics.DataCoordSnapshotExportActiveJobs))

		observeSnapshotExportTerminal(&snapshotExportJobView{
			record: &datapb.ExportSnapshotJob{
				State:     datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted,
				StartTime: 100,
				EndTime:   200,
			},
		})
		observeSnapshotExportTerminal(&snapshotExportJobView{
			record: &datapb.ExportSnapshotJob{
				State:     datapb.ExportSnapshotJobState_ExportSnapshotJobFailed,
				StartTime: 100,
				EndTime:   200,
			},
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
		job := &snapshotExportJobView{
			record: &datapb.ExportSnapshotJob{
				JobId: 9002,
				State: datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted,
			},
		}
		meta, err := NewSnapshotExportMeta(lifecycleCtx, newSnapshotExportCatalogFake(job))
		require.NoError(t, err)
		manager := newSnapshotExportManagerWithWorkers(t, lifecycleCtx, meta, nil)
		manager.wg.Add(1)
		manager.runJob(manager.ctx, job.record.GetJobId())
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
		assert.Equal(t, job.record.GetJobId(), observedJobID)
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
		job := &snapshotExportJobView{
			record: &datapb.ExportSnapshotJob{
				JobId:        9003,
				State:        datapb.ExportSnapshotJobState_ExportSnapshotJobPending,
				ExternalSpec: externalSpec,
			},
		}
		meta, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(job))
		require.NoError(t, err)
		manager := newSnapshotExportManagerWithWorkers(t, context.Background(), meta, nil)
		reason := sanitizeSnapshotExportReason(errors.New("copy failed with "+secret), externalSpec)

		require.True(t, manager.failJob(job.record.GetJobId(), reason))
		output := logs.String()
		assert.Contains(t, output, "snapshot export job failed")
		assert.Contains(t, output, "<redacted>")
		assert.NotContains(t, output, secret)
		assert.NotContains(t, output, externalSpec)
		assert.NotContains(t, output, "_ctx_nil")
	})
}

func TestSnapshotExportManager_SubmitFailurePaths(t *testing.T) {
	t.Run("missing target path", func(t *testing.T) {
		manager := newSnapshotExportManagerWithWorkers(t, context.Background(), nil, nil)
		jobID, err := manager.Submit(context.Background(), 100, "snapshot-1", "default", "collection-1", "", "")
		require.Error(t, err)
		assert.Zero(t, jobID)
	})

	t.Run("storage validation fails", func(t *testing.T) {
		expected := errors.New("invalid target")
		mockValidate := mockey.Mock(snapshotstorage.ValidateForeignStorageRequest).Return(expected).Build()
		defer mockValidate.UnPatch()
		manager := newSnapshotExportManagerWithWorkers(t, context.Background(), nil, nil)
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
		manager := newSnapshotExportManagerWithWorkers(t, context.Background(), nil, &Manager{snapshotMeta: &SnapshotMeta{}})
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
		manager := newSnapshotExportManagerWithWorkers(t, context.Background(), nil, &Manager{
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
		manager := newSnapshotExportManagerWithWorkers(t, context.Background(), nil, &Manager{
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
		meta, err := NewSnapshotExportMeta(context.Background(), catalog)
		require.NoError(t, err)
		manager := newSnapshotExportManagerWithWorkers(t, context.Background(), meta, &Manager{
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
		meta, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake())
		require.NoError(t, err)
		manager := newSnapshotExportManagerWithWorkers(t, context.Background(), meta, &Manager{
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
	completed := &snapshotExportJobView{
		record: &datapb.ExportSnapshotJob{
			JobId:               9001,
			State:               datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted,
			StartTime:           200,
			EndTime:             100,
			SnapshotMetadataUri: "s3://bucket/root/snapshots/100/metadata/1.json",
		},
	}
	failed := &snapshotExportJobView{
		record: &datapb.ExportSnapshotJob{
			JobId:               9002,
			State:               datapb.ExportSnapshotJobState_ExportSnapshotJobFailed,
			StartTime:           uint64(time.Now().Add(-time.Second).UnixMilli()),
			SnapshotMetadataUri: "must-not-be-visible",
		},
	}
	meta, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(completed, failed))
	require.NoError(t, err)
	manager := newSnapshotExportManagerWithWorkers(t, context.Background(), meta, nil)

	completedInfo, err := manager.GetJobInfo(completed.record.GetJobId())
	require.NoError(t, err)
	assert.Zero(t, completedInfo.GetTimeCost())
	assert.Equal(t, completed.record.GetSnapshotMetadataUri(), completedInfo.GetSnapshotMetadataUri())

	failedInfo, err := manager.GetJobInfo(failed.record.GetJobId())
	require.NoError(t, err)
	assert.GreaterOrEqual(t, failedInfo.GetTimeCost(), uint64(1000))
	assert.Empty(t, failedInfo.GetSnapshotMetadataUri())

	_, err = manager.GetJobInfo(9999)
	require.Error(t, err)
}

func TestSnapshotExportManager_RunJobFailurePaths(t *testing.T) {
	t.Run("execution failure becomes sanitized terminal job", func(t *testing.T) {
		job := &snapshotExportJobView{
			record: &datapb.ExportSnapshotJob{
				JobId:        9001,
				ExternalSpec: `{"extfs":{"access_key_value":"SECRET"}}`,
				State:        datapb.ExportSnapshotJobState_ExportSnapshotJobPending,
				DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli()),
			},
		}
		meta, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(job))
		require.NoError(t, err)
		mockExecute := mockey.Mock((*SnapshotExportManager).executeJob).Return(errors.New("copy failed with SECRET")).Build()
		defer mockExecute.UnPatch()
		manager := newSnapshotExportManagerWithWorkers(t, context.Background(), meta, nil)
		manager.wg.Add(1)
		manager.runJob(context.Background(), job.record.GetJobId())

		failed, ok := meta.GetJob(job.record.GetJobId())
		require.True(t, ok)
		assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobFailed, failed.record.GetState())
		assert.NotContains(t, failed.record.GetReason(), "SECRET")
		assert.Empty(t, failed.record.GetExternalSpec())
	})

	t.Run("transition persistence failure leaves job pending", func(t *testing.T) {
		job := &snapshotExportJobView{
			record: &datapb.ExportSnapshotJob{
				JobId:        9001,
				State:        datapb.ExportSnapshotJobState_ExportSnapshotJobPending,
				DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli()),
			},
		}
		catalog := newSnapshotExportCatalogFake(job)
		meta, err := NewSnapshotExportMeta(context.Background(), catalog)
		require.NoError(t, err)
		catalog.saveErr = errors.New("catalog unavailable")
		manager := newSnapshotExportManagerWithWorkers(t, context.Background(), meta, nil)
		manager.wg.Add(1)
		manager.runJob(context.Background(), job.record.GetJobId())

		pending, ok := meta.GetJob(job.record.GetJobId())
		require.True(t, ok)
		assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobPending, pending.record.GetState())
	})

	t.Run("terminal job is not executed again", func(t *testing.T) {
		job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{JobId: 9001, State: datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted}}
		meta, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(job))
		require.NoError(t, err)
		manager := newSnapshotExportManagerWithWorkers(t, context.Background(), meta, nil)
		require.Error(t, manager.executeJob(context.Background(), 9999))
		require.ErrorIs(t, manager.executeJob(context.Background(), job.record.GetJobId()), errSnapshotExportJobStopped)
		require.ErrorIs(t, manager.completeSnapshotExportPublication(context.Background(), job, nil, ""), errSnapshotExportJobStopped)
		manager.wg.Add(1)
		manager.runJob(context.Background(), job.record.GetJobId())
	})

	t.Run("canceled worker does not mutate pending job", func(t *testing.T) {
		job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{JobId: 9001, State: datapb.ExportSnapshotJobState_ExportSnapshotJobPending}}
		meta, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(job))
		require.NoError(t, err)
		manager := newSnapshotExportManagerWithWorkers(t, context.Background(), meta, nil)
		workerCtx, cancel := context.WithCancel(context.Background())
		cancel()
		manager.wg.Add(1)
		manager.runJob(workerCtx, job.record.GetJobId())
		pending, ok := meta.GetJob(job.record.GetJobId())
		require.True(t, ok)
		assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobPending, pending.record.GetState())
	})
}

func TestSnapshotExportManager_HelperBranches(t *testing.T) {
	assert.Equal(t, int32(5), snapshotExportCopyProgress(0, 0))
	assert.Equal(t, int32(95), snapshotExportCopyProgress(2, 1))

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	assert.ErrorIs(t, snapshotExportAdvanceError(canceledCtx, &snapshotExportJobView{record: &datapb.ExportSnapshotJob{}}), context.Canceled)
	assert.ErrorIs(t, ensureSnapshotExportCanAdvance(context.Background(), &snapshotExportJobView{record: &datapb.ExportSnapshotJob{}}), errSnapshotExportJobStopped)
	assert.ErrorIs(t, ensureSnapshotExportCanPublish(context.Background(), &snapshotExportJobView{record: &datapb.ExportSnapshotJob{}}), errSnapshotExportJobStopped)
	assert.NoError(t, ensureSnapshotExportCanPublish(context.Background(), &snapshotExportJobView{record: &datapb.ExportSnapshotJob{State: datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing}}))
	assert.ErrorIs(t, ensureSnapshotExportCanPublish(canceledCtx, &snapshotExportJobView{record: &datapb.ExportSnapshotJob{State: datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing}}), context.Canceled)

	meta, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake())
	require.NoError(t, err)
	manager := newSnapshotExportManagerWithWorkers(t, context.Background(), meta, nil)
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
	assert.Equal(t, "<redacted>", sanitizeSnapshotExportReason(errors.New("{"), "{"))
	observeSnapshotExportTerminal(nil)
	observeSnapshotExportTerminal(&snapshotExportJobView{record: &datapb.ExportSnapshotJob{State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting}})

	timedOut := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{DeadlineTime: uint64(time.Now().Add(-time.Second).UnixMilli())}}
	assert.Equal(t, "other", manager.snapshotExportFailureReason(timedOut, errors.New("other"), ""))
	publishing := &snapshotExportJobView{
		record: &datapb.ExportSnapshotJob{
			State:        datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing,
			DeadlineTime: timedOut.record.GetDeadlineTime(),
		},
	}
	assert.Equal(t, "other", manager.snapshotExportFailureReason(publishing, errors.New("other"), ""))
}

func TestSnapshotExportManager_FailureReasonAtTransition(t *testing.T) {
	t.Run("stale task cannot time out replacement", func(t *testing.T) {
		job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{
			JobId: 1, State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting,
			DeadlineTime: 1,
		}, copyTasks: []*datapb.SnapshotExportCopyTask{{TaskId: 3, NodeId: 10, SegmentEnd: 1}}}
		m, meta := newSnapshotExportWorkerTestManager(t, newSnapshotExportCatalogFake(job))
		before, _ := meta.GetJob(1)
		// Assignment changed after the failing worker read the job.
		require.False(t, m.updateFailedJob(1, "copy failed", false, false, 2))
		after, _ := meta.GetJob(1)
		require.True(t, equalSnapshotExportJobViews(before, after))
	})
	for _, caller := range []string{"manager", "checker", "worker"} {
		for _, phase := range []string{"pending expired", "executing expired", "no deadline", "before deadline", "publishing", "failed", "completed"} {
			t.Run(caller+"/"+phase, func(t *testing.T) {
				logs := mlog.CaptureGlobalLogs(t, &mlog.Config{Level: "warn", Format: "text", DisableTimestamp: true, DisableCaller: true, DisableStacktrace: true})
				req, _ := snapshotRangeTaskFixture(1)
				job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{
					JobId: 1, State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting,
					DeadlineTime: 1, CopyRequest: req, Reason: "original reason",
				}, copyTasks: []*datapb.SnapshotExportCopyTask{{TaskId: req.TaskId, NodeId: 10, SegmentEnd: 1}}}
				switch phase {
				case "pending expired":
					job.record.State = datapb.ExportSnapshotJobState_ExportSnapshotJobPending
				case "no deadline":
					job.record.DeadlineTime = 0
				case "before deadline":
					job.record.DeadlineTime = uint64(time.Now().Add(time.Hour).UnixMilli())
				case "publishing":
					job.record.State = datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing
				case "failed":
					job.record.State = datapb.ExportSnapshotJobState_ExportSnapshotJobFailed
				case "completed":
					job.record.State = datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted
				}
				m, meta := newSnapshotExportWorkerTestManager(t, newSnapshotExportCatalogFake(job))
				before, _ := meta.GetJob(1)
				// A provider/RPC deadline alone must not mean the whole job timed out.
				cause := merr.Wrap(context.DeadlineExceeded, "copy bucket/key")
				switch caller {
				case "manager":
					m.failJob(1, m.snapshotExportFailureReason(job, cause, ""))
				case "checker":
					m.tryFailJob(1, cause.Error())
				case "worker":
					(&snapshotExportCopyTask{manager: m, request: req}).fail(cause)
				}
				got, ok := meta.GetJob(1)
				require.True(t, ok)
				if phase == "failed" || phase == "completed" || phase == "publishing" && caller != "manager" {
					require.True(t, equalSnapshotExportJobViews(before, got), "terminal and publishing guards preserve state and reason")
					require.NotContains(t, logs.String(), "snapshot export job failed")
					return
				}
				want := cause.Error()
				if phase == "pending expired" || phase == "executing expired" {
					want = "snapshot export job timed out"
				}
				require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobFailed, got.record.State)
				require.Equal(t, want, got.record.Reason)
				require.Contains(t, logs.String(), want)
			})
		}
	}
}

func TestSnapshotExportManager_ReconcileAndTargetLockBranches(t *testing.T) {
	t.Run("wake triggers reconciliation", func(t *testing.T) {
		meta, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake())
		require.NoError(t, err)
		manager := newSnapshotExportManagerWithWorkers(t, context.Background(), meta, nil)
		manager.Wake()
		manager.Wake()
		manager.Start()
		manager.Wake()
		time.Sleep(20 * time.Millisecond)
		manager.Close()
	})

	t.Run("terminal jobs are reconciled", func(t *testing.T) {
		job := &snapshotExportJobView{
			record: &datapb.ExportSnapshotJob{
				JobId:        9001,
				State:        datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted,
				ExternalSpec: `{"extfs":{"access_key_value":"SECRET"}}`,
			},
		}
		meta, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(job))
		require.NoError(t, err)
		manager := newSnapshotExportManagerWithWorkers(t, context.Background(), meta, nil)

		manager.checker.check()
		manager.inspector.inspect()

		updated, ok := meta.GetJob(job.record.GetJobId())
		require.True(t, ok)
		assert.Empty(t, updated.record.GetExternalSpec())
	})

	t.Run("expired locked job is not scheduled", func(t *testing.T) {
		job := &snapshotExportJobView{
			record: &datapb.ExportSnapshotJob{
				JobId:        9001,
				State:        datapb.ExportSnapshotJobState_ExportSnapshotJobPending,
				DeadlineTime: uint64(time.Now().Add(-time.Second).UnixMilli()),
			},
		}
		meta, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(job))
		require.NoError(t, err)
		manager := newSnapshotExportManagerWithWorkers(t, context.Background(), meta, nil)
		meta.locks.Lock(job.record.GetJobId())
		manager.checker.check()
		meta.locks.Unlock(job.record.GetJobId())
		assert.Empty(t, manager.running)
	})

	t.Run("publishing job remains schedulable after deadline", func(t *testing.T) {
		job := &snapshotExportJobView{
			record: &datapb.ExportSnapshotJob{
				JobId:        9001,
				State:        datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing,
				DeadlineTime: uint64(time.Now().Add(-time.Second).UnixMilli()),
			},
		}
		meta, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(job))
		require.NoError(t, err)
		started := make(chan struct{})
		mockExecute := mockey.Mock((*SnapshotExportManager).executeJob).To(
			func(*SnapshotExportManager, context.Context, int64) error {
				close(started)
				return errSnapshotExportJobPersistence
			}).Build()
		defer mockExecute.UnPatch()
		manager := newSnapshotExportManagerWithWorkers(t, context.Background(), meta, nil)

		manager.checker.check()
		select {
		case <-started:
		case <-time.After(time.Second):
			require.FailNow(t, "publishing snapshot export job was not scheduled")
		}
		manager.Close()
		current, ok := meta.GetJob(job.record.GetJobId())
		require.True(t, ok)
		assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing, current.record.GetState())
	})

	t.Run("publishing job fails after grace period and unblocks queued export", func(t *testing.T) {
		old := Params.DataCoordCfg.SnapshotExportMaxConcurrentJobs.SwapTempValue("1")
		defer Params.DataCoordCfg.SnapshotExportMaxConcurrentJobs.SwapTempValue(old)

		expiredPublishing := &snapshotExportJobView{
			record: &datapb.ExportSnapshotJob{
				JobId:        9001,
				State:        datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing,
				DeadlineTime: uint64(time.Now().Add(-snapshotExportPublicationGracePeriod - time.Second).UnixMilli()),
				ExternalSpec: `{"extfs":{"access_key_id":"AK","access_key_value":"SK"}}`,
			},
		}
		queuedPending := &snapshotExportJobView{
			record: &datapb.ExportSnapshotJob{
				JobId:        9002,
				State:        datapb.ExportSnapshotJobState_ExportSnapshotJobPending,
				StartTime:    uint64(time.Now().UnixMilli()),
				DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli()),
			},
		}
		meta, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(expiredPublishing, queuedPending))
		require.NoError(t, err)
		startedPending := make(chan int64, 1)
		mockExecute := mockey.Mock((*SnapshotExportManager).executeJob).To(
			func(_ *SnapshotExportManager, _ context.Context, jobID int64) error {
				startedPending <- jobID
				return errSnapshotExportJobStopped
			}).Build()
		defer mockExecute.UnPatch()

		manager := newSnapshotExportManagerWithWorkers(t, context.Background(), meta, nil)
		manager.checker.check()

		select {
		case startedID := <-startedPending:
			assert.Equal(t, int64(9002), startedID)
		case <-time.After(time.Second):
			require.FailNow(t, "queued export job was not admitted after expired publishing job failed")
		}
		manager.Close()

		failed, ok := meta.GetJob(9001)
		require.True(t, ok)
		assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobFailed, failed.record.GetState())
		assert.Contains(t, failed.record.GetReason(), "publication timed out")
		assert.Empty(t, failed.record.GetExternalSpec())
	})

	t.Run("publishing retry applies backoff and yields slot during cooldown", func(t *testing.T) {
		old := Params.DataCoordCfg.SnapshotExportMaxConcurrentJobs.SwapTempValue("1")
		defer Params.DataCoordCfg.SnapshotExportMaxConcurrentJobs.SwapTempValue(old)

		publishing := &snapshotExportJobView{
			record: &datapb.ExportSnapshotJob{
				JobId:        9001,
				State:        datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing,
				DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli()),
			},
		}
		pending := &snapshotExportJobView{
			record: &datapb.ExportSnapshotJob{
				JobId:        9002,
				State:        datapb.ExportSnapshotJobState_ExportSnapshotJobPending,
				StartTime:    uint64(time.Now().UnixMilli()),
				DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli()),
			},
		}
		meta, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(publishing, pending))
		require.NoError(t, err)
		var pubAttempts atomic.Int32
		startedPending := make(chan int64, 1)
		mockExecute := mockey.Mock((*SnapshotExportManager).executeJob).To(
			func(_ *SnapshotExportManager, _ context.Context, jobID int64) error {
				if jobID == 9001 {
					pubAttempts.Add(1)
					return &snapshotExportPublicationPendingError{error: merr.ErrIoTooManyRequests}
				}
				startedPending <- jobID
				return errSnapshotExportJobStopped
			}).Build()
		defer mockExecute.UnPatch()

		manager := newSnapshotExportManagerWithWorkers(t, context.Background(), meta, nil)
		// First check starts the Publishing job; its transient error records backoff.
		manager.checker.check()
		require.Eventually(t, func() bool {
			return pubAttempts.Load() == 1 && manager.isPublicationBackedOff(9001, time.Now())
		}, time.Second, 5*time.Millisecond)
		// Wait for the runner goroutine to release m.running.
		require.Eventually(t, func() bool {
			manager.runningMu.Lock()
			defer manager.runningMu.Unlock()
			return len(manager.running) == 0
		}, time.Second, 5*time.Millisecond)

		// Second immediate check skips the backed-off Publishing job and admits the queued Pending job.
		manager.checker.check()
		select {
		case startedID := <-startedPending:
			assert.Equal(t, int64(9002), startedID)
		case <-time.After(time.Second):
			require.FailNow(t, "queued job should be admitted while publishing job is in retry backoff")
		}
		manager.Close()
		assert.Equal(t, int32(1), pubAttempts.Load())
	})

	t.Run("waiting target lock observes cancellation", func(t *testing.T) {
		manager := newSnapshotExportManagerWithWorkers(t, context.Background(), nil, nil)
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

func TestSnapshotExportManager_PersistenceAndCleanupBranches(t *testing.T) {
	t.Run("validate publication descriptor", func(t *testing.T) {
		publishing := &snapshotExportJobView{
			record: &datapb.ExportSnapshotJob{
				JobId:               9003,
				State:               datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing,
				TargetS3Path:        "target",
				TotalFiles:          1,
				CopyCursor:          1,
				CopiedFiles:         1,
				SnapshotMetadataUri: "target/snapshots/100/metadata/1.json",
				TotalBytes:          128,
			},
		}
		require.NoError(t, validateSnapshotExportPublishingJob(context.Background(), publishing))
		zeroSize := publishing.clone()
		zeroSize.record.TotalBytes = 0
		require.NoError(t, validateSnapshotExportPublishingJob(context.Background(), zeroSize))

		incomplete := publishing.clone()
		incomplete.record.CopyCursor = 0
		incomplete.record.CopiedFiles = 0
		require.ErrorContains(t, validateSnapshotExportPublishingJob(context.Background(), incomplete), "incomplete copy plan")

		missingPaths := publishing.clone()
		missingPaths.record.SnapshotMetadataUri = ""
		require.ErrorContains(t, validateSnapshotExportPublishingJob(context.Background(), missingPaths), "missing its target paths")

		missingSize := publishing.clone()
		missingSize.record.TotalBytes = -1
		require.ErrorContains(t, validateSnapshotExportPublishingJob(context.Background(), missingSize), "negative copied data size")
	})

	t.Run("failure update handles terminal lock and persistence cases", func(t *testing.T) {
		terminal := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{JobId: 9001, State: datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted}}
		meta, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(terminal))
		require.NoError(t, err)
		manager := newSnapshotExportManagerWithWorkers(t, context.Background(), meta, nil)
		assert.False(t, manager.failJob(terminal.record.GetJobId(), "ignored"))

		pending := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{JobId: 9002, State: datapb.ExportSnapshotJobState_ExportSnapshotJobPending}}
		meta, err = NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(pending))
		require.NoError(t, err)
		manager = newSnapshotExportManagerWithWorkers(t, context.Background(), meta, nil)
		meta.locks.Lock(pending.record.GetJobId())
		assert.False(t, manager.tryFailJob(pending.record.GetJobId(), "busy"))
		meta.locks.Unlock(pending.record.GetJobId())

		publishing := &snapshotExportJobView{
			record: &datapb.ExportSnapshotJob{
				JobId: 9003,
				State: datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing,
			},
		}
		meta, err = NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(publishing))
		require.NoError(t, err)
		manager = newSnapshotExportManagerWithWorkers(t, context.Background(), meta, nil)
		assert.False(t, manager.tryFailJob(publishing.record.GetJobId(), "snapshot export job timed out"))
		current, ok := meta.GetJob(publishing.record.GetJobId())
		require.True(t, ok)
		assert.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing, current.record.GetState())

		catalog := newSnapshotExportCatalogFake(pending)
		catalog.saveErr = errors.New("catalog unavailable")
		meta, err = NewSnapshotExportMeta(context.Background(), catalog)
		require.NoError(t, err)
		manager = newSnapshotExportManagerWithWorkers(t, context.Background(), meta, nil)
		assert.False(t, manager.failJob(pending.record.GetJobId(), "failed"))
	})

	t.Run("terminal cleanup clears credentials and handles stale state", func(t *testing.T) {
		job := &snapshotExportJobView{
			record: &datapb.ExportSnapshotJob{
				JobId:        9001,
				State:        datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted,
				ExternalSpec: `{"extfs":{"access_key_value":"SECRET"}}`,
			},
		}
		meta, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(job))
		require.NoError(t, err)
		manager := newSnapshotExportManagerWithWorkers(t, context.Background(), meta, nil)
		manager.checker.recycleJob(job, uint64(time.Now().UnixMilli()))
		updated, ok := meta.GetJob(job.record.GetJobId())
		require.True(t, ok)
		assert.Empty(t, updated.record.GetExternalSpec())

		stale := job.clone()
		manager.checker.recycleJob(stale, uint64(time.Now().UnixMilli()))

		failingJob := job.clone()
		failingJob.record.JobId = 9002
		catalog := newSnapshotExportCatalogFake(failingJob)
		catalog.saveErr = errors.New("catalog unavailable")
		meta, err = NewSnapshotExportMeta(context.Background(), catalog)
		require.NoError(t, err)
		manager = newSnapshotExportManagerWithWorkers(t, context.Background(), meta, nil)
		manager.checker.recycleJob(failingJob, uint64(time.Now().UnixMilli()))
		updated, ok = meta.GetJob(failingJob.record.GetJobId())
		require.True(t, ok)
		assert.NotEmpty(t, updated.record.GetExternalSpec())
	})

	t.Run("terminal cleanup handles stale and failed pin persistence", func(t *testing.T) {
		mockUnpin := mockey.Mock((*SnapshotMeta).UnpinSnapshot).Return(int64(100), "snapshot-1", 0, nil).Build()
		defer mockUnpin.UnPatch()
		current := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{JobId: 9001, State: datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted}}
		meta, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(current))
		require.NoError(t, err)
		manager := newSnapshotExportManagerWithWorkers(t, context.Background(), meta, &Manager{snapshotMeta: &SnapshotMeta{}})
		stale := current.clone()
		stale.record.PinId = 7001
		manager.checker.recycleJob(stale, uint64(time.Now().UnixMilli()))

		pinned := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{JobId: 9002, State: datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted, PinId: 7002}}
		catalog := newSnapshotExportCatalogFake(pinned)
		catalog.saveErr = errors.New("catalog unavailable")
		meta, err = NewSnapshotExportMeta(context.Background(), catalog)
		require.NoError(t, err)
		manager = newSnapshotExportManagerWithWorkers(t, context.Background(), meta, &Manager{snapshotMeta: &SnapshotMeta{}})
		manager.checker.recycleJob(pinned, uint64(time.Now().UnixMilli()))
		updated, ok := meta.GetJob(pinned.record.GetJobId())
		require.True(t, ok)
		assert.Equal(t, int64(7002), updated.record.GetPinId())
	})

	t.Run("terminal retention keeps recent jobs and preserves drop failures", func(t *testing.T) {
		now := uint64(time.Now().UnixMilli())
		recent := &snapshotExportJobView{
			record: &datapb.ExportSnapshotJob{
				JobId:   9001,
				State:   datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted,
				EndTime: now,
			},
		}
		meta, err := NewSnapshotExportMeta(context.Background(), newSnapshotExportCatalogFake(recent))
		require.NoError(t, err)
		manager := newSnapshotExportManagerWithWorkers(t, context.Background(), meta, nil)
		manager.checker.recycleJob(recent, now)
		_, ok := meta.GetJob(recent.record.GetJobId())
		assert.True(t, ok)

		expired := &snapshotExportJobView{
			record: &datapb.ExportSnapshotJob{
				JobId:   9002,
				State:   datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted,
				EndTime: 1,
			},
		}
		catalog := newSnapshotExportCatalogFake(expired)
		catalog.dropErr = errors.New("catalog unavailable")
		meta, err = NewSnapshotExportMeta(context.Background(), catalog)
		require.NoError(t, err)
		manager = newSnapshotExportManagerWithWorkers(t, context.Background(), meta, nil)
		manager.checker.recycleJob(expired, now)
		_, ok = meta.GetJob(expired.record.GetJobId())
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

func TestRestoreSnapshot_CMEKAdmission(t *testing.T) {
	t.Run("local", func(t *testing.T) { testRestoreSnapshotCMEKAdmission(t, true) })
	t.Run("external", func(t *testing.T) { testRestoreSnapshotCMEKAdmission(t, false) })
}

func testRestoreSnapshotCMEKAdmission(t *testing.T, local bool) {
	t.Helper()
	ez := func(values ...string) []*commonpb.KeyValuePair {
		var props []*commonpb.KeyValuePair
		for _, value := range values {
			props = append(props, &commonpb.KeyValuePair{Key: common.EncryptionEzIDKey, Value: value})
		}
		return props
	}
	encryptedDB := append(ez("17"), &commonpb.KeyValuePair{Key: common.EncryptionRootKeyKey, Value: "root"})
	for _, tc := range []struct {
		name                             string
		schema, collection, db           []*commonpb.KeyValuePair
		missingCollection, missingSchema bool
		want                             error
	}{
		{name: "missing collection", missingCollection: true, want: merr.ErrParameterInvalid},
		{name: "missing schema", missingSchema: true, want: merr.ErrParameterInvalid},
		{name: "plain", collection: []*commonpb.KeyValuePair{{Key: "other", Value: "1"}}},
		{name: "plain to encrypted", db: encryptedDB, want: merr.ErrParameterInvalid},
		{name: "same zone", schema: ez("17"), db: encryptedDB, want: merr.ErrOperationNotSupported},
		{name: "mirrored ID", schema: ez("17"), collection: ez("17"), db: encryptedDB, want: merr.ErrOperationNotSupported},
		{name: "different zone", schema: ez("18"), db: encryptedDB, want: merr.ErrOperationNotSupported},
		{name: "encrypted to plain", schema: ez("17"), want: merr.ErrOperationNotSupported},
		{name: "collection only", collection: ez("17"), want: merr.ErrOperationNotSupported},
		{name: "empty", schema: ez(""), want: merr.ErrParameterInvalid},
		{name: "non-numeric", collection: ez("abc"), want: merr.ErrParameterInvalid},
		{name: "zero", schema: ez("0"), want: merr.ErrParameterInvalid},
		{name: "leading plus", schema: ez("+17"), want: merr.ErrParameterInvalid},
		{name: "negative", collection: ez("-1"), want: merr.ErrParameterInvalid},
		{name: "overflow", schema: ez("9223372036854775808"), want: merr.ErrParameterInvalid},
		{name: "duplicate schema", schema: ez("17", "17"), want: merr.ErrParameterInvalid},
		{name: "duplicate collection", collection: ez("17", "18"), want: merr.ErrParameterInvalid},
		{name: "conflict", schema: ez("17"), collection: ez("18"), want: merr.ErrParameterInvalid},
		{name: "malformed mirror", schema: ez("17"), collection: ez(""), want: merr.ErrParameterInvalid},
		{name: "orphan key", collection: []*commonpb.KeyValuePair{{Key: common.EncryptionRootKeyKey, Value: "root"}}, want: merr.ErrParameterInvalid},
		{name: "conflicting flag", schema: ez("17"), collection: []*commonpb.KeyValuePair{{Key: common.EncryptionEnabledKey, Value: "false"}}, want: merr.ErrParameterInvalid},
		{name: "unexpected cipher key", schema: []*commonpb.KeyValuePair{{Key: "cipher.unknown", Value: "1"}}, want: merr.ErrParameterInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := createTestSnapshotDataForMeta()
			data.Collection.Schema.Properties = tc.schema
			data.Collection.Properties = tc.collection
			if tc.missingSchema {
				data.Collection.Schema = nil
			}
			if tc.missingCollection {
				data.Collection = nil
			}
			restorer := &rootcoord.Core{}
			defer mockey.Mock((*rootcoord.Core).CheckRestoreTargetAbsent).Return(nil).Build().UnPatch()
			sm := &Manager{
				meta:                 meta.NewMetaWithDatabases(&metacache.DatabaseInfo{Name: "db", Properties: tc.db}),
				snapshotMeta:         &SnapshotMeta{},
				CollectionRestorer:   restorer,
				IsReplicatingCluster: func(context.Context) (bool, error) { return false, nil },
			}
			broadcastRestore := mockey.Mock((*Manager).broadcastRestoreCollection).Return(int64(77), nil).Build()
			defer broadcastRestore.UnPatch()
			closed := 0
			phase0 := &meta.CaptureBroadcastAPI{}
			defer mockey.Mock((*meta.CaptureBroadcastAPI).Close).To(func(*meta.CaptureBroadcastAPI) {
				closed++
			}).Build().UnPatch()
			ctx := context.Background()
			var jobID int64
			var err error
			if local {
				defer mockey.Mock((*SnapshotMeta).GetSnapshot).Return(cloneSnapshotInfo(data.SnapshotInfo), nil).Build().UnPatch()
				defer mockey.Mock((*SnapshotMeta).ReadSnapshotDataByID).Return(data, nil).Build().UnPatch()
				jobID, err = sm.RestoreSnapshot(ctx, 100, "snap", "target", "db",
					func(context.Context, int64, string, string, string) (broadcaster.BroadcastAPI, error) {
						return phase0, nil
					}, nil, nil, nil)
			} else {
				defer mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(&snapshotstorage.ResolvedForeignStorage{}, nil).Build().UnPatch()
				defer mockey.Mock((*SnapshotMeta).ReadAndValidateExternalSnapshotDataWithChunkManager).Return(data, nil).Build().UnPatch()
				jobID, err = sm.RestoreExternalSnapshot(ctx, "s3://bucket/snapshot.json", "target", "db", "",
					func(context.Context, string, string) (broadcaster.BroadcastAPI, error) { return phase0, nil },
					nil, nil, nil)
			}
			require.Equal(t, 1, closed)
			if tc.want == nil {
				require.NoError(t, err)
				require.Equal(t, int64(77), jobID)
				require.Equal(t, 1, broadcastRestore.Times())
				return
			}
			require.ErrorIs(t, err, tc.want)
			if tc.want == merr.ErrOperationNotSupported {
				require.ErrorContains(t, err, "bulk import")
				require.ErrorContains(t, err, "source_type=snapshot")
			}
			require.Zero(t, jobID)
			require.Zero(t, broadcastRestore.Times())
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

type (
	snapshotExportTestAllocator struct{ allocator.Allocator }
	snapshotExportTestScheduler struct {
		task.GlobalScheduler
		manager *SnapshotExportManager
	}
)

type snapshotExportTestWorker struct {
	session.SnapshotExportCluster
	manager *SnapshotExportManager
	mu      sync.Mutex
	results map[int64]*datapb.SnapshotExportCopyResponse
}

var snapshotExportTestHooks sync.Map

func newSnapshotExportManagerWithWorkers(t *testing.T, ctx context.Context, meta *snapshotExportMeta, sm *Manager) *SnapshotExportManager {
	t.Helper()
	if _, loaded := snapshotExportTestHooks.LoadOrStore(t, true); !loaded {
		mockExportSourceMetadataClient(t)
		if sm != nil && sm.snapshotMeta != nil && sm.snapshotMeta.chunkManager != nil {
			validation := mockey.Mock(snapshotstorage.ValidateSnapshotExportResult).Return(nil).Build()
			t.Cleanup(func() { validation.UnPatch() })
		}
		var ids atomic.Int64
		ids.Store(50000)
		a := mockey.Mock((*snapshotExportTestAllocator).AllocID).To(func(*snapshotExportTestAllocator, context.Context) (int64, error) { return ids.Add(1), nil }).Build()
		c := mockey.Mock((*snapshotExportTestWorker).CreateSnapshotExportCopy).To(func(w *snapshotExportTestWorker, node int64, req *datapb.SnapshotExportCopyRequest, resource taskcommon.Resource) error {
			w.mu.Lock()
			if _, ok := w.results[req.GetTaskId()]; ok {
				w.mu.Unlock()
				return nil
			}
			w.results[req.GetTaskId()] = &datapb.SnapshotExportCopyResponse{TaskId: req.GetTaskId(), State: datapb.ImportTaskStateV2_InProgress}
			w.mu.Unlock()
			w.manager.wg.Add(1)
			go func() {
				defer w.manager.wg.Done()
				resolved, err := snapshotstorage.ResolveForeignStorage(w.manager.ctx, snapshotstorage.InstanceConfigFromParamtable(Params), snapshotstorage.DirectionExport, req.GetTargetUri(), req.GetExternalSpec())
				var prepared *datapb.SnapshotExportCopyResponse
				if err == nil {
					prepared, err = snapshotstorage.ExecuteSnapshotExport(w.manager.ctx, req, w.manager.snapshotManager.snapshotMeta.chunkManager, resolved, make(chan struct{}, 16), nil)
				}

				w.mu.Lock()
				defer w.mu.Unlock()
				result, ok := w.results[req.GetTaskId()]
				if !ok {
					return
				}
				if err != nil {
					result.State = datapb.ImportTaskStateV2_Failed
					result.Reason = err.Error()
				} else {
					result.State = datapb.ImportTaskStateV2_Completed
					w.results[req.GetTaskId()] = prepared
				}
			}()
			return nil
		}).Build()
		q := mockey.Mock((*snapshotExportTestWorker).QuerySnapshotExportCopy).To(func(w *snapshotExportTestWorker, node, id int64) (*datapb.SnapshotExportCopyResponse, error) {
			w.mu.Lock()
			defer w.mu.Unlock()
			result, ok := w.results[id]
			if !ok {
				return nil, merr.ErrImportSysFailed
			}
			return proto.Clone(result).(*datapb.SnapshotExportCopyResponse), nil
		}).Build()
		d := mockey.Mock((*snapshotExportTestWorker).DropSnapshotExportCopy).To(func(w *snapshotExportTestWorker, node, id int64) error {
			w.mu.Lock()
			defer w.mu.Unlock()
			delete(w.results, id)
			return nil
		}).Build()
		e := mockey.Mock((*snapshotExportTestScheduler).Enqueue).To(func(s *snapshotExportTestScheduler, pending task.Task) {
			s.manager.wg.Add(1)
			go func() {
				defer s.manager.wg.Done()
				ticker := time.NewTicker(time.Millisecond)
				defer ticker.Stop()
				for {
					select {
					case <-s.manager.ctx.Done():
						return
					case <-ticker.C:
					}
					switch pending.GetTaskState() {
					case taskcommon.Init:
						pending.CreateTaskOnWorker(10, nil, taskcommon.Resource{CPU: 1, Memory: 1})
					case taskcommon.InProgress:
						pending.QueryTaskOnWorker(nil)
					default:
						pending.DropTaskOnWorker(nil)
						return
					}
				}
			}()
		}).Build()
		t.Cleanup(func() {
			e.UnPatch()
			d.UnPatch()
			q.UnPatch()
			c.UnPatch()
			a.UnPatch()
			snapshotExportTestHooks.Delete(t)
		})
	}
	if sm != nil && sm.snapshotMeta != nil && sm.snapshotMeta.chunkManager != nil {
		for _, job := range meta.GetJobs() {
			if job.record.GetCopyRequest() != nil {
				continue
			}
			if job.record.GetState() == datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing || isSnapshotExportTerminal(job.record.GetState()) {
				continue
			}
			snapshot, err := sm.ReadSnapshotData(ctx, job.record.GetCollectionId(), job.record.GetSnapshotName())
			if err != nil {
				continue
			}
			metadata, _, err := snapshotstorage.NewSnapshotWriter(sm.snapshotMeta.chunkManager).SaveToRootWithSize(ctx, snapshot, sm.snapshotMeta.chunkManager.RootPath(), datapb.SnapshotLayout_SnapshotLayoutReferenced)
			require.NoError(t, err)
			_, _, err = meta.UpdateJob(ctx, job.record.GetJobId(), func(latest *snapshotExportJobView) (bool, error) {
				latest.record.Progress = 5
				latest.record.CopyRequest = &datapb.SnapshotExportCopyRequest{JobId: job.record.GetJobId(), SnapshotId: snapshot.SnapshotInfo.GetId(), CollectionId: snapshot.SnapshotInfo.GetCollectionId(), SnapshotMetadataPath: metadata, SourceStorageConfig: snapshotstorage.StorageConfigFromInstance(Params), TargetUri: job.record.GetTargetS3Path(), ExternalSpec: job.record.GetExternalSpec(), DeadlineTime: job.record.GetDeadlineTime()}
				return false, nil
			})
			require.NoError(t, err)
		}
	}
	if sm != nil && sm.Allocator == nil {
		sm.Allocator = &snapshotExportTestAllocator{}
	}
	m := NewSnapshotExportManager(ctx, meta, sm, nil, nil)
	m.scheduler = &snapshotExportTestScheduler{manager: m}
	m.cluster = &snapshotExportTestWorker{manager: m, results: make(map[int64]*datapb.SnapshotExportCopyResponse)}
	if meta != nil {
		for _, job := range meta.GetJobs() {
			if !isSnapshotExportTerminal(job.record.GetState()) && job.record.GetState() != datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing {
				m.inspector.Start()
				break
			}
		}
		t.Cleanup(m.Close)
	}
	return m
}

type snapshotWholeWorker struct{ session.SnapshotExportCluster }

type snapshotExportProtocolClient struct{ internaltypes.DataNodeClient }

// Fixtures keep catalog initialization and mutation checks in one place;
// each test still drives the real manager and asserts its persisted outcomes.
func newSnapshotExportTestManager(t *testing.T, ctx context.Context, catalog *snapshotExportCatalogFake, sm *Manager) (*SnapshotExportManager, *snapshotExportMeta) {
	t.Helper()
	meta, err := NewSnapshotExportMeta(ctx, catalog)
	require.NoError(t, err)
	return NewSnapshotExportManager(ctx, meta, sm, nil, nil), meta
}

func updateSnapshotExportJob(t *testing.T, ctx context.Context, meta *snapshotExportMeta, id int64, change func(*snapshotExportJobView)) {
	t.Helper()
	_, _, err := meta.UpdateJob(ctx, id, func(job *snapshotExportJobView) (bool, error) {
		change(job)
		return false, nil
	})
	require.NoError(t, err)
}

func TestSnapshotExportRangeTask_SharedPoolProtocol(t *testing.T) {
	req, completed := snapshotRangeTaskFixture(3)
	req.TaskSlot = 8
	completed.Status = merr.Success()
	job := &snapshotExportJobView{
		record: &datapb.ExportSnapshotJob{
			JobId: 1, State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting,
			DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli()), CopyRequest: req,
		}, copyTasks: []*datapb.SnapshotExportCopyTask{{TaskId: req.TaskId, SegmentEnd: 1}},
	}
	m, meta := newSnapshotExportWorkerTestManager(t, newSnapshotExportCatalogFake(job))
	client := &snapshotExportProtocolClient{}
	nodes := session.NewNodeManager(func(context.Context, string, int64) (internaltypes.DataNodeClient, error) {
		return client, nil
	})
	require.NoError(t, nodes.AddNode(10, "shared-pool"))
	m.cluster = session.NewCluster(nodes).(session.SnapshotExportCluster)
	pending := &snapshotExportCopyTask{manager: m, request: req}
	resource := pending.GetTaskResource()
	require.EqualValues(t, 1<<30, resource.Memory)
	var created bool
	defer mockey.Mock((*snapshotExportProtocolClient).CreateTask).To(func(_ context.Context, in *workerpb.CreateTaskRequest, _ ...grpc.CallOption) (*commonpb.Status, error) {
		wireRequest := &datapb.SnapshotExportCopyRequest{}
		require.NoError(t, proto.Unmarshal(in.GetPayload(), wireRequest))
		require.True(t, proto.Equal(req, wireRequest))
		slots, err := taskcommon.NewProperties(in.GetProperties()).GetTaskSlot()
		require.NoError(t, err)
		require.Equal(t, req.TaskSlot, slots)
		require.Equal(t, slots, pending.GetTaskSlot())
		booked, err := taskcommon.NewProperties(in.GetProperties()).GetTaskResource()
		require.NoError(t, err)
		require.Equal(t, resource, booked)
		created = true
		return merr.Success(), nil
	}).Build().UnPatch()
	pending.CreateTaskOnWorker(10, nil, resource)
	require.True(t, created)

	var wireResponse *workerpb.QueryTaskResponse
	defer mockey.Mock((*snapshotExportProtocolClient).QueryTask).To(func(_ context.Context, in *workerpb.QueryTaskRequest, _ ...grpc.CallOption) (*workerpb.QueryTaskResponse, error) {
		id, err := taskcommon.NewProperties(in.GetProperties()).GetTaskID()
		require.NoError(t, err)
		require.Equal(t, req.TaskId, id)
		return wireResponse, nil
	}).Build().UnPatch()
	for _, state := range []taskcommon.State{taskcommon.None, taskcommon.Init, taskcommon.Retry, taskcommon.InProgress, taskcommon.Finished} {
		properties := taskcommon.NewProperties(nil)
		properties.AppendTaskState(state)
		properties.AppendReason("waiting for a worker")
		wireResponse = &workerpb.QueryTaskResponse{Status: merr.Success(), Properties: properties}
		if state == taskcommon.Finished {
			var err error
			wireResponse.Payload, err = proto.Marshal(completed)
			require.NoError(t, err)
		}
		pending.QueryTaskOnWorker(nil)
		saved, ok := meta.GetJob(job.record.JobId)
		require.True(t, ok)
		require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, saved.record.State, state.String())
		require.EqualValues(t, 10, saved.copyTasks[0].NodeId)
		require.Equal(t, req.TargetUri, saved.record.CopyRequest.TargetUri)
		require.Zero(t, pending.retryDelay)
		if state == taskcommon.Finished {
			require.True(t, proto.Equal(completed, saved.copyTasks[0].Result))
		} else {
			require.Nil(t, saved.copyTasks[0].Result)
			require.Equal(t, taskcommon.InProgress, pending.GetTaskState())
		}
	}
}

func TestSnapshotExportRangeTask_UnsupportedWorkerCleanup(t *testing.T) {
	req, _ := snapshotRangeTaskFixture(1)
	job := &snapshotExportJobView{
		record: &datapb.ExportSnapshotJob{
			JobId: 1, State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting,
			DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli()), CopyRequest: req,
			ExternalSpec: "test-credentials",
		}, copyTasks: []*datapb.SnapshotExportCopyTask{{TaskId: req.TaskId, SegmentEnd: 1}},
	}
	m, meta := newSnapshotExportWorkerTestManager(t, newSnapshotExportCatalogFake(job))
	client := &snapshotExportProtocolClient{}
	nodes := session.NewNodeManager(func(context.Context, string, int64) (internaltypes.DataNodeClient, error) { return client, nil })
	require.NoError(t, nodes.AddNode(10, "old-worker"))
	m.cluster = session.NewCluster(nodes).(session.SnapshotExportCluster)
	unsupported := merr.Status(merr.Wrap(merr.ErrServiceUnimplemented, "unrecognized task type"))
	defer mockey.Mock((*snapshotExportProtocolClient).CreateTask).Return(unsupported, nil).Build().UnPatch()
	pending := &snapshotExportCopyTask{manager: m, request: req}
	pending.CreateTaskOnWorker(10, nil, taskcommon.Resource{CPU: 1, Memory: 1})
	saved, _ := meta.GetJob(1)
	require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobFailed, saved.record.State)
	require.EqualValues(t, 10, saved.copyTasks[0].NodeId)
	dropErr := context.DeadlineExceeded
	defer mockey.Mock((*snapshotExportProtocolClient).DropTask).To(func(_ context.Context, in *workerpb.DropTaskRequest, _ ...grpc.CallOption) (*commonpb.Status, error) {
		typ, err := taskcommon.NewProperties(in.Properties).GetTaskType()
		require.NoError(t, err)
		require.Equal(t, taskcommon.SnapshotExportCopy, typ)
		return unsupported, dropErr
	}).Build().UnPatch()
	m.inspector.cleanup(saved, saved.copyTasks[0])
	saved, _ = meta.GetJob(1)
	require.EqualValues(t, 10, saved.copyTasks[0].NodeId, "transport failure must retain cleanup")
	dropErr = nil
	m.inspector.cleanups[2].resetBackoff()
	m.inspector.cleanup(saved, saved.copyTasks[0])
	saved, _ = meta.GetJob(1)
	require.Zero(t, saved.copyTasks[0].NodeId)
	require.Equal(t, taskcommon.Failed, pending.GetTaskState())
	// Retired assignments must also clear without removing another task's fence.
	updateSnapshotExportJob(t, context.Background(), meta, 1, func(j *snapshotExportJobView) {
		j.retiredTasks = []*datapb.SnapshotExportCopyTask{{TaskId: 3, NodeId: 10}, {TaskId: 4, NodeId: 10}}
	})
	require.True(t, m.cleanupExportCopyTask(1, &datapb.SnapshotExportCopyTask{TaskId: 3, NodeId: 10}, m.cluster))
	saved, _ = meta.GetJob(1)
	require.Len(t, saved.retiredTasks, 1)
	require.EqualValues(t, 4, saved.retiredTasks[0].TaskId)
	require.True(t, m.cleanupExportCopyTask(1, saved.retiredTasks[0], m.cluster))
	saved, _ = meta.GetJob(1)
	m.checker.recycleJob(saved, uint64(time.Now().UnixMilli()))
	saved, _ = meta.GetJob(1)
	require.Empty(t, saved.record.ExternalSpec)
	require.Nil(t, saved.record.CopyRequest)
	m.checker.recycleJob(saved, ^uint64(0))
	_, exists := meta.GetJob(1)
	require.False(t, exists, "unsupported workers must not block expired job removal")
}

func TestSnapshotExportRangeTask_CompletionPersistence(t *testing.T) {
	req, _ := snapshotRangeTaskFixture(600)
	job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{JobId: 1, State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli()), TotalFiles: 600, CopyRequest: req}, copyTasks: []*datapb.SnapshotExportCopyTask{{TaskId: 2, NodeId: 10, SegmentEnd: 1}}}
	catalog := newSnapshotExportCatalogFake(job)
	m, meta := newSnapshotExportWorkerTestManager(t, catalog)
	task := &snapshotExportCopyTask{manager: m, request: req}
	var writes, drops int
	catalog.beforeSave = func(*snapshotExportJobView) { writes++ }
	response := &datapb.SnapshotExportCopyResponse{TaskId: 2, TotalFiles: 600, State: datapb.ImportTaskStateV2_InProgress, CopiedFiles: 500, CopiedBytes: 500}
	defer mockey.Mock((*snapshotWholeWorker).QuerySnapshotExportCopy).To(func(*snapshotWholeWorker, int64, int64) (*datapb.SnapshotExportCopyResponse, error) {
		return proto.Clone(response).(*datapb.SnapshotExportCopyResponse), nil
	}).Build().UnPatch()
	defer mockey.Mock((*snapshotWholeWorker).DropSnapshotExportCopy).To(func(*snapshotWholeWorker, int64, int64) error {
		drops++
		saved, _ := meta.GetJob(1)
		require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, saved.record.State)
		require.NotNil(t, saved.copyTasks[0].Result)
		return nil
	}).Build().UnPatch()
	for i := 0; i < 10; i++ {
		task.QueryTaskOnWorker(nil)
	}
	require.Zero(t, writes)
	require.Zero(t, drops)
	saved, _ := meta.GetJob(1)
	require.Zero(t, saved.record.CopiedFiles)
	require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, saved.record.State)
	info, err := m.GetJobInfo(1)
	require.NoError(t, err)
	require.EqualValues(t, 500, info.CopiedFiles)
	_, response = snapshotRangeTaskFixture(600)
	catalog.saveErr = merr.ErrServiceUnavailable
	task.QueryTaskOnWorker(nil)
	require.Zero(t, drops)
	saved, _ = meta.GetJob(1)
	require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, saved.record.State)
	require.Nil(t, saved.copyTasks[0].Result)
	catalog.saveErr = nil
	task.resetBackoff()
	task.QueryTaskOnWorker(nil)
	saved, _ = meta.GetJob(1)
	require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, saved.record.State)
	require.NotNil(t, saved.copyTasks[0].Result)
	require.EqualValues(t, 600, saved.copyTasks[0].Result.CopiedFiles)
	require.Zero(t, saved.record.CopiedFiles)
	require.Empty(t, saved.record.SnapshotMetadataUri)
	require.Zero(t, drops)
	m.inspector.cleanup(saved, saved.copyTasks[0])
	require.Equal(t, 1, drops)
	saved, _ = meta.GetJob(1)
	require.Zero(t, saved.copyTasks[0].NodeId)
	require.NotNil(t, saved.copyTasks[0].Result)
}

func TestSnapshotExportRangeTask_TerminalCleanupBackoff(t *testing.T) {
	job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{JobId: 1, State: datapb.ExportSnapshotJobState_ExportSnapshotJobFailed, PinId: 99, EndTime: 1}, copyTasks: []*datapb.SnapshotExportCopyTask{{TaskId: 2, NodeId: 10, SegmentEnd: 1}}}
	catalog := newSnapshotExportCatalogFake(job)
	m, meta := newSnapshotExportWorkerTestManager(t, catalog)
	calls := 0
	dropErr := context.DeadlineExceeded
	defer mockey.Mock((*snapshotWholeWorker).DropSnapshotExportCopy).To(func(*snapshotWholeWorker, int64, int64) error { calls++; return dropErr }).Build().UnPatch()
	m.inspector.cleanup(job, job.copyTasks[0])
	for n := 0; n < 10; n++ {
		m.inspector.cleanup(job, job.copyTasks[0])
	}
	require.Equal(t, 1, calls, "inspection must retain cleanup backoff")
	saved, _ := meta.GetJob(1)
	require.EqualValues(t, 99, saved.record.PinId)
	require.EqualValues(t, 10, saved.copyTasks[0].NodeId)
	retry := m.inspector.cleanups[2]
	for n := 0; n < 10; n++ {
		retry.backoff()
	}
	require.Equal(t, time.Minute, retry.retryDelay)
	dropErr = nil
	retry.resetBackoff()
	catalog.saveErr = errors.New("catalog unavailable")
	m.inspector.cleanup(job, job.copyTasks[0])
	saved, _ = meta.GetJob(1)
	require.EqualValues(t, 10, saved.copyTasks[0].NodeId, "Drop success alone must not forget the assignment")
	catalog.saveErr = nil
	// Restart loses in-memory backoff, but durable assignments still drive cleanup.
	m.inspector = &snapshotExportInspector{manager: m, cleanups: make(map[int64]*snapshotExportCopyTask)}
	m.inspector.cleanup(saved, saved.copyTasks[0])
	saved, _ = meta.GetJob(1)
	require.Zero(t, saved.copyTasks[0].NodeId)
	require.Empty(t, m.inspector.cleanups)
	require.Equal(t, 3, calls)
}

func TestSnapshotExportRangeTask_InvalidResultsAndRetry(t *testing.T) {
	for _, mode := range []string{"identity", "totals", "worker failure", "transport", "expired", "late success", "late failure", "late missing", "expired response", "expired failure", "create permanent", "create ambiguous"} {
		t.Run(mode, func(t *testing.T) {
			req, response := snapshotRangeTaskFixture(2)
			job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{JobId: 1, State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli()), TotalFiles: 2, CopyRequest: req}, copyTasks: []*datapb.SnapshotExportCopyTask{{TaskId: 2, NodeId: 10, SegmentEnd: 1}}}
			if mode == "expired" {
				job.record.DeadlineTime = 1
			}
			m, meta := newSnapshotExportWorkerTestManager(t, newSnapshotExportCatalogFake(job))
			pending := &snapshotExportCopyTask{manager: m, request: req}
			defer mockey.Mock((*snapshotWholeWorker).QuerySnapshotExportCopy).To(func(*snapshotWholeWorker, int64, int64) (*datapb.SnapshotExportCopyResponse, error) {
				switch mode {
				case "identity":
					response.TaskId++
				case "totals":
					response.CopiedFiles--
				case "worker failure":
					response.State = datapb.ImportTaskStateV2_Failed
					response.Reason = "copy failed"
				case "transport":
					return nil, context.DeadlineExceeded
				case "late success", "late failure", "late missing", "expired response", "expired failure":
					updateSnapshotExportJob(t, context.Background(), meta, 1, func(j *snapshotExportJobView) {
						if mode == "expired response" || mode == "expired failure" {
							j.record.DeadlineTime = 1
						} else {
							j.copyTasks[0].TaskId, j.copyTasks[0].NodeId = 3, 11
						}
					})
					if mode == "late missing" {
						return nil, merr.ErrNodeNotFound
					}
					if mode == "late failure" || mode == "expired failure" {
						response.State = datapb.ImportTaskStateV2_Failed
					}
				}
				return response, nil
			}).Build().UnPatch()
			if strings.HasPrefix(mode, "create") {
				createErr := error(merr.ErrDataIntegrity)
				if mode == "create ambiguous" {
					createErr = context.DeadlineExceeded
				}
				create := mockey.Mock((*snapshotWholeWorker).CreateSnapshotExportCopy).Return(createErr).Build()
				defer create.UnPatch()
				pending.CreateTaskOnWorker(10, nil, taskcommon.Resource{CPU: 1, Memory: 1})
			} else {
				pending.QueryTaskOnWorker(nil)
			}
			latest, _ := meta.GetJob(1)
			if mode == "transport" || mode == "create ambiguous" || mode == "late success" || mode == "late failure" || mode == "late missing" || mode == "expired response" {
				require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, latest.record.State)
				if !strings.HasPrefix(mode, "late ") {
					require.False(t, pending.ready())
				}
				if strings.HasPrefix(mode, "late ") {
					require.EqualValues(t, 3, latest.copyTasks[0].TaskId)
					require.Nil(t, latest.copyTasks[0].Result)
					require.Zero(t, latest.record.CopiedFiles)
				}
			} else {
				require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobFailed, latest.record.State)
				if mode == "expired" || mode == "expired failure" {
					require.Equal(t, "snapshot export job timed out", latest.record.Reason)
				}
				require.Nil(t, latest.record.CopyRequest)
			}
			require.NotEqual(t, datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing, latest.record.State)
			m.cancel()
			pending.fail(merr.ErrServiceUnavailable)
		})
	}
}

func TestSnapshotExportRangeTask_AssignmentAndCleanupFencing(t *testing.T) {
	job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{JobId: 1, State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli())}, copyTasks: []*datapb.SnapshotExportCopyTask{{TaskId: 2, NodeId: 10, SegmentEnd: 1}}}
	catalog := newSnapshotExportCatalogFake(job)
	m, meta := newSnapshotExportWorkerTestManager(t, catalog)
	m.cluster = &snapshotWholeWorker{}
	pending := &snapshotExportCopyTask{manager: m, request: &datapb.SnapshotExportCopyRequest{JobId: 1, TaskId: 2}}
	defer mockey.Mock((*snapshotWholeWorker).CreateSnapshotExportCopy).To(func(*snapshotWholeWorker, int64, *datapb.SnapshotExportCopyRequest, taskcommon.Resource) error {
		t.Fatal("assignment must not move between workers")
		return nil
	}).Build().UnPatch()
	pending.CreateTaskOnWorker(11, nil, taskcommon.Resource{CPU: 1, Memory: 1})
	require.False(t, m.cleanupExportCopyTask(1, job.copyTasks[0], nil))
	require.True(t, m.cleanupExportCopyTask(99, job.copyTasks[0], m.cluster))
	defer mockey.Mock((*snapshotWholeWorker).DropSnapshotExportCopy).Return(nil).Build().UnPatch()
	require.True(t, m.cleanupExportCopyTask(1, &datapb.SnapshotExportCopyTask{TaskId: 3, NodeId: 11}, m.cluster))
	require.True(t, m.cleanupExportCopyTask(1, job.copyTasks[0], m.cluster))
	latest, _ := meta.GetJob(1)
	require.Equal(t, job.copyTasks[0], latest.copyTasks[0], "neither stale nor active execution may clear the assignment")
	updateSnapshotExportJob(t, context.Background(), meta, 1, func(j *snapshotExportJobView) {
		j.record.State = datapb.ExportSnapshotJobState_ExportSnapshotJobFailed
	})
	pending.CreateTaskOnWorker(10, nil, taskcommon.Resource{CPU: 1, Memory: 1})
	m.inspector.cleanup(job, job.copyTasks[0])
	latest, _ = meta.GetJob(1)
	require.Zero(t, latest.copyTasks[0].NodeId)
}

func newSnapshotExportWorkerTestManager(t *testing.T, catalog *snapshotExportCatalogFake) (*SnapshotExportManager, *snapshotExportMeta) {
	t.Helper()
	manager, meta := newSnapshotExportTestManager(t, context.Background(), catalog, nil)
	manager.cluster = &snapshotWholeWorker{}
	manager.scheduler = &snapshotExportTestScheduler{manager: manager}
	t.Cleanup(manager.Close)
	return manager, meta
}

func snapshotPreparedTaskFixture(total int64) (*datapb.SnapshotExportCopyRequest, *datapb.SnapshotExportCopyResponse) {
	req := &datapb.SnapshotExportCopyRequest{JobId: 1, TaskId: 2, SnapshotId: 1, CollectionId: 100, SnapshotMetadataPath: "source/snapshots/100/metadata/1.json", TargetUri: "s3://bucket/export", SourceStorageConfig: snapshotExportStorageConfig("source")}
	result := &datapb.SnapshotExportCopyResponse{TaskId: 2, State: datapb.ImportTaskStateV2_Completed, TotalFiles: total, CopiedFiles: total, CopiedBytes: total}
	return req, result
}

func snapshotRangeTaskFixture(total int64) (*datapb.SnapshotExportCopyRequest, *datapb.SnapshotExportCopyResponse) {
	req, result := snapshotPreparedTaskFixture(total)
	req.SegmentEnd = 1
	return req, result
}

func TestSnapshotExportShards_FrozenRequest(t *testing.T) {
	for _, mode := range []string{"success", "catalog failure", "missing snapshot", "invalid identity", "expired", "oversized", "oversized server config", "concurrent request", "concurrent terminal"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			slotKey := Params.DataCoordCfg.SnapshotTaskSlotUsage.Key
			Params.Save(slotKey, "16")
			defer Params.Reset(slotKey)
			job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{JobId: 1, CollectionId: 100, SnapshotName: "snapshot", TargetS3Path: "s3://bucket/export", State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli())}}
			info := &datapb.SnapshotInfo{Id: 11, CollectionId: 100, S3Location: "source/snapshots/100/metadata/11.json"}
			var readErr error
			switch mode {
			case "invalid identity":
				info.Id = 0
			case "missing snapshot":
				readErr = merr.ErrServiceUnavailable
			case "expired":
				job.record.DeadlineTime = 1
			case "oversized server config":
				defer mockey.Mock(snapshotstorage.StorageConfigFromInstance).Return(&indexpb.StorageConfig{GcpCredentialJSON: strings.Repeat("x", snapshotstorage.SnapshotExportMaxRequestBytes)}).Build().UnPatch()
			case "oversized":
				job.record.ExternalSpec = strings.Repeat("x", snapshotstorage.SnapshotExportMaxRequestBytes)
			}
			catalog := newSnapshotExportCatalogFake(job)
			manager, meta := newSnapshotExportTestManager(t, ctx, catalog, &Manager{snapshotMeta: &SnapshotMeta{}})
			defer manager.Close()
			var lookups int
			defer mockey.Mock((*SnapshotMeta).GetSnapshot).To(func(*SnapshotMeta, context.Context, int64, string) (*datapb.SnapshotInfo, error) {
				lookups++
				if strings.HasPrefix(mode, "concurrent ") {
					updateSnapshotExportJob(t, ctx, meta, 1, func(current *snapshotExportJobView) {
						if mode == "concurrent terminal" {
							current.record.State = datapb.ExportSnapshotJobState_ExportSnapshotJobFailed
						} else {
							current.record.CopyRequest = &datapb.SnapshotExportCopyRequest{SnapshotId: 22}
						}
					})
				}
				return info, readErr
			}).Build().UnPatch()
			if mode == "catalog failure" {
				catalog.saveErr = merr.ErrServiceUnavailable
			}
			saved, err := manager.prepareWorkerRequest(ctx, job)
			if mode != "success" && mode != "concurrent request" {
				require.Error(t, err)
				if strings.HasPrefix(mode, "oversized") {
					require.ErrorIs(t, err, merr.ErrServiceInternal)
				}
				if mode == "concurrent terminal" {
					require.ErrorIs(t, err, errSnapshotExportJobStopped)
				}
				return
			}
			if mode == "concurrent request" {
				require.EqualValues(t, 22, saved.record.GetCopyRequest().GetSnapshotId())
				require.EqualValues(t, 1, (&snapshotExportCopyTask{request: saved.record.CopyRequest}).GetTaskSlot())
			}
			require.NoError(t, err)
			if mode == "success" {
				require.EqualValues(t, 16, (&snapshotExportCopyTask{request: saved.record.CopyRequest}).GetTaskSlot())
			}
			frozen := proto.Clone(saved.record.GetCopyRequest())
			Params.Save(slotKey, "32")
			// Recovery must not resolve a renamed/replaced snapshot or adopt changed config.
			info.Id = 22
			info.S3Location = "different"
			again, err := manager.prepareWorkerRequest(ctx, saved)
			require.NoError(t, err)
			require.True(t, proto.Equal(frozen, again.record.CopyRequest))
			require.Equal(t, 1, lookups)
			require.Zero(t, again.record.TotalFiles)
		})
	}
}

func TestSnapshotExportShards_ExecutionCredentials(t *testing.T) {
	for _, provider := range []string{objectstorage.CloudProviderAWS, objectstorage.CloudProviderAzure, objectstorage.CloudProviderGCP, "iam"} {
		t.Run(provider, func(t *testing.T) {
			ctx := context.Background()
			auth := snapshotExportStorageConfig("frozen-bucket")
			auth.CloudProvider, auth.RootPath = provider, "frozen-root"
			auth.AccessKeyID, auth.SecretAccessKey = "instance-account", "instance/secret"
			if provider == objectstorage.CloudProviderGCP {
				auth.AccessKeyID, auth.SecretAccessKey = "", ""
				auth.GcpCredentialJSON = `{"private_key":"instance-json-secret"}`
			}
			if provider == "iam" {
				auth.CloudProvider, auth.UseIAM = objectstorage.CloudProviderAWS, true
				auth.AccessKeyID, auth.SecretAccessKey = "", ""
			}
			original := proto.Clone(auth).(*indexpb.StorageConfig)
			defer mockey.Mock(snapshotstorage.StorageConfigFromInstance).To(func(*paramtable.ComponentParam) *indexpb.StorageConfig {
				return proto.Clone(auth).(*indexpb.StorageConfig)
			}).Build().UnPatch()
			defer mockey.Mock((*SnapshotMeta).GetSnapshot).Return(&datapb.SnapshotInfo{Id: 1, CollectionId: 100, S3Location: "frozen-root/snapshots/100/metadata/1.json"}, nil).Build().UnPatch()
			job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{
				JobId: 1, CollectionId: 100, State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting,
				TargetS3Path: "s3://target/export", DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli()),
			}}
			catalog := newSnapshotExportCatalogFake(job)
			catalog.beforeSave = func(saved *snapshotExportJobView) {
				data, err := proto.Marshal(saved.record)
				require.NoError(t, err)
				for _, secret := range []string{"instance/secret", "instance-json-secret", "runtime/secret", "runtime-json-secret"} {
					require.NotContains(t, string(data), secret)
				}
				if provider != objectstorage.CloudProviderAzure {
					require.Empty(t, saved.record.GetCopyRequest().GetSourceStorageConfig().GetAccessKeyID())
				}
			}
			m, _ := newSnapshotExportWorkerTestManager(t, catalog)
			m.snapshotManager = &Manager{snapshotMeta: &SnapshotMeta{}, Allocator: &snapshotExportTestAllocator{}}
			defer mockey.Mock((*snapshotExportTestAllocator).AllocID).Return(int64(100), nil).Build().UnPatch()
			_, err := m.prepareWorkerRequest(ctx, job)
			require.NoError(t, err)
			// Recover from the catalog, without rereading the snapshot or persisting auth.
			m.meta, err = NewSnapshotExportMeta(ctx, catalog)
			require.NoError(t, err)
			job, _ = m.meta.GetJob(1)
			frozen := proto.Clone(job.record.CopyRequest)
			expected := proto.Clone(original).(*indexpb.StorageConfig)
			auth.Address, auth.BucketName, auth.RootPath = "changed-endpoint", "changed-bucket", "changed-root"
			if provider == objectstorage.CloudProviderAWS || provider == objectstorage.CloudProviderAzure {
				auth.AccessKeyID, auth.SecretAccessKey = "runtime-account", "runtime/secret"
				expected.SecretAccessKey = auth.SecretAccessKey
				if provider != objectstorage.CloudProviderAzure {
					expected.AccessKeyID = auth.AccessKeyID
				}
			}
			if provider == objectstorage.CloudProviderGCP {
				auth.GcpCredentialJSON = `{"private_key":"runtime-json-secret"}`
				expected.GcpCredentialJSON = auth.GcpCredentialJSON
			}
			failure := merr.Wrapf(merr.ErrIoTooManyRequests, "copy %s %s %s %s", expected.AccessKeyID, expected.SecretAccessKey, url.QueryEscape(expected.SecretAccessKey), expected.GcpCredentialJSON)
			checkFailure := func(err error) {
				require.ErrorIs(t, err, merr.ErrIoTooManyRequests)
				require.Equal(t, merr.Code(failure), merr.Code(err))
				for _, secret := range []string{"runtime-account", "runtime/secret", url.QueryEscape("runtime/secret"), "runtime-json-secret"} {
					require.NotContains(t, err.Error(), secret)
				}
			}
			create := mockey.Mock(storage.NewRemoteChunkManager).To(func(_ context.Context, cfg *objectstorage.Config) (*storage.RemoteChunkManager, error) {
				require.Equal(t, expected.AccessKeyID, cfg.AccessKeyID)
				require.Equal(t, expected.SecretAccessKey, cfg.SecretAccessKeyID)
				require.Equal(t, expected.GcpCredentialJSON, cfg.GcpCredentialJSON)
				require.Equal(t, original.Address, cfg.Address)
				require.Equal(t, original.BucketName, cfg.BucketName)
				require.Equal(t, original.RootPath, cfg.RootPath)
				return nil, failure
			}).Build()
			defer create.UnPatch()
			_, err = m.prepareExportCopyPlan(ctx, job)
			checkFailure(err)
			checkFailure(m.finalizeExportCopyPlan(ctx, job))
			var queued *snapshotExportCopyTask
			m.scheduler = &snapshotExportTestScheduler{}
			defer mockey.Mock((*snapshotExportTestScheduler).Enqueue).To(func(_ *snapshotExportTestScheduler, task task.Task) { queued = task.(*snapshotExportCopyTask) }).Build().UnPatch()
			shard := &datapb.SnapshotExportCopyTask{TaskId: 2, SegmentEnd: 1}
			updateSnapshotExportJob(t, ctx, m.meta, 1, func(j *snapshotExportJobView) {
				j.copyTasks = []*datapb.SnapshotExportCopyTask{shard}
				j.record.CopyPlanComplete = true
				j.record.CopySegmentCount = shard.GetSegmentEnd()
			})
			m.inspector.enqueue(job, shard)
			require.True(t, proto.Equal(expected, queued.request.SourceStorageConfig))
			request := proto.Clone(queued.request)
			rpc := mockey.Mock((*snapshotWholeWorker).CreateSnapshotExportCopy).To(func(_ *snapshotWholeWorker, _ int64, req *datapb.SnapshotExportCopyRequest, resource taskcommon.Resource) error {
				require.True(t, proto.Equal(request, req))
				require.Equal(t, taskcommon.Resource{CPU: 1, Memory: 1}, resource)
				return nil
			}).Build()
			defer rpc.UnPatch()
			queued.CreateTaskOnWorker(7, nil, taskcommon.Resource{CPU: 1, Memory: 1})
			auth.SecretAccessKey = "changed-after-dispatch"
			queued.CreateTaskOnWorker(7, nil, taskcommon.Resource{CPU: 1, Memory: 1})
			require.Equal(t, 2, rpc.Times())
			require.True(t, proto.Equal(frozen, job.record.CopyRequest))
			queued.fail(failure)
			failed, _ := m.meta.GetJob(1)
			require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobFailed, failed.record.State)
			require.NotContains(t, failed.record.Reason, "runtime/secret")
			require.NotContains(t, failed.record.Reason, url.QueryEscape("runtime/secret"))
			require.NotContains(t, failed.record.Reason, "runtime-json-secret")

			// Publishing recovery needs only the target. Exercise real staging
			// publication after a retryable resolver error, without any source client.
			auth.SecretAccessKey = expected.SecretAccessKey
			targetRoot := path.Join(t.TempDir(), "export")
			target := storage.NewLocalChunkManager(objectstorage.RootPath(path.Dir(targetRoot)))
			publishing := preparePublishingSnapshotExportJob(t, target, targetRoot, 1)
			publishing.record.CopyRequest = job.record.CopyRequest
			catalog = newSnapshotExportCatalogFake(publishing)
			m.meta, err = NewSnapshotExportMeta(ctx, catalog)
			require.NoError(t, err)
			resolveErr := failure
			var cancelResolve context.CancelFunc
			closedForeign := 0
			defer mockey.Mock(closeExportStorageClient).To(func(cm storage.ChunkManager) {
				if cm == target {
					closedForeign++
				}
			}).Build().UnPatch()
			defer mockey.Mock(snapshotstorage.ResolveForeignStorage).To(func(_ context.Context, cfg *objectstorage.Config, _ snapshotstorage.Direction, _, _ string) (*snapshotstorage.ResolvedForeignStorage, error) {
				require.Equal(t, original.Address, cfg.Address)
				require.Equal(t, expected.AccessKeyID, cfg.AccessKeyID)
				require.Equal(t, expected.SecretAccessKey, cfg.SecretAccessKeyID)
				if cancelResolve != nil {
					cancelResolve()
				}
				return &snapshotstorage.ResolvedForeignStorage{ForeignCM: target}, resolveErr
			}).Build().UnPatch()
			checkFailure(m.executeSnapshotExportPublication(ctx, publishing))
			require.Zero(t, closedForeign, "failed resolution should not close a nil/unreturned client")
			resolveErr = nil
			require.NoError(t, m.executeSnapshotExportPublication(ctx, publishing))
			require.Equal(t, 1, closedForeign, "publication must close the resolved foreign storage client")
			require.Equal(t, 2, create.Times())
			completed, _ := m.meta.GetJob(1)
			require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted, completed.record.State)
			require.ErrorIs(t, m.executeSnapshotExportPublication(ctx, completed), errSnapshotExportJobStopped)
			// Cancellation after resolution must remain recognizable through redaction.
			canceledCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			cancelResolve = cancel
			require.ErrorIs(t, m.executeSnapshotExportPublication(canceledCtx, publishing), context.Canceled)
			require.Equal(t, 2, closedForeign, "canceled publication must still close the resolved foreign storage client")
		})
	}
	// Pre-change requests retain embedded authentication; partial legacy fixtures
	// and cleanup requests must not gain credentials or mutate their inputs.
	for _, cfg := range []*indexpb.StorageConfig{nil, {AccessKeyID: "legacy-ak"}, {SecretAccessKey: "legacy-sk"}, {GcpCredentialJSON: "legacy-json"}} {
		frozen := &datapb.SnapshotExportCopyRequest{SourceStorageConfig: cfg}
		require.True(t, proto.Equal(frozen, snapshotExportExecutionRequest(frozen)))
	}
	require.Nil(t, snapshotExportExecutionRequest(nil))
}

func TestSnapshotExportShards_DispatchBoundaries(t *testing.T) {
	mockExportSourceMetadataClient(t)
	defer mockey.Mock((*snapshotstorage.SnapshotReader).ReadSnapshot).Return(&snapshotstorage.SnapshotData{SnapshotInfo: &datapb.SnapshotInfo{Id: 1, CollectionId: 100}, ManifestPaths: []string{"source/1.avro"}}, nil).Build().UnPatch()

	for _, mode := range []string{"two ready ranges", "no scheduler", "prepare failure", "expired", "allocation failure", "stopped during allocation", "assignment persistence", "canceled", "job removed", "terminal", "worker lost", "publishing"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			req, _ := snapshotPreparedTaskFixture(1)
			job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{JobId: 1, State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli()), CopyRequest: req}}
			if mode == "two ready ranges" {
				job.record.CopyPlanComplete = true

				req.SourceStorageConfig.CloudProvider = objectstorage.CloudProviderAzure
				job.copyTasks = []*datapb.SnapshotExportCopyTask{{TaskId: 10, SegmentEnd: 1}, {TaskId: 11, SegmentStart: 1, SegmentEnd: 2}}
			}
			catalog := newSnapshotExportCatalogFake(job)
			m, meta := newSnapshotExportTestManager(t, ctx, catalog, &Manager{snapshotMeta: &SnapshotMeta{}, Allocator: &snapshotExportTestAllocator{}})
			defer m.Close()
			m.cluster = &snapshotWholeWorker{}
			if mode != "no scheduler" {
				m.scheduler = &snapshotExportTestScheduler{manager: m}
			}
			var prepareErr error
			if mode == "prepare failure" {
				prepareErr = merr.ErrServiceUnavailable
			}
			if mode == "expired" {
				job.record.DeadlineTime = 1
			}
			prepare := mockey.Mock((*SnapshotExportManager).prepareWorkerRequest).Return(job, prepareErr).Build()
			defer prepare.UnPatch()
			defer mockey.Mock((*snapshotExportTestAllocator).AllocID).To(func(*snapshotExportTestAllocator, context.Context) (int64, error) {
				switch mode {
				case "allocation failure":
					return 0, merr.ErrServiceUnavailable
				case "assignment persistence":
					catalog.saveErr = merr.ErrServiceUnavailable
				case "stopped during allocation":
					updateSnapshotExportJob(t, ctx, meta, 1, func(j *snapshotExportJobView) {
						j.record.State = datapb.ExportSnapshotJobState_ExportSnapshotJobFailed
					})
				}
				return 2, nil
			}).Build().UnPatch()
			calls := 0
			defer mockey.Mock((*snapshotExportTestScheduler).Enqueue).To(func(_ *snapshotExportTestScheduler, pending task.Task) {
				calls++
				switch mode {
				case "job removed":
					require.NoError(t, meta.DropJob(ctx, 1))
				case "terminal", "worker lost", "publishing":
					if calls > 1 {
						cancel()
						return
					}
					updateSnapshotExportJob(t, ctx, meta, 1, func(j *snapshotExportJobView) {
						switch mode {
						case "publishing":
							j.record.State = datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing
						case "terminal":
							j.record.State = datapb.ExportSnapshotJobState_ExportSnapshotJobFailed
						default:
							replaceExportTask(j, j.copyTasks[0].TaskId, 3)
						}
					})
				default:
					if mode != "two ready ranges" || calls == 2 {
						cancel()
					}
				}
			}).Build().UnPatch()
			m.inspector.Start()
			defer m.Close()
			err := m.copyOnWorker(ctx, job)
			m.Close()
			if mode == "publishing" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
			if mode == "two ready ranges" {
				require.Equal(t, 2, calls, "all ready ranges must be enqueued in the same pass")
			}
			if mode == "worker lost" {
				require.Equal(t, 2, calls)
			}
		})
	}
}

func TestSnapshotExportRangeTask_WorkerLossPersistenceBackoff(t *testing.T) {
	ctx := context.Background()
	req, _ := snapshotRangeTaskFixture(1)
	job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{JobId: 1, State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli()), CopyRequest: req}, copyTasks: []*datapb.SnapshotExportCopyTask{{TaskId: 2, NodeId: 10, SegmentEnd: 1}}}
	catalog := newSnapshotExportCatalogFake(job)
	m, meta := newSnapshotExportTestManager(t, ctx, catalog, &Manager{Allocator: &snapshotExportTestAllocator{}})
	defer m.Close()
	m.cluster = &snapshotWholeWorker{}
	allocErr := error(merr.ErrServiceUnavailable)
	defer mockey.Mock((*snapshotExportTestAllocator).AllocID).To(func(context.Context) (int64, error) { return 3, allocErr }).Build().UnPatch()
	var queries int
	defer mockey.Mock((*snapshotWholeWorker).QuerySnapshotExportCopy).To(func(*snapshotWholeWorker, int64, int64) (*datapb.SnapshotExportCopyResponse, error) {
		queries++
		return nil, merr.ErrNodeNotFound
	}).Build().UnPatch()
	pending := &snapshotExportCopyTask{manager: m, request: req}
	pending.QueryTaskOnWorker(nil)
	saved, _ := meta.GetJob(1)
	require.Equal(t, job.copyTasks, saved.copyTasks)
	require.Empty(t, saved.retiredTasks)
	require.False(t, pending.ready())
	allocErr = nil
	pending.resetBackoff()
	catalog.saveErr = merr.ErrServiceUnavailable
	pending.QueryTaskOnWorker(nil)
	saved, _ = meta.GetJob(1)
	require.Len(t, saved.copyTasks, 1)
	require.Equal(t, req.TargetUri, saved.record.CopyRequest.TargetUri)
	require.False(t, pending.ready())
	for i := 0; i < 10; i++ {
		pending.QueryTaskOnWorker(nil)
	}
	require.Equal(t, 2, queries)
	require.Empty(t, m.inspector.wakeCh, "uncommitted replacement must not notify admission")
	catalog.saveErr = nil
	pending.resetBackoff()
	pending.QueryTaskOnWorker(nil)
	saved, _ = meta.GetJob(1)
	require.Len(t, saved.copyTasks, 1)
	require.EqualValues(t, 3, saved.copyTasks[0].TaskId)
	require.Zero(t, saved.copyTasks[0].NodeId)
	require.Equal(t, req.TargetUri, saved.record.CopyRequest.TargetUri)
	require.Len(t, saved.retiredTasks, 1)
	require.Equal(t, 3, queries)
	require.Equal(t, taskcommon.None, pending.GetTaskState())
}

// Allocation may yield while another reconciliation finishes or replaces a task.
func TestSnapshotExportRangeTask_LossRaces(t *testing.T) {
	for _, mode := range []string{"completed", "retired", "expired"} {
		t.Run(mode, func(t *testing.T) {
			req, result := snapshotRangeTaskFixture(1)
			job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{JobId: 1, State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli()), CopyRequest: req}, copyTasks: []*datapb.SnapshotExportCopyTask{{TaskId: 2, NodeId: 10, SegmentEnd: 1}}}
			catalog := newSnapshotExportCatalogFake(job)
			m, meta := newSnapshotExportWorkerTestManager(t, catalog)
			m.snapshotManager = &Manager{Allocator: &snapshotExportTestAllocator{}}
			m.cluster = &snapshotWholeWorker{}
			defer mockey.Mock((*snapshotWholeWorker).QuerySnapshotExportCopy).Return(nil, merr.ErrNodeNotFound).Build().UnPatch()
			defer mockey.Mock((*snapshotExportTestAllocator).AllocID).To(func(context.Context) (int64, error) {
				updateSnapshotExportJob(t, context.Background(), meta, 1, func(j *snapshotExportJobView) {
					switch mode {
					case "completed":
						j.copyTasks[0].Result = result
					case "retired":
						replaceExportTask(j, 2, 4)
					case "expired":
						j.record.DeadlineTime = 1
					}
				})
				return 3, nil
			}).Build().UnPatch()
			pending := &snapshotExportCopyTask{manager: m, request: req}
			pending.QueryTaskOnWorker(nil)
			require.Empty(t, m.inspector.wakeCh, "a skipped or failed replacement must not notify admission")
			saved, _ := meta.GetJob(1)
			require.Len(t, saved.copyTasks, 1)
			require.NotEqualValues(t, 3, saved.copyTasks[0].TaskId)
			if mode == "retired" {
				require.Len(t, saved.retiredTasks, 1)
				require.EqualValues(t, 4, saved.copyTasks[0].TaskId)
			} else {
				require.Empty(t, saved.retiredTasks)
			}
			if mode == "completed" {
				require.True(t, proto.Equal(result, saved.copyTasks[0].Result))
			}
			if mode == "expired" {
				require.False(t, pending.ready())
			}
		})
	}
}

func TestSnapshotExportShards_PlanningAndTaskFencing(t *testing.T) {
	mockExportSourceMetadataClient(t)
	for _, lost := range []error{merr.ErrNodeNotFound, merr.ErrImportSysFailed} {
		t.Run(lost.Error(), func(t *testing.T) {
			ctx := context.Background()
			cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
			snapshot := &snapshotstorage.SnapshotData{SnapshotInfo: &datapb.SnapshotInfo{Id: 1, CollectionId: 100}, Collection: &datapb.CollectionDescription{}, Segments: []*datapb.SegmentDescription{{SegmentId: 1}, {SegmentId: 2}, {SegmentId: 3}}}
			metadata, _, err := snapshotstorage.NewSnapshotWriter(cm).SaveToRootWithSize(ctx, snapshot, cm.RootPath(), datapb.SnapshotLayout_SnapshotLayoutReferenced)
			require.NoError(t, err)
			cfg := &Params.DataCoordCfg.MaxSegmentsPerCopyTask
			previous := cfg.GetValue()
			cfg.SwapTempValue("2")
			defer cfg.SwapTempValue(previous)
			req, _ := snapshotPreparedTaskFixture(1)
			req.SnapshotMetadataPath = metadata
			req.TaskSlot = 16
			job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{JobId: 1, CollectionId: 100, CopyRequest: req, State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli())}}
			catalog := newSnapshotExportCatalogFake(job)
			m, meta := newSnapshotExportTestManager(t, ctx, catalog, &Manager{snapshotMeta: &SnapshotMeta{chunkManager: cm}, Allocator: &snapshotExportTestAllocator{}})
			defer m.Close()
			m.cluster = &snapshotWholeWorker{}
			m.scheduler = &snapshotExportTestScheduler{manager: m}
			var next atomic.Int64
			next.Store(100)
			defer mockey.Mock((*snapshotExportTestAllocator).AllocID).To(func(context.Context) (int64, error) { return next.Add(1), nil }).Build().UnPatch()
			// Planning needs no Avro/native manifest reads: remove all Avro objects.
			dir, _ := snapshotstorage.GetSnapshotPaths(cm.RootPath(), 100, 1)
			for id := int64(1); id <= 3; id++ {
				require.NoError(t, cm.Remove(ctx, snapshotstorage.GetSegmentManifestPath(dir, id)))
			}
			saved, err := m.prepareExportCopyPlan(ctx, job)
			require.NoError(t, err)
			require.Len(t, saved.copyTasks, 2)
			require.EqualValues(t, 102, next.Load(), "only the two task IDs are allocated")
			require.EqualValues(t, 0, saved.copyTasks[0].SegmentStart)
			require.EqualValues(t, 2, saved.copyTasks[0].SegmentEnd)
			require.EqualValues(t, 2, saved.copyTasks[1].SegmentStart)
			require.EqualValues(t, 3, saved.copyTasks[1].SegmentEnd)
			var scheduled []*snapshotExportCopyTask
			defer mockey.Mock((*snapshotExportTestScheduler).Enqueue).To(func(task task.Task) { scheduled = append(scheduled, task.(*snapshotExportCopyTask)) }).Build().UnPatch()
			for _, shard := range saved.copyTasks {
				m.inspector.enqueue(saved, shard)
			}
			require.Len(t, scheduled, 2)
			for _, pending := range scheduled {
				require.EqualValues(t, 16, pending.GetTaskSlot())
			}
			creates := mockey.Mock((*snapshotWholeWorker).CreateSnapshotExportCopy).Return(nil).Build()
			defer creates.UnPatch()
			scheduled[0].CreateTaskOnWorker(10, nil, taskcommon.Resource{CPU: 1, Memory: 1})
			scheduled[1].CreateTaskOnWorker(11, nil, taskcommon.Resource{CPU: 1, Memory: 1})
			first := scheduled[0]
			result := &datapb.SnapshotExportCopyResponse{TaskId: first.GetTaskID(), State: datapb.ImportTaskStateV2_Completed, TotalFiles: 2, CopiedFiles: 2, CopiedBytes: 10}
			query := mockey.Mock((*snapshotWholeWorker).QuerySnapshotExportCopy).Return(result, nil).Build()
			defer func() { query.UnPatch() }()
			first.QueryTaskOnWorker(nil)
			current, _ := meta.GetJob(1)
			require.NotNil(t, current.copyTasks[0].Result)
			require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, current.record.State)
			defer mockey.Mock((*snapshotWholeWorker).DropSnapshotExportCopy).Return(nil).Build().UnPatch()
			m.inspector.cleanup(current, current.copyTasks[0])
			current, _ = meta.GetJob(1)
			require.Zero(t, current.copyTasks[0].NodeId)
			query.UnPatch()
			query = mockey.Mock((*snapshotWholeWorker).QuerySnapshotExportCopy).Return(nil, lost).Build()
			second := scheduled[1]
			<-m.inspector.wakeCh // Consume the planning notification.
			second.QueryTaskOnWorker(nil)
			require.Len(t, m.inspector.wakeCh, 1, "replacement must wake admission without waiting for a tick")
			current, _ = meta.GetJob(1)
			require.Equal(t, saved.record.CopyRequest.TargetUri, current.record.CopyRequest.TargetUri)
			require.Len(t, current.copyTasks, 2)
			require.True(t, proto.Equal(result, current.copyTasks[0].Result))
			require.Zero(t, current.copyTasks[0].NodeId)
			require.NotEqual(t, second.GetTaskID(), current.copyTasks[1].TaskId)
			require.EqualValues(t, 2, current.copyTasks[1].SegmentStart)
			require.EqualValues(t, 3, current.copyTasks[1].SegmentEnd)
			require.Len(t, current.retiredTasks, 1)
			require.EqualValues(t, second.GetTaskID(), current.retiredTasks[0].TaskId)
			require.Equal(t, 2, creates.Times(), "worker loss must not recreate completed tasks")
			replacement := current
			// Reload persisted records as a new coordinator would. Only the lost
			// range is pending; the accepted range remains complete.
			m.meta, err = NewSnapshotExportMeta(ctx, catalog)
			require.NoError(t, err)
			meta = m.meta
			m.inspector.enqueue(current, current.copyTasks[1])
			retry := scheduled[len(scheduled)-1]
			require.Equal(t, taskcommon.Init, retry.GetTaskState())
			retry.CreateTaskOnWorker(12, nil, taskcommon.Resource{CPU: 1, Memory: 1})
			require.Equal(t, taskcommon.InProgress, retry.GetTaskState())
			require.Equal(t, first.request.GetTargetUri(), replacement.record.CopyRequest.GetTargetUri())
			// Old entries can only clean up, never publish or fail the replacement.
			second.QueryTaskOnWorker(nil)
			m.inspector.cleanup(current, current.retiredTasks[0])
			second.fail(merr.ErrServiceInternal)
			current, _ = meta.GetJob(1)
			require.Empty(t, current.retiredTasks)
			require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, current.record.State)
			require.Equal(t, replacement.record.CopyRequest.TargetUri, current.record.CopyRequest.TargetUri)
			require.EqualValues(t, 12, current.copyTasks[1].NodeId)
			require.True(t, proto.Equal(result, current.copyTasks[0].Result))
		})
	}
}

func TestSnapshotExportShards_RecoveryWaitsForWriters(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, result := snapshotPreparedTaskFixture(1)

	job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{JobId: 1, CopyRequest: req, State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli())}, copyTasks: []*datapb.SnapshotExportCopyTask{
		{TaskId: 10, NodeId: 7, SegmentStart: 0, SegmentEnd: 1, Result: result},
		{TaskId: 11, SegmentStart: 1, SegmentEnd: 2, Result: result},
	}}
	// Reconstruct the manager from persisted shard completions, as after restart.
	catalog := newSnapshotExportCatalogFake(job)
	m, meta := newSnapshotExportTestManager(t, ctx, catalog, &Manager{Allocator: &snapshotExportTestAllocator{}})
	defer m.Close()
	m.cluster = &snapshotWholeWorker{}
	m.scheduler = &snapshotExportTestScheduler{manager: m}
	defer mockey.Mock((*snapshotExportTestAllocator).AllocID).Return(int64(20), nil).Build().UnPatch()
	defer mockey.Mock((*snapshotWholeWorker).DropSnapshotExportCopy).Return(nil).Build().UnPatch()
	finalizing := make(chan struct{})
	defer mockey.Mock((*SnapshotExportManager).finalizeExportCopyPlan).To(func(ctx context.Context, ready *snapshotExportJobView) error {
		require.Len(t, ready.copyTasks, 2)
		for _, shard := range ready.copyTasks {
			require.Zero(t, shard.NodeId)
			require.NotNil(t, shard.Result)
		}
		close(finalizing)
		<-ctx.Done()
		return ctx.Err()
	}).Build().UnPatch()
	done := make(chan error, 1)
	go func() { done <- m.copyOnWorker(ctx, job) }()
	// Ensure no task goroutine survives the mock dependencies.
	defer func() { cancel(); <-done }()
	select {
	case <-finalizing:
		t.Fatal("finalization started before writer cleanup")
	case <-time.After(30 * time.Millisecond):
	}
	m.inspector.cleanup(job, job.copyTasks[0])
	select {
	case <-finalizing:
		current, _ := meta.GetJob(1)
		require.Len(t, current.copyTasks, 2, "coordinator finalization allocates no worker task")
	case <-ctx.Done():
		t.Fatal("coordinator finalization did not run after writer cleanup")
	}
}

// Keep local fixture objects behind the same client boundary as production.
func mockExportSourceMetadataClient(t *testing.T) {
	t.Helper()
	create := mockey.Mock(storage.NewRemoteChunkManager).Return(&storage.RemoteChunkManager{}, nil).Build()
	read := mockey.Mock((*storage.RemoteChunkManager).Read).To(func(ctx context.Context, key string) ([]byte, error) {
		return storage.NewLocalChunkManager().Read(ctx, key)
	}).Build()
	t.Cleanup(func() { read.UnPatch(); create.UnPatch() })
}

type snapshotExportSourceStore struct {
	storage.ObjectStorage
	closed bool
}

func (s *snapshotExportSourceStore) Close() error { s.closed = true; return nil }

func TestSnapshotExportShards_RejectsExternalCollectionBeforeDispatch(t *testing.T) {
	for _, segmentCount := range []int{0, 1} {
		t.Run(fmt.Sprintf("segments=%d", segmentCount), func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
			snapshot := &snapshotstorage.SnapshotData{
				SnapshotInfo: &datapb.SnapshotInfo{Id: 1, CollectionId: 100},
				Collection: &datapb.CollectionDescription{Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{
					FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, ExternalField: "source_id",
				}}}},
			}
			for i := 0; i < segmentCount; i++ {
				snapshot.Segments = append(snapshot.Segments, &datapb.SegmentDescription{SegmentId: int64(i + 1)})
			}
			metadata, _, err := snapshotstorage.NewSnapshotWriter(cm).SaveToRootWithSize(ctx, snapshot, cm.RootPath(), datapb.SnapshotLayout_SnapshotLayoutReferenced)
			require.NoError(t, err)
			mockExportSourceMetadataClient(t)
			req, _ := snapshotPreparedTaskFixture(1)
			req.SnapshotMetadataPath = metadata
			job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{JobId: 1, CollectionId: 100, CopyRequest: req, State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli())}}
			m, meta := newSnapshotExportTestManager(t, ctx, newSnapshotExportCatalogFake(job), &Manager{Allocator: &snapshotExportTestAllocator{}})
			defer m.Close()
			m.cluster = &snapshotWholeWorker{}
			m.scheduler = &snapshotExportTestScheduler{manager: m}
			defer mockey.Mock((*snapshotExportTestAllocator).AllocID).Return(int64(101), nil).Build().UnPatch()
			var dispatched, finalizing bool
			defer mockey.Mock((*snapshotExportTestScheduler).Enqueue).To(func(task.Task) {
				dispatched = true
				cancel()
			}).Build().UnPatch()
			defer mockey.Mock(snapshotstorage.ResolveForeignStorage).To(func(context.Context, *objectstorage.Config, snapshotstorage.Direction, string, string) (*snapshotstorage.ResolvedForeignStorage, error) {
				finalizing = true
				return nil, merr.ErrServiceInternal
			}).Build().UnPatch()

			err = m.copyOnWorker(ctx, job)
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.ErrorContains(t, err, "exporting external collections is not supported")
			require.False(t, merr.IsRetryableErr(err))
			current, _ := meta.GetJob(1)
			require.Empty(t, current.copyTasks)
			// Exercise the real job error consumer: rejection must become a failed
			// job rather than entering Publishing or reporting successful export.
			m.wg.Add(1)
			m.runJob(ctx, 1)
			failed, _ := meta.GetJob(1)
			require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobFailed, failed.record.GetState())
			require.Contains(t, failed.record.GetReason(), "exporting external collections is not supported")
			require.Empty(t, failed.record.GetSnapshotMetadataUri())
			require.False(t, dispatched)
			require.False(t, finalizing)
		})
	}
}

func TestSnapshotExportShards_EmptySnapshotPublication(t *testing.T) {
	ctx := context.Background()
	source := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	target := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	snapshot := &snapshotstorage.SnapshotData{SnapshotInfo: &datapb.SnapshotInfo{Id: 1, CollectionId: 100}, Collection: &datapb.CollectionDescription{Schema: &schemapb.CollectionSchema{}}}
	metadata, _, err := snapshotstorage.NewSnapshotWriter(source).SaveToRootWithSize(ctx, snapshot, source.RootPath(), datapb.SnapshotLayout_SnapshotLayoutReferenced)
	require.NoError(t, err)
	mockExportSourceMetadataClient(t)
	defer mockey.Mock((*storage.RemoteChunkManager).RootPath).Return(source.RootPath()).Build().UnPatch()
	defer mockey.Mock((*snapshotExportTestAllocator).AllocID).To(func(context.Context) (int64, error) {
		t.Error("empty exports allocate no task IDs")
		return 0, merr.ErrServiceInternal
	}).Build().UnPatch()
	resolved := &snapshotstorage.ResolvedForeignStorage{ForeignCM: target, ForeignStorageConfig: &indexpb.StorageConfig{StorageType: "local", RootPath: target.RootPath()}}
	defer mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(resolved, nil).Build().UnPatch()
	req, _ := snapshotPreparedTaskFixture(0)
	req.SnapshotMetadataPath, req.TargetUri = metadata, target.RootPath()
	job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{JobId: 1, CollectionId: 100, CopyRequest: req, State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli())}}
	m, meta := newSnapshotExportTestManager(t, ctx, newSnapshotExportCatalogFake(job), &Manager{Allocator: &snapshotExportTestAllocator{}})
	defer m.Close()
	m.cluster = &snapshotWholeWorker{}
	m.scheduler = &snapshotExportTestScheduler{manager: m}
	defer mockey.Mock((*snapshotExportTestScheduler).Enqueue).To(func(task.Task) {
		t.Fatal("an empty snapshot must not dispatch copy tasks")
	}).Build().UnPatch()
	require.NoError(t, m.copyOnWorker(ctx, job))
	publishing, _ := meta.GetJob(1)
	require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing, publishing.record.GetState())
	require.Empty(t, publishing.copyTasks)
	require.Equal(t, req.TargetUri, publishing.record.GetTargetS3Path())
	require.Zero(t, publishing.record.GetTotalBytes())
	require.Zero(t, publishing.record.GetTotalFiles())
	require.NoError(t, m.completeSnapshotExportPublication(ctx, publishing, target, publishing.record.GetTargetS3Path()))
	completed, _ := meta.GetJob(1)
	require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted, completed.record.GetState())
	exported, err := snapshotstorage.NewSnapshotReader(target).ReadSnapshot(ctx, completed.record.GetSnapshotMetadataUri(), true)
	require.NoError(t, err)
	require.Equal(t, datapb.SnapshotLayout_SnapshotLayoutSelfContained, exported.Layout)
	require.Empty(t, exported.Segments)
}

func TestSnapshotExportShards_PreparationFailures(t *testing.T) {
	for _, mode := range []string{"success", "read metadata", "wrong identity", "invalid limit", "allocate shard", "persist", "terminal", "already assigned"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			req, _ := snapshotPreparedTaskFixture(1)
			req.SourceStorageConfig.BucketName = "frozen-source"
			req.SourceStorageConfig.RootPath = "frozen-root"
			job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{JobId: 1, CopyRequest: req, State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli())}}
			catalog := newSnapshotExportCatalogFake(job)
			m, meta := newSnapshotExportTestManager(t, ctx, catalog, &Manager{Allocator: &snapshotExportTestAllocator{}})
			defer m.Close()
			var allocations int64
			defer mockey.Mock((*snapshotExportTestAllocator).AllocID).To(func(context.Context) (int64, error) {
				allocations++
				if mode == "allocate shard" && allocations == 1 {
					return 0, merr.ErrServiceUnavailable
				}
				return allocations + 100, nil
			}).Build().UnPatch()
			store := &snapshotExportSourceStore{}
			defer mockey.Mock((*storage.RemoteChunkManager).UnderlyingObjectStorage).Return(store).Build().UnPatch()
			var opened bool
			defer mockey.Mock(storage.NewRemoteChunkManager).To(func(_ context.Context, cfg *objectstorage.Config) (*storage.RemoteChunkManager, error) {
				require.Equal(t, "frozen-source", cfg.BucketName)
				require.Equal(t, "frozen-root", cfg.RootPath)
				require.True(t, cfg.SkipBucketCheck)
				opened = true
				return &storage.RemoteChunkManager{}, nil
			}).Build().UnPatch()
			snapshot := &snapshotstorage.SnapshotData{SnapshotInfo: &datapb.SnapshotInfo{Id: 1, CollectionId: 100}, ManifestPaths: []string{"manifest"}}
			var readErr error
			if mode == "read metadata" {
				readErr = merr.ErrIoKeyNotFound
			}
			if mode == "wrong identity" {
				snapshot.SnapshotInfo.Id++
			}
			defer mockey.Mock((*snapshotstorage.SnapshotReader).ReadSnapshot).Return(snapshot, readErr).Build().UnPatch()
			cfg := &Params.DataCoordCfg.MaxSegmentsPerCopyTask
			previous := cfg.GetValue()
			defer cfg.SwapTempValue(previous)
			if mode == "invalid limit" {
				cfg.SwapTempValue("0")
			}
			if mode == "persist" {
				catalog.saveErr = merr.ErrServiceUnavailable
			}
			if mode == "terminal" || mode == "already assigned" {
				updateSnapshotExportJob(t, ctx, meta, 1, func(current *snapshotExportJobView) {
					if mode == "terminal" {
						current.record.State = datapb.ExportSnapshotJobState_ExportSnapshotJobFailed
					} else {
						current.record.CopySegmentsPerTask = 200
						current.record.CopyPlanComplete = true
					}
				})
			}
			got, err := m.prepareExportCopyPlan(ctx, job)
			switch mode {
			case "success":
				require.NoError(t, err)
				require.Len(t, got.copyTasks, 1)
			case "already assigned":
				require.NoError(t, err)
				require.EqualValues(t, 200, got.record.CopySegmentsPerTask)
			default:
				require.Error(t, err)
			}
			require.Equal(t, opened, store.closed, "owned source clients must close on every exit")
		})
	}
}

func TestSnapshotExportShards_ProgressAndCleanup(t *testing.T) {
	req, result := snapshotRangeTaskFixture(5)
	job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{JobId: 1, State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, CopyRequest: req, CopyPlanComplete: true}, copyTasks: []*datapb.SnapshotExportCopyTask{
		{TaskId: 10, Result: result}, {TaskId: 11, NodeId: 7}, {TaskId: 12},
	}, retiredTasks: []*datapb.SnapshotExportCopyTask{{TaskId: 9, NodeId: 8}}}
	m, meta := newSnapshotExportTestManager(t, context.Background(), newSnapshotExportCatalogFake(job), nil)
	defer m.Close()
	m.copyProgress.Store(snapshotExportProgressKey{1, 11}, snapshotExportProgress{copied: 2, total: 10})
	m.copyProgress.Store(snapshotExportProgressKey{1, 9}, snapshotExportProgress{copied: 100, total: 100})
	info, err := m.GetJobInfo(1)
	require.NoError(t, err)
	require.EqualValues(t, 7, info.CopiedFiles)
	require.EqualValues(t, 15, info.TotalFiles)
	m.inspector.inspect()
	m.inspector.inspectCleanup() // No scheduler: cannot confirm that callbacks have drained.
	saved, _ := meta.GetJob(1)
	require.Len(t, saved.retiredTasks, 1)
	m.scheduler = &snapshotExportTestScheduler{manager: m}
	m.cluster = &snapshotWholeWorker{}
	var enqueued, removed, dropped []int64
	defer mockey.Mock((*snapshotExportTestScheduler).Enqueue).To(func(candidate task.Task) { enqueued = append(enqueued, candidate.GetTaskID()) }).Build().UnPatch()
	defer mockey.Mock((*snapshotExportTestScheduler).RemoveTask).To(func(id int64) { removed = append(removed, id) }).Build().UnPatch()
	defer mockey.Mock((*snapshotWholeWorker).DropSnapshotExportCopy).To(func(node, id int64) error { dropped = append(dropped, id); return nil }).Build().UnPatch()
	m.inspector.inspect()
	m.inspector.inspectCleanup()
	require.ElementsMatch(t, []int64{11, 12}, enqueued)
	require.ElementsMatch(t, []int64{9, 10}, removed)
	require.Equal(t, []int64{9}, dropped)
	saved, _ = meta.GetJob(1)
	require.Empty(t, saved.retiredTasks)
	_, present := m.copyProgress.Load(snapshotExportProgressKey{1, 9})
	require.False(t, present)
	_, present = m.copyProgress.Load(snapshotExportProgressKey{1, 11})
	require.True(t, present, "active progress must survive another task's cleanup")
}

func TestSnapshotExportShards_TextUsesConfiguredGrouping(t *testing.T) {
	cfg := &Params.DataCoordCfg.MaxSegmentsPerCopyTask
	previous := cfg.GetValue()
	cfg.SwapTempValue("1000")
	defer cfg.SwapTempValue(previous)
	for _, dataType := range []schemapb.DataType{schemapb.DataType_Text, schemapb.DataType_VarChar} {
		for _, count := range []int{0, 1000, 1001, 2001} {
			t.Run(fmt.Sprintf("%s/%d", dataType, count), func(t *testing.T) {
				ctx := context.Background()
				req, _ := snapshotPreparedTaskFixture(1)
				job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{JobId: 1, CopyRequest: req, State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli())}}
				m, _ := newSnapshotExportTestManager(t, ctx, newSnapshotExportCatalogFake(job), &Manager{Allocator: &snapshotExportTestAllocator{}})
				defer m.Close()
				defer mockey.Mock(storage.NewRemoteChunkManager).Return(&storage.RemoteChunkManager{}, nil).Build().UnPatch()
				snapshot := &snapshotstorage.SnapshotData{SnapshotInfo: &datapb.SnapshotInfo{Id: req.SnapshotId, CollectionId: req.CollectionId}, Collection: &datapb.CollectionDescription{Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{DataType: dataType}}}}, ManifestPaths: make([]string, count)}
				defer mockey.Mock((*snapshotstorage.SnapshotReader).ReadSnapshot).Return(snapshot, nil).Build().UnPatch()
				var next int64
				defer mockey.Mock((*snapshotExportTestAllocator).AllocID).To(func(context.Context) (int64, error) { next++; return next, nil }).Build().UnPatch()
				saved, err := m.prepareExportCopyPlan(ctx, job)
				require.NoError(t, err)
				want := (count + 999) / 1000
				require.Len(t, saved.copyTasks, want)
				var covered int64
				for _, task := range saved.copyTasks {
					require.Equal(t, covered, task.SegmentStart)
					require.LessOrEqual(t, task.SegmentEnd-task.SegmentStart, int64(1000))
					covered = task.SegmentEnd
				}
				require.EqualValues(t, count, covered)
			})
		}
	}
}

type snapshotRestoreHandlerTarget struct{ meta.Handler }

func TestSnapshotExportShards_CoordinatorFinalization(t *testing.T) {
	// Snapshotio owns inventory/staging validation. DataCoord owns the durable
	// transition and rechecks state/plan/writers after that dependency returns.
	for _, mode := range []string{"success", "persist failure", "source failure", "target failure", "finalization failure", "plan incomplete", "terminal", "writer restarted", "missing range", "canceled"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			req, shard := snapshotPreparedTaskFixture(2)
			auth := &indexpb.StorageConfig{AccessKeyID: "execution-key", SecretAccessKey: "execution-secret"}
			defer mockey.Mock(snapshotstorage.StorageConfigFromInstance).Return(auth).Build().UnPatch()
			execution := proto.Clone(req).(*datapb.SnapshotExportCopyRequest)
			execution.SourceStorageConfig.AccessKeyID, execution.SourceStorageConfig.SecretAccessKey = auth.AccessKeyID, auth.SecretAccessKey
			req.TaskId = 0
			execution.TaskId = req.TaskId
			shard.TaskId, shard.CopiedBytes = 10, 21
			result := &snapshotstorage.SnapshotExportFinalizationResult{MetadataURI: req.GetTargetUri() + "/snapshots/100/metadata/1.json", TotalFiles: 2, TotalBytes: 21}
			job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{
				JobId: 1, CollectionId: 100, State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting,
				DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli()), CopyRequest: req,
			}, copyTasks: []*datapb.SnapshotExportCopyTask{{TaskId: 10, SegmentEnd: 2, Result: shard}}}
			catalog := newSnapshotExportCatalogFake(job)
			m, meta := newSnapshotExportWorkerTestManager(t, catalog)
			var createErr, resolveErr error
			if mode == "source failure" {
				createErr = merr.ErrServiceUnavailable
			}
			if mode == "target failure" {
				resolveErr = merr.ErrServiceUnavailable
			}
			defer mockey.Mock(storage.NewRemoteChunkManager).Return(&storage.RemoteChunkManager{}, createErr).Build().UnPatch()
			store := &snapshotExportSourceStore{}
			defer mockey.Mock((*storage.RemoteChunkManager).UnderlyingObjectStorage).Return(store).Build().UnPatch()
			defer func() { require.Equal(t, createErr == nil, store.closed) }()
			resolved := &snapshotstorage.ResolvedForeignStorage{ForeignCM: &struct{ storage.ChunkManager }{}}
			defer mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(resolved, resolveErr).Build().UnPatch()
			defer mockey.Mock(snapshotstorage.FinalizeSnapshotExport).To(func(_ context.Context, got *datapb.SnapshotExportCopyRequest,
				tasks []*datapb.SnapshotExportCopyTask, source storage.ChunkManager, target *snapshotstorage.ResolvedForeignStorage,
			) (*snapshotstorage.SnapshotExportFinalizationResult, error) {
				require.True(t, proto.Equal(execution, got))
				require.Equal(t, job.copyTasks, tasks)
				require.Same(t, resolved, target)
				if mode == "finalization failure" {
					return nil, merr.ErrServiceUnavailable
				}
				if mode == "canceled" {
					cancel()
				}
				if mode == "plan incomplete" || mode == "terminal" || mode == "writer restarted" || mode == "missing range" {
					updateSnapshotExportJob(t, ctx, meta, 1, func(current *snapshotExportJobView) {
						switch mode {
						case "plan incomplete":
							current.record.CopyPlanComplete = false
						case "terminal":
							current.record.State = datapb.ExportSnapshotJobState_ExportSnapshotJobFailed
						case "missing range":
							current.record.CopySegmentCount++
						case "writer restarted":
							current.copyTasks[0].NodeId = 7
						}
					})
				}
				if mode == "persist failure" {
					catalog.saveErr = merr.ErrServiceUnavailable
				}
				return result, nil
			}).Build().UnPatch()
			err := m.finalizeExportCopyPlan(ctx, job)
			if mode != "success" {
				require.Error(t, err)
				current, _ := meta.GetJob(1)
				require.NotEqual(t, datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing, current.record.State)
				if mode != "persist failure" {
					return
				}
				require.ErrorIs(t, err, errSnapshotExportJobPersistence)
				catalog.saveErr, mode = nil, "success"
				// Recovery must use persisted state, not the failed attempt's input.
				m.meta, err = NewSnapshotExportMeta(ctx, catalog)
				require.NoError(t, err)
				job, _ = m.meta.GetJob(1)
				require.NoError(t, m.finalizeExportCopyPlan(ctx, job))
			} else {
				require.NoError(t, err)
			}
			current, _ := m.meta.GetJob(1)
			require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing, current.record.State)
			require.Empty(t, current.record.GetCopyRequest().GetSourceStorageConfig().GetSecretAccessKey())
			require.Equal(t, result.MetadataURI, current.record.SnapshotMetadataUri)
			require.EqualValues(t, 21, current.record.TotalBytes)
			require.EqualValues(t, 2, current.record.TotalFiles)
		})
	}
}

func TestSnapshotExportShards_FinalizationRetryClassification(t *testing.T) {
	for _, failure := range []error{nil, merr.ErrIoTooManyRequests, merr.ErrDataIntegrity, errSnapshotExportJobPersistence} {
		name := "success"
		if failure != nil {
			name = failure.Error()
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			req, _ := snapshotPreparedTaskFixture(0)

			job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{JobId: 1, CopyPlanComplete: true, CopyRequest: req, State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli())}}
			m, _ := newSnapshotExportTestManager(t, ctx, newSnapshotExportCatalogFake(job), nil)
			defer m.Close()
			m.cluster, m.scheduler = &snapshotWholeWorker{}, &snapshotExportTestScheduler{}
			defer mockey.Mock((*SnapshotExportManager).finalizeExportCopyPlan).Return(failure).Build().UnPatch()
			err := m.copyOnWorker(ctx, job)
			if failure == nil {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, failure)
			var pending *snapshotExportPublicationPendingError
			require.Equal(t, failure != merr.ErrDataIntegrity, errors.As(err, &pending))
		})
	}
}

func TestSnapshotExportManager_SubmitRejectsOversizedInput(t *testing.T) {
	large := strings.Repeat("x", snapshotstorage.SnapshotExportMaxRequestBytes)
	for _, input := range []struct{ target, spec string }{{"s3://bucket/" + large, ""}, {"s3://bucket/root", large}} {
		// No manager dependencies: rejection must precede allocation and pinning.
		id, err := (&SnapshotExportManager{}).Submit(context.Background(), 1, "snapshot", "default", "collection", input.target, input.spec)
		require.Zero(t, id)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.False(t, merr.Status(err).GetRetriable())
	}
}

func TestSnapshotExportShards_ResumePartialPlan(t *testing.T) {
	for _, stage := range []string{"task", "marker", "cancel"} {
		t.Run(stage, func(t *testing.T) {
			ctx := context.Background()
			req, _ := snapshotPreparedTaskFixture(1)

			job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{
				JobId: 1, State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting,
				DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli()), CopyRequest: req,
				CopySegmentCount: 5, CopySegmentsPerTask: 2,
			}}
			catalog := newSnapshotExportCatalogFake(job)
			manager, meta := newSnapshotExportTestManager(t, ctx, catalog, &Manager{Allocator: &snapshotExportTestAllocator{}})
			defer manager.Close()
			manager.cluster = &snapshotWholeWorker{}
			var allocated int64
			defer mockey.Mock((*snapshotExportTestAllocator).AllocID).To(func(context.Context) (int64, error) {
				allocated++
				if allocated == 2 {
					if stage == "task" {
						catalog.taskSaveErr = merr.ErrServiceUnavailable
					}
					if stage == "cancel" {
						manager.failJob(1, "canceled")
					}
				}
				return 100 + allocated, nil
			}).Build().UnPatch()
			var patch *mockey.Mocker
			if stage == "marker" {
				patch = mockey.Mock((*snapshotExportCatalogFake).SaveExportSnapshotJob).Return(merr.ErrServiceUnavailable).Build()
			}
			_, err := manager.prepareExportCopyPlan(ctx, job)
			if patch != nil {
				patch.UnPatch()
			}
			require.Error(t, err)
			partial, _ := meta.GetJob(1)
			require.False(t, partial.record.CopyPlanComplete)
			require.NotEmpty(t, partial.copyTasks)
			firstID := partial.copyTasks[0].TaskId
			// Persisted partial tasks are not eligible for dispatch.
			pendingReq := proto.Clone(req).(*datapb.SnapshotExportCopyRequest)
			pendingReq.TaskId = firstID
			pending := &snapshotExportCopyTask{manager: manager, request: pendingReq}
			create := mockey.Mock((*snapshotWholeWorker).CreateSnapshotExportCopy).Return(nil).Build()
			pending.CreateTaskOnWorker(9, nil, taskcommon.Resource{CPU: 1, Memory: 1})
			require.Zero(t, create.Times())
			create.UnPatch()
			if stage == "cancel" {
				require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobFailed, partial.record.State)
				require.Len(t, partial.copyTasks, 1)
				return
			}
			catalog.taskSaveErr = nil
			manager.meta, err = NewSnapshotExportMeta(ctx, catalog)
			require.NoError(t, err)
			partial, _ = manager.meta.GetJob(1)
			// Recovery uses the frozen partitioning, even if the configured size changes.
			cfg := &Params.DataCoordCfg.MaxSegmentsPerCopyTask
			previous := cfg.GetValue()
			cfg.SwapTempValue("1")
			defer cfg.SwapTempValue(previous)
			before := allocated
			complete, err := manager.prepareExportCopyPlan(ctx, partial)
			require.NoError(t, err)
			require.True(t, complete.record.CopyPlanComplete)
			require.Len(t, complete.copyTasks, 3)
			require.Equal(t, firstID, complete.copyTasks[0].TaskId)
			require.EqualValues(t, 2, complete.copyTasks[0].SegmentEnd)
			require.EqualValues(t, 5, complete.copyTasks[2].SegmentEnd)
			if stage == "marker" {
				require.Equal(t, before, allocated, "retrying the marker must not create duplicate tasks")
			}
		})
	}
}

func TestSnapshotExportShards_UncertainTaskWrite(t *testing.T) {
	for _, mode := range []string{"planning", "replacement"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			req, _ := snapshotRangeTaskFixture(1)
			job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{
				JobId: 1, State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting,
				DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli()), CopyRequest: req,
				CopySegmentCount: 1, CopySegmentsPerTask: 1,
			}}
			if mode == "replacement" {
				job.record.CopyPlanComplete = true
				job.copyTasks = []*datapb.SnapshotExportCopyTask{{TaskId: req.TaskId, NodeId: 10, SegmentEnd: 1}}
			}
			catalog := newSnapshotExportCatalogFake(job)
			manager, meta := newSnapshotExportTestManager(t, ctx, catalog, &Manager{Allocator: &snapshotExportTestAllocator{}})
			defer manager.Close()
			manager.cluster = &snapshotWholeWorker{}
			nextID := int64(100)
			defer mockey.Mock((*snapshotExportTestAllocator).AllocID).To(func(context.Context) (int64, error) {
				nextID++
				return nextID, nil
			}).Build().UnPatch()
			defer mockey.Mock((*snapshotWholeWorker).QuerySnapshotExportCopy).Return(nil, merr.ErrNodeNotFound).Build().UnPatch()
			task := &snapshotExportCopyTask{manager: manager, request: req}
			advance := func() error {
				if mode == "replacement" {
					task.resetBackoff()
					task.QueryTaskOnWorker(nil)
					return nil
				}
				latest, _ := meta.GetJob(1)
				_, err := manager.prepareExportCopyPlan(ctx, latest)
				return err
			}
			// Each transaction commits, but its response is lost. Neither the first
			// retry nor repeated uncertainty may persist a second ID for this range.
			catalog.taskSaveResponseErr = context.DeadlineExceeded
			for n := 0; n < 2; n++ {
				err := advance()
				if mode == "planning" {
					require.ErrorIs(t, err, errSnapshotExportJobPersistence)
				}
			}
			catalog.taskSaveResponseErr = nil
			err := advance()
			if mode == "planning" {
				require.ErrorIs(t, err, errSnapshotExportJobPersistence, "do not apply a mutation prepared from stale state")
			}
			require.NoError(t, advance())
			reloaded, err := NewSnapshotExportMeta(ctx, catalog)
			require.NoError(t, err)
			cached, _ := meta.GetJob(1)
			recovered, _ := reloaded.GetJob(1)
			require.True(t, equalSnapshotExportJobViews(cached, recovered))
			require.True(t, recovered.record.CopyPlanComplete)
			require.NoError(t, validateExportCopyPlan(recovered))
			require.Len(t, recovered.copyTasks, 1)
			require.EqualValues(t, 101, recovered.copyTasks[0].TaskId)
			if mode == "replacement" {
				require.Len(t, recovered.retiredTasks, 1)
				require.EqualValues(t, req.TaskId, recovered.retiredTasks[0].TaskId)
				require.EqualValues(t, 10, recovered.retiredTasks[0].NodeId)
			}
		})
	}
}

func TestSnapshotExportShards_InvalidPartialPlan(t *testing.T) {
	for _, mode := range []string{"invalid range", "duplicate range", "invalid size", "terminal", "incomplete", "overlap"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			req, _ := snapshotPreparedTaskFixture(1)

			job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{
				JobId: 1, State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting,
				DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli()), CopyRequest: req,
				CopySegmentCount: 2, CopySegmentsPerTask: 2,
			}, copyTasks: []*datapb.SnapshotExportCopyTask{{TaskId: 1, SegmentEnd: 2}}}
			catalog := newSnapshotExportCatalogFake(job)
			manager, meta := newSnapshotExportTestManager(t, ctx, catalog, &Manager{})
			defer manager.Close()
			switch mode {
			case "invalid range":
				job.copyTasks[0].SegmentEnd = 1
			case "duplicate range":
				job.copyTasks = append(job.copyTasks, &datapb.SnapshotExportCopyTask{TaskId: 2, SegmentEnd: 2})
			case "invalid size":
				job.record.CopySegmentsPerTask = -1
			case "terminal":
				manager.failJob(1, "canceled")
			case "incomplete":
				updateSnapshotExportJob(t, ctx, meta, 1, func(j *snapshotExportJobView) { j.record.CopySegmentCount = 3 })
			case "overlap":
				updateSnapshotExportJob(t, ctx, meta, 1, func(j *snapshotExportJobView) {
					j.copyTasks = append(j.copyTasks, &datapb.SnapshotExportCopyTask{TaskId: 2, SegmentEnd: 2})
				})
			}
			_, err := manager.prepareExportCopyPlan(ctx, job)
			require.Error(t, err)
			saved, _ := meta.GetJob(1)
			require.False(t, saved.record.CopyPlanComplete)
		})
	}
}

func TestSnapshotExportRangeTask_OversizedCompletionFailsJob(t *testing.T) {
	ctx := context.Background()
	req, result := snapshotPreparedTaskFixture(1)
	req.TaskId, req.SegmentEnd = 2, 1
	result.TaskId = 2
	result.Reason = strings.Repeat("x", 1<<20)
	job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{
		JobId: 1, CopyRequest: req, State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting,
		DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli()),
	}, copyTasks: []*datapb.SnapshotExportCopyTask{{TaskId: 2, NodeId: 9, SegmentEnd: 1}}}
	catalog := newSnapshotExportCatalogFake(job)
	manager, meta := newSnapshotExportWorkerTestManager(t, catalog)
	defer mockey.Mock((*snapshotWholeWorker).QuerySnapshotExportCopy).Return(result, nil).Build().UnPatch()
	pending := &snapshotExportCopyTask{manager: manager, request: req}
	pending.QueryTaskOnWorker(nil)
	saved, _ := meta.GetJob(1)
	require.Equal(t, datapb.ExportSnapshotJobState_ExportSnapshotJobFailed, saved.record.State)
	require.Contains(t, saved.record.Reason, "metadata exceeds size limit")
	require.Nil(t, saved.copyTasks[0].Result)
	require.NoError(t, meta.DropJob(ctx, 1))
	require.Equal(t, taskcommon.None, pending.GetTaskState())
	require.NoError(t, manager.copyOnWorker(ctx, &snapshotExportJobView{record: &datapb.ExportSnapshotJob{State: datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing}}))
}

func (s *snapshotExportTestScheduler) RemoveTask(id int64) {
	if s.GlobalScheduler != nil {
		s.GlobalScheduler.RemoveTask(id)
	}
}

func TestSnapshotExportInspector_WakeCleanup(t *testing.T) {
	var inspector *snapshotExportInspector
	inspector.WakeCleanup()
	inspector = &snapshotExportInspector{}
	inspector.WakeCleanup()

	m, _ := newSnapshotExportWorkerTestManager(t, newSnapshotExportCatalogFake())
	m.inspector.WakeCleanup()
	m.inspector.WakeCleanup()
	require.Len(t, m.inspector.cleanupWakeCh, 1)
	require.Empty(t, m.inspector.wakeCh)
}

func TestSnapshotExportInspector_CleanupWithoutSlots(t *testing.T) {
	req, _ := snapshotRangeTaskFixture(1)
	job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{JobId: 1, PinId: 99, State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting, CopyPlanComplete: true, CopyRequest: req}, copyTasks: []*datapb.SnapshotExportCopyTask{{TaskId: 2, SegmentEnd: 1}, {TaskId: 3, NodeId: 10, SegmentStart: 1, SegmentEnd: 2}}}
	catalog := newSnapshotExportCatalogFake(job)
	m, meta := newSnapshotExportWorkerTestManager(t, catalog)
	// Real scheduler registration/removal; no worker capacity or dispatch loop is needed.
	m.scheduler = task.NewGlobalTaskScheduler(m.ctx, nil)
	m.snapshotManager = &Manager{snapshotMeta: &SnapshotMeta{}}
	m.inspector.inspect()
	require.Equal(t, 1, m.scheduler.GetPendingTaskCount(taskcommon.SnapshotExportCopy))
	updateSnapshotExportJob(t, m.ctx, meta, 1, func(j *snapshotExportJobView) {
		j.record.State = datapb.ExportSnapshotJobState_ExportSnapshotJobFailed
	})
	drops, unpins := 0, 0
	dropErr := context.DeadlineExceeded
	defer mockey.Mock((*snapshotWholeWorker).DropSnapshotExportCopy).To(func(node, id int64) error {
		require.EqualValues(t, 10, node)
		require.EqualValues(t, 3, id)
		drops++
		return dropErr
	}).Build().UnPatch()
	defer mockey.Mock((*SnapshotMeta).UnpinSnapshot).To(func(context.Context, int64) (int64, string, int, error) {
		unpins++
		return 0, "", 0, nil
	}).Build().UnPatch()
	m.inspector.inspectCleanup()
	m.checker.check()
	require.Zero(t, m.scheduler.GetPendingTaskCount(taskcommon.SnapshotExportCopy))
	require.Equal(t, 1, drops)
	require.Zero(t, unpins)
	m.inspector.inspectCleanup()
	m.checker.check()
	require.Equal(t, 1, drops, "cleanup retries must back off")
	dropErr = nil
	m.inspector.cleanups[3].resetBackoff()
	m.inspector.inspectCleanup()
	m.checker.check()
	require.Equal(t, 2, drops)
	// Clearing the persisted request precedes unpinning when external_spec is set.
	m.inspector.inspectCleanup()
	m.checker.check()
	saved, _ := meta.GetJob(1)
	require.Zero(t, saved.copyTasks[1].NodeId)
	require.Zero(t, saved.record.PinId)
	require.Equal(t, 1, unpins)
	require.Empty(t, m.inspector.cleanups)
}

func TestSnapshotExportInspector_CleanupReplayedByAnotherMutation(t *testing.T) {
	for _, mode := range []string{"executing", "drained", "GC"} {
		t.Run(mode, func(t *testing.T) {
			job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{JobId: 1, State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting}, copyTasks: []*datapb.SnapshotExportCopyTask{{TaskId: 3, SegmentEnd: 1}}, retiredTasks: []*datapb.SnapshotExportCopyTask{{TaskId: 2, NodeId: 10, SegmentEnd: 1}}}
			catalog := newSnapshotExportCatalogFake(job)
			m, meta := newSnapshotExportWorkerTestManager(t, catalog)
			drops := mockey.Mock((*snapshotWholeWorker).DropSnapshotExportCopy).Return(nil).Build()
			defer drops.UnPatch()
			// The delete commits, but its response is lost. The cached record and
			// its retry state must remain until persistence is confirmed.
			catalog.taskSaveResponseErr = context.DeadlineExceeded
			m.inspector.inspectCleanup()
			require.Contains(t, m.inspector.cleanups, int64(2))
			require.NotNil(t, meta.tasks[1][2])
			require.NotContains(t, catalog.tasks[1], int64(2))
			m.inspector.inspectCleanup()
			require.Contains(t, m.inspector.cleanups, int64(2), "an existing record must retain its backoff")
			require.Equal(t, 1, drops.Times())
			catalog.taskSaveResponseErr = nil
			_, _, err := meta.UpdateTask(m.ctx, 1, 3, func(*snapshotExportJobView) (bool, error) {
				t.Fatal("pending replay must defer the other mutation")
				return false, nil
			})
			require.ErrorIs(t, err, errSnapshotExportJobPersistence)
			require.NotContains(t, meta.tasks[1], int64(2))
			if mode != "executing" {
				updateSnapshotExportJob(t, m.ctx, meta, 1, func(j *snapshotExportJobView) {
					j.record.State = datapb.ExportSnapshotJobState_ExportSnapshotJobFailed
				})
				i := m.inspector
				i.drained.Store(int64(1), struct{}{})
				if mode == "GC" {
					require.NoError(t, meta.DropJob(m.ctx, 1))
					i.drained.Delete(int64(1))
				}
			}
			m.inspector.inspectCleanup()
			require.Empty(t, m.inspector.cleanups, "replayed deletion must release retry state even without another cleanup call")
			require.Equal(t, 1, drops.Times())
		})
	}
}

func TestSnapshotExportInspector_StaleScan(t *testing.T) {
	for _, mode := range []string{"job removed", "task removed", "removed while detaching"} {
		t.Run(mode, func(t *testing.T) {
			job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{JobId: 1, State: datapb.ExportSnapshotJobState_ExportSnapshotJobFailed}, copyTasks: []*datapb.SnapshotExportCopyTask{{TaskId: 2, NodeId: 10}}}
			m, meta := newSnapshotExportWorkerTestManager(t, newSnapshotExportCatalogFake(job))
			if mode == "removed while detaching" {
				defer mockey.Mock((*snapshotExportTestScheduler).RemoveTask).To(func(int64) { require.NoError(t, meta.DropJob(m.ctx, 1)) }).Build().UnPatch()
				m.inspector.cleanup(job, job.copyTasks[0])
				require.Empty(t, m.inspector.cleanups)
				return
			}
			if mode == "job removed" {
				require.NoError(t, meta.DropJob(m.ctx, 1))
			} else {
				updateSnapshotExportJob(t, m.ctx, meta, 1, func(j *snapshotExportJobView) { j.copyTasks = nil })
			}
			// The scan is a snapshot; per-task reads must tolerate a concurrent removal.
			defer mockey.Mock((*snapshotExportMeta).GetJobs).Return([]*snapshotExportJobView{job}).Build().UnPatch()
			m.inspector.inspect()
			m.inspector.inspectCleanup()
			require.Empty(t, m.inspector.cleanups)
		})
	}
}

func TestSnapshotExportInspector_SkipNilCopyRequest(t *testing.T) {
	job := &snapshotExportJobView{
		record: &datapb.ExportSnapshotJob{
			JobId:            1,
			State:            datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting,
			CopyPlanComplete: true,
		},
		copyTasks: []*datapb.SnapshotExportCopyTask{{TaskId: 2, SegmentEnd: 1}},
	}
	m, _ := newSnapshotExportWorkerTestManager(t, newSnapshotExportCatalogFake(job))
	m.scheduler = task.NewGlobalTaskScheduler(m.ctx, nil)
	require.NotPanics(t, func() {
		m.inspector.inspect()
	})
	require.Zero(t, m.scheduler.GetPendingTaskCount(taskcommon.SnapshotExportCopy))
}

func TestSnapshotExportInspector_BlockedDropDoesNotBlockAdmissionOrGC(t *testing.T) {
	blocked := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{JobId: 1, PinId: 99, State: datapb.ExportSnapshotJobState_ExportSnapshotJobFailed}, copyTasks: []*datapb.SnapshotExportCopyTask{{TaskId: 2, NodeId: 10}}}
	m, meta := newSnapshotExportWorkerTestManager(t, newSnapshotExportCatalogFake(blocked))
	m.scheduler = task.NewGlobalTaskScheduler(m.ctx, nil)
	m.snapshotManager = &Manager{snapshotMeta: &SnapshotMeta{}}
	entered, release := make(chan struct{}), make(chan struct{})
	var unpins atomic.Int64
	defer mockey.Mock((*snapshotWholeWorker).DropSnapshotExportCopy).To(func(int64, int64) error {
		close(entered)
		<-release
		return nil
	}).Build().UnPatch()
	defer mockey.Mock((*SnapshotMeta).UnpinSnapshot).To(func(context.Context, int64) (int64, string, int, error) {
		unpins.Add(1)
		return 0, "", 0, nil
	}).Build().UnPatch()
	// The job executor is unrelated to this admission/GC isolation test.
	defer mockey.Mock((*SnapshotExportManager).tryStartJob).Return(false).Build().UnPatch()
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer func() { unblock(); m.Close() }()
	m.inspector.Start()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("worker cleanup did not start")
	}
	req, _ := snapshotRangeTaskFixture(1)
	req.JobId, req.TaskId = 3, 4
	require.NoError(t, meta.CreateJob(m.ctx, &snapshotExportJobView{record: &datapb.ExportSnapshotJob{
		JobId: 3, State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting,
		CopyPlanComplete: true, CopyRequest: req,
	}, copyTasks: []*datapb.SnapshotExportCopyTask{{TaskId: 4, SegmentEnd: 1}}}))
	require.NoError(t, meta.CreateJob(m.ctx, &snapshotExportJobView{record: &datapb.ExportSnapshotJob{JobId: 5, State: datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted, EndTime: 1}}))
	m.inspector.Wake()
	require.Eventually(t, func() bool { return m.scheduler.GetPendingTaskCount(taskcommon.SnapshotExportCopy) == 1 }, 2*time.Second, time.Millisecond)
	checked := make(chan struct{})
	go func() { m.checker.check(); close(checked) }()
	select {
	case <-checked:
	case <-time.After(time.Second):
		t.Fatal("checker was blocked by another job's Drop")
	}
	_, exists := meta.GetJob(5)
	require.False(t, exists, "GC for a job without remaining tasks must proceed independently")
	require.Zero(t, unpins.Load(), "the blocked writer's pin must remain")
	unblock()
	require.Eventually(t, func() bool { _, done := m.inspector.drained.Load(int64(1)); return done }, time.Second, time.Millisecond)
	m.checker.check()
	require.EqualValues(t, 1, unpins.Load())
}

func TestSnapshotExportChecker_GCWaitsForLocalDrainAfterRestart(t *testing.T) {
	job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{JobId: 1, EndTime: 1, State: datapb.ExportSnapshotJobState_ExportSnapshotJobFailed}, copyTasks: []*datapb.SnapshotExportCopyTask{{TaskId: 2}}}
	catalog := newSnapshotExportCatalogFake(job)
	m, meta := newSnapshotExportWorkerTestManager(t, catalog)
	m.checker.check()
	_, exists := meta.GetJob(1)
	require.True(t, exists, "zero NodeId does not prove queued callbacks have drained")
	m.inspector.inspectCleanup()
	_, drained := m.inspector.drained.Load(int64(1))
	require.True(t, drained)
	// Restart discards the volatile confirmation and must establish it again.
	m.inspector = &snapshotExportInspector{manager: m, cleanups: make(map[int64]*snapshotExportCopyTask)}
	m.checker.check()
	_, exists = meta.GetJob(1)
	require.True(t, exists)
	m.inspector.inspectCleanup()
	catalog.dropErr = merr.ErrServiceUnavailable
	m.checker.check()
	_, drained = m.inspector.drained.Load(int64(1))
	require.True(t, drained, "failed metadata GC must retain the confirmation")
	catalog.dropErr = nil
	m.checker.check()
	_, exists = meta.GetJob(1)
	require.False(t, exists)
	_, drained = m.inspector.drained.Load(int64(1))
	require.False(t, drained, "metadata GC must not leak drain confirmations")
}

func TestSnapshotExportInspector_CanceledScanAndGCConfirmationRace(t *testing.T) {
	for _, mode := range []string{"canceled", "missing scheduler", "GC before confirmation"} {
		t.Run(mode, func(t *testing.T) {
			job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{JobId: 1, State: datapb.ExportSnapshotJobState_ExportSnapshotJobFailed}, copyTasks: []*datapb.SnapshotExportCopyTask{{TaskId: 2, NodeId: 10}}}
			if mode == "GC before confirmation" {
				job.copyTasks = nil
			}
			m, meta := newSnapshotExportWorkerTestManager(t, newSnapshotExportCatalogFake(job))
			if mode == "GC before confirmation" {
				var get func(*snapshotExportMeta, int64) (*snapshotExportJobView, bool)
				calls := 0
				defer mockey.Mock((*snapshotExportMeta).GetJob).Origin(&get).To(func(meta *snapshotExportMeta, id int64) (*snapshotExportJobView, bool) {
					snapshot, ok := get(meta, id)
					calls++
					// GetJobs reads first; remove only after the final confirmation read.
					if calls == 2 {
						require.NoError(t, meta.DropJob(m.ctx, id))
					}
					return snapshot, ok
				}).Build().UnPatch()
				m.inspector.inspectCleanup()
				require.Equal(t, 2, calls)
				_, confirmed := m.inspector.drained.Load(int64(1))
				require.False(t, confirmed, "concurrent GC must not leave a drain marker")
				return
			}
			if mode == "canceled" {
				m.cancel()
			} else {
				m.scheduler = nil
				m.inspector.cleanup(job, job.copyTasks[0])
			}
			m.inspector.inspect()
			m.inspector.inspectCleanup()
			// Even a direct GC attempt must reject an outstanding worker assignment.
			m.checker.recycleJob(job, ^uint64(0))
			saved, exists := meta.GetJob(1)
			require.True(t, exists)
			require.EqualValues(t, 10, saved.copyTasks[0].NodeId)
			require.Empty(t, m.inspector.cleanups)
		})
	}
}

func TestSnapshotExportInspector_TerminalTransitionDuringScan(t *testing.T) {
	stale := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{JobId: 1, State: datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting}}
	current := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{JobId: 1, State: datapb.ExportSnapshotJobState_ExportSnapshotJobFailed}, copyTasks: []*datapb.SnapshotExportCopyTask{{TaskId: 2, NodeId: 10}}}
	m, meta := newSnapshotExportWorkerTestManager(t, newSnapshotExportCatalogFake(current))
	scan := mockey.Mock((*snapshotExportMeta).GetJobs).Return([]*snapshotExportJobView{stale}).Build()
	m.inspector.inspectCleanup()
	scan.UnPatch()
	_, confirmed := m.inspector.drained.Load(int64(1))
	require.False(t, confirmed, "a pre-terminal scan cannot confirm tasks committed after its snapshot")
	defer mockey.Mock((*snapshotWholeWorker).DropSnapshotExportCopy).Return(nil).Build().UnPatch()
	m.inspector.inspectCleanup()
	_, confirmed = m.inspector.drained.Load(int64(1))
	require.True(t, confirmed)
	saved, _ := meta.GetJob(1)
	require.Zero(t, saved.copyTasks[0].NodeId)
}

// setMultiScalarIndex flips dataCoord.index.multiScalarIndex.enable for the duration of a test.
func setMultiScalarIndex(t *testing.T, value string) {
	t.Helper()
	orig := paramtable.Get().DataCoordCfg.MultiScalarIndexEnable.SwapTempValue(value)
	t.Cleanup(func() {
		paramtable.Get().DataCoordCfg.MultiScalarIndexEnable.SwapTempValue(orig)
	})
}

func TestSnapshotManager_PrepareRestoredIndex_RejectsRetiredLegacyAliases(t *testing.T) {
	ctx := context.Background()
	mockAllocator := allocator.NewMockAllocator(t)
	mockAllocator.EXPECT().AllocID(mock.Anything).Return(int64(1001), nil).Times(2)
	sm := &Manager{Allocator: mockAllocator}
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 101, Name: "num", DataType: schemapb.DataType_Int64},
			{FieldID: 102, Name: "str", DataType: schemapb.DataType_VarChar},
		},
	}

	for _, tc := range []struct {
		fieldID   int64
		indexName string
		indexType string
	}{
		{fieldID: 101, indexName: "legacy_sort", indexType: "Asceneding"},
		{fieldID: 102, indexName: "legacy_trie", indexType: "marisa-trie"},
	} {
		_, err := sm.prepareRestoredIndex(ctx, schema, 100, &indexpb.IndexInfo{
			FieldID:   tc.fieldID,
			IndexName: tc.indexName,
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: tc.indexType},
			},
		})
		assert.ErrorIs(t, err, merr.ErrParameterInvalid, tc.indexType)
	}
}

func TestCreateRestoreJob_ResolvesV3Stats(t *testing.T) {
	ctx := context.Background()
	schema := &schemapb.CollectionSchema{
		Name: "v3_restore",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}},
			},
		},
	}

	manifest := packed.MarshalManifestPath("files/insert_log/100/10/12", 2)
	snapshotData := &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{Name: "snap_v3", CollectionId: 100},
		Collection:   &datapb.CollectionDescription{Schema: schema},
		Segments: []*datapb.SegmentDescription{
			{
				SegmentId: 11, PartitionId: 10, ChannelName: "src-ch",
				NumOfRows: 1000, SegmentLevel: datapb.SegmentLevel_L1,
				StorageVersion: storage.StorageV3,
				Stats:          &datapb.Statistics{InsertBinlogSize: 128 << 20},
			},
			{
				SegmentId: 12, PartitionId: 10, ChannelName: "src-ch",
				NumOfRows: 1000, SegmentLevel: datapb.SegmentLevel_L1,
				StorageVersion: storage.StorageV3, ManifestPath: manifest,
			},
			{
				SegmentId: 13, PartitionId: 10, ChannelName: "src-ch",
				NumOfRows: 500, SegmentLevel: datapb.SegmentLevel_L1,
				StorageVersion: storage.StorageV3,
			},
		},
	}

	localMeta := map[int64]*meta.SegmentInfo{
		11: meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 11, StorageVersion: storage.StorageV3}),
		12: meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 12, StorageVersion: storage.StorageV3, Level: datapb.SegmentLevel_L1,
			NumOfRows: 1000, ManifestPath: manifest,
			Stats: &datapb.Statistics{InsertBinlogSize: 256 << 20},
		}),
		13: meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 13, StorageVersion: storage.StorageV3}),
	}
	defer mockey.Mock((*meta.Meta).GetSegment).To(func(_ *meta.Meta, _ context.Context, id int64) *meta.SegmentInfo {
		return localMeta[id]
	}).Build().UnPatch()

	added := make(map[int64]*meta.SegmentInfo)
	defer mockey.Mock((*meta.Meta).AddSegment).To(func(_ *meta.Meta, _ context.Context, seg *meta.SegmentInfo) error {
		added[seg.GetID()] = seg
		return nil
	}).Build().UnPatch()
	defer mockey.Mock((*meta.Meta).UpdateChannelCheckpoint).Return(nil).Build().UnPatch()
	defer mockey.Mock((*copysegment.Meta).AddJob).Return(nil).Build().UnPatch()

	alloc := &restoreAllocatorTarget{}
	defer mockey.Mock((*restoreAllocatorTarget).AllocN).Return(typeutil.UniqueID(3000), typeutil.UniqueID(3003), nil).Build().UnPatch()

	sm := &Manager{
		meta:            &meta.Meta{},
		Allocator:       alloc,
		handler:         meta.NewMockHandler(),
		copySegmentMeta: &copysegment.Meta{},
	}
	err := sm.createRestoreJob(ctx, 200, map[string]string{"src-ch": "dst-ch"}, map[int64]int64{10: 20}, snapshotData, 50, 7, false, "", "", "")
	require.NoError(t, err)
	require.Len(t, added, 3)
	assert.Equal(t, int64(128<<20), added[3000].GetStats().GetInsertBinlogSize())
	// Legacy pre-Stats segments stay empty at registration (even when local meta exists)
	// so installCopySegmentResult uniformly populates exact physical stats from the worker's manifest copy.
	assert.False(t, snapshotstorage.HasNonEmptySegmentStats(added[3001].GetStats()))
	assert.False(t, snapshotstorage.HasNonEmptySegmentStats(added[3002].GetStats()))
}

func TestSnapshotManager_RestoreData_LegacyFingerprintPreservedForReload(t *testing.T) {
	ctx := context.Background()
	snapshotLocation := "s3://bucket/snapshots/100/metadata/snap_legacy.json"
	original := &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{
			Id:           1001,
			Name:         "snap_legacy",
			CollectionId: 100,
			S3Location:   snapshotLocation,
		},
		Collection: &datapb.CollectionDescription{
			Partitions: map[string]int64{"_default": 10},
		},
		Segments: []*datapb.SegmentDescription{{
			SegmentId:      11,
			PartitionId:    10,
			ChannelName:    "src-ch",
			NumOfRows:      1000,
			SegmentLevel:   datapb.SegmentLevel_L1,
			StorageVersion: storage.StorageV3,
			Stats:          &datapb.Statistics{InsertBinlogSize: 128 << 20},
		}},
	}
	legacyFP, err := snapshotstorage.LegacySnapshotFingerprint(original)
	require.NoError(t, err)
	require.True(t, snapshotstorage.IsLegacySnapshotFingerprint(legacyFP))

	defer mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(&snapshotstorage.ResolvedForeignStorage{}, nil).Build().UnPatch()
	defer mockey.Mock((*SnapshotMeta).ReadAndValidateExternalSnapshotDataWithChunkManager).To(
		func(*SnapshotMeta, context.Context, storage.ChunkManager, *indexpb.StorageConfig, string, bool) (*snapshotstorage.SnapshotData, error) {
			cloned := *original
			cloned.Segments = []*datapb.SegmentDescription{proto.Clone(original.Segments[0]).(*datapb.SegmentDescription)}
			return &cloned, nil
		}).Build().UnPatch()
	defer mockey.Mock((*copysegment.Meta).GetJob).Return(nil).Build().UnPatch()
	defer mockey.Mock((*Manager).buildPartitionMapping).Return(map[int64]int64{10: 20}, nil).Build().UnPatch()
	defer mockey.Mock((*Manager).buildChannelMapping).Return(map[string]string{"src-ch": "dst-ch"}, nil).Build().UnPatch()

	var capturedSnapshot *snapshotstorage.SnapshotData
	var capturedFingerprint string
	defer mockey.Mock((*Manager).createRestoreJob).To(func(
		_ *Manager,
		_ context.Context,
		_ int64,
		_ map[string]string,
		_ map[int64]int64,
		snapshotData *snapshotstorage.SnapshotData,
		_ int64,
		_ int64,
		_ bool,
		_ string,
		_ string,
		snapshotFingerprint string,
		_ ...*restorePublication,
	) error {
		capturedSnapshot = snapshotData
		capturedFingerprint = snapshotFingerprint
		return nil
	}).Build().UnPatch()

	sm := &Manager{
		snapshotMeta:    &SnapshotMeta{},
		copySegmentMeta: &copysegment.Meta{},
	}
	jobID, err := sm.restoreData(ctx, 100, "snap_legacy", snapshotLocation, 200, 12345, 7, true, "", legacyFP)
	require.NoError(t, err)
	assert.Equal(t, int64(12345), jobID)
	require.NotNil(t, capturedSnapshot)
	assert.Nil(t, capturedSnapshot.Segments[0].GetStats(), "legacy v1 restore must strip Stats from snapshot data")
	assert.Equal(t, legacyFP, capturedFingerprint, "legacy v1 fingerprint must be persisted verbatim")
	assert.True(t, snapshotstorage.IsLegacySnapshotFingerprint(capturedFingerprint))

	// Subsequent loadCopySnapshot reload of the unmodified S3 object (still carrying Stats)
	// must continue to verify against the persisted job fingerprint.
	matched, err := snapshotstorage.VerifySnapshotFingerprint(original, capturedFingerprint)
	require.NoError(t, err)
	assert.True(t, matched)
}

func TestSnapshotManager_RestoreExternalData_PermanentReadErrorRedactsJobLogsAndPreservesCreatesCollection(t *testing.T) {
	sink := mlog.CaptureGlobalLogs(t, &mlog.Config{Level: "debug", Format: "json"})

	secretKey := "test-access-id"
	secretVal := "test-access-value"
	externalSpec := `{"extfs":{"access_key_id":"` + secretKey + `","access_key_value":"` + secretVal + `"}}`

	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(&snapshotstorage.ResolvedForeignStorage{
		ForeignCM:            cm,
		ForeignStorageConfig: &indexpb.StorageConfig{},
	}, nil).Build()
	defer mockResolve.UnPatch()

	// A byte limit in the middle of a multibyte path used to make the
	// failed job impossible to marshal in the restore callback.
	longPath := strings.Repeat("路径/", 200)
	rawErr := merr.WrapErrIoPermissionDenied(
		longPath+"metadata/1.json",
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
	require.Contains(t, captured.GetReason(), longPath)
	_, err = proto.Marshal(captured)
	require.NoError(t, err)

	info := sm.buildRestoreInfo(&copysegment.Job{CopySegmentJob: captured})
	assert.NotContains(t, info.GetReason(), secretKey)
	assert.NotContains(t, info.GetReason(), secretVal)

	logs := sink.String()
	assert.Contains(t, logs, `"error":"failed to read external snapshot data`)
	assert.NotContains(t, logs, `"reason":`)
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
	mlog.Warn(t.Context(), "ack callback retry", mlog.Err(wrappedForAck))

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
		snapshotMeta:         &SnapshotMeta{},
		CollectionRestorer:   &rootcoord.Core{},
		IsReplicatingCluster: func(context.Context) (bool, error) { return false, nil },
	}
	mockAbsent := mockey.Mock((*rootcoord.Core).CheckRestoreTargetAbsent).Return(nil).Build()
	defer mockAbsent.UnPatch()

	_, err := sm.RestoreExternalSnapshot(
		context.Background(),
		"s3://bucket/root/snapshots/100/metadata/1.json",
		"target_coll",
		"default",
		externalSpec,
		func(_ context.Context, _, _ string) (broadcaster.BroadcastAPI, error) {
			return &meta.CaptureBroadcastAPI{}, nil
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

// idempotentSnapshotCreator keeps this regression runnable before the new API exists.
type idempotentSnapshotCreator interface {
	CreateSnapshotIdempotent(context.Context, int64, int64, string, string, int64, []*msgpb.MsgPosition) (int64, error)
}

func TestSnapshotManager_CreateSnapshotIdempotent_Committed(t *testing.T) {
	sm := NewSnapshotManager(nil, CreateTestSnapshotMetaLoaded(t), nil, nil, nil, nil, nil, nil)
	creator, ok := any(sm).(idempotentSnapshotCreator)
	require.True(t, ok, "snapshot manager must support idempotent callback replay")
	defer mockey.Mock((*SnapshotMeta).GetSnapshot).Return(&datapb.SnapshotInfo{Id: 101, CollectionId: 100, Name: "batch"}, nil).Build().UnPatch()
	id, err := creator.CreateSnapshotIdempotent(t.Context(), 0, 100, "batch", "", 0, nil)
	require.NoError(t, err)
	require.Equal(t, int64(101), id)
}

func TestSnapshotManager_CreateSnapshot_LookupFailure(t *testing.T) {
	expected := merr.WrapErrServiceUnavailableMsg("snapshot metadata unavailable")
	defer mockey.Mock((*SnapshotMeta).GetSnapshot).Return(nil, expected).Build().UnPatch()
	allocated := false
	defer mockey.Mock((*restoreAllocatorTarget).AllocID).To(func(context.Context) (int64, error) {
		allocated = true
		return 0, merr.WrapErrServiceInternalMsg("unexpected allocation")
	}).Build().UnPatch()
	sm := NewSnapshotManager(nil, CreateTestSnapshotMetaLoaded(t), nil, &restoreAllocatorTarget{}, nil, nil, nil, nil)
	_, err := sm.CreateSnapshot(t.Context(), 100, "batch", "", 0, nil)
	require.ErrorIs(t, err, expected)
	require.False(t, allocated)
}

func TestSnapshotManager_CreateSnapshotIdempotent_PendingRetry(t *testing.T) {
	paramtable.Init()
	oldMetaKV := Params.DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("false")
	defer Params.DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldMetaKV)

	var nextID int64 = 100
	defer mockey.Mock((*restoreAllocatorTarget).AllocID).To(func(context.Context) (int64, error) {
		nextID++
		return nextID, nil
	}).Build().UnPatch()
	defer mockey.Mock((*meta.MockHandler).GenSnapshot).To(func(_ context.Context, id int64, _ []*msgpb.MsgPosition) (*snapshotstorage.SnapshotData, error) {
		return &snapshotstorage.SnapshotData{SnapshotInfo: &datapb.SnapshotInfo{CollectionId: id}, Collection: &datapb.CollectionDescription{}}, nil
	}).Build().UnPatch()

	cat := newMemSnapshotCatalog()
	commitAttempts := 0
	cat.onSaveCAS = func(_ context.Context, _, updated *datapb.SnapshotInfo) error {
		if updated.GetState() == datapb.SnapshotState_SnapshotStateCommitted {
			commitAttempts++
			if commitAttempts == 1 {
				return merr.WrapErrServiceUnavailableMsg("commit unavailable")
			}
		}
		return nil
	}
	smMeta := CreateTestSnapshotMetaLoaded(t)
	smMeta.catalog = cat
	sm := NewSnapshotManager(nil, smMeta, nil, &restoreAllocatorTarget{}, &meta.MockHandler{}, nil, nil, nil)
	creator, ok := any(sm).(idempotentSnapshotCreator)
	require.True(t, ok, "snapshot manager must support idempotent callback replay")

	allocatedID, err := creator.CreateSnapshotIdempotent(t.Context(), 0, 100, "batch", "", 0, nil)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.Equal(t, int64(101), allocatedID, "failed batch save must return allocated snapshot ID for same-job retry")
	require.False(t, sm.snapshotMeta.IsCollectionCompactionBlocked(100))

	id, err := creator.CreateSnapshotIdempotent(t.Context(), allocatedID, 100, "batch", "", 0, nil)
	require.NoError(t, err)
	require.Equal(t, int64(101), id)

	again, err := creator.CreateSnapshotIdempotent(t.Context(), 0, 100, "batch", "", 0, nil)
	require.NoError(t, err)
	require.Equal(t, id, again)
	require.Equal(t, int64(101), nextID)

	_, err = sm.CreateSnapshot(t.Context(), 100, "batch", "", 0, nil)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
}

// This catalog lets a test crash after materialization, just before a chunk checkpoint.
type batchCheckpointCatalog struct {
	metastore.GenericCatalog
	record     *datapb.BatchSnapshotJob
	invalid    map[int64]string
	failCursor int64
}

func (c *batchCheckpointCatalog) Update(ctx context.Context, actions ...metastore.UpdateAction) error {
	for _, action := range actions {
		switch entry := action.Entry.(type) {
		case metastore.Subtree:
			if entry.Type == metastore.BatchSnapshotInvalidationType && len(entry.Coordinate) == 1 {
				jobID, err := strconv.ParseInt(entry.Coordinate[0], 10, 64)
				if err != nil {
					return err
				}
				if err := c.DropBatchSnapshotInvalidations(ctx, jobID); err != nil {
					return err
				}
			}
		case *datapb.BatchSnapshotJob:
			if action.Type == metastore.ActionDelete {
				if err := c.DropBatchSnapshotJob(ctx, entry.GetJobId()); err != nil {
					return err
				}
			} else {
				if err := c.SaveBatchSnapshotJob(ctx, entry); err != nil {
					return err
				}
			}
		case *metastore.BatchSnapshotInvalidation:
			if err := c.SaveBatchSnapshotInvalidation(ctx, entry.JobID, entry.CollectionID, entry.Operation); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *batchCheckpointCatalog) List(ctx context.Context, t *metastore.ModelType, coordinate []string, _ metastore.ListOptions) (metastore.ListResult, error) {
	switch t {
	case metastore.BatchSnapshotJobType:
		jobs, err := c.ListBatchSnapshotJobs(ctx)
		if err != nil {
			return metastore.ListResult{}, err
		}
		values := make([]any, 0, len(jobs))
		for _, job := range jobs {
			values = append(values, job)
		}
		return metastore.ListResult{Values: values}, nil
	case metastore.BatchSnapshotInvalidationType:
		var jobID int64
		if len(coordinate) == 1 {
			var err error
			jobID, err = strconv.ParseInt(coordinate[0], 10, 64)
			if err != nil {
				return metastore.ListResult{}, err
			}
		}
		invalid, err := c.ListBatchSnapshotInvalidations(ctx, jobID)
		if err != nil {
			return metastore.ListResult{}, err
		}
		values := make([]any, 0, len(invalid))
		for collID, op := range invalid {
			values = append(values, &metastore.BatchSnapshotInvalidation{JobID: jobID, CollectionID: collID, Operation: op})
		}
		return metastore.ListResult{Values: values}, nil
	default:
		return metastore.ListResult{}, nil
	}
}

func (c *batchCheckpointCatalog) SaveBatchSnapshotInvalidation(_ context.Context, _, id int64, op string) error {
	if c.invalid == nil {
		c.invalid = make(map[int64]string)
	}
	c.invalid[id] = op
	return nil
}

func (c *batchCheckpointCatalog) ListBatchSnapshotInvalidations(context.Context, int64) (map[int64]string, error) {
	return maps.Clone(c.invalid), nil
}

func (c *batchCheckpointCatalog) DropBatchSnapshotInvalidations(context.Context, int64) error {
	c.invalid = nil
	return nil
}

func (c *batchCheckpointCatalog) SaveBatchSnapshotJob(_ context.Context, job *datapb.BatchSnapshotJob) error {
	if job.JobId == batchSnapshotWatermarkJobID {
		return nil
	}
	if c.failCursor > 0 && job.CursorCollectionId == c.failCursor {
		return merr.ErrServiceUnavailable
	}
	c.record = proto.Clone(job).(*datapb.BatchSnapshotJob)
	return nil
}

func (c *batchCheckpointCatalog) ListBatchSnapshotJobs(context.Context) ([]*datapb.BatchSnapshotJob, error) {
	if c.record == nil {
		return nil, nil
	}
	return []*datapb.BatchSnapshotJob{proto.Clone(c.record).(*datapb.BatchSnapshotJob)}, nil
}

func (c *batchCheckpointCatalog) DropBatchSnapshotJob(context.Context, int64) error {
	c.record = nil
	return nil
}

// Leave one collection after the first durable checkpoint.
func batchCheckpointCollections() *meta.Meta {
	colls := meta.NewMetaWithCollections()
	for id := int64(1); id <= batchSnapshotChunkSize+1; id++ {
		colls.AddCollection(&meta.CollectionInfo{ID: id, CreatedAt: 1})
	}
	return colls
}

func TestBatchSnapshotCheckpointRecovery(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	const lastID = batchSnapshotChunkSize + 1
	catalog := &batchCheckpointCatalog{failCursor: lastID + 1}
	jobs, err := NewBatchSnapshotMeta(ctx, catalog)
	require.NoError(t, err)
	colls := batchCheckpointCollections()
	colls.AddCollection(&meta.CollectionInfo{ID: 1, CreatedAt: 1, VChannelNames: []string{"p1_1v1", "p0_1v0"}})
	colls.AddCollection(&meta.CollectionInfo{ID: lastID + 1, CreatedAt: 100})
	colls.AddCollection(&meta.CollectionInfo{ID: lastID + 2, CreatedAt: 1, State: etcdpb.CollectionState_CollectionDropping})
	manager := NewBatchSnapshotManager(ctx, jobs, colls, &Manager{})
	defer manager.Close()
	job := &datapb.BatchSnapshotJob{
		JobId:            42,
		SnapshotName:     "daily",
		State:            batchPending,
		CchannelFreezeTs: 100,
		DeadlineTime:     uint64(time.Now().Add(time.Minute).UnixMilli()),
		TotalCollections: lastID + 1,
		PchannelFences:   []*datapb.BatchSnapshotPChannelFence{{Pchannel: "p1", TimeTick: 101}, {Pchannel: "p0", TimeTick: 100}},
	}
	require.NoError(t, manager.SubmitJob(ctx, job))
	sm := CreateTestSnapshotMetaLoaded(t)
	sm.BatchJobs = jobs
	sm.BatchCollectionCreatedAt = func(id int64) uint64 { return colls.GetCollection(id).CreatedAt }
	require.True(t, sm.IsCollectionL0CompactionBlocked(1))
	require.False(t, sm.IsCollectionCompactionBlocked(lastID+1))
	require.True(t, sm.IsSegmentGCBlocked(-1, 77))
	require.True(t, sm.IsBuildIDGCBlocked(lastID, 88))
	_, ok := sm.TryGuardIndexGC(-1)
	require.False(t, ok)
	var visits [lastID + 3]atomic.Int32
	defer mockey.Mock((*Manager).CreateSnapshotIdempotent).To(func(_ *Manager, _ context.Context, _ int64, id int64, _ string, _ string, _ int64, positions []*msgpb.MsgPosition) (int64, error) {
		visits[id].Add(1)
		if id == 1 {
			assert.Len(t, positions, 2)
			assert.Equal(t, "p0_1v0", positions[0].ChannelName)
			assert.EqualValues(t, 101, positions[1].Timestamp)
		}
		return id, nil
	}).Build().UnPatch()
	require.ErrorIs(t, manager.execute(jobs.GetJob(42)), merr.ErrServiceUnavailable)
	require.EqualValues(t, lastID, catalog.record.CursorCollectionId)
	require.EqualValues(t, batchSnapshotChunkSize, catalog.record.SucceededCollections)
	require.False(t, jobs.IsCollectionProtected(1, 0))
	require.True(t, jobs.IsCollectionProtected(lastID, 0))
	require.NoError(t, manager.SubmitJob(ctx, job))
	require.EqualValues(t, lastID, jobs.GetJob(42).CursorCollectionId)
	catalog.failCursor = 0
	reloaded, err := NewBatchSnapshotMeta(ctx, catalog)
	require.NoError(t, err)
	require.True(t, reloaded.IsCollectionProtected(-1, 0))
	resumed := NewBatchSnapshotManager(ctx, reloaded, colls, &Manager{})
	resumed.Start()
	require.Eventually(t, func() bool { return reloaded.GetJob(42).GetState() == batchCompleted }, 3*time.Second, 10*time.Millisecond)
	resumed.Close()
	result := reloaded.GetJob(42)
	for id := 1; id < lastID; id++ {
		require.EqualValues(t, 1, visits[id].Load(), "collection %d already checkpointed", id)
	}
	require.EqualValues(t, 2, visits[lastID].Load())
	require.Zero(t, visits[lastID+1].Load())
	require.Zero(t, visits[lastID+2].Load())
	assert.EqualValues(t, lastID, result.SucceededCollections)
	assert.EqualValues(t, 1, result.SkippedCollections)
	assert.EqualValues(t, 100, result.Progress)
	assert.False(t, reloaded.IsCollectionProtected(-1, 0))
}

func TestBatchSnapshotFailureAndRetention(t *testing.T) {
	paramtable.Init()
	for _, tc := range []struct {
		name                string
		deadline            time.Duration
		results             []error
		state               datapb.BatchSnapshotJobState
		success, skip, fail int64
	}{
		{"transient", time.Minute, []error{merr.ErrServiceUnavailable, nil}, batchCompleted, 1, 0, 0},
		{"concurrent drop", time.Minute, []error{merr.ErrCollectionNotFound}, batchCompleted, 0, 1, 0},
		{"retries exhausted", time.Minute, []error{merr.ErrServiceUnavailable, merr.ErrServiceUnavailable, merr.ErrServiceUnavailable}, batchFailed, 0, 0, 1},
		{"expired", -time.Minute, nil, batchFailed, 0, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			job := &datapb.BatchSnapshotJob{
				JobId:            1,
				State:            batchPending,
				DeadlineTime:     uint64(time.Now().Add(tc.deadline).UnixMilli()),
				TotalCollections: 1,
				CchannelFreezeTs: 10,
			}
			catalog := &batchCheckpointCatalog{record: job}
			jobs, err := NewBatchSnapshotMeta(ctx, catalog)
			require.NoError(t, err)
			manager := NewBatchSnapshotManager(ctx, jobs, meta.NewMetaWithCollections(&meta.CollectionInfo{ID: 1}), &Manager{})
			attempts := 0
			var seenSnapshotIDs []int64
			defer mockey.Mock((*Manager).CreateSnapshotIdempotent).To(func(_ *Manager, _ context.Context, snapshotID int64, _ int64, _ string, _ string, _ int64, _ []*msgpb.MsgPosition) (int64, error) {
				seenSnapshotIDs = append(seenSnapshotIDs, snapshotID)
				err := tc.results[attempts]
				attempts++
				return 1, err
			}).Build().UnPatch()
			require.NoError(t, manager.execute(jobs.GetJob(1)))
			result := jobs.GetJob(1)
			require.Equal(t, tc.state, result.State)
			require.Equal(t, tc.success, result.SucceededCollections)
			require.Equal(t, tc.skip, result.SkippedCollections)
			require.Equal(t, tc.fail, result.FailedCollections)
			require.Equal(t, len(tc.results), attempts)
			if len(seenSnapshotIDs) > 0 {
				require.Zero(t, seenSnapshotIDs[0], "first attempt passes snapshotID=0 so SnapshotManager can short-circuit if already committed")
				for _, sid := range seenSnapshotIDs[1:] {
					require.EqualValues(t, 1, sid, "same-job retries must reuse the allocated snapshot ID")
				}
			}
			if tc.state == batchFailed {
				require.NotEmpty(t, result.Reason)
			}
			retention := &Params.DataCoordCfg.SnapshotBatchCreateJobRetention
			old := retention.SwapTempValue("0")
			defer retention.SwapTempValue(old)
			manager.Start()
			defer manager.Close()
			require.Eventually(t, func() bool { return jobs.GetJob(1) == nil }, 3*time.Second, 10*time.Millisecond)
		})
	}
}

func TestBatchSnapshotDestructiveDDLInvalidation(t *testing.T) {
	ctx := t.Context()
	catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
	jobs, err := NewBatchSnapshotMeta(ctx, catalog)
	require.NoError(t, err)
	for _, op := range []string{"DropPartition", "TruncateCollection", "DropCollection"} {
		t.Run(op, func(t *testing.T) {
			collID := int64(42)
			job := &datapb.BatchSnapshotJob{
				JobId:            13,
				SnapshotName:     "daily",
				State:            batchExecuting,
				CchannelFreezeTs: 100,
				TotalCollections: 1,
				DeadlineTime:     uint64(time.Now().Add(time.Minute).UnixMilli()),
			}
			require.NoError(t, jobs.save(ctx, job, true))
			require.NoError(t, jobs.InvalidateCollection(ctx, collID, 100, op))
			require.NoError(t, jobs.checkCollection("daily", collID))
			require.NoError(t, jobs.InvalidateCollection(ctx, collID, 1, op))
			reloaded, err := NewBatchSnapshotMeta(ctx, catalog)
			require.NoError(t, err)
			sm := CreateTestSnapshotMetaLoaded(t)
			sm.BatchJobs = reloaded
			snapshots := NewSnapshotManager(nil, sm, nil, &restoreAllocatorTarget{}, &meta.MockHandler{}, nil, nil, nil)
			defer mockey.Mock((*restoreAllocatorTarget).AllocID).Return(int64(81), nil).Build().UnPatch()
			defer mockey.Mock((*meta.MockHandler).GenSnapshot).Return(&snapshotstorage.SnapshotData{SnapshotInfo: &datapb.SnapshotInfo{CollectionId: collID}}, nil).Build().UnPatch()
			manager := NewBatchSnapshotManager(ctx, reloaded, meta.NewMetaWithCollections(&meta.CollectionInfo{ID: collID}), snapshots)
			defer manager.Close()
			require.NoError(t, manager.execute(reloaded.GetJob(13)))
			result := reloaded.GetJob(13)
			if op == "DropCollection" {
				assert.Equal(t, batchCompleted, result.State)
				assert.EqualValues(t, 1, result.SkippedCollections)
			} else {
				assert.Equal(t, batchFailed, result.State)
				assert.EqualValues(t, 1, result.FailedCollections)
				assert.Contains(t, result.Reason, op)
			}
			assert.False(t, sm.HasSnapshotName("daily"))
			require.NoError(t, reloaded.drop(ctx, 13))
			jobs, err = NewBatchSnapshotMeta(ctx, catalog)
			require.NoError(t, err)
		})
	}
}

func TestBatchSnapshotCatalogFailuresPreserveBarrier(t *testing.T) {
	ctx := t.Context()
	catalog := &batchCheckpointCatalog{}
	t.Run("job listing", func(t *testing.T) {
		defer mockey.Mock((*batchCheckpointCatalog).ListBatchSnapshotJobs).Return(nil, merr.ErrServiceUnavailable).Build().UnPatch()
		_, err := NewBatchSnapshotMeta(ctx, catalog)
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	})
	jobs, err := NewBatchSnapshotMeta(ctx, catalog)
	require.NoError(t, err)
	manager := NewBatchSnapshotManager(ctx, jobs, nil, nil)
	defer manager.Close()
	job := &datapb.BatchSnapshotJob{JobId: 3, SnapshotName: "nightly", State: batchPending, CchannelFreezeTs: 100}
	t.Run("failed admission", func(t *testing.T) {
		defer mockey.Mock((*batchCheckpointCatalog).SaveBatchSnapshotJob).Return(merr.ErrServiceUnavailable).Build().UnPatch()
		require.ErrorIs(t, manager.SubmitJob(ctx, job), merr.ErrServiceUnavailable)
		require.Zero(t, jobs.ActiveCount())
		require.Nil(t, jobs.GetJob(3))
	})
	require.NoError(t, manager.SubmitJob(ctx, job))
	require.True(t, jobs.NameReserved("nightly"))
	require.NoError(t, jobs.InvalidateCollection(ctx, 50, 0, "TruncateCollection"))
	t.Run("invalidation before destructive DDL", func(t *testing.T) {
		defer mockey.Mock((*batchCheckpointCatalog).SaveBatchSnapshotInvalidation).Return(merr.ErrServiceUnavailable).Build().UnPatch()
		require.ErrorIs(t, jobs.InvalidateCollection(ctx, 99, 0, "DropPartition"), merr.ErrServiceUnavailable)
		require.NoError(t, jobs.checkCollection("nightly", 99))
		require.NoError(t, jobs.InvalidateCollection(ctx, 50, 0, "TruncateCollection"))
	})
	t.Run("invalidation recovery", func(t *testing.T) {
		defer mockey.Mock((*batchCheckpointCatalog).ListBatchSnapshotInvalidations).Return(nil, merr.ErrServiceUnavailable).Build().UnPatch()
		_, err := NewBatchSnapshotMeta(ctx, catalog)
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	})
	require.NoError(t, jobs.InvalidateCollection(ctx, 50, 0, DropCollectionOperation))
	require.ErrorIs(t, jobs.checkCollection("nightly", 50), merr.ErrCollectionNotFound)
	require.NoError(t, jobs.checkCollection("other", 50))
	job.State = batchFailed
	require.NoError(t, jobs.save(ctx, job, false))
	require.False(t, jobs.NameReserved("nightly"))
	require.NoError(t, jobs.InvalidateCollection(ctx, 42, 0, "DropPartition"))
	t.Run("retention invalidation delete", func(t *testing.T) {
		defer mockey.Mock((*batchCheckpointCatalog).DropBatchSnapshotInvalidations).Return(merr.ErrServiceUnavailable).Build().UnPatch()
		require.ErrorIs(t, jobs.drop(ctx, 3), merr.ErrServiceUnavailable)
		require.Equal(t, batchFailed, jobs.GetJob(3).State)
	})
	t.Run("retention delete", func(t *testing.T) {
		defer mockey.Mock((*batchCheckpointCatalog).DropBatchSnapshotJob).Return(merr.ErrServiceUnavailable).Build().UnPatch()
		require.ErrorIs(t, jobs.drop(ctx, 3), merr.ErrServiceUnavailable)
		require.Equal(t, batchFailed, jobs.GetJob(3).State)
	})
}

func TestBatchSnapshotNameAcrossCollections(t *testing.T) {
	metadata := CreateTestSnapshotMetaLoaded(t)
	a := &datapb.SnapshotInfo{Id: 1, CollectionId: 10, Name: "daily"}
	b := &datapb.SnapshotInfo{Id: 2, CollectionId: 20, Name: "daily"}
	metadata.addToSecondaryIndexes(a)
	metadata.addToSecondaryIndexes(b)
	metadata.addToSecondaryIndexes(b)
	require.True(t, metadata.HasSnapshotName("daily"))
	metadata.removeFromSecondaryIndexes(a)
	require.True(t, metadata.HasSnapshotName("daily"))
	metadata.removeFromSecondaryIndexes(b)
	require.False(t, metadata.HasSnapshotName("daily"))
}

func TestBatchSnapshotWorkerShutdownPreservesCheckpoint(t *testing.T) {
	ctx := t.Context()
	job := &datapb.BatchSnapshotJob{JobId: 1, State: batchPending, CchannelFreezeTs: 50, TotalCollections: 1, DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli())}
	jobs, err := NewBatchSnapshotMeta(ctx, &batchCheckpointCatalog{record: job})
	require.NoError(t, err)
	collections := meta.NewMetaWithCollections(&meta.CollectionInfo{ID: 42})
	manager := NewBatchSnapshotManager(ctx, jobs, collections, &Manager{})
	defer manager.Close()
	t.Run("executing write", func(t *testing.T) {
		defer mockey.Mock((*batchCheckpointCatalog).SaveBatchSnapshotJob).Return(merr.ErrServiceUnavailable).Build().UnPatch()
		require.ErrorIs(t, manager.execute(jobs.GetJob(1)), merr.ErrServiceUnavailable)
		require.Equal(t, batchPending, jobs.GetJob(1).State)
	})
	defer mockey.Mock((*Manager).CreateSnapshotIdempotent).To(func(context.Context, int64, int64, string, string, int64, []*msgpb.MsgPosition) (int64, error) {
		manager.cancel()
		return 0, merr.ErrServiceUnavailable
	}).Build().UnPatch()
	require.ErrorIs(t, manager.execute(jobs.GetJob(1)), context.Canceled)
	saved := jobs.GetJob(1)
	require.Equal(t, batchExecuting, saved.State)
	require.Zero(t, saved.FailedCollections)
	require.Zero(t, saved.CursorCollectionId)
	require.ErrorIs(t, manager.execute(saved), context.Canceled)
	require.True(t, jobs.IsCollectionProtected(42, 0))
}

func TestBatchSnapshotMaterializeValidatesCollectionAndFence(t *testing.T) {
	ctx := t.Context()
	jobs, err := NewBatchSnapshotMeta(ctx, &batchCheckpointCatalog{})
	require.NoError(t, err)
	manager := NewBatchSnapshotManager(ctx, jobs, meta.NewMetaWithCollections(&meta.CollectionInfo{ID: 1, State: etcdpb.CollectionState_CollectionDropping}, &meta.CollectionInfo{ID: 2, VChannelNames: []string{"p_2v0"}}), nil)
	defer manager.Close()
	job := &datapb.BatchSnapshotJob{JobId: 1}
	_, err = manager.materialize(ctx, job, 99, nil)
	require.ErrorIs(t, err, merr.ErrCollectionNotFound)
	_, err = manager.materialize(ctx, job, 1, nil)
	require.ErrorIs(t, err, merr.ErrCollectionNotFound)
	_, err = manager.materialize(ctx, job, 2, nil)
	require.ErrorContains(t, err, "missing snapshot fence")
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = manager.materialize(canceled, job, 1, nil)
	require.ErrorIs(t, err, context.Canceled)
}

func TestBatchSnapshotCheckerRetriesFailedWrites(t *testing.T) {
	ctx := t.Context()
	catalog := &batchCheckpointCatalog{record: &datapb.BatchSnapshotJob{JobId: 5, State: batchPending, CchannelFreezeTs: 100, DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli())}}
	jobs, err := NewBatchSnapshotMeta(ctx, catalog)
	require.NoError(t, err)
	manager := NewBatchSnapshotManager(ctx, jobs, meta.NewMetaWithCollections(), nil)
	retention := &Params.DataCoordCfg.SnapshotBatchCreateJobRetention
	old := retention.SwapTempValue("0")
	defer retention.SwapTempValue(old)
	var saves, drops atomic.Int32
	pause := make(chan struct{})
	started := make(chan struct{})
	defer mockey.Mock((*batchCheckpointCatalog).SaveBatchSnapshotJob).To(func(_ context.Context, job *datapb.BatchSnapshotJob) error {
		switch saves.Add(1) {
		case 1:
			return merr.ErrServiceUnavailable
		case 2:
			close(started)
			<-pause
		}
		return nil
	}).Build().UnPatch()
	defer mockey.Mock((*batchCheckpointCatalog).DropBatchSnapshotJob).To(func(context.Context, int64) error {
		if drops.Add(1) == 1 {
			return merr.ErrServiceUnavailable
		}
		return nil
	}).Build().UnPatch()
	manager.Start()
	defer manager.Close()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		close(pause)
		t.Fatal("checker did not retry its failed checkpoint")
	}
	select {
	case manager.wake <- struct{}{}:
	default:
	}
	close(pause)
	require.Eventually(t, func() bool { return jobs.GetJob(5) == nil }, 5*time.Second, 10*time.Millisecond)
	require.GreaterOrEqual(t, drops.Load(), int32(2))
}

func TestBatchSnapshotMetaLockFreeReadsAndInvalidCleanup(t *testing.T) {
	ctx := t.Context()
	catalog := &batchCheckpointCatalog{}
	jobs, err := NewBatchSnapshotMeta(ctx, catalog)
	require.NoError(t, err)
	job := &datapb.BatchSnapshotJob{JobId: 7, SnapshotName: "daily", State: batchPending, CchannelFreezeTs: 100}
	require.NoError(t, jobs.save(ctx, job, true))
	require.NoError(t, jobs.InvalidateCollection(ctx, 10, 50, "TruncateCollection"))

	// Block SaveBatchSnapshotJob in catalog I/O and verify hot barrier readers do not block.
	started := make(chan struct{})
	release := make(chan struct{})
	patch := mockey.Mock((*batchCheckpointCatalog).SaveBatchSnapshotJob).To(func(_ context.Context, _ *datapb.BatchSnapshotJob) error {
		close(started)
		<-release
		return nil
	}).Build()
	done := make(chan error, 1)
	go func() {
		next := proto.Clone(job).(*datapb.BatchSnapshotJob)
		next.State = batchExecuting
		done <- jobs.save(ctx, next, false)
	}()
	<-started
	require.EqualValues(t, 1, jobs.ActiveCount())
	require.True(t, jobs.NameReserved("daily"))
	require.True(t, jobs.IsCollectionProtected(10, 50))
	close(release)
	require.NoError(t, <-done)
	patch.UnPatch()

	// Transitioning to terminal state must drop in-memory invalidations immediately.
	terminal := proto.Clone(job).(*datapb.BatchSnapshotJob)
	terminal.State = batchCompleted
	require.NoError(t, jobs.save(ctx, terminal, false))
	require.Zero(t, jobs.ActiveCount())
	jobs.mu.RLock()
	_, stillPresent := jobs.invalid[7]
	jobs.mu.RUnlock()
	require.False(t, stillPresent)
}

func TestBatchSnapshotFinalChunkDeadlineAndSkippedClamp(t *testing.T) {
	ctx := t.Context()
	// Deadline is far enough to enter the chunk, then expires during the final checkpoint save.
	job := &datapb.BatchSnapshotJob{
		JobId:            8,
		SnapshotName:     "final-chunk",
		State:            batchPending,
		CchannelFreezeTs: 100,
		TotalCollections: 1,
		DeadlineTime:     uint64(time.Now().Add(80 * time.Millisecond).UnixMilli()),
	}
	jobs, err := NewBatchSnapshotMeta(ctx, &batchCheckpointCatalog{record: job})
	require.NoError(t, err)
	colls := meta.NewMetaWithCollections(
		&meta.CollectionInfo{ID: 10, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated},
		&meta.CollectionInfo{ID: 20, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated},
		&meta.CollectionInfo{ID: 30, CreatedAt: 10, State: etcdpb.CollectionState_CollectionDropping},
	)
	manager := NewBatchSnapshotManager(ctx, jobs, colls, &Manager{})
	defer manager.Close()

	defer mockey.Mock((*Manager).CreateSnapshotIdempotent).Return(int64(1), nil).Build().UnPatch()
	var saveCount atomic.Int32
	defer mockey.Mock((*batchCheckpointCatalog).SaveBatchSnapshotJob).To(func(_ context.Context, saved *datapb.BatchSnapshotJob) error {
		// On the chunk checkpoint save (2nd save after Pending->Executing), sleep past deadline.
		if saveCount.Add(1) == 2 {
			time.Sleep(120 * time.Millisecond)
		}
		return nil
	}).Build().UnPatch()

	require.NoError(t, manager.execute(jobs.GetJob(8)))
	done := jobs.GetJob(8)
	require.Equal(t, batchCompleted, done.State, "completing the final chunk must not fail when deadline elapses during its checkpoint save")
	require.EqualValues(t, 100, done.Progress)
	require.EqualValues(t, 2, done.SucceededCollections)
	require.EqualValues(t, 0, done.SkippedCollections, "skipped count must clamp at 0 and never go negative")
	require.EqualValues(t, 2, done.TotalCollections, "total must stay consistent when Succeeded exceeds initial denominator")
}

func TestBatchSnapshotMidChunkDeadlineSkipsCheckpointAndFailureCount(t *testing.T) {
	ctx := t.Context()
	job := &datapb.BatchSnapshotJob{
		JobId:            9,
		SnapshotName:     "mid_deadline",
		State:            batchPending,
		CchannelFreezeTs: 100,
		TotalCollections: 2,
		DeadlineTime:     uint64(time.Now().Add(60 * time.Millisecond).UnixMilli()),
	}
	cat := &batchCheckpointCatalog{record: job}
	jobs, err := NewBatchSnapshotMeta(ctx, cat)
	require.NoError(t, err)
	colls := meta.NewMetaWithCollections(
		&meta.CollectionInfo{ID: 10, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated},
		&meta.CollectionInfo{ID: 20, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated},
	)
	manager := NewBatchSnapshotManager(ctx, jobs, colls, &Manager{})
	defer manager.Close()

	defer mockey.Mock((*Manager).CreateSnapshotIdempotent).To(func(_ *Manager, callCtx context.Context, _ int64, collID int64, _, _ string, _ int64, _ []*msgpb.MsgPosition) (int64, error) {
		if collID == 10 {
			return 1, nil
		}
		<-callCtx.Done()
		return 0, callCtx.Err()
	}).Build().UnPatch()

	var savedStates []datapb.BatchSnapshotJobState
	defer mockey.Mock((*batchCheckpointCatalog).SaveBatchSnapshotJob).To(func(_ context.Context, saved *datapb.BatchSnapshotJob) error {
		savedStates = append(savedStates, saved.State)
		return nil
	}).Build().UnPatch()

	require.NoError(t, manager.execute(jobs.GetJob(9)))
	done := jobs.GetJob(9)
	require.Equal(t, batchFailed, done.State)
	require.Contains(t, done.Reason, context.DeadlineExceeded.Error())
	require.EqualValues(t, 1, done.SucceededCollections)
	require.EqualValues(t, 0, done.FailedCollections, "deadline-canceled items must not be counted as FailedCollections")
	require.EqualValues(t, 0, done.CursorCollectionId, "mid-chunk timeout must not advance cursor past unfinished chunk")
	require.Equal(t, []datapb.BatchSnapshotJobState{batchExecuting, batchFailed}, savedStates, "must not write a redundant Executing checkpoint on deadline")
}

func TestDropSnapshotsByCollectionSkipsPostFenceInvalidation(t *testing.T) {
	ctx := t.Context()
	cat := &batchCheckpointCatalog{}
	jobs, err := NewBatchSnapshotMeta(ctx, cat)
	require.NoError(t, err)
	require.NoError(t, jobs.save(ctx, &datapb.BatchSnapshotJob{
		JobId:            10,
		SnapshotName:     "fence_filter",
		State:            batchExecuting,
		CchannelFreezeTs: 100,
	}, true))
	sm := CreateTestSnapshotMetaLoaded(t)
	sm.BatchJobs = jobs
	sm.BatchCollectionCreatedAt = func(id int64) uint64 {
		if id == 20 {
			return 150 // created after CchannelFreezeTs
		}
		return 50 // created before CchannelFreezeTs
	}
	mgr := NewSnapshotManager(nil, sm, nil, nil, nil, nil, nil, nil)

	require.NoError(t, mgr.DropSnapshotsByCollection(ctx, 20))
	require.Empty(t, cat.invalid, "post-fence collection drop must not persist an invalidation marker")

	require.NoError(t, mgr.DropSnapshotsByCollection(ctx, 10))
	require.Equal(t, map[int64]string{10: DropCollectionOperation}, cat.invalid)
}

func TestBatchSnapshotMaterializeSkipsAllocIDWhenAlreadyCommitted(t *testing.T) {
	ctx := t.Context()
	cat := &batchCheckpointCatalog{}
	jobs, err := NewBatchSnapshotMeta(ctx, cat)
	require.NoError(t, err)

	sm := CreateTestSnapshotMetaLoaded(t)
	InsertTestSnapshot(sm, &datapb.SnapshotInfo{Id: 77, CollectionId: 10, Name: "already_done"}, nil, nil)

	allocCalled := false
	defer mockey.Mock((*restoreAllocatorTarget).AllocID).To(func(context.Context) (int64, error) {
		allocCalled = true
		return 0, merr.WrapErrParameterInvalidMsg("allocator unavailable")
	}).Build().UnPatch()

	mgr := NewSnapshotManager(nil, sm, nil, &restoreAllocatorTarget{}, nil, nil, nil, nil)
	colls := meta.NewMetaWithCollections(&meta.CollectionInfo{ID: 10, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated})
	batchMgr := NewBatchSnapshotManager(ctx, jobs, colls, mgr)
	defer batchMgr.Close()

	job := &datapb.BatchSnapshotJob{
		JobId:            21,
		SnapshotName:     "already_done",
		State:            batchPending,
		CchannelFreezeTs: 100,
		TotalCollections: 1,
		DeadlineTime:     uint64(time.Now().Add(time.Minute).UnixMilli()),
	}
	require.NoError(t, jobs.save(ctx, job, true))
	require.NoError(t, batchMgr.execute(jobs.GetJob(21)))
	done := jobs.GetJob(21)
	require.Equal(t, batchCompleted, done.State)
	require.EqualValues(t, 1, done.SucceededCollections)
	require.Zero(t, done.FailedCollections)
	require.False(t, allocCalled, "already-committed snapshot must converge idempotently without calling AllocID")
}

func TestBatchSnapshotExpiredEmptyTargetFails(t *testing.T) {
	ctx := t.Context()
	job := &datapb.BatchSnapshotJob{
		JobId:            22,
		SnapshotName:     "expired_empty",
		State:            batchPending,
		CchannelFreezeTs: 100,
		TotalCollections: 1,
		DeadlineTime:     uint64(time.Now().Add(-time.Minute).UnixMilli()),
	}
	cat := &batchCheckpointCatalog{record: job}
	jobs, err := NewBatchSnapshotMeta(ctx, cat)
	require.NoError(t, err)
	// No live collections exist anymore (e.g. all dropped before expired job executed).
	batchMgr := NewBatchSnapshotManager(ctx, jobs, meta.NewMetaWithCollections(), &Manager{})
	defer batchMgr.Close()

	require.NoError(t, batchMgr.execute(jobs.GetJob(22)))
	done := jobs.GetJob(22)
	require.Equal(t, batchFailed, done.State, "expired job with empty enumerated target set must still fail on deadline")
	require.Contains(t, done.Reason, context.DeadlineExceeded.Error())
}

func TestClassifyBatchMaterializeError(t *testing.T) {
	ctx := t.Context()
	canceled, cancel := context.WithCancel(ctx)
	cancel()

	require.Equal(t, batchErrPermanent, classifyBatchMaterializeError(ctx, nil))
	require.Equal(t, batchErrPermanent, classifyBatchMaterializeError(canceled, merr.ErrServiceUnavailable))
	require.Equal(t, batchErrPermanent, classifyBatchMaterializeError(ctx, merr.WrapErrCollectionNotFound(1)))
	require.Equal(t, batchErrPermanent, classifyBatchMaterializeError(ctx, merr.WrapErrParameterInvalidMsg("bad")))
	require.Equal(t, batchErrPermanent, classifyBatchMaterializeError(ctx, merr.WrapErrDataIntegrityMsg("invalidated")))
	require.Equal(t, batchErrPermanent, classifyBatchMaterializeError(ctx, merr.WrapErrServiceInternalMsg("bug")))

	require.Equal(t, batchErrRetryable, classifyBatchMaterializeError(ctx, merr.ErrServiceUnavailable))
	require.Equal(t, batchErrRetryable, classifyBatchMaterializeError(ctx, io.EOF))
	require.Equal(t, batchErrRetryable, classifyBatchMaterializeError(ctx, io.ErrUnexpectedEOF))
	require.Equal(t, batchErrRetryable, classifyBatchMaterializeError(ctx, status.Error(codes.Unavailable, "transient")))
	require.Equal(t, batchErrRetryable, classifyBatchMaterializeError(ctx, status.Error(codes.ResourceExhausted, "throttled")))

	require.Equal(t, batchErrRetryable, classifyBatchMaterializeError(ctx, merr.ErrIoFailed))
	require.Equal(t, batchErrRetryable, classifyBatchMaterializeError(ctx, context.DeadlineExceeded))
	require.Equal(t, batchErrRetryable, classifyBatchMaterializeError(ctx, status.Error(codes.DeadlineExceeded, "rpc timeout")))
	require.Equal(t, batchErrRetryable, classifyBatchMaterializeError(ctx, status.Error(codes.Unknown, "ambiguous")))

	require.Equal(t, batchErrAmbiguous, classifyBatchMaterializeError(ctx, errors.Mark(merr.ErrIoFailed, errAmbiguousSnapshotCommit)))
	require.Equal(t, batchErrAmbiguous, classifyBatchMaterializeError(ctx, errors.Mark(context.DeadlineExceeded, errAmbiguousSnapshotCommit)))
	require.Equal(t, batchErrAmbiguous, classifyBatchMaterializeError(canceled, errors.Mark(context.DeadlineExceeded, errAmbiguousSnapshotCommit)))
}

func TestBatchSnapshotManager_InterfaceOnlyNoDowncast(t *testing.T) {
	ctx := t.Context()
	job := &datapb.BatchSnapshotJob{
		JobId:            23,
		SnapshotName:     "iface_only",
		State:            batchPending,
		CchannelFreezeTs: 100,
		TotalCollections: 1,
		DeadlineTime:     uint64(time.Now().Add(time.Minute).UnixMilli()),
	}
	cat := &batchCheckpointCatalog{record: job}
	jobs, err := NewBatchSnapshotMeta(ctx, cat)
	require.NoError(t, err)

	type fakeSnapshotManager struct{ SnapshotManager }
	fakeSnapshots := &fakeSnapshotManager{}
	calls := 0
	m := mockey.Mock((*fakeSnapshotManager).CreateSnapshotIdempotent).To(func(_ *fakeSnapshotManager, _ context.Context, snapshotID, collectionID int64, name, _ string, _ int64, _ []*msgpb.MsgPosition) (int64, error) {
		calls++
		require.Zero(t, snapshotID)
		require.Equal(t, int64(1), collectionID)
		require.Equal(t, "iface_only", name)
		if calls == 1 {
			return 0, io.ErrUnexpectedEOF
		}
		return 777, nil
	}).Build()
	defer m.UnPatch()

	batchMgr := NewBatchSnapshotManager(ctx, jobs, meta.NewMetaWithCollections(&meta.CollectionInfo{ID: 1}), fakeSnapshots)
	defer batchMgr.Close()
	require.NoError(t, batchMgr.execute(jobs.GetJob(23)))
	done := jobs.GetJob(23)
	require.Equal(t, batchCompleted, done.State)
	require.EqualValues(t, 1, done.SucceededCollections)
	require.Equal(t, 2, calls, "transient transport EOF must be retried through SnapshotManager interface")
}

func TestBatchSnapshotPendingIDScopedPerJobAndAmbiguousRetry(t *testing.T) {
	ctx := t.Context()
	cat := &batchCheckpointCatalog{}
	jobs, err := NewBatchSnapshotMeta(ctx, cat)
	require.NoError(t, err)

	colls := meta.NewMetaWithCollections(&meta.CollectionInfo{ID: 10, CreatedAt: 1, State: etcdpb.CollectionState_CollectionCreated})
	type fakeSnapshotManager struct{ SnapshotManager }
	fakeSnapshots := &fakeSnapshotManager{}

	var seenIDs []int64
	call := 0
	m := mockey.Mock((*fakeSnapshotManager).CreateSnapshotIdempotent).To(func(_ *fakeSnapshotManager, _ context.Context, snapshotID, _ int64, _, _ string, _ int64, _ []*msgpb.MsgPosition) (int64, error) {
		call++
		seenIDs = append(seenIDs, snapshotID)
		// Attempt 1 fails with a true store-level ambiguous commit (ErrIoFailed marked
		// with errAmbiguousSnapshotCommit) returning allocated ID 5001.
		if call == 1 {
			return 5001, errors.Mark(merr.ErrIoFailed, errAmbiguousSnapshotCommit)
		}
		// Attempt 2 hits a later validation error (e.g. concurrent TruncateCollection);
		// sticky ambiguity must prevent discarding 5001 or advancing the cursor.
		if call == 2 {
			return 5001, merr.WrapErrDataIntegrityMsg("invalidated after ambiguous commit")
		}
		// Attempt 3 (checker retry of the same chunk) still receives 5001 and converges.
		if call == 3 {
			return 5001, nil
		}
		// Job B call (call == 4) must start fresh with snapshotID=0 and never reuse 5001.
		return 5002, nil
	}).Build()
	defer m.UnPatch()

	batchMgr := NewBatchSnapshotManager(ctx, jobs, colls, fakeSnapshots)
	defer batchMgr.Close()

	jobA := &datapb.BatchSnapshotJob{
		JobId:            100,
		SnapshotName:     "daily",
		State:            batchPending,
		CchannelFreezeTs: 100,
		TotalCollections: 1,
		DeadlineTime:     uint64(time.Now().Add(time.Minute).UnixMilli()),
	}
	require.NoError(t, jobs.save(ctx, jobA, true))
	// Ambiguous failure followed by a permanent validation error must stay ambiguous
	// and NOT advance cursor or release the job-scoped snapshot ID.
	require.ErrorIs(t, batchMgr.execute(jobs.GetJob(100)), merr.ErrDataIntegrity)
	require.Equal(t, batchExecuting, jobs.GetJob(100).State)
	require.Zero(t, jobs.GetJob(100).CursorCollectionId, "sticky ambiguous commit must not advance cursor")
	require.Equal(t, []int64{0, 5001}, seenIDs)

	// Next execute call retries the same chunk with job A's retained snapshotID 5001 and converges.
	require.NoError(t, batchMgr.execute(jobs.GetJob(100)))
	require.Equal(t, batchCompleted, jobs.GetJob(100).State)
	require.EqualValues(t, 1, jobs.GetJob(100).SucceededCollections)
	require.Equal(t, []int64{0, 5001, 5001}, seenIDs)

	// A subsequent job B with the same name must never inherit job A's pending ID.
	jobB := &datapb.BatchSnapshotJob{
		JobId:            200,
		SnapshotName:     "daily",
		State:            batchPending,
		CchannelFreezeTs: 200,
		TotalCollections: 1,
		DeadlineTime:     uint64(time.Now().Add(time.Minute).UnixMilli()),
	}
	require.NoError(t, jobs.save(ctx, jobB, true))
	require.NoError(t, batchMgr.execute(jobs.GetJob(200)))
	require.Equal(t, []int64{0, 5001, 5001, 0}, seenIDs)
}

type fakePChannelCheckpoints struct {
	mu  sync.Mutex
	cps map[string]*streamingpb.WALCheckpoint
}

func (f *fakePChannelCheckpoints) GetConsumeCheckpoint(_ context.Context, pchannel string) (*streamingpb.WALCheckpoint, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.cps[pchannel], nil
}

func (f *fakePChannelCheckpoints) set(pchannel string, tt uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cps[pchannel] = &streamingpb.WALCheckpoint{
		RecoveryMagic: streamingpb.RecoveryMagicRecoveryStorageV2,
		TimeTick:      tt,
	}
}

type testBatchSnapshotService struct {
	SnapshotManager
	create func(ctx context.Context, snapshotID, collectionID int64, name string, seekPositions []*msgpb.MsgPosition) (int64, error)
}

func (f *testBatchSnapshotService) CreateSnapshotIdempotent(ctx context.Context, snapshotID, collectionID int64, name, _ string, _ int64, seekPositions []*msgpb.MsgPosition) (int64, error) {
	if f.create != nil {
		return f.create(ctx, snapshotID, collectionID, name, seekPositions)
	}
	return 0, nil
}

func TestBatchSnapshotWaitsForPChannelCheckpointsAndDefersStalledPChannel(t *testing.T) {
	ctx := t.Context()
	jobs, err := NewBatchSnapshotMeta(ctx, &batchCheckpointCatalog{})
	require.NoError(t, err)
	mt := meta.NewMetaWithCollections(
		&meta.CollectionInfo{ID: 10, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated, VChannelNames: []string{"p0_10v0"}},
		&meta.CollectionInfo{ID: 20, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated, VChannelNames: []string{"p1_20v0"}},
	)
	var materialized []int64
	var mu sync.Mutex
	coll20Done := make(chan struct{}, 1)
	fakeSnaps := &testBatchSnapshotService{
		create: func(_ context.Context, _ int64, collID int64, _ string, _ []*msgpb.MsgPosition) (int64, error) {
			mu.Lock()
			materialized = append(materialized, collID)
			mu.Unlock()
			if collID == 20 {
				select {
				case coll20Done <- struct{}{}:
				default:
				}
			}
			return collID + 1000, nil
		},
	}
	cps := &fakePChannelCheckpoints{
		cps: map[string]*streamingpb.WALCheckpoint{
			"p0": {RecoveryMagic: streamingpb.RecoveryMagicRecoveryStorageV2, TimeTick: 50},
			"p1": {RecoveryMagic: streamingpb.RecoveryMagicRecoveryStorageV2, TimeTick: 200},
		},
	}
	batchMgr := NewBatchSnapshotManager(ctx, jobs, mt, fakeSnaps)
	batchMgr.Checkpoints = cps
	defer batchMgr.Close()

	job := &datapb.BatchSnapshotJob{
		JobId:            300,
		SnapshotName:     "daily",
		State:            batchPending,
		CchannelFreezeTs: 100,
		TotalCollections: 2,
		PchannelFences: []*datapb.BatchSnapshotPChannelFence{
			{Pchannel: "p0", TimeTick: 150},
			{Pchannel: "p1", TimeTick: 150},
		},
		DeadlineTime: uint64(time.Now().Add(10 * time.Second).UnixMilli()),
	}
	require.NoError(t, jobs.save(ctx, job, true))

	go func() {
		<-coll20Done
		// Give checkpoint save a brief moment, then confirm cursor stays <= 10
		// while collection 10 on p0 is deferred, before advancing p0's checkpoint.
		time.Sleep(100 * time.Millisecond)
		if cur := jobs.GetJob(300); cur != nil && cur.CursorCollectionId <= 10 {
			cps.set("p0", 160)
		}
	}()

	require.NoError(t, batchMgr.execute(jobs.GetJob(300)))
	final := jobs.GetJob(300)
	require.Equal(t, batchCompleted, final.State)
	require.EqualValues(t, 2, final.SucceededCollections)
	require.ElementsMatch(t, []int64{10, 20}, materialized)
}

type fakeReconcilingBatchSnapshots struct {
	testBatchSnapshotService
	reconcile func(ctx context.Context, collectionID, snapshotID int64) (bool, error)
	byName    map[string][]int64
}

func (f *fakeReconcilingBatchSnapshots) ReconcileCommittedSnapshot(ctx context.Context, collectionID, snapshotID int64) (bool, error) {
	if f.reconcile != nil {
		return f.reconcile(ctx, collectionID, snapshotID)
	}
	return false, nil
}

func (f *fakeReconcilingBatchSnapshots) ListCollectionIDsBySnapshotName(name string) []int64 {
	return f.byName[name]
}

func TestBatchSnapshotTimeoutReconcilesAmbiguousIDsBeforeFailing(t *testing.T) {
	ctx := t.Context()
	jobs, err := NewBatchSnapshotMeta(ctx, &batchCheckpointCatalog{})
	require.NoError(t, err)
	mt := meta.NewMetaWithCollections(&meta.CollectionInfo{ID: 10, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated})

	reconcileCalls := 0
	fakeSnaps := &fakeReconcilingBatchSnapshots{
		reconcile: func(_ context.Context, collID, snapID int64) (bool, error) {
			require.Equal(t, int64(10), collID)
			require.Equal(t, int64(7001), snapID)
			reconcileCalls++
			if reconcileCalls == 1 {
				return false, merr.ErrServiceUnavailable
			}
			return true, nil
		},
	}
	batchMgr := NewBatchSnapshotManager(ctx, jobs, mt, fakeSnaps)
	defer batchMgr.Close()

	job := &datapb.BatchSnapshotJob{
		JobId:            400,
		SnapshotName:     "daily",
		State:            batchExecuting,
		CchannelFreezeTs: 100,
		TotalCollections: 1,
		DeadlineTime:     uint64(time.Now().Add(-time.Second).UnixMilli()),
	}
	require.NoError(t, jobs.save(ctx, job, true))
	batchMgr.setPendingID(400, 10, 7001)
	batchMgr.setPendingAmbiguous(400, 10)

	// First attempt past deadline fails reconciliation: job must remain active
	// and keep its snapshot name reservation.
	require.ErrorIs(t, batchMgr.execute(jobs.GetJob(400)), merr.ErrServiceUnavailable)
	require.Equal(t, batchExecuting, jobs.GetJob(400).State)
	require.True(t, jobs.NameReserved("daily"))

	// Second attempt adopts the committed snapshot, clears ambiguity, and ends cleanly.
	require.NoError(t, batchMgr.execute(jobs.GetJob(400)))
	final := jobs.GetJob(400)
	require.Equal(t, batchFailed, final.State)
	require.EqualValues(t, 1, final.SucceededCollections)
	require.False(t, jobs.NameReserved("daily"))
	require.Empty(t, batchMgr.listJobAmbiguousIDs(400))
}

func TestSnapshotMeta_IncrementalEvictProtectionPreservesSharedRefs(t *testing.T) {
	ctx := t.Context()
	sm, err := NewSnapshotMeta(ctx, newMemSnapshotCatalog(), nil)
	require.NoError(t, err)
	defer sm.Close()

	now := uint64(time.Now().Unix())
	s1 := &datapb.SnapshotInfo{Id: 1, CollectionId: 10, Name: "s1", State: datapb.SnapshotState_SnapshotStateCommitted, CompactionExpireTime: now + 600}
	s2 := &datapb.SnapshotInfo{Id: 2, CollectionId: 10, Name: "s2", State: datapb.SnapshotState_SnapshotStateCommitted, CompactionExpireTime: now + 300}
	sm.adoptCommittedSnapshot(&snapshotstorage.SnapshotData{SnapshotInfo: s1, SegmentIDs: []int64{100, 101}, BuildIDs: []int64{1000, 1001}})
	sm.adoptCommittedSnapshot(&snapshotstorage.SnapshotData{SnapshotInfo: s2, SegmentIDs: []int64{101, 102}, BuildIDs: []int64{1001, 1002}})

	require.True(t, sm.IsSegmentGCBlocked(10, 100))
	require.True(t, sm.IsSegmentGCBlocked(10, 101))
	require.True(t, sm.IsSegmentGCBlocked(10, 102))
	require.True(t, sm.IsBuildIDGCBlocked(10, 1000))
	require.True(t, sm.IsBuildIDGCBlocked(10, 1001))
	require.True(t, sm.IsSegmentCompactionProtected(101))

	// Evict s1 (higher TTL): segment 100 & build 1000 drop completely;
	// shared segment 101 stays GC-protected and drops compaction expiry to s2's TTL.
	sm.evictSnapshotFromMemoryLocked(s1)
	require.False(t, sm.IsSegmentGCBlocked(10, 100))
	require.True(t, sm.IsSegmentGCBlocked(10, 101))
	require.True(t, sm.IsSegmentGCBlocked(10, 102))
	require.False(t, sm.IsBuildIDGCBlocked(10, 1000))
	require.True(t, sm.IsBuildIDGCBlocked(10, 1001))
	require.False(t, sm.IsSegmentCompactionProtected(100))
	require.True(t, sm.IsSegmentCompactionProtected(101))
	sm.SegmentProtectionMu.RLock()
	require.Equal(t, now+300, sm.SegmentProtectionUntil[101])
	sm.SegmentProtectionMu.RUnlock()

	// Evict s2: all remaining GC and compaction protections clear cleanly.
	sm.evictSnapshotFromMemoryLocked(s2)
	require.False(t, sm.IsSegmentGCBlocked(10, 101))
	require.False(t, sm.IsSegmentGCBlocked(10, 102))
	require.False(t, sm.IsBuildIDGCBlocked(10, 1001))
	require.False(t, sm.IsBuildIDGCBlocked(10, 1002))
	require.False(t, sm.IsSegmentCompactionProtected(101))
	require.False(t, sm.IsSegmentCompactionProtected(102))
}

func TestSnapshotMeta_IncrementalEvictAfterExpiredTTLRemovesStaleEntriesPreservingActive(t *testing.T) {
	ctx := t.Context()
	sm, err := NewSnapshotMeta(ctx, newMemSnapshotCatalog(), nil)
	require.NoError(t, err)
	defer sm.Close()

	now := uint64(time.Now().Unix())
	// Seed s1 with an active TTL on [100, 101] and s2 with a longer active TTL on [101, 102].
	s1 := &datapb.SnapshotInfo{Id: 11, CollectionId: 10, Name: "s1_exp", State: datapb.SnapshotState_SnapshotStateCommitted, CompactionExpireTime: now + 60}
	s2 := &datapb.SnapshotInfo{Id: 12, CollectionId: 10, Name: "s2_active", State: datapb.SnapshotState_SnapshotStateCommitted, CompactionExpireTime: now + 600}
	sm.adoptCommittedSnapshot(&snapshotstorage.SnapshotData{SnapshotInfo: s1, SegmentIDs: []int64{100, 101}, BuildIDs: []int64{1000, 1001}})
	sm.adoptCommittedSnapshot(&snapshotstorage.SnapshotData{SnapshotInfo: s2, SegmentIDs: []int64{101, 102}, BuildIDs: []int64{1001, 1002}})

	// Simulate s1's TTL expiring before DropSnapshot runs: seg 100's max expiry is now
	// in the past, while shared seg 101 still carries s2's active future expiry.
	expiredAt := now - 10
	s1.CompactionExpireTime = expiredAt
	sm.SegmentProtectionMu.Lock()
	sm.SegmentProtectionUntil[100] = expiredAt
	sm.SegmentProtectionMu.Unlock()

	sm.evictSnapshotFromMemoryLocked(s1)

	sm.SegmentProtectionMu.RLock()
	_, seg100StillPresent := sm.SegmentProtectionUntil[100]
	seg101Expiry := sm.SegmentProtectionUntil[101]
	seg102Expiry := sm.SegmentProtectionUntil[102]
	sm.SegmentProtectionMu.RUnlock()

	require.False(t, seg100StillPresent, "dropping expired snapshot must delete stale SegmentProtectionUntil entry")
	require.Equal(t, now+600, seg101Expiry, "shared segment must preserve longer active protection")
	require.Equal(t, now+600, seg102Expiry)
	require.True(t, sm.IsSegmentCompactionProtected(101))
	require.False(t, sm.IsSegmentCompactionProtected(100))
}

func TestSnapshotMeta_EvictInterleavedWithRebuildPreservesSharedProtection(t *testing.T) {
	ctx := t.Context()
	sm, err := NewSnapshotMeta(ctx, newMemSnapshotCatalog(), nil)
	require.NoError(t, err)
	defer sm.Close()

	now := uint64(time.Now().Unix())
	s1 := &datapb.SnapshotInfo{Id: 1, CollectionId: 10, Name: "s1", State: datapb.SnapshotState_SnapshotStateCommitted, CompactionExpireTime: now + 600}
	s2 := &datapb.SnapshotInfo{Id: 2, CollectionId: 10, Name: "s2", State: datapb.SnapshotState_SnapshotStateCommitted, CompactionExpireTime: now + 300}
	sm.adoptCommittedSnapshot(&snapshotstorage.SnapshotData{SnapshotInfo: s1, SegmentIDs: []int64{100, 101}, BuildIDs: []int64{1000, 1001}})
	sm.adoptCommittedSnapshot(&snapshotstorage.SnapshotData{SnapshotInfo: s2, SegmentIDs: []int64{101, 102}, BuildIDs: []int64{1001, 1002}})

	// Force a concurrent RebuildAllSegmentProtection right after s1 is removed
	// from SnapshotID2Info/SnapshotID2RefIndex inside evictSnapshotFromMemoryLocked.
	// Because eviction holds SegmentProtectionMu across removal and decrement,
	// RebuildAllSegmentProtection must wait until eviction completes rather than
	// rebuilding count=1 and letting eviction decrement a second time to 0.
	rebuildStarted := make(chan struct{})
	rebuildDone := make(chan struct{})
	var origRemove func(*SnapshotMeta, *datapb.SnapshotInfo)
	patch := mockey.Mock((*SnapshotMeta).removeFromSecondaryIndexes).Origin(&origRemove).
		To(func(m *SnapshotMeta, info *datapb.SnapshotInfo) {
			origRemove(m, info)
			if info.GetId() == 1 {
				go func() {
					close(rebuildStarted)
					m.RebuildAllSegmentProtection()
					close(rebuildDone)
				}()
				<-rebuildStarted
				// Yield briefly to confirm RebuildAllSegmentProtection is blocked
				// on SegmentProtectionMu and cannot interleave before decrement.
				select {
				case <-rebuildDone:
					t.Error("RebuildAllSegmentProtection ran concurrently with eviction map removal")
				case <-time.After(20 * time.Millisecond):
				}
			}
		}).Build()
	defer patch.UnPatch()

	sm.evictSnapshotFromMemoryLocked(s1)
	<-rebuildDone

	require.False(t, sm.IsSegmentGCBlocked(10, 100))
	require.True(t, sm.IsSegmentGCBlocked(10, 101), "shared segment 101 must remain GC-protected for s2")
	require.True(t, sm.IsBuildIDGCBlocked(10, 1001), "shared build 1001 must remain GC-protected for s2")
	require.True(t, sm.IsSegmentCompactionProtected(101))
	sm.SegmentProtectionMu.RLock()
	require.Equal(t, 1, sm.segmentGCRefCount[101])
	require.Equal(t, 1, sm.buildIDGCRefCount[1001])
	sm.SegmentProtectionMu.RUnlock()
}

func TestBatchSnapshotDeferredOutOfOrderRestartCountsOnce(t *testing.T) {
	ctx := t.Context()
	cat := &batchCheckpointCatalog{}
	jobs, err := NewBatchSnapshotMeta(ctx, cat)
	require.NoError(t, err)
	mt := meta.NewMetaWithCollections(
		&meta.CollectionInfo{ID: 10, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated, VChannelNames: []string{"p0_10v0"}},
		&meta.CollectionInfo{ID: 20, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated, VChannelNames: []string{"p1_20v0"}},
	)
	created := map[int64]int64{}
	var mu sync.Mutex
	coll20Saved := make(chan struct{}, 1)
	newFakeSnaps := func() *testBatchSnapshotService {
		return &testBatchSnapshotService{
			create: func(_ context.Context, _ int64, collID int64, _ string, _ []*msgpb.MsgPosition) (int64, error) {
				mu.Lock()
				id, ok := created[collID]
				if !ok {
					id = collID + 1000
					created[collID] = id
				}
				mu.Unlock()
				return id, nil
			},
		}
	}
	cps := &fakePChannelCheckpoints{
		cps: map[string]*streamingpb.WALCheckpoint{
			"p0": {RecoveryMagic: streamingpb.RecoveryMagicRecoveryStorageV2, TimeTick: 50},
			"p1": {RecoveryMagic: streamingpb.RecoveryMagicRecoveryStorageV2, TimeTick: 200},
		},
	}

	batchMgr1 := NewBatchSnapshotManager(ctx, jobs, mt, newFakeSnaps())
	batchMgr1.Checkpoints = cps
	job := &datapb.BatchSnapshotJob{
		JobId:            500,
		SnapshotName:     "daily",
		State:            batchPending,
		CchannelFreezeTs: 100,
		TotalCollections: 2,
		PchannelFences: []*datapb.BatchSnapshotPChannelFence{
			{Pchannel: "p0", TimeTick: 150},
			{Pchannel: "p1", TimeTick: 150},
		},
		DeadlineTime: uint64(time.Now().Add(30 * time.Second).UnixMilli()),
	}
	require.NoError(t, jobs.save(ctx, job, true))

	var origSave func(*batchCheckpointCatalog, context.Context, *datapb.BatchSnapshotJob) error
	saveHook := mockey.Mock((*batchCheckpointCatalog).SaveBatchSnapshotJob).Origin(&origSave).
		To(func(c *batchCheckpointCatalog, callCtx context.Context, saved *datapb.BatchSnapshotJob) error {
			err := origSave(c, callCtx, saved)
			if err == nil && saved.CursorCollectionId == 10 {
				select {
				case coll20Saved <- struct{}{}:
				default:
				}
			}
			return err
		}).Build()

	execDone := make(chan error, 1)
	go func() {
		execDone <- batchMgr1.execute(jobs.GetJob(500))
	}()
	// Wait until collection 20 completes out-of-order and cursor=10 is persisted,
	// then simulate coordinator shutdown/restart.
	<-coll20Saved
	saveHook.UnPatch()
	batchMgr1.Close()
	require.ErrorIs(t, <-execDone, context.Canceled)

	// Reload from durable catalog after restart: cursor=10, SucceededCollections=0
	// (collection 20 is ahead of cursor and must not be double-counted on replay).
	reloadedJobs, err := NewBatchSnapshotMeta(ctx, cat)
	require.NoError(t, err)
	mid := reloadedJobs.GetJob(500)
	require.EqualValues(t, 10, mid.CursorCollectionId)
	require.Zero(t, mid.SucceededCollections)
	require.EqualValues(t, 2, mid.TotalCollections)

	// Advance p0 past fence and complete job on the restarted manager.
	cps.set("p0", 160)
	batchMgr2 := NewBatchSnapshotManager(ctx, reloadedJobs, mt, newFakeSnaps())
	batchMgr2.Checkpoints = cps
	defer batchMgr2.Close()

	require.NoError(t, batchMgr2.execute(reloadedJobs.GetJob(500)))
	final := reloadedJobs.GetJob(500)
	require.Equal(t, batchCompleted, final.State)
	require.EqualValues(t, 2, final.SucceededCollections, "out-of-order collection 20 must not be double-counted after restart")
	require.EqualValues(t, 2, final.TotalCollections, "frozen TotalCollections must not inflate")
}

func TestBatchSnapshotTimeoutReconcilePartialAdoptionAndSaveFailurePreservesCounts(t *testing.T) {
	ctx := t.Context()
	cat := &batchCheckpointCatalog{}
	jobs, err := NewBatchSnapshotMeta(ctx, cat)
	require.NoError(t, err)
	mt := meta.NewMetaWithCollections(
		&meta.CollectionInfo{ID: 10, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated},
		&meta.CollectionInfo{ID: 20, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated},
	)

	var fail20 atomic.Bool
	fail20.Store(true)
	fakeSnaps := &fakeReconcilingBatchSnapshots{
		reconcile: func(_ context.Context, collID, _ int64) (bool, error) {
			if collID == 20 && fail20.Load() {
				return false, merr.ErrServiceUnavailable
			}
			return true, nil
		},
	}
	batchMgr := NewBatchSnapshotManager(ctx, jobs, mt, fakeSnaps)
	defer batchMgr.Close()

	job := &datapb.BatchSnapshotJob{
		JobId:            600,
		SnapshotName:     "daily",
		State:            batchExecuting,
		CchannelFreezeTs: 100,
		TotalCollections: 2,
		DeadlineTime:     uint64(time.Now().Add(-time.Second).UnixMilli()),
	}
	require.NoError(t, jobs.save(ctx, job, true))
	batchMgr.setPendingID(600, 10, 7001)
	batchMgr.setPendingAmbiguous(600, 10)
	batchMgr.setPendingID(600, 20, 7002)
	batchMgr.setPendingAmbiguous(600, 20)

	// Attempt 1: 10 adopts, 20 errors, AND checkpoint save fails.
	// Neither ID may be dropped before its count is durable.
	var failSave atomic.Bool
	failSave.Store(true)
	var origSave func(*batchCheckpointCatalog, context.Context, *datapb.BatchSnapshotJob) error
	savePatch := mockey.Mock((*batchCheckpointCatalog).SaveBatchSnapshotJob).Origin(&origSave).
		To(func(c *batchCheckpointCatalog, callCtx context.Context, saved *datapb.BatchSnapshotJob) error {
			if failSave.Load() {
				return merr.ErrServiceUnavailable
			}
			return origSave(c, callCtx, saved)
		}).Build()
	defer savePatch.UnPatch()

	require.ErrorIs(t, batchMgr.execute(jobs.GetJob(600)), merr.ErrServiceUnavailable)
	require.Len(t, batchMgr.listJobAmbiguousIDs(600), 1, "reconciled ID 10 clears from ambiguousIDs while 20 stays pending")
	require.Contains(t, batchMgr.listReconciledAdopted(600), int64(10))
	require.Zero(t, jobs.GetJob(600).SucceededCollections, "partial reconciliation must not mutate persisted SucceededCollections ahead of CursorCollectionId")

	// Attempt 2: both reconcile, but final terminal save still fails.
	fail20.Store(false)
	require.ErrorIs(t, batchMgr.execute(jobs.GetJob(600)), merr.ErrServiceUnavailable)
	require.Empty(t, batchMgr.listJobAmbiguousIDs(600))
	require.Len(t, batchMgr.listReconciledAdopted(600), 2, "adopted IDs stay tracked until terminal save commits")
	require.Zero(t, jobs.GetJob(600).SucceededCollections)

	// Attempt 3: catalog recovers; both adoptions persist cleanly with exact count 2.
	failSave.Store(false)
	require.NoError(t, batchMgr.execute(jobs.GetJob(600)))
	final := jobs.GetJob(600)
	require.Equal(t, batchFailed, final.State)
	require.EqualValues(t, 2, final.SucceededCollections)
	require.Empty(t, batchMgr.listJobAmbiguousIDs(600))
	require.Empty(t, batchMgr.listReconciledAdopted(600))
}

func TestBatchSnapshotReconcileSharesDeadlineAndRespectsClose(t *testing.T) {
	ctx := t.Context()
	jobs, err := NewBatchSnapshotMeta(ctx, &batchCheckpointCatalog{})
	require.NoError(t, err)
	mt := meta.NewMetaWithCollections(
		&meta.CollectionInfo{ID: 10, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated},
		&meta.CollectionInfo{ID: 20, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated},
	)

	started := make(chan struct{}, 1)
	var calls atomic.Int32
	fakeSnaps := &fakeReconcilingBatchSnapshots{
		reconcile: func(rctx context.Context, _, _ int64) (bool, error) {
			calls.Add(1)
			_, hasDeadline := rctx.Deadline()
			require.True(t, hasDeadline, "reconcile context must carry shared deadline")
			select {
			case started <- struct{}{}:
			default:
			}
			<-rctx.Done()
			return false, rctx.Err()
		},
	}
	batchMgr := NewBatchSnapshotManager(ctx, jobs, mt, fakeSnaps)
	job := &datapb.BatchSnapshotJob{
		JobId:            601,
		SnapshotName:     "daily",
		State:            batchExecuting,
		CchannelFreezeTs: 100,
		TotalCollections: 2,
		DeadlineTime:     uint64(time.Now().Add(-time.Second).UnixMilli()),
	}
	require.NoError(t, jobs.save(ctx, job, true))
	batchMgr.setPendingID(601, 10, 8001)
	batchMgr.setPendingAmbiguous(601, 10)
	batchMgr.setPendingID(601, 20, 8002)
	batchMgr.setPendingAmbiguous(601, 20)

	done := make(chan error, 1)
	go func() {
		done <- batchMgr.execute(jobs.GetJob(601))
	}()
	<-started
	closeStart := time.Now()
	batchMgr.Close()
	require.ErrorIs(t, <-done, context.Canceled)
	require.Less(t, time.Since(closeStart), time.Second, "Close must cancel reconciliation immediately")
	require.Equal(t, int32(1), calls.Load(), "loop must stop starting new reconciliations once canceled")
	require.Len(t, batchMgr.listJobAmbiguousIDs(601), 2)
}

func TestBatchSnapshotFencedAmbiguousIDAllocatesFreshIDWithoutGC(t *testing.T) {
	paramtable.Init()
	for _, tc := range []struct {
		name      string
		smallOpt  string
		injectErr func(cat *memSnapshotCatalog) (cleanup func())
	}{
		{
			name:     "object_storage_phase2_cas_timeout_fenced_to_deleting",
			smallOpt: "false",
			injectErr: func(cat *memSnapshotCatalog) func() {
				var failedOnce atomic.Bool
				cat.onSaveCAS = func(_ context.Context, _, updated *datapb.SnapshotInfo) error {
					if updated.GetState() == datapb.SnapshotState_SnapshotStateCommitted && !failedOnce.Swap(true) {
						return context.DeadlineExceeded
					}
					return nil
				}
				return func() { cat.onSaveCAS = nil }
			},
		},
		{
			name:     "metakv_save_timeout_fenced_with_deleting_tombstone",
			smallOpt: "true",
			injectErr: func(cat *memSnapshotCatalog) func() {
				cat.mu.Lock()
				cat.saveErrOnce = context.DeadlineExceeded
				cat.saveCommit = false
				cat.mu.Unlock()
				return func() {}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			oldOpt := Params.DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(tc.smallOpt)
			defer Params.DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldOpt)

			ctx := t.Context()
			var nextID atomic.Int64
			nextID.Store(5000)
			defer mockey.Mock((*restoreAllocatorTarget).AllocID).To(func(context.Context) (int64, error) {
				return nextID.Add(1), nil
			}).Build().UnPatch()
			defer mockey.Mock((*meta.MockHandler).GenSnapshot).To(func(_ context.Context, id int64, _ []*msgpb.MsgPosition) (*snapshotstorage.SnapshotData, error) {
				return &snapshotstorage.SnapshotData{
					SnapshotInfo: &datapb.SnapshotInfo{CollectionId: id},
					Collection:   &datapb.CollectionDescription{},
				}, nil
			}).Build().UnPatch()

			snapCat := newMemSnapshotCatalog()
			cleanup := tc.injectErr(snapCat)
			defer cleanup()

			smMeta := CreateTestSnapshotMetaLoaded(t)
			smMeta.catalog = snapCat
			realMgr := NewSnapshotManager(nil, smMeta, nil, &restoreAllocatorTarget{}, &meta.MockHandler{}, nil, nil, nil)

			jobCat := &batchCheckpointCatalog{}
			jobs, err := NewBatchSnapshotMeta(ctx, jobCat)
			require.NoError(t, err)
			smMeta.BatchJobs = jobs
			colls := meta.NewMetaWithCollections(
				&meta.CollectionInfo{ID: 10, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated},
			)
			batchMgr := NewBatchSnapshotManager(ctx, jobs, colls, realMgr)
			defer batchMgr.Close()

			job := &datapb.BatchSnapshotJob{
				JobId:            700,
				SnapshotName:     "daily",
				State:            batchPending,
				CchannelFreezeTs: 100,
				TotalCollections: 1,
				DeadlineTime:     uint64(time.Now().Add(time.Minute).UnixMilli()),
			}
			require.NoError(t, jobs.save(ctx, job, true))

			// Execute runs materialize without GC: attempt 0 hits ambiguous timeout on ID 5001,
			// attempt 1 reconciles and fences 5001 to DELETING, clears pending ID, allocates
			// fresh ID 5002, and succeeds cleanly without waiting for GC.
			require.NoError(t, batchMgr.execute(jobs.GetJob(700)))
			done := jobs.GetJob(700)
			require.Equal(t, batchCompleted, done.State)
			require.EqualValues(t, 1, done.SucceededCollections)

			got, err := smMeta.GetSnapshot(ctx, 10, "daily")
			require.NoError(t, err)
			require.Equal(t, int64(5002), got.GetId(), "must allocate fresh ID after fencing old ambiguous ID")

			// Verify old ID 5001 remains fenced as DELETING and rejects delayed commits.
			fenced, exists, err := snapCat.LoadSnapshot(ctx, 10, 5001)
			require.NoError(t, err)
			require.True(t, exists)
			require.Equal(t, datapb.SnapshotState_SnapshotStateDeleting, fenced.GetState())

			latePending := cloneSnapshotInfo(fenced)
			latePending.State = datapb.SnapshotState_SnapshotStatePending
			lateCommitted := cloneSnapshotInfo(fenced)
			lateCommitted.State = datapb.SnapshotState_SnapshotStateCommitted
			lateCommitted.Name = "daily"
			casErr := snapCat.SaveSnapshotCAS(ctx, latePending, lateCommitted)
			require.True(t, errors.Is(casErr, predicates.ErrNotMet), "late CAS commit must be fenced: %v", casErr)
			payloadErr := snapCat.SaveSnapshotWithPayload(ctx, lateCommitted, []byte("late"))
			require.True(t, errors.Is(payloadErr, predicates.ErrNotMet), "late KeyNotExist commit must be fenced: %v", payloadErr)
		})
	}
}

func TestBatchSnapshotRestartAcrossDeadlineAndSaveFailureCountsCommittedOnce(t *testing.T) {
	ctx := t.Context()
	snapCat := newMemSnapshotCatalog()
	smMeta := CreateTestSnapshotMetaLoaded(t)
	smMeta.catalog = snapCat
	realMgr := NewSnapshotManager(nil, smMeta, nil, &restoreAllocatorTarget{}, &meta.MockHandler{}, nil, nil, nil)

	// Collection 20 already committed out of order under the job's reserved name "daily"
	// while collection 10 remained deferred behind CursorCollectionId=10 (persisted count=0).
	require.NoError(t, smMeta.SaveSnapshot(ctx, newTestSmallSnapshotData(20, 8100, "daily")))

	jobCat := &batchCheckpointCatalog{}
	jobs, err := NewBatchSnapshotMeta(ctx, jobCat)
	require.NoError(t, err)
	smMeta.BatchJobs = jobs
	mt := meta.NewMetaWithCollections(
		&meta.CollectionInfo{ID: 10, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated},
		&meta.CollectionInfo{ID: 20, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated},
	)

	// Simulate DataCoord restart AFTER DeadlineTime: in-memory outOfOrderDone and
	// ambiguousIDs are empty, CursorCollectionId=10, SucceededCollections=0.
	job := &datapb.BatchSnapshotJob{
		JobId:                701,
		SnapshotName:         "daily",
		State:                batchExecuting,
		CchannelFreezeTs:     100,
		CursorCollectionId:   10,
		TotalCollections:     2,
		SucceededCollections: 0,
		DeadlineTime:         uint64(time.Now().Add(-time.Second).UnixMilli()),
	}
	require.NoError(t, jobs.save(ctx, job, true))

	batchMgr := NewBatchSnapshotManager(ctx, jobs, mt, realMgr)
	defer batchMgr.Close()

	// First terminal save fails transiently; retry must still report exact count 1 (never 0 or 2).
	var failOnce atomic.Bool
	failOnce.Store(true)
	var origSave func(*batchCheckpointCatalog, context.Context, *datapb.BatchSnapshotJob) error
	savePatch := mockey.Mock((*batchCheckpointCatalog).SaveBatchSnapshotJob).Origin(&origSave).
		To(func(c *batchCheckpointCatalog, callCtx context.Context, saved *datapb.BatchSnapshotJob) error {
			if failOnce.Swap(false) {
				return merr.ErrServiceUnavailable
			}
			return origSave(c, callCtx, saved)
		}).Build()
	defer savePatch.UnPatch()

	require.ErrorIs(t, batchMgr.execute(jobs.GetJob(701)), merr.ErrServiceUnavailable)
	require.Zero(t, jobs.GetJob(701).SucceededCollections, "failed terminal save must not mutate persisted job")

	require.NoError(t, batchMgr.execute(jobs.GetJob(701)))
	final := jobs.GetJob(701)
	require.Equal(t, batchFailed, final.State)
	require.EqualValues(t, 1, final.SucceededCollections, "restart across deadline and terminal save retry must count committed out-of-order snapshot exactly once")
}

func TestReconcileRepeatedAdoptionPreservesConcurrentPinAndBlocksDrop(t *testing.T) {
	paramtable.Init()
	oldOpt := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("false")
	defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldOpt)

	ctx := t.Context()
	snapCat := newMemSnapshotCatalog()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	smMeta, err := NewSnapshotMeta(ctx, snapCat, cm)
	require.NoError(t, err)
	defer smMeta.Close()

	// Persist an object-storage snapshot and verify it is adopted into memory.
	snapData := newTestSmallSnapshotData(10, 5101, "daily")
	require.NoError(t, smMeta.SaveSnapshot(ctx, snapData))

	// Simulate repeated ReconcileCommittedSnapshot (e.g. after a terminal batch
	// job save failure): LoadSnapshot reads the unpinned catalog entry, then
	// a concurrent PinSnapshot completes before ReadSnapshot returns.
	var origRead func(*snapshotstorage.SnapshotReader, context.Context, string, bool) (*snapshotstorage.SnapshotData, error)
	var pinnedOnce atomic.Bool
	var pinID int64
	readPatch := mockey.Mock((*snapshotstorage.SnapshotReader).ReadSnapshot).Origin(&origRead).
		To(func(r *snapshotstorage.SnapshotReader, callCtx context.Context, loc string, includeSegments bool) (*snapshotstorage.SnapshotData, error) {
			if pinnedOnce.CompareAndSwap(false, true) {
				var pinErr error
				pinID, _, pinErr = smMeta.PinSnapshot(ctx, 10, "daily", 3600)
				require.NoError(t, pinErr)
			}
			return origRead(r, callCtx, loc, includeSegments)
		}).Build()
	defer readPatch.UnPatch()

	adopted, err := smMeta.ReconcileCommittedSnapshot(ctx, 10, 5101)
	require.NoError(t, err)
	require.True(t, adopted)
	require.NotZero(t, pinID)

	// Repeated adoption must preserve the live pinned SnapshotInfo so DropSnapshot
	// defers deletion (retaining catalog record, pin, and S3 metadata) instead of
	// deleting an unpinned snapshot immediately.
	live, err := smMeta.GetSnapshot(ctx, 10, "daily")
	require.NoError(t, err)
	require.Contains(t, live.GetPinIds(), pinID)
	require.NoError(t, smMeta.DropSnapshot(ctx, 10, "daily"))

	persisted, exists, err := snapCat.LoadSnapshot(ctx, 10, 5101)
	require.NoError(t, err)
	require.True(t, exists, "pinned snapshot must stay in catalog until unpinned")
	require.Equal(t, datapb.SnapshotState_SnapshotStateDeleting, persisted.GetState())
	require.Contains(t, persisted.GetPinIds(), pinID)
	s3Exists, err := cm.Exist(ctx, persisted.GetS3Location())
	require.NoError(t, err)
	require.True(t, s3Exists, "pinned snapshot S3 metadata must not be deleted while pinned")
}

func TestBatchSnapshotRestartAfterPartialReconcileCountsExactCommitted(t *testing.T) {
	ctx := t.Context()
	snapCat := newMemSnapshotCatalog()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	smMeta, err := NewSnapshotMeta(ctx, snapCat, cm)
	require.NoError(t, err)
	defer smMeta.Close()

	// Both collections 10 and 20 already committed durably in catalog under "daily".
	require.NoError(t, smMeta.SaveSnapshot(ctx, newTestSmallSnapshotData(10, 8201, "daily")))
	require.NoError(t, smMeta.SaveSnapshot(ctx, newTestSmallSnapshotData(20, 8202, "daily")))

	jobCat := &batchCheckpointCatalog{}
	jobs, err := NewBatchSnapshotMeta(ctx, jobCat)
	require.NoError(t, err)
	smMeta.BatchJobs = jobs
	mt := meta.NewMetaWithCollections(
		&meta.CollectionInfo{ID: 10, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated},
		&meta.CollectionInfo{ID: 20, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated},
	)
	realMgr := NewSnapshotManager(nil, smMeta, nil, &restoreAllocatorTarget{}, &meta.MockHandler{}, nil, nil, nil)
	batchMgr := NewBatchSnapshotManager(ctx, jobs, mt, realMgr)
	defer batchMgr.Close()

	job := &datapb.BatchSnapshotJob{
		JobId:                702,
		SnapshotName:         "daily",
		State:                batchExecuting,
		CchannelFreezeTs:     100,
		CursorCollectionId:   10,
		TotalCollections:     2,
		SucceededCollections: 0,
		DeadlineTime:         uint64(time.Now().Add(-time.Second).UnixMilli()),
	}
	require.NoError(t, jobs.save(ctx, job, true))
	batchMgr.setPendingID(702, 10, 8201)
	batchMgr.setPendingAmbiguous(702, 10)
	batchMgr.setPendingID(702, 20, 8202)
	batchMgr.setPendingAmbiguous(702, 20)

	// Attempt 1: collection 10 reconciles cleanly, collection 20 hits catalog read failure.
	var origLoad func(*memSnapshotCatalog, context.Context, int64, int64) (*datapb.SnapshotInfo, bool, error)
	failLoad20 := mockey.Mock((*memSnapshotCatalog).LoadSnapshot).Origin(&origLoad).
		To(func(c *memSnapshotCatalog, callCtx context.Context, collID, snapID int64) (*datapb.SnapshotInfo, bool, error) {
			if collID == 20 {
				return nil, false, merr.ErrServiceUnavailable
			}
			return origLoad(c, callCtx, collID, snapID)
		}).Build()
	require.ErrorIs(t, batchMgr.execute(jobs.GetJob(702)), merr.ErrServiceUnavailable)
	failLoad20.UnPatch()
	require.Zero(t, jobs.GetJob(702).SucceededCollections, "persisted SucceededCollections must remain 0 until cursor advances or terminal save")

	// Simulate DataCoord restart: reload SnapshotMeta and BatchSnapshotMeta from catalogs.
	restartedMeta, err := NewSnapshotMeta(ctx, snapCat, cm)
	require.NoError(t, err)
	defer restartedMeta.Close()
	restartedJobs, err := NewBatchSnapshotMeta(ctx, jobCat)
	require.NoError(t, err)
	restartedMeta.BatchJobs = restartedJobs
	restartedMgr := NewSnapshotManager(nil, restartedMeta, nil, &restoreAllocatorTarget{}, &meta.MockHandler{}, nil, nil, nil)
	restartedBatch := NewBatchSnapshotManager(ctx, restartedJobs, mt, restartedMgr)
	defer restartedBatch.Close()

	require.NoError(t, restartedBatch.execute(restartedJobs.GetJob(702)))
	final := restartedJobs.GetJob(702)
	require.Equal(t, batchFailed, final.State)
	require.EqualValues(t, 2, final.SucceededCollections, "restart after partial reconcile must count exact 2 committed snapshots, never > TotalCollections")
	require.EqualValues(t, 2, final.TotalCollections)
}

func TestBatchSnapshotTimeoutAdoptsCommittedObjectSnapshotWithUnreadableS3Metadata(t *testing.T) {
	paramtable.Init()
	oldOpt := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("false")
	defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldOpt)

	ctx := t.Context()
	snapCat := newMemSnapshotCatalog()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	smMeta, err := NewSnapshotMeta(ctx, snapCat, cm)
	require.NoError(t, err)
	defer smMeta.Close()

	// Seed a committed object-storage snapshot in catalog whose S3 metadata file
	// is missing / persistently unreadable (simulating Phase-2 commit with timeout
	// followed by persistent S3 read error).
	committedInfo := &datapb.SnapshotInfo{
		Id:                   8301,
		CollectionId:         10,
		Name:                 "daily",
		State:                datapb.SnapshotState_SnapshotStateCommitted,
		StorageMode:          datapb.SnapshotStorageMode_SnapshotStorageModeObjectStorage,
		S3Location:           "/nonexistent/snapshots/10/metadata/8301.json",
		CompactionExpireTime: uint64(time.Now().Add(time.Hour).Unix()),
	}
	require.NoError(t, snapCat.SaveSnapshot(ctx, committedInfo))

	jobCat := &batchCheckpointCatalog{}
	jobs, err := NewBatchSnapshotMeta(ctx, jobCat)
	require.NoError(t, err)
	smMeta.BatchJobs = jobs
	mt := meta.NewMetaWithCollections(
		&meta.CollectionInfo{ID: 10, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated},
		&meta.CollectionInfo{ID: 20, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated},
	)
	realMgr := NewSnapshotManager(nil, smMeta, nil, &restoreAllocatorTarget{}, &meta.MockHandler{}, nil, nil, nil)
	batchMgr := NewBatchSnapshotManager(ctx, jobs, mt, realMgr)
	defer batchMgr.Close()

	job := &datapb.BatchSnapshotJob{
		JobId:              703,
		SnapshotName:       "daily",
		State:              batchExecuting,
		CchannelFreezeTs:   100,
		CursorCollectionId: 10,
		TotalCollections:   2,
		DeadlineTime:       uint64(time.Now().Add(-time.Second).UnixMilli()),
	}
	require.NoError(t, jobs.save(ctx, job, true))
	batchMgr.setPendingID(703, 10, 8301)
	batchMgr.setPendingAmbiguous(703, 10)

	// Job must terminate cleanly instead of stalling concurrency slot & cluster barrier forever.
	require.NoError(t, batchMgr.execute(jobs.GetJob(703)))
	final := jobs.GetJob(703)
	require.Equal(t, batchFailed, final.State)
	require.EqualValues(t, 1, final.SucceededCollections)
	require.Zero(t, jobs.ActiveCount(), "terminal job must release concurrency slot")
	require.False(t, smMeta.IsCollectionCompactionBlocked(20), "unrelated collection 20 must no longer be blocked by finished batch job")

	// Collection 10 must retain fail-closed collection-level GC & compaction protection
	// via unloaded RefIndex until refIndexLoaderLoop succeeds.
	got, err := smMeta.GetSnapshot(ctx, 10, "daily")
	require.NoError(t, err)
	require.Equal(t, int64(8301), got.GetId())
	refIdx, ok := smMeta.SnapshotID2RefIndex.Get(8301)
	require.True(t, ok)
	require.False(t, refIdx.IsLoaded())
	require.True(t, smMeta.IsSegmentGCBlocked(10, 999999))
	require.True(t, smMeta.IsCollectionCompactionBlocked(10))
}

func TestBatchSnapshotReconcileAndCloseInterruptRealLockContention(t *testing.T) {
	ctx := t.Context()
	snapCat := newMemSnapshotCatalog()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	smMeta, err := NewSnapshotMeta(ctx, snapCat, cm)
	require.NoError(t, err)
	defer smMeta.Close()

	realMgr := NewSnapshotManager(nil, smMeta, nil, &restoreAllocatorTarget{}, &meta.MockHandler{}, nil, nil, nil)

	// Subcase 1: createSnapshotLocks contended by another operation on same collectionID.
	realMgr.createSnapshotLocks.Lock(10)
	shortCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	start := time.Now()
	_, err = realMgr.ReconcileCommittedSnapshot(shortCtx, 10, 8401)
	cancel()
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, time.Since(start), time.Second, "createSnapshotLocks wait must respect ctx deadline")

	// Also verify BatchSnapshotManager.Close() interrupts real lock contention promptly.
	jobCat := &batchCheckpointCatalog{}
	jobs, err := NewBatchSnapshotMeta(ctx, jobCat)
	require.NoError(t, err)
	mt := meta.NewMetaWithCollections(&meta.CollectionInfo{ID: 10, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated})
	batchMgr := NewBatchSnapshotManager(ctx, jobs, mt, realMgr)
	job := &datapb.BatchSnapshotJob{
		JobId:            704,
		SnapshotName:     "daily",
		State:            batchExecuting,
		CchannelFreezeTs: 100,
		TotalCollections: 1,
		DeadlineTime:     uint64(time.Now().Add(-time.Second).UnixMilli()),
	}
	require.NoError(t, jobs.save(ctx, job, true))
	batchMgr.setPendingID(704, 10, 8401)
	batchMgr.setPendingAmbiguous(704, 10)

	execDone := make(chan error, 1)
	go func() {
		execDone <- batchMgr.execute(jobs.GetJob(704))
	}()
	time.Sleep(30 * time.Millisecond)
	closeStart := time.Now()
	batchMgr.Close()
	require.ErrorIs(t, <-execDone, context.Canceled)
	require.Less(t, time.Since(closeStart), time.Second, "Close must interrupt createSnapshotLocks wait")
	realMgr.createSnapshotLocks.Unlock(10)

	// Subcase 2: store.opLocks contended on same snapshotID respects ctx cancellation.
	smMeta.getStore().opLocks.Lock(8402)
	shortCtx2, cancel2 := context.WithTimeout(ctx, 50*time.Millisecond)
	start2 := time.Now()
	_, err = realMgr.ReconcileCommittedSnapshot(shortCtx2, 10, 8402)
	cancel2()
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, time.Since(start2), time.Second, "opLocks wait must respect ctx deadline")
	smMeta.getStore().opLocks.Unlock(8402)

	// Lock must be cleanly acquirable after contention ends (no leaked lock state).
	adopted, err := realMgr.ReconcileCommittedSnapshot(ctx, 10, 8402)
	require.NoError(t, err)
	require.False(t, adopted)
}

func TestBatchSnapshotOutOfOrderFailureThenRestartSuccessClearsReason(t *testing.T) {
	ctx := t.Context()
	jobCat := &batchCheckpointCatalog{}
	jobs, err := NewBatchSnapshotMeta(ctx, jobCat)
	require.NoError(t, err)
	mt := meta.NewMetaWithCollections(
		&meta.CollectionInfo{ID: 5, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated, VChannelNames: []string{"p1_5v0"}},
		&meta.CollectionInfo{ID: 10, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated, VChannelNames: []string{"p0_10v0"}},
		&meta.CollectionInfo{ID: 20, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated, VChannelNames: []string{"p1_20v0"}},
	)

	job := &datapb.BatchSnapshotJob{
		JobId:            705,
		SnapshotName:     "daily",
		State:            batchPending,
		CchannelFreezeTs: 100,
		TotalCollections: 3,
		PchannelFences: []*datapb.BatchSnapshotPChannelFence{
			{Pchannel: "p0", TimeTick: 150},
			{Pchannel: "p1", TimeTick: 150},
		},
		DeadlineTime: uint64(time.Now().Add(10 * time.Second).UnixMilli()),
	}
	require.NoError(t, jobs.save(ctx, job, true))

	// Run 1: p0 (coll 10) stays lagging, p1 (colls 5 & 20) is ready.
	// Coll 5 succeeds (cursor advances to 10), coll 20 fails out-of-order,
	// then manager shuts down before coll 10 becomes ready.
	cps := &fakePChannelCheckpoints{
		cps: map[string]*streamingpb.WALCheckpoint{
			"p0": {RecoveryMagic: streamingpb.RecoveryMagicRecoveryStorageV2, TimeTick: 50},
			"p1": {RecoveryMagic: streamingpb.RecoveryMagicRecoveryStorageV2, TimeTick: 200},
		},
	}
	var batchMgr1 *BatchSnapshotManager
	snaps1 := &testBatchSnapshotService{
		create: func(_ context.Context, _ int64, collID int64, _ string, _ []*msgpb.MsgPosition) (int64, error) {
			if collID == 20 {
				return 0, merr.WrapErrParameterInvalidMsg("transient schema mismatch on 20")
			}
			return collID + 1000, nil
		},
	}
	batchMgr1 = NewBatchSnapshotManager(ctx, jobs, mt, snaps1)
	batchMgr1.Checkpoints = cps
	go func() {
		require.Eventually(t, func() bool {
			cur := jobs.GetJob(705)
			return cur != nil && cur.CursorCollectionId == 10
		}, 5*time.Second, 20*time.Millisecond)
		batchMgr1.Close()
	}()
	require.ErrorIs(t, batchMgr1.execute(jobs.GetJob(705)), context.Canceled)

	checkpointed := jobs.GetJob(705)
	require.EqualValues(t, 10, checkpointed.CursorCollectionId)
	require.EqualValues(t, 1, checkpointed.SucceededCollections)
	require.Zero(t, checkpointed.FailedCollections)
	require.Empty(t, checkpointed.Reason, "out-of-order failure ahead of cursor must not leak into persisted Reason")

	// Run 2 (after restart): p0 catches up, colls 10 & 20 both succeed.
	// Also verify Completed clears any pre-existing stale Reason.
	cps.set("p0", 200)
	restartedJobs, err := NewBatchSnapshotMeta(ctx, jobCat)
	require.NoError(t, err)
	snaps2 := &testBatchSnapshotService{
		create: func(_ context.Context, _ int64, collID int64, _ string, _ []*msgpb.MsgPosition) (int64, error) {
			return collID + 2000, nil
		},
	}
	batchMgr2 := NewBatchSnapshotManager(ctx, restartedJobs, mt, snaps2)
	batchMgr2.Checkpoints = cps
	defer batchMgr2.Close()

	require.NoError(t, batchMgr2.execute(restartedJobs.GetJob(705)))
	final := restartedJobs.GetJob(705)
	require.Equal(t, batchCompleted, final.State)
	require.EqualValues(t, 3, final.SucceededCollections)
	require.Zero(t, final.FailedCollections)
	require.Empty(t, final.Reason, "completed batch job must carry empty Reason")
}

func TestBatchSnapshotTimeoutTerminalSaveFailurePreservesOutOfOrderFailedAndSkipped(t *testing.T) {
	ctx := t.Context()
	jobCat := &batchCheckpointCatalog{}
	jobs, err := NewBatchSnapshotMeta(ctx, jobCat)
	require.NoError(t, err)
	mt := meta.NewMetaWithCollections(
		&meta.CollectionInfo{ID: 10, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated, VChannelNames: []string{"p0_10v0"}},
		&meta.CollectionInfo{ID: 20, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated, VChannelNames: []string{"p1_20v0"}},
		&meta.CollectionInfo{ID: 25, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated, VChannelNames: []string{"p1_25v0"}},
		&meta.CollectionInfo{ID: 30, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated, VChannelNames: []string{"p1_30v0"}},
	)

	// p0 (coll 10) stays lagging so CursorCollectionId cannot advance past 10.
	// On p1: coll 20 fails permanently, coll 25 is skipped (ErrCollectionNotFound),
	// and coll 30 blocks until the job deadline cancels it (must NOT be counted as
	// failed or skipped).
	cps := &fakePChannelCheckpoints{
		cps: map[string]*streamingpb.WALCheckpoint{
			"p0": {RecoveryMagic: streamingpb.RecoveryMagicRecoveryStorageV2, TimeTick: 50},
			"p1": {RecoveryMagic: streamingpb.RecoveryMagicRecoveryStorageV2, TimeTick: 200},
		},
	}
	var coll20Ran, coll25Ran, coll30Started atomic.Bool
	snaps := &testBatchSnapshotService{
		create: func(callCtx context.Context, _ int64, collID int64, _ string, _ []*msgpb.MsgPosition) (int64, error) {
			switch collID {
			case 20:
				coll20Ran.Store(true)
				return 0, merr.WrapErrParameterInvalidMsg("permanent error on 20")
			case 25:
				coll25Ran.Store(true)
				return 0, merr.WrapErrCollectionNotFound(25)
			case 30:
				coll30Started.Store(true)
				<-callCtx.Done()
				return 0, callCtx.Err()
			default:
				return collID + 1000, nil
			}
		},
	}
	batchMgr := NewBatchSnapshotManager(ctx, jobs, mt, snaps)
	batchMgr.Checkpoints = cps
	defer batchMgr.Close()

	// Deadline must exceed batchFenceInitialGrace (2s) so chunk [20, 25, 30] runs
	// on ready p1 while p0 remains lagging, with coll 30 blocked until deadline.
	job := &datapb.BatchSnapshotJob{
		JobId:            706,
		SnapshotName:     "daily",
		State:            batchExecuting,
		CchannelFreezeTs: 100,
		TotalCollections: 4,
		PchannelFences: []*datapb.BatchSnapshotPChannelFence{
			{Pchannel: "p0", TimeTick: 150},
			{Pchannel: "p1", TimeTick: 150},
		},
		DeadlineTime: uint64(time.Now().Add(2600 * time.Millisecond).UnixMilli()),
	}
	require.NoError(t, jobs.save(ctx, job, true))

	// Fail the first terminal save transiently; retry must preserve the exact
	// out-of-order Failed=1 and Skipped=1 counts without counting timeout-canceled coll 30.
	var failOnce atomic.Bool
	failOnce.Store(true)
	var origSave func(*batchCheckpointCatalog, context.Context, *datapb.BatchSnapshotJob) error
	savePatch := mockey.Mock((*batchCheckpointCatalog).SaveBatchSnapshotJob).Origin(&origSave).
		To(func(c *batchCheckpointCatalog, callCtx context.Context, saved *datapb.BatchSnapshotJob) error {
			if saved.State == batchFailed && failOnce.Swap(false) {
				return merr.ErrServiceUnavailable
			}
			return origSave(c, callCtx, saved)
		}).Build()
	defer savePatch.UnPatch()

	require.ErrorIs(t, batchMgr.execute(jobs.GetJob(706)), merr.ErrServiceUnavailable)
	require.True(t, coll20Ran.Load() && coll25Ran.Load() && coll30Started.Load(), "chunk on ready p1 must run before deadline")
	require.Equal(t, batchExecuting, jobs.GetJob(706).State)
	require.Zero(t, jobs.GetJob(706).FailedCollections)
	require.Zero(t, jobs.GetJob(706).SkippedCollections)

	// Retry after deadline must flush the preserved pending terminal job idempotently.
	require.NoError(t, batchMgr.execute(jobs.GetJob(706)))
	final := jobs.GetJob(706)
	require.Equal(t, batchFailed, final.State)
	require.EqualValues(t, 0, final.SucceededCollections)
	require.EqualValues(t, 1, final.FailedCollections, "retry after failed terminal save must preserve out-of-order FailedCollections")
	require.EqualValues(t, 1, final.SkippedCollections, "retry after failed terminal save must preserve out-of-order SkippedCollections")
	require.Contains(t, final.Reason, context.DeadlineExceeded.Error())
}

func TestBatchSnapshotTimeoutAdoptsCommittedMetaKVSnapshotWithUnreadablePayload(t *testing.T) {
	paramtable.Init()
	oldOpt := paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue("true")
	defer paramtable.Get().DataCoordCfg.SnapshotEnableSmallSnapshotOptimize.SwapTempValue(oldOpt)

	for _, tc := range []struct {
		name    string
		corrupt bool
	}{
		{name: "missing_payload", corrupt: false},
		{name: "corrupt_payload", corrupt: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			snapCat := newMemSnapshotCatalog()
			cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
			smMeta, err := NewSnapshotMeta(ctx, snapCat, cm)
			require.NoError(t, err)
			defer smMeta.Close()

			const payloadBytes = int64(256)
			committedInfo := &datapb.SnapshotInfo{
				Id:                   8351,
				CollectionId:         10,
				Name:                 "daily",
				State:                datapb.SnapshotState_SnapshotStateCommitted,
				StorageMode:          datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV,
				MetakvPayloadBytes:   payloadBytes,
				CompactionExpireTime: uint64(time.Now().Add(time.Hour).Unix()),
			}
			require.NoError(t, snapCat.SaveSnapshot(ctx, committedInfo))
			if tc.corrupt {
				snapCat.mu.Lock()
				snapCat.payloads[memKey(10, 8351)] = []byte("corrupt-proto-bytes")
				snapCat.mu.Unlock()
			}

			jobCat := &batchCheckpointCatalog{}
			jobs, err := NewBatchSnapshotMeta(ctx, jobCat)
			require.NoError(t, err)
			smMeta.BatchJobs = jobs
			mt := meta.NewMetaWithCollections(
				&meta.CollectionInfo{ID: 10, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated},
				&meta.CollectionInfo{ID: 20, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated},
			)
			realMgr := NewSnapshotManager(nil, smMeta, nil, &restoreAllocatorTarget{}, &meta.MockHandler{}, nil, nil, nil)
			batchMgr := NewBatchSnapshotManager(ctx, jobs, mt, realMgr)
			defer batchMgr.Close()

			job := &datapb.BatchSnapshotJob{
				JobId:              707,
				SnapshotName:       "daily",
				State:              batchExecuting,
				CchannelFreezeTs:   100,
				CursorCollectionId: 10,
				TotalCollections:   2,
				DeadlineTime:       uint64(time.Now().Add(-time.Second).UnixMilli()),
			}
			require.NoError(t, jobs.save(ctx, job, true))
			batchMgr.setPendingID(707, 10, 8351)
			batchMgr.setPendingAmbiguous(707, 10)

			// Batch job must terminate cleanly, release its concurrency slot,
			// unlock unrelated collection 20, preserve MetaKV budget, and keep
			// fail-closed collection-level GC & compaction protection on coll 10.
			require.NoError(t, batchMgr.execute(jobs.GetJob(707)))
			final := jobs.GetJob(707)
			require.Equal(t, batchFailed, final.State)
			require.EqualValues(t, 1, final.SucceededCollections)
			require.Zero(t, jobs.ActiveCount(), "terminal job must release concurrency slot")
			require.False(t, smMeta.IsCollectionCompactionBlocked(20), "unrelated collection 20 must be unlocked")

			got, err := smMeta.GetSnapshot(ctx, 10, "daily")
			require.NoError(t, err)
			require.Equal(t, int64(8351), got.GetId())
			refIdx, ok := smMeta.SnapshotID2RefIndex.Get(8351)
			require.True(t, ok)
			require.False(t, refIdx.IsLoaded())
			require.Equal(t, payloadBytes, smMeta.getStore().used, "MetaKV budget must stay charged for committed snapshot")
			require.True(t, smMeta.IsSegmentGCBlocked(10, 999999))
			require.True(t, smMeta.IsCollectionCompactionBlocked(10))
		})
	}
}

func TestBatchSnapshotSkipsKVPKIndexCollection(t *testing.T) {
	for _, tc := range []struct {
		name        string
		collections []*meta.CollectionInfo
		wantSucc    int64
		wantSkip    int64
	}{
		{
			name: "mixed_regular_and_kv_pk_index",
			collections: []*meta.CollectionInfo{
				{ID: 10, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated, VChannelNames: []string{"p0_10v0"}},
				{ID: 20, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated, VChannelNames: []string{"p0_20v0"}},
			},
			wantSucc: 1,
			wantSkip: 1,
		},
		{
			name: "only_kv_pk_index_collection",
			collections: []*meta.CollectionInfo{
				{ID: 20, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated, VChannelNames: []string{"p0_20v0"}},
			},
			wantSucc: 0,
			wantSkip: 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			jobCat := &batchCheckpointCatalog{}
			jobs, err := NewBatchSnapshotMeta(ctx, jobCat)
			require.NoError(t, err)
			mt := meta.NewMetaWithCollections(tc.collections...)
			var kvAttempts atomic.Int32
			snaps := &testBatchSnapshotService{
				create: func(_ context.Context, _ int64, collID int64, _ string, _ []*msgpb.MsgPosition) (int64, error) {
					if collID == 20 {
						kvAttempts.Add(1)
						return 0, index.ErrPKIndexRejects("snapshot", collID)
					}
					return collID + 1000, nil
				},
			}
			batchMgr := NewBatchSnapshotManager(ctx, jobs, mt, snaps)
			defer batchMgr.Close()

			job := &datapb.BatchSnapshotJob{
				JobId:            708,
				SnapshotName:     "daily-kv",
				State:            batchExecuting,
				CchannelFreezeTs: 100,
				TotalCollections: int64(len(tc.collections)),
				PchannelFences: []*datapb.BatchSnapshotPChannelFence{
					{Pchannel: "p0", TimeTick: 150},
				},
				DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli()),
			}
			require.NoError(t, jobs.save(ctx, job, true))

			require.NoError(t, batchMgr.execute(jobs.GetJob(708)))
			final := jobs.GetJob(708)
			require.Equal(t, batchCompleted, final.State)
			require.EqualValues(t, 100, final.Progress)
			require.EqualValues(t, tc.wantSucc, final.SucceededCollections)
			require.EqualValues(t, tc.wantSkip, final.SkippedCollections)
			require.Zero(t, final.FailedCollections)
			require.Empty(t, final.Reason)
			require.EqualValues(t, 1, kvAttempts.Load(), "KV PK index rejection is permanent and must not waste retries")
		})
	}
}

func TestBatchSnapshotIntermediateSaveFailureAndAmbiguousPreserveOutcomes(t *testing.T) {
	t.Run("intermediate_checkpoint_save_failure_then_timeout", func(t *testing.T) {
		ctx := t.Context()
		jobCat := &batchCheckpointCatalog{}
		jobs, err := NewBatchSnapshotMeta(ctx, jobCat)
		require.NoError(t, err)
		mt := meta.NewMetaWithCollections(
			&meta.CollectionInfo{ID: 10, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated, VChannelNames: []string{"p0_10v0"}},
			&meta.CollectionInfo{ID: 20, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated, VChannelNames: []string{"p0_20v0"}},
			&meta.CollectionInfo{ID: 30, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated, VChannelNames: []string{"p0_30v0"}},
		)
		committed := &fakeReconcilingBatchSnapshots{
			testBatchSnapshotService: testBatchSnapshotService{
				create: func(_ context.Context, _ int64, collID int64, _ string, _ []*msgpb.MsgPosition) (int64, error) {
					switch collID {
					case 10:
						return 0, merr.WrapErrDataIntegrityMsg("coll 10 invalidated")
					case 20:
						return 0, merr.WrapErrCollectionNotFound(20)
					default:
						return collID + 1000, nil
					}
				},
			},
			byName: map[string][]int64{"daily-inter": {30}},
		}
		batchMgr := NewBatchSnapshotManager(ctx, jobs, mt, committed)
		defer batchMgr.Close()

		job := &datapb.BatchSnapshotJob{
			JobId:            709,
			SnapshotName:     "daily-inter",
			State:            batchExecuting,
			CchannelFreezeTs: 100,
			TotalCollections: 3,
			PchannelFences:   []*datapb.BatchSnapshotPChannelFence{{Pchannel: "p0", TimeTick: 150}},
			DeadlineTime:     uint64(time.Now().Add(time.Minute).UnixMilli()),
		}
		require.NoError(t, jobs.save(ctx, job, true))

		var failCheckpointOnce atomic.Bool
		failCheckpointOnce.Store(true)
		var origSave func(*batchCheckpointCatalog, context.Context, *datapb.BatchSnapshotJob) error
		savePatch := mockey.Mock((*batchCheckpointCatalog).SaveBatchSnapshotJob).Origin(&origSave).
			To(func(c *batchCheckpointCatalog, callCtx context.Context, saved *datapb.BatchSnapshotJob) error {
				if saved.State == batchExecuting && saved.CursorCollectionId > 0 && failCheckpointOnce.Swap(false) {
					return merr.ErrServiceUnavailable
				}
				return origSave(c, callCtx, saved)
			}).Build()
		defer savePatch.UnPatch()

		require.ErrorIs(t, batchMgr.execute(jobs.GetJob(709)), merr.ErrServiceUnavailable)
		require.Zero(t, jobs.GetJob(709).CursorCollectionId)

		// Expire deadline before retry: timeout path must preserve Failed=1, Skipped=1, Succeeded=1 and Reason.
		expired := jobs.GetJob(709)
		expired.DeadlineTime = uint64(time.Now().Add(-time.Second).UnixMilli())
		require.NoError(t, jobs.save(ctx, expired, false))

		require.NoError(t, batchMgr.execute(jobs.GetJob(709)))
		final := jobs.GetJob(709)
		require.Equal(t, batchFailed, final.State)
		require.EqualValues(t, 1, final.SucceededCollections)
		require.EqualValues(t, 1, final.SkippedCollections)
		require.EqualValues(t, 1, final.FailedCollections)
		require.Contains(t, final.Reason, "coll 10 invalidated")
	})

	t.Run("ambiguous_early_return_preserves_confirmed_outcomes_on_timeout", func(t *testing.T) {
		ctx := t.Context()
		jobCat := &batchCheckpointCatalog{}
		jobs, err := NewBatchSnapshotMeta(ctx, jobCat)
		require.NoError(t, err)
		mt := meta.NewMetaWithCollections(
			&meta.CollectionInfo{ID: 10, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated, VChannelNames: []string{"p0_10v0"}},
			&meta.CollectionInfo{ID: 20, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated, VChannelNames: []string{"p0_20v0"}},
		)
		snaps := &fakeReconcilingBatchSnapshots{
			testBatchSnapshotService: testBatchSnapshotService{
				create: func(_ context.Context, _ int64, collID int64, _ string, _ []*msgpb.MsgPosition) (int64, error) {
					if collID == 10 {
						return 0, merr.WrapErrDataIntegrityMsg("coll 10 failed before ambiguous 20")
					}
					return 9200, errors.Mark(merr.ErrServiceUnavailable, errAmbiguousSnapshotCommit)
				},
			},
			reconcile: func(_ context.Context, collID, snapshotID int64) (bool, error) {
				require.Equal(t, int64(20), collID)
				require.Equal(t, int64(9200), snapshotID)
				return false, nil
			},
		}
		batchMgr := NewBatchSnapshotManager(ctx, jobs, mt, snaps)
		defer batchMgr.Close()

		job := &datapb.BatchSnapshotJob{
			JobId:            710,
			SnapshotName:     "daily-ambig",
			State:            batchExecuting,
			CchannelFreezeTs: 100,
			TotalCollections: 2,
			PchannelFences:   []*datapb.BatchSnapshotPChannelFence{{Pchannel: "p0", TimeTick: 150}},
			DeadlineTime:     uint64(time.Now().Add(time.Minute).UnixMilli()),
		}
		require.NoError(t, jobs.save(ctx, job, true))

		require.Error(t, batchMgr.execute(jobs.GetJob(710)))
		require.Zero(t, jobs.GetJob(710).CursorCollectionId)

		// Expire deadline before retry: timeout path reconciles 20 and must preserve coll 10's Failed count and reason.
		expired := jobs.GetJob(710)
		expired.DeadlineTime = uint64(time.Now().Add(-time.Second).UnixMilli())
		require.NoError(t, jobs.save(ctx, expired, false))

		require.NoError(t, batchMgr.execute(jobs.GetJob(710)))
		final := jobs.GetJob(710)
		require.Equal(t, batchFailed, final.State)
		require.EqualValues(t, 0, final.SucceededCollections)
		require.EqualValues(t, 1, final.FailedCollections)
		require.Contains(t, final.Reason, "coll 10 failed before ambiguous 20")
	})

	t.Run("successful_checkpoint_prunes_pending_outcomes_without_double_count", func(t *testing.T) {
		ctx := t.Context()
		jobCat := &batchCheckpointCatalog{}
		jobs, err := NewBatchSnapshotMeta(ctx, jobCat)
		require.NoError(t, err)
		mt := batchCheckpointCollections()

		snaps := &testBatchSnapshotService{
			create: func(_ context.Context, _ int64, collID int64, _ string, _ []*msgpb.MsgPosition) (int64, error) {
				if collID == 10 {
					return 0, merr.WrapErrDataIntegrityMsg("coll 10 permanent")
				}
				return 9000 + collID, nil
			},
		}
		batchMgr := NewBatchSnapshotManager(ctx, jobs, mt, snaps)
		defer batchMgr.Close()

		job := &datapb.BatchSnapshotJob{
			JobId:            711,
			SnapshotName:     "daily-prune",
			State:            batchExecuting,
			CchannelFreezeTs: 100,
			TotalCollections: batchSnapshotChunkSize + 1,
			PchannelFences:   []*datapb.BatchSnapshotPChannelFence{{Pchannel: "p0", TimeTick: 150}},
			DeadlineTime:     uint64(time.Now().Add(time.Minute).UnixMilli()),
		}
		require.NoError(t, jobs.save(ctx, job, true))

		var failFirstChunkSave atomic.Bool
		failFirstChunkSave.Store(true)
		var origSave func(*batchCheckpointCatalog, context.Context, *datapb.BatchSnapshotJob) error
		savePatch := mockey.Mock((*batchCheckpointCatalog).SaveBatchSnapshotJob).Origin(&origSave).
			To(func(c *batchCheckpointCatalog, callCtx context.Context, saved *datapb.BatchSnapshotJob) error {
				if saved.State == batchExecuting && saved.CursorCollectionId == batchSnapshotChunkSize+1 && failFirstChunkSave.Swap(false) {
					return merr.ErrServiceUnavailable
				}
				return origSave(c, callCtx, saved)
			}).Build()
		defer savePatch.UnPatch()

		require.ErrorIs(t, batchMgr.execute(jobs.GetJob(711)), merr.ErrServiceUnavailable)
		require.NoError(t, batchMgr.execute(jobs.GetJob(711)))
		final := jobs.GetJob(711)
		require.Equal(t, batchFailed, final.State)
		require.EqualValues(t, batchSnapshotChunkSize, final.SucceededCollections)
		require.EqualValues(t, 1, final.FailedCollections, "successful intermediate checkpoint must prune pendingOutcomes to prevent double counting")
		require.Zero(t, final.SkippedCollections)
	})
}

func TestBatchSnapshotSameCollectionFailedThenReconciledAdoptedCountsOnce(t *testing.T) {
	for _, tc := range []struct {
		name               string
		expireBeforeSecond bool
	}{
		{name: "early_timeout_branch_deduplicates_failed_and_adopted", expireBeforeSecond: true},
		{name: "loop_end_timeout_branch_deduplicates_failed_and_adopted", expireBeforeSecond: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			jobCat := &batchCheckpointCatalog{}
			jobs, err := NewBatchSnapshotMeta(ctx, jobCat)
			require.NoError(t, err)
			mt := meta.NewMetaWithCollections(
				&meta.CollectionInfo{ID: 10, CreatedAt: 10, State: etcdpb.CollectionState_CollectionCreated, VChannelNames: []string{"p0_10v0"}},
			)
			var attempt atomic.Int32
			var failReconcileOnce atomic.Bool
			failReconcileOnce.Store(tc.expireBeforeSecond)
			snaps := &fakeReconcilingBatchSnapshots{
				testBatchSnapshotService: testBatchSnapshotService{
					create: func(_ context.Context, _ int64, collID int64, _ string, _ []*msgpb.MsgPosition) (int64, error) {
						require.Equal(t, int64(10), collID)
						if attempt.Add(1) == 1 {
							return 0, merr.WrapErrDataIntegrityMsg("stale failure on attempt 1")
						}
						return 9100, errors.Mark(merr.ErrServiceUnavailable, errAmbiguousSnapshotCommit)
					},
				},
				reconcile: func(_ context.Context, collID, snapshotID int64) (bool, error) {
					require.Equal(t, int64(10), collID)
					require.Equal(t, int64(9100), snapshotID)
					if failReconcileOnce.Swap(false) {
						return false, merr.ErrServiceUnavailable
					}
					return true, nil
				},
			}
			batchMgr := NewBatchSnapshotManager(ctx, jobs, mt, snaps)
			defer batchMgr.Close()

			job := &datapb.BatchSnapshotJob{
				JobId:            712,
				SnapshotName:     "daily-dedup",
				State:            batchExecuting,
				CchannelFreezeTs: 100,
				TotalCollections: 1,
				PchannelFences:   []*datapb.BatchSnapshotPChannelFence{{Pchannel: "p0", TimeTick: 150}},
				DeadlineTime:     uint64(time.Now().Add(time.Minute).UnixMilli()),
			}
			require.NoError(t, jobs.save(ctx, job, true))

			// Attempt 1: coll 10 fails permanently, intermediate checkpoint save fails ->
			// Failed outcome is cached in pendingOutcomes with CursorCollectionId still 0.
			var failSaveOnce atomic.Bool
			failSaveOnce.Store(true)
			var origSave func(*batchCheckpointCatalog, context.Context, *datapb.BatchSnapshotJob) error
			savePatch := mockey.Mock((*batchCheckpointCatalog).SaveBatchSnapshotJob).Origin(&origSave).
				To(func(c *batchCheckpointCatalog, callCtx context.Context, saved *datapb.BatchSnapshotJob) error {
					if saved.State == batchExecuting && saved.CursorCollectionId > 0 && failSaveOnce.Swap(false) {
						return merr.ErrServiceUnavailable
					}
					return origSave(c, callCtx, saved)
				}).Build()
			defer savePatch.UnPatch()

			require.ErrorIs(t, batchMgr.execute(jobs.GetJob(712)), merr.ErrServiceUnavailable)
			require.Zero(t, jobs.GetJob(712).CursorCollectionId)

			// Attempt 2: coll 10 submits ambiguously (9100).
			if tc.expireBeforeSecond {
				require.Error(t, batchMgr.execute(jobs.GetJob(712)))
				expired := jobs.GetJob(712)
				expired.DeadlineTime = uint64(time.Now().Add(-time.Second).UnixMilli())
				require.NoError(t, jobs.save(ctx, expired, false))
				require.NoError(t, batchMgr.execute(jobs.GetJob(712)))
			} else {
				// Expire deadline inside attempt 2 so execution exits the chunk loop
				// directly into loop-end reconciliation and terminal accounting.
				origCreate := snaps.create
				snaps.create = func(callCtx context.Context, sid, cid int64, name string, pos []*msgpb.MsgPosition) (int64, error) {
					id, err := origCreate(callCtx, sid, cid, name, pos)
					<-callCtx.Done()
					return id, err
				}
				short := jobs.GetJob(712)
				short.DeadlineTime = uint64(time.Now().Add(150 * time.Millisecond).UnixMilli())
				require.NoError(t, jobs.save(ctx, short, false))
				require.NoError(t, batchMgr.execute(jobs.GetJob(712)))
			}

			final := jobs.GetJob(712)
			require.Equal(t, batchFailed, final.State)
			require.EqualValues(t, 1, final.TotalCollections)
			require.EqualValues(t, 1, final.SucceededCollections, "confirmed adopted commit must count as Succeeded once")
			require.Zero(t, final.FailedCollections, "stale Failed outcome for the same collection must be superseded by confirmed commit")
			require.Zero(t, final.SkippedCollections)
		})
	}
}

func TestBatchSnapshotMillionDeferredOutcomes(t *testing.T) {
	const total = 1_000_000
	start := time.Now()
	ordered := make([]int64, total)
	for i := range ordered {
		ordered[i] = int64(2*i + 1)
	}
	job := &datapb.BatchSnapshotJob{TotalCollections: total}
	done := make(map[int64]batchCollResult, total)
	// Keep the first channel stalled across every 256-member checkpoint.
	// Nothing past that fence can enter the persisted counters yet.
	for offset := 1; offset < total; offset += 256 {
		for _, id := range ordered[offset:min(total, offset+256)] {
			done[id] = batchCollResult{outcome: batchOutcomeSucceeded}
		}
		require.Empty(t, foldBatchPrefix(job, ordered, ordered[0], done))
	}
	require.Zero(t, job.SucceededCollections)
	done[ordered[0]] = batchCollResult{outcome: batchOutcomeSkipped}
	done[ordered[total-1]] = batchCollResult{outcome: batchOutcomeFailed, reason: "last"}
	done[ordered[total-2]] = batchCollResult{outcome: batchOutcomeFailed, reason: "first"}
	prefix := foldBatchPrefix(job, ordered, ordered[total-1]+1, done)
	require.Len(t, prefix, total)
	require.Equal(t, int64(total-3), job.SucceededCollections)
	require.Equal(t, int64(1), job.SkippedCollections)
	require.Equal(t, int64(2), job.FailedCollections)
	require.Equal(t, "first", job.Reason)
	t.Logf("folded %d synthetic outcomes in %s including allocation and stalled checkpoints", total, time.Since(start))
}

func TestSnapshotRefLoadTransitionsWithoutRebuild(t *testing.T) {
	sm := CreateTestSnapshotMeta(t)
	defer sm.Close()
	forget := func(id int64) {
		lock := sm.getPinLock(id)
		lock.Lock()
		defer lock.Unlock()
		sm.forgetSnapshot(id)
	}
	expiry := uint64(time.Now().Unix() + 3600)
	refs := make(map[int64]*SnapshotRefIndex)
	for id := int64(1); id <= 4; id++ {
		info := &datapb.SnapshotInfo{Id: id, CollectionId: 10, CompactionExpireTime: expiry}
		if id > 2 {
			info.CompactionExpireTime = 0
		}
		refs[id] = NewSnapshotRefIndex()
		sm.SnapshotID2Info.Insert(id, info)
		sm.SnapshotID2RefIndex.Insert(id, refs[id])
	}
	sm.RebuildAllSegmentProtection()
	rebuild := mockey.Mock((*SnapshotMeta).rebuildAllSegmentProtectionLocked).Return().Build()
	defer rebuild.UnPatch()
	data := &snapshotstorage.SnapshotData{SegmentIDs: []int64{11, 11}, BuildIDs: []int64{22, 22}}
	require.True(t, sm.finishRefLoad(1, refs[1], data, nil))
	require.True(t, sm.finishRefLoad(2, refs[2], nil, context.DeadlineExceeded))
	require.True(t, refs[2].IsFailed())
	require.True(t, sm.IsCollectionCompactionBlocked(10))
	require.True(t, sm.IsSegmentGCBlocked(10, 99))
	require.True(t, sm.finishRefLoad(2, refs[2], data, nil))
	require.False(t, sm.IsCollectionCompactionBlocked(10))
	require.True(t, sm.IsSegmentCompactionProtected(11))
	require.True(t, sm.IsBuildIDGCBlocked(10, 99))
	require.False(t, sm.finishRefLoad(2, refs[2], nil, context.Canceled))
	require.False(t, sm.finishRefLoad(3, NewSnapshotRefIndex(), data, nil))
	forget(3)
	require.False(t, sm.finishRefLoad(3, refs[3], data, nil))
	require.True(t, sm.IsBuildIDGCBlocked(10, 99))
	require.True(t, sm.finishRefLoad(4, refs[4], &snapshotstorage.SnapshotData{}, nil))
	require.False(t, sm.IsBuildIDGCBlocked(10, 99))
	require.False(t, sm.IsSegmentGCBlocked(10, 99))
	require.Equal(t, 2, sm.segmentGCRefCount[11])
	require.Equal(t, 2, sm.buildIDGCRefCount[22])
	forget(1)
	require.True(t, sm.IsBuildIDGCBlocked(10, 22))
	require.True(t, sm.IsSegmentCompactionProtected(11))
	forget(2)
	require.False(t, sm.IsBuildIDGCBlocked(10, 22))
	require.False(t, sm.IsSegmentCompactionProtected(11))

	data.SnapshotInfo = &datapb.SnapshotInfo{Id: 5, CollectionId: 10, CompactionExpireTime: expiry}
	sm.adoptCommittedSnapshotWithRefState(data, false, nil)
	require.True(t, sm.IsCollectionCompactionBlocked(10))
	require.True(t, sm.IsSegmentGCBlocked(10, 99))
	old, ok := sm.SnapshotID2RefIndex.Get(5)
	require.True(t, ok)
	sm.adoptCommittedSnapshot(data)
	require.False(t, sm.finishRefLoad(5, old, nil, context.Canceled))
	require.False(t, sm.IsCollectionCompactionBlocked(10))
	require.False(t, sm.IsSegmentGCBlocked(10, 99))
	require.True(t, sm.IsSegmentCompactionProtected(11))
	require.Equal(t, 1, sm.segmentGCRefCount[11])
	require.Zero(t, rebuild.Times())
}

func TestRefLoadFailureAfterTTLExpiryKeepsGCBlock(t *testing.T) {
	sm := CreateTestSnapshotMeta(t)
	defer sm.Close()
	ref := NewSnapshotRefIndex()
	info := &datapb.SnapshotInfo{Id: 1, CollectionId: 10, CompactionExpireTime: uint64(time.Now().Unix() + 3600)}
	sm.SnapshotID2Info.Insert(1, info)
	sm.SnapshotID2RefIndex.Insert(1, ref)
	sm.RebuildAllSegmentProtection()
	require.True(t, sm.IsCollectionCompactionBlocked(10))

	// Simulate expiry while the object was being read.
	info.CompactionExpireTime = 1
	for range 2 {
		require.True(t, sm.finishRefLoad(1, ref, nil, context.DeadlineExceeded))
		require.False(t, sm.IsCollectionCompactionBlocked(10))
		require.True(t, sm.IsSegmentGCBlocked(10, 99))
	}
	require.True(t, sm.finishRefLoad(1, ref, &snapshotstorage.SnapshotData{SegmentIDs: []int64{11}}, nil))
	require.False(t, sm.IsSegmentGCBlocked(10, 99))
	require.True(t, sm.IsSegmentGCBlocked(10, 11))
	require.False(t, sm.IsSegmentCompactionProtected(11))
}

func TestBatchSnapshotWriteRouting(t *testing.T) {
	exerciseBatchSnapshotWrites(t, 1024)
}

// Exercise the worker, hybrid store and in-memory protection with a synthetic
// inventory. Catalog operations stay in memory and object PUTs are counted.
func exerciseBatchSnapshotWrites(t *testing.T, total int) {
	t.Helper()
	paramtable.Init()
	cfg := &Params.DataCoordCfg
	previousMode := metrics.CollectionLevelMetricsMode()
	metrics.SetCollectionLevelMetricsMode(metrics.CollectionLevelMetricsModeAggregate)
	defer metrics.SetCollectionLevelMetricsMode(previousMode)
	defer metrics.DataCoordSnapshotCount.DeleteLabelValues(metrics.AllLabel)
	budget := int64(total) * 256
	for key, value := range map[*paramtable.ParamItem]string{
		&cfg.SnapshotEnableSmallSnapshotOptimize: "true",
		&cfg.SnapshotSmallSnapshotMaxBytes:       "524288",
		&cfg.SnapshotSmallSnapshotMaxTotalBytes:  strconv.FormatInt(budget, 10),
		&cfg.SnapshotBatchCreateConcurrency:      "16",
	} {
		old := key.SwapTempValue(value)
		defer key.SwapTempValue(old)
	}
	var objects, avro atomic.Int64
	write := mockey.Mock((*storage.LocalChunkManager).Write).To(func(_ context.Context, path string, _ []byte) error {
		objects.Add(1)
		if strings.HasSuffix(path, ".avro") {
			avro.Add(1)
		}
		return nil
	}).Build()
	defer write.UnPatch()
	cat := newMemSnapshotCatalog()
	sm := CreateTestSnapshotMeta(t)
	defer sm.Close()
	sm.catalog = cat
	sm.chunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	sm.writer = snapshotstorage.NewSnapshotWriter(sm.chunkManager, snapshotstorage.WithInlineV3Metadata(true))
	sm.RebuildAllSegmentProtection()
	inventory := meta.NewMetaWithCollections()
	for i := 1; i <= total; i++ {
		inventory.AddCollection(&meta.CollectionInfo{ID: int64(i), State: etcdpb.CollectionState_CollectionCreated, CreatedAt: 1})
	}
	jobs, err := NewBatchSnapshotMeta(t.Context(), &batchCheckpointCatalog{})
	require.NoError(t, err)
	service := &testBatchSnapshotService{create: func(ctx context.Context, _ int64, id int64, name string, _ []*msgpb.MsgPosition) (int64, error) {
		data := newTestSmallSnapshotData(id, id, name)
		segment := data.Segments[0]
		segment.StorageVersion = storage.StorageV3
		segment.SegmentLevel = datapb.SegmentLevel_L1
		segment.ManifestPath = packed.MarshalManifestPath("files/insert_log/"+strconv.FormatInt(id, 10), 1)
		segment.ManifestHasIndex = proto.Bool(false)
		data.IndexFilesFromManifest = true
		data.Indexes = []*indexpb.IndexInfo{{IndexID: 10, FieldID: 100, IndexName: "vector"}}
		if id == 1 {
			cfg.SnapshotBatchCreateConcurrency.SwapTempValue("24")
		}
		return id, sm.SaveSnapshot(ctx, data)
	}}
	manager := NewBatchSnapshotManager(t.Context(), jobs, inventory, service)
	defer manager.Close()
	job := &datapb.BatchSnapshotJob{
		JobId: 99, SnapshotName: "batch", State: batchPending, TotalCollections: int64(total),
		CchannelFreezeTs: 100, DeadlineTime: uint64(time.Now().Add(time.Hour).UnixMilli()),
	}
	require.NoError(t, jobs.save(t.Context(), job, true))
	start := time.Now()
	require.NoError(t, manager.execute(jobs.GetJob(job.JobId)))
	duration := time.Since(start)
	completed := jobs.GetJob(job.JobId)
	require.Equal(t, batchCompleted, completed.State, completed.GetReason())
	require.Equal(t, int64(total), completed.SucceededCollections)
	require.Len(t, cat.infos, total)
	require.Equal(t, total, sm.totalSnapshots)
	require.Greater(t, len(cat.payloads), 0)
	require.Less(t, len(cat.payloads), total)
	require.LessOrEqual(t, sm.getStore().used, budget)
	require.Zero(t, avro.Load())
	require.Equal(t, int64(total-len(cat.payloads)), objects.Load())
	require.True(t, sm.IsSegmentGCBlocked(1, 1001))
	require.True(t, sm.IsSegmentGCBlocked(int64(total), 1000+int64(total)))
	require.False(t, sm.IsBuildIDGCBlocked(1, 1))
	t.Logf("synthetic batch: collections=%d duration=%s kv=%d bytes=%d json=%d avro=%d",
		total, duration, len(cat.payloads), sm.getStore().used, objects.Load(), avro.Load())
}
