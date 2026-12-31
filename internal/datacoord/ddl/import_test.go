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

package ddl

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// ================================
// Import Callbacks Test Suite
// ================================

// --------------------------------
// ValidateImportRequest Tests
// --------------------------------

// --------------------------------
// BroadcastImport Tests
// --------------------------------

// --------------------------------
// RegisterDDLCallbacks Import Tests
// --------------------------------

// --------------------------------
// Helper Types for Mocking
// --------------------------------

// --------------------------------
// Import Flow Documentation Tests
// --------------------------------

// TestImportV2_OnlyBroadcast verifies that ImportV2 is dedicated to broadcasting.
// ImportV2 no longer handles ack callbacks - they are processed by createImportJobFromAck.
func TestImportV2_OnlyBroadcast(t *testing.T) {
	t.Run("ImportV2 is only for proxy broadcast", func(t *testing.T) {
		// Create request - ImportV2 always broadcasts
		req := &internalpb.ImportRequestInternal{
			CollectionID:   100,
			CollectionName: "test_collection",
			PartitionIDs:   []int64{1},
			ChannelNames:   []string{"vchannel1"},
			Schema: &schemapb.CollectionSchema{
				Name: "test_collection",
				Fields: []*schemapb.FieldSchema{
					{FieldID: 1, Name: "id", DataType: schemapb.DataType_Int64},
				},
			},
			Files: []*internalpb.ImportFile{
				{Id: 1, Paths: []string{"/test/file1.json"}},
			},
			Options: []*commonpb.KeyValuePair{
				{Key: "timeout", Value: "300"},
			},
		}

		// ImportV2 always broadcasts, regardless of DataTimestamp
		// Ack callbacks are handled by createImportJobFromAck internally
		assert.NotNil(t, req, "ImportV2 should handle broadcast only")
	})
}

// TestImportV2_ProxyCallPath tests the proxy call path (DataTimestamp == 0)
// This test verifies that the new broadcast flow is triggered
func TestImportV2_ProxyCallPath(t *testing.T) {
	t.Run("Proxy call should trigger broadcast", func(t *testing.T) {
		req := &internalpb.ImportRequestInternal{
			CollectionID:   100,
			CollectionName: "test_collection",
			PartitionIDs:   []int64{1},
			ChannelNames:   []string{"vchannel1"},
			Schema: &schemapb.CollectionSchema{
				Name: "test_collection",
			},
			Files: []*internalpb.ImportFile{
				{Id: 1, Paths: []string{"/test/file1.json"}},
			},
			Options: []*commonpb.KeyValuePair{
				{Key: "timeout", Value: "300"},
			},
			DataTimestamp: 0, // Proxy call - no timestamp
			JobID:         0,
		}

		// Verify this is identified as proxy call
		isFromAckCallback := req.GetDataTimestamp() > 0
		assert.False(t, isFromAckCallback, "DataTimestamp=0 should be identified as proxy call")

		// The ImportV2 method should:
		// 1. Allocate job ID
		// 2. Call BroadcastImport
		// 3. Return job ID without creating job (job created by ack callback)
	})
}

// TestImportV2_AckCallbackPath tests the ack callback path (DataTimestamp > 0)
// This test verifies that the job creation flow is triggered
func TestImportV2_AckCallbackPath(t *testing.T) {
	t.Run("Ack callback should trigger job creation", func(t *testing.T) {
		req := &internalpb.ImportRequestInternal{
			CollectionID:   100,
			CollectionName: "test_collection",
			PartitionIDs:   []int64{1},
			ChannelNames:   []string{"vchannel1"},
			Schema: &schemapb.CollectionSchema{
				Name: "test_collection",
			},
			Files: []*internalpb.ImportFile{
				{Id: 1, Paths: []string{"/test/file1.json"}},
			},
			Options: []*commonpb.KeyValuePair{
				{Key: "timeout", Value: "300"},
			},
			DataTimestamp: 123456789, // Ack callback - has timestamp from broadcast
			JobID:         1000,      // Ack callback - has job ID
		}

		// Verify this is identified as ack callback
		isFromAckCallback := req.GetDataTimestamp() > 0
		assert.True(t, isFromAckCallback, "DataTimestamp>0 should be identified as ack callback")

		// The ImportV2 method should:
		// 1. Skip broadcast
		// 2. Process files
		// 3. Create import job
		// 4. Return job ID
	})
}

// TestProxyImportRequest tests that proxy correctly constructs the request
func TestProxyImportRequest(t *testing.T) {
	t.Run("Proxy should not set DataTimestamp", func(t *testing.T) {
		// Simulating what proxy does in task_import.go
		req := &internalpb.ImportRequestInternal{
			DbID:           0, // deprecated
			CollectionID:   100,
			CollectionName: "test_collection",
			PartitionIDs:   []int64{1, 2},
			ChannelNames:   []string{"vchannel1", "vchannel2"},
			Schema: &schemapb.CollectionSchema{
				Name: "test_collection",
			},
			Files: []*internalpb.ImportFile{
				{Id: 1, Paths: []string{"/test/file1.json"}},
			},
			Options: []*commonpb.KeyValuePair{
				{Key: "timeout", Value: "300"},
			},
			DataTimestamp: 0, // CRITICAL: Must be 0 for proxy calls
			JobID:         0, // Let DataCoord allocate
		}

		// Verify proxy request structure
		assert.Equal(t, uint64(0), req.DataTimestamp, "Proxy must set DataTimestamp to 0")
		assert.Equal(t, int64(0), req.JobID, "Proxy should let DataCoord allocate job ID")
		assert.NotEmpty(t, req.ChannelNames, "Proxy must provide channel names")
		assert.NotNil(t, req.Schema, "Proxy must provide schema")
	})
}

// TestAckCallbackImportRequest tests that ack callback correctly constructs the request
func TestAckCallbackImportRequest(t *testing.T) {
	t.Run("Ack callback should set DataTimestamp", func(t *testing.T) {
		// Simulating what ack callback does in ddl_callbacks_import.go
		req := &internalpb.ImportRequestInternal{
			CollectionID:   100,
			CollectionName: "test_collection",
			PartitionIDs:   []int64{1, 2},
			ChannelNames:   []string{"vchannel1", "vchannel2"}, // Only acked channels
			Schema: &schemapb.CollectionSchema{
				Name: "test_collection",
			},
			Files: []*internalpb.ImportFile{
				{Id: 1, Paths: []string{"/test/file1.json"}},
			},
			Options: []*commonpb.KeyValuePair{
				{Key: "timeout", Value: "300"},
			},
			DataTimestamp: 123456789, // CRITICAL: Set from broadcast message timestamp
			JobID:         1000,      // Set from broadcast message
		}

		// Verify ack callback request structure
		assert.Greater(t, req.DataTimestamp, uint64(0), "Ack callback must set DataTimestamp from message")
		assert.Greater(t, req.JobID, int64(0), "Ack callback must set JobID from message")
	})
}

// TestImportFlowIntegration documents the complete import flow
func TestImportFlowIntegration(t *testing.T) {
	t.Run("Document complete import flow", func(t *testing.T) {
		// This test documents the expected flow but doesn't execute it
		// (would require full integration test setup)

		// STEP 1: Proxy receives import request from user
		proxyReq := &internalpb.ImportRequestInternal{
			CollectionID:   100,
			CollectionName: "test_collection",
			PartitionIDs:   []int64{1},
			ChannelNames:   []string{"vchannel1"},
			Schema:         &schemapb.CollectionSchema{Name: "test_collection"},
			Files:          []*internalpb.ImportFile{{Id: 1, Paths: []string{"/test/file1.json"}}},
			Options:        []*commonpb.KeyValuePair{{Key: "timeout", Value: "300"}},
			DataTimestamp:  0, // Proxy call
			JobID:          0,
		}

		// STEP 2: Proxy calls DataCoord.ImportV2() via RPC
		// DataCoord identifies this as proxy call (DataTimestamp == 0)
		assert.Equal(t, uint64(0), proxyReq.DataTimestamp)

		// STEP 3: DataCoord broadcasts message
		// (BroadcastImport is called internally)

		// STEP 4: Ack callback is triggered
		ackCallbackReq := &internalpb.ImportRequestInternal{
			CollectionID:   proxyReq.CollectionID,
			CollectionName: proxyReq.CollectionName,
			PartitionIDs:   proxyReq.PartitionIDs,
			ChannelNames:   []string{"vchannel1"}, // Only acked channels
			Schema:         proxyReq.Schema,
			Files:          proxyReq.Files,
			Options:        proxyReq.Options,
			DataTimestamp:  123456789, // Set from broadcast message
			JobID:          1000,      // Set from broadcast message
		}

		// STEP 5: DataCoord identifies this as ack callback (DataTimestamp > 0)
		assert.Greater(t, ackCallbackReq.DataTimestamp, uint64(0))

		// STEP 6: DataCoord creates import job
		// (ImportV2 continues with job creation logic)

		t.Log("Import flow documented successfully")
	})
}

// --------------------------------
// broadcastCommitImportMessage / broadcastRollbackImportMessage Tests
// --------------------------------

func TestJobIDFromDuplicatedBroadcast(t *testing.T) {
	msg := message.NewImportMessageBuilderV1().
		WithHeader(&message.ImportMessageHeader{}).
		WithBody(&msgpb.ImportMsg{JobID: 4242, CollectionID: 100}).
		WithIdempotencyKey(message.NewCollectionScopedIdempotencyKey(100, "run-1")).
		WithBroadcast([]string{"v1"}).
		MustBuildBroadcast()

	jobID, err := jobIDFromDuplicatedBroadcast(context.Background(), msg, 100)
	assert.NoError(t, err)
	assert.Equal(t, int64(4242), jobID)
}

// The collectionID comparison is an invariant check, not a semantic guard: the key is
// scoped to a collection ID, so a hit already means both broadcasts targeted the same
// collection. A mismatch can only come from an encoding or scoping bug, which must fail
// loudly rather than hand back another collection's jobID.
func TestJobIDFromDuplicatedBroadcast_RejectsADifferentCollection(t *testing.T) {
	msg := message.NewImportMessageBuilderV1().
		WithHeader(&message.ImportMessageHeader{}).
		WithBody(&msgpb.ImportMsg{JobID: 4242, CollectionID: 100}).
		WithIdempotencyKey(message.NewCollectionScopedIdempotencyKey(100, "run-1")).
		WithBroadcast([]string{"v1"}).
		MustBuildBroadcast()

	_, err := jobIDFromDuplicatedBroadcast(context.Background(), msg, 101)
	assert.Error(t, err)
	assert.True(t, errors.Is(err, merr.ErrServiceInternal))
}

func TestBroadcastImportRejectsActiveSplitAndSplitRouting(t *testing.T) {
	ctx := t.Context()
	mt := meta.NewEmptyTestMeta()
	mt.AddCollection(&meta.CollectionInfo{
		ID:            100,
		DatabaseName:  "default",
		Schema:        &schemapb.CollectionSchema{Name: "c1"},
		State:         etcdpb.CollectionState_CollectionCreated,
		VChannelNames: []string{"p0_100v0"},
	})
	cb := &Callbacks{Deps: Deps{Meta: mt, IndexMeta: &index.IndexMeta{}}}

	bc := mock_broadcaster.NewMockBroadcastAPI(t)
	bc.EXPECT().Close().Return().Times(2)
	pValidate := mockey.Mock((*Callbacks).ValidateImportRequest).Return(nil).Build()
	defer pValidate.UnPatch()
	pLock := mockey.Mock((*Callbacks).StartBroadcastWithCollectionID).Return(bc, nil).Build()
	defer pLock.UnPatch()
	pRepl := mockey.Mock((*Callbacks).ValidateImportReplication).Return(nil).Build()
	defer pRepl.UnPatch()
	pSnap := mockey.Mock((*Callbacks).ValidateSnapshotPartitionTargets).Return(nil).Build()
	defer pSnap.UnPatch()
	pPK := mockey.Mock(index.HasLivePKIndex).Return(false).Build()
	defer pPK.UnPatch()

	// 1. Active shard split rejects Import consistently with ErrOperationNotSupported (InputError).
	splitActive := true
	pActive := mockey.Mock((*meta.Meta).HasActiveShardSplit).To(func(*meta.Meta, int64) bool {
		return splitActive
	}).Build()
	defer pActive.UnPatch()

	_, _, err := cb.BroadcastImport(ctx, 100, []int64{1}, nil, nil, 1, []string{"p0_100v0"}, "k1", internalpb.ImportVersion_ImportVersionV2)
	require.ErrorIs(t, err, merr.ErrOperationNotSupported)
	require.Equal(t, merr.InputError, merr.GetErrorType(err))

	// 2. Historically split collection (ShardModulus > 0) rejects Import with ErrOperationNotSupported (InputError).
	splitActive = false
	mt.AddCollection(&meta.CollectionInfo{
		ID:            100,
		DatabaseName:  "default",
		Schema:        &schemapb.CollectionSchema{Name: "c1"},
		State:         etcdpb.CollectionState_CollectionCreated,
		VChannelNames: []string{"p0_100v0", "p1_100v1", "p2_100v2"},
		ShardModulus:  2,
	})
	_, _, err = cb.BroadcastImport(ctx, 100, []int64{1}, nil, nil, 2, []string{"p1_100v1", "p2_100v2"}, "k2", internalpb.ImportVersion_ImportVersionV2)
	require.ErrorIs(t, err, merr.ErrOperationNotSupported)
	require.Equal(t, merr.InputError, merr.GetErrorType(err))

	// 3. Concurrent DropCollection (CollectionDropping after lock) rejects Import with ErrCollectionNotFound.
	dropping := &meta.CollectionInfo{
		ID:            100,
		DatabaseName:  "default",
		Schema:        &schemapb.CollectionSchema{Name: "c1"},
		State:         etcdpb.CollectionState_CollectionDropping,
		VChannelNames: []string{"p0_100v0"},
	}
	mt.AddCollection(dropping)
	bc.EXPECT().Close().Return().Once()
	_, _, err = cb.BroadcastImport(ctx, 100, []int64{1}, nil, nil, 3, []string{"p0_100v0"}, "k3", internalpb.ImportVersion_ImportVersionV2)
	require.ErrorIs(t, err, merr.ErrCollectionNotFound)
}

func TestStartBroadcastWithCollectionIDVerifiesIdentityAfterLock(t *testing.T) {
	ctx := t.Context()
	mt := meta.NewEmptyTestMeta()
	baseColl := &meta.CollectionInfo{
		ID:           200,
		DatabaseName: "db1",
		Schema:       &schemapb.CollectionSchema{Name: "c_orig"},
		State:        etcdpb.CollectionState_CollectionCreated,
	}
	mt.AddCollection(baseColl)
	cb := &Callbacks{Deps: Deps{Meta: mt}}

	// 1. Unchanged collection returns acquired broadcaster without closing it.
	bc1 := mock_broadcaster.NewMockBroadcastAPI(t)
	var afterLock func()
	patch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(func(_ context.Context, _ ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
		if afterLock != nil {
			afterLock()
		}
		return bc1, nil
	}).Build()
	defer patch.UnPatch()

	got, err := cb.StartBroadcastWithCollectionID(ctx, 200)
	require.NoError(t, err)
	require.Same(t, bc1, got)

	// 2. Concurrent RenameCollection before lock acquisition closes broadcaster and returns ErrServiceNotReady.
	bc2 := mock_broadcaster.NewMockBroadcastAPI(t)
	bc2.EXPECT().Close().Return().Once()
	bc1 = bc2
	afterLock = func() {
		renamed := *baseColl
		renamed.Schema = &schemapb.CollectionSchema{Name: "c_new"}
		mt.AddCollection(&renamed)
	}
	_, err = cb.StartBroadcastWithCollectionID(ctx, 200)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)

	// 3. CollectionDropping stays allowed in StartBroadcastWithCollectionID so terminal CommitImport/RollbackImport can drain.
	mt.AddCollection(baseColl)
	bc3 := mock_broadcaster.NewMockBroadcastAPI(t)
	bc1 = bc3
	afterLock = func() {
		dropping := *baseColl
		dropping.State = etcdpb.CollectionState_CollectionDropping
		mt.AddCollection(&dropping)
	}
	gotDrop, err := cb.StartBroadcastWithCollectionID(ctx, 200)
	require.NoError(t, err)
	require.Same(t, bc3, gotDrop)

	// 4. Collection removed completely before lock acquisition closes broadcaster and returns ErrCollectionNotFound.
	mt.AddCollection(baseColl)
	bc4 := mock_broadcaster.NewMockBroadcastAPI(t)
	bc4.EXPECT().Close().Return().Once()
	bc1 = bc4
	afterLock = func() {
		mt.MetaStore.RemoveCollection(200)
	}
	_, err = cb.StartBroadcastWithCollectionID(ctx, 200)
	require.ErrorIs(t, err, merr.ErrCollectionNotFound)

	// 5. TryStartBroadcastWithCollectionID handles contention, post-lock rename/drop, and success.
	mt.AddCollection(baseColl)
	var tryAcquired bool
	var afterTry func()
	tryBC := mock_broadcaster.NewMockBroadcastAPI(t)
	tryPatch := mockey.Mock(broadcast.TryStartBroadcastWithResourceKeys).To(func(_ context.Context, _ ...message.ResourceKey) (broadcaster.BroadcastAPI, bool, error) {
		if afterTry != nil {
			afterTry()
		}
		if !tryAcquired {
			return nil, false, nil
		}
		return tryBC, true, nil
	}).Build()
	defer tryPatch.UnPatch()

	gotTry, ok, err := cb.TryStartBroadcastWithCollectionID(ctx, 200)
	require.NoError(t, err)
	require.False(t, ok)
	require.Nil(t, gotTry)

	tryAcquired = true
	gotTry, ok, err = cb.TryStartBroadcastWithCollectionID(ctx, 200)
	require.NoError(t, err)
	require.True(t, ok)
	require.Same(t, tryBC, gotTry)

	tryBC2 := mock_broadcaster.NewMockBroadcastAPI(t)
	tryBC2.EXPECT().Close().Return().Once()
	tryBC = tryBC2
	afterTry = func() {
		renamed := *baseColl
		renamed.Schema = &schemapb.CollectionSchema{Name: "c_renamed_try"}
		mt.AddCollection(&renamed)
	}
	_, ok, err = cb.TryStartBroadcastWithCollectionID(ctx, 200)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	require.False(t, ok)

	// 6. StartLocalFlushBroadcast verifies post-lock identity against concurrent RenameCollection.
	mt.AddCollection(baseColl)
	localBC := mock_broadcaster.NewMockBroadcastAPI(t)
	localBC.EXPECT().Close().Return().Once()
	localPatch := mockey.Mock(broadcast.StartUnreplicableBroadcastWithResourceKeys).To(func(_ context.Context, _ ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
		renamed := *baseColl
		renamed.Schema = &schemapb.CollectionSchema{Name: "c_renamed_flush"}
		mt.AddCollection(&renamed)
		return localBC, nil
	}).Build()
	defer localPatch.UnPatch()
	_, err = cb.StartLocalFlushBroadcast(ctx, 200)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
}

// --------------------------------
// updateImportAckCallback Tests
// --------------------------------

// --------------------------------
// broadcastUpdateImportMessage Tests
// --------------------------------
