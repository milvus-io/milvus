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
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/pkindex/uniquejob"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	catalogmocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	qvresource "github.com/milvus-io/milvus/internal/views/coord/resource"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func newBackfillCallbackTestFixture(t *testing.T) (*Callbacks, *index.IndexMeta) {
	t.Helper()
	pubPatch := mockey.Mock(qvresource.PublishIndexes).Return(nil).Build()
	t.Cleanup(func() { pubPatch.UnPatch() })

	catalog := catalogmocks.NewGenericCatalog(t)
	catalogmocks.ExpectSaves(catalog, metastore.IndexType, nil)
	catalog.EXPECT().Update(mock.Anything, catalogmocks.DropOf(metastore.IndexType)).Return(nil).Maybe()
	metaStore := metacache.NewMetaStore(catalog)
	metaStore.PutCollection(&meta.CollectionInfo{
		ID:            10,
		DatabaseName:  "default",
		VChannelNames: []string{"ch0_10v0", "ch1_10v1"},
	})
	indexMeta := index.NewSegmentIndexMeta(catalog)
	dcMeta := &meta.Meta{
		MetaStore:    metaStore,
		Segments:     meta.NewSegmentsInfo(metaStore),
		IndexCatalog: indexMeta,
	}
	cb := &Callbacks{Deps: Deps{
		Meta:            dcMeta,
		IndexMeta:       indexMeta,
		NotifyIndexChan: make(chan UniqueID, 8),
	}}
	return cb, indexMeta
}

func mustAny(t *testing.T, msg *pkindexpb.PreparePKIndexBackfillAckResult) *anypb.Any {
	t.Helper()
	a, err := anypb.New(msg)
	require.NoError(t, err)
	return a
}

func mustActivateAny(t *testing.T, msg *pkindexpb.ActivatePKIndexAckResult) *anypb.Any {
	t.Helper()
	a, err := anypb.New(msg)
	require.NoError(t, err)
	return a
}

func TestPreparePKIndexBackfillV2AckCallback(t *testing.T) {
	ctx := context.Background()

	t.Run("pins per-vchannel AckDataVersion and cut timetick", func(t *testing.T) {
		cb, _ := newBackfillCallbackTestFixture(t)
		var gotAcks []uniquejob.VChannelPrepareAck
		var gotFailCode int32
		cb.OnPKIndexBackfillPrepared = func(_ context.Context, collID, fieldID, indexID, jobID int64, acks []uniquejob.VChannelPrepareAck, failCode int32, failReason string) error {
			assert.Equal(t, int64(10), collID)
			assert.Equal(t, int64(100), fieldID)
			assert.Equal(t, int64(200), indexID)
			assert.Equal(t, int64(200), jobID)
			gotAcks = acks
			gotFailCode = failCode
			assert.Empty(t, failReason)
			return nil
		}

		msg := message.NewPreparePKIndexBackfillMessageBuilderV2().
			WithHeader(&message.PreparePKIndexBackfillMessageHeader{
				CollectionId: 10, FieldId: 100, IndexId: 200, JobId: 200,
			}).
			WithBody(&message.PreparePKIndexBackfillMessageBody{}).
			WithBroadcast([]string{"ch0_10v0", "ch1_10v1"}, message.OptBuildBroadcastAckBarrier()).
			MustBuildBroadcast()

		err := cb.PreparePKIndexBackfillV2AckCallback(ctx, message.BroadcastResultPreparePKIndexBackfillMessageV2{
			Message: message.MustAsBroadcastPreparePKIndexBackfillMessageV2(msg),
			Results: map[string]*message.AppendResult{
				"ch0_10v0": {
					TimeTick:               500,
					LastConfirmedMessageID: rmq.NewRmqID(11),
					AckDataVersion:         &viewpb.DataVersion{StreamingVersion: 3},
					Extra:                  mustAny(t, &pkindexpb.PreparePKIndexBackfillAckResult{Outcome: pkindexpb.PreparePKIndexBackfillAckResult_PREPARED}),
				},
				"ch1_10v1": {
					TimeTick:               520,
					LastConfirmedMessageID: rmq.NewRmqID(22),
					AckDataVersion:         &viewpb.DataVersion{StreamingVersion: 4},
					Extra:                  mustAny(t, &pkindexpb.PreparePKIndexBackfillAckResult{Outcome: pkindexpb.PreparePKIndexBackfillAckResult_PREPARED}),
				},
			},
		})
		require.NoError(t, err)
		assert.Zero(t, gotFailCode)
		require.Len(t, gotAcks, 2)
		assert.Equal(t, "ch0_10v0", gotAcks[0].VChannel)
		assert.Equal(t, uint64(500), gotAcks[0].CutTimestamp)
		assert.Equal(t, int64(3), gotAcks[0].AckDataVersion.GetStreamingVersion())
		assert.NotEmpty(t, gotAcks[0].CutMessageID)
		assert.Equal(t, "ch1_10v1", gotAcks[1].VChannel)
		assert.Equal(t, uint64(520), gotAcks[1].CutTimestamp)
		assert.Equal(t, int64(4), gotAcks[1].AckDataVersion.GetStreamingVersion())
	})

	t.Run("missing AckDataVersion returns ErrDataIntegrity", func(t *testing.T) {
		cb, _ := newBackfillCallbackTestFixture(t)
		msg := message.NewPreparePKIndexBackfillMessageBuilderV2().
			WithHeader(&message.PreparePKIndexBackfillMessageHeader{
				CollectionId: 10, FieldId: 100, IndexId: 200, JobId: 200,
			}).
			WithBody(&message.PreparePKIndexBackfillMessageBody{}).
			WithBroadcast([]string{"ch0_10v0"}, message.OptBuildBroadcastAckBarrier()).
			MustBuildBroadcast()

		err := cb.PreparePKIndexBackfillV2AckCallback(ctx, message.BroadcastResultPreparePKIndexBackfillMessageV2{
			Message: message.MustAsBroadcastPreparePKIndexBackfillMessageV2(msg),
			Results: map[string]*message.AppendResult{
				"ch0_10v0": {
					TimeTick:       500,
					AckDataVersion: nil,
					Extra:          mustAny(t, &pkindexpb.PreparePKIndexBackfillAckResult{Outcome: pkindexpb.PreparePKIndexBackfillAckResult_PREPARED}),
				},
			},
		})
		assert.ErrorIs(t, err, merr.ErrDataIntegrity)
	})

	t.Run("DISABLED vchannel surfaces failure code", func(t *testing.T) {
		cb, _ := newBackfillCallbackTestFixture(t)
		var gotCode int32
		var gotReason string
		cb.OnPKIndexBackfillPrepared = func(_ context.Context, _, _, _, _ int64, _ []uniquejob.VChannelPrepareAck, failCode int32, failReason string) error {
			gotCode = failCode
			gotReason = failReason
			return nil
		}
		msg := message.NewPreparePKIndexBackfillMessageBuilderV2().
			WithHeader(&message.PreparePKIndexBackfillMessageHeader{
				CollectionId: 10, FieldId: 100, IndexId: 200, JobId: 200,
			}).
			WithBody(&message.PreparePKIndexBackfillMessageBody{}).
			WithBroadcast([]string{"ch0_10v0"}, message.OptBuildBroadcastAckBarrier()).
			MustBuildBroadcast()

		err := cb.PreparePKIndexBackfillV2AckCallback(ctx, message.BroadcastResultPreparePKIndexBackfillMessageV2{
			Message: message.MustAsBroadcastPreparePKIndexBackfillMessageV2(msg),
			Results: map[string]*message.AppendResult{
				"ch0_10v0": {
					TimeTick: 500,
					Extra:    mustAny(t, &pkindexpb.PreparePKIndexBackfillAckResult{Outcome: pkindexpb.PreparePKIndexBackfillAckResult_DISABLED}),
				},
			},
		})
		require.NoError(t, err)
		assert.Equal(t, merr.Code(merr.ErrServiceNotReady), gotCode)
		assert.Contains(t, gotReason, "disabled")
	})
}

func TestActivatePKIndexV2AckCallback_ExclusiveIndexStateMutation(t *testing.T) {
	ctx := context.Background()

	seedInProgressIndex := func(t *testing.T, indexMeta *index.IndexMeta) {
		require.NoError(t, indexMeta.CreateIndex(ctx, &model.Index{
			CollectionID: 10,
			FieldID:      100,
			IndexID:      200,
			IndexName:    "pk_idx",
			State:        commonpb.IndexState_InProgress,
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: common.KVIndexType},
				{Key: common.IndexUniqueKey, Value: "true"},
			},
		}))
	}

	t.Run("all ACTIVATED transitions index to Finished", func(t *testing.T) {
		cb, indexMeta := newBackfillCallbackTestFixture(t)
		seedInProgressIndex(t, indexMeta)

		var gotState commonpb.IndexState
		var gotVCs []string
		cb.OnPKIndexBackfillActivated = func(_ context.Context, _, _, _ int64, state commonpb.IndexState, failCode int32, _ string, vcs []string) error {
			gotState = state
			assert.Zero(t, failCode)
			gotVCs = vcs
			return nil
		}

		msg := message.NewActivatePKIndexMessageBuilderV2().
			WithHeader(&message.ActivatePKIndexMessageHeader{
				CollectionId: 10, FieldId: 100, IndexId: 200, JobId: 200,
			}).
			WithBody(&message.ActivatePKIndexMessageBody{}).
			WithBroadcast([]string{"ch0_10v0", "ch1_10v1"}, message.OptBuildBroadcastAckSyncUp()).
			MustBuildBroadcast()

		err := cb.ActivatePKIndexV2AckCallback(ctx, message.BroadcastResultActivatePKIndexMessageV2{
			Message: message.MustAsBroadcastActivatePKIndexMessageV2(msg),
			Results: map[string]*message.AppendResult{
				"ch0_10v0": {Extra: mustActivateAny(t, &pkindexpb.ActivatePKIndexAckResult{Outcome: pkindexpb.ActivatePKIndexAckResult_ACTIVATED})},
				"ch1_10v1": {Extra: mustActivateAny(t, &pkindexpb.ActivatePKIndexAckResult{Outcome: pkindexpb.ActivatePKIndexAckResult_ACTIVATED})},
			},
		})
		require.NoError(t, err)
		assert.Equal(t, commonpb.IndexState_Finished, gotState)
		assert.ElementsMatch(t, []string{"ch0_10v0", "ch1_10v1"}, gotVCs)

		idxs := indexMeta.GetIndexesByID(10, []int64{200})
		require.Len(t, idxs, 1)
		assert.Equal(t, commonpb.IndexState_Finished, idxs[0].State)
	})

	t.Run("DUPLICATE_PK transitions index to Failed with 704 and notifies compensation", func(t *testing.T) {
		cb, indexMeta := newBackfillCallbackTestFixture(t)
		seedInProgressIndex(t, indexMeta)

		var notified bool
		var gotCode int32
		cb.NotifyPKIndexFailed = func(_ context.Context, collID, idxID int64) {
			notified = true
			assert.Equal(t, int64(10), collID)
			assert.Equal(t, int64(200), idxID)
		}
		cb.OnPKIndexBackfillActivated = func(_ context.Context, _, _, _ int64, state commonpb.IndexState, failCode int32, failReason string, _ []string) error {
			assert.Equal(t, commonpb.IndexState_Failed, state)
			gotCode = failCode
			assert.Contains(t, failReason, "dup key 42")
			return nil
		}

		msg := message.NewActivatePKIndexMessageBuilderV2().
			WithHeader(&message.ActivatePKIndexMessageHeader{
				CollectionId: 10, FieldId: 100, IndexId: 200, JobId: 200,
			}).
			WithBody(&message.ActivatePKIndexMessageBody{}).
			WithBroadcast([]string{"ch0_10v0", "ch1_10v1"}, message.OptBuildBroadcastAckSyncUp()).
			MustBuildBroadcast()

		err := cb.ActivatePKIndexV2AckCallback(ctx, message.BroadcastResultActivatePKIndexMessageV2{
			Message: message.MustAsBroadcastActivatePKIndexMessageV2(msg),
			Results: map[string]*message.AppendResult{
				"ch0_10v0": {Extra: mustActivateAny(t, &pkindexpb.ActivatePKIndexAckResult{Outcome: pkindexpb.ActivatePKIndexAckResult_ACTIVATED})},
				"ch1_10v1": {Extra: mustActivateAny(t, &pkindexpb.ActivatePKIndexAckResult{Outcome: pkindexpb.ActivatePKIndexAckResult_DUPLICATE_PK, FailReason: "dup key 42"})},
			},
		})
		require.NoError(t, err)
		assert.True(t, notified)
		assert.Equal(t, merr.Code(merr.ErrDuplicatePrimaryKey), gotCode)

		idxs := indexMeta.GetIndexesByID(10, []int64{200})
		require.Len(t, idxs, 1)
		assert.Equal(t, commonpb.IndexState_Failed, idxs[0].State)
		assert.Contains(t, idxs[0].FailReason, "dup key 42")
	})
}

func TestCreateIndexV2AckCallback_AsyncPKBackfillIdempotency(t *testing.T) {
	ctx := context.Background()
	cb, indexMeta := newBackfillCallbackTestFixture(t)

	createdCount := 0
	cb.OnPKIndexBackfillCreated = func(_ context.Context, collID, fieldID, indexID int64, indexName string) error {
		createdCount++
		assert.Equal(t, int64(10), collID)
		assert.Equal(t, int64(100), fieldID)
		assert.Equal(t, int64(200), indexID)
		assert.Equal(t, "pk_idx", indexName)
		return nil
	}

	idx := &model.Index{
		CollectionID: 10,
		FieldID:      100,
		IndexID:      200,
		IndexName:    "pk_idx",
		State:        commonpb.IndexState_InProgress,
		IndexParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.KVIndexType},
			{Key: common.IndexUniqueKey, Value: "true"},
		},
	}
	msg := message.NewCreateIndexMessageBuilderV2().
		WithHeader(&message.CreateIndexMessageHeader{
			CollectionId: 10, FieldId: 100, IndexId: 200, IndexName: "pk_idx", IndexType: common.KVIndexType,
		}).
		WithBody(&message.CreateIndexMessageBody{FieldIndex: model.MarshalIndexModel(idx)}).
		WithControlChannelBroadcast().
		MustBuildBroadcast()

	res := message.BroadcastResultCreateIndexMessageV2{
		Message: message.MustAsBroadcastCreateIndexMessageV2(msg),
		Results: map[string]*message.AppendResult{
			funcutil.GetControlChannel("by-dev-rootcoord-dml_0"): {TimeTick: 100},
		},
	}
	require.NoError(t, cb.createIndexV2AckCallback(ctx, res))
	assert.Equal(t, 1, createdCount)
	got := indexMeta.GetIndexesByID(10, []int64{200})
	require.Len(t, got, 1)
	assert.Equal(t, commonpb.IndexState_InProgress, got[0].State)

	// Simulate ActivatePKIndexV2AckCallback finishing the index, then a
	// createIndexV2AckCallback retry: must NOT regress Finished -> InProgress.
	finished := *got[0]
	finished.State = commonpb.IndexState_Finished
	require.NoError(t, indexMeta.AlterIndex(ctx, &finished))

	require.NoError(t, cb.createIndexV2AckCallback(ctx, res))
	assert.Equal(t, 1, createdCount, "finished index must not re-trigger backfill")
	assert.Equal(t, commonpb.IndexState_Finished, indexMeta.GetIndexesByID(10, []int64{200})[0].State)
}
