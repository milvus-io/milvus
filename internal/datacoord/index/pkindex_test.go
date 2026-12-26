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

package index

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/metastore"
	catalogmocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func newPKIndexModel(collID, fieldID, indexID int64, name string, state commonpb.IndexState, failReason string) *model.Index {
	return &model.Index{
		CollectionID: collID,
		FieldID:      fieldID,
		IndexID:      indexID,
		IndexName:    name,
		IndexParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.KVIndexType},
			{Key: common.IndexUniqueKey, Value: "true"},
		},
		State:      state,
		FailReason: failReason,
	}
}

func newTestPKIndexMeta(t *testing.T, indexes ...*model.Index) *IndexMeta {
	catalog := catalogmocks.NewGenericCatalog(t)
	catalogmocks.ExpectSaves(catalog, metastore.IndexType, nil)
	m := NewSegmentIndexMeta(catalog)
	for _, idx := range indexes {
		require.NoError(t, m.CreateIndex(context.Background(), idx))
	}
	return m
}

func TestPKIndexHelpers(t *testing.T) {
	pkIdx := newPKIndexModel(1, 100, 10, "pk_idx", commonpb.IndexState_Finished, "")
	vecIdx := &model.Index{
		CollectionID: 1,
		FieldID:      101,
		IndexID:      11,
		IndexName:    "vec_idx",
		IndexParams:  []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}},
	}

	assert.True(t, IsPKIndex(pkIdx))
	assert.False(t, IsPKIndex(vecIdx))
	assert.False(t, IsPKIndex(nil))
	assert.False(t, IsPKIndex(&model.Index{
		IndexParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.KVIndexType},
		},
	}))
	assert.False(t, IsPKIndex(&model.Index{
		IndexParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.KVIndexType},
			{Key: common.IndexUniqueKey, Value: "false"},
		},
	}))

	assert.False(t, IsSegmentLevelIndex(pkIdx))
	assert.True(t, IsSegmentLevelIndex(vecIdx))
	assert.False(t, IsSegmentLevelIndex(nil))

	m := newTestPKIndexMeta(t, pkIdx, vecIdx)
	assert.True(t, HasLivePKIndex(m, 1))
	assert.False(t, HasLivePKIndex(m, 2))
	assert.False(t, HasLivePKIndex(nil, 1))

	// A deleted KV index is no longer live.
	require.NoError(t, m.MarkIndexAsDeleted(context.Background(), 1, []int64{10}))
	assert.False(t, HasLivePKIndex(m, 1))
}

func TestPKIndexStateOf(t *testing.T) {
	ackOf := func(o pkindexpb.CreateIndexAckResult_Outcome) *message.AppendResult {
		extra, err := anypb.New(&pkindexpb.CreateIndexAckResult{Outcome: o})
		require.NoError(t, err)
		return &message.AppendResult{Extra: extra}
	}

	t.Run("all data vchannels enabled", func(t *testing.T) {
		state, reason := PKIndexStateOf(map[string]*message.AppendResult{
			"by-dev-rootcoord-dml_0_1v0":    ackOf(pkindexpb.CreateIndexAckResult_ENABLED),
			"by-dev-rootcoord-dml_1_1v1":    ackOf(pkindexpb.CreateIndexAckResult_ENABLED),
			"by-dev-rootcoord-dml_0_vcchan": {},
		})
		assert.Equal(t, commonpb.IndexState_Finished, state)
		assert.Empty(t, reason)
	})

	t.Run("mixed failures sorted by category", func(t *testing.T) {
		state, reason := PKIndexStateOf(map[string]*message.AppendResult{
			"p0_1v0": ackOf(pkindexpb.CreateIndexAckResult_ENABLED),
			"p1_1v1": ackOf(pkindexpb.CreateIndexAckResult_NOT_EMPTY),
			"p2_1v2": ackOf(pkindexpb.CreateIndexAckResult_DISABLED),
			"p3_1v3": {},
		})
		assert.Equal(t, commonpb.IndexState_Failed, state)
		assert.Contains(t, reason, "collection is not empty on vchannels [p1_1v1]")
		assert.Contains(t, reason, "primary key index is disabled on the streaming node on vchannels [p2_1v2]")
		assert.Contains(t, reason, "streaming node gave no result on vchannels [p3_1v3]")
	})
}

func TestIndexMetaSkipsPKIndexInSegmentBuild(t *testing.T) {
	pkIdx := newPKIndexModel(1, 100, 10, "pk_idx", commonpb.IndexState_Finished, "")
	vecIdx := &model.Index{
		CollectionID: 1,
		FieldID:      101,
		IndexID:      11,
		IndexName:    "vec_idx",
		IndexParams:  []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}},
	}
	m := newTestPKIndexMeta(t, pkIdx, vecIdx)

	// Physical indexes exclude KV.
	phys := m.GetPhysicalIndexesForCollection(1)
	require.Len(t, phys, 1)
	assert.Equal(t, int64(11), phys[0].IndexID)

	// Segment-level indexes exclude KV.
	built := m.GetSegmentLevelIndexes(1)
	require.Len(t, built, 1)
	assert.Equal(t, int64(11), built[0].IndexID)

	// Unindexed segment queries skip KV (coll 3 only has KV).
	mOnlyPK := newTestPKIndexMeta(t, newPKIndexModel(3, 100, 30, "pk_only", commonpb.IndexState_Finished, ""))
	assert.Empty(t, mOnlyPK.GetUnindexedSegments(3, []int64{1000, 1001}))
	assert.Empty(t, mOnlyPK.GetUnIndexedSegmentIDsForIndexTask(3, []int64{1000, 1001}))
	assert.False(t, mOnlyPK.HasIndex(3))
	assert.Equal(t, []int64{1000, 1001}, mOnlyPK.GetIndexedSegments(3, []int64{1000, 1001}, nil))

	// GetSegmentIndexedFields skips KV so metrics do not report IsIndexed=false
	// or a BuildID=-1 placeholder alongside built segment-level indexes.
	m.updateSegmentIndex(&model.SegmentIndex{
		SegmentID:           1000,
		CollectionID:        1,
		IndexID:             11,
		BuildID:             5001,
		IndexState:          commonpb.IndexState_Finished,
		IndexSerializedSize: 4096,
	})
	isIndexed, indexedFields := m.GetSegmentIndexedFields(1, 1000)
	assert.True(t, isIndexed)
	require.Len(t, indexedFields, 1)
	assert.Equal(t, int64(11), indexedFields[0].IndexID)
	assert.Equal(t, int64(5001), indexedFields[0].BuildID)

	// GetSegmentIndexState reports persisted state for KV.
	st := m.GetSegmentIndexState(1, 1000, 10)
	assert.Equal(t, commonpb.IndexState_Finished, st.State)
	assert.Empty(t, st.FailReason)

	// GetIndexedSegments returns all candidate segments for a Finished KV index.
	assert.Equal(t, []int64{1000, 1001}, m.GetIndexedSegments(1, []int64{1000, 1001}, []int64{100}))

	// Failed KV index reports Failed state in GetSegmentIndexState.
	failedIdx := newPKIndexModel(2, 100, 20, "pk_idx", commonpb.IndexState_Failed, "not empty")
	require.NoError(t, m.CreateIndex(context.Background(), failedIdx))
	stFailed := m.GetSegmentIndexState(2, 2000, 20)
	assert.Equal(t, commonpb.IndexState_Failed, stFailed.State)
	assert.Equal(t, "not empty", stFailed.FailReason)
	assert.Equal(t, []int64{2000}, m.GetIndexedSegments(2, []int64{2000}, []int64{100}))
}

func TestPlanCreateIndexPKIndexRules(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()

	pkReq := func(name string) *indexpb.CreateIndexRequest {
		return &indexpb.CreateIndexRequest{
			CollectionID: 1,
			FieldID:      100,
			IndexName:    name,
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: common.KVIndexType},
				{Key: common.IndexUniqueKey, Value: "true"},
			},
		}
	}

	t.Run("failed PK index blocks retry with ServiceNotReady", func(t *testing.T) {
		failed := newPKIndexModel(1, 100, 10, "pk_idx", commonpb.IndexState_Failed, "not empty")
		m := newTestPKIndexMeta(t, failed)

		_, _, err := m.PlanCreateIndex(ctx, pkReq("pk_idx"), "pk_idx", false, false)
		assert.ErrorIs(t, err, merr.ErrServiceNotReady)

		// Even under a different name on the same field.
		_, _, err = m.PlanCreateIndex(ctx, pkReq("pk_idx_2"), "pk_idx_2", false, false)
		assert.ErrorIs(t, err, merr.ErrServiceNotReady)
	})

	t.Run("cannot coexist with scalar index on same PK field", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().DataCoordCfg.MultiScalarIndexMaxNumPerField.Key, "4")
		defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.MultiScalarIndexMaxNumPerField.Key)

		scalarIdx := &model.Index{
			CollectionID: 1,
			FieldID:      100,
			IndexID:      10,
			IndexName:    "stl_idx",
			IndexParams:  []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "STL_SORT"}},
		}
		m := newTestPKIndexMeta(t, scalarIdx)
		_, _, err := m.PlanCreateIndex(ctx, pkReq("pk_idx"), "pk_idx", false, false)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)

		// Unnamed KV request on a field with an existing scalar index is also rejected (not falsely idempotent).
		_, _, err = m.PlanCreateIndex(ctx, pkReq(""), "pk", false, false)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)

		// Reverse order: existing KV blocks a new scalar index on the same field.
		m2 := newTestPKIndexMeta(t, newPKIndexModel(1, 100, 11, "pk_idx", commonpb.IndexState_Finished, ""))
		_, _, err = m2.PlanCreateIndex(ctx, &indexpb.CreateIndexRequest{
			CollectionID: 1,
			FieldID:      100,
			IndexName:    "stl_idx",
			IndexParams:  []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "STL_SORT"}},
		}, "stl_idx", false, false)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("idempotent duplicate Finished PK index is ignored", func(t *testing.T) {
		existing := newPKIndexModel(1, 100, 10, "pk_idx", commonpb.IndexState_Finished, "")
		existing.UserIndexParams = []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.KVIndexType},
			{Key: common.ParamsKey, Value: `{"unique": true}`},
		}
		m := newTestPKIndexMeta(t, existing)

		// Matching explicit name.
		_, _, err := m.PlanCreateIndex(ctx, pkReq("pk_idx"), "pk", false, false)
		assert.ErrorIs(t, err, ErrIndexOperationIgnored)

		// Unnamed request matches existing KV+unique=true regardless of UserIndexParams spelling.
		reqUnnamed := pkReq("")
		reqUnnamed.UserIndexParams = []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.KVIndexType},
			{Key: common.IndexUniqueKey, Value: "TRUE"},
		}
		_, _, err = m.PlanCreateIndex(ctx, reqUnnamed, "pk", false, false)
		assert.ErrorIs(t, err, ErrIndexOperationIgnored)

		// Different explicit name is rejected.
		_, _, err = m.PlanCreateIndex(ctx, pkReq("other_pk_idx"), "pk", false, false)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("unnamed KV uses default field name and reports collision with another field", func(t *testing.T) {
		m := newTestPKIndexMeta(t)
		_, resolvedName, err := m.PlanCreateIndex(ctx, pkReq(""), "pk", false, false)
		assert.NoError(t, err)
		assert.Equal(t, "pk", resolvedName)

		otherFieldIdx := &model.Index{
			CollectionID: 1,
			FieldID:      101,
			IndexID:      20,
			IndexName:    "pk",
			IndexParams:  []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}},
		}
		m2 := newTestPKIndexMeta(t, otherFieldIdx)
		_, _, err = m2.PlanCreateIndex(ctx, pkReq(""), "pk", false, false)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.ErrorContains(t, err, "specify index_name explicitly")

		_, resolvedName, err = m2.PlanCreateIndex(ctx, pkReq("pk_kv_idx"), "pk", false, false)
		assert.NoError(t, err)
		assert.Equal(t, "pk_kv_idx", resolvedName)
	})
}

func TestInspectorDropFailedPKIndexes(t *testing.T) {
	finished := newPKIndexModel(1, 100, 10, "pk_ok", commonpb.IndexState_Finished, "")
	failed := newPKIndexModel(2, 100, 20, "pk_fail", commonpb.IndexState_Failed, "not empty")
	vecIdx := &model.Index{
		CollectionID: 3,
		FieldID:      101,
		IndexID:      30,
		IndexName:    "vec",
		IndexParams:  []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}},
		State:        commonpb.IndexState_Failed,
	}
	m := newTestPKIndexMeta(t, finished, failed, vecIdx)

	var dropped []int64
	insp := &IndexInspector{
		indexMeta: m,
		dropFailedPKIndex: func(_ context.Context, idx *model.Index) error {
			dropped = append(dropped, idx.IndexID)
			return nil
		},
	}
	skipped := typeutil.NewUniqueSet()
	insp.dropFailedPKIndexes(context.Background(), skipped)
	assert.Equal(t, []int64{20}, dropped)
	assert.Empty(t, skipped.Collect())

	// Secondary cluster returns ErrNotPrimaryCluster and records skipped index once.
	insp.dropFailedPKIndex = func(_ context.Context, idx *model.Index) error {
		return ErrNotPrimaryCluster
	}
	insp.dropFailedPKIndexes(context.Background(), skipped)
	assert.True(t, skipped.Contain(20))
}
