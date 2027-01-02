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

// Package datacoord contains core functions in datacoord
package index

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/json"
	mockkv "github.com/milvus-io/milvus/internal/kv/mocks"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	catalogmocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/util/indexparamcheck"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/util/indexparams"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestReloadFromKV(t *testing.T) {
	t.Run("ListIndexes_fail", func(t *testing.T) {
		catalog := catalogmocks.NewGenericCatalog(t)
		catalog.EXPECT().List(mock.Anything, metastore.IndexType, mock.Anything, mock.Anything).Return(catalogmocks.ListResultOf(nil), errors.New("mock"))
		catalog.EXPECT().List(mock.Anything, metastore.SegmentIndexType, mock.Anything, mock.Anything).Return(catalogmocks.ListResultOf(nil), nil).Maybe()
		_, err := NewIndexMeta(context.TODO(), catalog, []int64{0})
		assert.Error(t, err)
	})

	t.Run("ListSegmentIndexes_fails", func(t *testing.T) {
		catalog := catalogmocks.NewGenericCatalog(t)
		catalog.EXPECT().List(mock.Anything, metastore.IndexType, mock.Anything, mock.Anything).Return(catalogmocks.ListResultOf([]*model.Index{}), nil)
		catalog.EXPECT().List(mock.Anything, metastore.SegmentIndexType, mock.Anything, mock.Anything).Return(catalogmocks.ListResultOf(nil), errors.New("mock"))

		_, err := NewIndexMeta(context.TODO(), catalog, []int64{0})
		assert.Error(t, err)
	})

	t.Run("ok", func(t *testing.T) {
		catalog := catalogmocks.NewGenericCatalog(t)
		catalog.EXPECT().List(mock.Anything, metastore.IndexType, mock.Anything, mock.Anything).Return(catalogmocks.ListResultOf([]*model.Index{
			{
				CollectionID: 1,
				IndexID:      1,
				IndexName:    "dix",
				CreateTime:   1,
			},
		}), nil)

		catalog.EXPECT().List(mock.Anything, metastore.SegmentIndexType, mock.Anything, mock.Anything).Return(catalogmocks.ListResultOf([]*model.SegmentIndex{
			{
				SegmentID: 1,
				IndexID:   1,
			},
		}), nil)

		mt, err := NewIndexMeta(context.TODO(), catalog, []int64{0})
		assert.NoError(t, err)
		assert.NotNil(t, mt)
	})

	// Reload must only count active indexes (non-deleted) in the gauge.
	t.Run("reload gauge skips deleted indexes", func(t *testing.T) {
		metrics.DataCoordStoredIndexFilesSize.Reset()

		var (
			collID       = int64(100)
			aliveIndexID = int64(1)
			deadIndexID  = int64(2)
		)
		collIDLabel := fmt.Sprintf("%d", collID)
		var aliveSize uint64 = 5000
		var deadSize uint64 = 3000

		catalog := catalogmocks.NewGenericCatalog(t)
		catalog.EXPECT().List(mock.Anything, metastore.IndexType, mock.Anything, mock.Anything).Return(catalogmocks.ListResultOf([]*model.Index{
			{CollectionID: collID, IndexID: aliveIndexID, IndexName: "alive", IsDeleted: false},
			{CollectionID: collID, IndexID: deadIndexID, IndexName: "dead", IsDeleted: true},
		}), nil)
		catalog.EXPECT().List(mock.Anything, metastore.SegmentIndexType, mock.Anything, mock.Anything).Return(catalogmocks.ListResultOf([]*model.SegmentIndex{
			{SegmentID: 10, CollectionID: collID, IndexID: aliveIndexID, BuildID: 100, IndexSerializedSize: aliveSize},
			{SegmentID: 20, CollectionID: collID, IndexID: deadIndexID, BuildID: 200, IndexSerializedSize: deadSize},
		}), nil)

		mt, err := NewIndexMeta(context.TODO(), catalog, []int64{collID})
		assert.NoError(t, err)
		assert.NotNil(t, mt)

		// The gauge goroutine is async; wait for it to finish.
		assert.Eventually(t, func() bool {
			val := testutil.ToFloat64(metrics.DataCoordStoredIndexFilesSize.WithLabelValues("", "", collIDLabel))
			return val == float64(aliveSize)
		}, time.Second, 10*time.Millisecond,
			"reload gauge must only count the alive index (size=%d), not the deleted one (size=%d)", aliveSize, deadSize)
	})
}

func TestMeta_ScalarAutoIndex(t *testing.T) {
	var (
		collID      = UniqueID(1)
		indexID     = UniqueID(10)
		fieldID     = UniqueID(100)
		indexName   = "_default_idx"
		typeParams  = []*commonpb.KeyValuePair{}
		indexParams = []*commonpb.KeyValuePair{
			{
				Key:   common.IndexTypeKey,
				Value: "HYBRID",
			},
		}
		userIndexParams = []*commonpb.KeyValuePair{
			{
				Key:   common.IndexTypeKey,
				Value: common.AutoIndexName,
			},
		}
	)

	catalog := catalogmocks.NewGenericCatalog(t)
	m := NewSegmentIndexMeta(catalog)

	req := &indexpb.CreateIndexRequest{
		CollectionID:    collID,
		FieldID:         fieldID,
		IndexName:       indexName,
		TypeParams:      typeParams,
		IndexParams:     indexParams,
		Timestamp:       0,
		IsAutoIndex:     true,
		UserIndexParams: userIndexParams,
	}

	paramtable.Init()
	origGate := paramtable.Get().DataCoordCfg.MultiScalarIndexEnable.SwapTempValue("true")
	t.Cleanup(func() {
		paramtable.Get().DataCoordCfg.MultiScalarIndexEnable.SwapTempValue(origGate)
	})

	t.Run("user index params consistent", func(t *testing.T) {
		m.Indexes[collID] = map[UniqueID]*model.Index{
			indexID: {
				TenantID:        "",
				CollectionID:    collID,
				FieldID:         fieldID,
				IndexID:         indexID,
				IndexName:       indexName,
				IsDeleted:       false,
				CreateTime:      10,
				TypeParams:      typeParams,
				IndexParams:     indexParams,
				IsAutoIndex:     false,
				UserIndexParams: userIndexParams,
			},
		}
		gotID, gotName, err := m.PlanCreateIndex(context.Background(), req, "f100", false, false)
		assert.ErrorIs(t, err, ErrIndexOperationIgnored)
		assert.Equal(t, indexID, gotID)
		assert.Equal(t, indexName, gotName)
	})

	t.Run("user index params not consistent", func(t *testing.T) {
		m.Indexes[collID] = map[UniqueID]*model.Index{
			indexID: {
				TenantID:        "",
				CollectionID:    collID,
				FieldID:         fieldID,
				IndexID:         indexID,
				IndexName:       indexName,
				IsDeleted:       false,
				CreateTime:      10,
				TypeParams:      typeParams,
				IndexParams:     indexParams,
				IsAutoIndex:     false,
				UserIndexParams: userIndexParams,
			},
		}
		req.IndexParams = append(append([]*commonpb.KeyValuePair(nil), indexParams...),
			&commonpb.KeyValuePair{Key: common.BitmapCardinalityLimitKey, Value: "1000"})
		req.UserIndexParams = append(req.UserIndexParams, &commonpb.KeyValuePair{Key: common.BitmapCardinalityLimitKey, Value: "1000"})
		tmpIndexID, _, err := m.PlanCreateIndex(context.Background(), req, "f100", false, false)
		assert.Error(t, err)
		assert.Equal(t, int64(0), tmpIndexID)

		req.IndexParams = append(append([]*commonpb.KeyValuePair(nil), indexParams...),
			&commonpb.KeyValuePair{Key: common.BitmapCardinalityLimitKey, Value: "500"})
		req.UserIndexParams = append(req.UserIndexParams, &commonpb.KeyValuePair{Key: common.BitmapCardinalityLimitKey, Value: "500"})
		tmpIndexID, _, err = m.PlanCreateIndex(context.Background(), req, "f100", false, false)
		assert.Error(t, err)
		assert.Equal(t, int64(0), tmpIndexID)
	})

	req = &indexpb.CreateIndexRequest{
		CollectionID: collID,
		FieldID:      fieldID,
		IndexName:    indexName,
		TypeParams:   typeParams,
		IndexParams: []*commonpb.KeyValuePair{
			{
				Key:   common.IndexTypeKey,
				Value: "HYBRID",
			},
		},
		Timestamp:       0,
		IsAutoIndex:     true,
		UserIndexParams: userIndexParams,
	}

	t.Run("index param rewrite", func(t *testing.T) {
		m.Indexes[collID] = map[UniqueID]*model.Index{
			indexID: {
				TenantID:     "",
				CollectionID: collID,
				FieldID:      fieldID,
				IndexID:      indexID,
				IndexName:    indexName,
				IsDeleted:    false,
				CreateTime:   10,
				TypeParams:   typeParams,
				IndexParams: []*commonpb.KeyValuePair{
					{
						Key:   common.IndexTypeKey,
						Value: "INVERTED",
					},
				},
				IsAutoIndex:     false,
				UserIndexParams: userIndexParams,
			},
		}
		gotID, gotName, err := m.PlanCreateIndex(context.Background(), req, "f100", false, false)
		assert.ErrorIs(t, err, ErrIndexOperationIgnored)
		assert.Equal(t, indexID, gotID)
		assert.Equal(t, indexName, gotName)
	})

	t.Run("ngram autoindex idempotency without mutating req", func(t *testing.T) {
		m.Indexes[collID] = map[UniqueID]*model.Index{
			indexID: {
				CollectionID: collID,
				FieldID:      fieldID,
				IndexID:      indexID,
				IndexName:    indexName,
				CreateTime:   10,
				IndexParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: "NGRAM"},
				},
				UserIndexParams: userIndexParams,
			},
		}
		ngramReq := &indexpb.CreateIndexRequest{
			CollectionID: collID,
			FieldID:      fieldID,
			IndexName:    indexName,
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "HYBRID"},
			},
			IsAutoIndex:     true,
			UserIndexParams: userIndexParams,
		}

		gotID, gotName, err := m.PlanCreateIndex(context.Background(), ngramReq, "f100", false, false)
		assert.ErrorIs(t, err, ErrIndexOperationIgnored)
		assert.Equal(t, indexID, gotID)
		assert.Equal(t, indexName, gotName)
		require.Len(t, ngramReq.GetIndexParams(), 1)
		assert.Equal(t, "HYBRID", ngramReq.GetIndexParams()[0].GetValue())
	})

	t.Run("vector index retry with enable=true in UserIndexParams stays idempotent", func(t *testing.T) {
		vecIdx := &model.Index{
			CollectionID: collID,
			FieldID:      fieldID,
			IndexID:      indexID,
			IndexName:    "vec_idx",
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "HNSW"},
				{Key: common.MetricTypeKey, Value: "L2"},
			},
			UserIndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "HNSW"},
				{Key: common.MetricTypeKey, Value: "L2"},
			},
		}
		m.Indexes[collID] = map[UniqueID]*model.Index{indexID: vecIdx}

		retryReq := &indexpb.CreateIndexRequest{
			CollectionID: collID,
			FieldID:      fieldID,
			IndexName:    "vec_idx",
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "HNSW"},
				{Key: common.MetricTypeKey, Value: "L2"},
				{Key: common.IndexVisibleKey, Value: "true"},
			},
			UserIndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "HNSW"},
				{Key: common.MetricTypeKey, Value: "L2"},
				{Key: common.IndexVisibleKey, Value: "true"},
			},
		}
		assert.True(t, checkParams(context.Background(), vecIdx, retryReq))
		_, gotName, err := m.PlanCreateIndex(context.Background(), retryReq, "vec", true, false)
		assert.ErrorIs(t, err, ErrIndexOperationIgnored)
		assert.Equal(t, "vec_idx", gotName)
	})

	t.Run("dynamic json distinct paths do not overwrite json_path on autoindex", func(t *testing.T) {
		idxA := &model.Index{
			CollectionID: collID,
			FieldID:      fieldID,
			IndexID:      indexID,
			IndexName:    "$meta/a",
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "INVERTED"},
				{Key: common.JSONPathKey, Value: "/a"},
				{Key: common.JSONCastTypeKey, Value: "VARCHAR"},
			},
			IsAutoIndex:     true,
			UserIndexParams: userIndexParams,
		}
		m.Indexes[collID] = map[UniqueID]*model.Index{indexID: idxA}

		reqB := &indexpb.CreateIndexRequest{
			CollectionID: collID,
			FieldID:      fieldID,
			IndexName:    "$meta/b",
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "HYBRID"},
				{Key: common.JSONPathKey, Value: "/b"},
				{Key: common.JSONCastTypeKey, Value: "VARCHAR"},
			},
			IsAutoIndex:     true,
			UserIndexParams: userIndexParams,
		}

		keyA, okA := normalizeScalarBuildKey(idxA.IndexParams, true)
		keyB, okB := normalizeScalarBuildKey(reqB.GetIndexParams(), true)
		assert.True(t, okA && okB && keyA != keyB)
		assert.Nil(t, findScalarAutoIndexDrift([]*model.Index{idxA}, reqB))
		gotPath, err := GetIndexParam(reqB.GetIndexParams(), common.JSONPathKey)
		require.NoError(t, err)
		assert.Equal(t, "/b", gotPath)

		gotID, gotName, err := m.PlanCreateIndex(context.Background(), reqB, "$meta/b", false, true)
		require.NoError(t, err)
		assert.Zero(t, gotID)
		assert.Equal(t, "$meta/b", gotName)
	})
}

// TestMeta_PlanCreateIndex_BoundAutoIndexEquivalence: the add-function-field DDL
// persists an AutoIndex-resolved bound index in the create_index convention
// (UserIndexParams = AUTOINDEX + final metric); a later create_index(AUTOINDEX)
// on the same field must dedupe as idempotent instead of hitting the
// one-distinct-index-per-field conflict.
func TestMeta_PlanCreateIndex_BoundAutoIndexEquivalence(t *testing.T) {
	catalog := catalogmocks.NewGenericCatalog(t)
	catalog.On("Update", mock.Anything, catalogmocks.SaveOf(metastore.IndexType)).Return(nil)
	m := NewSegmentIndexMeta(catalog)

	resolvedIndexParams := []*commonpb.KeyValuePair{
		{Key: common.IndexTypeKey, Value: "SPARSE_INVERTED_INDEX"},
		{Key: common.MetricTypeKey, Value: "BM25"},
		{Key: "bm25_k1", Value: "1.2"},
		{Key: "bm25_b", Value: "0.75"},
		{Key: "bm25_avgdl", Value: "100"},
	}
	autoIndexUserParams := []*commonpb.KeyValuePair{
		{Key: common.IndexTypeKey, Value: common.AutoIndexName},
		{Key: common.MetricTypeKey, Value: "BM25"},
	}
	// Shape persisted by rootcoord prepareBoundFieldIndex on the AutoIndex path.
	boundIndex := &model.Index{
		CollectionID:    UniqueID(1),
		FieldID:         UniqueID(101),
		IndexID:         UniqueID(10),
		IndexName:       "sparse",
		IndexParams:     resolvedIndexParams,
		UserIndexParams: autoIndexUserParams,
		IsAutoIndex:     false,
	}
	err := m.CreateIndex(context.TODO(), boundIndex)
	assert.NoError(t, err)

	// What proxy sends for a later create_index(AUTOINDEX, metric_type=BM25).
	req := &indexpb.CreateIndexRequest{
		CollectionID:                     UniqueID(1),
		FieldID:                          UniqueID(101),
		IndexName:                        "sparse",
		IndexParams:                      resolvedIndexParams,
		UserIndexParams:                  autoIndexUserParams,
		IsAutoIndex:                      false,
		UserAutoindexMetricTypeSpecified: true,
	}
	gotID, gotName, err := m.PlanCreateIndex(context.Background(), req, "sparse", true, false)
	assert.ErrorIs(t, err, ErrIndexOperationIgnored)
	assert.Equal(t, UniqueID(10), gotID)
	assert.Equal(t, "sparse", gotName)

	// A different explicit index on the same field remains a conflict.
	conflictReq := &indexpb.CreateIndexRequest{
		CollectionID: UniqueID(1),
		FieldID:      UniqueID(101),
		IndexName:    "sparse",
		IndexParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "SPARSE_WAND"},
			{Key: common.MetricTypeKey, Value: "IP"},
		},
		UserIndexParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "SPARSE_WAND"},
			{Key: common.MetricTypeKey, Value: "IP"},
		},
	}
	tmpIndexID, _, err := m.PlanCreateIndex(context.Background(), conflictReq, "sparse", true, false)
	assert.Error(t, err)
	assert.NotErrorIs(t, err, ErrIndexOperationIgnored)
	assert.Zero(t, tmpIndexID)
}

func TestMeta_PlanCreateIndex(t *testing.T) {
	var (
		collID = UniqueID(1)
		// partID     = UniqueID(2)
		indexID    = UniqueID(10)
		fieldID    = UniqueID(100)
		indexName  = "_default_idx"
		typeParams = []*commonpb.KeyValuePair{
			{
				Key:   common.DimKey,
				Value: "128",
			},
		}
		indexParams = []*commonpb.KeyValuePair{
			{
				Key:   common.IndexTypeKey,
				Value: "FLAT",
			},
			{
				Key:   common.MetricTypeKey,
				Value: "L2",
			},
		}
		userIndexParams = []*commonpb.KeyValuePair{
			{
				Key:   common.IndexTypeKey,
				Value: common.AutoIndexName,
			},
			{
				Key:   common.MetricTypeKey,
				Value: "L2",
			},
		}
	)

	catalog := catalogmocks.NewGenericCatalog(t)
	catalog.On("Update", mock.Anything, catalogmocks.SaveOf(metastore.IndexType)).Return(nil)

	m := NewSegmentIndexMeta(catalog)

	req := &indexpb.CreateIndexRequest{
		CollectionID:    collID,
		FieldID:         fieldID,
		IndexName:       indexName,
		TypeParams:      typeParams,
		IndexParams:     indexParams,
		Timestamp:       0,
		IsAutoIndex:     false,
		UserIndexParams: userIndexParams,
	}
	indexModel := &model.Index{
		CollectionID:    req.CollectionID,
		FieldID:         req.FieldID,
		IndexID:         indexID,
		IndexName:       req.IndexName,
		IsDeleted:       false,
		CreateTime:      req.Timestamp,
		TypeParams:      req.TypeParams,
		IndexParams:     req.IndexParams,
		IsAutoIndex:     req.IsAutoIndex,
		UserIndexParams: userIndexParams,
	}

	t.Run("can create index", func(t *testing.T) {
		tmpIndexID, gotName, err := m.PlanCreateIndex(context.Background(), req, "vec", true, false)
		assert.NoError(t, err)
		assert.Equal(t, int64(0), tmpIndexID)
		assert.Equal(t, indexName, gotName)

		err = m.CreateIndex(context.TODO(), indexModel)
		assert.NoError(t, err)

		tmpIndexID, gotName, err = m.PlanCreateIndex(context.Background(), req, "vec", true, false)
		assert.ErrorIs(t, err, ErrIndexOperationIgnored)
		assert.Equal(t, indexID, tmpIndexID)
		assert.Equal(t, indexName, gotName)
	})

	t.Run("params not consistent", func(t *testing.T) {
		req.TypeParams = append(req.TypeParams, &commonpb.KeyValuePair{Key: "primary_key", Value: "false"})
		tmpIndexID, _, err := m.PlanCreateIndex(context.Background(), req, "vec", true, false)
		assert.Error(t, err)
		assert.Equal(t, int64(0), tmpIndexID)

		req.TypeParams = []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "64"}}
		tmpIndexID, _, err = m.PlanCreateIndex(context.Background(), req, "vec", true, false)
		assert.Error(t, err)
		assert.Equal(t, int64(0), tmpIndexID)

		req.TypeParams = typeParams
		req.UserIndexParams = append(indexParams, &commonpb.KeyValuePair{Key: "metrics_type", Value: "L2"})
		tmpIndexID, _, err = m.PlanCreateIndex(context.Background(), req, "vec", true, false)
		assert.Error(t, err)
		assert.Equal(t, int64(0), tmpIndexID)

		req.IndexParams = []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}}
		req.UserIndexParams = req.IndexParams
		tmpIndexID, _, err = m.PlanCreateIndex(context.Background(), req, "vec", true, false)
		assert.Error(t, err)
		assert.Equal(t, int64(0), tmpIndexID)

		req.IndexParams = []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "FLAT"}, {Key: common.MetricTypeKey, Value: "COSINE"}}
		req.UserIndexParams = req.IndexParams
		tmpIndexID, _, err = m.PlanCreateIndex(context.Background(), req, "vec", true, false)
		assert.Error(t, err)
		assert.Equal(t, int64(0), tmpIndexID)

		// when we use autoindex, it is possible autoindex changes default metric type
		// if user does not specify metric type, we should follow the very first autoindex config
		req.IndexParams = []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "FLAT"}, {Key: common.MetricTypeKey, Value: "COSINE"}}
		req.UserIndexParams = []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "AUTOINDEX"}, {Key: common.MetricTypeKey, Value: "COSINE"}}
		req.UserAutoindexMetricTypeSpecified = false
		tmpIndexID, _, err = m.PlanCreateIndex(context.Background(), req, "vec", true, false)
		assert.ErrorIs(t, err, ErrIndexOperationIgnored)
		assert.Equal(t, indexID, tmpIndexID)
		// CheckParams does not mutate req in place.
		assert.Equal(t, "COSINE", req.GetUserIndexParams()[1].Value)
		assert.Equal(t, "COSINE", req.GetIndexParams()[1].Value)

		// if autoindex specify metric type, so the index param change is from user, return error
		req.IndexParams = []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "FLAT"}, {Key: common.MetricTypeKey, Value: "COSINE"}}
		req.UserIndexParams = []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "AUTOINDEX"}, {Key: common.MetricTypeKey, Value: "COSINE"}}
		req.UserAutoindexMetricTypeSpecified = true
		tmpIndexID, _, err = m.PlanCreateIndex(context.Background(), req, "vec", true, false)
		assert.Error(t, err)
		assert.Equal(t, int64(0), tmpIndexID)

		req.IndexParams = indexParams
		req.UserIndexParams = indexParams
		req.FieldID++
		tmpIndexID, _, err = m.PlanCreateIndex(context.Background(), req, "vec", true, false)
		assert.Error(t, err)
		assert.Equal(t, int64(0), tmpIndexID)
	})

	t.Run("multiple vector indexes on one field rejected", func(t *testing.T) {
		req.IndexName = "_default_idx_2"
		req.FieldID = fieldID
		tmpIndexID, _, err := m.PlanCreateIndex(context.Background(), req, "vec", true, false)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Equal(t, int64(0), tmpIndexID)
	})

	t.Run("index has been deleted", func(t *testing.T) {
		m.Indexes[collID][indexID].IsDeleted = true
		tmpIndexID, gotName, err := m.PlanCreateIndex(context.Background(), req, "vec", true, false)
		assert.NoError(t, err)
		assert.Equal(t, int64(0), tmpIndexID)
		assert.Equal(t, req.GetIndexName(), gotName)
	})
}

func TestMeta_PlanCreateIndex_MRLIdempotencyAndConflict(t *testing.T) {
	ctx := context.Background()
	collID := UniqueID(1)
	fieldID := UniqueID(100)
	indexID := UniqueID(1000)
	indexName := "_default_idx_100"
	typeParams := []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}}
	baseIndexParams := []*commonpb.KeyValuePair{
		{Key: common.IndexTypeKey, Value: "HNSW"},
		{Key: common.MetricTypeKey, Value: "L2"},
	}

	newMetaWithAutoIndex := func(userParams []*commonpb.KeyValuePair) *IndexMeta {
		return &IndexMeta{
			Indexes: map[UniqueID]map[UniqueID]*model.Index{
				collID: {
					indexID: {
						CollectionID:    collID,
						FieldID:         fieldID,
						IndexID:         indexID,
						IndexName:       indexName,
						TypeParams:      typeParams,
						IndexParams:     baseIndexParams,
						IsAutoIndex:     true,
						UserIndexParams: userParams,
					},
				},
			},
		}
	}

	t.Run("ordinary AUTOINDEX retry with explicitly disabled MRL is idempotent", func(t *testing.T) {
		m := newMetaWithAutoIndex([]*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.AutoIndexName},
			{Key: common.MetricTypeKey, Value: "L2"},
		})
		disabledVariants := [][]*commonpb.KeyValuePair{
			{
				{Key: common.IndexTypeKey, Value: common.AutoIndexName},
				{Key: common.MetricTypeKey, Value: "L2"},
				{Key: common.MRLDimKey, Value: "-1"},
			},
			{
				{Key: common.IndexTypeKey, Value: common.AutoIndexName},
				{Key: common.MetricTypeKey, Value: "L2"},
				{Key: common.WithMRLRefineKey, Value: "false"},
			},
			{
				{Key: common.IndexTypeKey, Value: common.AutoIndexName},
				{Key: common.MetricTypeKey, Value: "L2"},
				{Key: common.MRLDimKey, Value: "-1"},
				{Key: common.WithMRLRefineKey, Value: "False"},
			},
			{
				{Key: common.IndexTypeKey, Value: common.AutoIndexName},
				{Key: common.MetricTypeKey, Value: "L2"},
				{Key: common.ParamsKey, Value: `{"mrl_dim":-1,"with_mrl_refine":false}`},
			},
		}
		for _, userParams := range disabledVariants {
			gotID, gotName, err := m.PlanCreateIndex(ctx, &indexpb.CreateIndexRequest{
				CollectionID:                     collID,
				FieldID:                          fieldID,
				IndexName:                        indexName,
				TypeParams:                       typeParams,
				IndexParams:                      baseIndexParams,
				IsAutoIndex:                      true,
				UserIndexParams:                  userParams,
				UserAutoindexMetricTypeSpecified: true,
			}, "vec", true, false)
			assert.ErrorIs(t, err, ErrIndexOperationIgnored)
			assert.Equal(t, indexID, gotID)
			assert.Equal(t, indexName, gotName)
		}
	})

	t.Run("ordinary AUTOINDEX retry with enabled MRL conflicts", func(t *testing.T) {
		m := newMetaWithAutoIndex([]*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.AutoIndexName},
			{Key: common.MetricTypeKey, Value: "L2"},
		})
		_, _, err := m.PlanCreateIndex(ctx, &indexpb.CreateIndexRequest{
			CollectionID: collID,
			FieldID:      fieldID,
			IndexName:    indexName,
			TypeParams:   typeParams,
			IndexParams:  baseIndexParams,
			IsAutoIndex:  true,
			UserIndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: common.AutoIndexName},
				{Key: common.MetricTypeKey, Value: "L2"},
				{Key: common.MRLDimKey, Value: "64"},
			},
			UserAutoindexMetricTypeSpecified: true,
		}, "vec", true, false)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.ErrorContains(t, err, "creating multiple indexes on a vector field is not supported")
	})

	t.Run("enabled MRL retry with different mrl_dim or refine conflicts while default refine=false is idempotent", func(t *testing.T) {
		m := newMetaWithAutoIndex([]*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.AutoIndexName},
			{Key: common.MetricTypeKey, Value: "L2"},
			{Key: common.MRLDimKey, Value: "64"},
		})

		// Equivalent retry with explicit with_mrl_refine=false is idempotent.
		gotID, gotName, err := m.PlanCreateIndex(ctx, &indexpb.CreateIndexRequest{
			CollectionID: collID,
			FieldID:      fieldID,
			IndexName:    indexName,
			TypeParams:   typeParams,
			IndexParams:  baseIndexParams,
			IsAutoIndex:  true,
			UserIndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: common.AutoIndexName},
				{Key: common.MetricTypeKey, Value: "L2"},
				{Key: common.MRLDimKey, Value: "64"},
				{Key: common.WithMRLRefineKey, Value: "false"},
			},
			UserAutoindexMetricTypeSpecified: true,
		}, "vec", true, false)
		assert.ErrorIs(t, err, ErrIndexOperationIgnored)
		assert.Equal(t, indexID, gotID)
		assert.Equal(t, indexName, gotName)

		// Different enabled dimension still conflicts.
		_, _, err = m.PlanCreateIndex(ctx, &indexpb.CreateIndexRequest{
			CollectionID: collID,
			FieldID:      fieldID,
			IndexName:    indexName,
			TypeParams:   typeParams,
			IndexParams:  baseIndexParams,
			IsAutoIndex:  true,
			UserIndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: common.AutoIndexName},
				{Key: common.MetricTypeKey, Value: "L2"},
				{Key: common.MRLDimKey, Value: "32"},
			},
			UserAutoindexMetricTypeSpecified: true,
		}, "vec", true, false)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.ErrorContains(t, err, "creating multiple indexes on a vector field is not supported")

		// Enabling refine on an unrefined MRL index still conflicts.
		_, _, err = m.PlanCreateIndex(ctx, &indexpb.CreateIndexRequest{
			CollectionID: collID,
			FieldID:      fieldID,
			IndexName:    indexName,
			TypeParams:   typeParams,
			IndexParams:  baseIndexParams,
			IsAutoIndex:  true,
			UserIndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: common.AutoIndexName},
				{Key: common.MetricTypeKey, Value: "L2"},
				{Key: common.MRLDimKey, Value: "64"},
				{Key: common.WithMRLRefineKey, Value: "true"},
			},
			UserAutoindexMetricTypeSpecified: true,
		}, "vec", true, false)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.ErrorContains(t, err, "creating multiple indexes on a vector field is not supported")
	})

	t.Run("autoindex inherited with_mrl_refine=true conflicts with explicit false", func(t *testing.T) {
		// Stored AutoIndex inherited with_mrl_refine=true in resolved IndexParams
		// (even if UserIndexParams omitted it, e.g. Cloud AutoIndex).
		m := &IndexMeta{
			Indexes: map[UniqueID]map[UniqueID]*model.Index{
				collID: {
					indexID: {
						CollectionID: collID,
						FieldID:      fieldID,
						IndexID:      indexID,
						IndexName:    indexName,
						TypeParams:   typeParams,
						IndexParams: []*commonpb.KeyValuePair{
							{Key: common.IndexTypeKey, Value: "HNSW"},
							{Key: common.MetricTypeKey, Value: "L2"},
							{Key: common.MRLDimKey, Value: "64"},
							{Key: common.WithMRLRefineKey, Value: "true"},
						},
						IsAutoIndex: true,
						UserIndexParams: []*commonpb.KeyValuePair{
							{Key: common.IndexTypeKey, Value: common.AutoIndexName},
							{Key: common.MetricTypeKey, Value: "L2"},
							{Key: common.MRLDimKey, Value: "64"},
						},
					},
				},
			},
		}

		// Retry with explicit with_mrl_refine=false resolved to unrefined IndexParams.
		_, _, err := m.PlanCreateIndex(ctx, &indexpb.CreateIndexRequest{
			CollectionID: collID,
			FieldID:      fieldID,
			IndexName:    indexName,
			TypeParams:   typeParams,
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "HNSW"},
				{Key: common.MetricTypeKey, Value: "L2"},
				{Key: common.MRLDimKey, Value: "64"},
			},
			IsAutoIndex: true,
			UserIndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: common.AutoIndexName},
				{Key: common.MetricTypeKey, Value: "L2"},
				{Key: common.MRLDimKey, Value: "64"},
				{Key: common.WithMRLRefineKey, Value: "false"},
			},
			UserAutoindexMetricTypeSpecified: true,
		}, "vec", true, false)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.ErrorContains(t, err, "creating multiple indexes on a vector field is not supported")
	})

	t.Run("non-canonical enabled MRL spellings are idempotent across top-level and params JSON", func(t *testing.T) {
		// Explicit HNSW index created with non-canonical spellings in UserIndexParams.
		mTopLevel := &IndexMeta{
			Indexes: map[UniqueID]map[UniqueID]*model.Index{
				collID: {
					indexID: {
						CollectionID: collID,
						FieldID:      fieldID,
						IndexID:      indexID,
						IndexName:    indexName,
						TypeParams:   typeParams,
						IndexParams: []*commonpb.KeyValuePair{
							{Key: common.IndexTypeKey, Value: "HNSW"},
							{Key: common.MetricTypeKey, Value: "L2"},
							{Key: common.MRLDimKey, Value: "64"},
							{Key: common.WithMRLRefineKey, Value: "true"},
						},
						UserIndexParams: []*commonpb.KeyValuePair{
							{Key: common.IndexTypeKey, Value: "HNSW"},
							{Key: common.MetricTypeKey, Value: "L2"},
							{Key: common.MRLDimKey, Value: "+64"},
							{Key: common.WithMRLRefineKey, Value: "True"},
						},
					},
				},
			},
		}
		gotID, gotName, err := mTopLevel.PlanCreateIndex(ctx, &indexpb.CreateIndexRequest{
			CollectionID: collID,
			FieldID:      fieldID,
			IndexName:    indexName,
			TypeParams:   typeParams,
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "HNSW"},
				{Key: common.MetricTypeKey, Value: "L2"},
				{Key: common.MRLDimKey, Value: "64"},
				{Key: common.WithMRLRefineKey, Value: "true"},
			},
			UserIndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "HNSW"},
				{Key: common.MetricTypeKey, Value: "L2"},
				{Key: common.MRLDimKey, Value: "64"},
				{Key: common.WithMRLRefineKey, Value: "true"},
			},
		}, "vec", true, false)
		assert.ErrorIs(t, err, ErrIndexOperationIgnored)
		assert.Equal(t, indexID, gotID)
		assert.Equal(t, indexName, gotName)

		// Nested params JSON with alternate spellings and JSON types.
		mNested := &IndexMeta{
			Indexes: map[UniqueID]map[UniqueID]*model.Index{
				collID: {
					indexID: {
						CollectionID: collID,
						FieldID:      fieldID,
						IndexID:      indexID,
						IndexName:    indexName,
						TypeParams:   typeParams,
						IndexParams: []*commonpb.KeyValuePair{
							{Key: common.IndexTypeKey, Value: "HNSW"},
							{Key: common.MetricTypeKey, Value: "L2"},
							{Key: common.MRLDimKey, Value: "64"},
							{Key: common.WithMRLRefineKey, Value: "true"},
						},
						UserIndexParams: []*commonpb.KeyValuePair{
							{Key: common.IndexTypeKey, Value: "HNSW"},
							{Key: common.MetricTypeKey, Value: "L2"},
							{Key: common.ParamsKey, Value: `{"M":16,"mrl_dim":"+64","with_mrl_refine":"True"}`},
						},
					},
				},
			},
		}
		gotID, gotName, err = mNested.PlanCreateIndex(ctx, &indexpb.CreateIndexRequest{
			CollectionID: collID,
			FieldID:      fieldID,
			IndexName:    indexName,
			TypeParams:   typeParams,
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "HNSW"},
				{Key: common.MetricTypeKey, Value: "L2"},
				{Key: common.MRLDimKey, Value: "64"},
				{Key: common.WithMRLRefineKey, Value: "true"},
			},
			UserIndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "HNSW"},
				{Key: common.MetricTypeKey, Value: "L2"},
				{Key: common.ParamsKey, Value: `{"M":16,"mrl_dim":64,"with_mrl_refine":true}`},
			},
		}, "vec", true, false)
		assert.ErrorIs(t, err, ErrIndexOperationIgnored)
		assert.Equal(t, indexID, gotID)
		assert.Equal(t, indexName, gotName)
	})
}

func TestMeta_PlanCreateIndex_NameUniqueness(t *testing.T) {
	paramtable.Init()
	origGate := paramtable.Get().DataCoordCfg.MultiScalarIndexEnable.SwapTempValue("true")
	t.Cleanup(func() {
		paramtable.Get().DataCoordCfg.MultiScalarIndexEnable.SwapTempValue(origGate)
	})

	var (
		collID  = UniqueID(1)
		fieldID = UniqueID(100)
		indexID = UniqueID(10)
	)

	catalog := catalogmocks.NewGenericCatalog(t)
	catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.IndexType)).Return(nil).Maybe()
	// NewIndexMeta loads the meta cache, which asks the catalog for its snapshot.
	catalog.EXPECT().List(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(metastore.ListResult{}, nil).Maybe()

	m, err := NewIndexMeta(context.Background(), catalog, nil)
	require.NoError(t, err)
	indexParams := []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "INVERTED"}}
	stored := &model.Index{
		CollectionID:    collID,
		FieldID:         fieldID,
		IndexID:         indexID,
		IndexName:       "scalar_idx",
		IndexParams:     indexParams,
		UserIndexParams: indexParams,
	}
	require.NoError(t, m.CreateIndex(context.Background(), stored))

	t.Run("another name with distinct definition on the same field is a new index", func(t *testing.T) {
		distinctParams := []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "BITMAP"}}
		req := &indexpb.CreateIndexRequest{
			CollectionID:    collID,
			FieldID:         fieldID,
			IndexName:       "_default_idx_2",
			IndexParams:     distinctParams,
			UserIndexParams: distinctParams,
		}
		tmpIndexID, gotName, err := m.PlanCreateIndex(context.Background(), req, "f100", false, false)
		assert.NoError(t, err)
		assert.Equal(t, int64(0), tmpIndexID)
		assert.Equal(t, "_default_idx_2", gotName)
	})

	t.Run("same name on the same field with different params conflicts", func(t *testing.T) {
		req := &indexpb.CreateIndexRequest{
			CollectionID:    collID,
			FieldID:         fieldID,
			IndexName:       stored.IndexName,
			IndexParams:     []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "STL_SORT"}},
			UserIndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "STL_SORT"}},
		}
		tmpIndexID, _, err := m.PlanCreateIndex(context.Background(), req, "f100", false, false)
		assert.Error(t, err)
		assert.NotErrorIs(t, err, ErrIndexOperationIgnored)
		assert.Equal(t, merr.Code(merr.ErrParameterInvalid), merr.Code(err))
		assert.Contains(t, err.Error(), "index name is already used by another index in this collection")
		assert.Equal(t, int64(0), tmpIndexID)
	})

	t.Run("same name on another field conflicts", func(t *testing.T) {
		req := &indexpb.CreateIndexRequest{
			CollectionID:    collID,
			FieldID:         fieldID + 1,
			IndexName:       stored.IndexName,
			IndexParams:     indexParams,
			UserIndexParams: indexParams,
		}
		tmpIndexID, _, err := m.PlanCreateIndex(context.Background(), req, "f101", false, false)
		assert.Error(t, err)
		assert.NotErrorIs(t, err, ErrIndexOperationIgnored)
		assert.Contains(t, err.Error(), "index name is already used by another index in this collection")
		assert.Equal(t, int64(0), tmpIndexID)
	})

	t.Run("same name, same field, same params is an idempotent replay", func(t *testing.T) {
		req := &indexpb.CreateIndexRequest{
			CollectionID:    collID,
			FieldID:         fieldID,
			IndexName:       stored.IndexName,
			IndexParams:     indexParams,
			UserIndexParams: indexParams,
		}
		tmpIndexID, gotName, err := m.PlanCreateIndex(context.Background(), req, "f100", false, false)
		assert.ErrorIs(t, err, ErrIndexOperationIgnored)
		assert.Equal(t, indexID, tmpIndexID)
		assert.Equal(t, stored.IndexName, gotName)
	})
}

func TestMeta_CreateIndex(t *testing.T) {
	indexName := "default_idx"
	indexParams := []*commonpb.KeyValuePair{
		{
			Key:   common.IndexTypeKey,
			Value: "FLAT",
		},
	}

	typeParams := []*commonpb.KeyValuePair{
		{
			Key:   common.DimKey,
			Value: "128",
		},
	}

	req := &indexpb.CreateIndexRequest{
		CollectionID:    1,
		FieldID:         2,
		IndexName:       indexName,
		TypeParams:      typeParams,
		IndexParams:     indexParams,
		Timestamp:       12,
		IsAutoIndex:     false,
		UserIndexParams: indexParams,
	}
	allocatedID := UniqueID(3)
	indexModel := &model.Index{
		CollectionID:    req.CollectionID,
		FieldID:         req.FieldID,
		IndexID:         allocatedID,
		IndexName:       req.IndexName,
		TypeParams:      req.TypeParams,
		IndexParams:     req.IndexParams,
		CreateTime:      req.Timestamp,
		IsAutoIndex:     req.IsAutoIndex,
		UserIndexParams: req.UserIndexParams,
	}

	t.Run("success", func(t *testing.T) {
		sc := catalogmocks.NewGenericCatalog(t)
		sc.On("Update", mock.Anything, catalogmocks.SaveOf(metastore.IndexType)).Return(nil)

		m := NewSegmentIndexMeta(sc)
		err := m.CreateIndex(context.TODO(), indexModel)
		assert.NoError(t, err)
	})

	t.Run("save fail", func(t *testing.T) {
		ec := catalogmocks.NewGenericCatalog(t)
		ec.On("Update", mock.Anything, catalogmocks.SaveOf(metastore.IndexType)).Return(errors.New("fail"))

		m := NewSegmentIndexMeta(ec)
		indexModel.IndexID = 4
		err := m.CreateIndex(context.TODO(), indexModel)
		assert.Error(t, err)
	})
}

func TestMeta_AddSegmentIndex(t *testing.T) {
	sc := catalogmocks.NewGenericCatalog(t)
	sc.On("Update", mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(nil)

	ec := catalogmocks.NewGenericCatalog(t)
	ec.On("Update", mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(errors.New("fail"))

	m := NewSegmentIndexMeta(ec)
	m.SegmentIndexes = typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]]()
	m.SegmentIndexes.Insert(1, typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]())

	segmentIndex := &model.SegmentIndex{
		SegmentID:           1,
		CollectionID:        2,
		PartitionID:         3,
		NumRows:             10240,
		IndexID:             4,
		BuildID:             5,
		NodeID:              6,
		IndexVersion:        0,
		IndexState:          0,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      12,
		IndexFileKeys:       nil,
		IndexSerializedSize: 0,
	}

	t.Run("save meta fail", func(t *testing.T) {
		err := m.AddSegmentIndex(context.TODO(), segmentIndex)
		assert.Error(t, err)
	})

	t.Run("success", func(t *testing.T) {
		m.Catalog = sc
		err := m.AddSegmentIndex(context.TODO(), segmentIndex)
		assert.NoError(t, err)
	})
}

func TestMeta_GetIndexIDByName(t *testing.T) {
	var (
		collID = UniqueID(1)
		// partID     = UniqueID(2)
		indexID    = UniqueID(10)
		fieldID    = UniqueID(100)
		indexName  = "_default_idx"
		typeParams = []*commonpb.KeyValuePair{
			{
				Key:   common.DimKey,
				Value: "128",
			},
		}
		indexParams = []*commonpb.KeyValuePair{
			{
				Key:   common.IndexTypeKey,
				Value: "FLAT",
			},
		}
	)
	metakv := mockkv.NewMetaKv(t)
	metakv.EXPECT().Save(mock.Anything, mock.Anything, mock.Anything).Return(errors.New("failed")).Maybe()
	metakv.EXPECT().MultiSave(mock.Anything, mock.Anything).Return(errors.New("failed")).Maybe()
	metakv.EXPECT().MaxTxnOps().Return(128).Maybe()
	metakv.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything).Return(errors.New("failed")).Maybe()
	metakv.EXPECT().LoadWithPrefix(mock.Anything, mock.Anything).Return(nil, nil, nil).Maybe()

	m := NewSegmentIndexMeta(&datacoord.Catalog{MetaKv: metakv})
	t.Run("no indexes", func(t *testing.T) {
		indexID2CreateTS := m.GetIndexIDByName(collID, indexName)
		assert.Equal(t, 0, len(indexID2CreateTS))
	})

	t.Run("success", func(t *testing.T) {
		m.Indexes[collID] = map[UniqueID]*model.Index{
			indexID: {
				TenantID:        "",
				CollectionID:    collID,
				FieldID:         fieldID,
				IndexID:         indexID,
				IndexName:       indexName,
				IsDeleted:       false,
				CreateTime:      12,
				TypeParams:      typeParams,
				IndexParams:     indexParams,
				IsAutoIndex:     false,
				UserIndexParams: indexParams,
			},
		}

		indexID2CreateTS := m.GetIndexIDByName(collID, indexName)
		assert.Contains(t, indexID2CreateTS, indexID)
	})
}

func TestMeta_GetSegmentIndexState(t *testing.T) {
	var (
		collID     = UniqueID(1)
		partID     = UniqueID(2)
		indexID    = UniqueID(10)
		fieldID    = UniqueID(100)
		segID      = UniqueID(1000)
		buildID    = UniqueID(10000)
		indexName  = "_default_idx"
		typeParams = []*commonpb.KeyValuePair{
			{
				Key:   common.DimKey,
				Value: "128",
			},
		}
		indexParams = []*commonpb.KeyValuePair{
			{
				Key:   common.IndexTypeKey,
				Value: "FLAT",
			},
		}
	)
	metakv := mockkv.NewMetaKv(t)
	metakv.EXPECT().Save(mock.Anything, mock.Anything, mock.Anything).Return(errors.New("failed")).Maybe()
	metakv.EXPECT().MultiSave(mock.Anything, mock.Anything).Return(errors.New("failed")).Maybe()
	metakv.EXPECT().MaxTxnOps().Return(128).Maybe()
	metakv.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything).Return(errors.New("failed")).Maybe()
	metakv.EXPECT().LoadWithPrefix(mock.Anything, mock.Anything).Return(nil, nil, nil).Maybe()

	m := NewSegmentIndexMeta(&datacoord.Catalog{MetaKv: metakv})
	m.SegmentIndexes = typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]]()
	m.SegmentIndexes.Insert(1, typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]())

	t.Run("collection has no index", func(t *testing.T) {
		state := m.GetSegmentIndexState(collID, segID, indexID)
		assert.Equal(t, commonpb.IndexState_IndexStateNone, state.GetState())
		assert.Contains(t, state.GetFailReason(), "collection not exist with ID")
	})

	t.Run("meta not saved yet", func(t *testing.T) {
		m.Indexes[collID] = map[UniqueID]*model.Index{
			indexID: {
				TenantID:        "",
				CollectionID:    collID,
				FieldID:         fieldID,
				IndexID:         indexID,
				IndexName:       indexName,
				IsDeleted:       false,
				CreateTime:      12,
				TypeParams:      typeParams,
				IndexParams:     indexParams,
				IsAutoIndex:     false,
				UserIndexParams: indexParams,
			},
		}
		state := m.GetSegmentIndexState(collID, segID, indexID)
		assert.Equal(t, commonpb.IndexState_Unissued, state.GetState())
	})

	t.Run("segment not exist", func(t *testing.T) {
		state := m.GetSegmentIndexState(collID, segID+1, indexID)
		assert.Equal(t, commonpb.IndexState_Unissued, state.GetState())
		assert.Contains(t, state.FailReason, "segment index not exist with ID")
	})

	t.Run("unissued", func(t *testing.T) {
		m.updateSegmentIndex(&model.SegmentIndex{
			SegmentID:           segID,
			CollectionID:        collID,
			PartitionID:         partID,
			NumRows:             10250,
			IndexID:             indexID,
			BuildID:             buildID,
			NodeID:              1,
			IndexVersion:        0,
			IndexState:          commonpb.IndexState_Unissued,
			FailReason:          "",
			IsDeleted:           false,
			CreatedUTCTime:      12,
			IndexFileKeys:       nil,
			IndexSerializedSize: 0,
		})

		state := m.GetSegmentIndexState(collID, segID, indexID)
		assert.Equal(t, commonpb.IndexState_Unissued, state.GetState())
	})

	t.Run("finish", func(t *testing.T) {
		m.updateSegmentIndex(&model.SegmentIndex{
			SegmentID:           segID,
			CollectionID:        collID,
			PartitionID:         partID,
			NumRows:             10250,
			IndexID:             indexID,
			BuildID:             buildID,
			NodeID:              1,
			IndexVersion:        0,
			IndexState:          commonpb.IndexState_Finished,
			FailReason:          "",
			IsDeleted:           false,
			CreatedUTCTime:      12,
			IndexFileKeys:       nil,
			IndexSerializedSize: 0,
		})

		state := m.GetSegmentIndexState(collID, segID, indexID)
		assert.Equal(t, commonpb.IndexState_Finished, state.GetState())
	})
}

func TestMeta_GetSegmentsIndexStatesUsesScalarVersionForNGRAM(t *testing.T) {
	const (
		collID  = UniqueID(1)
		indexID = UniqueID(10)
		segID   = UniqueID(1000)
	)

	segmentIndexes := typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]]()
	indexesForSegment := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	indexesForSegment.Insert(indexID, &model.SegmentIndex{
		SegmentID:                 segID,
		IndexID:                   indexID,
		IndexType:                 "NGRAM",
		CurrentIndexVersion:       11,
		CurrentScalarIndexVersion: 7,
		IndexState:                commonpb.IndexState_Finished,
	})
	segmentIndexes.Insert(segID, indexesForSegment)

	m := &IndexMeta{
		Indexes: map[UniqueID]map[UniqueID]*model.Index{
			collID: {
				indexID: {
					CollectionID: collID,
					IndexID:      indexID,
					IndexName:    "ngram_idx",
				},
			},
		},
		SegmentIndexes: segmentIndexes,
	}

	states := m.GetSegmentsIndexStates(collID, []UniqueID{segID})
	require.Contains(t, states, segID)
	require.Contains(t, states[segID], indexID)
	assert.Equal(t, int32(7), states[segID][indexID].GetIndexVersion())
}

func TestMeta_GetIndexedSegment(t *testing.T) {
	var (
		collID     = UniqueID(1)
		partID     = UniqueID(2)
		indexID    = UniqueID(10)
		fieldID    = UniqueID(100)
		segID      = UniqueID(1000)
		buildID    = UniqueID(10000)
		nodeID     = UniqueID(1)
		indexName  = "_default_idx"
		typeParams = []*commonpb.KeyValuePair{
			{
				Key:   common.DimKey,
				Value: "128",
			},
		}
		indexParams = []*commonpb.KeyValuePair{
			{
				Key:   common.IndexTypeKey,
				Value: "FLAT",
			},
		}
	)

	m := NewSegmentIndexMeta(nil)
	segIdxes := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	segIdxes.Insert(indexID, &model.SegmentIndex{
		SegmentID:           segID,
		CollectionID:        collID,
		PartitionID:         partID,
		NumRows:             1025,
		IndexID:             indexID,
		BuildID:             buildID,
		NodeID:              nodeID,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_Finished,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      10,
		IndexFileKeys:       nil,
		IndexSerializedSize: 0,
	})

	m.SegmentIndexes.Insert(segID, segIdxes)
	m.Indexes = map[UniqueID]map[UniqueID]*model.Index{
		collID: {
			indexID: {
				TenantID:        "",
				CollectionID:    collID,
				FieldID:         fieldID,
				IndexID:         indexID,
				IndexName:       indexName,
				IsDeleted:       false,
				CreateTime:      10,
				TypeParams:      typeParams,
				IndexParams:     indexParams,
				IsAutoIndex:     false,
				UserIndexParams: indexParams,
			},
		},
	}

	m.SegmentBuildInfo.Add(&model.SegmentIndex{
		SegmentID:           segID,
		CollectionID:        collID,
		PartitionID:         partID,
		NumRows:             1025,
		IndexID:             indexID,
		BuildID:             buildID,
		NodeID:              nodeID,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_Finished,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      10,
		IndexFileKeys:       nil,
		IndexSerializedSize: 0,
	})

	t.Run("success", func(t *testing.T) {
		segments := m.GetIndexedSegments(collID, []int64{segID}, []int64{fieldID})
		assert.Len(t, segments, 1)
	})

	t.Run("no index on field", func(t *testing.T) {
		segments := m.GetIndexedSegments(collID, []int64{segID}, []int64{fieldID + 1})
		assert.Len(t, segments, 0)
	})

	t.Run("no index", func(t *testing.T) {
		segments := m.GetIndexedSegments(collID+1, []int64{segID}, []int64{fieldID})
		assert.Len(t, segments, 0)
	})

	t.Run("with deleted index entries", func(t *testing.T) {
		// Simulate drop+create index cycles: add deleted index entries for the same field.
		// Previously, deleted entries inflated len(targetIndices), causing the indexed check
		// to always fail (indexedFields=1 != len(targetIndices)=N).
		deletedIndexID1 := indexID + 100
		deletedIndexID2 := indexID + 200
		m.Indexes[collID][deletedIndexID1] = &model.Index{
			CollectionID: collID,
			FieldID:      fieldID,
			IndexID:      deletedIndexID1,
			IndexName:    "old_idx_1",
			IsDeleted:    true,
		}
		m.Indexes[collID][deletedIndexID2] = &model.Index{
			CollectionID: collID,
			FieldID:      fieldID,
			IndexID:      deletedIndexID2,
			IndexName:    "old_idx_2",
			IsDeleted:    true,
		}

		segments := m.GetIndexedSegments(collID, []int64{segID}, []int64{fieldID})
		assert.Len(t, segments, 1, "segment should be indexed even with deleted index entries")

		// Cleanup
		delete(m.Indexes[collID], deletedIndexID1)
		delete(m.Indexes[collID], deletedIndexID2)
	})
}

func TestMeta_MarkIndexAsDeleted(t *testing.T) {
	var (
		collID    = UniqueID(1)
		fieldID   = UniqueID(2)
		indexID   = UniqueID(100)
		indexName = "default_idx"
	)
	sc := catalogmocks.NewGenericCatalog(t)
	catalogmocks.ExpectSaves(sc, metastore.IndexType, nil)
	ec := catalogmocks.NewGenericCatalog(t)
	catalogmocks.ExpectSaves(ec, metastore.IndexType, errors.New("fail"))

	m := NewSegmentIndexMeta(sc)
	m.Indexes = map[UniqueID]map[UniqueID]*model.Index{
		collID: {
			indexID: {
				TenantID:        "",
				CollectionID:    collID,
				FieldID:         fieldID,
				IndexID:         indexID,
				IndexName:       indexName,
				IsDeleted:       false,
				CreateTime:      10,
				TypeParams:      nil,
				IndexParams:     nil,
				IsAutoIndex:     false,
				UserIndexParams: nil,
			},
			indexID + 1: {
				TenantID:        "",
				CollectionID:    collID,
				FieldID:         fieldID + 1,
				IndexID:         indexID + 1,
				IndexName:       "_default_idx_102",
				IsDeleted:       true,
				CreateTime:      1,
				TypeParams:      nil,
				IndexParams:     nil,
				IsAutoIndex:     false,
				UserIndexParams: nil,
			},
		},
	}

	t.Run("fail", func(t *testing.T) {
		m.Catalog = ec
		err := m.MarkIndexAsDeleted(context.TODO(), collID, []UniqueID{indexID, indexID + 1, indexID + 2})
		assert.Error(t, err)
	})

	t.Run("success", func(t *testing.T) {
		m.Catalog = sc
		err := m.MarkIndexAsDeleted(context.TODO(), collID, []UniqueID{indexID, indexID + 1, indexID + 2})
		assert.NoError(t, err)

		err = m.MarkIndexAsDeleted(context.TODO(), collID, []UniqueID{indexID, indexID + 1, indexID + 2})
		assert.NoError(t, err)

		err = m.MarkIndexAsDeleted(context.TODO(), collID+1, []UniqueID{indexID, indexID + 1, indexID + 2})
		assert.NoError(t, err)
	})
}

// Index DDL holds fieldIndexLock only to install definitions, never across
// its catalog write, so readers and DDL of other collections are not blocked
// by an etcd round trip.
func TestIndexDDLDoesNotHoldFieldIndexLockAcrossCatalogIO(t *testing.T) {
	ctx := context.Background()
	catalog := catalogmocks.NewGenericCatalog(t)
	m := NewSegmentIndexMeta(catalog)
	m.updateCollectionIndex(&model.Index{CollectionID: 1, IndexID: 10})
	m.updateCollectionIndex(&model.Index{CollectionID: 2, IndexID: 20})

	entered := make(chan struct{})
	release := make(chan struct{})
	catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.IndexType)).RunAndReturn(
		func(_ context.Context, actions ...metastore.UpdateAction) error {
			if actions[0].Entry.(*model.Index).CollectionID == 1 {
				close(entered)
				<-release
			}
			return nil
		}).Twice()

	blocked := make(chan error, 1)
	go func() { blocked <- m.MarkIndexAsDeleted(ctx, 1, nil) }()
	<-entered

	done := make(chan error, 1)
	go func() {
		if len(m.GetIndexesForCollection(1, "")) != 1 {
			done <- errors.New("collection 1 must keep its index until its catalog write returns")
			return
		}
		done <- m.MarkIndexAsDeleted(ctx, 2, nil)
	}()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("a reader or another collection's DDL waited for a catalog write")
	}
	assert.False(t, m.IsIndexExist(2, 20))

	close(release)
	require.NoError(t, <-blocked)
	assert.False(t, m.IsIndexExist(1, 10))
}

func TestMeta_GetSegmentIndexSummaries(t *testing.T) {
	catalog := &datacoord.Catalog{MetaKv: mockkv.NewMetaKv(t)}
	im := createIndexMeta(catalog)

	t.Run("success", func(t *testing.T) {
		segIndexes := im.GetSegmentIndexSummaries(meta.CollID, meta.SegID)
		assert.Equal(t, 1, len(segIndexes))
	})

	t.Run("segment not exist", func(t *testing.T) {
		segIndexes := im.GetSegmentIndexSummaries(meta.CollID, meta.SegID+100)
		assert.Equal(t, 0, len(segIndexes))
	})

	t.Run("no index exist- segment index empty", func(t *testing.T) {
		m := NewSegmentIndexMeta(nil)
		segIndexes := m.GetSegmentIndexSummaries(meta.CollID, meta.SegID)
		assert.Equal(t, 0, len(segIndexes))
	})

	t.Run("no index exist- field index empty", func(t *testing.T) {
		m := NewSegmentIndexMeta(nil)
		segIdxes := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
		segIdxes.Insert(meta.IndexID, &model.SegmentIndex{})
		m.SegmentIndexes.Insert(meta.SegID, segIdxes)

		segIndexes := m.GetSegmentIndexSummaries(meta.CollID, 1)
		assert.Equal(t, 0, len(segIndexes))
	})

	t.Run("index exists", func(t *testing.T) {
		m := &IndexMeta{
			SegmentIndexes: typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
			Indexes: map[UniqueID]map[UniqueID]*model.Index{
				meta.CollID: {
					meta.IndexID: {
						TenantID:        "",
						CollectionID:    meta.CollID,
						FieldID:         meta.FieldID,
						IndexID:         meta.IndexID,
						IndexName:       meta.IndexName,
						IsDeleted:       false,
						CreateTime:      0,
						TypeParams:      nil,
						IndexParams:     nil,
						IsAutoIndex:     false,
						UserIndexParams: nil,
					},
				},
			},
		}
		segIdxes := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
		segIdxes.Insert(meta.IndexID, &model.SegmentIndex{
			CollectionID: meta.CollID,
			SegmentID:    meta.SegID,
			IndexID:      meta.IndexID,
			IndexState:   commonpb.IndexState_Finished,
		})
		m.SegmentIndexes.Insert(meta.SegID, segIdxes)
		segIndexes := m.GetSegmentIndexSummaries(meta.CollID, meta.SegID)
		assert.Equal(t, 1, len(segIndexes))

		segIdx, ok := segIndexes[meta.IndexID]
		assert.True(t, ok)
		assert.NotNil(t, segIdx)
	})
}

func TestIndexMeta_QueryViewIndexSnapshotDoesNotObservePartialSegmentIndexBatch(t *testing.T) {
	const (
		collectionID = UniqueID(100)
		indexID      = UniqueID(200)
		segment1ID   = UniqueID(1000)
		segment2ID   = UniqueID(1001)
	)

	catalog := catalogmocks.NewGenericCatalog(t)
	catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType),
		catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(nil).Once()

	meta := NewSegmentIndexMeta(catalog)
	meta.Indexes[collectionID] = map[UniqueID]*model.Index{
		indexID: {
			CollectionID: collectionID,
			IndexID:      indexID,
		},
	}
	meta.updateSegmentIndex(&model.SegmentIndex{
		CollectionID: collectionID,
		SegmentID:    segment1ID,
		IndexID:      indexID,
		BuildID:      300,
		IndexVersion: 1,
	})
	meta.updateSegmentIndex(&model.SegmentIndex{
		CollectionID: collectionID,
		SegmentID:    segment2ID,
		IndexID:      indexID,
		BuildID:      301,
		IndexVersion: 1,
	})

	firstSegmentRead := make(chan struct{})
	continueSnapshot := make(chan struct{})
	var getSegmentIndexesOrigin func(*IndexMeta, UniqueID, UniqueID, func(*model.Index) indexKind) map[UniqueID]*model.SegmentIndex
	getSegmentIndexesMock := mockey.Mock((*IndexMeta).getSegmentIndexTasksLocked).To(
		func(meta *IndexMeta, collectionID, segmentID UniqueID, classify func(*model.Index) indexKind) map[UniqueID]*model.SegmentIndex {
			indexes := getSegmentIndexesOrigin(meta, collectionID, segmentID, classify)
			if segmentID == segment1ID {
				close(firstSegmentRead)
				<-continueSnapshot
			}
			return indexes
		},
	).Origin(&getSegmentIndexesOrigin).Build()
	defer getSegmentIndexesMock.UnPatch()

	snapshotDone := make(chan map[int64]map[UniqueID]*model.SegmentIndex, 1)
	go func() {
		_, segmentIndexes := meta.GetQueryViewIndexSnapshot(collectionID, []UniqueID{segment1ID, segment2ID}, nil)
		snapshotDone <- segmentIndexes
	}()
	<-firstSegmentRead

	updateDone := make(chan error, 1)
	go func() {
		updateDone <- meta.alterSegmentIndexes([]*model.SegmentIndex{
			{
				CollectionID: collectionID,
				SegmentID:    segment1ID,
				IndexID:      indexID,
				BuildID:      300,
				IndexVersion: 2,
			},
			{
				CollectionID: collectionID,
				SegmentID:    segment2ID,
				IndexID:      indexID,
				BuildID:      301,
				IndexVersion: 2,
			},
		})
	}()

	updateCompletedBeforeSnapshot := false
	select {
	case err := <-updateDone:
		require.NoError(t, err)
		updateCompletedBeforeSnapshot = true
	case <-time.After(100 * time.Millisecond):
	}
	close(continueSnapshot)

	snapshot := <-snapshotDone
	if !updateCompletedBeforeSnapshot {
		require.NoError(t, <-updateDone)
	}
	require.Contains(t, snapshot[segment1ID], indexID)
	require.Contains(t, snapshot[segment2ID], indexID)
	assert.Equal(t, int64(1), snapshot[segment1ID][indexID].IndexVersion)
	assert.Equal(t, int64(1), snapshot[segment2ID][indexID].IndexVersion)
}

func TestMeta_GetAllSegmentIndexSummaries(t *testing.T) {
	assert.Nil(t, (&IndexMeta{}).GetAllSegmentIndexSummaries(meta.SegID))

	m := &IndexMeta{
		SegmentIndexes: typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
		Indexes: map[UniqueID]map[UniqueID]*model.Index{
			meta.CollID: {
				meta.IndexID: {
					CollectionID: meta.CollID,
					FieldID:      meta.FieldID,
					IndexID:      meta.IndexID,
					IndexName:    meta.IndexName,
					IsDeleted:    true,
				},
			},
		},
	}
	segIdxes := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	segIdxes.Insert(meta.IndexID, &model.SegmentIndex{
		CollectionID: meta.CollID,
		SegmentID:    meta.SegID,
		IndexID:      meta.IndexID,
		BuildID:      meta.BuildID,
		IndexState:   commonpb.IndexState_Finished,
	})
	m.SegmentIndexes.Insert(meta.SegID, segIdxes)

	assert.Empty(t, m.GetSegmentIndexSummaries(meta.CollID, meta.SegID))
	segIndexes := m.GetAllSegmentIndexSummaries(meta.SegID)
	require.Len(t, segIndexes, 1)
	assert.Equal(t, meta.BuildID, segIndexes[0].BuildID)
	origin, ok := segIdxes.Get(meta.IndexID)
	require.True(t, ok)
	segIndexes[0].IsDeleted = true
	assert.False(t, origin.IsDeleted)
}

func TestMeta_GetFieldIDByIndexID(t *testing.T) {
	m := NewSegmentIndexMeta(nil)
	m.Indexes = map[UniqueID]map[UniqueID]*model.Index{
		meta.CollID: {
			meta.IndexID: {
				TenantID:        "",
				CollectionID:    meta.CollID,
				FieldID:         meta.FieldID,
				IndexID:         meta.IndexID,
				IndexName:       meta.IndexName,
				IsDeleted:       false,
				CreateTime:      0,
				TypeParams:      nil,
				IndexParams:     nil,
				IsAutoIndex:     false,
				UserIndexParams: nil,
			},
		},
	}

	t.Run("success", func(t *testing.T) {
		fID := m.GetFieldIDByIndexID(meta.CollID, meta.IndexID)
		assert.Equal(t, meta.FieldID, fID)
	})

	t.Run("fail", func(t *testing.T) {
		fID := m.GetFieldIDByIndexID(meta.CollID, meta.IndexID+1)
		assert.Equal(t, UniqueID(0), fID)
	})
}

func TestMeta_GetIndexNameByID(t *testing.T) {
	m := NewSegmentIndexMeta(nil)
	m.Indexes = map[UniqueID]map[UniqueID]*model.Index{
		meta.CollID: {
			meta.IndexID: {
				TenantID:        "",
				CollectionID:    meta.CollID,
				FieldID:         meta.FieldID,
				IndexID:         meta.IndexID,
				IndexName:       meta.IndexName,
				IsDeleted:       false,
				CreateTime:      0,
				TypeParams:      nil,
				IndexParams:     nil,
				IsAutoIndex:     false,
				UserIndexParams: nil,
			},
		},
	}

	t.Run("success", func(t *testing.T) {
		iName := m.GetIndexNameByID(meta.CollID, meta.IndexID)
		assert.Equal(t, meta.IndexName, iName)
	})

	t.Run("fail", func(t *testing.T) {
		iName := m.GetIndexNameByID(meta.CollID, meta.IndexID+1)
		assert.Equal(t, "", iName)
	})
}

func TestMeta_GetTypeParams(t *testing.T) {
	indexParams := []*commonpb.KeyValuePair{
		{
			Key:   common.IndexTypeKey,
			Value: "HNSW",
		},
	}

	m := NewSegmentIndexMeta(nil)
	m.Indexes = map[UniqueID]map[UniqueID]*model.Index{
		meta.CollID: {
			meta.IndexID: {
				TenantID:     "",
				CollectionID: meta.CollID,
				FieldID:      meta.FieldID,
				IndexID:      meta.IndexID,
				IndexName:    meta.IndexName,
				IsDeleted:    false,
				CreateTime:   0,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   common.DimKey,
						Value: "128",
					},
				},
				IndexParams:     indexParams,
				IsAutoIndex:     false,
				UserIndexParams: indexParams,
			},
		},
	}

	t.Run("success", func(t *testing.T) {
		tp := m.GetTypeParams(meta.CollID, meta.IndexID)
		assert.Equal(t, 1, len(tp))
	})

	t.Run("not exist", func(t *testing.T) {
		tp := m.GetTypeParams(meta.CollID, meta.IndexID+1)
		assert.Equal(t, 0, len(tp))

		tp = m.GetTypeParams(meta.CollID+1, meta.IndexID)
		assert.Equal(t, 0, len(tp))
	})
}

func TestMeta_GetIndexParams(t *testing.T) {
	indexParams := []*commonpb.KeyValuePair{
		{
			Key:   common.IndexTypeKey,
			Value: "HNSW",
		},
	}

	m := NewSegmentIndexMeta(nil)
	m.Indexes = map[UniqueID]map[UniqueID]*model.Index{
		meta.CollID: {
			meta.IndexID: {
				TenantID:     "",
				CollectionID: meta.CollID,
				FieldID:      meta.FieldID,
				IndexID:      meta.IndexID,
				IndexName:    meta.IndexName,
				IsDeleted:    false,
				CreateTime:   0,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   common.DimKey,
						Value: "128",
					},
				},
				IndexParams:     indexParams,
				IsAutoIndex:     false,
				UserIndexParams: indexParams,
			},
		},
	}

	t.Run("success", func(t *testing.T) {
		ip := m.GetIndexParams(meta.CollID, meta.IndexID)
		assert.Equal(t, 1, len(ip))
	})

	t.Run("not exist", func(t *testing.T) {
		ip := m.GetIndexParams(meta.CollID, meta.IndexID+1)
		assert.Equal(t, 0, len(ip))

		ip = m.GetIndexParams(meta.CollID+1, meta.IndexID)
		assert.Equal(t, 0, len(ip))
	})
}

func TestMeta_GetIndexJob(t *testing.T) {
	m := NewSegmentIndexMeta(nil)
	m.SegmentBuildInfo.Add(&model.SegmentIndex{
		SegmentID:           meta.SegID,
		CollectionID:        meta.CollID,
		PartitionID:         meta.PartID,
		NumRows:             1025,
		IndexID:             meta.IndexID,
		BuildID:             meta.BuildID,
		NodeID:              1,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_Unissued,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      0,
		IndexFileKeys:       nil,
		IndexSerializedSize: 0,
	})

	t.Run("exist", func(t *testing.T) {
		segIndex, exist := m.GetIndexJob(meta.BuildID)
		assert.True(t, exist)
		assert.NotNil(t, segIndex)
	})

	t.Run("not exist", func(t *testing.T) {
		segIndex, exist := m.GetIndexJob(meta.BuildID + 1)
		assert.False(t, exist)
		assert.Nil(t, segIndex)
	})
}

func TestMeta_IsIndexExist(t *testing.T) {
	m := NewSegmentIndexMeta(nil)
	m.Indexes = map[UniqueID]map[UniqueID]*model.Index{
		meta.CollID: {
			meta.IndexID: {
				TenantID:        "",
				CollectionID:    meta.CollID,
				FieldID:         meta.FieldID,
				IndexID:         meta.IndexID,
				IndexName:       meta.IndexName,
				IsDeleted:       false,
				CreateTime:      0,
				TypeParams:      nil,
				IndexParams:     nil,
				IsAutoIndex:     false,
				UserIndexParams: nil,
			},
			meta.IndexID + 1: {
				TenantID:        "",
				CollectionID:    meta.CollID,
				FieldID:         meta.FieldID,
				IndexID:         meta.IndexID + 1,
				IndexName:       "index2",
				IsDeleted:       true,
				CreateTime:      0,
				TypeParams:      nil,
				IndexParams:     nil,
				IsAutoIndex:     false,
				UserIndexParams: nil,
			},
		},
	}

	t.Run("exist", func(t *testing.T) {
		exist := m.IsIndexExist(meta.CollID, meta.IndexID)
		assert.True(t, exist)
	})

	t.Run("not exist", func(t *testing.T) {
		exist := m.IsIndexExist(meta.CollID, meta.IndexID+1)
		assert.False(t, exist)

		exist = m.IsIndexExist(meta.CollID, meta.IndexID+2)
		assert.False(t, exist)

		exist = m.IsIndexExist(meta.CollID+1, meta.IndexID)
		assert.False(t, exist)
	})
}

func updateSegmentIndexMeta(t *testing.T) *IndexMeta {
	sc := catalogmocks.NewGenericCatalog(t)
	catalogmocks.ExpectSaves(sc, metastore.SegmentIndexType, nil)

	indexBuildInfo := NewSegmentIndexBuildInfo()
	indexBuildInfo.Add(&model.SegmentIndex{
		SegmentID:           meta.SegID,
		CollectionID:        meta.CollID,
		PartitionID:         meta.PartID,
		NumRows:             1025,
		IndexID:             meta.IndexID,
		BuildID:             meta.BuildID,
		NodeID:              0,
		IndexVersion:        0,
		IndexState:          commonpb.IndexState_Unissued,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      0,
		IndexFileKeys:       nil,
		IndexSerializedSize: 0,
	})

	m := &IndexMeta{
		Catalog:        sc,
		KeyLock:        lock.NewKeyLock[UniqueID](),
		SegmentIndexes: typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
		Indexes: map[UniqueID]map[UniqueID]*model.Index{
			meta.CollID: {
				meta.IndexID: {
					TenantID:        "",
					CollectionID:    meta.CollID,
					FieldID:         meta.FieldID,
					IndexID:         meta.IndexID,
					IndexName:       meta.IndexName,
					IsDeleted:       false,
					CreateTime:      0,
					TypeParams:      nil,
					IndexParams:     nil,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
			},
		},
		SegmentBuildInfo: indexBuildInfo,
	}
	segIdxes := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	segIdxes.Insert(meta.IndexID, &model.SegmentIndex{
		SegmentID:           meta.SegID,
		CollectionID:        meta.CollID,
		PartitionID:         meta.PartID,
		NumRows:             1025,
		IndexID:             meta.IndexID,
		BuildID:             meta.BuildID,
		NodeID:              0,
		IndexVersion:        0,
		IndexState:          commonpb.IndexState_Unissued,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      0,
		IndexFileKeys:       nil,
		IndexSerializedSize: 0,
	})
	m.SegmentIndexes.Insert(meta.SegID, segIdxes)
	return m
}

func TestMeta_UpdateVersion(t *testing.T) {
	m := updateSegmentIndexMeta(t)
	ec := catalogmocks.NewGenericCatalog(t)
	catalogmocks.ExpectSaves(ec, metastore.SegmentIndexType, errors.New("fail"))

	t.Run("success", func(t *testing.T) {
		err := m.UpdateVersion(meta.BuildID, meta.NodeID)
		assert.NoError(t, err)
	})

	t.Run("fail", func(t *testing.T) {
		m.Catalog = ec
		err := m.UpdateVersion(meta.BuildID, meta.NodeID)
		assert.Error(t, err)
	})

	t.Run("not exist", func(t *testing.T) {
		err := m.UpdateVersion(meta.BuildID+1, meta.NodeID)
		assert.Error(t, err)
	})
}

func TestMeta_FinishTask(t *testing.T) {
	m := updateSegmentIndexMeta(t)

	t.Run("success", func(t *testing.T) {
		err := m.FinishTask(&workerpb.IndexTaskInfo{
			BuildID:        meta.BuildID,
			State:          commonpb.IndexState_Finished,
			IndexFileKeys:  []string{"file1", "file2"},
			SerializedSize: 1024,
			FailReason:     "",
		})
		assert.NoError(t, err)
	})

	t.Run("fail", func(t *testing.T) {
		metakv := mockkv.NewMetaKv(t)
		metakv.EXPECT().Save(mock.Anything, mock.Anything, mock.Anything).Return(errors.New("failed")).Maybe()
		metakv.EXPECT().MultiSave(mock.Anything, mock.Anything).Return(errors.New("failed")).Maybe()
		metakv.EXPECT().MaxTxnOps().Return(128).Maybe()
		metakv.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything).Return(errors.New("failed")).Maybe()
		m.Catalog = &datacoord.Catalog{
			MetaKv: metakv,
		}
		err := m.FinishTask(&workerpb.IndexTaskInfo{
			BuildID:        meta.BuildID,
			State:          commonpb.IndexState_Finished,
			IndexFileKeys:  []string{"file1", "file2"},
			SerializedSize: 1024,
			FailReason:     "",
		})
		assert.Error(t, err)
	})

	t.Run("not exist", func(t *testing.T) {
		err := m.FinishTask(&workerpb.IndexTaskInfo{
			BuildID:        meta.BuildID + 1,
			State:          commonpb.IndexState_Finished,
			IndexFileKeys:  []string{"file1", "file2"},
			SerializedSize: 1024,
			FailReason:     "",
		})
		assert.NoError(t, err)
	})
}

func TestMeta_FinishTaskIndexStorePathVersion(t *testing.T) {
	setup := func(t *testing.T, requested indexpb.IndexStorePathVersion, indexFileKeys []string) *IndexMeta {
		t.Helper()

		sc := catalogmocks.NewGenericCatalog(t)
		sc.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(nil).Maybe()

		segIdx := &model.SegmentIndex{
			SegmentID:             meta.SegID,
			CollectionID:          meta.CollID,
			PartitionID:           meta.PartID,
			NumRows:               1025,
			IndexID:               meta.IndexID,
			BuildID:               meta.BuildID,
			IndexState:            commonpb.IndexState_InProgress,
			IndexFileKeys:         indexFileKeys,
			IndexStorePathVersion: requested,
		}

		indexBuildInfo := NewSegmentIndexBuildInfo()
		indexBuildInfo.Add(model.CloneSegmentIndex(segIdx))

		m := &IndexMeta{
			ctx:              context.Background(),
			Catalog:          sc,
			KeyLock:          lock.NewKeyLock[UniqueID](),
			SegmentIndexes:   typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
			SegmentBuildInfo: indexBuildInfo,
			Indexes: map[UniqueID]map[UniqueID]*model.Index{
				meta.CollID: {
					meta.IndexID: {
						CollectionID: meta.CollID,
						IndexID:      meta.IndexID,
					},
				},
			},
		}

		segIdxes := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
		segIdxes.Insert(meta.IndexID, model.CloneSegmentIndex(segIdx))
		m.SegmentIndexes.Insert(meta.SegID, segIdxes)
		return m
	}

	t.Run("failed result without worker payload preserves dispatched layout", func(t *testing.T) {
		m := setup(t, indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED, nil)
		err := m.FinishTask(&workerpb.IndexTaskInfo{BuildID: meta.BuildID, State: commonpb.IndexState_Failed, FailReason: "worker lost"})
		assert.NoError(t, err)
		stored, ok := m.SegmentBuildInfo.Get(meta.BuildID)
		assert.True(t, ok)
		assert.Equal(t, commonpb.IndexState_Failed, stored.IndexState)
		assert.Equal(t, indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED, stored.IndexStorePathVersion)
	})

	t.Run("segment rooted result cannot fall back to older layouts", func(t *testing.T) {
		for _, actual := range []indexpb.IndexStorePathVersion{0, 1} {
			m := setup(t, indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED, nil)
			err := m.FinishTask(&workerpb.IndexTaskInfo{
				BuildID: meta.BuildID, State: commonpb.IndexState_Finished,
				IndexFileKeys: []string{"index.bin"}, IndexStorePathVersion: actual,
			})
			assert.Error(t, err)
			stored, ok := m.SegmentBuildInfo.Get(meta.BuildID)
			assert.True(t, ok)
			assert.Equal(t, commonpb.IndexState_InProgress, stored.IndexState)
		}
	})

	t.Run("actual lower than requested persists actual version", func(t *testing.T) {
		m := setup(t, indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED, []string{"old-file"})

		err := m.FinishTask(&workerpb.IndexTaskInfo{
			BuildID:               meta.BuildID,
			State:                 commonpb.IndexState_Finished,
			IndexFileKeys:         []string{"file1", "file2"},
			EncryptionState:       indexpb.IndexEncryptionState_INDEX_ENCRYPTION_PLAIN,
			IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_BUILD_ROOTED,
		})
		assert.NoError(t, err)

		segIdx, ok := m.SegmentBuildInfo.Get(meta.BuildID)
		assert.True(t, ok)
		assert.Equal(t, indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_BUILD_ROOTED, segIdx.IndexStorePathVersion)
		assert.Equal(t, []string{"file1", "file2"}, segIdx.IndexFileKeys)
		assert.Equal(t, indexpb.IndexEncryptionState_INDEX_ENCRYPTION_PLAIN, segIdx.EncryptionState)
	})

	t.Run("actual higher than requested returns error and leaves metadata unchanged", func(t *testing.T) {
		m := setup(t, indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_BUILD_ROOTED, []string{"old-file"})

		err := m.FinishTask(&workerpb.IndexTaskInfo{
			BuildID:               meta.BuildID,
			State:                 commonpb.IndexState_Finished,
			IndexFileKeys:         []string{"file1", "file2"},
			IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED,
		})
		assert.Error(t, err)

		segIdx, ok := m.SegmentBuildInfo.Get(meta.BuildID)
		assert.True(t, ok)
		assert.Equal(t, indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_BUILD_ROOTED, segIdx.IndexStorePathVersion)
		assert.Equal(t, []string{"old-file"}, segIdx.IndexFileKeys)
		assert.Equal(t, commonpb.IndexState_InProgress, segIdx.IndexState)
	})
}

func TestMeta_BuildIndex(t *testing.T) {
	m := updateSegmentIndexMeta(t)
	ec := catalogmocks.NewGenericCatalog(t)
	catalogmocks.ExpectSaves(ec, metastore.SegmentIndexType, errors.New("fail"))

	t.Run("success", func(t *testing.T) {
		err := m.BuildIndex(meta.BuildID)
		assert.NoError(t, err)
	})

	t.Run("fail", func(t *testing.T) {
		m.Catalog = ec
		err := m.BuildIndex(meta.BuildID)
		assert.Error(t, err)
	})

	t.Run("not exist", func(t *testing.T) {
		err := m.BuildIndex(meta.BuildID + 1)
		assert.Error(t, err)
	})
}

// see also: https://github.com/milvus-io/milvus/issues/21660
func TestUpdateSegmentIndexNotExists(t *testing.T) {
	m := NewSegmentIndexMeta(nil)
	assert.NotPanics(t, func() {
		m.updateSegmentIndex(&model.SegmentIndex{
			SegmentID: 1,
			IndexID:   2,
		})
	})

	assert.Equal(t, 1, m.SegmentIndexes.Len())
	segmentIdx, ok := m.SegmentIndexes.Get(1)
	assert.True(t, ok)
	assert.Equal(t, 1, segmentIdx.Len())
	_, ok = segmentIdx.Get(2)
	assert.True(t, ok)
}

func TestMeta_DeleteTask_Error(t *testing.T) {
	m := NewSegmentIndexMeta(nil)
	t.Run("segment index not found", func(t *testing.T) {
		err := m.DeleteTask(meta.BuildID)
		assert.NoError(t, err)
	})

	t.Run("segment update failed", func(t *testing.T) {
		ec := catalogmocks.NewGenericCatalog(t)
		catalogmocks.ExpectSaves(ec, metastore.SegmentIndexType, errors.New("fail"))
		m.Catalog = ec

		m.SegmentBuildInfo.Add(&model.SegmentIndex{
			BuildID:      meta.BuildID,
			SegmentID:    meta.SegID,
			PartitionID:  meta.PartID,
			CollectionID: meta.CollID,
		})

		err := m.DeleteTask(meta.BuildID)
		assert.Error(t, err)
	})
}

func TestMeta_GetFieldIndexes(t *testing.T) {
	m := NewSegmentIndexMeta(nil)
	m.Indexes = map[UniqueID]map[UniqueID]*model.Index{
		meta.CollID: {
			meta.IndexID: {
				TenantID:        "",
				CollectionID:    meta.CollID,
				FieldID:         meta.FieldID,
				IndexID:         meta.IndexID,
				IndexName:       meta.IndexName,
				IsDeleted:       true,
				CreateTime:      0,
				TypeParams:      nil,
				IndexParams:     nil,
				IsAutoIndex:     false,
				UserIndexParams: nil,
			},
			meta.IndexID + 1: {
				TenantID:        "",
				CollectionID:    meta.CollID,
				FieldID:         meta.FieldID,
				IndexID:         meta.IndexID + 1,
				IndexName:       meta.IndexName,
				IsDeleted:       false,
				CreateTime:      0,
				TypeParams:      nil,
				IndexParams:     nil,
				IsAutoIndex:     false,
				UserIndexParams: nil,
			},
			meta.IndexID + 2: {
				TenantID:        "",
				CollectionID:    meta.CollID,
				FieldID:         meta.FieldID + 2,
				IndexID:         meta.IndexID + 2,
				IndexName:       meta.IndexName + "2",
				IsDeleted:       false,
				CreateTime:      0,
				TypeParams:      nil,
				IndexParams:     nil,
				IsAutoIndex:     false,
				UserIndexParams: nil,
			},
		},
	}

	indexes := m.GetFieldIndexes(meta.CollID, meta.FieldID, "")
	assert.Equal(t, 1, len(indexes))
	assert.Equal(t, meta.IndexName, indexes[0].IndexName)
}

func TestRemoveIndex(t *testing.T) {
	t.Run("drop index fail", func(t *testing.T) {
		expectedErr := errors.New("error")
		catalog := catalogmocks.NewGenericCatalog(t)
		catalog.EXPECT().
			Update(mock.Anything, catalogmocks.DropOf(metastore.IndexType)).
			Return(expectedErr)

		m := NewSegmentIndexMeta(catalog)
		err := m.RemoveIndex(context.TODO(), meta.CollID, meta.IndexID)
		assert.Error(t, err)
		assert.EqualError(t, err, "error")
	})

	t.Run("remove index ok", func(t *testing.T) {
		catalog := catalogmocks.NewGenericCatalog(t)
		catalog.EXPECT().
			Update(mock.Anything, catalogmocks.DropOf(metastore.IndexType)).
			Return(nil)

		m := &IndexMeta{
			Catalog: catalog,
			Indexes: map[int64]map[int64]*model.Index{
				meta.CollID: {
					meta.IndexID: &model.Index{},
				},
			},
		}

		err := m.RemoveIndex(context.TODO(), meta.CollID, meta.IndexID)
		assert.NoError(t, err)
		assert.Equal(t, len(m.Indexes), 0)
	})
}

func TestRemoveSegmentIndex(t *testing.T) {
	t.Run("drop no exist segment index", func(t *testing.T) {
		catalog := catalogmocks.NewGenericCatalog(t)
		m := NewSegmentIndexMeta(catalog)
		err := m.RemoveSegmentIndex(context.TODO(), 0)

		assert.NoError(t, err)
	})

	t.Run("drop segment index fail", func(t *testing.T) {
		expectedErr := errors.New("error")
		catalog := catalogmocks.NewGenericCatalog(t)
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(nil)
		catalog.EXPECT().
			Update(mock.Anything, catalogmocks.DropOf(metastore.SegmentIndexType)).
			Return(expectedErr)
		m := NewSegmentIndexMeta(catalog)
		err := m.AddSegmentIndex(context.TODO(), &model.SegmentIndex{
			SegmentID:    3,
			CollectionID: 1,
			PartitionID:  2,
			NumRows:      1024,
			IndexID:      1,
			BuildID:      4,
		})
		assert.NoError(t, err)

		err = m.RemoveSegmentIndex(context.TODO(), 4)
		assert.Error(t, err)
		assert.EqualError(t, err, "error")
	})

	t.Run("remove segment index ok", func(t *testing.T) {
		catalog := catalogmocks.NewGenericCatalog(t)
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(nil)
		catalog.EXPECT().
			Update(mock.Anything, catalogmocks.DropOf(metastore.SegmentIndexType)).
			Return(nil)

		m := NewSegmentIndexMeta(catalog)
		err := m.AddSegmentIndex(context.TODO(), &model.SegmentIndex{
			SegmentID:    3,
			CollectionID: 1,
			PartitionID:  2,
			NumRows:      1024,
			IndexID:      1,
			BuildID:      4,
		})
		assert.NoError(t, err)

		err = m.RemoveSegmentIndex(context.TODO(), 4)
		assert.NoError(t, err)

		assert.Equal(t, 0, m.SegmentIndexes.Len())
		assert.Equal(t, len(m.SegmentBuildInfo.List()), 0)
	})
}

func TestRemoveSegmentIndexConcurrentCreateDifferentIndex(t *testing.T) {
	ctx := context.Background()
	catalog := datacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
	m := NewSegmentIndexMeta(catalog)
	old := &model.SegmentIndex{
		CollectionID: 1, PartitionID: 2, SegmentID: 3, IndexID: 4, BuildID: 5,
		IndexState: commonpb.IndexState_Finished,
	}
	definition := &model.Index{CollectionID: 1, FieldID: 100, IndexID: 4, IndexName: "idx"}
	require.NoError(t, m.CreateIndex(ctx, definition))
	require.NoError(t, m.AddSegmentIndex(ctx, old))
	require.NoError(t, m.MarkIndexAsDeleted(ctx, old.CollectionID, []int64{old.IndexID}))

	// Dropping a definition allows a new index on the same field before GC
	// removes the old segment record. The new index has different IDs.
	indexID, _, err := m.PlanCreateIndex(context.Background(), &indexpb.CreateIndexRequest{
		CollectionID: 1, FieldID: 100, IndexName: "idx",
	}, "f100", false, false)
	require.NoError(t, err)
	require.Zero(t, indexID)
	definition = model.CloneIndex(definition)
	definition.IndexID = 6
	require.NoError(t, m.CreateIndex(ctx, definition))
	created := &model.SegmentIndex{
		CollectionID: 1, PartitionID: 2, SegmentID: 3, IndexID: 6, BuildID: 7,
		IndexState: commonpb.IndexState_Unissued,
	}

	type segmentIndexMap = typeutil.ConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]]
	createdDone := make(chan struct{})
	var createErr error
	var remove func(*segmentIndexMap, UniqueID)
	patch := mockey.Mock((*segmentIndexMap).Remove).Origin(&remove).To(
		func(indexes *segmentIndexMap, segmentID UniqueID) {
			if indexes == m.SegmentIndexes && segmentID == old.SegmentID {
				// GC has decided the segment's index map is empty. Give the
				// inspector a chance to install a new index before removing it.
				go func() {
					createErr = m.AddSegmentIndex(ctx, created)
					close(createdDone)
				}()
				select {
				case <-createdDone:
				case <-time.After(100 * time.Millisecond):
					// With serialization, creation waits for GC to finish.
				}
			}
			remove(indexes, segmentID)
		}).Build()
	defer patch.UnPatch()

	require.NoError(t, m.RemoveSegmentIndex(ctx, old.BuildID))
	select {
	case <-createdDone:
	case <-time.After(5 * time.Second):
		t.Fatal("new index creation did not finish after GC")
	}
	require.NoError(t, createErr)
	rows, err := metastore.ListSegmentIndexes(ctx, catalog, old.CollectionID)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	assert.Equal(t, created.BuildID, rows[0].BuildID)
	_, exists := m.GetIndexJob(old.BuildID)
	assert.False(t, exists)
	_, exists = m.GetIndexJob(created.BuildID)
	assert.True(t, exists)
	current := m.GetSegmentIndexSummaries(created.CollectionID, created.SegmentID)
	require.Contains(t, current, created.IndexID, "GC must not discard the new index's segment mapping")
	assert.Equal(t, created.BuildID, current[created.IndexID].BuildID)
}

func TestSegmentIndexMapUpdatesDoNotBlockOtherSegments(t *testing.T) {
	ctx := context.Background()
	catalog := datacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
	m := NewSegmentIndexMeta(catalog)
	first := &model.SegmentIndex{CollectionID: 1, SegmentID: 2, IndexID: 3, BuildID: 4}
	other := &model.SegmentIndex{CollectionID: 1, SegmentID: 5, IndexID: 3, BuildID: 6}
	require.NoError(t, m.AddSegmentIndex(ctx, first))

	type segmentIndexMap = typeutil.ConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]]
	otherDone := make(chan struct{})
	var otherErr error
	var published, completedBeforeRemoval bool
	var remove func(*segmentIndexMap, UniqueID)
	patch := mockey.Mock((*segmentIndexMap).Remove).Origin(&remove).To(
		func(indexes *segmentIndexMap, segmentID UniqueID) {
			if indexes == m.SegmentIndexes && segmentID == first.SegmentID {
				// Pause GC while it holds the map lock for the first segment.
				// All three map-update paths must still progress for another.
				go func() {
					defer close(otherDone)
					if otherErr = m.AddSegmentIndex(ctx, other); otherErr != nil {
						return
					}
					m.KeyLock.Lock(other.BuildID)
					other = model.CloneSegmentIndex(other)
					other.ManifestPublished = true
					m.updateSegmentIndex(other)
					m.KeyLock.Unlock(other.BuildID)
					record, ok := m.GetIndexJob(other.BuildID)
					published = ok && record.ManifestPublished
					otherErr = m.RemoveSegmentIndex(ctx, other.BuildID)
				}()
				select {
				case <-otherDone:
					completedBeforeRemoval = true
				case <-time.After(5 * time.Second):
					// Let GC finish so a blocked worker can also exit.
				}
			}
			remove(indexes, segmentID)
		}).Build()
	defer patch.UnPatch()

	require.NoError(t, m.RemoveSegmentIndex(ctx, first.BuildID))
	select {
	case <-otherDone:
	case <-time.After(5 * time.Second):
		t.Fatal("updates to the other segment did not finish")
	}
	require.NoError(t, otherErr)
	assert.True(t, published)
	assert.True(t, completedBeforeRemoval, "one segment's GC must not block another segment's map updates")
	assert.Zero(t, m.SegmentIndexes.Len())
	assert.Empty(t, m.SegmentBuildInfo.List())
}

func TestIndexMeta_GetUnindexedSegments(t *testing.T) {
	catalog := &datacoord.Catalog{MetaKv: mockkv.NewMetaKv(t)}
	im := createIndexMeta(catalog)

	// normal case
	segmentIDs := make([]int64, 0, 11)
	for i := 0; i <= 10; i++ {
		segmentIDs = append(segmentIDs, meta.SegID+int64(i))
	}
	unindexed := im.GetUnindexedSegments(meta.CollID, segmentIDs)
	assert.Equal(t, 8, len(unindexed))

	// no index
	unindexed = im.GetUnindexedSegments(meta.CollID+1, segmentIDs)
	assert.Equal(t, 0, len(unindexed))
}

func TestIndexMeta_GetUnIndexedSegmentIDsForIndexTask(t *testing.T) {
	const (
		segWithNoIndex       = UniqueID(1000)
		segWithPartialIndex  = UniqueID(1001)
		segWithCompleteIndex = UniqueID(1002)
	)
	m := &IndexMeta{
		SegmentIndexes: typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
		Indexes: map[UniqueID]map[UniqueID]*model.Index{
			meta.CollID: {
				meta.IndexID: {
					CollectionID: meta.CollID,
					FieldID:      meta.FieldID,
					IndexID:      meta.IndexID,
				},
				meta.IndexID + 1: {
					CollectionID: meta.CollID,
					FieldID:      meta.FieldID + 1,
					IndexID:      meta.IndexID + 1,
				},
			},
			meta.CollID + 1: {
				meta.IndexID + 2: {
					CollectionID: meta.CollID + 1,
					FieldID:      meta.FieldID + 2,
					IndexID:      meta.IndexID + 2,
				},
			},
			meta.CollID + 3: {
				meta.IndexID + 3: {
					CollectionID: meta.CollID + 3,
					FieldID:      meta.FieldID + 3,
					IndexID:      meta.IndexID + 3,
					IsDeleted:    true,
				},
			},
		},
	}
	partial := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	partial.Insert(meta.IndexID, &model.SegmentIndex{
		CollectionID: meta.CollID,
		SegmentID:    segWithPartialIndex,
		IndexID:      meta.IndexID,
	})
	m.SegmentIndexes.Insert(segWithPartialIndex, partial)
	complete := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	complete.Insert(meta.IndexID, &model.SegmentIndex{
		CollectionID: meta.CollID,
		SegmentID:    segWithCompleteIndex,
		IndexID:      meta.IndexID,
	})
	complete.Insert(meta.IndexID+1, &model.SegmentIndex{
		CollectionID: meta.CollID,
		SegmentID:    segWithCompleteIndex,
		IndexID:      meta.IndexID + 1,
	})
	m.SegmentIndexes.Insert(segWithCompleteIndex, complete)

	unindexed := m.GetUnIndexedSegmentIDsForIndexTask(meta.CollID, []UniqueID{
		segWithNoIndex,
		segWithPartialIndex,
		segWithCompleteIndex,
	})
	assert.True(t, unindexed.Contain(segWithNoIndex))
	assert.True(t, unindexed.Contain(segWithPartialIndex))
	assert.False(t, unindexed.Contain(segWithCompleteIndex))

	unindexed = m.GetUnIndexedSegmentIDsForIndexTask(meta.CollID+2, []UniqueID{segWithNoIndex})
	assert.Empty(t, unindexed)

	unindexed = m.GetUnIndexedSegmentIDsForIndexTask(meta.CollID+3, []UniqueID{segWithNoIndex})
	assert.Empty(t, unindexed)
}

func TestBuildIndexTaskStatsJSON(t *testing.T) {
	im := &IndexMeta{SegmentBuildInfo: NewSegmentIndexBuildInfo()}
	si1 := &model.SegmentIndex{
		BuildID:             1,
		CollectionID:        100,
		SegmentID:           1000,
		IndexID:             10,
		IndexState:          commonpb.IndexState_Finished,
		FailReason:          "",
		IndexSerializedSize: 1024,
		IndexVersion:        1,
		CreatedUTCTime:      uint64(time.Now().Unix()),
	}
	si2 := &model.SegmentIndex{
		BuildID:             2,
		CollectionID:        101,
		SegmentID:           1001,
		IndexID:             11,
		IndexState:          commonpb.IndexState_Finished,
		FailReason:          "",
		IndexSerializedSize: 2048,
		IndexVersion:        1,
		CreatedUTCTime:      uint64(time.Now().Unix()),
	}

	actualJSON := im.TaskStatsJSON()
	assert.Equal(t, "[]", actualJSON)

	im.SegmentBuildInfo.Add(si1)
	im.SegmentBuildInfo.Add(si2)

	assert.Equal(t, 2, len(im.SegmentBuildInfo.List()))
	ret1, ok := im.SegmentBuildInfo.Get(si1.BuildID)
	assert.True(t, ok)
	assert.EqualValues(t, si1, ret1)

	expectedTasks := []*metricsinfo.IndexTaskStats{
		newIndexTaskStats(si1),
		newIndexTaskStats(si2),
	}
	expectedJSON, err := json.Marshal(expectedTasks)
	assert.NoError(t, err)

	actualJSON = im.TaskStatsJSON()
	assert.JSONEq(t, string(expectedJSON), actualJSON)

	im.SegmentBuildInfo.Remove(si1.BuildID)
	assert.Equal(t, 1, len(im.SegmentBuildInfo.List()))
}

func TestSegmentSummaryRetirementUpdatesTaskStats(t *testing.T) {
	newSummaryMeta := func(t *testing.T) *IndexMeta {
		t.Helper()
		_, dm, err := NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		require.True(t, dm.IndexMeta.UsesSegmentSummaries())
		return dm.IndexMeta
	}
	retire := func(t *testing.T, im *IndexMeta, build *model.SegmentIndex, mut meta.SegmentIndexMutation) {
		t.Helper()
		im.KeyLock.Lock(build.BuildID)
		defer im.KeyLock.Unlock(build.BuildID)
		before := im.SegmentBuildInfo.GetTaskStats()
		staged, err := im.stageSegmentIndexMutation(mut)
		require.NoError(t, err)
		require.Equal(t, before, im.SegmentBuildInfo.GetTaskStats())
		_, ok := im.SegmentBuildInfo.Get(build.BuildID)
		require.True(t, ok)
		slots, ok := im.SegmentIndexes.Get(build.SegmentID)
		require.True(t, ok)
		require.True(t, slots.Contain(build.IndexID))

		observe := staged.Install()
		observe()
		_, ok = im.SegmentBuildInfo.Get(build.BuildID)
		require.False(t, ok)
		require.False(t, im.SegmentIndexes.Contain(build.SegmentID))
	}

	t.Run("upsert", func(t *testing.T) {
		im := newSummaryMeta(t)
		build := &model.SegmentIndex{CollectionID: 1, SegmentID: 2, IndexID: 3, BuildID: 4, NodeID: 5, IndexState: commonpb.IndexState_InProgress}
		im.updateSegmentIndex(build)
		stats := im.SegmentBuildInfo.GetTaskStats()
		require.Len(t, stats, 1)
		require.Equal(t, commonpb.IndexState_InProgress.String(), stats[0].IndexState)
		retire(t, im, build, meta.SegmentIndexMutation{
			Type: meta.SegmentIndexUpsert, SegmentID: build.SegmentID, BuildID: build.BuildID,
			FinishedTask: &workerpb.IndexTaskInfo{BuildID: build.BuildID, State: commonpb.IndexState_Finished},
		})
		var tasks []metricsinfo.IndexTaskStats
		require.NoError(t, json.Unmarshal([]byte(im.TaskStatsJSON()), &tasks))
		require.Len(t, tasks, 1)
		require.Equal(t, build.BuildID, tasks[0].BuildID)
		require.Equal(t, build.NodeID, tasks[0].NodeID)
		require.Equal(t, commonpb.IndexState_Finished.String(), tasks[0].IndexState)
	})
	t.Run("backfill", func(t *testing.T) {
		im := newSummaryMeta(t)
		build := &model.SegmentIndex{CollectionID: 1, SegmentID: 2, IndexID: 3, BuildID: 4, IndexState: commonpb.IndexState_Finished}
		require.NoError(t, im.CreateIndex(t.Context(), &model.Index{CollectionID: build.CollectionID, IndexID: build.IndexID}))
		im.updateSegmentIndex(build)
		// Newer tasks have already evicted the historical build from the LRU.
		for i := range taskStatsLRUCapacity {
			im.SegmentBuildInfo.RecordTaskStats(&model.SegmentIndex{BuildID: build.BuildID + 1 + int64(i), IndexState: commonpb.IndexState_InProgress})
		}
		before := im.SegmentBuildInfo.GetTaskStats()
		require.Len(t, before, taskStatsLRUCapacity)
		mut := meta.SegmentIndexMutation{Type: meta.SegmentIndexBackfill, SegmentID: build.SegmentID, BuildID: build.BuildID}
		retire(t, im, build, mut)
		require.Equal(t, before, im.SegmentBuildInfo.GetTaskStats(), "migration must preserve all recent task statistics")

		im.KeyLock.Lock(build.BuildID)
		defer im.KeyLock.Unlock(build.BuildID)
		_, err := im.stageSegmentIndexMutation(mut)
		require.ErrorIs(t, err, meta.ErrSegmentIndexBackfillSkipped)
		require.Equal(t, before, im.SegmentBuildInfo.GetTaskStats(), "repeated backfill must also leave the LRU untouched")
	})
}

func TestSegmentBuildInfo_AddForRecovery(t *testing.T) {
	t.Run("lru not full, all states inserted", func(t *testing.T) {
		info := NewSegmentIndexBuildInfo()
		finished := &model.SegmentIndex{BuildID: 1, IndexState: commonpb.IndexState_Finished}
		inProgress := &model.SegmentIndex{BuildID: 2, IndexState: commonpb.IndexState_InProgress}

		info.AddForRecovery(finished)
		info.AddForRecovery(inProgress)

		assert.Equal(t, 2, len(info.List()))
		assert.Equal(t, 2, len(info.GetTaskStats()))
	})

	t.Run("lru full, finished tasks skipped", func(t *testing.T) {
		info := NewSegmentIndexBuildInfo()
		// Fill the LRU to capacity with in-progress tasks.
		for i := int64(0); i < taskStatsLRUCapacity; i++ {
			info.AddForRecovery(&model.SegmentIndex{BuildID: i, IndexState: commonpb.IndexState_InProgress})
		}
		assert.Equal(t, taskStatsLRUCapacity, info.taskStats.Len())

		// A finished task should be skipped when LRU is full.
		finished := &model.SegmentIndex{BuildID: taskStatsLRUCapacity + 1, IndexState: commonpb.IndexState_Finished}
		info.AddForRecovery(finished)

		_, ok := info.Get(finished.BuildID)
		assert.True(t, ok, "buildID2SegmentIndex should still contain the entry")
		assert.Equal(t, taskStatsLRUCapacity, info.taskStats.Len(), "LRU size should not grow")
	})

	t.Run("lru full, unfinished tasks still inserted", func(t *testing.T) {
		info := NewSegmentIndexBuildInfo()
		for i := int64(0); i < taskStatsLRUCapacity; i++ {
			info.AddForRecovery(&model.SegmentIndex{BuildID: i, IndexState: commonpb.IndexState_InProgress})
		}
		assert.Equal(t, taskStatsLRUCapacity, info.taskStats.Len())

		// An unfinished task should still be inserted (evicting the oldest).
		unissued := &model.SegmentIndex{BuildID: taskStatsLRUCapacity + 1, IndexState: commonpb.IndexState_Unissued}
		info.AddForRecovery(unissued)

		_, ok := info.Get(unissued.BuildID)
		assert.True(t, ok)
		// LRU size stays at capacity because the oldest entry was evicted.
		assert.Equal(t, taskStatsLRUCapacity, info.taskStats.Len())
	})
}

func TestMeta_GetIndexJSON(t *testing.T) {
	m := &IndexMeta{
		Indexes: map[UniqueID]map[UniqueID]*model.Index{
			1: {
				1: &model.Index{
					CollectionID: 1,
					FieldID:      1,
					IndexID:      1,
					IndexName:    "index1",
					IsDeleted:    false,
					TypeParams: []*commonpb.KeyValuePair{
						{
							Key:   "param1",
							Value: "value1",
						},
					},
					IndexParams: []*commonpb.KeyValuePair{
						{
							Key:   "param1",
							Value: "value1",
						},
					},
					IsAutoIndex: true,
					UserIndexParams: []*commonpb.KeyValuePair{
						{
							Key:   "param1",
							Value: "value1",
						},
					},
				},
			},
		},
	}

	actualJSON := m.GetIndexJSON(0)
	var actualIndex []*metricsinfo.Index
	err := json.Unmarshal([]byte(actualJSON), &actualIndex)
	assert.NoError(t, err)
	assert.Equal(t, int64(1), actualIndex[0].CollectionID)
	assert.Equal(t, int64(1), actualIndex[0].FieldID)
	assert.Equal(t, int64(1), actualIndex[0].IndexID)
	assert.Equal(t, map[string]string{"param1": "value1"}, actualIndex[0].IndexParams)
	assert.Equal(t, map[string]string{"param1": "value1"}, actualIndex[0].UserIndexParams)
}

func TestMeta_GetSegmentIndexStatus(t *testing.T) {
	var (
		collID  = UniqueID(1)
		partID  = UniqueID(2)
		indexID = UniqueID(10)
		fieldID = UniqueID(100)
		segID   = UniqueID(1000)
		buildID = UniqueID(10000)
	)

	m := &IndexMeta{}
	m.Indexes = map[UniqueID]map[UniqueID]*model.Index{
		collID: {
			indexID: {
				CollectionID: collID,
				FieldID:      fieldID,
				IndexID:      indexID,
				IndexName:    "test_index",
				IsDeleted:    false,
			},
		},
	}
	m.SegmentIndexes = typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]]()
	segIdx := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	segIdx.Insert(indexID, &model.SegmentIndex{
		SegmentID:           segID,
		CollectionID:        collID,
		PartitionID:         partID,
		NumRows:             10250,
		IndexID:             indexID,
		BuildID:             buildID,
		NodeID:              1,
		IndexVersion:        0,
		IndexState:          commonpb.IndexState_Finished,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      12,
		IndexFileKeys:       nil,
		IndexSerializedSize: 0,
	})
	m.SegmentIndexes.Insert(segID, segIdx)

	t.Run("index exists", func(t *testing.T) {
		isIndexed, segmentIndexes := m.GetSegmentIndexedFields(collID, segID)
		assert.True(t, isIndexed)
		assert.Len(t, segmentIndexes, 1)
		assert.Equal(t, indexID, segmentIndexes[0].IndexID)
		assert.Equal(t, buildID, segmentIndexes[0].BuildID)
	})

	t.Run("index does not exist", func(t *testing.T) {
		isIndexed, segmentIndexes := m.GetSegmentIndexedFields(collID+1, segID)
		assert.False(t, isIndexed)
		assert.Empty(t, segmentIndexes)
	})

	t.Run("segment does not exist", func(t *testing.T) {
		isIndexed, segmentIndexes := m.GetSegmentIndexedFields(collID, segID+1)
		assert.False(t, isIndexed)
		assert.Empty(t, segmentIndexes)
	})
}

func TestCheckParams(t *testing.T) {
	t.Run("same params without warmup", func(t *testing.T) {
		fieldIndex := &model.Index{
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.DimKey, Value: "128"},
			},
			UserIndexParams: []*commonpb.KeyValuePair{
				{Key: common.MetricTypeKey, Value: "L2"},
				{Key: common.IndexTypeKey, Value: "HNSW"},
			},
		}
		req := &indexpb.CreateIndexRequest{
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.DimKey, Value: "128"},
			},
			UserIndexParams: []*commonpb.KeyValuePair{
				{Key: common.MetricTypeKey, Value: "L2"},
				{Key: common.IndexTypeKey, Value: "HNSW"},
			},
		}
		assert.True(t, checkParams(context.Background(), fieldIndex, req))
	})

	t.Run("same params with warmup in request only", func(t *testing.T) {
		// This test verifies the fix for the idempotency bug
		// When index is created, WarmupKey is removed from stored TypeParams
		// But when checking idempotency, WarmupKey should also be ignored in request
		fieldIndex := &model.Index{
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.DimKey, Value: "128"},
				// Note: WarmupKey is NOT in stored TypeParams because it was removed during CreateIndex
			},
			UserIndexParams: []*commonpb.KeyValuePair{
				{Key: common.MetricTypeKey, Value: "L2"},
				{Key: common.IndexTypeKey, Value: "HNSW"},
			},
		}
		req := &indexpb.CreateIndexRequest{
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.DimKey, Value: "128"},
				{Key: common.WarmupKey, Value: "sync"}, // WarmupKey in request should be ignored
			},
			UserIndexParams: []*commonpb.KeyValuePair{
				{Key: common.MetricTypeKey, Value: "L2"},
				{Key: common.IndexTypeKey, Value: "HNSW"},
			},
		}
		// Before fix: this would return false because len(metaTypeParams) != len(reqTypeParams)
		// After fix: this should return true because WarmupKey is filtered from both
		assert.True(t, checkParams(context.Background(), fieldIndex, req))
	})

	t.Run("same params with warmup in different order", func(t *testing.T) {
		fieldIndex := &model.Index{
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.DimKey, Value: "128"},
			},
			UserIndexParams: []*commonpb.KeyValuePair{
				{Key: common.MetricTypeKey, Value: "L2"},
				{Key: common.IndexTypeKey, Value: "HNSW"},
			},
		}
		req := &indexpb.CreateIndexRequest{
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.WarmupKey, Value: "sync"},
				{Key: common.DimKey, Value: "128"},
			},
			UserIndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "HNSW"},
				{Key: common.MetricTypeKey, Value: "L2"},
			},
		}
		assert.True(t, checkParams(context.Background(), fieldIndex, req))
	})

	t.Run("different params", func(t *testing.T) {
		fieldIndex := &model.Index{
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.DimKey, Value: "128"},
			},
			UserIndexParams: []*commonpb.KeyValuePair{
				{Key: common.MetricTypeKey, Value: "L2"},
				{Key: common.IndexTypeKey, Value: "HNSW"},
			},
		}
		req := &indexpb.CreateIndexRequest{
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.DimKey, Value: "256"}, // Different dimension
			},
			UserIndexParams: []*commonpb.KeyValuePair{
				{Key: common.MetricTypeKey, Value: "L2"},
				{Key: common.IndexTypeKey, Value: "HNSW"},
			},
		}
		assert.False(t, checkParams(context.Background(), fieldIndex, req))
	})

	t.Run("mmap enabled should be ignored", func(t *testing.T) {
		fieldIndex := &model.Index{
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.DimKey, Value: "128"},
			},
			UserIndexParams: []*commonpb.KeyValuePair{
				{Key: common.MetricTypeKey, Value: "L2"},
				{Key: common.IndexTypeKey, Value: "HNSW"},
			},
		}
		req := &indexpb.CreateIndexRequest{
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.DimKey, Value: "128"},
				{Key: common.MmapEnabledKey, Value: "true"},
			},
			UserIndexParams: []*commonpb.KeyValuePair{
				{Key: common.MetricTypeKey, Value: "L2"},
				{Key: common.IndexTypeKey, Value: "HNSW"},
			},
		}
		assert.True(t, checkParams(context.Background(), fieldIndex, req))
	})
}

// TestStoredIndexFilesSizeMetric exercises the stored_index_files_size gauge
// invariants (issue #49024).
func TestStoredIndexFilesSizeMetric(t *testing.T) {
	var (
		collID  = UniqueID(1)
		partID  = UniqueID(2)
		indexID = UniqueID(10)
		segID   = UniqueID(1000)
		buildID = UniqueID(10000)
	)
	collIDLabel := fmt.Sprintf("%d", collID)
	var serializedSize uint64 = 4096

	// newMeta registers the field index through updateCollectionIndex, as
	// CreateIndex and reload do, so the stored-size aggregate tracks it.
	newMeta := func(t *testing.T) (*IndexMeta, *catalogmocks.GenericCatalog) {
		metrics.DataCoordStoredIndexFilesSize.Reset()
		catalog := catalogmocks.NewGenericCatalog(t)
		m := NewSegmentIndexMeta(catalog)
		m.updateCollectionIndex(&model.Index{CollectionID: collID, IndexID: indexID})
		return m, catalog
	}
	// setup adds one in-progress segment index (size=0).
	setup := func(t *testing.T) (*IndexMeta, *catalogmocks.GenericCatalog) {
		m, catalog := newMeta(t)
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(nil)
		m.updateSegmentIndex(&model.SegmentIndex{
			SegmentID:           segID,
			CollectionID:        collID,
			PartitionID:         partID,
			NumRows:             1025,
			IndexID:             indexID,
			BuildID:             buildID,
			IndexState:          commonpb.IndexState_InProgress,
			IndexSerializedSize: 0,
		})
		return m, catalog
	}
	finish := func(t *testing.T, m *IndexMeta, size uint64) {
		require.NoError(t, m.FinishTask(&workerpb.IndexTaskInfo{
			BuildID:        buildID,
			State:          commonpb.IndexState_Finished,
			IndexFileKeys:  []string{"file1", "file2"},
			SerializedSize: size,
		}))
	}
	// gauge reads the series without creating it; an absent series reads 0.
	gauge := func(t *testing.T) float64 {
		return float64(storedIndexSizeSeries(t)[collID])
	}

	// FinishTask must add the real serialized size (not 0 from stale pointer).
	t.Run("FinishTask adds real serialized size", func(t *testing.T) {
		m, _ := setup(t)
		finish(t, m, serializedSize)
		assert.Equal(t, float64(serializedSize), gauge(t),
			"metric should equal serialized size after FinishTask")
	})

	// Segment dropped (e.g. compaction) while the index definition is still
	// alive. RemoveSegmentIndex is the only place the size gets reclaimed.
	t.Run("RemoveSegmentIndex subtracts when index alive (segment drop)", func(t *testing.T) {
		m, catalog := setup(t)
		catalog.EXPECT().Update(mock.Anything, catalogmocks.DropOf(metastore.SegmentIndexType)).Return(nil)
		finish(t, m, serializedSize)
		assert.NoError(t, m.RemoveSegmentIndex(context.TODO(), buildID))
		assert.Equal(t, float64(0), gauge(t),
			"RemoveSegmentIndex must subtract when index definition is still alive")
	})

	// Retry idempotency: calling FinishTask twice with the same size must not
	// double-count the metric.
	t.Run("FinishTask retry is idempotent", func(t *testing.T) {
		m, _ := setup(t)
		for i := 0; i < 2; i++ {
			finish(t, m, serializedSize)
		}
		assert.Equal(t, float64(serializedSize), gauge(t),
			"metric must equal serialized size exactly once, not doubled")
	})

	// Index version upgrade: FinishTask called again with a different size
	// should adjust the metric by the delta.
	t.Run("FinishTask with new size adjusts metric by delta", func(t *testing.T) {
		m, _ := setup(t)
		finish(t, m, serializedSize)
		var newSize uint64 = 8192
		finish(t, m, newSize)
		assert.Equal(t, float64(newSize), gauge(t),
			"metric should reflect the updated size after version upgrade")
	})

	// Index rebuild with a smaller size must decrease the metric.
	t.Run("FinishTask with smaller size decreases metric", func(t *testing.T) {
		m, _ := setup(t)
		var largeSize uint64 = 8192
		finish(t, m, largeSize)
		assert.Equal(t, float64(largeSize), gauge(t))
		var smallerSize uint64 = 2048
		finish(t, m, smallerSize)
		assert.Equal(t, float64(smallerSize), gauge(t),
			"metric should decrease when new index is smaller")
	})

	// Collection drop: the series can be deleted by
	// CleanupDataCoordWithCollectionID before the DropIndex callback marks the
	// indexes deleted, and GC removes the segment indexes and definitions
	// afterwards. The gauge is written as an absolute value, so none of these
	// steps can leave it negative.
	t.Run("DropCollection then GC Remove must not go negative", func(t *testing.T) {
		m, catalog := setup(t)
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.IndexType)).Return(nil)
		catalog.EXPECT().Update(mock.Anything, catalogmocks.DropOf(metastore.SegmentIndexType)).Return(nil)
		catalog.EXPECT().Update(mock.Anything, catalogmocks.DropOf(metastore.IndexType)).Return(nil)
		finish(t, m, serializedSize)
		assert.Equal(t, float64(serializedSize), gauge(t))

		metrics.CleanupDataCoordWithCollectionID(collID)
		require.NoError(t, m.MarkIndexAsDeleted(context.TODO(), collID, nil))
		assert.Equal(t, float64(0), gauge(t), "metric must not go negative after the series was cleaned up")

		require.NoError(t, m.RemoveSegmentIndex(context.TODO(), buildID))
		assert.Equal(t, float64(0), gauge(t),
			"metric must not go negative after GC on a dropped collection")
		require.NoError(t, m.RemoveIndex(context.TODO(), collID, indexID))
		assert.False(t, metrics.DataCoordStoredIndexFilesSize.DeleteLabelValues("", "", collIDLabel),
			"removing the last index definition must delete the series")
	})

	// MarkIndexAsDeleted subtracts gauge immediately — alive index only.
	t.Run("MarkIndexAsDeleted subtracts gauge immediately", func(t *testing.T) {
		m, catalog := setup(t)
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.IndexType)).Return(nil)

		// Build finishes — gauge goes up.
		finish(t, m, serializedSize)
		assert.Equal(t, float64(serializedSize), gauge(t))

		// Drop the index — gauge goes to 0 immediately. segmentIndexes is
		// cleared to guard against reintroducing a full segment-index scan.
		m.SegmentIndexes = nil
		require.NoError(t, m.MarkIndexAsDeleted(context.TODO(), collID, []UniqueID{indexID}))
		assert.Equal(t, float64(0), gauge(t),
			"gauge must be 0 immediately after MarkIndexAsDeleted")
	})

	// After MarkIndexAsDeleted subtracts, GC's RemoveSegmentIndex must not
	// change the gauge (GC never touches it).
	t.Run("GC after MarkIndexAsDeleted is gauge-neutral", func(t *testing.T) {
		m, catalog := setup(t)
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.IndexType)).Return(nil)
		catalog.EXPECT().Update(mock.Anything, catalogmocks.DropOf(metastore.SegmentIndexType)).Return(nil)

		finish(t, m, serializedSize)
		// Drop the index — gauge goes to 0.
		require.NoError(t, m.MarkIndexAsDeleted(context.TODO(), collID, []UniqueID{indexID}))
		assert.Equal(t, float64(0), gauge(t))

		// GC removes the segment index — gauge must stay at 0, not go negative.
		require.NoError(t, m.RemoveSegmentIndex(context.TODO(), buildID))
		assert.Equal(t, float64(0), gauge(t),
			"gauge must remain 0 after GC removes segment index post-drop")
	})

	// copy_segment_task inserts segment indexes that already arrived in Finished
	// state with non-zero IndexSerializedSize. FinishTask will not be called for
	// them, so AddSegmentIndex must count them into the gauge itself.
	t.Run("AddSegmentIndex in Finished state counts preloaded size", func(t *testing.T) {
		m, catalog := newMeta(t)
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(nil)

		require.NoError(t, m.AddSegmentIndex(context.TODO(), &model.SegmentIndex{
			SegmentID:           segID,
			CollectionID:        collID,
			PartitionID:         partID,
			IndexID:             indexID,
			BuildID:             buildID,
			IndexState:          commonpb.IndexState_Finished,
			IndexSerializedSize: serializedSize,
		}))
		assert.Equal(t, float64(serializedSize), gauge(t),
			"AddSegmentIndex must count preloaded Finished indexes")
	})

	// Preloaded Finished index dropped via index deletion — AddSegmentIndex adds
	// the size, MarkIndexAsDeleted subtracts it, net zero.
	t.Run("AddSegmentIndex preloaded then MarkIndexAsDeleted nets zero", func(t *testing.T) {
		m, catalog := newMeta(t)
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(nil)
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.IndexType)).Return(nil)

		require.NoError(t, m.AddSegmentIndex(context.TODO(), &model.SegmentIndex{
			SegmentID:           segID,
			CollectionID:        collID,
			PartitionID:         partID,
			IndexID:             indexID,
			BuildID:             buildID,
			IndexState:          commonpb.IndexState_Finished,
			IndexSerializedSize: serializedSize,
		}))
		require.NoError(t, m.MarkIndexAsDeleted(context.TODO(), collID, []UniqueID{indexID}))
		assert.Equal(t, float64(0), gauge(t),
			"MarkIndexAsDeleted must subtract preloaded Finished bytes")
	})

	// FinishTask after MarkIndexAsDeleted must not re-add bytes for a dropped
	// index. The task counts that hold the size see the index deactivated, so a
	// late FinishTask only changes the inactive raw size.
	t.Run("FinishTask after MarkIndexAsDeleted does not re-add gauge", func(t *testing.T) {
		m, catalog := setup(t)
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.IndexType)).Return(nil)

		// Drop the index BEFORE the build finishes — gauge stays 0.
		require.NoError(t, m.MarkIndexAsDeleted(context.TODO(), collID, []UniqueID{indexID}))
		assert.Equal(t, float64(0), gauge(t))

		// Late FinishTask arrives — must NOT add to gauge because the index is deleted.
		finish(t, m, serializedSize)
		assert.Equal(t, float64(0), gauge(t),
			"FinishTask after index drop must not re-add bytes to gauge")
	})
}

// The feature switch controls completed-artifact publication only. Task
// lifecycle states remain durable in etcd in both modes.
func TestSegmentIndexTaskStatesAlwaysPersistToEtcd(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("manifest=%t", enabled), func(t *testing.T) {
			meta.WithSegmentIndexManifestWrites(t, enabled)
			catalog := catalogmocks.NewGenericCatalog(t)
			catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(nil).Once()
			catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.SegmentIndexType)).Return(nil).Times(2)
			m := &IndexMeta{
				ctx:              context.TODO(),
				Catalog:          catalog,
				Indexes:          map[UniqueID]map[UniqueID]*model.Index{},
				KeyLock:          lock.NewKeyLock[UniqueID](),
				SegmentBuildInfo: NewSegmentIndexBuildInfo(),
				SegmentIndexes:   typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
			}
			require.NoError(t, m.AddSegmentIndex(context.TODO(), &model.SegmentIndex{
				CollectionID: 100, PartitionID: 10, SegmentID: 6002,
				IndexID: 600, BuildID: 6200,
			}))
			require.NoError(t, m.BuildIndex(6200))
			require.NoError(t, m.UpdateIndexState(6200, commonpb.IndexState_Failed, "failed"))
		})
	}
}

func TestIndexMeta_AllDenseWithDiskIndex(t *testing.T) {
	const collectionID = int64(100)
	newIndex := func(indexID, fieldID int64, indexType string) *model.Index {
		return &model.Index{
			CollectionID: collectionID,
			FieldID:      fieldID,
			IndexID:      indexID,
			IndexParams:  []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: indexType}},
		}
	}
	deleted := func(index *model.Index) *model.Index {
		index.IsDeleted = true
		return index
	}
	newIndexMeta := func(indexes ...*model.Index) *IndexMeta {
		m := &IndexMeta{Indexes: map[UniqueID]map[UniqueID]*model.Index{collectionID: {}}}
		for _, index := range indexes {
			m.Indexes[collectionID][index.IndexID] = index
		}
		return m
	}
	dimParams := []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}}
	pk := &schemapb.FieldSchema{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}
	scalar := &schemapb.FieldSchema{FieldID: 101, Name: "scalar", DataType: schemapb.DataType_VarChar}
	topVector := &schemapb.FieldSchema{FieldID: 102, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: dimParams}
	topVector2 := &schemapb.FieldSchema{FieldID: 104, Name: "vec2", DataType: schemapb.DataType_FloatVector, TypeParams: dimParams}
	sparseVector := &schemapb.FieldSchema{FieldID: 103, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector}
	subVector := &schemapb.FieldSchema{
		FieldID:     202,
		Name:        "items[vec]",
		DataType:    schemapb.DataType_ArrayOfVector,
		ElementType: schemapb.DataType_FloatVector,
		TypeParams:  dimParams,
	}
	subScalar := &schemapb.FieldSchema{
		FieldID:     201,
		Name:        "items[tag]",
		DataType:    schemapb.DataType_Array,
		ElementType: schemapb.DataType_Int64,
	}
	structField := &schemapb.StructArrayFieldSchema{FieldID: 200, Name: "items", Fields: []*schemapb.FieldSchema{subScalar, subVector}}
	newSchema := func(withStruct bool, fields ...*schemapb.FieldSchema) *schemapb.CollectionSchema {
		schema := &schemapb.CollectionSchema{Fields: append([]*schemapb.FieldSchema{pk}, fields...)}
		if withStruct {
			schema.StructArrayFields = []*schemapb.StructArrayFieldSchema{structField}
		}
		return schema
	}
	deletedDiskIndex := newIndex(1, topVector.FieldID, "DISKANN")
	deletedDiskIndex.IsDeleted = true

	tests := []struct {
		name    string
		schema  *schemapb.CollectionSchema
		indexes []*model.Index
		want    bool
	}{
		{
			// A collection without a vector field has no DiskANN index and keeps
			// the default segment size; 0 == 0 must not select the DiskANN size.
			name:   "no vector field",
			schema: newSchema(false, scalar),
			want:   false,
		},
		{
			name:    "top-level DISKANN",
			schema:  newSchema(false, topVector),
			indexes: []*model.Index{newIndex(1, topVector.FieldID, "DISKANN")},
			want:    true,
		},
		{
			name:    "top-level HNSW",
			schema:  newSchema(false, topVector),
			indexes: []*model.Index{newIndex(1, topVector.FieldID, "HNSW")},
			want:    false,
		},
		{
			name:   "top-level vector without index",
			schema: newSchema(false, topVector),
			want:   false,
		},
		{
			name:    "top-level vector with only a deleted DISKANN",
			schema:  newSchema(false, topVector),
			indexes: []*model.Index{deletedDiskIndex},
			want:    false,
		},
		{
			name:    "sparse vector is ignored",
			schema:  newSchema(false, topVector, sparseVector),
			indexes: []*model.Index{newIndex(1, topVector.FieldID, "DISKANN"), newIndex(2, sparseVector.FieldID, "SPARSE_INVERTED_INDEX")},
			want:    true,
		},
		{
			name:    "only sparse vector",
			schema:  newSchema(false, sparseVector),
			indexes: []*model.Index{newIndex(2, sparseVector.FieldID, "SPARSE_INVERTED_INDEX")},
			want:    true,
		},
		{
			name:    "only struct vector sub-field with DISKANN",
			schema:  newSchema(true),
			indexes: []*model.Index{newIndex(3, subVector.FieldID, "DISKANN")},
			want:    true,
		},
		{
			name:    "only struct vector sub-field with HNSW",
			schema:  newSchema(true),
			indexes: []*model.Index{newIndex(3, subVector.FieldID, "HNSW")},
			want:    false,
		},
		{
			name:   "only struct vector sub-field without index",
			schema: newSchema(true),
			want:   false,
		},
		{
			name:    "top-level DISKANN and struct vector sub-field HNSW",
			schema:  newSchema(true, topVector),
			indexes: []*model.Index{newIndex(1, topVector.FieldID, "DISKANN"), newIndex(3, subVector.FieldID, "HNSW")},
			want:    false,
		},
		{
			name:    "top-level HNSW and struct vector sub-field DISKANN",
			schema:  newSchema(true, topVector),
			indexes: []*model.Index{newIndex(1, topVector.FieldID, "HNSW"), newIndex(3, subVector.FieldID, "DISKANN")},
			want:    false,
		},
		{
			name:    "top-level and struct vector sub-field both DISKANN",
			schema:  newSchema(true, topVector),
			indexes: []*model.Index{newIndex(1, topVector.FieldID, "DISKANN"), newIndex(3, subVector.FieldID, "DISKANN")},
			want:    true,
		},
		{
			name:   "two dense fields, one DISKANN one HNSW",
			schema: newSchema(false, topVector, topVector2),
			indexes: []*model.Index{
				newIndex(1, topVector.FieldID, "DISKANN"),
				newIndex(4, topVector2.FieldID, "HNSW"),
			},
			want: false,
		},
		{
			name:   "two dense fields, both DISKANN",
			schema: newSchema(false, topVector, topVector2),
			indexes: []*model.Index{
				newIndex(1, topVector.FieldID, "DISKANN"),
				newIndex(4, topVector2.FieldID, "DISKANN"),
			},
			want: true,
		},
		{
			name:    "only DISKANN index is deleted",
			schema:  newSchema(false, topVector),
			indexes: []*model.Index{deleted(newIndex(1, topVector.FieldID, "DISKANN"))},
			want:    false,
		},
		{
			name:   "deleted HNSW alongside live DISKANN",
			schema: newSchema(false, topVector),
			indexes: []*model.Index{
				newIndex(1, topVector.FieldID, "DISKANN"),
				deleted(newIndex(5, topVector.FieldID, "HNSW")),
			},
			want: true,
		},
		{
			name:   "two live indexes on one field, DISKANN and HNSW",
			schema: newSchema(false, topVector),
			indexes: []*model.Index{
				newIndex(1, topVector.FieldID, "DISKANN"),
				newIndex(5, topVector.FieldID, "HNSW"),
			},
			want: false,
		},
		{
			name:    "index of another field only",
			schema:  newSchema(false, topVector),
			indexes: []*model.Index{newIndex(4, topVector2.FieldID, "DISKANN")},
			want:    false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := newIndexMeta(tt.indexes...)
			assert.Equal(t, tt.want, m.AllDenseWithDiskIndex(collectionID, tt.schema))
		})
	}
}

func TestIndexMeta_AllDenseWithDiskIndex_Concurrent(t *testing.T) {
	const collectionID = int64(100)
	const fieldID = int64(102)
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{
		FieldID:    fieldID,
		Name:       "vec",
		DataType:   schemapb.DataType_FloatVector,
		TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}},
	}}}
	newIndex := func(indexID int64, indexType string, isDeleted bool) *model.Index {
		return &model.Index{
			CollectionID: collectionID,
			FieldID:      fieldID,
			IndexID:      indexID,
			IsDeleted:    isDeleted,
			IndexParams:  []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: indexType}},
		}
	}

	catalog := catalogmocks.NewGenericCatalog(t)
	catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.IndexType)).Return(nil).Maybe()
	m := &IndexMeta{
		ctx:     context.TODO(),
		Catalog: catalog,
		Indexes: map[UniqueID]map[UniqueID]*model.Index{collectionID: {}},
	}
	require.NoError(t, m.CreateIndex(context.TODO(), newIndex(1, "DISKANN", false)))

	stop := make(chan struct{})
	var readers, writers sync.WaitGroup
	for i := 0; i < 4; i++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-stop:
					return
				default:
					m.AllDenseWithDiskIndex(collectionID, schema)
				}
			}
		}()
	}
	writers.Add(3)
	go func() {
		defer writers.Done()
		for i := 0; i < 200; i++ {
			assert.NoError(t, m.CreateIndex(context.TODO(), newIndex(int64(1000+i), "HNSW", false)))
		}
	}()
	go func() {
		defer writers.Done()
		for i := 0; i < 200; i++ {
			typ := "DISKANN"
			if i%2 == 0 {
				typ = "HNSW"
			}
			assert.NoError(t, m.AlterIndex(context.TODO(), newIndex(1, typ, false)))
		}
	}()
	go func() {
		defer writers.Done()
		for i := 0; i < 200; i++ {
			assert.NoError(t, m.MarkIndexAsDeleted(context.TODO(), collectionID, []UniqueID{int64(1000 + i)}))
		}
	}()
	writers.Wait()
	close(stop)
	readers.Wait()
}

func newSharedTestIndex(collID, fieldID, indexID int64, name string) *model.Index {
	return &model.Index{
		CollectionID:    collID,
		FieldID:         fieldID,
		IndexID:         indexID,
		IndexName:       name,
		TypeParams:      []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}},
		IndexParams:     []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}},
		UserIndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "AUTOINDEX"}},
	}
}

func TestIndexMeta_GettersShareStoredIndexes(t *testing.T) {
	const collID, fieldID, indexID = int64(1), int64(101), int64(11)
	m := NewSegmentIndexMeta(catalogmocks.NewGenericCatalog(t))
	m.updateCollectionIndex(newSharedTestIndex(collID, fieldID, indexID, "idx"))
	deleted := newSharedTestIndex(collID, fieldID+1, indexID+1, "deleted")
	deleted.IsDeleted = true
	m.updateCollectionIndex(deleted)
	stored := m.Indexes[collID][indexID]

	only := func(t *testing.T, got []*model.Index, want *model.Index) {
		require.Len(t, got, 1)
		assert.Same(t, want, got[0])
	}
	tests := []struct {
		name  string
		check func(t *testing.T)
	}{
		{"GetIndexesForCollection", func(t *testing.T) { only(t, m.GetIndexesForCollection(collID, ""), stored) }},
		{"GetIndexesByID", func(t *testing.T) { only(t, m.GetIndexesByID(collID, []int64{indexID}), stored) }},
		{"ListAllIndexes", func(t *testing.T) { only(t, m.ListAllIndexes(), stored) }},
		{"GetFieldIndexes", func(t *testing.T) { only(t, m.GetFieldIndexes(collID, fieldID, ""), stored) }},
		{"GetQueryViewIndexSnapshot", func(t *testing.T) {
			indexes, _ := m.GetQueryViewIndexSnapshot(collID, nil, nil)
			only(t, indexes, stored)
		}},
		{"GetDeletedIndexes", func(t *testing.T) { only(t, m.GetDeletedIndexes(), m.Indexes[collID][indexID+1]) }},
		{"GetIndexParams", func(t *testing.T) {
			got := m.GetIndexParams(collID, indexID)
			require.Len(t, got, 1)
			assert.Same(t, &stored.IndexParams[0], &got[0])
		}},
		{"GetTypeParams", func(t *testing.T) {
			got := m.GetTypeParams(collID, indexID)
			require.Len(t, got, 1)
			assert.Same(t, &stored.TypeParams[0], &got[0])
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, tt.check)
	}
}

func TestIndexMeta_StoredParamsAreClipped(t *testing.T) {
	m := NewSegmentIndexMeta(catalogmocks.NewGenericCatalog(t))
	index := newSharedTestIndex(1, 101, 11, "idx")
	index.IndexParams = append(make([]*commonpb.KeyValuePair, 0, 8), index.IndexParams...)
	m.updateCollectionIndex(index)

	params := m.GetIndexParams(1, 11)
	assert.Equal(t, len(params), cap(params))
	extended := append(params, &commonpb.KeyValuePair{Key: "k", Value: "v"})
	assert.NotSame(t, &params[0], &extended[0])
}

func TestIndexMeta_WritersAreCopyOnWrite(t *testing.T) {
	const collID, fieldID, indexID = int64(1), int64(101), int64(11)
	ctx := context.Background()
	catalog := catalogmocks.NewGenericCatalog(t)
	catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.IndexType)).Return(nil)
	m := NewSegmentIndexMeta(catalog)
	m.updateCollectionIndex(newSharedTestIndex(collID, fieldID, indexID, "idx"))

	before := m.GetIndexesForCollection(collID, "")[0]
	params := m.GetIndexParams(collID, indexID)

	altered := newSharedTestIndex(collID, fieldID, indexID, "idx")
	altered.IndexParams = []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "DISKANN"}}
	require.NoError(t, m.AlterIndex(ctx, altered))
	require.NoError(t, m.MarkIndexAsDeleted(ctx, collID, []int64{indexID}))

	assert.False(t, before.IsDeleted)
	assert.Equal(t, "HNSW", before.IndexParams[0].GetValue())
	assert.Equal(t, "HNSW", params[0].GetValue())
	assert.True(t, m.Indexes[collID][indexID].IsDeleted)
	assert.Equal(t, "DISKANN", m.Indexes[collID][indexID].IndexParams[0].GetValue())
	assert.Empty(t, m.GetIndexesForCollection(collID, ""))
}

func TestIndexMeta_MarkIndexAsDeletedSharesParams(t *testing.T) {
	const collID, fieldID, indexID = int64(1), int64(101), int64(11)
	catalog := catalogmocks.NewGenericCatalog(t)
	catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.IndexType)).Return(nil)
	m := NewSegmentIndexMeta(catalog)
	m.updateCollectionIndex(newSharedTestIndex(collID, fieldID, indexID, "idx"))
	before := m.Indexes[collID][indexID]

	require.NoError(t, m.MarkIndexAsDeleted(context.Background(), collID, []int64{indexID}))

	after := m.Indexes[collID][indexID]
	assert.NotSame(t, before, after)
	assert.False(t, before.IsDeleted)
	assert.True(t, after.IsDeleted)
	for _, tt := range []struct {
		name          string
		before, after []*commonpb.KeyValuePair
	}{
		{"type params", before.TypeParams, after.TypeParams},
		{"index params", before.IndexParams, after.IndexParams},
		{"user index params", before.UserIndexParams, after.UserIndexParams},
	} {
		t.Run(tt.name, func(t *testing.T) {
			require.NotEmpty(t, tt.after)
			assert.Same(t, &tt.before[0], &tt.after[0])
		})
	}
}

func newInternTestIndex(collID, indexID int64, mmap string) *model.Index {
	return &model.Index{
		CollectionID: collID,
		IndexID:      indexID,
		TypeParams:   []*commonpb.KeyValuePair{{Key: "dim", Value: "c3-dim-128"}},
		IndexParams: []*commonpb.KeyValuePair{
			{Key: "index_type", Value: "c3-HNSW"},
			{Key: common.MmapEnabledKey, Value: mmap},
		},
		UserIndexParams: []*commonpb.KeyValuePair{{Key: "index_type", Value: "c3-HNSW"}},
	}
}

func TestUpdateCollectionIndex_SharesParams(t *testing.T) {
	m := NewSegmentIndexMeta(catalogmocks.NewGenericCatalog(t))
	m.updateCollectionIndex(newInternTestIndex(1, 10, "c3-share"))
	m.updateCollectionIndex(newInternTestIndex(2, 20, "c3-share"))
	a, b := m.Indexes[1][10], m.Indexes[2][20]
	assert.Same(t, a.IndexParams[0], b.IndexParams[0])
	assert.Same(t, a.IndexParams[1], b.IndexParams[1])
	assert.Same(t, a.TypeParams[0], b.TypeParams[0])
	assert.Same(t, a.UserIndexParams[0], b.UserIndexParams[0])
	assert.Equal(t, "c3-share", a.IndexParams[1].Value)
}

func TestAlterIndex_DoesNotLeakAcrossCollections(t *testing.T) {
	ctx := context.Background()
	catalog := catalogmocks.NewGenericCatalog(t)
	catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.IndexType)).Return(nil)
	m := NewSegmentIndexMeta(catalog)
	m.updateCollectionIndex(newInternTestIndex(1, 10, "c3-alter-old"))
	m.updateCollectionIndex(newInternTestIndex(2, 20, "c3-alter-old"))

	require.NoError(t, m.AlterIndex(ctx, newInternTestIndex(1, 10, "c3-alter-new")))

	mmapOf := func(kvs []*commonpb.KeyValuePair) string {
		for _, kv := range kvs {
			if kv.Key == common.MmapEnabledKey {
				return kv.Value
			}
		}
		return ""
	}
	assert.Equal(t, "c3-alter-new", mmapOf(m.GetIndexParams(1, 10)))
	assert.Equal(t, "c3-alter-old", mmapOf(m.GetIndexParams(2, 20)))
}

func TestGetIndexesForCollection_SharesCanonicalParams(t *testing.T) {
	m := NewSegmentIndexMeta(catalogmocks.NewGenericCatalog(t))
	m.updateCollectionIndex(newInternTestIndex(1, 10, "c3-private"))
	m.updateCollectionIndex(newInternTestIndex(2, 20, "c3-private"))

	a := m.GetIndexesForCollection(1, "")
	b := m.GetIndexesForCollection(2, "")
	require.Len(t, a, 1)
	require.Len(t, b, 1)
	// Equal params of different collections share one read-only list.
	assert.Same(t, unsafe.SliceData(a[0].IndexParams), unsafe.SliceData(b[0].IndexParams))
	assert.Same(t, unsafe.SliceData(a[0].TypeParams), unsafe.SliceData(b[0].TypeParams))
	assert.Equal(t, len(a[0].IndexParams), cap(a[0].IndexParams))
}

// TestPlanCreateIndex_AutoIndexDriftDoesNotAlias pins that when PlanCreateIndex
// matches a drifted scalar auto-index request against the stored (shared,
// read-only) definition, it leaves the stored params unaliased and untouched.
func TestPlanCreateIndex_AutoIndexDriftDoesNotAlias(t *testing.T) {
	m := NewSegmentIndexMeta(catalogmocks.NewGenericCatalog(t))
	m.updateCollectionIndex(&model.Index{
		CollectionID:    1,
		FieldID:         100,
		IndexID:         10,
		IndexName:       "c3-rewrite",
		IsAutoIndex:     true,
		IndexParams:     []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "INVERTED"}},
		UserIndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: common.AutoIndexName}},
	})
	stored := m.Indexes[1][10]

	req := &indexpb.CreateIndexRequest{
		CollectionID:    1,
		FieldID:         100,
		IndexName:       "c3-rewrite",
		IsAutoIndex:     true,
		IndexParams:     []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "STL_SORT"}},
		UserIndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: common.AutoIndexName}},
	}
	// A request that matches the stored index is reported as ignored.
	idxID, idxName, err := m.PlanCreateIndex(context.Background(), req, "c3-rewrite", false, false)
	require.ErrorIs(t, err, ErrIndexOperationIgnored)
	assert.Equal(t, int64(10), idxID)
	assert.Equal(t, "c3-rewrite", idxName)
	require.Len(t, req.GetIndexParams(), 1)
	assert.NotSame(t, stored.IndexParams[0], req.GetIndexParams()[0])

	for i := range req.IndexParams {
		req.IndexParams[i].Value = "c3-mutated"
	}
	assert.Equal(t, "INVERTED", stored.IndexParams[0].GetValue())
	assert.Equal(t, "INVERTED", m.GetIndexParams(1, 10)[0].GetValue())
}

func TestIndexMeta_NestedParamsAndVisibleConflictAndRestoredPolicy(t *testing.T) {
	t.Run("DeleteParams removes keys inside nested params JSON", func(t *testing.T) {
		userParams := []*commonpb.KeyValuePair{
			{Key: common.ParamsKey, Value: `{"index_type":"INVERTED","visible":"false"}`},
		}
		cleaned := DeleteParams(userParams, []string{common.IndexVisibleKey})
		val, err := GetIndexParam(cleaned, common.ParamsKey)
		require.NoError(t, err)
		assert.JSONEq(t, `{"index_type":"INVERTED"}`, val)
	})

	t.Run("PlanCreateIndex preserves existing visible when omitted and rejects explicit opposite visible", func(t *testing.T) {
		paramtable.Init()
		pt := paramtable.Get()
		pt.Save(pt.DataCoordCfg.MultiScalarIndexEnable.Key, "true")
		defer pt.Reset(pt.DataCoordCfg.MultiScalarIndexEnable.Key)

		hiddenIdx := &model.Index{
			CollectionID: 10,
			FieldID:      101,
			IndexID:      100,
			IndexName:    "str_inv",
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.MaxLengthKey, Value: "64"},
			},
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: indexparamcheck.IndexINVERTED},
				{Key: common.IndexVisibleKey, Value: "false"},
			},
			UserIndexParams: []*commonpb.KeyValuePair{
				{Key: common.ParamsKey, Value: `{"index_type":"INVERTED","visible":"false"}`},
			},
		}
		hiddenVisible, _ := common.IsIndexVisible(hiddenIdx.IndexParams...)
		assert.False(t, hiddenVisible)

		m := &IndexMeta{
			Indexes: map[UniqueID]map[UniqueID]*model.Index{
				10: {100: hiddenIdx},
			},
		}

		// Omitted visible on hidden index (unnamed and same-name) is idempotent and leaves visible=false untouched.
		for _, reqName := range []string{"", "str_inv"} {
			gotID, gotName, err := m.PlanCreateIndex(context.Background(), &indexpb.CreateIndexRequest{
				CollectionID: 10,
				FieldID:      101,
				IndexName:    reqName,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.MaxLengthKey, Value: "128"},
				},
				IndexParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: indexparamcheck.IndexINVERTED},
				},
			}, "str", false, false)
			require.ErrorIs(t, err, ErrIndexOperationIgnored)
			assert.Equal(t, UniqueID(100), gotID)
			assert.Equal(t, "str_inv", gotName)
			stillVisible, _ := common.IsIndexVisible(hiddenIdx.IndexParams...)
			assert.False(t, stillVisible)
		}

		// Explicit visible=true on hidden index fails with ErrParameterInvalid.
		conflictReq := &indexpb.CreateIndexRequest{
			CollectionID: 10,
			FieldID:      101,
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: indexparamcheck.IndexINVERTED},
				{Key: common.IndexVisibleKey, Value: "true"},
			},
		}
		_, _, err := m.PlanCreateIndex(context.Background(), conflictReq, "str", false, false)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "use AlterIndex to change visible")

		// Same-visible retry after AlterCollectionField changed max_length or arbitrary TypeParams stays idempotent.
		sameVisibleReq := &indexpb.CreateIndexRequest{
			CollectionID: 10,
			FieldID:      101,
			IndexName:    "str_inv",
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.MaxLengthKey, Value: "128"},
				{Key: "future_schema_type_param", Value: "anything"},
			},
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: indexparamcheck.IndexINVERTED},
				{Key: common.IndexVisibleKey, Value: "false"},
			},
		}
		_, gotName, err := m.PlanCreateIndex(context.Background(), sameVisibleReq, "str", false, false)
		require.ErrorIs(t, err, ErrIndexOperationIgnored)
		assert.Equal(t, "str_inv", gotName)

		// Distinct name with same scalar definition is still blocked even if visible differs.
		dupNameReq := &indexpb.CreateIndexRequest{
			CollectionID: 10,
			FieldID:      101,
			IndexName:    "str_inv_2",
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.MaxLengthKey, Value: "128"},
			},
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: indexparamcheck.IndexINVERTED},
				{Key: common.IndexVisibleKey, Value: "true"},
			},
		}
		_, _, err = m.PlanCreateIndex(context.Background(), dupNameReq, "str", false, false)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "same definition")

		// Explicit visible=false on an existing visible index fails with ErrParameterInvalid.
		visibleIdx := &model.Index{
			CollectionID: 10,
			FieldID:      102,
			IndexID:      200,
			IndexName:    "str_vis",
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: indexparamcheck.IndexINVERTED},
			},
		}
		vis, _ := common.IsIndexVisible(visibleIdx.IndexParams...)
		assert.True(t, vis)
		m.Indexes[10][200] = visibleIdx

		hideReq := &indexpb.CreateIndexRequest{
			CollectionID: 10,
			FieldID:      102,
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: indexparamcheck.IndexINVERTED},
				{Key: common.IndexVisibleKey, Value: "false"},
			},
		}
		_, _, err = m.PlanCreateIndex(context.Background(), hideReq, "str_vis", false, false)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "use AlterIndex to change visible")
	})

	t.Run("FMINDEX default fill, NGRAM integer normalization, and HYBRID build key in normalizeScalarBuildKey", func(t *testing.T) {
		sameScalarDef := func(idx *model.Index, req *indexpb.CreateIndexRequest) bool {
			k1, ok1 := normalizeScalarBuildKey(idx.IndexParams, false)
			k2, ok2 := normalizeScalarBuildKey(req.GetIndexParams(), false)
			return ok1 && ok2 && k1 == k2
		}

		fmDefault := &model.Index{
			FieldID:     101,
			TypeParams:  []*commonpb.KeyValuePair{{Key: "custom_schema_prop", Value: "v1"}},
			IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: indexparamcheck.IndexFMINDEX}},
		}
		fmExplicit := &indexpb.CreateIndexRequest{
			FieldID:    101,
			TypeParams: []*commonpb.KeyValuePair{{Key: "custom_schema_prop", Value: "v2"}},
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: indexparamcheck.IndexFMINDEX},
				{Key: indexparamcheck.FmSaSampleRateKey, Value: "08"},
				{Key: indexparamcheck.FmBlockBytesKey, Value: "64"},
			},
		}
		assert.True(t, sameScalarDef(fmDefault, fmExplicit))

		ngramIdx := &model.Index{
			FieldID: 101,
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: indexparamcheck.IndexNGRAM},
				{Key: indexparamcheck.MinGramKey, Value: "2"},
				{Key: indexparamcheck.MaxGramKey, Value: "3"},
			},
		}
		ngramPadded := &indexpb.CreateIndexRequest{
			FieldID: 101,
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: indexparamcheck.IndexNGRAM},
				{Key: indexparamcheck.MinGramKey, Value: "02"},
				{Key: indexparamcheck.MaxGramKey, Value: "03"},
			},
		}
		assert.True(t, sameScalarDef(ngramIdx, ngramPadded))

		hybridA := &model.Index{
			FieldID: 101,
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: indexparamcheck.IndexHybrid},
				{Key: common.BitmapCardinalityLimitKey, Value: "0500"},
				{Key: common.HybridLowCardinalityIndexTypeKey, Value: indexparamcheck.IndexBitmap},
				{Key: common.HybridHighCardinalityIndexTypeKey, Value: indexparamcheck.IndexTrie},
			},
		}
		hybridSame := &indexpb.CreateIndexRequest{
			FieldID: 101,
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: indexparamcheck.IndexHybrid},
				{Key: common.BitmapCardinalityLimitKey, Value: "500"},
				{Key: common.HybridLowCardinalityIndexTypeKey, Value: indexparamcheck.IndexBitmap},
				{Key: common.HybridHighCardinalityIndexTypeKey, Value: indexparamcheck.IndexTRIE},
			},
		}
		hybridDiffThreshold := &indexpb.CreateIndexRequest{
			FieldID: 101,
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: indexparamcheck.IndexHybrid},
				{Key: common.BitmapCardinalityLimitKey, Value: "1000"},
				{Key: common.HybridLowCardinalityIndexTypeKey, Value: indexparamcheck.IndexBitmap},
				{Key: common.HybridHighCardinalityIndexTypeKey, Value: indexparamcheck.IndexTRIE},
			},
		}
		assert.True(t, sameScalarDef(hybridA, hybridSame))
		assert.False(t, sameScalarDef(hybridA, hybridDiffThreshold))

		trieUpper := &model.Index{
			FieldID:     101,
			IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: indexparamcheck.IndexTRIE}},
		}
		trieAlias := &indexpb.CreateIndexRequest{
			FieldID:     101,
			IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: indexparamcheck.IndexTrie}},
		}
		assert.True(t, sameScalarDef(trieUpper, trieAlias))
		marisaLegacy := &indexpb.CreateIndexRequest{
			FieldID:     101,
			IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "marisa-trie"}},
		}
		assert.False(t, sameScalarDef(trieUpper, marisaLegacy))

		sortCanonical := &model.Index{
			FieldID:     101,
			IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: indexparamcheck.IndexSTLSORT}},
		}
		sortLegacy := &indexpb.CreateIndexRequest{
			FieldID:     101,
			IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "Asceneding"}},
		}
		assert.False(t, sameScalarDef(sortCanonical, sortLegacy))
	})

	t.Run("Permanent InputErrors take precedence over pending multi-scalar gate in PlanCreateIndex and ValidateRestoredIndexes", func(t *testing.T) {
		paramtable.Init()
		origGate := paramtable.Get().DataCoordCfg.MultiScalarIndexEnable.SwapTempValue("auto")
		defer paramtable.Get().DataCoordCfg.MultiScalarIndexEnable.SwapTempValue(origGate)

		m := &IndexMeta{
			Indexes: map[UniqueID]map[UniqueID]*model.Index{
				10: {
					100: {
						CollectionID: 10,
						FieldID:      101,
						IndexID:      100,
						IndexName:    "title",
						IndexParams:  []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: indexparamcheck.IndexINVERTED}},
					},
					200: {
						CollectionID: 10,
						FieldID:      102,
						IndexID:      200,
						IndexName:    "other_field_idx",
						IndexParams:  []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: indexparamcheck.IndexSTLSORT}},
					},
				},
			},
		}

		// 1. Duplicate scalar definition under a new name -> ErrParameterInvalid (not ErrServiceNotReady).
		_, _, err := m.PlanCreateIndex(context.Background(), &indexpb.CreateIndexRequest{
			CollectionID: 10,
			FieldID:      101,
			IndexName:    "title_dup",
			IndexParams:  []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: indexparamcheck.IndexINVERTED}},
		}, "title", false, false)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "same definition")

		// 2. Unnamed second scalar index on the same field hits the closed multi-scalar gate
		// directly instead of prompting to specify index_name explicitly.
		_, _, err = m.PlanCreateIndex(context.Background(), &indexpb.CreateIndexRequest{
			CollectionID: 10,
			FieldID:      101,
			IndexParams:  []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: indexparamcheck.IndexBitmap}},
		}, "title", false, false)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "creating multiple indexes on same field is not supported")

		// 2b. Explicit false gate also rejects unnamed second scalar index directly.
		origFalse := paramtable.Get().DataCoordCfg.MultiScalarIndexEnable.SwapTempValue("false")
		_, _, err = m.PlanCreateIndex(context.Background(), &indexpb.CreateIndexRequest{
			CollectionID: 10,
			FieldID:      101,
			IndexParams:  []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: indexparamcheck.IndexBitmap}},
		}, "title", false, false)
		paramtable.Get().DataCoordCfg.MultiScalarIndexEnable.SwapTempValue(origFalse)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "creating multiple indexes on same field is not supported")

		// 3. Explicit colliding name is a permanent error and rejects with name collision
		// even when the target field already has an index and the multi-scalar gate is closed.
		_, _, err = m.PlanCreateIndex(context.Background(), &indexpb.CreateIndexRequest{
			CollectionID: 10,
			FieldID:      101,
			IndexName:    "other_field_idx",
			IndexParams:  []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: indexparamcheck.IndexBitmap}},
		}, "title", false, false)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "already used by another index")

		// 3a. Reusing the existing index's own explicit name on the same field with a different
		// definition also rejects with name collision rather than the multi-scalar gate error.
		_, _, err = m.PlanCreateIndex(context.Background(), &indexpb.CreateIndexRequest{
			CollectionID: 10,
			FieldID:      101,
			IndexName:    "title",
			IndexParams:  []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: indexparamcheck.IndexBitmap}},
		}, "title", false, false)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "already used by another index")

		// 3b. Distinct explicit name on a field that already has an index hits the closed gate.
		_, _, err = m.PlanCreateIndex(context.Background(), &indexpb.CreateIndexRequest{
			CollectionID: 10,
			FieldID:      101,
			IndexName:    "title_bitmap_new",
			IndexParams:  []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: indexparamcheck.IndexBitmap}},
		}, "title", false, false)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "creating multiple indexes on same field is not supported")

		// 3c. Cross-field name collision on a field with no existing indexes still rejects with name collision.
		_, _, err = m.PlanCreateIndex(context.Background(), &indexpb.CreateIndexRequest{
			CollectionID: 10,
			FieldID:      103,
			IndexName:    "other_field_idx",
			IndexParams:  []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: indexparamcheck.IndexBitmap}},
		}, "third_field", false, false)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "already used by another index")

		// 4. ValidateRestoredIndexes checks permanent errors across all fields deterministically before gate.
		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 101, Name: "valid_multi", DataType: schemapb.DataType_Int64},
				{FieldID: 202, Name: "dup_multi", DataType: schemapb.DataType_VarChar},
			},
		}
		err = ValidateRestoredIndexes(schema, []*indexpb.IndexInfo{
			{FieldID: 101, IndexName: "valid_1", IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: indexparamcheck.IndexINVERTED}}},
			{FieldID: 101, IndexName: "valid_2", IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: indexparamcheck.IndexSTLSORT}}},
			{FieldID: 202, IndexName: "dup_1", IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: indexparamcheck.IndexTRIE}}},
			{FieldID: 202, IndexName: "dup_2", IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: indexparamcheck.IndexTrie}}},
		})
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "duplicate scalar index definition")
	})

	t.Run("AutoIndex drift strips JSON canonical triple and skips ambiguous unnamed multi-AutoIndex", func(t *testing.T) {
		paramtable.Init()
		origGate := paramtable.Get().DataCoordCfg.MultiScalarIndexEnable.SwapTempValue("true")
		defer paramtable.Get().DataCoordCfg.MultiScalarIndexEnable.SwapTempValue(origGate)

		m := &IndexMeta{
			Indexes: map[UniqueID]map[UniqueID]*model.Index{
				10: {
					100: {
						CollectionID: 10,
						FieldID:      103,
						IndexID:      100,
						IndexName:    "$meta/dyn_a",
						IsAutoIndex:  true,
						IndexParams: []*commonpb.KeyValuePair{
							{Key: common.IndexTypeKey, Value: indexparamcheck.IndexINVERTED},
							{Key: common.JSONPathKey, Value: "/dyn_a"},
							{Key: common.JSONCastTypeKey, Value: "VARCHAR"},
						},
						UserIndexParams: []*commonpb.KeyValuePair{
							{Key: common.IndexTypeKey, Value: common.AutoIndexName},
							{Key: common.JSONCastTypeKey, Value: "varchar"},
						},
					},
				},
			},
		}

		// Retry via explicit nested params JSON after ScalarJSONIndexType drifted INVERTED -> HYBRID.
		driftRetry := &indexpb.CreateIndexRequest{
			CollectionID: 10,
			FieldID:      103,
			IsAutoIndex:  true,
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: indexparamcheck.IndexHybrid},
				{Key: common.JSONPathKey, Value: "/dyn_a"},
				{Key: common.JSONCastTypeKey, Value: "VARCHAR"},
			},
			UserIndexParams: []*commonpb.KeyValuePair{
				{Key: common.ParamsKey, Value: `{"index_type": "AUTOINDEX", "json_path": "dyn_a", "json_cast_type": "VARCHAR"}`},
			},
		}
		gotID, gotName, err := m.PlanCreateIndex(context.Background(), driftRetry, "$meta/dyn_a", false, true)
		require.ErrorIs(t, err, ErrIndexOperationIgnored)
		assert.Equal(t, UniqueID(100), gotID)
		assert.Equal(t, "$meta/dyn_a", gotName)

		// Add a second AutoIndex on the same (field, json_path) with a different cast type:
		// retrying the unnamed VARCHAR request after drift must still match the unique VARCHAR AutoIndex,
		// while a non-matching INT64 request must fail.
		m.Indexes[10][101] = &model.Index{
			CollectionID: 10,
			FieldID:      103,
			IndexID:      101,
			IndexName:    "dyn_a_double_auto",
			IsAutoIndex:  true,
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: indexparamcheck.IndexINVERTED},
				{Key: common.JSONPathKey, Value: "/dyn_a"},
				{Key: common.JSONCastTypeKey, Value: "DOUBLE"},
			},
			UserIndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: common.AutoIndexName},
				{Key: common.JSONCastTypeKey, Value: "DOUBLE"},
			},
		}
		gotID, gotName, err = m.PlanCreateIndex(context.Background(), driftRetry, "$meta/dyn_a", false, true)
		require.ErrorIs(t, err, ErrIndexOperationIgnored)
		assert.Equal(t, UniqueID(100), gotID)
		assert.Equal(t, "$meta/dyn_a", gotName)

		_, _, err = m.PlanCreateIndex(context.Background(), &indexpb.CreateIndexRequest{
			CollectionID: 10,
			FieldID:      103,
			IsAutoIndex:  true,
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: indexparamcheck.IndexSTLSORT},
				{Key: common.JSONPathKey, Value: "/dyn_a"},
				{Key: common.JSONCastTypeKey, Value: "INT64"},
			},
			UserIndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: common.AutoIndexName},
				{Key: common.JSONCastTypeKey, Value: "INT64"},
			},
		}, "$meta/dyn_a", false, true)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)

		// Add another VARCHAR AutoIndex that also matches drift: ambiguous unnamed retry must not guess.
		m.Indexes[10][102] = &model.Index{
			CollectionID: 10,
			FieldID:      103,
			IndexID:      102,
			IndexName:    "dyn_a_varchar_auto_2",
			IsAutoIndex:  true,
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: indexparamcheck.IndexTRIE},
				{Key: common.JSONPathKey, Value: "/dyn_a"},
				{Key: common.JSONCastTypeKey, Value: "VARCHAR"},
			},
			UserIndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: common.AutoIndexName},
				{Key: common.JSONCastTypeKey, Value: "VARCHAR"},
			},
		}
		_, _, err = m.PlanCreateIndex(context.Background(), driftRetry, "$meta/dyn_a", false, true)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("unnamed AutoIndex drift beats named sibling with the new default type", func(t *testing.T) {
		paramtable.Init()
		origGate := paramtable.Get().DataCoordCfg.MultiScalarIndexEnable.SwapTempValue("true")
		defer paramtable.Get().DataCoordCfg.MultiScalarIndexEnable.SwapTempValue(origGate)

		m := &IndexMeta{
			Indexes: map[UniqueID]map[UniqueID]*model.Index{
				10: {
					200: {
						CollectionID: 10,
						FieldID:      102,
						IndexID:      200,
						IndexName:    "age",
						IsAutoIndex:  true,
						IndexParams: []*commonpb.KeyValuePair{
							{Key: common.IndexTypeKey, Value: indexparamcheck.IndexHybrid},
							{Key: common.IndexVisibleKey, Value: "false"},
						},
						UserIndexParams: []*commonpb.KeyValuePair{
							{Key: common.IndexTypeKey, Value: common.AutoIndexName},
							{Key: common.IndexVisibleKey, Value: "false"},
						},
					},
					201: {
						CollectionID: 10,
						FieldID:      102,
						IndexID:      201,
						IndexName:    "inv",
						IsAutoIndex:  false,
						IndexParams: []*commonpb.KeyValuePair{
							{Key: common.IndexTypeKey, Value: indexparamcheck.IndexINVERTED},
						},
						UserIndexParams: []*commonpb.KeyValuePair{
							{Key: common.IndexTypeKey, Value: indexparamcheck.IndexINVERTED},
						},
					},
				},
			},
		}

		// Replay original unnamed AUTOINDEX(visible=false) after scalar AutoIndex default drifted HYBRID -> INVERTED.
		// Must match the original AutoIndex (200) rather than the named INVERTED sibling (201, visible=true).
		replay := &indexpb.CreateIndexRequest{
			CollectionID: 10,
			FieldID:      102,
			IsAutoIndex:  true,
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: indexparamcheck.IndexINVERTED},
				{Key: common.IndexVisibleKey, Value: "false"},
			},
			UserIndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: common.AutoIndexName},
				{Key: common.IndexVisibleKey, Value: "false"},
			},
		}
		gotID, gotName, err := m.PlanCreateIndex(context.Background(), replay, "age", false, false)
		require.ErrorIs(t, err, ErrIndexOperationIgnored)
		assert.Equal(t, UniqueID(200), gotID)
		assert.Equal(t, "age", gotName)
	})

	t.Run("filterIndexParams canonicalizes JSON whitespace and key order", func(t *testing.T) {
		excludeConfig := func(k string, _ any) bool {
			return indexparams.IsConfigableIndexParam(k)
		}
		filteredA := filterIndexParams([]*commonpb.KeyValuePair{
			{Key: common.ParamsKey, Value: `{ "b" : 2 , "a" : 1 }`},
		}, excludeConfig)
		filteredB := filterIndexParams([]*commonpb.KeyValuePair{
			{Key: common.ParamsKey, Value: `{"a":1,"b":2,"mmap.enabled":"true"}`},
		}, excludeConfig)
		require.Len(t, filteredA, 1)
		require.Len(t, filteredB, 1)
		assert.Equal(t, `{"a":1,"b":2}`, filteredA[0].GetValue())
		assert.Equal(t, filteredA[0].GetValue(), filteredB[0].GetValue())

		// Vector index idempotency succeeds regardless of nested JSON formatting in UserIndexParams.
		vecStored := &model.Index{
			TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}},
			UserIndexParams: []*commonpb.KeyValuePair{
				{Key: common.ParamsKey, Value: `{"M": 16, "efConstruction": 200}`},
			},
		}
		vecRetry := &indexpb.CreateIndexRequest{
			TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}},
			UserIndexParams: []*commonpb.KeyValuePair{
				{Key: common.ParamsKey, Value: `{"efConstruction":200,"M":16}`},
			},
		}
		assert.True(t, checkParams(context.Background(), vecStored, vecRetry))
	})

	t.Run("NGRAM build key matches leading zeros but not unbuildable legacy leading plus", func(t *testing.T) {
		paramtable.Init()
		origGate := Params.DataCoordCfg.MultiScalarIndexEnable.SwapTempValue("true")
		defer Params.DataCoordCfg.MultiScalarIndexEnable.SwapTempValue(origGate)

		kZero, ok := normalizeScalarBuildKey([]*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: indexparamcheck.IndexNGRAM},
			{Key: indexparamcheck.MinGramKey, Value: "02"},
			{Key: indexparamcheck.MaxGramKey, Value: "04"},
		}, false)
		require.True(t, ok)
		kCanon, ok := normalizeScalarBuildKey([]*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: indexparamcheck.IndexNGRAM},
			{Key: indexparamcheck.MinGramKey, Value: "2"},
			{Key: indexparamcheck.MaxGramKey, Value: "4"},
		}, false)
		require.True(t, ok)
		kPlus, ok := normalizeScalarBuildKey([]*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: indexparamcheck.IndexNGRAM},
			{Key: indexparamcheck.MinGramKey, Value: "+2"},
			{Key: indexparamcheck.MaxGramKey, Value: "4"},
		}, false)
		require.True(t, ok)
		assert.Equal(t, kCanon, kZero)
		assert.NotEqual(t, kCanon, kPlus)

		// Same-name retry with min_gram="2" must not silently match a stored legacy min_gram="+2".
		m := &IndexMeta{
			Indexes: map[UniqueID]map[UniqueID]*model.Index{
				10: {
					100: {
						CollectionID: 10,
						FieldID:      101,
						IndexID:      100,
						IndexName:    "ngram_legacy",
						IndexParams: []*commonpb.KeyValuePair{
							{Key: common.IndexTypeKey, Value: indexparamcheck.IndexNGRAM},
							{Key: indexparamcheck.MinGramKey, Value: "+2"},
							{Key: indexparamcheck.MaxGramKey, Value: "4"},
						},
					},
				},
			},
		}
		_, _, err := m.PlanCreateIndex(context.Background(), &indexpb.CreateIndexRequest{
			CollectionID: 10,
			FieldID:      101,
			IndexName:    "ngram_legacy",
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: indexparamcheck.IndexNGRAM},
				{Key: indexparamcheck.MinGramKey, Value: "2"},
				{Key: indexparamcheck.MaxGramKey, Value: "4"},
			},
		}, "ngram_legacy", false, false)
		require.Error(t, err)
		assert.NotErrorIs(t, err, ErrIndexOperationIgnored)
		assert.Contains(t, err.Error(), "index name is already used by another index in this collection")
	})

	t.Run("non-JSON scalar build key ignores stray json_* params in PlanCreateIndex and ValidateRestoredIndexes", func(t *testing.T) {
		paramtable.Init()
		orig := Params.DataCoordCfg.MultiScalarIndexEnable.SwapTempValue("true")
		defer Params.DataCoordCfg.MultiScalarIndexEnable.SwapTempValue(orig)

		m := &IndexMeta{
			Indexes: map[UniqueID]map[UniqueID]*model.Index{
				10: {
					100: {
						CollectionID: 10,
						FieldID:      101,
						IndexID:      100,
						IndexName:    "int_inv_a",
						IndexParams: []*commonpb.KeyValuePair{
							{Key: common.IndexTypeKey, Value: indexparamcheck.IndexINVERTED},
						},
					},
				},
			},
		}
		_, _, err := m.PlanCreateIndex(context.Background(), &indexpb.CreateIndexRequest{
			CollectionID: 10,
			FieldID:      101,
			IndexName:    "int_inv_b",
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: indexparamcheck.IndexINVERTED},
				{Key: common.JSONPathKey, Value: "/foo"},
				{Key: common.JSONCastTypeKey, Value: "VARCHAR"},
				{Key: common.JSONCastFunctionKey, Value: "STRING_TO_DOUBLE"},
			},
		}, "int_inv_b", false, false)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "already has index \"int_inv_a\" with the same definition")

		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 101, Name: "int_f", DataType: schemapb.DataType_Int64},
			},
		}
		err = ValidateRestoredIndexes(schema, []*indexpb.IndexInfo{
			{
				FieldID:   101,
				IndexName: "int_inv_a",
				IndexParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: indexparamcheck.IndexINVERTED},
				},
			},
			{
				FieldID:   101,
				IndexName: "int_inv_b",
				IndexParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: indexparamcheck.IndexINVERTED},
					{Key: common.JSONPathKey, Value: "/foo"},
				},
			},
		})
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "has duplicate scalar index definition")
	})

	t.Run("JSON NGRAM build key ignores legacy inapplicable json_cast_function", func(t *testing.T) {
		paramtable.Init()
		orig := Params.DataCoordCfg.MultiScalarIndexEnable.SwapTempValue("true")
		defer Params.DataCoordCfg.MultiScalarIndexEnable.SwapTempValue(orig)

		m := &IndexMeta{
			Indexes: map[UniqueID]map[UniqueID]*model.Index{
				10: {
					100: {
						CollectionID: 10,
						FieldID:      102,
						IndexID:      100,
						IndexName:    "legacy_ngram",
						IndexParams: []*commonpb.KeyValuePair{
							{Key: common.IndexTypeKey, Value: indexparamcheck.IndexNGRAM},
							{Key: common.JSONPathKey, Value: "/a"},
							{Key: common.JSONCastTypeKey, Value: "VARCHAR"},
							{Key: common.JSONCastFunctionKey, Value: "STRING_TO_DOUBLE"},
							{Key: indexparamcheck.MinGramKey, Value: "2"},
							{Key: indexparamcheck.MaxGramKey, Value: "3"},
						},
					},
				},
			},
		}
		_, _, err := m.PlanCreateIndex(context.Background(), &indexpb.CreateIndexRequest{
			CollectionID: 10,
			FieldID:      102,
			IndexName:    "n2",
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: indexparamcheck.IndexNGRAM},
				{Key: common.JSONPathKey, Value: "/a"},
				{Key: common.JSONCastTypeKey, Value: "VARCHAR"},
				{Key: indexparamcheck.MinGramKey, Value: "2"},
				{Key: indexparamcheck.MaxGramKey, Value: "3"},
			},
		}, "n2", false, true)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "already has index \"legacy_ngram\" with the same definition")
	})
}
