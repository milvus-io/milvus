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

package dql

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
)

func legacyNamespaceTestSchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name:            "legacy_ns_coll",
		EnableNamespace: true,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: common.NamespaceFieldName, DataType: schemapb.DataType_VarChar, IsPartitionKey: true},
			{
				FieldID:    102,
				Name:       "vec",
				DataType:   schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}},
			},
		},
	}
}

func TestQueryTaskPreExecuteNamespaceCompatibility(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	schema := legacyNamespaceTestSchema()
	info := &metacache.CollectionInfo{
		CollID: 100,
		DBName: "default",
		Schema: mustNewSchemaInfo(schema),
	}

	idPatch := mockey.Mock((*metacache.MetaCache).GetCollectionID).Return(int64(100), nil).Build()
	defer idPatch.UnPatch()
	infoPatch := mockey.Mock((*metacache.MetaCache).GetCollectionInfo).Return(info, nil).Build()
	defer infoPatch.UnPatch()
	partPatch := mockey.Mock(GetPartitionIDs).Return([]int64{1}, nil).Build()
	defer partPatch.UnPatch()
	partsIdxPatch := mockey.Mock((*metacache.MetaCache).GetPartitionsIndex).Return([]string{"_default_0"}, nil).Build()
	defer partsIdxPatch.UnPatch()
	partIDPatch := mockey.Mock((*metacache.MetaCache).GetPartitionID).Return(int64(1), nil).Build()
	defer partIDPatch.UnPatch()

	newTask := func(ns *string) *QueryTask {
		return &QueryTask{
			baseTask: baseTask{MetaCache: newTestCache()},
			ctx:      ctx,
			RetrieveRequest: &internalpb.RetrieveRequest{
				Base: &commonpb.MsgBase{Timestamp: 200},
			},
			request: &milvuspb.QueryRequest{
				DbName:         "default",
				CollectionName: schema.Name,
				Expr:           "pk > 0",
				OutputFields:   []string{"pk"},
				Namespace:      ns,
			},
		}
	}

	for _, ns := range []string{"", "tenant_a"} {
		t.Run("rejects namespace="+ns, func(t *testing.T) {
			nsVal := ns
			err := newTask(&nsVal).PreExecute(ctx)
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			assert.ErrorContains(t, err, "namespace")
		})
	}

	t.Run("allows legacy namespace collection without namespace parameter", func(t *testing.T) {
		task := newTask(nil)
		err := task.PreExecute(ctx)
		require.NoError(t, err)
	})
}

func TestSearchTaskPreExecuteNamespaceCompatibility(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	schema := legacyNamespaceTestSchema()
	info := &metacache.CollectionInfo{
		CollID: 100,
		DBName: "default",
		Schema: mustNewSchemaInfo(schema),
	}
	placeholder, err := proto.Marshal(&commonpb.PlaceholderGroup{
		Placeholders: []*commonpb.PlaceholderValue{{
			Tag:    "$0",
			Type:   commonpb.PlaceholderType_FloatVector,
			Values: [][]byte{make([]byte, 16)},
		}},
	})
	require.NoError(t, err)

	idPatch := mockey.Mock((*metacache.MetaCache).GetCollectionID).Return(int64(100), nil).Build()
	defer idPatch.UnPatch()
	infoPatch := mockey.Mock((*metacache.MetaCache).GetCollectionInfo).Return(info, nil).Build()
	defer infoPatch.UnPatch()
	partsIdxPatch := mockey.Mock((*metacache.MetaCache).GetPartitionsIndex).Return([]string{"_default_0"}, nil).Build()
	defer partsIdxPatch.UnPatch()
	partIDPatch := mockey.Mock((*metacache.MetaCache).GetPartitionID).Return(int64(1), nil).Build()
	defer partIDPatch.UnPatch()

	newSearchTask := func(req *milvuspb.SearchRequest) *SearchTask {
		return &SearchTask{
			baseTask: baseTask{MetaCache: newTestCache()},
			ctx:      ctx,
			SearchRequest: &internalpb.SearchRequest{
				Base: &commonpb.MsgBase{Timestamp: 200},
			},
			request: req,
			tr:      timerecord.NewTimeRecorder("ns-compat-test"),
		}
	}

	baseSearchParams := []*commonpb.KeyValuePair{
		{Key: AnnsFieldKey, Value: "vec"},
		{Key: TopKKey, Value: "3"},
		{Key: common.MetricTypeKey, Value: metric.L2},
		{Key: ParamsKey, Value: `{}`},
	}

	for _, ns := range []string{"", "tenant_a"} {
		t.Run("search rejects namespace="+ns, func(t *testing.T) {
			nsVal := ns
			task := newSearchTask(&milvuspb.SearchRequest{
				DbName:         "default",
				CollectionName: schema.Name,
				Nq:             1,
				SearchInput:    &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: placeholder},
				SearchParams:   baseSearchParams,
				Namespace:      &nsVal,
			})
			err := task.PreExecute(ctx)
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			assert.ErrorContains(t, err, "namespace")
		})
	}

	t.Run("hybrid search rejects top-level namespace", func(t *testing.T) {
		ns := "tenant_a"
		req := ConvertHybridSearchToSearch(&milvuspb.HybridSearchRequest{
			DbName:         "default",
			CollectionName: schema.Name,
			Namespace:      &ns,
			RankParams:     []*commonpb.KeyValuePair{{Key: LimitKey, Value: "3"}},
			Requests: []*milvuspb.SearchRequest{{
				Nq:           1,
				SearchInput:  &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: placeholder},
				SearchParams: baseSearchParams,
			}},
		})
		err := newSearchTask(req).PreExecute(ctx)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.ErrorContains(t, err, "namespace")
	})

	t.Run("hybrid search rejects sub-request namespace", func(t *testing.T) {
		ns := "tenant_b"
		req := ConvertHybridSearchToSearch(&milvuspb.HybridSearchRequest{
			DbName:         "default",
			CollectionName: schema.Name,
			RankParams:     []*commonpb.KeyValuePair{{Key: LimitKey, Value: "3"}},
			Requests: []*milvuspb.SearchRequest{{
				Nq:           1,
				Namespace:    &ns,
				SearchInput:  &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: placeholder},
				SearchParams: baseSearchParams,
			}},
		})
		err := newSearchTask(req).PreExecute(ctx)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.ErrorContains(t, err, "namespace")
	})

	t.Run("allows legacy namespace collection without namespace parameter", func(t *testing.T) {
		task := newSearchTask(&milvuspb.SearchRequest{
			DbName:         "default",
			CollectionName: schema.Name,
			Nq:             1,
			SearchInput:    &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: placeholder},
			SearchParams:   baseSearchParams,
		})
		err := task.PreExecute(ctx)
		require.NoError(t, err)
	})
}
