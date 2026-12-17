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

package proxy

import (
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestSearchByPKPrecheckBeforeLookup(t *testing.T) {
	paramtable.Init()
	lookup := mockey.Mock((*Proxy).query).Return(nil, segcore.StorageCost{}, merr.ErrServiceInternal).Build()
	defer lookup.UnPatch()
	node := &Proxy{}
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	namespaced := searchByPKRequest([]int64{1})
	namespaced.Namespace = proto.String("namespace")
	_, err := node.preflightSearchByPK(t.Context(), namespaced)
	require.ErrorContains(t, err, "namespace is not supported")

	hybrid := searchByPKRequest([]int64{1})
	hybrid.SubReqs = []*milvuspb.SubSearchRequest{{}}
	resp, _, _, _, err := node.search(t.Context(), hybrid, node.requestUsage(), false, false, false)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorIs(t, merr.Error(resp.Status), merr.ErrParameterInvalid)

	noVec := searchByPKTestSchema(false)
	noVec.Fields = noVec.Fields[:1]
	multi := searchByPKTestSchema(false)
	multi.Fields = append(multi.Fields, &schemapb.FieldSchema{Name: "other", FieldID: 102, DataType: schemapb.DataType_FloatVector})
	array := searchByPKTestSchema(false)
	array.Fields[1].DataType = schemapb.DataType_ArrayOfVector
	bm25 := searchByPKBM25Schema()
	bm25.Functions[0].InputFieldNames = nil
	noPK := searchByPKTestSchema(false)
	noPK.Fields[0].IsPrimaryKey = false
	varchar := searchByPKTestSchema(false)
	varchar.Fields[0].DataType = schemapb.DataType_VarChar
	base := searchByPKTestSchema(false)
	for _, tc := range []struct {
		schema  *schemapb.CollectionSchema
		field   string
		ids     []int64
		message string
	}{
		{base, "vec", []int64{1, 1}, "duplicate IDs"},
		{noVec, "", []int64{1}, "has no vector field"},
		{multi, "", []int64{1}, "multiple vector fields"},
		{base, "missing", []int64{1}, "vector field not found in schema"},
		{array, "vec", []int64{1}, "array of vector is not supported"},
		{bm25, "sparse", []int64{1}, "BM25 function has no input field"},
		{base, "id", []int64{1}, "not of vector data type"},
		{noPK, "vec", []int64{1}, "pk field"},
		{varchar, "vec", []int64{1}, "primary key is varchar"},
	} {
		t.Run(tc.message, func(t *testing.T) {
			req := searchByPKRequest(tc.ids)
			req.SearchParams[0].Value = tc.field
			preflight := &searchByPKPreflight{collectionInfo: &collectionInfo{CollID: 42, Schema: mustNewSchemaInfo(tc.schema)}}
			packed, err := node.transformSearchByPK(t.Context(), req, preflight)
			require.Nil(t, packed)
			require.ErrorContains(t, err, tc.message)
			require.NotNil(t, req.GetIds())
		})
	}
	require.Zero(t, lookup.Times())
}

func TestSearchByPKExpansionAndUsage(t *testing.T) {
	paramtable.Init()
	oldCost := Params.QueryNodeCfg.StorageUsageTrackingEnabled.SwapTempValue("true")
	defer Params.QueryNodeCfg.StorageUsageTrackingEnabled.SwapTempValue(oldCost)

	p := NewExecuteDQLTestProxy(t, 1, 1)
	schema := searchByPKTestSchema(true)
	schema.Version = 3
	p.setMetaCache(&executeDQLTestCache{Cache: &metacache.MetaCache{}})
	info := &collectionInfo{CollID: 42, Schema: mustNewSchemaInfo(schema)}
	defer mockey.Mock((*metacache.MetaCache).GetCollectionInfo).Return(info, nil).Build().UnPatch()
	lookup := searchByPKQueryResult([]int64{1, 2, 3}, []float32{2, 2, 3, 3}, []bool{false, true, true})
	defer mockey.Mock((*Proxy).query).Return(lookup, segcore.StorageCost{}, nil).Build().UnPatch()
	defer mockey.Mock((*searchTask).PreExecute).Return(nil).Build().UnPatch()
	execute := mockey.Mock((*searchTask).Execute).Return(nil).Build()
	defer execute.UnPatch()
	defer mockey.Mock((*searchTask).PostExecute).Return(nil).Build().UnPatch()
	defer mockey.Mock((*searchTask).ResultSchema).Return(schema).Build().UnPatch()
	defer mockey.Mock((*searchTask).ResultSizeInsufficient).Return(true).Build().UnPatch()
	defer mockey.Mock((*searchTask).StorageCost).Return(segcore.StorageCost{ScannedTotalBytes: 64}).Build().UnPatch()
	compact := &milvuspb.SearchResults{Status: merr.Success(), Results: &schemapb.SearchResultData{
		NumQueries: 2, Topks: []int64{1, 2}, Scores: []float32{.9, .8, .7},
	}}
	defer mockey.Mock((*searchTask).Result).Return(compact).Build().UnPatch()
	req := searchByPKRequest([]int64{3, 1, 2})
	before := proto.CloneOf(req)
	ctx, usage := querymeter.WithSearchUsage(t.Context())
	resp, insufficient, _, _, err := p.search(ctx, req, p.requestUsage(), true, false, true)
	require.NoError(t, err)
	require.NoError(t, merr.Error(resp.Status))
	require.True(t, insufficient)
	require.Equal(t, 1, execute.Times())
	require.Equal(t, "64", resp.Status.GetExtraInfo()["scanned_total_bytes"])
	require.Same(t, schema, usage.ResultSchema())
	require.True(t, proto.Equal(before, req))
	require.EqualValues(t, 3, resp.Results.NumQueries)
	require.Equal(t, []int64{1, 0, 2}, resp.Results.Topks)
	require.EqualValues(t, 2, compact.Results.NumQueries)
	require.Equal(t, []int64{1, 2}, compact.Results.Topks)
	require.Same(t, &compact.Results.Scores[0], &resp.Results.Scores[0])

	compact.Results.Topks = []int64{1}
	resp, _, _, _, err = p.search(ctx, req, p.requestUsage(), true, false, false)
	require.NoError(t, err)
	require.ErrorIs(t, merr.Error(resp.Status), merr.ErrServiceInternal)
	require.True(t, proto.Equal(before, req))
}
