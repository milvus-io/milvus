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
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/pkg/v3/extension"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestSearchByPKPrecheckBeforeLookup(t *testing.T) {
	node := NewExecuteDQLTestProxy(t, 1, 1)
	c := attachProxySearch(t, node, searchByPKTestSchema(true))
	lookup := mockey.Mock(mockey.GetMethod(c.Legacy(), "Query")).Return(nil, merr.ErrServiceInternal).Build()
	defer lookup.UnPatch()
	for _, tc := range []struct {
		name    string
		mutate  func(*milvuspb.SearchRequest)
		message string
	}{
		{"namespace", func(r *milvuspb.SearchRequest) { r.Namespace = proto.String("namespace") }, "namespace is not supported"},
		{"hybrid", func(r *milvuspb.SearchRequest) { r.SubReqs = []*milvuspb.SubSearchRequest{{}} }, "search by IDs is not supported for hybrid search"},
		{"bad collection", func(r *milvuspb.SearchRequest) {
			r.SearchParams = append(r.SearchParams, &commonpb.KeyValuePair{Key: "collection_id", Value: "not-an-id"})
		}, "value for collection id is invalid"},
		{"zero collection", func(r *milvuspb.SearchRequest) {
			r.SearchParams = append(r.SearchParams, &commonpb.KeyValuePair{Key: "collection_id", Value: "0"})
		}, "collection id 0"},
		{"stale collection", func(r *milvuspb.SearchRequest) {
			r.SearchParams = append(r.SearchParams, &commonpb.KeyValuePair{Key: "collection_id", Value: "456"})
		}, "collection id 456"},
		{"duplicate", func(r *milvuspb.SearchRequest) { r.GetIds().GetIntId().Data = []int64{2, 2} }, "duplicate IDs"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := searchByPKRequest([]int64{1})
			tc.mutate(req)
			before := proto.CloneOf(req)
			rsp, err := node.Search(t.Context(), req)
			require.NoError(t, err)
			require.ErrorContains(t, merr.Error(rsp.GetStatus()), tc.message)
			require.True(t, proto.Equal(before, req))
		})
	}
	require.Zero(t, lookup.Times())
}

func attachProxySearch(t *testing.T, node *Proxy, schema *schemapb.CollectionSchema) queryclient.ViewQueryClient {
	t.Helper()
	meta := &queryclient.CollectionMetadata{Schema: mustNewSchemaInfo(schema), CollectionID: 42, VChannels: []string{"channel"}}
	resolve := mockey.Mock(viewReadHost.ResolveCollection).Return(meta, nil).Build()
	t.Cleanup(func() { resolve.UnPatch() })
	cfg := node.ViewQueryClientConfig()
	cfg.AutoLoader = nil
	client := queryclient.NewViewQueryClient(cfg, nil, nil, nil)
	node.viewQueryClient = client
	t.Cleanup(client.Close)
	return client
}

func searchByPKLookup(t *testing.T, client queryclient.ViewQueryClient, ids []int64, vectors []float32, valid []bool) *mockey.Mocker {
	t.Helper()
	fields := searchByPKQueryResult(ids, vectors, valid).GetFieldsData()
	result := &internalpb.RetrieveResults{CostAggregation: &internalpb.CostAggregation{QueryReadUsage: &internalpb.QueryReadUsage{DataBytes: 24}}, FieldsData: fields, Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}}}}
	patch := mockey.Mock(mockey.GetMethod(client.Legacy(), "Query")).Return(&queryclient.LegacyQueryResult{Results: []*internalpb.RetrieveResults{result}}, nil).Build()
	t.Cleanup(func() { patch.UnPatch() })
	return patch
}

func TestSearchByPKExpansionAndUsage(t *testing.T) {
	paramtable.Init()
	oldCost := Params.QueryNodeCfg.StorageUsageTrackingEnabled.SwapTempValue("true")
	defer Params.QueryNodeCfg.StorageUsageTrackingEnabled.SwapTempValue(oldCost)

	p := NewExecuteDQLTestProxy(t, 1, 1)
	schema := searchByPKTestSchema(true)
	schema.Version = 3

	c := attachProxySearch(t, p, schema)
	lookup := searchByPKLookup(t, c, []int64{1, 2, 3}, []float32{2, 2, 3, 3}, []bool{false, true, true})
	compact := &schemapb.SearchResultData{NumQueries: 2, TopK: 2, Topks: []int64{1, 2}, Scores: []float32{.9, .8, .7}, Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{3, 1, 2}}}}}
	scan := mockey.Mock(mockey.GetMethod(c.Legacy(), "Search")).To(func(_ context.Context, r *queryclient.LegacySearchRequest) (*queryclient.LegacySearchResult, error) {
		assert.EqualValues(t, 2, r.Req.Nq)
		return &queryclient.LegacySearchResult{Results: []*internalpb.SearchResults{{MetricType: "IP", NumQueries: 2, TopK: 2, ResultData: proto.CloneOf(compact), ScannedTotalBytes: 64, SearchReadUsage: &internalpb.QueryReadUsage{DataBytes: 40}}}}, nil
	}).Build()
	defer scan.UnPatch()
	req := searchByPKRequest([]int64{3, 1, 2})
	before := proto.CloneOf(req)
	ctx, usage := querymeter.WithSearchUsage(t.Context())
	vectors := metrics.ProxySearchVectors.WithLabelValues(paramtable.GetStringNodeID(), req.DbName, req.CollectionName, extension.QueryResourceGroupFromContext(ctx))
	initial := testutil.ToFloat64(vectors)
	resp, err := p.Search(ctx, req)
	require.Equal(t, initial+2, testutil.ToFloat64(vectors))
	require.NoError(t, err)
	require.NoError(t, merr.Error(resp.GetStatus()))
	require.Equal(t, 1, lookup.Times())
	require.Equal(t, 1, scan.Times())
	require.Equal(t, "64", resp.Status.GetExtraInfo()["scanned_total_bytes"])
	require.Same(t, schema, usage.ResultSchema())
	require.True(t, proto.Equal(before, req))
	require.EqualValues(t, 3, resp.Results.NumQueries)
	require.Equal(t, []int64{1, 0, 2}, resp.Results.Topks)
	require.Equal(t, compact.GetScores(), resp.Results.Scores)

	// The legacy hook measures the physical ANN page. SDK expansion must
	// never charge it for the extra empty query slot.
	reporter := &queryUsageReporter{}
	defer mockey.Mock(hookutil.GetExtension).Return(reporter).Build().UnPatch()
	resp, err = p.Search(t.Context(), req)
	require.NoError(t, err)
	require.NoError(t, merr.Error(resp.GetStatus()))
	require.Equal(t, []int64{1, 0, 2}, resp.Results.Topks)
	require.Len(t, reporter.reports, 1)
	physical := proto.CloneOf(resp)
	physical.Results.NumQueries, physical.Results.Topks = 2, compact.Topks
	require.Equal(t, proto.Size(physical), reporter.reports[0].(map[string]any)[hookutil.ResultDataSizeKey])
}

func TestSearchByPKAllNullSkipsANNReport(t *testing.T) {
	p := NewExecuteDQLTestProxy(t, 1, 1)
	client := attachProxySearch(t, p, searchByPKTestSchema(true))
	lookup := searchByPKLookup(t, client, []int64{1}, nil, []bool{false})
	reporter := &queryUsageReporter{}
	defer mockey.Mock(hookutil.GetExtension).Return(reporter).Build().UnPatch()
	resp, err := p.Search(t.Context(), searchByPKRequest([]int64{1}))
	require.NoError(t, err)
	require.NoError(t, merr.Error(resp.GetStatus()))
	require.Equal(t, 1, lookup.Times())
	require.Equal(t, []int64{0}, resp.Results.Topks)
	require.Empty(t, reporter.reports)
}
