// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package proxy

import (
	"context"
	"slices"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/proxy/taskmodel"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestDQLIteratorViewRefresh(t *testing.T) {
	node := &Proxy{metaCache: &metacache.MetaCache{}}
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	for _, tc := range []struct {
		value    string
		advanced bool
		iterator bool
	}{
		{}, // No iterator flag.
		{value: "false"},
		{value: "true", iterator: true},
		{value: "True", iterator: true},
		{value: "1"},
		{value: "t"},
		{value: "T"},
		{value: "TRUE"},
		{value: "TrUe"},
		{value: "true", advanced: true},
	} {
		name := "Search/omitted"
		req := &milvuspb.SearchRequest{CollectionName: "collection"}
		if tc.value != "" {
			name = "Search/" + tc.value
			req.SearchParams = []*commonpb.KeyValuePair{{Key: IteratorField, Value: tc.value}}
		}
		if tc.advanced {
			name = "Search/with subrequests"
			req.SubReqs = []*milvuspb.SubSearchRequest{{}}
		}
		t.Run(name, func(t *testing.T) {
			search := mockey.Mock((*Proxy).search).Return(mockey.Sequence(
				&milvuspb.SearchResults{Status: merr.Status(merr.ErrQueryViewSchemaMismatch)}, false, false, false, nil,
			).Then(&milvuspb.SearchResults{Status: merr.Success()}, false, false, false, nil)).Build()
			defer search.UnPatch()

			resp, err := node.Search(t.Context(), req)
			require.NoError(t, err)
			if tc.iterator {
				require.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrQueryViewSchemaMismatch)
				require.Equal(t, 1, search.Times())
			} else {
				require.NoError(t, merr.Error(resp.GetStatus()))
				require.Equal(t, 2, search.Times())
			}
		})
	}

	t.Run("Query accepts 1", func(t *testing.T) {
		previous := rateCol
		require.NoError(t, node.initRateCollector())
		t.Cleanup(func() { rateCol = previous })
		query := mockey.Mock((*Proxy).executeQuery).Return(
			&milvuspb.QueryResults{Status: merr.Status(merr.ErrQueryViewSchemaMismatch)}, querymeter.ReadBytes{}, nil).Build()
		defer query.UnPatch()
		resp, err := node.Query(t.Context(), &milvuspb.QueryRequest{
			CollectionName: "collection",
			QueryParams:    []*commonpb.KeyValuePair{{Key: IteratorField, Value: "1"}},
		})
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrQueryViewSchemaMismatch)
		require.Equal(t, 1, query.Times())
	})

	t.Run("HybridSearch ignores rank params", func(t *testing.T) {
		search := mockey.Mock((*Proxy).hybridSearch).Return(mockey.Sequence(
			&milvuspb.SearchResults{Status: merr.Status(merr.ErrQueryViewSchemaMismatch)}, false, false, nil,
		).Then(&milvuspb.SearchResults{Status: merr.Success()}, false, false, nil)).Build()
		defer search.UnPatch()
		resp, err := node.HybridSearch(t.Context(), &milvuspb.HybridSearchRequest{
			CollectionName: "collection",
			RankParams:     []*commonpb.KeyValuePair{{Key: IteratorField, Value: "true"}},
		})
		require.NoError(t, err)
		require.NoError(t, merr.Error(resp.GetStatus()))
		require.Equal(t, 2, search.Times())
	})
}

func TestDQLViewRefresh(t *testing.T) {
	t.Cleanup(func() { require.NoError(t, Params.Reset(Params.ProxyCfg.EnableAutoLoad.Key)) })
	// Even worker-attributed batch errors have already had shard-local retries.
	worker := mockey.Mock((*queryclient.QueryRetryContext).WorkerAttributedFailure).Return(true).Build()
	defer worker.UnPatch()
	ready := mockey.Mock((*Proxy).ensureCollectionReady).Return(nil).Build()
	defer ready.UnPatch()
	for _, autoLoad := range []string{"false", "true"} {
		require.NoError(t, Params.Save(Params.ProxyCfg.EnableAutoLoad.Key, autoLoad))
		for _, tc := range []struct {
			name             string
			isIterator       bool
			failures         []error
			calls, refreshes int
		}{
			{name: "successive schema changes", failures: []error{
				merr.Wrap(merr.ErrQueryViewSchemaMismatch, "old schema retired"),
				merr.Wrap(merr.Wrap(merr.ErrQueryViewSchemaMismatch, "schema changed again"), "requery"),
			}, calls: 3, refreshes: 2},
			{name: "view unavailable keeps schema", failures: []error{merr.ErrQueryViewNotReady}, calls: 1},
			{name: "batch unavailable", failures: []error{merr.ErrServiceUnavailable}, calls: 1},
			{name: "overload", failures: []error{merr.ErrServiceTooManyRequests}, calls: 1},
			{name: "inconsistent requery bounded", failures: []error{merr.ErrInconsistentRequery, merr.ErrInconsistentRequery, merr.ErrInconsistentRequery}, calls: 3},
			{name: "mixed budget", failures: []error{merr.ErrQueryViewSchemaMismatch, merr.ErrInconsistentRequery, merr.ErrQueryViewSchemaMismatch}, calls: 3, refreshes: 2},
			{name: "iterator keeps view", isIterator: true, failures: []error{merr.ErrQueryViewNotReady}, calls: 1},
			{name: "input view error", failures: []error{merr.WrapErrAsInputError(merr.ErrQueryViewNotReady)}, calls: 1},
			{name: "bounded", failures: []error{merr.Wrap(merr.ErrQueryViewSchemaMismatch, "missing"), merr.Wrap(merr.ErrQueryViewSchemaMismatch, "missing"), merr.Wrap(merr.ErrQueryViewSchemaMismatch, "missing"), merr.Wrap(merr.ErrQueryViewSchemaMismatch, "missing")}, calls: 3, refreshes: 3},
			{name: "iterator keeps binding", isIterator: true, failures: []error{merr.Wrap(merr.ErrQueryViewSchemaMismatch, "expired")}, calls: 1, refreshes: 1},
			{name: "removed field fails after refresh", failures: []error{merr.Wrap(merr.ErrQueryViewSchemaMismatch, "old schema retired"), merr.WrapErrParameterInvalidMsg("field was removed")}, calls: 2, refreshes: 1},
			{name: "canceled", failures: []error{context.Canceled}, calls: 1},
			{name: "input error", failures: []error{merr.WrapErrAsInputError(merr.Wrap(merr.ErrQueryViewSchemaMismatch, "invalid input"))}, calls: 1},
		} {
			t.Run(autoLoad+"/"+tc.name, func(t *testing.T) {
				node := &Proxy{metaCache: &metacache.MetaCache{}}
				node.UpdateStateCode(commonpb.StateCode_Healthy)
				calls, refreshes := 0, 0
				patch := mockey.Mock((*metacache.MetaCache).RemoveCollection).To(func(_ *metacache.MetaCache, ctx context.Context, db, collection string) {
					require.NoError(t, ctx.Err())
					require.Equal(t, "db", db)
					require.Equal(t, "collection", collection)
					refreshes++
				}).Build()
				defer patch.UnPatch()
				err := node.retryDQL(context.Background(), "db", "collection", tc.isIterator, func(context.Context) error {
					calls++
					if calls <= len(tc.failures) {
						return tc.failures[calls-1]
					}
					return nil
				})
				require.Equal(t, tc.calls, calls)
				require.Equal(t, tc.refreshes, refreshes)
				if tc.calls > len(tc.failures) {
					require.NoError(t, err)
				} else {
					require.ErrorIs(t, err, tc.failures[tc.calls-1])
				}
			})
		}
	}
	require.Zero(t, ready.Times(), "View refreshes must not call EnsureCollectionReady")
}

func TestRetryReadViewErrors(t *testing.T) {
	node := &Proxy{metaCache: &metacache.MetaCache{}}
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	for _, tc := range []struct {
		name                     string
		err                      error
		wantCalls, wantEvictions int
	}{
		{"batch", merr.Wrap(merr.ErrQueryViewNotReady, "retired"), 1, 0},
		{"stale schema", merr.ErrQueryViewSchemaMismatch, 3, 3},
		{"input", merr.WrapErrAsInputError(merr.ErrQueryViewNotReady), 1, 0},
		{"timeout", context.DeadlineExceeded, 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			remove := mockey.Mock((*metacache.MetaCache).RemoveCollection).Return().Build()
			defer remove.UnPatch()
			calls := 0
			err := node.RetryRead(t.Context(), "db", "collection", func(context.Context) error {
				calls++
				return tc.err
			})
			require.ErrorIs(t, err, tc.err)
			require.Equal(t, tc.wantCalls, calls)
			require.Equal(t, tc.wantEvictions, remove.Times())
		})
	}
}

// Give each plan a distinct QN and replica and capture the request's exclusions.
func mockDQLRetryPlans(t *testing.T, client *dqlRetryClient, percentile bool, exclusions *[][]int64) {
	t.Helper()

	encoded, err := proto.Marshal(&planpb.PlanNode{Node: &planpb.PlanNode_Query{Query: &planpb.QueryPlanNode{}}})
	require.NoError(t, err)
	planner := mockey.Mock((*dqlRetryPlanClient).GetQueryPlan).To(func(_ *dqlRetryPlanClient, ctx context.Context, _ types.PChannelInfoAssigned, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		*exclusions = append(*exclusions, slices.Clone(req.GetRoutingConstraints().GetExcludedQueryNodeIds()))
		client.server.replicaID.Store(int64(len(*exclusions)))
		resp, err := client.server.GetQueryPlan(ctx, req)
		plan := resp.Groups[0]
		plan.Routes[0].WorkNodes[0].GetQueryNode().NodeId = int64(10 + len(*exclusions))
		if percentile {
			// Retain the effective percentile predicate from Phase 1.
			plan.Request = &viewpb.QueryPlanGroup_LegacyRetrieveRequest{LegacyRetrieveRequest: &internalpb.RetrieveRequest{
				CollectionID: 100, SerializedExprPlan: encoded, Aggregates: []*planpb.Aggregate{{Op: planpb.AggregateOp_percentile}},
			}}
		}
		return resp, err
	}).Build()
	t.Cleanup(func() { planner.UnPatch() })
}

// Use the real Legacy client so the parent sees the normalized error, shard
// counts and the failed worker recorded by the retained fanout.
func TestDQLRetainedParentRetry(t *testing.T) {
	for _, tc := range []struct {
		name                string
		percentile          bool
		failure, want       error
		priorShards, rounds int
	}{
		{"PK disconnect", false, viewerror.NewOnShutdownError("draining"), merr.ErrServiceUnavailable, 0, 3},
		{"PK view retired", false, viewerror.NewViewInvalidated("gone"), merr.ErrQueryViewNotReady, 0, 3},
		{"percentile disconnect", true, viewerror.NewOnShutdownError("draining"), merr.ErrServiceUnavailable, 0, 3},
		{"percentile view retired", true, viewerror.NewViewNotFound("gone"), merr.ErrQueryViewNotReady, 0, 3},
		{"shard exhausted", false, viewerror.NewOnShutdownError("draining"), merr.ErrServiceUnavailable, 3, 1},
		{"overload", false, merr.ErrServiceTooManyRequests, merr.ErrServiceTooManyRequests, 0, 1},
		{"input", true, merr.ErrParameterInvalid, merr.ErrParameterInvalid, 0, 1},
		{"excluded", false, viewerror.NewAllCandidatesExcluded(), merr.ErrServiceUnavailable, 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := &Proxy{}
			client := newDQLRetryClient(t, "hot", queryclient.Config{})
			r := queryclient.NewQueryRetryContext()
			ctx := queryclient.WithQueryRetryContext(t.Context(), r)
			var attempts int
			var exclusions [][]int64
			mockDQLRetryPlans(t, client, tc.percentile, &exclusions)
			worker := mockey.Mock((*dqlRetryServiceClient).QueryOnView).To(func(_ *dqlRetryServiceClient, ctx context.Context, _ int64, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
				if tc.percentile && req.GetLegacyReq().GetLimit() != -1 {
					return client.server.QueryOnView(ctx, req)
				}
				return nil, tc.failure
			}).Build()
			defer worker.UnPatch()
			legacy := client.Legacy()
			search := &queryclient.LegacySearchRequest{Req: &internalpb.SearchRequest{CollectionID: 100, Nq: 1, Topk: 1, MetricType: "IP"}}
			for range tc.priorShards {
				_, err := legacy.Search(ctx, search)
				require.NoError(t, err)
			}
			err := node.retryDQL(ctx, "db", "collection", false, func(ctx context.Context) error {
				attempts++
				require.Same(t, r, queryclient.QueryRetryContextFromContext(ctx))
				require.False(t, r.RetainedFailure())
				req := &queryclient.LegacyQueryRequest{Req: &internalpb.RetrieveRequest{CollectionID: 100}}
				if tc.percentile {
					res, err := legacy.Query(ctx, req)
					require.NoError(t, err)
					req.Plans = res.GetPlans()
					req.PercentileCandidates = true
				} else {
					res, err := legacy.Search(ctx, search)
					require.NoError(t, err)
					req.Plans = res.GetPlans()
				}
				_, err := legacy.Query(ctx, req)
				return err
			})
			require.ErrorIs(t, err, tc.want)
			require.Equal(t, tc.rounds, attempts)
			require.Equal(t, tc.rounds+tc.priorShards, r.ShardAttempts(100, "v0"))
			require.Len(t, exclusions, tc.rounds+tc.priorShards)
			require.Equal(t, tc.rounds > 1 || tc.priorShards > 0, r.RetainedFailure())
			if tc.rounds > 1 && tc.want == merr.ErrServiceUnavailable {
				require.ElementsMatch(t, []int64{11, 12}, exclusions[2])
			}
		})
	}
}

func TestRetryReadBoundsReadinessWaits(t *testing.T) {
	enableAutoLoad(t)
	node := &Proxy{}
	ready := mockey.Mock((*Proxy).ensureCollectionReady).Return(merr.ErrQueryViewNotReady).Build()
	defer ready.UnPatch()
	reads := 0
	err := node.RetryRead(t.Context(), "db", "collection", func(ctx context.Context) error {
		reads++
		return merr.ErrCollectionNotLoaded
	})
	require.ErrorIs(t, err, merr.ErrQueryViewNotReady)
	require.Equal(t, 1, reads)
	require.Equal(t, 2, ready.Times())

	require.NoError(t, Params.Save(Params.ProxyCfg.EnableAutoLoad.Key, "false"))
	node.UpdateStateCode(commonpb.StateCode_Abnormal)
	err = node.RetryRead(t.Context(), "db", "collection", func(context.Context) error {
		t.Fatal("unhealthy proxy must not start a read")
		return nil
	})
	require.Error(t, err)
}

func TestRetryReadDMLTopologyReread(t *testing.T) {
	node := &Proxy{}
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	require.NoError(t, Params.Save(Params.ProxyCfg.EnableAutoLoad.Key, "false"))

	// Topology-reconciliation reread after a successful Strong read must retry
	// even though neither RetainedFailure nor WorkerAttributedFailure is set.
	attempts := 0
	err := node.RetryRead(t.Context(), "db", "collection", func(context.Context) error {
		attempts++
		if attempts == 1 {
			return taskmodel.WrapDMLTopologyReread(merr.Wrap(merr.ErrQueryViewNotReady, "partial update must reread its published write channels"))
		}
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, 2, attempts)

	// Repeated rereads stay bounded by the whole-request budget and preserve
	// ErrQueryViewNotReady wire projection when exhausted.
	attempts = 0
	err = node.RetryRead(t.Context(), "db", "collection", func(context.Context) error {
		attempts++
		return taskmodel.WrapDMLTopologyReread(merr.Wrap(merr.ErrQueryViewNotReady, "partial update must reread its published write channels"))
	})
	require.ErrorIs(t, err, merr.ErrQueryViewNotReady)
	require.Contains(t, err.Error(), "partial update must reread its published write channels")
	require.ErrorIs(t, merr.Error(merr.Status(err)), merr.ErrQueryViewNotReady)
	require.Equal(t, 3, attempts)

	// Ordinary ErrQueryViewNotReady without retained worker attribution stays non-retried.
	attempts = 0
	err = node.RetryRead(t.Context(), "db", "collection", func(context.Context) error {
		attempts++
		return merr.Wrap(merr.ErrQueryViewNotReady, "ordinary batch not ready")
	})
	require.ErrorIs(t, err, merr.ErrQueryViewNotReady)
	require.Equal(t, 1, attempts)
}
