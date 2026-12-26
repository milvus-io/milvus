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
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/util/querymeter"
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
				&milvuspb.SearchResults{Status: merr.Status(merr.ErrQueryViewNotReady)}, false, false, false, nil,
			).Then(&milvuspb.SearchResults{Status: merr.Success()}, false, false, false, nil)).Build()
			defer search.UnPatch()

			resp, err := node.Search(t.Context(), req)
			require.NoError(t, err)
			if tc.iterator {
				require.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrQueryViewNotReady)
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
			&milvuspb.QueryResults{Status: merr.Status(merr.ErrQueryViewNotReady)}, querymeter.ReadBytes{}, nil).Build()
		defer query.UnPatch()
		resp, err := node.Query(t.Context(), &milvuspb.QueryRequest{
			CollectionName: "collection",
			QueryParams:    []*commonpb.KeyValuePair{{Key: IteratorField, Value: "1"}},
		})
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrQueryViewNotReady)
		require.Equal(t, 1, query.Times())
	})

	t.Run("HybridSearch ignores rank params", func(t *testing.T) {
		search := mockey.Mock((*Proxy).hybridSearch).Return(mockey.Sequence(
			&milvuspb.SearchResults{Status: merr.Status(merr.ErrQueryViewNotReady)}, false, false, nil,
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
			{name: "retired schema and expired requery", failures: []error{
				merr.Wrap(merr.ErrQueryViewNotReady, "old schema retired"),
				merr.Wrap(merr.Wrap(merr.ErrQueryViewNotReady, "requery expired"), "requery"),
			}, calls: 3, refreshes: 2},
			{name: "bounded", failures: []error{merr.Wrap(merr.ErrQueryViewNotReady, "missing"), merr.Wrap(merr.ErrQueryViewNotReady, "missing"), merr.Wrap(merr.ErrQueryViewNotReady, "missing"), merr.Wrap(merr.ErrQueryViewNotReady, "missing")}, calls: 4, refreshes: 3},
			{name: "iterator keeps binding", isIterator: true, failures: []error{merr.Wrap(merr.ErrQueryViewNotReady, "expired")}, calls: 1},

			{name: "removed field fails after refresh", failures: []error{merr.Wrap(merr.ErrQueryViewNotReady, "old schema retired"), merr.WrapErrParameterInvalidMsg("field was removed")}, calls: 2, refreshes: 1},
			{name: "canceled", failures: []error{context.Canceled}, calls: 1},
			{name: "input error", failures: []error{merr.WrapErrAsInputError(merr.Wrap(merr.ErrQueryViewNotReady, "invalid input"))}, calls: 1},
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
				err := node.retryDQL(context.Background(), "db", "collection", tc.isIterator, func(context.Context) (bool, error) {
					calls++
					if calls <= len(tc.failures) {
						return false, tc.failures[calls-1]
					}
					return false, nil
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
