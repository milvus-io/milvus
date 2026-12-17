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

package queryclient

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestLegacyScannerKeepsBindingAndAttemptOptions(t *testing.T) {
	client := NewLegacyViewQueryClient(ViewQueryClientConfig{MaxRetries: 5}, nil, nil, nil)
	defer client.Close()
	scanner := LegacyScanner{LegacyClient: client.Legacy()}
	require.Equal(t, 5, scanner.MaxRetries())
	retry := viewerror.NewViewInvalidated("failed worker")
	binding := &frame.ReadBinding{ReadSchema: &schemapb.CollectionSchema{Version: 17}, MVCC: &viewpb.QueryPlanMVCC{GrowingTimetick: 13, TransformingTimetick: 11}}
	search := frame.CompiledSearchPlan{Request: &internalpb.SearchRequest{Nq: 1}, Binding: binding, ReduceStreamChunkBytes: 52}
	defer mockey.Mock((*legacyClient).Search).To(func(_ *legacyClient, _ context.Context, r *LegacySearchRequest) (*LegacySearchResult, error) {
		require.Same(t, binding.MVCC, r.MVCC)
		require.Zero(t, r.BarrierMVCC)
		require.Same(t, search.Request, r.Req)
		require.Equal(t, 52, r.ReduceStreamChunkBytes)
		if r.AllowStreaming {
			require.Same(t, retry, r.RetryErrors[0])
			return &LegacySearchResult{Plans: []ShardPlan{}}, nil
		}
		return nil, nil
	}).Build().UnPatch()
	_, _, err := scanner.SearchBatch(t.Context(), search)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	stream, err := scanner.SearchStream(t.Context(), search, []error{retry})
	require.NoError(t, err)
	require.NotNil(t, stream.Batch.Plans)
	query := frame.CompiledQueryPlan{Request: &internalpb.RetrieveRequest{SchemaVersion: 17}, Binding: &frame.ReadBinding{
		BarrierMVCC: 45, ReadSchema: binding.ReadSchema, RetainedPlans: []frame.ShardPlan{},
	}, Purpose: frame.QueryRetained, ReduceStreamChunkBytes: 1024}
	defer mockey.Mock((*legacyClient).Query).To(func(_ *legacyClient, _ context.Context, r *LegacyQueryRequest) (*LegacyQueryResult, error) {
		require.Same(t, query.Request, r.Req)
		require.Nil(t, r.MVCC)
		require.EqualValues(t, 45, r.BarrierMVCC)
		require.Equal(t, 1024, r.ReduceStreamChunkBytes)
		require.Same(t, binding.ReadSchema, r.Schema)
		if r.AllowStreaming {
			require.Same(t, retry, r.RetryErrors[0])
			return nil, nil
		}
		require.NotNil(t, r.Plans)
		require.Empty(t, r.Plans)
		return &LegacyQueryResult{Plans: r.Plans}, nil
	}).Build().UnPatch()
	_, plans, err := scanner.QueryBatch(t.Context(), query)
	require.NoError(t, err)
	require.NotNil(t, plans)
	query.Binding.RetainedPlans = nil
	query.Purpose = frame.QueryOrdinary
	_, err = scanner.QueryStream(t.Context(), query, []error{retry})
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}
