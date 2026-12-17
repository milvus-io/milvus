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
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type testReadHost struct{}

func (*testReadHost) ResolveCollection(context.Context, string, string) (*CollectionMetadata, error) {
	panic("unexpected metadata lookup")
}

func (*testReadHost) InvalidateCollection(context.Context, string, string) {
	panic("unexpected invalidation")
}

func (*testReadHost) AllocTimestamp(context.Context) (uint64, error) {
	panic("unexpected TSO allocation")
}

func (*testReadHost) Enabled() bool { return true }

func (*testReadHost) EnsureCollectionReady(context.Context, string, string) error {
	panic("unexpected load")
}

func testCollection(t *testing.T, version int32) *CollectionMetadata {
	t.Helper()
	schema, err := schemautil.NewSchemaInfo(&schemapb.CollectionSchema{
		Name: "books", Version: version,
		Fields: []*schemapb.FieldSchema{
			{Name: "id", FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{Name: "tenant", FieldID: 101, DataType: schemapb.DataType_Int64},
		},
	})
	require.NoError(t, err)
	return &CollectionMetadata{
		DBName: "db", CollectionName: "books", CollectionID: 55, Schema: schema,
		PartitionIDs: map[string]int64{"p0": 10, "p1": 11, "p2": 12},
		VChannels:    []string{"books_55v0"},
	}
}

func testViewClient(t *testing.T, cfg ViewQueryClientConfig) *viewQueryClient {
	t.Helper()
	c := NewViewQueryClient(cfg, nil, nil, nil).(*viewQueryClient)
	t.Cleanup(func() { require.NoError(t, c.Close()) })
	return c
}

func TestNewViewQueryClient(t *testing.T) {
	setupTestReplicaRouting(t)
	response := statisticsResponse(1, 42).GetPrimary()
	plan := &fakeQueryPlanClient{plan: response.Plan, growingInlineResponse: response.GrowingInlineResponse}
	channels := []string{"p_1v0"}
	client := NewViewQueryClient(ViewQueryClientConfig{MaxRetries: 7}, plan, nil, &scanResolver{vchannels: channels})
	defer client.Close()
	require.Equal(t, 7, client.(*viewQueryClient).scanner.MaxRetries())
	available, err := client.HasAvailableReplicas(t.Context(), channels)
	require.NoError(t, err)
	require.True(t, available)
	for _, barrier := range []uint64{0, 99} {
		req := &StatisticsRequest{CollectionID: 1, PartitionIDs: []int64{10}, BarrierMVCC: barrier}
		count, err := client.Statistics(t.Context(), req)
		require.NoError(t, err)
		require.EqualValues(t, 42, count)
		require.Equal(t, req.CollectionID, plan.planReq.GetCollectionId())
		require.Equal(t, req.PartitionIDs, plan.planReq.GetStatisticsRequest().GetPartitionIds())
		require.Equal(t, barrier, plan.planReq.GetBarrierMvcc())
	}
	require.Equal(t, 2, plan.planReqCount)

	search, err := client.Search(t.Context(), &SearchRequest{})
	require.Nil(t, search)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	query, err := client.Query(t.Context(), &QueryRequest{})
	require.Nil(t, query)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.ErrorContains(t, err, "read requires a metadata provider")
	explain, err := client.ExplainSearch(t.Context(), &SearchRequest{})
	require.Nil(t, explain)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.Equal(t, 2, plan.planReqCount)
}

func TestClassifyLoadError(t *testing.T) {
	binding := &frame.ReadBinding{CollectionID: 55, PartitionIDs: []int64{10, 12}}
	loaded := &querypb.GetQueryViewLoadInfoResponse{Status: merr.Success(), PartitionIDs: []int64{12, 10, 13}}
	partial := &querypb.GetQueryViewLoadInfoResponse{Status: merr.Success(), PartitionIDs: []int64{10}}
	transient := merr.Wrap(merr.ErrQueryViewNotReady, "recovering")
	wire := viewerror.NewGRPCStatusFromError(viewerror.NewViewInvalidated("handoff")).Err()
	for _, tc := range []struct {
		name         string
		err          error
		info         *querypb.GetQueryViewLoadInfoResponse
		rpcErr, want error
	}{
		{"loaded", transient, loaded, nil, transient},
		{"loaded transport", status.Error(codes.Unavailable, "dial"), loaded, nil, merr.ErrServiceUnavailable},
		{"released", wire, &querypb.GetQueryViewLoadInfoResponse{Status: merr.Status(merr.ErrCollectionNotLoaded)}, nil, merr.ErrCollectionNotLoaded},
		{"dropped", merr.ErrServiceUnavailable, nil, merr.ErrCollectionNotFound, merr.ErrCollectionNotFound},
		{"partial", viewerror.NewViewNotFound("view"), partial, nil, merr.ErrPartitionNotLoaded},
		{"probe failed", transient, nil, context.DeadlineExceeded, transient},
		{"probe not ready", transient, &querypb.GetQueryViewLoadInfoResponse{Status: merr.Status(merr.ErrServiceNotReady)}, nil, transient},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			checks := patchLoadCheck(t, func(_ context.Context, req *querypb.GetQueryViewLoadInfoRequest) (*querypb.GetQueryViewLoadInfoResponse, error) {
				calls++
				require.Equal(t, int64(55), req.CollectionID)
				require.Zero(t, req.Version)
				return tc.info, tc.rpcErr
			})
			c := testViewClient(t, ViewQueryClientConfig{LoadInfoClient: checks.client})
			got := c.scanner.classifyLoadError(t.Context(), binding, tc.err)
			require.ErrorIs(t, got, tc.want)
			require.Equal(t, 1, calls)
			if tc.want == transient {
				require.Same(t, transient, got)
			}
		})
	}

	c := testViewClient(t, ViewQueryClientConfig{LoadInfoClient: &loadCheckTestClient{}})
	for _, err := range []error{merr.ErrCollectionNotLoaded, merr.ErrPartitionNotLoaded, merr.ErrCollectionNotFound, merr.ErrQueryPlan, context.Canceled, context.DeadlineExceeded} {
		got := c.scanner.classifyLoadError(t.Context(), binding, err)
		require.True(t, errors.Is(got, err))
		require.Equal(t, merr.Status(err).GetCode(), merr.Status(got).GetCode())
	}
	require.Same(t, transient, QueryViewLoadError(t.Context(), nil, 55, nil, transient))
}

func TestReadMetadataFallback(t *testing.T) {
	c := testViewClient(t, ViewQueryClientConfig{MetadataProvider: &testReadHost{}, TSOProvider: &testReadHost{}})
	meta := testCollection(t, 0)
	mockey.PatchConvey("Strong falls back to TSO after a transient TTL probe failure", t, func() {
		lookup := mockey.Mock((*testReadHost).ResolveCollection).Return(mockey.Sequence(nil, merr.ErrServiceUnavailable).Then(meta, nil)).Build()
		clock := mockey.Mock((*testReadHost).AllocTimestamp).Return(uint64(99), nil).Build()
		b, err := c.resolveReadBinding(t.Context(), readSpec{ReadRequest: &ReadRequest{}}, nil)
		require.NoError(t, err)
		require.EqualValues(t, 99, b.GuaranteeTimestamp)
		require.Equal(t, 2, lookup.Times())
		require.Equal(t, 1, clock.Times())
	})
	mockey.PatchConvey("Missing metadata needs TSO and a successful second lookup", t, func() {
		lookup := mockey.Mock((*testReadHost).ResolveCollection).Return(nil, nil).Build()
		clock := mockey.Mock((*testReadHost).AllocTimestamp).Return(uint64(99), nil).Build()
		_, err := c.resolveReadBinding(t.Context(), readSpec{ReadRequest: &ReadRequest{}}, nil)
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
		require.Equal(t, 2, lookup.Times())
		require.Equal(t, 1, clock.Times())
	})
}
