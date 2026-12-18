//go:build test && dynamic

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

// Package querytest provides in-memory QueryView RPCs for Proxy task tests.
package querytest

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Shards supplies one replica and one unary worker per channel. Callbacks
// run concurrently across channels, just like the corresponding RPCs.
type Shards struct {
	queryclient.QueryPlanClient
	queryclient.ViewQueryServiceClient
	Channels    []string
	SearchCalls atomic.Int32
	QueryCalls  atomic.Int32
	Plan        func(context.Context, *viewpb.GetQueryPlanRequest, *viewpb.QueryPlan) error
	Search      func(context.Context, *viewpb.SearchOnViewRequest) (*internalpb.SearchResults, error)
	Query       func(context.Context, *viewpb.QueryOnViewRequest) (*internalpb.RetrieveResults, error)
}

// UseBatch selects unary RPCs for tests that do not already require a batch.
func UseBatch(t testing.TB) {
	t.Helper()
	item := &paramtable.Get().ProxyCfg.EnableReduceStream
	old := item.SwapTempValue("false")
	t.Cleanup(func() { item.SwapTempValue(old) })
}

func (s *Shards) Client(t testing.TB, cfg queryclient.ViewQueryClientConfig) queryclient.ViewQueryClient {
	t.Helper()
	client := queryclient.NewViewQueryClient(cfg, s, s, s)
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	return client
}

func (s *Shards) ResolveVChannels(context.Context, int64) ([]string, error) {
	if s.Channels == nil {
		return []string{"v0"}, nil
	}
	return s.Channels, nil
}

type subscription struct{}

func (subscription) Snapshot() qviews.ReplicaSnapshot {
	return qviews.ReplicaSnapshot{Valid: true, Replicas: []qviews.Replica{{ReplicaID: 1}}}
}

func (subscription) Close() error { return nil }

func (*Shards) SubscribeReplicas(_ string, notify wal.ReplicaWatchHandler) (wal.ReplicaWatchSubscription, error) {
	sub := subscription{}
	notify(sub.Snapshot())
	return sub, nil
}

func (s *Shards) GetQueryPlan(ctx context.Context, id qviews.ShardID, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
	plan := &viewpb.QueryPlan{
		ShardId: id.IntoProto(), Version: &viewpb.QueryViewVersion{QueryVersion: 1},
		Mvcc:      &viewpb.QueryPlanMVCC{GrowingTimetick: req.GetBarrierMvcc(), TransformingTimetick: req.GetBarrierMvcc()},
		WorkNodes: []*viewpb.QueryPlanWorkNode{{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: 1}}}},
	}
	if search := req.GetLegacySearchRequest(); search != nil {
		plan.Request = &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: search}
	} else {
		plan.Request = &viewpb.QueryPlan_LegacyRetrieveRequest{LegacyRetrieveRequest: req.GetLegacyRetrieveRequest()}
	}
	if s.Plan != nil {
		if err := s.Plan(ctx, req, plan); err != nil {
			return nil, err
		}
	}
	return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan}}, nil
}

func (s *Shards) QueryOnView(ctx context.Context, _ qviews.WorkNode, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
	s.QueryCalls.Add(1)
	rows := &internalpb.RetrieveResults{Status: merr.Success()}
	if s.Query != nil {
		var err error
		rows, err = s.Query(ctx, req)
		if err != nil {
			return nil, err
		}
	}
	return &viewpb.QueryOnViewResponse{LegacyResults: rows}, nil
}

func (s *Shards) SearchOnView(ctx context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
	s.SearchCalls.Add(1)
	rows := &internalpb.SearchResults{Status: merr.Success()}
	if s.Search != nil {
		var err error
		rows, err = s.Search(ctx, req)
		if err != nil {
			return nil, err
		}
	}
	return &viewpb.SearchOnViewResponse{LegacyResults: rows}, nil
}
