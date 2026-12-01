// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package queryclient

import (
	"context"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestAdaptiveHedgeOnDirectoryPublication(t *testing.T) {
	for _, weighted := range []bool{false, true} {
		for _, publish := range []time.Duration{150 * time.Millisecond, 250 * time.Millisecond, 0, -1} {
			t.Run(fmt.Sprintf("weighted=%v/publish=%s", weighted, publish), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					release := make(chan struct{})
					planner := &adaptiveTestPlanner{plan: func(_ context.Context, shard qviews.ShardID, _ *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
						return adaptiveTestPlan(shard), nil
					}}
					service := &adaptiveTestService{search: func(_ context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
						if req.GetShardId().GetReplicaId() == 1 {
							<-release
						}
						return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Success(), NumQueries: 1}}, nil
					}}
					client := adaptiveTestClient(planner, service)
					cfg := adaptiveTestConfig()
					cfg.LatencyWeighted = weighted
					cfg.HedgeMinDelay = 200 * time.Millisecond
					client.selectionConfig = func() ReplicaSelectionConfig { return cfg }
					route := client.replicas.channels["channel"]
					route.snapshot.Replicas = route.snapshot.Replicas[:1]
					counter := metrics.ProxyReplicaHedgeCount.WithLabelValues(paramtable.GetStringNodeID(), "skipped_no_replica")
					before := testutil.ToFloat64(counter)
					sent := metrics.ProxyReplicaHedgeCount.WithLabelValues(paramtable.GetStringNodeID(), "sent")
					sentBefore := testutil.ToFloat64(sent)
					if publish > 0 {
						published := make(chan struct{})
						defer func() { <-published }()
						go func() {
							defer close(published)
							time.Sleep(publish)
							for i := 0; i < 3; i++ {
								route.mu.Lock()
								route.snapshot = qviews.ReplicaSnapshot{Valid: true, Replicas: []qviews.Replica{{ReplicaID: 1}, {ReplicaID: 2}}}
								close(route.changed)
								route.changed = make(chan struct{})
								route.mu.Unlock()
								time.Sleep(10 * time.Millisecond)
							}
						}()
					} else {
						go func() {
							if publish < 0 {
								time.Sleep(150 * time.Millisecond)
								route.mu.Lock()
								route.closed = true
								close(route.changed)
								route.mu.Unlock()
								time.Sleep(250 * time.Millisecond)
							} else {
								time.Sleep(400 * time.Millisecond)
							}
							close(release)
						}()
					}
					start := time.Now()
					plan, err := client.Search(t.Context(), &ShardSearchRequest{VChannel: "channel", Req: &internalpb.SearchRequest{CollectionID: 100}, Reducer: newLegacySearchCollector()})
					require.NoError(t, err)
					if publish > 0 {
						require.Equal(t, int64(2), plan.ShardID.ReplicaID)
						require.Equal(t, max(publish, 200*time.Millisecond), time.Since(start))
						close(release)
						require.Equal(t, sentBefore+1, testutil.ToFloat64(sent))
					} else {
						require.Equal(t, int64(1), plan.ShardID.ReplicaID)
						require.Equal(t, sentBefore, testutil.ToFloat64(sent))
						shard := client.selection.shardFor(replicaPolicyKey{channel: "channel", class: "search/Strong"})
						shard.mu.Lock()
						require.Empty(t, shard.keys)
						shard.mu.Unlock()
					}
					require.Equal(t, before, testutil.ToFloat64(counter))
				})
			})
		}
	}
}
