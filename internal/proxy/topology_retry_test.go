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

package proxy

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/milvus-io/milvus-proto/go-api/v2/commonpb"
	"github.com/milvus-io/milvus/internal/proxy/shardclient"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/pkg/v2/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v2/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v2/util/merr"
	"github.com/milvus-io/milvus/pkg/v2/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v2/util/typeutil"
)

type topologyRetryQueryNode struct {
	types.QueryNodeClient
	failure *commonpb.Status
	calls   []int64
}

func (n *topologyRetryQueryNode) outcome(node int64) *commonpb.Status {
	n.calls = append(n.calls, node)
	if node == 1 {
		return n.failure
	}
	return merr.Success()
}

func (n *topologyRetryQueryNode) Query(_ context.Context, req *querypb.QueryRequest, _ ...grpc.CallOption) (*internalpb.RetrieveResults, error) {
	return &internalpb.RetrieveResults{Status: n.outcome(req.GetReq().GetBase().GetTargetID())}, nil
}

func (n *topologyRetryQueryNode) Search(_ context.Context, req *querypb.SearchRequest, _ ...grpc.CallOption) (*internalpb.SearchResults, error) {
	return &internalpb.SearchResults{Status: n.outcome(req.GetReq().GetBase().GetTargetID())}, nil
}

func TestTaskTopologyErrorRefreshesWithinDeadline(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	require.NoError(t, pt.Save(pt.ProxyCfg.ReplicaSelectionPolicy.Key, shardclient.LatencyWeighted))
	require.NoError(t, pt.Save(pt.ProxyCfg.HedgingEnabled.Key, "false"))
	t.Cleanup(func() { pt.Reset(pt.ProxyCfg.ReplicaSelectionPolicy.Key); pt.Reset(pt.ProxyCfg.HedgingEnabled.Key) })
	for _, query := range []bool{false, true} {
		for _, failure := range []*commonpb.Status{{ErrorCode: commonpb.ErrorCode_NotShardLeader}, merr.Status(merr.WrapErrCollectionNotLoaded(100)), merr.Status(merr.WrapErrChannelNotFound("ch"))} {
			synctest.Test(t, func(t *testing.T) {
				mgr := shardclient.NewMockShardClientManager(t)
				node := int64(1)
				mgr.EXPECT().GetShard(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(context.Context, bool, string, string, int64, string) ([]shardclient.NodeInfo, error) {
					return []shardclient.NodeInfo{{NodeID: node, Serviceable: true}}, nil
				})
				mgr.EXPECT().InvalidateShardLeaderCache([]int64{100}).Run(func([]int64) { node = 2 }).Once()
				qn := &topologyRetryQueryNode{failure: failure}
				mgr.EXPECT().GetClient(mock.Anything, mock.Anything).Return(qn, nil)
				lb := shardclient.NewLBPolicyImpl(mgr)
				defer lb.Close()
				workload := shardclient.ChannelWorkload{CollectionID: 100, Channel: "ch", Nq: 1}
				if query {
					task := &queryTask{shardclientMgr: mgr, lb: lb, RetrieveRequest: &internalpb.RetrieveRequest{Base: &commonpb.MsgBase{}, CollectionID: 100}, resultBuf: typeutil.NewConcurrentSet[*internalpb.RetrieveResults]()}
					workload.Exec = task.queryShard
				} else {
					task := &searchTask{shardClientMgr: mgr, lb: lb, SearchRequest: &internalpb.SearchRequest{Base: &commonpb.MsgBase{}, CollectionID: 100}}
					workload.Exec = task.searchShard
				}
				ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
				defer cancel()
				start := time.Now()
				require.NoError(t, lb.ExecuteWithRetry(ctx, workload))
				require.Equal(t, []int64{1, 2}, qn.calls)
				require.Equal(t, 10*time.Millisecond, time.Since(start))
			})
		}
	}
}
