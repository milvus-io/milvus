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

	"github.com/milvus-io/milvus-proto/go-api/v2/milvuspb"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/proxy/shardclient"
	"github.com/milvus-io/milvus/pkg/v2/util/merr"
	"github.com/milvus-io/milvus/pkg/v2/util/paramtable"
)

func TestRunAnalyzerChannelHandoffRefreshesWithinDeadline(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	require.NoError(t, pt.Save(pt.ProxyCfg.ReplicaSelectionPolicy.Key, shardclient.LatencyWeighted))
	defer pt.Reset(pt.ProxyCfg.ReplicaSelectionPolicy.Key)
	synctest.Test(t, func(t *testing.T) {
		mgr := shardclient.NewMockShardClientManager(t)
		node := int64(1)
		mgr.EXPECT().GetShardLeaderList(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return([]string{"ch"}, nil)
		mgr.EXPECT().GetShard(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(context.Context, bool, string, string, int64, string) ([]shardclient.NodeInfo, error) {
			return []shardclient.NodeInfo{{NodeID: node, Serviceable: true}}, nil
		})
		mgr.EXPECT().InvalidateShardLeaderCache([]int64{100}).Run(func([]int64) { node = 2 }).Once()
		qn := mocks.NewMockQueryNodeClient(t)
		qn.EXPECT().RunAnalyzer(mock.Anything, mock.Anything).Return(&milvuspb.RunAnalyzerResponse{Status: merr.Status(merr.WrapErrChannelNotFound("ch"))}, nil).Once()
		success := &milvuspb.RunAnalyzerResponse{Status: merr.Success()}
		qn.EXPECT().RunAnalyzer(mock.Anything, mock.Anything).Return(success, nil).Once()
		mgr.EXPECT().GetClient(mock.Anything, mock.Anything).Return(qn, nil)
		lb := shardclient.NewLBPolicyImpl(mgr)
		defer lb.Close()
		task := &RunAnalyzerTask{RunAnalyzerRequest: &milvuspb.RunAnalyzerRequest{}, collectionID: 100, lb: lb}
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		start := time.Now()
		require.NoError(t, task.Execute(ctx))
		require.Same(t, success, task.result)
		require.Equal(t, 10*time.Millisecond, time.Since(start))
	})
}
