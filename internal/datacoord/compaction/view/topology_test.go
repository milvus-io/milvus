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

package view

import (
	"context"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestCollectionTopologyOmitsFailedQueryNodeMemory(t *testing.T) {
	coord := mocks.NewMixCoord(t)
	coord.EXPECT().GetReplicas(mock.Anything, mock.Anything).Return(&milvuspb.GetReplicasResponse{}, nil)
	payload, err := metricsinfo.MarshalTopology(&metricsinfo.QueryCoordTopology{
		Cluster: metricsinfo.QueryClusterTopology{ConnectedNodes: []metricsinfo.QueryNodeInfos{
			{BaseComponentInfos: metricsinfo.BaseComponentInfos{ID: 11, HasError: true}},
			{BaseComponentInfos: metricsinfo.BaseComponentInfos{ID: 12, HardwareInfos: metricsinfo.HardwareMetrics{Memory: 1024}}},
		}},
	})
	require.NoError(t, err)
	coord.EXPECT().GetQcMetrics(mock.Anything, mock.Anything).Return(&milvuspb.GetMetricsResponse{Status: merr.Success(), Response: payload}, nil)
	sessions := sessionutil.NewMockSession(t)
	sessions.EXPECT().GetSessions(mock.Anything, typeutil.QueryNodeRole).Return(nil, 0, nil)
	nodes := session.NewMockNodeManager(t)
	nodes.EXPECT().GetClientIDs().Return(nil)

	topology, err := NewMetricsNodeMemoryQuerier(nodes, coord, sessions).GetCollectionTopology(context.Background(), 1)
	require.NoError(t, err)
	require.Equal(t, map[int64]uint64{12: 1024}, topology.QueryNodeMemory)
}
