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

//go:build test && dynamic

package cmek

import (
	"context"
	"encoding/json"
	"path"
	"sort"
	"testing"

	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/discoverer"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/tests/integration/cluster/process"
)

func snapshotWALWriters(t *testing.T, sessions *clientv3.GetResponse) discoverer.WALWriters {
	t.Helper()
	writers := make(discoverer.WALWriters)
	for _, kv := range sessions.Kvs {
		var node sessionutil.SessionRaw
		require.NoError(t, json.Unmarshal(kv.Value, &node))
		if !node.Stopping {
			writers.Observe(&node)
		}
	}
	return writers
}

func findQueryPlanRoute(response *viewpb.GetQueryPlanResponse, replicaID int64, version *viewpb.QueryViewVersion) (*viewpb.QueryPlanGroup, *viewpb.ReplicaRoute) {
	for _, group := range response.GetGroups() {
		for _, route := range group.GetRoutes() {
			if route.GetReplicaId() != replicaID {
				continue
			}
			if proto.Equal(&viewpb.QueryViewVersion{
				DataVersion:  group.GetDataVersion(),
				QueryVersion: route.GetQueryVersion(),
			}, version) {
				return group, route
			}
		}
	}
	return nil, nil
}

// Keep physical QN metrics separate from durable QV requirements and live SN serving.
func (s *RawDataSuite) parquetReadSnapshot(ctx context.Context, collectionID int64) v3ReadSnapshot {
	snapshot := v3ReadSnapshot{Loaded: make(map[int64][]v3LoadedIdentity), Serving: make(map[int64][]v3ServingIdentity)}
	request, err := metricsinfo.ConstructGetMetricsRequest(map[string]interface{}{
		metricsinfo.MetricTypeKey: metricsinfo.SegmentKey, metricsinfo.MetricRequestParamCollectionIDKey: collectionID,
	})
	s.Require().NoError(err)
	for _, node := range s.Cluster.GetAllQueryNodes() {
		response, err := node.MustGetClient(ctx).GetMetrics(ctx, request)
		s.Require().NoError(merr.CheckRPCCall(response, err))
		var segments []*metricsinfo.Segment
		s.Require().NoError(json.Unmarshal([]byte(response.GetResponse()), &segments))
		for _, segment := range segments {
			if segment.CollectionID == collectionID && segment.State == "Sealed" {
				snapshot.Loaded[segment.SegmentID] = append(snapshot.Loaded[segment.SegmentID], v3LoadedIdentity{NodeID: segment.NodeID})
			}
		}
	}
	distribution := s.GetQueryViewDistribution(ctx, collectionID)
	prefix := path.Join(s.Cluster.RootPath(), "meta", "session", "streamingnode-")
	sessions, err := s.Cluster.EtcdCli.Get(ctx, prefix, clientv3.WithPrefix())
	s.Require().NoError(err)
	writers := snapshotWALWriters(s.T(), sessions)
	for _, view := range distribution.UpViews {
		id := qviews.ShardID{VChannel: view.GetMeta().GetVchannel(), ReplicaID: view.GetMeta().GetReplicaId()}
		writer := writers[funcutil.ToPhysicalChannel(id.VChannel)]
		if writer.Session == nil {
			snapshot.Unserviceable = true
			continue
		}
		assignment := writer.Assignment()
		conn, err := process.DailGRPClient(ctx, assignment.Node.Address, s.Cluster.RootPath(), assignment.Node.ServerID)
		s.Require().NoError(err)
		rpcctx := handler.EncodeQueryViewPChannelToOutgoingContext(ctx, assignment.Channel)
		response, err := viewpb.NewQueryPlanServiceClient(conn).GetQueryPlan(rpcctx, &viewpb.GetQueryPlanRequest{
			CollectionId: collectionID, Vchannel: id.VChannel,
			Mvcc:    &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Strong},
			Request: &viewpb.GetQueryPlanRequest_StatisticsRequest{StatisticsRequest: &viewpb.StatisticsRequest{}},
		})
		_ = conn.Close()
		group, route := findQueryPlanRoute(response, id.ReplicaID, view.GetMeta().GetVersion())
		if err != nil || group == nil {
			snapshot.Unserviceable = true
			continue
		}
		s.Require().Positive(route.GetQueryVersion())
		growing := group.GetGrowingInlineResponse().GetStatisticsResponse()
		s.Require().NotNil(growing, "statistics must observe the selected SN runtime")
		snapshot.Growing = snapshot.Growing || growing.GetRowCount() != 0
		routed := make(map[int64]bool)
		for _, worker := range route.GetWorkNodes() {
			s.Require().NotNil(worker.GetQueryNode(), "statistics routes sealed reads to QNs")
			routed[worker.GetQueryNode().GetNodeId()] = true
		}
		for _, node := range view.GetQueryNode() {
			for _, partition := range node.GetPartitions() {
				for i, segmentID := range partition.GetSegmentIds() {
					snapshot.Unserviceable = snapshot.Unserviceable || !routed[node.GetNodeId()]
					s.Require().Len(partition.GetSegmentManifestVersions(), len(partition.GetSegmentIds()), "V3 views require explicit manifest versions")
					snapshot.Serving[segmentID] = append(snapshot.Serving[segmentID], v3ServingIdentity{NodeID: node.GetNodeId(), MinimumManifestVersion: partition.GetSegmentManifestVersions()[i]})
				}
			}
		}
	}
	for _, nodes := range snapshot.Serving {
		sort.Slice(nodes, func(i, j int) bool { return nodes[i].NodeID < nodes[j].NodeID })
	}
	return snapshot
}
