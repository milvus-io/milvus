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

package queryresource

import (
	"context"
	"encoding/binary"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/util/clusterparquet"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type stubSNResourceClient struct {
	datapb.DataCoordClient
	fn func(ctx context.Context, req *datapb.GetStreamingNodeQueryViewResourcesRequest) (*datapb.GetStreamingNodeQueryViewResourcesResponse, error)
}

func (s *stubSNResourceClient) GetStreamingNodeQueryViewResources(
	ctx context.Context,
	req *datapb.GetStreamingNodeQueryViewResourcesRequest,
	_ ...grpc.CallOption,
) (*datapb.GetStreamingNodeQueryViewResourcesResponse, error) {
	return s.fn(ctx, req)
}

func writeTestMCLVFile(t *testing.T, ctx context.Context, cm *countingMemChunkManager, segID, logID, groupID int64, cids []int32) int64 {
	t.Helper()
	raw, err := clusterparquet.MarshalMCLVParquet(groupID, cids)
	require.NoError(t, err)
	path := metautil.BuildVectorClusterLogPath(cm.RootPath(), 1, 2, segID, 101, logID)
	require.NoError(t, cm.Write(ctx, path, raw))
	return int64(len(raw))
}

func TestClusterViewModuleSynchronousCoWFaultIsolationAndSegCacheGC(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	cm := newCountingLocalChunkManager(t)

	// Snapshot has groups 10 (cids 1, 2), 20 (cids 1, 2), 30 (cid 1, 0 segments -> empty bit=1),
	// 40 (cid 1, corrupt MCLV -> FallbackGroups!), and 99 (pure-NULL is_null_group).
	ref := writeTestVectorSnapshotArtifact(t, ctx, cm, 2, 1, []clusterutil.CentroidRow{
		{GroupID: 10, ClusterLocalID: 1, Centroid: []float32{0, 0}},
		{GroupID: 10, ClusterLocalID: 2, Centroid: []float32{10, 0}},
		{GroupID: 20, ClusterLocalID: 1, Centroid: []float32{0, 10}},
		{GroupID: 20, ClusterLocalID: 2, Centroid: []float32{10, 10}},
		{GroupID: 30, ClusterLocalID: 1, Centroid: []float32{20, 20}},
		{GroupID: 40, ClusterLocalID: 1, Centroid: []float32{30, 30}},
	}, true)

	// Seg 101 (group 10): 3 rows in cid 1
	sz101 := writeTestMCLVFile(t, ctx, cm, 101, 9101, 10, []int32{1, 1, 1})
	// Seg 201 (group 20): 2 rows in cid 1
	sz201 := writeTestMCLVFile(t, ctx, cm, 201, 9201, 20, []int32{1, 1})
	// Seg 401 (group 40): corrupt MCLV bytes -> must isolate ONLY group 40 into FallbackGroups without failing Prepare!
	corruptPath := metautil.BuildVectorClusterLogPath(cm.RootPath(), 1, 2, 401, 101, 9401)
	require.NoError(t, cm.Write(ctx, corruptPath, []byte("corrupt-not-parquet-at-all")))
	// Seg 202 (added in DV2 to group 20): 4 rows in cid 2
	sz202 := writeTestMCLVFile(t, ctx, cm, 202, 9202, 20, []int32{2, 2, 2, 2})

	dv1 := &viewpb.DataVersion{StreamingVersion: 1, CompactVersion: 1}
	dv2 := &viewpb.DataVersion{StreamingVersion: 2, CompactVersion: 2}

	client := &stubSNResourceClient{
		fn: func(_ context.Context, req *datapb.GetStreamingNodeQueryViewResourcesRequest) (*datapb.GetStreamingNodeQueryViewResourcesResponse, error) {
			resp := &datapb.GetStreamingNodeQueryViewResourcesResponse{
				Status:       merr.Success(),
				CollectionId: req.GetCollectionId(),
				Vchannel:     req.GetVchannel(),
				DataVersion:  req.GetDataVersion(),
				ClusterStats: []*clusteringpb.ClusterSnapshotRef{ref},
			}
			if req.GetDataVersion().GetStreamingVersion() == 1 {
				resp.ClusterResources = []*datapb.StreamingNodeClusterResource{
					{SegmentId: 101, PartitionId: 2, ClusterGroupId: 10, ClusterSnapshotVersion: 1, NumRows: 3, MclvLogId: 9101, MclvFileSize: sz101},
					{SegmentId: 201, PartitionId: 2, ClusterGroupId: 20, ClusterSnapshotVersion: 1, NumRows: 2, MclvLogId: 9201, MclvFileSize: sz201},
					{SegmentId: 401, PartitionId: 2, ClusterGroupId: 40, ClusterSnapshotVersion: 1, NumRows: 5, MclvLogId: 9401, MclvFileSize: 26},
					{SegmentId: 991, PartitionId: 2, ClusterGroupId: 99, ClusterSnapshotVersion: 1, NumRows: 7}, // pure-NULL special group (0 MCLV)
				}
			} else {
				// DV2: group 10 unchanged (Seg 101 stays), group 20 dirty (Seg 201 removed, Seg 202 added), group 40 gone!
				resp.ClusterResources = []*datapb.StreamingNodeClusterResource{
					{SegmentId: 101, PartitionId: 2, ClusterGroupId: 10, ClusterSnapshotVersion: 1, NumRows: 3, MclvLogId: 9101, MclvFileSize: sz101},
					{SegmentId: 202, PartitionId: 2, ClusterGroupId: 20, ClusterSnapshotVersion: 1, NumRows: 4, MclvLogId: 9202, MclvFileSize: sz202},
					{SegmentId: 991, PartitionId: 2, ClusterGroupId: 99, ClusterSnapshotVersion: 1, NumRows: 7},
				}
			}
			return resp, nil
		},
	}

	rawMod, err := NewClusterResourceModuleBuilder(client, cm).NewRuntime()
	require.NoError(t, err)
	mod := rawMod.(*clusterViewModule)
	defer mod.Close()

	// 1. Prepare DV1 synchronously
	meta1 := &viewpb.QueryViewMeta{
		CollectionId: 1,
		Vchannel:     "v1",
		Version:      &viewpb.QueryViewVersion{DataVersion: dv1, QueryVersion: 1},
	}
	res1 := mod.BindView(meta1).(*clusterViewBinding)
	require.NoError(t, res1.Prepare(ctx, nil))

	pv1 := res1.pinnedView()
	require.NotNil(t, pv1)
	b1 := pv1.Partitions[2]
	require.NotNil(t, b1)
	require.Equal(t, map[int64]bool{40: true}, b1.FallbackGroups)
	require.Equal(t, map[int32]int64{1: 3}, b1.ViewMCCC[10])
	require.Equal(t, map[int32]int64{1: 2}, b1.ViewMCCC[20])
	require.Empty(t, b1.ViewMCCC[30])
	// EmptyClusterBitset:
	// slot 0 (g10,c1)=0, slot 1 (g10,c2)=1, slot 2 (g20,c1)=0, slot 3 (g20,c2)=1,
	// slot 4 (g30,c1,0 segs)=1, slot 5 (g40,c1,FallbackGroups)=0!
	require.Zero(t, b1.EmptyClusterBitset[0]&(1<<0))
	require.NotZero(t, b1.EmptyClusterBitset[0]&(1<<1))
	require.Zero(t, b1.EmptyClusterBitset[0]&(1<<2))
	require.NotZero(t, b1.EmptyClusterBitset[0]&(1<<3))
	require.NotZero(t, b1.EmptyClusterBitset[0]&(1<<4))
	require.Zero(t, b1.EmptyClusterBitset[0]&(1<<5))

	mod.mccc.mu.Lock()
	g10PtrDV1 := mod.mccc.partitions[2].groupMCCC[10]
	require.Len(t, mod.mccc.segCache, 2) // Seg 101 and Seg 201
	mod.mccc.mu.Unlock()

	// 2. Prepare DV2: Seg 101 hits segCache (0 re-read), group 10 shares *GroupMCCC pointer via CoW,
	//    group 20 updates (-Seg201 +Seg202), and snapshot HeadIndex is shared with 0 object reads!
	rangesBeforeDV2 := cm.ranges.Load()
	readsBeforeDV2 := cm.reads.Load()
	meta2 := &viewpb.QueryViewMeta{
		CollectionId: 1,
		Vchannel:     "v1",
		Version:      &viewpb.QueryViewVersion{DataVersion: dv2, QueryVersion: 1},
	}
	res2 := mod.BindView(meta2).(*clusterViewBinding)
	require.NoError(t, res2.Prepare(ctx, nil))
	require.Equal(t, readsBeforeDV2, cm.reads.Load(), "DV2 must do 0 full file reads because snapshot/head is pinned")
	require.Equal(t, rangesBeforeDV2+1, cm.ranges.Load(), "DV2 must perform exactly 1 16KiB tail read for newly added Seg 202")

	pv2 := res2.pinnedView()
	b2 := pv2.Partitions[2]
	require.Empty(t, b2.FallbackGroups)
	require.Equal(t, map[int32]int64{1: 3}, b2.ViewMCCC[10])
	require.Equal(t, map[int32]int64{2: 4}, b2.ViewMCCC[20])

	mod.mccc.mu.Lock()
	g10PtrDV2 := mod.mccc.partitions[2].groupMCCC[10]
	require.Len(t, mod.mccc.segCache, 3) // Seg 101 (refs=2), Seg 201 (refs=1), Seg 202 (refs=1)
	mod.mccc.mu.Unlock()
	require.Same(t, g10PtrDV1, g10PtrDV2, "unchanged group 10 must share immutable *GroupMCCC pointer via CoW")

	// 3. End-to-end Up-state Vector ANN routing against real C++ HeadIndex.SearchMasked (0 I/O, 0 locks)!
	qVec := make([]byte, 8)
	binary.LittleEndian.PutUint32(qVec[0:], math.Float32bits(0.1))
	binary.LittleEndian.PutUint32(qVec[4:], math.Float32bits(0.1))
	planBytes, err := proto.Marshal(&planpb.PlanNode{
		Node: &planpb.PlanNode_VectorAnns{
			VectorAnns: &planpb.VectorANNS{
				FieldId:   101,
				QueryInfo: &planpb.QueryInfo{Topk: 5, MetricType: "L2", SearchParams: `{"head_topk": 1}`},
			},
		},
	})
	require.NoError(t, err)
	phBytes, err := proto.Marshal(&commonpb.PlaceholderGroup{
		Placeholders: []*commonpb.PlaceholderValue{{
			Tag: "$0", Type: commonpb.PlaceholderType_FloatVector, Values: [][]byte{qVec},
		}},
	})
	require.NoError(t, err)
	rr := &ReadRuntime{
		clusterView: pv2,
		schema: &readSchema{
			indexInfos: []*indexpb.IndexInfo{{
				FieldID:     101,
				IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}},
			}},
		},
	}
	shardView := &viewpb.QueryViewOfShard{
		Meta: meta2,
		QueryNode: []*viewpb.QueryViewOfQueryNode{
			{NodeId: 1, Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 2, SegmentIds: []int64{101}}}},
			{NodeId: 2, Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 2, SegmentIds: []int64{202, 991}}}},
		},
	}
	qPlan := &viewpb.QueryPlan{
		WorkNodes: []*viewpb.QueryPlanWorkNode{
			{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: 1}}},
			{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: 2}}},
		},
		Request: &viewpb.QueryPlan_LegacySearchRequest{
			LegacySearchRequest: &internalpb.SearchRequest{
				CollectionID:       1,
				FieldId:            101,
				MetricType:         "L2",
				Topk:               5,
				Nq:                 1,
				SerializedExprPlan: planBytes,
				PlaceholderGroup:   phBytes,
			},
		},
	}
	prunedNode := rr.RouteClusterSearch(ctx, qPlan, shardView)
	require.True(t, prunedNode, "QN 2 (Seg 202 missed + Seg 991 special group) must be pruned completely in Phase 1")
	require.Len(t, qPlan.GetWorkNodes(), 1)
	require.EqualValues(t, 1, qPlan.GetWorkNodes()[0].GetQueryNode().GetNodeId())
	require.Equal(t, []uint32{0}, qPlan.GetWorkNodes()[0].GetVectorClusterHints()[101].GetQueryIndices())
	require.Equal(t, []uint32{1}, qPlan.GetWorkNodes()[0].GetVectorClusterHints()[101].GetClusterCounts())
	require.Equal(t, []int32{1}, qPlan.GetWorkNodes()[0].GetVectorClusterHints()[101].GetClusterIds())

	// 4. Release DV1 -> offline Seg 201 is immediately garbage-collected from segCache while surviving Seg 101 stays!
	res1.Release()
	mod.mccc.mu.Lock()
	require.Len(t, mod.mccc.segCache, 2) // Only Seg 101 and Seg 202 remain!
	mod.mccc.mu.Unlock()

	res2.Release()
	mod.mccc.mu.Lock()
	require.Empty(t, mod.mccc.segCache)
	require.Empty(t, mod.mccc.partitions)
	require.Empty(t, mod.mccc.partitionRefs)
	mod.mccc.mu.Unlock()
}

func TestRouteClusterSearchBypassesUnsupportedAndGpuBruteForceIndexes(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	cm := newCountingLocalChunkManager(t)

	ref := writeTestVectorSnapshotArtifact(t, ctx, cm, 2, 1, []clusterutil.CentroidRow{
		{GroupID: 10, ClusterLocalID: 1, Centroid: []float32{0, 0}},
		{GroupID: 20, ClusterLocalID: 1, Centroid: []float32{100, 100}},
	}, true)
	sz101 := writeTestMCLVFile(t, ctx, cm, 101, 9101, 10, []int32{1, 1})
	sz201 := writeTestMCLVFile(t, ctx, cm, 201, 9201, 20, []int32{1, 1})
	dv := &viewpb.DataVersion{StreamingVersion: 1, CompactVersion: 1}
	client := &stubSNResourceClient{
		fn: func(_ context.Context, req *datapb.GetStreamingNodeQueryViewResourcesRequest) (*datapb.GetStreamingNodeQueryViewResourcesResponse, error) {
			return &datapb.GetStreamingNodeQueryViewResourcesResponse{
				Status:       merr.Success(),
				CollectionId: req.GetCollectionId(),
				Vchannel:     req.GetVchannel(),
				DataVersion:  req.GetDataVersion(),
				ClusterStats: []*clusteringpb.ClusterSnapshotRef{ref},
				ClusterResources: []*datapb.StreamingNodeClusterResource{
					{SegmentId: 101, PartitionId: 2, ClusterGroupId: 10, ClusterSnapshotVersion: 1, NumRows: 2, MclvLogId: 9101, MclvFileSize: sz101},
					{SegmentId: 201, PartitionId: 2, ClusterGroupId: 20, ClusterSnapshotVersion: 1, NumRows: 2, MclvLogId: 9201, MclvFileSize: sz201},
					{SegmentId: 991, PartitionId: 2, ClusterGroupId: 99, ClusterSnapshotVersion: 1, NumRows: 3},
				},
			}, nil
		},
	}

	rawMod, err := NewClusterResourceModuleBuilder(client, cm).NewRuntime()
	require.NoError(t, err)
	mod := rawMod.(*clusterViewModule)
	defer mod.Close()

	meta := &viewpb.QueryViewMeta{
		CollectionId: 1,
		Vchannel:     "v1",
		Version:      &viewpb.QueryViewVersion{DataVersion: dv, QueryVersion: 1},
	}
	res := mod.BindView(meta).(*clusterViewBinding)
	require.NoError(t, res.Prepare(ctx, nil))
	defer res.Release()

	qVec := make([]byte, 8)
	binary.LittleEndian.PutUint32(qVec[0:], math.Float32bits(0.0))
	binary.LittleEndian.PutUint32(qVec[4:], math.Float32bits(0.0))
	planBytes, err := proto.Marshal(&planpb.PlanNode{
		Node: &planpb.PlanNode_VectorAnns{
			VectorAnns: &planpb.VectorANNS{
				FieldId:   101,
				QueryInfo: &planpb.QueryInfo{Topk: 5, MetricType: "L2", SearchParams: `{"head_topk": 1}`},
			},
		},
	})
	require.NoError(t, err)
	phBytes, err := proto.Marshal(&commonpb.PlaceholderGroup{
		Placeholders: []*commonpb.PlaceholderValue{{
			Tag: "$0", Type: commonpb.PlaceholderType_FloatVector, Values: [][]byte{qVec},
		}},
	})
	require.NoError(t, err)

	makePlan := func() (*viewpb.QueryPlan, *viewpb.QueryViewOfShard) {
		shardView := &viewpb.QueryViewOfShard{
			Meta: meta,
			QueryNode: []*viewpb.QueryViewOfQueryNode{
				{NodeId: 1, Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 2, SegmentIds: []int64{101}}}},
				{NodeId: 2, Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 2, SegmentIds: []int64{201, 991}}}},
			},
		}
		qPlan := &viewpb.QueryPlan{
			WorkNodes: []*viewpb.QueryPlanWorkNode{
				{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: 1}}},
				{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: 2}}},
			},
			Request: &viewpb.QueryPlan_LegacySearchRequest{
				LegacySearchRequest: &internalpb.SearchRequest{
					CollectionID:       1,
					FieldId:            101,
					MetricType:         "L2",
					Topk:               5,
					Nq:                 1,
					SerializedExprPlan: planBytes,
					PlaceholderGroup:   phBytes,
				},
			},
		}
		return qPlan, shardView
	}

	// 1. All unsupported / GPU / brute-force index types MUST bypass Phase-1 hints and NEVER prune QN 2!
	for _, idxType := range []string{
		"FLAT", "BIN_FLAT", "SVS_FLAT",
		"GPU_BRUTE_FORCE", "GPU_CUVS_BRUTE_FORCE", "GPU_FAISS_FLAT",
	} {
		qPlan, shardView := makePlan()
		rr := &ReadRuntime{
			clusterView: res.pinnedView(),
			schema: &readSchema{
				indexInfos: []*indexpb.IndexInfo{{
					FieldID:     101,
					IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: idxType}},
				}},
			},
		}
		pruned := rr.RouteClusterSearch(ctx, qPlan, shardView)
		require.False(t, pruned, "index_type=%s must bypass Phase-1 pruning", idxType)
		require.Len(t, qPlan.GetWorkNodes(), 2, "index_type=%s must preserve all QueryWorkNodes", idxType)
		require.Nil(t, qPlan.GetWorkNodes()[0].GetVectorClusterHints())
		require.Nil(t, qPlan.GetWorkNodes()[1].GetVectorClusterHints())
	}

	// 2. Unindexed field (0 indexInfos for field 101) also bypasses Phase-1 pruning.
	qPlanUnindexed, shardViewUnindexed := makePlan()
	rrUnindexed := &ReadRuntime{
		clusterView: res.pinnedView(),
		schema:      &readSchema{},
	}
	require.False(t, rrUnindexed.RouteClusterSearch(ctx, qPlanUnindexed, shardViewUnindexed))
	require.Len(t, qPlanUnindexed.GetWorkNodes(), 2)
}

func TestViewMCCCPartitionReclamationTailReadRTTAndMultiVChannelFallbackGauge(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	cm := newCountingLocalChunkManager(t)
	nodeID := paramtable.GetStringNodeID()

	refPart2 := writeTestVectorSnapshotArtifact(t, ctx, cm, 2, 1, []clusterutil.CentroidRow{
		{GroupID: 10, ClusterLocalID: 1, Centroid: []float32{1, 0}},
		{GroupID: 40, ClusterLocalID: 1, Centroid: []float32{0, 1}},
	}, false)
	refPart3 := writeTestVectorSnapshotArtifact(t, ctx, cm, 3, 1, []clusterutil.CentroidRow{
		{GroupID: 10, ClusterLocalID: 1, Centroid: []float32{1, 0}},
	}, false)

	szPart2Good := writeTestMCLVFile(t, ctx, cm, 201, 9201, 10, []int32{1, 1})
	rawPart3, err := clusterparquet.MarshalMCLVParquet(10, []int32{1, 1, 1})
	require.NoError(t, err)
	pathPart3 := metautil.BuildVectorClusterLogPath(cm.RootPath(), 1, 3, 301, 101, 9301)
	require.NoError(t, cm.Write(ctx, pathPart3, rawPart3))
	szPart3Good := int64(len(rawPart3))

	// Corrupt MCLV on vchannel v1 group 40 -> isolated into FallbackGroups!
	corruptPath := metautil.BuildVectorClusterLogPath(cm.RootPath(), 1, 2, 202, 101, 9202)
	require.NoError(t, cm.Write(ctx, corruptPath, []byte("not-parquet-bytes")))

	rtt1Before := testutil.ToFloat64(metrics.ClusterSNMCLVTailReadTotal.WithLabelValues(nodeID, "1"))
	fbBefore := testutil.ToFloat64(metrics.ClusterSNFallbackGroups.WithLabelValues(nodeID))

	dv1 := &viewpb.DataVersion{StreamingVersion: 1, CompactVersion: 1}
	dv2 := &viewpb.DataVersion{StreamingVersion: 2, CompactVersion: 2}

	clientV1 := &stubSNResourceClient{
		fn: func(_ context.Context, req *datapb.GetStreamingNodeQueryViewResourcesRequest) (*datapb.GetStreamingNodeQueryViewResourcesResponse, error) {
			if req.GetDataVersion().GetStreamingVersion() == 1 {
				// DV1 has BOTH partition 2 (with 1 fallback group 40) and partition 3.
				return &datapb.GetStreamingNodeQueryViewResourcesResponse{
					Status:       merr.Success(),
					CollectionId: 1,
					Vchannel:     "v1",
					DataVersion:  req.GetDataVersion(),
					ClusterStats: []*clusteringpb.ClusterSnapshotRef{refPart2, refPart3},
					ClusterResources: []*datapb.StreamingNodeClusterResource{
						{SegmentId: 201, PartitionId: 2, ClusterGroupId: 10, ClusterSnapshotVersion: 1, NumRows: 2, MclvLogId: 9201, MclvFileSize: szPart2Good},
						{SegmentId: 202, PartitionId: 2, ClusterGroupId: 40, ClusterSnapshotVersion: 1, NumRows: 2, MclvLogId: 9202, MclvFileSize: 17},
						{SegmentId: 301, PartitionId: 3, ClusterGroupId: 10, ClusterSnapshotVersion: 1, NumRows: 3, MclvLogId: 9301, MclvFileSize: szPart3Good},
					},
				}, nil
			}
			// DV2 drops/unloads partition 3 (only partition 2 remains, still with fallback group 40).
			return &datapb.GetStreamingNodeQueryViewResourcesResponse{
				Status:       merr.Success(),
				CollectionId: 1,
				Vchannel:     "v1",
				DataVersion:  req.GetDataVersion(),
				ClusterStats: []*clusteringpb.ClusterSnapshotRef{refPart2},
				ClusterResources: []*datapb.StreamingNodeClusterResource{
					{SegmentId: 201, PartitionId: 2, ClusterGroupId: 10, ClusterSnapshotVersion: 1, NumRows: 2, MclvLogId: 9201, MclvFileSize: szPart2Good},
					{SegmentId: 202, PartitionId: 2, ClusterGroupId: 40, ClusterSnapshotVersion: 1, NumRows: 2, MclvLogId: 9202, MclvFileSize: 17},
				},
			}, nil
		},
	}

	rawModV1, err := NewClusterResourceModuleBuilder(clientV1, cm).NewRuntime()
	require.NoError(t, err)
	modV1 := rawModV1.(*clusterViewModule)
	defer modV1.Close()

	v1View1 := modV1.BindView(&viewpb.QueryViewMeta{
		CollectionId: 1, Vchannel: "v1", Version: &viewpb.QueryViewVersion{DataVersion: dv1, QueryVersion: 1},
	}).(*clusterViewBinding)
	require.NoError(t, v1View1.Prepare(ctx, nil))

	// F11: 3 tail reads (seg 201, seg 202 corrupt 1-RTT, seg 301) incremented rtt="1"!
	require.GreaterOrEqual(t,
		testutil.ToFloat64(metrics.ClusterSNMCLVTailReadTotal.WithLabelValues(nodeID, "1"))-rtt1Before,
		float64(2),
	)
	require.InDelta(t, fbBefore+1, testutil.ToFloat64(metrics.ClusterSNFallbackGroups.WithLabelValues(nodeID)), 1e-6)

	// F12: A second healthy vchannel v2 preparing 0 fallback groups MUST NOT overwrite v1's fallback gauge!
	refV2 := &clusteringpb.ClusterSnapshotRef{
		Scope:   &clusteringpb.ClusterScope{CollectionId: 2, PartitionId: 9, Channel: "v2", FieldId: 101},
		Version: 1,
		Path:    cm.RootPath() + "/cluster_snapshot/2/9/v2/101/1/1-uuid/snapshot",
	}
	clientV2 := &stubSNResourceClient{
		fn: func(_ context.Context, req *datapb.GetStreamingNodeQueryViewResourcesRequest) (*datapb.GetStreamingNodeQueryViewResourcesResponse, error) {
			return &datapb.GetStreamingNodeQueryViewResourcesResponse{
				Status:       merr.Success(),
				CollectionId: 2,
				Vchannel:     "v2",
				DataVersion:  req.GetDataVersion(),
			}, nil
		},
	}
	_ = refV2
	rawModV2, err := NewClusterResourceModuleBuilder(clientV2, cm).NewRuntime()
	require.NoError(t, err)
	modV2 := rawModV2.(*clusterViewModule)
	defer modV2.Close()

	v2View1 := modV2.BindView(&viewpb.QueryViewMeta{
		CollectionId: 2, Vchannel: "v2", Version: &viewpb.QueryViewVersion{DataVersion: dv1, QueryVersion: 1},
	}).(*clusterViewBinding)
	require.NoError(t, v2View1.Prepare(ctx, nil))
	require.InDelta(t, fbBefore+1, testutil.ToFloat64(metrics.ClusterSNFallbackGroups.WithLabelValues(nodeID)), 1e-6,
		"healthy vchannel v2 must never overwrite non-zero fallback-group gauge from v1")
	v2View1.Release()

	// Prepare DV2 on v1 (which omits Partition 3): overlapping fallback group 40 on v1 must NOT double-count to +2!
	v1View2 := modV1.BindView(&viewpb.QueryViewMeta{
		CollectionId: 1, Vchannel: "v1", Version: &viewpb.QueryViewVersion{DataVersion: dv2, QueryVersion: 1},
	}).(*clusterViewBinding)
	require.NoError(t, v1View2.Prepare(ctx, nil))
	require.InDelta(t, fbBefore+1, testutil.ToFloat64(metrics.ClusterSNFallbackGroups.WithLabelValues(nodeID)), 1e-6)

	modV1.mccc.mu.Lock()
	_, hasPart2Before := modV1.mccc.partitions[2]
	_, hasPart3Before := modV1.mccc.partitions[3]
	modV1.mccc.mu.Unlock()
	require.True(t, hasPart2Before)
	require.True(t, hasPart3Before)

	// F8: Release DV1 -> Partition 3 has 0 active view owners and MUST be reclaimed from m.partitions immediately,
	// while Partition 2 (still owned by DV2) remains in m.partitions!
	v1View1.Release()
	modV1.mccc.mu.Lock()
	_, hasPart2AfterDV1 := modV1.mccc.partitions[2]
	_, hasPart3AfterDV1 := modV1.mccc.partitions[3]
	_, hasSeg301AfterDV1 := modV1.mccc.segCache[segCacheKey{segmentID: 301, mclvLogID: 9301}]
	modV1.mccc.mu.Unlock()
	require.True(t, hasPart2AfterDV1, "active partition 2 must remain in m.partitions while DV2 is alive")
	require.False(t, hasPart3AfterDV1, "released/unloaded partition 3 must be reclaimed from m.partitions")
	require.False(t, hasSeg301AfterDV1, "released partition 3 segment must be evicted from segCache")
	require.InDelta(t, fbBefore+1, testutil.ToFloat64(metrics.ClusterSNFallbackGroups.WithLabelValues(nodeID)), 1e-6)

	// Release DV2 -> fallback gauge returns cleanly to fbBefore and Partition 2 is reclaimed too.
	v1View2.Release()
	require.InDelta(t, fbBefore, testutil.ToFloat64(metrics.ClusterSNFallbackGroups.WithLabelValues(nodeID)), 1e-6)
	modV1.mccc.mu.Lock()
	require.Empty(t, modV1.mccc.partitions)
	require.Empty(t, modV1.mccc.partitionRefs)
	require.Empty(t, modV1.mccc.segCache)
	modV1.mccc.mu.Unlock()
}

type countingLoadInfoProvider struct {
	calls atomic.Int64
	fn    func(ctx context.Context, collectionID int64, version uint64) (QueryViewLoadInfo, error)
}

func (p *countingLoadInfoProvider) QueryViewLoadInfo(ctx context.Context, collectionID int64, version uint64) (QueryViewLoadInfo, error) {
	p.calls.Add(1)
	return p.fn(ctx, collectionID, version)
}

func TestClusterViewModuleZeroExtraRPCsOnStreamingVersionFlushesAndLocalWALView(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	cm := newCountingLocalChunkManager(t)

	provider := &countingLoadInfoProvider{
		fn: func(_ context.Context, _ int64, _ uint64) (QueryViewLoadInfo, error) {
			return QueryViewLoadInfo{}, merr.WrapErrServiceInternalMsg("unexpected QueryViewLoadInfo RPC when VChannelWALView is captured")
		},
	}

	// 1. Pure scalar/BM25 schema without IsClusteringKey, IsPartitionKey, or dense float vector:
	//    Prepare short-circuits locally with ZERO GetStreamingNodeQueryViewResources or QueryViewLoadInfo RPCs.
	var noClusterRPCCalls atomic.Int64
	noClusterClient := &stubSNResourceClient{
		fn: func(_ context.Context, req *datapb.GetStreamingNodeQueryViewResourcesRequest) (*datapb.GetStreamingNodeQueryViewResourcesResponse, error) {
			noClusterRPCCalls.Add(1)
			return &datapb.GetStreamingNodeQueryViewResourcesResponse{
				Status: merr.Success(), CollectionId: req.GetCollectionId(), Vchannel: req.GetVchannel(), DataVersion: req.GetDataVersion(),
			}, nil
		},
	}
	rawNoClusterMod, err := NewClusterResourceModuleBuilder(noClusterClient, cm).NewRuntime()
	require.NoError(t, err)
	noClusterMod := rawNoClusterMod.(*clusterViewModule)
	defer noClusterMod.Close()

	nonClusterSchema := &schemapb.CollectionSchema{
		Name:    "bm25_only",
		Version: 1,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar},
			{FieldID: 102, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector},
		},
	}
	walViewNoCluster := walview.VChannelWALView{
		CollectionID:    1,
		VChannel:        "v1",
		LoadInfoVersion: 7,
		PartitionIDs:    []int64{2},
		Schema:          nonClusterSchema,
	}
	walViewNoCluster.CaptureQueryView = func(_ *viewpb.QueryViewMeta, fn func(walview.VChannelWALView)) bool {
		fn(walViewNoCluster)
		return true
	}
	require.NoError(t, noClusterMod.Prepare(ctx, walViewNoCluster))
	bNoCluster := noClusterMod.BindView(&viewpb.QueryViewMeta{
		CollectionId:    1,
		Vchannel:        "v1",
		SchemaVersion:   1,
		LoadInfoVersion: 7,
		Version:         &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 1, CompactVersion: 1}, QueryVersion: 1},
	}).(*clusterViewBinding)
	require.NoError(t, bNoCluster.Prepare(ctx, provider))
	require.Zero(t, noClusterRPCCalls.Load(), "schema without possible clustering key must skip DataCoord RPC")
	require.Zero(t, provider.calls.Load())
	bNoCluster.Release()

	// 2. Unclustered collection with a FloatVector field:
	//    Initial Prepare makes 1 DataCoord RPC (with PartitionIds=[2], LoadInfoVersion=0, and 0 QueryViewLoadInfo RPCs);
	//    subsequent StreamingVersion-only flushes make 0 DataCoord RPCs!
	vectorSchema := &schemapb.CollectionSchema{
		Name:    "vec_collection",
		Version: 1,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector},
		},
	}
	walViewVec := walview.VChannelWALView{
		CollectionID:    1,
		VChannel:        "v1",
		LoadInfoVersion: 7,
		PartitionIDs:    []int64{2},
		Schema:          vectorSchema,
	}
	walViewVec.CaptureQueryView = func(_ *viewpb.QueryViewMeta, fn func(walview.VChannelWALView)) bool {
		fn(walViewVec)
		return true
	}

	var unclusteredRPCCalls atomic.Int64
	unclusteredClient := &stubSNResourceClient{
		fn: func(_ context.Context, req *datapb.GetStreamingNodeQueryViewResourcesRequest) (*datapb.GetStreamingNodeQueryViewResourcesResponse, error) {
			unclusteredRPCCalls.Add(1)
			require.Equal(t, []int64{2}, req.GetPartitionIds())
			require.Zero(t, req.GetLoadInfoVersion(), "locally resolved PartitionIds must zero LoadInfoVersion to avoid MixCoord lookup")
			return &datapb.GetStreamingNodeQueryViewResourcesResponse{
				Status:       merr.Success(),
				CollectionId: req.GetCollectionId(),
				Vchannel:     req.GetVchannel(),
				DataVersion:  req.GetDataVersion(),
			}, nil
		},
	}
	rawUnclusteredMod, err := NewClusterResourceModuleBuilder(unclusteredClient, cm).NewRuntime()
	require.NoError(t, err)
	unclusteredMod := rawUnclusteredMod.(*clusterViewModule)
	defer unclusteredMod.Close()
	require.NoError(t, unclusteredMod.Prepare(ctx, walViewVec))

	for sv := int64(1); sv <= 4; sv++ {
		b := unclusteredMod.BindView(&viewpb.QueryViewMeta{
			CollectionId:    1,
			Vchannel:        "v1",
			SchemaVersion:   1,
			LoadInfoVersion: 7,
			Version:         &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: sv, CompactVersion: 1}, QueryVersion: 1},
		}).(*clusterViewBinding)
		require.NoError(t, b.Prepare(ctx, provider))
		b.Release()
	}
	require.EqualValues(t, 1, unclusteredRPCCalls.Load(), "StreamingVersion-only flushes on unclustered collection must make 0 extra DataCoord RPCs")
	require.Zero(t, provider.calls.Load())

	// 3. Clustered collection:
	//    StreamingVersion-only flushes share the prepared PinnedClusterView with 0 extra DataCoord RPCs and 0 extra S3 reads,
	//    while advancing CompactVersion fetches fresh cluster resources.
	ref := writeTestVectorSnapshotArtifact(t, ctx, cm, 2, 1, []clusterutil.CentroidRow{
		{GroupID: 10, ClusterLocalID: 1, Centroid: []float32{0, 0}},
	}, false)
	sz101 := writeTestMCLVFile(t, ctx, cm, 101, 9101, 10, []int32{1, 1})

	var clusteredRPCCalls atomic.Int64
	clusteredClient := &stubSNResourceClient{
		fn: func(_ context.Context, req *datapb.GetStreamingNodeQueryViewResourcesRequest) (*datapb.GetStreamingNodeQueryViewResourcesResponse, error) {
			clusteredRPCCalls.Add(1)
			require.Equal(t, []int64{2}, req.GetPartitionIds())
			require.Zero(t, req.GetLoadInfoVersion())
			return &datapb.GetStreamingNodeQueryViewResourcesResponse{
				Status:       merr.Success(),
				CollectionId: req.GetCollectionId(),
				Vchannel:     req.GetVchannel(),
				DataVersion:  req.GetDataVersion(),
				ClusterStats: []*clusteringpb.ClusterSnapshotRef{ref},
				ClusterResources: []*datapb.StreamingNodeClusterResource{
					{SegmentId: 101, PartitionId: 2, ClusterGroupId: 10, ClusterSnapshotVersion: 1, NumRows: 2, MclvLogId: 9101, MclvFileSize: sz101},
				},
			}, nil
		},
	}
	rawClusteredMod, err := NewClusterResourceModuleBuilder(clusteredClient, cm).NewRuntime()
	require.NoError(t, err)
	clusteredMod := rawClusteredMod.(*clusterViewModule)
	defer clusteredMod.Close()
	require.NoError(t, clusteredMod.Prepare(ctx, walViewVec))

	cb1 := clusteredMod.BindView(&viewpb.QueryViewMeta{
		CollectionId:    1,
		Vchannel:        "v1",
		SchemaVersion:   1,
		LoadInfoVersion: 7,
		Version:         &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 1, CompactVersion: 1}, QueryVersion: 1},
	}).(*clusterViewBinding)
	require.NoError(t, cb1.Prepare(ctx, provider))
	require.EqualValues(t, 1, clusteredRPCCalls.Load())
	readsAfterSV1 := cm.reads.Load()
	rangesAfterSV1 := cm.ranges.Load()

	cb2 := clusteredMod.BindView(&viewpb.QueryViewMeta{
		CollectionId:    1,
		Vchannel:        "v1",
		SchemaVersion:   1,
		LoadInfoVersion: 7,
		Version:         &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 2, CompactVersion: 1}, QueryVersion: 1},
	}).(*clusterViewBinding)
	require.NoError(t, cb2.Prepare(ctx, provider))
	require.EqualValues(t, 1, clusteredRPCCalls.Load(), "pure StreamingVersion bump on clustered collection must make 0 extra DataCoord RPCs")
	require.Equal(t, readsAfterSV1, cm.reads.Load())
	require.Equal(t, rangesAfterSV1, cm.ranges.Load())
	require.Same(t, cb1.pinnedView(), cb2.pinnedView())

	// Releasing SV1 keeps shared resources alive for SV2; releasing SV2 reclaims segCache & partitions.
	cb1.Release()
	clusteredMod.mccc.mu.Lock()
	require.Len(t, clusteredMod.mccc.segCache, 1)
	clusteredMod.mccc.mu.Unlock()

	// Advancing CompactVersion (1 -> 2) triggers 1 fresh DataCoord RPC.
	cb3 := clusteredMod.BindView(&viewpb.QueryViewMeta{
		CollectionId:    1,
		Vchannel:        "v1",
		SchemaVersion:   1,
		LoadInfoVersion: 7,
		Version:         &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 2, CompactVersion: 2}, QueryVersion: 1},
	}).(*clusterViewBinding)
	require.NoError(t, cb3.Prepare(ctx, provider))
	require.EqualValues(t, 2, clusteredRPCCalls.Load())
	require.Zero(t, provider.calls.Load())

	cb2.Release()
	cb3.Release()
	clusteredMod.mccc.mu.Lock()
	require.Empty(t, clusteredMod.mccc.segCache)
	require.Empty(t, clusteredMod.mccc.partitions)
	require.Empty(t, clusteredMod.mccc.partitionRefs)
	clusteredMod.mccc.mu.Unlock()
}

func TestLoadSingleSegmentMCLVCancellationUnblocksColdStorageV3ManifestRead(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	cm := newCountingLocalChunkManager(t)

	ref := writeTestVectorSnapshotArtifact(t, ctx, cm, 2, 1, []clusterutil.CentroidRow{
		{GroupID: 10, ClusterLocalID: 1, Centroid: []float32{0, 0}},
	}, false)

	entered := make(chan struct{})
	patch := mockey.Mock((*packed.StatsResolver).VectorClusterLogsWithSizesCtx).To(
		func(_ *packed.StatsResolver, readCtx context.Context, _ int64, _ string, _, _, _ int64) ([]string, []int64, []int64, error) {
			close(entered)
			<-readCtx.Done()
			return nil, nil, nil, readCtx.Err()
		},
	).Build()
	defer patch.UnPatch()

	dv := &viewpb.DataVersion{StreamingVersion: 1, CompactVersion: 1}
	client := &stubSNResourceClient{
		fn: func(_ context.Context, req *datapb.GetStreamingNodeQueryViewResourcesRequest) (*datapb.GetStreamingNodeQueryViewResourcesResponse, error) {
			return &datapb.GetStreamingNodeQueryViewResourcesResponse{
				Status:       merr.Success(),
				CollectionId: req.GetCollectionId(),
				Vchannel:     req.GetVchannel(),
				DataVersion:  req.GetDataVersion(),
				ClusterStats: []*clusteringpb.ClusterSnapshotRef{ref},
				ClusterResources: []*datapb.StreamingNodeClusterResource{{
					SegmentId:              301,
					PartitionId:            2,
					ClusterGroupId:         10,
					ClusterSnapshotVersion: 1,
					NumRows:                5,
					ManifestPath:           packed.MarshalManifestPath("segments/301", 1),
				}},
			}, nil
		},
	}

	rawMod, err := NewClusterResourceModuleBuilder(client, cm).NewRuntime()
	require.NoError(t, err)
	mod := rawMod.(*clusterViewModule)
	defer mod.Close()

	viewCtx, cancelView := context.WithCancel(ctx)
	defer cancelView()
	binding := mod.BindView(&viewpb.QueryViewMeta{
		CollectionId: 1,
		Vchannel:     "v1",
		Version:      &viewpb.QueryViewVersion{DataVersion: dv, QueryVersion: 1},
	})

	errCh := make(chan error, 1)
	go func() {
		errCh <- binding.Prepare(viewCtx, nil)
	}()

	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for V3 MCLV manifest load to enter VectorClusterLogsWithSizesCtx")
	}

	cancelView()
	select {
	case prepErr := <-errCh:
		require.ErrorIs(t, prepErr, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("Prepare remained blocked after view cancellation during cold StorageV3 MCLV manifest load")
	}
	binding.Release()
}
