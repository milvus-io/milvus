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

package clusteringpb_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
)

func TestClusterIndexProtoSurface(t *testing.T) {
	messages := clusteringpb.File_clustering_proto.Messages()
	for _, required := range []protoreflect.Name{
		"ClusterScope",
		"ClusterSnapshotRef",
		"ClusterStatsSnapshot",
		"GroupState",
		"VectorClusterSpec",
		"ScalarGroupRange",
		"ScalarClusterSpec",
		"SealedDeltaBatchProto",
		"ClusterDeltaLedgerProto",
		"VectorQueryClusterHint",
		"VectorSegmentSearchHints",
	} {
		require.NotNil(t, messages.ByName(required), "missing essential message %s", required)
	}

	// Verify AnalyzeMode enum does NOT exist (D1: Init reuses native Analyze, Refresh is standalone)
	require.Nil(t, clusteringpb.File_clustering_proto.Enums().ByName("AnalyzeMode"))

	// Verify ClusterStatsSnapshot carries analyze_version = 6
	snapFields := (&clusteringpb.ClusterStatsSnapshot{}).ProtoReflect().Descriptor().Fields()
	require.Equal(t, protoreflect.FieldNumber(6), snapFields.ByName("analyze_version").Number())
	require.Equal(t, protoreflect.FieldNumber(7), snapFields.ByName("groups").Number())

	// Verify exact GroupState 13-field contract (tags 1..13, cross_group_ratio=6, cross_cluster_ratio=7)
	groupFields := (&clusteringpb.GroupState{}).ProtoReflect().Descriptor().Fields()
	require.Equal(t, 13, groupFields.Len())
	for tag, name := range map[int]string{
		1:  "group_id",
		2:  "disable_version",
		3:  "from_group_ids",
		4:  "group_total_rows",
		5:  "null_rows",
		6:  "cross_group_ratio",
		7:  "cross_cluster_ratio",
		8:  "contains_null",
		9:  "is_special_group",
		10: "unsplittable_hotkey",
		11: "total_centroids",
		12: "disabled_centroids",
		13: "scalar_range",
	} {
		f := groupFields.ByName(protoreflect.Name(name))
		require.NotNil(t, f, "missing GroupState.%s", name)
		require.Equal(t, protoreflect.FieldNumber(tag), f.Number())
	}

	// Verify exact VectorClusterSpec 8-field contract (tags 1..8)
	vecFields := (&clusteringpb.VectorClusterSpec{}).ProtoReflect().Descriptor().Fields()
	require.Equal(t, 8, vecFields.Len())
	for tag, name := range map[int]string{
		1: "metric_type",
		2: "dim",
		3: "num_centroids",
		4: "centroids_file",
		5: "centroids_file_size",
		6: "head_index_files",
		7: "head_index_version",
		8: "head_index_params",
	} {
		f := vecFields.ByName(protoreflect.Name(name))
		require.NotNil(t, f, "missing VectorClusterSpec.%s", name)
		require.Equal(t, protoreflect.FieldNumber(tag), f.Number())
	}

	// Verify pure inline ClusterDeltaLedgerProto (6 fields, no open_manifest_paths) and SealedDeltaBatchProto (5 fields, no manifest_paths)
	ledgerFields := (&clusteringpb.ClusterDeltaLedgerProto{}).ProtoReflect().Descriptor().Fields()
	require.Equal(t, 6, ledgerFields.Len())
	require.Nil(t, ledgerFields.ByName("open_manifest_paths"))
	sealedFields := (&clusteringpb.SealedDeltaBatchProto{}).ProtoReflect().Descriptor().Fields()
	require.Equal(t, 5, sealedFields.Len())
	require.Nil(t, sealedFields.ByName("manifest_paths"))

	// Verify zero intrusion on viewpb.QueryViewOfPartition (D3: no ClusterSegmentBinding, no cluster_stats on QueryViewOfPartition)
	require.Nil(t, viewpb.File_view_proto.Messages().ByName("ClusterSegmentBinding"))
	require.Nil(t, (&viewpb.QueryViewOfPartition{}).ProtoReflect().Descriptor().Fields().ByName("cluster_stats"))
	require.Nil(t, (&viewpb.QueryViewOfPartition{}).ProtoReflect().Descriptor().Fields().ByName("cluster_segments"))

	// Verify GetStreamingNodeQueryViewResourcesResponse (cluster_resources=6, cluster_stats=7) & StreamingNodeClusterResource (8 fields)
	snRespFields := (&datapb.GetStreamingNodeQueryViewResourcesResponse{}).ProtoReflect().Descriptor().Fields()
	require.Equal(t, protoreflect.FieldNumber(6), snRespFields.ByName("cluster_resources").Number())
	require.Equal(t, protoreflect.FieldNumber(7), snRespFields.ByName("cluster_stats").Number())
	snResFields := (&datapb.StreamingNodeClusterResource{}).ProtoReflect().Descriptor().Fields()
	require.Equal(t, 8, snResFields.Len())
	for tag, name := range map[int]string{
		1: "segment_id",
		2: "partition_id",
		3: "cluster_group_id",
		4: "cluster_snapshot_version",
		5: "num_rows",
		6: "mclv_log_id",
		7: "mclv_file_size",
		8: "manifest_path",
	} {
		f := snResFields.ByName(protoreflect.Name(name))
		require.NotNil(t, f, "missing StreamingNodeClusterResource.%s", name)
		require.Equal(t, protoreflect.FieldNumber(tag), f.Number())
	}

	// Verify VectorQueryClusterHint 3-state Mode enum
	hintFields := (&clusteringpb.VectorQueryClusterHint{}).ProtoReflect().Descriptor().Fields()
	require.Equal(t, 5, hintFields.Len())
	require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_UNCONSTRAINED_FALLBACK, clusteringpb.VectorQueryClusterHint_Mode(0))
	require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_PRUNED_EMPTY, clusteringpb.VectorQueryClusterHint_Mode(1))
	require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_CLUSTER_LIST, clusteringpb.VectorQueryClusterHint_Mode(2))

	// Verify workerpb & indexpb surface (no sealed_manifest_paths, no split_sample_ratio)
	refreshReqFields := (&workerpb.ClusterRefreshRequest{}).ProtoReflect().Descriptor().Fields()
	require.Nil(t, refreshReqFields.ByName("sealed_manifest_paths"))
	require.Nil(t, refreshReqFields.ByName("split_sample_ratio"))
	require.NotNil(t, workerpb.File_worker_proto.Messages().ByName("ClusterRefreshResult"))
	require.Nil(t, indexpb.File_index_coord_proto.Messages().ByName("ClusterAnalyzeInput"))
	require.Nil(t, (&indexcgopb.BuildIndexInfo{}).ProtoReflect().Descriptor().Fields().ByName("cluster_group_id"))
	require.Nil(t, (&datapb.VchannelInfo{}).ProtoReflect().Descriptor().Fields().ByName("cluster_stats"))
	require.Nil(t, (&querypb.SyncAction{}).ProtoReflect().Descriptor().Fields().ByName("cluster_stats"))

	// Verify DataViewOfPartition.cluster_stats = 6 roundtrip
	dvPart := &viewpb.DataViewOfPartition{
		ClusterStats: []*clusteringpb.ClusterSnapshotRef{
			{Scope: &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "ch", FieldId: 100}, Version: 5, Path: "first-snapshot"},
		},
	}
	wire, err := proto.Marshal(dvPart)
	require.NoError(t, err)
	decoded := &viewpb.DataViewOfPartition{}
	require.NoError(t, proto.Unmarshal(wire, decoded))
	require.Len(t, decoded.GetClusterStats(), 1)
}
