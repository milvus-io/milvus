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
		"VectorSegmentSearchHints",
	} {
		require.NotNil(t, messages.ByName(required), "missing essential message %s", required)
	}
	require.Nil(t, messages.ByName("VectorQueryClusterHint"))

	// Verify AnalyzeMode enum does NOT exist (D1: Init reuses native Analyze, Refresh is standalone)
	require.Nil(t, clusteringpb.File_clustering_proto.Enums().ByName("AnalyzeMode"))

	// Verify ClusterStatsSnapshot carries analyze_version = 6
	snapFields := (&clusteringpb.ClusterStatsSnapshot{}).ProtoReflect().Descriptor().Fields()
	require.Equal(t, protoreflect.FieldNumber(6), snapFields.ByName("analyze_version").Number())
	require.Equal(t, protoreflect.FieldNumber(7), snapFields.ByName("groups").Number())

	// Verify exact GroupState 11-field contract (tags 1..11, unified is_null_group, no null_rows/contains_null/is_special_group)
	groupFields := (&clusteringpb.GroupState{}).ProtoReflect().Descriptor().Fields()
	require.Equal(t, 11, groupFields.Len())
	require.Nil(t, groupFields.ByName("null_rows"))
	require.Nil(t, groupFields.ByName("contains_null"))
	require.Nil(t, groupFields.ByName("is_special_group"))
	for tag, name := range map[int]string{
		1:  "group_id",
		2:  "disable_version",
		3:  "from_group_ids",
		4:  "group_total_rows",
		5:  "cross_group_ratio",
		6:  "cross_cluster_ratio",
		7:  "is_null_group",
		8:  "unsplittable_hotkey",
		9:  "total_centroids",
		10: "disabled_centroids",
		11: "scalar_range",
	} {
		f := groupFields.ByName(protoreflect.Name(name))
		require.NotNil(t, f, "missing GroupState.%s", name)
		require.Equal(t, protoreflect.FieldNumber(tag), f.Number())
	}

	// Verify exact VectorClusterSpec 11-field contract (tags 1..11)
	vecFields := (&clusteringpb.VectorClusterSpec{}).ProtoReflect().Descriptor().Fields()
	require.Equal(t, 11, vecFields.Len())
	for tag, name := range map[int]string{
		1:  "metric_type",
		2:  "dim",
		3:  "num_centroids",
		4:  "centroids_file",
		5:  "centroids_file_size",
		6:  "head_index_files",
		7:  "head_index_version",
		8:  "head_index_params",
		9:  "scalar_sample_file",
		10: "scalar_sample_file_size",
		11: "scalar_sample_rows",
	} {
		f := vecFields.ByName(protoreflect.Name(name))
		require.NotNil(t, f, "missing VectorClusterSpec.%s", name)
		require.Equal(t, protoreflect.FieldNumber(tag), f.Number())
	}

	// Verify pure inline ClusterDeltaLedgerProto (5 fields, no open_null_deltas/open_manifest_paths) and SealedDeltaBatchProto (4 fields, no sealed_null_deltas/manifest_paths)
	ledgerFields := (&clusteringpb.ClusterDeltaLedgerProto{}).ProtoReflect().Descriptor().Fields()
	require.Equal(t, 5, ledgerFields.Len())
	require.Nil(t, ledgerFields.ByName("open_manifest_paths"))
	require.Nil(t, ledgerFields.ByName("open_null_deltas"))
	sealedFields := (&clusteringpb.SealedDeltaBatchProto{}).ProtoReflect().Descriptor().Fields()
	require.Equal(t, 4, sealedFields.Len())
	require.Nil(t, sealedFields.ByName("manifest_paths"))
	require.Nil(t, sealedFields.ByName("sealed_null_deltas"))

	// Verify zero intrusion on viewpb.QueryViewOfPartition (D3: no ClusterSegmentBinding, no cluster_stats on QueryViewOfPartition)
	require.Nil(t, viewpb.File_view_proto.Messages().ByName("ClusterSegmentBinding"))
	require.Nil(t, (&viewpb.QueryViewOfPartition{}).ProtoReflect().Descriptor().Fields().ByName("cluster_stats"))
	require.Nil(t, (&viewpb.QueryViewOfPartition{}).ProtoReflect().Descriptor().Fields().ByName("cluster_segments"))

	// Verify GetStreamingNodeQueryViewResourcesResponse (cluster_resources=6, cluster_stats=7) & StreamingNodeClusterResource (9 fields)
	snRespFields := (&datapb.GetStreamingNodeQueryViewResourcesResponse{}).ProtoReflect().Descriptor().Fields()
	require.Equal(t, protoreflect.FieldNumber(6), snRespFields.ByName("cluster_resources").Number())
	require.Equal(t, protoreflect.FieldNumber(7), snRespFields.ByName("cluster_stats").Number())
	snResFields := (&datapb.StreamingNodeClusterResource{}).ProtoReflect().Descriptor().Fields()
	require.Equal(t, 9, snResFields.Len())
	for tag, name := range map[int]string{
		1: "segment_id",
		2: "partition_id",
		3: "cluster_group_id",
		4: "cluster_snapshot_version",
		5: "num_rows",
		6: "mclv_log_id",
		7: "mclv_file_size",
		8: "manifest_path",
		9: "index_type",
	} {
		f := snResFields.ByName(protoreflect.Name(name))
		require.NotNil(t, f, "missing StreamingNodeClusterResource.%s", name)
		require.Equal(t, protoreflect.FieldNumber(tag), f.Number())
	}

	// Verify Sparse Active-Query CSR VectorSegmentSearchHints 10-field contract (no dense queries slice)
	hintFields := (&clusteringpb.VectorSegmentSearchHints{}).ProtoReflect().Descriptor().Fields()
	require.Equal(t, 10, hintFields.Len())
	require.Nil(t, hintFields.ByName("queries"))
	for tag, name := range map[int]string{
		1:  "snapshot_version",
		2:  "cluster_group_id",
		3:  "field_id",
		4:  "num_rows",
		5:  "nq",
		6:  "query_indices",
		7:  "cluster_counts",
		8:  "cluster_ids",
		9:  "topks",
		10: "search_budgets",
	} {
		f := hintFields.ByName(protoreflect.Name(name))
		require.NotNil(t, f, "missing VectorSegmentSearchHints.%s", name)
		require.Equal(t, protoreflect.FieldNumber(tag), f.Number())
	}

	// Verify workerpb & indexpb surface (no sealed_manifest_paths, no split_sample_ratio, no Refresh plugin_context/sealed_null_deltas, no SegmentStats.packed_log)
	refreshReqFields := (&workerpb.ClusterRefreshRequest{}).ProtoReflect().Descriptor().Fields()
	require.Nil(t, refreshReqFields.ByName("sealed_manifest_paths"))
	require.Nil(t, refreshReqFields.ByName("split_sample_ratio"))
	require.Nil(t, refreshReqFields.ByName("plugin_context"))
	require.Nil(t, refreshReqFields.ByName("sealed_null_deltas"))
	require.NotNil(t, workerpb.File_worker_proto.Messages().ByName("ClusterRefreshResult"))
	require.Nil(t, indexpb.File_index_coord_proto.Messages().ByName("ClusterAnalyzeInput"))
	require.Nil(t, indexpb.File_index_coord_proto.Messages().ByName("AnalyzeColumnGroup"))
	require.Nil(t, (&indexpb.SegmentStats{}).ProtoReflect().Descriptor().Fields().ByName("packed_log"))
	require.Nil(t, (&indexcgopb.BuildIndexInfo{}).ProtoReflect().Descriptor().Fields().ByName("cluster_group_id"))
	require.Nil(t, (&datapb.CompactionPlan{}).ProtoReflect().Descriptor().Fields().ByName("use_two_tier_shuffle"))
	require.Nil(t, (&datapb.VchannelInfo{}).ProtoReflect().Descriptor().Fields().ByName("cluster_stats"))
	require.Nil(t, (&querypb.SyncAction{}).ProtoReflect().Descriptor().Fields().ByName("cluster_stats"))

	// Verify DataViewOfPartition.cluster_stats = 6 compact PartitionClusterStats roundtrip
	dvPart := &viewpb.DataViewOfPartition{
		ClusterStats: []*viewpb.PartitionClusterStats{
			{FieldId: 100, AnalyzeVersion: 1, Version: 5, AttemptId: "a1"},
		},
	}
	wire, err := proto.Marshal(dvPart)
	require.NoError(t, err)
	decoded := &viewpb.DataViewOfPartition{}
	require.NoError(t, proto.Unmarshal(wire, decoded))
	require.Len(t, decoded.GetClusterStats(), 1)
	require.EqualValues(t, 100, decoded.GetClusterStats()[0].GetFieldId())
	require.EqualValues(t, 1, decoded.GetClusterStats()[0].GetAnalyzeVersion())
	require.EqualValues(t, 5, decoded.GetClusterStats()[0].GetVersion())
	require.Equal(t, "a1", decoded.GetClusterStats()[0].GetAttemptId())
}
