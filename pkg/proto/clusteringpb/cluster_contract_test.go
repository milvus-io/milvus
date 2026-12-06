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

func TestMinimalClusterProtoSurface(t *testing.T) {
	messages := clusteringpb.File_clustering_proto.Messages()
	for _, required := range []protoreflect.Name{
		"ClusterScope",
		"ClusterSnapshotRef",
		"ClusterStatsSnapshot",
		"VectorQueryClusterHint",
		"VectorSegmentSearchHints",
	} {
		require.NotNil(t, messages.ByName(required), "missing essential message %s", required)
	}
	for _, removed := range []protoreflect.Name{
		"ClusterHeadArtifact",
		"ClusterHeadFile",
		"ClusterRowStatsFile",
		"SegmentClusterStats",
		"ClusterBucketCounts",
		"ClusterBucketCount",
		"ClusterCompactionContext",
		"ClusterLockToken",
		"ClusterPublicationReceipt",
		"AnalyzeOutput",
		"GroupNPAKey",
		"SegmentNPACount",
		"GroupNPAResult",
	} {
		require.Nil(t, messages.ByName(removed), "eliminated message %s still present", removed)
	}
	require.Nil(t, indexpb.File_index_coord_proto.Messages().ByName("ClusterAnalyzeInput"))
	require.Nil(t, workerpb.File_worker_proto.Messages().ByName("GroupNPAMember"))

	bindingFields := (&viewpb.ClusterSegmentBinding{}).ProtoReflect().Descriptor().Fields()
	require.NotNil(t, bindingFields.ByName("cluster_group_id"))
	require.Nil(t, bindingFields.ByName("cluster_field_id"))
	require.Nil(t, bindingFields.ByName("cluster_row_stats_files"))
	require.Nil(t, bindingFields.ByName("cluster_bucket_counts_file"))

	loadFields := (&querypb.SegmentLoadInfo{}).ProtoReflect().Descriptor().Fields()
	require.NotNil(t, loadFields.ByName("cluster_group_id"))
	require.Nil(t, loadFields.ByName("cluster_field_id"))
	require.Nil(t, loadFields.ByName("cluster_row_stats_files"))
	require.Nil(t, loadFields.ByName("cluster_bucket_counts_file"))

	require.Nil(t, (&indexcgopb.BuildIndexInfo{}).ProtoReflect().Descriptor().Fields().ByName("cluster_group_id"))
	require.Nil(t, (&indexcgopb.BuildIndexInfo{}).ProtoReflect().Descriptor().Fields().ByName("vector_cluster_log_rows"))
	require.Nil(t, (&clusteringpb.AnalyzeInfo{}).ProtoReflect().Descriptor().Fields().ByName("max_train_bytes"))
	require.NotNil(t, workerpb.File_worker_proto.Messages().ByName("VectorClusterRefreshRequest"))
	require.NotNil(t, workerpb.File_worker_proto.Messages().ByName("VectorClusterRefreshResult"))
	require.NotNil(t, workerpb.File_worker_proto.Messages().ByName("VectorClusterScoreRequest"))
	require.NotNil(t, workerpb.File_worker_proto.Messages().ByName("VectorClusterScoreResult"))
	require.Nil(t, (&datapb.VchannelInfo{}).ProtoReflect().Descriptor().Fields().ByName("cluster_stats"))
	require.Nil(t, (&querypb.SyncAction{}).ProtoReflect().Descriptor().Fields().ByName("cluster_stats"))

	snapshots := []proto.Message{
		&clusteringpb.ClusterSnapshotRef{
			Scope: &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "ch", FieldId: 100}, Version: 5, Path: "first-snapshot",
		},
		&clusteringpb.ClusterSnapshotRef{
			Scope: &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "ch", FieldId: 101}, Version: 9, Path: "second-snapshot",
		},
	}
	for _, check := range []struct {
		message proto.Message
		number  protoreflect.FieldNumber
		values  []proto.Message
	}{
		{&viewpb.DataViewOfPartition{}, 6, snapshots},
		{&viewpb.QueryViewOfPartition{}, 5, snapshots},
	} {
		message := check.message.ProtoReflect()
		t.Run(string(message.Descriptor().Name()), func(t *testing.T) {
			field := message.Descriptor().Fields().ByName("cluster_stats")
			require.NotNil(t, field)
			require.Equal(t, check.number, field.Number())
			require.True(t, field.IsList())
			list := message.Mutable(field).List()
			for _, value := range check.values {
				list.Append(protoreflect.ValueOfMessage(value.ProtoReflect()))
			}
			wire, err := proto.Marshal(check.message)
			require.NoError(t, err)
			decoded := message.New()
			require.NoError(t, proto.Unmarshal(wire, decoded.Interface()))
			got := decoded.Get(field).List()
			require.Equal(t, len(check.values), got.Len())
		})
	}
}
