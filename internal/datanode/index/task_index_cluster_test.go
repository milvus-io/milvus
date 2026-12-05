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

package index

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
)

func TestLeafBuildPreservesPhysicalClusterRows(t *testing.T) {
	logs := []*datapb.FieldBinlog{{
		FieldID: 101,
		Binlogs: []*datapb.Binlog{
			{LogID: 20, LogPath: "files/cluster_stats/1/2/3/101/20", EntriesNum: 2},
			{LogID: 1, LogPath: "files/cluster_stats/1/2/3/101/1", EntriesNum: 1},
		},
	}}
	cfg := &indexpb.StorageConfig{RootPath: "files"}
	scalar := &workerpb.CreateJobRequest{
		CollectionID: 1, PartitionID: 2, SegmentID: 3, StorageConfig: cfg,
		Field: &schemapb.FieldSchema{FieldID: 101, DataType: schemapb.DataType_Int64}, NumRows: 3,
		ClusterFieldId: 101, ClusterGroupId: 31, ClusterStatsLogs: logs,
	}
	ordinary := &indexcgopb.BuildIndexInfo{}
	require.NoError(t, attachIndexClusterStats(scalar, ordinary))
	require.Empty(t, ordinary.ClusterStatsFiles)
	for _, dtype := range []schemapb.DataType{schemapb.DataType_FloatVector, schemapb.DataType_Float16Vector, schemapb.DataType_BFloat16Vector} {
		req := &workerpb.CreateJobRequest{
			CollectionID: 1, PartitionID: 2, SegmentID: 3, StorageConfig: cfg,
			Field: &schemapb.FieldSchema{FieldID: 101, DataType: dtype}, NumRows: 3,
			ClusterFieldId: 101, ClusterGroupId: 31, ClusterStatsLogs: logs,
		}
		info := &indexcgopb.BuildIndexInfo{}
		require.NoError(t, attachIndexClusterStats(req, info))
		require.Equal(t, []string{"files/cluster_stats/1/2/3/101/20", "files/cluster_stats/1/2/3/101/1"}, info.ClusterStatsFiles)
		require.Equal(t, []int64{2, 1}, info.ClusterStatsRows)
		req.Field.FieldID = 102
		info = &indexcgopb.BuildIndexInfo{}
		require.NoError(t, attachIndexClusterStats(req, info))
		require.Empty(t, info.ClusterStatsFiles)
		req.Field.FieldID = 101
		req.NumRows = 4
		require.Error(t, attachIndexClusterStats(req, &indexcgopb.BuildIndexInfo{}))
		req.NumRows = 3
		req.ClusterGroupId = 0
		require.Error(t, attachIndexClusterStats(req, &indexcgopb.BuildIndexInfo{}))
		req.ClusterGroupId = 31
		req.SegmentID = 999
		require.Error(t, attachIndexClusterStats(req, &indexcgopb.BuildIndexInfo{}))
	}
}
