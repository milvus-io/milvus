// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package clusterquery

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
)

func TestSnapshotRefsRejectConflictingScope(t *testing.T) {
	a := &clusteringpb.ClusterSnapshotRef{Scope: &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "ch", FieldId: 101}, Version: 7, Path: "R7"}
	duplicate := proto.Clone(a).(*clusteringpb.ClusterSnapshotRef)
	b := proto.Clone(a).(*clusteringpb.ClusterSnapshotRef)
	b.Scope.PartitionId = 3
	selected := SelectSnapshotRefs([]*clusteringpb.ClusterSnapshotRef{nil, a, b, duplicate}, 1, "ch")
	require.Equal(t, []*clusteringpb.ClusterSnapshotRef{a, b}, selected)
	duplicate.Version = 8
	duplicate.Path = "R8"
	require.Equal(t, []*clusteringpb.ClusterSnapshotRef{b}, SelectSnapshotRefs([]*clusteringpb.ClusterSnapshotRef{a, b, duplicate, a}, 1, "ch"))
	require.Empty(t, SelectSnapshotRefs([]*clusteringpb.ClusterSnapshotRef{a}, 2, "ch"))
	require.Empty(t, SelectSnapshotRefs([]*clusteringpb.ClusterSnapshotRef{a}, 1, "other"))
}
