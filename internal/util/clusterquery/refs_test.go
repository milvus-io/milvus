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

package clusterquery

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
)

func TestSelectSnapshotRefsDeduplicatesAndOmitsConflicts(t *testing.T) {
	ref := func(coll, part int64, ch string, field, ver int64, p string) *clusteringpb.ClusterSnapshotRef {
		return &clusteringpb.ClusterSnapshotRef{
			Scope:   &clusteringpb.ClusterScope{CollectionId: coll, PartitionId: part, Channel: ch, FieldId: field},
			Version: ver,
			Path:    p,
		}
	}
	r2 := ref(1, 2, "v1", 101, 3, "p2/v3")
	r3a := ref(1, 3, "v1", 101, 4, "p3/v4")
	r3b := ref(1, 3, "v1", 101, 5, "p3/v5") // conflicting version for partition 3
	rWrongCh := ref(1, 4, "v2", 101, 1, "p4/v1")

	got := SelectSnapshotRefs([]*clusteringpb.ClusterSnapshotRef{r2, r2, r3a, r3b, rWrongCh}, 1, "v1")
	require.Len(t, got, 1)
	require.EqualValues(t, 2, got[0].GetScope().GetPartitionId())
	require.EqualValues(t, 3, got[0].GetVersion())
}
