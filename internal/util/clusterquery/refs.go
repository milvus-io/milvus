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
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
)

// SelectSnapshotRefs admits one unambiguous immutable reference per (partition, field) scope.
// Conflicting versions of the same scope cannot prove empty candidates, so all references
// for that scope are omitted. Returned references are borrowed.
func SelectSnapshotRefs(refs []*clusteringpb.ClusterSnapshotRef, collection int64, channel string) []*clusteringpb.ClusterSnapshotRef {
	type scopeKey struct{ partition, field int64 }
	selected := make(map[scopeKey]*clusteringpb.ClusterSnapshotRef)
	conflicts := make(map[scopeKey]bool)
	order := make([]scopeKey, 0, len(refs))
	for _, ref := range refs {
		scope := ref.GetScope()
		if scope.GetCollectionId() != collection || scope.GetChannel() != channel ||
			scope.GetPartitionId() <= 0 || scope.GetFieldId() <= 0 ||
			ref.GetVersion() <= 0 || ref.GetPath() == "" {
			continue
		}
		key := scopeKey{scope.GetPartitionId(), scope.GetFieldId()}
		if old, exists := selected[key]; exists {
			conflicts[key] = conflicts[key] || !proto.Equal(old, ref)
		} else {
			selected[key] = ref
			order = append(order, key)
		}
	}
	var result []*clusteringpb.ClusterSnapshotRef
	for _, key := range order {
		if !conflicts[key] {
			result = append(result, selected[key])
		}
	}
	return result
}
