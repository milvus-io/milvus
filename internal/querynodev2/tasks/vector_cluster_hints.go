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

package tasks

import (
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/util/clusterquery"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
)

func clusterHintBatches(members []*SearchTask) ([]map[int64]*clusteringpb.VectorSegmentSearchHints, []int64, bool) {
	batches := make([]map[int64]*clusteringpb.VectorSegmentSearchHints, len(members))
	nqs := make([]int64, len(members))
	any := false
	for i, m := range members {
		batches[i], nqs[i] = m.req.GetVectorClusterHints(), m.req.GetReq().GetNq()
		any = any || len(batches[i]) > 0
	}
	return batches, nqs, any
}

func (t *SearchTask) hasClusterHints() bool {
	if len(t.req.GetVectorClusterHints()) != 0 {
		return true
	}
	for _, member := range t.others {
		if len(member.req.GetVectorClusterHints()) != 0 {
			return true
		}
	}
	return false
}

// compatibleClusterHints guards QueryNode search-task merging when cluster hints are present:
// merged tasks concatenate their per-query hint slices, so all members must share the same
// scope, field, metric, TTL/consistency semantics, and single fixed-width placeholder tensor.
func compatibleClusterHints(left, right *SearchTask) bool {
	if !left.hasClusterHints() && !right.hasClusterHints() {
		return true
	}
	members := append(left.members(), right.members()...)
	batches, nqs, any := clusterHintBatches(members)
	if !any {
		return true
	}
	if !clusterquery.Compatible(batches, nqs) {
		return false
	}
	l := left.req.GetReq()
	var kind commonpb.PlaceholderType
	var tag string
	var width int
	for i, member := range members {
		r := member.req.GetReq()
		if member.req.GetScope() != left.req.GetScope() || r.GetFieldId() != l.GetFieldId() || r.GetMetricType() != l.GetMetricType() || r.GetCollectionTtlTimestamps() != l.GetCollectionTtlTimestamps() || r.GetEntityTtlPhysicalTime() != l.GetEntityTtlPhysicalTime() || r.GetConsistencyLevel() != l.GetConsistencyLevel() {
			return false
		}
		scope := make(map[int64]struct{}, len(member.req.GetSegmentIDs()))
		for _, id := range member.req.GetSegmentIDs() {
			scope[id] = struct{}{}
		}
		for id, h := range batches[i] {
			if _, exists := scope[id]; !exists || h.GetFieldId() != r.GetFieldId() {
				return false
			}
		}
		var ph commonpb.PlaceholderGroup
		if proto.Unmarshal(member.placeholderGroup, &ph) != nil || len(ph.GetPlaceholders()) != 1 {
			return false
		}
		p := ph.GetPlaceholders()[0]
		if int64(len(p.GetValues())) != nqs[i] || nqs[i] <= 0 {
			return false
		}
		if i == 0 {
			kind, tag, width = p.GetType(), p.GetTag(), len(p.GetValues()[0])
		}
		if width == 0 || p.GetType() != kind || p.GetTag() != tag {
			return false
		}
		for _, vector := range p.GetValues() {
			if len(vector) != width {
				return false
			}
		}
	}
	return true
}

func (t *SearchTask) combinedClusterHints() map[int64]*clusteringpb.VectorSegmentSearchHints {
	batches, nqs, any := clusterHintBatches(t.members())
	if !any {
		return nil
	}
	return clusterquery.Concat(batches, nqs)
}
