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

package execution

import (
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/util/clusterquery"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
)

func (t *Search) members() []*Search {
	out := make([]*Search, 1+len(t.others))
	out[0] = t
	copy(out[1:], t.others)
	return out
}

func segmentClusterHintBatches(segmentID int64, reqs []*querypb.SearchRequest) ([]map[int64]*clusteringpb.VectorSegmentSearchHints, []int64, bool) {
	batches := make([]map[int64]*clusteringpb.VectorSegmentSearchHints, len(reqs))
	nqs := make([]int64, len(reqs))
	any := false
	for i, req := range reqs {
		nqs[i] = req.GetReq().GetNq()
		if h := req.GetVectorClusterHints()[segmentID]; h != nil {
			batches[i] = map[int64]*clusteringpb.VectorSegmentSearchHints{segmentID: h}
			any = true
		} else if len(req.GetVectorClusterHints()) > 0 {
			any = true
		}
	}
	return batches, nqs, any
}

// CompatibleSegmentClusterHints guards SQScheduler per-segment NQ merging when
// cluster hints are present on any candidate request: merged scans concatenate
// per-query hint slices, requiring identical topK, field, metric, scope, and a
// single fixed-width placeholder tensor alongside compatible segment hints.
func CompatibleSegmentClusterHints(segmentID int64, existing []*querypb.SearchRequest, next *querypb.SearchRequest) bool {
	anyHint := len(next.GetVectorClusterHints()) > 0
	if !anyHint {
		for _, r := range existing {
			if len(r.GetVectorClusterHints()) > 0 {
				anyHint = true
				break
			}
		}
	}
	if !anyHint {
		return true
	}
	all := make([]*querypb.SearchRequest, 0, len(existing)+1)
	all = append(all, existing...)
	all = append(all, next)

	batches, nqs, _ := segmentClusterHintBatches(segmentID, all)
	if !clusterquery.Compatible(batches, nqs) {
		return false
	}
	l := all[0].GetReq()
	var kind commonpb.PlaceholderType
	var tag string
	var width int
	for i, req := range all {
		r := req.GetReq()
		if req.GetScope() != all[0].GetScope() ||
			r.GetTopk() != l.GetTopk() ||
			r.GetFieldId() != l.GetFieldId() ||
			r.GetMetricType() != l.GetMetricType() ||
			r.GetCollectionTtlTimestamps() != l.GetCollectionTtlTimestamps() ||
			r.GetEntityTtlPhysicalTime() != l.GetEntityTtlPhysicalTime() ||
			r.GetConsistencyLevel() != l.GetConsistencyLevel() {
			return false
		}
		if h := req.GetVectorClusterHints()[segmentID]; h != nil && h.GetFieldId() != r.GetFieldId() {
			return false
		}
		var ph commonpb.PlaceholderGroup
		if proto.Unmarshal(r.GetPlaceholderGroup(), &ph) != nil || len(ph.GetPlaceholders()) != 1 {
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

func (t *Search) combinedSegmentClusterHints(segmentID int64) map[int64]*clusteringpb.VectorSegmentSearchHints {
	members := t.members()
	reqs := make([]*querypb.SearchRequest, len(members))
	for i, m := range members {
		reqs[i] = m.req
	}
	batches, nqs, any := segmentClusterHintBatches(segmentID, reqs)
	if !any {
		return nil
	}
	return clusterquery.Concat(batches, nqs)
}
