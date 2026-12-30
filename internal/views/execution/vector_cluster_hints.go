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
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protowire"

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

type segmentHintBinding struct {
	snapshotVersion int64
	clusterGroupID  int64
	fieldID         int64
	numRows         int64
}

type validatedSegmentHint struct {
	present bool
	nonNil  bool
	valid   bool
	binding segmentHintBinding
}

type searchClusterScalarKey struct {
	scope            querypb.DataScope
	topk             int64
	fieldID          int64
	metricType       string
	collectionTTL    uint64
	entityTTL        uint64
	consistencyLevel commonpb.ConsistencyLevel
}

type searchPlaceholderKey struct {
	kind  commonpb.PlaceholderType
	tag   string
	width int
}

// SearchClusterHintMeta pre-parses PlaceholderGroup tensor shape and validates
// Sparse Active-Query CSR VectorClusterHints once per SearchRequest outside
// SQScheduler.mu so per-candidate batch checks execute in O(1).
type SearchClusterHintMeta struct {
	nq               int64
	validPlaceholder bool
	placeholder      searchPlaceholderKey
	segHints         map[int64]validatedSegmentHint
}

func extractClusterScalarKey(req *querypb.SearchRequest) searchClusterScalarKey {
	r := req.GetReq()
	return searchClusterScalarKey{
		scope:            req.GetScope(),
		topk:             r.GetTopk(),
		fieldID:          r.GetFieldId(),
		metricType:       r.GetMetricType(),
		collectionTTL:    r.GetCollectionTtlTimestamps(),
		entityTTL:        r.GetEntityTtlPhysicalTime(),
		consistencyLevel: r.GetConsistencyLevel(),
	}
}

// scanSinglePlaceholderShape extracts (kind, tag, width) and verifies valCount == expectedNQ
// directly from wire-encoded commonpb.PlaceholderGroup bytes without allocating or copying
// query vector tensor payloads onto the Go heap.
func scanSinglePlaceholderShape(raw []byte, expectedNQ int64) (searchPlaceholderKey, bool) {
	if expectedNQ <= 0 {
		return searchPlaceholderKey{}, false
	}
	var pvBytes []byte
	pvCount := 0
	for b := raw; len(b) > 0; {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return searchPlaceholderKey{}, false
		}
		b = b[n:]
		if num == 1 && typ == protowire.BytesType {
			v, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return searchPlaceholderKey{}, false
			}
			pvCount++
			if pvCount > 1 {
				return searchPlaceholderKey{}, false
			}
			pvBytes = v
			b = b[m:]
			continue
		}
		m := protowire.ConsumeFieldValue(num, typ, b)
		if m < 0 {
			return searchPlaceholderKey{}, false
		}
		b = b[m:]
	}
	if pvCount != 1 {
		return searchPlaceholderKey{}, false
	}
	var (
		tagBytes []byte
		kind     commonpb.PlaceholderType
		width    int
		valCount int64
	)
	for b := pvBytes; len(b) > 0; {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return searchPlaceholderKey{}, false
		}
		b = b[n:]
		switch {
		case num == 1 && typ == protowire.BytesType:
			v, m := protowire.ConsumeBytes(b)
			if m < 0 || !utf8.Valid(v) {
				return searchPlaceholderKey{}, false
			}
			tagBytes = v
			b = b[m:]
		case num == 2 && typ == protowire.VarintType:
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return searchPlaceholderKey{}, false
			}
			kind = commonpb.PlaceholderType(int32(v))
			b = b[m:]
		case num == 3 && typ == protowire.BytesType:
			v, m := protowire.ConsumeBytes(b)
			if m < 0 || len(v) == 0 {
				return searchPlaceholderKey{}, false
			}
			if valCount == 0 {
				width = len(v)
			} else if len(v) != width {
				return searchPlaceholderKey{}, false
			}
			valCount++
			b = b[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return searchPlaceholderKey{}, false
			}
			b = b[m:]
		}
	}
	if valCount != expectedNQ || width <= 0 {
		return searchPlaceholderKey{}, false
	}
	return searchPlaceholderKey{
		kind:  kind,
		tag:   string(tagBytes),
		width: width,
	}, true
}

// ParseSearchClusterHintMeta scans PlaceholderGroup tensor shape with zero vector
// payload copying and validates CSR hint counts once per SearchRequest before acquiring
// the scheduler lock.
func ParseSearchClusterHintMeta(req *querypb.SearchRequest) *SearchClusterHintMeta {
	meta := &SearchClusterHintMeta{}
	if req == nil || req.GetReq() == nil {
		return meta
	}
	r := req.GetReq()
	nq := r.GetNq()
	meta.nq = nq
	if shape, ok := scanSinglePlaceholderShape(r.GetPlaceholderGroup(), nq); ok {
		meta.validPlaceholder = true
		meta.placeholder = shape
	}

	if hints := req.GetVectorClusterHints(); len(hints) > 0 {
		meta.segHints = make(map[int64]validatedSegmentHint, len(hints))
		for segID, h := range hints {
			if h == nil {
				meta.segHints[segID] = validatedSegmentHint{present: true}
				continue
			}
			_, ok := clusterquery.Count(h, nq)
			meta.segHints[segID] = validatedSegmentHint{
				present: true,
				nonNil:  true,
				valid:   segID > 0 && ok,
				binding: segmentHintBinding{
					snapshotVersion: h.GetSnapshotVersion(),
					clusterGroupID:  h.GetClusterGroupId(),
					fieldID:         h.GetFieldId(),
					numRows:         h.GetNumRows(),
				},
			}
		}
	}
	return meta
}

func (m *SearchClusterHintMeta) validForRequest(req *querypb.SearchRequest) bool {
	return m != nil && req != nil && req.GetReq() != nil && m.validPlaceholder && m.nq == req.GetReq().GetNq()
}

func (m *SearchClusterHintMeta) segmentHint(segmentID int64) (validatedSegmentHint, bool) {
	if m == nil || len(m.segHints) == 0 {
		return validatedSegmentHint{}, false
	}
	vh, ok := m.segHints[segmentID]
	return vh, ok
}

// SegmentClusterBatchState tracks O(1) incremental cluster-hint compatibility for a
// batch of SearchRequests targeting one segment inside SQScheduler.
type SegmentClusterBatchState struct {
	repScalar            searchClusterScalarKey
	repPlaceholder       searchPlaceholderKey
	binding              segmentHintBinding
	hasAnyHint           bool
	hasBinding           bool
	unhintedReadyForHint bool
	poisoned             bool
}

// NewSegmentClusterBatchState initializes incremental batch state from the batch head.
func NewSegmentClusterBatchState(segmentID int64, head *querypb.SearchRequest, headMeta *SearchClusterHintMeta) SegmentClusterBatchState {
	if headMeta == nil {
		headMeta = ParseSearchClusterHintMeta(head)
	}
	s := SegmentClusterBatchState{
		repScalar:      extractClusterScalarKey(head),
		repPlaceholder: headMeta.placeholder,
	}
	headValid := headMeta.validForRequest(head)
	vh, hasHint := headMeta.segmentHint(segmentID)
	if !hasHint {
		s.unhintedReadyForHint = headValid
		return s
	}
	s.hasAnyHint = true
	if !headValid {
		s.poisoned = true
		return s
	}
	if vh.nonNil {
		if !vh.valid || vh.binding.fieldID != s.repScalar.fieldID {
			s.poisoned = true
			return s
		}
		s.hasBinding = true
		s.binding = vh.binding
	}
	return s
}

// CanAdd checks in O(1) whether candidate next is compatible with all members added so far.
func (s *SegmentClusterBatchState) CanAdd(segmentID int64, next *querypb.SearchRequest, nextMeta *SearchClusterHintMeta) bool {
	if s.poisoned {
		return false
	}
	if nextMeta == nil {
		nextMeta = ParseSearchClusterHintMeta(next)
	}
	vh, nextHasHint := nextMeta.segmentHint(segmentID)
	if !s.hasAnyHint && !nextHasHint {
		return true
	}
	if !s.hasAnyHint && !s.unhintedReadyForHint {
		return false
	}
	if !nextMeta.validForRequest(next) ||
		extractClusterScalarKey(next) != s.repScalar ||
		nextMeta.placeholder != s.repPlaceholder {
		return false
	}
	if nextHasHint && vh.nonNil {
		if !vh.valid || vh.binding.fieldID != s.repScalar.fieldID {
			return false
		}
		if s.hasBinding && vh.binding != s.binding {
			return false
		}
	}
	return true
}

// Add folds an accepted candidate into the incremental batch state in O(1).
func (s *SegmentClusterBatchState) Add(segmentID int64, next *querypb.SearchRequest, nextMeta *SearchClusterHintMeta) bool {
	if nextMeta == nil {
		nextMeta = ParseSearchClusterHintMeta(next)
	}
	if !s.CanAdd(segmentID, next, nextMeta) {
		return false
	}
	vh, nextHasHint := nextMeta.segmentHint(segmentID)
	if !s.hasAnyHint && !nextHasHint {
		if s.unhintedReadyForHint {
			s.unhintedReadyForHint = nextMeta.validForRequest(next) &&
				extractClusterScalarKey(next) == s.repScalar &&
				nextMeta.placeholder == s.repPlaceholder
		}
		return true
	}
	s.hasAnyHint = true
	if nextHasHint && vh.nonNil && !s.hasBinding {
		s.hasBinding = true
		s.binding = vh.binding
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
