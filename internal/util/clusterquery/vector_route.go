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
	"context"
	"encoding/binary"
	"encoding/json"
	"math"
	"math/bits"
	"strconv"
	"strings"
	"sync"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const maxHintEntries = 4 << 20

// HeadSearcher probes the centroid HeadIndex with an optional EmptyClusterBitset
// (bit 1 = provably 0-row slot masked inside HNSW traversal).
type HeadSearcher interface {
	SearchMasked(ctx context.Context, vectors []byte, nq, topk int64, disableBitset []byte, numBits int) ([]int64, []float32, error)
}

// Binding is an immutable, synchronous Preparing->Up partition cluster view owned by a QueryView.
type Binding struct {
	Snapshot           *clusteringpb.ClusterStatsSnapshot
	Topology           *clusterutil.VectorTopology
	Head               HeadSearcher
	ViewMCCC           map[int64]map[int32]int64
	NonZeroClusters    int64
	TotalVisibleRows   int64
	SegmentMCCC        map[int64]map[int32]int64
	EmptyClusterBitset []byte
	FallbackGroups     map[int64]bool

	once          sync.Once
	groups        map[int64]struct{}
	specialGroups map[int64]bool
}

func (b *Binding) initMeta() {
	b.once.Do(func() {
		if b == nil || clusterutil.ValidateSnapshot(b.Snapshot) != nil || b.Snapshot.GetVector() == nil {
			return
		}
		b.groups = clusterutil.SnapshotGroupDomain(b.Snapshot)
		for _, gs := range b.Snapshot.GetGroups() {
			if gs != nil && gs.GetIsNullGroup() {
				if b.specialGroups == nil {
					b.specialGroups = make(map[int64]bool, 1)
				}
				b.specialGroups[gs.GetGroupId()] = true
			}
		}
	})
}

func (b *Binding) groupDomain() map[int64]struct{} {
	b.initMeta()
	return b.groups
}

func (b *Binding) specialGroupSet() map[int64]bool {
	b.initMeta()
	return b.specialGroups
}

// Segment describes one visible clustered L2 segment in a QueryView.
type Segment struct {
	ID, Partition, Group, Rows int64
	IndexType                  string
}

func BuildEmptyClusterBitset(
	topo *clusterutil.VectorTopology,
	viewMCCC map[int64]map[int32]int64,
	fallbackGroups map[int64]bool,
) ([]byte, int) {
	k := topo.Len()
	if k == 0 {
		return nil, 0
	}
	var bitset []byte
	unmasked := k
	for slot := 0; slot < k; slot++ {
		gid := topo.GroupIDs[slot]
		if fallbackGroups[gid] {
			continue
		}
		cid := topo.ClusterIDs[slot]
		var cnt int64
		if groupCounts := viewMCCC[gid]; groupCounts != nil {
			cnt = groupCounts[cid]
		}
		if cnt <= 0 {
			if bitset == nil {
				bitset = make([]byte, (k+7)/8)
			}
			bitset[slot>>3] |= byte(1 << uint(slot&7))
			unmasked--
		}
	}
	return bitset, unmasked
}

func CountSetBits(bitset []byte, numBits int) int {
	if len(bitset) == 0 || numBits <= 0 {
		return 0
	}
	fullBytes := min(len(bitset), numBits/8)
	count := 0
	for i := 0; i < fullBytes; i++ {
		count += bits.OnesCount8(bitset[i])
	}
	rem := numBits - fullBytes*8
	if rem > 0 && fullBytes < len(bitset) {
		mask := byte((1 << uint(rem)) - 1)
		count += bits.OnesCount8(bitset[fullBytes] & mask)
	}
	return count
}

type queryRoutingConfig struct {
	enableRouting bool
	fixedHeadTopK int64
}

func runtimeRoutingConfig() queryRoutingConfig {
	cfg := queryRoutingConfig{enableRouting: true}
	if p := paramtable.GetIfInitialized(); p != nil {
		dc := &p.DataCoordCfg
		if dc.ClusterIndexVectorEnableRouting.GetValue() != "" {
			cfg.enableRouting = dc.ClusterIndexVectorEnableRouting.GetAsBool()
		}
		if fixed, err := strconv.ParseInt(strings.TrimSpace(dc.ClusterIndexVectorHeadTopK.GetValue()), 10, 64); err == nil && fixed > 0 {
			cfg.fixedHeadTopK = fixed
		}
	}
	return cfg
}

func SupportsRequest(req *internalpb.SearchRequest) bool {
	_, ok := RequestProbeShape(req)
	return ok
}

type ProbeShape struct {
	metric          string
	field, nq, topk int64
	fixedHeadTopK   int64
}

func (s ProbeShape) probeCount(active int) int64 {
	if active <= 0 {
		return 0
	}
	if s.fixedHeadTopK > 0 {
		return min(s.fixedHeadTopK, int64(active))
	}
	adaptive := int64(math.Ceil(24.0 + 4.0*math.Sqrt(float64(max(int64(1), s.topk)))))
	return min(adaptive, int64(active))
}

func parseParamPositiveInt64(raw any) (int64, bool) {
	switch v := raw.(type) {
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 1 || v > math.MaxInt32 || math.Trunc(v) != v {
			return 0, false
		}
		return int64(v), true
	case string:
		i, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
		if err != nil || i < 1 || i > math.MaxInt32 {
			return 0, false
		}
		return i, true
	default:
		return 0, false
	}
}

func RequestProbeShape(req *internalpb.SearchRequest) (ProbeShape, bool) {
	cfg := runtimeRoutingConfig()
	if !cfg.enableRouting {
		return ProbeShape{}, false
	}
	if req == nil || req.GetNq() <= 0 || req.GetIsIterator() || req.GetIsAdvanced() {
		return ProbeShape{}, false
	}
	var plan planpb.PlanNode
	if proto.Unmarshal(req.GetSerializedExprPlan(), &plan) != nil ||
		plan.GetVectorAnns() == nil ||
		plan.GetVectorAnns().GetFieldId() != req.GetFieldId() {
		return ProbeShape{}, false
	}
	queryInfo := plan.GetVectorAnns().GetQueryInfo()
	if queryInfo == nil || queryInfo.GetGroupByFieldId() > 0 ||
		len(queryInfo.GetGroupByFieldIds()) > 0 ||
		queryInfo.GetSearchIteratorV2Info() != nil ||
		queryInfo.GetHints() != "" {
		return ProbeShape{}, false
	}
	effectiveTopK := max(req.GetTopk(), queryInfo.GetTopk())
	if req.GetTopk() <= 0 || effectiveTopK <= 0 {
		return ProbeShape{}, false
	}
	metric := strings.ToUpper(queryInfo.GetMetricType())
	if (metric != "L2" && metric != "IP" && metric != "COSINE") ||
		(req.GetMetricType() != "" && strings.ToUpper(req.GetMetricType()) != metric) {
		return ProbeShape{}, false
	}
	rawSearchParams := strings.TrimSpace(queryInfo.GetSearchParams())
	var params map[string]any
	if rawSearchParams != "" {
		if json.Unmarshal([]byte(rawSearchParams), &params) != nil {
			return ProbeShape{}, false
		}
	}
	if _, ok := params["radius"]; ok {
		return ProbeShape{}, false
	}
	if _, ok := params["hints"]; ok {
		return ProbeShape{}, false
	}
	if idxType, ok := params["index_type"].(string); ok && strings.TrimSpace(idxType) != "" && !IsClusterSupportedVectorIndexType(idxType) {
		return ProbeShape{}, false
	}
	shape := ProbeShape{
		metric:        metric,
		field:         req.GetFieldId(),
		nq:            req.GetNq(),
		topk:          effectiveTopK,
		fixedHeadTopK: cfg.fixedHeadTopK,
	}
	if raw, present := params["head_topk"]; present {
		htk, ok := parseParamPositiveInt64(raw)
		if !ok {
			return ProbeShape{}, false
		}
		shape.fixedHeadTopK = htk
	}
	return shape, true
}

func Route(ctx context.Context, bindings []*Binding, req *internalpb.SearchRequest, visible []Segment) map[int64]*clusteringpb.VectorSegmentSearchHints {
	budget := maxHintEntries
	return routeWithBudget(ctx, bindings, req, visible, &budget)
}

func newPrunedEmptySegmentHints(ver, groupID, fieldID, rows int64, nq int) *clusteringpb.VectorSegmentSearchHints {
	return &clusteringpb.VectorSegmentSearchHints{
		SnapshotVersion: ver,
		ClusterGroupId:  groupID,
		FieldId:         fieldID,
		NumRows:         rows,
		Nq:              uint32(nq),
	}
}

func newUnconstrainedFallbackSegmentHints(ver, groupID, fieldID, rows int64, nq int) *clusteringpb.VectorSegmentSearchHints {
	qIdx := make([]uint32, nq)
	for q := 0; q < nq; q++ {
		qIdx[q] = uint32(q)
	}
	return &clusteringpb.VectorSegmentSearchHints{
		SnapshotVersion: ver,
		ClusterGroupId:  groupID,
		FieldId:         fieldID,
		NumRows:         rows,
		Nq:              uint32(nq),
		QueryIndices:    qIdx,
		ClusterCounts:   make([]uint32, nq),
	}
}

type compactedQueries struct {
	compactTensor    []byte
	validOrigIndices []int
	localIdxByOrigQ  []int
}

type decodedRouteRequest struct {
	req        *internalpb.SearchRequest
	shape      ProbeShape
	ph         *commonpb.PlaceholderValue
	queryBytes int

	hasCachedCompacted bool
	cachedDType        schemapb.DataType
	cachedCosine       bool
	cachedCompacted    compactedQueries
}

func decodeRouteRequest(req *internalpb.SearchRequest) (*decodedRouteRequest, bool) {
	shape, ok := RequestProbeShape(req)
	if !ok {
		return nil, false
	}
	return decodeRouteRequestWithShape(req, shape)
}

func decodeRouteRequestWithShape(req *internalpb.SearchRequest, shape ProbeShape) (*decodedRouteRequest, bool) {
	if req == nil || req.GetNq() <= 0 {
		return nil, false
	}
	var placeholders commonpb.PlaceholderGroup
	if proto.Unmarshal(req.GetPlaceholderGroup(), &placeholders) != nil || len(placeholders.GetPlaceholders()) != 1 {
		return nil, false
	}
	ph := placeholders.GetPlaceholders()[0]
	if int64(len(ph.GetValues())) != req.GetNq() {
		return nil, false
	}
	queryBytes := len(ph.GetValues()[0])
	if queryBytes == 0 || req.GetNq() > int64(math.MaxInt/queryBytes) {
		return nil, false
	}
	for _, vector := range ph.GetValues() {
		if len(vector) != queryBytes {
			return nil, false
		}
	}
	return &decodedRouteRequest{
		req:        req,
		shape:      shape,
		ph:         ph,
		queryBytes: queryBytes,
	}, true
}

func (d *decodedRouteRequest) getCompactedQueries(dtype schemapb.DataType, cosine bool) compactedQueries {
	if d.hasCachedCompacted && d.cachedDType == dtype && d.cachedCosine == cosine {
		return d.cachedCompacted
	}
	nq := int(d.req.GetNq())
	compactTensor := make([]byte, 0, nq*d.queryBytes)
	validOrigIndices := make([]int, 0, nq)
	localIdxByOrigQ := make([]int, nq)
	for origQ, vecBytes := range d.ph.GetValues() {
		if finiteQuery(vecBytes, dtype, cosine) {
			localIdxByOrigQ[origQ] = len(validOrigIndices)
			validOrigIndices = append(validOrigIndices, origQ)
			compactTensor = append(compactTensor, vecBytes...)
		} else {
			localIdxByOrigQ[origQ] = -1
		}
	}
	built := compactedQueries{
		compactTensor:    compactTensor,
		validOrigIndices: validOrigIndices,
		localIdxByOrigQ:  localIdxByOrigQ,
	}
	d.hasCachedCompacted = true
	d.cachedDType = dtype
	d.cachedCosine = cosine
	d.cachedCompacted = built
	return built
}

func routeWithBudget(
	ctx context.Context,
	bindings []*Binding,
	req *internalpb.SearchRequest,
	visible []Segment,
	remainingBudget *int,
) map[int64]*clusteringpb.VectorSegmentSearchHints {
	if len(bindings) == 0 || len(visible) == 0 || remainingBudget == nil || *remainingBudget <= 0 {
		return nil
	}
	decoded, ok := decodeRouteRequest(req)
	if !ok {
		return nil
	}
	return routeDecodedWithBudget(ctx, decoded, bindings, visible, remainingBudget)
}

func routeDecodedWithBudget(
	ctx context.Context,
	decoded *decodedRouteRequest,
	bindings []*Binding,
	visible []Segment,
	remainingBudget *int,
) map[int64]*clusteringpb.VectorSegmentSearchHints {
	if decoded == nil || len(bindings) == 0 || len(visible) == 0 ||
		remainingBudget == nil || *remainingBudget <= 0 {
		return nil
	}
	req := decoded.req
	shape := decoded.shape
	ph := decoded.ph
	queryBytes := decoded.queryBytes
	if req.GetNq() > math.MaxUint32 || req.GetNq() >= math.MaxInt {
		return nil
	}
	nq := int(req.GetNq())

	result := make(map[int64]*clusteringpb.VectorSegmentSearchHints)
	entries := 0
	limit := *remainingBudget

	for _, binding := range bindings {
		if binding == nil || binding.Snapshot == nil || binding.Snapshot.GetVector() == nil || binding.Topology == nil {
			continue
		}
		stats := binding.Snapshot
		vec := stats.GetVector()
		clusterIDs := binding.Topology.ClusterIDs
		clusterGroupIDs := binding.Topology.GroupIDs
		k := len(clusterIDs)
		if k == 0 || k != len(clusterGroupIDs) {
			continue
		}
		groups := binding.groupDomain()
		specialGroups := binding.specialGroupSet()
		if len(groups) == 0 ||
			stats.GetScope().GetCollectionId() != req.GetCollectionID() ||
			stats.GetScope().GetFieldId() != req.GetFieldId() ||
			strings.ToUpper(vec.GetMetricType()) != shape.metric {
			continue
		}
		width, kind := vectorLayout(stats.GetDataType())
		if width == 0 || ph.GetType() != kind ||
			vec.GetDim() > math.MaxInt/int64(width) ||
			int64(queryBytes) != vec.GetDim()*int64(width) {
			continue
		}

		scopeSegs := make([]Segment, 0, len(visible))
		for _, seg := range visible {
			if seg.Partition == stats.GetScope().GetPartitionId() && seg.Group > 0 && seg.Rows > 0 &&
				(seg.IndexType == "" || IsClusterSupportedVectorIndexType(seg.IndexType)) {
				scopeSegs = append(scopeSegs, seg)
			}
		}
		if len(scopeSegs) == 0 {
			continue
		}

		if binding.ViewMCCC != nil && binding.NonZeroClusters == 0 && len(binding.FallbackGroups) == 0 {
			for _, seg := range scopeSegs {
				if _, known := groups[seg.Group]; !known {
					result[seg.ID] = newUnconstrainedFallbackSegmentHints(stats.GetVersion(), seg.Group, req.GetFieldId(), seg.Rows, nq)
				} else {
					result[seg.ID] = newPrunedEmptySegmentHints(stats.GetVersion(), seg.Group, req.GetFieldId(), seg.Rows, nq)
				}
			}
			continue
		}

		unmaskedSlots := k - CountSetBits(binding.EmptyClusterBitset, k)
		normalSegs := make([]Segment, 0, len(scopeSegs))
		normalSegsByGroup := make(map[int64][]Segment)
		hasNormalProbeTarget := false
		hasSpecialSeg := false
		for _, seg := range scopeSegs {
			if specialGroups[seg.Group] {
				hasSpecialSeg = true
				continue
			}
			_, known := groups[seg.Group]
			if !known || binding.FallbackGroups[seg.Group] {
				continue
			}
			hasNormalProbeTarget = true
			normalSegs = append(normalSegs, seg)
			normalSegsByGroup[seg.Group] = append(normalSegsByGroup[seg.Group], seg)
		}

		if binding.Head == nil && !hasSpecialSeg {
			continue
		}

		canProbe := hasNormalProbeTarget && unmaskedSlots > 0 && binding.Head != nil
		var headTopK int64
		if canProbe {
			headTopK = shape.probeCount(unmaskedSlots)
			if req.GetNq() > int64(limit-entries)/max(int64(1), headTopK) {
				if len(result) == 0 {
					return nil
				}
				break
			}
		}

		buildStaticScopeHints := func() map[int64]*clusteringpb.VectorSegmentSearchHints {
			out := make(map[int64]*clusteringpb.VectorSegmentSearchHints, len(scopeSegs))
			for _, seg := range scopeSegs {
				if specialGroups[seg.Group] {
					out[seg.ID] = newPrunedEmptySegmentHints(stats.GetVersion(), seg.Group, req.GetFieldId(), seg.Rows, nq)
					continue
				}
				if unmaskedSlots <= 0 && binding.ViewMCCC != nil {
					if _, known := groups[seg.Group]; known && !binding.FallbackGroups[seg.Group] {
						out[seg.ID] = newPrunedEmptySegmentHints(stats.GetVersion(), seg.Group, req.GetFieldId(), seg.Rows, nq)
						continue
					}
				}
				out[seg.ID] = newUnconstrainedFallbackSegmentHints(stats.GetVersion(), seg.Group, req.GetFieldId(), seg.Rows, nq)
			}
			return out
		}

		if !canProbe {
			for id, h := range buildStaticScopeHints() {
				result[id] = h
			}
			continue
		}

		compacted := decoded.getCompactedQueries(stats.GetDataType(), shape.metric == "COSINE")
		compactTensor := compacted.compactTensor
		validOrigIndices := compacted.validOrigIndices
		localIdxByOrigQ := compacted.localIdxByOrigQ

		var probedOffsets []int64
		var probedDists []float32
		searchOK := false
		if len(validOrigIndices) > 0 {
			active := int64(len(validOrigIndices))
			var err error
			probedOffsets, probedDists, err = binding.Head.SearchMasked(
				ctx, compactTensor, active, headTopK, binding.EmptyClusterBitset, k,
			)
			if err == nil && len(probedOffsets) == int(active*headTopK) && len(probedDists) == len(probedOffsets) {
				searchOK = true
			}
		}

		if len(validOrigIndices) > 0 && !searchOK {
			if hasSpecialSeg {
				for id, h := range buildStaticScopeHints() {
					result[id] = h
				}
			}
			continue
		}

		scopeHints := make(map[int64]*clusteringpb.VectorSegmentSearchHints, len(scopeSegs))
		for _, seg := range scopeSegs {
			if specialGroups[seg.Group] {
				scopeHints[seg.ID] = newPrunedEmptySegmentHints(stats.GetVersion(), seg.Group, req.GetFieldId(), seg.Rows, nq)
				continue
			}
			_, known := groups[seg.Group]
			if !known || binding.FallbackGroups[seg.Group] {
				scopeHints[seg.ID] = newUnconstrainedFallbackSegmentHints(stats.GetVersion(), seg.Group, req.GetFieldId(), seg.Rows, nq)
				continue
			}
			scopeHints[seg.ID] = newPrunedEmptySegmentHints(stats.GetVersion(), seg.Group, req.GetFieldId(), seg.Rows, nq)
		}

		type groupClusterKey struct {
			gid int64
			cid int32
		}

		scopeEntries := 0
		budgetExceeded := false
		routedAnyQuery := len(validOrigIndices) == 0 && hasSpecialSeg

		recordFallbackOnNormals := func(q int) {
			uq := uint32(q)
			for _, seg := range normalSegs {
				h := scopeHints[seg.ID]
				h.QueryIndices = append(h.QueryIndices, uq)
				h.ClusterCounts = append(h.ClusterCounts, 0)
			}
		}

		recordHit := func(id int64, q int, cids []int32) bool {
			scopeEntries += len(cids)
			if entries+scopeEntries > limit {
				return false
			}
			h := scopeHints[id]
			h.QueryIndices = append(h.QueryIndices, uint32(q))
			h.ClusterCounts = append(h.ClusterCounts, uint32(len(cids)))
			h.ClusterIds = append(h.ClusterIds, cids...)
			return true
		}

		// recordHit copies the IDs into each hint, so the next segment can reuse this buffer.
		var matchScratch []int32
		for origQ := 0; origQ < nq; origQ++ {
			localIdx := localIdxByOrigQ[origQ]
			if localIdx < 0 {
				recordFallbackOnNormals(origQ)
				continue
			}

			var probedGroupOrder []int64
			probedByGroup := make(map[int64][]int32)
			seenKeys := make(map[groupClusterKey]struct{}, int(headTopK))
			rowInvalid := false

			rowStart := int64(localIdx) * headTopK
			for j := int64(0); j < headTopK; j++ {
				off := probedOffsets[rowStart+j]
				dist := probedDists[rowStart+j]
				if off == -1 {
					continue
				}
				if off < 0 || off >= int64(k) || math.IsNaN(float64(dist)) || math.IsInf(float64(dist), 0) {
					rowInvalid = true
					break
				}
				gid := clusterGroupIDs[off]
				cid := clusterIDs[off]
				key := groupClusterKey{gid: gid, cid: cid}
				if _, dup := seenKeys[key]; dup {
					continue
				}
				seenKeys[key] = struct{}{}
				if binding.FallbackGroups[gid] {
					continue
				}
				if binding.ViewMCCC != nil && binding.ViewMCCC[gid][cid] <= 0 {
					continue
				}
				if _, exists := probedByGroup[gid]; !exists {
					probedGroupOrder = append(probedGroupOrder, gid)
				}
				probedByGroup[gid] = append(probedByGroup[gid], cid)
			}

			if rowInvalid || len(seenKeys) == 0 {
				recordFallbackOnNormals(origQ)
				continue
			}
			routedAnyQuery = true

			for _, gid := range probedGroupOrder {
				groupHits := probedByGroup[gid]
				for _, seg := range normalSegsByGroup[gid] {
					if binding.SegmentMCCC == nil {
						if !recordHit(seg.ID, origQ, groupHits) {
							budgetExceeded = true
							break
						}
						continue
					}
					segCounts, hasSeg := binding.SegmentMCCC[seg.ID]
					if !hasSeg {
						h := scopeHints[seg.ID]
						h.QueryIndices = append(h.QueryIndices, uint32(origQ))
						h.ClusterCounts = append(h.ClusterCounts, 0)
						continue
					}
					matches := matchScratch[:0]
					for _, cid := range groupHits {
						if segCounts[cid] > 0 {
							matches = append(matches, cid)
						}
					}
					if len(matches) == 0 {
						continue
					}
					matchScratch = matches
					if !recordHit(seg.ID, origQ, matches) {
						budgetExceeded = true
						break
					}
				}
				if budgetExceeded {
					break
				}
			}
			if budgetExceeded {
				break
			}
		}

		if budgetExceeded {
			if len(result) == 0 {
				return nil
			}
			break
		}
		if routedAnyQuery || hasSpecialSeg {
			entries += scopeEntries
			for id, h := range scopeHints {
				result[id] = h
			}
		}
	}

	if len(result) > 0 {
		*remainingBudget = max(0, limit-entries)
	}
	return result
}

func vectorLayout(dtype schemapb.DataType) (int, commonpb.PlaceholderType) {
	switch dtype {
	case schemapb.DataType_FloatVector:
		return 4, commonpb.PlaceholderType_FloatVector
	case schemapb.DataType_Float16Vector:
		return 2, commonpb.PlaceholderType_Float16Vector
	case schemapb.DataType_BFloat16Vector:
		return 2, commonpb.PlaceholderType_BFloat16Vector
	default:
		return 0, commonpb.PlaceholderType_None
	}
}

func finiteQuery(vector []byte, dtype schemapb.DataType, nonzero bool) bool {
	width, _ := vectorLayout(dtype)
	if width == 0 || len(vector)%width != 0 {
		return false
	}
	any := false
	for i := 0; i < len(vector); i += width {
		if width == 4 {
			bits := binary.LittleEndian.Uint32(vector[i:])
			if bits&0x7f800000 == 0x7f800000 {
				return false
			}
			any = any || bits&0x7fffffff != 0
		} else {
			bits := binary.LittleEndian.Uint16(vector[i:])
			exponent := uint16(0x7c00)
			if dtype == schemapb.DataType_BFloat16Vector {
				exponent = 0x7f80
			}
			if bits&exponent == exponent {
				return false
			}
			any = any || bits&0x7fff != 0
		}
	}
	return !nonzero || any
}
