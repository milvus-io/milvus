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
	"slices"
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

const (
	maxHintEntries             = 1 << 20
	maxHintSlots               = 1 << 21
	defaultQueryHeadTopK       = int64(16) // knowhere.cluster.queryHeadTopK
	defaultSegmentBudgetFactor = 5.0       // knowhere.cluster.querySegmentBudget
	defaultSegmentMinimalK     = int32(20) // knowhere.cluster.querySegmentMinimalK
)

// HeadSearcher probes the centroid HeadIndex with an optional EmptyClusterBitset
// (bit 1 = provably 0-row slot masked inside HNSW traversal).
type HeadSearcher interface {
	SearchMasked(ctx context.Context, vectors []byte, nq, topk int64, disableBitset []byte, numBits int) ([]int64, []float32, error)
}

// Binding is an immutable, synchronous Preparing->Up partition cluster view owned by a QueryView.
// On the Up query path it is read 100% lock-free in memory with zero object-storage I/O.
type Binding struct {
	Snapshot           *clusteringpb.ClusterStatsSnapshot
	Topology           *clusterutil.VectorTopology
	Head               HeadSearcher
	ViewMCCC           map[int64]map[int32]int64 // groupID -> clusterID -> total visible rows
	NonZeroClusters    int64                     // number of non-empty clusters across non-fallback groups
	SegmentMCCC        map[int64]map[int32]int64 // segmentID -> clusterID -> segment rows (2nd-level pruning)
	EmptyClusterBitset []byte                    // bit slot=1 iff ViewMCCC[gid][cid]==0 && !FallbackGroups[gid]
	FallbackGroups     map[int64]bool            // groups with corrupt/missing/unknown-cid MCLV (Fail-Open)

	once          sync.Once
	groups        map[int64]struct{}
	specialGroups map[int64]bool
}

func (b *Binding) initMeta() {
	b.once.Do(func() {
		if b == nil || clusterutil.ValidateSnapshot(b.Snapshot) != nil {
			return
		}
		if b.Snapshot.GetVector() == nil {
			return
		}
		b.groups = clusterutil.SnapshotGroupDomain(b.Snapshot)
		for _, gs := range b.Snapshot.GetGroups() {
			if gs != nil && gs.GetIsSpecialGroup() {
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
}

// BuildEmptyClusterBitset builds a Knowhere BitsetView mask of length ceil(K/8) where
// bit slot = 1 iff ViewMCCC[gid][cid] == 0 AND !FallbackGroups[gid].
// Any group present in the snapshot with 0 visible segments has 0 rows across all its slots,
// so all its slots receive bit = 1. Returns (nil, K) when all K slots are unmasked.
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

// CountSetBits counts masked bits in [0, numBits).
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
	enableRouting    bool
	searchOnGroupHit bool // knowhere.cluster.querySearchOnGroupHit (default true)
	queryHeadTopK    int64
	budgetFactor     float64 // c = knowhere.cluster.querySegmentBudget (default 5.0)
	segmentMinK      int32   // minimal_k = knowhere.cluster.querySegmentMinimalK (default 20)
}

func runtimeRoutingConfig() queryRoutingConfig {
	cfg := queryRoutingConfig{
		enableRouting:    true,
		searchOnGroupHit: true,
		queryHeadTopK:    defaultQueryHeadTopK,
		budgetFactor:     defaultSegmentBudgetFactor,
		segmentMinK:      defaultSegmentMinimalK,
	}
	if p := paramtable.GetIfInitialized(); p != nil {
		if p.KnowhereConfig.ClusterEnableRouting.GetValue() != "" {
			cfg.enableRouting = p.KnowhereConfig.ClusterEnableRouting.GetAsBool()
		}
		if p.KnowhereConfig.ClusterQuerySearchOnGroupHit.GetValue() != "" {
			cfg.searchOnGroupHit = p.KnowhereConfig.ClusterQuerySearchOnGroupHit.GetAsBool()
		}
		if k := p.KnowhereConfig.ClusterQueryHeadTopK.GetAsInt64(); k >= 1 && k <= maxHintEntries {
			cfg.queryHeadTopK = k
		}
		if c := p.KnowhereConfig.ClusterQuerySegmentBudget.GetAsFloat(); c > 0 && !math.IsNaN(c) && !math.IsInf(c, 0) {
			cfg.budgetFactor = c
		}
		if mk := p.KnowhereConfig.ClusterQuerySegmentMinimalK.GetAsInt(); mk > 0 {
			cfg.segmentMinK = int32(mk)
		}
	}
	return cfg
}

// IsClusterSupportedVectorIndexType reports whether indexType is a dense-float CPU ANN
// vector index eligible for Cluster Index Phase-1/Phase-2 routing and pruning.
// Exact brute-force indexes (FLAT, SVS_FLAT, GPU_*BRUTE_FORCE, GPU_FAISS_FLAT),
// unsupported GPU indexes (GPU_*), and non-dense-float indexes (BIN_*, SPARSE_*, MINHASH_LSH)
// are excluded per the Fail-Open fallback contract.
func IsClusterSupportedVectorIndexType(indexType string) bool {
	switch strings.ToUpper(strings.TrimSpace(indexType)) {
	case "HNSW", "HNSW_SQ", "HNSW_PQ", "HNSW_PRQ", "HNSW_RABITQ",
		"IVF_FLAT", "IVF_FLAT_CC", "IVF_SQ8", "IVF_SQ_CC", "IVF_PQ",
		"IVF_RABITQ", "IVF_RABITQ_FASTSCAN",
		"SCANN", "SCANN_DVR",
		"DISKANN", "AISAQ":
		return true
	default:
		return false
	}
}

func SupportsRequest(req *internalpb.SearchRequest) bool {
	_, ok := RequestProbeShape(req)
	return ok
}

// ProbeShape captures the request properties that determine how HeadIndex is probed.
// Local optimizer changes to this shape on QueryNode invalidate routed hints.
type ProbeShape struct {
	metric           string
	field, nq, topk  int64
	explicitProbe    int64
	hasExplicitProbe bool
	searchOnGroupHit bool
	defaultHeadTopK  int64
	budgetFactorBits uint64
	segmentMinK      int32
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
	var params map[string]any
	if raw := strings.TrimSpace(queryInfo.GetSearchParams()); raw != "" {
		if json.Unmarshal([]byte(raw), &params) != nil {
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
		metric:           metric,
		field:            req.GetFieldId(),
		nq:               req.GetNq(),
		topk:             effectiveTopK,
		searchOnGroupHit: cfg.searchOnGroupHit,
		defaultHeadTopK:  cfg.queryHeadTopK,
		budgetFactorBits: math.Float64bits(cfg.budgetFactor),
		segmentMinK:      cfg.segmentMinK,
	}
	if n, present := params["nprobe"]; present {
		value, ok := n.(float64)
		if !ok || value < 1 || value > maxHintEntries || math.Trunc(value) != value {
			return ProbeShape{}, false
		}
		shape.explicitProbe = int64(value)
		shape.hasExplicitProbe = true
	}
	return shape, true
}

func (s ProbeShape) headTopK() int64 {
	if s.hasExplicitProbe {
		return s.explicitProbe
	}
	if s.defaultHeadTopK > 0 {
		return s.defaultHeadTopK
	}
	return defaultQueryHeadTopK
}

// Route probes each scoped head in a batch with EmptyClusterBitset masking,
// preserves distance-first ordering of cluster_ids, and performs 2nd-level per-segment
// MCCC pruning. Failure falls back to ordinary search, never to a false empty result.
func Route(ctx context.Context, bindings []*Binding, req *internalpb.SearchRequest, visible []Segment) map[int64]*clusteringpb.VectorSegmentSearchHints {
	budget := maxHintEntries
	slots := maxHintSlots
	return routeWithSlotsAndBudget(ctx, bindings, req, visible, &budget, &slots)
}

func newUniformSegmentHints(ver, groupID, fieldID, rows int64, nq int, uniform *clusteringpb.VectorQueryClusterHint) *clusteringpb.VectorSegmentSearchHints {
	qs := make([]*clusteringpb.VectorQueryClusterHint, nq)
	for q := range qs {
		qs[q] = uniform
	}
	return &clusteringpb.VectorSegmentSearchHints{
		SnapshotVersion: ver,
		ClusterGroupId:  groupID,
		FieldId:         fieldID,
		NumRows:         rows,
		Queries:         qs,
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
	slots := maxHintSlots
	return routeWithSlotsAndBudget(ctx, bindings, req, visible, remainingBudget, &slots)
}

func routeWithSlotsAndBudget(
	ctx context.Context,
	bindings []*Binding,
	req *internalpb.SearchRequest,
	visible []Segment,
	remainingBudget *int,
	remainingSlots *int,
) map[int64]*clusteringpb.VectorSegmentSearchHints {
	if len(bindings) == 0 || len(visible) == 0 || remainingBudget == nil || *remainingBudget <= 0 ||
		remainingSlots == nil || *remainingSlots <= 0 {
		return nil
	}
	decoded, ok := decodeRouteRequest(req)
	if !ok {
		return nil
	}
	return routeDecodedWithSlotsAndBudget(ctx, decoded, bindings, visible, remainingBudget, remainingSlots)
}

func routeDecodedWithBudget(
	ctx context.Context,
	decoded *decodedRouteRequest,
	bindings []*Binding,
	visible []Segment,
	remainingBudget *int,
) map[int64]*clusteringpb.VectorSegmentSearchHints {
	slots := maxHintSlots
	return routeDecodedWithSlotsAndBudget(ctx, decoded, bindings, visible, remainingBudget, &slots)
}

// A probe can reach at most one group. With segment counts, each query
// can also emit at most one ID per local key after deduplication. Either
// bound can prove the batch fits. Neither bound can reject a batch.
func needsHintPreflight(segments []Segment, counts map[int64]map[int32]int64, active, topK, available int) bool {
	if active == 0 || topK == 0 {
		return false
	}
	perQuery := available / active
	maxFanout := perQuery / topK
	if len(segments) <= maxFanout {
		return false
	}
	if counts != nil {
		// Subtract from the allowance to avoid overflowing a sum or product.
		left := perQuery
		for _, seg := range segments {
			left -= min(topK, len(counts[seg.ID]))
			if left < 0 {
				break
			}
		}
		if left >= 0 {
			return false
		}
	}
	fanout := make(map[int64]int)
	for _, seg := range segments {
		fanout[seg.Group]++
		if fanout[seg.Group] > maxFanout {
			return true
		}
	}
	return false
}

// Hits are distinct and in distance order. Match the leading run without
// copying, stopping once all local keys have matched. A missing table entry
// contributes no hits. Only a gap requires scratch for the intersection.
func filterSegmentHits(hits []int32, local map[int32]int64, scratch *[]int32) []int32 {
	maxMatches := min(len(hits), len(local))
	i := 0
	for i < maxMatches && local[hits[i]] > 0 {
		i++
	}
	if i == maxMatches {
		return hits[:i]
	}
	ids := slices.Grow((*scratch)[:0], maxMatches)
	ids = append(ids, hits[:i]...)
	for _, cid := range hits[i+1:] {
		if local[cid] > 0 {
			ids = append(ids, cid)
			if len(ids) == maxMatches {
				break
			}
		}
	}
	*scratch = ids
	return ids
}

func routeDecodedWithSlotsAndBudget(
	ctx context.Context,
	decoded *decodedRouteRequest,
	bindings []*Binding,
	visible []Segment,
	remainingBudget *int,
	remainingSlots *int,
) map[int64]*clusteringpb.VectorSegmentSearchHints {
	if decoded == nil || len(bindings) == 0 || len(visible) == 0 ||
		remainingBudget == nil || *remainingBudget <= 0 ||
		remainingSlots == nil || *remainingSlots <= 0 {
		return nil
	}
	req := decoded.req
	shape := decoded.shape
	ph := decoded.ph
	queryBytes := decoded.queryBytes

	result := make(map[int64]*clusteringpb.VectorSegmentSearchHints)
	entries := 0
	limit := *remainingBudget
	budgetFactor := math.Float64frombits(shape.budgetFactorBits)
	budgetK := max(int64(1), int64(math.Ceil(budgetFactor*float64(shape.topk))))
	minimalK := shape.segmentMinK
	nq := int(req.GetNq())

	prunedEmptyHint := &clusteringpb.VectorQueryClusterHint{
		Mode: clusteringpb.VectorQueryClusterHint_HINT_MODE_PRUNED_EMPTY,
	}
	unconstrainedFallbackHint := &clusteringpb.VectorQueryClusterHint{
		Mode: clusteringpb.VectorQueryClusterHint_HINT_MODE_UNCONSTRAINED_FALLBACK,
	}
	minimalScopeFallbackHint := &clusteringpb.VectorQueryClusterHint{
		Mode:     clusteringpb.VectorQueryClusterHint_HINT_MODE_UNCONSTRAINED_FALLBACK,
		MinimalK: max(int32(1), minimalK),
	}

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

		// Filter visible clustered segments belonging to this partition scope.
		scopeSegs := make([]Segment, 0, len(visible))
		for _, seg := range visible {
			if seg.Partition == stats.GetScope().GetPartitionId() && seg.Group > 0 && seg.Rows > 0 {
				scopeSegs = append(scopeSegs, seg)
			}
		}
		if len(scopeSegs) == 0 {
			continue
		}

		// Check the product before multiplying. Only charge scopes that allocate hints.
		if int64(nq) > int64(*remainingSlots)/int64(len(scopeSegs)) {
			return nil
		}
		scopeSlots := nq * len(scopeSegs)

		// 1. Fast-path: partition has 0 non-zero normal clusters and 0 fallback groups.
		if binding.ViewMCCC != nil && binding.NonZeroClusters == 0 && len(binding.FallbackGroups) == 0 {
			*remainingSlots -= scopeSlots
			for _, seg := range scopeSegs {
				uniform := prunedEmptyHint
				if _, known := groups[seg.Group]; !known {
					uniform = unconstrainedFallbackHint
				}
				result[seg.ID] = newUniformSegmentHints(stats.GetVersion(), seg.Group, req.GetFieldId(), seg.Rows, nq, uniform)
			}
			continue
		}

		unmaskedSlots := k - CountSetBits(binding.EmptyClusterBitset, k)
		hasNormalProbeTarget := false
		hasSpecialSeg := false
		for _, seg := range scopeSegs {
			if specialGroups[seg.Group] {
				hasSpecialSeg = true
				continue
			}
			if _, known := groups[seg.Group]; known && !binding.FallbackGroups[seg.Group] {
				hasNormalProbeTarget = true
			}
		}

		// If HeadIndex is missing and there are no pure-NULL special segments to prune, fail open cleanly.
		if binding.Head == nil && !hasSpecialSeg {
			continue
		}

		if hasNormalProbeTarget && unmaskedSlots > 0 && binding.Head != nil {
			headTopK := min(shape.headTopK(), int64(unmaskedSlots))
			// Guard Head.SearchMasked result buffer allocation (nq * headTopK)
			// against remaining maxHintEntries budget BEFORE allocating scopeHints.
			if req.GetNq() > int64(limit-entries)/max(int64(1), headTopK) {
				return nil
			}
		}

		// Slots bound allocations, even when the probe fails or the expanded
		// IDs overflow. Only emitted IDs consume the separate entry budget.
		*remainingSlots -= scopeSlots
		scopeHints := make(map[int64]*clusteringpb.VectorSegmentSearchHints, len(scopeSegs))
		for _, seg := range scopeSegs {
			uniform := unconstrainedFallbackHint
			if specialGroups[seg.Group] {
				// Pure-NULL is_special_group segments unconditionally receive HINT_MODE_PRUNED_EMPTY!
				uniform = prunedEmptyHint
			} else if unmaskedSlots <= 0 && binding.ViewMCCC != nil {
				if _, known := groups[seg.Group]; known && !binding.FallbackGroups[seg.Group] {
					uniform = prunedEmptyHint
				}
			}
			scopeHints[seg.ID] = newUniformSegmentHints(stats.GetVersion(), seg.Group, req.GetFieldId(), seg.Rows, nq, uniform)
		}

		if !hasNormalProbeTarget || unmaskedSlots <= 0 || binding.Head == nil {
			for id, h := range scopeHints {
				result[id] = h
			}
			continue
		}

		headTopK := min(shape.headTopK(), int64(unmaskedSlots))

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
			// HeadIndex search error: fail open for normal segments, still keep special-group PRUNED_EMPTY if present.
			if hasSpecialSeg {
				for id, h := range scopeHints {
					result[id] = h
				}
			}
			continue
		}

		type groupClusterKey struct {
			gid int64
			cid int32
		}

		// maxHintEntries counts ONLY actual cluster_ids elements inside HINT_MODE_CLUSTER_LIST;
		// zero-element HINT_MODE_PRUNED_EMPTY and HINT_MODE_UNCONSTRAINED_FALLBACK consume 0 entries.
		scopeEntries := 0
		preflight := needsHintPreflight(scopeSegs, binding.SegmentMCCC, len(validOrigIndices), int(headTopK), limit-entries)
		// One bit per reserved slot, independent of the number of probes.
		var borrowed []uint64
		if preflight {
			borrowed = make([]uint64, (scopeSlots+63)/64)
		}
		seenKeys := make(map[groupClusterKey]struct{}, min(int(headTopK), len(probedOffsets)))
		probedByGroup := make(map[int64][]int32)
		var touched []int64
		var filtered []int32
		routedAnyQuery := len(validOrigIndices) == 0 && hasSpecialSeg

		for origQ := 0; origQ < nq; origQ++ {
			localIdx := localIdxByOrigQ[origQ]
			if localIdx < 0 {
				// Invalid query vector (NaN/Inf/COSINE zero): normal segments stay UNCONSTRAINED_FALLBACK,
				// pure-NULL special segments stay PRUNED_EMPTY.
				continue
			}

			// Only this binding owns scratch. Preflight rows may still refer
			// to the previous query's slices until the entire scope fits.
			clear(seenKeys)
			for _, gid := range touched {
				if preflight {
					delete(probedByGroup, gid)
				} else {
					probedByGroup[gid] = probedByGroup[gid][:0]
				}
			}
			touched = touched[:0]
			var totalMCCC int64
			hitFallbackGroup := false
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
					hitFallbackGroup = true
					continue
				}
				if binding.ViewMCCC != nil {
					cnt := binding.ViewMCCC[gid][cid]
					if cnt <= 0 {
						continue
					}
					totalMCCC += cnt
				}
				// Preserve the distance order returned by SearchMasked.
				hits := probedByGroup[gid]
				if len(hits) == 0 {
					touched = append(touched, gid)
				}
				probedByGroup[gid] = append(hits, cid)
			}

			// Out-of-bounds offset or 0 valid hits on a non-empty view -> Fail-Open to UNCONSTRAINED_FALLBACK.
			if rowInvalid || len(seenKeys) == 0 {
				continue
			}
			routedAnyQuery = true

			var effTotal, effBudget int64
			var effMinK int32
			if !hitFallbackGroup && totalMCCC > 0 {
				effTotal = totalMCCC
				effBudget = budgetK
				effMinK = minimalK
			}

			// 3. Per-segment 2nd-level MCCC pruning while preserving distance-first cluster_ids order.
			for segIdx, seg := range scopeSegs {
				gid := seg.Group
				if specialGroups[gid] {
					scopeHints[seg.ID].Queries[origQ] = prunedEmptyHint
					continue
				}
				if binding.FallbackGroups[gid] {
					scopeHints[seg.ID].Queries[origQ] = unconstrainedFallbackHint
					continue
				}
				if _, known := groups[gid]; !known {
					scopeHints[seg.ID].Queries[origQ] = unconstrainedFallbackHint
					continue
				}

				groupHits := probedByGroup[gid]
				if len(groupHits) == 0 {
					// Group not hit by Head Top-K -> unconditionally PRUNED_EMPTY regardless
					// of SegmentMCCC or vector index presence.
					scopeHints[seg.ID].Queries[origQ] = prunedEmptyHint
					continue
				}

				segHitCIDs := groupHits
				if binding.SegmentMCCC != nil {
					segHitCIDs = filterSegmentHits(groupHits, binding.SegmentMCCC[seg.ID], &filtered)
				}
				if charge := len(segHitCIDs); charge > 0 {
					if charge > limit-entries-scopeEntries {
						return nil
					}
					scopeEntries += charge
					// Filtering only removes IDs. Full matches can borrow the
					// immutable group row instead of replicating it on overflow.
					if preflight && charge == len(groupHits) {
						slot := segIdx*nq + origQ
						borrowed[slot/64] |= uint64(1) << (slot % 64)
					} else {
						segHitCIDs = slices.Clone(segHitCIDs)
					}
					scopeHints[seg.ID].Queries[origQ] = &clusteringpb.VectorQueryClusterHint{
						Mode:       clusteringpb.VectorQueryClusterHint_HINT_MODE_CLUSTER_LIST,
						ClusterIds: segHitCIDs,
						TotalMccc:  effTotal,
						BudgetK:    effBudget,
						MinimalK:   effMinK,
					}
				} else if shape.searchOnGroupHit {
					// Group IS hit, but this segment has 0 local hit centroids (or missing SegmentMCCC):
					// search at minimal scope (UNCONSTRAINED_FALLBACK carrying MinimalK) so Knowhere
					// ClusterLayout never fast-exits on empty entry_points while recall across same-group
					// fragments is preserved.
					scopeHints[seg.ID].Queries[origQ] = minimalScopeFallbackHint
				} else {
					scopeHints[seg.ID].Queries[origQ] = prunedEmptyHint
				}
			}
		}

		// Only full matches need copying. Visit set bits, not every slot.
		for word, mask := range borrowed {
			for ; mask != 0; mask &= mask - 1 {
				slot := word*64 + bits.TrailingZeros64(mask)
				hint := scopeHints[scopeSegs[slot/nq].ID].Queries[slot%nq]
				hint.ClusterIds = slices.Clone(hint.ClusterIds)
			}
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
