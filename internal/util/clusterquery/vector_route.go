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
	"github.com/milvus-io/milvus/internal/util/searchutil/optimizers"
	"github.com/milvus-io/milvus/pkg/v3/extension"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const (
	maxHintEntries                 = 4 << 20
	maxSamplePredicateBytes        = 64 << 10
	DefaultScalarFallbackPassRatio = 0.01
)

// HeadSearcher probes the centroid HeadIndex with an optional EmptyClusterBitset
// (bit 1 = provably 0-row slot masked inside HNSW traversal).
type HeadSearcher interface {
	SearchMasked(ctx context.Context, vectors []byte, nq, topk int64, disableBitset []byte, numBits int) ([]int64, []float32, error)
}

// Binding is an immutable, synchronous Preparing->Up partition cluster view owned by a QueryView.
// Routing reads pinned data in memory. The optional estimator synchronizes access to its segment and cache.
type Binding struct {
	// EstimatePassRatio evaluates a serialized predicate against this scope's
	// pinned scalar sample. A missing or unavailable estimate leaves k unchanged.
	EstimatePassRatio  func(context.Context, string) (float64, bool)
	Snapshot           *clusteringpb.ClusterStatsSnapshot
	Topology           *clusterutil.VectorTopology
	Head               HeadSearcher
	ViewMCCC           map[int64]map[int32]int64 // groupID -> clusterID -> total visible rows
	NonZeroClusters    int64                     // number of non-empty clusters across non-fallback groups
	TotalVisibleRows   int64                     // precomputed visible rows across the partition scope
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

func (b *Binding) effectiveTotalRows(scopeSegs []Segment) int64 {
	if b != nil && b.TotalVisibleRows > 0 {
		return b.TotalVisibleRows
	}
	var sum int64
	if b != nil && b.ViewMCCC != nil {
		for gid, counts := range b.ViewMCCC {
			if b.FallbackGroups[gid] {
				continue
			}
			for _, cnt := range counts {
				if cnt > 0 {
					sum += cnt
				}
			}
		}
	}
	if sum > 0 {
		return sum
	}
	for _, seg := range scopeSegs {
		if seg.Rows > 0 {
			sum += seg.Rows
		}
	}
	return sum
}

// Segment describes one visible clustered L2 segment in a QueryView.
type Segment struct {
	ID, Partition, Group, Rows int64
	IndexType                  string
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
	enableRouting           bool
	policy                  headPolicy
	scalarFallbackPassRatio float64
}

func runtimeRoutingConfig() queryRoutingConfig {
	cfg := queryRoutingConfig{
		enableRouting:           true,
		scalarFallbackPassRatio: DefaultScalarFallbackPassRatio,
	}
	if p := paramtable.GetIfInitialized(); p != nil {
		dc := &p.DataCoordCfg
		if dc.ClusterIndexVectorEnableRouting.GetValue() != "" {
			cfg.enableRouting = dc.ClusterIndexVectorEnableRouting.GetAsBool()
		}
		cfg.policy = loadHeadPolicy(dc.ClusterIndexVectorHeadTopK.GetValue())
		if dc.ClusterIndexVectorScalarFallbackPassRatio.GetValue() != "" {
			v := dc.ClusterIndexVectorScalarFallbackPassRatio.GetAsFloat()
			if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
				v = DefaultScalarFallbackPassRatio
			} else if v > 1 {
				v = 1
			}
			cfg.scalarFallbackPassRatio = v
		}
	}
	return cfg
}

func activeRouteHook() extension.ClusterRouteHook {
	if p := paramtable.GetIfInitialized(); p == nil || !p.AutoIndexConfig.Enable.GetAsBool() {
		return nil
	}
	return optimizers.ActiveClusterRouteHook()
}

func SupportsRequest(req *internalpb.SearchRequest) bool {
	_, ok := RequestProbeShape(req)
	return ok
}

// ProbeShape captures the comparable request properties that determine how HeadIndex is probed
// and how per-segment topk is allocated. Local optimizer changes to this shape on QueryNode invalidate routed hints.
type ProbeShape struct {
	metric                  string
	field, nq, topk         int64
	policy                  headPolicy
	scalarFallbackPassRatio float64
	predicate               string
	useRouteHook            bool
	rawSearchParams         string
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

	useHook := activeRouteHook() != nil
	shape := ProbeShape{
		metric:                  metric,
		field:                   req.GetFieldId(),
		nq:                      req.GetNq(),
		topk:                    effectiveTopK,
		policy:                  cfg.policy,
		scalarFallbackPassRatio: cfg.scalarFallbackPassRatio,
		useRouteHook:            useHook,
	}
	if useHook {
		// Pass raw search_params through untouched to the active route hook and
		// ignore built-in head_topk request overrides.
		shape.rawSearchParams = rawSearchParams
		shape.policy.fixed = 0
	} else if raw, present := params["head_topk"]; present {
		htk, ok := parseParamPositiveInt64(raw)
		if !ok {
			return ProbeShape{}, false
		}
		shape.policy.fixed = htk
	}
	if shape.policy.fixed == 0 || shape.scalarFallbackPassRatio > 0 {
		if pred := plan.GetVectorAnns().GetPredicates(); pred != nil && pred.GetAlwaysTrueExpr() == nil && proto.Size(pred) <= maxSamplePredicateBytes {
			if raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(pred); err == nil {
				shape.predicate = string(raw)
			}
		}
	}
	return shape, true
}

// planHead runs before SearchMasked, when the filter sample and unmasked
// centroid count are known. The segment planner receives the actual count
// even if the head hook was absent, failed, or exceeded the scope size.
func (s ProbeShape) planHead(ctx context.Context, hook extension.ClusterRouteHook, collectionID int64,
	active int, rows int64, passRatio float64,
) (int64, map[string]any) {
	if hook == nil {
		return s.probeCount(active, rows, passRatio), nil
	}
	params := map[string]any{
		extension.ClusterRouteCollectionIDKey:    collectionID,
		extension.ClusterRouteMetricTypeKey:      s.metric,
		extension.ClusterRouteSearchParamsKey:    s.rawSearchParams,
		extension.ClusterRouteGlobalTopKKey:      s.topk,
		extension.ClusterRouteNQKey:              s.nq,
		extension.ClusterRouteTotalRowsKey:       rows,
		extension.ClusterRouteActiveCentroidsKey: int64(active),
		extension.ClusterRoutePassRatioKey:       passRatio,
	}
	var count int64
	if planner, ok := hook.(extension.ClusterHeadHook); ok {
		requested, err := planner.PlanClusterHeadTopK(params)
		if err == nil && requested > 0 {
			count = min(requested, int64(active))
		} else {
			mlog.RatedWarn(ctx, 1, "Invalid cluster head budget, using built-in policy", mlog.Int64("requested", requested), mlog.Err(err))
		}
	}
	if count == 0 {
		count = s.probeCount(active, rows, passRatio)
	}
	params[extension.ClusterRouteHeadTopKKey] = count
	return count, params
}

func clampGlobalTopKInt32(topK int64) int32 {
	if topK <= 0 {
		return 0
	}
	if topK > math.MaxInt32 {
		return math.MaxInt32
	}
	return int32(topK)
}

// Route probes each scoped head in a batch with EmptyClusterBitset masking,
// preserves distance-first ordering of cluster_ids, performs deterministic non-zero
// SegmentMCCC pruning by default (or delegates policy pruning and per-query
// per-segment topK / search_budget allocation to ClusterRouteHook when active),
// and emits Sparse Active-Query CSR VectorSegmentSearchHints.
// Failure falls back to ordinary search, never to a false empty result.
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
	globalTopK32 := clampGlobalTopKInt32(shape.topk)

	var routeHook extension.ClusterRouteHook
	if shape.useRouteHook {
		routeHook = activeRouteHook()
	}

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
		var routeParams map[string]any
		var headTopK int64
		if canProbe {
			passRatio := 1.0
			hasPassRatioEstimate := false
			if shape.predicate != "" && binding.EstimatePassRatio != nil {
				if ratio, ok := binding.EstimatePassRatio(ctx, shape.predicate); ok && ratio > 0 && ratio <= 1 {
					passRatio = ratio
					hasPassRatioEstimate = true
				}
			}
			if hasPassRatioEstimate && shape.scalarFallbackPassRatio > 0 && passRatio < shape.scalarFallbackPassRatio {
				mlog.RatedInfo(ctx, 1, "cluster filter pass ratio below fallback threshold, skipping head probe and pruning",
					mlog.FieldCollectionID(req.GetCollectionID()),
					mlog.Int64("partitionID", stats.GetScope().GetPartitionId()),
					mlog.Int64("snapshotVersion", stats.GetVersion()),
					mlog.Float64("passRatio", passRatio),
					mlog.Float64("fallbackThreshold", shape.scalarFallbackPassRatio))
				continue
			}
			headTopK, routeParams = shape.planHead(ctx, routeHook, req.GetCollectionID(), unmaskedSlots, binding.effectiveTotalRows(scopeSegs), passRatio)
			if passRatio < 1 {
				mlog.RatedInfo(ctx, 1, "cluster filter adjusted head probes", mlog.FieldCollectionID(req.GetCollectionID()),
					mlog.Int64("partitionID", stats.GetScope().GetPartitionId()), mlog.Int64("snapshotVersion", stats.GetVersion()),
					mlog.Int64("topK", shape.topk), mlog.Float64("passRatio", passRatio), mlog.Int64("headTopK", headTopK))
			}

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
			// Normal routable segments start empty (every query implicitly PRUNED_EMPTY in O(1)).
			scopeHints[seg.ID] = newPrunedEmptySegmentHints(stats.GetVersion(), seg.Group, req.GetFieldId(), seg.Rows, nq)
		}

		type groupClusterKey struct {
			gid int64
			cid int32
		}

		scopeEntries := 0
		budgetExceeded := false
		routedAnyQuery := len(validOrigIndices) == 0 && hasSpecialSeg
		emitHookBudgets := routeHook != nil

		recordFallbackOnNormals := func(q int) {
			uq := uint32(q)
			for _, seg := range normalSegs {
				h := scopeHints[seg.ID]
				h.QueryIndices = append(h.QueryIndices, uq)
				h.ClusterCounts = append(h.ClusterCounts, 0)
				if emitHookBudgets {
					h.Topks = append(h.Topks, 0)
					h.SearchBudgets = append(h.SearchBudgets, 0)
				}
			}
		}

		recordHit := func(id int64, q int, cids []int32, topK int32, searchBudget int32) bool {
			scopeEntries += len(cids)
			if entries+scopeEntries > limit {
				return false
			}
			h := scopeHints[id]
			h.QueryIndices = append(h.QueryIndices, uint32(q))
			h.ClusterCounts = append(h.ClusterCounts, uint32(len(cids)))
			h.ClusterIds = append(h.ClusterIds, cids...)
			if emitHookBudgets {
				h.Topks = append(h.Topks, topK)
				h.SearchBudgets = append(h.SearchBudgets, searchBudget)
			}
			return true
		}

		for origQ := 0; origQ < nq; origQ++ {
			localIdx := localIdxByOrigQ[origQ]
			if localIdx < 0 {
				recordFallbackOnNormals(origQ)
				continue
			}

			var probedGroupOrder []int64
			probedByGroup := make(map[int64][]int32)
			var probedList []extension.ClusterProbedCentroid
			if routeHook != nil {
				probedList = make([]extension.ClusterProbedCentroid, 0, int(headTopK))
			}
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
				if routeHook != nil {
					probedList = append(probedList, extension.ClusterProbedCentroid{
						GroupID:   gid,
						ClusterID: cid,
						Distance:  dist,
					})
				}
			}

			if rowInvalid || len(seenKeys) == 0 {
				recordFallbackOnNormals(origQ)
				continue
			}
			routedAnyQuery = true

			var hookCands []extension.ClusterSegmentMCCC
			var defaultHitCIDs map[int64][]int32
			if routeHook != nil {
				defaultHitCIDs = make(map[int64][]int32)
			}

			for _, gid := range probedGroupOrder {
				groupHits := probedByGroup[gid]
				for _, seg := range normalSegsByGroup[gid] {
					// Without a segment histogram only group-level pruning is safe.
					if binding.SegmentMCCC == nil {
						if !recordHit(seg.ID, origQ, groupHits, globalTopK32, 0) {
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
						if emitHookBudgets {
							h.Topks = append(h.Topks, 0)
							h.SearchBudgets = append(h.SearchBudgets, 0)
						}
						continue
					}
					var matches []int32
					for _, cid := range groupHits {
						if segCounts[cid] > 0 {
							matches = append(matches, cid)
						}
					}
					if len(matches) == 0 {
						continue
					}
					if routeHook == nil {
						if !recordHit(seg.ID, origQ, matches, 0, 0) {
							budgetExceeded = true
							break
						}
						continue
					}
					hookCands = append(hookCands, extension.ClusterSegmentMCCC{
						SegmentID:  seg.ID,
						GroupID:    gid,
						NumRows:    seg.Rows,
						IndexType:  seg.IndexType,
						CountsByID: segCounts,
					})
					defaultHitCIDs[seg.ID] = matches
				}
				if budgetExceeded {
					break
				}
			}
			if budgetExceeded {
				break
			}
			if len(hookCands) == 0 {
				continue
			}

			decisions, err := routeHook.PlanClusterSegments(routeParams, probedList, hookCands)
			var accepted map[int64]extension.ClusterRoutedSegmentDecision
			if err == nil {
				accepted = validateSegmentDecisions(decisions, defaultHitCIDs, globalTopK32)
			}
			for _, cand := range hookCands {
				id := cand.SegmentID
				decision, keep := accepted[id]
				if len(accepted) == 0 {
					// An error or all-invalid output cannot prune the entire query.
					decision.ClusterIDs = defaultHitCIDs[id]
					decision.SegmentTopK = globalTopK32
					decision.SearchBudget = 0
				} else if !keep {
					continue
				}
				if !recordHit(id, origQ, decision.ClusterIDs, decision.SegmentTopK, decision.SearchBudget) {
					budgetExceeded = true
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

// validateSegmentDecisions confines a plugin to the non-zero candidates of
// this query. An empty result requests deterministic fallback for the row.
func validateSegmentDecisions(
	decisions []extension.ClusterRoutedSegmentDecision,
	matches map[int64][]int32,
	globalTopK int32,
) map[int64]extension.ClusterRoutedSegmentDecision {
	accepted := make(map[int64]extension.ClusterRoutedSegmentDecision, min(len(decisions), len(matches)))
	for _, d := range decisions {
		cids := matches[d.SegmentID]
		if len(cids) == 0 || d.SegmentTopK <= 0 || d.SearchBudget < 0 {
			continue
		}
		if len(d.ClusterIDs) > 0 {
			// Intersect in HeadIndex order, ignoring duplicates and unknown IDs.
			selected := make(map[int32]struct{}, len(d.ClusterIDs))
			for _, id := range d.ClusterIDs {
				selected[id] = struct{}{}
			}
			var subset []int32
			for _, id := range cids {
				if _, ok := selected[id]; ok {
					subset = append(subset, id)
				}
			}
			if len(subset) > 0 {
				cids = subset
			}
		}
		d.ClusterIDs = cids
		d.SegmentTopK = min(globalTopK, d.SegmentTopK)
		accepted[d.SegmentID] = d
	}
	return accepted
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
