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
	"context"
	"encoding/binary"
	"encoding/json"
	"math"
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
	maxHintEntries           = 1 << 20
	defaultClusterProbeRatio = 0.10
	minDefaultClusterProbes  = 8
)

type HeadSearcher interface {
	Search(context.Context, []byte, int64, int64) ([]int64, []float32, error)
}

// Binding is immutable and owned by a pinned view. Snapshot contains no segment
// membership; that is supplied separately by the same view's visible segments.
type Binding struct {
	Snapshot *clusteringpb.ClusterStatsSnapshot
	Head     HeadSearcher
	once     sync.Once
	groups   map[int64]struct{}
}

// Validation and the membership of the stable group domain are properties of R.
func (b *Binding) groupDomain() map[int64]struct{} {
	b.once.Do(func() {
		if clusterutil.ValidateSnapshot(b.Snapshot) != nil {
			return
		}
		b.groups = make(map[int64]struct{})
		for _, group := range b.Snapshot.GetClusterGroupIds() {
			b.groups[group] = struct{}{}
		}
	})
	return b.groups
}

type Segment struct {
	ID, Partition, Group, Rows int64
}

func runtimeRoutingConfig() (enablePrune bool, probeRatio float64) {
	enablePrune = true
	probeRatio = defaultClusterProbeRatio
	if p := paramtable.GetIfInitialized(); p != nil {
		if p.KnowhereConfig.ClusterEnableRouting.GetValue() != "" {
			enablePrune = p.KnowhereConfig.ClusterEnableRouting.GetAsBool()
		}
		if r := p.KnowhereConfig.ClusterProbeRatio.GetAsFloat(); r > 0 && r <= 1 && !math.IsNaN(r) {
			probeRatio = r
		}
	}
	return enablePrune, probeRatio
}

// SupportsRequest must also be checked after search-parameter optimization:
// hooks/defaults can change the execution mode after the head was probed.
func SupportsRequest(req *internalpb.SearchRequest) bool {
	_, ok := RequestProbeShape(req)
	return ok
}

// ProbeShape captures the request properties that determine which global keys
// are probed. Local optimizer changes to this shape invalidate routed hints.
type ProbeShape struct {
	metric           string
	field, nq, topk  int64
	explicitProbe    int64
	hasExplicitProbe bool
	probeRatioBits   uint64
}

func RequestProbeShape(req *internalpb.SearchRequest) (ProbeShape, bool) {
	enablePrune, probeRatio := runtimeRoutingConfig()
	if !enablePrune {
		return ProbeShape{}, false
	}
	if req == nil || req.GetNq() <= 0 || req.GetIsIterator() || req.GetIsAdvanced() {
		return ProbeShape{}, false
	}
	var plan planpb.PlanNode
	if proto.Unmarshal(req.GetSerializedExprPlan(), &plan) != nil || plan.GetVectorAnns() == nil || plan.GetVectorAnns().GetFieldId() != req.GetFieldId() {
		return ProbeShape{}, false
	}
	// Filtered searches can select arbitrary sparse subsets whose top-K rows live
	// outside the nearest pure-vector centroids; fall back to ordinary search.
	if plan.GetPredicates() != nil || plan.GetVectorAnns().GetPredicates() != nil {
		return ProbeShape{}, false
	}
	queryInfo := plan.GetVectorAnns().GetQueryInfo()
	if queryInfo == nil || queryInfo.GetGroupByFieldId() > 0 || len(queryInfo.GetGroupByFieldIds()) > 0 || queryInfo.GetSearchIteratorV2Info() != nil || queryInfo.GetHints() != "" {
		return ProbeShape{}, false
	}
	effectiveTopK := max(req.GetTopk(), queryInfo.GetTopk())
	if req.GetTopk() <= 0 || effectiveTopK <= 0 {
		return ProbeShape{}, false
	}
	metric := strings.ToUpper(queryInfo.GetMetricType())
	if metric == "" || (req.GetMetricType() != "" && strings.ToUpper(req.GetMetricType()) != metric) {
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
	// PlanProto accepts iterative filtering through both QueryInfo.Hints and
	// the JSON search params. Neither path supports cluster query compaction.
	if _, ok := params["hints"]; ok {
		return ProbeShape{}, false
	}
	if idxType, ok := params["index_type"].(string); ok && strings.EqualFold(strings.TrimSpace(idxType), "FLAT") {
		return ProbeShape{}, false
	}
	shape := ProbeShape{
		metric:         metric,
		field:          req.GetFieldId(),
		nq:             req.GetNq(),
		topk:           effectiveTopK,
		probeRatioBits: math.Float64bits(probeRatio),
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

func (s ProbeShape) probeCount(clusterCount int) int64 {
	if s.hasExplicitProbe {
		return s.explicitProbe
	}
	ratio := math.Float64frombits(s.probeRatioBits)
	ratioProbes := int64(math.Ceil(ratio * float64(clusterCount)))
	floor := max(int64(1), ratioProbes)
	if clusterCount > minDefaultClusterProbes {
		floor = max(floor, int64(minDefaultClusterProbes))
	}
	return max(s.topk, floor)
}

// Route probes each scoped head in a batch. Failure falls back to ordinary
// search for that scope/query, never to a false empty candidate set.
func Route(ctx context.Context, bindings []*Binding, req *internalpb.SearchRequest, visible []Segment) map[int64]*clusteringpb.SegmentSearchHints {
	budget := maxHintEntries
	return routeWithBudget(ctx, bindings, req, visible, &budget)
}

func routeWithBudget(ctx context.Context, bindings []*Binding, req *internalpb.SearchRequest, visible []Segment, remainingBudget *int) map[int64]*clusteringpb.SegmentSearchHints {
	if len(bindings) == 0 || len(visible) == 0 || remainingBudget == nil || *remainingBudget <= 0 {
		return nil
	}
	shape, ok := RequestProbeShape(req)
	if !ok {
		return nil
	}
	var placeholders commonpb.PlaceholderGroup
	if proto.Unmarshal(req.GetPlaceholderGroup(), &placeholders) != nil || len(placeholders.GetPlaceholders()) != 1 {
		return nil
	}
	ph := placeholders.GetPlaceholders()[0]
	if int64(len(ph.GetValues())) != req.GetNq() {
		return nil
	}
	queryBytes := len(ph.GetValues()[0])
	if queryBytes == 0 || req.GetNq() > int64(math.MaxInt/queryBytes) {
		return nil
	}
	var tensor []byte
	var queryPositions []int
	result := make(map[int64]*clusteringpb.SegmentSearchHints)
	entries := 0
	limit := *remainingBudget
	for _, binding := range bindings {
		if binding == nil || binding.Head == nil {
			continue
		}
		stats := binding.Snapshot
		k := len(stats.GetClusterIds())
		probeK := shape.probeCount(k)
		// Probing every key cannot prune this scope, and oversized probe batches fall back safely.
		if probeK <= 0 || probeK >= int64(k) || req.GetNq() > int64(limit)/probeK {
			continue
		}
		groups := binding.groupDomain()
		if len(groups) == 0 || stats.GetScope().GetCollectionId() != req.GetCollectionID() || stats.GetScope().GetFieldId() != req.GetFieldId() || stats.GetMetricType() != shape.metric {
			continue
		}
		width, kind := vectorLayout(stats.GetDataType())
		if width == 0 || ph.GetType() != kind || stats.GetDim() > math.MaxInt/int64(width) || int64(queryBytes) != stats.GetDim()*int64(width) {
			continue
		}
		candidates := make(map[int64]*clusteringpb.SegmentSearchHints)
		byGroup := make(map[int64][]int64)
		groupRows := make(map[int64]int64)
		var totalClusteredRows int64
		for _, segment := range visible {
			if segment.Partition != stats.GetScope().GetPartitionId() || segment.Rows <= 0 {
				continue
			}
			if _, exists := groups[segment.Group]; !exists {
				continue
			}
			if req.GetNq() > int64(limit-entries) {
				return nil
			}
			entries += int(req.GetNq())
			candidates[segment.ID] = &clusteringpb.SegmentSearchHints{SnapshotVersion: stats.GetVersion(), ClusterGroupId: segment.Group, FieldId: req.GetFieldId(), NumRows: segment.Rows, Queries: make([]*clusteringpb.QueryClusterHint, req.GetNq())}
			byGroup[segment.Group] = append(byGroup[segment.Group], segment.ID)
			groupRows[segment.Group] += segment.Rows
			totalClusteredRows += segment.Rows
		}
		if len(candidates) == 0 {
			continue
		}
		if tensor == nil {
			tensor = make([]byte, 0, int(req.GetNq())*queryBytes)
			for q, vector := range ph.GetValues() {
				if len(vector) != queryBytes {
					return nil
				}
				// A nonfinite vector or zero COSINE vector has no valid head probe.
				// The other query rows can still use this scope's index.
				if finiteQuery(vector, stats.GetDataType(), shape.metric == "COSINE") {
					queryPositions = append(queryPositions, q)
					tensor = append(tensor, vector...)
				}
			}
			if len(queryPositions) == 0 {
				return nil
			}
		}
		active := int64(len(queryPositions))
		labels, distances, err := binding.Head.Search(ctx, tensor, active, probeK)
		if err != nil || len(labels) != int(active*probeK) || len(distances) != len(labels) {
			continue
		}
		hasCandidates := false
		for i, q := range queryPositions {
			selected := make([]int64, 0, probeK)
			seen := make(map[int64]struct{}, probeK)
			valid := true
			for j := int64(i) * probeK; j < int64(i+1)*probeK; j++ {
				offset, distance := labels[j], distances[j]
				if offset == -1 {
					continue
				}
				if offset < 0 || offset >= int64(k) || math.IsNaN(float64(distance)) || math.IsInf(float64(distance), 0) {
					valid = false
					break
				}
				if _, exists := seen[offset]; !exists {
					seen[offset] = struct{}{}
					selected = append(selected, offset)
				}
			}
			if !valid || len(selected) == 0 {
				continue
			}
			if !shape.hasExplicitProbe {
				matchedGroups := make(map[int64]struct{}, len(selected))
				var matchedRows int64
				for _, offset := range selected {
					gid := stats.GetClusterGroupIds()[offset]
					if _, counted := matchedGroups[gid]; !counted {
						matchedGroups[gid] = struct{}{}
						matchedRows += groupRows[gid]
					}
				}
				if matchedRows < shape.topk && totalClusteredRows > matchedRows {
					continue
				}
			}
			hasCandidates = true
			for _, candidate := range candidates {
				candidate.Queries[q] = &clusteringpb.QueryClusterHint{Present: true}
			}
			for _, offset := range selected {
				for _, id := range byGroup[stats.GetClusterGroupIds()[offset]] {
					entries++
					if entries > limit {
						return nil
					}
					candidates[id].Queries[q].ClusterIds = append(candidates[id].Queries[q].ClusterIds, stats.GetClusterIds()[offset])
				}
			}
		}
		if hasCandidates {
			for id, hint := range candidates {
				result[id] = hint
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
