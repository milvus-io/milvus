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

package extension

import "github.com/milvus-io/milvus/pkg/v3/proto/planpb"

// QueryHook is the search-parameter tuning hook the QueryNode consults before
// every search: the same method set a queryNode.soPath plug-in exports as its
// QueryNodePlugin symbol, spelled here so that a distribution can compile one
// into the binary instead. Init receives autoIndex.params.search,
// InitTuningConfig and DeleteTuningConfig follow autoIndex.params.tuning, Run
// tunes one search and CalculateEffectiveSegmentNum sizes it.
type QueryHook interface {
	Run(map[string]any) error
	Init(string) error
	InitTuningConfig(map[string]string) error
	DeleteTuningConfig(string) error
	CalculateEffectiveSegmentNum(rowCounts []int64, topk int64) int
}

// FilterStrategyInput carries query, plan, and index metadata for evaluating
// whether a filtered vector search should skip Two-Stage pre-filtering and use
// segment-level in-index deferred evaluation.
type FilterStrategyInput struct {
	AutoFilterEnabled bool
	IndexType         string
	ExplicitHint      string
	IsRangeSearch     bool
	ScalarIndexTypes  func(fieldID int64) []string
	Anns              *planpb.VectorANNS
}

// SegmentInFilterInput carries segment-level runtime context for evaluating
// filter-ratio thresholds during in-filter admission.
type SegmentInFilterInput struct {
	SampledFilterRatio float64
	SegmentRows        int64
	TopK               int64
	IsDiskIndex        bool
}

// InFilterQueryHook is an optional extension implemented by QueryHook
// implementations that manage automatic in-filter whitelist eligibility and
// segment-level filter-ratio threshold admission.
type InFilterQueryHook interface {
	ShouldUseInFilter(input FilterStrategyInput) (useInFilter bool, sampleRows int32)
	DecideSegmentInFilter(input SegmentInFilterInput) bool
}

// Standard parameter keys passed to ClusterHeadHook and ClusterRouteHook.
const (
	ClusterRouteCollectionIDKey    = "collection"
	ClusterRouteMetricTypeKey      = "metric_type"
	ClusterRouteSearchParamsKey    = "search_param"
	ClusterRouteGlobalTopKKey      = "topk"
	ClusterRouteNQKey              = "nq"
	ClusterRouteHeadTopKKey        = "head_topk" // actual probe count, segment planning only
	ClusterRouteTotalRowsKey       = "total_rows"
	ClusterRouteActiveCentroidsKey = "active_centroids"
	ClusterRoutePassRatioKey       = "pass_ratio" // float64 in (0,1], scope estimate, never a client override
)

// ClusterProbedCentroid describes one unmasked centroid hit from HeadIndex
// in non-decreasing distance (or non-increasing similarity) order.
//
// The three routing payloads are aliases so standalone plugins can implement
// the optional interface without importing Milvus. Field names, order and
// types are part of the plugin contract.
type ClusterProbedCentroid = struct {
	GroupID   int64
	ClusterID int32
	Distance  float32
}

// ClusterSegmentMCCC describes one candidate clustered segment and its non-zero
// per-centroid row counts (SegmentMCCC) within its group.
type ClusterSegmentMCCC = struct {
	SegmentID  int64
	GroupID    int64
	NumRows    int64
	IndexType  string
	CountsByID map[int32]int64
}

// ClusterRoutedSegmentDecision carries the per-query routing allocation returned
// by ClusterRouteHook.PlanClusterSegments for one surviving segment.
// An empty ClusterIDs reuses the distance-ordered candidate matches. Once
// any decision is accepted, omitted segments are pruned. With no valid
// decisions the caller retains all non-zero candidates at the request topK.
// SearchBudget == 0 leaves base index search parameters unchanged; > 0 sets the
// per-query candidate search budget consumed by the underlying vector index.
type ClusterRoutedSegmentDecision = struct {
	SegmentID    int64
	ClusterIDs   []int32
	SegmentTopK  int32
	SearchBudget int32
}

// ClusterHeadHook is an optional extension of ClusterRouteHook. Milvus calls it
// once per scope after sampling and before searching the head. An error or a
// non-positive count selects the built-in policy. Treat params as read-only.
type ClusterHeadHook interface {
	PlanClusterHeadTopK(params map[string]any) (int64, error)
}

// ClusterRouteHook allocates segment budgets after Milvus probes the head.
// Probed centroids and candidate counts are borrowed for the duration of the call.
type ClusterRouteHook interface {
	PlanClusterSegments(
		params map[string]any,
		probed []ClusterProbedCentroid,
		candidates []ClusterSegmentMCCC,
	) ([]ClusterRoutedSegmentDecision, error)
}

// SetQueryHook installs a compiled-in query hook. The QueryNode uses it and
// ignores queryNode.soPath, with a warning, when both are configured. Call it
// before milvus starts; a nil hook leaves the stock behavior in place. It is
// independent of SetHook and of FormInstalled: it marks nothing but itself.
func SetQueryHook(h QueryHook) {
	installedQueryHook.Store(&queryHookBox{hook: h})
}

// InstalledQueryHook returns the installed query hook, or nil.
func InstalledQueryHook() QueryHook {
	if b := installedQueryHook.Load(); b != nil {
		return b.hook
	}
	return nil
}
