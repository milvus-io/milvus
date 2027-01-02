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
	Anns              *planpb.VectorANNS // Read-only for the duration of ShouldUseInFilter.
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
