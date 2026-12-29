/*
 * # Licensed to the LF AI & Data foundation under one
 * # or more contributor license agreements. See the NOTICE file
 * # distributed with this work for additional information
 * # regarding copyright ownership. The ASF licenses this file
 * # to you under the Apache License, Version 2.0 (the
 * # "License"); you may not use this file except in compliance
 * # with the License. You may obtain a copy of the License at
 * #
 * #     http://www.apache.org/licenses/LICENSE-2.0
 * #
 * # Unless required by applicable law or agreed to in writing, software
 * # distributed under the License is distributed on an "AS IS" BASIS,
 * # WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * # See the License for the specific language governing permissions and
 * # limitations under the License.
 */

package types

// =============================================================================
// Operator Type Constants
// =============================================================================

const (
	OpTypeGrep    = "grep"
	OpTypeMap     = "map"
	OpTypeFilter  = "filter"
	OpTypeSort    = "sort"
	OpTypeLimit   = "limit"
	OpTypeGroupBy = "group_by"
	OpTypeMerge   = "merge"
	OpTypeMMR     = "mmr"
)

// =============================================================================
// Decay Function Constants
// =============================================================================

const (
	// Decay function types
	DecayFuncGauss  = "gauss"
	DecayFuncLinear = "linear"
	DecayFuncExp    = "exp"

	// Decay parameter keys
	DecayParamFunction = "function"
	DecayParamOrigin   = "origin"
	DecayParamScale    = "scale"
	DecayParamOffset   = "offset"
	DecayParamDecay    = "decay"
)

// =============================================================================
// MMR Constants
// =============================================================================

const (
	// MMR parameter keys, shared by the FunctionScore reranker and the
	// FunctionChains operator.
	MMRParamLambda          = "lambda"
	MMRParamCandidateSize   = "candidate_size"
	MMRParamSimilarity      = "similarity"
	MMRParamWeights         = "weights"
	MMRParamLimit           = "limit"
	MMRParamScoreDescending = "score_descending"

	// MMRDefaultLambda balances relevance and diversity equally.
	MMRDefaultLambda = 0.5
	// MMRMinDefaultCandidateSize is the lower bound of the default window.
	MMRMinDefaultCandidateSize = 100
	// MMRDefaultCandidateSizeFactor multiplies limit for the default window.
	MMRDefaultCandidateSizeFactor = 3
)

// =============================================================================
// Score Combine Constants
// =============================================================================

const (
	// Numeric combine parameter keys
	NumCombineParamMode       = "mode"
	NumCombineParamWeights    = "weights"
	NumCombineParamNullPolicy = "null_policy"

	// Numeric combine mode values
	NumCombineModeMultiply = "multiply"
	NumCombineModeSum      = "sum"
	NumCombineModeMax      = "max"
	NumCombineModeMin      = "min"
	NumCombineModeAvg      = "avg"
	NumCombineModeWeighted = "weighted"
)

// =============================================================================
// Special Field Names
// =============================================================================

const (
	IDFieldName        = "$id"
	SourceRowFieldName = "$source_row" // zero-based position in the original Query page
	ScoreFieldName     = "$score"
	SegOffsetFieldName = "$seg_offset"
	TimestampFieldName = "$timestamp"
	GroupByFieldName   = "$group_by"
	// ElementIndicesFieldName stores one Int32 element index per result row.
	ElementIndicesFieldName = "$element_indices"
	// QueryElementIndicesFieldName stores one List<Int32> of selected element
	// positions per document in QueryScan, including typed zero-row results.
	QueryElementIndicesFieldName = "$query_element_indices"
)

// Function Chain framework parameter keys.
const (
	InputDataTypesParam = "$input_data_types"
)

// =============================================================================
// All Stages (for functions that support all stages)
// =============================================================================

// AllStages contains all supported execution stages.
// Use this when a function supports running in any stage.
var AllStages = []string{
	StageIngestion,
	StageL2Rerank,
	StageL1Rerank,
	StageL0Rerank,
	StagePreProcess,
	StagePostProcess,
}
