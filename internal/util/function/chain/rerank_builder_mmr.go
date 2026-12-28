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

package chain

import (
	"github.com/apache/arrow/go/v17/arrow/memory"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/internal/util/function/rerank"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// buildMMRRerankChain builds:
//
//	[upstream body | multi-route best score] → MMR(window W, emit offset+limit)
//	→ Limit(limit, offset) → [RoundDecimal]
//
// W is the fixed candidate window. offset and limit slice the MMR order of
// that window; past the window the page is short or empty.
func buildMMRRerankChain(
	collSchema *schemapb.CollectionSchema,
	upstream *schemapb.FunctionSchema,
	mmrFunc *schemapb.FunctionSchema,
	searchMetrics []string,
	rawMetric string,
	searchParams *SearchParams,
	alloc memory.Allocator,
) (*FuncChain, error) {
	if searchParams.HasGrouping() {
		return nil, merr.WrapErrParameterInvalidMsg("mmr: cannot be combined with group_by")
	}
	var cfg MMRConfig
	var err error
	if searchParams.PreparedMMR != nil {
		cfg = searchParams.PreparedMMR.clone()
	} else {
		cfg, err = ParseMMRFunction(mmrFunc, searchParams.Limit)
		if err != nil {
			return nil, err
		}
	}
	if err := cfg.resolveFields(func(name, override string) (string, error) {
		return searchParams.ResolveMMRSimilarity(collSchema, searchMetrics, name, override)
	}); err != nil {
		return nil, err
	}

	var fc *FuncChain
	var sortDescending bool
	if upstream != nil {
		fc, sortDescending, err = buildRerankBody(collSchema, upstream, searchMetrics, searchParams, alloc)
		if err != nil {
			return nil, err
		}
		// Merge already breaks ties by ID. Decay and model rewrite scores
		// after Merge, so restore their usual tie order before cutting the window.
		switch rerank.GetRerankName(upstream) {
		case DecayRerankerName, ModelRerankerName:
			fc.Sort(types.ScoreFieldName, sortDescending, types.IDFieldName)
		}
	} else {
		if alloc == nil {
			alloc = memory.DefaultAllocator
		}
		fc = NewFuncChainWithAllocator(alloc).
			SetStage(types.StageL2Rerank).
			SetName("rerank_chain")
		if len(searchMetrics) == 1 {
			// A reduced ANN result is already one candidate stream. Keep its
			// hit identities and avoid copying its vectors through Merge.
			_, sortDescending = classifyScoreOrder(searchMetrics, searchParams.ScoresRewritten)
		} else {
			mergeOp := NewMergeOp(mergeStrategyBest,
				WithMetricTypes(searchMetrics),
				WithScoresRewritten(searchParams.ScoresRewritten))
			fc.Add(mergeOp)
			sortDescending = mergeOp.SortDescending()
		}
	}

	// Preserve the ANN scale for an unmodified score from a contributing
	// vector field. Hamming normalization needs that particular field's dim.
	if rawMetric != "" && len(searchParams.AnnsFields) > 0 {
		for _, field := range cfg.Fields {
			if field.Name == searchParams.AnnsFields[0] {
				cfg.RelevanceMetric = rawMetric
				cfg.RelevanceField = field.Name
				break
			}
		}
	}

	cfg.ScoreDescending = sortDescending
	cfg.SelectCount = cfg.CandidateSize
	if searchParams.Limit > 0 && searchParams.Offset < cfg.CandidateSize {
		cfg.SelectCount = searchParams.Offset + min(searchParams.Limit, cfg.CandidateSize-searchParams.Offset)
	}
	mmrOp, err := newMMROp(cfg)
	if err != nil {
		return nil, err
	}

	// MMR takes the top-W window by $score itself.
	fc.Add(mmrOp)
	if searchParams.Limit > 0 {
		fc.LimitWithOffset(searchParams.Limit, searchParams.Offset)
	}
	return appendRounding(fc, searchParams)
}

// ResolveMMRSimilarity is shared by FunctionScore and FunctionChains. Only
// fields without a local default or override need index metadata.
func (p *SearchParams) ResolveMMRSimilarity(schema *schemapb.CollectionSchema, metrics []string, name, similarity string) (string, error) {
	field, err := mmrVectorFieldSchema(schema, name)
	if err != nil {
		return "", err
	}
	// BM25 scores query-document relevance. Compare two documents using
	// their stored term frequencies, even if this field was not an ANN route.
	if similarity == "" && typeutil.IsBM25FunctionOutputField(field, schema) {
		return metric.COSINE, nil
	}
	if similarity == "" {
		for i, ann := range p.AnnsFields {
			if ann == name && i < len(metrics) && metrics[i] != "" {
				similarity = metrics[i]
				break
			}
		}
	}
	if similarity == "" {
		if p.MMRIndexMetric == nil {
			return "", merr.WrapErrParameterInvalidMsg("mmr: cannot infer similarity for input field %q; set the %q parameter", name, types.MMRParamSimilarity)
		}
		similarity, err = p.MMRIndexMetric(field)
		if err != nil {
			return "", err
		}
	}
	dim, _ := typeutil.GetDim(field)
	_, err = newMMRSimilarity(field.GetDataType(), field.GetElementType(), dim, similarity)
	return similarity, err
}

func (cfg *MMRConfig) resolveFields(resolve func(string, string) (string, error)) error {
	for i := range cfg.Fields {
		field := &cfg.Fields[i]
		metric, err := resolve(field.Name, field.Similarity)
		if err != nil {
			return merr.Wrapf(err, "mmr field %q", field.Name)
		}
		field.Similarity = metric
	}
	return nil
}

// NewMMROpFromReprWithContext builds the L2 MMR operator. The Proxy resolves
// each field by name, independently of ANN route order and merge strategy.
func NewMMROpFromReprWithContext(repr *OperatorRepr, buildCtx types.FunctionBuildContext) (Operator, error) {
	search := buildCtx.Search
	descending := true
	if buildCtx.ScoreDescending != nil {
		descending = *buildCtx.ScoreDescending
	} else if search != nil && len(search.MetricTypes) == 1 && search.MetricTypes[0] != "" {
		_, descending = classifyScoreOrder(search.MetricTypes, search.ScoresRewritten)
	}
	var cfg MMRConfig
	if repr.preparedMMR != nil {
		cfg = repr.preparedMMR.clone()
		// Only the upstream operators know the final score direction.
		if _, explicit := repr.Params[types.MMRParamScoreDescending]; !explicit {
			cfg.ScoreDescending = descending
		}
	} else {
		var err error
		cfg, err = parseMMRChainParams(repr, 0, descending)
		if err != nil {
			return nil, err
		}
	}
	if search != nil && search.ResolveMMRSimilarity != nil {
		if err := cfg.resolveFields(search.ResolveMMRSimilarity); err != nil {
			return nil, err
		}
	} else {
		// Internal chains without a schema can infer only a single metric.
		for i := range cfg.Fields {
			field := &cfg.Fields[i]
			if field.Similarity != "" {
				continue
			}
			if len(cfg.Fields) != 1 || search == nil || len(search.MetricTypes) != 1 || search.MetricTypes[0] == "" {
				return nil, merr.WrapErrParameterInvalidMsg("mmr: cannot infer similarity for input field %q", field.Name)
			}
			field.Similarity = search.MetricTypes[0]
			if field.Similarity == metric.BM25 {
				field.Similarity = metric.COSINE
			}
		}
	}
	return newMMROp(cfg)
}

// mmrVectorFieldSchema resolves the MMR vector field, including struct-array
// vector sub-fields.
func mmrVectorFieldSchema(collSchema *schemapb.CollectionSchema, name string) (*schemapb.FieldSchema, error) {
	field := typeutil.GetFieldByName(collSchema, name)
	if field == nil {
		return nil, merr.WrapErrParameterInvalidMsg("mmr: input field %q not found in collection schema", name)
	}
	if !typeutil.IsVectorType(field.GetDataType()) {
		return nil, merr.WrapErrParameterInvalidMsg("mmr: input field %q is not a vector field", name)
	}
	return field, nil
}
