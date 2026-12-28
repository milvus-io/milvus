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
	"encoding/json"
	"math"
	"strconv"
	"strings"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/internal/util/function/rerank"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Both APIs resolve the same field options before fetching any vectors.
// Weights are positional in the input field list, independently of ANN routes.
type mmrParams struct {
	lambda        float64
	candidateSize int64
	weights       []float64
	similarity    string
	similarities  []string
}

// DefaultMMRCandidateSize returns the default MMR window for a page size. It
// depends only on limit, never on offset, so every page of a paging session
// diversifies the same window.
func DefaultMMRCandidateSize(limit int64) int64 {
	maxCandidates := paramtable.Get().FunctionCfg.MMRMaxCandidateSize.GetAsInt64()
	return min(maxCandidates, max(int64(types.MMRMinDefaultCandidateSize), types.MMRDefaultCandidateSizeFactor*limit))
}

// FindMMRFunction returns the MMR function of a FunctionScore, or nil.
func FindMMRFunction(funcScore *schemapb.FunctionScore) *schemapb.FunctionSchema {
	for _, f := range funcScore.GetFunctions() {
		if rerank.GetRerankName(f) == MMRRerankerName {
			return f
		}
	}
	return nil
}

// PrepareMMRChain validates the request-private operator once, before ANN
// retrieval. Its window must stay fixed if the configured cap is refreshed.
func PrepareMMRChain(op *OperatorRepr, limit int64) (int64, error) {
	cfg, err := parseMMRChainParams(op, limit, true)
	if err != nil {
		return 0, err
	}
	op.preparedMMR = &cfg
	return cfg.CandidateSize, nil
}

// ValidateMMRWindow checks a candidate window against the configured maximum
// and the page size. Both rerank APIs use it before the window becomes the
// search top-k.
func ValidateMMRWindow(candidateSize, limit int64) error {
	maxCandidates := paramtable.Get().FunctionCfg.MMRMaxCandidateSize.GetAsInt64()
	if candidateSize <= 0 || candidateSize > maxCandidates {
		return merr.WrapErrParameterInvalidMsg(
			"mmr: candidate_size must be in [1, %d], got %d", maxCandidates, candidateSize)
	}
	if limit > candidateSize {
		return merr.WrapErrParameterInvalidMsg(
			"mmr: limit (%d) must not exceed candidate_size (%d)", limit, candidateSize)
	}
	return nil
}

func validateMMRLambda(lambda float64) error {
	if math.IsNaN(lambda) || lambda < 0 || lambda > 1 {
		return merr.WrapErrParameterInvalidMsg("mmr: lambda must be in [0, 1], got %v", lambda)
	}
	return nil
}

// ValidateMMRFieldNames checks the ordered field list before input planning
// can deduplicate physical columns.
func ValidateMMRFieldNames(names []string) error {
	if len(names) == 0 {
		return merr.WrapErrParameterInvalidMsg("mmr: requires at least 1 vector input field")
	}
	seen := make(map[string]struct{}, len(names))
	for _, name := range names {
		if name == "" {
			return merr.WrapErrParameterInvalidMsg("mmr: vector field is required")
		}
		if _, ok := seen[name]; ok {
			return merr.WrapErrParameterInvalidMsg("mmr: duplicate vector input field %q", name)
		}
		seen[name] = struct{}{}
	}
	return nil
}

// config aligns each field and its metric before removing zero-weight fields.
// The resulting weights sum to one regardless of the units used by the client.
func (p mmrParams) config(names []string, limit int64) (MMRConfig, error) {
	if err := ValidateMMRFieldNames(names); err != nil {
		return MMRConfig{}, err
	}
	if err := validateMMRLambda(p.lambda); err != nil {
		return MMRConfig{}, err
	}
	if err := ValidateMMRWindow(p.candidateSize, limit); err != nil {
		return MMRConfig{}, err
	}
	if p.similarities != nil && len(p.similarities) != len(names) {
		return MMRConfig{}, merr.WrapErrParameterInvalidMsg("mmr: similarity array must have one value per vector field, got %d for %d fields", len(p.similarities), len(names))
	}
	total := float64(len(names))
	if p.weights != nil {
		if len(p.weights) != len(names) {
			return MMRConfig{}, merr.WrapErrParameterInvalidMsg("mmr: weights must have one value per vector field, got %d for %d fields", len(p.weights), len(names))
		}
		total = 0
		for i, weight := range p.weights {
			if !isFiniteFloat64(weight) || weight < 0 {
				return MMRConfig{}, merr.WrapErrParameterInvalidMsg("mmr: weights[%d] must be finite and non-negative", i)
			}
			total += weight
		}
		if total == 0 || !isFiniteFloat64(total) {
			return MMRConfig{}, merr.WrapErrParameterInvalidMsg("mmr: weights must have a positive finite sum")
		}
	}

	fields := make([]MMRField, 0, len(names))
	for i, name := range names {
		metric := p.similarity
		if p.similarities != nil {
			metric = strings.TrimSpace(p.similarities[i])
			if metric == "" {
				return MMRConfig{}, merr.WrapErrParameterInvalidMsg("mmr: similarity[%d] must be a non-empty metric name", i)
			}
		}
		weight := 1.0
		if p.weights != nil {
			weight = p.weights[i]
		}
		// Exclude both explicit zeros and weights that round to zero
		// after normalization. Neither requires a vector read.
		if normalized := weight / total; normalized > 0 {
			fields = append(fields, MMRField{Name: name, Similarity: strings.ToUpper(metric), Weight: normalized})
		}
	}
	return MMRConfig{Fields: fields, Lambda: p.lambda, CandidateSize: p.candidateSize}, nil
}

// ParseMMRFunction resolves the field options and window for FunctionScore.
// The request reuses this configuration when the ANN scores become available.
func ParseMMRFunction(f *schemapb.FunctionSchema, limit int64) (MMRConfig, error) {
	p := mmrParams{lambda: types.MMRDefaultLambda, candidateSize: DefaultMMRCandidateSize(limit)}
	for _, kv := range f.GetParams() {
		value := kv.GetValue()
		switch strings.ToLower(kv.GetKey()) {
		case types.MMRParamLambda:
			v, err := strconv.ParseFloat(value, 64)
			if err != nil {
				return MMRConfig{}, merr.WrapErrParameterInvalidMsg("mmr: lambda must be a number, got %q", value)
			}
			p.lambda = v
		case types.MMRParamCandidateSize:
			v, err := strconv.ParseInt(value, 10, 64)
			if err != nil {
				return MMRConfig{}, merr.WrapErrParameterInvalidMsg("mmr: candidate_size must be an integer, got %q", value)
			}
			p.candidateSize = v
		case types.MMRParamWeights:
			weights, err := parseWeightArray(value)
			if err != nil {
				return MMRConfig{}, merr.Wrap(err, "mmr")
			}
			p.weights = weights
		case types.MMRParamSimilarity:
			value = strings.TrimSpace(value)
			if strings.HasPrefix(value, "[") {
				if err := json.Unmarshal([]byte(value), &p.similarities); err != nil {
					return MMRConfig{}, merr.WrapErrParameterInvalidMsg("mmr: similarity must be a metric name or an array of metric names")
				}
			} else {
				p.similarity = value
			}
		}
	}
	return p.config(f.GetInputFieldNames(), limit)
}

func parseMMRChainParams(op *OperatorRepr, limit int64, descending bool) (MMRConfig, error) {
	reader := types.NewParamReader(types.OpTypeMMR, op.Params)
	var p mmrParams
	var err error
	p.lambda, err = reader.Float64(types.MMRParamLambda, false, types.MMRDefaultLambda)
	if err != nil {
		return MMRConfig{}, err
	}
	p.candidateSize, err = reader.Int64(types.MMRParamCandidateSize, false, DefaultMMRCandidateSize(0))
	if err != nil {
		return MMRConfig{}, err
	}
	p.weights, err = reader.Float64Slice(types.MMRParamWeights, false)
	if err != nil {
		return MMRConfig{}, err
	}
	if op.Params[types.MMRParamSimilarity].GetArrayValue() != nil {
		p.similarities, err = reader.StringSlice(types.MMRParamSimilarity, false)
	} else {
		p.similarity, err = reader.String(types.MMRParamSimilarity, false)
		p.similarity = strings.TrimSpace(p.similarity)
	}
	if err != nil {
		return MMRConfig{}, err
	}
	cfg, err := p.config(op.Inputs, limit)
	if err != nil {
		return MMRConfig{}, err
	}
	cfg.SelectCount, err = reader.Int64(types.MMRParamLimit, false, 0)
	if err != nil {
		return MMRConfig{}, err
	}
	if cfg.SelectCount < 0 {
		return MMRConfig{}, merr.WrapErrParameterInvalidMsg("mmr: limit must be non-negative, got %d", cfg.SelectCount)
	}
	cfg.ScoreDescending, err = reader.Bool(types.MMRParamScoreDescending, false, descending)
	return cfg, err
}
