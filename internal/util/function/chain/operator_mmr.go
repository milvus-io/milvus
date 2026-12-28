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
	"cmp"
	"context"
	"fmt"
	"math"
	"slices"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func init() {
	MustRegisterOperator(types.OpTypeMMR, NewMMROpFromReprWithContext)
}

// MMRField contributes to the similarity of a pair of candidates.
type MMRField struct {
	Name       string
	Similarity string
	Weight     float64
}

// MMRConfig configures one MMR operator.
type MMRConfig struct {
	// Fields contains only positive weights, normalized by the chain builder.
	Fields []MMRField
	// Lambda in [0, 1] weights relevance against redundancy.
	Lambda float64
	// CandidateSize is the fixed window: MMR orders the top CandidateSize rows
	// by $score, always counted from the best row.
	CandidateSize int64
	// SelectCount is the number of rows MMR emits per chunk, in selection
	// order. Zero or more than the window emits the whole window. Greedy
	// selection is prefix-stable, so emitting offset+limit rows equals the
	// first offset+limit positions of the full order.
	SelectCount int64
	// RelevanceMetric, when set, maps raw search scores with that metric onto
	// the same scale as similarity. When empty, relevance is min-max
	// normalized inside the window (scores fused by another reranker).
	RelevanceMetric string
	// RelevanceField supplies the dimension for raw search scores (HAMMING).
	// An empty name defaults to the first field.
	RelevanceField string
	// ScoreDescending is the direction of $score: larger is better when true.
	ScoreDescending bool
	// MaxSimilarityOps bounds the estimated work per request; zero uses the
	// configured default.
	MaxSimilarityOps int64
}

// MMROp diversifies each query chunk with Maximal Marginal Relevance:
//
//	next = argmax_c lambda*rel(c) - (1-lambda)*max_{s in selected} sum_f weight_f * sim_f(c, s)
//
// It selects rows in MMR order and never drops a candidate: redundant rows are
// only moved later. Each result keeps its upstream $score.
type MMROp struct {
	BaseOp
	cfg        MMRConfig
	projection *mmrProjection
}

// NewMMROp creates an MMR operator. The configuration is validated.
func NewMMROp(cfg MMRConfig) (*MMROp, error) {
	if err := ValidateMMRWindow(cfg.CandidateSize, 0); err != nil {
		return nil, err
	}
	return newMMROp(cfg.clone())
}

// newMMROp takes ownership of fields and uses the already validated window.
func newMMROp(cfg MMRConfig) (*MMROp, error) {
	if len(cfg.Fields) == 0 {
		return nil, merr.WrapErrParameterInvalidMsg("mmr: vector field is required")
	}
	inputs := make([]string, 0, len(cfg.Fields)+1)
	for _, f := range cfg.Fields {
		if f.Name == "" {
			return nil, merr.WrapErrParameterInvalidMsg("mmr: vector field is required")
		}
		if f.Similarity == "" {
			return nil, merr.WrapErrParameterInvalidMsg("mmr: similarity metric is required for %q", f.Name)
		}
		if !(f.Weight > 0 && f.Weight <= 1) || (len(cfg.Fields) == 1 && f.Weight != 1) {
			return nil, merr.WrapErrParameterInvalidMsg("mmr: invalid normalized weight %g for %q", f.Weight, f.Name)
		}
		inputs = append(inputs, f.Name)
	}
	if err := validateMMRLambda(cfg.Lambda); err != nil {
		return nil, err
	}
	if cfg.SelectCount < 0 {
		return nil, merr.WrapErrParameterInvalidMsg("mmr: limit must be non-negative, got %d", cfg.SelectCount)
	}
	return &MMROp{
		BaseOp: BaseOp{
			inputs:  append(inputs, types.ScoreFieldName),
			outputs: []string{},
		},
		cfg: cfg,
	}, nil
}

func (o *MMROp) Name() string { return "MMR" }

func (o *MMROp) String() string {
	return fmt.Sprintf("MMR(fields=%v, lambda=%g, candidate_size=%d, limit=%d)",
		o.cfg.Fields, o.cfg.Lambda, o.cfg.CandidateSize, o.cfg.SelectCount)
}

func (cfg MMRConfig) clone() MMRConfig {
	cfg.Fields = slices.Clone(cfg.Fields)
	return cfg
}

// Config returns a copy of the operator configuration.
func (o *MMROp) Config() MMRConfig { return o.cfg.clone() }

func (o *MMROp) similarityBudget() int64 {
	if o.cfg.MaxSimilarityOps > 0 {
		return o.cfg.MaxSimilarityOps
	}
	return paramtable.Get().FunctionCfg.MMRMaxSimilarityOps.GetAsInt64()
}

// mmrColumn keeps a field's decoded candidates and scratch local to an
// execution. The buffers are reused across queries, never across requests.
type mmrColumn struct {
	field      *schemapb.FieldSchema
	weight     float64
	sim        *mmrSimilarity
	chunks     []arrow.Array
	candidates []mmrVector
}

type mmrColumns struct {
	fields       []mmrColumn
	relevanceDim int64
	variableCost bool
}

func (o *MMROp) resolveColumns(input *DataFrame, cols *mmrColumns) error {
	for i, cfg := range o.cfg.Fields {
		col := &cols.fields[i]
		col.weight = cfg.Weight
		var vectors *arrow.Chunked
		if o.projection != nil {
			col.field = o.projection.fields[cfg.Name]
			if col.field == nil {
				return merr.WrapErrServiceInternalMsg("mmr: missing projection schema for %q", cfg.Name)
			}
		} else {
			vectors = input.Column(cfg.Name)
			if vectors == nil {
				return merr.WrapErrServiceInternalMsg("mmr: vector column %q not found", cfg.Name)
			}
			col.chunks = vectors.Chunks()
			col.field = input.fieldMetadata[cfg.Name].field
		}
		field := col.field
		if !typeutil.IsVectorType(field.GetDataType()) {
			return merr.WrapErrParameterInvalidMsg("mmr: column %q is not a vector field", cfg.Name)
		}
		dim, err := typeutil.GetDim(field)
		// Sparse fields have no dim. A null-only wire column may omit it.
		if err != nil && !typeutil.IsSparseFloatVectorType(field.GetDataType()) &&
			(vectors == nil || vectors.NullN() != vectors.Len()) {
			return merr.Wrap(err, "mmr: vector column has no dim")
		}
		col.sim, err = newMMRSimilarity(field.GetDataType(), field.GetElementType(), dim, cfg.Similarity)
		if err != nil {
			return err
		}
		cols.variableCost = cols.variableCost || col.sim.variableCost()
		if i == 0 || cfg.Name == o.cfg.RelevanceField {
			cols.relevanceDim = dim
		}
	}
	return nil
}

func (o *MMROp) Execute(ctx *types.FuncContext, input *DataFrame) (*OperatorResult, error) {
	scores := input.Column(types.ScoreFieldName)
	if scores == nil {
		return nil, merr.WrapErrServiceInternalMsg("mmr: column %q not found", types.ScoreFieldName)
	}
	// Keep the common single-field execution on the stack.
	var single [1]mmrColumn
	cols := mmrColumns{fields: single[:]}
	if len(o.cfg.Fields) > 1 {
		cols.fields = make([]mmrColumn, len(o.cfg.Fields))
	}
	if err := o.resolveColumns(input, &cols); err != nil {
		return nil, err
	}
	if o.cfg.Lambda == 1 {
		// Every page follows the upstream scores. Keep field validation,
		// then rank the window without fetching vectors or charging pairs.
		cols = mmrColumns{}
	}

	budget := o.similarityBudget()
	windows := make([][]int, input.NumChunks())
	for i := range windows {
		if err := ctx.Context().Err(); err != nil {
			return nil, err
		}
		chunk, ok := scores.Chunk(i).(*array.Float32)
		if !ok {
			return nil, merr.WrapErrServiceInternalMsg("mmr: %s is not float32", types.ScoreFieldName)
		}
		// Charge all fixed-width fields for every query before reading any
		// vectors. A weight changes the score, never the work of a comparison.
		n := int(min(int64(chunk.Len()), o.cfg.CandidateSize))
		for j := range cols.fields {
			sim := cols.fields[j].sim
			if !sim.variableCost() {
				if err := sim.chargeWindow(&budget, n, nil); err != nil {
					return nil, err
				}
			}
		}
		if !cols.variableCost && o.prefixSize(n) == 0 {
			continue
		}
		windows[i] = o.window(chunk)
	}
	if o.projection != nil && len(cols.fields) > 0 {
		// A later column can fail import after earlier columns succeeded.
		defer func() {
			for i := range cols.fields {
				releaseArrays(cols.fields[i].chunks)
			}
		}()
		if err := o.readWindow(ctx, input, windows, &cols); err != nil {
			return nil, err
		}
	}

	selection := &RowSelection{Chunks: make([]ChunkSelection, len(windows))}
	for i, window := range windows {
		picked, err := o.selectWindow(ctx.Context(), &cols, i, scores.Chunk(i).(*array.Float32), window, &budget)
		if err != nil {
			return nil, err
		}
		selection.Chunks[i] = mmrSelection(picked)
	}
	return &OperatorResult{Selection: selection}, nil
}

// A prefix can be sliced without copying the selected columns.
func mmrSelection(picked []int) ChunkSelection {
	for i, pos := range picked {
		if i != pos {
			return RowIndices(picked)
		}
	}
	return RowRange(0, int64(len(picked)))
}

// window returns the best W input positions. Resolve score ties by input
// position so the upstream primary-key order is stable across pages.
func (o *MMROp) window(scores *array.Float32) []int {
	// Reduced and merged scores are normally in rank order. For a large
	// hybrid union only materialize the first W indices in that case.
	n := scores.Len()
	k := int(min(int64(n), o.cfg.CandidateSize))
	ordered := scores.NullN() == 0
	if ordered {
		values := scores.Float32Values()
		if o.cfg.ScoreDescending {
			ordered = slices.IsSortedFunc(values, func(a, b float32) int { return cmp.Compare(b, a) })
		} else {
			ordered = slices.IsSorted(values)
		}
	}
	if ordered {
		n = k
	}
	order := make([]int, n)
	for i := range order {
		order[i] = i
	}
	if ordered {
		return order
	}
	slices.SortFunc(order, func(a, b int) int {
		if scores.IsNull(a) != scores.IsNull(b) {
			if scores.IsNull(a) {
				return 1
			}
			return -1
		}
		if !scores.IsNull(a) {
			if d := cmp.Compare(scores.Value(a), scores.Value(b)); d != 0 {
				if o.cfg.ScoreDescending {
					return -d
				}
				return d
			}
		}
		return a - b
	})
	return order[:k]
}

// prepare charges variable-width fields and decodes only columns that can
// contribute to a pair in this query. A zero-length candidate slice means
// this field contributes zero without changing the other fields' weights.
func (c *mmrColumn) prepare(ctx context.Context, chunk, n int, row func(int) int, compare bool, budget *int64) error {
	sim := c.sim
	c.candidates = c.candidates[:0]
	if !compare && !sim.variableCost() {
		return nil
	}
	vecs, ok := c.chunks[chunk].(*array.Binary)
	if !ok {
		return merr.WrapErrServiceInternalMsg("mmr: vector column %q is not binary", c.field.GetName())
	}
	if sim.variableCost() {
		before := *budget
		err := sim.chargeWindow(budget, n, func(i int) []byte {
			pos := row(i)
			if vecs.IsNull(pos) {
				return nil
			}
			return vecs.Value(pos)
		})
		if err != nil {
			return err
		}
		if sim.array && *budget == before {
			return nil // At most one non-empty list, so no element pairs.
		}
	}
	if !compare || vecs.NullN() == vecs.Len() {
		return nil
	}
	sim.normalized = sim.normalized[:0]
	if sim.kind == mmrCosine && sim.dataType == schemapb.DataType_FloatVector && !sim.array && sim.dim > 0 {
		sim.normalized = slices.Grow(sim.normalized, n*int(sim.dim))
	}
	c.candidates = slices.Grow(c.candidates, n)[:n]
	for i := range c.candidates {
		if i%128 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		pos := row(i)
		v, err := sim.decode(vecs.Value(pos), vecs.IsNull(pos))
		if err != nil {
			return err
		}
		c.candidates[i] = v
	}
	return nil
}

// Combine the fields of the same pair before taking the maximum over
// selected candidates. A missing vector contributes zero at its fixed weight.
func (cols *mmrColumns) similarity(ctx context.Context, i, j int) (float64, error) {
	if len(cols.fields) == 1 {
		c := &cols.fields[0]
		return c.sim.similarity(ctx, &c.candidates[i], &c.candidates[j])
	}
	var sum float64
	for k := range cols.fields {
		c := &cols.fields[k]
		if len(c.candidates) == 0 {
			continue
		}
		sim, err := c.sim.similarity(ctx, &c.candidates[i], &c.candidates[j])
		if err != nil {
			return 0, err
		}
		sum += c.weight * sim
	}
	return min(sum, 1), nil
}

// selectWindow returns original input positions. Projected vector columns
// already follow window order; regular columns follow the input frame.
func (o *MMROp) selectWindow(
	ctx context.Context,
	cols *mmrColumns,
	chunk int,
	scores *array.Float32,
	window []int,
	budget *int64,
) ([]int, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	k := o.prefixSize(len(window))
	compare := k > 1 && len(cols.fields) > 0
	if len(window) <= 1 || (!compare && !cols.variableCost) {
		return window[:k], nil
	}
	row := func(i int) int {
		if o.projection != nil {
			return i
		}
		return window[i]
	}
	active := false
	for i := range cols.fields {
		col := &cols.fields[i]
		if err := col.prepare(ctx, chunk, len(window), row, compare, budget); err != nil {
			return nil, err
		}
		active = active || len(col.candidates) > 0
	}
	if !active {
		return window[:k], nil
	}
	rel := o.relevance(window, scores, cols.relevanceDim)

	// A candidate's maximum similarity can only grow. Its score against a
	// prefix of the selected rows is therefore an upper bound. Stop updating
	// it once it cannot win this round; resume at the same prefix next time.
	type progress struct {
		maxSim   float64
		compared int // -1 when the candidate has been selected
	}
	state := make([]progress, len(window))
	lambda := o.cfg.Lambda
	picked := make([]int, 0, k)
	for len(picked) < k {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		best := -1
		bestScore := math.Inf(-1)
		for i := range state {
			c := &state[i]
			if c.compared < 0 {
				continue
			}
			for {
				score := lambda*rel[i] - (1-lambda)*c.maxSim
				if best >= 0 && (score < bestScore || (score == bestScore && rel[i] <= rel[best])) {
					break
				}
				if c.compared == len(picked) || c.maxSim == 1 {
					best, bestScore = i, score
					break
				}
				p := picked[c.compared]
				similarity, err := cols.similarity(ctx, i, p)
				if err != nil {
					return nil, err
				}
				c.maxSim = max(c.maxSim, similarity)
				c.compared++
			}
		}
		state[best].compared = -1
		picked = append(picked, best)
	}
	for i, pos := range picked {
		picked[i] = window[pos]
	}
	return picked, nil
}

// relevance returns rel(c) in [0, 1] for every window row.
func (o *MMROp) relevance(window []int, scores *array.Float32, dim int64) []float64 {
	rel := make([]float64, len(window))
	if o.cfg.RelevanceMetric != "" {
		for i, pos := range window {
			if scores.IsNull(pos) {
				continue
			}
			rel[i] = mmrRelevance(o.cfg.RelevanceMetric, scores.Value(pos), dim)
		}
		return rel
	}
	lo, hi := math.Inf(1), math.Inf(-1)
	for _, pos := range window {
		if scores.IsNull(pos) {
			continue
		}
		v := float64(scores.Value(pos))
		lo, hi = math.Min(lo, v), math.Max(hi, v)
	}
	for i, pos := range window {
		if scores.IsNull(pos) {
			continue
		}
		v := float64(scores.Value(pos))
		switch {
		case hi <= lo:
			rel[i] = 1
		case o.cfg.ScoreDescending:
			rel[i] = (v - lo) / (hi - lo)
		default:
			rel[i] = (hi - v) / (hi - lo)
		}
	}
	return rel
}
