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
	"fmt"
	"sort"
	"strings"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"

	"github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// GroupScorer defines how to compute the group score from individual scores.
type GroupScorer string

const (
	// GroupScorerMax uses the best valid score for the configured direction.
	GroupScorerMax GroupScorer = "max"
	// GroupScorerSum uses the sum of scores in the group.
	GroupScorerSum GroupScorer = "sum"
	// GroupScorerAvg uses the average of scores in the group.
	GroupScorerAvg GroupScorer = "avg"
)

// GroupByOp groups rows by a field, keeps top N rows per group, and limits the number of groups.
// This operator is designed for grouping search scenarios.
//
// Parameters:
//   - groupByField: the field to group by
//   - groupSize: maximum rows per group (sorted by $score DESC)
//   - limit: maximum number of groups to return
//   - offset: number of groups to skip
//   - groupScorer: how to compute group score ("max", "sum", "avg")
//
// The operator adds a $group_score column. Scorers ignore null scores among
// retained rows and return null for a group with no valid score.
//
// Workflow example (groupByField="category", groupSize=2, limit=2, offset=0, scorer=max):
//
// Input:
//
//	| row | $id | $score | category |
//	|-----|-----|--------|----------|
//	|  0  | a1  |  0.9   | cat      |
//	|  1  | a2  |  0.7   | dog      |
//	|  2  | a3  |  0.8   | cat      |
//	|  3  | a4  |  0.6   | cat      |
//	|  4  | a5  |  0.85  | dog      |
//	|  5  | a6  |  0.5   | bird     |
//
// Step 1 - buildGroups: group rows by category
//
//	cat:  rowIndices=[0,2,3] scores=[0.9,0.8,0.6]
//	dog:  rowIndices=[1,4]   scores=[0.7,0.85]
//	bird: rowIndices=[5]     scores=[0.5]
//
// Step 2 - sort row indices by descending score and keep up to two per group
//
//	cat:  rowIndices=[0,2] scores=[0.9,0.8]  (row 3 removed)
//	dog:  rowIndices=[4,1] scores=[0.85,0.7] (reordered)
//	bird: rowIndices=[5]   scores=[0.5]
//
// Step 3 - computeGroupScore: scorer=max, take the highest score per group
//
//	cat:  groupScore=0.9
//	dog:  groupScore=0.85
//	bird: groupScore=0.5
//
// Step 4 - sort groups by groupScore DESC: cat(0.9) > dog(0.85) > bird(0.5)
//
// Step 5 - apply offset=0, limit=2: select cat and dog, bird is dropped
//
// Step 6 - expand selected groups into output with $group_score column:
//
//	| $id | $score | category | $group_score |
//	|-----|--------|----------|--------------|
//	| a1  |  0.9   | cat      | 0.9          |
//	| a3  |  0.8   | cat      | 0.9          |
//	| a5  |  0.85  | dog      | 0.85         |
//	| a2  |  0.7   | dog      | 0.85         |
type GroupByOp struct {
	BaseOp
	groupByField   string
	groupSize      int64
	limit          int64
	offset         int64
	groupScorer    GroupScorer
	sortDescending bool // true (default) means larger score = better match
}

// NewGroupByOp creates a new GroupByOp with default max scorer.
func NewGroupByOp(groupByField string, groupSize, limit, offset int64) *GroupByOp {
	return NewGroupByOpWithScorer(groupByField, groupSize, limit, offset, GroupScorerMax)
}

// SetSortDescending configures the sort direction for both within-group and
// cross-group ordering. true (the default) treats larger scores as better
// matches; false treats smaller scores as better matches — required for
// distance metrics (L2, HAMMING, JACCARD, ...) when scores are not normalized
// (e.g., weighted reranker on raw L2 distances).
//
// When sortDescending=false:
//   - within-group trim keeps the smallest groupSize rows (best matches)
//   - the Max scorer still picks the "best representative" (which is now the
//     smallest score after ASC sort)
//   - groups are ordered ASC by group score
//
// Returns the receiver to support builder-style chaining.
func (o *GroupByOp) SetSortDescending(sortDescending bool) *GroupByOp {
	o.sortDescending = sortDescending
	return o
}

// ValidateGroupScorer checks if the scorer is valid.
func ValidateGroupScorer(scorer GroupScorer) error {
	switch scorer {
	case GroupScorerMax, GroupScorerSum, GroupScorerAvg:
		return nil
	default:
		return merr.WrapErrParameterInvalidMsg("invalid group scorer %q, must be max/sum/avg", scorer)
	}
}

// NewGroupByOpWithScorer creates a new GroupByOp with specified scorer.
// Defaults to descending sort direction (larger score = better match);
// callers that need ASC ordering should chain SetSortDescending(false).
func NewGroupByOpWithScorer(groupByField string, groupSize, limit, offset int64, scorer GroupScorer) *GroupByOp {
	return &GroupByOp{
		BaseOp: BaseOp{
			inputs:  []string{groupByField, types.ScoreFieldName, types.IDFieldName},
			outputs: []string{GroupScoreFieldName},
		},
		groupByField:   groupByField,
		groupSize:      groupSize,
		limit:          limit,
		offset:         offset,
		groupScorer:    scorer,
		sortDescending: true,
	}
}

// GroupScoreFieldName is the name of the group score column added by GroupByOp.
const GroupScoreFieldName = "$group_score"

func (o *GroupByOp) Name() string { return "GroupBy" }

func (o *GroupByOp) String() string {
	return fmt.Sprintf("GroupBy(%s, groupSize=%d, limit=%d, offset=%d, scorer=%s)",
		o.groupByField, o.groupSize, o.limit, o.offset, o.groupScorer)
}

func (o *GroupByOp) Execute(ctx *types.FuncContext, input *DataFrame) (*OperatorResult, error) {
	if o.groupSize <= 0 {
		return nil, merr.WrapErrParameterInvalidMsg("group_by_op: group_size must be positive")
	}
	if o.offset < 0 || o.limit < 0 {
		return nil, merr.WrapErrServiceInternalMsg("group_by_op: negative internal limit or offset")
	}
	for _, name := range []string{o.groupByField, types.ScoreFieldName, types.IDFieldName} {
		if input.Column(name) == nil {
			return nil, merr.WrapErrServiceInternalMsg("group_by_op: column %q not found", name)
		}
	}
	selection := &RowSelection{Chunks: make([]ChunkSelection, input.NumChunks())}
	chunks := make([]arrow.Array, input.NumChunks())
	defer func() {
		for _, chunk := range chunks {
			if chunk != nil {
				chunk.Release()
			}
		}
	}()
	for i := range chunks {
		result, err := o.processChunk(ctx, input, i)
		if err != nil {
			return nil, err
		}
		selection.Chunks[i] = RowIndices(result.indices)
		chunks[i] = result.groupScores
	}
	col := arrow.NewChunked(arrow.PrimitiveTypes.Float32, chunks)
	return &OperatorResult{
		Selection: selection,
		Columns:   []NamedColumn{{Field: arrow.Field{Name: GroupScoreFieldName, Type: col.DataType(), Nullable: true}, Data: col}},
	}, nil
}

// chunkResult holds the result of processing a single chunk.
type chunkResult struct {
	indices     []int       // Row indices in output order
	groupScores arrow.Array // Group score for each output row
}

// processChunk processes a single chunk and returns the result.
func (o *GroupByOp) processChunk(ctx *types.FuncContext, input *DataFrame, chunkIdx int) (*chunkResult, error) {
	groupCol := input.Column(o.groupByField)
	scoreCol := input.Column(types.ScoreFieldName)
	idCol := input.Column(types.IDFieldName)
	if idCol == nil {
		return nil, merr.WrapErrServiceInternalMsg("group_by_op: column %q not found", types.IDFieldName)
	}

	groupChunk := groupCol.Chunk(chunkIdx)
	scoreChunk, ok := scoreCol.Chunk(chunkIdx).(*array.Float32)
	if !ok {
		return nil, merr.WrapErrServiceInternalMsg("group_by_op: score column chunk %d is not Float32", chunkIdx)
	}
	idChunk := idCol.Chunk(chunkIdx)

	// Sort row indices so that scores, IDs and validity always refer to the
	// same input row. Keep null rows available for later rescoring.
	groups := o.buildGroups(groupChunk)
	for _, g := range groups {
		sortRowIndices(g.rows, scoreChunk, idChunk, o.sortDescending)
		if int64(len(g.rows)) > o.groupSize {
			g.rows = g.rows[:o.groupSize]
		}
		g.firstID = getArrayValue(idChunk, g.rows[0])
		o.computeGroupScore(g, scoreChunk)
	}

	// Null scores rank last in either direction. Break ties by descending
	// group size and then ascending first ID.
	sort.SliceStable(groups, func(i, j int) bool {
		a, b := groups[i], groups[j]
		if a.valid != b.valid {
			return a.valid
		}
		if a.valid {
			if cmp := typeutil.ScalarCompare(a.score, b.score); cmp != 0 {
				if o.sortDescending {
					return cmp > 0
				}
				return cmp < 0
			}
		}
		if len(a.rows) != len(b.rows) {
			return len(a.rows) > len(b.rows)
		}
		return compareValues(a.firstID, b.firstID) < 0
	})

	// Apply offset and limit on groups.
	startGroup := min(o.offset, int64(len(groups)))
	endGroup := startGroup + min(o.limit, int64(len(groups))-startGroup)
	selectedGroups := groups[startGroup:endGroup]

	// Build output indices and group scores.
	var size int
	for _, g := range selectedGroups {
		size += len(g.rows)
	}
	indices := make([]int, 0, size)
	groupScoreBuilder := array.NewFloat32Builder(ctx.Pool())
	defer groupScoreBuilder.Release()
	groupScoreBuilder.Reserve(size)
	for _, g := range selectedGroups {
		indices = append(indices, g.rows...)
		for range g.rows {
			if g.valid {
				groupScoreBuilder.Append(g.score)
			} else {
				groupScoreBuilder.AppendNull()
			}
		}
	}

	return &chunkResult{
		indices:     indices,
		groupScores: groupScoreBuilder.NewArray(),
	}, nil
}

type group struct {
	rows    []int
	firstID any
	score   float32
	valid   bool
}

// buildGroups retains row order within each group and first appearance order
// across groups.
func (o *GroupByOp) buildGroups(groupChunk arrow.Array) []*group {
	groupMap := make(map[any]*group)
	var groups []*group
	for i := range groupChunk.Len() {
		key := getArrayValue(groupChunk, i)
		// Canonicalize floating keys for identity only. The selected rows
		// retain their original column values.
		switch value := key.(type) {
		case float32:
			key = typeutil.Float32ToSortableUint32(value)
		case float64:
			key = typeutil.Float64ToSortableUint64(value)
		}
		g := groupMap[key]
		if g == nil {
			g = &group{}
			groupMap[key] = g
			groups = append(groups, g)
		}
		g.rows = append(g.rows, i)
	}
	return groups
}

// Scores are sorted with nulls last. Only valid retained rows contribute to
// a group score. A group without a valid score has a null group score.
func (o *GroupByOp) computeGroupScore(g *group, scores *array.Float32) {
	if scores.IsNull(g.rows[0]) {
		return
	}
	g.valid = true
	if o.groupScorer != GroupScorerSum && o.groupScorer != GroupScorerAvg {
		// The first score is the best for the configured direction.
		g.score = scores.Value(g.rows[0])
		return
	}
	var count int
	for _, row := range g.rows {
		if scores.IsNull(row) {
			break
		}
		g.score += scores.Value(row)
		count++
	}
	if o.groupScorer == GroupScorerAvg {
		g.score /= float32(count)
	}
}

// NewGroupByOpFromRepr creates a GroupByOp from an OperatorRepr.
func NewGroupByOpFromRepr(repr *OperatorRepr) (Operator, error) {
	reader := types.NewParamReader("group_by_op", repr.Params)
	field, err := reader.String("field", true)
	if err != nil {
		return nil, err
	}
	if field == "" {
		return nil, merr.WrapErrParameterMissingMsg("group_by_op: field is required")
	}

	groupSize, err := reader.Int64("group_size", true, 0)
	if err != nil {
		return nil, err
	}
	if groupSize <= 0 {
		return nil, merr.WrapErrParameterInvalidMsg("group_by_op: group_size must be positive")
	}

	limit, err := reader.Int64("limit", true, 0)
	if err != nil {
		return nil, err
	}
	if limit <= 0 {
		return nil, merr.WrapErrParameterInvalidMsg("group_by_op: limit must be positive")
	}

	offset, err := reader.Int64("offset", false, 0)
	if err != nil {
		return nil, err
	}
	if offset < 0 {
		return nil, merr.WrapErrParameterInvalidMsg("group_by_op: offset must be non-negative")
	}

	scorer := GroupScorerMax
	scorerStr, err := reader.String("scorer", false)
	if err != nil {
		return nil, err
	}
	if scorerStr != "" {
		scorer = GroupScorer(scorerStr)
		if err := ValidateGroupScorer(scorer); err != nil {
			return nil, merr.Wrap(err, "group_by_op")
		}
	}

	return NewGroupByOpWithScorer(field, groupSize, limit, offset, scorer), nil
}

// compareValues compares two values for tiebreaking.
// Supports int64 and string (the two possible PK types in Milvus).
// Returns -1 if a < b, 0 if a == b, 1 if a > b.
func compareValues(a, b any) int {
	switch va := a.(type) {
	case int64:
		vb, ok := b.(int64)
		if !ok {
			return 0
		}
		if va < vb {
			return -1
		}
		if va > vb {
			return 1
		}
		return 0
	case string:
		vb, ok := b.(string)
		if !ok {
			return 0
		}
		return strings.Compare(va, vb)
	default:
		return 0
	}
}

func init() {
	MustRegisterOperator(types.OpTypeGroupBy, statelessOperatorFactory(NewGroupByOpFromRepr))
}
