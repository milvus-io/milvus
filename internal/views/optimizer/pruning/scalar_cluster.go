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

package pruning

import (
	"math"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/exprutil"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type evalClusterGroup struct {
	groupID       int64
	hasGroupState bool
	isNullGroup   bool
	scalarRange   *clusteringpb.ScalarGroupRange
}

func isClusterIndexPruneEnabled() bool {
	if p := paramtable.GetIfInitialized(); p != nil {
		if p.QueryNodeCfg.EnableClusterIndexPrune.GetValue() != "" {
			return p.QueryNodeCfg.EnableClusterIndexPrune.GetAsBool()
		}
	}
	return true
}

// buildEvalClusterGroups indexes BOTH active Scalar groups (from snapshot.GetScalar().GetRanges(),
// falling back to GroupState.GetScalarRange()) AND draining Scalar groups (disable_version > 0,
// from GroupState.GetScalarRange()), as well as Vector/Scalar pure-NULL is_null_group entries.
func buildEvalClusterGroups(snapshot *clusteringpb.ClusterStatsSnapshot, isScalar bool) []evalClusterGroup {
	activeRanges := make(map[int64]*clusteringpb.ScalarGroupRange)
	if isScalar && snapshot.GetScalar() != nil {
		for _, r := range snapshot.GetScalar().GetRanges() {
			if r != nil && r.GetGroupId() > 0 {
				activeRanges[r.GetGroupId()] = r
			}
		}
	}

	rawGroups := snapshot.GetGroups()
	out := make([]evalClusterGroup, 0, max(len(rawGroups), len(activeRanges)))
	seen := make(map[int64]bool, len(rawGroups))
	for _, g := range rawGroups {
		if g == nil || g.GetGroupId() <= 0 {
			continue
		}
		gid := g.GetGroupId()
		seen[gid] = true
		var sr *clusteringpb.ScalarGroupRange
		if isScalar {
			if g.GetDisableVersion() == 0 {
				sr = activeRanges[gid]
				if sr == nil {
					sr = g.GetScalarRange()
				}
			} else {
				// Draining groups (disable_version > 0) are omitted from active Scalar.Ranges
				// and carry their frozen scalar_range directly on GroupState.
				sr = g.GetScalarRange()
			}
		}
		out = append(out, evalClusterGroup{
			groupID:       gid,
			hasGroupState: true,
			isNullGroup:   g.GetIsNullGroup(),
			scalarRange:   sr,
		})
	}
	if isScalar && snapshot.GetScalar() != nil {
		for _, r := range snapshot.GetScalar().GetRanges() {
			if r != nil && r.GetGroupId() > 0 && !seen[r.GetGroupId()] {
				seen[r.GetGroupId()] = true
				out = append(out, evalClusterGroup{
					groupID:     r.GetGroupId(),
					scalarRange: r,
				})
			}
		}
	}
	return out
}

// PruneScalarClusterGroups evaluates a search or query filter expression against ALL
// GroupState entries in a ClusterStatsSnapshot (active disable_version == 0, draining
// disable_version > 0, and pure-NULL is_null_group) and returns the set of group_ids that
// are PROVABLY DISJOINT from the predicate and safe to prune in Phase 1:
//   - Scalar Cluster Index: range/equality/IN/Bool(!=) pruning across active + draining ranges + IS [NOT] NULL pruning via GroupState.IsNullGroup.
//   - Vector Cluster Index: IS NULL pruning (keeps only GroupState.IsNullGroup == true)
//     and IS NOT NULL pruning (prunes pure-NULL is_null_group).
//
// Any unrecognized expression, type mismatch, or predicate on another field falls back
// conservatively (returns nil) so queries never suffer false negatives.
func PruneScalarClusterGroups(
	schema *schemapb.CollectionSchema,
	snapshot *clusteringpb.ClusterStatsSnapshot,
	search *internalpb.SearchRequest,
	retrieve *internalpb.RetrieveRequest,
) map[int64]bool {
	if !isClusterIndexPruneEnabled() || schema == nil || snapshot == nil {
		return nil
	}
	isScalar := clusterutil.IsScalarSnapshot(snapshot)
	isVector := clusterutil.IsVectorSnapshot(snapshot)
	if !isScalar && !isVector {
		return nil
	}
	groups := buildEvalClusterGroups(snapshot, isScalar)
	if len(groups) == 0 {
		return nil
	}
	fieldID := snapshot.GetScope().GetFieldId()
	field := typeutil.GetFieldByID(schema, fieldID)
	if field == nil || field.GetDataType() != snapshot.GetDataType() {
		return nil
	}

	var planBytes []byte
	if search != nil {
		planBytes = search.GetSerializedExprPlan()
	} else if retrieve != nil {
		planBytes = retrieve.GetSerializedExprPlan()
	}
	if len(planBytes) == 0 {
		return nil
	}
	plan := &planpb.PlanNode{}
	if proto.Unmarshal(planBytes, plan) != nil {
		return nil
	}
	expr, err := exprutil.ParseExprFromPlan(plan)
	if err != nil || expr == nil {
		return nil
	}

	mayMatch := evalClusterGroupExpr(expr, fieldID, field.GetDataType(), isScalar, isVector, groups)
	if len(mayMatch) != len(groups) {
		return nil
	}
	var pruned map[int64]bool
	for i, keep := range mayMatch {
		if !keep && groups[i].groupID > 0 {
			if pruned == nil {
				pruned = make(map[int64]bool)
			}
			pruned[groups[i].groupID] = true
		}
	}
	return pruned
}

func allTrueMask(n int) []bool {
	out := make([]bool, n)
	for i := range out {
		out[i] = true
	}
	return out
}

func genericValueToValueField(dtype schemapb.DataType, gv *planpb.GenericValue) (*schemapb.ValueField, bool) {
	if gv == nil || gv.GetVal() == nil {
		return nil, false
	}
	switch dtype {
	case schemapb.DataType_Bool:
		v, ok := gv.GetVal().(*planpb.GenericValue_BoolVal)
		if !ok {
			return nil, false
		}
		return &schemapb.ValueField{Data: &schemapb.ValueField_BoolData{BoolData: v.BoolVal}}, true
	case schemapb.DataType_Int8:
		v, ok := gv.GetVal().(*planpb.GenericValue_Int64Val)
		if !ok || v.Int64Val < math.MinInt8 || v.Int64Val > math.MaxInt8 {
			return nil, false
		}
		return &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: int32(v.Int64Val)}}, true
	case schemapb.DataType_Int16:
		v, ok := gv.GetVal().(*planpb.GenericValue_Int64Val)
		if !ok || v.Int64Val < math.MinInt16 || v.Int64Val > math.MaxInt16 {
			return nil, false
		}
		return &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: int32(v.Int64Val)}}, true
	case schemapb.DataType_Int32:
		v, ok := gv.GetVal().(*planpb.GenericValue_Int64Val)
		if !ok || v.Int64Val < math.MinInt32 || v.Int64Val > math.MaxInt32 {
			return nil, false
		}
		return &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: int32(v.Int64Val)}}, true
	case schemapb.DataType_Int64:
		v, ok := gv.GetVal().(*planpb.GenericValue_Int64Val)
		if !ok {
			return nil, false
		}
		return &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: v.Int64Val}}, true
	case schemapb.DataType_Timestamptz:
		v, ok := gv.GetVal().(*planpb.GenericValue_Int64Val)
		if !ok {
			return nil, false
		}
		return &schemapb.ValueField{Data: &schemapb.ValueField_TimestamptzData{TimestamptzData: v.Int64Val}}, true
	case schemapb.DataType_Float:
		switch v := gv.GetVal().(type) {
		case *planpb.GenericValue_FloatVal:
			if math.IsNaN(v.FloatVal) {
				return nil, false
			}
			return &schemapb.ValueField{Data: &schemapb.ValueField_FloatData{FloatData: float32(v.FloatVal)}}, true
		case *planpb.GenericValue_Int64Val:
			return &schemapb.ValueField{Data: &schemapb.ValueField_FloatData{FloatData: float32(v.Int64Val)}}, true
		}
	case schemapb.DataType_Double:
		switch v := gv.GetVal().(type) {
		case *planpb.GenericValue_FloatVal:
			if math.IsNaN(v.FloatVal) {
				return nil, false
			}
			return &schemapb.ValueField{Data: &schemapb.ValueField_DoubleData{DoubleData: v.FloatVal}}, true
		case *planpb.GenericValue_Int64Val:
			return &schemapb.ValueField{Data: &schemapb.ValueField_DoubleData{DoubleData: float64(v.Int64Val)}}, true
		}
	case schemapb.DataType_VarChar, schemapb.DataType_String:
		v, ok := gv.GetVal().(*planpb.GenericValue_StringVal)
		if !ok {
			return nil, false
		}
		return &schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: v.StringVal}}, true
	}
	return nil, false
}

func rangeContainsValue(dtype schemapb.DataType, r *clusteringpb.ScalarGroupRange, v *schemapb.ValueField) bool {
	if r == nil {
		return true
	}
	if lb := r.GetLowerBound(); lb != nil && lb.GetData() != nil {
		c, err := clusterutil.CompareValueFields(dtype, v, lb)
		if err != nil {
			return true
		}
		if c < 0 || (c == 0 && !r.GetIncludeLower()) {
			return false
		}
	}
	if ub := r.GetUpperBound(); ub != nil && ub.GetData() != nil {
		c, err := clusterutil.CompareValueFields(dtype, v, ub)
		if err != nil {
			return true
		}
		if c > 0 || (c == 0 && !r.GetIncludeUpper()) {
			return false
		}
	}
	return true
}

func isSinglePointClosedRangeEqualTo(dtype schemapb.DataType, r *clusteringpb.ScalarGroupRange, v *schemapb.ValueField) bool {
	if r == nil || !r.GetIncludeLower() || !r.GetIncludeUpper() {
		return false
	}
	lb := r.GetLowerBound()
	ub := r.GetUpperBound()
	if lb == nil || lb.GetData() == nil || ub == nil || ub.GetData() == nil {
		return false
	}
	cBounds, err1 := clusterutil.CompareValueFields(dtype, lb, ub)
	if err1 != nil || cBounds != 0 {
		return false
	}
	cVal, err2 := clusterutil.CompareValueFields(dtype, lb, v)
	return err2 == nil && cVal == 0
}

func evalBoolEquality(groups []evalClusterGroup, target bool) []bool {
	val := &schemapb.ValueField{Data: &schemapb.ValueField_BoolData{BoolData: target}}
	out := make([]bool, len(groups))
	for i, g := range groups {
		if g.hasGroupState && g.isNullGroup {
			continue
		}
		out[i] = rangeContainsValue(schemapb.DataType_Bool, g.scalarRange, val)
	}
	return out
}

// evalClusterGroupExpr computes a conservative per-group `mayMatch` bitmask (true = must keep).
// Soundness invariant: any predicate on another field, unrecognized op, NaN, or integer overflow
// returns allTrueMask(n) so Phase-1 pruning can never introduce false negatives.
func evalClusterGroupExpr(
	exprPb *planpb.Expr,
	fieldID int64,
	dtype schemapb.DataType,
	isScalar, isVector bool,
	groups []evalClusterGroup,
) []bool {
	n := len(groups)
	if exprPb == nil {
		return allTrueMask(n)
	}
	switch exp := exprPb.GetExpr().(type) {
	case *planpb.Expr_BinaryExpr:
		left := evalClusterGroupExpr(exp.BinaryExpr.GetLeft(), fieldID, dtype, isScalar, isVector, groups)
		right := evalClusterGroupExpr(exp.BinaryExpr.GetRight(), fieldID, dtype, isScalar, isVector, groups)
		out := make([]bool, n)
		switch exp.BinaryExpr.GetOp() {
		case planpb.BinaryExpr_LogicalAnd:
			for i := range n {
				out[i] = left[i] && right[i]
			}
			return out
		case planpb.BinaryExpr_LogicalOr:
			for i := range n {
				out[i] = left[i] || right[i]
			}
			return out
		default:
			return allTrueMask(n)
		}

	case *planpb.Expr_ColumnExpr:
		if isScalar && dtype == schemapb.DataType_Bool && exp.ColumnExpr.GetInfo().GetFieldId() == fieldID {
			return evalBoolEquality(groups, true)
		}
		return allTrueMask(n)

	case *planpb.Expr_UnaryExpr:
		if isScalar && dtype == schemapb.DataType_Bool && exp.UnaryExpr.GetOp() == planpb.UnaryExpr_Not {
			if col, ok := exp.UnaryExpr.GetChild().GetExpr().(*planpb.Expr_ColumnExpr); ok &&
				col.ColumnExpr.GetInfo().GetFieldId() == fieldID {
				return evalBoolEquality(groups, false)
			}
		}
		return allTrueMask(n)

	case *planpb.Expr_NullExpr:
		ne := exp.NullExpr
		if ne.GetColumnInfo().GetFieldId() != fieldID {
			return allTrueMask(n)
		}
		switch ne.GetOp() {
		case planpb.NullExpr_IsNull:
			out := make([]bool, n)
			for i, g := range groups {
				out[i] = !g.hasGroupState || g.isNullGroup
			}
			return out
		case planpb.NullExpr_IsNotNull:
			out := allTrueMask(n)
			for i, g := range groups {
				if g.isNullGroup {
					out[i] = false
				}
			}
			return out
		default:
			return allTrueMask(n)
		}

	case *planpb.Expr_UnaryRangeExpr:
		if !isScalar {
			return allTrueMask(n)
		}
		ure := exp.UnaryRangeExpr
		if ure.GetColumnInfo().GetFieldId() != fieldID {
			return allTrueMask(n)
		}
		val, ok := genericValueToValueField(dtype, ure.GetValue())
		if !ok {
			return allTrueMask(n)
		}
		out := make([]bool, n)
		switch ure.GetOp() {
		case planpb.OpType_Equal:
			for i, g := range groups {
				if g.hasGroupState && g.isNullGroup {
					continue
				}
				out[i] = rangeContainsValue(dtype, g.scalarRange, val)
			}
			return out
		case planpb.OpType_NotEqual:
			if dtype == schemapb.DataType_Bool {
				bv, bok := val.GetData().(*schemapb.ValueField_BoolData)
				if !bok {
					return allTrueMask(n)
				}
				return evalBoolEquality(groups, !bv.BoolData)
			}
			for i, g := range groups {
				if g.hasGroupState && g.isNullGroup {
					continue
				}
				out[i] = !isSinglePointClosedRangeEqualTo(dtype, g.scalarRange, val)
			}
			return out
		case planpb.OpType_LessThan:
			for i, g := range groups {
				if g.hasGroupState && g.isNullGroup {
					continue
				}
				r := g.scalarRange
				lb := r.GetLowerBound()
				if r == nil || lb == nil || lb.GetData() == nil {
					out[i] = true
					continue
				}
				c, err := clusterutil.CompareValueFields(dtype, lb, val)
				out[i] = err != nil || c < 0
			}
			return out
		case planpb.OpType_LessEqual:
			for i, g := range groups {
				if g.hasGroupState && g.isNullGroup {
					continue
				}
				r := g.scalarRange
				lb := r.GetLowerBound()
				if r == nil || lb == nil || lb.GetData() == nil {
					out[i] = true
					continue
				}
				c, err := clusterutil.CompareValueFields(dtype, lb, val)
				out[i] = err != nil || c < 0 || (c == 0 && r.GetIncludeLower())
			}
			return out
		case planpb.OpType_GreaterThan:
			for i, g := range groups {
				if g.hasGroupState && g.isNullGroup {
					continue
				}
				r := g.scalarRange
				ub := r.GetUpperBound()
				if r == nil || ub == nil || ub.GetData() == nil {
					out[i] = true
					continue
				}
				c, err := clusterutil.CompareValueFields(dtype, ub, val)
				out[i] = err != nil || c > 0
			}
			return out
		case planpb.OpType_GreaterEqual:
			for i, g := range groups {
				if g.hasGroupState && g.isNullGroup {
					continue
				}
				r := g.scalarRange
				ub := r.GetUpperBound()
				if r == nil || ub == nil || ub.GetData() == nil {
					out[i] = true
					continue
				}
				c, err := clusterutil.CompareValueFields(dtype, ub, val)
				out[i] = err != nil || c > 0 || (c == 0 && r.GetIncludeUpper())
			}
			return out
		default:
			return allTrueMask(n)
		}

	case *planpb.Expr_BinaryRangeExpr:
		if !isScalar {
			return allTrueMask(n)
		}
		bre := exp.BinaryRangeExpr
		if bre.GetColumnInfo().GetFieldId() != fieldID {
			return allTrueMask(n)
		}
		lower, okL := genericValueToValueField(dtype, bre.GetLowerValue())
		upper, okU := genericValueToValueField(dtype, bre.GetUpperValue())
		if !okL || !okU {
			return allTrueMask(n)
		}
		if c, err := clusterutil.CompareValueFields(dtype, lower, upper); err != nil {
			return allTrueMask(n)
		} else if c > 0 || (c == 0 && (!bre.GetLowerInclusive() || !bre.GetUpperInclusive())) {
			return make([]bool, n) // empty query range
		}
		out := make([]bool, n)
		for i, g := range groups {
			if g.hasGroupState && g.isNullGroup {
				continue
			}
			r := g.scalarRange
			if r == nil {
				out[i] = true
				continue
			}
			keep := true
			if ub := r.GetUpperBound(); ub != nil && ub.GetData() != nil {
				c, err := clusterutil.CompareValueFields(dtype, lower, ub)
				if err == nil && (c > 0 || (c == 0 && (!bre.GetLowerInclusive() || !r.GetIncludeUpper()))) {
					keep = false
				}
			}
			if keep {
				if lb := r.GetLowerBound(); lb != nil && lb.GetData() != nil {
					c, err := clusterutil.CompareValueFields(dtype, lb, upper)
					if err == nil && (c > 0 || (c == 0 && (!r.GetIncludeLower() || !bre.GetUpperInclusive()))) {
						keep = false
					}
				}
			}
			out[i] = keep
		}
		return out

	case *planpb.Expr_TermExpr:
		if !isScalar {
			return allTrueMask(n)
		}
		te := exp.TermExpr
		if te.GetColumnInfo().GetFieldId() != fieldID {
			return allTrueMask(n)
		}
		vals := make([]*schemapb.ValueField, 0, len(te.GetValues()))
		for _, gv := range te.GetValues() {
			v, ok := genericValueToValueField(dtype, gv)
			if !ok {
				return allTrueMask(n)
			}
			vals = append(vals, v)
		}
		out := make([]bool, n)
		for i, g := range groups {
			if g.hasGroupState && g.isNullGroup {
				continue
			}
			if g.scalarRange == nil {
				if len(vals) > 0 {
					out[i] = true
				}
				continue
			}
			for _, v := range vals {
				if rangeContainsValue(dtype, g.scalarRange, v) {
					out[i] = true
					break
				}
			}
		}
		return out

	default:
		return allTrueMask(n)
	}
}
