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
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// PruneScalarClusterGroups evaluates a search or query predicate against a Scalar
// Cluster Index snapshot's ordered full-domain ranges and returns the set of
// group_ids that are PROVABLY DISJOINT from the predicate and safe to prune in Phase 1.
// Any unrecognized expression, type mismatch, or predicate on another field falls back
// conservatively (returns an empty pruned map) so queries never suffer false negatives.
func PruneScalarClusterGroups(
	schema *schemapb.CollectionSchema,
	snapshot *clusteringpb.ClusterStatsSnapshot,
	search *internalpb.SearchRequest,
	retrieve *internalpb.RetrieveRequest,
) map[int64]bool {
	if schema == nil || snapshot == nil || !clusterutil.IsScalarSnapshot(snapshot) {
		return nil
	}
	ranges := snapshot.GetScalar().GetRanges()
	if len(ranges) == 0 {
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

	mayMatch := evalScalarClusterExpr(expr, fieldID, field.GetDataType(), ranges)
	if len(mayMatch) != len(ranges) {
		return nil
	}
	var pruned map[int64]bool
	for i, keep := range mayMatch {
		if !keep {
			if pruned == nil {
				pruned = make(map[int64]bool)
			}
			pruned[ranges[i].GetGroupId()] = true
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

// evalScalarClusterExpr computes a conservative per-range `mayMatch` bitmask (true = must keep).
// Soundness invariant: any predicate on another field, unrecognized op, NaN, or integer overflow
// returns allTrueMask(n) so Phase-1 pruning can never introduce false negatives.
func evalScalarClusterExpr(exprPb *planpb.Expr, fieldID int64, dtype schemapb.DataType, ranges []*clusteringpb.ScalarGroupRange) []bool {
	n := len(ranges)
	if exprPb == nil {
		return allTrueMask(n)
	}
	switch exp := exprPb.GetExpr().(type) {
	case *planpb.Expr_BinaryExpr:
		left := evalScalarClusterExpr(exp.BinaryExpr.GetLeft(), fieldID, dtype, ranges)
		right := evalScalarClusterExpr(exp.BinaryExpr.GetRight(), fieldID, dtype, ranges)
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

	case *planpb.Expr_UnaryRangeExpr:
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
			for i, r := range ranges {
				out[i] = rangeContainsValue(dtype, r, val)
			}
			return out
		case planpb.OpType_LessThan:
			for i, r := range ranges {
				lb := r.GetLowerBound()
				if lb == nil || lb.GetData() == nil {
					out[i] = true
					continue
				}
				c, err := clusterutil.CompareValueFields(dtype, lb, val)
				out[i] = err != nil || c < 0
			}
			return out
		case planpb.OpType_LessEqual:
			for i, r := range ranges {
				lb := r.GetLowerBound()
				if lb == nil || lb.GetData() == nil {
					out[i] = true
					continue
				}
				c, err := clusterutil.CompareValueFields(dtype, lb, val)
				out[i] = err != nil || c < 0 || (c == 0 && r.GetIncludeLower())
			}
			return out
		case planpb.OpType_GreaterThan:
			for i, r := range ranges {
				ub := r.GetUpperBound()
				if ub == nil || ub.GetData() == nil {
					out[i] = true
					continue
				}
				c, err := clusterutil.CompareValueFields(dtype, ub, val)
				out[i] = err != nil || c > 0
			}
			return out
		case planpb.OpType_GreaterEqual:
			for i, r := range ranges {
				ub := r.GetUpperBound()
				if ub == nil || ub.GetData() == nil {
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
		} else if c > 0 || (c == 0 && !(bre.GetLowerInclusive() && bre.GetUpperInclusive())) {
			return make([]bool, n) // empty query range
		}
		// Range r is disjoint from query [lower, upper] iff query.lower lies strictly past r.ub
		// (or touches r.ub without both sides inclusive), or symmetrically r.lb lies past query.upper.
		out := make([]bool, n)
		for i, r := range ranges {
			keep := true
			if ub := r.GetUpperBound(); ub != nil && ub.GetData() != nil {
				c, err := clusterutil.CompareValueFields(dtype, lower, ub)
				if err == nil && (c > 0 || (c == 0 && !(bre.GetLowerInclusive() && r.GetIncludeUpper()))) {
					keep = false
				}
			}
			if keep {
				if lb := r.GetLowerBound(); lb != nil && lb.GetData() != nil {
					c, err := clusterutil.CompareValueFields(dtype, lb, upper)
					if err == nil && (c > 0 || (c == 0 && !(r.GetIncludeLower() && bre.GetUpperInclusive()))) {
						keep = false
					}
				}
			}
			out[i] = keep
		}
		return out

	case *planpb.Expr_TermExpr:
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
		for i, r := range ranges {
			for _, v := range vals {
				if rangeContainsValue(dtype, r, v) {
					out[i] = true
					break
				}
			}
		}
		return out

	case *planpb.Expr_NullExpr:
		ne := exp.NullExpr
		if ne.GetColumnInfo().GetFieldId() != fieldID {
			return allTrueMask(n)
		}
		// Only `IS NULL` can prune ranges (keeping buckets with contains_null=true); `IS NOT NULL`
		// must conservatively keep all buckets since a contains_null bucket also holds non-null rows.
		if ne.GetOp() == planpb.NullExpr_IsNull {
			out := make([]bool, n)
			for i, r := range ranges {
				out[i] = r.GetContainsNull()
			}
			return out
		}
		return allTrueMask(n)

	default:
		return allTrueMask(n)
	}
}
