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

package rewriter_test

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// ---------------------------------------------------------------------------
// Scheme C: Universal Structural Invariant Scanner & Metamorphic Helpers
// ---------------------------------------------------------------------------

type ecInvariantOpts struct {
	allowRawNaN        bool
	rawHasJSONContains bool
}

func ecHasRawJSONContains(e *planpb.Expr) bool {
	found := false
	ecWalkExpr(e, func(cur *planpb.Expr, _ bool, _ bool) {
		if jc := cur.GetJsonContainsExpr(); jc != nil &&
			jc.GetColumnInfo().GetDataType() == schemapb.DataType_JSON &&
			jc.GetOp() == planpb.JSONContainsExpr_Contains {
			found = true
		}
	})
	return found
}

func ecWalkExpr(e *planpb.Expr, visit func(node *planpb.Expr, isRoot bool, inCallArg bool)) {
	var walk func(cur *planpb.Expr, isRoot bool, inCallArg bool)
	walk = func(cur *planpb.Expr, isRoot bool, inCallArg bool) {
		if cur == nil {
			return
		}
		visit(cur, isRoot, inCallArg)
		switch real := cur.GetExpr().(type) {
		case *planpb.Expr_BinaryExpr:
			walk(real.BinaryExpr.GetLeft(), false, false)
			walk(real.BinaryExpr.GetRight(), false, false)
		case *planpb.Expr_UnaryExpr:
			walk(real.UnaryExpr.GetChild(), false, false)
		case *planpb.Expr_BinaryArithExpr:
			walk(real.BinaryArithExpr.GetLeft(), false, false)
			walk(real.BinaryArithExpr.GetRight(), false, false)
		case *planpb.Expr_CallExpr:
			for _, p := range real.CallExpr.GetFunctionParameters() {
				walk(p, false, true)
			}
		case *planpb.Expr_RandomSampleExpr:
			walk(real.RandomSampleExpr.GetPredicate(), false, false)
		case *planpb.Expr_MatchExpr:
			walk(real.MatchExpr.GetPredicate(), false, false)
		case *planpb.Expr_ElementFilterExpr:
			walk(real.ElementFilterExpr.GetPredicate(), false, false)
			walk(real.ElementFilterExpr.GetElementExpr(), false, false)
		}
	}
	walk(e, true, false)
}

func ecCheckGenericValuesSorted(t testing.TB, te *planpb.TermExpr, context string) {
	t.Helper()
	vals := te.GetValues()
	if len(vals) <= 1 {
		return
	}
	// Collect non-nil scalar values; homogeneous lists must be non-decreasing.
	nonNil := make([]*planpb.GenericValue, 0, len(vals))
	for _, v := range vals {
		if v != nil && v.GetVal() != nil {
			nonNil = append(nonNil, v)
		}
	}
	if len(nonNil) <= 1 {
		return
	}
	for i := 1; i < len(nonNil); i++ {
		prev, cur := nonNil[i-1], nonNil[i]
		switch p := prev.GetVal().(type) {
		case *planpb.GenericValue_BoolVal:
			if c, ok := cur.GetVal().(*planpb.GenericValue_BoolVal); ok {
				require.False(t, p.BoolVal && !c.BoolVal, "%s: unsorted bool TermExpr: %v", context, vals)
			}
		case *planpb.GenericValue_Int64Val:
			if c, ok := cur.GetVal().(*planpb.GenericValue_Int64Val); ok {
				require.LessOrEqual(t, p.Int64Val, c.Int64Val, "%s: unsorted int64 TermExpr: %v", context, vals)
			}
		case *planpb.GenericValue_FloatVal:
			if c, ok := cur.GetVal().(*planpb.GenericValue_FloatVal); ok {
				// NaN sorts last; finite values must be non-decreasing.
				if !math.IsNaN(c.FloatVal) {
					require.False(t, math.IsNaN(p.FloatVal), "%s: NaN before finite value in TermExpr: %v", context, vals)
					require.LessOrEqual(t, p.FloatVal, c.FloatVal, "%s: unsorted float TermExpr: %v", context, vals)
				}
			}
		case *planpb.GenericValue_StringVal:
			if c, ok := cur.GetVal().(*planpb.GenericValue_StringVal); ok {
				require.LessOrEqual(t, p.StringVal, c.StringVal, "%s: unsorted string TermExpr: %v", context, vals)
			}
		}
	}
}

func ecAssertNoNaNGenericValue(t testing.TB, gv *planpb.GenericValue, context string) {
	t.Helper()
	if gv == nil {
		return
	}
	switch v := gv.GetVal().(type) {
	case *planpb.GenericValue_FloatVal:
		require.False(t, math.IsNaN(v.FloatVal), "%s: unexpected NaN GenericValue", context)
	case *planpb.GenericValue_ArrayVal:
		for _, elem := range v.ArrayVal.GetArray() {
			ecAssertNoNaNGenericValue(t, elem, context)
		}
	}
}

// ecAssertExecInvariants checks AST-shape-independent execution invariants that
// ANY correct Milvus rewriter implementation must guarantee.
func ecAssertExecInvariants(t testing.TB, e *planpb.Expr, opts ecInvariantOpts, context string) {
	t.Helper()
	ecWalkExpr(e, func(cur *planpb.Expr, isRoot bool, inCallArg bool) {
		// 1. No residual ValueExpr(bool) outside CallExpr.FunctionParameters.
		if ve := cur.GetValueExpr(); ve != nil && !inCallArg {
			if _, isBool := ve.GetValue().GetVal().(*planpb.GenericValue_BoolVal); isBool {
				t.Fatalf("%s: residual ValueExpr(bool) outside CallExpr: %v", context, cur)
			}
		}
		// 2. TermExpr with !IsInField must have sorted values (including inside Match/ElementFilter).
		if te := cur.GetTermExpr(); te != nil && !te.GetIsInField() {
			ecCheckGenericValuesSorted(t, te, context)
			if !opts.allowRawNaN {
				for _, v := range te.GetValues() {
					ecAssertNoNaNGenericValue(t, v, context)
				}
			}
		}
		// 3. ElementFilterExpr and RandomSampleExpr may only appear at the root.
		if !isRoot && cur.GetElementFilterExpr() != nil {
			t.Fatalf("%s: nested ElementFilterExpr below root: %v", context, e)
		}
		if !isRoot && cur.GetRandomSampleExpr() != nil {
			t.Fatalf("%s: nested RandomSampleExpr below root: %v", context, e)
		}
		// 4. Whole-column ARRAY == [] / != [] must be lowered to array_length.
		if ue := cur.GetUnaryRangeExpr(); ue != nil {
			col := ue.GetColumnInfo()
			if col != nil &&
				col.GetDataType() == schemapb.DataType_Array &&
				len(col.GetNestedPath()) == 0 &&
				!col.GetIsElementLevel() &&
				(ue.GetOp() == planpb.OpType_Equal || ue.GetOp() == planpb.OpType_NotEqual) {
				if arr := ue.GetValue().GetArrayVal(); arr != nil && len(arr.GetArray()) == 0 {
					t.Fatalf("%s: unnormalized whole-array empty comparison: %v", context, ue)
				}
			}
			if !opts.allowRawNaN {
				ecAssertNoNaNGenericValue(t, ue.GetValue(), context)
			}
		}
		// 5. No NaN in ranges, sample factors, or GIS distances.
		if !opts.allowRawNaN {
			if br := cur.GetBinaryRangeExpr(); br != nil {
				ecAssertNoNaNGenericValue(t, br.GetLowerValue(), context)
				ecAssertNoNaNGenericValue(t, br.GetUpperValue(), context)
			}
			if ba := cur.GetBinaryArithOpEvalRangeExpr(); ba != nil {
				ecAssertNoNaNGenericValue(t, ba.GetRightOperand(), context)
				ecAssertNoNaNGenericValue(t, ba.GetValue(), context)
			}
			if rs := cur.GetRandomSampleExpr(); rs != nil {
				require.False(t, math.IsNaN(float64(rs.GetSampleFactor())), "%s: NaN SampleFactor", context)
			}
			if gis := cur.GetGisfunctionFilterExpr(); gis != nil {
				require.False(t, math.IsNaN(gis.GetDistance()), "%s: NaN GIS Distance", context)
			}
		}
		// 6. JSON json_contains must not be rewritten into ContainsAny/ContainsAll.
		if opts.rawHasJSONContains {
			if jc := cur.GetJsonContainsExpr(); jc != nil &&
				jc.GetColumnInfo().GetDataType() == schemapb.DataType_JSON {
				require.Equal(t, planpb.JSONContainsExpr_Contains, jc.GetOp(),
					"%s: JSON json_contains was illegally rewritten to %v", context, jc.GetOp())
			}
		}
	})
}

func ecSwapAndOr(e *planpb.Expr) *planpb.Expr {
	if e == nil {
		return nil
	}
	cp := proto.Clone(e).(*planpb.Expr)
	switch real := cp.GetExpr().(type) {
	case *planpb.Expr_BinaryExpr:
		left := ecSwapAndOr(real.BinaryExpr.GetLeft())
		right := ecSwapAndOr(real.BinaryExpr.GetRight())
		if real.BinaryExpr.GetOp() == planpb.BinaryExpr_LogicalAnd ||
			real.BinaryExpr.GetOp() == planpb.BinaryExpr_LogicalOr {
			real.BinaryExpr.Left = right
			real.BinaryExpr.Right = left
		} else {
			real.BinaryExpr.Left = left
			real.BinaryExpr.Right = right
		}
	case *planpb.Expr_UnaryExpr:
		real.UnaryExpr.Child = ecSwapAndOr(real.UnaryExpr.GetChild())
	case *planpb.Expr_MatchExpr:
		real.MatchExpr.Predicate = ecSwapAndOr(real.MatchExpr.GetPredicate())
	case *planpb.Expr_ElementFilterExpr:
		real.ElementFilterExpr.Predicate = ecSwapAndOr(real.ElementFilterExpr.GetPredicate())
		real.ElementFilterExpr.ElementExpr = ecSwapAndOr(real.ElementFilterExpr.GetElementExpr())
	case *planpb.Expr_RandomSampleExpr:
		real.RandomSampleExpr.Predicate = ecSwapAndOr(real.RandomSampleExpr.GetPredicate())
	}
	return cp
}

func ecAssertSameEval(t testing.TB, baseline, candidate *planpb.Expr, rows []ecRow, label string) {
	t.Helper()
	for _, row := range rows {
		want := ecEvalTopLevel(t, baseline, row)
		got := ecEvalTopLevel(t, candidate, row)
		if !ecEqualTopResult(want, got) {
			t.Fatalf("%s mismatch on row %q: want=%+v got=%+v\nbaseline:  %v\ncandidate: %v",
				label, row.name, want, got, baseline, candidate)
		}
		if !got.hasElem {
			reordered := ecEvalReordered(t, candidate, row)
			if reordered != got.doc {
				t.Fatalf("%s reordered eval mismatch on row %q: direct=%v reordered=%v\ncandidate: %v",
					label, row.name, got.doc, reordered, candidate)
			}
		}
	}
}
