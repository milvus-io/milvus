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
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/rewriter"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// ---------------------------------------------------------------------------
// Direct AST builders for [AST] edge cases
// ---------------------------------------------------------------------------

func ecInt64Val(v int64) *planpb.GenericValue {
	return &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: v}}
}

func ecFloatVal(v float64) *planpb.GenericValue {
	return &planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{FloatVal: v}}
}

func ecBoolVal(v bool) *planpb.GenericValue {
	return &planpb.GenericValue{Val: &planpb.GenericValue_BoolVal{BoolVal: v}}
}

func ecStrVal(v string) *planpb.GenericValue {
	return &planpb.GenericValue{Val: &planpb.GenericValue_StringVal{StringVal: v}}
}

func ecUnaryEq(col *planpb.ColumnInfo, val *planpb.GenericValue) *planpb.Expr {
	return &planpb.Expr{
		Expr: &planpb.Expr_UnaryRangeExpr{
			UnaryRangeExpr: &planpb.UnaryRangeExpr{
				ColumnInfo: col,
				Op:         planpb.OpType_Equal,
				Value:      val,
			},
		},
	}
}

func ecUnaryNe(col *planpb.ColumnInfo, val *planpb.GenericValue) *planpb.Expr {
	return &planpb.Expr{
		Expr: &planpb.Expr_UnaryRangeExpr{
			UnaryRangeExpr: &planpb.UnaryRangeExpr{
				ColumnInfo: col,
				Op:         planpb.OpType_NotEqual,
				Value:      val,
			},
		},
	}
}

func ecAnd(l, r *planpb.Expr) *planpb.Expr {
	return &planpb.Expr{
		Expr: &planpb.Expr_BinaryExpr{
			BinaryExpr: &planpb.BinaryExpr{Op: planpb.BinaryExpr_LogicalAnd, Left: l, Right: r},
		},
	}
}

func ecOr(l, r *planpb.Expr) *planpb.Expr {
	return &planpb.Expr{
		Expr: &planpb.Expr_BinaryExpr{
			BinaryExpr: &planpb.BinaryExpr{Op: planpb.BinaryExpr_LogicalOr, Left: l, Right: r},
		},
	}
}

func ecNot(child *planpb.Expr) *planpb.Expr {
	return &planpb.Expr{
		Expr: &planpb.Expr_UnaryExpr{
			UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: child},
		},
	}
}

func ecTerm(col *planpb.ColumnInfo, isInField bool, vals ...*planpb.GenericValue) *planpb.Expr {
	return &planpb.Expr{
		Expr: &planpb.Expr_TermExpr{
			TermExpr: &planpb.TermExpr{
				ColumnInfo: col,
				Values:     vals,
				IsInField:  isInField,
			},
		},
	}
}

func ecAssertCoversAll3VL(t testing.TB, e *planpb.Expr, rows []ecRow, label string) {
	t.Helper()
	var hasTrue, hasFalse, hasUnknown bool
	for _, row := range rows {
		switch ecEvalExpr(t, e, row) {
		case ecTriTrue:
			hasTrue = true
		case ecTriFalse:
			hasFalse = true
		case ecTriUnknown:
			hasUnknown = true
		}
	}
	require.True(t, hasTrue, "%s: torture corpus must exercise TRUE", label)
	require.True(t, hasFalse, "%s: torture corpus must exercise FALSE", label)
	require.True(t, hasUnknown, "%s: torture corpus must exercise UNKNOWN", label)
}

func ecRunDirectASTCase(t *testing.T, tc ecCase, helper *typeutil.SchemaHelper, rows []ecRow) {
	t.Helper()
	colFloat := &planpb.ColumnInfo{FieldId: ecFieldFloat32, DataType: schemapb.DataType_Float}
	colInt := &planpb.ColumnInfo{FieldId: ecFieldInt64, DataType: schemapb.DataType_Int64}
	colBool := &planpb.ColumnInfo{FieldId: ecFieldBool, DataType: schemapb.DataType_Bool}
	colVarChar := &planpb.ColumnInfo{FieldId: ecFieldVarChar, DataType: schemapb.DataType_VarChar}
	colArrInt := &planpb.ColumnInfo{FieldId: ecFieldArrayInt, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64}
	colTenant := &planpb.ColumnInfo{FieldId: ecFieldTenant, DataType: schemapb.DataType_Int64}
	colPrice := &planpb.ColumnInfo{FieldId: ecFieldPrice, DataType: schemapb.DataType_Int64}

	switch tc.ID {
	case "C04-17":
		in := &planpb.Expr{
			Expr: &planpb.Expr_CallExpr{
				CallExpr: &planpb.CallExpr{
					FunctionName: "fn",
					FunctionParameters: []*planpb.Expr{
						{Expr: &planpb.Expr_ValueExpr{ValueExpr: &planpb.ValueExpr{Value: ecBoolVal(true)}}},
					},
				},
			},
		}
		for _, opt := range []bool{false, true} {
			out := ecRewriteExpr(t, in, opt)
			ce := out.GetCallExpr()
			require.NotNil(t, ce, "opt=%v", opt)
			require.Len(t, ce.GetFunctionParameters(), 1)
			ve := ce.GetFunctionParameters()[0].GetValueExpr()
			require.NotNil(t, ve, "opt=%v: CallExpr bool parameter must stay ValueExpr(bool)", opt)
			require.True(t, ve.GetValue().GetBoolVal())
			ecAssertExecInvariants(t, out, ecInvariantOpts{}, fmt.Sprintf("%s(opt=%v)", tc.ID, opt))
		}
	case "C08-28":
		in := ecOr(ecUnaryEq(colFloat, ecFloatVal(1.0)), ecUnaryEq(colFloat, ecFloatVal(math.NaN())))
		ecVerifyASTEquiv(t, tc.ID, in, rows, true)
	case "C08-29":
		in := ecOr(ecOr(ecUnaryEq(colFloat, ecFloatVal(1.0)), ecUnaryEq(colFloat, ecFloatVal(2.0))), ecUnaryEq(colFloat, ecFloatVal(math.NaN())))
		ecVerifyASTEquiv(t, tc.ID, in, rows, true)
	case "C08-30":
		in := ecAnd(ecUnaryNe(colFloat, ecFloatVal(1.0)), ecUnaryNe(colFloat, ecFloatVal(math.NaN())))
		ecVerifyASTEquiv(t, tc.ID, in, rows, true)
	case "C08-31":
		in := ecTerm(colFloat, false, ecFloatVal(1.0), ecFloatVal(math.NaN()))
		ecVerifyASTEquiv(t, tc.ID, in, rows, true)
	case "C08-32":
		in := ecTerm(colFloat, false, ecFloatVal(math.NaN()), ecFloatVal(math.NaN()))
		ecVerifyASTEquiv(t, tc.ID, in, rows, true)
	case "C08-33":
		in := ecNot(ecTerm(colFloat, false, ecFloatVal(math.NaN()), ecFloatVal(math.NaN())))
		ecVerifyASTEquiv(t, tc.ID, in, rows, true)
	case "C10-01":
		in := ecTerm(colArrInt, true, ecInt64Val(42))
		for _, opt := range []bool{false, true} {
			out := ecRewriteExpr(t, in, opt)
			te := out.GetTermExpr()
			require.NotNil(t, te, "opt=%v: IsInField=true single-value must NOT rewrite to UnaryRangeExpr", opt)
			require.True(t, te.GetIsInField())
			ecAssertSameEval(t, in, out, rows, fmt.Sprintf("%s(opt=%v)", tc.ID, opt))
		}
	case "C10-02":
		in := ecNot(ecTerm(colArrInt, true, ecInt64Val(42)))
		for _, opt := range []bool{false, true} {
			out := ecRewriteExpr(t, in, opt)
			ue := out.GetUnaryExpr()
			require.NotNil(t, ue, "opt=%v: NOT(TermExpr{IsInField:true}) must NOT rewrite to !=", opt)
			require.NotNil(t, ue.GetChild().GetTermExpr())
			require.True(t, ue.GetChild().GetTermExpr().GetIsInField())
			ecAssertSameEval(t, in, out, rows, fmt.Sprintf("%s(opt=%v)", tc.ID, opt))
		}
	case "C10-03":
		in := ecAnd(ecTerm(colArrInt, true, ecInt64Val(1)), ecTerm(colArrInt, true, ecInt64Val(2)))
		for _, opt := range []bool{false, true} {
			out := ecRewriteExpr(t, in, opt)
			require.False(t, rewriter.IsAlwaysFalseExpr(out), "opt=%v: IsInField=true AND must NOT intersect to AlwaysFalse", opt)
			ecAssertSameEval(t, in, out, rows, fmt.Sprintf("%s(opt=%v)", tc.ID, opt))
		}
	case "C10-04":
		in := ecTerm(colInt, false, ecInt64Val(0), nil, ecInt64Val(0), ecInt64Val(5))
		ecVerifyASTEquiv(t, tc.ID, in, rows, false)
	case "C10-05":
		in := ecTerm(colBool, false, nil, ecBoolVal(false), ecBoolVal(true))
		ecVerifyASTEquiv(t, tc.ID, in, rows, false)
	case "C10-06":
		in := ecTerm(colVarChar, false, nil, ecStrVal(""), ecStrVal("a"))
		ecVerifyASTEquiv(t, tc.ID, in, rows, false)
	case "C12-09":
		in := &planpb.Expr{
			Expr: &planpb.Expr_UnaryRangeExpr{
				UnaryRangeExpr: &planpb.UnaryRangeExpr{
					ColumnInfo: &planpb.ColumnInfo{
						FieldId:     ecFieldArrayNested,
						DataType:    schemapb.DataType_Array,
						ElementType: schemapb.DataType_Array,
						NestedPath:  []string{"0"},
					},
					Op:    planpb.OpType_Equal,
					Value: &planpb.GenericValue{Val: &planpb.GenericValue_ArrayVal{ArrayVal: &planpb.Array{}}},
				},
			},
		}
		for _, opt := range []bool{false, true} {
			out := ecRewriteExpr(t, in, opt)
			ur := out.GetUnaryRangeExpr()
			require.NotNil(t, ur, "opt=%v: subscripted array == [] must NOT rewrite to array_length", opt)
			require.Nil(t, out.GetBinaryArithOpEvalRangeExpr(), "opt=%v", opt)
			require.Equal(t, planpb.OpType_Equal, ur.GetOp(), "opt=%v", opt)
			require.NotNil(t, ur.GetColumnInfo(), "opt=%v", opt)
			require.Equal(t, ecFieldArrayNested, ur.GetColumnInfo().GetFieldId(), "opt=%v", opt)
			require.Equal(t, schemapb.DataType_Array, ur.GetColumnInfo().GetDataType(), "opt=%v", opt)
			require.Equal(t, schemapb.DataType_Array, ur.GetColumnInfo().GetElementType(), "opt=%v", opt)
			require.Equal(t, []string{"0"}, ur.GetColumnInfo().GetNestedPath(), "opt=%v", opt)
			require.False(t, ur.GetColumnInfo().GetIsElementLevel(), "opt=%v", opt)
			require.NotNil(t, ur.GetValue().GetArrayVal(), "opt=%v", opt)
			require.Empty(t, ur.GetValue().GetArrayVal().GetArray(), "opt=%v", opt)
			require.True(t, proto.Equal(in, out), "opt=%v: negative-control AST payload must be preserved verbatim", opt)
			ecAssertExecInvariants(t, out, ecInvariantOpts{}, fmt.Sprintf("%s(opt=%v)", tc.ID, opt))
			ecAssertSameEval(t, in, out, rows, fmt.Sprintf("%s(opt=%v)", tc.ID, opt))
			ecAssertSameEval(t, ecNot(in), ecNot(out), rows, fmt.Sprintf("%s_neg(opt=%v)", tc.ID, opt))
			ecAssertCoversAll3VL(t, out, rows, fmt.Sprintf("%s(opt=%v)", tc.ID, opt))
		}
	case "C12-10":
		in := &planpb.Expr{
			Expr: &planpb.Expr_MatchExpr{
				MatchExpr: &planpb.MatchExpr{
					StructName: "struct_arr",
					MatchType:  planpb.MatchType_MatchAny,
					Predicate: &planpb.Expr{
						Expr: &planpb.Expr_UnaryRangeExpr{
							UnaryRangeExpr: &planpb.UnaryRangeExpr{
								ColumnInfo: &planpb.ColumnInfo{
									FieldId:        ecStructSubArrField,
									DataType:       schemapb.DataType_Array,
									ElementType:    schemapb.DataType_Int64,
									IsElementLevel: true,
								},
								Op:    planpb.OpType_Equal,
								Value: &planpb.GenericValue{Val: &planpb.GenericValue_ArrayVal{ArrayVal: &planpb.Array{}}},
							},
						},
					},
				},
			},
		}
		for _, opt := range []bool{false, true} {
			out := ecRewriteExpr(t, in, opt)
			m := out.GetMatchExpr()
			require.NotNil(t, m, "opt=%v", opt)
			require.Equal(t, "struct_arr", m.GetStructName(), "opt=%v", opt)
			require.Equal(t, planpb.MatchType_MatchAny, m.GetMatchType(), "opt=%v", opt)
			ur := m.GetPredicate().GetUnaryRangeExpr()
			require.NotNil(t, ur, "opt=%v: element-level array == [] must NOT rewrite to array_length", opt)
			require.Nil(t, m.GetPredicate().GetBinaryArithOpEvalRangeExpr(), "opt=%v", opt)
			require.Equal(t, planpb.OpType_Equal, ur.GetOp(), "opt=%v", opt)
			require.NotNil(t, ur.GetColumnInfo(), "opt=%v", opt)
			require.Equal(t, ecStructSubArrField, ur.GetColumnInfo().GetFieldId(), "opt=%v", opt)
			require.Equal(t, schemapb.DataType_Array, ur.GetColumnInfo().GetDataType(), "opt=%v", opt)
			require.Equal(t, schemapb.DataType_Int64, ur.GetColumnInfo().GetElementType(), "opt=%v", opt)
			require.True(t, ur.GetColumnInfo().GetIsElementLevel(), "opt=%v", opt)
			require.Empty(t, ur.GetColumnInfo().GetNestedPath(), "opt=%v", opt)
			require.NotNil(t, ur.GetValue().GetArrayVal(), "opt=%v", opt)
			require.Empty(t, ur.GetValue().GetArrayVal().GetArray(), "opt=%v", opt)
			require.True(t, proto.Equal(in, out), "opt=%v: negative-control AST payload must be preserved verbatim", opt)
			ecAssertExecInvariants(t, out, ecInvariantOpts{}, fmt.Sprintf("%s(opt=%v)", tc.ID, opt))
			ecAssertSameEval(t, in, out, rows, fmt.Sprintf("%s(opt=%v)", tc.ID, opt))
			ecAssertSameEval(t, ecNot(in), ecNot(out), rows, fmt.Sprintf("%s_neg(opt=%v)", tc.ID, opt))
			ecAssertCoversAll3VL(t, out, rows, fmt.Sprintf("%s(opt=%v)", tc.ID, opt))
		}
	case "C15-10":
		// Verify parser/rewriter keeps random_sample out of illegal OR factoring.
		in := ecOr(
			&planpb.Expr{Expr: &planpb.Expr_RandomSampleExpr{RandomSampleExpr: &planpb.RandomSampleExpr{
				SampleFactor: 0.1,
				Predicate:    ecUnaryEq(colTenant, ecInt64Val(7)),
			}}},
			ecAnd(ecUnaryEq(colTenant, ecInt64Val(7)), &planpb.Expr{
				Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
					ColumnInfo: colPrice, Op: planpb.OpType_GreaterThan, Value: ecInt64Val(100),
				}},
			}),
		)
		out := ecRewriteExpr(t, in, true)
		ecAssertSameEval(t, in, out, rows, tc.ID)
	case "C15-11":
		// Parsing `(tenant == 7 && element_filter(...)) || (tenant == 7 && price > 100)`
		// must be rejected because element_filter cannot live inside OR.
		_, _, err := ecParsePlan(t, helper, tc.Expr, nil, true, false)
		require.Error(t, err, "%s: element_filter inside OR must be rejected", tc.ID)
	case "C15-13":
		in := ecOr(
			ecAnd(ecTerm(colArrInt, true, ecInt64Val(1)), ecUnaryEq(colTenant, ecInt64Val(7))),
			ecAnd(ecTerm(colArrInt, true, ecInt64Val(1)), &planpb.Expr{
				Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
					ColumnInfo: colPrice, Op: planpb.OpType_GreaterThan, Value: ecInt64Val(100),
				}},
			}),
		)
		ecVerifyASTEquiv(t, tc.ID, in, rows, false)
	default:
		t.Fatalf("unhandled ast_invariant case %s", tc.ID)
	}
}

func ecVerifyASTEquiv(t *testing.T, id string, in *planpb.Expr, rows []ecRow, allowRawNaN bool) {
	t.Helper()
	for _, opt := range []bool{false, true} {
		out := ecRewriteExpr(t, in, opt)
		ecAssertSameEval(t, in, out, rows, fmt.Sprintf("%s(opt=%v)", id, opt))
		ecAssertExecInvariants(t, out, ecInvariantOpts{allowRawNaN: allowRawNaN}, fmt.Sprintf("%s(opt=%v)", id, opt))
		if opt {
			again := ecRewriteExpr(t, out, true)
			ecAssertSameEval(t, out, again, rows, fmt.Sprintf("%s(idempotent)", id))
		}
	}
}
