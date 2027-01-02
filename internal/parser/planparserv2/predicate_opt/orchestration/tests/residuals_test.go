package tests

import (
	"fmt"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration/internal/testutil"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/translation"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Checks native residual shapes and three-valued results without legacy preprocessing.
func TestGeneratedResiduals(t *testing.T) {
	for _, nullable := range []bool{false, true} {
		t.Run(fmt.Sprint(nullable), func(t *testing.T) {
			helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "f", DataType: schemapb.DataType_Int64, Nullable: nullable},
				{FieldID: 101, Name: "x", DataType: schemapb.DataType_Int64, Nullable: nullable},
			}})
			require.NoError(t, err)
			atom := func(id int64, op planpb.OpType, v int64) *planpb.Expr {
				e := testutil.FactoringComparison(id, v)
				e.GetUnaryRangeExpr().Op = op
				e.GetUnaryRangeExpr().ColumnInfo.Nullable = nullable
				return e
			}
			eq := func(v int64) *planpb.Expr { return atom(101, planpb.OpType_Equal, v) }
			term := func(vs ...int64) *planpb.Expr {
				n := &planpb.TermExpr{ColumnInfo: &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Int64, Nullable: nullable}}
				for _, v := range vs {
					n.Values = append(n.Values, testutil.Integer(v))
				}
				return &planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: n}}
			}
			f := atom(100, planpb.OpType_Equal, 1)
			and := func(a, b *planpb.Expr) *planpb.Expr {
				return testutil.FactoringLogical(planpb.BinaryExpr_LogicalAnd, a, b)
			}
			or := func(a, b *planpb.Expr) *planpb.Expr {
				return testutil.FactoringLogical(planpb.BinaryExpr_LogicalOr, a, b)
			}
			cases := []struct {
				name         string
				source, want *planpb.Expr
			}{
				{"equal_union", or(and(f, eq(1)), and(f, eq(2))), and(f, term(1, 2))},
				{"nested_chains", or(and(f, or(eq(1), eq(2))), and(f, eq(3))), and(f, and(atom(101, planpb.OpType_GreaterEqual, 1), atom(101, planpb.OpType_LessEqual, 3)))},
				{"in_intersection", and(or(f, term(1, 2)), or(f, term(2, 3))), or(f, eq(2))},
				{"range_union", or(and(f, atom(101, planpb.OpType_GreaterThan, 1)), and(f, atom(101, planpb.OpType_GreaterThan, 3))), and(f, atom(101, planpb.OpType_GreaterEqual, 2))},
				{"range_intersection", and(or(f, atom(101, planpb.OpType_GreaterThan, 1)), or(f, atom(101, planpb.OpType_GreaterThan, 3))), or(f, atom(101, planpb.OpType_GreaterEqual, 4))},
			}
			if !nullable {
				cases = append(cases, struct {
					name         string
					source, want *planpb.Expr
				}{"contradiction_cleanup", and(or(f, eq(1)), or(f, eq(2))), f})
			} else {
				cases = append(cases, struct {
					name         string
					source, want *planpb.Expr
				}{"nullable_contradiction_retained", and(or(f, eq(1)), or(f, eq(2))), or(f, and(eq(1), eq(2)))})
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					before := proto.Clone(tc.source)
					result, err := orchestration.Optimize(tc.source, helper, func(*planpb.Expr) error { return nil })
					require.NoError(t, err)
					require.True(t, proto.Equal(tc.want, result), "want %s\ngot %s", tc.want, result)
					require.True(t, proto.Equal(before, tc.source))
					translator := translation.NewTranslator(helper, runtime.SharedFunctionContext())
					input, err := translator.FromExpr(tc.source, semantics.BoolType)
					require.NoError(t, err)
					output, err := translator.FromExpr(result, semantics.BoolType)
					require.NoError(t, err)
					require.True(t, input.Type().Equal(output.Type()))
					for _, fv := range []int64{0, 1, 2} {
						for _, xv := range []int64{0, 1, 2, 3, 4} {
							for mask := 0; mask < 4; mask++ {
								if !nullable && mask != 0 {
									continue
								}
								row := map[int64]int64{100: fv, 101: xv}
								if mask&1 != 0 {
									delete(row, 100)
								}
								if mask&2 != 0 {
									delete(row, 101)
								}
								require.Equal(t, residualTruth(t, tc.source, row), residualTruth(t, result, row))
							}
						}
					}
				})
			}
			t.Run("template_residuals", func(t *testing.T) {
				a, b := eq(1), eq(2)
				a.GetUnaryRangeExpr().TemplateVariableName = "a"
				b.GetUnaryRangeExpr().TemplateVariableName = "b"
				result, err := orchestration.Optimize(or(and(f, a), and(f, b)), helper, func(*planpb.Expr) error { return nil })
				require.NoError(t, err)
				plain := proto.Clone(result).(*planpb.Expr)
				clearTemplateMetadata(plain.ProtoReflect())
				require.True(t, proto.Equal(and(f, term(1, 2)), plain), "%s", result)
			})
		})
	}
}

// Uses 0/1/2 for false/unknown/true; absent columns represent SQL NULL.
func residualTruth(t *testing.T, e *planpb.Expr, row map[int64]int64) int {
	t.Helper()
	if b := e.GetBinaryExpr(); b != nil {
		l, r := residualTruth(t, b.Left, row), residualTruth(t, b.Right, row)
		if b.Op == planpb.BinaryExpr_LogicalAnd {
			return min(l, r)
		}
		return max(l, r)
	}
	if a := e.GetUnaryRangeExpr(); a != nil {
		v, ok := row[a.ColumnInfo.FieldId]
		if !ok {
			return 1
		}
		match := false
		switch a.Op {
		case planpb.OpType_Equal:
			match = v == a.Value.GetInt64Val()
		case planpb.OpType_GreaterThan:
			match = v > a.Value.GetInt64Val()
		case planpb.OpType_GreaterEqual:
			match = v >= a.Value.GetInt64Val()
		case planpb.OpType_LessEqual:
			match = v <= a.Value.GetInt64Val()
		default:
			t.Fatalf("unsupported operator %v", a.Op)
		}
		if match {
			return 2
		}
		return 0
	}
	if a := e.GetTermExpr(); a != nil {
		v, ok := row[a.ColumnInfo.FieldId]
		if !ok {
			return 1
		}
		for _, c := range a.Values {
			if c.GetInt64Val() == v {
				return 2
			}
		}
		return 0
	}
	t.Fatalf("unsupported residual oracle input: %s", e)
	return 0
}

// Scalar merging can expose a new shared IN factor; the finite schedule deliberately does not refactor it.
func TestResidualMergeExposesLaterFactoring(t *testing.T) {
	f, g := testutil.FactoringComparison(100, 1), testutil.FactoringComparison(103, 1)
	a, b := testutil.FactoringComparison(101, 1), testutil.FactoringComparison(101, 2)
	term := &planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: &planpb.TermExpr{ColumnInfo: &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Int64, Nullable: true}, Values: []*planpb.GenericValue{testutil.Integer(1), testutil.Integer(2)}}}}
	and := func(a, b *planpb.Expr) *planpb.Expr {
		return testutil.FactoringLogical(planpb.BinaryExpr_LogicalAnd, a, b)
	}
	or := func(a, b *planpb.Expr) *planpb.Expr {
		return testutil.FactoringLogical(planpb.BinaryExpr_LogicalOr, a, b)
	}
	source := or(or(and(f, a), and(f, b)), and(g, term))
	once, err := orchestration.Optimize(source, testutil.FactoringSchema(t), func(*planpb.Expr) error { return nil })
	require.NoError(t, err)
	require.True(t, proto.Equal(or(and(f, term), and(g, term)), once), "%s", once)
	twice, err := orchestration.Optimize(once, testutil.FactoringSchema(t), func(*planpb.Expr) error { return nil })
	require.NoError(t, err)
	require.True(t, proto.Equal(and(term, or(f, g)), twice), "%s", twice)
}

// Validation rejection after successful residual merging must retain the complete original source.
func TestGeneratedResidualValidationFallback(t *testing.T) {
	f := testutil.FactoringComparison(100, 1)
	source := testutil.FactoringLogical(planpb.BinaryExpr_LogicalOr,
		testutil.FactoringLogical(planpb.BinaryExpr_LogicalAnd, f, testutil.FactoringComparison(101, 1)),
		testutil.FactoringLogical(planpb.BinaryExpr_LogicalAnd, f, testutil.FactoringComparison(101, 2)))
	before := proto.Clone(source)
	rejected := errors.New("residual candidate rejected")
	validate := func(candidate *planpb.Expr) error {
		require.Len(t, candidate.GetBinaryExpr().Right.GetTermExpr().Values, 2)
		return rejected
	}
	result, err := orchestration.Optimize(source, testutil.FactoringSchema(t), validate)
	require.Nil(t, result)
	require.ErrorIs(t, err, rejected)
	require.Same(t, source, orchestration.Apply(source, testutil.FactoringSchema(t), validate))
	require.True(t, proto.Equal(before, source))
}
