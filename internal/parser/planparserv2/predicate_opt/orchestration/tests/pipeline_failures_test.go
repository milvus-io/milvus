package tests

import (
	"fmt"
	"math"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration/internal/testutil"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Import/export refusals retain the entire source; early failures never reach validation.
func TestPipelineCapabilityFailureFallback(t *testing.T) {
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "age", DataType: schemapb.DataType_Int64},
		{FieldID: 101, Name: "score", DataType: schemapb.DataType_Double},
	}})
	require.NoError(t, err)
	arithmetic := func(op planpb.ArithOpType) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_BinaryArithOpEvalRangeExpr{BinaryArithOpEvalRangeExpr: &planpb.BinaryArithOpEvalRangeExpr{
			ColumnInfo: &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64}, ArithOp: op, RightOperand: testutil.Integer(0), Op: planpb.OpType_GreaterThan, Value: testutil.Integer(1),
		}}}
	}
	for _, tc := range []struct {
		name, stage, detail string
		source              *planpb.Expr
	}{
		{"unsupported arm", "import", "type inference", &planpb.Expr{}},
		{"typed scope", "import", "path or scope", &planpb.Expr{Expr: &planpb.Expr_NullExpr{NullExpr: &planpb.NullExpr{ColumnInfo: &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64, NestedPath: []string{"x"}}, Op: planpb.NullExpr_IsNull}}}},
		{"division zero", "export", "division or modulus by zero", arithmetic(planpb.ArithOpType_Div)},
		{"modulus zero", "export", "division or modulus by zero", arithmetic(planpb.ArithOpType_Mod)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before, err := proto.Marshal(tc.source)
			require.NoError(t, err)
			validations := 0
			validate := func(*planpb.Expr) error { validations++; return nil }
			candidate, err := orchestration.Optimize(tc.source, helper, validate)
			require.Nil(t, candidate)
			require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
			require.Equal(t, merr.Code(merr.ErrServiceUnimplemented), merr.Code(err))
			require.ErrorContains(t, err, "predicate orchestration: "+tc.stage)
			require.ErrorContains(t, err, tc.detail)
			if tc.stage == "export" {
				var exportErr *expressions.ExpressionError
				require.ErrorAs(t, err, &exportErr)
				require.Equal(t, expressions.UnsupportedExpression, exportErr.Category())
			}
			require.Same(t, tc.source, orchestration.Apply(tc.source, helper, validate))
			require.Zero(t, validations)
			after, err := proto.Marshal(tc.source)
			require.NoError(t, err)
			require.Equal(t, before, after)
		})
	}
}

// Both missing and ambiguous overloads carry ErrServiceUnimplemented. Only the
// missing category may become opaque; ambiguity must fail the whole attempt.
func TestPipelineMissingVersusAmbiguousOverload(t *testing.T) {
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{})
	require.NoError(t, err)
	name := fu.NewFunctionName("milvus", "audit_overload")
	parameter := declarations.NewParameterizedTypeSignature(semantics.Int64Type, nil, false)
	generic := declarations.NewFunctionDeclaration(name, declarations.NewDeclarationSignature([]*declarations.TypeSignature{parameter}, parameter), "", utils.Optional[fu.BuiltInFunctionName]{}, utils.Optional[fu.OperatorType]{}, []fu.NullPolicy{fu.PropagateNull})
	fixed := functions.DeclarationFromMetadata(name, functions.NewFunctionMetadata(functions.NewFunctionSignature([]*semantics.Type{semantics.Int64Type}, semantics.Int64Type), "", utils.Optional[fu.BuiltInFunctionName]{}, utils.Optional[fu.OperatorType]{}, []fu.NullPolicy{fu.PropagateNull}))
	source := &planpb.Expr{Expr: &planpb.Expr_CallExpr{CallExpr: &planpb.CallExpr{FunctionName: "audit_overload", FunctionParameters: []*planpb.Expr{{Expr: &planpb.Expr_ValueExpr{ValueExpr: &planpb.ValueExpr{Value: testutil.Integer(7)}}}}}}}
	for _, ambiguous := range []bool{false, true} {
		t.Run(fmt.Sprintf("ambiguous_%t", ambiguous), func(t *testing.T) {
			var defs []declarations.FunctionDeclaration
			if ambiguous {
				defs = []declarations.FunctionDeclaration{generic, fixed}
			}
			ctx := fc.NewFunctionContext(fc.NewFunctionCatalog(defs), nil)
			patch := mockey.Mock(runtime.SharedFunctionContext).Return(ctx).Build()
			defer patch.UnPatch()
			validations := 0
			validate := func(*planpb.Expr) error { validations++; return nil }
			before := proto.Clone(source)
			candidate, err := orchestration.Optimize(source, helper, validate)
			if ambiguous {
				require.Nil(t, candidate)
				require.ErrorContains(t, err, "predicate orchestration: import")
				require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
				var catalogErr *fc.CatalogError
				require.ErrorAs(t, err, &catalogErr)
				require.Equal(t, fc.AmbiguousLookup, catalogErr.Category())
				require.Same(t, source, orchestration.Apply(source, helper, validate))
				require.Zero(t, validations)
			} else {
				require.NoError(t, err)
				require.Same(t, source, candidate)
				require.Equal(t, 1, validations)
			}
			require.True(t, proto.Equal(before, source))
		})
	}
}

// User-supplied NaN comparisons reach validation, without mutating their source.
func TestPipelineNaNComparisonAdmission(t *testing.T) {
	for _, dataType := range []schemapb.DataType{schemapb.DataType_Float, schemapb.DataType_Double} {
		for _, nullable := range []bool{false, true} {
			helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{FieldID: 101, Name: "score", DataType: dataType, Nullable: nullable},
			}})
			require.NoError(t, err)
			for _, op := range []planpb.OpType{planpb.OpType_Equal, planpb.OpType_NotEqual, planpb.OpType_LessThan, planpb.OpType_LessEqual, planpb.OpType_GreaterThan, planpb.OpType_GreaterEqual} {
				for _, arithmetic := range []bool{false, true} {
					column := &planpb.ColumnInfo{FieldId: 101, DataType: dataType, Nullable: nullable}
					value := &planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{FloatVal: math.Float64frombits(0x7ff8000000000042)}}
					source := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{ColumnInfo: column, Op: op, Value: value}}}
					if arithmetic {
						source = &planpb.Expr{Expr: &planpb.Expr_BinaryArithOpEvalRangeExpr{BinaryArithOpEvalRangeExpr: &planpb.BinaryArithOpEvalRangeExpr{
							ColumnInfo: column, ArithOp: planpb.ArithOpType_Add, Op: op, Value: value,
							RightOperand: &planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{FloatVal: 1}},
						}}}
					}
					before, err := proto.Marshal(source)
					require.NoError(t, err)
					validations := 0
					candidate, err := orchestration.Optimize(source, helper, func(e *planpb.Expr) error {
						validations++
						if arithmetic {
							require.Equal(t, op, e.GetBinaryArithOpEvalRangeExpr().GetOp())
							require.True(t, math.IsNaN(e.GetBinaryArithOpEvalRangeExpr().GetValue().GetFloatVal()))
						} else {
							require.Equal(t, op, e.GetUnaryRangeExpr().GetOp())
							require.True(t, math.IsNaN(e.GetUnaryRangeExpr().GetValue().GetFloatVal()))
						}
						return nil
					})
					require.NoError(t, err)
					require.NotNil(t, candidate)
					require.Equal(t, 1, validations)
					after, err := proto.Marshal(source)
					require.NoError(t, err)
					require.Equal(t, before, after)
				}
			}
		}
	}
}
