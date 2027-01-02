package translation

import (
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	functioncontext "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/type_analysis"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Inline and child operands retain the native consuming context through nested translation.
func TestReferenceContextHandoff(t *testing.T) {
	column := &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64}
	ref := &planpb.Expr{Expr: &planpb.Expr_ColumnExpr{ColumnExpr: &planpb.ColumnExpr{Info: column}}}
	value := semantics.NewInteger(semantics.Int64Type, 23).GetGenericValue()
	literal := &planpb.Expr{Expr: &planpb.Expr_ValueExpr{ValueExpr: &planpb.ValueExpr{Value: value}}}
	for name, context := range map[string]*planpb.Expr{
		"unary child":  {Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: ref}}},
		"binary child": {Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: planpb.BinaryExpr_LogicalAnd, Left: ref, Right: ref}}},

		"unary range":           {Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{ColumnInfo: column, Op: planpb.OpType_GreaterThan, Value: value}}},
		"binary range":          {Expr: &planpb.Expr_BinaryRangeExpr{BinaryRangeExpr: &planpb.BinaryRangeExpr{ColumnInfo: column, LowerValue: value, UpperValue: value}}},
		"term":                  {Expr: &planpb.Expr_TermExpr{TermExpr: &planpb.TermExpr{ColumnInfo: column, Values: []*planpb.GenericValue{value}}}},
		"null":                  {Expr: &planpb.Expr_NullExpr{NullExpr: &planpb.NullExpr{ColumnInfo: column, Op: planpb.NullExpr_IsNull}}},
		"compare":               {Expr: &planpb.Expr_CompareExpr{CompareExpr: &planpb.CompareExpr{LeftColumnInfo: column, RightColumnInfo: column, Op: planpb.OpType_Equal}}},
		"arithmetic comparison": {Expr: &planpb.Expr_BinaryArithOpEvalRangeExpr{BinaryArithOpEvalRangeExpr: &planpb.BinaryArithOpEvalRangeExpr{ColumnInfo: column, ArithOp: planpb.ArithOpType_Add, Op: planpb.OpType_GreaterThan, RightOperand: value, Value: value}}},
		"arithmetic child":      {Expr: &planpb.Expr_BinaryArithExpr{BinaryArithExpr: &planpb.BinaryArithExpr{Left: ref, Right: literal, Op: planpb.ArithOpType_Add}}},
		"call child":            {Expr: &planpb.Expr_CallExpr{CallExpr: &planpb.CallExpr{FunctionName: "predicate", FunctionParameters: []*planpb.Expr{ref}}}},
	} {
		t.Run(name, func(t *testing.T) {
			source := &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: context}}}
			translator := NewTranslator(&typeutil.SchemaHelper{}, functioncontext.NewFunctionContext(functioncontext.NewFunctionCatalog(nil), nil))
			stopped := merr.Wrap(merr.ErrServiceUnimplemented, "stop at reference boundary")
			called := false
			var expectedScope *expressions.FieldScopeId
			patch := mockey.Mock((*Translator).translateReference).To(func(receiver *Translator, got *planpb.ColumnInfo, _ *semantics.Type, consuming translatorContext) (expressions.Expression, error) {
				called = true
				require.NotNil(t, receiver.inference)
				require.Same(t, column, got)
				require.Same(t, context, consuming.expr)
				if expectedScope == nil {
					require.Nil(t, consuming.fieldScopeId)
				} else {
					require.Same(t, expectedScope, consuming.fieldScopeId)
				}
				return nil, stopped
			}).Build()
			defer patch.UnPatch()
			result, err := translator.FromExpr(source, semantics.BoolType)
			require.Nil(t, result)
			require.ErrorIs(t, err, stopped)
			require.True(t, called)
			expectedScope = new(expressions.FieldScopeId)
			attempt := *translator
			attempt.inference = &type_analysis.TypeInference{}
			require.NoError(t, attempt.inference.Infer(source))
			called = false
			_, err = attempt.fromExpr(source, semantics.BoolType, translatorContext{fieldScopeId: expectedScope})
			require.ErrorIs(t, err, stopped)
			require.True(t, called)
			require.Nil(t, translator.inference)
		})
	}
}

// Shared native columns keep independent resolved types at their consuming contexts.
func TestResolvedContextHandoff(t *testing.T) {
	column := &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_JSON, NestedPath: []string{"p"}}
	numeric := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{ColumnInfo: column, Op: planpb.OpType_GreaterThan, Value: semantics.NewInteger(semantics.Int64Type, 23).GetGenericValue()}}}
	textual := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{ColumnInfo: column, Op: planpb.OpType_Equal, Value: &planpb.GenericValue{Val: &planpb.GenericValue_StringVal{StringVal: "a"}}}}}
	translator := NewTranslator(&typeutil.SchemaHelper{}, functioncontext.NewFunctionContext(functioncontext.NewFunctionCatalog(nil), nil))
	stopped := merr.Wrap(merr.ErrServiceUnimplemented, "stop before JSON admission")
	visited := []*planpb.Expr{}
	patch := mockey.Mock((*Translator).translateReference).To(func(receiver *Translator, got *planpb.ColumnInfo, _ *semantics.Type, context translatorContext) (expressions.Expression, error) {
		require.Same(t, column, got)
		typ, found := receiver.inference.ResolvedType(got, context.expr)
		require.True(t, found)
		require.True(t, typ.Nullable())
		if context.expr == numeric {
			require.True(t, typ.IsUnion())
		} else {
			require.Same(t, textual, context.expr)
			require.True(t, typ.Equal(semantics.NewVarCharType(nil, true)))
		}
		visited = append(visited, context.expr)
		return nil, stopped
	}).Build()
	defer patch.UnPatch()
	for _, context := range []*planpb.Expr{numeric, textual} {
		result, err := translator.FromExpr(context, semantics.BoolType)
		require.Nil(t, result)
		require.ErrorIs(t, err, stopped)
	}
	require.Equal(t, []*planpb.Expr{numeric, textual}, visited)
}

// Public imports infer once each, including nested trees and reuse after failure.
func TestInferencePerImport(t *testing.T) {
	firstColumn := &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_JSON, NestedPath: []string{"first"}}
	secondColumn := &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_JSON, NestedPath: []string{"second"}}
	first := &planpb.Expr{Expr: &planpb.Expr_ExistsExpr{ExistsExpr: &planpb.ExistsExpr{Info: firstColumn}}}
	second := &planpb.Expr{Expr: &planpb.Expr_ExistsExpr{ExistsExpr: &planpb.ExistsExpr{Info: secondColumn}}}
	nested := &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: planpb.BinaryExpr_LogicalAnd, Left: first, Right: second}}}
	unresolved := &planpb.Expr{Expr: &planpb.Expr_CallExpr{CallExpr: &planpb.CallExpr{FunctionName: "unknown", FunctionParameters: []*planpb.Expr{{Expr: &planpb.Expr_ColumnExpr{ColumnExpr: &planpb.ColumnExpr{Info: firstColumn}}}}}}}
	translator := referenceTranslator(t)
	var attempts []*type_analysis.TypeInference
	var inputs []*planpb.Expr
	var patch *mockey.Mocker
	patch = mockey.Mock((*type_analysis.TypeInference).Infer).To(func(analysis *type_analysis.TypeInference, source *planpb.Expr) error {
		attempts = append(attempts, analysis)
		inputs = append(inputs, source)
		// Avoid executing a relocated ARM64 stack check through Mockey's Origin.
		patch.UnPatch()
		defer patch.Patch()
		return analysis.Infer(source)
	}).Build()
	defer patch.UnPatch()
	for _, source := range []*planpb.Expr{nested, nested, unresolved, second} {
		result, err := translator.FromExpr(source, semantics.BoolType)
		if source == unresolved {
			require.Nil(t, result)
			require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
			require.ErrorContains(t, err, "predicate translation: type inference")
		} else {
			require.NoError(t, err)
			exported, err := result.ToExpr()
			require.NoError(t, err)
			require.True(t, proto.Equal(source, exported))
		}
		require.Nil(t, translator.inference)
	}
	require.Equal(t, []*planpb.Expr{nested, nested, unresolved, second}, inputs)
	require.Len(t, attempts, 4)
	for i := range attempts {
		for j := 0; j < i; j++ {
			require.NotSame(t, attempts[j], attempts[i])
		}
	}
	_, found := attempts[0].ResolvedType(firstColumn, first)
	require.True(t, found)
	_, found = attempts[2].ResolvedType(firstColumn, first)
	require.False(t, found)
	_, found = attempts[3].ResolvedType(firstColumn, first)
	require.False(t, found)
	_, found = attempts[3].ResolvedType(secondColumn, second)
	require.True(t, found)
}
