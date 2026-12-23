package orchestration

import (
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration/internal/testutil"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestRoundTripFailureStages(t *testing.T) {
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{})
	require.NoError(t, err)
	valid := &planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}
	for _, input := range []struct {
		source   *planpb.Expr
		schema   *typeutil.SchemaHelper
		validate func(*planpb.Expr) error
	}{
		{nil, helper, func(*planpb.Expr) error { return nil }},
		{valid, nil, func(*planpb.Expr) error { return nil }},
		{valid, helper, nil},
	} {
		candidate, err := RoundTrip(input.source, input.schema, input.validate)
		require.Nil(t, candidate)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
	}

	called := false
	literal := expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 1))
	unexportable := expressions.NewSpecialFormExpression(expressions.In, []expressions.Expression{literal, literal})
	candidate, err := exportAndValidate(unexportable, func(*planpb.Expr) error { called = true; return nil })
	require.Nil(t, candidate)
	var exportErr *expressions.ExpressionError
	require.ErrorAs(t, err, &exportErr)
	require.Equal(t, expressions.UnsupportedExpression, exportErr.Category())
	require.ErrorContains(t, err, "export")
	require.False(t, called)
}

func TestSanityFailureRetainsSource(t *testing.T) {
	failure := merr.WrapErrServiceInternalMsg("injected operand mismatch")
	patch := mockey.Mock(expressions.CheckSanity).Return(failure).Build()
	defer patch.UnPatch()
	source := testutil.FactoringSource()
	validate := func(*planpb.Expr) error { t.Fatal("invalid translation reached native validation"); return nil }
	candidate, err := Optimize(source, testutil.FactoringSchema(t), validate)
	require.Nil(t, candidate)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.ErrorContains(t, err, "sanity")
	require.ErrorIs(t, err, failure)
	require.Same(t, source, Apply(source, testutil.FactoringSchema(t), validate))
}

func TestExportSharesBorrowedLiteralOccurrences(t *testing.T) {
	value := semantics.NewInteger(semantics.Int64Type, 7)
	literal := expressions.NewLiteralExpression(value)
	reference := expressions.NewReferenceExpression(
		&planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64},
		semantics.Int64Type, "age",
	)
	root := expressions.NewSpecialFormExpression(expressions.In, []expressions.Expression{reference, literal, literal})
	var validated *planpb.Expr
	candidate, err := exportAndValidate(root, func(expr *planpb.Expr) error {
		validated = expr
		return nil
	})
	require.NoError(t, err)
	values := candidate.GetTermExpr().Values
	require.Len(t, values, 2)
	require.Same(t, validated, candidate)
	require.Same(t, values[0], values[1])
	require.Same(t, value.GetGenericValue(), values[0])
	copy := proto.Clone(candidate).(*planpb.Expr)
	copy.GetTermExpr().Values[0].Val.(*planpb.GenericValue_Int64Val).Int64Val = 9
	require.Equal(t, int64(7), copy.GetTermExpr().Values[1].GetInt64Val())
	require.Equal(t, int64(7), values[0].GetInt64Val())
	require.Equal(t, int64(7), value.Integer())
}

// Inference failures stop the attempt even inside an otherwise opaque native body.
func TestInferenceFailureRetainsSource(t *testing.T) {
	column := &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_JSON, NestedPath: []string{"p"}}
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "j", DataType: schemapb.DataType_JSON}}})
	require.NoError(t, err)
	unknown := &planpb.Expr{Expr: &planpb.Expr_CallExpr{CallExpr: &planpb.CallExpr{
		FunctionName:       "unknown_json_predicate",
		FunctionParameters: []*planpb.Expr{{Expr: &planpb.Expr_ColumnExpr{ColumnExpr: &planpb.ColumnExpr{Info: column}}}},
	}}}
	conflict := &planpb.Expr{Expr: &planpb.Expr_BinaryRangeExpr{BinaryRangeExpr: &planpb.BinaryRangeExpr{
		ColumnInfo: column, LowerValue: semantics.NewInteger(semantics.Int64Type, 1).GetGenericValue(),
		UpperValue: &planpb.GenericValue{Val: &planpb.GenericValue_StringVal{StringVal: "a"}},
	}}}
	for name, source := range map[string]*planpb.Expr{
		"unknown call":       unknown,
		"conflicting bounds": conflict,
		"sampling body":      {Expr: &planpb.Expr_RandomSampleExpr{RandomSampleExpr: &planpb.RandomSampleExpr{SampleFactor: .5, Predicate: unknown}}},
		"match body":         {Expr: &planpb.Expr_MatchExpr{MatchExpr: &planpb.MatchExpr{StructName: "items", Predicate: unknown}}},
	} {
		t.Run(name, func(t *testing.T) {
			snapshot := proto.Clone(source)
			validate := func(*planpb.Expr) error { t.Fatal("unresolved input reached validation"); return nil }
			candidate, err := Optimize(source, helper, validate)
			require.Nil(t, candidate)
			require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
			require.ErrorContains(t, err, "type inference")
			require.Same(t, source, Apply(source, helper, validate))
			require.True(t, proto.Equal(snapshot, source))
		})
	}
	// A resolved opaque context still round-trips with the original descriptor.
	source := &planpb.Expr{Expr: &planpb.Expr_ExistsExpr{ExistsExpr: &planpb.ExistsExpr{Info: column}}}
	validated := false
	candidate, err := RoundTrip(source, helper, func(*planpb.Expr) error { validated = true; return nil })
	require.NoError(t, err)
	require.True(t, validated)
	require.True(t, proto.Equal(source, candidate))
	// Numeric inference now feeds a bound comparison and preserves its native payload.
	source = &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
		ColumnInfo: column, Op: planpb.OpType_GreaterThan, Value: semantics.NewInteger(semantics.Int64Type, 23).GetGenericValue(),
	}}}
	validated = false
	candidate, err = RoundTrip(source, helper, func(*planpb.Expr) error { validated = true; return nil })
	require.NoError(t, err)
	require.True(t, validated)
	require.True(t, proto.Equal(source, candidate))
}
