package translation

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Retain candidate order and duplicates with nonnullable literals and schema-derived result nullability.
func TestTranslateTerm(t *testing.T) {
	for _, nullable := range []bool{false, true} {
		translator := referenceTranslator(t, &schemapb.FieldSchema{FieldID: 100, Name: "age", DataType: schemapb.DataType_Int64, Nullable: nullable})
		node := &planpb.TermExpr{ColumnInfo: &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64, Nullable: nullable}}
		for _, value := range []int64{21, 18, 21} {
			node.Values = append(node.Values, &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: value}})
		}
		source := &planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: node}}
		result, err := translator.FromExpr(source, semantics.BoolType.WithNullability(nullable))
		require.NoError(t, err)
		inPredicate := result.(*expressions.SpecialFormExpression)
		require.Equal(t, expressions.In, inPredicate.Form())
		require.Equal(t, nullable, inPredicate.Type().Nullable())
		require.Equal(t, 4, inPredicate.ChildCount())
		require.Equal(t, int64(100), inPredicate.ChildAt(0).(*expressions.ReferenceExpression).FieldID())
		for i, expected := range []int64{21, 18, 21} {
			literal := inPredicate.ChildAt(i + 1).(*expressions.LiteralExpression)
			require.False(t, literal.Type().Nullable())
			require.Equal(t, expected, literal.Value().Integer())
		}
		if assertions.Enabled {
			require.Panics(t, func() { _, _ = translator.FromExpr(source, semantics.Int64Type) })
		}
		node.Values[0].Reset()
		require.Equal(t, int64(21), inPredicate.ChildAt(1).(*expressions.LiteralExpression).Value().Integer())
	}
}

// A bound IN predicate uses the typed path regardless of its template name.
func TestTranslateBoundTemplateTerm(t *testing.T) {
	translator := referenceTranslator(t, &schemapb.FieldSchema{FieldID: 100, Name: "age", DataType: schemapb.DataType_Int64})
	source := &planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: &planpb.TermExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64},
		Values: []*planpb.GenericValue{
			{Val: &planpb.GenericValue_Int64Val{Int64Val: 1}},
			{Val: &planpb.GenericValue_Int64Val{Int64Val: 2}},
		},
		TemplateVariableName: "ids",
	}}}
	result, err := translator.FromExpr(source, nil)
	require.NoError(t, err)
	require.IsType(t, &expressions.SpecialFormExpression{}, result)
	require.Len(t, result.Children(), 3)
	exported, err := result.ToExpr()
	require.NoError(t, err)
	require.Equal(t, "ids", exported.GetTermExpr().GetTemplateVariableName())
	require.True(t, exported.GetIsTemplate())
	for i, value := range source.GetTermExpr().Values {
		require.Equal(t, value.GetInt64Val(), exported.GetTermExpr().Values[i].GetInt64Val())
	}
	require.Len(t, exported.GetTermExpr().GetValues(), 2)
}

// NULL tests stay nonnullable and retain their operands even for nonnullable fields.
func TestTranslateNull(t *testing.T) {
	for _, nullable := range []bool{false, true} {
		translator := referenceTranslator(t, &schemapb.FieldSchema{FieldID: 100, Name: "age", DataType: schemapb.DataType_Int64, Nullable: nullable})
		for _, op := range []planpb.NullExpr_NullOp{planpb.NullExpr_IsNull, planpb.NullExpr_IsNotNull} {
			node := &planpb.NullExpr{ColumnInfo: &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64, Nullable: nullable}, Op: op}
			result, err := translator.FromExpr(&planpb.Expr{Expr: &planpb.Expr_NullExpr{NullExpr: node}}, semantics.BoolType)
			require.NoError(t, err)
			require.True(t, result.Type().Equal(semantics.BoolType))
			if op == planpb.NullExpr_IsNotNull {
				not := result.(*expressions.LogicalExpression)
				require.Equal(t, expressions.Not, not.Operator())
				result = not.ChildAt(0)
			}
			isNull := result.(*expressions.SpecialFormExpression)
			require.Equal(t, expressions.IsNull, isNull.Form())
			require.False(t, isNull.Type().Nullable())
			require.Equal(t, nullable, isNull.ChildAt(0).Type().Nullable())
		}
	}
}

// Refuse deferred forms and stop at the first candidate error without returning a partial root.
func TestSpecialFormRefusals(t *testing.T) {
	translator := referenceTranslator(t, &schemapb.FieldSchema{FieldID: 100, Name: "age", DataType: schemapb.DataType_Int64})
	column := &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64}
	value := semantics.NewInteger(semantics.Int64Type, 18).GetGenericValue()
	path := &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64, NestedPath: []string{"x"}}
	for _, node := range []*planpb.TermExpr{
		{ColumnInfo: column},
		{ColumnInfo: column, Values: []*planpb.GenericValue{value}, IsInField: true},
		{ColumnInfo: path, Values: []*planpb.GenericValue{value}},
		{ColumnInfo: column, Values: []*planpb.GenericValue{{Val: &planpb.GenericValue_BytesVal{BytesVal: []byte{1}}}, nil}},
	} {
		result, err := translator.translateTerm(translatorContext{expr: &planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: node}}}, nil)
		require.Nil(t, result)
		require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
	}
	for _, node := range []*planpb.NullExpr{{ColumnInfo: path, Op: planpb.NullExpr_IsNull}, {ColumnInfo: column, Op: planpb.NullExpr_NullOp(99)}} {
		result, err := translator.translateNull(translatorContext{expr: &planpb.Expr{Expr: &planpb.Expr_NullExpr{NullExpr: node}}}, nil)
		require.Nil(t, result)
		require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
	}
	result, err := translator.translateTerm(translatorContext{expr: &planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: &planpb.TermExpr{TemplateVariableName: "values"}}}}, nil)
	require.Nil(t, result)
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
}
