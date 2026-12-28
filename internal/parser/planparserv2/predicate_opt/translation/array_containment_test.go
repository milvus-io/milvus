package translation

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime"
	rd "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime/declarations"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func containmentFixture(t *testing.T, kind schemapb.DataType, nullable bool) (*Translator, *planpb.Expr) {
	field := &schemapb.FieldSchema{FieldID: 100, Name: "items", DataType: schemapb.DataType_Array, ElementType: kind, Nullable: nullable}
	if kind == schemapb.DataType_VarChar {
		field.TypeParams = []*commonpb.KeyValuePair{{Key: "max_length", Value: "8"}}
	}
	translator := referenceTranslator(t, field)
	translator.functions = runtime.SharedFunctionContext()
	return translator, &planpb.Expr{Expr: &planpb.Expr_JsonContainsExpr{JsonContainsExpr: &planpb.JSONContainsExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Array, ElementType: kind, Nullable: nullable},
		Op:         planpb.JSONContainsExpr_ContainsAny, ElementsSameType: true,
	}}}
}

func TestTranslateArrayContainment(t *testing.T) {
	integer := func(n int64) *planpb.GenericValue {
		return &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: n}}
	}
	real := func(n float64) *planpb.GenericValue {
		return &planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{FloatVal: n}}
	}
	text := func(s string) *planpb.GenericValue {
		return &planpb.GenericValue{Val: &planpb.GenericValue_StringVal{StringVal: s}}
	}
	for _, tc := range []struct {
		kind   schemapb.DataType
		values []*planpb.GenericValue
	}{
		{schemapb.DataType_Bool, []*planpb.GenericValue{{Val: &planpb.GenericValue_BoolVal{BoolVal: true}}}},
		{schemapb.DataType_Int8, []*planpb.GenericValue{integer(-128), integer(127), integer(-128)}},
		{schemapb.DataType_Int16, []*planpb.GenericValue{integer(-32768), integer(32767)}},
		{schemapb.DataType_Int32, []*planpb.GenericValue{integer(math.MinInt32), integer(math.MaxInt32)}},
		{schemapb.DataType_Int64, []*planpb.GenericValue{integer(math.MinInt64), integer(math.MaxInt64)}},
		{schemapb.DataType_Float, []*planpb.GenericValue{real(1.5), real(math.Copysign(0, -1)), real(math.Inf(1))}},
		{schemapb.DataType_Double, []*planpb.GenericValue{real(.1), real(math.Inf(-1)), real(0)}},
		{schemapb.DataType_VarChar, []*planpb.GenericValue{text("b"), text("a"), text("b")}},
		{schemapb.DataType_String, []*planpb.GenericValue{text("legacy")}},
	} {
		for _, nullable := range []bool{false, true} {
			for _, op := range []planpb.JSONContainsExpr_JSONOp{planpb.JSONContainsExpr_Contains, planpb.JSONContainsExpr_ContainsAny, planpb.JSONContainsExpr_ContainsAll} {
				t.Run(tc.kind.String()+op.String(), func(t *testing.T) {
					translator, source := containmentFixture(t, tc.kind, nullable)
					node := source.GetJsonContainsExpr()
					node.Op = op
					node.Elements = tc.values
					node.TemplateVariableName = "bound"
					if op == planpb.JSONContainsExpr_Contains {
						node.Elements = node.Elements[:1]
					}
					before := proto.Clone(source)
					result, err := translator.FromExpr(source, nil)
					require.NoError(t, err)
					call := result.(*expressions.CallExpression)
					require.True(t, call.Type().Equal(semantics.BoolType.WithNullability(nullable)))
					reference := call.ChildAt(0).(*expressions.ReferenceExpression)
					require.True(t, proto.Equal(node.ColumnInfo, reference.ColumnInfo()))
					require.Equal(t, "bound", call.ChildAt(1).(*expressions.LiteralExpression).TemplateVariableName())
					require.Len(t, call.Handle().Dependencies(), 1)
					exported, err := call.ToExpr()
					require.NoError(t, err)
					require.True(t, proto.Equal(source, exported))
					require.True(t, proto.Equal(before, source))
				})
			}
		}
	}
	for _, op := range []planpb.JSONContainsExpr_JSONOp{planpb.JSONContainsExpr_ContainsAny, planpb.JSONContainsExpr_ContainsAll} {
		translator, source := containmentFixture(t, schemapb.DataType_Int64, false)
		source.GetJsonContainsExpr().Op = op
		result, err := translator.FromExpr(source, nil)
		require.NoError(t, err)
		require.Equal(t, expressions.CallKind, result.Kind())
		exported, err := result.ToExpr()
		require.NoError(t, err)
		require.True(t, proto.Equal(source, exported))
	}
}

func TestContainmentCandidateConversion(t *testing.T) {
	for _, tc := range []struct {
		kind     schemapb.DataType
		value    *planpb.GenericValue
		accepted bool
	}{
		{schemapb.DataType_Double, &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 1}}, true},
		{schemapb.DataType_Float, &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 16777216}}, true},
		{schemapb.DataType_Float, &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 16777217}}, false},
		{schemapb.DataType_Double, &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 9007199254740993}}, false},
		{schemapb.DataType_Int8, &planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{FloatVal: 127}}, false},
		{schemapb.DataType_Int8, &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 200}}, false},
		{schemapb.DataType_Int64, &planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{FloatVal: .1}}, false},
		{schemapb.DataType_Int64, &planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{FloatVal: 0x1p63}}, false},
		{schemapb.DataType_Float, &planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{FloatVal: .1}}, false},
		{schemapb.DataType_Double, &planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{FloatVal: math.NaN()}}, false},
		{schemapb.DataType_VarChar, &planpb.GenericValue{Val: &planpb.GenericValue_StringVal{StringVal: "too long text"}}, false},
		{schemapb.DataType_Int64, &planpb.GenericValue{Val: &planpb.GenericValue_StringVal{StringVal: "x"}}, false},
	} {
		translator, source := containmentFixture(t, tc.kind, false)
		source.GetJsonContainsExpr().Elements = []*planpb.GenericValue{tc.value}
		result, err := translator.FromExpr(source, nil)
		require.NoError(t, err)
		if !tc.accepted {
			require.Equal(t, expressions.OpaqueKind, result.Kind())
			exported, err := result.ToExpr()
			require.NoError(t, err)
			require.Same(t, source, exported)
			continue
		}
		require.Equal(t, expressions.CallKind, result.Kind())
		exported, err := result.ToExpr()
		require.NoError(t, err)
		converted := exported.GetJsonContainsExpr().Elements[0]
		require.Equal(t, float64(tc.value.GetInt64Val()), converted.GetFloatVal())
	}
}

// Even 1.0 must remain a float when testing an integer array.
func TestIntegerArrayFloatingCandidatesStayOpaque(t *testing.T) {
	integer := semantics.NewInteger(semantics.Int64Type, 1).GetGenericValue()
	real := semantics.NewFloat(semantics.Float64Type, 1.5).GetGenericValue()
	whole := semantics.NewFloat(semantics.Float64Type, 1.0).GetGenericValue()
	for _, op := range []planpb.JSONContainsExpr_JSONOp{planpb.JSONContainsExpr_ContainsAny, planpb.JSONContainsExpr_ContainsAll} {
		for _, values := range [][]*planpb.GenericValue{{real}, {whole}, {integer, real}} {
			translator, source := containmentFixture(t, schemapb.DataType_Int64, false)
			node := source.GetJsonContainsExpr()
			node.Op, node.Elements, node.ElementsSameType = op, values, len(values) == 1
			before := proto.Clone(source)
			result, err := translator.FromExpr(source, nil)
			require.NoError(t, err, "%s %v", op, values)
			require.Equal(t, expressions.OpaqueKind, result.Kind())
			exported, err := result.ToExpr()
			require.NoError(t, err)
			require.Same(t, source, exported)
			require.True(t, proto.Equal(before, exported))
		}
	}
}

func TestArrayContainmentRefusalAndFailures(t *testing.T) {
	for _, mutate := range []func(*Translator, *planpb.Expr){
		func(_ *Translator, e *planpb.Expr) { e.GetJsonContainsExpr().ColumnInfo.NestedPath = []string{"0"} },
		func(_ *Translator, e *planpb.Expr) { e.GetJsonContainsExpr().ColumnInfo.IsElementLevel = true },
		func(_ *Translator, e *planpb.Expr) {
			e.GetJsonContainsExpr().ColumnInfo.DataType = schemapb.DataType_JSON
		},
		func(t *Translator, _ *planpb.Expr) {
			field, _ := t.schema.GetFieldFromID(100)
			field.ElementNullable = true
		},
		func(_ *Translator, e *planpb.Expr) {
			e.GetJsonContainsExpr().ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 1})
		},
		func(_ *Translator, e *planpb.Expr) { e.ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 1}) },
		func(t *Translator, _ *planpb.Expr) {
			t.functions = fc.NewFunctionContext(fc.NewFunctionCatalog(rd.ArrayContainmentDeclarations()), nil)
		},
	} {
		translator, source := containmentFixture(t, schemapb.DataType_Int64, false)
		mutate(translator, source)
		result, err := translator.FromExpr(source, nil)
		require.NoError(t, err)
		require.Equal(t, expressions.OpaqueKind, result.Kind())
		exported, err := result.ToExpr()
		require.NoError(t, err)
		require.Same(t, source, exported)
	}
	translator, source := containmentFixture(t, schemapb.DataType_Int64, false)
	definitions := append(rd.ScalarComparisonDeclarations(), rd.ArrayContainmentDeclarations()...)
	duplicate := rd.ArrayContainmentDeclarations()[1]
	duplicate.Name = fu.NewFunctionName("test", "ambiguous")
	definitions = append(definitions, duplicate)
	translator.functions = fc.NewFunctionContext(fc.NewFunctionCatalog(definitions), nil)
	result, err := translator.FromExpr(source, nil)
	require.Nil(t, result)
	var failure *fc.CatalogError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, fc.AmbiguousLookup, failure.Category())
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
}
