package translation

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Preserve exact values and contextual nullability independently of mutable source payloads.
func TestTranslateLiteral(t *testing.T) {
	translator := referenceTranslator(t)
	bound := uint64(2)
	for _, value := range []*semantics.Value{
		semantics.NewBool(semantics.BoolType, false),
		semantics.NewInteger(semantics.Int8TypeNullable, -128),
		semantics.NewInteger(semantics.Int64Type, math.MaxInt64),
		semantics.NewFloat(semantics.Float32Type, 1.5),
		semantics.NewFloat(semantics.Float64Type, math.Copysign(0, -1)),
		semantics.NewFloat(semantics.Float64Type, math.Inf(1)),
		semantics.NewVarChar(semantics.NewVarCharType(&bound, true), "é"),
	} {
		t.Run(value.String(), func(t *testing.T) {
			payload := proto.Clone(value.GetGenericValue()).(*planpb.GenericValue)
			source := &planpb.Expr{Expr: &planpb.Expr_ValueExpr{ValueExpr: &planpb.ValueExpr{Value: payload}}}
			result, err := translator.FromExpr(source, value.Type())
			require.NoError(t, err)
			literal := result.(*expressions.LiteralExpression)
			require.True(t, value.Equal(literal.Value()))
			payload.Reset()
			require.True(t, value.Equal(literal.Value()))
		})
	}
	result, err := translateInlineLiteral(semantics.NewInteger(semantics.Int64Type, 18).GetGenericValue(), semantics.Int64TypeNullable, "")
	require.NoError(t, err)
	require.True(t, result.Type().Equal(semantics.Int64Type))
}

// Assert trusted value contracts in debug builds and preserve capability/encoding errors in both modes.
func TestTranslateLiteralRefusals(t *testing.T) {
	bound := uint64(1)
	integer := semantics.NewInteger(semantics.Int64Type, 128).GetGenericValue()
	for _, test := range []struct {
		name      string
		value     *planpb.GenericValue
		typ       *semantics.Type
		assertion bool
	}{
		{"missing type", integer, nil, true},
		{"width", integer, semantics.Int8Type, false},
		{"wrong domain", integer, semantics.BoolType, true},
		{"byte bound", semantics.NewVarChar(semantics.NewVarCharType(nil, false), "é").GetGenericValue(), semantics.NewVarCharType(&bound, false), false},
		{"array", &planpb.GenericValue{Val: &planpb.GenericValue_ArrayVal{ArrayVal: &planpb.Array{}}}, semantics.NewArrayType(semantics.Int64Type, false), false},
		{"bytes", &planpb.GenericValue{Val: &planpb.GenericValue_BytesVal{BytesVal: []byte{1}}}, semantics.Int64Type, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			if test.assertion {
				if assertions.Enabled {
					require.Panics(t, func() { _, _ = translateLiteral(test.value, test.typ, "") })
				}
				return
			}
			result, err := translateLiteral(test.value, test.typ, "")
			require.Nil(t, result)
			require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
		})
	}
	invalidString := semantics.NewVarChar(semantics.NewVarCharType(nil, false), "\xff")
	result, err := translateLiteral(invalidString.GetGenericValue(), invalidString.Type(), "")
	require.Nil(t, result)
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
	if assertions.Enabled {
		require.Panics(t, func() { _, _ = translateLiteral(nil, semantics.Int64Type, "") })
		require.Panics(t, func() { _, _ = translateLiteral(&planpb.GenericValue{}, semantics.Int64Type, "") })
	}
}

// Generic translation remains exact; only native field predicates narrow to execution width.
func TestTranslateFloat32FieldNarrowing(t *testing.T) {
	for _, input := range []float64{
		0.1, -0.1, 1.00000001, 1.00000002,
		1 + math.Ldexp(1, -24), // halfway between neighboring Float32 values
		math.MaxFloat32, math.MaxFloat64, -math.MaxFloat64,
		math.SmallestNonzeroFloat32, math.SmallestNonzeroFloat64, -math.SmallestNonzeroFloat64,
		0, math.Copysign(0, -1), math.Inf(1), math.Inf(-1),
	} {
		for _, nullable := range []bool{false, true} {
			source := &planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{FloatVal: input}}
			before := proto.Clone(source)
			typ := semantics.Float32Type.WithNullability(nullable)
			field, err := translateFieldLiteral(source, typ, "bound")
			require.NoError(t, err)
			require.True(t, field.Type().Equal(semantics.Float32Type))
			exported, err := field.ToExpr()
			require.NoError(t, err)
			require.Equal(t, "bound", exported.GetValueExpr().GetTemplateVariableName())
			require.Equal(t, math.Float64bits(float64(float32(input))), math.Float64bits(exported.GetValueExpr().GetValue().GetFloatVal()))
			require.True(t, proto.Equal(before, source))
			result, err := translateLiteral(source, typ, "bound")
			if float64(float32(input)) != input {
				require.Nil(t, result)
				require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
				inline, err := translateInlineLiteral(source, typ, "bound")
				require.Nil(t, inline)
				require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
			} else {
				require.NoError(t, err)
				literal := result.(*expressions.LiteralExpression)
				require.True(t, literal.Type().Equal(typ))
				require.Equal(t, "bound", literal.TemplateVariableName())
				want := math.Float64bits(input)
				require.Equal(t, want, math.Float64bits(literal.Value().Float()))
				exported, err := literal.ToExpr()
				require.NoError(t, err)
				require.Equal(t, want, math.Float64bits(exported.GetValueExpr().Value.GetFloatVal()))
				require.Equal(t, "bound", exported.GetValueExpr().TemplateVariableName)
			}
			require.True(t, proto.Equal(before, source))
			double, err := translateFieldLiteral(source, semantics.Float64Type, "")
			require.NoError(t, err)
			require.Equal(t, math.Float64bits(input), math.Float64bits(double.(*expressions.LiteralExpression).Value().Float()))
		}
	}
}

// Unknown fields do not prevent materializing the recognized literal value.
func TestLiteralMetadata(t *testing.T) {
	translator := referenceTranslator(t)
	unknown := []byte{0xa0, 0x06, 0x01}
	for _, edit := range []func(*planpb.Expr){
		func(e *planpb.Expr) { e.ProtoReflect().SetUnknown(unknown) },
		func(e *planpb.Expr) { e.GetValueExpr().ProtoReflect().SetUnknown(unknown) },
		func(e *planpb.Expr) { e.GetValueExpr().Value.ProtoReflect().SetUnknown(unknown) },
	} {
		source := &planpb.Expr{Expr: &planpb.Expr_ValueExpr{ValueExpr: &planpb.ValueExpr{Value: &planpb.GenericValue{Val: &planpb.GenericValue_BoolVal{BoolVal: true}}}}}
		edit(source)
		result, err := translator.FromExpr(source, semantics.BoolType)
		require.NoError(t, err)
		require.True(t, result.(*expressions.LiteralExpression).Value().Bool())
	}
}

// Infer the fixed nonnullable Boolean Type without needing literal context.
func TestTranslateAlwaysTrue(t *testing.T) {
	translator := referenceTranslator(t)
	source := &planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}
	for _, typ := range []*semantics.Type{nil, semantics.BoolType, semantics.BoolTypeNullable} {
		result, err := translator.FromExpr(source, typ)
		require.NoError(t, err)
		require.True(t, result.Type().Equal(semantics.BoolType))
		require.True(t, result.(*expressions.LiteralExpression).Value().Bool())
	}
	result, err := translator.FromExpr(source, semantics.Int64Type)
	require.Nil(t, result)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	source.GetAlwaysTrueExpr().ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 0x01})
	result, err = translator.FromExpr(source, nil)
	require.NoError(t, err)
	require.True(t, result.(*expressions.LiteralExpression).Value().Bool())
}

// Default numeric literal Types allow ordinary recursive translation without arithmetic-specific dispatch.
func TestNumericLiteralDefaults(t *testing.T) {
	translator := referenceTranslator(t)
	for _, value := range []*semantics.Value{
		semantics.NewInteger(semantics.Int64Type, 256),
		semantics.NewFloat(semantics.Float64Type, 1.5),
	} {
		source := &planpb.Expr{Expr: &planpb.Expr_ValueExpr{ValueExpr: &planpb.ValueExpr{Value: value.GetGenericValue()}}}
		result, err := translator.FromExpr(source, nil)
		require.NoError(t, err)
		require.True(t, result.(*expressions.LiteralExpression).Value().Equal(value))
	}
}

// Filled literals remain constants even when binding leaves template metadata behind.
func TestBoundTemplateLiteral(t *testing.T) {
	translator := referenceTranslator(t)
	source := &planpb.Expr{IsTemplate: true, Expr: &planpb.Expr_ValueExpr{ValueExpr: &planpb.ValueExpr{TemplateVariableName: "value", Value: &planpb.GenericValue{Val: &planpb.GenericValue_BoolVal{BoolVal: true}}}}}
	result, err := translator.FromExpr(source, semantics.BoolType)
	require.NoError(t, err)
	require.True(t, result.(*expressions.LiteralExpression).Value().Bool())
}

// NaN is admitted in both widths and canonicalized by the typed value constructor.
func TestTranslateNaNLiteral(t *testing.T) {
	for _, typ := range []*semantics.Type{semantics.Float32Type, semantics.Float64Type} {
		for _, nullable := range []bool{false, true} {
			for _, bits := range []uint64{0x7ff8000000000000, 0x7ff8000000000042, 0xfff8000000000042, 0x7ff0000000000001} {
				source := &planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{FloatVal: math.Float64frombits(bits)}}
				result, err := translateLiteral(source, typ.WithNullability(nullable), "bound")
				require.NoError(t, err)
				literal := result.(*expressions.LiteralExpression)
				require.True(t, literal.Type().Equal(typ.WithNullability(nullable)))
				require.Equal(t, uint64(0x7ff8000000000000), math.Float64bits(literal.Value().Float()))
				exported, err := literal.ToExpr()
				require.NoError(t, err)
				require.Equal(t, uint64(0x7ff8000000000000), math.Float64bits(exported.GetValueExpr().Value.GetFloatVal()))
				require.Equal(t, "bound", exported.GetValueExpr().TemplateVariableName)
				require.Equal(t, bits, math.Float64bits(source.GetFloatVal()))
			}
		}
	}
}
