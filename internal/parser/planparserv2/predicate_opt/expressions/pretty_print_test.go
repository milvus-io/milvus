package expressions

import (
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions"
	functioncontext "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	functionutils "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// Check all local labels, effective typing and reference identity without rendering descendants.
func TestPrettyLabels(t *testing.T) {
	literal := NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 10))
	reference := NewReferenceExpression(&planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Int64, Nullable: true}, semantics.Int64TypeNullable, "x")
	ctx := functioncontext.NewFunctionContext(callTestCatalog(), nil)
	handle, err := ctx.ComparisonFunction(functionutils.Equal, reference.Type(), literal.Type())
	require.NoError(t, err)
	call, err := NewCallExpression(ctx, handle, []Expression{reference, literal})
	require.NoError(t, err)
	logical := NewLogicalExpression(And, []Expression{call, call})
	in := NewSpecialFormExpression(In, []Expression{reference, literal})
	isNull := NewSpecialFormExpression(IsNull, []Expression{reference})
	opaque := NewOpaqueExpression(&planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}, semantics.BoolType, "opaque\n中")
	limit := uint64(8)
	textType := semantics.NewVarCharType(&limit, true)
	path := NewReferenceExpression(&planpb.ColumnInfo{FieldId: 102, DataType: schemapb.DataType_JSON, NestedPath: []string{"a\n", "中"}, IsElementLevel: true}, textType, "name\t\"\\")
	array := semantics.NewArrayType(semantics.Int64TypeNullable, false)
	arrayRef := NewReferenceExpression(&planpb.ColumnInfo{FieldId: 103, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64}, array, "items")
	for _, tc := range []struct {
		node Expression
		want string
	}{
		{literal, `LiteralExpression value=10 : Int64!`},
		{reference, `ReferenceExpression name="x" field_id=101 nested_path=[] element_level=false : Int64?`},
		{path, `ReferenceExpression name="name\t\"\\" field_id=102 nested_path=["a\n", "\u4e2d"] element_level=true : VarChar(max_bytes=8)?`},
		{arrayRef, `ReferenceExpression name="items" field_id=103 nested_path=[] element_level=false : Array<Int64?>!`},
		{call, `CallExpression function="test"."equal" : Bool?`},
		{logical, `LogicalExpression AND : Bool?`},
		{in, `SpecialFormExpression IN : Bool?`},
		{isNull, `SpecialFormExpression IS_NULL : Bool!`},
		{opaque, `OpaqueExpression name="opaque\n\u4e2d" : Bool!`},
	} {
		var out strings.Builder
		writePrettyLabel(&out, tc.node)
		require.Equal(t, tc.want, out.String())
	}
}

// Cover payload formatting separately from native literal encoding, including NULL and structs.
func TestPrettyValues(t *testing.T) {
	textType := semantics.NewVarCharType(nil, false)
	arrayType := semantics.NewArrayType(semantics.Int64TypeNullable, false)
	array := semantics.NewArray(arrayType, []*semantics.Value{semantics.NewInteger(semantics.Int64TypeNullable, -123), semantics.NewNull(semantics.Int64TypeNullable)})
	nestedType := semantics.NewArrayType(arrayType, false)
	structureType := semantics.NewStructType([]semantics.StructField{{Name: "items", Type: nestedType}, {Name: "text", Type: textType}}, false)
	nested := semantics.NewArray(nestedType, []*semantics.Value{array, semantics.NewArray(arrayType, nil)})
	for _, tc := range []struct {
		name  string
		value *semantics.Value
		want  string
	}{
		{"null", semantics.NewNull(semantics.BoolTypeNullable), "NULL"},
		{"boolean", semantics.NewBool(semantics.BoolTypeNullable, false), "false"},
		{"integer", semantics.NewInteger(semantics.Int8Type, -12), "-12"},
		{"varchar", semantics.NewVarChar(textType, "a\n\t\r\x1b\"\\中\xff"), `"a\n\t\r\x1b\"\\\u4e2d\xff"`},
		{"nested array", nested, "[[-123, NULL], []]"},
		{"struct", semantics.NewStruct(structureType, []*semantics.Value{nested, semantics.NewVarChar(textType, "hi")}), `{[[-123, NULL], []], "hi"}`},
		{"empty struct", semantics.NewStruct(semantics.NewStructType(nil, false), nil), "{}"},
		{"timestamp", semantics.NewTimestamptz(semantics.NewScalarType(schemapb.DataType_Timestamptz, false), -123456), "-123456"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out strings.Builder
			writePrettyValue(&out, tc.value)
			require.Equal(t, tc.want, out.String())
		})
	}
}

// Retain signed zero and special floats while selecting shortest decimals at the declared width.
func TestPrettyFloats(t *testing.T) {
	for _, typ := range []*semantics.Type{semantics.Float32Type, semantics.Float64Type} {
		for _, tc := range []struct {
			value float64
			want  string
		}{
			{0, "0"}, {math.Copysign(0, -1), "-0"}, {math.Inf(1), "+Inf"}, {math.Inf(-1), "-Inf"}, {math.NaN(), "NaN"}, {1.25, "1.25"},
		} {
			var out strings.Builder
			writePrettyValue(&out, semantics.NewFloat(typ, tc.value))
			require.Equal(t, tc.want, out.String())
		}
	}
	for _, tc := range []struct {
		typ  *semantics.Type
		want string
	}{
		{semantics.Float32Type, "0.1"}, {semantics.Float64Type, "0.10000000149011612"},
	} {
		var out strings.Builder
		writePrettyValue(&out, semantics.NewFloat(tc.typ, float64(float32(0.1))))
		require.Equal(t, tc.want, out.String())
	}
}

// Escape layout-changing text and invalid bytes without quoting ordinary Type punctuation.
func TestPrettySingleLine(t *testing.T) {
	var out strings.Builder
	writePrettySingleLine(&out, "Struct{\"field\": Int64!}!\n\t\\中\xff")
	require.Equal(t, `Struct{"field": Int64!}!\n\t\\u4e2d\xff`, out.String())
}

// Pin child roles, stored order, branch continuations and repeated shared occurrences across all variants.
func TestPrettyPrintGolden(t *testing.T) {
	one := NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 1))
	two := NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 2))
	yes := NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
	reference := NewReferenceExpression(&planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Int64, Nullable: true}, semantics.Int64TypeNullable, "x")
	ctx := functioncontext.NewFunctionContext(callTestCatalog(), nil)
	handle, err := ctx.ComparisonFunction(functionutils.Equal, reference.Type(), one.Type())
	require.NoError(t, err)
	call, err := NewCallExpression(ctx, handle, []Expression{reference, one})
	require.NoError(t, err)
	inPredicate := NewSpecialFormExpression(In, []Expression{reference, two, one})
	isNull := NewSpecialFormExpression(IsNull, []Expression{reference})
	opaque := NewOpaqueExpression(&planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}, semantics.BoolType, "native")
	disjunction := NewLogicalExpression(Or, []Expression{call, inPredicate, opaque})
	not := NewLogicalExpression(Not, []Expression{disjunction})
	tail := NewLogicalExpression(Not, []Expression{call})
	root := NewLogicalExpression(And, []Expression{not, isNull, yes, tail})
	const want = `LogicalExpression AND : Bool?
├ operand[0]: LogicalExpression NOT : Bool?
│ └ operand[0]: LogicalExpression OR : Bool?
│   ├ operand[0]: CallExpression function="test"."equal" : Bool?
│   │ ├ arg[0]: ReferenceExpression name="x" field_id=101 nested_path=[] element_level=false : Int64?
│   │ └ arg[1]: LiteralExpression value=1 : Int64!
│   ├ operand[1]: SpecialFormExpression IN : Bool?
│   │ ├ target: ReferenceExpression name="x" field_id=101 nested_path=[] element_level=false : Int64?
│   │ ├ candidate[0]: LiteralExpression value=2 : Int64!
│   │ └ candidate[1]: LiteralExpression value=1 : Int64!
│   └ operand[2]: OpaqueExpression name="native" : Bool!
├ operand[1]: SpecialFormExpression IS_NULL : Bool!
│ └ arg[0]: ReferenceExpression name="x" field_id=101 nested_path=[] element_level=false : Int64?
├ operand[2]: LiteralExpression value=true : Bool!
└ operand[3]: LogicalExpression NOT : Bool?
  └ operand[0]: CallExpression function="test"."equal" : Bool?
    ├ arg[0]: ReferenceExpression name="x" field_id=101 nested_path=[] element_level=false : Int64?
    └ arg[1]: LiteralExpression value=1 : Int64!`
	require.Equal(t, want, PrettyPrint(root))
	require.Equal(t, `LiteralExpression value=1 : Int64!`, PrettyPrint(one))
}

// Printing a shared call must neither execute its callback nor access its retained context.
func TestPrettyPrintWithoutContextQueries(t *testing.T) {
	signature := functions.NewFunctionSignature([]*semantics.Type{semantics.Int64Type, semantics.Int64Type}, semantics.BoolType)
	ctx := functioncontext.NewFunctionContext(callTestCatalog(), []functioncontext.ImplementationRegistration{{
		Name:      functionutils.NewFunctionName("test", "equal"),
		Signature: functions.DeclarationFromSignature(signature),
		Implementation: func([]*semantics.Value) (*semantics.Value, error) {
			t.Fatal("printing evaluated a function")
			return nil, nil
		},
	}})
	literal := NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 1))
	handle, err := ctx.ComparisonFunction(functionutils.Equal, literal.Type(), literal.Type())
	require.NoError(t, err)
	call, err := NewCallExpression(ctx, handle, []Expression{literal, literal})
	require.NoError(t, err)
	root := NewLogicalExpression(And, []Expression{call, call})
	before := root.String()
	const want = `LogicalExpression AND : Bool!
├ operand[0]: CallExpression function="test"."equal" : Bool!
│ ├ arg[0]: LiteralExpression value=1 : Int64!
│ └ arg[1]: LiteralExpression value=1 : Int64!
└ operand[1]: CallExpression function="test"."equal" : Bool!
  ├ arg[0]: LiteralExpression value=1 : Int64!
  └ arg[1]: LiteralExpression value=1 : Int64!`
	require.Equal(t, want, PrettyPrint(root))
	// Disable context services after construction; the handle still owns its immutable catalog.
	saved := *ctx
	defer func() { *ctx = saved }()
	*ctx = functioncontext.FunctionContext{}
	require.Equal(t, want, PrettyPrint(root))
	require.Equal(t, before, root.String())
	require.Same(t, call, root.ChildAt(0))
	require.Same(t, call, root.ChildAt(1))
	require.Same(t, literal, call.ChildAt(0))
	require.Same(t, literal, call.ChildAt(1))
	require.Same(t, handle, call.Handle())
	require.Same(t, ctx, call.Context())
}

// Native descendants stay hidden and every owned carrier, Type and child pointer survives printing unchanged.
func TestPrettyPrintPreservesNativeBoundaries(t *testing.T) {
	literal := NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
	reference := NewReferenceExpression(&planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Bool}, semantics.BoolType, "flag")
	hidden := &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{
		Op:    planpb.UnaryExpr_Not,
		Child: &planpb.Expr{Expr: &planpb.Expr_ValueExpr{ValueExpr: &planpb.ValueExpr{Value: &planpb.GenericValue{Val: &planpb.GenericValue_BoolVal{BoolVal: true}}}}},
	}}}
	hidden.ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 0x01})
	opaque := NewOpaqueExpression(hidden, semantics.BoolType, "native predicate")
	root := NewLogicalExpression(And, []Expression{literal, reference, opaque, opaque})
	nodes := []Expression{root, literal, reference, opaque}
	snapshots := make([]*planpb.Expr, len(nodes))
	types := make([]*semantics.Type, len(nodes))
	descriptions := make([]string, len(nodes))
	for i, node := range nodes {
		native, err := node.ToExpr()
		snapshots[i] = native
		require.NoError(t, err)
		types[i], descriptions[i] = node.Type(), node.String()
	}
	const want = `LogicalExpression AND : Bool!
├ operand[0]: LiteralExpression value=true : Bool!
├ operand[1]: ReferenceExpression name="flag" field_id=101 nested_path=[] element_level=false : Bool!
├ operand[2]: OpaqueExpression name="native predicate" : Bool!
└ operand[3]: OpaqueExpression name="native predicate" : Bool!`
	require.Equal(t, want, PrettyPrint(root))
	for i, node := range nodes {
		after, err := node.ToExpr()
		require.NoError(t, err)
		require.True(t, proto.Equal(snapshots[i], after))
		require.Same(t, types[i], node.Type())
		require.Equal(t, descriptions[i], node.String())
	}
	for i, child := range []Expression{literal, reference, opaque, opaque} {
		require.Same(t, child, root.ChildAt(i))
	}
	require.Zero(t, opaque.ChildCount())
}
