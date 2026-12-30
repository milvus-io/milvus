package translation

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	functioncontext "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
	functionutils "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Round-trip and rebuild transparent predicates beside an opaque scoped region without losing Types or ownership.
func TestTranslationComposition(t *testing.T) {
	translator := elementNullTranslator(t)
	entries := []declarations.FunctionDeclaration{
		arithmeticDeclaration("add", functionutils.Add, semantics.Int64Type, semantics.Int64Type, semantics.Int64Type),
		arithmeticDeclaration("gt", functionutils.GreaterThan, semantics.Int64Type, semantics.Int64Type, semantics.BoolType),
		arithmeticDeclaration("lt", functionutils.LessThan, semantics.Int64Type, semantics.Int64Type, semantics.BoolType),
	}
	translator.functions = functioncontext.NewFunctionContext(functioncontext.NewFunctionCatalog(entries), nil)
	column := &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64, Nullable: true}
	value := func(n int64) *planpb.GenericValue {
		return &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: n}}
	}
	binary := func(op planpb.BinaryExpr_BinaryOp, left, right *planpb.Expr) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: op, Left: left, Right: right}}}
	}
	interval := &planpb.Expr{Expr: &planpb.Expr_BinaryRangeExpr{BinaryRangeExpr: &planpb.BinaryRangeExpr{ColumnInfo: column, LowerValue: value(10), UpperValue: value(30)}}}
	arithmetic := &planpb.Expr{Expr: &planpb.Expr_BinaryArithOpEvalRangeExpr{BinaryArithOpEvalRangeExpr: &planpb.BinaryArithOpEvalRangeExpr{ColumnInfo: column, ArithOp: planpb.ArithOpType_Add, RightOperand: value(1), Op: planpb.OpType_GreaterThan, Value: value(18)}}}
	inPredicate := &planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: &planpb.TermExpr{ColumnInfo: column, Values: []*planpb.GenericValue{value(21), value(18), value(21)}}}}
	notNull := &planpb.Expr{Expr: &planpb.Expr_NullExpr{NullExpr: &planpb.NullExpr{ColumnInfo: column, Op: planpb.NullExpr_IsNotNull}}}
	// The complete quantified element scope stays opaque because the element is a vector.
	opaque := &planpb.Expr{Expr: &planpb.Expr_MatchExpr{MatchExpr: &planpb.MatchExpr{
		StructName: "items", MatchType: planpb.MatchType_MatchExact, Count: 2,
		Predicate: elementNull(102, schemapb.DataType_FloatVector, planpb.NullExpr_IsNull),
	}}}
	source := binary(planpb.BinaryExpr_LogicalAnd, interval,
		binary(planpb.BinaryExpr_LogicalOr, arithmetic,
			binary(planpb.BinaryExpr_LogicalAnd, inPredicate, binary(planpb.BinaryExpr_LogicalOr, notNull, opaque))))
	snapshot := proto.Clone(source)
	result, err := translator.FromExpr(source, semantics.BoolTypeNullable)
	require.NoError(t, err)
	require.True(t, proto.Equal(snapshot, source))
	require.True(t, result.Type().Equal(semantics.BoolTypeNullable))
	require.Equal(t, expressions.And, result.(*expressions.LogicalExpression).Operator())
	expanded := result.ChildAt(0).(*expressions.LogicalExpression)
	require.Equal(t, expressions.And, expanded.Operator())
	require.Same(t, expanded.ChildAt(0).ChildAt(0), expanded.ChildAt(1).ChildAt(0))
	disjunction := result.ChildAt(1).(*expressions.LogicalExpression)
	require.Equal(t, expressions.Or, disjunction.Operator())
	comparison := disjunction.ChildAt(0).(*expressions.CallExpression)
	add := comparison.ChildAt(0).(*expressions.CallExpression)
	require.True(t, add.Type().Equal(semantics.Int64TypeNullable))
	handle, err := translator.functions.ArithmeticFunction(functionutils.Add, []*semantics.Type{semantics.Int64TypeNullable, semantics.Int64Type})
	require.NoError(t, err)
	require.True(t, handle.Equal(add.Handle()))
	handle, err = translator.functions.ComparisonFunction(functionutils.GreaterThan, semantics.Int64TypeNullable, semantics.Int64Type)
	require.NoError(t, err)
	require.True(t, handle.Equal(comparison.Handle()))
	forms := disjunction.ChildAt(1)
	require.Equal(t, expressions.In, forms.ChildAt(0).(*expressions.SpecialFormExpression).Form())
	require.Equal(t, 4, forms.ChildAt(0).ChildCount())
	nullTest := forms.ChildAt(1).ChildAt(0).(*expressions.LogicalExpression)
	require.Equal(t, expressions.Not, nullTest.Operator())
	require.True(t, nullTest.Type().Equal(semantics.BoolType))
	require.Equal(t, expressions.IsNull, nullTest.ChildAt(0).(*expressions.SpecialFormExpression).Form())
	preserved := forms.ChildAt(1).ChildAt(1)
	require.Equal(t, expressions.OpaqueKind, preserved.Kind())
	require.True(t, preserved.Type().Equal(semantics.BoolTypeNullable))
	opaqueSnapshot := proto.Clone(opaque)
	// Range expansion and IN predicate sorting and deduplication normalize the native shape without changing typed structure.
	exportedRoot, err := result.ToExpr()
	require.NoError(t, err)
	require.NotNil(t, exportedRoot.GetBinaryExpr().Left.GetBinaryExpr())
	exportedForms := exportedRoot.GetBinaryExpr().Right.GetBinaryExpr().Right.GetBinaryExpr()
	for i, expected := range []int64{18, 21} {
		require.Equal(t, expected, exportedForms.Left.GetTermExpr().Values[i].GetInt64Val())
	}
	require.True(t, proto.Equal(opaqueSnapshot, exportedForms.Right.GetBinaryExpr().Right))
	reimported, err := translator.FromExpr(exportedRoot, result.Type())
	require.NoError(t, err)
	var compareTypes func(expressions.Expression, expressions.Expression)
	compareTypes = func(left, right expressions.Expression) {
		require.Equal(t, left.Kind(), right.Kind())
		require.True(t, left.Type().Equal(right.Type()))
		require.Equal(t, left.ChildCount(), right.ChildCount())
		for i := 0; i < left.ChildCount(); i++ {
			compareTypes(left.ChildAt(i), right.ChildAt(i))
		}
	}
	compareTypes(result, reimported)
	againRoot, err := reimported.ToExpr()
	require.NoError(t, err)
	require.True(t, proto.Equal(exportedRoot, againRoot))

	// Rebuild only the changed arithmetic branch and keep the rest of the typed tree intact.
	rebuild := func(arithmetic expressions.Expression) expressions.Expression {
		changedComparison, err := comparison.WithChildren([]expressions.Expression{arithmetic, comparison.ChildAt(1)})
		require.NoError(t, err)
		changedDisjunction, err := disjunction.WithChildren([]expressions.Expression{changedComparison, forms})
		require.NoError(t, err)
		changedRoot, err := result.WithChildren([]expressions.Expression{expanded, changedDisjunction})
		require.NoError(t, err)
		return changedRoot
	}
	newOperand := expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 2))
	changedAdd, err := add.WithChildren([]expressions.Expression{add.ChildAt(0), newOperand})
	require.NoError(t, err)
	changedRoot := rebuild(changedAdd)
	changedNative, err := changedRoot.ToExpr()
	require.NoError(t, err)
	require.Equal(t, int64(2), changedNative.GetBinaryExpr().Right.GetBinaryExpr().Left.GetBinaryArithOpEvalRangeExpr().RightOperand.GetInt64Val())
	reimported, err = translator.FromExpr(changedNative, changedRoot.Type())
	require.NoError(t, err)
	compareTypes(changedRoot, reimported)
	require.Equal(t, int64(2), reimported.ChildAt(1).ChildAt(0).ChildAt(0).ChildAt(1).(*expressions.LiteralExpression).Value().Integer())
	require.Equal(t, int64(1), add.ChildAt(1).(*expressions.LiteralExpression).Value().Integer())
	require.True(t, proto.Equal(snapshot, source))

	// A rewrite may be semantically valid but have no specialized native arithmetic comparison.
	unsupportedAdd, err := add.WithChildren([]expressions.Expression{add.ChildAt(0), add.ChildAt(0)})
	require.NoError(t, err)
	failedNative, err := rebuild(unsupportedAdd).ToExpr()
	require.Nil(t, failedNative)
	var encoding *expressions.ExpressionError
	require.ErrorAs(t, err, &encoding)
	require.Equal(t, expressions.UnsupportedExpression, encoding.Category())
	require.True(t, proto.Equal(snapshot, source))
	againRoot, err = result.ToExpr()
	require.NoError(t, err)
	require.True(t, proto.Equal(exportedRoot, againRoot))

	// A rewrite-created false constant remains executable beside the composed nullable predicate.
	boolean := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, false))
	withConstant := expressions.NewLogicalExpression(expressions.And, []expressions.Expression{changedRoot, boolean})
	constantNative, err := withConstant.ToExpr()
	require.NoError(t, err)
	require.Equal(t, planpb.UnaryExpr_Not, constantNative.GetBinaryExpr().Right.GetUnaryExpr().Op)
	require.NotNil(t, constantNative.GetBinaryExpr().Right.GetUnaryExpr().Child.GetAlwaysTrueExpr())
	reimported, err = translator.FromExpr(constantNative, withConstant.Type())
	require.NoError(t, err)
	require.True(t, withConstant.Type().Equal(reimported.Type()))
	againRoot, err = reimported.ToExpr()
	require.NoError(t, err)
	require.True(t, proto.Equal(constantNative, againRoot))
	ownedSnapshot := proto.Clone(changedNative)
	changedNative = proto.Clone(changedNative).(*planpb.Expr)
	changedNative.GetBinaryExpr().Right.GetBinaryExpr().Left.GetBinaryArithOpEvalRangeExpr().RightOperand.Reset()
	changedNative.GetBinaryExpr().Right.GetBinaryExpr().Right.GetBinaryExpr().Right.GetBinaryExpr().Right.GetMatchExpr().Predicate.Reset()
	changedNative, err = changedRoot.ToExpr()
	require.NoError(t, err)
	require.True(t, proto.Equal(ownedSnapshot, changedNative))
	if assertions.Enabled {
		require.Panics(t, func() { _, _ = translator.FromExpr(source, semantics.Int64Type) })
	}
	// A genuine lookup failure in a nested branch must not become an opaque root.
	entries = append(entries, arithmeticDeclaration("other_gt", functionutils.GreaterThan, semantics.Int64Type, semantics.Int64Type, semantics.BoolType))
	translator.functions = functioncontext.NewFunctionContext(functioncontext.NewFunctionCatalog(entries), nil)
	failed, err := translator.FromExpr(source, nil)
	require.Nil(t, failed)
	var lookup *functioncontext.CatalogError
	require.ErrorAs(t, err, &lookup)
	require.Equal(t, functioncontext.AmbiguousLookup, lookup.Category())
	require.Equal(t, int64(100), add.ChildAt(0).(*expressions.ReferenceExpression).FieldID())
	require.Equal(t, int64(21), forms.ChildAt(0).ChildAt(1).(*expressions.LiteralExpression).Value().Integer())
	exported, err := preserved.ToExpr()
	require.NoError(t, err)
	require.Same(t, opaque, exported)
	again, err := preserved.ToExpr()
	require.NoError(t, err)
	require.Same(t, opaque, again)
}

// Compose a generic arithmetic call around an opaque scalar and stop on unsupported descendants.
func TestForwardScalarComposition(t *testing.T) {
	translator := referenceTranslator(t)
	translator.functions = functioncontext.NewFunctionContext(functioncontext.NewFunctionCatalog([]declarations.FunctionDeclaration{
		arithmeticDeclaration("add", functionutils.Add, semantics.Int64Type, semantics.Int64Type, semantics.Int64Type),
	}), nil)
	literal := arithmeticLiteral(semantics.NewInteger(semantics.Int64Type, 2))
	opaque := arithmeticSource(planpb.ArithOpType_BitAnd, literal, literal)
	source := arithmeticSource(planpb.ArithOpType_Add, opaque, literal)
	result, err := translator.FromExpr(source, semantics.Int64Type)
	require.NoError(t, err)
	require.Equal(t, expressions.CallKind, result.Kind())
	require.True(t, result.Type().Equal(semantics.Int64Type))
	require.Equal(t, expressions.OpaqueKind, result.ChildAt(0).Kind())
	exported, err := result.ChildAt(0).ToExpr()
	require.NoError(t, err)
	require.True(t, proto.Equal(opaque, exported))
	// The absent right operand is never visited after the unsupported left descendant.
	source.GetBinaryArithExpr().Left = &planpb.Expr{Expr: &planpb.Expr_CallExpr{CallExpr: &planpb.CallExpr{FunctionName: "unknown"}}}
	source.GetBinaryArithExpr().Right = nil
	result, err = translator.FromExpr(source, semantics.Int64Type)
	require.Nil(t, result)
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
}

// Compose transparent comparison calls with opaque predicates and named calls without changing their order or ownership.
func TestOpaqueMigrationComposition(t *testing.T) {
	translator := referenceTranslator(t, &schemapb.FieldSchema{FieldID: 100, Name: "age", DataType: schemapb.DataType_Int64})
	named := arithmeticDeclaration("named", functionutils.Equal, semantics.Int64Type, semantics.Int64Type, semantics.BoolType)
	named.Name = functionutils.NewFunctionName(NativeFunctionNamespace, "named")
	translator.functions = functioncontext.NewFunctionContext(functioncontext.NewFunctionCatalog([]declarations.FunctionDeclaration{
		arithmeticDeclaration("gt", functionutils.GreaterThan, semantics.Int64Type, semantics.Int64Type, semantics.BoolType), named,
	}), nil)
	for _, name := range []string{"named", "unregistered"} {
		t.Run(name, func(t *testing.T) {
			comparison := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
				ColumnInfo: &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64},
				Op:         planpb.OpType_GreaterThan, Value: semantics.NewInteger(semantics.Int64Type, 18).GetGenericValue(),
			}}}
			exists := &planpb.Expr{Expr: &planpb.Expr_ExistsExpr{ExistsExpr: &planpb.ExistsExpr{Info: &planpb.ColumnInfo{
				FieldId: 101, DataType: schemapb.DataType_JSON, NestedPath: []string{"key"},
			}}}}
			call := nativeCall(name, arithmeticLiteral(semantics.NewInteger(semantics.Int64Type, 1)), arithmeticLiteral(semantics.NewInteger(semantics.Int64Type, 2)))
			disjunction := &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: planpb.BinaryExpr_LogicalOr, Left: exists, Right: call}}}
			source := &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: planpb.BinaryExpr_LogicalAnd, Left: comparison, Right: disjunction}}}
			snapshot := proto.Clone(source)
			result, err := translator.FromExpr(source, semantics.BoolType)
			require.NoError(t, err)
			require.True(t, proto.Equal(snapshot, source))
			require.Equal(t, expressions.And, result.(*expressions.LogicalExpression).Operator())
			require.True(t, result.Type().Equal(semantics.BoolTypeNullable))
			require.Equal(t, expressions.CallKind, result.ChildAt(0).Kind())
			require.True(t, result.ChildAt(0).Type().Equal(semantics.BoolType))
			preserved := result.ChildAt(1).(*expressions.LogicalExpression)
			require.Equal(t, expressions.Or, preserved.Operator())
			require.True(t, preserved.Type().Equal(semantics.BoolTypeNullable))
			for _, child := range preserved.Children() {
				require.Equal(t, expressions.OpaqueKind, child.Kind())
				require.Zero(t, child.ChildCount())
			}
			require.True(t, preserved.ChildAt(0).Type().Equal(semantics.BoolTypeNullable))
			require.Equal(t, name == "unregistered", preserved.ChildAt(1).Type().Nullable())
			exported, err := preserved.ToExpr()
			require.NoError(t, err)
			require.Same(t, exists, exported.GetBinaryExpr().Left)
			require.Same(t, call, exported.GetBinaryExpr().Right)
			again, err := preserved.ToExpr()
			require.NoError(t, err)
			require.Same(t, exists, again.GetBinaryExpr().Left)
			require.Same(t, call, again.GetBinaryExpr().Right)
			// The transparent comparison and preserved regions now export together.
			exported, err = result.ToExpr()
			require.NoError(t, err)
			require.True(t, proto.Equal(snapshot, exported))
		})
	}
}
