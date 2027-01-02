package runtime

import (
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	cr "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/concrete_rewriter"
	scoped "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/concrete_rewriter/scoped_contextual_rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	runtimedeclarations "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime/declarations"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/translation"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestSharedFunctionContextConcurrentReuse(t *testing.T) {
	const workers, iterations = 32, 50
	type outcome struct {
		ctx    *fc.FunctionContext
		handle *fc.FunctionHandle
		err    error
	}
	start := make(chan struct{})
	results := make(chan outcome, workers)
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			ctx := SharedFunctionContext()
			bound := uint64(64)
			text := semantics.NewVarCharType(&bound, false)
			var first *fc.FunctionHandle
			for range iterations {
				if ctx != SharedFunctionContext() {
					results <- outcome{err: fmt.Errorf("shared context changed")}
					return
				}
				handle, err := ctx.ComparisonFunction(fu.Equal, text.WithNullability(true), text)
				if err != nil {
					results <- outcome{err: err}
					return
				}
				if first != nil && !first.Equal(handle) {
					results <- outcome{err: fmt.Errorf("comparison identity changed")}
					return
				}
				first = handle
			}
			results <- outcome{ctx: ctx, handle: first}
		}()
	}
	close(start)
	wg.Wait()
	close(results)
	var first outcome
	for result := range results {
		require.NoError(t, result.err)
		require.NotNil(t, result.ctx)
		require.NotNil(t, result.handle)
		if first.ctx == nil {
			first = result
		} else {
			require.Same(t, first.ctx, result.ctx)
			require.True(t, first.handle.Equal(result.handle))
		}
	}
}

func TestSharedFunctionContextOwnershipAndUnavailableFunctions(t *testing.T) {
	ctx := SharedFunctionContext()
	foreign := fc.NewFunctionContext(fc.NewFunctionCatalog(runtimedeclarations.ScalarComparisonDeclarations()), nil)
	handle, err := foreign.ComparisonFunction(fu.Equal, semantics.Int64Type, semantics.Int64Type)
	require.NoError(t, err)
	_, err = ctx.Metadata(handle)
	requireCatalogError(t, err, fc.IncompatibleHandle)
	_, err = ctx.Evaluate(handle, []*semantics.Value{semantics.NewInteger(semantics.Int64Type, 1), semantics.NewInteger(semantics.Int64Type, 1)})
	requireCatalogError(t, err, fc.IncompatibleHandle)
	_, err = ctx.LookupFunction(fu.NewFunctionName("milvus", "unknown"), nil)
	requireCatalogError(t, err, fc.UnsupportedLookup)
	array := semantics.NewArrayType(semantics.Int64Type, false)
	_, err = ctx.LookupBuiltInFunction(fu.BuiltInArrayContains, []*semantics.Type{array, semantics.Float64Type})
	requireCatalogError(t, err, fc.UnsupportedLookup)
	// Arithmetic is registered in the shared catalog; only mismatched domains remain unavailable.
	handle, err = ctx.ArithmeticFunction(fu.Add, []*semantics.Type{semantics.Int64Type, semantics.Int64Type})
	require.NoError(t, err)
	require.True(t, ctx.IsArithmeticFunction(handle))
	_, err = ctx.ArithmeticFunction(fu.Add, []*semantics.Type{semantics.NewVarCharType(nil, false), semantics.Int64Type})
	requireCatalogError(t, err, fc.UnsupportedLookup)
	handle, err = ctx.ComparisonFunction(fu.Equal, semantics.Int64Type, semantics.Int64Type)
	require.NoError(t, err)
	value, err := ctx.Evaluate(handle, []*semantics.Value{semantics.NewInteger(semantics.Int64Type, 1), semantics.NewInteger(semantics.Int64Type, 1)})
	require.Nil(t, value)
	var evaluation *fc.EvaluationError
	require.ErrorAs(t, err, &evaluation)
	require.Equal(t, fc.EvaluationUnavailable, evaluation.Category())
	value, err = ctx.Evaluate(handle, []*semantics.Value{semantics.NewNull(semantics.Int64TypeNullable), semantics.NewInteger(semantics.Int64Type, 1)})
	require.NoError(t, err)
	require.True(t, value.IsNull())
}

func TestSharedFunctionContextPredicatePipeline(t *testing.T) {
	ctx := SharedFunctionContext()
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "age", DataType: schemapb.DataType_Int64, Nullable: true},
		{FieldID: 101, Name: "doc", DataType: schemapb.DataType_JSON},
	}})
	require.NoError(t, err)
	column := &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64, Nullable: true}
	value := func(n int64) *planpb.GenericValue {
		return &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: n}}
	}
	contains := &planpb.Expr{Expr: &planpb.Expr_JsonContainsExpr{JsonContainsExpr: &planpb.JSONContainsExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_JSON, NestedPath: []string{"tags"}},
		Op:         planpb.JSONContainsExpr_Contains, Elements: []*planpb.GenericValue{value(3)}, ElementsSameType: true,
	}}}
	in := &planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: &planpb.TermExpr{ColumnInfo: column, Values: []*planpb.GenericValue{value(1), value(2)}}}}
	notNull := &planpb.Expr{Expr: &planpb.Expr_NullExpr{NullExpr: &planpb.NullExpr{ColumnInfo: column, Op: planpb.NullExpr_IsNotNull}}}
	and := func(left, right *planpb.Expr) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: planpb.BinaryExpr_LogicalAnd, Left: left, Right: right}}}
	}
	source := and(and(in, notNull), contains)
	before := proto.Clone(source)
	result, err := translation.NewTranslator(helper, ctx).FromExpr(source, semantics.BoolType)
	require.NoError(t, err)
	for _, rule := range []rewriter.ExpressionRewriter[struct{}]{
		scoped.NewScopedContextualRewriter(ctx), cr.NewBooleanCleanupRewriter(ctx), cr.NewLogicalFlatteningRewriter(),
		cr.NewArrayContainsNormalizationRewriter(), cr.NewArrayContainmentGroupingRewriter(),
	} {
		result, err = rewriter.NewExpressionTreeRewriter[struct{}](rule).Rewrite(result, struct{}{})
		require.NoError(t, err)
	}
	require.True(t, result.Type().Equal(semantics.BoolTypeNullable))
	var opaque []expressions.Expression
	pending := []expressions.Expression{result}
	for len(pending) > 0 {
		node := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if node.Kind() == expressions.OpaqueKind {
			opaque = append(opaque, node)
		}
		pending = append(pending, node.Children()...)
	}
	require.Len(t, opaque, 1)
	preserved, err := opaque[0].ToExpr()
	require.NoError(t, err)
	require.True(t, proto.Equal(contains, preserved))
	_, err = result.ToExpr()
	require.NoError(t, err)
	require.True(t, proto.Equal(before, source))
}

func requireCatalogError(t *testing.T, err error, category fc.CatalogErrorCategory) {
	t.Helper()
	var catalogErr *fc.CatalogError
	require.ErrorAs(t, err, &catalogErr)
	require.Equal(t, category, catalogErr.Category())
}
