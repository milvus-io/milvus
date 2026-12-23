package domain_merge_rewriter

import (
	"cmp"
	"fmt"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/interpreter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

type builder struct {
	ctx *fc.FunctionContext
	ref *expressions.ReferenceExpression
}

func newBuilder(t *testing.T, ctx *fc.FunctionContext, typ *semantics.Type, fieldID int64, name string) *builder {
	t.Helper()
	column := &planpb.ColumnInfo{FieldId: fieldID, DataType: typ.Kind(), Nullable: typ.Nullable()}
	return &builder{ctx: ctx, ref: expressions.NewReferenceExpression(column, typ, name)}
}

func literalInt(n int64) *semantics.Value {
	return semantics.NewInteger(semantics.Int64Type, n)
}

func literalVarchar(s string) *semantics.Value {
	return semantics.NewVarChar(semantics.NewVarCharType(nil, false), s)
}

func (b *builder) cmp(t *testing.T, op fu.OperatorType, value *semantics.Value) expressions.Expression {
	t.Helper()
	literal := expressions.NewLiteralExpression(value)
	handle, err := b.ctx.ComparisonFunction(op, b.ref.Type(), literal.Type())
	require.NoError(t, err)
	call, err := expressions.NewCallExpression(b.ctx, handle, []expressions.Expression{b.ref, literal})
	require.NoError(t, err)
	return call
}

func (b *builder) in(t *testing.T, values ...*semantics.Value) expressions.Expression {
	t.Helper()
	args := make([]expressions.Expression, 0, len(values)+1)
	args = append(args, b.ref)
	for _, value := range values {
		args = append(args, expressions.NewLiteralExpression(value))
	}
	return expressions.NewSpecialFormExpression(expressions.In, args)
}

func (b *builder) templateIn(t *testing.T, name string, values ...*semantics.Value) expressions.Expression {
	t.Helper()
	args := make([]expressions.Expression, 0, len(values)+1)
	args = append(args, b.ref)
	for _, value := range values {
		args = append(args, expressions.NewTemplateLiteralExpression(value, name))
	}
	return expressions.NewSpecialFormExpression(expressions.In, args)
}

func (b *builder) notIn(t *testing.T, values ...*semantics.Value) expressions.Expression {
	t.Helper()
	return expressions.NewLogicalExpression(expressions.Not, []expressions.Expression{b.in(t, values...)})
}

func and(children ...expressions.Expression) expressions.Expression {
	return expressions.NewLogicalExpression(expressions.And, children)
}

func or(children ...expressions.Expression) expressions.Expression {
	return expressions.NewLogicalExpression(expressions.Or, children)
}

func runMerge(t *testing.T, ctx *fc.FunctionContext, source expressions.Expression) expressions.Expression {
	t.Helper()
	result, err := rewriter.NewExpressionTreeRewriter[struct{}](NewDomainMergeRewriter(ctx)).Rewrite(source, struct{}{})
	require.NoError(t, err)
	require.True(t, result.Type().Equal(source.Type()), "type changed: %s -> %s", expressions.PrettyPrint(source), expressions.PrettyPrint(result))
	return result
}

func requireEqualExpr(t *testing.T, expected, actual expressions.Expression) {
	t.Helper()
	require.True(t, actual.Equal(expected), "expected=%s\nactual=%s", expressions.PrettyPrint(expected), expressions.PrettyPrint(actual))
}

func TestDomainMergeAnd(t *testing.T) {
	ctx := runtime.SharedFunctionContext()

	t.Run("in and not in", func(t *testing.T) {
		b := newBuilder(t, ctx, semantics.Int64Type, 101, "Int64Field")
		source := and(b.notIn(t, literalInt(4), literalInt(2), literalInt(2)), b.in(t, literalInt(3), literalInt(2), literalInt(1)))
		expected := b.in(t, literalInt(1), literalInt(3))
		requireEqualExpr(t, expected, runMerge(t, ctx, source))
	})

	t.Run("not in and not in", func(t *testing.T) {
		b := newBuilder(t, ctx, semantics.Int64Type, 101, "Int64Field")
		source := and(b.notIn(t, literalInt(2), literalInt(1)), b.notIn(t, literalInt(3), literalInt(2)))
		expected := or(b.cmp(t, fu.LessThanOrEqual, literalInt(0)), b.cmp(t, fu.GreaterThanOrEqual, literalInt(4)))
		requireEqualExpr(t, expected, runMerge(t, ctx, source))
	})

	t.Run("not in and ne", func(t *testing.T) {
		b := newBuilder(t, ctx, semantics.Int64Type, 101, "Int64Field")
		source := and(b.notIn(t, literalInt(2), literalInt(1)), b.cmp(t, fu.NotEqual, literalInt(3)))
		expected := or(b.cmp(t, fu.LessThanOrEqual, literalInt(0)), b.cmp(t, fu.GreaterThanOrEqual, literalInt(4)))
		requireEqualExpr(t, expected, runMerge(t, ctx, source))
	})

	t.Run("eq and not in", func(t *testing.T) {
		b := newBuilder(t, ctx, semantics.Int64Type, 101, "Int64Field")
		source := and(b.cmp(t, fu.Equal, literalInt(7)), b.notIn(t, literalInt(9), literalInt(8)))
		expected := b.cmp(t, fu.Equal, literalInt(7))
		requireEqualExpr(t, expected, runMerge(t, ctx, source))
	})

	t.Run("in and in", func(t *testing.T) {
		b := newBuilder(t, ctx, semantics.Int64Type, 101, "Int64Field")
		source := and(b.in(t, literalInt(1), literalInt(2)), b.in(t, literalInt(2), literalInt(3)))
		expected := b.cmp(t, fu.Equal, literalInt(2))
		requireEqualExpr(t, expected, runMerge(t, ctx, source))
	})

	t.Run("exclusion folds to false", func(t *testing.T) {
		b := newBuilder(t, ctx, semantics.Int64Type, 101, "Int64Field")
		source := and(b.in(t, literalInt(2), literalInt(1)), b.notIn(t, literalInt(3), literalInt(2), literalInt(1)))
		expected := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, false))
		requireEqualExpr(t, expected, runMerge(t, ctx, source))
	})

	t.Run("varchar in and not in", func(t *testing.T) {
		b := newBuilder(t, ctx, semantics.NewVarCharType(nil, false), 102, "VarCharField")
		source := and(b.in(t, literalVarchar("z"), literalVarchar("b"), literalVarchar("a")), b.notIn(t, literalVarchar("z"), literalVarchar("x"), literalVarchar("z")))
		expected := b.in(t, literalVarchar("a"), literalVarchar("b"))
		requireEqualExpr(t, expected, runMerge(t, ctx, source))
	})

	t.Run("range intersection with second column", func(t *testing.T) {
		x := newBuilder(t, ctx, semantics.Int64Type, 101, "Int64Field")
		y := newBuilder(t, ctx, semantics.Int64Type, 102, "OtherInt64Field")
		source := and(
			x.cmp(t, fu.GreaterThan, literalInt(0)),
			x.cmp(t, fu.GreaterThan, literalInt(10)),
			y.cmp(t, fu.GreaterThan, literalInt(1)),
		)
		expected := and(
			x.cmp(t, fu.GreaterThanOrEqual, literalInt(11)),
			y.cmp(t, fu.GreaterThan, literalInt(1)),
		)
		requireEqualExpr(t, expected, runMerge(t, ctx, source))
	})

	t.Run("multi-column grouping", func(t *testing.T) {
		x := newBuilder(t, ctx, semantics.Int64Type, 101, "Int64Field")
		y := newBuilder(t, ctx, semantics.Int64TypeNullable, 107, "NullableInt64Field")
		source := and(
			x.in(t, literalInt(1), literalInt(2), literalInt(3), literalInt(4), literalInt(5)),
			y.notIn(t, literalInt(1), literalInt(5)),
			x.notIn(t, literalInt(2), literalInt(6)),
			x.notIn(t, literalInt(3), literalInt(7)),
			x.cmp(t, fu.NotEqual, literalInt(4)),
		)
		expected := and(
			x.in(t, literalInt(1), literalInt(5)),
			y.notIn(t, literalInt(1), literalInt(5)),
		)
		requireEqualExpr(t, expected, runMerge(t, ctx, source))
	})
}

func TestDomainMergeOr(t *testing.T) {
	ctx := runtime.SharedFunctionContext()

	t.Run("in or not in", func(t *testing.T) {
		b := newBuilder(t, ctx, semantics.Int64Type, 101, "Int64Field")
		source := or(b.in(t, literalInt(1), literalInt(2)), b.notIn(t, literalInt(4), literalInt(3), literalInt(2)))
		expected := or(b.cmp(t, fu.LessThanOrEqual, literalInt(2)), b.cmp(t, fu.GreaterThanOrEqual, literalInt(5)))
		requireEqualExpr(t, expected, runMerge(t, ctx, source))
	})

	t.Run("eq or not in", func(t *testing.T) {
		b := newBuilder(t, ctx, semantics.Int64Type, 101, "Int64Field")
		source := or(b.cmp(t, fu.Equal, literalInt(2)), b.notIn(t, literalInt(2), literalInt(3)))
		expected := b.cmp(t, fu.NotEqual, literalInt(3))
		requireEqualExpr(t, expected, runMerge(t, ctx, source))
	})

	t.Run("nullable in or not in", func(t *testing.T) {
		b := newBuilder(t, ctx, semantics.Int64TypeNullable, 107, "NullableInt64Field")
		source := or(b.in(t, literalInt(1), literalInt(2)), b.notIn(t, literalInt(2), literalInt(3)))
		expected := b.cmp(t, fu.NotEqual, literalInt(3))
		requireEqualExpr(t, expected, runMerge(t, ctx, source))
	})

	t.Run("not in or not in", func(t *testing.T) {
		b := newBuilder(t, ctx, semantics.Int64Type, 101, "Int64Field")
		source := or(b.notIn(t, literalInt(1), literalInt(2)), b.notIn(t, literalInt(3), literalInt(4)))
		expected := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
		requireEqualExpr(t, expected, runMerge(t, ctx, source))
	})

	t.Run("eq or gt", func(t *testing.T) {
		b := newBuilder(t, ctx, semantics.Int64Type, 101, "Int64Field")
		source := or(b.cmp(t, fu.Equal, literalInt(7)), b.cmp(t, fu.GreaterThan, literalInt(7)))
		expected := b.cmp(t, fu.GreaterThanOrEqual, literalInt(7))
		requireEqualExpr(t, expected, runMerge(t, ctx, source))
	})

	t.Run("eq eq ge", func(t *testing.T) {
		b := newBuilder(t, ctx, semantics.Int64Type, 101, "Int64Field")
		source := or(b.cmp(t, fu.Equal, literalInt(7)), b.cmp(t, fu.Equal, literalInt(6)), b.cmp(t, fu.GreaterThanOrEqual, literalInt(8)))
		expected := b.cmp(t, fu.GreaterThanOrEqual, literalInt(6))
		requireEqualExpr(t, expected, runMerge(t, ctx, source))
	})

	t.Run("eq or lt", func(t *testing.T) {
		b := newBuilder(t, ctx, semantics.Int64Type, 101, "Int64Field")
		source := or(b.cmp(t, fu.Equal, literalInt(7)), b.cmp(t, fu.LessThan, literalInt(7)))
		expected := b.cmp(t, fu.LessThanOrEqual, literalInt(7))
		requireEqualExpr(t, expected, runMerge(t, ctx, source))
	})

	t.Run("varchar eq or lt", func(t *testing.T) {
		b := newBuilder(t, ctx, semantics.NewVarCharType(nil, false), 102, "VarCharField")
		source := or(b.cmp(t, fu.Equal, literalVarchar("b")), b.cmp(t, fu.LessThan, literalVarchar("b")))
		expected := b.cmp(t, fu.LessThanOrEqual, literalVarchar("b"))
		requireEqualExpr(t, expected, runMerge(t, ctx, source))
	})

	t.Run("tautology", func(t *testing.T) {
		b := newBuilder(t, ctx, semantics.Int64Type, 101, "Int64Field")
		source := or(b.cmp(t, fu.LessThan, literalInt(7)), b.cmp(t, fu.Equal, literalInt(7)), b.cmp(t, fu.GreaterThan, literalInt(7)))
		expected := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
		requireEqualExpr(t, expected, runMerge(t, ctx, source))
	})
}

func TestDomainMergeRefusals(t *testing.T) {
	ctx := runtime.SharedFunctionContext()

	t.Run("different columns", func(t *testing.T) {
		x := newBuilder(t, ctx, semantics.Int64Type, 101, "Int64Field")
		y := newBuilder(t, ctx, semantics.Int64Type, 102, "OtherInt64Field")
		source := and(x.in(t, literalInt(1), literalInt(2)), y.in(t, literalInt(1), literalInt(2)))
		result := runMerge(t, ctx, source)
		requireEqualExpr(t, source, result)
	})

	t.Run("bound template atoms merge by value", func(t *testing.T) {
		b := newBuilder(t, ctx, semantics.Int64Type, 101, "Int64Field")
		source := or(
			b.templateIn(t, "a", literalInt(1), literalInt(2)),
			b.templateIn(t, "b", literalInt(3), literalInt(4)),
		)
		result := runMerge(t, ctx, source)
		requireEqualExpr(t, and(b.cmp(t, fu.GreaterThanOrEqual, literalInt(1)), b.cmp(t, fu.LessThanOrEqual, literalInt(4))), result)
	})

	t.Run("non literal candidate", func(t *testing.T) {
		x := newBuilder(t, ctx, semantics.Int64Type, 101, "Int64Field")
		y := newBuilder(t, ctx, semantics.Int64Type, 102, "OtherInt64Field")
		handle, err := ctx.ComparisonFunction(fu.Equal, x.ref.Type(), y.ref.Type())
		require.NoError(t, err)
		comparison, err := expressions.NewCallExpression(ctx, handle, []expressions.Expression{x.ref, y.ref})
		require.NoError(t, err)
		source := and(comparison, x.in(t, literalInt(1), literalInt(2)))
		result := runMerge(t, ctx, source)
		requireEqualExpr(t, source, result)
	})

	t.Run("non simplifying or", func(t *testing.T) {
		x := newBuilder(t, ctx, semantics.Int64Type, 101, "Int64Field")
		y := newBuilder(t, ctx, semantics.Int64Type, 102, "OtherInt64Field")
		source := or(x.in(t, literalInt(1), literalInt(2)), y.in(t, literalInt(3), literalInt(4)))
		result := runMerge(t, ctx, source)
		requireEqualExpr(t, source, result)
	})

	t.Run("nullable universal fold refused", func(t *testing.T) {
		b := newBuilder(t, ctx, semantics.Int64TypeNullable, 107, "NullableInt64Field")
		source := or(b.in(t, literalInt(1), literalInt(2)), b.notIn(t, literalInt(1), literalInt(2)))
		result := runMerge(t, ctx, source)
		requireEqualExpr(t, source, result)
	})

	t.Run("single atom with literal stays", func(t *testing.T) {
		b := newBuilder(t, ctx, semantics.Int64Type, 101, "Int64Field")
		yes := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
		source := and(b.in(t, literalInt(1), literalInt(2)), yes)
		result := runMerge(t, ctx, source)
		requireEqualExpr(t, source, result)
	})
}

func TestDomainMergeIdempotence(t *testing.T) {
	ctx := runtime.SharedFunctionContext()
	b := newBuilder(t, ctx, semantics.Int64Type, 101, "Int64Field")
	source := or(b.cmp(t, fu.Equal, literalInt(7)), b.cmp(t, fu.GreaterThan, literalInt(7)))
	result := runMerge(t, ctx, source)
	again := runMerge(t, ctx, result)
	require.Same(t, result, again)
}

type environment map[*expressions.ReferenceExpression]*semantics.Value

func (e environment) Lookup(reference *expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error) {
	if value, ok := e[reference]; ok {
		return utils.Some(value), nil
	}
	return utils.Optional[*semantics.Value]{}, nil
}

func compareTestValues(left, right *semantics.Value) (int, error) {
	switch left.Type().Kind() {
	case schemapb.DataType_Int64:
		return cmp.Compare(left.Integer(), right.Integer()), nil
	case schemapb.DataType_VarChar:
		return cmp.Compare(left.VarChar(), right.VarChar()), nil
	default:
		return 0, fmt.Errorf("unsupported comparison domain %v", left.Type().Kind())
	}
}

// evalContext registers evaluators for Int64 and VarChar comparisons so the
// interpreter can verify three-valued equivalence, not only shape.
func evalContext() *fc.FunctionContext {
	domains := []struct {
		name string
		typ  *semantics.Type
	}{
		{"int64", semantics.Int64Type},
		{"varchar", semantics.NewVarCharType(nil, false)},
	}
	var entries []declarations.FunctionDeclaration
	var registrations []fc.ImplementationRegistration
	for _, domain := range domains {
		for _, op := range []fu.OperatorType{fu.Equal, fu.NotEqual, fu.LessThan, fu.LessThanOrEqual, fu.GreaterThan, fu.GreaterThanOrEqual} {
			op := op
			name := domain.name + "." + strconv.Itoa(int(op))
			signature := declarations.NewDeclarationSignature(
				[]*declarations.TypeSignature{
					declarations.NewConcreteTypeSignature(domain.typ),
					declarations.NewConcreteTypeSignature(domain.typ),
				},
				declarations.NewConcreteTypeSignature(semantics.BoolType),
			)
			declaration := declarations.NewFunctionDeclaration(
				fu.NewFunctionName("domain_merge_test", name), signature, name,
				utils.Optional[fu.BuiltInFunctionName]{}, utils.Some(op),
				[]fu.NullPolicy{fu.PropagateNull, fu.PropagateNull},
			)
			entries = append(entries, declaration)
			registrations = append(registrations, fc.ImplementationRegistration{
				Name: declaration.Name, Signature: declaration.Signature,
				Implementation: func(arguments []*semantics.Value) (*semantics.Value, error) {
					order, err := compareTestValues(arguments[0], arguments[1])
					if err != nil {
						return nil, err
					}
					var matched bool
					switch op {
					case fu.Equal:
						matched = order == 0
					case fu.NotEqual:
						matched = order != 0
					case fu.LessThan:
						matched = order < 0
					case fu.LessThanOrEqual:
						matched = order <= 0
					case fu.GreaterThan:
						matched = order > 0
					case fu.GreaterThanOrEqual:
						matched = order >= 0
					}
					return semantics.NewBool(semantics.BoolType, matched), nil
				},
			})
		}
	}
	return fc.NewFunctionContext(fc.NewFunctionCatalog(entries), registrations)
}

func checkEquivalence(t *testing.T, ctx *fc.FunctionContext, source, result expressions.Expression, ref *expressions.ReferenceExpression, inputs ...*semantics.Value) {
	t.Helper()
	evaluator := interpreter.NewExpressionInterpreterWithFunctionContext(ctx)
	for _, input := range inputs {
		env := environment{ref: input}
		before, err := evaluator.Evaluate(source, env)
		require.NoError(t, err)
		after, err := evaluator.Evaluate(result, env)
		require.NoError(t, err)
		require.True(t, before.Equal(after), "input=%s before=%s after=%s", input, before, after)
	}
}

func TestDomainMergeEquivalence(t *testing.T) {
	ctx := evalContext()

	t.Run("and exclusion", func(t *testing.T) {
		typ := semantics.Int64Type
		b := newBuilder(t, ctx, typ, 101, "Int64Field")
		source := and(b.in(t, literalInt(1), literalInt(2)), b.notIn(t, literalInt(2), literalInt(3)))
		result := runMerge(t, ctx, source)
		var inputs []*semantics.Value
		for _, n := range []int64{0, 1, 2, 3, 4} {
			inputs = append(inputs, semantics.NewInteger(typ, n))
		}
		checkEquivalence(t, ctx, source, result, b.ref, inputs...)
	})

	t.Run("or range union", func(t *testing.T) {
		typ := semantics.Int64Type
		b := newBuilder(t, ctx, typ, 101, "Int64Field")
		source := or(b.cmp(t, fu.Equal, literalInt(7)), b.cmp(t, fu.GreaterThan, literalInt(7)))
		result := runMerge(t, ctx, source)
		var inputs []*semantics.Value
		for _, n := range []int64{5, 6, 7, 8, 9} {
			inputs = append(inputs, semantics.NewInteger(typ, n))
		}
		checkEquivalence(t, ctx, source, result, b.ref, inputs...)
	})

	t.Run("nullable or", func(t *testing.T) {
		typ := semantics.Int64TypeNullable
		b := newBuilder(t, ctx, typ, 107, "NullableInt64Field")
		source := or(b.in(t, literalInt(1), literalInt(2)), b.notIn(t, literalInt(2), literalInt(3)))
		result := runMerge(t, ctx, source)
		inputs := []*semantics.Value{semantics.NewNull(typ)}
		for _, n := range []int64{0, 1, 2, 3, 4} {
			inputs = append(inputs, semantics.NewInteger(typ, n))
		}
		checkEquivalence(t, ctx, source, result, b.ref, inputs...)
	})
}

// Float32 values reach domain merging after contextual narrowing at import.
func TestDomainMergeFloat32(t *testing.T) {
	ctx := runtime.SharedFunctionContext()
	for _, nullable := range []bool{false, true} {
		b := newBuilder(t, ctx, semantics.Float32Type.WithNullability(nullable), 101, "f")
		one := semantics.NewFloat(semantics.Float32Type, 1)
		two := semantics.NewFloat(semantics.Float32Type, 2)
		cases := []struct {
			name             string
			source, expected expressions.Expression
		}{
			{"union", or(b.cmp(t, fu.Equal, one), b.cmp(t, fu.Equal, two)), b.in(t, one, two)},
			{"intersection", and(b.in(t, one, two), b.cmp(t, fu.NotEqual, one)), b.cmp(t, fu.Equal, two)},
			{"range", or(b.cmp(t, fu.LessThan, one), b.cmp(t, fu.Equal, one)), b.cmp(t, fu.LessThanOrEqual, one)},
		}
		for _, tc := range cases {
			t.Run(fmt.Sprintf("%s/nullable=%t", tc.name, nullable), func(t *testing.T) {
				requireEqualExpr(t, tc.expected, runMerge(t, ctx, tc.source))
			})
		}
		tautology := or(b.in(t, one, two), b.cmp(t, fu.NotEqual, one))
		contradiction := and(b.in(t, one), b.cmp(t, fu.NotEqual, one))
		for _, tc := range []struct {
			source expressions.Expression
			truth  bool
		}{{tautology, true}, {contradiction, false}} {
			expected := tc.source
			if !nullable {
				expected = expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, tc.truth))
			}
			requireEqualExpr(t, expected, runMerge(t, ctx, tc.source))
		}
		template := or(b.templateIn(t, "values", one), b.cmp(t, fu.Equal, two))
		requireEqualExpr(t, b.in(t, one, two), runMerge(t, ctx, template))
	}
}

func TestFilteringScopeReconstruction(t *testing.T) {
	ctx := runtime.SharedFunctionContext()
	scope := new(expressions.FieldScopeId)
	b := newBuilder(t, ctx, semantics.Int64TypeNullable, 1, "x")
	b.ref = expressions.NewScopedReferenceExpression(&planpb.ColumnInfo{FieldId: 1, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, IsElementLevel: true, Nullable: true}, semantics.Int64TypeNullable, "x", scope)
	conflict := and(b.cmp(t, fu.Equal, literalInt(1)), b.cmp(t, fu.Equal, literalInt(3)))
	not := expressions.NewLogicalExpression(expressions.Not, []expressions.Expression{conflict})
	other := newBuilder(t, ctx, semantics.Int64Type.WithNullability(true), 2, "y")
	partial := and(conflict, other.cmp(t, fu.Equal, literalInt(1)))
	opaque := expressions.NewOpaqueExpression(&planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}, semantics.BoolTypeNullable, "opaque")
	for _, body := range []expressions.Expression{conflict, not, partial, and(conflict, opaque)} {
		requireEqualExpr(t, body, runMerge(t, ctx, body))
		carrier := &planpb.Expr{Expr: &planpb.Expr_MatchExpr{MatchExpr: &planpb.MatchExpr{StructName: "items", MatchType: planpb.MatchType_MatchExact, Count: 0}}}
		match := expressions.NewMatchExpression(carrier, body, scope)
		filter := expressions.NewElementFilterExpression(body, conflict, "items", scope)
		for _, source := range []expressions.Expression{match, filter} {
			result := runMerge(t, ctx, source)
			require.Equal(t, source.Kind(), result.Kind())
			if body == conflict {
				lit, ok := result.ChildAt(0).(*expressions.LiteralExpression)
				require.True(t, ok)
				require.False(t, lit.Value().Bool())
				require.True(t, lit.Type().Equal(body.Type()))
			} else {
				requireEqualExpr(t, body, result.ChildAt(0))
			}
			switch result := result.(type) {
			case *expressions.MatchExpression:
				require.Same(t, scope, result.FieldScopeId())
				require.Equal(t, planpb.MatchType_MatchExact, result.MatchType())
				require.Zero(t, result.Count())
			case *expressions.ElementFilterExpression:
				require.Same(t, scope, result.FieldScopeId())
				requireEqualExpr(t, conflict, result.Predicate())
			}
			require.Same(t, body, source.ChildAt(0))
		}
	}
}

func TestFilteringScopeOccurrences(t *testing.T) {
	ctx := runtime.SharedFunctionContext()
	b := newBuilder(t, ctx, semantics.Int64TypeNullable, 1, "x")
	conflict := and(b.cmp(t, fu.Equal, literalInt(1)), b.cmp(t, fu.Equal, literalInt(3)))
	wrap := func(body expressions.Expression) *expressions.MatchExpression {
		return expressions.NewMatchExpression(&planpb.Expr{Expr: &planpb.Expr_MatchExpr{MatchExpr: &planpb.MatchExpr{StructName: "items", MatchType: planpb.MatchType_MatchAny}}}, body, new(expressions.FieldScopeId))
	}
	inner := wrap(conflict)
	outer := wrap(and(inner, conflict))
	source := and(outer, wrap(conflict), expressions.NewLogicalExpression(expressions.Not, []expressions.Expression{conflict}))
	result := runMerge(t, ctx, source)
	outerResult := result.ChildAt(0).(*expressions.MatchExpression)
	innerResult := outerResult.Predicate().ChildAt(0).(*expressions.MatchExpression)
	require.False(t, innerResult.Predicate().(*expressions.LiteralExpression).Value().Bool())
	requireEqualExpr(t, conflict, outerResult.Predicate().ChildAt(1))
	require.False(t, result.ChildAt(1).(*expressions.MatchExpression).Predicate().(*expressions.LiteralExpression).Value().Bool())
	requireEqualExpr(t, source.ChildAt(2), result.ChildAt(2))
	require.Same(t, inner.FieldScopeId(), innerResult.FieldScopeId())
	require.Same(t, outer.FieldScopeId(), outerResult.FieldScopeId())
	require.Same(t, conflict, inner.Predicate())
}
