package expression_matcher

import (
	"fmt"
	"math"
	"math/rand"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/expression_fingerprint"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	runtimedeclarations "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime/declarations"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	functioncontext "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	functionutils "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

func boolRef(id int64) *expressions.ReferenceExpression {
	return expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: id, DataType: schemapb.DataType_Bool}, semantics.BoolType, "")
}

func logical(op expressions.LogicalOperator, children ...expressions.Expression) *expressions.LogicalExpression {
	return expressions.NewLogicalExpression(op, children)
}

// Repeat the first operand to exercise fingerprint grouping even for a single pair.
func matches(m *ExpressionMatcher, left, right expressions.Expression) bool {
	input := slices.Repeat([]expressions.Expression{left}, smallSetSize+1)
	input[smallSetSize] = right
	return len(m.Deduplicate(input)) == 1
}

func matcherModes(t *testing.T, run func(*testing.T, *ExpressionMatcher)) {
	t.Helper()
	for _, forced := range []bool{false, true} {
		name := "normal"
		if forced {
			name = "all_hashes_collide"
		}
		t.Run(name, func(t *testing.T) {
			matcher := NewExpressionMatcher()
			if forced {
				matcher.hash = func(expressions.Expression) expression_fingerprint.Fingerprint {
					return expression_fingerprint.Fingerprint{}
				}
			}
			run(t, matcher)
		})
	}
}

func TestExpressionMatcherOrderedLogicalOperands(t *testing.T) {
	a, b, c := boolRef(1), boolRef(2), boolRef(3)
	for _, op := range []expressions.LogicalOperator{expressions.And, expressions.Or} {
		t.Run(op.String(), func(t *testing.T) {
			matcherModes(t, func(t *testing.T, m *ExpressionMatcher) {
				left := logical(op, a, b, a, boolRef(2))
				right := logical(op, boolRef(1), boolRef(2), boolRef(1), boolRef(2))
				reordered := logical(op, b, a, a, b)
				shorter := logical(op, a, b)
				for _, size := range []int{smallSetSize, smallSetSize + 1} {
					input := slices.Repeat([]expressions.Expression{left}, size)
					require.True(t, m.Contains(input, right))
					require.False(t, m.Contains(input, reordered))
					require.False(t, m.Contains(input, shorter))
				}
				require.True(t, matches(m, left, right))
				require.False(t, matches(m, left, reordered))
				require.False(t, matches(m, left, shorter))
				require.False(t, matches(m, logical(op, a, a), logical(op, a, b)))
				require.False(t, matches(m, logical(op, a, b), logical(op, a, a)))
				require.False(t, matches(m, logical(op, a, b), logical(op, a, c)))
				require.False(t, matches(m, logical(op, a, b), logical(op, a, b, c)))
				require.False(t, matches(m, logical(op, a, logical(op, b, c)), logical(op, a, b, c)))
				require.False(t, matches(m, logical(op, a, a), a))
				require.True(t, matches(m, logical(expressions.Not, left), logical(expressions.Not, right)))
				require.False(t, matches(m, logical(expressions.And, a, b), logical(expressions.Or, a, b)))
				require.False(t, matches(m, logical(expressions.Not, a), logical(expressions.Not, b)))
				repeated := make([]expressions.Expression, 512)
				for i := range repeated {
					repeated[i] = boolRef(int64(i%2 + 1))
				}
				wide := logical(op, repeated...)
				require.True(t, matches(m, logical(op, repeated...), wide))
				repeated[len(repeated)-1] = c
				require.False(t, matches(m, logical(op, repeated...), wide))
				require.Same(t, a, left.ChildAt(0))
				require.Same(t, b, left.ChildAt(1))
				require.Equal(t, 4, left.ChildCount())
			})
		})
	}
}

func TestExpressionMatcherDeduplicateOrder(t *testing.T) {
	matcherModes(t, func(t *testing.T, m *ExpressionMatcher) {
		a, b, c := boolRef(1), boolRef(2), boolRef(3)
		input := []expressions.Expression{b, a, boolRef(2), c, a, boolRef(1)}
		require.Equal(t, []expressions.Expression{b, a, c}, m.Deduplicate(input))
		require.Len(t, input, 6)
		require.Same(t, b, input[0])
		// Equal opaque payloads intentionally hash together but are distinct occurrences.
		native := &planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}
		x := expressions.NewOpaqueExpression(native, semantics.BoolType, "x")
		y := expressions.NewOpaqueExpression(native, semantics.BoolType, "y")
		require.Equal(t, []expressions.Expression{x, y}, m.Deduplicate([]expressions.Expression{x, y, x}))
	})
}

func TestExpressionMatcherReferencesAndLiterals(t *testing.T) {
	plain := boolRef(1)
	column := &planpb.ColumnInfo{FieldId: 1, DataType: schemapb.DataType_Bool, IsPrimaryKey: true, IsAutoID: true}
	column.ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 0x01})
	metadata := expressions.NewReferenceExpression(column, semantics.BoolType, "other label")
	column.NestedPath = []string{"nested"}
	path := expressions.NewReferenceExpression(column, semantics.BoolType, "")
	column.NestedPath = nil
	column.IsElementLevel = true
	element := expressions.NewReferenceExpression(column, semantics.BoolType, "")
	column.IsElementLevel = false
	column.Nullable = true
	nullable := expressions.NewReferenceExpression(column, semantics.BoolTypeNullable, "")
	value := semantics.NewInteger(semantics.Int64Type, 7)
	literal := expressions.NewLiteralExpression(value)
	floatLiteral := func(typ *semantics.Type, value float64) expressions.Expression {
		return expressions.NewLiteralExpression(semantics.NewFloat(typ, value))
	}
	cases := []struct {
		name        string
		left, right expressions.Expression
		want        bool
	}{
		{"column_identity", plain, boolRef(1), true},
		{"metadata_not_identity", plain, metadata, true},
		{"field", plain, boolRef(2), false},
		{"path", plain, path, false},
		{"element_scope", plain, element, false},
		{"complete_type", plain, nullable, false},
		{"literal", literal, expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 7)), true},
		{"payload", literal, expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 8)), false},
		{"template", literal, expressions.NewTemplateLiteralExpression(value, "x"), true},
		{"same_template", expressions.NewTemplateLiteralExpression(value, "x"), expressions.NewTemplateLiteralExpression(value, "x"), true},
		{"template_name", expressions.NewTemplateLiteralExpression(value, "x"), expressions.NewTemplateLiteralExpression(value, "y"), true},
		{"signed_zero", floatLiteral(semantics.Float64Type, 0), floatLiteral(semantics.Float64Type, math.Copysign(0, -1)), false},
		{"float_width", floatLiteral(semantics.Float32Type, 1), floatLiteral(semantics.Float64Type, 1), false},
		{"canonical_nan", floatLiteral(semantics.Float64Type, math.NaN()), floatLiteral(semantics.Float64Type, math.Float64frombits(0x7ff0000000000001)), true},
	}
	matcherModes(t, func(t *testing.T, m *ExpressionMatcher) {
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				require.Equal(t, tc.want, matches(m, tc.left, tc.right))
				require.Equal(t, tc.want, matches(m, tc.right, tc.left))
			})
		}
	})
}

func TestExpressionMatcherCallsAndSpecialForms(t *testing.T) {
	catalog := functioncontext.NewFunctionCatalog(runtimedeclarations.ScalarComparisonDeclarations())
	ctx := functioncontext.NewFunctionContext(catalog, nil)
	otherCtx := functioncontext.NewFunctionContext(catalog, nil)
	foreign := functioncontext.NewFunctionContext(functioncontext.NewFunctionCatalog(runtimedeclarations.ScalarComparisonDeclarations()), nil)
	call := func(ctx *functioncontext.FunctionContext, op functionutils.OperatorType, left, right expressions.Expression) expressions.Expression {
		handle, err := ctx.ComparisonFunction(op, left.Type(), right.Type())
		require.NoError(t, err)
		expr, err := expressions.NewCallExpression(ctx, handle, []expressions.Expression{left, right})
		require.NoError(t, err)
		return expr
	}
	a, b := boolRef(1), boolRef(2)
	left := call(ctx, functionutils.Equal, a, b)
	in := func(children ...expressions.Expression) expressions.Expression {
		return expressions.NewSpecialFormExpression(expressions.In, children)
	}
	isNull := func(child expressions.Expression) expressions.Expression {
		return expressions.NewSpecialFormExpression(expressions.IsNull, []expressions.Expression{child})
	}
	matcherModes(t, func(t *testing.T, m *ExpressionMatcher) {
		require.True(t, matches(m, left, call(ctx, functionutils.Equal, boolRef(1), boolRef(2))))
		require.False(t, matches(m, left, call(otherCtx, functionutils.Equal, a, b)))
		require.False(t, matches(m, left, call(foreign, functionutils.Equal, a, b)))
		require.False(t, matches(m, left, call(ctx, functionutils.NotEqual, a, b)))
		require.False(t, matches(m, left, call(ctx, functionutils.Equal, b, a)))
		require.True(t, matches(m, call(ctx, functionutils.Equal, logical(expressions.And, a, b), a),
			call(ctx, functionutils.Equal, logical(expressions.And, boolRef(1), boolRef(2)), a)))
		require.False(t, matches(m, call(ctx, functionutils.Equal, logical(expressions.And, a, b), a),
			call(ctx, functionutils.Equal, logical(expressions.And, b, a), a)))
		require.True(t, matches(m, in(a, b, a), in(boolRef(1), boolRef(2), boolRef(1))))
		require.False(t, matches(m, in(a, b, a), in(a, a, b)))
		require.False(t, matches(m, in(a, b), in(a, b, b)))
		require.False(t, matches(m, in(a), isNull(a)))
		require.False(t, matches(m, isNull(a), isNull(b)))
		require.False(t, matches(m, isNull(logical(expressions.Or, a, b)), isNull(logical(expressions.Or, b, a))))
	})
}

func TestExpressionMatcherElementFilters(t *testing.T) {
	native := &planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}
	opaque := expressions.NewOpaqueExpression(native, semantics.BoolType, "")
	other := expressions.NewOpaqueExpression(native, semantics.BoolType, "")
	a, b := boolRef(1), boolRef(2)
	scope := new(expressions.FieldScopeId)
	filter := func(element *expressions.OpaqueExpression, predicate expressions.Expression, name string) expressions.Expression {
		return expressions.NewElementFilterExpression(element, predicate, name, scope)
	}
	matcherModes(t, func(t *testing.T, m *ExpressionMatcher) {
		require.True(t, matches(m, filter(opaque, nil, "items"), filter(opaque, nil, "items")))
		require.False(t, matches(m, filter(opaque, nil, "items"), expressions.NewElementFilterExpression(opaque, nil, "items", new(expressions.FieldScopeId))))
		require.False(t, matches(m, filter(opaque, nil, "items"), filter(other, nil, "items")))
		require.False(t, matches(m, filter(opaque, nil, "items"), filter(opaque, nil, "other")))
		require.False(t, matches(m, filter(opaque, nil, "items"), filter(opaque, a, "items")))
		require.False(t, matches(m, filter(opaque, a, "items"), filter(opaque, b, "items")))
		require.True(t, matches(m, filter(opaque, logical(expressions.And, a, b), "items"),
			filter(opaque, logical(expressions.And, boolRef(1), boolRef(2)), "items")))
		require.False(t, matches(m, filter(opaque, logical(expressions.And, a, b), "items"),
			filter(opaque, logical(expressions.And, b, a), "items")))
	})
}

// Compare against an equality-only oracle, including partial and total hash collisions.
func TestExpressionMatcherSetOperations(t *testing.T) {
	for _, groups := range []int{0, 1, 4} {
		t.Run(fmt.Sprintf("hash_groups=%d", groups), func(t *testing.T) {
			m := NewExpressionMatcher()
			if groups > 0 {
				hasher := &expression_fingerprint.ExpressionHasher{}
				m.hash = func(expr expressions.Expression) expression_fingerprint.Fingerprint {
					return hasher.Hash(boolRef(expr.(*expressions.ReferenceExpression).FieldID() % int64(groups)))
				}
			}
			rng := rand.New(rand.NewSource(42))
			for trial := 0; trial < 200; trial++ {
				makeInput := func() []expressions.Expression {
					input := make([]expressions.Expression, rng.Intn(40))
					for i := range input {
						input[i] = boolRef(int64(rng.Intn(16)))
					}
					return input
				}
				left, right := makeInput(), makeInput()
				leftBefore, rightBefore := slices.Clone(left), slices.Clone(right)
				wantUnique := make([]expressions.Expression, 0)
				var wantIntersection, wantDifference []expressions.Expression
				for _, expr := range left {
					if !slices.ContainsFunc(wantUnique, expr.EquivalentConservatively) {
						wantUnique = append(wantUnique, expr)
					}
					if slices.ContainsFunc(right, expr.EquivalentConservatively) {
						wantIntersection = append(wantIntersection, expr)
					} else {
						wantDifference = append(wantDifference, expr)
					}
				}
				check := func(want, got []expressions.Expression) {
					require.Equal(t, len(want), len(got))
					for i := range want {
						require.Same(t, want[i], got[i])
					}
				}
				check(wantUnique, m.Deduplicate(left))
				check(wantIntersection, m.Intersect(left, right))
				require.Equal(t, len(wantIntersection), m.IntersectionSize(left, right))
				check(wantDifference, m.SetDifference(left, right))
				// Compare pointer multiplicities: unstable results must reuse the same
				// representatives, including every matching left occurrence.
				counts := func(input []expressions.Expression) map[expressions.Expression]int {
					result := make(map[expressions.Expression]int)
					for _, expr := range input {
						result[expr]++
					}
					return result
				}
				require.Equal(t, counts(wantUnique), counts(m.DeduplicateUnstable(left)))
				require.Equal(t, counts(wantIntersection), counts(m.IntersectUnstable(left, right)))
				require.Equal(t, counts(wantDifference), counts(m.SetDifferenceUnstable(left, right)))
				check(leftBefore, left)
				check(rightBefore, right)
			}
			require.Nil(t, m.Intersect(nil, nil))
			require.Empty(t, m.Deduplicate(nil))
			require.Nil(t, m.IntersectUnstable(nil, nil))
			require.Empty(t, m.DeduplicateUnstable(nil))
		})
	}
}

func TestExpressionMatcherHashesEachOccurrenceOnce(t *testing.T) {
	input := make([]expressions.Expression, smallSetSize+1)
	for i := range input {
		input[i] = boolRef(int64(i % 2))
	}
	m := NewExpressionMatcher()
	hash, calls := m.hash, 0
	m.hash = func(expr expressions.Expression) expression_fingerprint.Fingerprint {
		calls++
		return hash(expr)
	}
	m.Deduplicate(input)
	require.Equal(t, len(input), calls)
	calls = 0
	m.Intersect(input, input)
	require.Equal(t, 2*len(input), calls)
}

func TestExpressionMatcherUnstableOpaqueCollisions(t *testing.T) {
	native := &planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}
	x := expressions.NewOpaqueExpression(native, semantics.BoolType, "x")
	y := expressions.NewOpaqueExpression(native, semantics.BoolType, "y")
	m := NewExpressionMatcher()
	require.ElementsMatch(t, []expressions.Expression{x, y}, m.DeduplicateUnstable([]expressions.Expression{x, y, x}))
	result := m.IntersectUnstable([]expressions.Expression{x, y, x}, []expressions.Expression{x})
	require.Len(t, result, 2)
	for _, expr := range result {
		require.Same(t, x, expr)
	}
	require.Nil(t, m.IntersectUnstable([]expressions.Expression{x}, []expressions.Expression{y}))
}

func TestExpressionMatcherIntersectAll(t *testing.T) {
	matcherModes(t, func(t *testing.T, m *ExpressionMatcher) {
		rng := rand.New(rand.NewSource(42))
		for trial := 0; trial < 200; trial++ {
			inputs := make([][]expressions.Expression, rng.Intn(7))
			before := make([][]expressions.Expression, len(inputs))
			for i := range inputs {
				inputs[i] = make([]expressions.Expression, rng.Intn(20))
				for j := range inputs[i] {
					inputs[i][j] = boolRef(int64(rng.Intn(8)))
				}
				before[i] = slices.Clone(inputs[i])
			}
			// Equality-only oracle, independent of fingerprints and two-way intersection.
			var want []expressions.Expression
			if len(inputs) > 0 {
				for _, expr := range inputs[0] {
					present := true
					for _, input := range inputs[1:] {
						present = present && slices.ContainsFunc(input, expr.EquivalentConservatively)
					}
					if present {
						want = append(want, expr)
					}
				}
			}
			got := m.IntersectAll(inputs...)
			require.Len(t, got, len(want))
			for i := range want {
				require.Same(t, want[i], got[i])
			}
			unstable := m.IntersectAllUnstable(inputs...)
			counts := make(map[expressions.Expression]int)
			for _, expr := range want {
				counts[expr]++
			}
			require.Len(t, unstable, len(want))
			for _, expr := range unstable {
				require.Positive(t, counts[expr])
				counts[expr]--
			}
			for i := range inputs {
				for j := range inputs[i] {
					require.Same(t, before[i][j], inputs[i][j])
				}
			}
			// Results must not alias source slices, including the single-input case.
			if len(got) > 0 {
				got[0] = nil
				unstable[0] = nil
				require.Same(t, before[0][0], inputs[0][0])
			}
		}
	})
}

func TestExpressionMatcherIntersectAllEarlyExit(t *testing.T) {
	for _, unstable := range []bool{false, true} {
		m := NewExpressionMatcher()
		intersect := m.IntersectAll
		if unstable {
			intersect = m.IntersectAllUnstable
		}
		a, b, c := boolRef(1), boolRef(2), boolRef(3)
		hash, calls := m.hash, 0
		m.hash = func(expr expressions.Expression) expression_fingerprint.Fingerprint {
			calls++
			return hash(expr)
		}
		require.Nil(t, intersect())
		require.Nil(t, intersect([]expressions.Expression{a}, nil))
		require.Zero(t, calls)
		require.Nil(t, intersect([]expressions.Expression{a}, []expressions.Expression{b}, []expressions.Expression{c}))
		require.Zero(t, calls) // Small inputs do not compute fingerprints.
		calls = 0
		result := intersect([]expressions.Expression{a, a}, []expressions.Expression{a}, []expressions.Expression{a})
		require.Len(t, result, 2)
		require.Zero(t, calls)
		large := make([]expressions.Expression, smallSetSize+1)
		for i := range large {
			large[i] = a
		}
		require.Nil(t, intersect(large, []expressions.Expression{b}, []expressions.Expression{c}))
		require.Equal(t, len(large)+1, calls) // The third input is never hashed.
		calls = 0
		result = intersect(large, []expressions.Expression{a}, []expressions.Expression{a})
		require.Len(t, result, len(large))
		require.Equal(t, len(large)+2, calls) // Intermediate pairs are never rehashed.
	}
}

func TestExpressionMatcherSetDifferenceOccurrences(t *testing.T) {
	matcherModes(t, func(t *testing.T, m *ExpressionMatcher) {
		native := &planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}
		x := expressions.NewOpaqueExpression(native, semantics.BoolType, "x")
		y := expressions.NewOpaqueExpression(native, semantics.BoolType, "y")
		for _, difference := range []func([]expressions.Expression, []expressions.Expression) []expressions.Expression{
			m.SetDifference, m.SetDifferenceUnstable,
		} {
			input := []expressions.Expression{x, x, y, y}
			result := difference(input, []expressions.Expression{x})
			require.Len(t, result, 2)
			for _, expr := range result {
				require.Same(t, y, expr)
			}
			require.Nil(t, difference(input, input))
			require.Empty(t, difference(nil, input))
			require.Empty(t, difference(nil, nil))
			// Empty-right and nonempty-right results must not alias the source slice.
			result[0] = nil
			require.Same(t, y, input[2])
			copy := difference(input, nil)
			require.Len(t, copy, len(input))
			copy[0] = nil
			require.Same(t, x, input[0])
		}
	})
}

func TestExpressionMatcherIntersectionSize(t *testing.T) {
	matcherModes(t, func(t *testing.T, m *ExpressionMatcher) {
		a, b, c := boolRef(1), boolRef(2), boolRef(3)
		left := []expressions.Expression{a, b}
		right := []expressions.Expression{boolRef(2), c}
		require.Equal(t, 1, m.IntersectionSize(left, right))
		require.Equal(t, 1, m.IntersectionSize(right, left))
		require.Equal(t, 2, m.IntersectionSize(left, left))
		require.Zero(t, m.IntersectionSize(nil, right))
		require.Zero(t, m.IntersectionSize(left, nil))
		// Duplicates follow the same left-occurrence semantics as intersection.
		require.Equal(t, 2, m.IntersectionSize([]expressions.Expression{a, a, b}, []expressions.Expression{boolRef(1)}))
		native := &planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}
		x := expressions.NewOpaqueExpression(native, semantics.BoolType, "x")
		y := expressions.NewOpaqueExpression(native, semantics.BoolType, "y")
		require.Zero(t, m.IntersectionSize([]expressions.Expression{x}, []expressions.Expression{y}))
	})
}

func TestExpressionMatcherSmallInputsSkipHashing(t *testing.T) {
	m := &ExpressionMatcher{hash: func(expressions.Expression) expression_fingerprint.Fingerprint {
		t.Fatal("small set operation computed a fingerprint")
		return expression_fingerprint.Fingerprint{}
	}}
	for size := 0; size <= smallSetSize; size++ {
		left, right := make([]expressions.Expression, size), make([]expressions.Expression, size)
		for i := range left {
			left[i], right[i] = boolRef(int64(i)), boolRef(int64(i))
		}
		require.False(t, m.Contains(left, boolRef(-1)))
		if size > 0 {
			require.True(t, m.Contains(left, right[0]))
		}
		for _, run := range []func([]expressions.Expression) []expressions.Expression{m.Deduplicate, m.DeduplicateUnstable} {
			got := run(left)
			require.Len(t, got, size)
			if size > 0 {
				require.Same(t, left[0], got[0])
				got[0] = nil
				require.NotNil(t, left[0])
			}
		}
		for _, run := range []func([]expressions.Expression, []expressions.Expression) []expressions.Expression{m.Intersect, m.IntersectUnstable} {
			got := run(left, right)
			require.Len(t, got, size)
			if size > 0 {
				require.Same(t, left[0], got[0])
				got[0] = nil
				require.NotNil(t, left[0])
			}
		}
		require.Equal(t, size, m.IntersectionSize(left, right))
		for _, run := range []func(...[]expressions.Expression) []expressions.Expression{m.IntersectAll, m.IntersectAllUnstable} {
			require.Nil(t, run())
			require.Nil(t, run(left, nil))
			for _, inputs := range [][][]expressions.Expression{{left}, {left, right, left}} {
				got := run(inputs...)
				require.Len(t, got, size)
				if size > 0 {
					require.Same(t, left[0], got[0])
					got[0] = nil
					require.NotNil(t, left[0])
				}
			}
		}
		for _, run := range []func([]expressions.Expression, []expressions.Expression) []expressions.Expression{m.SetDifference, m.SetDifferenceUnstable} {
			require.Empty(t, run(left, right))
			for _, right := range [][]expressions.Expression{nil, {boolRef(-1)}} {
				got := run(left, right)
				require.Len(t, got, size)
				if size > 0 {
					require.Same(t, left[0], got[0])
					got[0] = nil
					require.NotNil(t, left[0])
				}
			}
		}
	}
	// A single multiway input needs only a private copy, regardless of size.
	large := make([]expressions.Expression, smallSetSize+1)
	for i := range large {
		large[i] = boolRef(int64(i))
	}
	require.Len(t, m.IntersectAll(large), len(large))
	require.Len(t, m.IntersectAllUnstable(large), len(large))
}

func TestExpressionMatcherSmallAndGeneralPathsAgree(t *testing.T) {
	matcherModes(t, func(t *testing.T, m *ExpressionMatcher) {
		for _, leftSize := range []int{0, 1, smallSetSize, smallSetSize + 1, 16} {
			for _, rightSize := range []int{0, 1, smallSetSize, smallSetSize + 1, 16} {
				left, right := make([]expressions.Expression, leftSize), make([]expressions.Expression, rightSize)
				for i := range left {
					left[i] = boolRef(int64(i % 3))
				}
				for i := range right {
					right[i] = boolRef(int64(i%3 + 1))
				}
				beforeLeft, beforeRight := slices.Clone(left), slices.Clone(right)
				var intersection, difference []expressions.Expression
				unique := make([]expressions.Expression, 0)
				for _, expr := range left {
					if !slices.ContainsFunc(unique, expr.EquivalentConservatively) {
						unique = append(unique, expr)
					}
					if slices.ContainsFunc(right, expr.EquivalentConservatively) {
						intersection = append(intersection, expr)
					} else {
						difference = append(difference, expr)
					}
				}
				check := func(want, got []expressions.Expression, ordered bool) {
					require.Len(t, got, len(want))
					counts := make(map[expressions.Expression]int)
					for _, expr := range want {
						counts[expr]++
					}
					for i, expr := range got {
						require.Positive(t, counts[expr])
						counts[expr]--
						if ordered {
							require.Same(t, want[i], expr)
						}
					}
					if len(got) > 0 {
						got[0] = nil
					}
				}
				check(unique, m.Deduplicate(left), true)
				check(unique, m.DeduplicateUnstable(left), false)
				check(intersection, m.Intersect(left, right), true)
				check(intersection, m.IntersectUnstable(left, right), false)
				require.Equal(t, len(intersection), m.IntersectionSize(left, right))
				check(intersection, m.IntersectAll(left, right, left), true)
				check(intersection, m.IntersectAllUnstable(left, right, left), false)
				check(difference, m.SetDifference(left, right), true)
				check(difference, m.SetDifferenceUnstable(left, right), false)
				for _, target := range []expressions.Expression{boolRef(0), boolRef(1), boolRef(9)} {
					require.Equal(t, slices.ContainsFunc(left, target.EquivalentConservatively), m.Contains(left, target))
				}
				for i := range left {
					require.Same(t, beforeLeft[i], left[i])
				}
				for i := range right {
					require.Same(t, beforeRight[i], right[i])
				}
			}
		}
	})
}

// Force the fingerprint path as well as exact matching for bound constants.
func TestBoundTemplateMatchingAcrossNames(t *testing.T) {
	matcherModes(t, func(t *testing.T, matcher *ExpressionMatcher) {
		value := semantics.NewInteger(semantics.Int64Type, 7)
		plain := expressions.NewLiteralExpression(value)
		operands := []expressions.Expression{plain}
		for _, name := range []string{"a", "b", "c", "d", "e"} {
			operands = append(operands, expressions.NewTemplateLiteralExpression(value, name))
		}
		differentValue := expressions.NewTemplateLiteralExpression(semantics.NewInteger(semantics.Int64Type, 8), "a")
		differentType := expressions.NewTemplateLiteralExpression(semantics.NewInteger(semantics.Int64TypeNullable, 7), "a")
		operands = append(operands, differentValue, differentType)
		require.Equal(t, []expressions.Expression{plain, differentValue, differentType}, matcher.Deduplicate(operands))
	})
}

func TestExpressionMatcherFieldScopes(t *testing.T) {
	matcherModes(t, func(t *testing.T, m *ExpressionMatcher) {
		column := &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Bool, IsElementLevel: true}
		scope, otherScope := new(expressions.FieldScopeId), new(expressions.FieldScopeId)
		ref := func(scope *expressions.FieldScopeId) expressions.Expression {
			return expressions.NewScopedReferenceExpression(column, semantics.BoolType, "", scope)
		}
		first, same, other := ref(scope), ref(scope), ref(otherScope)
		for _, count := range []int{2, 6} {
			candidates := make([]expressions.Expression, count)
			for i := range candidates {
				candidates[i] = ref(scope)
			}
			require.True(t, m.Contains(candidates, same))
			require.False(t, m.Contains(candidates, other))
			candidates[0], candidates[1] = first, other
			unique := m.Deduplicate(candidates)
			require.Len(t, unique, 2)
			require.Same(t, first, unique[0])
			require.Same(t, other, unique[1])
		}
	})
}

func TestMatchBindingAndMetadata(t *testing.T) {
	matcherModes(t, func(t *testing.T, m *ExpressionMatcher) {
		scope := new(expressions.FieldScopeId)
		body := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
		source := &planpb.Expr{Expr: &planpb.Expr_MatchExpr{MatchExpr: &planpb.MatchExpr{StructName: "items", MatchType: planpb.MatchType_MatchAny}}}
		first := expressions.NewMatchExpression(source, body, scope)
		same := expressions.NewMatchExpression(source, body, scope)
		distinct := expressions.NewMatchExpression(source, body, new(expressions.FieldScopeId))
		metadata := &planpb.Expr{Expr: &planpb.Expr_MatchExpr{MatchExpr: &planpb.MatchExpr{StructName: "items", MatchType: planpb.MatchType_MatchAny}}}
		metadata.GetMatchExpr().ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 0x01})
		changed := expressions.NewMatchExpression(metadata, body, scope)
		require.True(t, matches(m, first, same))
		require.False(t, matches(m, first, distinct))
		require.False(t, matches(m, first, changed))
		require.Len(t, m.Deduplicate([]expressions.Expression{first, same, distinct, changed, first, same}), 3)
	})
}
