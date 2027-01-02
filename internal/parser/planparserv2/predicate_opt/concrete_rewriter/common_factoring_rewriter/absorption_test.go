package common_factoring_rewriter

import (
	"fmt"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/expression_fingerprint"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

func absorptionPredicate(t *testing.T, id int64, nullable bool) expressions.Expression {
	t.Helper()
	ref := expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: id, DataType: schemapb.DataType_Bool, Nullable: nullable}, semantics.BoolType.WithNullability(nullable), "")
	return admissionCall(t, runtime.SharedFunctionContext(), fu.Equal, ref, expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, true)))
}

func TestAbsorptionSignatures(t *testing.T) {
	for _, outer := range []expressions.LogicalOperator{expressions.And, expressions.Or} {
		for _, collision := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/collision=%t", outer, collision), func(t *testing.T) {
				if collision {
					patch := mockey.Mock(expression_fingerprint.Fingerprint.Signature).Return(uint64(1)).Build()
					defer patch.UnPatch()
				}
				inner := expressions.And
				if outer == expressions.And {
					inner = expressions.Or
				}
				a, b := absorptionPredicate(t, 1, false), absorptionPredicate(t, 2, false)
				children := []expressions.Expression{logical(inner, a, b), absorptionPredicate(t, 1, false)}
				for i := 0; i < absorptionSignatureThreshold; i++ {
					children = append(children, absorptionPredicate(t, int64(i+10), false))
				}
				rule := NewCommonFactoringRewriter(runtime.SharedFunctionContext())
				node := expressions.NewLogicalExpression(outer, children)
				groups, err := rule.absorptionGroups(node)
				require.NoError(t, err)
				for _, group := range groups {
					require.NotZero(t, group.signature)
				}
				result, err := rule.absorb(node)
				require.NoError(t, err)
				require.True(t, result.Equal(expressions.NewLogicalExpression(outer, children[1:])))
			})
		}
	}
}

func TestAbsorptionGroups(t *testing.T) {
	a, b, c := absorptionPredicate(t, 1, false), absorptionPredicate(t, 2, false), absorptionPredicate(t, 3, false)
	sameA := absorptionPredicate(t, 1, false)
	for _, outer := range []expressions.LogicalOperator{expressions.And, expressions.Or} {
		inner := expressions.And
		if outer == expressions.And {
			inner = expressions.Or
		}
		group := func(children ...expressions.Expression) expressions.Expression { return logical(inner, children...) }
		join := func(children ...expressions.Expression) expressions.Expression { return logical(outer, children...) }
		ab := group(a, b)
		abc := group(a, b, c)
		opaque := admissionSampling()
		cases := []struct {
			name         string
			source, want expressions.Expression
		}{
			{"no absorption but common factor", join(ab, group(a, c)), group(a, join(b, c))},
			{"incomplete subset can still factor", join(group(a, logical(expressions.Not, b)), group(a, c)), group(a, join(logical(expressions.Not, b), c))},
			{"singleton", join(a, group(sameA, b)), a},
			{"later subset", join(group(a, b), sameA), sameA},
			{"multi predicate", join(ab, abc), ab},
			{"equal reordered groups", join(ab, group(b, sameA)), ab},
			{"equal singletons", join(a, sameA), a},
			{"duplicates", join(ab, group(b, sameA, b)), ab},
			{"subset chain", join(abc, ab, a), a},
			{"stable survivors", join(c, ab, a), join(c, a)},
			{"unrelated opaque", join(opaque, a, group(a, b)), join(opaque, a)},
			{"safe unsupported residual", join(a, group(a, logical(expressions.Not, b))), a},
			{"retain child rewrite on local miss", join(opaque, group(a, join(a, b))), join(opaque, a)},
			{"outer NOT", logical(expressions.Not, join(a, group(a, b))), logical(expressions.Not, a)},
		}
		for _, source := range []expressions.Expression{
			join(a, group(b, c)), // A collision must not create a subset.
			join(a, group(a, opaque)),
			join(a, group(a, absorptionPredicate(t, 2, true))), // Complete type would narrow.
			join(opaque, opaque),                               // Unsupported identities are not admitted.
		} {
			cases = append(cases, struct {
				name         string
				source, want expressions.Expression
			}{"miss", source, source})
		}
		for _, collision := range []string{"none", "fingerprint", "signature"} {
			for _, tc := range cases {
				t.Run(fmt.Sprintf("%s/collision=%s/%s", outer, collision, tc.name), func(t *testing.T) {
					rule := NewCommonFactoringRewriter(runtime.SharedFunctionContext())
					switch collision {
					case "fingerprint":
						patch := mockey.Mock((*expression_fingerprint.ExpressionHasher).Hash).Return(expression_fingerprint.Fingerprint{}).Build()
						defer patch.UnPatch()
					case "signature":
						patch := mockey.Mock(expression_fingerprint.Fingerprint.Signature).Return(uint64(1)).Build()
						defer patch.UnPatch()
					}
					before := tc.source.String()
					result, err := rewriter.NewExpressionTreeRewriter[struct{}](rule).Rewrite(tc.source, struct{}{})
					require.NoError(t, err)
					require.True(t, result.Equal(tc.want), "got %s; want %s", result, tc.want)
					require.True(t, result.Type().Equal(tc.source.Type()))
					require.Equal(t, before, tc.source.String())
					if tc.source == tc.want || result == a || result == ab || result == sameA {
						require.Same(t, tc.want, result)
					}
				})
			}
		}
	}
}

// Uses independent Kleene truth tables; scalar predicates are independent inputs.
func absorptionTruth(node expressions.Expression, values map[int64]int) int {
	if call, ok := node.(*expressions.CallExpression); ok {
		return values[call.ChildAt(0).(*expressions.ReferenceExpression).ColumnInfo().FieldId]
	}
	group := node.(*expressions.LogicalExpression)
	value := absorptionTruth(group.ChildAt(0), values)
	if group.Operator() == expressions.Not {
		return 2 - value // FALSE=0, UNKNOWN=1, TRUE=2.
	}
	for i := 1; i < group.ChildCount(); i++ {
		next := absorptionTruth(group.ChildAt(i), values)
		if group.Operator() == expressions.And {
			value = min(value, next)
		} else {
			value = max(value, next)
		}
	}
	return value
}

func TestAbsorptionThreeValuedSemantics(t *testing.T) {
	a, b, c := absorptionPredicate(t, 1, true), absorptionPredicate(t, 2, true), absorptionPredicate(t, 3, true)
	for _, outer := range []expressions.LogicalOperator{expressions.And, expressions.Or} {
		inner := expressions.And
		if outer == expressions.And {
			inner = expressions.Or
		}
		for _, source := range []expressions.Expression{
			logical(outer, a, logical(inner, a, b)),
			logical(outer, logical(inner, a, b), logical(inner, c, b, a)),
			logical(outer, logical(inner, a, b), logical(inner, b, a, b)),
			logical(outer, c, logical(inner, a, b), a),
		} {
			for _, negate := range []bool{false, true} {
				input := source
				if negate {
					input = logical(expressions.Not, input)
				}
				result, err := rewriter.NewExpressionTreeRewriter[struct{}](NewCommonFactoringRewriter(runtime.SharedFunctionContext())).Rewrite(input, struct{}{})
				require.NoError(t, err)
				require.False(t, input.Equal(result))
				require.True(t, input.Type().Equal(result.Type()))
				for x := 0; x < 3; x++ {
					for y := 0; y < 3; y++ {
						for z := 0; z < 3; z++ {
							values := map[int64]int{1: x, 2: y, 3: z}
							require.Equal(t, absorptionTruth(input, values), absorptionTruth(result, values), "%s: %v", input, values)
						}
					}
				}
			}
		}
	}
}

func TestAbsorptionINWithoutCatalog(t *testing.T) {
	a, b := absorptionPredicate(t, 1, false), absorptionPredicate(t, 2, false)
	in := admissionIN(admissionRef(semantics.Int64Type), expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 1)))
	// An opaque sibling remains while a separate child simplifies without an IN lookup.
	source := logical(expressions.And, logical(expressions.Or, a, logical(expressions.And, a, b)), logical(expressions.Or, admissionSampling(), in))
	before := source.String()
	ctx := fc.NewFunctionContext(fc.NewFunctionCatalog(nil), nil)
	result, err := rewriter.NewExpressionTreeRewriter[struct{}](NewCommonFactoringRewriter(ctx)).Rewrite(source, struct{}{})
	require.NoError(t, err)
	require.Same(t, a, result.ChildAt(0))
	require.Same(t, source.ChildAt(1), result.ChildAt(1))
	require.Equal(t, before, source.String())
}

func TestAbsorptionINAndElementBoundary(t *testing.T) {
	ref := admissionRef(semantics.Int64Type)
	one := expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 1))
	two := expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 2))
	in, same := admissionIN(ref, one, two), admissionIN(ref, one, two)
	other := absorptionPredicate(t, 2, false)
	tree := rewriter.NewExpressionTreeRewriter[struct{}](NewCommonFactoringRewriter(runtime.SharedFunctionContext()))
	result, err := tree.Rewrite(logical(expressions.Or, in, logical(expressions.And, same, other)), struct{}{})
	require.NoError(t, err)
	require.Same(t, in, result)
	for _, unmatched := range []expressions.Expression{admissionIN(ref, two, one), admissionIN(ref, one, two, two)} {
		source := logical(expressions.Or, in, logical(expressions.And, unmatched, other))
		result, err = tree.Rewrite(source, struct{}{})
		require.NoError(t, err)
		require.Same(t, source, result)
	}
	element := admissionSampling()
	document := logical(expressions.Or, in, logical(expressions.And, same, other))
	wrapper := expressions.NewElementFilterExpression(element, document, "items", new(expressions.FieldScopeId))
	result, err = tree.Rewrite(wrapper, struct{}{})
	require.NoError(t, err)
	filter := result.(*expressions.ElementFilterExpression)
	require.Same(t, element, filter.ElementExpr())
	require.Same(t, in, filter.Predicate())
	require.Same(t, document, wrapper.Predicate())
	require.True(t, wrapper.Type().Equal(filter.Type()))
}

func TestAbsorptionResidualWithoutLookup(t *testing.T) {
	a := absorptionPredicate(t, 1, false)
	in := admissionIN(admissionRef(semantics.Int64Type), expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 1)))
	// A residual IN under NOT is omitted without resolving equality.
	source := logical(expressions.Or, a, logical(expressions.And, a, logical(expressions.Not, in)))
	ctx := fc.NewFunctionContext(fc.NewFunctionCatalog(nil), nil)
	result, err := rewriter.NewExpressionTreeRewriter[struct{}](NewCommonFactoringRewriter(ctx)).Rewrite(source, struct{}{})
	require.NoError(t, err)
	require.Same(t, a, result)
}
