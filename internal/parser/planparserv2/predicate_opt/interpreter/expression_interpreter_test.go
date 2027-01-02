package interpreter

import (
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type environmentFunc func(*expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error)

func (f environmentFunc) Lookup(r *expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error) {
	return f(r)
}

var emptyEnvironment = environmentFunc(func(*expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error) {
	return utils.Optional[*semantics.Value]{}, nil
})

func reference(id int64, typ *semantics.Type) *expressions.ReferenceExpression {
	return expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: id, DataType: typ.Kind(), Nullable: typ.Nullable()}, typ, "input")
}

func literal(t *testing.T, value *semantics.Value) *expressions.LiteralExpression {
	t.Helper()
	result := expressions.NewLiteralExpression(value)
	return result
}

func logical(t *testing.T, op expressions.LogicalOperator, children ...expressions.Expression) *expressions.LogicalExpression {
	t.Helper()
	result := expressions.NewLogicalExpression(op, children)
	return result
}

func contextFor(metadata *functions.FunctionMetadata, implementation fc.FunctionImplementation) *fc.FunctionContext {
	name := fu.NewFunctionName("interpreter", "function")
	declaration := functions.DeclarationFromMetadata(name, metadata)
	var registrations []fc.ImplementationRegistration
	if implementation != nil {
		registrations = []fc.ImplementationRegistration{{Name: name, Signature: declaration.Signature, Implementation: implementation}}
	}
	return fc.NewFunctionContext(fc.NewFunctionCatalog([]declarations.FunctionDeclaration{declaration}), registrations)
}

func call(t *testing.T, result *semantics.Type, implementation fc.FunctionImplementation, arguments ...expressions.Expression) *expressions.CallExpression {
	t.Helper()
	types := make([]*semantics.Type, len(arguments))
	policies := make([]fu.NullPolicy, len(arguments))
	for j, a := range arguments {
		types[j] = a.Type().WithNullability(false)
		policies[j] = fu.PropagateNull
	}
	metadata := functions.NewFunctionMetadata(functions.NewFunctionSignature(types, result), "function", utils.Optional[fu.BuiltInFunctionName]{}, utils.Optional[fu.OperatorType]{}, policies)
	ctx := contextFor(metadata, implementation)
	actual := make([]*semantics.Type, len(arguments))
	for j, a := range arguments {
		actual[j] = a.Type()
	}
	handle, err := ctx.LookupFunction(fu.NewFunctionName("interpreter", "function"), actual)
	require.NoError(t, err)
	node, err := expressions.NewCallExpression(ctx, handle, arguments)
	require.NoError(t, err)
	return node
}

func requireCategory(t *testing.T, err error, category ErrorCategory) {
	t.Helper()
	var failure *Error
	require.ErrorAs(t, err, &failure)
	require.Equal(t, category, failure.Category())
}

// Distinguish absent input, typed NULL and invalid bindings, and retain unsupported regions untouched.
func TestLeavesAndResults(t *testing.T) {
	i := NewExpressionInterpreter()
	ref := reference(1, semantics.BoolTypeNullable)
	result, err := i.PartialEvaluate(ref, emptyEnvironment)
	require.NoError(t, err)
	residual, ok := result.Residual()
	require.True(t, ok)
	require.Same(t, ref, residual)
	_, err = i.Evaluate(ref, emptyEnvironment)
	requireCategory(t, err, UnavailableInput)
	null := semantics.NewNull(ref.Type())
	env := environmentFunc(func(*expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error) {
		return utils.Some(null), nil
	})
	value, err := i.Evaluate(ref, env)
	require.NoError(t, err)
	require.Same(t, null, value)
	wrong := environmentFunc(func(*expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error) {
		return utils.Some(semantics.NewBool(semantics.BoolType, true)), nil
	})
	_, err = i.PartialEvaluate(ref, wrong)
	requireCategory(t, err, InvalidBinding)
	_, err = NewKnownResult(semantics.BoolType, null)
	requireCategory(t, err, InvalidResult)
	_, err = NewResidualResult(semantics.BoolType, ref)
	requireCategory(t, err, InvalidResult)
	opaque := expressions.NewOpaqueExpression(&planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}, semantics.BoolType, "opaque")
	isNull := expressions.NewSpecialFormExpression(expressions.IsNull, []expressions.Expression{ref})
	for _, node := range []expressions.Expression{opaque, isNull} {
		result, err = i.PartialEvaluate(node, wrong)
		require.NoError(t, err)
		residual, _ = result.Residual()
		require.Same(t, node, residual)
		_, err = i.Evaluate(node, wrong)
		requireCategory(t, err, EvaluationUnavailable)
	}
}

// Verify n-ary three-valued truth, exact nullable Types and eager operand order independently of the evaluator logic.
func TestLogicalTruthAndOrder(t *testing.T) {
	i := NewExpressionInterpreter()
	typ := semantics.BoolTypeNullable
	values := []*semantics.Value{semantics.NewBool(typ, false), semantics.NewBool(typ, true), semantics.NewNull(typ)}
	refs := []expressions.Expression{reference(0, typ), reference(1, typ), reference(2, typ)}
	for _, op := range []expressions.LogicalOperator{expressions.And, expressions.Or} {
		node := logical(t, op, refs...)
		for a := 0; a < 3; a++ {
			for b := 0; b < 3; b++ {
				for c := 0; c < 3; c++ {
					codes := []int{a, b, c}
					var visits []int64
					env := environmentFunc(func(r *expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error) {
						visits = append(visits, r.FieldID())
						return utils.Some(values[codes[r.FieldID()]]), nil
					})
					got, err := i.Evaluate(node, env)
					require.NoError(t, err)
					require.Equal(t, []int64{0, 1, 2}, visits)
					require.True(t, got.Type().Equal(typ))
					want := 1
					decisive := 0
					if op == expressions.Or {
						want = 0
						decisive = 1
					}
					if a == decisive || b == decisive || c == decisive {
						want = decisive
					} else if a == 2 || b == 2 || c == 2 {
						want = 2
					}
					require.True(t, values[want].Equal(got))
				}
			}
		}
	}
	for code, value := range values {
		env := environmentFunc(func(*expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error) {
			return utils.Some(value), nil
		})
		got, err := i.Evaluate(logical(t, expressions.Not, refs[0]), env)
		require.NoError(t, err)
		want := 2
		if code != 2 {
			want = 1 - code
		}
		require.True(t, values[want].Equal(got))
	}
	failure := merr.WrapErrServiceInternalMsg("binding failure")
	env := environmentFunc(func(*expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error) {
		return utils.Optional[*semantics.Value]{}, failure
	})
	no := literal(t, semantics.NewBool(semantics.BoolType, false))
	node := logical(t, expressions.And, no, refs[0])
	_, err := i.PartialEvaluate(node, env)
	require.ErrorIs(t, err, failure)
	residual, err := i.PartialEvaluate(node, emptyEnvironment)
	require.NoError(t, err)
	unchanged, _ := residual.Residual()
	require.Same(t, node, unchanged)
}

// Fold available children, preserve unencodable known children, and distinguish unavailable execution from failures.
func TestCallPartialEvaluation(t *testing.T) {
	i := NewExpressionInterpreter()
	integer := semantics.Int64Type
	one := literal(t, semantics.NewInteger(integer, 1))
	executions := 0
	inner := call(t, integer, func([]*semantics.Value) (*semantics.Value, error) {
		executions++
		return semantics.NewInteger(integer, 2), nil
	}, one)
	outer := call(t, integer, nil, reference(1, integer), inner)
	result, err := i.PartialEvaluate(outer, emptyEnvironment)
	require.NoError(t, err)
	residual, _ := result.Residual()
	require.Same(t, outer.ChildAt(0), residual.ChildAt(0))
	require.Equal(t, int64(2), residual.ChildAt(1).(*expressions.LiteralExpression).Value().Integer())
	require.Same(t, inner, outer.ChildAt(1))
	require.Equal(t, 1, executions)
	for _, typ := range []*semantics.Type{semantics.Int64TypeNullable, semantics.NewStructType(nil, false)} {
		var value *semantics.Value
		if typ.Nullable() {
			value = semantics.NewNull(typ)
		} else {
			value = semantics.NewStruct(typ, nil)
		}
		known := call(t, typ, func([]*semantics.Value) (*semantics.Value, error) { return value, nil })
		parent := logical(t, expressions.And, call(t, semantics.BoolType, nil, known), reference(9, semantics.BoolType))
		result, err = i.PartialEvaluate(parent, emptyEnvironment)
		require.NoError(t, err)
		residual, _ = result.Residual()
		require.Same(t, parent, residual)
		got, err := i.Evaluate(known, emptyEnvironment)
		require.NoError(t, err)
		require.True(t, got.Equal(value))
	}
	for _, category := range []fc.EvaluationErrorCategory{fc.EvaluationUnavailable, fc.EvaluationDisallowed, fc.EvaluationFailure, fc.EvaluationContractViolation} {
		failure := fc.NewEvaluationError(category, nil)
		node := call(t, integer, func([]*semantics.Value) (*semantics.Value, error) { return nil, failure })
		result, err = i.PartialEvaluate(node, emptyEnvironment)
		if category == fc.EvaluationUnavailable || category == fc.EvaluationDisallowed {
			require.NoError(t, err)
			residual, _ = result.Residual()
			require.Same(t, node, residual)
			_, err = i.Evaluate(node, emptyEnvironment)
			requireCategory(t, err, EvaluationUnavailable)
			require.ErrorIs(t, err, failure)
		} else {
			require.ErrorIs(t, err, failure)
			require.False(t, result.IsValid())
		}
	}
	node := call(t, integer, func([]*semantics.Value) (*semantics.Value, error) {
		return semantics.NewBool(semantics.BoolType, true), nil
	})
	_, err = i.Evaluate(node, emptyEnvironment)
	var failure *fc.EvaluationError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, fc.EvaluationContractViolation, failure.Category())
	// NULL propagation cannot suppress failure in a later argument.
	nullable := reference(1, semantics.Int64TypeNullable)
	env := environmentFunc(func(*expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error) {
		return utils.Some(semantics.NewNull(nullable.Type())), nil
	})
	bad := fc.NewEvaluationError(fc.EvaluationFailure, nil)
	failing := call(t, integer, func([]*semantics.Value) (*semantics.Value, error) { return nil, bad })
	_, err = i.PartialEvaluate(call(t, integer, nil, nullable, failing), env)
	require.ErrorIs(t, err, bad)
}

// Inspect every joined error category so neither wrapping order can hide a real failure.
func TestAvailabilityPrecedence(t *testing.T) {
	unavailable := fc.NewEvaluationError(fc.EvaluationUnavailable, nil)
	for _, strong := range []error{fc.NewEvaluationError(fc.EvaluationFailure, nil), fc.NewEvaluationError(fc.EvaluationContractViolation, nil), interpreterError(InvalidBinding, "invalid", nil)} {
		for _, joined := range []error{errors.Join(unavailable, strong), errors.Join(strong, unavailable)} {
			require.False(t, retainUnavailable(joined, false))
			require.False(t, retainUnavailable(joined, true))
			node := call(t, semantics.Int64Type, func([]*semantics.Value) (*semantics.Value, error) { return nil, joined })
			result, err := NewExpressionInterpreter().PartialEvaluate(node, emptyEnvironment)
			require.False(t, result.IsValid())
			require.ErrorIs(t, err, strong)
		}
	}
}
