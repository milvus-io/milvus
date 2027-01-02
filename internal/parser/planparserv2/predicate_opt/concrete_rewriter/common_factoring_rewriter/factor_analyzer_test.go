package common_factoring_rewriter

import (
	"math"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/expression_fingerprint"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

func boolRef(id int64) *expressions.ReferenceExpression {
	return expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: id, DataType: schemapb.DataType_Bool}, semantics.BoolType, "")
}

func logical(op expressions.LogicalOperator, children ...expressions.Expression) *expressions.LogicalExpression {
	return expressions.NewLogicalExpression(op, children)
}

func admissionRef(typ *semantics.Type) *expressions.ReferenceExpression {
	return expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: 1, DataType: typ.Kind(), Nullable: typ.Nullable()}, typ, "column")
}

func admissionCall(t *testing.T, ctx *fc.FunctionContext, op fu.OperatorType, left, right expressions.Expression) *expressions.CallExpression {
	t.Helper()
	handle, err := ctx.ComparisonFunction(op, left.Type(), right.Type())
	require.NoError(t, err)
	call, err := expressions.NewCallExpression(ctx, handle, []expressions.Expression{left, right})
	require.NoError(t, err)
	return call
}

func admissionIN(reference expressions.Expression, values ...expressions.Expression) *expressions.SpecialFormExpression {
	return expressions.NewSpecialFormExpression(expressions.In, append([]expressions.Expression{reference}, values...))
}

func admissionSampling() *expressions.OpaqueExpression {
	return expressions.NewOpaqueExpression(&planpb.Expr{Expr: &planpb.Expr_RandomSampleExpr{RandomSampleExpr: &planpb.RandomSampleExpr{SampleFactor: 0.5}}}, semantics.BoolType, "sampling")
}

func TestAdmittedScalarFactors(t *testing.T) {
	ctx := runtime.SharedFunctionContext()
	analyzer := newFactorAnalyzer(ctx)
	bound := uint64(12)
	values := []*semantics.Value{
		semantics.NewBool(semantics.BoolType, true),
		semantics.NewInteger(semantics.Int8Type, -1), semantics.NewInteger(semantics.Int16Type, -1),
		semantics.NewInteger(semantics.Int32Type, -1), semantics.NewInteger(semantics.Int64Type, -1),
		semantics.NewFloat(semantics.Float32Type, 1.5), semantics.NewFloat(semantics.Float64Type, math.Copysign(0, -1)),
		semantics.NewVarChar(semantics.NewVarCharType(&bound, false), "value"),
	}
	for _, value := range values {
		for _, nullable := range []bool{false, true} {
			ref := admissionRef(value.Type().WithNullability(nullable))
			literal := expressions.NewTemplateLiteralExpression(value, "bound")
			operators := []fu.OperatorType{fu.Equal, fu.NotEqual, fu.LessThan, fu.LessThanOrEqual, fu.GreaterThan, fu.GreaterThanOrEqual}
			if value.Type().Kind() == schemapb.DataType_Bool {
				operators = operators[:2]
			}
			for _, op := range operators {
				for _, children := range [][2]expressions.Expression{{ref, literal}, {literal, ref}} {
					ok, err := analyzer.isEligibleFactor(admissionCall(t, ctx, op, children[0], children[1]))
					require.NoError(t, err)
					require.True(t, ok, "%s %v", value.Type(), op)
				}
			}
			ok, err := analyzer.isEligibleFactor(admissionIN(ref, literal, literal))
			require.NoError(t, err)
			require.True(t, ok)
		}
	}
}

func TestRejectedFactorShapes(t *testing.T) {
	ctx := runtime.SharedFunctionContext()
	a := newFactorAnalyzer(ctx)
	ref := admissionRef(semantics.Int64Type)
	literal := expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 1))
	predicate := admissionCall(t, ctx, fu.Equal, ref, literal)
	path := expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: 1, DataType: schemapb.DataType_Int64, NestedPath: []string{"key"}}, semantics.Int64Type, "")
	element := expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: 1, DataType: schemapb.DataType_Int64, IsElementLevel: true}, semantics.Int64Type, "")
	nan := expressions.NewLiteralExpression(semantics.NewFloat(semantics.Float64Type, math.NaN()))
	floating := admissionRef(semantics.Float64Type)
	nullable := expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64TypeNullable, 1))
	arithHandle, err := ctx.ArithmeticFunction(fu.Add, []*semantics.Type{semantics.Int64Type, semantics.Int64Type})
	require.NoError(t, err)
	arithmetic, err := expressions.NewCallExpression(ctx, arithHandle, []expressions.Expression{ref, literal})
	require.NoError(t, err)
	arrayType := semantics.NewArrayType(semantics.Int64Type, false)
	arrayRef := expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: 2, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64}, arrayType, "")
	arrayLiteral := expressions.NewLiteralExpression(semantics.NewArray(arrayType, []*semantics.Value{literal.Value()}))
	for _, node := range []expressions.Expression{
		ref, literal, logical(expressions.Not, predicate), logical(expressions.And, predicate, predicate),
		expressions.NewSpecialFormExpression(expressions.IsNull, []expressions.Expression{ref}),
		admissionSampling(), expressions.NewElementFilterExpression(admissionSampling(), predicate, "items", new(expressions.FieldScopeId)),
		admissionCall(t, ctx, fu.Equal, ref, ref), admissionCall(t, ctx, fu.Equal, literal, literal),
		admissionCall(t, ctx, fu.Equal, path, literal), admissionCall(t, ctx, fu.Equal, element, literal),
		admissionCall(t, ctx, fu.Equal, arithmetic, literal), arithmetic,
		admissionCall(t, ctx, fu.Equal, floating, nan), admissionIN(floating, nan),
		admissionIN(ref), admissionIN(ref, nullable), admissionIN(ref, ref), admissionIN(path, literal),
		admissionIN(element, literal), admissionIN(arithmetic, literal), admissionIN(arrayRef, arrayLiteral),
	} {
		ok, err := a.isEligibleFactor(node)
		require.NoError(t, err)
		require.False(t, ok, "%T", node)
	}
}

func TestAdmissionAndGroupingAreSeparate(t *testing.T) {
	ctx := runtime.SharedFunctionContext()
	ref := admissionRef(semantics.Int64Type)
	one := expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 1))
	two := expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 2))
	first := admissionCall(t, ctx, fu.Equal, ref, one)
	same := admissionCall(t, ctx, fu.Equal, ref, one)
	other := admissionCall(t, ctx, fu.Equal, ref, two)
	in := admissionIN(ref, one, two)
	for _, force := range []bool{false, true} {
		a := newFactorAnalyzer(ctx)
		if force {
			patch := mockey.Mock((*expression_fingerprint.ExpressionHasher).Hash).Return(expression_fingerprint.Fingerprint{}).Build()
			defer patch.UnPatch()
		}
		input := []expressions.Expression{admissionSampling(), first, same, other, in, in}
		factors, err := a.admittedFactors(input)
		require.NoError(t, err)
		require.Equal(t, []expressions.Expression{first, other, in}, factors)
		require.Len(t, input, 6)
		// Finding eligible factors does not permit dropping an unsafe residual.
		ok, err := a.isReplaceable(logical(expressions.Or, first, logical(expressions.And, same, input[0])), first)
		require.NoError(t, err)
		require.False(t, ok)
	}
}

func TestAffectedGroupSafetyAndType(t *testing.T) {
	ctx := runtime.SharedFunctionContext()
	a := newFactorAnalyzer(ctx)
	literal := expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 1))
	factor := admissionCall(t, ctx, fu.Equal, admissionRef(semantics.Int64Type), literal)
	residual := logical(expressions.Not, factor)
	ok, err := a.isEligibleFactor(residual)
	require.NoError(t, err)
	require.False(t, ok) // Safe residuals need not themselves be factors.
	source := logical(expressions.Or, factor, logical(expressions.And, factor, residual))
	ok, err = a.isReplaceable(source, factor)
	require.NoError(t, err)
	require.True(t, ok)
	nullableFactor := admissionCall(t, ctx, fu.Equal, admissionRef(semantics.Int64TypeNullable), literal)
	source = logical(expressions.Or, factor, logical(expressions.And, factor, nullableFactor))
	ok, err = a.isReplaceable(source, factor)
	require.NoError(t, err)
	require.False(t, ok) // Absorption would narrow conservative result nullability.
	ok, err = a.isReplaceable(logical(expressions.And, factor, admissionSampling()), factor)
	require.NoError(t, err)
	require.False(t, ok)
}

func TestAdmissionINWithoutCatalog(t *testing.T) {
	a := newFactorAnalyzer(fc.NewFunctionContext(fc.NewFunctionCatalog(nil), nil))
	in := admissionIN(admissionRef(semantics.Int64Type), expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 1)))
	eligible, err := a.isEligibleFactor(in)
	require.NoError(t, err)
	require.True(t, eligible)
	replaceable, err := a.isReplaceable(logical(expressions.Or, admissionSampling(), in), in)
	require.NoError(t, err)
	require.False(t, replaceable)
}

func TestAdmissionMetadataAndNoEvaluation(t *testing.T) {
	ref := admissionRef(semantics.Int64Type)
	literal := expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 1))
	a := newFactorAnalyzer(fc.NewFunctionContext(fc.NewFunctionCatalog(nil), nil))
	for _, tc := range []struct {
		operator utils.Optional[fu.OperatorType]
		policy   fu.NullPolicy
		result   *semantics.Type
		want     bool
	}{
		{utils.Some(fu.Equal), fu.PropagateNull, semantics.BoolType, true},
		{utils.Some(fu.Equal), fu.NullPolicyUnspecified, semantics.BoolType, true},
		{utils.Some(fu.Equal), fu.PropagateNull, semantics.BoolTypeNullable, true},
		{utils.Optional[fu.OperatorType]{}, fu.PropagateNull, semantics.BoolType, false},
	} {
		metadata := functions.NewFunctionMetadata(functions.NewFunctionSignature([]*semantics.Type{semantics.Int64Type, semantics.Int64Type}, tc.result),
			"eq", utils.Optional[fu.BuiltInFunctionName]{}, tc.operator, []fu.NullPolicy{fu.PropagateNull, tc.policy})
		name := fu.NewFunctionName("test", "eq")
		declaration := functions.DeclarationFromMetadata(name, metadata)
		executions := 0
		ctx := fc.NewFunctionContext(fc.NewFunctionCatalog([]declarations.FunctionDeclaration{declaration}), []fc.ImplementationRegistration{{
			Name: name, Signature: declaration.Signature,
			Implementation: func([]*semantics.Value) (*semantics.Value, error) {
				executions++
				return semantics.NewBool(tc.result, true), nil
			},
		}})
		handle, err := ctx.LookupFunction(name, []*semantics.Type{ref.Type(), literal.Type()})
		require.NoError(t, err)
		call, err := expressions.NewCallExpression(ctx, handle, []expressions.Expression{ref, literal})
		require.NoError(t, err)
		// A call uses its retained context even when the attempt has no declarations.
		ok, err := a.isEligibleFactor(call)
		require.NoError(t, err)
		require.Equal(t, tc.want, ok)
		ok, err = a.isReplaceable(call, call)
		require.NoError(t, err)
		require.True(t, ok)
		require.Zero(t, executions)
	}
}

func TestAdmissionMemoization(t *testing.T) {
	ctx := runtime.SharedFunctionContext()
	ref := admissionRef(semantics.Int64Type)
	one := expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 1))
	first, same := admissionIN(ref, one), admissionIN(ref, one)
	unsupported := admissionIN(ref, ref)
	a := newFactorAnalyzer(ctx)
	require.Nil(t, a.eligibility)
	eligible, err := a.isEligibleFactor(admissionSampling())
	require.NoError(t, err)
	require.False(t, eligible)
	require.Nil(t, a.eligibility)
	for _, node := range []expressions.Expression{first, same, unsupported} {
		eligible, err := a.isEligibleFactor(node)
		require.NoError(t, err)
		require.Equal(t, node != unsupported, eligible)
	}
	require.Len(t, a.eligibility, 3)

	// Reverse the cached answers so a fresh computation cannot pass as a hit.
	a.eligibility[first] = false
	a.eligibility[unsupported] = true
	factors, err := a.admittedFactors([]expressions.Expression{first, same, unsupported})
	require.NoError(t, err)
	require.Equal(t, []expressions.Expression{same, unsupported}, factors)
	require.Same(t, same, factors[0])

	// A new analyzer recomputes decisions but needs no IN equality lookup.
	other := newFactorAnalyzer(fc.NewFunctionContext(fc.NewFunctionCatalog(nil), nil))
	factors, err = other.admittedFactors([]expressions.Expression{unsupported, first})
	require.NoError(t, err)
	require.Equal(t, []expressions.Expression{first}, factors)
}

func TestAdmissionMemoReuseAcrossPhases(t *testing.T) {
	ctx := runtime.SharedFunctionContext()
	one := expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 1))
	common := admissionIN(admissionRef(semantics.Int64Type), one)
	branches := make([]expressions.Expression, 16)
	for i := range branches {
		ref := expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: int64(i + 2), DataType: schemapb.DataType_Int64}, semantics.Int64Type, "")
		branches[i] = logical(expressions.And, common, admissionIN(ref, one))
	}
	root := logical(expressions.Or, branches...)
	rule := NewCommonFactoringRewriter(ctx)
	// No equality lookup is needed for literal IN predicates.
	lookup := mockey.Mock((*fc.FunctionContext).ComparisonFunction).Return(nil, nil).Build()
	defer lookup.UnPatch()

	// Absorption admits every operand, but none of the branches subsumes another.
	after, err := rule.absorb(root)
	require.NoError(t, err)
	require.Same(t, root, after)
	require.Len(t, rule.analyzer.eligibility, 17)
	require.True(t, rule.analyzer.eligibility[common])

	// Extraction can reduce this tree only if it admits the shared factor.
	// A cached refusal must prevent that reduction without a fresh decision.
	rule.analyzer.eligibility[common] = false
	unchanged, err := rule.extract(root)
	require.NoError(t, err)
	require.Same(t, root, unchanged)
	rule.analyzer.eligibility[common] = true
	result, err := rewriter.NewExpressionTreeRewriter[struct{}](rule).Rewrite(root, struct{}{})
	require.NoError(t, err)
	require.Less(t, predicateOccurrences(result), predicateOccurrences(root))
	require.Len(t, rule.analyzer.eligibility, 17)
	require.Zero(t, lookup.Times())
}
