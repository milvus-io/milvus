package tests

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// Holds independently assembled trees; the proposed full reduction requires nonnullable article_type.
type touchstoneFixture struct {
	context  *fc.FunctionContext
	columns  touchstoneColumns
	input    expressions.Expression
	expected expressions.Expression
	// Counts only implementation callbacks, excluding context-provided NULL propagation.
	evaluations int
}

// Shares immutable references across the input, expected result and row bindings.
type touchstoneColumns struct {
	articleType *expressions.ReferenceExpression
	isReview    *expressions.ReferenceExpression
	brandID     *expressions.ReferenceExpression
	tagIDs      *expressions.ReferenceExpression
	categoryIDs *expressions.ReferenceExpression
	mallIDs     *expressions.ReferenceExpression
}

// Registers the exact scalar and array contracts used by the fixture, with independently implemented evaluators.
func touchstoneContext(evaluations *int, text *semantics.Type) *fc.FunctionContext {
	var entries []declarations.FunctionDeclaration
	var implementations []fc.ImplementationRegistration
	register := func(name string, types []*semantics.Type, builtin utils.Optional[fu.BuiltInFunctionName], operator utils.Optional[fu.OperatorType], policies []fu.NullPolicy, implementation fc.FunctionImplementation) {
		metadata := functions.NewFunctionMetadata(functions.NewFunctionSignature(types, semantics.BoolType), name, builtin, operator, policies)
		declaration := functions.DeclarationFromMetadata(fu.NewFunctionName("touchstone", name), metadata)
		entries = append(entries, declaration)
		implementations = append(implementations, fc.ImplementationRegistration{Name: declaration.Name, Signature: declaration.Signature, Implementation: func(args []*semantics.Value) (*semantics.Value, error) {
			*evaluations++
			return implementation(args)
		}})
	}
	for _, typ := range []*semantics.Type{semantics.Int64Type, text} {
		register("equal_"+typ.String(), []*semantics.Type{typ, typ}, utils.Optional[fu.BuiltInFunctionName]{}, utils.Some(fu.Equal), []fu.NullPolicy{fu.PropagateNull, fu.PropagateNull}, func(args []*semantics.Value) (*semantics.Value, error) {
			var equal bool
			if typ.Equal(semantics.Int64Type) {
				equal = args[0].Integer() == args[1].Integer()
			} else {
				equal = args[0].VarChar() == args[1].VarChar()
			}
			return semantics.NewBool(semantics.BoolType, equal), nil
		})
	}
	array := semantics.NewArrayType(semantics.Int64Type, false)
	for _, name := range []fu.BuiltInFunctionName{fu.BuiltInArrayContains, fu.BuiltInArrayContainsAny} {
		second := semantics.Int64Type
		if name == fu.BuiltInArrayContainsAny {
			second = array
		}
		register(string(name), []*semantics.Type{array, second}, utils.Some(name), utils.Optional[fu.OperatorType]{}, []fu.NullPolicy{fu.PropagateNull, fu.NullPolicyUnspecified}, func(args []*semantics.Value) (*semantics.Value, error) {
			candidates := []*semantics.Value{args[1]}
			if name == fu.BuiltInArrayContainsAny {
				candidates = args[1].Elements()
			}
			found := false
			for _, item := range args[0].Elements() {
				for _, candidate := range candidates {
					found = found || item.Integer() == candidate.Integer()
				}
			}
			return semantics.NewBool(semantics.BoolType, found), nil
		})
	}
	return fc.NewFunctionContext(fc.NewFunctionCatalog(entries), implementations)
}

// Ports the complete framework fixture; other fields stay nullable while article nullability selects the counterexample schema.
func newTouchstoneFixture(t testing.TB, articleNullable bool) *touchstoneFixture {
	t.Helper()
	f := &touchstoneFixture{}
	text := semantics.NewVarCharType(nil, false)
	f.context = touchstoneContext(&f.evaluations, text)
	array := semantics.NewArrayType(semantics.Int64Type, false)
	reference := func(id int64, name string, typ *semantics.Type) *expressions.ReferenceExpression {
		info := &planpb.ColumnInfo{FieldId: id, DataType: typ.Kind(), Nullable: typ.Nullable()}
		if element, ok := typ.Element(); ok {
			info.ElementType = element.Kind()
		}
		return expressions.NewReferenceExpression(info, typ, name)
	}
	f.columns = touchstoneColumns{
		articleType: reference(100, "article_type", text.WithNullability(articleNullable)),
		isReview:    reference(101, "is_review", semantics.Int64TypeNullable),
		brandID:     reference(102, "brand_id", semantics.Int64TypeNullable),
		tagIDs:      reference(103, "tag_ids", array.WithNullability(true)),
		categoryIDs: reference(104, "category_ids", array.WithNullability(true)),
		mallIDs:     reference(105, "mall_ids", array.WithNullability(true)),
	}
	columns := f.columns
	stringLiteral := func(value string) expressions.Expression {
		return expressions.NewLiteralExpression(semantics.NewVarChar(text, value))
	}
	strings := func(values ...string) []expressions.Expression {
		result := make([]expressions.Expression, len(values))
		for i, v := range values {
			result[i] = stringLiteral(v)
		}
		return result
	}
	integers := func(values ...int64) []expressions.Expression {
		result := make([]expressions.Expression, len(values))
		for i, v := range values {
			result[i] = expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, v))
		}
		return result
	}
	in := func(target expressions.Expression, candidates ...expressions.Expression) expressions.Expression {
		return expressions.NewSpecialFormExpression(expressions.In, append([]expressions.Expression{target}, candidates...))
	}
	and := func(children ...expressions.Expression) expressions.Expression {
		return expressions.NewLogicalExpression(expressions.And, children)
	}
	not := func(child expressions.Expression) expressions.Expression {
		return expressions.NewLogicalExpression(expressions.Not, []expressions.Expression{child})
	}
	equal := func(left, right expressions.Expression) expressions.Expression {
		handle, err := f.context.ComparisonFunction(fu.Equal, left.Type(), right.Type())
		require.NoError(t, err)
		node, err := expressions.NewCallExpression(f.context, handle, []expressions.Expression{left, right})
		require.NoError(t, err)
		return node
	}
	call := func(name fu.BuiltInFunctionName, left, right expressions.Expression) expressions.Expression {
		handle, err := f.context.LookupBuiltInFunction(name, []*semantics.Type{left.Type(), right.Type()})
		require.NoError(t, err)
		node, err := expressions.NewCallExpression(f.context, handle, []expressions.Expression{left, right})
		require.NoError(t, err)
		return node
	}
	contains := func(column expressions.Expression, value int64) expressions.Expression {
		return call(fu.BuiltInArrayContains, column, integers(value)[0])
	}
	containsAny := func(column expressions.Expression, values ...int64) expressions.Expression {
		elements := make([]*semantics.Value, len(values))
		for i, v := range values {
			elements[i] = semantics.NewInteger(semantics.Int64Type, v)
		}
		return call(fu.BuiltInArrayContainsAny, column, expressions.NewLiteralExpression(semantics.NewArray(array, elements)))
	}
	a := columns.articleType
	brandCandidates := []int64{8794001, 8794002, 8794003, 8794004, 8794005, 8794006, 8794007, 8794008, 8794009, 8794010, 8794011}
	f.input = and(
		in(a, strings("tsa_01", "tsa_02", "tsa_03")...),
		not(and(containsAny(columns.tagIDs, 8791001, 8791002), equal(a, stringLiteral("tsa_04")))),
		in(columns.isReview, integers(8795001, 8795002, 8795003, 8795004, 8795005)...),
		not(containsAny(columns.categoryIDs, 8792001)),
		not(in(columns.brandID, integers(brandCandidates...)...)),
		not(containsAny(columns.mallIDs, 8793001)),
		and(
			not(contains(columns.tagIDs, 8791003)),
			not(and(contains(columns.tagIDs, 8791004), in(a, strings("tsa_01", "tsa_05", "tsa_03", "tsa_04", "tsa_06", "tsa_02", "tsa_07", "tsa_08", "tsa_09", "tsa_10", "tsa_11", "tsa_12", "tsa_13", "tsa_14", "tsa_15")...))),
			not(and(contains(columns.tagIDs, 8791005), in(a, strings("tsa_03", "tsa_02", "tsa_01", "tsa_04")...))),
			not(contains(columns.tagIDs, 8791006)),
			not(and(contains(columns.tagIDs, 8791007), in(a, strings("tsa_03", "tsa_02", "tsa_01", "tsa_04")...))),
			not(and(contains(columns.tagIDs, 8791008), in(a, strings("tsa_03", "tsa_02", "tsa_01", "tsa_04")...))),
			not(contains(columns.tagIDs, 8791009)),
		),
	)
	// Assemble the documented output directly, without transforming Input.
	f.expected = and(
		in(a, strings("tsa_01", "tsa_02", "tsa_03")...),
		in(columns.isReview, integers(8795001, 8795002, 8795003, 8795004, 8795005)...),
		not(contains(columns.categoryIDs, 8792001)),
		not(in(columns.brandID, integers(brandCandidates...)...)),
		not(contains(columns.mallIDs, 8793001)),
		not(containsAny(columns.tagIDs, 8791003, 8791004, 8791005, 8791006, 8791007, 8791008, 8791009)),
	)
	return f
}
