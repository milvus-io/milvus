// Package translation interprets native plans as typed optimizer expressions.
package translation

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	functioncontext "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/type_analysis"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Shares trusted schema and function services for recursive interpretation.
type Translator struct {
	// Authoritative field metadata, kept stable by the caller.
	schema *typeutil.SchemaHelper
	// Native-compatible function declarations and handle identities.
	functions *functioncontext.FunctionContext
	// Per-invocation analysis, populated only on the private translation copy.
	inference *type_analysis.TypeInference
}

// Carries the consuming native expression and the active element binding by value.
type translatorContext struct {
	expr         *planpb.Expr
	fieldScopeId *expressions.FieldScopeId
}

// Retains the binding when descending into another native expression.
func (c translatorContext) withExpr(expr *planpb.Expr) translatorContext {
	c.expr = expr
	return c
}

// Borrows non-nil services; callers keep the schema stable during translation.
func NewTranslator(schema *typeutil.SchemaHelper, functions *functioncontext.FunctionContext) *Translator {
	assertions.True(schema != nil, "expected a schema helper")
	assertions.True(functions != nil, "expected a function context")
	return &Translator{schema: schema, functions: functions}
}

// Infers and translates a fully bound, stable, acyclic native tree without mutating it.
// Each invocation owns its analysis; recursive translation reuses those results.
func (t *Translator) FromExpr(source *planpb.Expr, expectedType *semantics.Type) (expressions.Expression, error) {
	assertions.True(source != nil, "expected a source expression")
	attempt := *t
	attempt.inference = &type_analysis.TypeInference{}
	if err := attempt.inference.Infer(source); err != nil {
		return nil, merr.Wrap(err, "predicate translation: type inference")
	}
	return attempt.fromExpr(source, expectedType, translatorContext{})
}

// Carries the immediate consuming context for direct column operands.
func (t *Translator) fromExpr(source *planpb.Expr, expectedType *semantics.Type, context translatorContext) (expressions.Expression, error) {
	assertions.True(source != nil, "expected a source expression")
	switch node := source.Expr.(type) {
	case *planpb.Expr_UnaryExpr:
		assertions.True(node != nil, "expected a unary variant")
		return t.translateUnary(context.withExpr(source), expectedType)
	case *planpb.Expr_BinaryExpr:
		assertions.True(node != nil, "expected a binary variant")
		return t.translateBinary(context.withExpr(source), expectedType)
	case *planpb.Expr_TermExpr:
		assertions.True(node != nil, "expected a term variant")
		return t.translateTerm(context.withExpr(source), expectedType)
	case *planpb.Expr_NullExpr:
		assertions.True(node != nil, "expected a null-test variant")
		return t.translateNull(context.withExpr(source), expectedType)
	case *planpb.Expr_ExistsExpr:
		assertions.True(node != nil && node.ExistsExpr != nil && node.ExistsExpr.Info != nil, "expected an existence predicate payload")
		return preserveOpaquePredicate(source, expectedType, "exists"), nil
	case *planpb.Expr_JsonContainsExpr:
		assertions.True(node != nil && node.JsonContainsExpr != nil && node.JsonContainsExpr.ColumnInfo != nil, "expected a containment predicate payload")
		return t.translateArrayContainment(context.withExpr(source), expectedType)
	case *planpb.Expr_GisfunctionFilterExpr:
		assertions.True(node != nil && node.GisfunctionFilterExpr != nil && node.GisfunctionFilterExpr.ColumnInfo != nil, "expected a spatial predicate payload")
		return preserveOpaquePredicate(source, expectedType, "spatial predicate"), nil
	case *planpb.Expr_TimestamptzArithCompareExpr:
		assertions.True(node != nil && node.TimestamptzArithCompareExpr != nil, "expected a timestamp arithmetic predicate payload")
		return preserveOpaquePredicate(source, expectedType, "timestamp arithmetic comparison"), nil
	case *planpb.Expr_BloomFilterExpr:
		assertions.True(node != nil && node.BloomFilterExpr != nil && node.BloomFilterExpr.ColumnInfo != nil, "expected a materialized Bloom filter payload")
		return preserveOpaquePredicate(source, expectedType, "Bloom filter"), nil
	case *planpb.Expr_RoaringFilterExpr:
		assertions.True(node != nil && node.RoaringFilterExpr != nil && node.RoaringFilterExpr.ColumnInfo != nil, "expected a materialized Roaring filter payload")
		return preserveOpaquePredicate(source, expectedType, "Roaring filter"), nil
	case *planpb.Expr_ValueSetExpr:
		assertions.True(node != nil && node.ValueSetExpr != nil && node.ValueSetExpr.ColumnInfo != nil, "expected a materialized value set payload")
		return preserveOpaquePredicate(source, expectedType, "value set"), nil
	case *planpb.Expr_MatchExpr:
		assertions.True(node != nil && node.MatchExpr != nil && node.MatchExpr.Predicate != nil, "expected a quantified predicate payload")
		return t.translateMatch(context.withExpr(source), expectedType)
	case *planpb.Expr_RandomSampleExpr:
		assertions.True(node != nil && node.RandomSampleExpr != nil, "expected a random-sampling predicate payload")
		return preserveOpaquePredicate(source, expectedType, "random sample"), nil
	case *planpb.Expr_ElementFilterExpr:
		assertions.True(node != nil && node.ElementFilterExpr != nil, "expected an element-filter predicate payload")
		return t.translateElementFilter(context.withExpr(source), expectedType)
	case *planpb.Expr_CallExpr:
		assertions.True(node != nil && node.CallExpr != nil, "expected a function call payload")
		return t.translateCall(context.withExpr(source), expectedType)
	case *planpb.Expr_ColumnExpr:
		assertions.True(node != nil && node.ColumnExpr != nil, "expected a column payload")
		return t.translateReference(node.ColumnExpr.Info, expectedType, context)
	case *planpb.Expr_UnaryRangeExpr:
		assertions.True(node != nil && node.UnaryRangeExpr != nil, "expected a unary range variant")
		switch node.UnaryRangeExpr.Op {
		case planpb.OpType_TextMatch:
			return t.translateTextMatch(context.withExpr(source), expectedType)
		case planpb.OpType_PhraseMatch, planpb.OpType_TextMatchFuzzy:
			// Native text operators carry execution options in ExtraValues. Keep
			// the complete occurrence sealed while surrounding scalar regions rewrite.
			assertions.True(node.UnaryRangeExpr.ColumnInfo != nil && node.UnaryRangeExpr.Value != nil, "expected a bound text predicate")
			return preserveOpaquePredicate(source, expectedType, "text predicate"), nil
		}
		return t.translateUnaryRange(context.withExpr(source), expectedType)
	case *planpb.Expr_BinaryArithOpEvalRangeExpr:
		assertions.True(node != nil, "expected an arithmetic comparison variant")
		return t.translateArithmeticComparison(context.withExpr(source), expectedType)
	case *planpb.Expr_BinaryArithExpr:
		assertions.True(node != nil, "expected a binary arithmetic variant")
		return t.translateArithmetic(context.withExpr(source), expectedType)
	case *planpb.Expr_BinaryRangeExpr:
		assertions.True(node != nil, "expected a binary range variant")
		return t.translateBinaryRange(context.withExpr(source), expectedType)
	case *planpb.Expr_CompareExpr:
		assertions.True(node != nil, "expected a column comparison variant")
		return t.translateCompare(context.withExpr(source), expectedType)
	case *planpb.Expr_ValueExpr:
		assertions.True(node != nil && node.ValueExpr != nil, "expected a literal payload")
		if expectedType == nil {
			var err error
			expectedType, err = numericLiteralType(node.ValueExpr.Value)
			if err != nil {
				return nil, err
			}
		}
		return translateLiteral(node.ValueExpr.Value, expectedType, node.ValueExpr.TemplateVariableName)
	case *planpb.Expr_AlwaysTrueExpr:
		assertions.True(node != nil && node.AlwaysTrueExpr != nil, "expected a true predicate payload")
		if expectedType != nil && !semantics.BoolType.EqualIgnoringOuterNullability(expectedType) {
			return nil, merr.WrapErrServiceInternalMsg("predicate translation: true predicate requires Bool")
		}
		return translateLiteral(&planpb.GenericValue{Val: &planpb.GenericValue_BoolVal{BoolVal: true}}, semantics.BoolType, "")
	default:
		return nil, merr.Wrapf(merr.ErrServiceUnimplemented, "predicate translation: unsupported native variant %T", source.Expr)
	}
}
