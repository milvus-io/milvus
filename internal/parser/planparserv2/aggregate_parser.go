package planparserv2

import (
	"math"
	"strconv"
	"strings"

	parser "github.com/milvus-io/milvus/internal/parser/planparserv2/generated"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type PercentileExpression struct {
	Name       string
	Field      string
	Percentile float64
}

// ParsePercentileExpression accepts a direct field and a numeric literal only.
// Other output-field expressions continue through their existing parser.
func ParsePercentileExpression(expression string) (*PercentileExpression, error) {
	open := strings.IndexByte(expression, '(')
	if open < 0 {
		return nil, nil
	}
	name := strings.ToLower(strings.TrimSpace(expression[:open]))
	if !strings.HasPrefix(name, "percentile_") && name != "approx_percentile" {
		return nil, nil
	}
	if name != "percentile_cont" && name != "percentile_disc" && name != "approx_percentile" {
		return nil, merr.WrapErrParameterInvalidMsg("unsupported percentile function %s", name)
	}
	if len(expression) > 1024 {
		return nil, merr.WrapErrParameterInvalidMsg("percentile expression is too long")
	}
	ast, err := handleInternal(expression)
	if err != nil {
		return nil, merr.Wrap(err, "invalid percentile expression")
	}
	call, ok := ast.(*parser.CallContext)
	if !ok || strings.ToLower(call.Identifier().GetText()) != name || len(call.AllExpr()) != 2 {
		return nil, merr.WrapErrParameterInvalidMsg("%s requires exactly two arguments: field, p", name)
	}
	field, ok := call.Expr(0).(*parser.IdentifierContext)
	if !ok || field.FieldName() == nil {
		return nil, merr.WrapErrParameterInvalidMsg("%s requires a direct schema field", name)
	}
	value := call.Expr(1)
	if unary, ok := value.(*parser.UnaryContext); ok {
		if unary.ADD() == nil && unary.SUB() == nil {
			return nil, merr.WrapErrParameterInvalidMsg("percentile p must be a numeric literal")
		}
		value = unary.Expr()
	}
	switch value.(type) {
	case *parser.IntegerContext, *parser.FloatingContext:
	default:
		return nil, merr.WrapErrParameterInvalidMsg("percentile p must be a numeric literal")
	}
	p, err := strconv.ParseFloat(call.Expr(1).GetText(), 64)
	if err != nil || math.IsNaN(p) || math.IsInf(p, 0) || p < 0 || p > 1 {
		return nil, merr.WrapErrParameterInvalidMsg("percentile p must be finite and between 0 and 1")
	}
	return &PercentileExpression{Name: name, Field: field.FieldName().GetText(), Percentile: p}, nil
}
