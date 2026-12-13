package planparserv2

import (
	"math"
	"strconv"
	"strings"

	parser "github.com/milvus-io/milvus/internal/parser/planparserv2/generated"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const MaxPercentileBuckets = 65536

type PercentileExpression struct {
	Name       string
	Field      string
	Percentile float64
	Buckets    uint32
}

// ParsePercentileExpression accepts a direct field, a numeric literal, and an
// optional integer bucket count for approx_percentile.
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
	if !ok || strings.ToLower(call.Identifier().GetText()) != name {
		return nil, merr.WrapErrParameterInvalidMsg("invalid %s expression", name)
	}
	args := call.AllExpr()
	if len(args) != 2 && (name != "approx_percentile" || len(args) != 3) {
		return nil, merr.WrapErrParameterInvalidMsg("%s requires field and p (only approx_percentile accepts an optional bucket count)", name)
	}
	field, ok := args[0].(*parser.IdentifierContext)
	if !ok || field.FieldName() == nil {
		return nil, merr.WrapErrParameterInvalidMsg("%s requires a direct schema field", name)
	}
	value := args[1]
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
	p, err := strconv.ParseFloat(args[1].GetText(), 64)
	if err != nil || math.IsNaN(p) || p < 0 || p > 1 {
		return nil, merr.WrapErrParameterInvalidMsg("percentile p must be finite and between 0 and 1")
	}
	result := &PercentileExpression{Name: name, Field: field.FieldName().GetText(), Percentile: p}
	if len(args) == 3 {
		buckets, err := strconv.ParseUint(args[2].GetText(), 0, 32)
		if err != nil || buckets == 0 || buckets > MaxPercentileBuckets {
			return nil, merr.WrapErrParameterInvalidMsg("approx_percentile bucket count must be an integer between 1 and %d", MaxPercentileBuckets)
		}
		result.Buckets = uint32(buckets)
	}
	return result, nil
}
