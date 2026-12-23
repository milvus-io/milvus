package expressions

import (
	"fmt"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Preserves one native full-text predicate over a scalar text column as an immutable leaf.
type TextMatchExpression struct {
	// Native text operator; only TextMatch is admitted today, while Phrase and Fuzzy reuse the same shape.
	op planpb.OpType
	// Bound scalar text column with complete Type and field scope.
	reference *ReferenceExpression
	// Text payload; the merge joins these with spaces in source order without tokenizing.
	literal string
	// Execution options carried by ExtraValues; option-bearing occurrences are never mergeable.
	extraValues []*planpb.GenericValue
}

var _ Expression = (*TextMatchExpression)(nil)

// Builds a leaf from a scalar text reference, literal and borrowed execution options.
// The caller must treat the reference and option elements as immutable after construction.
func NewTextMatchExpression(op planpb.OpType, reference *ReferenceExpression, literal string, extraValues []*planpb.GenericValue) *TextMatchExpression {
	assertions.True(op == planpb.OpType_TextMatch || op == planpb.OpType_PhraseMatch || op == planpb.OpType_TextMatchFuzzy, "expected a full-text operator")
	assertions.True(reference != nil && reference.Type().Kind() == schemapb.DataType_VarChar, "expected a scalar text reference")
	for _, value := range extraValues {
		assertions.True(value != nil, "expected a present execution option")
	}
	return &TextMatchExpression{op: op, reference: reference, literal: literal, extraValues: append([]*planpb.GenericValue(nil), extraValues...)}
}

func (e *TextMatchExpression) Op() planpb.OpType               { return e.op }
func (e *TextMatchExpression) Reference() *ReferenceExpression { return e.reference }
func (e *TextMatchExpression) Literal() string                 { return e.literal }
func (e *TextMatchExpression) ExtraValues() []*planpb.GenericValue {
	return append([]*planpb.GenericValue(nil), e.extraValues...)
}

// Text match over a missing value yields NULL; the complete Type stays conservatively nullable.
func (e *TextMatchExpression) Type() *semantics.Type { return semantics.BoolTypeNullable }

// Identifies a full-text predicate leaf.
func (e *TextMatchExpression) Kind() ExpressionKind { return TextMatchKind }

// Returns no semantic operands.
func (e *TextMatchExpression) Children() []Expression { return nil }

// Returns zero; this leaf has no operands.
func (e *TextMatchExpression) ChildCount() int { return 0 }

// Rejects every index in debug builds; leaves have no valid operand index.
func (e *TextMatchExpression) ChildAt(index int) Expression {
	assertions.True(false, "text match expression has no semantic children")
	return nil
}

// Preserves occurrence identity for empty rebuilding and refuses nonempty operands.
func (e *TextMatchExpression) WithChildren(children []Expression) (Expression, error) {
	if len(children) != 0 {
		return nil, &ExpressionError{category: IncompatibleChildren, cause: merr.Wrap(merr.ErrServiceUnimplemented, "predicate_opt: text match expression accepts no semantic children")}
	}
	return e, nil
}

// Compares operator, column identity, literal and execution options.
func (e *TextMatchExpression) Equal(other Expression) bool {
	text, ok := other.(*TextMatchExpression)
	if !ok || e.op != text.op || e.literal != text.literal || !e.reference.Equal(text.reference) || len(e.extraValues) != len(text.extraValues) {
		return false
	}
	for i := range e.extraValues {
		if !proto.Equal(e.extraValues[i], text.extraValues[i]) {
			return false
		}
	}
	return true
}

// Describes the operator, column, literal and option count without traversing native metadata.
func (e *TextMatchExpression) String() string {
	return fmt.Sprintf("text_match(%s, %q, op=%s, options=%d)", e.reference, e.literal, e.op, len(e.extraValues))
}

// Exports a native UnaryRangeExpr sharing the reference's column and the retained execution options.
func (e *TextMatchExpression) ToExpr() (*planpb.Expr, error) {
	return &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
		ColumnInfo:  e.reference.ColumnInfo(),
		Op:          e.op,
		Value:       &planpb.GenericValue{Val: &planpb.GenericValue_StringVal{StringVal: e.literal}},
		ExtraValues: e.extraValues,
	}}}, nil
}

func (*TextMatchExpression) isExpression() {}
