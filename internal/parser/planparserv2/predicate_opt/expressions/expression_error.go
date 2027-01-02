package expressions

// Distinguishes capability refusal from incompatible rewrite operands.
type ExpressionErrorCategory uint8

const (
	// The requested expression has no supported native encoding.
	UnsupportedExpression ExpressionErrorCategory = iota + 1
	// Replacement operands violate the expression's reconstruction contract.
	IncompatibleChildren
)

// Carries an optimizer-local failure category and its underlying diagnostic.
type ExpressionError struct {
	// Stable classification independent of the underlying Milvus error code.
	category ExpressionErrorCategory
	// Preserved diagnostic cause.
	cause error
}

// Returns the optimizer-local classification.
func (e *ExpressionError) Category() ExpressionErrorCategory { return e.category }

// Returns the diagnostic message.
func (e *ExpressionError) Error() string { return e.cause.Error() }

// Preserves the underlying error for inspection.
func (e *ExpressionError) Unwrap() error { return e.cause }
