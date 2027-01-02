package expressions

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Checks operand compatibility in an immutable, acyclic tree of constructed, non-nil expressions.
// Types, literal payloads, reference bindings, bound calls and opaque native bodies are trusted.
func CheckSanity(root Expression) error {
	if err := checkNodeSanity(root); err != nil {
		return err
	}
	for i := 0; i < root.ChildCount(); i++ {
		if err := CheckSanity(root.ChildAt(i)); err != nil {
			return merr.Wrapf(err, "predicate sanity: child %d", i)
		}
	}
	return nil
}

// Checks arity and operand domains; constructors already derive complete result types.
func checkNodeSanity(node Expression) error {
	invalid := func() error {
		return merr.WrapErrServiceInternalMsg("predicate sanity: inconsistent %T operands", node)
	}
	switch e := node.(type) {
	case *LogicalExpression:
		if (e.operator == Not && len(e.children) != 1) || (e.operator != Not && len(e.children) < 2) {
			return invalid()
		}
		for _, child := range e.children {
			if child.Type().Kind() != schemapb.DataType_Bool {
				return invalid()
			}
		}
	case *SpecialFormExpression:
		if len(e.arguments) == 0 || (e.form == IsNull && len(e.arguments) != 1) {
			return invalid()
		}
		if e.form == In {
			target := e.arguments[0].Type()
			for _, candidate := range e.arguments[1:] {
				if !target.AcceptsAlternative(candidate.Type()) {
					return invalid()
				}
			}
		}
	case *MatchExpression:
		if e.predicate.Type().Kind() != schemapb.DataType_Bool {
			return invalid()
		}
	case *ElementFilterExpression:
		if e.elementExpr.Type().Kind() != schemapb.DataType_Bool ||
			(e.predicate != nil && e.predicate.Type().Kind() != schemapb.DataType_Bool) {
			return invalid()
		}
	}
	return nil
}
