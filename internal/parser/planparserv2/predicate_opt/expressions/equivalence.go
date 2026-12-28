package expressions

// Binding precedes optimization: provenance does not change a literal's value.
// Structural Equal still distinguishes metadata for rebuilding and round trips.
func (e *LiteralExpression) EquivalentConservatively(other Expression) bool {
	literal, ok := other.(*LiteralExpression)
	return ok && e.value.Equal(literal.value)
}

// Compares column identity and type.
func (e *ReferenceExpression) EquivalentConservatively(other Expression) bool { return e.Equal(other) }

// Matches the same opaque occurrence only.
func (e *OpaqueExpression) EquivalentConservatively(other Expression) bool { return e.Equal(other) }

// Compares operator, column identity, literal and execution options.
func (e *TextMatchExpression) EquivalentConservatively(other Expression) bool { return e.Equal(other) }

// Compare corresponding operands once, preserving order, duplicates and grouping.
func (e *LogicalExpression) EquivalentConservatively(other Expression) bool {
	logical, ok := other.(*LogicalExpression)
	if !ok || e.operator != logical.operator || !e.typ.Equal(logical.typ) || len(e.children) != len(logical.children) {
		return false
	}
	if e == logical {
		return true
	}
	for i, child := range e.children {
		if !child.EquivalentConservatively(logical.children[i]) {
			return false
		}
	}
	return true
}

// Compares function identity and ordered arguments.
func (e *CallExpression) EquivalentConservatively(other Expression) bool {
	call, ok := other.(*CallExpression)
	if !ok || e.context != call.context || !e.handle.Equal(call.handle) || !e.typ.Equal(call.typ) || len(e.arguments) != len(call.arguments) {
		return false
	}
	for i, argument := range e.arguments {
		if !argument.EquivalentConservatively(call.arguments[i]) {
			return false
		}
	}
	return true
}

// Compares form and ordered operands, retaining duplicates.
func (e *SpecialFormExpression) EquivalentConservatively(other Expression) bool {
	special, ok := other.(*SpecialFormExpression)
	if !ok || e.form != special.form || !e.typ.Equal(special.typ) || len(e.arguments) != len(special.arguments) {
		return false
	}
	for i, argument := range e.arguments {
		if !argument.EquivalentConservatively(special.arguments[i]) {
			return false
		}
	}
	return true
}

// Compares binding identity and both predicates conservatively.
func (e *ElementFilterExpression) EquivalentConservatively(other Expression) bool {
	filter, ok := other.(*ElementFilterExpression)
	if !ok || e.fieldScopeId != filter.fieldScopeId || e.structName != filter.structName || !e.typ.Equal(filter.typ) || !e.elementExpr.EquivalentConservatively(filter.elementExpr) {
		return false
	}
	if e.predicate == nil || filter.predicate == nil {
		return e.predicate == filter.predicate
	}
	return e.predicate.EquivalentConservatively(filter.predicate)
}

// Compares the same binding and wrapper metadata with conservative body matching.
func (e *MatchExpression) EquivalentConservatively(other Expression) bool {
	match, ok := other.(*MatchExpression)
	return ok && e.isSameBinding(match) && e.predicate.EquivalentConservatively(match.predicate)
}
