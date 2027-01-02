package scoped_reasoning

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
)

// Identifies one retained expression occurrence, not a proposition's proof. Instances share an immutable expression and scope; copying preserves identity.
type (
	Premise         struct{ identity *premiseIdentity }
	premiseIdentity struct {
		scope      *Scope
		expression expressions.Expression
	}
)

// Returns the occurrence’s reasoning scope.
func (p *Premise) Scope() *Scope { p.assertConstructed(); return p.identity.scope }

// Returns the shared expression at this occurrence.
func (p *Premise) Expression() expressions.Expression {
	p.assertConstructed()
	return p.identity.expression
}

// Compares occurrence identity rather than expression equality.
func (p *Premise) EqualsTo(other *Premise) bool {
	p.assertConstructed()
	other.assertConstructed()
	return p.identity == other.identity
}

func (p *Premise) assertConstructed() {
	assertions.True(p != nil && p.identity != nil, "expected a constructed Premise")
}
