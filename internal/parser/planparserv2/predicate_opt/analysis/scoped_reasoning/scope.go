// Package scoped_reasoning represents input restrictions and their scoped premises.
package scoped_reasoning

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
)

// Immutable identity for one reasoning scope; copying a constructed token preserves identity.
type Scope struct{ identity *scopeIdentity }

// Nonzero size keeps independently allocated scope identities distinct.
type scopeIdentity struct{ marker byte }

// Creates an independent scope without fact storage or premise inheritance.
func NewScope() *Scope { return &Scope{identity: &scopeIdentity{}} }

// Compares scope identity rather than token addresses.
func (s *Scope) EqualsTo(other *Scope) bool {
	s.assertConstructed()
	other.assertConstructed()
	return s.identity == other.identity
}

func (s *Scope) assertConstructed() {
	assertions.True(s != nil && s.identity != nil, "expected a constructed Scope")
}

// Records one retained occurrence, asserting a constructed Boolean expression.
// Repeated registrations remain distinct.
func (s *Scope) RegisterPremise(expression expressions.Expression) *Premise {
	s.assertConstructed()
	assertions.True(expression != nil, "expected a constructed expression")
	assertions.True(expression.Type().Kind() == schemapb.DataType_Bool, "premise must have Boolean type")
	return &Premise{identity: &premiseIdentity{scope: s, expression: expression}}
}
