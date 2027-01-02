package domain_merge_rewriter

import (
	extraction "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/fact_extraction"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/reconstruction"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
)

// columnGroup collects same-column atoms and their source positions in a flat region.
type columnGroup struct {
	// Shared column identity; ReferenceExpression.Equal includes the full Type.
	operand *expressions.ReferenceExpression
	// Ordered source positions of the group's children.
	indices []int
	// Ordered group members.
	children []expressions.Expression
}

// Combines exact same-column atoms of a flat AND/OR region, leaving
// unsupported forms, Boolean literals, and single-atom groups unchanged.
func mergeSameColumnRegion(operator expressions.LogicalOperator, source expressions.Expression, flatChildren []expressions.Expression, extractor *extraction.ScalarExtractor, reconstructor *reconstruction.ScalarReconstructor) (expressions.Expression, error) {
	var groups []*columnGroup
	for index, child := range flatChildren {
		if _, literal := child.(*expressions.LiteralExpression); literal {
			continue
		}
		summary, exact := extractor.Extract(child).Summary().Get()
		if !exact {
			continue
		}
		operand := summary.Operand()
		var group *columnGroup
		for _, candidate := range groups {
			if candidate.operand.Equal(operand) {
				group = candidate
				break
			}
		}
		if group == nil {
			group = &columnGroup{operand: operand}
			groups = append(groups, group)
		}
		group.indices = append(group.indices, index)
		group.children = append(group.children, child)
	}

	children := append([]expressions.Expression(nil), flatChildren...)
	changed := false
	for _, group := range groups {
		if len(group.children) < 2 {
			continue
		}
		groupNode := expressions.NewLogicalExpression(operator, group.children)
		summary, exact := extractor.Extract(groupNode).Summary().Get()
		if !exact {
			continue
		}
		candidate, present := reconstructor.Reconstruct(summary, reconstruction.CanonicalBehavior).Get()
		if !present {
			continue
		}
		if !candidate.Type().Equal(groupNode.Type()) {
			continue
		}
		if !strictlySmaller(candidate, groupNode) {
			continue
		}
		children[group.indices[0]] = candidate
		for _, index := range group.indices[1:] {
			children[index] = nil
		}
		changed = true
	}

	if !changed {
		return source, nil
	}
	retained := make([]expressions.Expression, 0, len(children))
	for _, child := range children {
		if child != nil {
			retained = append(retained, child)
		}
	}
	var result expressions.Expression
	if len(retained) == 1 {
		result = retained[0]
	} else {
		result = expressions.NewLogicalExpression(operator, retained)
	}
	if !result.Type().Equal(source.Type()) {
		return source, nil
	}
	return result, nil
}

// Prefers fewer estimated operations, then fewer literals and nodes.
func strictlySmaller(candidate, original expressions.Expression) bool {
	return reconstruction.MeasureExpression(candidate).LessThan(reconstruction.MeasureExpression(original))
}
