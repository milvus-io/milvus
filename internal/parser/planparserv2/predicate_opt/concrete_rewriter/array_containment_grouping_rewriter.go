package concrete_rewriter

import (
	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

// Combines compatible array containment calls across a logical region without evaluating them,
// requiring stable reference bindings and total containment semantics.
// The negated-exclusion kind runs under AND and the positive kind under both operators.
type ArrayContainmentGroupingRewriter struct {
	rewriter.BaseExpressionRewriter[struct{}]
}

var _ rewriter.ExpressionRewriter[struct{}] = (*ArrayContainmentGroupingRewriter)(nil)

// Creates a stateless rule using each array containment call's retained context.
func NewArrayContainmentGroupingRewriter() *ArrayContainmentGroupingRewriter {
	return &ArrayContainmentGroupingRewriter{}
}

// Rewrites children once and publishes only a fully constructed grouping result.
// Examples: under AND, NOT contains(tags, 1) AND NOT contains(tags, 2) becomes
// NOT contains_any(tags, [1, 2]); under OR, contains(tags, 1) OR contains(tags, 2)
// becomes contains_any(tags, [1, 2]).
func (r *ArrayContainmentGroupingRewriter) RewriteLogical(node *expressions.LogicalExpression, context struct{}, tree *rewriter.ExpressionTreeRewriter[struct{}]) (utils.Optional[expressions.Expression], error) {
	absent := utils.Optional[expressions.Expression]{}
	var kinds []containmentGrouping
	// Select kinds by operator → AND: negated+positive, OR: positive, else nothing.
	switch node.Operator() {
	case expressions.And:
		kinds = []containmentGrouping{negativeContainmentGrouping(), positiveContainmentGrouping(expressions.And)}
	case expressions.Or:
		kinds = []containmentGrouping{positiveContainmentGrouping(expressions.Or)}
	default:
		return absent, nil
	}
	// Rewrite children first → post-order, then group and publish.
	rebuilt, err := tree.DefaultRewrite(node, context)
	if err != nil {
		return absent, err
	}
	result, err := groupContainments(rebuilt, node.Operator(), kinds)
	if err != nil {
		return absent, err
	}
	return utils.Some(result), nil
}

// Records a source position and its admitted immutable array containment arguments.
type arrayContainment struct {
	// Boundary position used for stable replacement placement.
	index int
	// Array containment invocation; the negated kind records the call beneath logical NOT.
	call *expressions.CallExpression
	// Ordered candidate Values; nested arrays remain individual candidates.
	candidates []*semantics.Value
}

// Binds one grouping kind's recognizer, compatibility test and replacement builder.
type containmentGrouping struct {
	recognize  func(index int, node expressions.Expression) (*arrayContainment, error)
	compatible func(left, right *arrayContainment) bool
	build      func(group []*arrayContainment) (expressions.Expression, error)
}

// Prepares independent groups per kind in first-occurrence order; any error prevents partial publication.
// For example, [contains(a, 1), flag, contains(a, 2)] under OR becomes
// [contains_any(a, [1, 2]), flag], because flag matches no kind and keeps its position.
func groupContainments(source expressions.Expression, operator expressions.LogicalOperator, kinds []containmentGrouping) (expressions.Expression, error) {
	operands := source.Children()
	type collectedGroup struct {
		kind    int
		members []*arrayContainment
	}
	// Rₖ = { o ∈ operands | recognizeₖ(o) ≠ nil } → partition Rₖ / ~ₖ by compatible, in first-occurrence order.
	var groups []collectedGroup
	for kind, grouping := range kinds {
		for index, operand := range operands {
			occurrence, err := grouping.recognize(index, operand)
			if err != nil {
				return nil, err
			}
			if occurrence == nil {
				continue
			}
			found := false
			for i := range groups {
				if groups[i].kind != kind {
					continue
				}
				if grouping.compatible(groups[i].members[0], occurrence) {
					groups[i].members = append(groups[i].members, occurrence)
					found = true
					break
				}
			}
			if !found {
				groups = append(groups, collectedGroup{kind: kind, members: []*arrayContainment{occurrence}})
			}
		}
	}
	// ∀ G ∈ Rₖ/~ₖ with |G| ≥ 2 → children[first(G)] = buildₖ(G), children[G \ {first(G)}] = ∅.
	children := append([]expressions.Expression(nil), operands...)
	changed := false
	for _, collected := range groups {
		if len(collected.members) < 2 {
			continue
		}
		replacement, err := kinds[collected.kind].build(collected.members)
		if err != nil {
			return nil, err
		}
		if replacement == nil {
			continue
		}
		children[collected.members[0].index] = replacement
		for _, member := range collected.members[1:] {
			children[member.index] = nil
		}
		changed = true
	}
	if !changed {
		return source, nil
	}
	// retained = { c ∈ children | c ≠ ∅ } → |retained| = 1 ? retained[0] : ∧(retained).
	retained := children[:0]
	for _, child := range children {
		if child != nil {
			retained = append(retained, child)
		}
	}
	result := retained[0]
	if len(retained) > 1 {
		result = expressions.NewLogicalExpression(operator, retained)
	}
	// Type guard → changed result Type falls back to source.
	if !result.Type().Equal(source.Type()) {
		return source, nil
	}
	return result, nil
}

// Requires identical contexts and reference identity or shared literal nodes, with exact array Types.
func compatibleArrayContainments(left, right *arrayContainment) bool {
	if left.call.Context() != right.call.Context() {
		return false
	}
	a, b := left.call.ChildAt(0), right.call.ChildAt(0)
	if !a.Type().Equal(b.Type()) {
		return false
	}
	if reference, ok := a.(*expressions.ReferenceExpression); ok {
		return reference.Equal(b)
	}
	return a == b
}

// Describes negated-exclusion grouping: NOT Contains/ContainsAny merges into NOT ContainsAny under AND.
func negativeContainmentGrouping() containmentGrouping {
	// recognize: N(x) = { ¬contains(x, c) | c scalar } ∪ { ¬contains_any(x, A) | A non-empty } → occurrences on x
	// compatible: partitions N by identical input x with the same element domain
	// build: ⋃ ¬contains(x, cᵢ) → ¬contains_any(x, dedup(⋃ cᵢ)), deduplicating in first-occurrence order
	return containmentGrouping{recognize: recognizeArrayExclusion, compatible: compatibleArrayContainments, build: buildArrayExclusion}
}

// Recognizes literal exclusions over references or shared literal arrays before querying metadata.
func recognizeArrayExclusion(index int, node expressions.Expression) (*arrayContainment, error) {
	// NOT wrapper → bare two-operand call.
	not, ok := node.(*expressions.LogicalExpression)
	if !ok || not.Operator() != expressions.Not {
		return nil, nil
	}
	call, ok := not.ChildAt(0).(*expressions.CallExpression)
	if !ok || call.ChildCount() != 2 {
		return nil, nil
	}
	// Array input → non-null element; non-null literal operand.
	input := call.ChildAt(0)
	switch input.(type) {
	case *expressions.ReferenceExpression, *expressions.LiteralExpression:
	default:
		return nil, nil
	}
	element, array := input.Type().Element()
	if !array || element.Nullable() {
		return nil, nil
	}
	literal, ok := call.ChildAt(1).(*expressions.LiteralExpression)
	if !ok || literal.Type().Nullable() {
		return nil, nil
	}
	// Scalar → Contains; non-empty array → ContainsAny.
	name := fu.BuiltInArrayContains
	var candidates []*semantics.Value
	if literal.Type().Equal(element) {
		candidates = []*semantics.Value{literal.Value()}
	} else {
		candidateElement, array := literal.Type().Element()
		if !array || !candidateElement.Equal(element) || literal.Value().ElementCount() == 0 {
			return nil, nil
		}
		name = fu.BuiltInArrayContainsAny
		candidates = literal.Value().Elements()
	}
	// Confirm built-in identity → publish the occurrence.
	metadata, err := call.Context().Metadata(call.Handle())
	if err != nil {
		return nil, err
	}
	if actual, _ := metadata.BuiltInName().Get(); actual != name {
		return nil, nil
	}
	return &arrayContainment{index: index, call: call, candidates: candidates}, nil
}

// Concatenates and deduplicates candidates in first-occurrence order, resolving contains-any through the anchor context.
// For example, NOT contains(tags, 1) and NOT contains(tags, 2) become NOT contains_any(tags, [1, 2]).
func buildArrayExclusion(group []*arrayContainment) (expressions.Expression, error) {
	anchor := group[0].call
	input := anchor.ChildAt(0)
	element, _ := input.Type().Element()
	// Gather candidates across members → dedup in first-occurrence order.
	candidates := deduplicateContainmentCandidates(group)
	literal := expressions.NewLiteralExpression(semantics.NewArray(semantics.NewArrayType(element, false), candidates))
	ctx := anchor.Context()
	// Resolve ContainsAny → UnsupportedLookup skips the group.
	handle, err := ctx.LookupBuiltInFunction(fu.BuiltInArrayContainsAny, []*semantics.Type{input.Type(), literal.Type()})
	if err != nil {
		var failure *fc.CatalogError
		if errors.As(err, &failure) && failure.Category() == fc.UnsupportedLookup {
			return nil, nil
		}
		return nil, err
	}
	// Construct; type must match every member → else skip.
	call, err := expressions.NewCallExpression(ctx, handle, []expressions.Expression{input, literal})
	if err != nil {
		return nil, err
	}
	for _, member := range group {
		if !call.Type().Equal(member.call.Type()) {
			return nil, nil
		}
	}
	// Wrap in NOT.
	return expressions.NewLogicalExpression(expressions.Not, []expressions.Expression{call}), nil
}

// Describes positive grouping: Contains plus the matching multi-element form merge into ContainsAny (OR) or ContainsAll (AND).
func positiveContainmentGrouping(op expressions.LogicalOperator) containmentGrouping {
	// recognize: P(x) = { contains(x, c) | c scalar } ∪ { op(x, A) | A non-empty } → occurrences on x, op = ContainsAny (OR) / ContainsAll (AND)
	// compatible: partitions P by identical input x with the same element domain
	// build: ⋃ contains(x, cᵢ) → op(x, dedup(⋃ cᵢ)), deduplicating in first-occurrence order
	return containmentGrouping{
		recognize: func(index int, node expressions.Expression) (*arrayContainment, error) {
			return recognizePositiveArrayContainment(op, index, node)
		},
		compatible: compatibleArrayContainments,
		build: func(group []*arrayContainment) (expressions.Expression, error) {
			return buildPositiveArrayContainment(op, group)
		},
	}
}

// Recognizes positive calls absorbed by the target operator: Contains plus the matching multi-element form.
func recognizePositiveArrayContainment(op expressions.LogicalOperator, index int, node expressions.Expression) (*arrayContainment, error) {
	// Bare two-operand call.
	call, ok := node.(*expressions.CallExpression)
	if !ok || call.ChildCount() != 2 {
		return nil, nil
	}
	// Array input → non-null element; non-null literal operand.
	input := call.ChildAt(0)
	switch input.(type) {
	case *expressions.ReferenceExpression, *expressions.LiteralExpression:
	default:
		return nil, nil
	}
	element, array := input.Type().Element()
	if !array || element.Nullable() {
		return nil, nil
	}
	literal, ok := call.ChildAt(1).(*expressions.LiteralExpression)
	if !ok || literal.Type().Nullable() {
		return nil, nil
	}
	// Target → ContainsAny (OR) / ContainsAll (AND).
	target := fu.BuiltInArrayContainsAny
	if op == expressions.And {
		target = fu.BuiltInArrayContainsAll
	}
	// Scalar → Contains; non-empty array → target.
	name := fu.BuiltInArrayContains
	var candidates []*semantics.Value
	if literal.Type().Equal(element) {
		candidates = []*semantics.Value{literal.Value()}
	} else {
		candidateElement, array := literal.Type().Element()
		if !array || !candidateElement.Equal(element) || literal.Value().ElementCount() == 0 {
			return nil, nil
		}
		name = target
		candidates = literal.Value().Elements()
	}
	// Confirm built-in identity → publish the occurrence.
	metadata, err := call.Context().Metadata(call.Handle())
	if err != nil {
		return nil, err
	}
	if actual, _ := metadata.BuiltInName().Get(); actual != name {
		return nil, nil
	}
	return &arrayContainment{index: index, call: call, candidates: candidates}, nil
}

// Builds the deduplicated positive call through the anchor context, canonicalizing floating signed zero.
// For example, contains(tags, 1) and contains(tags, 2) become contains_any(tags, [1, 2]),
// and under AND the same shape with contains_all merges into contains_all(tags, [1, 2]).
func buildPositiveArrayContainment(op expressions.LogicalOperator, group []*arrayContainment) (expressions.Expression, error) {
	anchor := group[0].call
	input := anchor.ChildAt(0)
	element, _ := input.Type().Element()
	// Target → ContainsAny (OR) / ContainsAll (AND).
	target := fu.BuiltInArrayContainsAny
	if op == expressions.And {
		target = fu.BuiltInArrayContainsAll
	}
	// Deduplicate candidates → first-occurrence order.
	literal := expressions.NewLiteralExpression(semantics.NewArray(semantics.NewArrayType(element, false), deduplicateContainmentCandidates(group)))
	ctx := anchor.Context()
	// Resolve → UnsupportedLookup skips the group.
	handle, err := ctx.LookupBuiltInFunction(target, []*semantics.Type{input.Type(), literal.Type()})
	if err != nil {
		var failure *fc.CatalogError
		if errors.As(err, &failure) && failure.Category() == fc.UnsupportedLookup {
			return nil, nil
		}
		return nil, err
	}
	// Construct; type must match every member → else skip.
	call, err := expressions.NewCallExpression(ctx, handle, []expressions.Expression{input, literal})
	if err != nil {
		return nil, err
	}
	for _, member := range group {
		if !call.Type().Equal(member.call.Type()) {
			return nil, nil
		}
	}
	return call, nil
}

// Removes duplicate candidates in first-occurrence order without sorting.
// For example, groups [2], [2, 1], [1] → [2, 1] (the later duplicates are dropped).
func deduplicateContainmentCandidates(group []*arrayContainment) []*semantics.Value {
	var candidates []*semantics.Value
	for _, member := range group {
		for _, candidate := range member.candidates {
			if !containsCandidateValue(candidates, candidate) {
				candidates = append(candidates, candidate)
			}
		}
	}
	return candidates
}

// Reports whether candidates already contain an equal value.
func containsCandidateValue(candidates []*semantics.Value, candidate *semantics.Value) bool {
	for _, existing := range candidates {
		if containmentCandidateEqual(existing, candidate) {
			return true
		}
	}
	return false
}

// Compares candidates within one element domain; floating comparisons canonicalize signed zero.
func containmentCandidateEqual(left, right *semantics.Value) bool {
	if _, floating := left.Type().FloatWidth(); floating {
		l, r := left.Float(), right.Float()
		if l == 0 {
			l = 0
		}
		if r == 0 {
			r = 0
		}
		return l == r
	}
	return left.Equal(right)
}
