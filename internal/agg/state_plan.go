package agg

import (
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type aggregateStatePlan struct {
	operator   physicalOperator
	start, end int
	input      []uint32
}

type aggregateOutputBinding struct {
	operator LogicalAggregate
	columns  []uint32
}

// AggregationPlan keeps logical result bindings local to the planner. Only
// Physical is shipped, in both QueryPlanNode and RetrieveRequest.
type AggregationPlan struct {
	Physical []*planpb.Aggregate
	executor *Core
}

// CompileAggregationPlan shares columns in declaration order. A logical
// aggregate either reuses all compatible matches or gets entirely private
// columns. Private allocations never replace the candidates for later operators.
func CompileAggregationPlan(ops []LogicalAggregate) (*AggregationPlan, error) {
	if len(ops) == 0 {
		return &AggregationPlan{executor: &Core{}}, nil
	}
	plan := &AggregationPlan{}
	outputs := make([]aggregateOutputBinding, len(ops))
	ids := make(map[string]uint32)
	writers := make([]*planpb.AggregateMergeRule, 0, len(ops))
	groups := make(map[uint32][]uint32)
	for index, op := range ops {
		if op == nil {
			return nil, merr.WrapErrServiceInternalMsg("nil aggregate operator")
		}
		specs := op.PhysicalAggregates()
		if len(specs) == 0 {
			return nil, merr.WrapErrServiceInternalMsg("aggregate has no physical state columns")
		}
		local := op.MergeRules()
		if _, err := indexMergeWriters(len(specs), local); err != nil {
			return nil, err
		}

		// Reserve tentative positions without mutating the committed plan.
		keys := make([]string, len(specs))
		refs := make([]uint32, len(specs))
		base := uint32(len(plan.Physical))
		next := base
		for i, spec := range specs {
			if spec == nil || spec.MergeRule != nil {
				return nil, merr.WrapErrServiceInternalMsg("invalid physical aggregate declaration")
			}
			key, err := proto.MarshalOptions{Deterministic: true}.Marshal(spec)
			if err != nil {
				return nil, merr.Wrap(err, "encode aggregate descriptor")
			}
			keys[i] = string(key)
			if id, ok := ids[keys[i]]; ok {
				refs[i] = id
			} else {
				refs[i] = next
				next++
			}
		}
		for _, rule := range local {
			if _, err := bindMergeRule(specs, rule); err != nil {
				return nil, err
			}
		}
		share := canShareStates(local, refs, writers, groups)
		if !share {
			for i := range refs {
				refs[i] = base + uint32(i)
			}
		}

		for i, ref := range refs {
			if ref < base {
				continue
			}
			if share {
				ids[keys[i]] = ref
			}
			plan.Physical = append(plan.Physical, proto.Clone(specs[i]).(*planpb.Aggregate))
			writers = append(writers, nil)
		}
		for _, decl := range local {
			if refs[decl.WriteRefs[0]] < base {
				continue // Identical writer already attached.
			}
			rule := &planpb.AggregateMergeRule{
				Function:  decl.Function,
				ReadRefs:  projectRefs(decl.ReadRefs, refs),
				WriteRefs: projectRefs(decl.WriteRefs, refs),
			}
			if legacyContiguous[rule.Function] {
				for _, id := range rule.ReadRefs {
					if prev := groups[id]; prev != nil && !slices.Equal(prev, rule.ReadRefs) {
						return nil, merr.WrapErrServiceInternalMsg("incompatible legacy aggregate layout")
					}
					groups[id] = rule.ReadRefs
				}
			}
			for _, ref := range rule.WriteRefs {
				writers[ref] = rule
			}
			plan.Physical[rule.WriteRefs[0]].MergeRule = rule
		}
		outputs[index] = aggregateOutputBinding{operator: op, columns: refs}
	}
	plan.orderForLegacyReaders(groups, outputs)
	var err error
	plan.executor, err = bindPhysicalAggregates(plan.Physical)
	if err != nil {
		return nil, err
	}
	plan.executor.outputs = outputs
	return plan, nil
}

func projectRefs(indices, refs []uint32) []uint32 {
	mapped := make([]uint32, len(indices))
	for i, ref := range indices {
		mapped[i] = refs[ref]
	}
	return mapped
}

// Existing rules cannot read new columns. Reusing only identical writers
// preserves all local dependencies, so cycles need checking only on the final plan.
func canShareStates(local []*planpb.AggregateMergeRule, refs []uint32, writers []*planpb.AggregateMergeRule, groups map[uint32][]uint32) bool {
	for i, ref := range refs {
		if slices.Contains(refs[:i], ref) {
			return false // Distinct local slots must stay distinct.
		}
	}
	matches := func(i, global uint32) bool { return refs[i] == global }
	for _, rule := range local {
		for _, i := range rule.WriteRefs {
			if int(refs[i]) >= len(writers) {
				continue
			}
			prev := writers[refs[i]]
			if prev.Function != rule.Function || !slices.EqualFunc(rule.ReadRefs, prev.ReadRefs, matches) ||
				!slices.EqualFunc(rule.WriteRefs, prev.WriteRefs, matches) {
				return false
			}
		}
		if legacyContiguous[rule.Function] {
			for _, i := range rule.ReadRefs {
				if prev := groups[refs[i]]; prev != nil && !slices.EqualFunc(rule.ReadRefs, prev, matches) {
					return false
				}
			}
		}
	}
	return true
}

// Old readers identify these rules by their contiguous input order.
var legacyContiguous = map[planpb.AggregateMergeRule_Function]bool{planpb.AggregateMergeRule_VARIANCE: true}

func (p *AggregationPlan) orderForLegacyReaders(groups map[uint32][]uint32, outputs []aggregateOutputBinding) {
	if len(groups) == 0 {
		return
	}
	old := p.Physical
	p.Physical = make([]*planpb.Aggregate, 0, len(old))
	positions := make([]uint32, len(old))
	for i := range old {
		group, ok := groups[uint32(i)]
		if !ok {
			group = []uint32{uint32(i)}
		}
		for _, ref := range group {
			positions[ref] = uint32(len(p.Physical))
			p.Physical = append(p.Physical, old[ref])
			groups[ref] = nil
		}
	}
	remap := func(refs []uint32) {
		for i, ref := range refs {
			refs[i] = positions[ref]
		}
	}
	for _, b := range outputs {
		remap(b.columns)
	}
	for _, col := range p.Physical {
		if rule := col.MergeRule; rule != nil {
			remap(rule.ReadRefs)
			remap(rule.WriteRefs)
		}
	}
}

// RequiresSelection identifies plans that retain operator state across
// group selection and may request further reads after selection.
func RequiresSelection(specs []*planpb.Aggregate) bool {
	for _, spec := range specs {
		if spec == nil {
			continue
		}
		if physicalFactories[spec.Op].retain != nil {
			return true
		}
	}
	return false
}
