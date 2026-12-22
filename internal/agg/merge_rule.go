package agg

import (
	"slices"

	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Only declared outputs are writable. Inputs borrow the previous group values
// and the incoming partial row, in the same argument order.
type stateWriter struct {
	states []columnState
	rule   *compiledMerge
}

func (w stateWriter) at(i int) columnState       { return w.states[w.rule.write[i]] }
func (w stateWriter) previous(i int) columnState { return w.states[w.rule.read[i]] }

type mergeFunction func(stateWriter, BatchView) error

type compiledMerge struct {
	read, write []uint32
	apply       mergeFunction
}

// A signature describes the physical arguments and which argument positions
// may be written. Both single-column and joint rules use the same binder.
type mergeSignature struct {
	inputs  []planpb.AggregateOp
	outputs []int
	apply   mergeFunction
}

func unarySignature(op planpb.AggregateOp, merge mergeFunction) mergeSignature {
	return mergeSignature{[]planpb.AggregateOp{op}, []int{0}, merge}
}

func (s mergeSignature) matches(cols []*planpb.Aggregate, rule *planpb.AggregateMergeRule) bool {
	if len(rule.ReadRefs) != len(s.inputs) || len(rule.WriteRefs) != len(s.outputs) {
		return false
	}
	// All current aggregates consume one field. A joint rule must use the
	// corresponding partials of that field, even in a reordered plan.
	for i, ref := range rule.ReadRefs {
		if cols[ref].Op != s.inputs[i] || cols[ref].FieldId != cols[rule.ReadRefs[0]].FieldId {
			return false
		}
	}
	for i, pos := range s.outputs {
		if rule.WriteRefs[i] != rule.ReadRefs[pos] {
			return false
		}
	}
	return true
}

func bindMergeRule(cols []*planpb.Aggregate, rule *planpb.AggregateMergeRule) (mergeFunction, error) {
	for _, signature := range mergeFunctions[rule.Function] {
		if signature.matches(cols, rule) {
			return signature.apply, nil
		}
	}
	return nil, merr.WrapErrServiceInternalMsg("invalid aggregate merge signature for %v", rule.Function)
}

func indexMergeWriters(width int, rules []*planpb.AggregateMergeRule) ([]int, error) {
	writers := make([]int, width)
	for i, rule := range rules {
		if rule == nil || len(rule.WriteRefs) == 0 {
			return nil, merr.WrapErrServiceInternalMsg("empty aggregate merge rule")
		}
		for _, ref := range rule.ReadRefs {
			if int(ref) >= width {
				return nil, merr.WrapErrServiceInternalMsg("invalid aggregate read reference %d", ref)
			}
		}
		for _, ref := range rule.WriteRefs {
			if int(ref) >= width || writers[ref] != 0 {
				return nil, merr.WrapErrServiceInternalMsg("invalid or duplicate aggregate writer for %d", ref)
			}
			writers[ref] = i + 1
		}
	}
	if slices.Contains(writers, 0) {
		return nil, merr.WrapErrServiceInternalMsg("missing aggregate writer")
	}
	return writers, nil
}

// Schedule readers before any other rule that overwrites their inputs. This
// permits in-place execution without a per-row snapshot.
func compileMerges(cols []*planpb.Aggregate, rules []*planpb.AggregateMergeRule) ([]compiledMerge, error) {
	writers, err := indexMergeWriters(len(cols), rules)
	if err != nil {
		return nil, err
	}
	merges := make([]compiledMerge, len(rules))
	for i, rule := range rules {
		fn, err := bindMergeRule(cols, rule)
		if err != nil {
			return nil, err
		}
		merges[i] = compiledMerge{read: slices.Clone(rule.ReadRefs), write: slices.Clone(rule.WriteRefs), apply: fn}
	}
	pending := make([]int, len(merges))
	for i, m := range merges {
		for _, ref := range m.read {
			if writer := writers[ref] - 1; writer != i {
				pending[writer]++
			}
		}
	}
	var ready []int
	for i, n := range pending {
		if n == 0 {
			ready = append(ready, i)
		}
	}
	ordered := make([]compiledMerge, 0, len(merges))
	for len(ready) > 0 {
		i := ready[0]
		ready = ready[1:]
		m := merges[i]
		ordered = append(ordered, m)
		for _, ref := range m.read {
			if w := writers[ref] - 1; w != i {
				pending[w]--
				if pending[w] == 0 {
					ready = append(ready, w)
				}
			}
		}
	}
	if len(ordered) != len(merges) {
		return nil, merr.WrapErrServiceInternalMsg("cyclic aggregate merge dependencies")
	}
	return ordered, nil
}

func bindPhysicalAggregates(cols []*planpb.Aggregate) (*Core, error) {
	core := &Core{width: len(cols)}
	var rules []*planpb.AggregateMergeRule
	for i, col := range cols {
		if col == nil {
			return nil, merr.WrapErrServiceInternalMsg("nil aggregate in partial plan")
		}
		if rule := col.MergeRule; rule != nil {
			if len(rule.WriteRefs) == 0 || int(rule.WriteRefs[0]) != i {
				return nil, merr.WrapErrServiceInternalMsg("misplaced aggregate merge rule at %d", i)
			}
			rules = append(rules, rule)
		}
		op, err := physicalFromPB(col)
		if err != nil {
			return nil, err
		}
		core.plans = append(core.plans, aggregateStatePlan{operator: op, start: i, end: i + 1})
	}
	var err error
	if len(rules) == 0 && len(cols) > 0 {
		rules, err = legacyMergeRules(cols)
		if err != nil {
			return nil, err
		}
	}
	core.merges, err = compileMerges(cols, rules)
	if err != nil {
		return nil, err
	}
	for _, rule := range core.merges {
		for _, ref := range rule.read {
			if !slices.Contains(rule.write, ref) {
				core.dependent = true
				break
			}
		}
	}
	return core, nil
}

// Only plans from pre-rule proxies use positional decoding. Never try to
// repair an incomplete explicit plan by inferring any missing writers.
func legacyMergeRules(cols []*planpb.Aggregate) ([]*planpb.AggregateMergeRule, error) {
	var rules []*planpb.AggregateMergeRule
	for i := 0; i < len(cols); i++ {
		ref := uint32(i)
		var fn planpb.AggregateMergeRule_Function
		switch cols[i].Op {
		case planpb.AggregateOp_sum, planpb.AggregateOp_count:
			fn = planpb.AggregateMergeRule_ADD
		case planpb.AggregateOp_min:
			fn = planpb.AggregateMergeRule_MINIMUM
		case planpb.AggregateOp_max:
			fn = planpb.AggregateMergeRule_MAXIMUM
		case planpb.AggregateOp_percentile:
			fn = planpb.AggregateMergeRule_PERCENTILE
		case planpb.AggregateOp_mean:
			if i+2 >= len(cols) || cols[i+1].Op != planpb.AggregateOp_count || cols[i+2].Op != planpb.AggregateOp_m2 ||
				cols[i+1].FieldId != cols[i].FieldId || cols[i+2].FieldId != cols[i].FieldId {
				return nil, merr.WrapErrServiceInternalMsg("aggregate is not part of a mean, count, m2 variance state")
			}
			rules = append(rules, varianceMergeRules(ref)...)
			i += 2
			continue
		case planpb.AggregateOp_m2:
			return nil, merr.WrapErrServiceInternalMsg("m2 requires a complete mean, count, m2 variance state")
		default:
			return nil, merr.WrapErrServiceInternalMsg("invalid physical aggregation operator %d", cols[i].Op)
		}
		rules = append(rules, independentMerge(fn, ref))
	}
	return rules, nil
}
