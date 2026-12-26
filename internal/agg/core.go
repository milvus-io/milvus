package agg

import (
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Core is immutable. All mutable state belongs to an individual reduction
// buffer or Search level invocation.
type Core struct {
	plans       []aggregateStatePlan
	width       int
	merges      []compiledMerge
	outputs     []aggregateOutputBinding
	inputs      []int64
	needsValues []bool
	dependent   bool
}

type executor struct {
	core   *Core
	states []columnState
	seen   []int
	epoch  int
}

// A state owns all groups of one physical operator. Its internal encoding
// need not match its partial column.
type columnState interface {
	// Grow to n groups. A capacity hint never changes the number of live groups.
	grow(n, capacity int)
	update(BatchView) error
	partial() (*schemapb.FieldData, error)
}

func NewCore(operators []LogicalAggregate) (*Core, error) {
	p, err := CompileAggregationPlan(operators)
	if err != nil {
		return nil, err
	}
	c := p.executor
	// Only Search consumes raw columns. Combine validity-only and value
	// requirements for all operators reading the same input field.
	positions := make(map[int64]uint32, len(p.Physical))
	refs := make([]uint32, len(p.Physical))
	for i, spec := range p.Physical {
		index, ok := positions[spec.FieldId]
		if !ok {
			index = uint32(len(c.inputs))
			positions[spec.FieldId] = index
			c.inputs = append(c.inputs, spec.FieldId)
			c.needsValues = append(c.needsValues, false)
		}
		refs[i] = index
		c.plans[i].input = refs[i : i+1 : i+1]
		if !c.plans[i].operator.validityOnly {
			c.needsValues[index] = true
		}
	}
	return c, nil
}

func (c *Core) executor(types []schemapb.DataType, raw bool) (*executor, error) {
	if len(types) != c.width {
		return nil, merr.WrapErrServiceInternalMsg("aggregate state width mismatch")
	}
	e := &executor{core: c, states: make([]columnState, c.width)}
	for i, p := range c.plans {
		s, err := p.operator.newState(types[i], raw)
		if err != nil {
			return nil, err
		}
		e.states[i] = s
	}
	return e, nil
}

func (e *executor) grow(n, capacity int) {
	for _, s := range e.states {
		s.grow(n, capacity)
	}
}

// Aggregate evaluates one selection of raw rows. Repeated group IDs are
// expected on this path. The caller owns grouping and output ordering.
func (c *Core) Aggregate(input BatchView, rows, groups []int, n int) ([]*schemapb.FieldData, error) {
	if len(c.plans) == 0 {
		return nil, nil
	}
	if (input.owner != nil && input.owner != c) || n < 0 || len(rows) != len(groups) || len(input.columns) != len(c.inputs) {
		return nil, merr.WrapErrServiceInternalMsg("invalid aggregate input")
	}
	maxRow := -1
	for i, g := range groups {
		if uint(g) >= uint(n) || rows[i] < 0 {
			return nil, merr.WrapErrServiceInternalMsg("invalid aggregate selection")
		}
		maxRow = max(maxRow, rows[i])
	}
	for _, col := range input.columns {
		if valid := typeutil.GetFieldDataValidData(col); len(valid) > 0 && maxRow >= len(valid) {
			return nil, merr.WrapErrDataIntegrityMsg("aggregate row exceeds validity mask")
		}
	}
	types := make([]schemapb.DataType, c.width)
	for i, p := range c.plans {
		t, err := p.operator.resultType(input.columns[p.input[0]].GetType())
		if err != nil {
			return nil, err
		}
		types[i] = t
	}
	e, err := c.executor(types, true)
	if err != nil {
		return nil, err
	}
	e.grow(n, n)
	input.rows, input.groups = rows, groups
	if err = e.update(input); err != nil {
		return nil, err
	}
	cols, err := e.writePartial(nil)
	if err != nil {
		return nil, err
	}
	return c.finalize(cols)
}

func (e *executor) update(input BatchView) error {
	for i, p := range e.core.plans {
		if err := e.states[i].update(input.project(p.input)); err != nil {
			return merr.Wrapf(err, "update aggregate %d", i)
		}
	}
	return nil
}

func (e *executor) merge(input BatchView, n, capacity int) error {
	if len(input.columns) != e.core.width || input.refs != nil || len(input.rows) != len(input.groups) {
		return merr.WrapErrServiceInternalMsg("invalid aggregate merge input")
	}
	e.grow(n, capacity)
	if !e.core.dependent {
		return e.apply(input)
	}
	// A later contribution to a group must see all earlier writes, including
	// those scheduled after a joint reader. Split only at repeated IDs.
	e.seen = growSlice(e.seen, n, capacity)
	e.epoch++
	start := 0
	for i, g := range input.groups {
		if e.seen[g] == e.epoch {
			part := input
			part.rows, part.groups = input.rows[start:i], input.groups[start:i]
			if err := e.apply(part); err != nil {
				return err
			}
			start = i
			e.epoch++
		}
		e.seen[g] = e.epoch
	}
	input.rows, input.groups = input.rows[start:], input.groups[start:]
	return e.apply(input)
}

func (e *executor) apply(input BatchView) error {
	for i := range e.core.merges {
		rule := &e.core.merges[i]
		if err := rule.apply(stateWriter{e.states, rule}, input.project(rule.read)); err != nil {
			return merr.Wrapf(err, "merge aggregate rule %d", i)
		}
	}
	return nil
}

func (e *executor) writePartial(retain map[int]retainedColumn) ([]*schemapb.FieldData, error) {
	cols := make([]*schemapb.FieldData, 0, len(e.states))
	for i, s := range e.states {
		if f := e.core.plans[i].operator.retain; retain != nil && f != nil {
			retain[i] = f(s)
			continue
		}
		col, err := s.partial()
		if err != nil {
			return nil, merr.Wrapf(err, "encode aggregate %d", i)
		}
		cols = append(cols, col)
	}
	return cols, nil
}

func (c *Core) finalize(cols []*schemapb.FieldData) ([]*schemapb.FieldData, error) {
	if len(cols) != c.width {
		return nil, merr.WrapErrServiceInternalMsg("invalid aggregate finalization width")
	}
	v := BatchView{columns: cols}
	out := make([]*schemapb.FieldData, len(c.outputs))
	for i, b := range c.outputs {
		col, err := b.operator.Finalize(v.project(b.columns))
		if err != nil {
			return nil, merr.Wrapf(err, "finalize aggregate %d", i)
		}
		out[i] = col
	}
	return out, nil
}

func growSlice[T any](s []T, n, capacity int) []T {
	if n <= len(s) {
		return s
	}
	// Grow reserves additional slots. Only the observed groups become live.
	s = slices.Grow(s, max(n, capacity)-len(s))
	clear(s[len(s):n])
	return s[:n]
}
