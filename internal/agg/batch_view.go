package agg

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// BatchView borrows columns and selection vectors for the duration of a call.
// refs are compiled physical positions. rows map batch positions to input
// rows, while compact maps nullable raw rows to packed value positions.
type BatchView struct {
	owner        *Core
	columns      []*schemapb.FieldData
	refs         []uint32
	rows, groups []int
	compact      [][]int
}

func (v BatchView) project(refs []uint32) BatchView  { v.refs = refs; return v }
func (v BatchView) column(i int) *schemapb.FieldData { return v.columns[v.refs[i]] }
func (v BatchView) row(i int) int {
	if v.rows != nil {
		return v.rows[i]
	}
	return i
}

func (v BatchView) indices() []int {
	if v.compact == nil {
		return nil
	}
	return v.compact[v.refs[0]]
}

func validAt(valid []bool, i int) bool { return len(valid) == 0 || valid[i] }

// BindInputs is called once for all queries at a Search level. A validity-only
// argument (including COUNT(*)) does not require access to the payload.
func (c *Core) BindInputs(resolve func(int64) (*schemapb.FieldData, error)) (BatchView, error) {
	v := BatchView{owner: c, columns: make([]*schemapb.FieldData, len(c.inputs)), compact: make([][]int, len(c.inputs))}
	for i, id := range c.inputs {
		col, err := resolve(id)
		if err != nil {
			return BatchView{}, err
		}
		if col == nil {
			return BatchView{}, merr.WrapErrServiceInternalMsg("nil aggregate input %d", id)
		}
		v.columns[i] = col
		if c.needsValues[i] {
			if _, err := fieldDataRowCount(col); err != nil {
				return BatchView{}, err
			}
			v.compact[i] = typeutil.CompactScalarDataIndices(col)
		}
	}
	return v, nil
}

// Finalizers borrow one complete, unselected cell per group. Leave empty
// cells invalid for nullable aggregates and stop on the first failed group.
func visitArray[T any](v BatchView, values func(*schemapb.ScalarField) []T, apply func(int, []T) error) error {
	for g, cell := range v.column(0).GetScalars().GetArrayData().GetData() {
		xs := values(cell)
		if len(xs) == 0 {
			continue
		}
		if err := apply(g, xs); err != nil {
			return err
		}
	}
	return nil
}
