// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// IDs and names are independent sets (e.g. dynamic keys can share an ID).
func columnRefs(ids []int64, names []string) []ColRef {
	var cols []ColRef
	for _, id := range ids {
		cols = append(cols, ColRef{FieldID: id, Virtual: id < 0})
	}
	for _, name := range names {
		cols = append(cols, ColRef{Name: name})
	}
	return cols
}

func (LogicalLookup) RequiredInputs() [][]ColRef { return nil }
func (n LogicalEmbed) RequiredInputs() [][]ColRef {
	if n.Input == 0 {
		return nil
	}
	return [][]ColRef{columnRefs(n.QueryFieldIDs, nil)}
}
func (n LogicalVectorScan) RequiredInputs() [][]ColRef { return make([][]ColRef, len(n.Inputs())) }
func (n LogicalScalarScan) RequiredInputs() [][]ColRef { return make([][]ColRef, len(n.Inputs())) }
func (LogicalCollapse) RequiredInputs() [][]ColRef     { return [][]ColRef{nil} }
func (n LogicalRerank) RequiredInputs() [][]ColRef {
	inputs := n.Inputs()
	cols := make([][]ColRef, len(inputs))
	i := 0
	if n.FetchInput != 0 {
		i = slices.Index(inputs, n.FetchInput)
	}
	cols[i] = columnRefs(n.InputFieldIDs, nil)
	return cols
}

func (n LogicalSearchAgg) RequiredInputs() [][]ColRef {
	var ids []int64
	if n.AggCtx != nil {
		ids = n.AggCtx.AllGroupByFieldIDs()
	}
	return [][]ColRef{columnRefs(ids, nil)}
}

func (n LogicalGroupAgg) RequiredInputs() [][]ColRef {
	ids := slices.Clone(n.Spec.GroupByFieldIDs)
	for _, a := range n.Spec.Aggregates {
		if id := a.GetFieldId(); id > 0 && !slices.Contains(ids, id) {
			ids = append(ids, id)
		}
	}
	return [][]ColRef{columnRefs(ids, nil)}
}

func (n LogicalSort) RequiredInputs() [][]ColRef {
	cols := columnRefs(n.RequiredFieldIDs, n.RequiredFields)
	for _, f := range n.SearchOrder.Fields {
		name := f.FieldName
		if f.OutputFieldName != "" {
			name = f.OutputFieldName
		}
		cols = append(cols, ColRef{FieldID: f.FieldID, Name: name})
	}
	for _, f := range n.QueryOrder.Fields {
		cols = append(cols, ColRef{FieldID: f.FieldID, Name: f.FieldName, DataType: f.DataType, Virtual: f.FieldID < 0})
	}
	return [][]ColRef{cols}
}
func (LogicalSlice) RequiredInputs() [][]ColRef { return [][]ColRef{nil} }
func (n LogicalPostProcess) RequiredInputs() [][]ColRef {
	var names []string
	if n.Plan != nil && n.Plan.Repr != nil {
		names = n.Plan.Repr.Info.RequiredInputs
	}
	return [][]ColRef{columnRefs(nil, names)}
}

func (n LogicalFetchFields) RequiredInputs() [][]ColRef {
	cols := make([][]ColRef, len(n.Inputs()))
	if n.SourceScan != 0 {
		cols[len(cols)-1] = columnRefs(n.FieldIDs, n.Fields)
	}
	return cols
}

func (n LogicalHighlight) RequiredInputs() [][]ColRef {
	cols := columnRefs(n.RequiredFieldIDs, n.RequiredFields)
	for _, task := range n.Spec.Tasks {
		cols = append(cols, ColRef{FieldID: task.GetFieldId(), Name: task.GetFieldName()})
		if task.AnalyzerNameFieldID > 0 {
			cols = append(cols, ColRef{FieldID: task.AnalyzerNameFieldID})
		}
	}
	return [][]ColRef{cols}
}

func (n LogicalProject) RequiredInputs() [][]ColRef {
	if !n.IsSearch {
		return [][]ColRef{columnRefs(n.OutputFieldIDs, nil)}
	}
	if n.KeepCols != nil {
		return [][]ColRef{slices.Clone(n.KeepCols)}
	}
	names := n.TranslatedOutputFields
	if names == nil {
		names = n.SearchProject.TranslatedOutputFields
	}
	if names == nil {
		names = n.UserOutputFields
	}
	return [][]ColRef{columnRefs(n.RequiredFieldIDs, names)}
}

// A catalog normalizes name- and ID-based demands to the same physical column.
// A dynamic key retains its requested name for the retained query.
type catalog struct {
	byID             map[int64]*schemapb.FieldSchema
	byName           map[string]*schemapb.FieldSchema
	primary, dynamic *schemapb.FieldSchema
}

func newCatalog(schema *schemapb.CollectionSchema) catalog {
	c := catalog{byID: make(map[int64]*schemapb.FieldSchema), byName: make(map[string]*schemapb.FieldSchema)}
	for _, f := range typeutil.GetAllFieldSchemas(schema) {
		c.byID[f.GetFieldID()], c.byName[f.GetName()] = f, f
		if f.GetIsPrimaryKey() {
			c.primary = f
		}
		if f.GetIsDynamic() {
			c.dynamic = f
		}
	}
	return c
}

// Several requested dynamic keys share the same physical JSON column.
func (c catalog) physicalName(col ColRef) string {
	if c.dynamic != nil && c.dynamic.GetFieldID() == col.FieldID {
		return c.dynamic.GetName()
	}
	return col.Name
}

func (c catalog) resolve(cols []ColRef) []ColRef {
	var result []ColRef
	seen := make(map[ColRef]bool, len(cols))
	for _, col := range cols {
		// A name-only reference has the same zero value as the system
		// RowID. Resolve its name before considering any field ID.
		f := c.byName[col.Name]
		if col.FieldID != 0 || col.Name == "" {
			f = c.byID[col.FieldID]
		}
		if f == nil && col.Name != "" && !col.Virtual {
			f = c.dynamic
		}
		if f != nil {
			col.FieldID, col.DataType = f.GetFieldID(), f.GetDataType()
			if col.Name == "" || !f.GetIsDynamic() {
				col.Name = f.GetName()
			}
		}
		if !seen[col] {
			result = append(result, col)
			seen[col] = true
		}
	}
	return result
}

// Schemas are derived once before publication. Unary nodes inherit the
// preceding layout unless they change the set of visible columns.
func (g *LogicalGraph) inferSchemas() {
	schemas := make(map[LogicalID]LogicalSchema, len(g.Nodes))
	for _, node := range g.Nodes {
		var s LogicalSchema
		if inputs := node.Inputs(); len(inputs) > 0 {
			s = schemas[inputs[0]]
		}
		switch n := node.(type) {
		case *LogicalLookup:
			s = LogicalSchema{Cols: columnRefs(nil, n.OutputFields), HasPK: n.PrimaryField != nil}
		case *LogicalEmbed:
			s = LogicalSchema{Cols: columnRefs(n.QueryFieldIDs, nil)}
		case *LogicalVectorScan:
			s = LogicalSchema{HasPK: true, HasScore: true, HasElementIdx: frame.InferElementLevelHybrid(n.SubSearches), Cols: n.ScanOutputCols}
		case *LogicalScalarScan:
			s = LogicalSchema{HasPK: true, Cols: newCatalog(n.Schema).resolve(columnRefs(n.OutputFieldIDs, nil))}
			if n.CalcDistanceOutputName != "" {
				s.Cols = append(s.Cols, ColRef{FieldID: common.CalcDistanceFieldID, Name: n.CalcDistanceOutputName, DataType: schemapb.DataType_Float, Virtual: true})
			}
		case *LogicalCollapse:
			s.HasElementIdx = frame.InferElementLevelHybrid(n.SubSearches)
		case *LogicalRerank:
			s.HasElementIdx = n.ElementLevel
			if n.FetchInput != 0 {
				s.Cols = schemas[n.FetchInput].Cols
			}
		case *LogicalFetchFields:
			s.Cols = newCatalog(n.Organize.Schema).resolve(columnRefs(n.FieldIDs, n.Fields))
		case *LogicalGroupAgg:
			s = LogicalSchema{Cols: newCatalog(n.Spec.Schema).resolve(columnRefs(n.Spec.GroupByFieldIDs, nil))}
			for _, a := range n.Spec.Aggregates {
				s.Cols = append(s.Cols, ColRef{FieldID: a.GetFieldId(), Name: a.GetOp().String(), Virtual: true})
			}
		case *LogicalPostProcess:
			if n.Plan != nil {
				s.Cols = columnRefs(nil, n.Plan.OutputColumns)
			}
		case *LogicalProject:
			if n.IsSearch || len(n.OutputFieldIDs) > 0 {
				s.Cols = newCatalog(n.Schema).resolve(n.RequiredInputs()[0])
			}
		}
		node.setSchema(s)
		schemas[node.ID()] = s
	}
}
