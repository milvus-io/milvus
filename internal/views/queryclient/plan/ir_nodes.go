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

	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
)

func copyValue[T any](p *T) *T {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneSlices[T any](src [][]T) [][]T {
	out := slices.Clone(src)
	for i, values := range src {
		out[i] = slices.Clone(values)
	}
	return out
}

func cloneOrderFields(src []*orderby.OrderByField) []*orderby.OrderByField {
	out := slices.Clone(src)
	for i, field := range src {
		out[i] = copyValue(field)
	}
	return out
}

func optionalInputs(ids []LogicalID, more ...LogicalID) []LogicalID {
	for _, id := range more {
		if id != 0 && !slices.Contains(ids, id) {
			ids = append(ids, id)
		}
	}
	return ids
}

func (LogicalLookup) Kind() LogicalKind     { return "Lookup" }
func (n LogicalLookup) Inputs() []LogicalID { return nil }
func (n LogicalLookup) WithID(id LogicalID) LogicalNode {
	n.id = id
	n.Predicates = slices.Clone(n.Predicates)
	n.OutputFields = slices.Clone(n.OutputFields)
	n.CalcDistance = copyValue(n.CalcDistance)
	return &n
}

func (LogicalEmbed) Kind() LogicalKind     { return "Embed" }
func (n LogicalEmbed) Inputs() []LogicalID { return optionalInputs(nil, n.Input) }
func (n LogicalEmbed) WithID(id LogicalID) LogicalNode {
	n.id = id
	n.QueryFieldIDs = slices.Clone(n.QueryFieldIDs)
	return &n
}

func (LogicalVectorScan) Kind() LogicalKind     { return "VectorScan" }
func (n LogicalVectorScan) Inputs() []LogicalID { return optionalInputs(nil, n.Input) }
func (n LogicalVectorScan) WithID(id LogicalID) LogicalNode {
	n.id = id
	n.Predicates = slices.Clone(n.Predicates)
	n.GroupByFieldIDs = slices.Clone(n.GroupByFieldIDs)
	n.Scores = slices.Clone(n.Scores)
	n.SubSearches = slices.Clone(n.SubSearches)
	n.QueryInfos = slices.Clone(n.QueryInfos)
	n.PartitionIDs = slices.Clone(n.PartitionIDs)
	n.SubPartitionIDs = cloneSlices(n.SubPartitionIDs)
	n.ScanOutputCols = slices.Clone(n.ScanOutputCols)
	n.Fallback = copyValue(n.Fallback)
	n.Recall = copyValue(n.Recall)
	return &n
}

func (LogicalScalarScan) Kind() LogicalKind     { return "ScalarScan" }
func (n LogicalScalarScan) Inputs() []LogicalID { return optionalInputs(nil, n.Input) }
func (n LogicalScalarScan) WithID(id LogicalID) LogicalNode {
	n.id = id
	n.Predicates = slices.Clone(n.Predicates)
	n.PartitionIDs = slices.Clone(n.PartitionIDs)
	n.GroupByFieldIDs = slices.Clone(n.GroupByFieldIDs)
	n.Aggregates = slices.Clone(n.Aggregates)
	n.OrderByFields = cloneOrderFields(n.OrderByFields)
	n.OutputFieldIDs = slices.Clone(n.OutputFieldIDs)
	return &n
}

func (LogicalCollapse) Kind() LogicalKind     { return "Collapse" }
func (n LogicalCollapse) Inputs() []LogicalID { return []LogicalID{n.Input} }
func (n LogicalCollapse) WithID(id LogicalID) LogicalNode {
	n.id = id
	n.SubSearches = slices.Clone(n.SubSearches)
	return &n
}

func (LogicalRerank) Kind() LogicalKind { return "Rerank" }
func (n LogicalRerank) Inputs() []LogicalID {
	return optionalInputs([]LogicalID{n.Input}, n.ScanInput, n.FetchInput)
}

func (n LogicalRerank) WithID(id LogicalID) LogicalNode {
	n.id = id
	n.InputFieldIDs = slices.Clone(n.InputFieldIDs)
	n.Spec.LegacyParams = slices.Clone(n.Spec.LegacyParams)
	return &n
}

func (LogicalSearchAgg) Kind() LogicalKind     { return "SearchAgg" }
func (n LogicalSearchAgg) Inputs() []LogicalID { return []LogicalID{n.Input} }
func (n LogicalSearchAgg) WithID(id LogicalID) LogicalNode {
	n.id = id
	return &n
}

func (LogicalGroupAgg) Kind() LogicalKind     { return "GroupAgg" }
func (n LogicalGroupAgg) Inputs() []LogicalID { return []LogicalID{n.Input} }
func (n LogicalGroupAgg) WithID(id LogicalID) LogicalNode {
	n.id = id
	n.Spec.GroupByFieldIDs = slices.Clone(n.Spec.GroupByFieldIDs)
	n.Spec.Aggregates = slices.Clone(n.Spec.Aggregates)
	n.Order.Fields = cloneOrderFields(n.Order.Fields)
	n.Order.Positions = slices.Clone(n.Order.Positions)
	return &n
}

func (LogicalSort) Kind() LogicalKind     { return "Sort" }
func (n LogicalSort) Inputs() []LogicalID { return []LogicalID{n.Input} }
func (n LogicalSort) WithID(id LogicalID) LogicalNode {
	n.id = id
	n.SearchOrder.Fields = slices.Clone(n.SearchOrder.Fields)
	n.RequiredFieldIDs = slices.Clone(n.RequiredFieldIDs)
	n.RequiredFields = slices.Clone(n.RequiredFields)
	n.QueryOrder.Fields = cloneOrderFields(n.QueryOrder.Fields)
	n.QueryOrder.Positions = slices.Clone(n.QueryOrder.Positions)
	return &n
}

func (LogicalSlice) Kind() LogicalKind     { return "Slice" }
func (n LogicalSlice) Inputs() []LogicalID { return []LogicalID{n.Input} }
func (n LogicalSlice) WithID(id LogicalID) LogicalNode {
	n.id = id
	return &n
}

func (LogicalPostProcess) Kind() LogicalKind     { return "PostProcess" }
func (n LogicalPostProcess) Inputs() []LogicalID { return []LogicalID{n.Input} }
func (n LogicalPostProcess) WithID(id LogicalID) LogicalNode {
	n.id = id

	// The executable Arrow operators are rebuilt from Repr at lowering time.
	if n.Plan != nil {
		n.Plan = copyValue(n.Plan)
		n.Plan.Chain = nil
		n.Plan.OutputColumns = slices.Clone(n.Plan.OutputColumns)
		n.Plan.Projection.DynamicFields = slices.Clone(n.Plan.Projection.DynamicFields)
	}
	return &n
}

func (LogicalFetchFields) Kind() LogicalKind { return "FetchFields" }
func (n LogicalFetchFields) Inputs() []LogicalID {
	return optionalInputs([]LogicalID{n.Input}, n.SourceScan)
}

func (n LogicalFetchFields) WithID(id LogicalID) LogicalNode {
	n.id = id
	n.Fields = slices.Clone(n.Fields)
	n.FieldIDs = slices.Clone(n.FieldIDs)
	return &n
}

func (LogicalHighlight) Kind() LogicalKind     { return "Highlight" }
func (n LogicalHighlight) Inputs() []LogicalID { return []LogicalID{n.Input} }
func (n LogicalHighlight) WithID(id LogicalID) LogicalNode {
	n.id = id
	n.Spec.Tasks = slices.Clone(n.Spec.Tasks)
	for i := range n.Spec.Tasks {
		task := &n.Spec.Tasks[i]
		task.PreTags = cloneSlices(task.PreTags)
		task.PostTags = cloneSlices(task.PostTags)
	}
	n.RequiredFieldIDs = slices.Clone(n.RequiredFieldIDs)
	n.RequiredFields = slices.Clone(n.RequiredFields)
	return &n
}

func (LogicalProject) Kind() LogicalKind     { return "Project" }
func (n LogicalProject) Inputs() []LogicalID { return []LogicalID{n.Input} }
func (n LogicalProject) WithID(id LogicalID) LogicalNode {
	n.id = id
	n.SearchProject.TranslatedOutputFields = slices.Clone(n.SearchProject.TranslatedOutputFields)
	n.UserOutputFields = slices.Clone(n.UserOutputFields)
	n.TranslatedOutputFields = slices.Clone(n.TranslatedOutputFields)
	n.RequiredFieldIDs = slices.Clone(n.RequiredFieldIDs)
	n.KeepCols = slices.Clone(n.KeepCols)
	n.PruneCols = slices.Clone(n.PruneCols)
	n.OutputFieldIDs = slices.Clone(n.OutputFieldIDs)
	n.SearchWire.TimeFields = slices.Clone(n.SearchWire.TimeFields)
	n.SearchWire.Output.UserOutputFields = slices.Clone(n.SearchWire.Output.UserOutputFields)
	n.SearchWire.QueryInfos = slices.Clone(n.SearchWire.QueryInfos)
	n.QueryWire.TimeFields = slices.Clone(n.QueryWire.TimeFields)
	n.QueryWire.OutputFieldIDs = slices.Clone(n.QueryWire.OutputFieldIDs)
	n.QueryWire.OutputFields = slices.Clone(n.QueryWire.OutputFields)
	if n.SearchProject.Output != nil {
		n.SearchProject.Output = copyValue(n.SearchProject.Output)
		n.SearchProject.Output.UserOutputFields = slices.Clone(n.SearchProject.Output.UserOutputFields)
	}
	return &n
}
