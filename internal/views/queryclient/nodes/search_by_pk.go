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

package nodes

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// PackPlaceholderNode consumes the result of an already validated PK lookup.
// The normal branch needs both the search edge and the mask edge to expansion.
type PackPlaceholderNode struct {
	ID            dag.NodeID
	Input         dag.Ref[*frame.QueryResponse]
	IDs           *schemapb.IDs
	PrimaryField  *schemapb.FieldSchema
	FieldToFetch  string
	BM25          bool
	EmptyTarget   dag.NodeID
	NormalTargets []dag.NodeID
}

func (n PackPlaceholderNode) Spec() dag.NodeSpec {
	spec := dag.NodeSpec{ID: n.ID, Kind: frame.KindShape}.WithDeps(n.Input)
	if n.EmptyTarget != "" || len(n.NormalTargets) != 0 {
		spec.JumpTargets = append([]dag.NodeID{n.EmptyTarget}, n.NormalTargets...)
	}
	return spec
}

func (n PackPlaceholderNode) Run(_ context.Context, _ *dag.ExecContext, in dag.Inputs) (dag.Result[*frame.PackedPlaceholder], error) {
	query, err := dag.MustRead(in, n.Input)
	if err != nil {
		return dag.Result[*frame.PackedPlaceholder]{}, err
	}
	packed, err := n.Pack(query.Result, query.Binding)
	if err != nil {
		return dag.Result[*frame.PackedPlaceholder]{}, err
	}
	if n.EmptyTarget == "" {
		return dag.Continue(packed), nil
	}
	if packed.AllNull() {
		return dag.Jump(packed, n.EmptyTarget), nil
	}
	return dag.Jump(packed, n.NormalTargets...), nil
}

// Pack restores request order before compacting. Query returns rows in PK
// order, while search associates results with inputs by their NQ position.
func (n PackPlaceholderNode) Pack(query *milvuspb.QueryResults, binding *frame.ReadBinding) (*frame.PackedPlaceholder, error) {
	if err := merr.Error(query.GetStatus()); err != nil {
		return nil, err
	}
	var pk *schemapb.FieldData
	for _, field := range query.GetFieldsData() {
		if field.GetFieldName() == n.PrimaryField.GetName() {
			pk = field
			break
		}
	}
	if pk == nil {
		return nil, merr.WrapErrFieldNotFound(n.PrimaryField.GetName(), "primary key field not found in query result")
	}

	count := typeutil.GetPKSize(pk)
	offsets := make(map[any]int, count)
	value := typeutil.GetDataIterator(pk)
	for i := 0; i < count; i++ {
		offsets[value(i)] = i
	}
	nq := typeutil.GetSizeOfIDs(n.IDs)
	if count != nq {
		var missing []any
		for i := 0; i < nq; i++ {
			id := typeutil.GetPK(n.IDs, int64(i))
			if _, ok := offsets[id]; !ok {
				missing = append(missing, id)
			}
		}
		return nil, merr.WrapErrParameterInvalidMsg("some of the provided primary key IDs do not exist: missing IDs = %v", missing)
	}

	field := placeholderField(query.GetFieldsData(), n.FieldToFetch)
	if field == nil {
		return nil, merr.WrapErrFieldNotFound(n.FieldToFetch, "field not found in query result")
	}
	ordered, err := PickFieldData(n.IDs, offsets, []*schemapb.FieldData{field}, binding.ReadSchema, binding.CollectionID)
	if err != nil {
		return nil, err
	}
	field = ordered[0]
	valid := typeutil.GetFieldDataValidData(field)
	if n.BM25 && len(valid) > 0 {
		// Unlike vectors, nullable text keeps one slot per row. Compact the
		// private gathered column, keeping even an empty string if it is valid.
		texts := field.GetScalars().GetStringData()
		compact := texts.Data[:0]
		for i, text := range texts.Data {
			if valid[i] {
				compact = append(compact, text)
			}
		}
		texts.Data = compact
	}
	group, size, err := funcutil.FieldDataToPlaceholderGroupBytesWithCount(field)
	if err != nil {
		return nil, err
	}
	return &frame.PackedPlaceholder{
		Source:           frame.PlaceholderFromPK,
		CollectionID:     binding.CollectionID,
		SchemaVersion:    binding.ReadSchema.GetVersion(),
		PKType:           n.PrimaryField.GetDataType(),
		OrigNQ:           int64(nq),
		ValidNQ:          int64(size),
		ValidData:        valid,
		PlaceholderGroup: group,
		Nq:               int64(size),
	}, nil
}

// Query may have already reconstructed parent[child] into an ArrayOfStruct
// with short child names. Select the specific column before gathering rows.
func placeholderField(fields []*schemapb.FieldData, name string) *schemapb.FieldData {
	for _, field := range fields {
		if field.GetFieldName() == name {
			return field
		}
		for _, child := range field.GetStructArrays().GetFields() {
			if typeutil.ConcatStructFieldName(field.GetFieldName(), child.GetFieldName()) == name {
				return child
			}
		}
	}
	return nil
}

// EmptySearchResponseFunc builds one empty block per original query when
// every source vector is null.
func EmptySearchResponseFunc(packed *frame.PackedPlaceholder) (*milvuspb.SearchResults, error) {
	data := &schemapb.SearchResultData{
		NumQueries: packed.OrigNQ,
		Topks:      make([]int64, packed.OrigNQ),
		Ids:        &schemapb.IDs{},
	}
	if err := setupIdListForSearchResult(data, packed.PKType, 0); err != nil {
		return nil, err
	}
	return &milvuspb.SearchResults{Status: merr.Success(), Results: data}, nil
}

// NewEmptySearchResponseFunc exposes the all-null branch as a control node.
func NewEmptySearchResponseFunc(id dag.NodeID, input dag.Ref[*frame.PackedPlaceholder]) dag.Node[*milvuspb.SearchResults] {
	spec := dag.NodeSpec{ID: id, Kind: frame.KindControl}.WithDeps(input)
	return dag.NewFuncNode(spec, func(_ context.Context, _ *dag.ExecContext, in dag.Inputs) (dag.Result[*milvuspb.SearchResults], error) {
		packed, err := dag.MustRead(in, input)
		if err != nil {
			return dag.Result[*milvuspb.SearchResults]{}, err
		}
		resp, err := EmptySearchResponseFunc(packed)
		return dag.Continue(resp), err
	})
}

// ExpandNullVectorsNode runs after the result-size decision. Only the query
// boundaries change. Flat hit columns and scores stay in their original order.
type ExpandNullVectorsNode struct {
	ID     dag.NodeID
	Input  dag.Ref[*milvuspb.SearchResults]
	Packed dag.Ref[*frame.PackedPlaceholder]
}

func (n ExpandNullVectorsNode) Spec() dag.NodeSpec {
	return dag.NodeSpec{ID: n.ID, Kind: frame.KindShape}.WithDeps(n.Input, n.Packed)
}

func (n ExpandNullVectorsNode) Run(_ context.Context, _ *dag.ExecContext, in dag.Inputs) (dag.Result[*milvuspb.SearchResults], error) {
	resp, err := dag.MustRead(in, n.Input)
	if err != nil {
		return dag.Result[*milvuspb.SearchResults]{}, err
	}
	packed, err := dag.MustRead(in, n.Packed)
	if err != nil {
		return dag.Result[*milvuspb.SearchResults]{}, err
	}
	return n.Expand(resp, packed)
}

func expandQueryValues[T int64 | float32](values []T, validData []bool, field string) ([]T, error) {
	expanded := make([]T, len(validData))
	next := 0
	for i, valid := range validData {
		if valid {
			if next == len(values) {
				return nil, merr.WrapErrServiceInternalMsg("missing %s for non-null input %d", field, i)
			}
			expanded[i] = values[next]
			next++
		}
	}
	if next != len(values) {
		return nil, merr.WrapErrServiceInternalMsg("search returned %d %s entries for %d non-null inputs", len(values), field, next)
	}
	return expanded, nil
}

func (ExpandNullVectorsNode) Expand(resp *milvuspb.SearchResults, packed *frame.PackedPlaceholder) (dag.Result[*milvuspb.SearchResults], error) {
	if len(packed.ValidData) == 0 {
		return dag.Skip(resp), nil
	}

	expandedTopks, err := expandQueryValues(resp.GetResults().GetTopks(), packed.ValidData, "topks")
	if err != nil {
		return dag.Result[*milvuspb.SearchResults]{}, err
	}
	var expandedAggTopks []int64
	if aggTopks := resp.GetResults().GetAggTopks(); len(aggTopks) > 0 {
		expandedAggTopks, err = expandQueryValues(aggTopks, packed.ValidData, "agg_topks")
		if err != nil {
			return dag.Result[*milvuspb.SearchResults]{}, err
		}
	}

	out := &milvuspb.SearchResults{
		Status:         resp.Status,
		CollectionName: resp.CollectionName,
		SessionTs:      resp.SessionTs,
		Results:        frame.CopySearchData(resp.Results),
	}
	out.ProtoReflect().SetUnknown(resp.ProtoReflect().GetUnknown())
	out.Results.NumQueries = packed.OrigNQ
	out.Results.Topks = expandedTopks
	if expandedAggTopks != nil {
		out.Results.AggTopks = expandedAggTopks
	}
	if recalls := resp.Results.GetRecalls(); len(recalls) > 0 {
		out.Results.Recalls, err = expandQueryValues(recalls, packed.ValidData, "recalls")
		if err != nil {
			return dag.Result[*milvuspb.SearchResults]{}, err
		}
	}
	return dag.Continue(out), nil
}
