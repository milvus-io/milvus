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
	"fmt"
	"slices"

	"github.com/samber/lo"
	"go.opentelemetry.io/otel"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// RetainedRequeryNode has no dependency on the initial scan cost. The
// executor merges the returned delta exactly once, even with two consumers.
func RetainedRequeryNode(id dag.NodeID, input dag.Ref[*frame.SearchFrame], fields []string, run frame.RequeryFunc) dag.Node[*frame.FieldBatch] {
	return dag.NewFuncNode(dag.NodeSpec{ID: id, Kind: frame.KindRequery}.WithDeps(input), func(ctx context.Context, ec *dag.ExecContext, in dag.Inputs) (dag.Result[*frame.FieldBatch], error) {
		f, err := dag.MustRead(in, input)
		if err != nil {
			return dag.Result[*frame.FieldBatch]{}, err
		}
		var ids *schemapb.IDs
		if f.Mode == frame.SearchFused {
			ids = f.Results[0].GetIds()
		} else {
			ids = mergeIDs(f.Results)
		}
		requested := typeutil.GetSizeOfIDs(ids)
		if requested == 0 {
			return dag.Skip(&frame.FieldBatch{Source: frame.FieldsFromRetainedRead, Fields: []*schemapb.FieldData{}}), nil
		}
		out, cost, err := run(ctx, f.ExecutionMeta, ids, fields)
		if err != nil {
			return dag.Result[*frame.FieldBatch]{}, err
		}
		result := dag.Continue(out, cost)
		if ec != nil && (ec.TraceEnabled || ec.Observer != nil) {
			// Profile the requested PKs and encoded columns. Billing stays
			// with the worker's unrounded read usage.
			profile := dag.NodeProfile{
				InputRows:  int64(requested),
				OutputRows: int64(queryutil.GetRowCount(&internalpb.RetrieveResults{FieldsData: out.Fields})),
			}
			for _, field := range out.Fields {
				profile.OutputBytes += int64(proto.Size(field))
			}
			result = result.WithProfile(profile)
		}
		return result, nil
	})
}

// ReduceRetainedRequery uses the plain Query operators without a child DAG.
// Raw finalization keeps struct children and timestamps for Search projection.
func ReduceRetainedRequery(ctx context.Context, batch *frame.QueryBatch, wire frame.QueryWireSpec) (*frame.QueryResponse, error) {
	schema := batch.Binding.ReadSchema
	merge := MergeSpec{Mode: frame.QueryPlain, Schema: schema, ReduceType: reduce.IReduceNoOrder, Limit: typeutil.Unlimited}.merger()
	merged, err := merge(ctx, batch)
	if err != nil {
		return nil, merr.Wrapf(err, "node [%s] operator failed", queryutil.OpReduceByPK)
	}
	wire.Requery = true
	return (QueryWireFinalizeNode{Wire: wire}).Finalize(ctx, complementQueryFields(merged, schema))
}

func mergeIDs(results []*schemapb.SearchResultData) *schemapb.IDs {
	idsList := make([]*schemapb.IDs, len(results))
	idInt64Type := false
	for i, r := range results {
		idsList[i] = r.GetIds()
		idInt64Type = idInt64Type || r.GetIds().GetIntId() != nil
	}
	uniqueIDs := &schemapb.IDs{}
	if idInt64Type {
		uniqueIDs.IdField = &schemapb.IDs_IntId{
			IntId: &schemapb.LongArray{
				Data: lo.Uniq(lo.FlatMap(idsList, func(ids *schemapb.IDs, _ int) []int64 { return ids.GetIntId().GetData() })),
			},
		}
	} else {
		uniqueIDs.IdField = &schemapb.IDs_StrId{
			StrId: &schemapb.StringArray{
				Data: lo.Uniq(lo.FlatMap(idsList, func(ids *schemapb.IDs, _ int) []string { return ids.GetStrId().GetData() })),
			},
		}
	}

	return uniqueIDs
}

// ReducedFieldExtractFunc keeps the original identities alongside the
// candidate fields while a separate branch reranks the same result.
func ReducedFieldExtractFunc(id dag.NodeID, input dag.Ref[*frame.SearchFrame]) dag.Node[*frame.FieldBatch] {
	return dag.NewFuncNode(dag.NodeSpec{ID: id, Kind: frame.KindShape}.WithDeps(input), func(_ context.Context, _ *dag.ExecContext, in dag.Inputs) (dag.Result[*frame.FieldBatch], error) {
		f, err := dag.MustRead(in, input)
		if err != nil {
			return dag.Result[*frame.FieldBatch]{}, err
		}
		d := f.Results[0]
		return dag.Continue(&frame.FieldBatch{Source: frame.FieldsFromReduce, Fields: d.GetFieldsData(), IDs: d.GetIds(), ElementIndices: d.GetElementIndices().GetData()}), nil
	})
}

func OrganizeFieldsNode(id dag.NodeID, target dag.Ref[*frame.SearchFrame], input dag.Ref[*frame.FieldBatch], spec frame.OrganizeFieldsSpec) dag.Node[*frame.SearchFrame] {
	return dag.NewFuncNode(dag.NodeSpec{ID: id, Kind: frame.KindCompute}.WithDeps(target, input), func(ctx context.Context, _ *dag.ExecContext, in dag.Inputs) (dag.Result[*frame.SearchFrame], error) {
		_, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "organizeOperator")
		defer sp.End()
		f, err := dag.MustRead(in, target)
		if err != nil {
			return dag.Result[*frame.SearchFrame]{}, err
		}
		batch, err := dag.MustRead(in, input)
		if err != nil {
			return dag.Result[*frame.SearchFrame]{}, err
		}
		data, err := organizeFields(f.Results, batch, spec, dag.IsShared(in, input))
		if err != nil {
			return dag.Result[*frame.SearchFrame]{}, err
		}
		return dag.Continue(withResults(f, data...)), nil
	})
}

func organizeFields(targets []*schemapb.SearchResultData, batch *frame.FieldBatch, spec frame.OrganizeFieldsSpec, shared bool) ([]*schemapb.SearchResultData, error) {
	results := make([]*schemapb.SearchResultData, len(targets))
	for i, d := range targets {
		results[i] = frame.CopySearchData(d)
		results[i].FieldsData = nil
	}
	fields := batch.Fields
	if len(fields) == 0 {
		return results, nil
	}
	// A retained Materialize may have filled exactly the requested page.
	// Bypass the gather only for an exclusive, already row-aligned input.
	if !shared && len(results) == 1 && batch.IDs == nil && typeutil.GetSizeOfIDs(results[0].Ids) > 0 && resultHasIDs(fields, spec.PrimaryField, results[0].Ids) {
		results[0].FieldsData = fields
		return results, nil
	}
	offsets := make(map[any]int)
	if batch.IDs == nil {
		pk, err := typeutil.GetPrimaryFieldData(fields, spec.PrimaryField)
		if err != nil {
			return nil, err
		}
		value := typeutil.GetDataIterator(pk)
		for i := 0; i < typeutil.GetPKSize(pk); i++ {
			offsets[value(i)] = i
		}
	} else {
		size := typeutil.GetSizeOfIDs(batch.IDs)
		if batch.ElementIndices != nil && len(batch.ElementIndices) != size {
			return nil, merr.WrapErrServiceInternal("field batch element_indices length does not match IDs")
		}
		if batch.RowMapping != nil && len(batch.RowMapping) != size {
			return nil, merr.WrapErrServiceInternal("field batch row mapping length does not match IDs")
		}
		for i := 0; i < size; i++ {
			key := typeutil.GetPK(batch.IDs, int64(i))
			if batch.ElementIndices != nil {
				key = hybridElementCandidateKey{key, batch.ElementIndices[i]}
			}
			row := i
			if batch.RowMapping != nil {
				row = batch.RowMapping[i]
			}
			offsets[key] = row
		}
	}
	for _, d := range results {
		if typeutil.GetSizeOfIDs(d.Ids) == 0 {
			for _, field := range fields {
				d.FieldsData = append(d.FieldsData, emptyFieldDataAccordingFieldSchema(field))
			}
			continue
		}
		var elements []int64
		if batch.ElementIndices != nil {
			elements = d.GetElementIndices().GetData()
			if len(elements) != typeutil.GetSizeOfIDs(d.Ids) {
				return nil, merr.WrapErrServiceInternal("target element_indices length does not match IDs")
			}
		}
		data, err := pickFieldData(d.Ids, elements, offsets, fields, spec.Schema, spec.CollectionID)
		if err != nil {
			return nil, err
		}
		d.FieldsData = data
	}
	return results, nil
}

func emptyFieldDataAccordingFieldSchema(fieldData *schemapb.FieldData) *schemapb.FieldData {
	ret := &schemapb.FieldData{
		Type:      fieldData.Type,
		FieldName: fieldData.FieldName,
		FieldId:   fieldData.FieldId,
		IsDynamic: fieldData.IsDynamic,
	}
	if fieldData.Type == schemapb.DataType_FloatVector ||
		fieldData.Type == schemapb.DataType_BinaryVector ||
		fieldData.Type == schemapb.DataType_BFloat16Vector ||
		fieldData.Type == schemapb.DataType_Float16Vector ||
		fieldData.Type == schemapb.DataType_Int8Vector {
		ret.Field = &schemapb.FieldData_Vectors{
			Vectors: &schemapb.VectorField{
				Dim: fieldData.GetVectors().GetDim(),
			},
		}
	}
	return ret
}

// resultHasIDs reports whether the pk column of fields holds exactly ids, in
// their order.
func resultHasIDs(fields []*schemapb.FieldData, pkField *schemapb.FieldSchema, ids *schemapb.IDs) bool {
	pk, err := typeutil.GetPrimaryFieldData(fields, pkField)
	if err != nil {
		return false
	}
	switch v := ids.GetIdField().(type) {
	case *schemapb.IDs_IntId:
		col := pk.GetScalars().GetLongData()
		return col != nil && slices.Equal(col.GetData(), v.IntId.GetData())
	case *schemapb.IDs_StrId:
		col := pk.GetScalars().GetStringData()
		return col != nil && slices.Equal(col.GetData(), v.StrId.GetData())
	default:
		return false
	}
}

func PickFieldData(ids *schemapb.IDs, pkOffset map[any]int, fields []*schemapb.FieldData, schema *schemapb.CollectionSchema, collectionID int64) ([]*schemapb.FieldData, error) {
	return pickFieldData(ids, nil, pkOffset, fields, schema, collectionID)
}

func pickFieldData(ids *schemapb.IDs, elements []int64, pkOffset map[any]int, fields []*schemapb.FieldData, schema *schemapb.CollectionSchema, collectionID int64) ([]*schemapb.FieldData, error) {
	// Reorganize Results. The order of query result ids will be altered and differ from queried ids.
	// We should reorganize query results to keep the order of original queried ids. For example:
	// ===========================================
	//  3  2  5  4  1  (query ids)
	//       ||
	//       || (query)
	//       \/
	//  4  3  5  1  2  (result ids)
	// v4 v3 v5 v1 v2  (result vectors)
	//       ||
	//       || (reorganize)
	//       \/
	//  3  2  5  4  1  (result ids)
	// v3 v2 v5 v4 v1  (result vectors)
	// ===========================================
	size := typeutil.GetSizeOfIDs(ids)

	// Seed the destination columns, the way the search and query reduce paths
	// do. AppendFieldData appends only
	// the rows that carry a payload, and a nullable vector column carries none
	// for a null row, so a destination of bare nils leaves the vector oneof
	// unset when every picked row is null: the column's Type still says
	// FloatVector while its payload says nothing at all. Consumers that switch
	// on the payload type then see no vector column -- searching by IDs that
	// all name null-vector rows failed on exactly that.
	//
	// A vector source with neither validity nor payload, as a nullable vector
	// with every row null may come, takes no rows, so only the seeding is
	// reserved for it.
	fieldsData := make([]*schemapb.FieldData, len(fields))
	for i, field := range fields {
		rows := int64(size)
		if field.GetVectors() != nil && len(typeutil.GetFieldDataValidData(field)) == 0 {
			if n, err := funcutil.GetNumRowOfFieldData(field); err == nil && n == 0 {
				rows = 0
			}
		}
		fieldsData[i] = typeutil.PrepareResultFieldData(fields[i:i+1], rows)[0]
	}
	idxComputer := typeutil.NewFieldDataIdxComputerWithSchema(fields, schema)

	rowIdxs := make([]int64, 0, size)
	for i := 0; i < size; i++ {
		id := typeutil.GetPK(ids, int64(i))
		if elements != nil {
			id = hybridElementCandidateKey{id, elements[i]}
		}
		offset, ok := pkOffset[id]
		if !ok {
			return nil, merr.WrapErrInconsistentRequery(fmt.Sprintf("incomplete query result, missing id %v, len(searchIDs) = %d, len(queryIDs) = %d, collection=%d",
				id, typeutil.GetSizeOfIDs(ids), len(pkOffset), collectionID))
		}
		rowIdxs = append(rowIdxs, int64(offset))
	}

	// Gather one column at a time, which gives the same output as
	// AppendFieldData row by row without its per-row dispatch. A row's data
	// index differs from its row index only for a compact nullable vector,
	// which stores no payload for a null row. A data index of -1 marks a
	// nullable vector without validity, whose every row reads as null.
	dataIdxs := make([]int64, 0, size)
	for j, field := range fields {
		validData := typeutil.GetFieldDataValidData(field)
		skipNull := field.GetVectors() != nil && field.GetVectors().GetVectorArray() == nil
		dataIdxs = idxComputer.ColumnDataIdxs(j, rowIdxs, dataIdxs[:0])
		kept := dataIdxs[:0]
		allNull := false
		for i, dataIdx := range dataIdxs {
			if dataIdx < 0 {
				allNull = true
				continue
			}
			if skipNull && len(validData) > 0 && !validData[rowIdxs[i]] {
				continue
			}
			kept = append(kept, dataIdx)
		}
		typeutil.AppendFieldDataByColumn(fieldsData[j], field, kept, rowIdxs)
		if allNull {
			typeutil.SetFieldDataValidData(fieldsData[j], make([]bool, len(rowIdxs)))
		}
		// A prepared sparse column starts at Dim 0. AppendFieldData raises it
		// to the widest appended row; the column append does not.
		if sparse := fieldsData[j].GetVectors().GetSparseFloatVector(); sparse != nil {
			for _, row := range sparse.GetContents() {
				sparse.Dim = max(sparse.Dim, typeutil.SparseFloatRowDim(row))
			}
		}
	}

	return fieldsData, nil
}

// HybridAssembleNode gathers candidates directly from each sub-search in
// final rank order, without concatenating all candidate columns.
func HybridAssembleNode(id dag.NodeID, candidates, ranked dag.Ref[*frame.SearchFrame], collectionID int64, elementLevel bool) dag.Node[*frame.SearchFrame] {
	return dag.NewFuncNode(dag.NodeSpec{ID: id, Kind: frame.KindCompute}.WithDeps(candidates, ranked), func(_ context.Context, _ *dag.ExecContext, in dag.Inputs) (dag.Result[*frame.SearchFrame], error) {
		reduced, err := dag.MustRead(in, candidates)
		if err != nil {
			return dag.Result[*frame.SearchFrame]{}, err
		}
		f, err := dag.MustRead(in, ranked)
		if err != nil {
			return dag.Result[*frame.SearchFrame]{}, err
		}
		data, err := assembleHybrid(reduced.Results, f.Results[0], collectionID, elementLevel)
		if err != nil {
			return dag.Result[*frame.SearchFrame]{}, err
		}
		return dag.Continue(withResults(f, data)), nil
	})
}

type hybridElementCandidateKey struct {
	pk           any
	elementIndex int64
}

func assembleHybrid(reducedResults []*schemapb.SearchResultData, rankResult *schemapb.SearchResultData, collectionID int64, elementLevel bool) (*schemapb.SearchResultData, error) {
	rerankedIDs := rankResult.GetIds()
	numReranked := typeutil.GetSizeOfIDs(rerankedIDs)
	if numReranked == 0 {
		return rankResult, nil
	}

	type pkLoc struct{ resultIdx, rowIdx int }

	// Build candidate-key -> (resultIdx, rowIdx) index across all sub-search results.
	// Row-level hybrid keys by PK; element-level hybrid keys by (PK, element_index).
	pkIndex := make(map[any]pkLoc)
	for rIdx, data := range reducedResults {
		ids := data.GetIds()
		var elementIndices []int64
		if elementLevel {
			if data.GetElementIndices() == nil {
				return nil, merr.WrapErrServiceInternalMsg(
					"hybrid assemble: sub-result[%d] is missing element_indices, collection=%d", rIdx, collectionID)
			}
			elementIndices = data.GetElementIndices().GetData()
			if len(elementIndices) < typeutil.GetSizeOfIDs(ids) {
				return nil, merr.WrapErrServiceInternalMsg(
					"hybrid assemble: sub-result[%d] element_indices length %d is less than ids length %d, collection=%d",
					rIdx, len(elementIndices), typeutil.GetSizeOfIDs(ids), collectionID)
			}
		}
		for i := 0; i < typeutil.GetSizeOfIDs(ids); i++ {
			key := typeutil.GetPK(ids, int64(i))
			if elementLevel {
				key = hybridElementCandidateKey{pk: key, elementIndex: elementIndices[i]}
			}
			pkIndex[key] = pkLoc{rIdx, i}
		}
	}

	// Find the first non-empty FieldsData to determine the output field schema.
	var templateFields []*schemapb.FieldData
	for _, r := range reducedResults {
		if len(r.GetFieldsData()) > 0 {
			templateFields = r.GetFieldsData()
			break
		}
	}
	if templateFields == nil {
		return rankResult, nil
	}

	locs := make([]pkLoc, numReranked)
	// Pre-compute field-index computers per sub-search result (one per distinct FieldsData layout).
	computers := make([]*typeutil.FieldDataIdxComputer, len(reducedResults))
	for i, r := range reducedResults {
		if len(r.GetFieldsData()) > 0 {
			computers[i] = typeutil.NewFieldDataIdxComputer(r.GetFieldsData())
		}
	}

	// Assemble only the rows referenced by the reranked IDs.
	//
	// The search compiler requests the same field layout on every path.
	// Reject a missing row computer because dropping that row would misalign
	// the returned columns with the reranked primary keys.
	itemsByResult := make([][]rowIdxComputeItem, len(reducedResults))
	for i := 0; i < numReranked; i++ {
		candidateKey := typeutil.GetPK(rerankedIDs, int64(i))
		if elementLevel {
			if rankResult.GetElementIndices() == nil {
				return nil, merr.WrapErrServiceInternalMsg(
					"hybrid assemble: reranked result is missing element_indices, collection=%d", collectionID)
			}
			elementIndices := rankResult.GetElementIndices().GetData()
			if i >= len(elementIndices) {
				return nil, merr.WrapErrServiceInternalMsg("hybrid assemble: missing element index for reranked row %d, collection=%d", i, collectionID)
			}
			candidateKey = hybridElementCandidateKey{pk: candidateKey, elementIndex: elementIndices[i]}
		}
		loc, ok := pkIndex[candidateKey]
		if !ok {
			return nil, merr.WrapErrInconsistentRequery(
				fmt.Sprintf("hybrid assemble: missing id %v, collection=%d", candidateKey, collectionID))
		}
		if computers[loc.resultIdx] == nil {
			return nil, merr.WrapErrServiceInternalMsg(
				"hybrid assemble: sub-result[%d] has empty FieldsData but contributed reranked id %v; "+
					"all sub-results that contribute ids must share the same FieldsData layout, "+
					"collection=%d", loc.resultIdx, candidateKey, collectionID)
		}
		locs[i] = loc
		itemsByResult[loc.resultIdx] = append(itemsByResult[loc.resultIdx], rowIdxComputeItem{
			outputIdx: i,
			rowIdx:    int64(loc.rowIdx),
		})
	}

	fieldIdxsByOutput := make([][]int64, numReranked)
	for resultIdx, items := range itemsByResult {
		if len(items) == 0 {
			continue
		}
		rowIdxs := make([]int64, 0, len(items))
		for _, item := range items {
			rowIdxs = append(rowIdxs, item.rowIdx)
		}
		fieldIdxs := computeFieldIdxsByOriginalOrder(rowIdxs, computers[resultIdx].Compute)
		for i, item := range items {
			fieldIdxsByOutput[item.outputIdx] = fieldIdxs[i]
		}
	}

	sources := make([][]*schemapb.FieldData, len(reducedResults))
	for i, r := range reducedResults {
		sources[i] = r.GetFieldsData()
	}
	fieldsData := typeutil.PresizeAppendFieldData(int64(numReranked), sources...)
	for i, loc := range locs {
		srcFields := reducedResults[loc.resultIdx].GetFieldsData()
		typeutil.AppendFieldData(fieldsData, srcFields, int64(loc.rowIdx), fieldIdxsByOutput[i]...)
	}

	rankResult = frame.CopySearchData(rankResult)
	rankResult.FieldsData = fieldsData
	return rankResult, nil
}
