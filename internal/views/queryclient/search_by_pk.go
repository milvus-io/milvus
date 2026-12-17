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

package queryclient

import (
	"context"
	"fmt"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func validateIDsType(pkField *schemapb.FieldSchema, ids *schemapb.IDs) error {
	if ids == nil {
		return nil
	}

	pkType := pkField.GetDataType()
	switch pkType {
	case schemapb.DataType_Int64:
		if ids.GetIntId() == nil {
			return merr.WrapErrParameterInvalid("int64 IDs", "got other type",
				"primary key is int64, but IDs type mismatch")
		}
	case schemapb.DataType_VarChar:
		if ids.GetStrId() == nil {
			return merr.WrapErrParameterInvalid("string IDs", "got other type",
				"primary key is varchar, but IDs type mismatch")
		}
	default:
		return merr.WrapErrParameterInvalid("int64 or varchar", pkType.String(),
			fmt.Sprintf("unsupported primary key type: %s", pkType.String()))
	}

	return nil
}

func (s *searchExecution) pkLookup(b *boundRead) (*nodes.PackPlaceholderNode, error) {
	collectionInfo := b.collection
	request := s.req
	ids := request.IDs
	// Check for duplicate IDs (fail fast before query)
	inputIDsCount := typeutil.GetSizeOfIDs(ids)
	checker, err := typeutil.NewIDsChecker(ids)
	if err != nil {
		return nil, err
	}
	if checker.Size() != inputIDsCount {
		return nil, merr.WrapErrParameterInvalidMsg("duplicate IDs found in search request")
	}

	// Infer the ANN field only for a collection with one vector field.
	annsFieldName := request.AnnsField
	if annsFieldName == "" {
		vecFields := typeutil.GetVectorFieldSchemas(collectionInfo.Schema.CollectionSchema)
		if len(vecFields) == 0 {
			return nil, merr.WrapErrParameterInvalidMsg("collection %s has no vector field, search is not supported", b.ResolvedCollectionName)
		}
		if len(vecFields) > 1 {
			return nil, merr.WrapErrParameterInvalid("valid anns_field in search_params", "missing",
				"multiple vector fields exist, please specify anns_field in search_params")
		}
		annsFieldName = vecFields[0].Name
	}

	annField := typeutil.GetFieldByName(collectionInfo.Schema.CollectionSchema, annsFieldName)
	if annField == nil {
		// annsFieldName comes from the user's search request; a missing field is
		// the user's input error.
		return nil, merr.WrapErrAsInputError(merr.WrapErrFieldNotFound(annsFieldName, "vector field not found in schema"))
	}

	if annField.GetDataType() == schemapb.DataType_ArrayOfVector {
		return nil, merr.WrapErrParameterInvalidMsg("array of vector is not supported for search by IDs")
	}

	// Check if this is a BM25 function-based search
	bm25Function, isBM25Search := getBM25FunctionOfAnnsField(annField.GetFieldID(), collectionInfo.Schema.Functions)

	// For BM25 search, we need to fetch text field; for vector search, we need vector field
	var fieldToFetch string
	if isBM25Search {
		// BM25 search: fetch the input text field of the BM25 function
		if len(bm25Function.InputFieldNames) == 0 {
			return nil, merr.WrapErrParameterInvalidMsg("BM25 function has no input field")
		}
		fieldToFetch = bm25Function.InputFieldNames[0]
	} else {
		// Vector search: validate and fetch the vector field
		if !typeutil.IsVectorType(annField.GetDataType()) {
			return nil, merr.WrapErrParameterInvalidMsg("field (%s) to search is not of vector data type", annsFieldName)
		}
		fieldToFetch = annsFieldName
	}

	// Get primary key field
	pkField, err := collectionInfo.Schema.GetPkField()
	if err != nil {
		return nil, err
	}

	// Validate IDs type matches primary key type
	if err := validateIDsType(pkField, ids); err != nil {
		return nil, err
	}

	return &nodes.PackPlaceholderNode{
		ID: "pack", IDs: ids, PrimaryField: pkField, FieldToFetch: fieldToFetch, BM25: isBM25Search,
		EmptyTarget: "empty", NormalTargets: []dag.NodeID{"main", "expand"},
	}, nil
}

func (s *searchExecution) addLookup(g *dag.Builder, b *boundRead, packer *nodes.PackPlaceholderNode) dag.Ref[*frame.PackedPlaceholder] {
	if cached := s.packed; cached != nil {
		spec := dag.NodeSpec{ID: packer.ID, Kind: frame.KindControl, JumpTargets: append([]dag.NodeID{packer.EmptyTarget}, packer.NormalTargets...)}
		return dag.Add(g, dag.NewFuncNode(spec, func(context.Context, *dag.ExecContext, dag.Inputs) (dag.Result[*frame.PackedPlaceholder], error) {
			return dag.Jump(cached, packer.NormalTargets...), nil
		}))
	}
	lookup := &QueryRequest{ReadRequest: ReadRequest{
		DBName: b.DBName, CollectionName: b.ResolvedCollectionName,
		OutputFields: []string{packer.PrimaryField.GetName(), packer.FieldToFetch}, CollectReadUsage: s.req.CollectReadUsage,
		Wire: WireOptions{Raw: true},
	}, Purpose: QueryRead, Limit: typeutil.Unlimited, IDs: s.req.IDs, Username: s.req.Username, parent: b}
	packer.Input = dag.Add(g, dag.NewFuncNode(dag.NodeSpec{ID: "lookup", Kind: frame.KindRequery}, func(ctx context.Context, _ *dag.ExecContext, _ dag.Inputs) (dag.Result[*frame.QueryResponse], error) {
		result, err := s.client.Query(ctx, lookup)
		if err != nil {
			return dag.Result[*frame.QueryResponse]{}, err
		}
		if err = addSearchRead(ctx, result); err != nil {
			return dag.Result[*frame.QueryResponse]{}, err
		}
		return dag.Continue(result, result.ScanCost), nil
	}))
	return dag.Add(g, *packer)
}

// Build the ordinary ANN graph only after nullable source vectors have
// been compacted. NQ, embedding, aggregation and fallback use the dense page.
func (s *searchExecution) packedSearch(ctx context.Context, b *boundRead, packed *frame.PackedPlaceholder) (*dag.Graph, dag.Ref[searchOutcome], error) {
	t := s.compiler()
	t.request.IDs = nil
	t.request.CollectionName, t.request.DBName = b.ResolvedCollectionName, b.DBName
	t.request.NQ, t.request.PlaceholderGroup = packed.Nq, packed.PlaceholderGroup
	if err := t.prepare(ctx, b.collection); err != nil {
		return nil, dag.Ref[searchOutcome]{}, err
	}
	if t.partitionKeyMode {
		binding := *b.ReadBinding
		b = &boundRead{ReadBinding: &binding, collection: b.collection, classify: s.client.classifyLoadError(&binding)}
		spec := readSpec{ReadRequest: &t.request.ReadRequest, kind: searchRead, predicates: func(context.Context, *CollectionMetadata) ([]*planpb.Expr, error) { return t.predicates, nil }}
		if err := b.resolvePartitions(ctx, spec); err != nil {
			return nil, dag.Ref[searchOutcome]{}, err
		}
	}
	t.bind(ctx, b, s.optimized && s.primary == nil, s.primary != nil)
	return t.graph(b, s.embedded)
}

func (s *searchExecution) buildPK(ctx context.Context, b *boundRead) (dag.Attempt, error) {
	packer, err := s.pkLookup(b)
	if err != nil {
		return dag.Attempt{}, err
	}
	var g dag.Builder
	pack := s.addLookup(&g, b, packer)
	empty := dag.Add(&g, nodes.NewEmptySearchResponseFunc("empty", pack))
	main := dag.Add(&g, dag.NestedQueryNode(dag.NodeSpec{ID: "main", Kind: frame.KindControl}.WithDeps(pack), s.client.executor,
		func(ctx context.Context, in dag.Inputs) (*dag.Graph, dag.Ref[searchOutcome], error) {
			packed, err := dag.MustRead(in, pack)
			if err != nil {
				return nil, dag.Ref[searchOutcome]{}, err
			}
			return s.packedSearch(ctx, b, packed)
		}))
	hits := dag.Add(&g, dag.NewFuncNode(dag.NodeSpec{ID: "hits", Kind: frame.KindShape}.WithDeps(main), func(_ context.Context, _ *dag.ExecContext, in dag.Inputs) (dag.Result[*milvuspb.SearchResults], error) {
		value, err := dag.MustRead(in, main)
		if err != nil {
			return dag.Result[*milvuspb.SearchResults]{}, err
		}
		return dag.Continue(value.response.Result), nil
	}))
	expanded := dag.Add(&g, nodes.ExpandNullVectorsNode{ID: "expand", Input: hits, Packed: pack})
	noHits := dag.Add(&g, dag.NewFuncNode(dag.NodeSpec{ID: "no_hits", Kind: frame.KindShape}.WithDeps(empty), func(_ context.Context, _ *dag.ExecContext, in dag.Inputs) (dag.Result[searchOutcome], error) {
		result, err := dag.MustRead(in, empty)
		if err != nil {
			return dag.Result[searchOutcome]{}, err
		}
		return dag.Continue(searchOutcome{response: &frame.SearchResponse{ExecutionMeta: frame.ExecutionMeta{Binding: b.ReadBinding}, Result: result}}), nil
	}))
	withHits := dag.Add(&g, dag.NewFuncNode(dag.NodeSpec{ID: "with_hits", Kind: frame.KindShape}.WithDeps(main, expanded), func(_ context.Context, _ *dag.ExecContext, in dag.Inputs) (dag.Result[searchOutcome], error) {
		value, err := dag.MustRead(in, main)
		if err != nil {
			return dag.Result[searchOutcome]{}, err
		}
		value.expanded, err = dag.MustRead(in, expanded)
		return dag.Continue(value), err
	}))
	merged := dag.Add(&g, dag.MergeExactlyOne(dag.NodeSpec{ID: "merge", Kind: frame.KindControl}, noHits, withHits))
	graph, err := g.Build(merged.NodeID(), pack.NodeID())
	if err != nil {
		return dag.Attempt{}, err
	}
	return s.attempt(ctx, graph, merged, pack), nil
}
