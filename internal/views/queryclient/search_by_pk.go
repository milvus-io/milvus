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

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/plan"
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

func (request *SearchRequest) pkLookup(b *boundRead) (*plan.LogicalLookup, error) {
	collectionInfo := b.collection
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

	return &plan.LogicalLookup{
		Purpose: plan.LookupSearchByPK, DBName: b.DBName, CollectionName: b.ResolvedCollectionName,
		IDs: ids, PrimaryField: pkField, TargetField: fieldToFetch, BM25: isBM25Search,
		OutputFields: []string{pkField.GetName(), fieldToFetch}, CollectReadUsage: request.CollectReadUsage, Username: request.Username,
	}, nil
}

// The outer plan owns the lookup and NULL expansion. The inner plan uses
// dense NQ and the original snapshot, including for fallback and recall.
func (c *viewQueryClient) searchByPK(b *boundRead, req *SearchRequest, env *plan.LowerEnv, lookupCost *segcore.StorageCost) (*plan.LogicalGraph, error) {
	lookup, err := req.pkLookup(b)
	if err != nil {
		return nil, err
	}
	env.LookupQuery = func(ctx context.Context, lookup *plan.LogicalLookup) (*frame.QueryResponse, error) {
		input := &QueryRequest{
			ReadRequest: ReadRequest{
				DBName: lookup.DBName, CollectionName: lookup.CollectionName, OutputFields: lookup.OutputFields,
				CollectReadUsage: lookup.CollectReadUsage, Wire: WireOptions{Raw: true},
			},
			Purpose: QueryRead, Limit: typeutil.Unlimited, IDs: lookup.IDs, Username: lookup.Username,
		}
		physical, err := compileQuery(ctx, b, input, c.lowerEnv(b, input.Wire), nil)
		if err != nil {
			return nil, err
		}
		run, err := c.executor.Run(ctx, physical.Graph)
		if err != nil {
			return nil, err
		}
		result, err := queryResult(run, physical.Outputs[0])
		if err != nil {
			return nil, err
		}
		*lookupCost = result.ScanCost
		return result, nil
	}
	env.BuildPackedSearch = func(ctx context.Context, packed *frame.PackedPlaceholder) (*plan.LogicalGraph, plan.LowerEnv, error) {
		input := *req
		input.IDs = nil
		input.CollectionName, input.DBName = b.ResolvedCollectionName, b.DBName
		input.NQ, input.PlaceholderGroup = packed.Nq, packed.PlaceholderGroup
		return c.searchPlan(ctx, b, &input, *env)
	}
	var builder plan.LogicalBuilder
	source := builder.Add(lookup)
	embed := builder.Add(plan.LogicalEmbed{Input: source, CollectionID: b.CollectionID})
	scan := builder.Add(plan.LogicalVectorScan{Input: embed, Schema: b.ReadSchema, CollectionID: b.CollectionID})
	return builder.Build(builder.Add(plan.LogicalProject{Input: scan, IsSearch: true}))
}
