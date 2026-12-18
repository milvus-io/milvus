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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/internal/views/queryclient/plan"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func packLookup(lookup *plan.LogicalLookup) nodes.PackPlaceholderNode {
	return nodes.PackPlaceholderNode{IDs: lookup.IDs, PrimaryField: lookup.PrimaryField, FieldToFetch: lookup.TargetField, BM25: lookup.BM25}
}

func TestSearchByPKBM25Detection(t *testing.T) {
	// Test that getBM25FunctionOfAnnsField correctly identifies BM25 functions
	t.Run("detect BM25 function by output field ID", func(t *testing.T) {
		functions := []*schemapb.FunctionSchema{
			{
				Name:             "bm25_func",
				Type:             schemapb.FunctionType_BM25,
				InputFieldNames:  []string{"text_field"},
				InputFieldIds:    []int64{100},
				OutputFieldNames: []string{"sparse_field"},
				OutputFieldIds:   []int64{101},
			},
		}

		// Should find BM25 function when querying with output field ID
		fn, found := getBM25FunctionOfAnnsField(101, functions)
		assert.True(t, found)
		assert.Equal(t, "bm25_func", fn.Name)
		assert.Equal(t, schemapb.FunctionType_BM25, fn.Type)
		assert.Equal(t, "text_field", fn.InputFieldNames[0])

		// Should not find BM25 function when querying with input field ID
		_, found = getBM25FunctionOfAnnsField(100, functions)
		assert.False(t, found)

		// Should not find BM25 function when querying with non-existent field ID
		_, found = getBM25FunctionOfAnnsField(999, functions)
		assert.False(t, found)
	})

	t.Run("non-BM25 function should not be detected", func(t *testing.T) {
		functions := []*schemapb.FunctionSchema{
			{
				Name:             "embedding_func",
				Type:             schemapb.FunctionType_TextEmbedding,
				InputFieldNames:  []string{"text_field"},
				InputFieldIds:    []int64{100},
				OutputFieldNames: []string{"vector_field"},
				OutputFieldIds:   []int64{101},
			},
		}

		// Should not find BM25 function for non-BM25 function type
		_, found := getBM25FunctionOfAnnsField(101, functions)
		assert.False(t, found)
	})

	t.Run("multiple functions with one BM25", func(t *testing.T) {
		functions := []*schemapb.FunctionSchema{
			{
				Name:             "embedding_func",
				Type:             schemapb.FunctionType_TextEmbedding,
				InputFieldNames:  []string{"text_field"},
				InputFieldIds:    []int64{100},
				OutputFieldNames: []string{"vector_field"},
				OutputFieldIds:   []int64{102},
			},
			{
				Name:             "bm25_func",
				Type:             schemapb.FunctionType_BM25,
				InputFieldNames:  []string{"text_field"},
				InputFieldIds:    []int64{100},
				OutputFieldNames: []string{"sparse_field"},
				OutputFieldIds:   []int64{101},
			},
		}

		// Should find BM25 function
		fn, found := getBM25FunctionOfAnnsField(101, functions)
		assert.True(t, found)
		assert.Equal(t, "bm25_func", fn.Name)

		// Should not find BM25 for embedding function output
		_, found = getBM25FunctionOfAnnsField(102, functions)
		assert.False(t, found)
	})
}

// searchByPKTestSchema builds a two-field schema: int64 PK "id" and a
// float-vector field "vec" of dim 2, optionally nullable.
func searchByPKTestSchema(nullableVec bool) *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name: "test_collection",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{
				FieldID:    101,
				Name:       "vec",
				DataType:   schemapb.DataType_FloatVector,
				Nullable:   nullableVec,
				TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "2"}},
			},
		},
	}
}

// searchByPKQueryResult builds a query result laid out in primary key
// ascending order, the way the query pipeline always returns it. vecData is
// the compact float payload (invalid rows contribute no floats).
func searchByPKQueryResult(pks []int64, vecData []float32, validData []bool) *milvuspb.QueryResults {
	return &milvuspb.QueryResults{
		Status: merr.Success(),
		FieldsData: []*schemapb.FieldData{
			{
				FieldName: "id",
				FieldId:   100,
				Type:      schemapb.DataType_Int64,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{
							LongData: &schemapb.LongArray{Data: pks},
						},
					},
				},
			},
			{
				FieldName: "vec",
				FieldId:   101,
				Type:      schemapb.DataType_FloatVector,
				ValidData: validData,
				Field: &schemapb.FieldData_Vectors{
					Vectors: &schemapb.VectorField{
						Dim: 2,
						Data: &schemapb.VectorField_FloatVector{
							FloatVector: &schemapb.FloatArray{Data: vecData},
						},
					},
				},
			},
		},
	}
}

func searchByPKRequest(ids []int64) *milvuspb.SearchRequest {
	return &milvuspb.SearchRequest{
		DbName:         "default",
		CollectionName: "test_collection",
		SearchInput: &milvuspb.SearchRequest_Ids{
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}},
			},
		},
		SearchParams: []*commonpb.KeyValuePair{{Key: AnnsFieldKey, Value: "vec"}},
	}
}

// The query pipeline returns rows sorted by primary key ascending, but search
// treats the Nq dimension positionally: result block N belongs to ids[N]. The
// rewritten placeholder group must therefore follow the request's ID order.
func TestSearchByPKPack_PreservesInputIDOrder(t *testing.T) {
	paramtable.Init()

	metadata := mustNewSchemaInfo(searchByPKTestSchema(false))

	// query returns PK ascending: 1, 2, 3
	result := searchByPKQueryResult(
		[]int64{1, 2, 3},
		[]float32{1, 1, 2, 2, 3, 3},
		nil,
	)

	// caller asks in a different order
	req := searchByPKRequest([]int64{3, 1, 2})
	input := &SearchRequest{IDs: req.GetIds(), SubSearchRequest: SubSearchRequest{AnnsField: req.SearchParams[0].Value}}
	binding := &frame.ReadBinding{ReadSchema: metadata.CollectionSchema, CollectionID: 42}
	packer, err := input.pkLookup(&boundRead{collection: &CollectionMetadata{Schema: metadata}, ReadBinding: binding})
	require.NoError(t, err)
	packed, err := packLookup(packer).Pack(result, binding)
	require.NoError(t, err)

	pb := &commonpb.PlaceholderGroup{}
	require.NoError(t, proto.Unmarshal(packed.PlaceholderGroup, pb))
	require.Len(t, pb.GetPlaceholders(), 1)
	require.Len(t, pb.GetPlaceholders()[0].GetValues(), 3)
	assert.Equal(t, int64(3), packed.Nq)

	want := [][]float32{{3, 3}, {1, 1}, {2, 2}}
	for i, w := range want {
		assert.Equal(t, typeutil.Float32ArrayToBytes(w), pb.GetPlaceholders()[0].GetValues()[i],
			"placeholder %d must hold the vector of the %d-th requested ID", i, i)
	}
}

// Same as above with a VARCHAR primary key: the PK-to-offset map is keyed by
// the value the query result's PK column yields, and looked up with the value
// the request's IDs yield; both must be the same Go type for a string key.
func TestSearchByPKPack_PreservesInputIDOrderForVarCharPK(t *testing.T) {
	paramtable.Init()

	schema := searchByPKTestSchema(false)
	schema.Fields[0].DataType = schemapb.DataType_VarChar
	schema.Fields[0].TypeParams = []*commonpb.KeyValuePair{{Key: "max_length", Value: "16"}}

	metadata := mustNewSchemaInfo(schema)

	// query returns PK ascending: "a", "b", "c"
	result := searchByPKQueryResult(nil, []float32{1, 1, 2, 2, 3, 3}, nil)
	result.FieldsData[0].Type = schemapb.DataType_VarChar
	result.FieldsData[0].Field = &schemapb.FieldData_Scalars{
		Scalars: &schemapb.ScalarField{
			Data: &schemapb.ScalarField_StringData{
				StringData: &schemapb.StringArray{Data: []string{"a", "b", "c"}},
			},
		},
	}

	req := searchByPKRequest(nil)
	req.SearchInput = &milvuspb.SearchRequest_Ids{
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"c", "a", "b"}}},
		},
	}
	input := &SearchRequest{IDs: req.GetIds(), SubSearchRequest: SubSearchRequest{AnnsField: req.SearchParams[0].Value}}
	binding := &frame.ReadBinding{ReadSchema: metadata.CollectionSchema, CollectionID: 42}
	packer, err := input.pkLookup(&boundRead{collection: &CollectionMetadata{Schema: metadata}, ReadBinding: binding})
	require.NoError(t, err)
	packed, err := packLookup(packer).Pack(result, binding)
	require.NoError(t, err)

	pb := &commonpb.PlaceholderGroup{}
	require.NoError(t, proto.Unmarshal(packed.PlaceholderGroup, pb))
	require.Len(t, pb.GetPlaceholders(), 1)
	require.Len(t, pb.GetPlaceholders()[0].GetValues(), 3)
	assert.Equal(t, int64(3), packed.Nq)

	want := [][]float32{{3, 3}, {1, 1}, {2, 2}}
	for i, w := range want {
		assert.Equal(t, typeutil.Float32ArrayToBytes(w), pb.GetPlaceholders()[0].GetValues()[i],
			"placeholder %d must hold the vector of the %d-th requested ID", i, i)
	}
}

// validData is consumed positionally by ExpandNullVectorsNode, so
// it must follow the request's ID order too, not the query result's PK order.
func TestSearchByPKPack_PreservesInputIDOrderForValidData(t *testing.T) {
	paramtable.Init()

	metadata := mustNewSchemaInfo(searchByPKTestSchema(true))

	// PK ascending 1, 2, 3 where row of PK 1 has a null vector, so the
	// float payload only carries the vectors of PK 2 and PK 3.
	result := searchByPKQueryResult(
		[]int64{1, 2, 3},
		[]float32{2, 2, 3, 3},
		[]bool{false, true, true},
	)

	req := searchByPKRequest([]int64{3, 1, 2})
	input := &SearchRequest{IDs: req.GetIds(), SubSearchRequest: SubSearchRequest{AnnsField: req.SearchParams[0].Value}}
	binding := &frame.ReadBinding{ReadSchema: metadata.CollectionSchema, CollectionID: 42}
	packer, err := input.pkLookup(&boundRead{collection: &CollectionMetadata{Schema: metadata}, ReadBinding: binding})
	require.NoError(t, err)
	packed, err := packLookup(packer).Pack(result, binding)
	require.NoError(t, err)

	// ids are 3, 1, 2 and only PK 1 is null
	assert.Equal(t, []bool{true, false, true}, packed.ValidData)

	pb := &commonpb.PlaceholderGroup{}
	require.NoError(t, proto.Unmarshal(packed.PlaceholderGroup, pb))
	require.Len(t, pb.GetPlaceholders(), 1)
	want := [][]float32{{3, 3}, {2, 2}}
	require.Len(t, pb.GetPlaceholders()[0].GetValues(), len(want))
	for i, w := range want {
		assert.Equal(t, typeutil.Float32ArrayToBytes(w), pb.GetPlaceholders()[0].GetValues()[i])
	}
}

// A search whose IDs all point at rows with a null vector has no vector to
// search with. Search must still succeed: handleIfSearchByPK reports Nq == 0
// and the per-ID validData, and the caller turns that into an empty result
// block per requested ID. Reordering the fetched rows must not lose the
// typed-but-empty vector payload that carries this case.
func TestSearchByPKPack_AllNullVectorsYieldEmptySearch(t *testing.T) {
	paramtable.Init()

	metadata := mustNewSchemaInfo(searchByPKTestSchema(true))

	// Every requested row is null, so the float payload is empty while the
	// oneof itself is still set -- exactly what the query pipeline returns.
	result := searchByPKQueryResult(
		[]int64{1, 2, 3},
		[]float32{},
		[]bool{false, false, false},
	)

	req := searchByPKRequest([]int64{3, 1, 2})
	input := &SearchRequest{IDs: req.GetIds(), SubSearchRequest: SubSearchRequest{AnnsField: req.SearchParams[0].Value}}
	binding := &frame.ReadBinding{ReadSchema: metadata.CollectionSchema, CollectionID: 42}
	packer, err := input.pkLookup(&boundRead{collection: &CollectionMetadata{Schema: metadata}, ReadBinding: binding})
	require.NoError(t, err)
	packed, err := packLookup(packer).Pack(result, binding)
	require.NoError(t, err)

	assert.Equal(t, []bool{false, false, false}, packed.ValidData)
	assert.Equal(t, int64(0), packed.Nq)

	pb := &commonpb.PlaceholderGroup{}
	require.NoError(t, proto.Unmarshal(packed.PlaceholderGroup, pb))
	require.Len(t, pb.GetPlaceholders(), 1)
	assert.Empty(t, pb.GetPlaceholders()[0].GetValues())
}

// searchByPKBM25Schema builds a BM25 collection: int64 PK "id", a nullable
// VARCHAR "text" feeding a BM25 function, and its sparse output "sparse".
func searchByPKBM25Schema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name: "test_collection",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{
				FieldID:    101,
				Name:       "text",
				DataType:   schemapb.DataType_VarChar,
				Nullable:   true,
				TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "64"}, {Key: "enable_analyzer", Value: "true"}},
			},
			{FieldID: 102, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector},
		},
		Functions: []*schemapb.FunctionSchema{
			{
				Name:             "bm25",
				Type:             schemapb.FunctionType_BM25,
				InputFieldNames:  []string{"text"},
				InputFieldIds:    []int64{101},
				OutputFieldNames: []string{"sparse"},
				OutputFieldIds:   []int64{102},
			},
		},
	}
}

// searchByPKBM25QueryResult builds a query result in primary key ascending
// order. Unlike a nullable vector column, a nullable scalar column keeps a
// zero-value slot for every null row, so texts has one entry per row.
func searchByPKBM25QueryResult(pks []int64, texts []string, validData []bool) *milvuspb.QueryResults {
	return &milvuspb.QueryResults{
		Status: merr.Success(),
		FieldsData: []*schemapb.FieldData{
			{
				FieldName: "id",
				FieldId:   100,
				Type:      schemapb.DataType_Int64,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{
							LongData: &schemapb.LongArray{Data: pks},
						},
					},
				},
			},
			{
				FieldName: "text",
				FieldId:   101,
				Type:      schemapb.DataType_VarChar,
				ValidData: validData,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_StringData{
							StringData: &schemapb.StringArray{Data: texts},
						},
					},
				},
			},
		},
	}
}

// A nullable BM25 input column keeps an empty-string slot for a null row. The
// placeholder group must carry only the searchable texts, in request order,
// so that Nq equals the number of true entries in validData -- the contract
// ExpandNullVectorsNode re-expands the result blocks from.
func TestSearchByPKPack_CompactsNullableBM25Text(t *testing.T) {
	paramtable.Init()

	metadata := mustNewSchemaInfo(searchByPKBM25Schema())

	// PK ascending 1, 2, 3 where the row of PK 1 has a null text.
	result := searchByPKBM25QueryResult(
		[]int64{1, 2, 3},
		[]string{"", "text two", "text three"},
		[]bool{false, true, true},
	)

	req := searchByPKRequest([]int64{3, 1, 2})
	req.SearchParams = []*commonpb.KeyValuePair{{Key: AnnsFieldKey, Value: "sparse"}}
	input := &SearchRequest{IDs: req.GetIds(), SubSearchRequest: SubSearchRequest{AnnsField: req.SearchParams[0].Value}}
	binding := &frame.ReadBinding{ReadSchema: metadata.CollectionSchema, CollectionID: 42}
	packer, err := input.pkLookup(&boundRead{collection: &CollectionMetadata{Schema: metadata}, ReadBinding: binding})
	require.NoError(t, err)
	packed, err := packLookup(packer).Pack(result, binding)
	require.NoError(t, err)

	// ids are 3, 1, 2 and only PK 1 is null
	assert.Equal(t, []bool{true, false, true}, packed.ValidData)
	assert.Equal(t, int64(2), packed.Nq)

	pb := &commonpb.PlaceholderGroup{}
	require.NoError(t, proto.Unmarshal(packed.PlaceholderGroup, pb))
	require.Len(t, pb.GetPlaceholders(), 1)
	assert.Equal(t, commonpb.PlaceholderType_VarChar, pb.GetPlaceholders()[0].GetType())
	assert.Equal(t, []string{"text three", "text two"}, funcutil.GetVarCharFromPlaceholder(pb.GetPlaceholders()[0]))
}

func TestSearchByPKPack_AllNullBM25TextYieldsEmptySearch(t *testing.T) {
	paramtable.Init()

	metadata := mustNewSchemaInfo(searchByPKBM25Schema())

	result := searchByPKBM25QueryResult(
		[]int64{1, 2},
		[]string{"", ""},
		[]bool{false, false},
	)

	req := searchByPKRequest([]int64{2, 1})
	req.SearchParams = []*commonpb.KeyValuePair{{Key: AnnsFieldKey, Value: "sparse"}}
	input := &SearchRequest{IDs: req.GetIds(), SubSearchRequest: SubSearchRequest{AnnsField: req.SearchParams[0].Value}}
	binding := &frame.ReadBinding{ReadSchema: metadata.CollectionSchema, CollectionID: 42}
	packer, err := input.pkLookup(&boundRead{collection: &CollectionMetadata{Schema: metadata}, ReadBinding: binding})
	require.NoError(t, err)
	packed, err := packLookup(packer).Pack(result, binding)
	require.NoError(t, err)

	assert.Equal(t, []bool{false, false}, packed.ValidData)
	assert.Equal(t, int64(0), packed.Nq)

	pb := &commonpb.PlaceholderGroup{}
	require.NoError(t, proto.Unmarshal(packed.PlaceholderGroup, pb))
	require.Len(t, pb.GetPlaceholders(), 1)
	assert.Empty(t, pb.GetPlaceholders()[0].GetValues())
}

// Every retry gets an independently mutable Search-by-ID request after the
// non-mutating preflight succeeds.

func TestSearchByPKPrecheckBeforeLookup(t *testing.T) {
	paramtable.Init()
	noVec := searchByPKTestSchema(false)
	noVec.Fields = noVec.Fields[:1]
	multi := searchByPKTestSchema(false)
	multi.Fields = append(multi.Fields, &schemapb.FieldSchema{Name: "other", FieldID: 102, DataType: schemapb.DataType_FloatVector})
	array := searchByPKTestSchema(false)
	array.Fields[1].DataType = schemapb.DataType_ArrayOfVector
	bm25 := searchByPKBM25Schema()
	bm25.Functions[0].InputFieldNames = nil
	noPK := searchByPKTestSchema(false)
	noPK.Fields[0].IsPrimaryKey = false
	varchar := searchByPKTestSchema(false)
	varchar.Fields[0].DataType = schemapb.DataType_VarChar
	base := searchByPKTestSchema(false)
	for _, tc := range []struct {
		schema  *schemapb.CollectionSchema
		field   string
		ids     []int64
		message string
	}{
		{base, "vec", []int64{1, 1}, "duplicate IDs"},
		{noVec, "", []int64{1}, "has no vector field"},
		{multi, "", []int64{1}, "multiple vector fields"},
		{base, "missing", []int64{1}, "vector field not found in schema"},
		{array, "vec", []int64{1}, "array of vector is not supported"},
		{bm25, "sparse", []int64{1}, "BM25 function has no input field"},
		{base, "id", []int64{1}, "not of vector data type"},
		{noPK, "vec", []int64{1}, "pk field"},
		{varchar, "vec", []int64{1}, "primary key is varchar"},
	} {
		t.Run(tc.message, func(t *testing.T) {
			req := searchByPKRequest(tc.ids)
			req.SearchParams[0].Value = tc.field
			input := &SearchRequest{IDs: req.GetIds(), SubSearchRequest: SubSearchRequest{AnnsField: tc.field}}
			packed, err := input.pkLookup(&boundRead{collection: &CollectionMetadata{Schema: mustNewSchemaInfo(tc.schema)}, ReadBinding: &frame.ReadBinding{CollectionID: 42, ReadSchema: tc.schema}})
			require.Nil(t, packed)
			require.ErrorContains(t, err, tc.message)
			require.NotNil(t, req.GetIds())
		})
	}
}
