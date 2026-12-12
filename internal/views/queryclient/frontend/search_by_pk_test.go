package frontend

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/views/queryclient/model"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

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

func TestPackSearchByPKText(t *testing.T) {
	meta := &model.CollectionMeta{CollectionID: 7, DBName: "resolved", Schema: mustNewSchemaInfo(searchByPKBM25Schema())}
	req := searchByPKRequest([]int64{3, 1, 2})
	req.SearchParams = nil
	original := proto.CloneOf(req)
	plan, err := PlanSearchByPK(req, meta)
	require.NoError(t, err)
	require.Equal(t, []string{"id", "text"}, plan.Query.GetOutputFields())
	require.Equal(t, "resolved", plan.Query.GetDbName())
	for _, allNull := range []bool{false, true} {
		texts := []string{"first", "", "third"}
		valid := []bool{true, false, true}
		want := [][]byte{[]byte("third"), []byte("first")}
		if allNull {
			texts = []string{"", "", ""}
			valid = []bool{false, false, false}
			want = nil
		}
		rows := searchByPKBM25QueryResult([]int64{1, 2, 3}, texts, valid)
		packed, err := plan.Pack(rows)
		require.NoError(t, err)
		require.Equal(t, []bool{valid[2], valid[0], valid[1]}, packed.ValidData)
		var group commonpb.PlaceholderGroup
		require.NoError(t, proto.Unmarshal(packed.Request.GetPlaceholderGroup(), &group))
		require.Equal(t, want, group.GetPlaceholders()[0].Values)
		require.EqualValues(t, len(want), packed.Request.Nq)
	}
	require.True(t, proto.Equal(req, original))
}

func TestSearchByPKPreflightErrors(t *testing.T) {
	for _, tc := range []string{"hybrid", "invalid collection hint", "mismatched collection", "duplicate", "no vector", "ambiguous vector", "missing field", "unsupported vector array", "wrong field type", "missing BM25 input", "PK mismatch"} {
		t.Run(tc, func(t *testing.T) {
			s := searchByPKBM25Schema()
			req := searchByPKRequest([]int64{1, 2})
			req.SearchParams = nil
			switch tc {
			case "hybrid":
				req.SubReqs = []*milvuspb.SubSearchRequest{{}}
			case "invalid collection hint":
				req.SearchParams = []*commonpb.KeyValuePair{{Key: CollectionID, Value: "invalid"}}
			case "mismatched collection":
				req.SearchParams = []*commonpb.KeyValuePair{{Key: CollectionID, Value: "100"}}
			case "duplicate":
				req = searchByPKRequest([]int64{1, 1})
			case "no vector":
				s.Functions = nil
				s.Fields = s.Fields[:2]
			case "ambiguous vector":
				s.Fields = append(s.Fields, &schemapb.FieldSchema{Name: "vec", FieldID: 103, DataType: schemapb.DataType_FloatVector})
			case "missing field":
				req.SearchParams = []*commonpb.KeyValuePair{{Key: AnnsFieldKey, Value: "missing"}}
			case "unsupported vector array":
				s.Functions = nil
				s.Fields[2].DataType = schemapb.DataType_ArrayOfVector
				s.Fields[2].ElementType = schemapb.DataType_FloatVector
				req.SearchParams = []*commonpb.KeyValuePair{{Key: AnnsFieldKey, Value: "sparse"}}
			case "wrong field type":
				req.SearchParams = []*commonpb.KeyValuePair{{Key: AnnsFieldKey, Value: "text"}}
			case "missing BM25 input":
				s.Functions[0].InputFieldNames = nil
			case "PK mismatch":
				req.SearchInput = &milvuspb.SearchRequest_Ids{Ids: &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"foo"}}}}}
			}
			_, err := PlanSearchByPK(req, &model.CollectionMeta{CollectionID: 7, Schema: mustNewSchemaInfo(s)})
			require.Error(t, err)
		})
	}
}

func TestSearchByPKMissingRows(t *testing.T) {
	for _, stringPK := range []bool{false, true} {
		s := searchByPKTestSchema(false)
		req := searchByPKRequest([]int64{2, 3})
		rows := searchByPKQueryResult([]int64{2}, []float32{1, 2}, nil)
		if stringPK {
			s.Fields[0].DataType = schemapb.DataType_VarChar
			req.SearchInput = &milvuspb.SearchRequest_Ids{Ids: &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"b", "missing"}}}}}
			rows.FieldsData[0].Type = schemapb.DataType_VarChar
			rows.FieldsData[0].GetScalars().Data = &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"b"}}}
		}
		plan, err := PlanSearchByPK(req, &model.CollectionMeta{Schema: mustNewSchemaInfo(s)})
		require.NoError(t, err)
		_, err = plan.Pack(rows)
		require.ErrorContains(t, err, "missing IDs")
		_, err = plan.Pack(nil)
		require.ErrorIs(t, err, merr.ErrFieldNotFound)
	}
}
