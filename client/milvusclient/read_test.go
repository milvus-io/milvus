package milvusclient

import (
	"context"
	"fmt"
	"math/rand"
	"testing"

	"github.com/samber/lo"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/client/v3/column"
	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/index"
	"github.com/milvus-io/milvus/client/v3/internal/merr"
)

type ReadSuite struct {
	MockSuiteBase

	schema    *entity.Schema
	schemaDyn *entity.Schema
}

func (s *ReadSuite) SetupSuite() {
	s.MockSuiteBase.SetupSuite()
	s.schema = entity.NewSchema().
		WithField(entity.NewField().WithName("ID").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().WithName("Vector").WithDataType(entity.FieldTypeFloatVector).WithDim(128))

	s.schemaDyn = entity.NewSchema().WithDynamicFieldEnabled(true).
		WithField(entity.NewField().WithName("ID").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().WithName("vector").WithDataType(entity.FieldTypeFloatVector).WithDim(128))
}

func (s *ReadSuite) TestSearch() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.Run("success", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		partitionName := fmt.Sprintf("part_%s", s.randString(6))
		s.setupCache(collectionName, s.schema)
		s.mock.EXPECT().Search(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, sr *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
			s.Equal(collectionName, sr.GetCollectionName())
			s.ElementsMatch([]string{partitionName}, sr.GetPartitionNames())

			return &milvuspb.SearchResults{
				Status: merr.Success(),
				Results: &schemapb.SearchResultData{
					NumQueries: 1,
					TopK:       10,
					FieldsData: []*schemapb.FieldData{
						s.getInt64FieldData("ID", []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}),
					},
					Ids: &schemapb.IDs{
						IdField: &schemapb.IDs_IntId{
							IntId: &schemapb.LongArray{
								Data: []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10},
							},
						},
					},
					Scores:  make([]float32, 10),
					Topks:   []int64{10},
					Recalls: []float32{0.9},
				},
			}, nil
		}).Once()

		ap := index.NewCustomAnnParam()
		ap.WithExtraParam("custom_level", 1)
		_, err := s.client.Search(ctx, NewSearchOption(collectionName, 10, []entity.Vector{
			entity.FloatVector(lo.RepeatBy(128, func(_ int) float32 {
				return rand.Float32()
			})),
		}).WithPartitions(partitionName).
			WithFilter("id > {tmpl_id}").
			WithTemplateParam("tmpl_id", 100).
			WithGroupByField("group_by").
			WithSearchParam("ignore_growing", "true").
			WithAnnParam(ap),
		)
		s.NoError(err)
	})

	s.Run("dynamic_schema", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		partitionName := fmt.Sprintf("part_%s", s.randString(6))
		s.setupCache(collectionName, s.schemaDyn)
		s.mock.EXPECT().Search(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, sr *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
			return &milvuspb.SearchResults{
				Status: merr.Success(),
				Results: &schemapb.SearchResultData{
					NumQueries: 1,
					TopK:       2,
					FieldsData: []*schemapb.FieldData{
						s.getInt64FieldData("ID", []int64{1, 2}),
						s.getJSONBytesFieldData("$meta", [][]byte{
							[]byte(`{"A": 123, "B": "456"}`),
							[]byte(`{"B": "abc", "A": 456}`),
						}, true),
					},
					Ids: &schemapb.IDs{
						IdField: &schemapb.IDs_IntId{
							IntId: &schemapb.LongArray{
								Data: []int64{1, 2},
							},
						},
					},
					Scores: make([]float32, 2),
					Topks:  []int64{2},
				},
			}, nil
		}).Once()

		_, err := s.client.Search(ctx, NewSearchOption(collectionName, 10, []entity.Vector{
			entity.FloatVector(lo.RepeatBy(128, func(_ int) float32 {
				return rand.Float32()
			})),
		}).WithPartitions(partitionName))
		s.NoError(err)
	})

	s.Run("bad_result", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		partitionName := fmt.Sprintf("part_%s", s.randString(6))
		s.setupCache(collectionName, s.schema)
		s.mock.EXPECT().Search(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, sr *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
			s.Equal(collectionName, sr.GetCollectionName())
			s.ElementsMatch([]string{partitionName}, sr.GetPartitionNames())

			return &milvuspb.SearchResults{
				Status: merr.Success(),
				Results: &schemapb.SearchResultData{
					NumQueries: 1,
					TopK:       10,
					FieldsData: []*schemapb.FieldData{
						s.getInt64FieldData("ID", []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}),
					},
					Ids: &schemapb.IDs{
						IdField: &schemapb.IDs_IntId{
							IntId: &schemapb.LongArray{
								Data: []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10},
							},
						},
					},
					Scores: make([]float32, 10),
					Topks:  []int64{},
				},
			}, nil
		}).Once()

		ap := index.NewCustomAnnParam()
		ap.WithExtraParam("custom_level", 1)
		rss, err := s.client.Search(ctx, NewSearchOption(collectionName, 10, []entity.Vector{
			entity.FloatVector(lo.RepeatBy(128, func(_ int) float32 {
				return rand.Float32()
			})),
		}).WithPartitions(partitionName).
			WithFilter("id > {tmpl_id}").
			WithTemplateParam("tmpl_id", 100).
			WithGroupByField("group_by").
			WithSearchParam("ignore_growing", "true").
			WithAnnParam(ap),
		)
		s.NoError(err)
		s.Len(rss, 1)
		rs := rss[0]
		s.Error(rs.Err)
	})

	s.Run("failure", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collectionName, s.schemaDyn)

		_, err := s.client.Search(ctx, NewSearchOption(collectionName, 10, []entity.Vector{nonSupportData{}}))
		s.Error(err)

		s.mock.EXPECT().Search(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, sr *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
			return nil, merr.WrapErrServiceInternal("mocked")
		}).Once()

		_, err = s.client.Search(ctx, NewSearchOption(collectionName, 10, []entity.Vector{
			entity.FloatVector(lo.RepeatBy(128, func(_ int) float32 {
				return rand.Float32()
			})),
		}))
		s.Error(err)
	})
}

func (s *ReadSuite) TestParseEmptyNullableStructArrayFromWire() {
	schema := entity.NewSchema().WithField(entity.NewField().
		WithName("clips").
		WithDataType(entity.FieldTypeArray).
		WithElementType(entity.FieldTypeStruct).
		WithNullable(true))
	source := column.NewColumnStructArray("clips", []column.Column{
		column.NewColumnInt64Array("label", nil),
		column.NewColumnFloatVectorArray("embedding", 2, nil),
	})
	source.SetNullable(true)

	wire, err := proto.Marshal(source.FieldData())
	s.Require().NoError(err)
	decoded := &schemapb.FieldData{}
	s.Require().NoError(proto.Unmarshal(wire, decoded))
	for _, subField := range decoded.GetStructArrays().GetFields() {
		s.Empty(subField.GetScalars().GetValidData())
		s.Empty(subField.GetVectors().GetValidData())
	}

	columns, err := s.client.parseSearchResult(schema, []string{"clips"}, []*schemapb.FieldData{decoded}, 0, 0, 0)
	s.Require().NoError(err)
	s.Require().Len(columns, 1)
	s.True(columns[0].Nullable())
	s.Zero(columns[0].Len())
	s.Require().NoError(columns[0].ValidateNullable())
}

func (s *ReadSuite) TestParseEmptyNullableStructArrayWithoutFieldData() {
	schema := entity.NewSchema().WithField(entity.NewField().
		WithName("clips").
		WithDataType(entity.FieldTypeArray).
		WithElementType(entity.FieldTypeStruct).
		WithNullable(true).
		WithStructSchema(entity.NewStructSchema().
			WithField(entity.NewField().WithName("label").WithDataType(entity.FieldTypeInt64)).
			WithField(entity.NewField().WithName("embedding").WithDataType(entity.FieldTypeFloatVector).WithDim(2))))

	columns, err := s.client.parseSearchResult(schema, []string{"clips"}, nil, 0, 0, 0)
	s.Require().NoError(err)
	s.Require().Len(columns, 1)
	s.True(columns[0].Nullable())
	s.Zero(columns[0].Len())
	s.Require().NoError(columns[0].ValidateNullable())
}

func (s *ReadSuite) TestParseEmptyDynamicFieldWithoutFieldData() {
	schema := entity.NewSchema().
		WithDynamicFieldEnabled(true).
		WithField(entity.NewField().
			WithName("$meta").
			WithDataType(entity.FieldTypeJSON).
			WithIsDynamic(true).
			WithNullable(true))

	for _, outputFields := range [][]string{{"$meta"}, {"*"}} {
		columns, err := s.client.parseSearchResult(schema, outputFields, nil, 0, 0, 0)
		s.Require().NoError(err)
		s.Require().Len(columns, 1)
		s.Equal("$meta", columns[0].Name())
		s.Equal(entity.FieldTypeJSON, columns[0].Type())
		s.True(columns[0].Nullable())
		s.Zero(columns[0].Len())
		s.True(columns[0].FieldData().GetIsDynamic())
	}

	columns, err := s.client.parseSearchResult(schema, []string{"color"}, nil, 0, 0, 0)
	s.Require().NoError(err)
	s.Require().Len(columns, 1)
	s.Equal("color", columns[0].Name())
	s.True(columns[0].Nullable())
	s.Zero(columns[0].Len())
}

func (s *ReadSuite) TestHandleSearchResultSlicesCompactNullableFields() {
	schema := entity.NewSchema().
		WithField(entity.NewField().WithName("ID").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().WithName("age").WithDataType(entity.FieldTypeInt64).WithNullable(true))
	age := s.getInt64FieldData("age", []int64{10, 40})
	age.GetScalars().ValidData = []bool{true, false, false, true}
	resp := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			NumQueries: 2,
			Topks:      []int64{2, 2},
			Scores:     []float32{0.4, 0.3, 0.2, 0.1},
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4}},
				},
			},
			FieldsData: []*schemapb.FieldData{age},
		},
	}

	results, err := s.client.handleSearchResult(schema, []string{"age"}, 2, resp)
	s.Require().NoError(err)
	s.Require().Len(results, 2)
	for _, result := range results {
		s.Require().NoError(result.Err)
		s.Require().Len(result.Fields, 1)
		s.Equal(2, result.Fields[0].Len())
	}

	value, err := results[0].Fields[0].Get(0)
	s.Require().NoError(err)
	s.EqualValues(10, value)
	isNull, err := results[0].Fields[0].IsNull(1)
	s.Require().NoError(err)
	s.True(isNull)
	isNull, err = results[1].Fields[0].IsNull(0)
	s.Require().NoError(err)
	s.True(isNull)
	value, err = results[1].Fields[0].Get(1)
	s.Require().NoError(err)
	s.EqualValues(40, value)
}

func (s *ReadSuite) TestHandleSearchResultPreservesNullableGeometryRows() {
	schema := entity.NewSchema().
		WithField(entity.NewField().WithName("ID").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().WithName("location").WithDataType(entity.FieldTypeGeometry).WithNullable(true))
	location := s.getGeometryWktFieldData("location", []string{"POINT (1 2)"})
	location.GetScalars().ValidData = []bool{false, true}
	resp := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			Topks:      []int64{2},
			Scores:     []float32{0.2, 0.1},
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 2}},
				},
			},
			FieldsData: []*schemapb.FieldData{location},
		},
	}

	results, err := s.client.handleSearchResult(schema, []string{"location"}, 1, resp)
	s.Require().NoError(err)
	s.Require().Len(results, 1)
	s.Require().NoError(results[0].Err)
	s.Require().Len(results[0].Fields, 1)
	s.Equal(2, results[0].Fields[0].Len())
	isNull, err := results[0].Fields[0].IsNull(0)
	s.Require().NoError(err)
	s.True(isNull)
	value, err := results[0].Fields[0].GetAsString(1)
	s.Require().NoError(err)
	s.Equal("POINT (1 2)", value)
}

func (s *ReadSuite) TestHandleSearchResultSharesDynamicProjectionBase() {
	resp := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			Topks:      []int64{2},
			Scores:     []float32{0.2, 0.1},
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 2}},
				},
			},
			FieldsData: []*schemapb.FieldData{
				s.getJSONBytesFieldData("$meta", [][]byte{
					[]byte(`{"color": "red", "price": 10}`),
					[]byte(`{"color": "blue", "price": 20}`),
				}, true),
			},
		},
	}

	results, err := s.client.handleSearchResult(s.schemaDyn, []string{"color", "price"}, 1, resp)
	s.Require().NoError(err)
	s.Require().Len(results, 1)
	s.Require().NoError(results[0].Err)
	s.Require().Len(results[0].Fields, 2)
	color, ok := results[0].Fields[0].(*column.ColumnDynamic)
	s.Require().True(ok)
	price, ok := results[0].Fields[1].(*column.ColumnDynamic)
	s.Require().True(ok)
	s.Same(color.ColumnJSONBytes, price.ColumnJSONBytes)
}

func (s *ReadSuite) TestHandleSearchResultRejectsTruncatedFieldData() {
	resp := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			NumQueries: 2,
			Topks:      []int64{1, 1},
			Scores:     []float32{0.2, 0.1},
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 2}},
				},
			},
			FieldsData: []*schemapb.FieldData{
				s.getInt64FieldData("ID", []int64{1}),
			},
		},
	}

	results, err := s.client.handleSearchResult(s.schema, []string{"ID"}, 2, resp)
	s.Require().NoError(err)
	s.Require().Len(results, 2)
	s.Error(results[0].Err)
	s.Error(results[1].Err)
}

// TestSearch_TextMatch tests the text match search functionality.
// It tests the minimum_should_match parameter in the expression.
func (s *ReadSuite) TestSearch_TextMatch() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.Run("min_should_match_in_expr", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collectionName, s.schema)

		s.mock.EXPECT().Search(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, sr *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
			// ensure the expression contains minimum_should_match and both fields
			s.Contains(sr.GetDsl(), "minimum_should_match=2")
			s.Contains(sr.GetDsl(), "text_match(")
			return &milvuspb.SearchResults{
				Status: merr.Success(),
				Results: &schemapb.SearchResultData{
					NumQueries: 1,
					TopK:       1,
					FieldsData: []*schemapb.FieldData{
						s.getInt64FieldData("ID", []int64{1}),
					},
					Ids:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}},
					Scores: []float32{0.1},
					Topks:  []int64{1},
				},
			}, nil
		}).Once()

		q := "artificial intelligence"
		expr := "text_match(title, \"" + q + "\", minimum_should_match=2) OR text_match(document_text, \"" + q + "\", minimum_should_match=2)"
		vectors := []entity.Vector{entity.Text(q)}
		_, err := s.client.Search(ctx, NewSearchOption(collectionName, 5, vectors).
			WithANNSField("text_sparse_vector").
			WithFilter(expr).
			WithOutputFields("ID"))
		s.NoError(err)
	})
}

func (s *ReadSuite) TestHybridSearch() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.Run("success", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		partitionName := fmt.Sprintf("part_%s", s.randString(6))
		s.setupCache(collectionName, s.schema)

		s.mock.EXPECT().HybridSearch(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, hsr *milvuspb.HybridSearchRequest) (*milvuspb.SearchResults, error) {
			s.Equal(collectionName, hsr.GetCollectionName())
			s.ElementsMatch([]string{partitionName}, hsr.GetPartitionNames())
			s.ElementsMatch([]string{"*"}, hsr.GetOutputFields())
			return &milvuspb.SearchResults{
				Status: merr.Success(),
				Results: &schemapb.SearchResultData{
					NumQueries: 1,
					TopK:       2,
					FieldsData: []*schemapb.FieldData{
						s.getInt64FieldData("ID", []int64{1, 2}),
						s.getJSONBytesFieldData("$meta", [][]byte{
							[]byte(`{"A": 123, "B": "456"}`),
							[]byte(`{"B": "abc", "A": 456}`),
						}, true),
					},
					Ids: &schemapb.IDs{
						IdField: &schemapb.IDs_IntId{
							IntId: &schemapb.LongArray{
								Data: []int64{1, 2},
							},
						},
					},
					Scores: make([]float32, 2),
					Topks:  []int64{2},
				},
			}, nil
		}).Once()

		_, err := s.client.HybridSearch(ctx, NewHybridSearchOption(collectionName, 5, NewAnnRequest("vector", 10, entity.FloatVector(lo.RepeatBy(128, func(_ int) float32 {
			return rand.Float32()
		}))).WithFilter("ID > 100"), NewAnnRequest("vector", 10, entity.FloatVector(lo.RepeatBy(128, func(_ int) float32 {
			return rand.Float32()
		})))).WithConsistencyLevel(entity.ClStrong).WithPartitons(partitionName).WithReranker(NewRRFReranker()).WithOutputFields("*"))
		s.NoError(err)
	})

	s.Run("failure", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collectionName, s.schemaDyn)

		_, err := s.client.HybridSearch(ctx, NewHybridSearchOption(collectionName, 5, NewAnnRequest("vector", 10, nonSupportData{})))
		s.Error(err)

		s.mock.EXPECT().HybridSearch(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, hsr *milvuspb.HybridSearchRequest) (*milvuspb.SearchResults, error) {
			return nil, merr.WrapErrServiceInternal("mocked")
		}).Once()

		_, err = s.client.HybridSearch(ctx, NewHybridSearchOption(collectionName, 5, NewAnnRequest("vector", 10, entity.FloatVector(lo.RepeatBy(128, func(_ int) float32 {
			return rand.Float32()
		}))).WithFilter("ID > 100"), NewAnnRequest("vector", 10, entity.FloatVector(lo.RepeatBy(128, func(_ int) float32 {
			return rand.Float32()
		})))))
		s.Error(err)
	})
}

func (s *ReadSuite) TestQuery() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.Run("success", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		partitionName := fmt.Sprintf("part_%s", s.randString(6))
		s.setupCache(collectionName, s.schema)

		s.mock.EXPECT().Query(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, qr *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
			s.Equal(collectionName, qr.GetCollectionName())

			return &milvuspb.QueryResults{}, nil
		}).Once()

		rs, err := s.client.Query(ctx, NewQueryOption(collectionName).WithPartitions(partitionName))
		s.NoError(err)
		s.NotNil(rs.sch)
	})

	s.Run("empty nullable struct array", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		structSchema := entity.NewStructSchema().
			WithField(entity.NewField().WithName("label").WithDataType(entity.FieldTypeInt64)).
			WithField(entity.NewField().WithName("embedding").WithDataType(entity.FieldTypeFloatVector).WithDim(2))
		schema := entity.NewSchema().
			WithField(entity.NewField().WithName("ID").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
			WithField(entity.NewField().
				WithName("clips").
				WithDataType(entity.FieldTypeArray).
				WithElementType(entity.FieldTypeStruct).
				WithNullable(true).
				WithStructSchema(structSchema))
		s.setupCache(collectionName, schema)

		s.mock.EXPECT().Query(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, qr *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
			s.Equal([]string{"clips"}, qr.GetOutputFields())
			return &milvuspb.QueryResults{}, nil
		}).Once()

		rs, err := s.client.Query(ctx, NewQueryOption(collectionName).
			WithFilter("ID < 0").
			WithOutputFields("clips"))
		s.Require().NoError(err)
		clips := rs.GetColumn("clips")
		s.Require().NotNil(clips)
		s.True(clips.Nullable())
		s.Zero(clips.Len())
		s.Require().NoError(clips.ValidateNullable())
	})

	s.Run("empty nullable struct array sub-field", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		structSchema := entity.NewStructSchema().
			WithField(entity.NewField().WithName("label").WithDataType(entity.FieldTypeInt64)).
			WithField(entity.NewField().WithName("embedding").WithDataType(entity.FieldTypeFloatVector).WithDim(2))
		schema := entity.NewSchema().
			WithField(entity.NewField().WithName("ID").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
			WithField(entity.NewField().
				WithName("clips").
				WithDataType(entity.FieldTypeArray).
				WithElementType(entity.FieldTypeStruct).
				WithNullable(true).
				WithStructSchema(structSchema))
		s.setupCache(collectionName, schema)

		s.mock.EXPECT().Query(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, qr *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
			s.Equal([]string{"clips[label]"}, qr.GetOutputFields())
			return &milvuspb.QueryResults{}, nil
		}).Once()

		rs, err := s.client.Query(ctx, NewQueryOption(collectionName).
			WithFilter("ID < 0").
			WithOutputFields("clips[label]"))
		s.Require().NoError(err)
		clips := rs.GetColumn("clips")
		s.Require().NotNil(clips)
		s.True(clips.Nullable())
		s.Zero(clips.Len())
		s.Require().NoError(clips.ValidateNullable())
		s.Require().Len(clips.FieldData().GetStructArrays().GetFields(), 1)
		s.Equal("label", clips.FieldData().GetStructArrays().GetFields()[0].GetFieldName())
	})

	s.Run("empty dynamic field", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		schema := entity.NewSchema().WithDynamicFieldEnabled(true).
			WithField(entity.NewField().WithName("ID").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true))
		s.setupCache(collectionName, schema)

		s.mock.EXPECT().Query(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, qr *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
			s.Equal([]string{"dynamic_key"}, qr.GetOutputFields())
			return &milvuspb.QueryResults{}, nil
		}).Once()

		rs, err := s.client.Query(ctx, NewQueryOption(collectionName).
			WithFilter("ID < 0").
			WithOutputFields("dynamic_key"))
		s.Require().NoError(err)
		dynamic := rs.GetColumn("dynamic_key")
		s.Require().NotNil(dynamic)
		s.Zero(dynamic.Len())
	})

	s.Run("bad_request", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collectionName, s.schema)

		_, err := s.client.Query(ctx, NewQueryOption(collectionName).WithFilter("id > {tmpl_id}").WithTemplateParam("tmpl_id", struct{}{}))
		s.Error(err)
	})
}

func (s *ReadSuite) TestSearchHighlightAndSessionTs() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	collectionName := fmt.Sprintf("coll_%s", s.randString(6))
	s.setupCache(collectionName, s.schema)

	s.mock.EXPECT().Search(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, sr *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
		// highlighter must ride the request
		s.NotNil(sr.GetHighlighter())
		s.Equal(commonpb.HighlightType_Lexical, sr.GetHighlighter().GetType())
		return &milvuspb.SearchResults{
			Status:         merr.Success(),
			CollectionName: collectionName,
			SessionTs:      10086,
			Results: &schemapb.SearchResultData{
				NumQueries: 1,
				TopK:       3,
				FieldsData: []*schemapb.FieldData{
					s.getInt64FieldData("ID", []int64{1, 2, 3}),
				},
				Ids: &schemapb.IDs{
					IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{
							Data: []int64{1, 2, 3},
						},
					},
				},
				Scores: make([]float32, 3),
				Topks:  []int64{3},
				HighlightResults: []*commonpb.HighlightResult{
					{
						FieldName: "text",
						Datas: []*commonpb.HighlightData{
							{Fragments: []string{"a<b>b</b>"}, Scores: []float32{0.9}},
							{Fragments: []string{"c<b>d</b>"}, Scores: []float32{0.8}},
							{Fragments: []string{"e<b>f</b>"}, Scores: []float32{0.7}},
						},
					},
				},
			},
		}, nil
	}).Once()

	rss, err := s.client.Search(ctx, NewSearchOption(collectionName, 10, []entity.Vector{
		entity.FloatVector(lo.RepeatBy(128, func(_ int) float32 { return rand.Float32() })),
	}).WithANNSField("Vector").WithHighlighter(entity.NewLexicalHighlighter()))
	s.Require().NoError(err)
	s.Len(rss, 1)
	rs := rss[0]
	s.Equal(uint64(10086), rs.SessionTs)
	s.Len(rs.HighlightResults, 1)
	hl := rs.HighlightResults[0]
	s.Equal("text", hl.FieldName)
	s.Len(hl.Datas, 3)
	s.Equal([]string{"a<b>b</b>"}, hl.Datas[0].Fragments)
	s.Equal(float32(0.9), hl.Datas[0].Scores[0])
	s.Equal([]string{"e<b>f</b>"}, hl.Datas[2].Fragments)

	// slicing carries highlight rows and the session ts
	sliced := rs.Slice(1, 3)
	s.Equal(uint64(10086), sliced.SessionTs)
	s.Len(sliced.HighlightResults, 1)
	s.Len(sliced.HighlightResults[0].Datas, 2)
	s.Equal([]string{"c<b>d</b>"}, sliced.HighlightResults[0].Datas[0].Fragments)
	s.Equal([]string{"e<b>f</b>"}, sliced.HighlightResults[0].Datas[1].Fragments)
}

func (s *ReadSuite) TestSearchHighlightMultiQuery() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	collectionName := fmt.Sprintf("coll_%s", s.randString(6))
	s.setupCache(collectionName, s.schema)

	s.mock.EXPECT().Search(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, sr *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
		return &milvuspb.SearchResults{
			Status:         merr.Success(),
			CollectionName: collectionName,
			Results: &schemapb.SearchResultData{
				NumQueries: 2,
				TopK:       3,
				FieldsData: []*schemapb.FieldData{
					s.getInt64FieldData("ID", []int64{1, 2, 3}),
				},
				Ids: &schemapb.IDs{
					IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{
							Data: []int64{1, 2, 3},
						},
					},
				},
				Scores: make([]float32, 3),
				Topks:  []int64{2, 1},
				HighlightResults: []*commonpb.HighlightResult{
					{
						FieldName: "text",
						Datas: []*commonpb.HighlightData{
							{Fragments: []string{"q0h0"}, Scores: []float32{0.9}},
							{Fragments: []string{"q0h1"}, Scores: []float32{0.8}},
							{Fragments: []string{"q1h0"}, Scores: []float32{0.7}},
						},
					},
				},
			},
		}, nil
	}).Once()

	rss, err := s.client.Search(ctx, NewSearchOption(collectionName, 10, []entity.Vector{
		entity.FloatVector(lo.RepeatBy(128, func(_ int) float32 { return rand.Float32() })),
		entity.FloatVector(lo.RepeatBy(128, func(_ int) float32 { return rand.Float32() })),
	}).WithANNSField("Vector").WithHighlighter(entity.NewLexicalHighlighter()))
	s.Require().NoError(err)
	s.Len(rss, 2)

	// query 0 covers hits 0..2, query 1 covers hit 2
	s.Len(rss[0].HighlightResults, 1)
	s.Len(rss[0].HighlightResults[0].Datas, 2)
	s.Equal([]string{"q0h0"}, rss[0].HighlightResults[0].Datas[0].Fragments)
	s.Equal([]string{"q0h1"}, rss[0].HighlightResults[0].Datas[1].Fragments)

	s.Len(rss[1].HighlightResults, 1)
	s.Len(rss[1].HighlightResults[0].Datas, 1)
	s.Equal([]string{"q1h0"}, rss[1].HighlightResults[0].Datas[0].Fragments)
}

func (s *ReadSuite) TestQuerySessionTs() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	collectionName := fmt.Sprintf("coll_%s", s.randString(6))
	s.setupCache(collectionName, s.schema)

	s.mock.EXPECT().Query(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, qr *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
		return &milvuspb.QueryResults{
			Status:    merr.Success(),
			SessionTs: 2024,
			FieldsData: []*schemapb.FieldData{
				s.getInt64FieldData("ID", []int64{1, 2}),
			},
		}, nil
	}).Once()

	rs, err := s.client.Query(ctx, NewQueryOption(collectionName).WithFilter("ID > 0"))
	s.Require().NoError(err)
	s.Equal(uint64(2024), rs.SessionTs)
}

func (s *ReadSuite) TestQueryEscapesVarCharIDs() {
	for _, tc := range []struct {
		name string
		pk   string
		expr string
	}{
		{"plain", "abc", `ID in ["abc","other"]`},
		{"double_quote", `a"b`, `ID in ["a\"b","other"]`},
		{"trailing_backslash", `a\`, `ID in ["a\\","other"]`},
		{"literal_escape", `a\n`, `ID in ["a\\n","other"]`},
		{"newline", "a\nb", `ID in ["a\nb","other"]`},
		{"unicode", "a中文", `ID in ["a中文","other"]`},
		{"single_quote", "a'b", `ID in ["a'b","other"]`},
		{"backslash_quote", `a\"b`, `ID in ["a\\\"b","other"]`},
		{"empty_string", "", `ID in ["","other"]`},
	} {
		s.Run(tc.name, func() {
			ctx := context.Background()
			collectionName := s.randString(6)
			schema := entity.NewSchema().WithName(collectionName).
				WithField(entity.NewField().WithName("ID").WithDataType(entity.FieldTypeVarChar).WithIsPrimaryKey(true).WithMaxLength(64))
			s.setupCache(collectionName, schema)
			ids := column.NewColumnVarChar("ID", []string{tc.pk, "other"})
			s.mock.EXPECT().Query(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
				s.Equal(tc.expr, req.GetExpr())
				return &milvuspb.QueryResults{
					Status:       merr.Success(),
					OutputFields: []string{"ID"},
					FieldsData:   []*schemapb.FieldData{s.getVarcharFieldData("ID", []string{tc.pk, "other"})},
				}, nil
			}).Twice()

			// Reusing the same column must not quote its values a second time.
			for range 2 {
				rs, err := s.client.Query(ctx, NewQueryOption(collectionName).WithIDs(ids).WithOutputFields("ID"))
				s.Require().NoError(err)
				s.Equal(2, rs.ResultCount)
				pk, err := rs.GetColumn("ID").Get(0)
				s.Require().NoError(err)
				s.Equal(tc.pk, pk)
				s.Equal([]string{tc.pk, "other"}, ids.Data())
			}
		})
	}
}

type wrappedSearchOption struct {
	SearchOption
}

type cachedSearchOption struct {
	req *milvuspb.SearchRequest
}

func (o *cachedSearchOption) Request() (*milvuspb.SearchRequest, error) {
	return o.req, nil
}

type cachedQueryOption struct {
	req *milvuspb.QueryRequest
}

func (o *cachedQueryOption) Request() (*milvuspb.QueryRequest, error) {
	return o.req, nil
}

type cachedHybridSearchOption struct {
	req *milvuspb.HybridSearchRequest
}

func (o *cachedHybridSearchOption) HybridRequest() (*milvuspb.HybridSearchRequest, error) {
	return o.req, nil
}

func (s *ReadSuite) TestExplainResults() {
	ctx := context.Background()

	s.Run("search_multi_nq_zero_nq_and_custom_wrapper", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collectionName, s.schema)

		s.mock.EXPECT().Search(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, sr *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
			params := entity.KvPairsMap(sr.GetSearchParams())
			s.Equal("summary", params[spExplain])
			_, hasFormat := params[spExplainFormat]
			s.False(hasFormat)
			return &milvuspb.SearchResults{
				Status: merr.Success(),
				Explain: &milvuspb.ExplainResult{
					Format: "text",
					Text:   "query (segments=2, rows_total=100)\n",
				},
				Results: &schemapb.SearchResultData{
					NumQueries: 2,
					TopK:       1,
					Topks:      []int64{1, 1},
					Scores:     []float32{0.9, 0.8},
					Ids: &schemapb.IDs{
						IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2}}},
					},
				},
			}, nil
		}).Once()

		vec := entity.FloatVector(make([]float32, 128))
		// Public SearchOption wrapper works cleanly and empty ExplainOption defaults to summary.
		wrapped := wrappedSearchOption{SearchOption: NewSearchOption(collectionName, 1, []entity.Vector{vec, vec})}
		rs, explainOut, err := s.client.SearchWithExplain(ctx, wrapped, ExplainOption{})
		s.Require().NoError(err)
		s.Len(rs, 2)
		s.Require().NotNil(explainOut)
		s.Equal(ExplainFormatText, explainOut.Format)
		s.Equal("query (segments=2, rows_total=100)\n", explainOut.Text)

		// nq == 0 response still delivers request-level ExplainResult.
		s.mock.EXPECT().Search(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, sr *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
			params := entity.KvPairsMap(sr.GetSearchParams())
			s.Equal("detail", params[spExplain])
			s.Equal("json", params[spExplainFormat])
			return &milvuspb.SearchResults{
				Status: merr.Success(),
				Explain: &milvuspb.ExplainResult{
					Format: "json",
					Text:   `{"level":"detail","segments":0,"rows_total":0}`,
				},
				Results: &schemapb.SearchResultData{
					NumQueries: 0,
					TopK:       0,
				},
			}, nil
		}).Once()

		zeroRs, zeroNqOut, err := s.client.SearchWithExplain(ctx, NewSearchOption(collectionName, 1, nil), ExplainOption{
			Level:  ExplainLevelDetail,
			Format: ExplainFormatJSON,
		})
		s.Require().NoError(err)
		s.Empty(zeroRs)
		s.Require().NotNil(zeroNqOut)
		s.Equal(ExplainFormatJSON, zeroNqOut.Format)
		s.JSONEq(`{"level":"detail","segments":0,"rows_total":0}`, zeroNqOut.Text)
	})

	s.Run("hybrid_search_outer_rank_params_only", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collectionName, s.schema)

		s.mock.EXPECT().HybridSearch(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, hsr *milvuspb.HybridSearchRequest) (*milvuspb.SearchResults, error) {
			rankParams := entity.KvPairsMap(hsr.GetRankParams())
			s.Equal("detail", rankParams[spExplain])
			s.Equal("json", rankParams[spExplainFormat])

			subParams := entity.KvPairsMap(hsr.GetRequests()[0].GetSearchParams())
			_, subHasExplain := subParams[spExplain]
			_, subHasFormat := subParams[spExplainFormat]
			s.False(subHasExplain)
			s.False(subHasFormat)

			return &milvuspb.SearchResults{
				Status: merr.Success(),
				Explain: &milvuspb.ExplainResult{
					Format: "json",
					Text:   `{"level":"detail","segments":1}`,
				},
				Results: &schemapb.SearchResultData{
					NumQueries: 1,
					TopK:       1,
					Topks:      []int64{1},
					Scores:     []float32{0.5},
					Ids: &schemapb.IDs{
						IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{7}}},
					},
				},
			}, nil
		}).Once()

		vec := entity.FloatVector(make([]float32, 128))
		opt := NewHybridSearchOption(collectionName, 1, NewAnnRequest("Vector", 1, vec))
		rs, hybridOut, err := s.client.HybridSearchWithExplain(ctx, opt, ExplainOption{
			Level:  ExplainLevelDetail,
			Format: ExplainFormatJSON,
		})
		s.Require().NoError(err)
		s.Len(rs, 1)
		s.Require().NotNil(hybridOut)
		s.Equal(ExplainFormatJSON, hybridOut.Format)
		s.JSONEq(`{"level":"detail","segments":1}`, hybridOut.Text)

		// Reusing the same option for a non-explain call does not carry explain params.
		req, err := opt.HybridRequest()
		s.Require().NoError(err)
		_, stillHasExplain := entity.KvPairsMap(req.GetRankParams())[spExplain]
		s.False(stillHasExplain)
	})

	s.Run("query_get_nil_explain_and_error", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collectionName, s.schema)

		s.mock.EXPECT().Query(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, qr *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
			params := entity.KvPairsMap(qr.GetQueryParams())
			s.Equal("detail", params[spExplain])
			return &milvuspb.QueryResults{
				Status: merr.Success(),
				Explain: &milvuspb.ExplainResult{
					Format: "text",
					Text:   "query (segments=1, rows_total=10)\n",
				},
				FieldsData: []*schemapb.FieldData{
					s.getInt64FieldData("ID", []int64{1}),
				},
			}, nil
		}).Once()

		opt := NewQueryOption(collectionName).
			WithFilter("ID > 0").
			WithOutputFields("ID")
		rs, queryOut, err := s.client.QueryWithExplain(ctx, opt, ExplainOption{Level: ExplainLevelDetail})
		s.Require().NoError(err)
		s.Equal(1, rs.Len())
		s.Require().NotNil(queryOut)
		s.Equal(ExplainFormatText, queryOut.Format)
		s.Equal("query (segments=1, rows_total=10)\n", queryOut.Text)

		// Older server returning nil Explain produces a nil *ExplainResult.
		s.mock.EXPECT().Query(mock.Anything, mock.Anything).Return(&milvuspb.QueryResults{
			Status:     merr.Success(),
			FieldsData: []*schemapb.FieldData{s.getInt64FieldData("ID", []int64{1})},
		}, nil).Once()
		_, getOut, err := s.client.GetWithExplain(ctx, opt, ExplainOption{Level: ExplainLevelSummary})
		s.Require().NoError(err)
		s.Nil(getOut)

		// RPC failure returns nil *ExplainResult.
		s.mock.EXPECT().Query(mock.Anything, mock.Anything).Return(nil, merr.WrapErrParameterInvalidMsg("strict hint miss")).Once()
		_, errOut, err := s.client.QueryWithExplain(ctx, opt, ExplainOption{Level: ExplainLevelSummary})
		s.Error(err)
		s.Nil(errOut)
	})

	s.Run("cached_custom_option_not_mutated_by_explain", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collectionName, s.schema)
		vec := entity.FloatVector(make([]float32, 128))

		// Search: explain call must not mutate cached *SearchRequest.
		searchReq, err := NewSearchOption(collectionName, 1, []entity.Vector{vec}).Request()
		s.Require().NoError(err)
		cachedSearch := &cachedSearchOption{req: searchReq}

		s.mock.EXPECT().Search(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, sr *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
			params := entity.KvPairsMap(sr.GetSearchParams())
			s.Equal("detail", params[spExplain])
			s.Equal("json", params[spExplainFormat])
			return &milvuspb.SearchResults{
				Status:  merr.Success(),
				Explain: &milvuspb.ExplainResult{Format: "json", Text: `{}`},
				Results: &schemapb.SearchResultData{NumQueries: 0},
			}, nil
		}).Once()
		_, explainOut, err := s.client.SearchWithExplain(ctx, cachedSearch, ExplainOption{Level: ExplainLevelDetail, Format: ExplainFormatJSON})
		s.Require().NoError(err)
		s.Require().NotNil(explainOut)
		_, leaked := entity.KvPairsMap(searchReq.GetSearchParams())[spExplain]
		s.False(leaked)

		s.mock.EXPECT().Search(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, sr *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
			params := entity.KvPairsMap(sr.GetSearchParams())
			_, hasExplain := params[spExplain]
			_, hasFormat := params[spExplainFormat]
			s.False(hasExplain)
			s.False(hasFormat)
			return &milvuspb.SearchResults{
				Status:  merr.Success(),
				Results: &schemapb.SearchResultData{NumQueries: 0},
			}, nil
		}).Once()
		_, err = s.client.Search(ctx, cachedSearch)
		s.Require().NoError(err)

		// Query: explain call must not mutate cached *QueryRequest.
		queryReq, err := NewQueryOption(collectionName).WithFilter("ID > 0").WithOutputFields("ID").Request()
		s.Require().NoError(err)
		cachedQuery := &cachedQueryOption{req: queryReq}

		s.mock.EXPECT().Query(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, qr *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
			params := entity.KvPairsMap(qr.GetQueryParams())
			s.Equal("summary", params[spExplain])
			return &milvuspb.QueryResults{
				Status:  merr.Success(),
				Explain: &milvuspb.ExplainResult{Format: "text", Text: "query\n"},
			}, nil
		}).Once()
		_, qExplain, err := s.client.QueryWithExplain(ctx, cachedQuery, ExplainOption{Level: ExplainLevelSummary})
		s.Require().NoError(err)
		s.Require().NotNil(qExplain)
		_, leaked = entity.KvPairsMap(queryReq.GetQueryParams())[spExplain]
		s.False(leaked)

		s.mock.EXPECT().Query(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, qr *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
			_, hasExplain := entity.KvPairsMap(qr.GetQueryParams())[spExplain]
			s.False(hasExplain)
			return &milvuspb.QueryResults{Status: merr.Success()}, nil
		}).Once()
		_, err = s.client.Query(ctx, cachedQuery)
		s.Require().NoError(err)

		// HybridSearch: explain call must not mutate cached *HybridSearchRequest.
		hybridReq, err := NewHybridSearchOption(collectionName, 1, NewAnnRequest("Vector", 1, vec)).HybridRequest()
		s.Require().NoError(err)
		cachedHybrid := &cachedHybridSearchOption{req: hybridReq}

		s.mock.EXPECT().HybridSearch(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, hsr *milvuspb.HybridSearchRequest) (*milvuspb.SearchResults, error) {
			params := entity.KvPairsMap(hsr.GetRankParams())
			s.Equal("detail", params[spExplain])
			return &milvuspb.SearchResults{
				Status:  merr.Success(),
				Explain: &milvuspb.ExplainResult{Format: "text", Text: "hybrid\n"},
				Results: &schemapb.SearchResultData{NumQueries: 0},
			}, nil
		}).Once()
		_, hExplain, err := s.client.HybridSearchWithExplain(ctx, cachedHybrid, ExplainOption{Level: ExplainLevelDetail})
		s.Require().NoError(err)
		s.Require().NotNil(hExplain)
		_, leaked = entity.KvPairsMap(hybridReq.GetRankParams())[spExplain]
		s.False(leaked)

		s.mock.EXPECT().HybridSearch(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, hsr *milvuspb.HybridSearchRequest) (*milvuspb.SearchResults, error) {
			_, hasExplain := entity.KvPairsMap(hsr.GetRankParams())[spExplain]
			s.False(hasExplain)
			return &milvuspb.SearchResults{
				Status:  merr.Success(),
				Results: &schemapb.SearchResultData{NumQueries: 0},
			}, nil
		}).Once()
		_, err = s.client.HybridSearch(ctx, cachedHybrid)
		s.Require().NoError(err)
	})

	s.Run("invalid_explain_level_rejected_before_rpc", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		vec := entity.FloatVector(make([]float32, 128))

		for _, bad := range []ExplainLevel{"false", "true", "default", "invalid"} {
			_, explainOut, err := s.client.SearchWithExplain(ctx, NewSearchOption(collectionName, 1, []entity.Vector{vec}), ExplainOption{Level: bad})
			s.Error(err)
			s.Nil(explainOut)

			_, explainOut, err = s.client.HybridSearchWithExplain(ctx, NewHybridSearchOption(collectionName, 1, NewAnnRequest("Vector", 1, vec)), ExplainOption{Level: bad})
			s.Error(err)
			s.Nil(explainOut)

			_, explainOut, err = s.client.QueryWithExplain(ctx, NewQueryOption(collectionName).WithFilter("ID > 0"), ExplainOption{Level: bad})
			s.Error(err)
			s.Nil(explainOut)

			_, explainOut, err = s.client.GetWithExplain(ctx, NewQueryOption(collectionName).WithFilter("ID in [1]"), ExplainOption{Level: bad})
			s.Error(err)
			s.Nil(explainOut)
		}
	})
}

func TestRead(t *testing.T) {
	suite.Run(t, new(ReadSuite))
}
