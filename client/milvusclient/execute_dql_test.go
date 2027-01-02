package milvusclient

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/internal/merr"
)

type ExecuteDQLSuite struct {
	MockSuiteBase

	schema *entity.Schema
}

func (s *ExecuteDQLSuite) SetupSuite() {
	s.MockSuiteBase.SetupSuite()
	s.schema = entity.NewSchema().
		WithField(entity.NewField().WithName("ID").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().WithName("Vector").WithDataType(entity.FieldTypeFloatVector).WithDim(128))
}

func (s *ExecuteDQLSuite) searchResults(ids []int64) *milvuspb.SearchResults {
	return &milvuspb.SearchResults{
		Status: merr.Success(),
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       int64(len(ids)),
			FieldsData: []*schemapb.FieldData{
				s.getInt64FieldData("ID", ids),
			},
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: ids},
				},
			},
			Scores: make([]float32, len(ids)),
			Topks:  []int64{int64(len(ids))},
		},
	}
}

func (s *ExecuteDQLSuite) randomVector() entity.Vector {
	return entity.FloatVector(make([]float32, 128))
}

func TestExecuteDQL(t *testing.T) {
	suite.Run(t, new(ExecuteDQLSuite))
}

func (s *ExecuteDQLSuite) TestExecuteDQL() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.Run("success", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collectionName, s.schema)

		s.mock.EXPECT().ExecuteDQL(mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, req *milvuspb.ExecuteDQLRequest) (*milvuspb.ExecuteDQLResponse, error) {
				s.Len(req.GetRequests(), 2)
				s.Equal(uint32(2), req.GetMaxConcurrency())
				s.NotNil(req.TimeoutMs)
				s.Equal(int64(3000), *req.TimeoutMs)
				for _, sr := range req.GetRequests() {
					s.Equal(collectionName, sr.GetSearch().GetCollectionName())
				}
				return &milvuspb.ExecuteDQLResponse{
					Status: merr.Success(),
					Results: []*milvuspb.DQLResult{
						{Status: merr.Success(), Result: &milvuspb.DQLResult_Search{Search: s.searchResults([]int64{1})}},
						{Status: merr.Success(), Result: &milvuspb.DQLResult_Search{Search: s.searchResults([]int64{2})}},
					},
				}, nil
			}).Once()

		results, err := s.client.ExecuteDQL(ctx, []DQLRequest{
			NewSearchOption(collectionName, 10, []entity.Vector{s.randomVector()}),
			NewSearchOption(collectionName, 10, []entity.Vector{s.randomVector()}),
		}, WithExecuteDQLMaxConcurrency(2), WithExecuteDQLTimeout(3*time.Second))
		s.NoError(err)
		s.Len(results, 2)
		s.Nil(results[0].Err)
		s.Nil(results[1].Err)
		s.Len(results[0].Result, 1)
		s.Len(results[1].Result, 1)
		s.Equal(1, results[0].Result[0].Len())
		id, idErr := results[0].Result[0].IDs.Get(0)
		s.NoError(idErr)
		s.Equal(int64(1), id)
		id, idErr = results[1].Result[0].IDs.Get(0)
		s.NoError(idErr)
		s.Equal(int64(2), id)
	})

	s.Run("default_timeout_omitted", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collectionName, s.schema)

		s.mock.EXPECT().ExecuteDQL(mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, req *milvuspb.ExecuteDQLRequest) (*milvuspb.ExecuteDQLResponse, error) {
				s.Nil(req.TimeoutMs)
				return &milvuspb.ExecuteDQLResponse{
					Status: merr.Success(),
					Results: []*milvuspb.DQLResult{
						{Status: merr.Success(), Result: &milvuspb.DQLResult_Search{Search: s.searchResults([]int64{1})}},
					},
				}, nil
			}).Once()

		results, err := s.client.ExecuteDQL(ctx, []DQLRequest{
			NewSearchOption(collectionName, 10, []entity.Vector{s.randomVector()}),
		})
		s.NoError(err)
		s.Len(results, 1)
		s.Nil(results[0].Err)
	})

	s.Run("zero_timeout_maps_to_zero", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collectionName, s.schema)

		s.mock.EXPECT().ExecuteDQL(mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, req *milvuspb.ExecuteDQLRequest) (*milvuspb.ExecuteDQLResponse, error) {
				s.NotNil(req.TimeoutMs)
				s.Equal(int64(0), *req.TimeoutMs)
				return &milvuspb.ExecuteDQLResponse{
					Status: merr.Success(),
					Results: []*milvuspb.DQLResult{
						{Status: merr.Success(), Result: &milvuspb.DQLResult_Search{Search: s.searchResults([]int64{1})}},
					},
				}, nil
			}).Once()

		_, err := s.client.ExecuteDQL(ctx, []DQLRequest{
			NewSearchOption(collectionName, 10, []entity.Vector{s.randomVector()}),
		}, WithExecuteDQLTimeout(0))
		s.NoError(err)
	})

	s.Run("negative_timeout_rejected", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collectionName, s.schema)

		_, err := s.client.ExecuteDQL(ctx, []DQLRequest{
			NewSearchOption(collectionName, 10, []entity.Vector{s.randomVector()}),
		}, WithExecuteDQLTimeout(-time.Second))
		s.Error(err)
		s.Equal(int32(1100), merr.Code(err))
	})

	s.Run("sub_millisecond_negative_timeout_rejected", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collectionName, s.schema)

		_, err := s.client.ExecuteDQL(ctx, []DQLRequest{
			NewSearchOption(collectionName, 10, []entity.Vector{s.randomVector()}),
		}, WithExecuteDQLTimeout(-500*time.Nanosecond))
		s.Error(err)
		s.Equal(int32(1100), merr.Code(err))
	})

	s.Run("per_item_error", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collectionName, s.schema)

		s.mock.EXPECT().ExecuteDQL(mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, req *milvuspb.ExecuteDQLRequest) (*milvuspb.ExecuteDQLResponse, error) {
				s.Len(req.GetRequests(), 2)
				return &milvuspb.ExecuteDQLResponse{
					Status: merr.Success(),
					Results: []*milvuspb.DQLResult{
						{Status: merr.Success(), Result: &milvuspb.DQLResult_Search{Search: s.searchResults([]int64{1})}},
						{Status: &commonpb.Status{Code: 1100, ErrorCode: commonpb.ErrorCode_IllegalArgument, Reason: "bad argument"}},
					},
				}, nil
			}).Once()

		results, err := s.client.ExecuteDQL(ctx, []DQLRequest{
			NewSearchOption(collectionName, 10, []entity.Vector{s.randomVector()}),
			NewSearchOption(collectionName, 10, []entity.Vector{s.randomVector()}),
		})
		s.NoError(err)
		s.Len(results, 2)
		s.Nil(results[0].Err)
		s.Len(results[0].Result, 1)
		s.NotNil(results[1].Err)
		s.Nil(results[1].Result)
		s.Equal(int32(1100), merr.Code(results[1].Err))
	})

	s.Run("db_override", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		s.client.collCache.collections.Insert(
			newCollectionCacheKey("db_a", collectionName), &entity.Collection{Name: collectionName, Schema: s.schema})
		s.client.collCache.collections.Insert(
			newCollectionCacheKey("db_b", collectionName), &entity.Collection{Name: collectionName, Schema: s.schema})

		s.mock.EXPECT().ExecuteDQL(mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, req *milvuspb.ExecuteDQLRequest) (*milvuspb.ExecuteDQLResponse, error) {
				s.Len(req.GetRequests(), 2)
				s.Equal("db_a", req.GetRequests()[0].GetSearch().GetDbName())
				s.Equal("db_b", req.GetRequests()[1].GetSearch().GetDbName())
				return &milvuspb.ExecuteDQLResponse{
					Status: merr.Success(),
					Results: []*milvuspb.DQLResult{
						{Status: merr.Success(), Result: &milvuspb.DQLResult_Search{Search: s.searchResults([]int64{1})}},
						{Status: merr.Success(), Result: &milvuspb.DQLResult_Search{Search: s.searchResults([]int64{2})}},
					},
				}, nil
			}).Once()

		results, err := s.client.ExecuteDQL(ctx, []DQLRequest{
			NewSearchOption(collectionName, 10, []entity.Vector{s.randomVector()}).WithDatabaseName("db_a"),
			NewSearchOption(collectionName, 10, []entity.Vector{s.randomVector()}).WithDatabaseName("db_b"),
		})
		s.NoError(err)
		s.Len(results, 2)
		s.Nil(results[0].Err)
		s.Nil(results[1].Err)
	})

	s.Run("result_count_mismatch", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collectionName, s.schema)

		s.mock.EXPECT().ExecuteDQL(mock.Anything, mock.Anything).Return(&milvuspb.ExecuteDQLResponse{
			Status:  merr.Success(),
			Results: []*milvuspb.DQLResult{},
		}, nil).Once()

		_, err := s.client.ExecuteDQL(ctx, []DQLRequest{
			NewSearchOption(collectionName, 10, []entity.Vector{s.randomVector()}),
		})
		s.Error(err)
	})

	s.Run("outer_error", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collectionName, s.schema)

		s.mock.EXPECT().ExecuteDQL(mock.Anything, mock.Anything).Return(&milvuspb.ExecuteDQLResponse{
			Status: &commonpb.Status{Code: 1102, ErrorCode: commonpb.ErrorCode_IllegalArgument, Reason: "too large"},
		}, nil).Once()

		_, err := s.client.ExecuteDQL(ctx, []DQLRequest{
			NewSearchOption(collectionName, 10, []entity.Vector{s.randomVector()}),
		})
		s.Error(err)
		s.Equal(int32(1102), merr.Code(err))
	})

	s.Run("empty_requests", func() {
		_, err := s.client.ExecuteDQL(ctx, nil)
		s.Error(err)
	})

	s.Run("build_error_fails_fast", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collectionName, s.schema)

		opt := NewSearchOption(collectionName, 10, []entity.Vector{s.randomVector()})
		opt.annRequest.WithTemplateParam("bad", make(chan int))

		_, err := s.client.ExecuteDQL(ctx, []DQLRequest{opt})
		s.Error(err)
	})
}

func TestExecuteDQLTelemetryErr(t *testing.T) {
	cases := []struct {
		name     string
		batchErr error
		results  []DQLResult
		wantNil  bool
	}{
		{name: "no errors", results: []DQLResult{{Result: []ResultSet{}}}, wantNil: true},
		{name: "batch error wins", batchErr: merr.WrapErrServiceInternal("batch"), results: []DQLResult{{Err: merr.WrapErrServiceInternal("item")}}, wantNil: false},
		{name: "partial item failure", results: []DQLResult{
			{Result: []ResultSet{}},
			{Err: merr.WrapErrServiceInternal("item")},
		}, wantNil: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := executeDQLTelemetryErr(tc.batchErr, tc.results)
			if tc.wantNil {
				assert.Nil(t, got)
			} else {
				assert.NotNil(t, got)
			}
		})
	}
}

func (s *ExecuteDQLSuite) TestExecuteDQLBatchNotReplayed() {
	ctx := context.Background()
	collectionName := fmt.Sprintf("coll_%s", s.randString(6))
	s.resetMock()
	s.setupCache(collectionName, s.schema)

	s.mock.EXPECT().ExecuteDQL(mock.Anything, mock.Anything).Return(&milvuspb.ExecuteDQLResponse{
		Status: &commonpb.Status{Code: 3002, ErrorCode: commonpb.ErrorCode_UnexpectedError},
	}, nil).Once()
	s.mock.EXPECT().ExecuteDQL(mock.Anything, mock.Anything).Return(
		&milvuspb.ExecuteDQLResponse{Status: merr.Success()}, nil).Maybe()

	_, err := s.client.ExecuteDQL(ctx, []DQLRequest{
		NewSearchOption(collectionName, 10, []entity.Vector{s.randomVector()}),
	})
	s.Error(err)
	s.Equal(int32(3002), merr.Code(err))
	s.mock.AssertNumberOfCalls(s.T(), "ExecuteDQL", 1)
}
