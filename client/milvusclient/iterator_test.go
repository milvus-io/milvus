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

package milvusclient

import (
	"context"
	"fmt"
	"io"
	"maps"
	"math/rand"
	"strconv"
	"strings"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/client/v3/column"
	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/internal/merr"
)

type SearchIteratorSuite struct {
	MockSuiteBase

	schema *entity.Schema
}

func (s *SearchIteratorSuite) SetupSuite() {
	s.MockSuiteBase.SetupSuite()
	s.schema = entity.NewSchema().
		WithField(entity.NewField().WithName("ID").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().WithName("Vector").WithDataType(entity.FieldTypeFloatVector).WithDim(128))
}

func (s *SearchIteratorSuite) TestSearchIteratorOptionWithNamespace() {
	namespace := "tenant_a"

	opt := NewSearchIteratorOption("coll", entity.FloatVector(lo.RepeatBy(128, func(_ int) float32 {
		return rand.Float32()
	}))).WithNamespace(namespace)
	req, err := opt.SearchOption().Request()

	s.Require().NoError(err)
	s.Equal(namespace, req.GetNamespace())
}

func (s *SearchIteratorSuite) TestSearchIteratorOptionWithRLSContext() {
	opt := NewSearchIteratorOption("coll", entity.FloatVector(lo.RepeatBy(128, func(_ int) float32 {
		return rand.Float32()
	}))).WithRLSPrincipal("alice").WithSkipRLS(true).WithBatchSize(10)
	req, err := opt.SearchOption().Request()

	s.Require().NoError(err)
	s.Equal("alice", req.GetRlsPrincipal())
	s.True(req.GetSkipRls())
}

func (s *SearchIteratorSuite) TestSearchIteratorInit() {
	ctx := context.Background()
	s.Run("success", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))

		s.mock.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
			CollectionID: 1,
			Schema:       s.schema.ProtoMessage(),
		}, nil).Once()
		s.mock.EXPECT().Search(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, sr *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
			s.Equal(collectionName, sr.GetCollectionName())
			checkSearchParam := func(kvs []*commonpb.KeyValuePair, key string, value string) bool {
				for _, kv := range kvs {
					if kv.GetKey() == key && kv.GetValue() == value {
						return true
					}
				}
				return false
			}

			s.True(checkSearchParam(sr.GetSearchParams(), IteratorKey, "true"))
			s.True(checkSearchParam(sr.GetSearchParams(), IteratorSearchV2Key, "true"))
			return &milvuspb.SearchResults{
				Status: merr.Success(),
				Results: &schemapb.SearchResultData{
					NumQueries: 1,
					TopK:       1,
					FieldsData: []*schemapb.FieldData{
						s.getInt64FieldData("ID", []int64{1}),
					},
					Ids: &schemapb.IDs{
						IdField: &schemapb.IDs_IntId{
							IntId: &schemapb.LongArray{
								Data: []int64{1},
							},
						},
					},
					Scores:  make([]float32, 1),
					Topks:   []int64{1},
					Recalls: []float32{1},
					SearchIteratorV2Results: &schemapb.SearchIteratorV2Results{
						Token: s.randString(16),
					},
				},
			}, nil
		}).Once()

		iter, err := s.client.SearchIterator(ctx, NewSearchIteratorOption(collectionName, entity.FloatVector(lo.RepeatBy(128, func(_ int) float32 {
			return rand.Float32()
		}))))

		s.NoError(err)
		_, ok := iter.(*searchIteratorV2)
		s.True(ok)
	})

	s.Run("failure", func() {
		s.Run("option_error", func() {
			collectionName := fmt.Sprintf("coll_%s", s.randString(6))

			_, err := s.client.SearchIterator(ctx, NewSearchIteratorOption(collectionName, entity.FloatVector(lo.RepeatBy(128, func(_ int) float32 {
				return rand.Float32()
			}))).WithBatchSize(-1).WithIteratorLimit(-2))
			s.Error(err)
		})

		s.Run("describe_fail", func() {
			collectionName := fmt.Sprintf("coll_%s", s.randString(6))

			s.mock.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(nil, fmt.Errorf("mock error")).Once()
			_, err := s.client.SearchIterator(ctx, NewSearchIteratorOption(collectionName, entity.FloatVector(lo.RepeatBy(128, func(_ int) float32 {
				return rand.Float32()
			}))))
			s.Error(err)
		})

		// The RPC succeeds but its status carries the error; the iterator must
		// return it instead of searching without a collection ID and schema.
		s.Run("describe_status_fail", func() {
			collectionName := fmt.Sprintf("coll_%s", s.randString(6))

			s.mock.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
				Status: merr.Status(merr.WrapErrCollectionNotFound(collectionName)),
			}, nil).Once()
			_, err := s.client.SearchIterator(ctx, NewSearchIteratorOption(collectionName, entity.FloatVector(lo.RepeatBy(128, func(_ int) float32 {
				return rand.Float32()
			}))))
			s.ErrorIs(err, merr.ErrCollectionNotFound)
			s.NotErrorIs(err, ErrServerVersionIncompatible)
		})

		s.Run("not_v2_result", func() {
			collectionName := fmt.Sprintf("coll_%s", s.randString(6))
			s.mock.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
				CollectionID: 1,
				Schema:       s.schema.ProtoMessage(),
			}, nil).Once()
			s.mock.EXPECT().Search(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, sr *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
				s.Equal(collectionName, sr.GetCollectionName())
				return &milvuspb.SearchResults{
					Status: merr.Success(),
					Results: &schemapb.SearchResultData{
						NumQueries: 1,
						TopK:       1,
						FieldsData: []*schemapb.FieldData{
							s.getInt64FieldData("ID", []int64{1}),
						},
						Ids: &schemapb.IDs{
							IdField: &schemapb.IDs_IntId{
								IntId: &schemapb.LongArray{
									Data: []int64{1},
								},
							},
						},
						Scores:                  make([]float32, 1),
						Topks:                   []int64{1},
						Recalls:                 []float32{1},
						SearchIteratorV2Results: nil, // nil v2 results
					},
				}, nil
			}).Once()

			_, err := s.client.SearchIterator(ctx, NewSearchIteratorOption(collectionName, entity.FloatVector(lo.RepeatBy(128, func(_ int) float32 {
				return rand.Float32()
			}))))
			s.Error(err)
			s.ErrorIs(err, ErrServerVersionIncompatible)
		})
	})
}

func (s *SearchIteratorSuite) TestNext() {
	ctx := context.Background()
	collectionName := fmt.Sprintf("coll_%s", s.randString(6))

	token := fmt.Sprintf("iter_token_%s", s.randString(8))

	s.mock.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionID: 1,
		Schema:       s.schema.ProtoMessage(),
	}, nil).Once()
	s.mock.EXPECT().Search(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, sr *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
		s.Equal(collectionName, sr.GetCollectionName())
		checkSearchParam := func(kvs []*commonpb.KeyValuePair, key string, value string) bool {
			for _, kv := range kvs {
				if kv.GetKey() == key && kv.GetValue() == value {
					return true
				}
			}
			return false
		}

		s.True(checkSearchParam(sr.GetSearchParams(), IteratorKey, "true"))
		s.True(checkSearchParam(sr.GetSearchParams(), IteratorSearchV2Key, "true"))
		return &milvuspb.SearchResults{
			Status: merr.Success(),
			Results: &schemapb.SearchResultData{
				NumQueries: 1,
				TopK:       1,
				FieldsData: []*schemapb.FieldData{
					s.getInt64FieldData("ID", []int64{1}),
				},
				Ids: &schemapb.IDs{
					IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{
							Data: []int64{1},
						},
					},
				},
				Scores:  make([]float32, 1),
				Topks:   []int64{1},
				Recalls: []float32{1},
				SearchIteratorV2Results: &schemapb.SearchIteratorV2Results{
					Token: token,
				},
			},
		}, nil
	}).Once()

	iter, err := s.client.SearchIterator(ctx, NewSearchIteratorOption(collectionName, entity.FloatVector(lo.RepeatBy(128, func(_ int) float32 {
		return rand.Float32()
	}))))
	s.Require().NoError(err)
	s.Require().NotNil(iter)

	s.mock.EXPECT().Search(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, sr *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
		s.Equal(collectionName, sr.GetCollectionName())
		checkSearchParam := func(kvs []*commonpb.KeyValuePair, key string, value string) bool {
			for _, kv := range kvs {
				if kv.GetKey() == key && kv.GetValue() == value {
					return true
				}
			}
			return false
		}

		s.True(checkSearchParam(sr.GetSearchParams(), IteratorKey, "true"))
		s.True(checkSearchParam(sr.GetSearchParams(), IteratorSearchV2Key, "true"))
		return &milvuspb.SearchResults{
			Status: merr.Success(),
			Results: &schemapb.SearchResultData{
				NumQueries: 1,
				TopK:       1,
				FieldsData: []*schemapb.FieldData{
					s.getInt64FieldData("ID", []int64{1}),
				},
				Ids: &schemapb.IDs{
					IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{
							Data: []int64{1},
						},
					},
				},
				Scores:  []float32{0.5},
				Topks:   []int64{1},
				Recalls: []float32{1},
				SearchIteratorV2Results: &schemapb.SearchIteratorV2Results{
					Token:     token,
					LastBound: 0.5,
					Cursor:    "c1:testcursor",
				},
			},
		}, nil
	}).Once()

	rs, err := iter.Next(ctx)
	s.NoError(err)
	s.EqualValues(1, rs.IDs.Len())

	s.mock.EXPECT().Search(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, sr *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
		s.Equal(collectionName, sr.GetCollectionName())
		checkSearchParam := func(kvs []*commonpb.KeyValuePair, key string, value string) bool {
			for _, kv := range kvs {
				if kv.GetKey() == key && kv.GetValue() == value {
					return true
				}
			}
			return false
		}

		s.True(checkSearchParam(sr.GetSearchParams(), IteratorKey, "true"))
		s.True(checkSearchParam(sr.GetSearchParams(), IteratorSearchV2Key, "true"))
		s.True(checkSearchParam(sr.GetSearchParams(), IteratorSearchIDKey, token))
		s.True(checkSearchParam(sr.GetSearchParams(), IteratorSearchLastBoundKey, "0.5"))
		s.True(checkSearchParam(sr.GetSearchParams(), IteratorSearchCursorKey, "c1:testcursor"))

		return &milvuspb.SearchResults{
			Status: merr.Success(),
			Results: &schemapb.SearchResultData{
				NumQueries: 1,
				TopK:       1,
				FieldsData: []*schemapb.FieldData{
					s.getInt64FieldData("ID", []int64{}),
				},
				Ids: &schemapb.IDs{
					IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{
							Data: []int64{},
						},
					},
				},
				Scores:  []float32{},
				Topks:   []int64{0},
				Recalls: []float32{1.0},
				SearchIteratorV2Results: &schemapb.SearchIteratorV2Results{
					Token:     token,
					LastBound: 0.5,
				},
			},
		}, nil
	}).Once()

	_, err = iter.Next(ctx)
	s.Error(err)
	s.ErrorIs(err, io.EOF)
}

func (s *SearchIteratorSuite) TestSearchIteratorReusedOption() {
	ctx := context.Background()
	opt := NewSearchIteratorOption("books", entity.FloatVector(make([]float32, 128))).
		WithANNSField("Vector").WithBatchSize(2)
	opt.SearchOption().WithFilter("ID > 0")
	params := maps.Clone(opt.annRequest.searchParam)
	topK := opt.annRequest.topK
	checkOption := func() {
		s.T().Helper()
		s.Equal(params, opt.annRequest.searchParam)
		s.Equal(topK, opt.annRequest.topK)
	}

	s.mock.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionID: 42,
		Schema:       s.schema.ProtoMessage(),
	}, nil).Twice()

	expectSearch := func(batchSize string, resume bool, token string, bound float32, cursor string) {
		s.mock.EXPECT().Search(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, req *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
			p := entity.KvPairsMap(req.GetSearchParams())
			s.Equal("ID > 0", req.GetDsl())
			s.Equal("42", p[CollectionIDKey])
			s.Equal(batchSize, p[IteratorSearchBatchSizeKey])
			s.Equal(batchSize, p[spTopK])
			if resume {
				s.Equal("A", p[IteratorSearchIDKey])
				s.Equal("c1:A", p[IteratorSearchCursorKey])
				s.Equal("0.5", p[IteratorSearchLastBoundKey])
			} else {
				s.NotContains(p, IteratorSearchIDKey)
				s.NotContains(p, IteratorSearchCursorKey)
				s.NotContains(p, IteratorSearchLastBoundKey)
			}
			return &milvuspb.SearchResults{
				Status: merr.Success(),
				Results: &schemapb.SearchResultData{
					NumQueries: 1,
					TopK:       1,
					Ids:        &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}},
					Scores:     []float32{bound},
					Topks:      []int64{1},
					SearchIteratorV2Results: &schemapb.SearchIteratorV2Results{
						Token: token, LastBound: bound, Cursor: cursor,
					},
				},
			}, nil
		}).Once()
	}

	// A and B must each start with a fresh probe and first page.
	start := func(token string, bound float32) SearchIterator {
		s.T().Helper()
		expectSearch("1", false, "probe", 0, "")
		it, err := s.client.SearchIterator(ctx, opt)
		s.Require().NoError(err)
		checkOption()
		expectSearch("2", false, token, bound, "c1:"+token)
		_, err = it.Next(ctx)
		s.Require().NoError(err)
		checkOption()
		return it
	}
	a := start("A", 0.5)
	start("B", 0.75)

	// Advancing B must not change where A resumes.
	expectSearch("2", true, "A", 0.9, "c1:A2")
	_, err := a.Next(ctx)
	s.Require().NoError(err)
	checkOption()
}

func (s *SearchIteratorSuite) TestNextClearsStaleCursorOnEmptyCursorResponse() {
	ctx := context.Background()
	collectionName := fmt.Sprintf("coll_%s", s.randString(6))
	token := fmt.Sprintf("iter_token_%s", s.randString(8))

	makeResp := func(ids []int64, scores []float32, lastBound float32, cursor string) *milvuspb.SearchResults {
		topK := int64(len(ids))
		return &milvuspb.SearchResults{
			Status: merr.Success(),
			Results: &schemapb.SearchResultData{
				NumQueries: 1,
				TopK:       1,
				FieldsData: []*schemapb.FieldData{s.getInt64FieldData("ID", ids)},
				Ids:        &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}}},
				Scores:     scores,
				Topks:      []int64{topK},
				Recalls:    []float32{1.0},
				SearchIteratorV2Results: &schemapb.SearchIteratorV2Results{
					Token:     token,
					LastBound: lastBound,
					Cursor:    cursor,
				},
			},
		}
	}

	s.mock.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionID: 1,
		Schema:       s.schema.ProtoMessage(),
	}, nil).Once()

	// Probe + page 1 (upgraded proxy returns cursor) + page 2 (legacy proxy returns empty cursor)
	// + page 3 (upgraded proxy returns new cursor) + page 4 (EOF)
	s.mock.EXPECT().Search(mock.Anything, mock.Anything).Return(makeResp([]int64{1}, []float32{0.1}, 0.1, ""), nil).Once()

	iter, err := s.client.SearchIterator(ctx, NewSearchIteratorOption(collectionName, entity.FloatVector(lo.RepeatBy(128, func(_ int) float32 {
		return rand.Float32()
	}))))
	s.Require().NoError(err)

	s.mock.EXPECT().Search(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, sr *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
		s.NotContains(entity.KvPairsMap(sr.GetSearchParams()), IteratorSearchCursorKey)
		return makeResp([]int64{1}, []float32{0.5}, 0.5, "c1:page1"), nil
	}).Once()
	rs, err := iter.Next(ctx)
	s.Require().NoError(err)
	s.EqualValues(1, rs.IDs.Len())

	s.mock.EXPECT().Search(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, sr *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
		params := entity.KvPairsMap(sr.GetSearchParams())
		s.Equal("c1:page1", params[IteratorSearchCursorKey])
		return makeResp([]int64{2}, []float32{0.8}, 0.8, ""), nil
	}).Once()
	rs, err = iter.Next(ctx)
	s.Require().NoError(err)
	s.EqualValues(1, rs.IDs.Len())

	s.mock.EXPECT().Search(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, sr *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
		params := entity.KvPairsMap(sr.GetSearchParams())
		s.NotContains(params, IteratorSearchCursorKey)
		s.Equal("0.8", params[IteratorSearchLastBoundKey])
		return makeResp([]int64{3}, []float32{1.0}, 1.0, "c1:page3"), nil
	}).Once()
	rs, err = iter.Next(ctx)
	s.Require().NoError(err)
	s.EqualValues(1, rs.IDs.Len())

	s.mock.EXPECT().Search(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, sr *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
		params := entity.KvPairsMap(sr.GetSearchParams())
		s.Equal("c1:page3", params[IteratorSearchCursorKey])
		return makeResp([]int64{}, []float32{}, 1.0, ""), nil
	}).Once()
	_, err = iter.Next(ctx)
	s.ErrorIs(err, io.EOF)
}

func (s *SearchIteratorSuite) TestNextWithLimit() {
	ctx := context.Background()
	collectionName := fmt.Sprintf("coll_%s", s.randString(6))

	token := fmt.Sprintf("iter_token_%s", s.randString(8))

	s.mock.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionID: 1,
		Schema:       s.schema.ProtoMessage(),
	}, nil).Once()
	s.mock.EXPECT().Search(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, sr *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
		s.Equal(collectionName, sr.GetCollectionName())
		checkSearchParam := func(kvs []*commonpb.KeyValuePair, key string, value string) bool {
			for _, kv := range kvs {
				if kv.GetKey() == key && kv.GetValue() == value {
					return true
				}
			}
			return false
		}

		s.True(checkSearchParam(sr.GetSearchParams(), IteratorKey, "true"))
		s.True(checkSearchParam(sr.GetSearchParams(), IteratorSearchV2Key, "true"))
		return &milvuspb.SearchResults{
			Status: merr.Success(),
			Results: &schemapb.SearchResultData{
				NumQueries: 1,
				TopK:       1,
				FieldsData: []*schemapb.FieldData{
					s.getInt64FieldData("ID", []int64{1}),
				},
				Ids: &schemapb.IDs{
					IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{
							Data: []int64{1},
						},
					},
				},
				Scores:  make([]float32, 1),
				Topks:   []int64{5},
				Recalls: []float32{1},
				SearchIteratorV2Results: &schemapb.SearchIteratorV2Results{
					Token: token,
				},
			},
		}, nil
	}).Once()

	iter, err := s.client.SearchIterator(ctx, NewSearchIteratorOption(collectionName, entity.FloatVector(lo.RepeatBy(128, func(_ int) float32 {
		return rand.Float32()
	}))).WithIteratorLimit(6).WithBatchSize(5))
	s.Require().NoError(err)
	s.Require().NotNil(iter)

	s.mock.EXPECT().Search(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, sr *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
		s.Equal(collectionName, sr.GetCollectionName())
		checkSearchParam := func(kvs []*commonpb.KeyValuePair, key string, value string) bool {
			for _, kv := range kvs {
				if kv.GetKey() == key && kv.GetValue() == value {
					return true
				}
			}
			return false
		}

		s.True(checkSearchParam(sr.GetSearchParams(), IteratorKey, "true"))
		s.True(checkSearchParam(sr.GetSearchParams(), IteratorSearchV2Key, "true"))
		return &milvuspb.SearchResults{
			Status: merr.Success(),
			Results: &schemapb.SearchResultData{
				NumQueries: 1,
				TopK:       1,
				FieldsData: []*schemapb.FieldData{
					s.getInt64FieldData("ID", []int64{1, 2, 3, 4, 5}),
				},
				Ids: &schemapb.IDs{
					IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{
							Data: []int64{1, 2, 3, 4, 5},
						},
					},
				},
				Scores:  []float32{0.5, 0.4, 0.3, 0.2, 0.1},
				Topks:   []int64{5},
				Recalls: []float32{1},
				SearchIteratorV2Results: &schemapb.SearchIteratorV2Results{
					Token:     token,
					LastBound: 0.5,
				},
			},
		}, nil
	}).Times(2)

	rs, err := iter.Next(ctx)
	s.NoError(err)
	s.EqualValues(5, rs.IDs.Len(), "first batch, return all results")

	rs, err = iter.Next(ctx)
	s.NoError(err)
	s.EqualValues(1, rs.IDs.Len(), "second batch, return sliced results")

	_, err = iter.Next(ctx)
	s.Error(err)
	s.ErrorIs(err, io.EOF, "limit reached, return EOF")
}

func (s *SearchIteratorSuite) TestNextPinsSessionTs() {
	ctx := context.Background()
	collectionName := fmt.Sprintf("coll_%s", s.randString(6))

	token := fmt.Sprintf("iter_token_%s", s.randString(8))
	const sessionTs = uint64(123456)

	s.mock.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionID: 1,
		Schema:       s.schema.ProtoMessage(),
	}, nil).Once()
	// compatibility probe, the server returns the session ts it selected
	s.mock.EXPECT().Search(mock.Anything, mock.Anything).Return(&milvuspb.SearchResults{
		Status:    merr.Success(),
		SessionTs: sessionTs,
		Results: &schemapb.SearchResultData{
			NumQueries:              1,
			TopK:                    1,
			Ids:                     &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}},
			Scores:                  []float32{0.1},
			Topks:                   []int64{1},
			SearchIteratorV2Results: &schemapb.SearchIteratorV2Results{Token: token},
		},
	}, nil).Once()

	iter, err := s.client.SearchIterator(ctx, NewSearchIteratorOption(collectionName, entity.FloatVector(lo.RepeatBy(128, func(_ int) float32 {
		return rand.Float32()
	}))))
	s.Require().NoError(err)

	// first page already carries the session ts pinned from the probe
	s.mock.EXPECT().Search(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, sr *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
		s.EqualValues(sessionTs, sr.GetGuaranteeTimestamp())
		return &milvuspb.SearchResults{
			Status:    merr.Success(),
			SessionTs: sessionTs,
			Results: &schemapb.SearchResultData{
				NumQueries: 1,
				TopK:       1,
				FieldsData: []*schemapb.FieldData{
					s.getInt64FieldData("ID", []int64{1}),
				},
				Ids: &schemapb.IDs{
					IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{
							Data: []int64{1},
						},
					},
				},
				Scores:  []float32{0.5},
				Topks:   []int64{1},
				Recalls: []float32{1},
				SearchIteratorV2Results: &schemapb.SearchIteratorV2Results{
					Token:     token,
					LastBound: 0.5,
				},
			},
		}, nil
	}).Once()

	rs, err := iter.Next(ctx)
	s.NoError(err)
	s.EqualValues(1, rs.IDs.Len())

	// second page: request must pin the session ts as guarantee timestamp
	s.mock.EXPECT().Search(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, sr *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
		s.EqualValues(sessionTs, sr.GetGuaranteeTimestamp())
		s.NotContains(entity.KvPairsMap(sr.GetSearchParams()), IteratorSearchCursorKey)
		return &milvuspb.SearchResults{
			Status:    merr.Success(),
			SessionTs: sessionTs,
			Results: &schemapb.SearchResultData{
				NumQueries: 1,
				TopK:       1,
				FieldsData: []*schemapb.FieldData{
					s.getInt64FieldData("ID", []int64{}),
				},
				Ids: &schemapb.IDs{
					IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{
							Data: []int64{},
						},
					},
				},
				Scores:  []float32{},
				Topks:   []int64{0},
				Recalls: []float32{1.0},
				SearchIteratorV2Results: &schemapb.SearchIteratorV2Results{
					Token:     token,
					LastBound: 0.5,
				},
			},
		}, nil
	}).Once()

	_, err = iter.Next(ctx)
	s.ErrorIs(err, io.EOF)
}

func (s *SearchIteratorSuite) TestNextMalformedResponse() {
	ctx := context.Background()
	token := fmt.Sprintf("iter_token_%s", s.randString(8))
	idsOf := func(ids ...int64) *schemapb.IDs {
		return &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}}}
	}

	cases := []struct {
		name    string
		results *schemapb.SearchResultData
		errMsg  string
	}{
		{
			name: "element indices mismatch hit count",
			results: &schemapb.SearchResultData{
				NumQueries:     1,
				TopK:           2,
				Ids:            idsOf(1, 2),
				Scores:         []float32{0.2, 0.1},
				Topks:          []int64{2},
				ElementIndices: &schemapb.LongArray{Data: []int64{0}},
			},
			errMsg: "1 element indices for 2 hits",
		},
		{
			name: "topk missing",
			results: &schemapb.SearchResultData{
				NumQueries: 1,
				TopK:       1,
				Ids:        idsOf(1),
				Scores:     []float32{0.1},
			},
			errMsg: "topk not returned",
		},
		{
			name: "no query",
			results: &schemapb.SearchResultData{
				NumQueries: 0,
				TopK:       1,
			},
			errMsg: "no result set",
		},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			collectionName := fmt.Sprintf("coll_%s", s.randString(6))
			s.mock.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
				CollectionID: 1,
				Schema:       s.schema.ProtoMessage(),
			}, nil).Once()
			// compatibility probe
			s.mock.EXPECT().Search(mock.Anything, mock.Anything).Return(&milvuspb.SearchResults{
				Status: merr.Success(),
				Results: &schemapb.SearchResultData{
					NumQueries:              1,
					TopK:                    1,
					Ids:                     idsOf(1),
					Scores:                  []float32{0.1},
					Topks:                   []int64{1},
					SearchIteratorV2Results: &schemapb.SearchIteratorV2Results{Token: token},
				},
			}, nil).Once()

			iter, err := s.client.SearchIterator(ctx, NewSearchIteratorOption(collectionName, entity.FloatVector(lo.RepeatBy(128, func(_ int) float32 {
				return rand.Float32()
			}))))
			s.Require().NoError(err)

			tc.results.SearchIteratorV2Results = &schemapb.SearchIteratorV2Results{Token: token}
			s.mock.EXPECT().Search(mock.Anything, mock.Anything).Return(&milvuspb.SearchResults{
				Status:  merr.Success(),
				Results: tc.results,
			}, nil).Once()

			s.NotPanics(func() {
				_, err = iter.Next(ctx)
			})
			s.Require().Error(err)
			s.NotErrorIs(err, io.EOF)
			s.ErrorContains(err, tc.errMsg)
		})
	}
}

func TestSearchIterator(t *testing.T) {
	suite.Run(t, new(SearchIteratorSuite))
}

type QueryIteratorSuite struct {
	MockSuiteBase

	schema *entity.Schema
}

func (s *QueryIteratorSuite) SetupSuite() {
	s.MockSuiteBase.SetupSuite()
	s.schema = entity.NewSchema().
		WithField(entity.NewField().WithName("ID").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().WithName("Vector").WithDataType(entity.FieldTypeFloatVector).WithDim(128)).
		WithField(entity.NewField().WithName("Name").WithDataType(entity.FieldTypeVarChar).WithMaxLength(256))
}

func (s *QueryIteratorSuite) TestQueryIteratorOptionWithNamespace() {
	namespace := "tenant_a"

	req, err := NewQueryIteratorOption("coll").WithNamespace(namespace).Request()

	s.Require().NoError(err)
	s.Equal(namespace, req.GetNamespace())
}

func (s *QueryIteratorSuite) TestQueryIteratorOptionWithRLSContext() {
	req, err := NewQueryIteratorOption("coll").
		WithRLSPrincipal("alice").
		WithSkipRLS(true).
		WithBatchSize(10).
		Request()

	s.Require().NoError(err)
	s.Equal("alice", req.GetRlsPrincipal())
	s.True(req.GetSkipRls())
}

func (s *QueryIteratorSuite) TestQueryIteratorInit() {
	ctx := context.Background()
	s.Run("success", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))

		s.mock.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
			CollectionID: 1,
			Schema:       s.schema.ProtoMessage(),
		}, nil).Once()
		s.mock.EXPECT().Query(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, qr *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
			s.Equal(collectionName, qr.GetCollectionName())
			return &milvuspb.QueryResults{
				Status: merr.Success(),
				FieldsData: []*schemapb.FieldData{
					s.getInt64FieldData("ID", []int64{1, 2, 3}),
					s.getVarcharFieldData("Name", []string{"a", "b", "c"}),
				},
			}, nil
		}).Once()

		iter, err := s.client.QueryIterator(ctx, NewQueryIteratorOption(collectionName).
			WithOutputFields("ID", "Name").
			WithBatchSize(10))

		s.NoError(err)
		s.NotNil(iter)
	})

	s.Run("failure", func() {
		s.Run("option_error", func() {
			collectionName := fmt.Sprintf("coll_%s", s.randString(6))

			_, err := s.client.QueryIterator(ctx, NewQueryIteratorOption(collectionName).WithBatchSize(-1))
			s.Error(err)
		})

		s.Run("describe_fail", func() {
			collectionName := fmt.Sprintf("coll_%s", s.randString(6))

			s.mock.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(nil, fmt.Errorf("mock error")).Once()
			_, err := s.client.QueryIterator(ctx, NewQueryIteratorOption(collectionName))
			s.Error(err)
		})

		s.Run("query_fail", func() {
			collectionName := fmt.Sprintf("coll_%s", s.randString(6))

			s.mock.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
				CollectionID: 1,
				Schema:       s.schema.ProtoMessage(),
			}, nil).Once()
			s.mock.EXPECT().Query(mock.Anything, mock.Anything).Return(nil, fmt.Errorf("mock query error")).Once()

			_, err := s.client.QueryIterator(ctx, NewQueryIteratorOption(collectionName))
			s.Error(err)
		})
	})
}

func (s *QueryIteratorSuite) TestQueryIteratorPreservesCallerOutputFields() {
	ctx := context.Background()
	collectionName := "books"
	s.setupCache(collectionName, s.schema)

	fields := []string{"Name", "Vector"}
	query := NewQueryOption(collectionName).WithFilter("ID > 0").WithOutputFields(fields...)
	expectFields := func(want []string) {
		s.mock.EXPECT().Query(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, req *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
			s.Equal(want, req.GetOutputFields())
			return &milvuspb.QueryResults{Status: merr.Success()}, nil
		}).Once()
	}

	// The iterator needs the primary key, but the next slot belongs to the other query.
	expectFields([]string{"Name", "ID"})
	_, err := s.client.QueryIterator(ctx, NewQueryIteratorOption(collectionName).WithOutputFields(fields[:1]...))
	s.Require().NoError(err)
	s.Equal([]string{"Name", "Vector"}, fields)

	expectFields([]string{"Name", "Vector"})
	_, err = s.client.Query(ctx, query)
	s.Require().NoError(err)
}

func (s *QueryIteratorSuite) TestQueryIteratorNext() {
	ctx := context.Background()
	collectionName := fmt.Sprintf("coll_%s", s.randString(6))

	s.mock.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionID: 1,
		Schema:       s.schema.ProtoMessage(),
	}, nil).Once()

	// first query for init
	s.mock.EXPECT().Query(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, qr *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
		s.Equal(collectionName, qr.GetCollectionName())
		return &milvuspb.QueryResults{
			Status: merr.Success(),
			FieldsData: []*schemapb.FieldData{
				s.getInt64FieldData("ID", []int64{1, 2, 3}),
				s.getVarcharFieldData("Name", []string{"a", "b", "c"}),
			},
		}, nil
	}).Once()

	iter, err := s.client.QueryIterator(ctx, NewQueryIteratorOption(collectionName).
		WithOutputFields("ID", "Name").
		WithBatchSize(3))
	s.Require().NoError(err)
	s.Require().NotNil(iter)

	// first Next should return cached data
	rs, err := iter.Next(ctx)
	s.NoError(err)
	s.EqualValues(3, rs.ResultCount)

	// second query
	s.mock.EXPECT().Query(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, qr *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
		s.Equal(collectionName, qr.GetCollectionName())
		// verify pagination expression contains PK filter
		s.Contains(qr.GetExpr(), "ID > 3")
		return &milvuspb.QueryResults{
			Status: merr.Success(),
			FieldsData: []*schemapb.FieldData{
				s.getInt64FieldData("ID", []int64{4, 5}),
				s.getVarcharFieldData("Name", []string{"d", "e"}),
			},
		}, nil
	}).Once()

	rs, err = iter.Next(ctx)
	s.NoError(err)
	s.EqualValues(2, rs.ResultCount)

	// third query - empty result
	s.mock.EXPECT().Query(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, qr *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
		s.Equal(collectionName, qr.GetCollectionName())
		s.Contains(qr.GetExpr(), "ID > 5")
		return &milvuspb.QueryResults{
			Status:     merr.Success(),
			FieldsData: []*schemapb.FieldData{},
		}, nil
	}).Once()

	_, err = iter.Next(ctx)
	s.Error(err)
	s.ErrorIs(err, io.EOF)
}

func (s *QueryIteratorSuite) TestQueryIteratorWithLimit() {
	ctx := context.Background()
	collectionName := fmt.Sprintf("coll_%s", s.randString(6))

	s.mock.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionID: 1,
		Schema:       s.schema.ProtoMessage(),
	}, nil).Once()

	// first query for init
	s.mock.EXPECT().Query(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, qr *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
		return &milvuspb.QueryResults{
			Status: merr.Success(),
			FieldsData: []*schemapb.FieldData{
				s.getInt64FieldData("ID", []int64{1, 2, 3, 4, 5}),
				s.getVarcharFieldData("Name", []string{"a", "b", "c", "d", "e"}),
			},
		}, nil
	}).Once()

	iter, err := s.client.QueryIterator(ctx, NewQueryIteratorOption(collectionName).
		WithOutputFields("ID", "Name").
		WithBatchSize(5).
		WithIteratorLimit(7))
	s.Require().NoError(err)
	s.Require().NotNil(iter)

	// first Next - returns 5 items
	rs, err := iter.Next(ctx)
	s.NoError(err)
	s.EqualValues(5, rs.ResultCount)

	// second query
	s.mock.EXPECT().Query(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, qr *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
		return &milvuspb.QueryResults{
			Status: merr.Success(),
			FieldsData: []*schemapb.FieldData{
				s.getInt64FieldData("ID", []int64{6, 7, 8, 9, 10}),
				s.getVarcharFieldData("Name", []string{"f", "g", "h", "i", "j"}),
			},
		}, nil
	}).Once()

	// second Next - returns only 2 items due to limit (7 - 5 = 2)
	rs, err = iter.Next(ctx)
	s.NoError(err)
	s.EqualValues(2, rs.ResultCount, "should return sliced result due to limit")

	// third Next - limit reached, should return EOF
	_, err = iter.Next(ctx)
	s.Error(err)
	s.ErrorIs(err, io.EOF, "limit reached, return EOF")
}

func (s *QueryIteratorSuite) TestQueryIteratorPinsSessionTs() {
	ctx := context.Background()
	collectionName := fmt.Sprintf("coll_%s", s.randString(6))
	const sessionTs = uint64(987654)

	s.mock.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionID: 1,
		Schema:       s.schema.ProtoMessage(),
	}, nil).Once()

	// init query: request has no guarantee timestamp, server returns session ts
	s.mock.EXPECT().Query(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, qr *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
		s.Zero(qr.GetGuaranteeTimestamp())
		return &milvuspb.QueryResults{
			Status:    merr.Success(),
			SessionTs: sessionTs,
			FieldsData: []*schemapb.FieldData{
				s.getInt64FieldData("ID", []int64{1, 2, 3}),
				s.getVarcharFieldData("Name", []string{"a", "b", "c"}),
			},
		}, nil
	}).Once()

	iter, err := s.client.QueryIterator(ctx, NewQueryIteratorOption(collectionName).
		WithOutputFields("ID", "Name").
		WithBatchSize(3))
	s.Require().NoError(err)

	// first Next returns the cached first page
	rs, err := iter.Next(ctx)
	s.NoError(err)
	s.EqualValues(3, rs.ResultCount)

	// subsequent page: request must pin the session ts as guarantee timestamp
	s.mock.EXPECT().Query(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, qr *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
		s.EqualValues(sessionTs, qr.GetGuaranteeTimestamp())
		return &milvuspb.QueryResults{
			Status:     merr.Success(),
			FieldsData: []*schemapb.FieldData{},
		}, nil
	}).Once()

	_, err = iter.Next(ctx)
	s.ErrorIs(err, io.EOF)
}

func (s *QueryIteratorSuite) TestQueryIteratorWithVarCharPK() {
	ctx := context.Background()
	collectionName := fmt.Sprintf("coll_%s", s.randString(6))

	schemaVarCharPK := entity.NewSchema().
		WithField(entity.NewField().WithName("ID").WithDataType(entity.FieldTypeVarChar).WithIsPrimaryKey(true).WithMaxLength(64)).
		WithField(entity.NewField().WithName("Vector").WithDataType(entity.FieldTypeFloatVector).WithDim(128))

	s.mock.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionID: 1,
		Schema:       schemaVarCharPK.ProtoMessage(),
	}, nil).Once()

	s.mock.EXPECT().Query(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, qr *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
		return &milvuspb.QueryResults{
			Status: merr.Success(),
			FieldsData: []*schemapb.FieldData{
				s.getVarcharFieldData("ID", []string{"a", "b", "c"}),
			},
		}, nil
	}).Once()

	iter, err := s.client.QueryIterator(ctx, NewQueryIteratorOption(collectionName).
		WithOutputFields("ID").
		WithBatchSize(3))
	s.Require().NoError(err)
	s.Require().NotNil(iter)

	rs, err := iter.Next(ctx)
	s.NoError(err)
	s.EqualValues(3, rs.ResultCount)

	// second query - verify varchar PK filter
	s.mock.EXPECT().Query(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, qr *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
		s.Contains(qr.GetExpr(), `ID > "c"`)
		return &milvuspb.QueryResults{
			Status:     merr.Success(),
			FieldsData: []*schemapb.FieldData{},
		}, nil
	}).Once()

	_, err = iter.Next(ctx)
	s.Error(err)
	s.ErrorIs(err, io.EOF)
}

func (s *QueryIteratorSuite) TestQueryIteratorWithFilter() {
	ctx := context.Background()
	collectionName := fmt.Sprintf("coll_%s", s.randString(6))

	s.mock.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionID: 1,
		Schema:       s.schema.ProtoMessage(),
	}, nil).Once()

	s.mock.EXPECT().Query(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, qr *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
		s.Equal(`Name == "test"`, qr.GetExpr())
		return &milvuspb.QueryResults{
			Status: merr.Success(),
			FieldsData: []*schemapb.FieldData{
				s.getInt64FieldData("ID", []int64{1, 2}),
				s.getVarcharFieldData("Name", []string{"test", "test"}),
			},
		}, nil
	}).Once()

	iter, err := s.client.QueryIterator(ctx, NewQueryIteratorOption(collectionName).
		WithFilter(`Name == "test"`).
		WithOutputFields("ID", "Name").
		WithBatchSize(10))
	s.Require().NoError(err)
	s.Require().NotNil(iter)

	rs, err := iter.Next(ctx)
	s.NoError(err)
	s.EqualValues(2, rs.ResultCount)

	// second query - filter combined with PK filter
	s.mock.EXPECT().Query(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, qr *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
		s.Contains(qr.GetExpr(), `Name == "test"`)
		s.Contains(qr.GetExpr(), "ID > 2")
		return &milvuspb.QueryResults{
			Status:     merr.Success(),
			FieldsData: []*schemapb.FieldData{},
		}, nil
	}).Once()

	_, err = iter.Next(ctx)
	s.Error(err)
	s.ErrorIs(err, io.EOF)
}

func (s *QueryIteratorSuite) TestQueryIteratorMalformedPKColumnOverGRPC() {
	ctx := context.Background()
	cases := []struct {
		name      string
		batchSize int
		fields    []*schemapb.FieldData
		wantErr   string
	}{
		{
			name:      "missing pk column",
			batchSize: 2,
			fields: []*schemapb.FieldData{
				s.getVarcharFieldData("Name", []string{"a", "b"}),
			},
			wantErr: `primary key column "ID" missing or empty`,
		},
		{
			name:      "empty pk column",
			batchSize: 2,
			fields: []*schemapb.FieldData{
				s.getVarcharFieldData("Name", []string{"a", "b"}),
				s.getInt64FieldData("ID", []int64{}),
			},
			wantErr: `primary key column "ID" missing or empty`,
		},
		{
			name:      "shorter pk column",
			batchSize: 2,
			fields: []*schemapb.FieldData{
				s.getVarcharFieldData("Name", []string{"a", "b"}),
				s.getInt64FieldData("ID", []int64{33}),
			},
			wantErr: `primary key column "ID" length 1 does not match query result count 2`,
		},
		{
			name:      "longer pk column (unsplit)",
			batchSize: 2,
			fields: []*schemapb.FieldData{
				s.getVarcharFieldData("Name", []string{"a", "b"}),
				s.getInt64FieldData("ID", []int64{33, 44, 55}),
			},
			wantErr: `primary key column "ID" length 3 does not match query result count 2`,
		},
		{
			name:      "longer pk column (split)",
			batchSize: 1,
			fields: []*schemapb.FieldData{
				s.getVarcharFieldData("Name", []string{"a", "b"}),
				s.getInt64FieldData("ID", []int64{33, 44, 55}),
			},
			wantErr: `primary key column "ID" length 3 does not match query result count 2`,
		},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			collectionName := fmt.Sprintf("coll_%s", s.randString(6))

			s.mock.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
				CollectionID: 1,
				Schema:       s.schema.ProtoMessage(),
			}, nil).Once()

			s.mock.EXPECT().Query(mock.Anything, mock.Anything).Return(&milvuspb.QueryResults{
				Status:     merr.Success(),
				FieldsData: tc.fields,
			}, nil).Once()

			iter, err := s.client.QueryIterator(ctx, NewQueryIteratorOption(collectionName).
				WithOutputFields("Name", "ID").
				WithBatchSize(tc.batchSize).
				WithIteratorLimit(2))
			s.Require().NoError(err)

			_, err = iter.Next(ctx)
			s.Require().Error(err)
			s.ErrorContains(err, tc.wantErr)

			qi := iter.(*queryIterator)
			s.Equal(2, qi.cached.ResultCount)
			s.Nil(qi.lastPK)
			s.Equal(int64(2), qi.limit)
		})
	}
}

func TestQueryIterator(t *testing.T) {
	suite.Run(t, new(QueryIteratorSuite))
}

func TestComposeIteratorExprVarChar(t *testing.T) {
	newIt := func(expr string, pk any) *queryIterator {
		return &queryIterator{
			expr:    expr,
			pkField: entity.NewField().WithName("ID").WithDataType(entity.FieldTypeVarChar),
			lastPK:  pk,
		}
	}

	t.Run("plain value", func(t *testing.T) {
		assert.Equal(t, `ID > "abc"`, newIt("", "abc").composeIteratorExpr())
	})

	t.Run("value with double quote", func(t *testing.T) {
		assert.Equal(t, `ID > "a\"b"`, newIt("", `a"b`).composeIteratorExpr())
	})

	t.Run("special characters round-trip", func(t *testing.T) {
		// The emitted literal must unquote back to the original value, the way the
		// server parses it, so iteration keeps advancing past such a key.
		for _, pk := range []string{`a"b`, `a\b`, "a\nb", "trailing\\", "plain"} {
			got := newIt("", pk).composeIteratorExpr()
			literal := strings.TrimPrefix(got, "ID > ")
			unquoted, err := strconv.Unquote(literal)
			assert.NoError(t, err)
			assert.Equal(t, pk, unquoted)
		}
	})

	t.Run("combined with base expression", func(t *testing.T) {
		assert.Equal(t, `(age > 10) and ID > "a\"b"`, newIt("age > 10", `a"b`).composeIteratorExpr())
	})
}

type failingPKColumn struct {
	column.Column
	failErr *error
}

func (c *failingPKColumn) Get(idx int) (any, error) {
	if c.failErr != nil && *c.failErr != nil {
		return nil, *c.failErr
	}
	return c.Column.Get(idx)
}

func (c *failingPKColumn) Slice(start, end int) column.Column {
	return &failingPKColumn{
		Column:  c.Column.Slice(start, end),
		failErr: c.failErr,
	}
}

func TestQueryIteratorCacheNextBatchPreservesCacheOnPKError(t *testing.T) {
	newIter := func(batchSize int, pkCol column.Column, resultCount int) *queryIterator {
		var fields []column.Column
		if pkCol != nil {
			fields = []column.Column{pkCol}
		}
		return &queryIterator{
			pkField:   entity.NewField().WithName("ID").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true),
			batchSize: batchSize,
			limit:     Unlimited,
			lastPK:    int64(0),
			cached: ResultSet{
				ResultCount: resultCount,
				Fields:      fields,
			},
		}
	}

	t.Run("split cached page retains all rows on pk decode failure and retries cleanly", func(t *testing.T) {
		failErr := errors.New("injected PK decode failure")
		pkCol := &failingPKColumn{
			Column:  column.NewColumnInt64("ID", []int64{1, 2, 3}),
			failErr: &failErr,
		}
		it := newIter(2, pkCol, 3)

		_, err := it.cacheNextBatch(it.cached)
		require.Error(t, err)
		assert.ErrorIs(t, err, failErr)
		assert.Equal(t, 3, it.cached.ResultCount)
		assert.Equal(t, int64(0), it.lastPK)

		// Clear the injected failure and retry: no rows should be lost.
		failErr = nil
		batch1, err := it.cacheNextBatch(it.cached)
		require.NoError(t, err)
		assert.Equal(t, 2, batch1.ResultCount)
		assert.Equal(t, int64(2), it.lastPK)
		assert.Equal(t, 1, it.cached.ResultCount)

		batch2, err := it.cacheNextBatch(it.cached)
		require.NoError(t, err)
		assert.Equal(t, 1, batch2.ResultCount)
		assert.Equal(t, int64(3), it.lastPK)
		assert.Equal(t, 0, it.cached.ResultCount)
	})

	t.Run("unsplit cached page retains rows on pk decode failure and retries cleanly", func(t *testing.T) {
		failErr := errors.New("injected PK decode failure")
		pkCol := &failingPKColumn{
			Column:  column.NewColumnInt64("ID", []int64{10, 20}),
			failErr: &failErr,
		}
		it := newIter(5, pkCol, 2)

		_, err := it.cacheNextBatch(it.cached)
		require.Error(t, err)
		assert.ErrorIs(t, err, failErr)
		assert.Equal(t, 2, it.cached.ResultCount)
		assert.Equal(t, int64(0), it.lastPK)

		failErr = nil
		batch, err := it.cacheNextBatch(it.cached)
		require.NoError(t, err)
		assert.Equal(t, 2, batch.ResultCount)
		assert.Equal(t, int64(20), it.lastPK)
		assert.Equal(t, 0, it.cached.ResultCount)
	})

	t.Run("empty result set clears cache and returns EOF", func(t *testing.T) {
		it := newIter(2, column.NewColumnInt64("ID", []int64{1, 2}), 2)

		_, err := it.cacheNextBatch(ResultSet{})
		require.ErrorIs(t, err, io.EOF)
		assert.Equal(t, 0, it.cached.ResultCount)
		assert.Equal(t, int64(0), it.lastPK)
	})

	t.Run("nonempty page missing pk column errors without advancing cache or cursor", func(t *testing.T) {
		nameCol := column.NewColumnVarChar("Name", []string{"a", "b"})
		it := newIter(2, nameCol, 2)

		_, err := it.cacheNextBatch(it.cached)
		require.Error(t, err)
		assert.ErrorContains(t, err, `primary key column "ID" missing or empty`)
		assert.Equal(t, 2, it.cached.ResultCount)
		assert.Equal(t, int64(0), it.lastPK)
	})

	t.Run("pk column shorter or longer than result count errors without advancing cursor or limit", func(t *testing.T) {
		cases := []struct {
			name      string
			batchSize int
			pks       []int64
			wantErr   string
		}{
			{
				name:      "empty pk column",
				batchSize: 2,
				pks:       []int64{},
				wantErr:   `primary key column "ID" missing or empty`,
			},
			{
				name:      "shorter pk column than result count",
				batchSize: 2,
				pks:       []int64{33},
				wantErr:   `primary key column "ID" length 1 does not match query result count 2`,
			},
			{
				name:      "longer pk column than result count (unsplit)",
				batchSize: 2,
				pks:       []int64{33, 44, 55},
				wantErr:   `primary key column "ID" length 3 does not match query result count 2`,
			},
			{
				name:      "longer pk column than result count (split)",
				batchSize: 1,
				pks:       []int64{33, 44, 55},
				wantErr:   `primary key column "ID" length 3 does not match query result count 2`,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				it := &queryIterator{
					pkField:   entity.NewField().WithName("ID").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true),
					batchSize: tc.batchSize,
					limit:     2,
					lastPK:    int64(0),
					cached: ResultSet{
						ResultCount: 2,
						Fields: []column.Column{
							column.NewColumnVarChar("Name", []string{"a", "b"}),
							column.NewColumnInt64("ID", tc.pks),
						},
					},
				}

				_, err := it.Next(context.Background())
				require.Error(t, err)
				assert.ErrorContains(t, err, tc.wantErr)
				assert.Equal(t, 2, it.cached.ResultCount)
				assert.Equal(t, int64(0), it.lastPK)
				assert.Equal(t, int64(2), it.limit)
			})
		}
	})
}
