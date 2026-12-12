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
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/client/v3/common"
	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/index"
	"github.com/milvus-io/milvus/client/v3/internal/merr"
)

type IndexSuite struct {
	MockSuiteBase
}

func (s *IndexSuite) TestCreateIndex() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.Run("success", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		fieldName := fmt.Sprintf("field_%s", s.randString(4))
		indexName := fmt.Sprintf("idx_%s", s.randString(6))

		done := atomic.NewBool(false)

		s.mock.EXPECT().CreateIndex(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, cir *milvuspb.CreateIndexRequest) (*commonpb.Status, error) {
			s.Equal(collectionName, cir.GetCollectionName())
			s.Equal(fieldName, cir.GetFieldName())
			s.Equal(indexName, cir.GetIndexName())
			return merr.Success(), nil
		}).Once()
		s.mock.EXPECT().DescribeIndex(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, dir *milvuspb.DescribeIndexRequest) (*milvuspb.DescribeIndexResponse, error) {
			state := commonpb.IndexState_InProgress
			if done.Load() {
				state = commonpb.IndexState_Finished
			}
			return &milvuspb.DescribeIndexResponse{
				Status: merr.Success(),
				IndexDescriptions: []*milvuspb.IndexDescription{
					{
						FieldName: fieldName,
						IndexName: indexName,
						State:     state,
					},
				},
			}, nil
		})
		defer s.mock.EXPECT().DescribeIndex(mock.Anything, mock.Anything).Unset()

		task, err := s.client.CreateIndex(ctx, NewCreateIndexOption(collectionName, fieldName, index.NewHNSWIndex(entity.L2, 32, 128)).WithIndexName(indexName))
		s.NoError(err)

		ch := make(chan struct{})
		go func() {
			defer close(ch)
			err := task.Await(ctx)
			s.NoError(err)
		}()

		select {
		case <-ch:
			s.FailNow("task done before index state set to finish")
		case <-time.After(time.Second):
		}

		done.Store(true)

		select {
		case <-ch:
		case <-time.After(time.Second):
			s.FailNow("task not done after index set finished")
		}
	})

	s.Run("failure", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		fieldName := fmt.Sprintf("field_%s", s.randString(4))
		indexName := fmt.Sprintf("idx_%s", s.randString(6))

		s.mock.EXPECT().CreateIndex(mock.Anything, mock.Anything).Return(nil, merr.WrapErrServiceInternal("mocked")).Once()

		_, err := s.client.CreateIndex(ctx, NewCreateIndexOption(collectionName, fieldName, index.NewHNSWIndex(entity.L2, 32, 128)).WithIndexName(indexName))
		s.Error(err)
	})

	s.Run("unnamed_fallback_waits_for_all_indexes_on_field", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		fieldName := fmt.Sprintf("field_%s", s.randString(4))

		secondDone := atomic.NewBool(false)

		// Older server: CreateIndex returns no ExtraInfo["index_name"].
		// Fallback must wait until every matching index on fieldName reaches Finished.
		s.mock.EXPECT().CreateIndex(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, cir *milvuspb.CreateIndexRequest) (*commonpb.Status, error) {
			s.Equal(collectionName, cir.GetCollectionName())
			s.Equal(fieldName, cir.GetFieldName())
			s.Equal("", cir.GetIndexName())
			return merr.Success(), nil
		}).Once()
		descCall := s.mock.EXPECT().DescribeIndex(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, dir *milvuspb.DescribeIndexRequest) (*milvuspb.DescribeIndexResponse, error) {
			secondState := commonpb.IndexState_InProgress
			if secondDone.Load() {
				secondState = commonpb.IndexState_Finished
			}
			return &milvuspb.DescribeIndexResponse{
				Status: merr.Success(),
				IndexDescriptions: []*milvuspb.IndexDescription{
					{
						FieldName: fieldName,
						IndexName: fieldName + "_inv",
						State:     commonpb.IndexState_Finished,
					},
					{
						FieldName: fieldName,
						IndexName: fieldName + "_sort",
						State:     secondState,
					},
				},
			}, nil
		})
		defer descCall.Unset()

		task, err := s.client.CreateIndex(ctx, NewCreateIndexOption(collectionName, fieldName, index.NewSortedIndex()))
		s.Require().NoError(err)
		task.interval = 10 * time.Millisecond

		ch := make(chan error, 1)
		go func() {
			ch <- task.Await(ctx)
		}()

		select {
		case err := <-ch:
			s.FailNowf("Await returned early while a matching index on field was still InProgress", "err=%v", err)
		case <-time.After(80 * time.Millisecond):
		}

		secondDone.Store(true)

		select {
		case err := <-ch:
			s.NoError(err)
		case <-time.After(time.Second):
			s.FailNow("Await did not finish once all indexes on field finished")
		}
	})

	s.Run("unnamed_fallback_fails_when_any_index_on_field_fails", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		fieldName := fmt.Sprintf("field_%s", s.randString(4))

		s.mock.EXPECT().CreateIndex(mock.Anything, mock.Anything).Return(merr.Success(), nil).Once()
		failCall := s.mock.EXPECT().DescribeIndex(mock.Anything, mock.Anything).Return(&milvuspb.DescribeIndexResponse{
			Status: merr.Success(),
			IndexDescriptions: []*milvuspb.IndexDescription{
				{
					FieldName: fieldName,
					IndexName: fieldName + "_inv",
					State:     commonpb.IndexState_Finished,
				},
				{
					FieldName:            fieldName,
					IndexName:            fieldName + "_sort",
					State:                commonpb.IndexState_Failed,
					IndexStateFailReason: "build out of memory",
				},
			},
		}, nil)
		defer failCall.Unset()

		task, err := s.client.CreateIndex(ctx, NewCreateIndexOption(collectionName, fieldName, index.NewSortedIndex()))
		s.Require().NoError(err)
		task.interval = 10 * time.Millisecond
		err = task.Await(ctx)
		s.Error(err)
		s.Contains(err.Error(), fieldName+"_sort")
		s.Contains(err.Error(), "build out of memory")
	})

	s.Run("unnamed_waits_when_no_matching_index_yet", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		fieldName := fmt.Sprintf("field_%s", s.randString(4))

		visibleInMeta := atomic.NewBool(false)

		s.mock.EXPECT().CreateIndex(mock.Anything, mock.Anything).Return(merr.Success(), nil).Once()
		descCall := s.mock.EXPECT().DescribeIndex(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, dir *milvuspb.DescribeIndexRequest) (*milvuspb.DescribeIndexResponse, error) {
			var descs []*milvuspb.IndexDescription
			if visibleInMeta.Load() {
				descs = []*milvuspb.IndexDescription{
					{
						FieldName: fieldName,
						IndexName: fieldName,
						State:     commonpb.IndexState_Finished,
					},
				}
			}
			return &milvuspb.DescribeIndexResponse{
				Status:            merr.Success(),
				IndexDescriptions: descs,
			}, nil
		})
		defer descCall.Unset()

		task, err := s.client.CreateIndex(ctx, NewCreateIndexOption(collectionName, fieldName, index.NewSortedIndex()))
		s.Require().NoError(err)
		task.interval = 10 * time.Millisecond

		ch := make(chan error, 1)
		go func() {
			ch <- task.Await(ctx)
		}()

		select {
		case err := <-ch:
			s.FailNowf("Await returned early before index description appeared", "err=%v", err)
		case <-time.After(60 * time.Millisecond):
		}

		visibleInMeta.Store(true)

		select {
		case err := <-ch:
			s.NoError(err)
		case <-time.After(time.Second):
			s.FailNow("Await did not finish once index description appeared as Finished")
		}
	})

	s.Run("with_visible", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		fieldName := fmt.Sprintf("field_%s", s.randString(4))
		indexName := fmt.Sprintf("idx_%s", s.randString(6))

		// Default: visible key is omitted when WithVisible is not called.
		defaultReq := NewCreateIndexOption(collectionName, fieldName, index.NewInvertedIndex()).
			WithIndexName(indexName).
			Request()
		_, hasVisible := entity.KvPairsMap(defaultReq.GetExtraParams())[common.IndexVisibleKey]
		s.False(hasVisible)

		// Explicit visible=false + custom extra param preserved.
		optFalse := NewCreateIndexOption(collectionName, fieldName, index.NewInvertedIndex()).
			WithIndexName(indexName).
			WithVisible(false)
		optFalse.WithExtraParam(common.MmapEnabledKey, true)

		s.mock.EXPECT().CreateIndex(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, cir *milvuspb.CreateIndexRequest) (*commonpb.Status, error) {
			s.Equal(collectionName, cir.GetCollectionName())
			s.Equal(fieldName, cir.GetFieldName())
			s.Equal(indexName, cir.GetIndexName())
			params := entity.KvPairsMap(cir.GetExtraParams())
			s.Equal("false", params[common.IndexVisibleKey])
			s.Equal("true", params[common.MmapEnabledKey])
			return merr.Success(), nil
		}).Once()

		_, err := s.client.CreateIndex(ctx, optFalse)
		s.Require().NoError(err)

		// Explicit visible=true.
		reqTrue := NewCreateIndexOption(collectionName, fieldName, index.NewSortedIndex()).
			WithIndexName(indexName).
			WithVisible(true).
			Request()
		s.Equal("true", entity.KvPairsMap(reqTrue.GetExtraParams())[common.IndexVisibleKey])
	})

	s.Run("await_uses_resolved_index_name_from_extra_info", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		fieldName := "category"
		resolvedName := "idx_custom_auto"

		s.mock.EXPECT().CreateIndex(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, cir *milvuspb.CreateIndexRequest) (*commonpb.Status, error) {
			s.Equal(collectionName, cir.GetCollectionName())
			s.Equal(fieldName, cir.GetFieldName())
			s.Equal("", cir.GetIndexName())
			st := merr.Success()
			st.ExtraInfo = map[string]string{indexNameExtraKey: resolvedName}
			return st, nil
		}).Once()

		calls := 0
		s.mock.EXPECT().DescribeIndex(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, dir *milvuspb.DescribeIndexRequest) (*milvuspb.DescribeIndexResponse, error) {
			calls++
			s.Equal(collectionName, dir.GetCollectionName())
			// FieldName must be omitted once IndexName is known.
			s.Equal("", dir.GetFieldName())
			s.Equal(resolvedName, dir.GetIndexName())
			if calls == 1 {
				return &milvuspb.DescribeIndexResponse{
					Status: merr.Success(),
					IndexDescriptions: []*milvuspb.IndexDescription{
						{
							FieldName:            fieldName,
							IndexName:            "idx_other_failed",
							State:                commonpb.IndexState_Failed,
							IndexStateFailReason: "unrelated sibling",
						},
						{
							FieldName: fieldName,
							IndexName: resolvedName,
							State:     commonpb.IndexState_InProgress,
						},
					},
				}, nil
			}
			return &milvuspb.DescribeIndexResponse{
				Status: merr.Success(),
				IndexDescriptions: []*milvuspb.IndexDescription{
					{
						FieldName:            fieldName,
						IndexName:            "idx_other_failed",
						State:                commonpb.IndexState_Failed,
						IndexStateFailReason: "unrelated sibling",
					},
					{
						FieldName: fieldName,
						IndexName: resolvedName,
						State:     commonpb.IndexState_Finished,
					},
				},
			}, nil
		}).Times(2)

		task, err := s.client.CreateIndex(ctx, NewCreateIndexOption(collectionName, fieldName, index.NewAutoIndex(entity.L2)))
		s.Require().NoError(err)
		s.Equal(resolvedName, task.IndexName())
		s.NoError(task.Await(ctx))
		s.Equal(2, calls)
	})

	s.Run("await_pins_database_across_use_database", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		defer s.client.usingDatabase("")

		// Case 1: CreateIndex on db_a, then switch client to db_b before Await.
		s.client.usingDatabase("db_a")
		s.mock.EXPECT().CreateIndex(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, cir *milvuspb.CreateIndexRequest) (*commonpb.Status, error) {
			s.Equal("db_a", cir.GetDbName())
			st := merr.Success()
			st.ExtraInfo = map[string]string{indexNameExtraKey: "idx_a"}
			return st, nil
		}).Once()
		s.mock.EXPECT().DescribeIndex(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, dir *milvuspb.DescribeIndexRequest) (*milvuspb.DescribeIndexResponse, error) {
			s.Equal("db_a", dir.GetDbName())
			s.Equal(collectionName, dir.GetCollectionName())
			s.Equal("", dir.GetFieldName())
			s.Equal("idx_a", dir.GetIndexName())
			return &milvuspb.DescribeIndexResponse{
				Status: merr.Success(),
				IndexDescriptions: []*milvuspb.IndexDescription{
					{FieldName: "price", IndexName: "idx_a", State: commonpb.IndexState_Finished},
				},
			}, nil
		}).Once()

		taskA, err := s.client.CreateIndex(ctx, NewCreateIndexOption(collectionName, "price", index.NewInvertedIndex()))
		s.Require().NoError(err)
		taskA.interval = 10 * time.Millisecond
		s.client.usingDatabase("db_b")
		s.Require().NoError(taskA.Await(ctx))

		// Case 2: CreateIndex on implicit default DB (currentDB == ""), then switch to db_b before Await.
		s.client.usingDatabase("")
		s.mock.EXPECT().CreateIndex(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, cir *milvuspb.CreateIndexRequest) (*commonpb.Status, error) {
			s.Equal("", cir.GetDbName())
			st := merr.Success()
			st.ExtraInfo = map[string]string{indexNameExtraKey: "idx_default"}
			return st, nil
		}).Once()
		s.mock.EXPECT().DescribeIndex(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, dir *milvuspb.DescribeIndexRequest) (*milvuspb.DescribeIndexResponse, error) {
			s.Equal(defaultDBName, dir.GetDbName())
			s.Equal(collectionName, dir.GetCollectionName())
			s.Equal("", dir.GetFieldName())
			s.Equal("idx_default", dir.GetIndexName())
			return &milvuspb.DescribeIndexResponse{
				Status: merr.Success(),
				IndexDescriptions: []*milvuspb.IndexDescription{
					{FieldName: "price", IndexName: "idx_default", State: commonpb.IndexState_Finished},
				},
			}, nil
		}).Once()

		taskDef, err := s.client.CreateIndex(ctx, NewCreateIndexOption(collectionName, "price", index.NewInvertedIndex()))
		s.Require().NoError(err)
		taskDef.interval = 10 * time.Millisecond
		s.client.usingDatabase("db_b")
		s.Require().NoError(taskDef.Await(ctx))
	})
}

func (s *IndexSuite) TestListIndexes() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.Run("success", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		s.mock.EXPECT().DescribeIndex(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, dir *milvuspb.DescribeIndexRequest) (*milvuspb.DescribeIndexResponse, error) {
			s.Equal(collectionName, dir.GetCollectionName())
			return &milvuspb.DescribeIndexResponse{
				Status: merr.Success(),
				IndexDescriptions: []*milvuspb.IndexDescription{
					{IndexName: "test_idx"},
				},
			}, nil
		}).Once()

		names, err := s.client.ListIndexes(ctx, NewListIndexOption(collectionName))
		s.NoError(err)
		s.ElementsMatch([]string{"test_idx"}, names)
	})

	s.Run("exact_field_name_filtering", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))

		// Multiple indexes on a single field, StructArray sub-fields, and '/'-prefixed keys
		// all match via exact field_name equality without client-side path parsing.
		for _, tc := range []struct {
			fieldName string
			descs     []*milvuspb.IndexDescription
			expected  []string
		}{
			{
				fieldName: "category",
				descs: []*milvuspb.IndexDescription{
					{FieldName: "category", IndexName: "idx_cat_inv"},
					{FieldName: "category", IndexName: "idx_cat_sort"},
					{FieldName: "vec", IndexName: "idx_vec"},
				},
				expected: []string{"idx_cat_inv", "idx_cat_sort"},
			},
			{
				fieldName: "structA[str_val]",
				descs: []*milvuspb.IndexDescription{
					{FieldName: "structA[str_val]", IndexName: "idx_struct"},
					{FieldName: "other", IndexName: "idx_other"},
				},
				expected: []string{"idx_struct"},
			},
			{
				fieldName: "/foo",
				descs: []*milvuspb.IndexDescription{
					{FieldName: "/foo", IndexName: "idx_slash"},
					{FieldName: "other", IndexName: "idx_other"},
				},
				expected: []string{"idx_slash"},
			},
		} {
			s.mock.EXPECT().DescribeIndex(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, dir *milvuspb.DescribeIndexRequest) (*milvuspb.DescribeIndexResponse, error) {
				s.Equal(tc.fieldName, dir.GetFieldName())
				return &milvuspb.DescribeIndexResponse{
					Status:            merr.Success(),
					IndexDescriptions: tc.descs,
				}, nil
			}).Once()

			names, err := s.client.ListIndexes(ctx, NewListIndexOption(collectionName).WithFieldName(tc.fieldName))
			s.NoError(err)
			s.ElementsMatch(tc.expected, names)
		}
	})

	s.Run("failure", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		s.mock.EXPECT().DescribeIndex(mock.Anything, mock.Anything).Return(nil, merr.WrapErrServiceInternal("mocked")).Once()

		_, err := s.client.ListIndexes(ctx, NewListIndexOption(collectionName))
		s.Error(err)
	})
}

func (s *IndexSuite) TestDescribeIndex() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.Run("success", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		indexName := fmt.Sprintf("idx_%s", s.randString(6))
		s.mock.EXPECT().DescribeIndex(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, dir *milvuspb.DescribeIndexRequest) (*milvuspb.DescribeIndexResponse, error) {
			s.Equal(collectionName, dir.GetCollectionName())
			s.Equal(indexName, dir.GetIndexName())
			return &milvuspb.DescribeIndexResponse{
				Status: merr.Success(),
				IndexDescriptions: []*milvuspb.IndexDescription{
					{IndexName: indexName, Params: []*commonpb.KeyValuePair{
						{Key: index.IndexTypeKey, Value: string(index.FMINDEX)},
					}},
				},
			}, nil
		}).Once()

		indexDesc, err := s.client.DescribeIndex(ctx, NewDescribeIndexOption(collectionName, indexName))
		s.NoError(err)
		s.Equal(indexName, indexDesc.Name())
		s.EqualValues(index.FMINDEX, indexDesc.IndexType())
		s.EqualValues(index.FMINDEX, indexDesc.Params()[index.IndexTypeKey])
	})

	s.Run("no_index_found", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		indexName := fmt.Sprintf("idx_%s", s.randString(6))
		s.mock.EXPECT().DescribeIndex(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, dir *milvuspb.DescribeIndexRequest) (*milvuspb.DescribeIndexResponse, error) {
			s.Equal(collectionName, dir.GetCollectionName())
			s.Equal(indexName, dir.GetIndexName())
			return &milvuspb.DescribeIndexResponse{
				Status:            merr.Success(),
				IndexDescriptions: []*milvuspb.IndexDescription{},
			}, nil
		}).Once()

		_, err := s.client.DescribeIndex(ctx, NewDescribeIndexOption(collectionName, indexName))
		s.Error(err)
		s.ErrorIs(err, merr.ErrIndexNotFound)
	})

	s.Run("failure", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		indexName := fmt.Sprintf("idx_%s", s.randString(6))
		s.mock.EXPECT().DescribeIndex(mock.Anything, mock.Anything).Return(nil, merr.WrapErrServiceInternal("mocked")).Once()

		_, err := s.client.DescribeIndex(ctx, NewDescribeIndexOption(collectionName, indexName))
		s.Error(err)
	})
}

func (s *IndexSuite) TestDropIndexOption() {
	collectionName := fmt.Sprintf("coll_%s", s.randString(6))
	indexName := fmt.Sprintf("idx_%s", s.randString(6))
	opt := NewDropIndexOption(collectionName, indexName)
	req := opt.Request()

	s.Equal(collectionName, req.GetCollectionName())
	s.Equal(indexName, req.GetIndexName())
}

func (s *IndexSuite) TestDropIndex() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.Run("success", func() {
		s.mock.EXPECT().DropIndex(mock.Anything, mock.Anything).Return(merr.Success(), nil).Once()

		err := s.client.DropIndex(ctx, NewDropIndexOption("testCollection", "testIndex"))
		s.NoError(err)
	})

	s.Run("failure", func() {
		s.mock.EXPECT().DropIndex(mock.Anything, mock.Anything).Return(nil, merr.WrapErrServiceInternal("mocked")).Once()

		err := s.client.DropIndex(ctx, NewDropIndexOption("testCollection", "testIndex"))
		s.Error(err)
	})
}

func (s *IndexSuite) TestAlterIndexProperties() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.Run("success", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		indexName := fmt.Sprintf("idx_%s", s.randString(6))

		key := fmt.Sprintf("key_%s", s.randString(6))
		val := fmt.Sprintf("val_%s", s.randString(6))

		s.mock.EXPECT().AlterIndex(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, air *milvuspb.AlterIndexRequest) (*commonpb.Status, error) {
			s.Equal(collectionName, air.GetCollectionName())
			s.Equal(indexName, air.GetIndexName())
			if s.Len(air.GetExtraParams(), 1) {
				kv := air.GetExtraParams()[0]
				s.Equal(key, kv.GetKey())
				s.Equal(val, kv.GetValue())
			}

			return merr.Success(), nil
		}).Once()

		err := s.client.AlterIndexProperties(ctx, NewAlterIndexPropertiesOption(collectionName, indexName).WithProperty(key, val))
		s.NoError(err)
	})

	s.Run("failure", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		indexName := fmt.Sprintf("idx_%s", s.randString(6))

		key := fmt.Sprintf("key_%s", s.randString(6))
		val := fmt.Sprintf("val_%s", s.randString(6))
		s.mock.EXPECT().AlterIndex(mock.Anything, mock.Anything).Return(nil, merr.WrapErrServiceInternal("mocked")).Once()

		err := s.client.AlterIndexProperties(ctx, NewAlterIndexPropertiesOption(collectionName, indexName).WithProperty(key, val))
		s.Error(err)
	})

	s.Run("with_visible", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		indexName := fmt.Sprintf("idx_%s", s.randString(6))

		for _, visible := range []bool{false, true} {
			expected := "false"
			if visible {
				expected = "true"
			}
			s.mock.EXPECT().AlterIndex(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, air *milvuspb.AlterIndexRequest) (*commonpb.Status, error) {
				s.Equal(collectionName, air.GetCollectionName())
				s.Equal(indexName, air.GetIndexName())
				params := entity.KvPairsMap(air.GetExtraParams())
				s.Equal(expected, params[common.IndexVisibleKey])
				return merr.Success(), nil
			}).Once()

			err := s.client.AlterIndexProperties(ctx, NewAlterIndexPropertiesOption(collectionName, indexName).WithVisible(visible))
			s.Require().NoError(err)
		}
	})
}

func (s *IndexSuite) TestDropIndexProperties() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.Run("success", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		indexName := fmt.Sprintf("idx_%s", s.randString(6))

		key := fmt.Sprintf("key_%s", s.randString(6))

		s.mock.EXPECT().AlterIndex(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, air *milvuspb.AlterIndexRequest) (*commonpb.Status, error) {
			s.Equal(collectionName, air.GetCollectionName())
			s.Equal(indexName, air.GetIndexName())
			s.ElementsMatch([]string{key}, air.GetDeleteKeys())

			return merr.Success(), nil
		}).Once()

		err := s.client.DropIndexProperties(ctx, NewDropIndexPropertiesOption(collectionName, indexName, key))
		s.NoError(err)
	})

	s.Run("failure", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		indexName := fmt.Sprintf("idx_%s", s.randString(6))

		key := fmt.Sprintf("coll_%s", s.randString(6))
		s.mock.EXPECT().AlterIndex(mock.Anything, mock.Anything).Return(nil, merr.WrapErrServiceInternal("mocked")).Once()

		err := s.client.DropIndexProperties(ctx, NewDropIndexPropertiesOption(collectionName, indexName, key))
		s.Error(err)
	})

	s.Run("drop_visible", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		indexName := fmt.Sprintf("idx_%s", s.randString(6))

		s.mock.EXPECT().AlterIndex(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, air *milvuspb.AlterIndexRequest) (*commonpb.Status, error) {
			s.Equal(collectionName, air.GetCollectionName())
			s.Equal(indexName, air.GetIndexName())
			s.Equal([]string{common.IndexVisibleKey}, air.GetDeleteKeys())
			return merr.Success(), nil
		}).Once()

		err := s.client.DropIndexProperties(ctx, NewDropIndexPropertiesOption(collectionName, indexName, common.IndexVisibleKey))
		s.Require().NoError(err)
	})
}

func TestIndex(t *testing.T) {
	suite.Run(t, new(IndexSuite))
}
