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
	"math"
	"math/rand"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/internal/merr"
)

type MaintenanceSuite struct {
	MockSuiteBase
}

func TestLoadCollectionRefreshOption(t *testing.T) {
	for _, refresh := range []bool{false, true} {
		option := NewLoadCollectionOption("external").WithRefresh(refresh)
		if got := option.Request().GetRefresh(); got != refresh {
			t.Fatalf("request refresh = %v, want %v", got, refresh)
		}
		if got := option.IsRefresh(); got != refresh {
			t.Fatalf("wait refresh = %v, want %v", got, refresh)
		}
	}
}

func (s *MaintenanceSuite) TestLoadCollection() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.Run("success", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		fieldNames := []string{"id", "part", "vector"}
		replicaNum := rand.Intn(3) + 1
		rgs := []string{"rg1", "rg2"}

		done := atomic.NewBool(false)
		s.mock.EXPECT().LoadCollection(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, lcr *milvuspb.LoadCollectionRequest) (*commonpb.Status, error) {
			s.Equal(collectionName, lcr.GetCollectionName())
			s.ElementsMatch(fieldNames, lcr.GetLoadFields())
			s.True(lcr.SkipLoadDynamicField)
			s.EqualValues(replicaNum, lcr.GetReplicaNumber())
			s.ElementsMatch(rgs, lcr.GetResourceGroups())
			return merr.Success(), nil
		}).Once()
		s.mock.EXPECT().GetLoadingProgress(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, glpr *milvuspb.GetLoadingProgressRequest) (*milvuspb.GetLoadingProgressResponse, error) {
			s.Equal(collectionName, glpr.GetCollectionName())

			progress := int64(50)
			if done.Load() {
				progress = 100
			}

			return &milvuspb.GetLoadingProgressResponse{
				Status:   merr.Success(),
				Progress: progress,
			}, nil
		})
		defer s.mock.EXPECT().GetLoadingProgress(mock.Anything, mock.Anything).Unset()

		task, err := s.client.LoadCollection(ctx, NewLoadCollectionOption(collectionName).
			WithReplica(replicaNum).
			WithResourceGroup(rgs...).
			WithLoadFields(fieldNames...).
			WithSkipLoadDynamicField(true))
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

		s.mock.EXPECT().LoadCollection(mock.Anything, mock.Anything).Return(nil, merr.WrapErrServiceInternal("mocked")).Once()

		_, err := s.client.LoadCollection(ctx, NewLoadCollectionOption(collectionName))
		s.Error(err)
	})
}

func (s *MaintenanceSuite) TestLoadPartitionsRefresh() {
	for _, refresh := range []bool{false, true} {
		s.Run(fmt.Sprintf("refresh=%t", refresh), func() {
			s.resetMock()
			ctx, cancel := context.WithTimeout(s.T().Context(), 5*time.Second)
			defer cancel()

			s.mock.EXPECT().LoadPartitions(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, req *milvuspb.LoadPartitionsRequest) (*commonpb.Status, error) {
				s.Equal(refresh, req.GetRefresh())
				return merr.Success(), nil
			}).Once()

			// An already loaded partition can still be refreshing.
			s.mock.EXPECT().GetLoadingProgress(mock.Anything, mock.Anything).Return(&milvuspb.GetLoadingProgressResponse{
				Status: merr.Success(), Progress: 100, RefreshProgress: 50,
			}, nil).Once()
			s.mock.EXPECT().GetLoadingProgress(mock.Anything, mock.Anything).Return(&milvuspb.GetLoadingProgressResponse{
				Status: merr.Success(), Progress: 100, RefreshProgress: 100,
			}, nil).Maybe()

			opt := NewLoadPartitionsOption("books", "p1").WithRefresh(refresh)
			opt.interval = time.Millisecond
			task, err := s.client.LoadPartitions(ctx, opt)
			s.Require().NoError(err)
			s.Require().NoError(task.Await(ctx))

			wantPolls := 1
			if refresh {
				wantPolls = 2
			}
			s.mock.AssertNumberOfCalls(s.T(), "GetLoadingProgress", wantPolls)
		})
	}
}

func (s *MaintenanceSuite) TestLoadPartitions() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.Run("success", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		partitionName := fmt.Sprintf("part_%s", s.randString(6))
		fieldNames := []string{"id", "part", "vector"}
		replicaNum := rand.Intn(3) + 1
		rgs := []string{"rg1", "rg2"}

		done := atomic.NewBool(false)
		s.mock.EXPECT().LoadPartitions(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, lpr *milvuspb.LoadPartitionsRequest) (*commonpb.Status, error) {
			s.Equal(collectionName, lpr.GetCollectionName())
			s.ElementsMatch([]string{partitionName}, lpr.GetPartitionNames())
			s.ElementsMatch(fieldNames, lpr.GetLoadFields())
			s.True(lpr.SkipLoadDynamicField)
			s.EqualValues(replicaNum, lpr.GetReplicaNumber())
			s.ElementsMatch(rgs, lpr.GetResourceGroups())
			return merr.Success(), nil
		}).Once()
		s.mock.EXPECT().GetLoadingProgress(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, glpr *milvuspb.GetLoadingProgressRequest) (*milvuspb.GetLoadingProgressResponse, error) {
			s.Equal(collectionName, glpr.GetCollectionName())
			s.ElementsMatch([]string{partitionName}, glpr.GetPartitionNames())

			progress := int64(50)
			if done.Load() {
				progress = 100
			}

			return &milvuspb.GetLoadingProgressResponse{
				Status:   merr.Success(),
				Progress: progress,
			}, nil
		})
		defer s.mock.EXPECT().GetLoadingProgress(mock.Anything, mock.Anything).Unset()

		task, err := s.client.LoadPartitions(ctx, NewLoadPartitionsOption(collectionName, partitionName).
			WithReplica(replicaNum).
			WithResourceGroup(rgs...).
			WithLoadFields(fieldNames...).
			WithSkipLoadDynamicField(true))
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
		partitionName := fmt.Sprintf("part_%s", s.randString(6))

		s.mock.EXPECT().LoadPartitions(mock.Anything, mock.Anything).Return(nil, merr.WrapErrServiceInternal("mocked")).Once()

		_, err := s.client.LoadPartitions(ctx, NewLoadPartitionsOption(collectionName, partitionName))
		s.Error(err)
	})
}

func (s *MaintenanceSuite) TestReleaseCollection() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.Run("success", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		s.mock.EXPECT().ReleaseCollection(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, rcr *milvuspb.ReleaseCollectionRequest) (*commonpb.Status, error) {
			s.Equal(collectionName, rcr.GetCollectionName())
			return merr.Success(), nil
		}).Once()

		err := s.client.ReleaseCollection(ctx, NewReleaseCollectionOption(collectionName))
		s.NoError(err)
	})

	s.Run("failure", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		s.mock.EXPECT().ReleaseCollection(mock.Anything, mock.Anything).Return(nil, merr.WrapErrServiceInternal("mocked")).Once()

		err := s.client.ReleaseCollection(ctx, NewReleaseCollectionOption(collectionName))
		s.Error(err)
	})
}

func (s *MaintenanceSuite) TestReleasePartitions() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.Run("success", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		partitionName := fmt.Sprintf("part_%s", s.randString(6))
		s.mock.EXPECT().ReleasePartitions(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, rpr *milvuspb.ReleasePartitionsRequest) (*commonpb.Status, error) {
			s.Equal(collectionName, rpr.GetCollectionName())
			s.ElementsMatch([]string{partitionName}, rpr.GetPartitionNames())
			return merr.Success(), nil
		}).Once()

		err := s.client.ReleasePartitions(ctx, NewReleasePartitionsOptions(collectionName, partitionName))
		s.NoError(err)
	})

	s.Run("failure", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		partitionName := fmt.Sprintf("part_%s", s.randString(6))
		s.mock.EXPECT().ReleasePartitions(mock.Anything, mock.Anything).Return(nil, merr.WrapErrServiceInternal("mocked")).Once()

		err := s.client.ReleasePartitions(ctx, NewReleasePartitionsOptions(collectionName, partitionName))
		s.Error(err)
	})
}

func (s *MaintenanceSuite) TestFlush() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.Run("success", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))

		done := atomic.NewBool(false)
		s.mock.EXPECT().Flush(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, fr *milvuspb.FlushRequest) (*milvuspb.FlushResponse, error) {
			s.ElementsMatch([]string{collectionName}, fr.GetCollectionNames())
			return &milvuspb.FlushResponse{
				Status: merr.Success(),
				CollSegIDs: map[string]*schemapb.LongArray{
					collectionName: {Data: []int64{1, 2, 3}},
				},
				FlushCollSegIDs: map[string]*schemapb.LongArray{
					collectionName: {Data: []int64{1}},
				},
				CollFlushTs: map[string]uint64{collectionName: 321},
			}, nil
		}).Once()
		s.mock.EXPECT().GetFlushState(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, gfsr *milvuspb.GetFlushStateRequest) (*milvuspb.GetFlushStateResponse, error) {
			s.Equal(collectionName, gfsr.GetCollectionName())
			s.ElementsMatch([]int64{1, 2, 3}, gfsr.GetSegmentIDs())
			s.EqualValues(321, gfsr.GetFlushTs())
			return &milvuspb.GetFlushStateResponse{
				Status:  merr.Success(),
				Flushed: done.Load(),
			}, nil
		})
		defer s.mock.EXPECT().GetFlushState(mock.Anything, mock.Anything).Unset()

		task, err := s.client.Flush(ctx, NewFlushOption(collectionName))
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

	// A healthy Flush response that is missing the collection keys in
	// CollSegIDs/FlushCollSegIDs/CollFlushTs must not silently degrade to an
	// empty watch list (no segment IDs, flushTs == 0): that would make Await
	// poll GetFlushState with nothing to watch and the server would report
	// flushed immediately, fabricating a flush guarantee for data that was
	// never flushed. Flush must fail fast instead.
	s.Run("response missing collection map entries", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))

		s.mock.EXPECT().Flush(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, fr *milvuspb.FlushRequest) (*milvuspb.FlushResponse, error) {
			return &milvuspb.FlushResponse{
				Status: merr.Success(),
				// healthy status, but maps do not contain the collection
				CollSegIDs:      map[string]*schemapb.LongArray{},
				FlushCollSegIDs: map[string]*schemapb.LongArray{},
				CollFlushTs:     map[string]uint64{},
			}, nil
		}).Once()

		// GetFlushState must never be reached: register an expectation that
		// fails the test if Await polls it. The deferred Unset scopes the
		// expectation to this subtest — s.mock is shared across the suite, so
		// a lingering fail-if-invoked expectation would break later tests.
		// Save the call and defer Unset on the saved instance: a deferred
		// s.mock.EXPECT() chain would register a fresh bare expectation at
		// defer-statement evaluation time, relying on Unset's remove-all
		// matching semantics to clean it up.
		getFlushStateCall := s.mock.EXPECT().GetFlushState(mock.Anything, mock.Anything).
			RunAndReturn(func(ctx context.Context, gfsr *milvuspb.GetFlushStateRequest) (*milvuspb.GetFlushStateResponse, error) {
				s.FailNow("GetFlushState should not be called when Flush response misses the collection map entries")
				return nil, nil
			}).Maybe()
		defer getFlushStateCall.Unset()

		_, err := s.client.Flush(ctx, NewFlushOption(collectionName))
		s.Error(err)
		s.ErrorContains(err, collectionName)
	})

	s.Run("failure", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))

		s.mock.EXPECT().Flush(mock.Anything, mock.Anything).Return(nil, merr.WrapErrServiceInternal("mocked")).Once()

		_, err := s.client.Flush(ctx, NewFlushOption(collectionName))
		s.Error(err)
	})
}

func (s *MaintenanceSuite) TestFlushAll() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.Run("success + await", func() {
		done := atomic.NewBool(false)
		s.mock.EXPECT().FlushAll(mock.Anything, mock.Anything).Return(&milvuspb.FlushAllResponse{
			Status:     merr.Success(),
			FlushAllTs: 12345,
		}, nil).Once()
		s.mock.EXPECT().GetFlushAllState(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, r *milvuspb.GetFlushAllStateRequest) (*milvuspb.GetFlushAllStateResponse, error) {
			s.EqualValues(12345, r.GetFlushAllTs())
			return &milvuspb.GetFlushAllStateResponse{
				Status:  merr.Success(),
				Flushed: done.Load(),
			}, nil
		})
		defer s.mock.EXPECT().GetFlushAllState(mock.Anything, mock.Anything).Unset()

		task, err := s.client.FlushAll(ctx, NewFlushAllOption())
		s.NoError(err)
		s.EqualValues(12345, task.GetFlushAllTs())

		ch := make(chan struct{})
		go func() {
			defer close(ch)
			err := task.Await(ctx)
			s.NoError(err)
		}()

		select {
		case <-ch:
			s.FailNow("task done before flush-all state set to flushed")
		case <-time.After(500 * time.Millisecond):
		}

		done.Store(true)
		select {
		case <-ch:
		case <-time.After(5 * time.Second):
			s.FailNow("task not done after flush-all state set to flushed")
		}
	})

	s.Run("failure", func() {
		s.mock.EXPECT().FlushAll(mock.Anything, mock.Anything).Return(nil, merr.WrapErrServiceInternal("mocked")).Once()

		_, err := s.client.FlushAll(ctx, NewFlushAllOption())
		s.Error(err)
	})
}

func (s *MaintenanceSuite) TestGetFlushAllState() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.Run("flushed", func() {
		s.mock.EXPECT().GetFlushAllState(mock.Anything, mock.Anything).Return(&milvuspb.GetFlushAllStateResponse{
			Status:  merr.Success(),
			Flushed: true,
		}, nil).Once()

		flushed, err := s.client.GetFlushAllState(ctx, NewGetFlushAllStateOption(12345))
		s.NoError(err)
		s.True(flushed)
	})

	s.Run("not flushed", func() {
		s.mock.EXPECT().GetFlushAllState(mock.Anything, mock.Anything).Return(&milvuspb.GetFlushAllStateResponse{
			Status:  merr.Success(),
			Flushed: false,
		}, nil).Once()

		flushed, err := s.client.GetFlushAllState(ctx, NewGetFlushAllStateOption(12345))
		s.NoError(err)
		s.False(flushed)
	})

	s.Run("failure", func() {
		s.mock.EXPECT().GetFlushAllState(mock.Anything, mock.Anything).Return(nil, merr.WrapErrServiceInternal("mocked")).Once()

		_, err := s.client.GetFlushAllState(ctx, NewGetFlushAllStateOption(12345))
		s.Error(err)
	})
}

func TestParseOptimizeTargetSize(t *testing.T) {
	// no-unit values are treated as bytes; 2048 B is below 1MB so it errors.
	mb, norm, err := parseOptimizeTargetSize("2048")
	require.Error(t, err)
	require.Empty(t, mb)
	require.Empty(t, norm)

	mb, norm, err = parseOptimizeTargetSize("512MB")
	require.NoError(t, err)
	require.EqualValues(t, 512, mb)
	require.Equal(t, "512MB", norm)

	mb, norm, err = parseOptimizeTargetSize("1GB")
	require.NoError(t, err)
	require.EqualValues(t, 1024, mb)
	require.Equal(t, "1024MB", norm)

	// empty -> pymilvus default sentinel (1<<63)-1, which drives the server's
	// force-merge ManualTrigger path rather than the TargetSize==0 branch.
	mb, norm, err = parseOptimizeTargetSize("")
	require.NoError(t, err)
	require.Equal(t, int64(math.MaxInt64), mb)
	require.Empty(t, norm)

	// absurd sizes that would overflow int64 MB are rejected client-side.
	_, _, err = parseOptimizeTargetSize("9000000000000TB")
	require.Error(t, err)
}

func (s *MaintenanceSuite) TestOptimize() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	collectionName := fmt.Sprintf("coll_%s", s.randString(6))
	schema := entity.NewSchema().WithName(collectionName).
		WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().WithName("vector").WithDataType(entity.FieldTypeFloatVector).WithDim(8))

	s.Run("invalid target size", func() {
		_, err := s.client.Optimize(ctx, NewOptimizeOption(collectionName).WithTargetSize("10x"))
		s.Error(err)
	})

	s.Run("success", func() {
		s.resetMock()
		s.setupDescribeCollection(collectionName, schema)
		s.mock.EXPECT().DescribeIndex(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.DescribeIndexRequest) (*milvuspb.DescribeIndexResponse, error) {
			return &milvuspb.DescribeIndexResponse{
				Status: merr.Success(),
				IndexDescriptions: []*milvuspb.IndexDescription{
					{FieldName: "vector", IndexName: "vector_idx", State: commonpb.IndexState_Finished},
				},
			}, nil
		})
		s.mock.EXPECT().ManualCompaction(mock.Anything, mock.Anything).Return(&milvuspb.ManualCompactionResponse{
			Status:       merr.Success(),
			CompactionID: 42,
		}, nil).Once()
		s.mock.EXPECT().GetCompactionState(mock.Anything, mock.Anything).Return(&milvuspb.GetCompactionStateResponse{
			Status: merr.Success(),
			State:  commonpb.CompactionState_Completed,
		}, nil).Once()
		s.mock.EXPECT().GetLoadState(mock.Anything, mock.Anything).Return(&milvuspb.GetLoadStateResponse{
			Status: merr.Success(),
			State:  commonpb.LoadState_LoadStateLoaded,
		}, nil).Once()
		s.mock.EXPECT().LoadCollection(mock.Anything, mock.Anything).Return(&commonpb.Status{ErrorCode: commonpb.ErrorCode_Success}, nil).Once()
		s.mock.EXPECT().GetLoadingProgress(mock.Anything, mock.Anything).Return(&milvuspb.GetLoadingProgressResponse{
			Status:          merr.Success(),
			RefreshProgress: 100,
		}, nil).Once()

		task, err := s.client.Optimize(ctx, NewOptimizeOption(collectionName).WithTargetSize("512MB"))
		s.NoError(err)
		s.NoError(task.Await(ctx))
		// Await is idempotent: a second call must not re-run the orchestration
		// (the ManualCompaction expectation is .Once, so a re-run would panic).
		s.NoError(task.Await(ctx))
		s.EqualValues(42, task.GetCompactionID())
		result := task.Result()
		s.NotNil(result)
		s.Equal("success", result.Status)
		s.EqualValues(42, result.CompactionID)
		s.Equal("512MB", result.TargetSize)
		s.Equal([]string{
			"waiting for indexes",
			"compacting",
			"waiting for compaction",
			"waiting for index rebuild",
			"refreshing load",
		}, result.Progress)
	})

	s.Run("index build failed", func() {
		s.resetMock()
		s.setupDescribeCollection(collectionName, schema)
		s.mock.EXPECT().DescribeIndex(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.DescribeIndexRequest) (*milvuspb.DescribeIndexResponse, error) {
			return &milvuspb.DescribeIndexResponse{
				Status: merr.Success(),
				IndexDescriptions: []*milvuspb.IndexDescription{
					{FieldName: "vector", IndexName: "vector_idx", State: commonpb.IndexState_Failed},
				},
			}, nil
		})

		task, err := s.client.Optimize(ctx, NewOptimizeOption(collectionName))
		s.NoError(err)
		s.Error(task.Await(ctx))
	})
}

func (s *MaintenanceSuite) TestGetCompactionPlans() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.Run("success", func() {
		s.resetMock()
		s.mock.EXPECT().GetCompactionStateWithPlans(mock.Anything, mock.Anything).Return(&milvuspb.GetCompactionPlansResponse{
			Status: merr.Success(),
			State:  commonpb.CompactionState_Completed,
			MergeInfos: []*milvuspb.CompactionMergeInfo{
				{
					Sources:      []int64{1, 2},
					Target:       3,
					Targets:      []int64{3},
					PlanId:       10,
					TriggerId:    20,
					CollectionId: 100,
					Channel:      "ch",
					Type:         commonpb.CompactionType_CompactionTypeMajor,
					State:        commonpb.CompactionTaskState_CompactionTaskStateCompleted,
				},
			},
		}, nil).Once()

		result, err := s.client.GetCompactionPlans(ctx, NewGetCompactionPlansOption(42))
		s.NoError(err)
		s.Require().NotNil(result)
		s.EqualValues(42, result.CompactionID)
		s.Equal(entity.CompactionState(commonpb.CompactionState_Completed), result.State)
		s.Len(result.Plans, 1)
		s.Equal([]int64{1, 2}, result.Plans[0].Sources)
		s.EqualValues(3, result.Plans[0].Target)
		s.EqualValues(10, result.Plans[0].PlanID)
		s.EqualValues(20, result.Plans[0].TriggerID)
		s.EqualValues(100, result.Plans[0].CollectionID)
		s.Equal("ch", result.Plans[0].Channel)
		s.Equal(entity.CompactionType(commonpb.CompactionType_CompactionTypeMajor), result.Plans[0].Type)
		s.Equal(entity.CompactionTaskState(commonpb.CompactionTaskState_CompactionTaskStateCompleted), result.Plans[0].State)
	})

	s.Run("failure", func() {
		s.resetMock()
		s.mock.EXPECT().GetCompactionStateWithPlans(mock.Anything, mock.Anything).Return(nil, merr.WrapErrServiceInternal("mocked")).Once()

		_, err := s.client.GetCompactionPlans(ctx, NewGetCompactionPlansOption(42))
		s.Error(err)
	})
}

func (s *MaintenanceSuite) TestListCompactionTasks() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.Run("success", func() {
		s.resetMock()
		s.mock.EXPECT().GetCompactionStateWithPlans(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.GetCompactionPlansRequest) (*milvuspb.GetCompactionPlansResponse, error) {
			s.Equal("test_coll", req.GetCollectionName())
			return &milvuspb.GetCompactionPlansResponse{
				Status: merr.Success(),
				State:  commonpb.CompactionState_Executing,
				MergeInfos: []*milvuspb.CompactionMergeInfo{
					{
						Sources:       []int64{5},
						Target:        6,
						FailureReason: "no-reason",
					},
				},
			}, nil
		})

		result, err := s.client.ListCompactionTasks(ctx, NewListCompactionTasksOption("test_coll"))
		s.NoError(err)
		s.Require().NotNil(result)
		s.Equal("test_coll", result.CollectionName)
		s.Equal(entity.CompactionState(commonpb.CompactionState_Executing), result.State)
		s.Len(result.Plans, 1)
		s.Equal([]int64{5}, result.Plans[0].Sources)
		s.EqualValues(6, result.Plans[0].Target)
		s.Equal("no-reason", result.Plans[0].FailureReason)
	})

	s.Run("failure", func() {
		s.resetMock()
		s.mock.EXPECT().GetCompactionStateWithPlans(mock.Anything, mock.Anything).Return(nil, merr.WrapErrServiceInternal("mocked")).Once()

		_, err := s.client.ListCompactionTasks(ctx, NewListCompactionTasksOption("test_coll"))
		s.Error(err)
	})
}

func (s *MaintenanceSuite) TestRefreshLoad() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.Run("success", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))

		done := atomic.NewBool(false)
		s.mock.EXPECT().LoadCollection(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, lcr *milvuspb.LoadCollectionRequest) (*commonpb.Status, error) {
			s.Equal(collectionName, lcr.GetCollectionName())
			s.True(lcr.GetRefresh())
			return merr.Success(), nil
		}).Once()
		s.mock.EXPECT().GetLoadingProgress(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, glpr *milvuspb.GetLoadingProgressRequest) (*milvuspb.GetLoadingProgressResponse, error) {
			s.Equal(collectionName, glpr.GetCollectionName())

			progress := int64(50)
			if done.Load() {
				progress = 100
			}

			return &milvuspb.GetLoadingProgressResponse{
				Status:          merr.Success(),
				RefreshProgress: progress,
			}, nil
		})
		defer s.mock.EXPECT().GetLoadingProgress(mock.Anything, mock.Anything).Unset()

		task, err := s.client.RefreshLoad(ctx, NewRefreshLoadOption(collectionName))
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

		s.mock.EXPECT().LoadCollection(mock.Anything, mock.Anything).Return(nil, merr.WrapErrServiceInternal("mocked")).Once()

		_, err := s.client.RefreshLoad(ctx, NewRefreshLoadOption(collectionName))
		s.Error(err)
	})
}

func (s *MaintenanceSuite) TestCompact() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.Run("success", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		compactID := rand.Int63()

		s.mock.EXPECT().ManualCompaction(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, cr *milvuspb.ManualCompactionRequest) (*milvuspb.ManualCompactionResponse, error) {
			s.Equal(collectionName, cr.GetCollectionName())
			return &milvuspb.ManualCompactionResponse{
				CompactionID: compactID,
			}, nil
		}).Once()

		id, err := s.client.Compact(ctx, NewCompactOption(collectionName))
		s.NoError(err)
		s.Equal(compactID, id)
	})

	s.Run("failure", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))

		s.mock.EXPECT().ManualCompaction(mock.Anything, mock.Anything).Return(nil, merr.WrapErrServiceInternal("mocked")).Once()

		_, err := s.client.Compact(ctx, NewCompactOption(collectionName))
		s.Error(err)
	})
}

func (s *MaintenanceSuite) TestGetCompactionState() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.Run("success", func() {
		compactID := rand.Int63()

		s.mock.EXPECT().GetCompactionState(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, gcsr *milvuspb.GetCompactionStateRequest) (*milvuspb.GetCompactionStateResponse, error) {
			s.Equal(compactID, gcsr.GetCompactionID())
			return &milvuspb.GetCompactionStateResponse{
				Status: merr.Success(),
				State:  commonpb.CompactionState_Completed,
			}, nil
		}).Once()

		state, err := s.client.GetCompactionState(ctx, NewGetCompactionStateOption(compactID))
		s.NoError(err)
		s.Equal(entity.CompactionStateCompleted, state)
	})

	s.Run("failure", func() {
		compactID := rand.Int63()

		s.mock.EXPECT().GetCompactionState(mock.Anything, mock.Anything).Return(nil, merr.WrapErrServiceInternal("mocked")).Once()

		_, err := s.client.GetCompactionState(ctx, NewGetCompactionStateOption(compactID))
		s.Error(err)
	})
}

func (s *MaintenanceSuite) TestGetLoadState() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.Run("success", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))
		progress := rand.Int63n(100)

		s.mock.EXPECT().GetLoadState(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, glsr *milvuspb.GetLoadStateRequest) (*milvuspb.GetLoadStateResponse, error) {
			s.Equal(collectionName, glsr.GetCollectionName())
			return &milvuspb.GetLoadStateResponse{
				Status: merr.Success(),
				State:  commonpb.LoadState_LoadStateLoading,
			}, nil
		}).Once()
		s.mock.EXPECT().GetLoadingProgress(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, glpr *milvuspb.GetLoadingProgressRequest) (*milvuspb.GetLoadingProgressResponse, error) {
			s.Equal(collectionName, glpr.GetCollectionName())
			return &milvuspb.GetLoadingProgressResponse{
				Status:   merr.Success(),
				Progress: progress,
			}, nil
		}).Once()

		state, err := s.client.GetLoadState(ctx, NewGetLoadStateOption(collectionName))
		s.NoError(err)
		s.Equal(entity.LoadStateLoading, state.State)
		s.Equal(progress, state.Progress)
	})

	s.Run("failure", func() {
		collectionName := fmt.Sprintf("coll_%s", s.randString(6))

		s.mock.EXPECT().GetLoadState(mock.Anything, mock.Anything).Return(nil, merr.WrapErrServiceInternal("mocked")).Once()

		_, err := s.client.GetLoadState(ctx, NewGetLoadStateOption(collectionName))
		s.Error(err)
	})
}

func (s *MaintenanceSuite) TestListQuerySegments() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.Run("success", func() {
		s.resetMock()
		s.mock.EXPECT().GetQuerySegmentInfo(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.GetQuerySegmentInfoRequest) (*milvuspb.GetQuerySegmentInfoResponse, error) {
			s.Equal("coll", req.GetCollectionName())
			return &milvuspb.GetQuerySegmentInfoResponse{
				Status: merr.Success(),
				Infos: []*milvuspb.QuerySegmentInfo{
					{SegmentID: 1, CollectionID: 100, NumRows: 10, State: commonpb.SegmentState_Sealed},
					{SegmentID: 2, CollectionID: 100, NumRows: 20},
				},
			}, nil
		})
		infos, err := s.client.ListQuerySegments(ctx, NewListQuerySegmentsOption("coll"))
		s.NoError(err)
		s.Len(infos, 2)
		s.EqualValues(1, infos[0].SegmentID)
		s.EqualValues(10, infos[0].NumRows)
		s.Equal(commonpb.SegmentState_Sealed, infos[0].State)
	})

	s.Run("failure", func() {
		s.resetMock()
		s.mock.EXPECT().GetQuerySegmentInfo(mock.Anything, mock.Anything).Return(nil, merr.WrapErrServiceInternal("mocked")).Once()
		_, err := s.client.ListQuerySegments(ctx, NewListQuerySegmentsOption("coll"))
		s.Error(err)
	})
}

func TestMaintenance(t *testing.T) {
	suite.Run(t, new(MaintenanceSuite))
}
