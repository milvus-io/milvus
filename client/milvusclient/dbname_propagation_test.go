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
	"testing"

	mock "github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/index"
	"github.com/milvus-io/milvus/client/v3/internal/merr"
)

// targetDB is a non-default database used to verify that control-plane
// operations reach the server with the client's current database instead of
// silently falling back to the default one.
const targetDB = "db2"

type DbNamePropagationSuite struct {
	MockSuiteBase
}

func TestDbNamePropagation(t *testing.T) {
	suite.Run(t, new(DbNamePropagationSuite))
}

// useTargetDB switches the client to a non-default database, simulating a
// multi-database user.
func (s *DbNamePropagationSuite) useTargetDB() {
	err := s.client.UseDatabase(context.Background(), NewUseDatabaseOption(targetDB))
	s.Require().NoError(err)
}

func (s *DbNamePropagationSuite) TestFlush() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.useTargetDB()

	s.mock.EXPECT().Flush(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.FlushRequest) (*milvuspb.FlushResponse, error) {
		s.Equal(targetDB, req.GetDbName(), "Flush must carry the current database")
		return &milvuspb.FlushResponse{Status: merr.Success()}, nil
	}).Once()

	_, err := s.client.Flush(ctx, NewFlushOption("coll_flush"))
	s.Require().NoError(err)
}

func (s *DbNamePropagationSuite) TestFlushAwaitGetFlushState() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.useTargetDB()

	s.mock.EXPECT().Flush(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.FlushRequest) (*milvuspb.FlushResponse, error) {
		s.Equal(targetDB, req.GetDbName())
		return &milvuspb.FlushResponse{Status: merr.Success()}, nil
	}).Once()
	task, err := s.client.Flush(ctx, NewFlushOption("coll_flush"))
	s.Require().NoError(err)

	s.mock.EXPECT().GetFlushState(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.GetFlushStateRequest) (*milvuspb.GetFlushStateResponse, error) {
		s.Equal(targetDB, req.GetDbName(), "GetFlushState polling must carry the database captured at Flush time")
		return &milvuspb.GetFlushStateResponse{Status: merr.Success(), Flushed: true}, nil
	}).Once()
	s.Require().NoError(task.Await(ctx))
}

func (s *DbNamePropagationSuite) TestLoadCollection() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.useTargetDB()

	s.mock.EXPECT().LoadCollection(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.LoadCollectionRequest) (*commonpb.Status, error) {
		s.Equal(targetDB, req.GetDbName(), "LoadCollection must carry the current database")
		return merr.Success(), nil
	}).Once()

	task, err := s.client.LoadCollection(ctx, NewLoadCollectionOption("coll_load"))
	s.Require().NoError(err)

	s.mock.EXPECT().GetLoadingProgress(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.GetLoadingProgressRequest) (*milvuspb.GetLoadingProgressResponse, error) {
		s.Equal(targetDB, req.GetDbName(), "LoadCollection polling must carry the database captured at load time")
		return &milvuspb.GetLoadingProgressResponse{Status: merr.Success(), Progress: 100}, nil
	}).Once()
	s.Require().NoError(task.Await(ctx))
}

func (s *DbNamePropagationSuite) TestLoadPartitions() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.useTargetDB()

	s.mock.EXPECT().LoadPartitions(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.LoadPartitionsRequest) (*commonpb.Status, error) {
		s.Equal(targetDB, req.GetDbName(), "LoadPartitions must carry the current database")
		return merr.Success(), nil
	}).Once()

	task, err := s.client.LoadPartitions(ctx, NewLoadPartitionsOption("coll_load", "p1", "p2"))
	s.Require().NoError(err)

	s.mock.EXPECT().GetLoadingProgress(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.GetLoadingProgressRequest) (*milvuspb.GetLoadingProgressResponse, error) {
		s.Equal(targetDB, req.GetDbName(), "LoadPartitions polling must carry the database captured at load time")
		return &milvuspb.GetLoadingProgressResponse{Status: merr.Success(), Progress: 100}, nil
	}).Once()
	s.Require().NoError(task.Await(ctx))
}

func (s *DbNamePropagationSuite) TestGetLoadState() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.useTargetDB()

	s.mock.EXPECT().GetLoadState(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.GetLoadStateRequest) (*milvuspb.GetLoadStateResponse, error) {
		s.Equal(targetDB, req.GetDbName(), "GetLoadState must carry the current database")
		return &milvuspb.GetLoadStateResponse{Status: merr.Success(), State: commonpb.LoadState_LoadStateLoaded}, nil
	}).Once()

	_, err := s.client.GetLoadState(ctx, NewGetLoadStateOption("coll_state"))
	s.Require().NoError(err)
}

func (s *DbNamePropagationSuite) TestReleaseCollection() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.useTargetDB()

	s.mock.EXPECT().ReleaseCollection(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.ReleaseCollectionRequest) (*commonpb.Status, error) {
		s.Equal(targetDB, req.GetDbName(), "ReleaseCollection must carry the current database")
		return merr.Success(), nil
	}).Once()

	err := s.client.ReleaseCollection(ctx, NewReleaseCollectionOption("coll_release"))
	s.Require().NoError(err)
}

func (s *DbNamePropagationSuite) TestReleasePartitions() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.useTargetDB()

	s.mock.EXPECT().ReleasePartitions(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.ReleasePartitionsRequest) (*commonpb.Status, error) {
		s.Equal(targetDB, req.GetDbName(), "ReleasePartitions must carry the current database")
		return merr.Success(), nil
	}).Once()

	err := s.client.ReleasePartitions(ctx, NewReleasePartitionsOptions("coll_release", "p1"))
	s.Require().NoError(err)
}

func (s *DbNamePropagationSuite) TestRefreshLoad() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.useTargetDB()

	s.mock.EXPECT().LoadCollection(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.LoadCollectionRequest) (*commonpb.Status, error) {
		s.Equal(targetDB, req.GetDbName(), "RefreshLoad must carry the current database")
		return merr.Success(), nil
	}).Once()

	_, err := s.client.RefreshLoad(ctx, NewRefreshLoadOption("coll_refresh"))
	s.Require().NoError(err)
}

func (s *DbNamePropagationSuite) TestCompact() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.useTargetDB()

	s.mock.EXPECT().ManualCompaction(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.ManualCompactionRequest) (*milvuspb.ManualCompactionResponse, error) {
		s.Equal(targetDB, req.GetDbName(), "Compact must carry the current database")
		return &milvuspb.ManualCompactionResponse{Status: merr.Success(), CompactionID: 1}, nil
	}).Once()

	_, err := s.client.Compact(ctx, NewCompactOption("coll_compact"))
	s.Require().NoError(err)
}

func (s *DbNamePropagationSuite) TestCreatePartition() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.useTargetDB()

	s.mock.EXPECT().CreatePartition(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.CreatePartitionRequest) (*commonpb.Status, error) {
		s.Equal(targetDB, req.GetDbName(), "CreatePartition must carry the current database")
		return merr.Success(), nil
	}).Once()

	err := s.client.CreatePartition(ctx, NewCreatePartitionOption("coll_part", "p_new"))
	s.Require().NoError(err)
}

func (s *DbNamePropagationSuite) TestDropPartition() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.useTargetDB()

	s.mock.EXPECT().DropPartition(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.DropPartitionRequest) (*commonpb.Status, error) {
		s.Equal(targetDB, req.GetDbName(), "DropPartition must carry the current database")
		return merr.Success(), nil
	}).Once()

	err := s.client.DropPartition(ctx, NewDropPartitionOption("coll_part", "p_drop"))
	s.Require().NoError(err)
}

func (s *DbNamePropagationSuite) TestHasPartition() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.useTargetDB()

	s.mock.EXPECT().HasPartition(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.HasPartitionRequest) (*milvuspb.BoolResponse, error) {
		s.Equal(targetDB, req.GetDbName(), "HasPartition must carry the current database")
		return &milvuspb.BoolResponse{Status: merr.Success(), Value: true}, nil
	}).Once()

	has, err := s.client.HasPartition(ctx, NewHasPartitionOption("coll_part", "p1"))
	s.Require().NoError(err)
	s.Require().True(has)
}

func (s *DbNamePropagationSuite) TestListPartitions() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.useTargetDB()

	s.mock.EXPECT().ShowPartitions(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.ShowPartitionsRequest) (*milvuspb.ShowPartitionsResponse, error) {
		s.Equal(targetDB, req.GetDbName(), "ListPartitions must carry the current database")
		return &milvuspb.ShowPartitionsResponse{
			Status:         merr.Success(),
			PartitionNames: []string{"p1", "p2"},
		}, nil
	}).Once()

	names, err := s.client.ListPartitions(ctx, NewListPartitionOption("coll_part"))
	s.Require().NoError(err)
	s.Require().Equal([]string{"p1", "p2"}, names)
}

func (s *DbNamePropagationSuite) TestGetPartitionStats() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.useTargetDB()

	s.mock.EXPECT().GetPartitionStatistics(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.GetPartitionStatisticsRequest) (*milvuspb.GetPartitionStatisticsResponse, error) {
		s.Equal(targetDB, req.GetDbName(), "GetPartitionStats must carry the current database")
		return &milvuspb.GetPartitionStatisticsResponse{
			Status: merr.Success(),
			Stats: []*commonpb.KeyValuePair{
				{Key: "row_count", Value: "1"},
			},
		}, nil
	}).Once()

	_, err := s.client.GetPartitionStats(ctx, NewGetPartitionStatsOption("coll_part", "p1"))
	s.Require().NoError(err)
}

func (s *DbNamePropagationSuite) TestCreateIndex() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.useTargetDB()

	s.mock.EXPECT().CreateIndex(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.CreateIndexRequest) (*commonpb.Status, error) {
		s.Equal(targetDB, req.GetDbName(), "CreateIndex must carry the current database")
		return merr.Success(), nil
	}).Once()

	_, err := s.client.CreateIndex(ctx, NewCreateIndexOption("coll_index", "vector", index.NewGenericIndex("idx", map[string]string{"metric_type": "L2"})))
	s.Require().NoError(err)
}

func (s *DbNamePropagationSuite) TestListIndexes() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.useTargetDB()

	s.mock.EXPECT().DescribeIndex(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.DescribeIndexRequest) (*milvuspb.DescribeIndexResponse, error) {
		s.Equal(targetDB, req.GetDbName(), "ListIndexes must carry the current database")
		return &milvuspb.DescribeIndexResponse{
			Status: merr.Success(),
			IndexDescriptions: []*milvuspb.IndexDescription{
				{IndexName: "idx_1", Params: entity.MapKvPairs(map[string]string{"index_type": "HNSW"})},
			},
		}, nil
	}).Once()

	names, err := s.client.ListIndexes(ctx, NewListIndexOption("coll_index"))
	s.Require().NoError(err)
	s.Require().Equal([]string{"idx_1"}, names)
}

func (s *DbNamePropagationSuite) TestDescribeIndex() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.useTargetDB()

	s.mock.EXPECT().DescribeIndex(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.DescribeIndexRequest) (*milvuspb.DescribeIndexResponse, error) {
		s.Equal(targetDB, req.GetDbName(), "DescribeIndex must carry the current database")
		return &milvuspb.DescribeIndexResponse{
			Status: merr.Success(),
			IndexDescriptions: []*milvuspb.IndexDescription{
				{IndexName: "idx_1"},
			},
		}, nil
	}).Once()

	_, err := s.client.DescribeIndex(ctx, NewDescribeIndexOption("coll_index", "idx_1"))
	s.Require().NoError(err)
}

func (s *DbNamePropagationSuite) TestDropIndex() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.useTargetDB()

	s.mock.EXPECT().DropIndex(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.DropIndexRequest) (*commonpb.Status, error) {
		s.Equal(targetDB, req.GetDbName(), "DropIndex must carry the current database")
		return merr.Success(), nil
	}).Once()

	err := s.client.DropIndex(ctx, NewDropIndexOption("coll_index", "idx_1"))
	s.Require().NoError(err)
}

func (s *DbNamePropagationSuite) TestAlterIndexProperties() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.useTargetDB()

	s.mock.EXPECT().AlterIndex(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.AlterIndexRequest) (*commonpb.Status, error) {
		s.Equal(targetDB, req.GetDbName(), "AlterIndexProperties must carry the current database")
		return merr.Success(), nil
	}).Once()

	err := s.client.AlterIndexProperties(ctx, NewAlterIndexPropertiesOption("coll_index", "idx_1"))
	s.Require().NoError(err)
}

func (s *DbNamePropagationSuite) TestDropIndexProperties() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.useTargetDB()

	s.mock.EXPECT().AlterIndex(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.AlterIndexRequest) (*commonpb.Status, error) {
		s.Equal(targetDB, req.GetDbName(), "DropIndexProperties must carry the current database")
		return merr.Success(), nil
	}).Once()

	err := s.client.DropIndexProperties(ctx, NewDropIndexPropertiesOption("coll_index", "idx_1", "mmap.enabled"))
	s.Require().NoError(err)
}

func (s *DbNamePropagationSuite) TestDefaultDbUntouched() {
	// Without UseDatabase the requests keep carrying the configured (empty)
	// database, which the server resolves to "default" — backward compatible.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.mock.EXPECT().ReleaseCollection(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.ReleaseCollectionRequest) (*commonpb.Status, error) {
		return merr.Success(), nil
	}).Once()

	err := s.client.ReleaseCollection(ctx, NewReleaseCollectionOption("coll_default"))
	s.Require().NoError(err)
}
