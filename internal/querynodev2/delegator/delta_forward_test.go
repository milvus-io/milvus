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

package delegator

import (
	"context"
	"math/rand"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/cluster"
	"github.com/milvus-io/milvus/internal/querynodev2/pkoracle"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mq/msgstream"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/util/lifetime"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type StreamingForwardSuite struct {
	suite.Suite

	collectionID  int64
	partitionIDs  []int64
	replicaID     int64
	vchannelName  string
	version       int64
	workerManager *cluster.MockManager
	manager       *segments.Manager
	loader        *segments.MockLoader
	mq            *msgstream.MockMsgStream

	delegator    *shardDelegator
	chunkManager storage.ChunkManager
	rootPath     string
}

func (s *StreamingForwardSuite) SetupSuite() {
	paramtable.Init()
	paramtable.SetNodeID(1)
}

func (s *StreamingForwardSuite) SetupTest() {
	paramtable.Get().Save(paramtable.Get().CommonCfg.EnableGrowingSourceFlush.Key, "false")
	s.T().Cleanup(func() {
		paramtable.Get().Reset(paramtable.Get().CommonCfg.EnableGrowingSourceFlush.Key)
	})

	s.collectionID = 1000
	s.partitionIDs = []int64{500, 501}
	s.replicaID = 65535
	s.vchannelName = "rootcoord-dml_1000_v0"
	s.version = 2000
	s.workerManager = &cluster.MockManager{}
	s.manager = segments.NewManager()
	s.loader = &segments.MockLoader{}
	s.loader.EXPECT().
		Load(mock.Anything, s.collectionID, segments.SegmentTypeGrowing, int64(0), mock.Anything).
		Call.Return(func(ctx context.Context, collectionID int64, segmentType segments.SegmentType, version int64, infos ...*querypb.SegmentLoadInfo) []segments.Segment {
		return lo.Map(infos, func(info *querypb.SegmentLoadInfo, _ int) segments.Segment {
			ms := &segments.MockSegment{}
			ms.EXPECT().ID().Return(info.GetSegmentID())
			ms.EXPECT().Type().Return(segments.SegmentTypeGrowing)
			ms.EXPECT().Partition().Return(info.GetPartitionID())
			ms.EXPECT().Collection().Return(info.GetCollectionID())
			ms.EXPECT().Indexes().Return(nil)
			ms.EXPECT().RowNum().Return(info.GetNumOfRows())
			ms.EXPECT().LoadInfo().Return(info)
			ms.EXPECT().Delete(mock.Anything, mock.Anything, mock.Anything).Return(nil)
			return ms
		})
	}, nil)

	// init schema
	s.manager.Collection.PutOrRef(s.collectionID, &schemapb.CollectionSchema{
		Name: "TestCollection",
		Fields: []*schemapb.FieldSchema{
			{
				Name:         "id",
				FieldID:      100,
				IsPrimaryKey: true,
				DataType:     schemapb.DataType_Int64,
				AutoID:       true,
			},
			{
				Name:         "vector",
				FieldID:      101,
				IsPrimaryKey: false,
				DataType:     schemapb.DataType_BinaryVector,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   common.DimKey,
						Value: "128",
					},
				},
			},
		},
	}, &segcorepb.CollectionIndexMeta{
		MaxIndexRowCount: 100,
		IndexMetas: []*segcorepb.FieldIndexMeta{
			{
				FieldID:      101,
				CollectionID: s.collectionID,
				IndexName:    "binary_index",
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   common.DimKey,
						Value: "128",
					},
				},
				IndexParams: []*commonpb.KeyValuePair{
					{
						Key:   common.IndexTypeKey,
						Value: "BIN_IVF_FLAT",
					},
					{
						Key:   common.MetricTypeKey,
						Value: metric.JACCARD,
					},
				},
			},
		},
	}, &querypb.LoadMetaInfo{
		PartitionIDs: s.partitionIDs,
	})

	s.mq = &msgstream.MockMsgStream{}
	s.rootPath = "delegator_test"

	// init chunkManager
	chunkManagerFactory := storage.NewTestChunkManagerFactory(paramtable.Get(), s.rootPath)
	s.chunkManager, _ = chunkManagerFactory.NewPersistentStorageChunkManager(context.Background())

	delegator, err := NewShardDelegator(context.Background(), s.collectionID, s.replicaID, s.vchannelName, s.version, s.workerManager, s.manager, s.loader, 10000, nil, s.chunkManager, NewChannelQueryView(nil, nil, nil, initialTargetVersion), nil)
	s.Require().NoError(err)

	sd, ok := delegator.(*shardDelegator)
	s.Require().True(ok)
	s.delegator = sd
}

func (s *StreamingForwardSuite) TestBFStreamingForward() {
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.StreamingDeltaForwardPolicy.Key, StreamingForwardPolicyBF)
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.StreamingDeltaForwardPolicy.Key)

	delegator := s.delegator

	// Setup candidates in distribution
	// empty bfs will not match, CandidateKey always matches
	// Segment 101 uses CandidateKey which always matches
	candidateKey := pkoracle.NewCandidateKey(101, 1, commonpb.SegmentState_Sealed)

	// Setup distribution with candidates included from the start
	delegator.distribution.AddGrowing(SegmentEntry{
		NodeID:      1,
		PartitionID: 1,
		SegmentID:   100,
	})
	delegator.distribution.AddDistributions(SegmentEntry{
		NodeID:      1,
		PartitionID: 1,
		SegmentID:   101,
		Candidate:   candidateKey, // Include candidate from the start
	})
	delegator.distribution.AddDistributions(SegmentEntry{
		NodeID:      1,
		PartitionID: 1,
		SegmentID:   102,
	})
	delegator.distribution.SyncTargetVersion(&querypb.SyncAction{
		TargetVersion:   1,
		GrowingInTarget: []int64{100},
		SealedInTarget:  []int64{101, 102},
		DroppedInTarget: nil,
		Checkpoint:      nil,
	}, []int64{1})

	deletedSegment := typeutil.NewConcurrentSet[int64]()
	mockWorker := cluster.NewMockWorker(s.T())
	s.workerManager.EXPECT().GetWorker(mock.Anything, int64(1)).Return(mockWorker, nil)
	mockWorker.EXPECT().Delete(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, dr *querypb.DeleteRequest) error {
		s.T().Log(dr.GetSegmentId())
		deletedSegment.Insert(dr.SegmentId)
		s.ElementsMatch([]int64{10}, dr.GetPrimaryKeys().GetIntId().GetData())
		s.ElementsMatch([]uint64{10}, dr.GetTimestamps())
		return nil
	}).Maybe()

	delegator.ProcessDelete([]*DeleteData{
		{
			PartitionID: -1,
			PrimaryKeys: []storage.PrimaryKey{storage.NewInt64PrimaryKey(10)},
			Timestamps:  []uint64{10},
			RowCount:    1,
		},
	}, 100)
	s.ElementsMatch([]int64{101}, deletedSegment.Collect())
}

func (s *StreamingForwardSuite) TestDirectStreamingForward() {
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.StreamingDeltaForwardPolicy.Key, StreamingForwardPolicyDirect)
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.StreamingDeltaForwardPolicy.Key)

	delegator := s.delegator

	// Setup distribution
	delegator.distribution.AddGrowing(SegmentEntry{
		NodeID:      1,
		PartitionID: 1,
		SegmentID:   100,
	})
	delegator.distribution.AddDistributions(SegmentEntry{
		NodeID:      1,
		PartitionID: 1,
		SegmentID:   101,
	})
	delegator.distribution.AddDistributions(SegmentEntry{
		NodeID:      1,
		PartitionID: 1,
		SegmentID:   102,
	})
	delegator.distribution.SyncTargetVersion(&querypb.SyncAction{
		TargetVersion:   1,
		GrowingInTarget: []int64{100},
		SealedInTarget:  []int64{101, 102},
		DroppedInTarget: nil,
		Checkpoint:      nil,
	}, []int64{1})

	// For Direct forward policy, candidates are not used for BF filtering
	// All segments in distribution are forwarded to

	deletedSegment := typeutil.NewConcurrentSet[int64]()
	mockWorker := cluster.NewMockWorker(s.T())
	s.workerManager.EXPECT().GetWorker(mock.Anything, int64(1)).Return(mockWorker, nil)
	mockWorker.EXPECT().DeleteBatch(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, dr *querypb.DeleteBatchRequest) (*querypb.DeleteBatchResponse, error) {
		deletedSegment.Upsert(dr.GetSegmentIds()...)
		s.ElementsMatch([]int64{10}, dr.GetPrimaryKeys().GetIntId().GetData())
		s.ElementsMatch([]uint64{10}, dr.GetTimestamps())
		return &querypb.DeleteBatchResponse{Status: merr.Success()}, nil
	})

	delegator.ProcessDelete([]*DeleteData{
		{
			PartitionID: -1,
			PrimaryKeys: []storage.PrimaryKey{storage.NewInt64PrimaryKey(10)},
			Timestamps:  []uint64{10},
			RowCount:    1,
		},
	}, 100)
	s.ElementsMatch([]int64{100, 101, 102}, deletedSegment.Collect())
}

func (s *StreamingForwardSuite) TestBFDeleteFailureChecksSegmentOwner() {
	s.checkDeleteFailureOwner(StreamingForwardPolicyBF)
}

func (s *StreamingForwardSuite) TestDirectDeleteFailureChecksSegmentOwner() {
	s.checkDeleteFailureOwner(StreamingForwardPolicyDirect)
}

func (s *StreamingForwardSuite) checkDeleteFailureOwner(policy string) {
	key := paramtable.Get().QueryNodeCfg.StreamingDeltaForwardPolicy.Key
	paramtable.Get().Save(key, policy)
	defer paramtable.Get().Reset(key)

	localNode := paramtable.GetNodeID()
	const flushedSegment int64 = 101
	dist := s.delegator.distribution
	// Both copies are on the local worker during handoff. Only the growing delete fails.
	dist.AddGrowing(SegmentEntry{
		NodeID: localNode, SegmentID: flushedSegment, PartitionID: 1,
		Candidate: pkoracle.NewCandidateKey(flushedSegment, 1, commonpb.SegmentState_Growing),
	})
	dist.AddDistributions(SegmentEntry{
		NodeID: localNode, SegmentID: flushedSegment, PartitionID: 1, Version: 2,
		Candidate: pkoracle.NewCandidateKey(flushedSegment, 1, commonpb.SegmentState_Sealed),
	})
	local := cluster.NewMockWorker(s.T())
	s.workerManager.EXPECT().GetWorker(mock.Anything, localNode).Return(local, nil).Twice()
	failing := cluster.NewMockWorker(s.T())
	failedSegments := map[int64]int64{102: 2, 103: 3}
	rows := map[int64]int64{flushedSegment: 1}
	for segmentID, nodeID := range failedSegments {
		rows[segmentID] = 1
		dist.AddDistributions(SegmentEntry{
			NodeID: nodeID, SegmentID: segmentID, PartitionID: 1,
			Candidate: pkoracle.NewCandidateKey(segmentID, 1, commonpb.SegmentState_Sealed),
		})
		s.workerManager.EXPECT().GetWorker(mock.Anything, nodeID).Return(failing, nil).Once()
	}
	withScope := func(scope querypb.DataScope) any {
		return mock.MatchedBy(func(req interface{ GetScope() querypb.DataScope }) bool { return req.GetScope() == scope })
	}
	if policy == StreamingForwardPolicyBF {
		local.EXPECT().Delete(mock.Anything, withScope(querypb.DataScope_Historical)).Return(nil).Once()
		local.EXPECT().Delete(mock.Anything, withScope(querypb.DataScope_Streaming)).Return(merr.ErrNodeNotFound).Once()
		failing.EXPECT().Delete(mock.Anything, withScope(querypb.DataScope_Historical)).Return(merr.ErrNodeNotFound).Twice()
	} else {
		local.EXPECT().DeleteBatch(mock.Anything, withScope(querypb.DataScope_Historical)).Return(&querypb.DeleteBatchResponse{}, nil).Once()
		local.EXPECT().DeleteBatch(mock.Anything, withScope(querypb.DataScope_Streaming)).
			Return(&querypb.DeleteBatchResponse{
				FailedIds: []int64{flushedSegment}, FailedStatuses: []*commonpb.Status{merr.Status(merr.ErrIoPermissionDenied)},
			}, nil).Once()
		failing.EXPECT().DeleteBatch(mock.Anything, withScope(querypb.DataScope_Historical)).
			RunAndReturn(func(_ context.Context, req *querypb.DeleteBatchRequest) (*querypb.DeleteBatchResponse, error) {
				return &querypb.DeleteBatchResponse{
					FailedIds: req.GetSegmentIds(), FailedStatuses: []*commonpb.Status{merr.Status(merr.ErrIoPermissionDenied)},
				}, nil
			}).Twice()
	}

	dist.SyncTargetVersion(&querypb.SyncAction{
		TargetVersion: 1, SealedInTarget: lo.Keys(rows), SealedSegmentRowCount: rows,
	}, []int64{1})
	previousSnapshot := dist.current.Load()
	var notifiedVersions []int64
	dist.leaderViewUpdatedCallback = func(string) {
		notifiedVersions = append(notifiedVersions, dist.current.Load().version)
	}
	s.delegator.ProcessDelete([]*DeleteData{{
		PartitionID: 1, PrimaryKeys: []storage.PrimaryKey{storage.NewInt64PrimaryKey(10)},
		Timestamps: []uint64{10}, RowCount: 1,
	}}, 10)
	flushed := dist.sealedSegments[flushedSegment]
	s.Equal(localNode, flushed.NodeID)
	s.EqualValues(2, flushed.Version)
	s.False(flushed.Offline)
	for segmentID := range failedSegments {
		s.True(dist.sealedSegments[segmentID].Offline)
	}
	currentVersion := dist.current.Load().version
	s.Equal(previousSnapshot.version+1, currentVersion)
	s.Equal([]int64{currentVersion}, notifiedVersions)
}

func TestDeleteWaitsForSiblingFailures(t *testing.T) {
	for _, policy := range []string{StreamingForwardPolicyBF, StreamingForwardPolicyDirect} {
		t.Run(policy, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				siblingStarted := make(chan struct{})
				siblingCanceled := make(chan struct{})
				releaseSibling := make(chan struct{})
				// The second RPC is in flight when the first fails. Keep its reply pending after cancellation.
				waitForTurn := func(rpcCtx context.Context, first bool) {
					if first {
						select {
						case <-siblingStarted:
						case <-ctx.Done():
						}
						return
					}
					close(siblingStarted)
					<-rpcCtx.Done()
					close(siblingCanceled)
					<-releaseSibling
				}

				worker := cluster.NewMockWorker(t)
				if policy == StreamingForwardPolicyBF {
					worker.EXPECT().Delete(mock.Anything, mock.Anything).RunAndReturn(func(rpcCtx context.Context, req *querypb.DeleteRequest) error {
						waitForTurn(rpcCtx, req.GetSegmentId() == 101)
						return merr.WrapErrNodeNotMatch(10, 11)
					}).Twice()
				} else {
					firstAttempt := true
					worker.EXPECT().DeleteBatch(mock.Anything, mock.Anything).RunAndReturn(func(rpcCtx context.Context, req *querypb.DeleteBatchRequest) (*querypb.DeleteBatchResponse, error) {
						firstRequest := req.GetTimestamps()[0] == 1
						waitForTurn(rpcCtx, firstRequest)
						if firstRequest {
							if firstAttempt {
								firstAttempt = false
								return &querypb.DeleteBatchResponse{
									FailedIds: []int64{101}, FailedStatuses: []*commonpb.Status{merr.Status(merr.ErrIoTooManyRequests)},
								}, nil
							}
							// The node disappears while retrying the first payload on segment 101.
							assert.Equal(t, []int64{101}, req.GetSegmentIds())
							return nil, merr.ErrNodeNotFound
						}
						return &querypb.DeleteBatchResponse{
							FailedIds: []int64{102}, FailedStatuses: []*commonpb.Status{merr.Status(merr.ErrIoPermissionDenied)},
						}, nil
					}).Times(3)
				}
				done := startSiblingDeletes(ctx, policy, worker)
				select {
				case <-siblingCanceled:
				case <-ctx.Done():
				}
				synctest.Wait()
				close(releaseSibling)
				require.NoError(t, ctx.Err(), "a worker-wide failure must cancel the sibling before the parent deadline")
				select {
				case failed := <-done:
					require.ElementsMatch(t, []int64{101, 102}, failed)
				case <-ctx.Done():
					t.Fatal("delete did not finish after releasing the second RPC")
				}
			})
		})
	}
}

func TestDeleteKeepsSiblingAfterIsolatedFailure(t *testing.T) {
	for _, policy := range []string{StreamingForwardPolicyBF, StreamingForwardPolicyDirect} {
		t.Run(policy, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				siblingStarted := make(chan struct{})
				releaseSibling := make(chan struct{})
				firstFailed := make(chan struct{})
				siblingErr := make(chan error, 1)
				finishSibling := func(rpcCtx context.Context) error {
					close(siblingStarted)
					<-releaseSibling
					err := rpcCtx.Err()
					siblingErr <- err
					return err
				}

				worker := cluster.NewMockWorker(t)
				if policy == StreamingForwardPolicyBF {
					worker.EXPECT().Delete(mock.Anything, mock.Anything).RunAndReturn(func(rpcCtx context.Context, req *querypb.DeleteRequest) error {
						if req.GetSegmentId() == 102 {
							return finishSibling(rpcCtx)
						}
						<-siblingStarted
						close(firstFailed)
						return merr.ErrIoPermissionDenied
					}).Twice()
				} else {
					attempt := 0
					worker.EXPECT().DeleteBatch(mock.Anything, mock.Anything).RunAndReturn(func(rpcCtx context.Context, req *querypb.DeleteBatchRequest) (*querypb.DeleteBatchResponse, error) {
						if req.GetTimestamps()[0] == 2 {
							return &querypb.DeleteBatchResponse{}, finishSibling(rpcCtx)
						}
						<-siblingStarted
						attempt++
						if attempt == 1 {
							return &querypb.DeleteBatchResponse{
								FailedIds: []int64{101}, FailedStatuses: []*commonpb.Status{merr.Status(merr.ErrIoTooManyRequests)},
							}, nil
						}
						assert.Equal(t, []int64{101}, req.GetSegmentIds())
						// The first payload exhausts its ten attempts with only 101 pending.
						if attempt == 10 {
							close(firstFailed)
						}
						return nil, merr.ErrServiceUnavailable
					})
				}
				done := startSiblingDeletes(ctx, policy, worker)
				select {
				case <-firstFailed:
				case <-ctx.Done():
				}
				// Let the collector observe the first failure before the healthy RPC can finish.
				synctest.Wait()
				close(releaseSibling)
				require.NoError(t, ctx.Err(), "the isolated failure should finish before the parent deadline")
				select {
				case err := <-siblingErr:
					assert.NoError(t, err, "the sibling must be able to finish its delete")
				case <-ctx.Done():
					t.Fatal("the sibling RPC did not finish")
				}
				select {
				case failed := <-done:
					require.ElementsMatch(t, []int64{101}, failed)
				case <-ctx.Done():
					t.Fatal("delete did not finish")
				}
			})
		})
	}
}

func startSiblingDeletes(ctx context.Context, policy string, worker cluster.Worker) <-chan []int64 {
	sd := &shardDelegator{lifetime: lifetime.NewLifetime(lifetime.Working)}
	entries := []SegmentEntry{{SegmentID: 101}, {SegmentID: 102}}
	first := DeleteData{PartitionID: 1, PrimaryKeys: []storage.PrimaryKey{storage.NewInt64PrimaryKey(1)}, Timestamps: []uint64{1}, RowCount: 1}
	done := make(chan []int64, 1)
	go func() {
		if policy == StreamingForwardPolicyBF {
			done <- sd.applyDelete(ctx, 10, worker, func(int64) (DeleteData, bool) { return first, true }, entries, querypb.DataScope_Historical)
			return
		}
		second := DeleteData{PartitionID: 1, PrimaryKeys: []storage.PrimaryKey{storage.NewInt64PrimaryKey(2)}, Timestamps: []uint64{2}, RowCount: 1}
		done <- sd.applyDeleteBatch(ctx, 10, worker, []*DeleteData{&first, &second}, entries, querypb.DataScope_Historical)
	}()
	return done
}

func TestStreamingForward(t *testing.T) {
	suite.Run(t, new(StreamingForwardSuite))
}

type GrowingMergeL0Suite struct {
	suite.Suite

	collectionID  int64
	partitionIDs  []int64
	replicaID     int64
	vchannelName  string
	version       int64
	schema        *schemapb.CollectionSchema
	workerManager *cluster.MockManager
	manager       *segments.Manager
	loader        *segments.MockLoader
	mq            *msgstream.MockMsgStream

	delegator    *shardDelegator
	chunkManager storage.ChunkManager
	rootPath     string
}

func (s *GrowingMergeL0Suite) SetupSuite() {
	paramtable.Init()
	paramtable.SetNodeID(1)
}

func (s *GrowingMergeL0Suite) SetupTest() {
	paramtable.Get().Save(paramtable.Get().CommonCfg.EnableGrowingSourceFlush.Key, "false")
	s.T().Cleanup(func() {
		paramtable.Get().Reset(paramtable.Get().CommonCfg.EnableGrowingSourceFlush.Key)
	})

	s.collectionID = 1000
	s.partitionIDs = []int64{500, 501}
	s.replicaID = 65535
	s.vchannelName = "rootcoord-dml_1000v0"
	s.version = 2000
	s.workerManager = &cluster.MockManager{}
	s.manager = segments.NewManager()
	s.loader = &segments.MockLoader{}
	s.loader.EXPECT().
		Load(mock.Anything, s.collectionID, segments.SegmentTypeGrowing, int64(0), mock.Anything).
		Call.Return(func(ctx context.Context, collectionID int64, segmentType segments.SegmentType, version int64, infos ...*querypb.SegmentLoadInfo) []segments.Segment {
		return lo.Map(infos, func(info *querypb.SegmentLoadInfo, _ int) segments.Segment {
			ms := &segments.MockSegment{}
			ms.EXPECT().ID().Return(info.GetSegmentID())
			ms.EXPECT().Type().Return(segments.SegmentTypeGrowing)
			ms.EXPECT().Partition().Return(info.GetPartitionID())
			ms.EXPECT().Collection().Return(info.GetCollectionID())
			ms.EXPECT().Indexes().Return(nil)
			ms.EXPECT().RowNum().Return(info.GetNumOfRows())
			ms.EXPECT().LoadInfo().Return(info)
			ms.EXPECT().Delete(mock.Anything, mock.Anything, mock.Anything).Return(nil)
			return ms
		})
	}, nil)

	// init schema
	s.schema = &schemapb.CollectionSchema{
		Name: "TestCollection",
		Fields: []*schemapb.FieldSchema{
			{
				Name:         "id",
				FieldID:      100,
				IsPrimaryKey: true,
				DataType:     schemapb.DataType_Int64,
				AutoID:       true,
			},
			{
				Name:         "vector",
				FieldID:      101,
				IsPrimaryKey: false,
				DataType:     schemapb.DataType_BinaryVector,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   common.DimKey,
						Value: "128",
					},
				},
			},
		},
	}
	s.manager.Collection.PutOrRef(s.collectionID, s.schema, &segcorepb.CollectionIndexMeta{
		MaxIndexRowCount: 100,
		IndexMetas: []*segcorepb.FieldIndexMeta{
			{
				FieldID:      101,
				CollectionID: s.collectionID,
				IndexName:    "binary_index",
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   common.DimKey,
						Value: "128",
					},
				},
				IndexParams: []*commonpb.KeyValuePair{
					{
						Key:   common.IndexTypeKey,
						Value: "BIN_IVF_FLAT",
					},
					{
						Key:   common.MetricTypeKey,
						Value: metric.JACCARD,
					},
				},
			},
		},
	}, &querypb.LoadMetaInfo{
		PartitionIDs: s.partitionIDs,
	})

	s.mq = &msgstream.MockMsgStream{}
	s.rootPath = "delegator_test"

	// init chunkManager
	chunkManagerFactory := storage.NewTestChunkManagerFactory(paramtable.Get(), s.rootPath)
	s.chunkManager, _ = chunkManagerFactory.NewPersistentStorageChunkManager(context.Background())

	delegator, err := NewShardDelegator(context.Background(), s.collectionID, s.replicaID, s.vchannelName, s.version, s.workerManager, s.manager, s.loader, 10000, nil, s.chunkManager, NewChannelQueryView(nil, nil, nil, initialTargetVersion), nil)
	s.Require().NoError(err)

	sd, ok := delegator.(*shardDelegator)
	s.Require().True(ok)
	s.delegator = sd
}

func (s *GrowingMergeL0Suite) TestAddL0ForGrowingBF() {
	sd := s.delegator
	sd.l0ForwardPolicy = L0ForwardPolicyBF

	seg := segments.NewMockSegment(s.T())
	coll := s.manager.Collection.Get(s.collectionID)
	l0Segment, err := segments.NewL0Segment(coll, segments.SegmentTypeSealed, s.version, &querypb.SegmentLoadInfo{
		SegmentID:     10001,
		CollectionID:  s.collectionID,
		PartitionID:   common.AllPartitionsID,
		InsertChannel: s.vchannelName,
	})
	s.Require().NoError(err)

	n := 10
	deltaData := storage.NewDeltaData(int64(n))

	for i := 0; i < n; i++ {
		deltaData.Append(storage.NewInt64PrimaryKey(rand.Int63()), 0)
	}
	err = l0Segment.LoadDeltaData(context.Background(), deltaData)
	s.Require().NoError(err)
	s.delegator.deleteBuffer.RegisterL0(l0Segment)

	seg.EXPECT().ID().Return(1)
	seg.EXPECT().Partition().Return(100)
	seg.EXPECT().PkCandidateExist().Return(true)
	seg.EXPECT().BatchPkExist(mock.Anything).Return(lo.RepeatBy(n, func(i int) bool { return true }))
	seg.EXPECT().LoadDeltaData(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, dd *storage.DeltaData) error {
		s.Equal(deltaData.DeletePks(), dd.DeletePks())
		s.Equal(deltaData.DeleteTimestamps(), dd.DeleteTimestamps())
		return nil
	}).Once()

	err = sd.addL0ForGrowing(context.Background(), seg)
	s.NoError(err)

	seg.EXPECT().LoadDeltaData(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, dd *storage.DeltaData) error {
		return errors.New("mocked")
	}).Once()
	err = sd.addL0ForGrowing(context.Background(), seg)
	s.Error(err)
}

func (s *GrowingMergeL0Suite) TestAddL0ForGrowingLoad() {
	sd := s.delegator
	sd.l0ForwardPolicy = L0ForwardPolicyRemoteLoad

	seg := segments.NewMockSegment(s.T())
	coll := s.manager.Collection.Get(s.collectionID)
	l0Segment, err := segments.NewL0Segment(coll, segments.SegmentTypeSealed, s.version, &querypb.SegmentLoadInfo{
		SegmentID:     10001,
		CollectionID:  s.collectionID,
		PartitionID:   common.AllPartitionsID,
		InsertChannel: s.vchannelName,
		Deltalogs: []*datapb.FieldBinlog{
			{Binlogs: []*datapb.Binlog{
				{LogPath: "mocked_log_path"},
			}},
		},
	})
	s.Require().NoError(err)

	n := 10
	deltaData := storage.NewDeltaData(int64(n))

	for i := 0; i < n; i++ {
		deltaData.Append(storage.NewInt64PrimaryKey(rand.Int63()), 0)
	}
	err = l0Segment.LoadDeltaData(context.Background(), deltaData)
	s.Require().NoError(err)
	s.delegator.deleteBuffer.RegisterL0(l0Segment)

	seg.EXPECT().ID().Return(10000)
	seg.EXPECT().Collection().Return(s.collectionID)
	seg.EXPECT().Partition().Return(100)
	s.loader.EXPECT().LoadDeltaLogs(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, seg segments.Segment, loadInfo *querypb.SegmentLoadInfo) error {
		fb := loadInfo.GetDeltalogs()
		s.ElementsMatch([]string{"mocked_log_path"}, lo.Flatten(lo.Map(fb, func(fbl *datapb.FieldBinlog, _ int) []string {
			return lo.Map(fbl.Binlogs, func(bl *datapb.Binlog, _ int) string { return bl.LogPath })
		})))
		return nil
	}).Once()

	err = sd.addL0ForGrowing(context.Background(), seg)
	s.NoError(err)

	s.loader.EXPECT().LoadDeltaLogs(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, seg segments.Segment, loadInfo *querypb.SegmentLoadInfo) error {
		return errors.New("mocked")
	}).Once()
	err = sd.addL0ForGrowing(context.Background(), seg)
	s.Error(err)
}

func (s *GrowingMergeL0Suite) TestAddL0ForGrowingInvalid() {
	sd := s.delegator
	sd.l0ForwardPolicy = "invalid_policy"

	seg := segments.NewMockSegment(s.T())
	s.Panics(func() {
		sd.addL0ForGrowing(context.Background(), seg)
	})
}

func TestGrowingMergeL0(t *testing.T) {
	suite.Run(t, new(GrowingMergeL0Suite))
}
