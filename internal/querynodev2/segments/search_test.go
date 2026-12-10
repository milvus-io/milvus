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

package segments

import (
	"context"
	"fmt"
	"math"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/querynodev2/pkoracle"
	storage "github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/searchprofile"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type SearchSuite struct {
	suite.Suite
	rootPath     string
	chunkManager storage.ChunkManager

	manager      *Manager
	collectionID int64
	partitionID  int64
	segmentID    int64
	schema       *schemapb.CollectionSchema
	collection   *Collection
	sealed       Segment
	growing      Segment
}

func (suite *SearchSuite) SetupSuite() {
	paramtable.Init()
}

func (suite *SearchSuite) SetupTest() {
	var err error
	ctx := context.Background()
	msgLength := 100

	suite.rootPath = suite.T().Name()
	chunkManagerFactory := storage.NewTestChunkManagerFactory(paramtable.Get(), suite.rootPath)
	chunkManager, err := chunkManagerFactory.NewPersistentStorageChunkManager(ctx)
	suite.Require().NoError(err)
	suite.chunkManager = chunkManager
	initcore.InitRemoteChunkManager(paramtable.Get())
	initcore.InitLocalChunkManager(suite.T().Name())
	initcore.InitMmapManager(paramtable.Get(), 1)
	initcore.InitTieredStorage(paramtable.Get())

	suite.collectionID = 100
	suite.partitionID = 10
	suite.segmentID = 1

	suite.manager = NewManager()
	suite.schema = mock_segcore.GenTestCollectionSchema("test-reduce", schemapb.DataType_Int64, true)
	indexMeta := mock_segcore.GenTestIndexMeta(suite.collectionID, suite.schema)
	suite.manager.Collection.PutOrRef(suite.collectionID,
		suite.schema,
		indexMeta,
		&querypb.LoadMetaInfo{
			LoadType:     querypb.LoadType_LoadCollection,
			CollectionID: suite.collectionID,
			PartitionIDs: []int64{suite.partitionID},
		},
	)
	suite.collection = suite.manager.Collection.Get(suite.collectionID)

	suite.sealed, err = NewSegment(ctx,
		suite.collection,
		suite.manager.Segment,
		SegmentTypeSealed,
		0,
		&querypb.SegmentLoadInfo{
			SegmentID:     suite.segmentID,
			CollectionID:  suite.collectionID,
			PartitionID:   suite.partitionID,
			NumOfRows:     int64(msgLength),
			InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
			Level:         datapb.SegmentLevel_Legacy,
		},
	)
	suite.Require().NoError(err)

	binlogs, _, err := mock_segcore.SaveBinLog(ctx,
		suite.collectionID,
		suite.partitionID,
		suite.segmentID,
		msgLength,
		suite.schema,
		suite.chunkManager,
	)
	suite.Require().NoError(err)
	for _, binlog := range binlogs {
		err = suite.sealed.(*LocalSegment).LoadFieldData(ctx, binlog.FieldID, int64(msgLength), binlog)
		suite.Require().NoError(err)
	}

	suite.growing, err = NewSegment(ctx,
		suite.collection,
		suite.manager.Segment,
		SegmentTypeGrowing,
		0,
		&querypb.SegmentLoadInfo{
			SegmentID:     suite.segmentID + 1,
			CollectionID:  suite.collectionID,
			PartitionID:   suite.partitionID,
			InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
			Level:         datapb.SegmentLevel_Legacy,
		},
	)
	suite.Require().NoError(err)

	insertMsg, err := mock_segcore.GenInsertMsg(suite.collection.GetCCollection(), suite.partitionID, suite.growing.ID(), msgLength)
	suite.Require().NoError(err)
	insertRecord, _, err := storage.TransferInsertMsgToInsertRecord(suite.collection.Schema(), insertMsg)
	suite.Require().NoError(err)
	suite.growing.Insert(ctx, insertMsg.RowIDs, insertMsg.Timestamps, insertRecord)

	suite.manager.Segment.Put(context.Background(), SegmentTypeSealed, suite.sealed)
	suite.manager.Segment.Put(context.Background(), SegmentTypeGrowing, suite.growing)
}

func (suite *SearchSuite) TearDownTest() {
	ctx := context.Background()
	if suite.sealed != nil {
		suite.sealed.Release(ctx)
		suite.sealed = nil
	}
	if suite.collection != nil {
		DeleteCollection(suite.collection)
		suite.collection = nil
	}
	if suite.chunkManager != nil {
		suite.chunkManager.RemoveWithPrefix(ctx, suite.rootPath)
		suite.chunkManager = nil
	}
}

func (suite *SearchSuite) TestSearchSealed() {
	nq := int64(10)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	searchReq, err := mock_segcore.GenSearchPlanAndRequests(suite.collection.GetCCollection(), []int64{suite.sealed.ID()}, mock_segcore.IndexFaissIDMap, nq)
	suite.NoError(err)

	_, segments, err := SearchHistorical(ctx, suite.manager, searchReq, suite.collectionID, nil, []int64{suite.sealed.ID()})
	suite.NoError(err)
	suite.manager.Segment.Unpin(segments)
}

func (suite *SearchSuite) TestSearchGrowing() {
	searchReq, err := mock_segcore.GenSearchPlanAndRequests(suite.collection.GetCCollection(), []int64{suite.growing.ID()}, mock_segcore.IndexFaissIDMap, 1)
	suite.NoError(err)

	res, segments, err := SearchStreaming(context.TODO(), suite.manager, searchReq,
		suite.collectionID,
		[]int64{suite.partitionID},
		[]int64{suite.growing.ID()},
	)
	suite.NoError(err)
	suite.Len(res, 1)
	suite.manager.Segment.Unpin(segments)
}

// setNonMatchingWorkerCandidate installs stats for a segment containing only PK 0.
func setNonMatchingWorkerCandidate(t testing.TB, segment Segment, queryPKs ...int64) {
	t.Helper()
	segment.(*LocalSegment).skipGrowingBF = false
	bfs := pkoracle.NewBloomFilterSet(segment.ID(), segment.Partition(), segment.Type())
	bfs.UpdatePkCandidate([]storage.PrimaryKey{storage.NewInt64PrimaryKey(0)})
	segment.SetPKCandidate(bfs)
	require.True(t, segment.PkCandidateExist())
	for _, pk := range queryPKs {
		require.False(t, segment.MayPkExist(storage.NewLocationsCache(storage.NewInt64PrimaryKey(pk))))
	}
}

func (suite *SearchSuite) TestSearchWithFilter() {
	ctx := context.Background()

	// create more sealed segments with different pk ranges for testing
	// seg1: pk [0], seg2: pk [0,1], ..., seg10: pk [0..9]
	for i := range 10 {
		segID := int64(i + 1000)
		msgLen := i + 1
		binlogs, statslogs, err := mock_segcore.SaveBinLog(ctx,
			suite.collectionID,
			suite.partitionID,
			segID,
			msgLen,
			suite.schema,
			suite.chunkManager,
		)
		suite.Require().NoError(err)

		loadInfo := &querypb.SegmentLoadInfo{
			SegmentID:     segID,
			CollectionID:  suite.collectionID,
			PartitionID:   suite.partitionID,
			NumOfRows:     int64(msgLen),
			BinlogPaths:   binlogs,
			Statslogs:     statslogs,
			InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
			Level:         datapb.SegmentLevel_Legacy,
		}

		seg, err := NewSegment(ctx,
			suite.collection,
			suite.manager.Segment,
			SegmentTypeSealed,
			0,
			loadInfo,
		)
		suite.Require().NoError(err)

		for _, binlog := range binlogs {
			err = seg.(*LocalSegment).LoadFieldData(ctx, binlog.FieldID, int64(msgLen), binlog)
			suite.Require().NoError(err)
		}

		suite.manager.Segment.Put(ctx, SegmentTypeSealed, seg)
	}

	segIDs := []int64{1000, 1001, 1002, 1003, 1004, 1005, 1006, 1007, 1008, 1009}

	// Segment pruning by PK filter now happens at the delegator layer (before RPC).
	// SearchHistorical receives only the segments assigned to it and searches all of them.
	for _, candidateCount := range []int{1, len(segIDs)} {
		suite.Run(fmt.Sprintf("SearchAllSegmentsWith%dCandidates", candidateCount), func() {
			for _, segmentID := range segIDs[:candidateCount] {
				segment := suite.manager.Segment.GetWithType(segmentID, SegmentTypeSealed)
				suite.Require().NotNil(segment)
				setNonMatchingWorkerCandidate(suite.T(), segment, math.MaxInt64)
			}
			searchReq, err := mock_segcore.GenSearchPlanAndRequestsWithNoMatchPKPredicate(suite.collection.GetCCollection(), segIDs, 1, 1)
			suite.NoError(err)

			res, segments, err := SearchHistorical(ctx, suite.manager, searchReq,
				suite.collectionID,
				[]int64{suite.partitionID},
				segIDs,
			)
			suite.NoError(err)
			suite.Len(segments, 10)
			suite.Len(res, len(segIDs))
			for _, result := range res {
				suite.NotNil(result)
			}
			suite.manager.Segment.Unpin(segments)
			DeleteSearchResults(res)
		})
	}

	// cleanup
	for _, segID := range segIDs {
		suite.manager.Segment.Remove(ctx, segID, querypb.DataScope_Historical)
	}
}

func (suite *SearchSuite) TestSearchStreamingWithFilterDoesNotPruneGrowing() {
	ctx := context.Background()

	growingSegIDs := make([]int64, 0, 10)
	for i := range 10 {
		segID := int64(i + 2000)
		msgLen := i + 1
		binlogs, statslogs, err := mock_segcore.SaveBinLog(ctx,
			suite.collectionID,
			suite.partitionID,
			segID,
			msgLen,
			suite.schema,
			suite.chunkManager,
		)
		suite.Require().NoError(err)

		loadInfo := &querypb.SegmentLoadInfo{
			SegmentID:     segID,
			CollectionID:  suite.collectionID,
			PartitionID:   suite.partitionID,
			BinlogPaths:   binlogs,
			Statslogs:     statslogs,
			InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
			Level:         datapb.SegmentLevel_Legacy,
		}

		seg, err := NewSegment(ctx,
			suite.collection,
			suite.manager.Segment,
			SegmentTypeGrowing,
			0,
			loadInfo,
		)
		suite.Require().NoError(err)

		if i == 0 {
			setNonMatchingWorkerCandidate(suite.T(), seg, math.MaxInt64)
		}

		insertMsg, err := mock_segcore.GenInsertMsg(suite.collection.GetCCollection(), suite.partitionID, segID, msgLen)
		suite.Require().NoError(err)
		insertRecord, _, err := storage.TransferInsertMsgToInsertRecord(suite.collection.Schema(), insertMsg)
		suite.Require().NoError(err)
		err = seg.Insert(ctx, insertMsg.RowIDs, insertMsg.Timestamps, insertRecord)
		suite.Require().NoError(err)

		suite.manager.Segment.Put(ctx, SegmentTypeGrowing, seg)
		growingSegIDs = append(growingSegIDs, segID)
	}

	searchReq, err := mock_segcore.GenSearchPlanAndRequestsWithNoMatchPKPredicate(suite.collection.GetCCollection(), growingSegIDs, 1, 1)
	suite.NoError(err)

	res, segments, err := SearchStreaming(ctx, suite.manager, searchReq,
		suite.collectionID,
		[]int64{suite.partitionID},
		growingSegIDs,
	)
	suite.NoError(err)
	suite.Len(segments, 10)
	suite.manager.Segment.Unpin(segments)
	DeleteSearchResults(res)

	for _, segID := range growingSegIDs {
		suite.manager.Segment.Remove(ctx, segID, querypb.DataScope_Streaming)
	}
}

func (suite *SearchSuite) TestSearchSegmentsReleasesCompletedResultsBeforeGateRetry() {
	ctx := context.Background()
	searchReq, err := mock_segcore.GenSearchPlanAndRequests(
		suite.collection.GetCCollection(),
		[]int64{suite.segmentID, suite.segmentID + 1},
		mock_segcore.IndexFaissIDMap,
		1,
	)
	suite.Require().NoError(err)
	defer searchReq.Delete()

	firstResultReady := make(chan struct{})
	var firstSearchCalls atomic.Int32
	var secondSearchCalls atomic.Int32
	firstSegment := NewMockSegment(suite.T())
	secondSegment := NewMockSegment(suite.T())
	for _, segment := range []*MockSegment{firstSegment, secondSegment} {
		segment.EXPECT().DatabaseName().Return("default").Maybe()
		segment.EXPECT().ResourceGroup().Return("rg").Maybe()
		segment.EXPECT().ExistIndex(mock.Anything).Return(true).Twice()
	}

	firstSegment.EXPECT().Search(mock.Anything, searchReq).
		RunAndReturn(func(context.Context, *SearchRequest) (*SearchResult, error) {
			if firstSearchCalls.Add(1) == 1 {
				close(firstResultReady)
			}
			return new(SearchResult), nil
		}).Twice()
	secondSegment.EXPECT().Search(mock.Anything, searchReq).
		RunAndReturn(func(context.Context, *SearchRequest) (*SearchResult, error) {
			if secondSearchCalls.Add(1) == 1 {
				<-firstResultReady
				return nil, merr.SegcoreError(
					2037, "segment read gate busy for segment 2")
			}
			return new(SearchResult), nil
		}).Twice()

	cleanupCalled := false
	cleanup := func(results []*SearchResult) {
		suite.Len(results, 1)
		cleanupCalled = true
	}
	waitRetry := func(context.Context, int) error {
		suite.True(cleanupCalled, "partial results must be released before retry")
		return nil
	}

	results, err := searchSegmentsWithRetry(
		ctx,
		nil,
		[]Segment{firstSegment, secondSegment},
		SegmentTypeSealed,
		searchReq,
		cleanup,
		waitRetry,
	)
	suite.NoError(err)
	suite.Len(results, 2)
	suite.True(cleanupCalled)
	suite.Equal(int32(2), firstSearchCalls.Load())
	suite.Equal(int32(2), secondSearchCalls.Load())
}

func (suite *SearchSuite) TestSearchSegmentsGateRetryObeysContext() {
	ctx, cancel := context.WithCancel(context.Background())
	searchReq, err := mock_segcore.GenSearchPlanAndRequests(
		suite.collection.GetCCollection(),
		[]int64{suite.segmentID},
		mock_segcore.IndexFaissIDMap,
		1,
	)
	suite.Require().NoError(err)
	defer searchReq.Delete()

	segment := NewMockSegment(suite.T())
	segment.EXPECT().DatabaseName().Return("default").Maybe()
	segment.EXPECT().ResourceGroup().Return("rg").Maybe()
	segment.EXPECT().ExistIndex(mock.Anything).Return(true).Once()
	segment.EXPECT().Search(mock.Anything, searchReq).
		Return(nil, merr.SegcoreError(
			2037, "segment read gate busy for segment 1")).Once()

	waitRetry := func(ctx context.Context, _ int) error {
		cancel()
		return ctx.Err()
	}
	results, err := searchSegmentsWithRetry(
		ctx,
		nil,
		[]Segment{segment},
		SegmentTypeSealed,
		searchReq,
		func([]*SearchResult) {},
		waitRetry,
	)
	suite.Nil(results)
	suite.ErrorIs(err, context.Canceled)
}

func TestSearch(t *testing.T) {
	suite.Run(t, new(SearchSuite))
}

// requireSegmentStages checks the stages one segment search recorded: the
// segment search itself and the operators of its plan, timed in segcore and
// read back through cgo, whose self times fit inside the segment search.
func (suite *SearchSuite) requireSegmentStages(profile *searchprofile.Recorder, segmentID int64) {
	stages := map[string]searchprofile.Stage{}
	for _, s := range profile.Stages() {
		stages[s.Name] = s
	}
	seg, ok := stages[searchprofile.QNSegmentSearch]
	suite.Require().True(ok, "missing %s in %s", searchprofile.QNSegmentSearch, searchprofile.Format(profile.Stages()))
	suite.EqualValues(1, seg.Count)
	suite.Equal(segmentID, seg.MaxID)

	var opSum int64
	for name, s := range stages {
		if strings.HasPrefix(name, searchprofile.OperatorPrefix) {
			opSum += s.SumUs
			suite.Equal(segmentID, s.MaxID, name)
		}
	}
	suite.Contains(stages, searchprofile.OperatorPrefix+"PhyVectorSearchNode")
	suite.Contains(stages, searchprofile.OperatorPrefix+"PhyMvccNode")
	suite.LessOrEqual(opSum, seg.SumUs)
}

func (suite *SearchSuite) TestSearchSealedRecordsOperatorStages() {
	profile := searchprofile.NewRecorder(1)
	ctx := searchprofile.WithRecorder(context.Background(), profile)
	searchReq, err := mock_segcore.GenSearchPlanAndRequests(suite.collection.GetCCollection(), []int64{suite.sealed.ID()}, mock_segcore.IndexFaissIDMap, 10)
	suite.Require().NoError(err)

	_, segments, err := SearchHistorical(ctx, suite.manager, searchReq, suite.collectionID, nil, []int64{suite.sealed.ID()})
	suite.Require().NoError(err)
	suite.manager.Segment.Unpin(segments)
	suite.requireSegmentStages(profile, suite.sealed.ID())
}

func (suite *SearchSuite) TestSearchGrowingRecordsOperatorStages() {
	profile := searchprofile.NewRecorder(1)
	ctx := searchprofile.WithRecorder(context.Background(), profile)
	// MaxTimestamp mvcc, so the growing rows are visible and the plan runs.
	searchReq, err := mock_segcore.GenSearchPlanAndRequestsWithTopK(suite.collection.GetCCollection(), []int64{suite.growing.ID()}, 1, 10)
	suite.Require().NoError(err)

	_, segments, err := SearchStreaming(ctx, suite.manager, searchReq, suite.collectionID, []int64{suite.partitionID}, []int64{suite.growing.ID()})
	suite.Require().NoError(err)
	suite.manager.Segment.Unpin(segments)
	suite.requireSegmentStages(profile, suite.growing.ID())
}

// With search operator timing disabled, segcore times no operator, so only the
// segment search is recorded.
func (suite *SearchSuite) TestSearchOperatorTimingDisabledRecordsNoOperators() {
	initcore.UpdateDefaultSearchOperatorTimingEnable(false)
	defer initcore.UpdateDefaultSearchOperatorTimingEnable(true)
	profile := searchprofile.NewRecorder(1)
	ctx := searchprofile.WithRecorder(context.Background(), profile)
	searchReq, err := mock_segcore.GenSearchPlanAndRequests(suite.collection.GetCCollection(), []int64{suite.sealed.ID()}, mock_segcore.IndexFaissIDMap, 10)
	suite.Require().NoError(err)

	_, segments, err := SearchHistorical(ctx, suite.manager, searchReq, suite.collectionID, nil, []int64{suite.sealed.ID()})
	suite.Require().NoError(err)
	suite.manager.Segment.Unpin(segments)
	stages := profile.Stages()
	suite.Require().Len(stages, 1, searchprofile.Format(stages))
	suite.Equal(searchprofile.QNSegmentSearch, stages[0].Name)
}

// A segment with no row visible at the query timestamp returns before any
// operator runs, so only the segment search is recorded.
func (suite *SearchSuite) TestSearchNothingVisibleRecordsNoOperators() {
	profile := searchprofile.NewRecorder(1)
	ctx := searchprofile.WithRecorder(context.Background(), profile)
	searchReq, err := mock_segcore.GenSearchPlanAndRequests(suite.collection.GetCCollection(), []int64{suite.growing.ID()}, mock_segcore.IndexFaissIDMap, 1)
	suite.Require().NoError(err)

	_, segments, err := SearchStreaming(ctx, suite.manager, searchReq, suite.collectionID, []int64{suite.partitionID}, []int64{suite.growing.ID()})
	suite.Require().NoError(err)
	suite.manager.Segment.Unpin(segments)
	stages := profile.Stages()
	suite.Require().Len(stages, 1)
	suite.Equal(searchprofile.QNSegmentSearch, stages[0].Name)
}
