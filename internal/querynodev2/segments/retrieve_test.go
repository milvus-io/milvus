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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type RetrieveSuite struct {
	suite.Suite

	// schema
	ctx    context.Context
	schema *schemapb.CollectionSchema

	// Dependencies
	rootPath     string
	chunkManager storage.ChunkManager

	// Data
	manager      *Manager
	collectionID int64
	partitionID  int64
	segmentID    int64
	collection   *Collection
	sealed       Segment
	growing      Segment
}

func (suite *RetrieveSuite) SetupSuite() {
	paramtable.Init()
}

func (suite *RetrieveSuite) SetupTest() {
	var err error
	suite.ctx = context.Background()
	msgLength := 100

	suite.rootPath = suite.T().Name()
	chunkManagerFactory := storage.NewTestChunkManagerFactory(paramtable.Get(), suite.rootPath)
	suite.chunkManager, _ = chunkManagerFactory.NewPersistentStorageChunkManager(suite.ctx)
	initcore.InitRemoteChunkManager(paramtable.Get())
	initcore.InitLocalChunkManager(suite.rootPath)
	initcore.InitMmapManager(paramtable.Get(), 1)
	initcore.InitTieredStorage(paramtable.Get())

	suite.collectionID = 100
	suite.partitionID = 10
	suite.segmentID = 100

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

	binlogs, statslogs, err := mock_segcore.SaveBinLog(suite.ctx,
		suite.collectionID,
		suite.partitionID,
		suite.segmentID,
		msgLength,
		suite.schema,
		suite.chunkManager,
	)
	suite.Require().NoError(err)

	sealLoadInfo := querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID,
		CollectionID:  suite.collectionID,
		PartitionID:   suite.partitionID,
		NumOfRows:     int64(msgLength),
		BinlogPaths:   binlogs,
		Statslogs:     statslogs,
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
		Level:         datapb.SegmentLevel_Legacy,
	}

	suite.sealed, err = NewSegment(suite.ctx,
		suite.collection,
		suite.manager.Segment,
		SegmentTypeSealed,
		0,
		&sealLoadInfo,
	)
	suite.Require().NoError(err)

	for _, binlog := range binlogs {
		err = suite.sealed.(*LocalSegment).LoadFieldData(suite.ctx, binlog.FieldID, int64(msgLength), binlog)
		suite.Require().NoError(err)
	}

	binlogs, statlogs, err := mock_segcore.SaveBinLog(suite.ctx,
		suite.collectionID,
		suite.partitionID,
		suite.segmentID+1,
		msgLength,
		suite.schema,
		suite.chunkManager,
	)
	suite.Require().NoError(err)

	growingLoadInfo := querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID + 1,
		CollectionID:  suite.collectionID,
		PartitionID:   suite.partitionID,
		BinlogPaths:   binlogs,
		Statslogs:     statlogs,
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
		Level:         datapb.SegmentLevel_Legacy,
	}

	suite.growing, err = NewSegment(suite.ctx,
		suite.collection,
		suite.manager.Segment,
		SegmentTypeGrowing,
		0,
		&growingLoadInfo,
	)
	suite.Require().NoError(err)

	insertMsg, err := mock_segcore.GenInsertMsg(suite.collection.GetCCollection(), suite.partitionID, suite.growing.ID(), msgLength)
	suite.Require().NoError(err)
	insertRecord, _, err := storage.TransferInsertMsgToInsertRecord(suite.collection.Schema(), insertMsg)
	suite.Require().NoError(err)
	err = InsertForTest(suite.ctx, suite.growing, insertMsg.RowIDs, insertMsg.Timestamps, insertRecord)
	suite.Require().NoError(err)

	suite.manager.Segment.Put(context.Background(), SegmentTypeSealed, suite.sealed)
	suite.manager.Segment.Put(context.Background(), SegmentTypeGrowing, suite.growing)
}

func (suite *RetrieveSuite) TearDownTest() {
	suite.sealed.Release(context.Background())
	suite.growing.Release(context.Background())
	DeleteCollection(suite.collection)
	ctx := context.Background()
	suite.chunkManager.RemoveWithPrefix(ctx, suite.rootPath)
}

func (suite *RetrieveSuite) TestRetrieveSealed() {
	plan, err := mock_segcore.GenSimpleRetrievePlan(suite.collection.GetCCollection())
	suite.NoError(err)

	req := &querypb.QueryRequest{
		Req: &internalpb.RetrieveRequest{
			PkFilter:     0,
			CollectionID: suite.collectionID,
			PartitionIDs: []int64{suite.partitionID},
		},
		SegmentIDs: []int64{suite.sealed.ID()},
		Scope:      querypb.DataScope_Historical,
	}

	selected, err := suite.manager.Segment.GetAndPin(req.GetSegmentIDs())
	suite.Require().NoError(err)

	res, err := retrievePinnedForTest(context.TODO(), plan, req, selected)
	suite.NoError(err)
	suite.Len(res[0].Result.Offset, 3)
	suite.manager.Segment.Unpin(selected)

	resultByOffsets, err := suite.sealed.RetrieveByOffsets(context.Background(), &segcore.RetrievePlanWithOffsets{
		RetrievePlan: plan,
		Offsets:      []int64{0, 1},
	})
	suite.NoError(err)
	suite.Len(resultByOffsets.Offset, 0)
}

func (suite *RetrieveSuite) TestRetrieveWithFilter() {
	plan, err := mock_segcore.GenSimpleRetrievePlan(suite.collection.GetCCollection())
	suite.NoError(err)

	suite.Run("SegmentFilterRules", func() {
		// create more 10 seal segments to test BF
		// The pk in seg range is {segN [0...N-1]}
		// ex.
		//  seg1 [0]
		//  seg2 [0, 1]
		//  ...
		//  seg10 [0, 1, 2, ..., 9]
		for i := range 10 {
			segid := int64(i + 1)
			msgLen := i + 1
			bl, sl, err := mock_segcore.SaveBinLog(suite.ctx,
				suite.collectionID,
				suite.partitionID,
				segid,
				msgLen,
				suite.schema,
				suite.chunkManager)

			suite.Require().NoError(err)

			sealLoadInfo := querypb.SegmentLoadInfo{
				SegmentID:     segid,
				CollectionID:  suite.collectionID,
				PartitionID:   suite.partitionID,
				NumOfRows:     int64(msgLen),
				BinlogPaths:   bl,
				Statslogs:     sl,
				InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
				Level:         datapb.SegmentLevel_Legacy,
			}

			sealseg, err := NewSegment(suite.ctx,
				suite.collection,
				suite.manager.Segment,
				SegmentTypeSealed,
				0,
				&sealLoadInfo,
			)
			suite.Require().NoError(err)

			suite.manager.Segment.Put(suite.ctx, SegmentTypeSealed, sealseg)
		}

		req := &querypb.QueryRequest{
			Req: &internalpb.RetrieveRequest{
				PkFilter:     0,
				CollectionID: suite.collectionID,
				PartitionIDs: []int64{suite.partitionID},
			},
			SegmentIDs: []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10},
			Scope:      querypb.DataScope_Historical,
		}

		// PK filtering now happens at the delegator layer, not at the worker layer.
		// All requested segments are returned regardless of the expression.
		for _, candidateCount := range []int{1, len(req.GetSegmentIDs())} {
			suite.Run(fmt.Sprintf("RetrieveAllSegmentsWith%dCandidates", candidateCount), func() {
				for _, segmentID := range req.GetSegmentIDs()[:candidateCount] {
					segment := suite.manager.Segment.GetWithType(segmentID, SegmentTypeSealed)
					suite.Require().NotNil(segment)
					setNonMatchingWorkerCandidate(suite.T(), segment, 1, 2, 3)
				}
				selected, err := suite.manager.Segment.GetAndPin(req.GetSegmentIDs())
				suite.Require().NoError(err)
				res, err := retrievePinnedForTest(context.TODO(), plan, req, selected)
				suite.NoError(err)
				suite.Len(res, 10)
				suite.manager.Segment.Unpin(selected)
			})
		}

		// remove the segs
		for i := range 10 {
			suite.manager.Segment.Remove(suite.ctx, int64(i+1) /*segmentID*/, querypb.DataScope_Historical)
		}
	})
}

func (suite *RetrieveSuite) TestRetrieveGrowing() {
	plan, err := mock_segcore.GenSimpleRetrievePlan(suite.collection.GetCCollection())
	suite.NoError(err)

	req := &querypb.QueryRequest{
		Req: &internalpb.RetrieveRequest{
			PkFilter:     0,
			CollectionID: suite.collectionID,
			PartitionIDs: []int64{suite.partitionID},
		},
		SegmentIDs: []int64{suite.growing.ID()},
		Scope:      querypb.DataScope_Streaming,
	}

	selected, err := suite.manager.Segment.GetAndPin(req.GetSegmentIDs())
	suite.Require().NoError(err)

	res, err := retrievePinnedForTest(context.TODO(), plan, req, selected)
	suite.NoError(err)
	suite.Len(res[0].Result.Offset, 3)
	suite.manager.Segment.Unpin(selected)

	resultByOffsets, err := suite.growing.RetrieveByOffsets(context.Background(), &segcore.RetrievePlanWithOffsets{
		RetrievePlan: plan,
		Offsets:      []int64{0, 1},
	})
	suite.NoError(err)
	suite.Len(resultByOffsets.Offset, 0)
}

func (suite *RetrieveSuite) TestRetrieveWithFilterDoesNotPruneGrowing() {
	ctx := context.Background()

	growingSegIDs := make([]int64, 0, 10)
	for i := range 10 {
		segID := int64(i + 3000)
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
			setNonMatchingWorkerCandidate(suite.T(), seg, 1, 2, 3)
		}

		insertMsg, err := mock_segcore.GenInsertMsg(suite.collection.GetCCollection(), suite.partitionID, segID, msgLen)
		suite.Require().NoError(err)
		insertRecord, _, err := storage.TransferInsertMsgToInsertRecord(suite.collection.Schema(), insertMsg)
		suite.Require().NoError(err)
		err = InsertForTest(ctx, seg, insertMsg.RowIDs, insertMsg.Timestamps, insertRecord)
		suite.Require().NoError(err)

		suite.manager.Segment.Put(ctx, SegmentTypeGrowing, seg)
		growingSegIDs = append(growingSegIDs, segID)
	}

	plan, err := mock_segcore.GenSimpleRetrievePlan(suite.collection.GetCCollection())
	suite.NoError(err)

	req := &querypb.QueryRequest{
		Req: &internalpb.RetrieveRequest{
			CollectionID: suite.collectionID,
			PartitionIDs: []int64{suite.partitionID},
		},
		SegmentIDs: growingSegIDs,
		Scope:      querypb.DataScope_Streaming,
	}

	selected, err := suite.manager.Segment.GetAndPin(req.GetSegmentIDs())
	suite.Require().NoError(err)

	res, err := retrievePinnedForTest(ctx, plan, req, selected)
	suite.NoError(err)
	suite.Len(res, 10)
	suite.Len(selected, 10)
	suite.manager.Segment.Unpin(selected)

	for _, segID := range growingSegIDs {
		suite.manager.Segment.Remove(ctx, segID, querypb.DataScope_Streaming)
	}
}

func TestRetrieve(t *testing.T) {
	suite.Run(t, new(RetrieveSuite))
}

func TestRetrieveOnSegmentsCountWithEmptyResult(t *testing.T) {
	paramtable.Init()

	collectionID := int64(100)
	schema := mock_segcore.GenTestCollectionSchema("test-retrieve-count", schemapb.DataType_Int64, true)
	indexMeta := mock_segcore.GenTestIndexMeta(collectionID, schema)
	coll, err := segcore.CreateCCollection(&segcore.CreateCCollectionRequest{
		CollectionID: collectionID,
		Schema:       schema,
		IndexMeta:    indexMeta,
	})
	require.NoError(t, err)
	defer coll.Release()

	plan, err := mock_segcore.GenSimpleRetrievePlan(coll)
	require.NoError(t, err)

	prevLevel := mlog.GetLevel()
	mlog.SetLevel(mlog.DebugLevel)
	defer mlog.SetLevel(prevLevel)

	req := &querypb.QueryRequest{
		Req: &internalpb.RetrieveRequest{
			CollectionID: collectionID,
			IsCount:      true,
		},
	}
	defer plan.Delete()

	// A segment may legitimately return an empty count(*) result — no field
	// data at all, or a 0-row scalar array. The debug-only logging block must
	// not index into it (see issue #53422).
	runCase := func(t *testing.T, result *segcorepb.RetrieveResults) {
		seg := NewMockSegment(t)
		seg.EXPECT().DatabaseName().Return("default").Maybe()
		seg.EXPECT().ResourceGroup().Return("rg").Maybe()
		seg.EXPECT().Retrieve(mock.Anything, mock.Anything).Return(result, nil)

		res, err := RetrievePinned(t.Context(), seg, NewSegmentRetriever(req, plan, 1, SegmentTypeSealed, false))
		require.NoError(t, err)
		require.Same(t, seg, res.Segment)
	}

	t.Run("empty fields data", func(t *testing.T) {
		runCase(t, &segcorepb.RetrieveResults{})
	})

	t.Run("zero-row scalar array", func(t *testing.T) {
		runCase(t, &segcorepb.RetrieveResults{
			FieldsData: []*schemapb.FieldData{makeInt64Field(100, "cnt", []int64{})},
		})
	})

	t.Run("readable count value", func(t *testing.T) {
		seg := NewMockSegment(t)
		seg.EXPECT().DatabaseName().Return("default").Maybe()
		seg.EXPECT().ResourceGroup().Return("rg").Maybe()
		seg.EXPECT().ID().Return(int64(0)).Maybe()
		seg.EXPECT().LoadInfo().Return(&querypb.SegmentLoadInfo{}).Maybe()
		seg.EXPECT().Retrieve(mock.Anything, mock.Anything).
			Return(&segcorepb.RetrieveResults{
				FieldsData: []*schemapb.FieldData{makeInt64Field(100, "cnt", []int64{100})},
			}, nil)

		res, err := RetrievePinned(t.Context(), seg, NewSegmentRetriever(req, plan, 1, SegmentTypeSealed, false))
		require.NoError(t, err)
		require.Same(t, seg, res.Segment)
	})
}

func TestRetrievePinnedArrowTransport(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().CommonCfg.InterfaceZeroCopyEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().CommonCfg.InterfaceZeroCopyEnabled.Key)

	collectionID := int64(100)
	schema := mock_segcore.GenTestCollectionSchema("test-retrieve-selected-arrow", schemapb.DataType_Int64, true)
	coll, err := segcore.CreateCCollection(&segcore.CreateCCollectionRequest{
		CollectionID: collectionID,
		Schema:       schema,
		IndexMeta:    mock_segcore.GenTestIndexMeta(collectionID, schema),
	})
	require.NoError(t, err)
	defer coll.Release()
	plan, err := mock_segcore.GenSimpleRetrievePlan(coll)
	require.NoError(t, err)
	defer plan.Delete()
	req := &querypb.QueryRequest{Req: &internalpb.RetrieveRequest{CollectionID: collectionID, Limit: typeutil.Unlimited}}

	for _, useArrow := range []bool{false, true} {
		t.Run(fmt.Sprintf("arrow=%v", useArrow), func(t *testing.T) {
			seg := NewMockSegment(t)
			seg.EXPECT().Type().Return(SegmentTypeSealed).Maybe()
			seg.EXPECT().DatabaseName().Return("default").Maybe()
			seg.EXPECT().ResourceGroup().Return("rg").Maybe()

			if useArrow {
				seg.EXPECT().RetrieveArrow(mock.Anything, mock.Anything).Return(&segcorepb.RetrieveResults{}, nil, nil)
			} else {
				seg.EXPECT().Retrieve(mock.Anything, mock.Anything).Return(&segcorepb.RetrieveResults{}, nil)
			}
			res, err := RetrievePinned(t.Context(), seg, NewSegmentRetriever(req, plan, 1, SegmentTypeSealed, useArrow))
			require.NoError(t, err)
			require.Same(t, seg, res.Segment)
		})
	}
}

func TestShouldEnableIgnoreNonPkWithGroupBy(t *testing.T) {
	t.Run("plain multi segment", func(t *testing.T) {
		req := &querypb.QueryRequest{Req: &internalpb.RetrieveRequest{
			Limit: 10,
		}}
		assert.True(t, shouldEnableIgnoreNonPk(req, 3, true))
	})

	t.Run("group by multi segment", func(t *testing.T) {
		req := &querypb.QueryRequest{Req: &internalpb.RetrieveRequest{
			Limit:           10,
			GroupByFieldIds: []int64{100},
			Aggregates: []*planpb.Aggregate{
				{Op: planpb.AggregateOp_count, FieldId: 500},
			},
		}}
		assert.False(t, shouldEnableIgnoreNonPk(req, 3, true))
	})

	t.Run("single segment", func(t *testing.T) {
		req := &querypb.QueryRequest{Req: &internalpb.RetrieveRequest{
			Limit: 10,
		}}
		assert.False(t, shouldEnableIgnoreNonPk(req, 1, true))
	})
}

func retrievePinnedForTest(ctx context.Context, plan *RetrievePlan, req *querypb.QueryRequest, selected []Segment) ([]RetrieveSegmentResult, error) {
	if len(selected) == 0 {
		return nil, nil
	}
	read := NewSegmentRetriever(req, plan, len(selected), selected[0].Type(), false)
	results := make([]RetrieveSegmentResult, 0, len(selected))
	for _, seg := range selected {
		result, err := RetrievePinned(ctx, seg, read)
		if err != nil {
			ReleaseRecords(results)
			return nil, err
		}
		results = append(results, result)
	}
	return results, nil
}
