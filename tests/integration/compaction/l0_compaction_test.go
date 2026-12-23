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

package compaction

import (
	"context"
	"fmt"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/tests/integration"
)

func (s *CompactionSuite) TestL0Compaction() {
	for _, policy := range []string{"auto", "sorted"} {
		s.Run(policy, func() {
			runL0Compaction(&s.MiniClusterSuite, policy, false)
		})
	}
}

func runL0Compaction(s *integration.MiniClusterSuite, policy string, covered bool) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute*10)
	defer cancel()
	c := s.Cluster

	const (
		dim       = 128
		dbName    = ""
		rowNum    = 100000
		deleteCnt = 50000

		indexType  = integration.IndexFaissIvfFlat
		metricType = metric.L2
		vecType    = schemapb.DataType_FloatVector
	)

	revertGuard := s.Cluster.MustModifyMilvusConfig(map[string]string{
		paramtable.Get().DataCoordCfg.SegmentPKReadyPolicy.Key:                     policy,
		paramtable.Get().DataCoordCfg.LevelZeroCompactionTriggerDeltalogMinNum.Key: "1",
	})
	defer revertGuard()

	collectionName := "TestCompaction_" + funcutil.GenRandomStr()

	schema := integration.ConstructSchemaOfVecDataType(collectionName, dim, false, vecType)
	marshaledSchema, err := proto.Marshal(schema)
	s.NoError(err)

	// create collection
	createCollectionStatus, err := c.MilvusClient.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		DbName:           dbName,
		CollectionName:   collectionName,
		Schema:           marshaledSchema,
		ShardsNum:        common.DefaultShardsNum,
		ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
	})
	err = merr.CheckRPCCall(createCollectionStatus, err)
	s.Require().NoError(err)
	defer func() {
		status, err := c.MilvusClient.DropCollection(ctx, &milvuspb.DropCollectionRequest{
			CollectionName: collectionName,
		})
		s.NoError(merr.CheckRPCCall(status, err))
	}()
	mlog.Info(context.TODO(), "CreateCollection result", mlog.Any("createCollectionStatus", createCollectionStatus))

	// show collection
	showCollectionsResp, err := c.MilvusClient.ShowCollections(ctx, &milvuspb.ShowCollectionsRequest{
		CollectionNames: []string{collectionName},
	})
	err = merr.CheckRPCCall(showCollectionsResp, err)
	s.NoError(err)
	mlog.Info(context.TODO(), "ShowCollections result", mlog.Any("showCollectionsResp", showCollectionsResp))

	// insert
	pkColumn := integration.NewInt64FieldData(integration.Int64Field, rowNum)
	fVecColumn := integration.NewFloatVectorFieldData(integration.FloatVecField, rowNum, dim)
	hashKeys := integration.GenerateHashKeys(rowNum)
	insertResult, err := c.MilvusClient.Insert(ctx, &milvuspb.InsertRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		FieldsData:     []*schemapb.FieldData{pkColumn, fVecColumn},
		HashKeys:       hashKeys,
		NumRows:        uint32(rowNum),
	})
	err = merr.CheckRPCCall(insertResult, err)
	s.NoError(err)
	s.Equal(int64(rowNum), insertResult.GetInsertCnt())

	// flush
	flushResp, err := c.MilvusClient.Flush(ctx, &milvuspb.FlushRequest{
		DbName:          dbName,
		CollectionNames: []string{collectionName},
	})
	err = merr.CheckRPCCall(flushResp, err)
	s.NoError(err)
	segmentIDs, has := flushResp.GetFlushCollSegIDs()[collectionName]
	ids := segmentIDs.GetData()
	s.Require().NotEmpty(ids)
	s.Require().True(has)
	flushTs, has := flushResp.GetCollFlushTs()[collectionName]
	s.True(has)
	s.WaitForFlush(ctx, ids, flushTs, dbName, collectionName)

	// create index
	createIndexStatus, err := c.MilvusClient.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
		CollectionName: collectionName,
		FieldName:      integration.FloatVecField,
		IndexName:      "_default",
		ExtraParams:    integration.ConstructIndexParam(dim, indexType, metricType),
	})
	err = merr.CheckRPCCall(createIndexStatus, err)
	s.NoError(err)
	s.WaitForIndexBuilt(ctx, collectionName, integration.FloatVecField)

	var initialCursor uint64
	// Sorting replaces the flush input and can leave a dropped record behind.
	// The PK index path keeps the original segment.
	s.Require().EventuallyWithT(func(t *assert.CollectT) {
		segments, err := c.ShowSegments(collectionName)
		if !assert.NoError(t, err) {
			return
		}
		inputs := lo.Filter(segments, func(seg *datapb.SegmentInfo, _ int) bool {
			return seg.GetState() == commonpb.SegmentState_Flushed &&
				seg.GetLevel() == datapb.SegmentLevel_L1 && !seg.GetIsInvisible()
		})
		if !assert.Len(t, inputs, 1) {
			return
		}
		initialCursor = inputs[0].GetTransformStartAfterTimetick()
		assert.Equal(t, int64(rowNum), inputs[0].GetNumOfRows())
		assert.Equal(t, policy == "sorted", inputs[0].GetIsSorted())
	}, time.Minute, 200*time.Millisecond, "wait for the visible L1 input under %s", policy)

	// load
	loadStatus, err := c.MilvusClient.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
	})
	err = merr.CheckRPCCall(loadStatus, err)
	s.NoError(err)
	s.WaitForLoad(ctx, collectionName)

	// delete
	deleteResult, err := c.MilvusClient.Delete(ctx, &milvuspb.DeleteRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Expr:           fmt.Sprintf("%s < %d", integration.Int64Field, deleteCnt),
	})
	err = merr.CheckRPCCall(deleteResult, err)
	s.NoError(err)

	// flush l0
	flushResp, err = c.MilvusClient.Flush(ctx, &milvuspb.FlushRequest{
		DbName:          dbName,
		CollectionNames: []string{collectionName},
	})
	err = merr.CheckRPCCall(flushResp, err)
	s.NoError(err)
	flushTs, has = flushResp.GetCollFlushTs()[collectionName]
	s.True(has)
	s.WaitForFlush(ctx, ids, flushTs, dbName, collectionName)

	// query
	queryResult, err := c.MilvusClient.Query(ctx, &milvuspb.QueryRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Expr:           "",
		OutputFields:   []string{"count(*)"},
	})
	err = merr.CheckRPCCall(queryResult, err)
	s.NoError(err)
	s.Equal(int64(rowNum-deleteCnt), queryResult.GetFieldsData()[0].GetScalars().GetLongData().GetData()[0])

	// wait for l0 compaction completed
	showSegments := func() bool {
		segments, err := c.ShowSegments(collectionName)
		s.NoError(err)
		s.NotEmpty(segments)
		mlog.Info(context.TODO(), "ShowSegments result", mlog.Any("segments", segments))
		flushed := lo.Filter(segments, func(segment *datapb.SegmentInfo, _ int) bool {
			// Retained L0 may outlive Mix on a delete-only channel.
			return segment.GetState() == commonpb.SegmentState_Flushed && (!covered || segment.GetLevel() != datapb.SegmentLevel_L0)
		})
		if len(flushed) == 1 &&
			flushed[0].GetLevel() == datapb.SegmentLevel_L1 &&
			flushed[0].GetNumOfRows() == rowNum {
			mlog.Info(context.TODO(), "l0 compaction done, wait for single compaction")
		}
		return len(flushed) == 1 &&
			flushed[0].GetLevel() == datapb.SegmentLevel_L1 &&
			flushed[0].GetNumOfRows() == rowNum-deleteCnt &&
			(!covered || (initialCursor != 0 && flushed[0].GetTransformStartAfterTimetick() > initialCursor))
	}
	for !showSegments() {
		select {
		case <-ctx.Done():
			s.Fail("waiting for compaction timeout")
			return
		case <-time.After(1 * time.Second):
		}
	}

	// search
	expr := fmt.Sprintf("%s > 0", integration.Int64Field)
	nq := 10
	topk := 10
	roundDecimal := -1
	params := integration.GetSearchParams(indexType, metricType)
	searchReq := integration.ConstructSearchRequest("", collectionName, expr,
		integration.FloatVecField, vecType, nil, metricType, params, nq, dim, topk, roundDecimal)

	searchResult, err := c.MilvusClient.Search(ctx, searchReq)
	err = merr.CheckRPCCall(searchResult, err)
	s.NoError(err)
	s.Equal(nq*topk, len(searchResult.GetResults().GetScores()))

	// query
	queryResult, err = c.MilvusClient.Query(ctx, &milvuspb.QueryRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Expr:           "",
		OutputFields:   []string{"count(*)"},
	})
	err = merr.CheckRPCCall(queryResult, err)
	s.NoError(err)
	s.Equal(int64(rowNum-deleteCnt), queryResult.GetFieldsData()[0].GetScalars().GetLongData().GetData()[0])

	// release collection
	status, err := c.MilvusClient.ReleaseCollection(ctx, &milvuspb.ReleaseCollectionRequest{
		CollectionName: collectionName,
	})
	err = merr.CheckRPCCall(status, err)
	s.NoError(err)

	if covered {
		loaded, err := c.MilvusClient.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{CollectionName: collectionName})
		s.Require().NoError(merr.CheckRPCCall(loaded, err))
		s.WaitForLoad(ctx, collectionName)
		for _, check := range []struct {
			expr string
			want int64
		}{
			{fmt.Sprintf("%s < %d", integration.Int64Field, deleteCnt), 0},
			{fmt.Sprintf("%s >= %d", integration.Int64Field, deleteCnt), rowNum - deleteCnt},
		} {
			result, err := c.MilvusClient.Query(ctx, &milvuspb.QueryRequest{CollectionName: collectionName, Expr: check.expr, OutputFields: []string{"count(*)"}, ConsistencyLevel: commonpb.ConsistencyLevel_Strong})
			s.Require().NoError(merr.CheckRPCCall(result, err))
			s.Equal(check.want, result.GetFieldsData()[0].GetScalars().GetLongData().GetData()[0])
		}
	}
	mlog.Info(ctx, "Test compaction succeed")
}

// TestL0CompactionDeltaLogOnV3Segment verifies that after L0 compaction,
// V3 L1 targets publish the delta files in their manifests and the matching
// aggregate statistics in etcd. V3 no longer persists per-FieldBinlog keys.
func (s *CompactionSuite) TestL0CompactionDeltaLogOnV3Segment() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute*10)
	defer cancel()
	c := s.Cluster

	const (
		dim       = 128
		dbName    = ""
		rowNum    = 50000
		deleteCnt = 10000

		indexType  = integration.IndexFaissIvfFlat
		metricType = metric.L2
		vecType    = schemapb.DataType_FloatVector
	)

	// Enable L0 compaction with low trigger, disable single compaction
	// so we can observe the post-L0-compaction state.
	revertGuard := s.Cluster.MustModifyMilvusConfig(map[string]string{
		paramtable.Get().DataCoordCfg.LevelZeroCompactionTriggerDeltalogMinNum.Key: "1",
		paramtable.Get().DataCoordCfg.SingleCompactionRatioThreshold.Key:           "1.0",
		paramtable.Get().DataCoordCfg.SingleCompactionDeltalogMaxNum.Key:           "99999",
		paramtable.Get().DataCoordCfg.SingleCompactionDeltaLogMaxSize.Key:          "999999999999",
	})
	defer revertGuard()

	collectionName := "TestL0V3DeltaLog_" + funcutil.GenRandomStr()

	schema := integration.ConstructSchemaOfVecDataType(collectionName, dim, false, vecType)
	marshaledSchema, err := proto.Marshal(schema)
	s.NoError(err)

	createCollectionStatus, err := c.MilvusClient.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		DbName:           dbName,
		CollectionName:   collectionName,
		Schema:           marshaledSchema,
		ShardsNum:        common.DefaultShardsNum,
		ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
	})
	err = merr.CheckRPCCall(createCollectionStatus, err)
	s.NoError(err)

	// insert
	pkColumn := integration.NewInt64FieldData(integration.Int64Field, rowNum)
	fVecColumn := integration.NewFloatVectorFieldData(integration.FloatVecField, rowNum, dim)
	hashKeys := integration.GenerateHashKeys(rowNum)
	insertResult, err := c.MilvusClient.Insert(ctx, &milvuspb.InsertRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		FieldsData:     []*schemapb.FieldData{pkColumn, fVecColumn},
		HashKeys:       hashKeys,
		NumRows:        uint32(rowNum),
	})
	err = merr.CheckRPCCall(insertResult, err)
	s.NoError(err)

	// flush to create L1 segment
	flushResp, err := c.MilvusClient.Flush(ctx, &milvuspb.FlushRequest{
		DbName:          dbName,
		CollectionNames: []string{collectionName},
	})
	err = merr.CheckRPCCall(flushResp, err)
	s.NoError(err)
	segmentIDs, has := flushResp.GetFlushCollSegIDs()[collectionName]
	ids := segmentIDs.GetData()
	s.Require().NotEmpty(ids)
	s.Require().True(has)
	flushTs, has := flushResp.GetCollFlushTs()[collectionName]
	s.True(has)
	s.WaitForFlush(ctx, ids, flushTs, dbName, collectionName)

	// create index
	createIndexStatus, err := c.MilvusClient.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
		CollectionName: collectionName,
		FieldName:      integration.FloatVecField,
		IndexName:      "_default",
		ExtraParams:    integration.ConstructIndexParam(dim, indexType, metricType),
	})
	err = merr.CheckRPCCall(createIndexStatus, err)
	s.NoError(err)
	s.WaitForIndexBuilt(ctx, collectionName, integration.FloatVecField)

	// load
	loadStatus, err := c.MilvusClient.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
	})
	err = merr.CheckRPCCall(loadStatus, err)
	s.NoError(err)
	s.WaitForLoad(ctx, collectionName)

	// delete
	deleteResult, err := c.MilvusClient.Delete(ctx, &milvuspb.DeleteRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Expr:           fmt.Sprintf("%s < %d", integration.Int64Field, deleteCnt),
	})
	err = merr.CheckRPCCall(deleteResult, err)
	s.NoError(err)

	// flush L0
	flushResp, err = c.MilvusClient.Flush(ctx, &milvuspb.FlushRequest{
		DbName:          dbName,
		CollectionNames: []string{collectionName},
	})
	err = merr.CheckRPCCall(flushResp, err)
	s.NoError(err)
	flushTs, has = flushResp.GetCollFlushTs()[collectionName]
	s.True(has)
	s.WaitForFlush(ctx, ids, flushTs, dbName, collectionName)

	// Wait for L0 compaction: L0 segment should be dropped, L1 should remain
	// with NumOfRows unchanged (single compaction is disabled).
	var segments []*datapb.SegmentInfo
	l0CompactionDone := func() bool {
		segments, err = c.ShowSegments(collectionName)
		s.NoError(err)
		flushed := lo.Filter(segments, func(segment *datapb.SegmentInfo, _ int) bool {
			return segment.GetState() == commonpb.SegmentState_Flushed
		})
		// After L0 compaction: only L1 segment(s) should remain flushed,
		// and no L0 segments should be flushed.
		hasL0 := lo.SomeBy(flushed, func(seg *datapb.SegmentInfo) bool {
			return seg.GetLevel() == datapb.SegmentLevel_L0
		})
		hasL1 := lo.SomeBy(flushed, func(seg *datapb.SegmentInfo) bool {
			return seg.GetLevel() == datapb.SegmentLevel_L1
		})
		hasCompactedL0 := lo.SomeBy(segments, func(seg *datapb.SegmentInfo) bool {
			return seg.GetLevel() == datapb.SegmentLevel_L0 &&
				seg.GetState() == commonpb.SegmentState_Dropped && seg.GetCompacted()
		})
		// Absence of a flushed L0 alone also holds before materialization.
		return hasCompactedL0 && !hasL0 && hasL1
	}
	for !l0CompactionDone() {
		select {
		case <-ctx.Done():
			s.Fail("waiting for L0 compaction timeout")
			return
		case <-time.After(1 * time.Second):
		}
	}

	// Verify the published manifest, not the removed V3 deltalog catalog keys.
	flushed := lo.Filter(segments, func(segment *datapb.SegmentInfo, _ int) bool {
		return segment.GetState() == commonpb.SegmentState_Flushed && segment.GetLevel() == datapb.SegmentLevel_L1
	})
	s.Require().NotEmpty(flushed, "expected at least one flushed L1 segment")

	for _, seg := range flushed {
		deltalogs, err := packed.GetDeltaLogsFromManifestWithExtfs(
			seg.GetManifestPath(), packed.CreateStorageConfig(), packed.ExternalSpecContext{})
		s.Require().NoError(err)
		mlog.Info(context.TODO(), "checking L1 segment after L0 compaction",
			mlog.FieldSegmentID(seg.GetID()),
			mlog.Int64("numOfRows", seg.GetNumOfRows()),
			mlog.Int64("storageVersion", seg.GetStorageVersion()),
			mlog.Int("deltalogFieldCount", len(deltalogs)),
		)
		s.NotEmpty(deltalogs, "L1 manifest should have Deltalogs after L0 compaction")

		totalDeletedRows := int64(0)
		for _, dl := range deltalogs {
			for _, b := range dl.GetBinlogs() {
				totalDeletedRows += b.GetEntriesNum()
			}
		}
		s.EqualValues(deleteCnt, totalDeletedRows,
			"Deltalogs EntriesNum should match deletion count")
		s.EqualValues(deleteCnt, seg.GetStats().GetDeleteNumRows(),
			"catalog statistics should match the manifest deletion count")
	}

	mlog.Info(context.TODO(), "TestL0CompactionDeltaLogOnV3Segment succeed")
}
