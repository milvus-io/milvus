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

package commit_timestamp

import (
	"context"
	"encoding/json"
	"fmt"
	"path"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
	"github.com/milvus-io/milvus/tests/integration"
)

const dim = 128

func TestCommitTimestampSuite(t *testing.T) {
	suite.Run(t, new(CommitTimestampSuite))
}

type CommitTimestampSuite struct {
	integration.MiniClusterSuite
}

func (s *CommitTimestampSuite) SetupSuite() {
	// setCommitTimestamp stamps the final sort outputs to simulate imported segments.
	s.WithMilvusConfig(paramtable.Get().DataCoordCfg.SegmentPKReadyPolicy.Key, "sorted")
	s.WithMilvusConfig(paramtable.Get().DataCoordCfg.ImportCheckIntervalHigh.Key, "0.1")
	s.WithMilvusConfig(paramtable.Get().DataCoordCfg.ImportScheduleInterval.Key, "0.1")
	s.MiniClusterSuite.SetupSuite()
}

// ─── Helpers ──────────────────────────────────────────────────────────────

// listDataSegments returns the persisted SegmentInfo of every flushed segment
// of the collection that holds rows, keyed by its etcd key.
//
// The record carries no binlog arrays -- datacoord strips them before
// serialization and stores them under the separate datacoord-meta/binlog
// prefix (V2), or resolves them from the LOON manifest (V3) -- so NumOfRows,
// which is on the record for both, is what says a segment holds data.
func (s *CommitTimestampSuite) listDataSegments(ctx context.Context, collectionID int64) map[string]*datapb.SegmentInfo {
	prefix := path.Join(s.Cluster.RootPath(), "meta/datacoord-meta/s",
		fmt.Sprintf("%d", collectionID)) + "/"

	resp, err := s.Cluster.EtcdCli.Get(ctx, prefix, clientv3.WithPrefix())
	s.Require().NoError(err, "failed to list segments from etcd")

	segments := make(map[string]*datapb.SegmentInfo)
	for _, kv := range resp.Kvs {
		seg := &datapb.SegmentInfo{}
		if err := proto.Unmarshal(kv.Value, seg); err != nil {
			continue
		}
		if seg.GetState() != commonpb.SegmentState_Flushed && seg.GetState() != commonpb.SegmentState_Flushing {
			continue
		}
		if seg.GetNumOfRows() == 0 {
			continue
		}
		segments[string(kv.Key)] = seg
	}
	return segments
}

// setCommitTimestamp stamps flushed segments for tests that only read after
// commit. Tests that cross the commit boundary need a real CommitImport in the WAL.
//
// DataCoord serves segment meta from its in-memory SegmentsInfo, which is
// loaded from etcd at startup, so a write straight into etcd is invisible to a
// running coordinator: compaction plans, MVCC filtering and GC all read the
// in-memory copy. The write is therefore made while the coordinator is down.
func (s *CommitTimestampSuite) setCommitTimestamp(
	collectionName string,
	collectionID int64,
) (uint64, []int64) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	// Sort compaction runs asynchronously after flush and replaces the segment
	// it sorts with a copy whose CommitTimestamp is 0, so a stamp written
	// while it is in flight is silently dropped. Wait for it to land. It also
	// makes the segments selectable for mix compaction
	// (isMixCompactionSelectable), which TestCompaction_NormalizesCommitTs
	// depends on.
	s.Require().Eventually(func() bool {
		segments := s.listDataSegments(ctx, collectionID)
		if len(segments) == 0 {
			return false
		}
		for _, seg := range segments {
			if !seg.GetIsSorted() {
				return false
			}
		}
		return true
	}, time.Minute, time.Second, "flushed segments were never sorted")

	s.Cluster.DefaultMixCoord().Stop()
	commitTs := tsoutil.ComposeTSByTime(time.Now())

	var segmentIDs []int64
	for key, seg := range s.listDataSegments(ctx, collectionID) {
		s.Require().True(seg.GetIsSorted(),
			"segment %d became unsorted again after the wait", seg.GetID())

		mlog.Info(context.TODO(), "setCommitTimestamp: modifying segment",
			mlog.FieldSegmentID(seg.GetID()),
			mlog.Uint64("commitTs", commitTs))

		seg.CommitTimestamp = commitTs

		data, err := proto.Marshal(seg)
		s.Require().NoError(err)
		_, err = s.Cluster.EtcdCli.Put(ctx, key, string(data))
		s.Require().NoError(err)
		segmentIDs = append(segmentIDs, seg.GetID())
	}
	s.Require().NotEmpty(segmentIDs, "no flushed segments were modified")

	s.Cluster.AddMixCoord()

	// This fixture changes SegmentInfo out of band rather than appending a
	// CommitImport. Publish a real WAL fence as well: Strong reads use the
	// latest relevant write, not wall-clock time or arbitrary etcd edits.
	flush, err := s.Cluster.MilvusClient.Flush(ctx, &milvuspb.FlushRequest{
		CollectionNames: []string{collectionName},
	})
	s.Require().NoError(merr.CheckRPCCall(flush, err))

	return commitTs, segmentIDs
}

// prepareImport stages PKs 1..rowNum without publishing the imported rows.
func (s *CommitTimestampSuite) prepareImport(ctx context.Context, collName string, rowNum int) string {
	rows := make([]map[string]any, rowNum)
	for i := range rows {
		rows[i] = map[string]any{
			integration.Int64Field:    i + 1,
			integration.FloatVecField: [dim]float32{float32(i + 1)},
		}
	}
	data, err := json.Marshal(rows)
	s.Require().NoError(err)
	file := path.Join(s.Cluster.RootPath(), "json", collName+".json")
	s.Require().NoError(s.Cluster.ChunkManager.Write(ctx, file, data))
	resp, err := s.Cluster.ProxyClient.ImportV2(ctx, &internalpb.ImportRequest{
		CollectionName: collName,
		Files:          []*internalpb.ImportFile{{Paths: []string{file}}},
		Options:        []*commonpb.KeyValuePair{{Key: "auto_commit", Value: "false"}},
	})
	s.Require().NoError(merr.CheckRPCCall(resp, err))
	s.waitForImportState(ctx, resp.GetJobID(), internalpb.ImportJobState_Uncommitted)
	return resp.GetJobID()
}

func (s *CommitTimestampSuite) waitForImportState(ctx context.Context, jobID string, want internalpb.ImportJobState) *internalpb.GetImportProgressResponse {
	for {
		progress, err := s.Cluster.ProxyClient.GetImportProgress(ctx, &internalpb.GetImportProgressRequest{JobID: jobID})
		s.Require().NoError(merr.CheckRPCCall(progress, err))
		if progress.GetState() == want {
			return progress
		}
		s.Require().NotEqual(internalpb.ImportJobState_Failed, progress.GetState(), progress.GetReason())
		s.Require().NotEqual(internalpb.ImportJobState_Completed, progress.GetState(), "import committed before %s", want)
		select {
		case <-ctx.Done():
			s.FailNowf("import timed out", "job %s in %s, waiting for %s", jobID, progress.GetState(), want)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// commitImport publishes the staged rows through the WAL and refreshes the
// already loaded collection. All imported segments share one shard's commit ts.
func (s *CommitTimestampSuite) commitImport(ctx context.Context, jobID string) uint64 {
	id, err := strconv.ParseInt(jobID, 10, 64)
	s.Require().NoError(err)
	status, err := s.Cluster.DefaultMixCoord().MustGetClient(ctx).CommitImport(ctx, &datapb.CommitImportRequest{JobId: id})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	progress := s.waitForImportState(ctx, jobID, internalpb.ImportJobState_Completed)

	var commitTs uint64
	for _, seg := range s.listDataSegments(ctx, progress.GetCollectionId()) {
		if seg.GetCommitTimestamp() == 0 {
			continue // Ordinary inserts have no import commit timestamp.
		}
		if commitTs != 0 {
			s.Require().Equal(commitTs, seg.GetCommitTimestamp())
		}
		commitTs = seg.GetCommitTimestamp()
	}
	s.Require().Positive(commitTs, "missing import commit timestamp")

	load, err := s.Cluster.MilvusClient.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{
		CollectionName: progress.GetCollectionName(),
		Refresh:        true,
	})
	s.Require().NoError(merr.CheckRPCCall(load, err))
	s.WaitForLoadRefresh(ctx, "", progress.GetCollectionName())
	return commitTs
}

func (s *CommitTimestampSuite) createCollection(ctx context.Context) string {
	collName := "CommitTs_" + funcutil.RandomString(6)

	schema := integration.ConstructSchema(collName, dim, false)
	marshaledSchema, err := proto.Marshal(schema)
	s.Require().NoError(err)

	createResp, err := s.Cluster.MilvusClient.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		CollectionName: collName,
		Schema:         marshaledSchema,
		ShardsNum:      1,
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(createResp))
	return collName
}

// createCollectionAndInsert creates a collection, inserts rows, and flushes.
func (s *CommitTimestampSuite) createCollectionAndInsert(ctx context.Context, rowNum int) (string, int64) {
	collName := s.createCollection(ctx)
	pkColumn := integration.NewInt64FieldDataWithStart(integration.Int64Field, rowNum, 1)
	vecColumn := integration.NewFloatVectorFieldData(integration.FloatVecField, rowNum, dim)
	insertResp, err := s.Cluster.MilvusClient.Insert(ctx, &milvuspb.InsertRequest{
		CollectionName: collName,
		FieldsData:     []*schemapb.FieldData{pkColumn, vecColumn},
		NumRows:        uint32(rowNum),
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(insertResp.GetStatus()))

	flushResp, err := s.Cluster.MilvusClient.Flush(ctx, &milvuspb.FlushRequest{
		CollectionNames: []string{collName},
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(flushResp.GetStatus()))
	segIDs := flushResp.GetCollSegIDs()[collName].GetData()
	flushTs := flushResp.GetCollFlushTs()[collName]
	s.WaitForFlush(ctx, segIDs, flushTs, "", collName)

	showResp, err := s.Cluster.MilvusClient.ShowCollections(ctx, &milvuspb.ShowCollectionsRequest{
		CollectionNames: []string{collName},
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(showResp.GetStatus()))
	collectionID := showResp.GetCollectionIds()[0]

	return collName, collectionID
}

// buildIndexAndLoad creates an index and loads the collection.
func (s *CommitTimestampSuite) buildIndexAndLoad(ctx context.Context, collName string) {
	indexResp, err := s.Cluster.MilvusClient.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
		CollectionName: collName,
		FieldName:      integration.FloatVecField,
		IndexName:      "vec_idx",
		ExtraParams:    integration.ConstructIndexParam(dim, integration.IndexFaissIvfFlat, metric.L2),
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(indexResp))
	s.WaitForIndexBuilt(ctx, collName, integration.FloatVecField)

	loadResp, err := s.Cluster.MilvusClient.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{
		CollectionName: collName,
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(loadResp))
	s.WaitForLoad(ctx, collName)
}

// queryCountWithTs queries count(*) with an explicit guarantee timestamp.
// Use guaranteeTs=0 for strong consistency.
func (s *CommitTimestampSuite) queryCountWithTs(ctx context.Context, collName string, guaranteeTs uint64) int64 {
	req := &milvuspb.QueryRequest{
		CollectionName: collName,
		Expr:           "",
		OutputFields:   []string{"count(*)"},
		QueryParams: []*commonpb.KeyValuePair{
			{Key: "reduce_stop_for_best", Value: "false"},
		},
	}
	if guaranteeTs > 0 {
		// Customized keeps the requested timestamp when planning the read.
		req.ConsistencyLevel = commonpb.ConsistencyLevel_Customized
		req.GuaranteeTimestamp = guaranteeTs
	} else {
		req.ConsistencyLevel = commonpb.ConsistencyLevel_Strong
	}

	queryResp, err := s.Cluster.MilvusClient.Query(ctx, req)
	s.Require().NoError(err)
	s.Require().True(merr.Ok(queryResp.GetStatus()), queryResp.GetStatus().GetReason())

	for _, field := range queryResp.GetFieldsData() {
		if field.GetFieldName() == "count(*)" {
			return field.GetScalars().GetLongData().GetData()[0]
		}
	}
	s.Fail("count(*) field not found in query response")
	return 0
}

// deleteByPKs deletes the first N PKs (1-based) from the collection.
func (s *CommitTimestampSuite) deleteByPKs(ctx context.Context, collName string, count int) uint64 {
	pks := make([]string, count)
	for i := 0; i < count; i++ {
		pks[i] = strconv.FormatInt(int64(i+1), 10)
	}
	expr := fmt.Sprintf("%s in [%s]", integration.Int64Field, strings.Join(pks, ","))
	deleteResp, err := s.Cluster.MilvusClient.Delete(ctx, &milvuspb.DeleteRequest{
		CollectionName: collName,
		Expr:           expr,
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(deleteResp.GetStatus()))
	return deleteResp.GetTimestamp()
}

// searchWithTs performs a search with explicit guarantee timestamp. Returns result count.
func (s *CommitTimestampSuite) searchWithTs(ctx context.Context, collName string, guaranteeTs uint64, topk int) int {
	params := integration.GetSearchParams(integration.IndexFaissIvfFlat, metric.L2)
	searchReq := integration.ConstructSearchRequestWithConsistencyLevel("", collName, "",
		integration.FloatVecField, schemapb.DataType_FloatVector, nil,
		metric.L2, params, 1, dim, topk, -1,
		false, commonpb.ConsistencyLevel_Customized)
	searchReq.GuaranteeTimestamp = guaranteeTs

	searchResult, err := s.Cluster.MilvusClient.Search(ctx, searchReq)
	s.Require().NoError(err)
	s.Require().True(merr.Ok(searchResult.GetStatus()), searchResult.GetStatus().GetReason())

	return len(searchResult.GetResults().GetScores())
}

// ─── MVCC Visibility ──────────────────────────────────────────────────────

func (s *CommitTimestampSuite) TestMVCC_Visibility() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	const rowNum = 100

	collName := s.createCollection(ctx)
	s.buildIndexAndLoad(ctx, collName)
	jobID := s.prepareImport(ctx, collName, rowNum)
	s.Require().Zero(s.queryCountWithTs(ctx, collName, 0), "strong reads must not see pending imports")

	// Read both sides of the boundary with the committed segments loaded.
	commitTs := s.commitImport(ctx, jobID)
	s.Zero(s.queryCountWithTs(ctx, collName, commitTs-1))
	s.EqualValues(rowNum, s.queryCountWithTs(ctx, collName, commitTs))
	s.EqualValues(rowNum, s.queryCountWithTs(ctx, collName, commitTs+1))
}

func (s *CommitTimestampSuite) TestMVCC_StrongConsistency_CommitTsInPast() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	const rowNum = 100

	collName, collectionID := s.createCollectionAndInsert(ctx, rowNum)

	// Set commit_ts to now (in the past by the time query runs)
	s.setCommitTimestamp(collName, collectionID)

	s.buildIndexAndLoad(ctx, collName)

	// Strong consistency query should return all rows when commit_ts is in the past
	count := s.queryCountWithTs(ctx, collName, 0)
	s.Equal(int64(rowNum), count,
		"MVCC: strong consistency query should return all rows when commit_ts is in the past")
}

// ─── Search ──────────────────────────────────────────────────────────────

func (s *CommitTimestampSuite) TestSearch_WithGuaranteeTs() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	const rowNum = 100

	collName := s.createCollection(ctx)
	s.buildIndexAndLoad(ctx, collName)
	jobID := s.prepareImport(ctx, collName, rowNum)
	commitTs := s.commitImport(ctx, jobID)

	s.Zero(s.searchWithTs(ctx, collName, commitTs-1, 10))
	s.Positive(s.searchWithTs(ctx, collName, commitTs, 10))
}

// ─── Delete ──────────────────────────────────────────────────────────────

func (s *CommitTimestampSuite) TestDelete_AfterCommitTs() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	const rowNum = 100
	const deleteCount = 10

	collName, collectionID := s.createCollectionAndInsert(ctx, rowNum)

	// commit_ts in the past so delete_ts > commit_ts
	s.setCommitTimestamp(collName, collectionID)

	s.buildIndexAndLoad(ctx, collName)

	// Verify all rows present
	count := s.queryCountWithTs(ctx, collName, 0)
	s.Equal(int64(rowNum), count, "should have all rows before delete")

	s.deleteByPKs(ctx, collName, deleteCount)
	time.Sleep(2 * time.Second)

	// Delete after commit_ts should take effect
	count = s.queryCountWithTs(ctx, collName, 0)
	s.Equal(int64(rowNum-deleteCount), count,
		"delete after commit_ts should take effect")
}

func (s *CommitTimestampSuite) TestDelete_BeforeCommitTs() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	const rowNum = 100
	const deleteCount = 10

	// Delete existing rows while an import containing the same PKs is pending.
	collName, _ := s.createCollectionAndInsert(ctx, deleteCount)
	s.buildIndexAndLoad(ctx, collName)
	jobID := s.prepareImport(ctx, collName, rowNum)
	s.Require().EqualValues(deleteCount, s.queryCountWithTs(ctx, collName, 0))

	deleteTs := s.deleteByPKs(ctx, collName, deleteCount)
	s.Require().Positive(deleteTs)
	s.Require().Zero(s.queryCountWithTs(ctx, collName, deleteTs))

	commitTs := s.commitImport(ctx, jobID)
	s.Require().Less(deleteTs, commitTs)
	s.Zero(s.queryCountWithTs(ctx, collName, commitTs-1))
	s.EqualValues(rowNum, s.queryCountWithTs(ctx, collName, commitTs),
		"the earlier delete must not remove any of the imported rows")
}

// ─── Upsert ──────────────────────────────────────────────────────────────

func (s *CommitTimestampSuite) TestUpsert_AfterCommitTs() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	const rowNum = 100
	const upsertCount = 20

	collName, collectionID := s.createCollectionAndInsert(ctx, rowNum)

	// commit_ts in the past so upsert_ts > commit_ts
	s.setCommitTimestamp(collName, collectionID)

	s.buildIndexAndLoad(ctx, collName)

	// Upsert first 20 rows
	pkColumn := integration.NewInt64FieldDataWithStart(integration.Int64Field, upsertCount, 1)
	vecColumn := integration.NewFloatVectorFieldData(integration.FloatVecField, upsertCount, dim)
	upsertResp, err := s.Cluster.MilvusClient.Upsert(ctx, &milvuspb.UpsertRequest{
		CollectionName: collName,
		FieldsData:     []*schemapb.FieldData{pkColumn, vecColumn},
		NumRows:        uint32(upsertCount),
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(upsertResp.GetStatus()))

	time.Sleep(2 * time.Second)

	// After upsert, total count should remain the same (old rows deleted, new rows inserted)
	count := s.queryCountWithTs(ctx, collName, 0)
	s.Equal(int64(rowNum), count,
		"after upsert, total row count should remain %d", rowNum)

	// Validate upsert worked: query the upserted PKs — they should exist
	queryResp, err := s.Cluster.MilvusClient.Query(ctx, &milvuspb.QueryRequest{
		CollectionName:   collName,
		Expr:             fmt.Sprintf("%s in [1,2,3]", integration.Int64Field),
		OutputFields:     []string{integration.Int64Field},
		ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(queryResp.GetStatus()))
	s.Equal(3, len(queryResp.GetFieldsData()[0].GetScalars().GetLongData().GetData()),
		"upserted PKs should be queryable")
}

func (s *CommitTimestampSuite) TestUpsert_BeforeCommitTs() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	const rowNum = 100
	const upsertCount = 20

	collName := s.createCollection(ctx)
	s.buildIndexAndLoad(ctx, collName)
	jobID := s.prepareImport(ctx, collName, rowNum)

	pkColumn := integration.NewInt64FieldDataWithStart(integration.Int64Field, upsertCount, 1)
	vecColumn := integration.NewFloatVectorFieldData(integration.FloatVecField, upsertCount, dim)
	upsertResp, err := s.Cluster.MilvusClient.Upsert(ctx, &milvuspb.UpsertRequest{
		CollectionName: collName,
		FieldsData:     []*schemapb.FieldData{pkColumn, vecColumn},
		NumRows:        uint32(upsertCount),
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(upsertResp.GetStatus()))

	commitTs := s.commitImport(ctx, jobID)
	s.Require().Positive(upsertResp.GetTimestamp())
	s.Require().Less(upsertResp.GetTimestamp(), commitTs)
	s.EqualValues(upsertCount, s.queryCountWithTs(ctx, collName, commitTs-1))
	s.EqualValues(rowNum+upsertCount, s.queryCountWithTs(ctx, collName, commitTs),
		"the delete part of the earlier upsert must not remove imported rows")
}

// ─── Compaction ──────────────────────────────────────────────────────────

func (s *CommitTimestampSuite) TestCompaction_NormalizesCommitTs() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	const rowsPerSegment = 50

	collName := "CommitTs_Compact_" + funcutil.RandomString(6)

	schema := integration.ConstructSchema(collName, dim, false)
	marshaledSchema, err := proto.Marshal(schema)
	s.Require().NoError(err)

	createResp, err := s.Cluster.MilvusClient.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		CollectionName: collName,
		Schema:         marshaledSchema,
		ShardsNum:      1,
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(createResp))

	// Insert two batches to create two segments
	for batch := 0; batch < 2; batch++ {
		startPK := int64(batch*rowsPerSegment + 1)
		pkColumn := integration.NewInt64FieldDataWithStart(integration.Int64Field, rowsPerSegment, startPK)
		vecColumn := integration.NewFloatVectorFieldData(integration.FloatVecField, rowsPerSegment, dim)
		insertResp, err := s.Cluster.MilvusClient.Insert(ctx, &milvuspb.InsertRequest{
			CollectionName: collName,
			FieldsData:     []*schemapb.FieldData{pkColumn, vecColumn},
			NumRows:        uint32(rowsPerSegment),
		})
		s.Require().NoError(err)
		s.Require().True(merr.Ok(insertResp.GetStatus()))

		flushResp, err := s.Cluster.MilvusClient.Flush(ctx, &milvuspb.FlushRequest{
			CollectionNames: []string{collName},
		})
		s.Require().NoError(err)
		s.Require().True(merr.Ok(flushResp.GetStatus()))
		segIDs := flushResp.GetCollSegIDs()[collName].GetData()
		flushTs := flushResp.GetCollFlushTs()[collName]
		s.WaitForFlush(ctx, segIDs, flushTs, "", collName)
	}

	showResp, err := s.Cluster.MilvusClient.ShowCollections(ctx, &milvuspb.ShowCollectionsRequest{
		CollectionNames: []string{collName},
	})
	s.Require().NoError(err)
	collectionID := showResp.GetCollectionIds()[0]

	commitTs, modifiedSegIDs := s.setCommitTimestamp(collName, collectionID)
	s.Require().GreaterOrEqual(len(modifiedSegIDs), 2,
		"should have at least 2 segments to compact")

	// Trigger compaction
	compactResp, err := s.Cluster.MilvusClient.ManualCompaction(ctx, &milvuspb.ManualCompactionRequest{
		CollectionID: collectionID,
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(compactResp.GetStatus()))

	// Wait for the mix compaction to replace the stamped segments, and take that
	// turnover as the proof it ran. Neither the returned compaction ID nor the
	// reported state can play that role: a trigger that selects no candidate
	// still allocates an ID, and GetCompactionState reports Completed with zero
	// plans both when no plan was ever generated and when a finished task has
	// been cleaned from the inspector, which happens within a second.
	stamped := typeutil.NewSet(modifiedSegIDs...)
	s.Require().Eventually(func() bool {
		segments, err := s.Cluster.ShowSegments(collName)
		if err != nil {
			return false
		}
		flushed := 0
		for _, seg := range segments {
			if seg.GetState() != commonpb.SegmentState_Flushed {
				continue
			}
			if stamped.Contain(seg.GetID()) {
				return false
			}
			flushed++
		}
		return flushed > 0
	}, 2*time.Minute, time.Second,
		"mix compaction never replaced the segments carrying a commit timestamp")

	// Verify output segments: CommitTimestamp = 0, binlog timestamps updated
	segments, err := s.Cluster.ShowSegments(collName)
	s.Require().NoError(err)

	for _, seg := range segments {
		if seg.GetState() == commonpb.SegmentState_Flushed {
			s.Equal(uint64(0), seg.GetCommitTimestamp(),
				"compaction output segment %d must have CommitTimestamp=0 (normalized)", seg.GetID())

			// Verify binlog TimestampFrom/To are reasonable (not stale)
			for _, fieldBinlog := range seg.GetBinlogs() {
				for _, binlog := range fieldBinlog.GetBinlogs() {
					s.GreaterOrEqual(binlog.GetTimestampFrom(), commitTs,
						"compaction output binlog TimestampFrom should be >= commitTs")
					s.GreaterOrEqual(binlog.GetTimestampTo(), commitTs,
						"compaction output binlog TimestampTo should be >= commitTs")
				}
			}
		}
	}

	// Verify data is still queryable after compaction
	s.buildIndexAndLoad(ctx, collName)
	count := s.queryCountWithTs(ctx, collName, 0)
	s.Equal(int64(rowsPerSegment*2), count,
		"all rows should be queryable after compaction normalization")

	// Verify delete works normally after compaction (segment is now normal)
	s.deleteByPKs(ctx, collName, 5)
	time.Sleep(2 * time.Second)
	count = s.queryCountWithTs(ctx, collName, 0)
	s.Equal(int64(rowsPerSegment*2-5), count,
		"delete should work normally on compacted (normalized) segment")
}

// ─── GC Protection ──────────────────────────────────────────────────────

func (s *CommitTimestampSuite) TestGC_ImportSegmentNotPrematurelyDropped() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	const rowNum = 100

	collName, collectionID := s.createCollectionAndInsert(ctx, rowNum)

	// Set commit_ts to now
	s.setCommitTimestamp(collName, collectionID)

	s.buildIndexAndLoad(ctx, collName)

	// Verify data is queryable — if GC prematurely dropped the segment,
	// this query would return 0 rows or fail.
	count := s.queryCountWithTs(ctx, collName, 0)
	s.Equal(int64(rowNum), count,
		"import segment should not be GC'd — all rows should be queryable")

	// Wait a few seconds and query again to ensure stability
	time.Sleep(5 * time.Second)
	count = s.queryCountWithTs(ctx, collName, 0)
	s.Equal(int64(rowNum), count,
		"import segment should remain stable after GC cycles")
}
