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

package pkindex

import (
	"context"
	"fmt"
	"path"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/pkindex/manifest"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/tests/integration"
)

const (
	backfillVarCharPKField = integration.VarCharField
)

// BackfillSuite verifies online PKIndex backfill end-to-end across a real
// multi-process MiniClusterV3 (MixCoord, DataNode, StreamingNode, QueryNode,
// Proxy, etcd, MinIO, Pulsar) with StorageV3 enabled.
type BackfillSuite struct {
	integration.MiniClusterSuite
}

func (s *BackfillSuite) SetupSuite() {
	s.WithMilvusConfig("streaming.pkindex.enabled", "true")
	s.WithMilvusConfig("common.storage.useLoonFFI", "true")
	// Force multiple ScanSort batches and multi-reducer RangeMerge even on small
	// test datasets so all 3 DataNode executors (PKScanSort, PKPlanSplit,
	// PKRangeMerge) run end-to-end.
	s.WithMilvusConfig("dataCoord.pkindex.uniqueJob.scanBatchSegments", "1")
	s.WithMilvusConfig("dataCoord.pkindex.uniqueJob.backfillReducers", "4")
	s.MiniClusterSuite.SetupSuite()
}

func TestPKIndexBackfill(t *testing.T) {
	suite.Run(t, new(BackfillSuite))
}

// TestBackfillPopulatedInt64MultiShardMultiPartition verifies end-to-end online
// backfill on a populated StorageV3 Int64-PK collection with 2 shards, multiple
// partitions, multiple flushed segments, partition-scoped & collection-wide
// deletes, and un-flushed WAL writes.
func (s *BackfillSuite) TestBackfillPopulatedInt64MultiShardMultiPartition() {
	ctx, cancel := context.WithTimeout(s.Cluster.GetContext(), 3*time.Minute)
	defer cancel()

	collName := "TestBackfillInt64_" + funcutil.GenRandomStr()
	s.createPopulatedInt64Collection(ctx, collName, 2, []string{"p1", "p2"})

	// Batch 1 -> flushed segment(s): p1=[0..39] (tag=1), p2=[40..79] (tag=2).
	s.insertInt64(ctx, collName, "p1", makeSeqInt64(0, 40), 1)
	s.insertInt64(ctx, collName, "p2", makeSeqInt64(40, 40), 2)
	s.flush(ctx, collName)

	// Delete a subset via L0/L1 deletes:
	// - delete [5, 6] from p1 (matches p1)
	// - delete [45, 46] from p1 (wrong partition -> must NOT delete keys in p2)
	// - delete [50, 51] from all partitions (matches p2)
	s.deleteInt64(ctx, collName, "p1", []int64{5, 6, 45, 46})
	s.deleteInt64(ctx, collName, "", []int64{50, 51})
	s.flush(ctx, collName)

	// Batch 2 -> second flushed segment(s): p1=[80..109] (tag=3), plus re-insert
	// previously deleted PK 5 into p2 (tag=4).
	s.insertInt64(ctx, collName, "p1", makeSeqInt64(80, 30), 3)
	s.insertInt64(ctx, collName, "p2", []int64{5}, 4)
	s.flush(ctx, collName)

	// Leave growing rows in WAL: [110..119] (tag=5).
	s.insertInt64(ctx, collName, "p1", makeSeqInt64(110, 10), 5)

	// Expected surviving rows before backfill: 80 - 4 + 31 + 10 = 117.
	s.Require().Equal(int64(117), s.queryCount(ctx, collName))

	// Create unique PKIndex online on the populated StorageV3 collection.
	s.createPKIndex(ctx, collName, dedupPKField, dedupPKIndexName)
	desc := s.waitForPKIndexTerminal(ctx, collName, dedupPKField, dedupPKIndexName)
	s.Require().Equal(commonpb.IndexState_Finished, desc.GetState(), "backfill failed: %s", desc.GetIndexStateFailReason())
	s.Require().Equal(desc.GetTotalRows(), desc.GetIndexedRows())
	s.Require().Equal(int64(0), desc.GetPendingIndexRows())

	// Every vchannel must have an installed manifest (Version >= 1).
	versions := s.waitForManifest(ctx, collName, dedupPKIndexName)
	for vc, ver := range versions {
		s.Require().GreaterOrEqual(ver, int64(1), "vchannel %s", vc)
	}

	// Row count and pre-existing values must be untouched.
	s.Require().Equal(int64(117), s.queryCount(ctx, collName))
	s.Require().Equal(map[int64]int64{0: 1, 5: 4, 45: 2, 80: 3, 110: 5},
		s.queryInt64Tags(ctx, collName, []int64{0, 5, 6, 45, 50, 80, 110}))

	// Active PKIndex must now deduplicate duplicate inserts against R_base keys
	// and WAL keys without inflating row count, while accepting new unique keys.
	s.insertInt64(ctx, collName, "p1", []int64{0, 45, 80, 110}, 99)
	s.Require().Equal(int64(117), s.queryCount(ctx, collName), "duplicate insert after backfill must not inflate count")
	s.Require().Equal(map[int64]int64{0: 99, 45: 99, 80: 99, 110: 99},
		s.queryInt64Tags(ctx, collName, []int64{0, 45, 80, 110}))

	// Re-inserting keys deleted before backfill (6, 50) + fresh key 500 adds 3 rows.
	s.insertInt64(ctx, collName, "p1", []int64{6, 50, 500}, 77)
	s.Require().Equal(int64(120), s.queryCount(ctx, collName))
	s.Require().Equal(map[int64]int64{6: 77, 50: 77, 500: 77},
		s.queryInt64Tags(ctx, collName, []int64{6, 50, 500}))

	// Flush must preserve exact count and values.
	s.flush(ctx, collName)
	s.Require().Equal(int64(120), s.queryCount(ctx, collName))
}

// TestBackfillPopulatedVarChar verifies online backfill on a populated
// StorageV3 VarChar-PK collection with multiple flushed segments and deletes.
func (s *BackfillSuite) TestBackfillPopulatedVarChar() {
	ctx, cancel := context.WithTimeout(s.Cluster.GetContext(), 3*time.Minute)
	defer cancel()

	collName := "TestBackfillVarChar_" + funcutil.GenRandomStr()
	s.createPopulatedVarCharCollection(ctx, collName, 2)

	// Include legal empty string "" VarChar PK alongside non-empty keys.
	pks1 := make([]string, 30)
	pks1[0] = ""
	for i := 1; i < len(pks1); i++ {
		pks1[i] = fmt.Sprintf("alpha-%04d", i)
	}
	s.insertVarChar(ctx, collName, "", pks1, 1)
	s.flush(ctx, collName)

	pks2 := make([]string, 30)
	for i := range pks2 {
		pks2[i] = fmt.Sprintf("beta-%04d", i)
	}
	s.insertVarChar(ctx, collName, "", pks2, 2)
	s.flush(ctx, collName)

	// Delete 2 VarChar keys before backfill.
	delResp, err := s.Cluster.MilvusClient.Delete(ctx, &milvuspb.DeleteRequest{
		CollectionName: collName,
		Expr:           fmt.Sprintf(`%s in ["alpha-0001", "beta-0002"]`, backfillVarCharPKField),
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(delResp.GetStatus()), delResp.GetStatus().GetReason())
	s.flush(ctx, collName)

	s.Require().Equal(int64(58), s.queryCount(ctx, collName))

	s.createPKIndex(ctx, collName, backfillVarCharPKField, dedupPKIndexName)
	desc := s.waitForPKIndexTerminal(ctx, collName, backfillVarCharPKField, dedupPKIndexName)
	s.Require().Equal(commonpb.IndexState_Finished, desc.GetState(), "varchar backfill failed: %s", desc.GetIndexStateFailReason())

	// Re-inserting existing VarChar keys (including empty string "") must deduplicate rather than inflate count.
	s.insertVarChar(ctx, collName, "", []string{"", "alpha-0002", "beta-0000"}, 88)
	s.Require().Equal(int64(58), s.queryCount(ctx, collName))

	// Inserting a fresh VarChar key + previously deleted key adds 2 rows.
	s.insertVarChar(ctx, collName, "", []string{"alpha-0001", "gamma-0001"}, 99)
	s.Require().Equal(int64(60), s.queryCount(ctx, collName))
}

// TestBackfillDuplicatePKBatchInternal verifies that a duplicate primary key
// inside a single StorageV3 segment fails fast in PKScanSortTask with 113 /
// duplicate primary key, mutates zero data, cleans up the failed index so
// collection-wide DescribeIndex shows no live PKIndex while named DescribeIndex
// reports IndexState_Failed, and allows a clean retry after the duplicate is
// removed.
func (s *BackfillSuite) TestBackfillDuplicatePKBatchInternal() {
	ctx, cancel := context.WithTimeout(s.Cluster.GetContext(), 3*time.Minute)
	defer cancel()

	collName := "TestBackfillDupBatchInternal_" + funcutil.GenRandomStr()
	s.createPopulatedInt64Collection(ctx, collName, 1, nil)

	// Single flushed segment containing duplicate PK 42.
	s.insertInt64(ctx, collName, "", []int64{10, 20, 42, 30, 42, 50}, 1)
	s.flush(ctx, collName)
	s.Require().Equal(int64(6), s.queryCount(ctx, collName))

	s.createPKIndex(ctx, collName, dedupPKField, dedupPKIndexName)
	desc := s.waitForPKIndexTerminal(ctx, collName, dedupPKField, dedupPKIndexName)
	s.Require().Equal(commonpb.IndexState_Failed, desc.GetState())
	s.Require().Contains(strings.ToLower(desc.GetIndexStateFailReason()), "duplicate primary key")

	// Zero data mutation: all 6 original rows remain intact.
	s.Require().Equal(int64(6), s.queryCount(ctx, collName))

	// Collection-wide DescribeIndex must not show the dropped failed PKIndex.
	s.Require().Eventually(func() bool {
		resp, err := s.Cluster.MilvusClient.DescribeIndex(ctx, &milvuspb.DescribeIndexRequest{
			CollectionName: collName,
		})
		if err != nil || !merr.Ok(resp.GetStatus()) {
			return false
		}
		for _, d := range resp.GetIndexDescriptions() {
			if d.GetIndexName() == dedupPKIndexName {
				return false
			}
		}
		return true
	}, 30*time.Second, 200*time.Millisecond, "failed PKIndex should be dropped from live collection index list")

	// Named DescribeIndex still surfaces the failed backfill status via C8 fallback.
	namedResp, err := s.Cluster.MilvusClient.DescribeIndex(ctx, &milvuspb.DescribeIndexRequest{
		CollectionName: collName,
		FieldName:      dedupPKField,
		IndexName:      dedupPKIndexName,
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(namedResp.GetStatus()), namedResp.GetStatus().GetReason())
	s.Require().Len(namedResp.GetIndexDescriptions(), 1)
	s.Require().Equal(commonpb.IndexState_Failed, namedResp.GetIndexDescriptions()[0].GetState())

	// Delete the duplicated key 42, re-insert a single clean copy, and verify
	// retrying CreateIndex(KV, unique=true) now succeeds cleanly.
	s.deleteInt64(ctx, collName, "", []int64{42})
	s.flush(ctx, collName)
	s.insertInt64(ctx, collName, "", []int64{42}, 2)
	s.flush(ctx, collName)
	s.Require().Equal(int64(5), s.queryCount(ctx, collName))

	s.createPKIndex(ctx, collName, dedupPKField, dedupPKIndexName)
	retryDesc := s.waitForPKIndexTerminal(ctx, collName, dedupPKField, dedupPKIndexName)
	s.Require().Equal(commonpb.IndexState_Finished, retryDesc.GetState(), "retry backfill failed: %s", retryDesc.GetIndexStateFailReason())
	s.Require().Equal(int64(5), s.queryCount(ctx, collName))
}

// TestBackfillDuplicatePKCrossBatch verifies that two individually clean
// StorageV3 segments (placed into separate PKScanSort batches because
// scanBatchSegments=1) sharing a duplicate PK pass PKScanSort and fail fast in
// PKRangeMergeTask with duplicate primary key and zero data mutation.
func (s *BackfillSuite) TestBackfillDuplicatePKCrossBatch() {
	ctx, cancel := context.WithTimeout(s.Cluster.GetContext(), 3*time.Minute)
	defer cancel()

	collName := "TestBackfillDupCrossBatch_" + funcutil.GenRandomStr()
	s.createPopulatedInt64Collection(ctx, collName, 1, nil)

	// Segment 1 (internally unique): [1..20].
	s.insertInt64(ctx, collName, "", makeSeqInt64(1, 20), 1)
	s.flush(ctx, collName)

	// Segment 2 (internally unique, overlaps PK 15 with Segment 1): [15, 21..39].
	seg2PKs := append([]int64{15}, makeSeqInt64(21, 19)...)
	s.insertInt64(ctx, collName, "", seg2PKs, 2)
	s.flush(ctx, collName)

	s.Require().Equal(int64(40), s.queryCount(ctx, collName))

	s.createPKIndex(ctx, collName, dedupPKField, dedupPKIndexName)
	desc := s.waitForPKIndexTerminal(ctx, collName, dedupPKField, dedupPKIndexName)
	s.Require().Equal(commonpb.IndexState_Failed, desc.GetState())
	s.Require().Contains(strings.ToLower(desc.GetIndexStateFailReason()), "duplicate primary key")

	// Zero data mutation: all 40 rows remain intact.
	s.Require().Equal(int64(40), s.queryCount(ctx, collName))
}

// TestBackfillConcurrentDuplicateWriteFailsCleanly verifies that inserting a
// duplicate of an existing key concurrently while online backfill is running
// fails backfill cleanly with zero data loss and leaves the collection intact.
func (s *BackfillSuite) TestBackfillConcurrentDuplicateWriteFailsCleanly() {
	ctx, cancel := context.WithTimeout(s.Cluster.GetContext(), 3*time.Minute)
	defer cancel()

	collName := "TestBackfillConcurrentDup_" + funcutil.GenRandomStr()
	s.createPopulatedInt64Collection(ctx, collName, 1, nil)

	// Create 4 clean flushed segments (each unique) so backfill takes enough
	// time for concurrent writes to land in the (T_cut, T_activate] window.
	for b := 0; b < 4; b++ {
		s.insertInt64(ctx, collName, "", makeSeqInt64(int64(b*25), 25), int64(b+1))
		s.flush(ctx, collName)
	}
	s.Require().Equal(int64(100), s.queryCount(ctx, collName))

	// Start backfill, then immediately inject a duplicate of existing PK 0
	// into the live WAL write stream.
	s.createPKIndex(ctx, collName, dedupPKField, dedupPKIndexName)

	var writerWG sync.WaitGroup
	writerStop := make(chan struct{})
	writerErrCh := make(chan error, 1)
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		timer := time.NewTimer(25 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-writerStop:
			return
		case <-timer.C:
			resp, err := s.Cluster.MilvusClient.Insert(ctx, &milvuspb.InsertRequest{
				CollectionName: collName,
				FieldsData: []*schemapb.FieldData{
					{
						Type:      schemapb.DataType_Int64,
						FieldName: dedupPKField,
						Field: &schemapb.FieldData_Scalars{
							Scalars: &schemapb.ScalarField{
								Data: &schemapb.ScalarField_LongData{
									LongData: &schemapb.LongArray{Data: []int64{0}},
								},
							},
						},
					},
					integration.NewFloatVectorFieldData(integration.FloatVecField, 1, dedupDim),
					integration.NewInt64SameFieldData(dedupTagField, 1, 777),
				},
				HashKeys: integration.GenerateHashKeys(1),
				NumRows:  1,
			})
			if err != nil {
				writerErrCh <- err
				return
			}
			if !merr.Ok(resp.GetStatus()) {
				writerErrCh <- merr.Error(resp.GetStatus())
				return
			}
		}
	}()

	desc := s.waitForPKIndexTerminal(ctx, collName, dedupPKField, dedupPKIndexName)
	close(writerStop)
	writerWG.Wait()
	select {
	case err := <-writerErrCh:
		s.Require().NoError(err)
	default:
	}

	// If the duplicate write landed during (T_cut, T_activate], backfill MUST
	// fail with duplicate primary key; if the fast mini-cluster finished
	// activation before the goroutine even sent its write, the write was
	// deduplicated post-activation and count stayed 100. Either way the
	// invariant holds with zero data corruption.
	if desc.GetState() == commonpb.IndexState_Failed {
		s.Require().Contains(strings.ToLower(desc.GetIndexStateFailReason()), "duplicate primary key")
		s.Require().GreaterOrEqual(s.queryCount(ctx, collName), int64(100))
	} else {
		s.Require().Equal(commonpb.IndexState_Finished, desc.GetState())
		s.Require().Equal(int64(100), s.queryCount(ctx, collName))
	}
}

// BackfillNonV3Suite verifies that StorageV3-only admission rejects online
// PKIndex backfill with ErrOperationNotSupported when StorageV3 is disabled.
type BackfillNonV3Suite struct {
	integration.MiniClusterSuite
}

func (s *BackfillNonV3Suite) SetupSuite() {
	s.WithMilvusConfig("streaming.pkindex.enabled", "true")
	s.WithMilvusConfig("common.storage.useLoonFFI", "false")
	s.MiniClusterSuite.SetupSuite()
}

func TestPKIndexBackfillNonV3Rejected(t *testing.T) {
	suite.Run(t, new(BackfillNonV3Suite))
}

func (s *BackfillNonV3Suite) TestRejectsWhenStorageV3Disabled() {
	ctx, cancel := context.WithTimeout(s.Cluster.GetContext(), 2*time.Minute)
	defer cancel()

	collName := "TestBackfillNonV3_" + funcutil.GenRandomStr()
	schema := integration.ConstructSchema(collName, dedupDim, false,
		&schemapb.FieldSchema{FieldID: 100, Name: dedupPKField, IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
		&schemapb.FieldSchema{
			FieldID: 101, Name: integration.FloatVecField, DataType: schemapb.DataType_FloatVector,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: strconv.Itoa(dedupDim)}},
		},
		&schemapb.FieldSchema{FieldID: 102, Name: dedupTagField, DataType: schemapb.DataType_Int64},
	)
	rawSchema, err := proto.Marshal(schema)
	s.Require().NoError(err)

	createResp, err := s.Cluster.MilvusClient.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		CollectionName: collName,
		Schema:         rawSchema,
		ShardsNum:      1,
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(createResp), createResp.GetReason())

	resp, err := s.Cluster.MilvusClient.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
		CollectionName: collName,
		FieldName:      dedupPKField,
		IndexName:      dedupPKIndexName,
		ExtraParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.KVIndexType},
			{Key: common.IndexUniqueKey, Value: "true"},
		},
	})
	s.Require().NoError(err)
	s.Require().ErrorIs(merr.Error(resp), merr.ErrOperationNotSupported, "got status: %v", resp)
}

// --- BackfillSuite Helpers ---

func makeSeqInt64(start int64, count int) []int64 {
	out := make([]int64, count)
	for i := range out {
		out[i] = start + int64(i)
	}
	return out
}

func (s *BackfillSuite) createPopulatedInt64Collection(ctx context.Context, collName string, shardsNum int32, extraPartitions []string) {
	schema := integration.ConstructSchema(collName, dedupDim, false,
		&schemapb.FieldSchema{
			FieldID:      100,
			Name:         dedupPKField,
			IsPrimaryKey: true,
			DataType:     schemapb.DataType_Int64,
		},
		&schemapb.FieldSchema{
			FieldID:  101,
			Name:     integration.FloatVecField,
			DataType: schemapb.DataType_FloatVector,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.DimKey, Value: strconv.Itoa(dedupDim)},
			},
		},
		&schemapb.FieldSchema{
			FieldID:  102,
			Name:     dedupTagField,
			DataType: schemapb.DataType_Int64,
		},
	)
	s.createAndLoadWithoutPKIndex(ctx, collName, schema, shardsNum, extraPartitions)
}

func (s *BackfillSuite) createPopulatedVarCharCollection(ctx context.Context, collName string, shardsNum int32) {
	schema := integration.ConstructSchema(collName, dedupDim, false,
		&schemapb.FieldSchema{
			FieldID:      100,
			Name:         backfillVarCharPKField,
			IsPrimaryKey: true,
			DataType:     schemapb.DataType_VarChar,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.MaxLengthKey, Value: "256"},
			},
		},
		&schemapb.FieldSchema{
			FieldID:  101,
			Name:     integration.FloatVecField,
			DataType: schemapb.DataType_FloatVector,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.DimKey, Value: strconv.Itoa(dedupDim)},
			},
		},
		&schemapb.FieldSchema{
			FieldID:  102,
			Name:     dedupTagField,
			DataType: schemapb.DataType_Int64,
		},
	)
	s.createAndLoadWithoutPKIndex(ctx, collName, schema, shardsNum, nil)
}

func (s *BackfillSuite) createAndLoadWithoutPKIndex(ctx context.Context, collName string, schema *schemapb.CollectionSchema, shardsNum int32, extraPartitions []string) {
	rawSchema, err := proto.Marshal(schema)
	s.Require().NoError(err)

	createResp, err := s.Cluster.MilvusClient.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		CollectionName: collName,
		Schema:         rawSchema,
		ShardsNum:      shardsNum,
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(createResp), createResp.GetReason())

	for _, partName := range extraPartitions {
		partResp, err := s.Cluster.MilvusClient.CreatePartition(ctx, &milvuspb.CreatePartitionRequest{
			CollectionName: collName,
			PartitionName:  partName,
		})
		s.Require().NoError(err)
		s.Require().True(merr.Ok(partResp), partResp.GetReason())
	}

	vecIdxResp, err := s.Cluster.MilvusClient.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
		CollectionName: collName,
		FieldName:      integration.FloatVecField,
		IndexName:      "_default",
		ExtraParams:    integration.ConstructIndexParam(dedupDim, integration.IndexFaissIvfFlat, metric.L2),
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(vecIdxResp), vecIdxResp.GetReason())
	s.WaitForIndexBuilt(ctx, collName, integration.FloatVecField)

	loadResp, err := s.Cluster.MilvusClient.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{
		CollectionName: collName,
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(loadResp), loadResp.GetReason())
	s.WaitForLoad(ctx, collName)
}

func (s *BackfillSuite) createPKIndex(ctx context.Context, collName, fieldName, indexName string) {
	resp, err := s.Cluster.MilvusClient.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
		CollectionName: collName,
		FieldName:      fieldName,
		IndexName:      indexName,
		ExtraParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.KVIndexType},
			{Key: common.IndexUniqueKey, Value: "true"},
		},
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(resp), resp.GetReason())
}

func (s *BackfillSuite) waitForPKIndexTerminal(ctx context.Context, collName, fieldName, indexName string) *milvuspb.IndexDescription {
	var desc *milvuspb.IndexDescription
	s.Require().Eventually(func() bool {
		resp, err := s.Cluster.MilvusClient.DescribeIndex(ctx, &milvuspb.DescribeIndexRequest{
			CollectionName: collName,
			FieldName:      fieldName,
			IndexName:      indexName,
		})
		if err != nil || !merr.Ok(resp.GetStatus()) {
			return false
		}
		for _, d := range resp.GetIndexDescriptions() {
			if d.GetIndexName() == indexName {
				if d.GetState() == commonpb.IndexState_Finished || d.GetState() == commonpb.IndexState_Failed {
					desc = d
					return true
				}
			}
		}
		return false
	}, 90*time.Second, 200*time.Millisecond, "PKIndex %s on %s did not reach terminal state", indexName, collName)
	return desc
}

func (s *BackfillSuite) insertInt64(ctx context.Context, collName, partName string, pks []int64, tag int64) {
	rowNum := len(pks)
	resp, err := s.Cluster.MilvusClient.Insert(ctx, &milvuspb.InsertRequest{
		CollectionName: collName,
		PartitionName:  partName,
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Int64,
				FieldName: dedupPKField,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{
							LongData: &schemapb.LongArray{Data: pks},
						},
					},
				},
			},
			integration.NewFloatVectorFieldData(integration.FloatVecField, rowNum, dedupDim),
			integration.NewInt64SameFieldData(dedupTagField, rowNum, tag),
		},
		HashKeys: integration.GenerateHashKeys(rowNum),
		NumRows:  uint32(rowNum),
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(resp.GetStatus()), resp.GetStatus().GetReason())
	s.Require().EqualValues(rowNum, resp.GetInsertCnt())
}

func (s *BackfillSuite) insertVarChar(ctx context.Context, collName, partName string, pks []string, tag int64) {
	rowNum := len(pks)
	resp, err := s.Cluster.MilvusClient.Insert(ctx, &milvuspb.InsertRequest{
		CollectionName: collName,
		PartitionName:  partName,
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_VarChar,
				FieldName: backfillVarCharPKField,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_StringData{
							StringData: &schemapb.StringArray{Data: pks},
						},
					},
				},
			},
			integration.NewFloatVectorFieldData(integration.FloatVecField, rowNum, dedupDim),
			integration.NewInt64SameFieldData(dedupTagField, rowNum, tag),
		},
		HashKeys: integration.GenerateHashKeys(rowNum),
		NumRows:  uint32(rowNum),
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(resp.GetStatus()), resp.GetStatus().GetReason())
	s.Require().EqualValues(rowNum, resp.GetInsertCnt())
}

func (s *BackfillSuite) deleteInt64(ctx context.Context, collName, partName string, pks []int64) {
	vals := make([]string, len(pks))
	for i, pk := range pks {
		vals[i] = strconv.FormatInt(pk, 10)
	}
	resp, err := s.Cluster.MilvusClient.Delete(ctx, &milvuspb.DeleteRequest{
		CollectionName: collName,
		PartitionName:  partName,
		Expr:           fmt.Sprintf("%s in [%s]", dedupPKField, strings.Join(vals, ", ")),
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(resp.GetStatus()), resp.GetStatus().GetReason())
}

func (s *BackfillSuite) flush(ctx context.Context, collName string) {
	resp, err := s.Cluster.MilvusClient.Flush(ctx, &milvuspb.FlushRequest{
		CollectionNames: []string{collName},
	})
	s.Require().NoError(err)
	segIDs, ok := resp.GetCollSegIDs()[collName]
	s.Require().True(ok)
	flushTs, ok := resp.GetCollFlushTs()[collName]
	s.Require().True(ok)
	s.WaitForFlush(ctx, segIDs.GetData(), flushTs, "", collName)
}

func (s *BackfillSuite) queryCount(ctx context.Context, collName string) int64 {
	resp, err := s.Cluster.MilvusClient.Query(ctx, &milvuspb.QueryRequest{
		CollectionName:   collName,
		OutputFields:     []string{"count(*)"},
		ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(resp.GetStatus()), resp.GetStatus().GetReason())
	for _, f := range resp.GetFieldsData() {
		if f.GetFieldName() == "count(*)" {
			return f.GetScalars().GetLongData().GetData()[0]
		}
	}
	s.Require().Fail("query response missing count(*)")
	return 0
}

func (s *BackfillSuite) queryInt64Tags(ctx context.Context, collName string, pks []int64) map[int64]int64 {
	vals := make([]string, len(pks))
	for i, pk := range pks {
		vals[i] = strconv.FormatInt(pk, 10)
	}
	resp, err := s.Cluster.MilvusClient.Query(ctx, &milvuspb.QueryRequest{
		CollectionName:   collName,
		Expr:             fmt.Sprintf("%s in [%s]", dedupPKField, strings.Join(vals, ", ")),
		OutputFields:     []string{dedupPKField, dedupTagField},
		ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(resp.GetStatus()), resp.GetStatus().GetReason())

	var keys, tags []int64
	for _, f := range resp.GetFieldsData() {
		switch f.GetFieldName() {
		case dedupPKField:
			keys = f.GetScalars().GetLongData().GetData()
		case dedupTagField:
			tags = f.GetScalars().GetLongData().GetData()
		}
	}
	s.Require().Len(tags, len(keys))
	out := make(map[int64]int64, len(keys))
	for i, k := range keys {
		out[k] = tags[i]
	}
	return out
}

func (s *BackfillSuite) waitForManifest(ctx context.Context, collName, indexName string) map[string]int64 {
	descResp, err := s.Cluster.MilvusClient.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{CollectionName: collName})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(descResp.GetStatus()), descResp.GetStatus().GetReason())
	vchannels := descResp.GetVirtualChannelNames()

	idxResp, err := s.Cluster.MilvusClient.DescribeIndex(ctx, &milvuspb.DescribeIndexRequest{
		CollectionName: collName,
		IndexName:      indexName,
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(idxResp.GetStatus()), idxResp.GetStatus().GetReason())
	s.Require().Len(idxResp.GetIndexDescriptions(), 1)
	indexID := idxResp.GetIndexDescriptions()[0].GetIndexID()

	var versions map[string]int64
	s.Require().Eventually(func() bool {
		got := make(map[string]int64, len(vchannels))
		for _, vc := range vchannels {
			key := path.Join(s.Cluster.RootPath(), "meta", manifest.PointerKey(descResp.GetCollectionID(), indexID, vc))
			resp, err := s.Cluster.EtcdCli.Get(ctx, key)
			if err != nil || len(resp.Kvs) == 0 {
				return false
			}
			var p pkindexpb.ManifestPointer
			if err := proto.Unmarshal(resp.Kvs[0].Value, &p); err != nil {
				return false
			}
			got[vc] = p.GetVersion()
		}
		versions = got
		return true
	}, 60*time.Second, 250*time.Millisecond, "manifest pointer not found on every vchannel")
	return versions
}
