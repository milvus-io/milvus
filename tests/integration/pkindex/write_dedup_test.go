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
	"io"
	"net/http"
	"path"
	"strconv"
	"strings"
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
	"github.com/milvus-io/milvus/tests/integration/cluster"
)

// The suite writes the same primary keys twice and checks what a reader sees.
// It turns on streaming.pkindex.enabled, so the streaming node deduplicates
// them: the WAL recovery opens the index of the pchannel at the WAL open.
//
// The suite also checks that a flush hands the index over to object
// storage (the manifest pointer appears in the meta kv), and that the
// deduplication survives a restart of the streaming node.
const (
	dedupDim      = 8
	dedupTagField = "tag"
	dedupPKField  = integration.Int64Field

	dedupPKIndexName = "pk_index"
)

type WriteDedupSuite struct {
	integration.MiniClusterSuite
}

func (s *WriteDedupSuite) SetupSuite() {
	s.WithMilvusConfig("streaming.pkindex.enabled", "true")
	s.WithClusterOptions(cluster.WithMetricsPorts())
	s.MiniClusterSuite.SetupSuite()
}

func TestWriteDedup(t *testing.T) {
	suite.Run(t, new(WriteDedupSuite))
}

// TestUpsertOverwriteDoesNotInflateCount checks that upserting existing keys
// replaces the old rows without inflating row count, and survives flush.
func (s *WriteDedupSuite) TestUpsertOverwriteDoesNotInflateCount() {
	ctx, cancel := context.WithCancel(s.Cluster.GetContext())
	defer cancel()

	collectionName := "TestWriteDedup" + funcutil.GenRandomStr()
	s.createAndLoadCollection(ctx, collectionName)

	const firstRows = 100
	const secondRows = 50
	s.insert(ctx, collectionName, 0, firstRows, 1)
	s.upsert(ctx, collectionName, "", 0, secondRows, 2)

	s.Equal(int64(firstRows), s.queryCount(ctx, collectionName), "upserting existing keys must not add rows")
	s.Equal(map[int64]int64{0: 2, 1: 2, 2: 2}, s.queryTags(ctx, collectionName, []int64{0, 1, 2}), "the row written last is the one that survives")

	s.flush(ctx, collectionName)

	s.Equal(int64(firstRows), s.queryCount(ctx, collectionName), "a flush must not change the number of rows")
	s.Equal(map[int64]int64{0: 2, 1: 2, 2: 2}, s.queryTags(ctx, collectionName, []int64{0, 1, 2}), "a flush must not bring the old rows back")
}

// TestDeleteOfAbsentKeyIsHarmless checks that a delete of keys that were never
// written does not hide a later insert of the same keys.
func (s *WriteDedupSuite) TestDeleteOfAbsentKeyIsHarmless() {
	ctx, cancel := context.WithCancel(s.Cluster.GetContext())
	defer cancel()

	collectionName := "TestWriteDedupDelete" + funcutil.GenRandomStr()
	s.createAndLoadCollection(ctx, collectionName)

	deleteResp, err := s.Cluster.MilvusClient.Delete(ctx, &milvuspb.DeleteRequest{
		CollectionName: collectionName,
		Expr:           fmt.Sprintf("%s in [1000, 1001]", dedupPKField),
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(deleteResp.GetStatus()), deleteResp.GetStatus().GetReason())

	s.insert(ctx, collectionName, 1000, 1, 1)

	s.Equal(int64(1), s.queryCount(ctx, collectionName))
	s.Equal(map[int64]int64{1000: 1}, s.queryTags(ctx, collectionName, []int64{1000}), "the insert after the delete of the same key is visible")
}

// TestFlushCommitsManifest checks that a flush hands the index over to object
// storage: the manifest pointer of the index appears in the meta kv.
func (s *WriteDedupSuite) TestFlushCommitsManifest() {
	ctx, cancel := context.WithCancel(s.Cluster.GetContext())
	defer cancel()

	collectionName := "TestWriteDedupManifest" + funcutil.GenRandomStr()
	s.createAndLoadCollection(ctx, collectionName)
	s.insert(ctx, collectionName, 0, 100, 1)
	s.flush(ctx, collectionName)
	versions := s.waitForManifest(ctx, collectionName)
	for vchannel, version := range versions {
		s.Positive(version, "vchannel %s", vchannel)
	}
}

// TestDedupSurvivesStreamingNodeRestart checks that the deduplication
// survives a restart of the streaming node after a handover: the new node
// must know the keys that were handed over to object storage and the keys
// that were still in the WAL. The test does not tell apart a recovery that
// reads the manifest from one that replays the whole WAL; the log of the
// new node shows which one happened.
func (s *WriteDedupSuite) TestDedupSurvivesStreamingNodeRestart() {
	ctx, cancel := context.WithCancel(s.Cluster.GetContext())
	defer cancel()

	collectionName := "TestWriteDedupRestart" + funcutil.GenRandomStr()
	s.createAndLoadCollection(ctx, collectionName)

	const handedOver = 100
	const inWAL = 50
	s.insert(ctx, collectionName, 0, handedOver, 1)
	s.flush(ctx, collectionName)
	s.waitForManifest(ctx, collectionName)
	s.insert(ctx, collectionName, handedOver, inWAL, 1)

	for _, sn := range s.Cluster.GetAllStreamingNodes() {
		// Stop sends SIGTERM and escalates to SIGKILL after 10 s. Either way
		// the node is gone; a kill only makes the recovery start from an
		// older checkpoint.
		_ = sn.Stop()
	}
	s.Cluster.AddStreamingNode()

	// Insert of an existing key from the handed-over manifest part must fail with ErrDuplicatePrimaryKey.
	dupManifestResp, err := s.rawInsertPKs(ctx, collectionName, "", []int64{0}, 9)
	s.Require().NoError(err)
	s.ErrorIs(merr.Error(dupManifestResp.GetStatus()), merr.ErrDuplicatePrimaryKey)

	// Insert of an existing key from the WAL tail must independently fail with ErrDuplicatePrimaryKey.
	dupWALResp, err := s.rawInsertPKs(ctx, collectionName, "", []int64{handedOver}, 9)
	s.Require().NoError(err)
	s.ErrorIs(merr.Error(dupWALResp.GetStatus()), merr.ErrDuplicatePrimaryKey)

	// Upsert of the same keys overwrites them cleanly across both the handed over part and the WAL part.
	s.upsert(ctx, collectionName, "", 0, handedOver+inWAL, 2)
	s.waitUntilQueryable(ctx, collectionName)

	s.Equal(int64(handedOver+inWAL), s.queryCount(ctx, collectionName), "upserting after restart must not add a row")
	s.Equal(map[int64]int64{0: 2, handedOver - 1: 2, handedOver: 2, handedOver + inWAL - 1: 2},
		s.queryTags(ctx, collectionName, []int64{0, handedOver - 1, handedOver, handedOver + inWAL - 1}),
		"the row written after the restart is the one that survives")
}

// TestSinglePartitionDeleteMultiPartition exercises the single-partition Delete
// verification path end-to-end across multiple partitions and multiple shards:
// wrong-partition 0-match deletes (IgnoreOperation + post-append TSO), partial
// match filtering (WithFilteredDeleteBody), intra-batch duplicate PKs, and
// survival across a StreamingNode restart.
func (s *WriteDedupSuite) TestSinglePartitionDeleteMultiPartition() {
	ctx, cancel := context.WithCancel(s.Cluster.GetContext())
	defer cancel()

	collectionName := "TestWriteDedupSinglePartDelete" + funcutil.GenRandomStr()
	s.createAndLoadCollectionWithShards(ctx, collectionName, 2, []string{"p1", "p2"})

	// Insert [0..19] (tag=1) into p1 and [20..39] (tag=2) into p2 across 2 shards.
	s.insertToPartition(ctx, collectionName, "p1", 0, 20, 1)
	s.insertToPartition(ctx, collectionName, "p2", 20, 20, 2)
	s.Equal(int64(40), s.queryCount(ctx, collectionName))

	// 1. Wrong-partition 0-match delete (IgnoreOperation on every shard):
	//    keys live in p2, deleting from p1 must leave all 40 rows intact.
	s.deleteFromPartition(ctx, collectionName, "p1", []int64{20, 21, 22, 23})
	s.Equal(int64(40), s.queryCount(ctx, collectionName))
	s.Equal(map[int64]int64{20: 2, 21: 2, 22: 2, 23: 2}, s.queryTags(ctx, collectionName, []int64{20, 21, 22, 23}))

	// 2. Partial-match + intra-batch duplicate PKs (WithFilteredDeleteBody):
	//    p1 owns [1, 2] (with duplicate 1 in batch), p2 owns [20, 21], 999 is absent.
	//    Only [1, 2] must be deleted; [20, 21] in p2 must remain intact.
	s.deleteFromPartition(ctx, collectionName, "p1", []int64{1, 1, 2, 20, 21, 999})
	s.Equal(int64(38), s.queryCount(ctx, collectionName))
	s.Equal(map[int64]int64{0: 1, 3: 1, 20: 2, 21: 2}, s.queryTags(ctx, collectionName, []int64{0, 1, 2, 3, 20, 21}))

	// 3. Re-deleting already-deleted keys in p1 hits 0-match IgnoreOperation and
	//    must still return a post-append TSO covering the earlier delete.
	s.deleteFromPartition(ctx, collectionName, "p1", []int64{1, 2})
	s.Equal(int64(38), s.queryCount(ctx, collectionName))
	s.Empty(s.queryTags(ctx, collectionName, []int64{1, 2}))

	// 4. Flush, wait for manifests on both shards, restart StreamingNode, and
	//    verify single-partition delete verification survives recovery.
	s.flush(ctx, collectionName)
	s.waitForManifest(ctx, collectionName)

	for _, sn := range s.Cluster.GetAllStreamingNodes() {
		_ = sn.Stop()
	}
	s.Cluster.AddStreamingNode()
	s.waitUntilQueryable(ctx, collectionName)

	// Wrong-partition delete after restart: [25, 26] live in p2, not p1.
	s.deleteFromPartition(ctx, collectionName, "p1", []int64{25, 26})
	s.Equal(int64(38), s.queryCount(ctx, collectionName))
	s.Equal(map[int64]int64{25: 2, 26: 2}, s.queryTags(ctx, collectionName, []int64{25, 26}))

	// Partial-match delete after restart: delete [3, 25, 26] from p2 -> only [25, 26] deleted, [3] in p1 survives.
	s.deleteFromPartition(ctx, collectionName, "p2", []int64{3, 25, 25, 26})
	s.Equal(int64(36), s.queryCount(ctx, collectionName))
	s.Equal(map[int64]int64{3: 1}, s.queryTags(ctx, collectionName, []int64{3, 25, 26}))

	// Re-inserting a deleted key into another partition succeeds and is visible.
	s.insertToPartition(ctx, collectionName, "p2", 1, 1, 9)
	s.Equal(int64(37), s.queryCount(ctx, collectionName))
	s.Equal(map[int64]int64{1: 9}, s.queryTags(ctx, collectionName, []int64{1}))
}

// TestDuplicateInsertErrorAndUpsertPruning verifies:
//   - Insert rejects colliding PKs atomically with ErrDuplicatePrimaryKey (code 113, InputError, Retriable=false).
//   - Insert rejects intra-batch duplicate PKs with ErrDuplicatePrimaryKey.
//   - Upsert prunes unnecessary DeleteEffects for absent PKs (zero WAL delete rows) while
//     overwriting existing PKs cleanly (including cross-partition overwrites).
//   - TruncateCollection resets the index and allows immediate re-insert without false duplicates.
//   - Plain collections without KV(unique=true) keep existing insert behavior.
func (s *WriteDedupSuite) TestDuplicateInsertErrorAndUpsertPruning() {
	ctx, cancel := context.WithCancel(s.Cluster.GetContext())
	defer cancel()

	collectionName := "TestWriteDedupErrorMode" + funcutil.GenRandomStr()
	s.createAndLoadCollectionWithShards(ctx, collectionName, 1, []string{"p1", "p2"})

	// 1. Initial insert [0..9] (tag=1) into p1 succeeds.
	s.insertToPartition(ctx, collectionName, "p1", 0, 10, 1)
	s.Equal(int64(10), s.queryCount(ctx, collectionName))

	// 2. Insert rejects colliding batch [100, 8, 9] atomically with ErrDuplicatePrimaryKey
	//    (code 113, InputError, Retriable=false).
	resp, err := s.rawInsertPKs(ctx, collectionName, "p1", []int64{100, 8, 9}, 2)
	s.Require().NoError(err)
	st := resp.GetStatus()
	s.Require().False(merr.Ok(st))
	s.Equal(merr.Code(merr.ErrDuplicatePrimaryKey), st.GetCode())
	s.Equal("true", st.GetExtraInfo()[merr.InputErrorFlagKey])
	s.False(st.GetRetriable())
	s.ErrorIs(merr.Error(st), merr.ErrDuplicatePrimaryKey)

	// Atomicity: non-colliding sibling key 100 was NOT written and existing keys keep tag=1.
	s.Equal(int64(10), s.queryCount(ctx, collectionName))
	s.Equal(map[int64]int64{8: 1, 9: 1}, s.queryTags(ctx, collectionName, []int64{8, 9, 100}))

	// Sibling key 100 can now be inserted cleanly.
	resp, err = s.rawInsertPKs(ctx, collectionName, "p1", []int64{100}, 3)
	s.Require().NoError(err)
	s.Require().True(merr.Ok(resp.GetStatus()), resp.GetStatus().GetReason())
	s.Equal(int64(11), s.queryCount(ctx, collectionName))
	s.Equal(map[int64]int64{100: 3}, s.queryTags(ctx, collectionName, []int64{100}))

	// 3. Intra-batch duplicate PK on Insert returns ErrDuplicatePrimaryKey.
	resp, err = s.rawInsertPKs(ctx, collectionName, "p1", []int64{200, 200}, 4)
	s.Require().NoError(err)
	s.ErrorIs(merr.Error(resp.GetStatus()), merr.ErrDuplicatePrimaryKey)

	// 4. Upsert of all-absent PKs [300..309] emits ZERO WAL delete rows.
	delBefore := s.totalWALDeleteRows()
	s.upsert(ctx, collectionName, "p1", 300, 10, 30)
	s.Equal(delBefore, s.totalWALDeleteRows(), "absent PKs in Upsert must emit zero WAL delete rows")
	s.Equal(int64(21), s.queryCount(ctx, collectionName))
	s.Equal(map[int64]int64{300: 30, 309: 30}, s.queryTags(ctx, collectionName, []int64{300, 309}))

	// 5. Cross-partition Upsert into p2 with mixed existing PKs [8, 9] (from p1) + absent PKs [400, 401]
	//    emits ONLY 2 WAL delete rows (pruning absent 400, 401) and replaces [8, 9] cleanly across partitions.
	delBefore = s.totalWALDeleteRows()
	s.upsertPKs(ctx, collectionName, "p2", []int64{8, 9, 400, 401}, 77)
	s.Equal(delBefore+2, s.totalWALDeleteRows(), "mixed Upsert must emit delete rows only for existing PKs")
	s.Equal(int64(23), s.queryCount(ctx, collectionName))
	s.Equal(map[int64]int64{8: 77, 9: 77, 400: 77, 401: 77}, s.queryTags(ctx, collectionName, []int64{8, 9, 400, 401}))

	// 6. TruncateCollection followed immediately by re-inserting [0..9] succeeds without false duplicates.
	truncResp, err := s.Cluster.MilvusClient.TruncateCollection(ctx, &milvuspb.TruncateCollectionRequest{
		CollectionName: collectionName,
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(truncResp.GetStatus()), truncResp.GetStatus().GetReason())

	s.insertToPartition(ctx, collectionName, "p1", 0, 10, 99)
	s.Equal(int64(10), s.queryCount(ctx, collectionName))
	s.Equal(map[int64]int64{0: 99, 9: 99}, s.queryTags(ctx, collectionName, []int64{0, 9}))

	// 7. Plain collection without KV(unique=true) keeps existing insert behavior (allows duplicate PKs).
	plainCol := "TestWriteDedupNoKVIndex" + funcutil.GenRandomStr()
	s.createPlainCollection(ctx, plainCol, nil)
	resp, err = s.rawInsertPKs(ctx, plainCol, "", []int64{1}, 1)
	s.Require().NoError(err)
	s.Require().True(merr.Ok(resp.GetStatus()), resp.GetStatus().GetReason())
	resp, err = s.rawInsertPKs(ctx, plainCol, "", []int64{1}, 2)
	s.Require().NoError(err)
	s.Require().True(merr.Ok(resp.GetStatus()), resp.GetStatus().GetReason())
}

// TestAllPartitionsDeleteImmediateReinsert verifies back-to-back
// Insert -> default Delete (no partition_name, AllPartitionsID) -> immediate Insert
// without waiting for observe/flush, as well as pre-WAL filtering of absent keys.
func (s *WriteDedupSuite) TestAllPartitionsDeleteImmediateReinsert() {
	ctx, cancel := context.WithCancel(s.Cluster.GetContext())
	defer cancel()

	collectionName := "TestWriteDedupAllPartDelete" + funcutil.GenRandomStr()
	s.createAndLoadCollectionWithShards(ctx, collectionName, 1, []string{"p1", "p2"})

	// 1. Seed [1..5] in p1 (tag=1) and [6..10] in p2 (tag=2).
	s.insertToPartition(ctx, collectionName, "p1", 1, 5, 1)
	s.insertToPartition(ctx, collectionName, "p2", 6, 5, 2)
	s.Equal(int64(10), s.queryCount(ctx, collectionName))

	// 2. Back-to-back default Delete (AllPartitions) -> immediate Insert across both partitions
	//    without any wait or flush (exercises in-flight KindDelete shadowing prior writes).
	s.deleteFromPartition(ctx, collectionName, "", []int64{1, 2, 6})
	resp, err := s.rawInsertPKs(ctx, collectionName, "p2", []int64{1, 2, 6}, 10)
	s.Require().NoError(err)
	s.Require().True(merr.Ok(resp.GetStatus()), resp.GetStatus().GetReason())
	s.Equal(int64(10), s.queryCount(ctx, collectionName))
	s.Equal(map[int64]int64{1: 10, 2: 10, 6: 10}, s.queryTags(ctx, collectionName, []int64{1, 2, 6}))

	// 3. Repeated tight Insert -> default Delete -> immediate Insert cycles on the same PK.
	for round := int64(1); round <= 10; round++ {
		if round == 1 {
			resp, err = s.rawInsertPKs(ctx, collectionName, "p1", []int64{77}, round)
			s.Require().NoError(err)
			s.Require().True(merr.Ok(resp.GetStatus()), resp.GetStatus().GetReason())
		}
		s.deleteFromPartition(ctx, collectionName, "", []int64{77})
		resp, err = s.rawInsertPKs(ctx, collectionName, "p1", []int64{77}, round+100)
		s.Require().NoError(err)
		s.Require().True(merr.Ok(resp.GetStatus()), resp.GetStatus().GetReason())
	}
	s.Equal(map[int64]int64{77: 110}, s.queryTags(ctx, collectionName, []int64{77}))

	// 4. Flush so keys are persisted in the engine, then back-to-back default Delete -> immediate Insert.
	s.flush(ctx, collectionName)
	s.deleteFromPartition(ctx, collectionName, "", []int64{3, 8})
	resp, err = s.rawInsertPKs(ctx, collectionName, "p1", []int64{3, 8}, 20)
	s.Require().NoError(err)
	s.Require().True(merr.Ok(resp.GetStatus()), resp.GetStatus().GetReason())
	s.Equal(map[int64]int64{3: 20, 8: 20}, s.queryTags(ctx, collectionName, []int64{3, 8}))

	// 5. Pre-WAL filtering for AllPartitions Delete:
	//    - All-absent keys emit 0 WAL delete rows.
	//    - Mixed existing [4, 9] + absent [9001, 9002] emit only 2 WAL delete rows.
	delBefore := s.totalWALDeleteRows()
	s.deleteFromPartition(ctx, collectionName, "", []int64{9001, 9002})
	s.Equal(delBefore, s.totalWALDeleteRows(), "0-match AllPartitions delete must emit zero WAL delete rows")

	delBefore = s.totalWALDeleteRows()
	s.deleteFromPartition(ctx, collectionName, "", []int64{4, 9001, 9, 9002})
	s.Equal(delBefore+2, s.totalWALDeleteRows(), "partial-match AllPartitions delete must emit WAL delete rows only for existing PKs")
	s.Equal(int64(9), s.queryCount(ctx, collectionName))
}

// TestTTLDDLGuardrails verifies DDL rules for KV(unique=true) with TTL:
//   - CreateIndex(KV, unique=true) succeeds on collections with
//     collection.ttl.seconds > 0 or a TIMESTAMPTZ ttl_field.
//   - While a live KV(unique=true) index exists, changing, enabling, disabling,
//     or deleting effective TTL via AlterCollection, or dropping the active
//     ttl_field via AlterCollectionSchema(DropField), is rejected with
//     ErrParameterInvalid; no-op alters remain allowed.
//   - After DropIndex removes KV(unique=true), altering TTL and dropping the
//     ttl_field are allowed again.
func (s *WriteDedupSuite) TestTTLDDLGuardrails() {
	ctx, cancel := context.WithCancel(s.Cluster.GetContext())
	defer cancel()

	// 1. Collection with collection.ttl.seconds > 0 allows CreateIndex(KV, unique=true),
	//    then enforces TTL immutability until DropIndex.
	colTTL := "TestPKIndexTTLCol" + funcutil.GenRandomStr()
	s.createPlainCollection(ctx, colTTL, []*commonpb.KeyValuePair{
		{Key: common.CollectionTTLConfigKey, Value: "3600"},
	})
	idxResp, err := s.Cluster.MilvusClient.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
		CollectionName: colTTL,
		FieldName:      dedupPKField,
		IndexName:      dedupPKIndexName,
		ExtraParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.KVIndexType},
			{Key: common.IndexUniqueKey, Value: "true"},
		},
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(idxResp), idxResp.GetReason())
	s.WaitForIndexBuiltWithIndexName(ctx, colTTL, dedupPKField, dedupPKIndexName)

	// No-op alter keeping collection.ttl.seconds=3600 is allowed.
	alterResp, err := s.Cluster.MilvusClient.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		CollectionName: colTTL,
		Properties:     []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "3600"}},
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(alterResp), alterResp.GetReason())

	// Modifying TTL value is rejected.
	alterResp, err = s.Cluster.MilvusClient.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		CollectionName: colTTL,
		Properties:     []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "120"}},
	})
	s.Require().NoError(err)
	s.ErrorIs(merr.Error(alterResp), merr.ErrParameterInvalid)

	// Disabling TTL (setting 0) is rejected while KV(unique=true) is live.
	alterResp, err = s.Cluster.MilvusClient.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		CollectionName: colTTL,
		Properties:     []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "0"}},
	})
	s.Require().NoError(err)
	s.ErrorIs(merr.Error(alterResp), merr.ErrParameterInvalid)

	// Deleting collection.ttl.seconds is rejected while KV(unique=true) is live.
	alterResp, err = s.Cluster.MilvusClient.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		CollectionName: colTTL,
		DeleteKeys:     []string{common.CollectionTTLConfigKey},
	})
	s.Require().NoError(err)
	s.ErrorIs(merr.Error(alterResp), merr.ErrParameterInvalid)

	// After dropping KV(unique=true), changing and disabling TTL succeeds.
	dropResp, err := s.Cluster.MilvusClient.DropIndex(ctx, &milvuspb.DropIndexRequest{
		CollectionName: colTTL,
		FieldName:      dedupPKField,
		IndexName:      dedupPKIndexName,
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(dropResp), dropResp.GetReason())

	alterResp, err = s.Cluster.MilvusClient.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		CollectionName: colTTL,
		Properties:     []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "120"}},
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(alterResp), alterResp.GetReason())

	// 2. Non-TTL collection with KV(unique=true) rejects enabling TTL, allows no-op 0.
	colNoTTL := "TestPKIndexNoTTLCol" + funcutil.GenRandomStr()
	s.createPlainCollection(ctx, colNoTTL, nil)
	idxResp, err = s.Cluster.MilvusClient.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
		CollectionName: colNoTTL,
		FieldName:      dedupPKField,
		IndexName:      dedupPKIndexName,
		ExtraParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.KVIndexType},
			{Key: common.IndexUniqueKey, Value: "true"},
		},
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(idxResp), idxResp.GetReason())
	s.WaitForIndexBuiltWithIndexName(ctx, colNoTTL, dedupPKField, dedupPKIndexName)

	alterResp, err = s.Cluster.MilvusClient.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		CollectionName: colNoTTL,
		Properties:     []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "120"}},
	})
	s.Require().NoError(err)
	s.ErrorIs(merr.Error(alterResp), merr.ErrParameterInvalid)

	alterResp, err = s.Cluster.MilvusClient.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		CollectionName: colNoTTL,
		Properties:     []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "0"}},
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(alterResp), alterResp.GetReason())

	// 3. Collection with TIMESTAMPTZ ttl_field allows CreateIndex(KV, unique=true),
	//    rejects AlterCollection deleting/clearing ttl_field and rejects DropField on ttl_field.
	colTTLField := "TestPKIndexTTLFieldDDL" + funcutil.GenRandomStr()
	s.createTTLFieldCollection(ctx, colTTLField, false)

	alterResp, err = s.Cluster.MilvusClient.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		CollectionName: colTTLField,
		DeleteKeys:     []string{common.CollectionTTLFieldKey},
	})
	s.Require().NoError(err)
	s.ErrorIs(merr.Error(alterResp), merr.ErrParameterInvalid)

	dropFieldResp, err := s.Cluster.MilvusClient.AlterCollectionSchema(ctx, &milvuspb.AlterCollectionSchemaRequest{
		CollectionName: colTTLField,
		Action: &milvuspb.AlterCollectionSchemaRequest_Action{
			Op: &milvuspb.AlterCollectionSchemaRequest_Action_DropRequest{
				DropRequest: &milvuspb.AlterCollectionSchemaRequest_DropRequest{
					Identifier: &milvuspb.AlterCollectionSchemaRequest_DropRequest_FieldName{FieldName: "expire_at"},
				},
			},
		},
	})
	s.Require().NoError(err)
	s.ErrorIs(merr.Error(dropFieldResp.GetAlterStatus()), merr.ErrParameterInvalid)
}

func (s *WriteDedupSuite) createPlainCollection(ctx context.Context, collectionName string, props []*commonpb.KeyValuePair) {
	schema := integration.ConstructSchema(collectionName, dedupDim, false,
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
	marshaledSchema, err := proto.Marshal(schema)
	s.Require().NoError(err)
	createResp, err := s.Cluster.MilvusClient.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		CollectionName: collectionName,
		Schema:         marshaledSchema,
		ShardsNum:      1,
		Properties:     props,
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(createResp), createResp.GetReason())
}

// createAndLoadCollection creates a collection with one user provided int64
// primary key, one float vector and one int64 tag, on a single shard, creates
// the primary key index on the primary key while the collection is empty, and
// loads it.
func (s *WriteDedupSuite) createAndLoadCollection(ctx context.Context, collectionName string) {
	s.createAndLoadCollectionWithShards(ctx, collectionName, 1, nil)
}

func (s *WriteDedupSuite) createAndLoadCollectionWithShards(ctx context.Context, collectionName string, shardsNum int32, extraPartitions []string) {
	schema := integration.ConstructSchema(collectionName, dedupDim, false,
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
	marshaledSchema, err := proto.Marshal(schema)
	s.Require().NoError(err)

	createResp, err := s.Cluster.MilvusClient.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		CollectionName: collectionName,
		Schema:         marshaledSchema,
		ShardsNum:      shardsNum,
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(createResp), createResp.GetReason())

	for _, partName := range extraPartitions {
		partResp, err := s.Cluster.MilvusClient.CreatePartition(ctx, &milvuspb.CreatePartitionRequest{
			CollectionName: collectionName,
			PartitionName:  partName,
		})
		s.Require().NoError(err)
		s.Require().True(merr.Ok(partResp), partResp.GetReason())
	}

	pkIndexResp, err := s.Cluster.MilvusClient.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
		CollectionName: collectionName,
		FieldName:      dedupPKField,
		IndexName:      dedupPKIndexName,
		ExtraParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.KVIndexType},
			{Key: common.IndexUniqueKey, Value: "true"},
		},
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(pkIndexResp), pkIndexResp.GetReason())
	s.WaitForIndexBuiltWithIndexName(ctx, collectionName, dedupPKField, dedupPKIndexName)

	indexResp, err := s.Cluster.MilvusClient.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
		CollectionName: collectionName,
		FieldName:      integration.FloatVecField,
		IndexName:      "_default",
		ExtraParams:    integration.ConstructIndexParam(dedupDim, integration.IndexFaissIvfFlat, metric.L2),
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(indexResp), indexResp.GetReason())
	s.WaitForIndexBuilt(ctx, collectionName, integration.FloatVecField)

	loadResp, err := s.Cluster.MilvusClient.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{
		CollectionName: collectionName,
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(loadResp), loadResp.GetReason())
	s.WaitForLoad(ctx, collectionName)
}

// insert writes rowNum rows whose primary keys start at startPK, all tagged with tag.
func (s *WriteDedupSuite) insert(ctx context.Context, collectionName string, startPK int64, rowNum int, tag int64) {
	s.insertToPartition(ctx, collectionName, "", startPK, rowNum, tag)
}

func (s *WriteDedupSuite) insertToPartition(ctx context.Context, collectionName, partitionName string, startPK int64, rowNum int, tag int64) {
	insertResp, err := s.Cluster.MilvusClient.Insert(ctx, &milvuspb.InsertRequest{
		CollectionName: collectionName,
		PartitionName:  partitionName,
		FieldsData: []*schemapb.FieldData{
			integration.NewInt64FieldDataWithStart(dedupPKField, rowNum, startPK),
			integration.NewFloatVectorFieldData(integration.FloatVecField, rowNum, dedupDim),
			integration.NewInt64SameFieldData(dedupTagField, rowNum, tag),
		},
		HashKeys: integration.GenerateHashKeys(rowNum),
		NumRows:  uint32(rowNum),
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(insertResp.GetStatus()), insertResp.GetStatus().GetReason())
	s.Require().EqualValues(rowNum, insertResp.GetInsertCnt())
}

func (s *WriteDedupSuite) upsert(ctx context.Context, collectionName, partitionName string, startPK int64, rowNum int, tag int64) {
	upsertResp, err := s.Cluster.MilvusClient.Upsert(ctx, &milvuspb.UpsertRequest{
		CollectionName: collectionName,
		PartitionName:  partitionName,
		FieldsData: []*schemapb.FieldData{
			integration.NewInt64FieldDataWithStart(dedupPKField, rowNum, startPK),
			integration.NewFloatVectorFieldData(integration.FloatVecField, rowNum, dedupDim),
			integration.NewInt64SameFieldData(dedupTagField, rowNum, tag),
		},
		HashKeys: integration.GenerateHashKeys(rowNum),
		NumRows:  uint32(rowNum),
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(upsertResp.GetStatus()), upsertResp.GetStatus().GetReason())
}

func (s *WriteDedupSuite) upsertPKs(ctx context.Context, collectionName, partitionName string, pks []int64, tag int64) {
	upsertResp, err := s.Cluster.MilvusClient.Upsert(ctx, &milvuspb.UpsertRequest{
		CollectionName: collectionName,
		PartitionName:  partitionName,
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Int64,
				FieldName: dedupPKField,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: pks}}},
				},
			},
			integration.NewFloatVectorFieldData(integration.FloatVecField, len(pks), dedupDim),
			integration.NewInt64SameFieldData(dedupTagField, len(pks), tag),
		},
		HashKeys: integration.GenerateHashKeys(len(pks)),
		NumRows:  uint32(len(pks)),
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(upsertResp.GetStatus()), upsertResp.GetStatus().GetReason())
}

func (s *WriteDedupSuite) rawInsertPKs(ctx context.Context, collectionName, partitionName string, pks []int64, tag int64) (*milvuspb.MutationResult, error) {
	return s.Cluster.MilvusClient.Insert(ctx, &milvuspb.InsertRequest{
		CollectionName: collectionName,
		PartitionName:  partitionName,
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Int64,
				FieldName: dedupPKField,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: pks}}},
				},
			},
			integration.NewFloatVectorFieldData(integration.FloatVecField, len(pks), dedupDim),
			integration.NewInt64SameFieldData(dedupTagField, len(pks), tag),
		},
		HashKeys: integration.GenerateHashKeys(len(pks)),
		NumRows:  uint32(len(pks)),
	})
}

func (s *WriteDedupSuite) totalWALDeleteRows() float64 {
	nodes := s.Cluster.GetAllStreamingNodes()
	s.Require().NotEmpty(nodes)
	client := &http.Client{Timeout: 10 * time.Second}
	var total float64
	sawWAL := false
	for _, sn := range nodes {
		addr := sn.GetMetricsAddr()
		s.Require().NotEmpty(addr, "streamingnode has no metrics port")
		resp, err := client.Get("http://" + addr + "/metrics")
		s.Require().NoError(err)
		body, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()
		s.Require().NoError(readErr)
		s.Require().Equal(http.StatusOK, resp.StatusCode)
		for _, line := range strings.Split(string(body), "\n") {
			if strings.HasPrefix(line, "milvus_wal_insert_rows_total{") {
				sawWAL = true
			}
			if !strings.HasPrefix(line, "milvus_wal_delete_rows_total{") {
				continue
			}
			fields := strings.Fields(line)
			v, err := strconv.ParseFloat(fields[len(fields)-1], 64)
			s.Require().NoError(err)
			total += v
		}
	}
	s.Require().True(sawWAL, "streamingnode metrics endpoint exposed no milvus_wal_insert_rows_total series")
	return total
}

func (s *WriteDedupSuite) deleteFromPartition(ctx context.Context, collectionName, partitionName string, pks []int64) {
	values := make([]string, 0, len(pks))
	for _, pk := range pks {
		values = append(values, strconv.FormatInt(pk, 10))
	}
	deleteResp, err := s.Cluster.MilvusClient.Delete(ctx, &milvuspb.DeleteRequest{
		CollectionName: collectionName,
		PartitionName:  partitionName,
		Expr:           fmt.Sprintf("%s in [%s]", dedupPKField, strings.Join(values, ", ")),
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(deleteResp.GetStatus()), deleteResp.GetStatus().GetReason())
}

func (s *WriteDedupSuite) flush(ctx context.Context, collectionName string) {
	flushResp, err := s.Cluster.MilvusClient.Flush(ctx, &milvuspb.FlushRequest{
		CollectionNames: []string{collectionName},
	})
	s.Require().NoError(err)
	segmentIDs, has := flushResp.GetCollSegIDs()[collectionName]
	s.Require().True(has)
	flushTs, has := flushResp.GetCollFlushTs()[collectionName]
	s.Require().True(has)
	s.WaitForFlush(ctx, segmentIDs.GetData(), flushTs, "", collectionName)
}

// manifestPointers returns the ManifestPointer of the primary key index on
// every vchannel of the collection, keyed by vchannel.
func (s *WriteDedupSuite) manifestPointers(ctx context.Context, collectionName string) (map[string]*pkindexpb.ManifestPointer, error) {
	descResp, err := s.Cluster.MilvusClient.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{CollectionName: collectionName})
	if err != nil {
		return nil, err
	}
	if err := merr.Error(descResp.GetStatus()); err != nil {
		return nil, err
	}
	indexResp, err := s.Cluster.MilvusClient.DescribeIndex(ctx, &milvuspb.DescribeIndexRequest{
		CollectionName: collectionName,
		FieldName:      dedupPKField,
		IndexName:      dedupPKIndexName,
	})
	if err != nil {
		return nil, err
	}
	if err := merr.Error(indexResp.GetStatus()); err != nil {
		return nil, err
	}
	if len(indexResp.GetIndexDescriptions()) != 1 {
		return nil, fmt.Errorf("expected 1 description of index %s, got %d", dedupPKIndexName, len(indexResp.GetIndexDescriptions()))
	}
	indexID := indexResp.GetIndexDescriptions()[0].GetIndexID()

	pointers := make(map[string]*pkindexpb.ManifestPointer)
	for _, vchannel := range descResp.GetVirtualChannelNames() {
		key := path.Join(s.Cluster.RootPath(), "meta", manifest.PointerKey(descResp.GetCollectionID(), indexID, vchannel))
		resp, err := s.Cluster.EtcdCli.Get(ctx, key)
		if err != nil {
			return nil, err
		}
		if len(resp.Kvs) == 0 {
			continue
		}
		var p pkindexpb.ManifestPointer
		if err := proto.Unmarshal(resp.Kvs[0].Value, &p); err != nil {
			return nil, err
		}
		pointers[vchannel] = &p
	}
	return pointers, nil
}

// manifestVersions returns the manifest version of the primary key index on
// every vchannel of the collection, keyed by vchannel. A vchannel without a
// manifest is absent. It returns an error instead of failing the test, so a
// poll can retry it.
func (s *WriteDedupSuite) manifestVersions(ctx context.Context, collectionName string) (map[string]int64, error) {
	pointers, err := s.manifestPointers(ctx, collectionName)
	if err != nil {
		return nil, err
	}
	versions := make(map[string]int64, len(pointers))
	for vchannel, p := range pointers {
		versions[vchannel] = p.GetVersion()
	}
	return versions, nil
}

// waitForManifest waits until every vchannel of the collection has a manifest
// of the primary key index: the handover after a flush commits it
// asynchronously. It returns the manifest version of each vchannel.
func (s *WriteDedupSuite) waitForManifest(ctx context.Context, collectionName string) map[string]int64 {
	descResp, err := s.Cluster.MilvusClient.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{CollectionName: collectionName})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(descResp.GetStatus()), descResp.GetStatus().GetReason())
	vchannels := len(descResp.GetVirtualChannelNames())

	var versions map[string]int64
	s.Require().Eventually(func() bool {
		got, err := s.manifestVersions(ctx, collectionName)
		if err != nil || len(got) != vchannels {
			return false
		}
		versions = got
		return true
	}, 60*time.Second, 500*time.Millisecond, "the flush must commit a manifest of the primary key index on every vchannel")
	return versions
}

// waitForManifestAfter waits until every vchannel's manifest version is
// strictly greater than prevVersions[vchannel] and reads the committed
// Manifest bodies from object storage.
func (s *WriteDedupSuite) waitForManifestAfter(ctx context.Context, collectionName string, prevVersions map[string]int64) map[string]*pkindexpb.Manifest {
	descResp, err := s.Cluster.MilvusClient.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{CollectionName: collectionName})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(descResp.GetStatus()), descResp.GetStatus().GetReason())
	vchannels := descResp.GetVirtualChannelNames()

	var manifests map[string]*pkindexpb.Manifest
	s.Require().Eventually(func() bool {
		pointers, err := s.manifestPointers(ctx, collectionName)
		if err != nil || len(pointers) != len(vchannels) {
			return false
		}
		for _, vch := range vchannels {
			p, ok := pointers[vch]
			if !ok || p.GetVersion() <= prevVersions[vch] {
				return false
			}
		}
		loaded := make(map[string]*pkindexpb.Manifest, len(vchannels))
		for _, vch := range vchannels {
			raw, err := s.Cluster.ChunkManager.Read(ctx, pointers[vch].GetBodyKey())
			if err != nil {
				return false
			}
			var m pkindexpb.Manifest
			if err := proto.Unmarshal(raw, &m); err != nil {
				return false
			}
			loaded[vch] = &m
		}
		manifests = loaded
		return true
	}, 60*time.Second, 500*time.Millisecond, "the post-drop flush must commit a newer manifest version on every vchannel")
	return manifests
}

// waitUntilQueryable waits until a query of the collection succeeds again:
// after a streaming node restart the delegator of the channel moves, and the
// query path is not serviceable until the new one is ready.
func (s *WriteDedupSuite) waitUntilQueryable(ctx context.Context, collectionName string) {
	s.Require().Eventually(func() bool {
		queryResp, err := s.Cluster.MilvusClient.Query(ctx, &milvuspb.QueryRequest{
			CollectionName:   collectionName,
			OutputFields:     []string{"count(*)"},
			ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
		})
		return err == nil && merr.Ok(queryResp.GetStatus())
	}, 60*time.Second, 500*time.Millisecond, "the collection must become queryable after the streaming node restart")
}

// queryCount reads the number of rows of the collection with strong consistency.
func (s *WriteDedupSuite) queryCount(ctx context.Context, collectionName string) int64 {
	queryResp, err := s.Cluster.MilvusClient.Query(ctx, &milvuspb.QueryRequest{
		CollectionName:   collectionName,
		OutputFields:     []string{"count(*)"},
		ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(queryResp.GetStatus()), queryResp.GetStatus().GetReason())
	for _, field := range queryResp.GetFieldsData() {
		if field.GetFieldName() == "count(*)" {
			return field.GetScalars().GetLongData().GetData()[0]
		}
	}
	s.Require().Fail("the query response carries no count(*) field")
	return 0
}

// queryTags reads the tag of every primary key of pks that exists.
func (s *WriteDedupSuite) queryTags(ctx context.Context, collectionName string, pks []int64) map[int64]int64 {
	values := make([]string, 0, len(pks))
	for _, pk := range pks {
		values = append(values, strconv.FormatInt(pk, 10))
	}
	queryResp, err := s.Cluster.MilvusClient.Query(ctx, &milvuspb.QueryRequest{
		CollectionName:   collectionName,
		Expr:             fmt.Sprintf("%s in [%s]", dedupPKField, strings.Join(values, ", ")),
		OutputFields:     []string{dedupPKField, dedupTagField},
		ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(queryResp.GetStatus()), queryResp.GetStatus().GetReason())

	var keys, tags []int64
	for _, field := range queryResp.GetFieldsData() {
		switch field.GetFieldName() {
		case dedupPKField:
			keys = field.GetScalars().GetLongData().GetData()
		case dedupTagField:
			tags = field.GetScalars().GetLongData().GetData()
		}
	}
	s.Require().Len(tags, len(keys))
	tagOf := make(map[int64]int64, len(keys))
	for i, key := range keys {
		tagOf[key] = tags[i]
	}
	return tagOf
}
