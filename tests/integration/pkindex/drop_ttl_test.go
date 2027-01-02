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
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/tests/integration"
)

const dedupTTLField = "expire_at"

// TestDropPartitionCleanupAndRecovery verifies end-to-end DropPartition
// DropMarker semantics across flushed SSTs, active memtable, immediate
// re-insert, Upsert pruning, and StreamingNode restart recovery.
func (s *WriteDedupSuite) TestDropPartitionCleanupAndRecovery() {
	ctx, cancel := context.WithCancel(s.Cluster.GetContext())
	defer cancel()

	collectionName := "TestPKIndexDropPart" + funcutil.GenRandomStr()
	s.createAndLoadCollectionWithShards(ctx, collectionName, 2, []string{"p1", "p2"})

	// Resolve p1's partition ID before dropping so we can assert its persisted
	// DroppedPartition marker on the post-drop manifest.
	showPartResp, err := s.Cluster.MilvusClient.ShowPartitions(ctx, &milvuspb.ShowPartitionsRequest{
		CollectionName: collectionName,
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(showPartResp.GetStatus()), showPartResp.GetStatus().GetReason())
	var p1ID int64
	for i, name := range showPartResp.GetPartitionNames() {
		if name == "p1" {
			p1ID = showPartResp.GetPartitionIDs()[i]
			break
		}
	}
	s.Require().Positive(p1ID, "partition p1 must exist")

	// Insert [0..9] (tag=1) into p1 and [10..19] (tag=2) into p2, then flush so
	// p1 keys are committed in PKIndex SSTs.
	s.insertToPartition(ctx, collectionName, "p1", 0, 10, 1)
	s.insertToPartition(ctx, collectionName, "p2", 10, 10, 2)
	s.flush(ctx, collectionName)
	preDropVersions := s.waitForManifest(ctx, collectionName)

	// Insert additional unflushed keys [20..24] (tag=1) into p1 (live in memtable/WAL).
	s.insertToPartition(ctx, collectionName, "p1", 20, 5, 1)
	s.Equal(int64(25), s.queryCount(ctx, collectionName))

	// Duplicate insert of 0 before DropPartition must fail.
	dupResp, err := s.rawInsertPKs(ctx, collectionName, "p2", []int64{0}, 9)
	s.Require().NoError(err)
	s.ErrorIs(merr.Error(dupResp.GetStatus()), merr.ErrDuplicatePrimaryKey)

	// Release p1 and drop p1.
	relResp, err := s.Cluster.MilvusClient.ReleasePartitions(ctx, &milvuspb.ReleasePartitionsRequest{
		CollectionName: collectionName,
		PartitionNames: []string{"p1"},
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(relResp), relResp.GetReason())

	dropResp, err := s.Cluster.MilvusClient.DropPartition(ctx, &milvuspb.DropPartitionRequest{
		CollectionName: collectionName,
		PartitionName:  "p1",
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(dropResp), dropResp.GetReason())

	// Immediate re-insert of dropped keys from both SST (0, 1) and memtable (20)
	// into p2 must wait for the observe barrier and succeed without false duplicates.
	insResp, err := s.rawInsertPKs(ctx, collectionName, "p2", []int64{0, 1, 20}, 9)
	s.Require().NoError(err)
	s.Require().True(merr.Ok(insResp.GetStatus()), insResp.GetStatus().GetReason())

	// Upsert of dropped keys [2, 21] into p2 must emit zero WAL delete rows.
	delBefore := s.totalWALDeleteRows()
	s.upsertPKs(ctx, collectionName, "p2", []int64{2, 21}, 8)
	s.Equal(delBefore, s.totalWALDeleteRows(), "Upsert of dropped-partition PKs must emit zero WAL delete rows")

	// Surviving key 10 in p2 must still reject duplicate Insert.
	dupSurv, err := s.rawInsertPKs(ctx, collectionName, "p2", []int64{10}, 7)
	s.Require().NoError(err)
	s.ErrorIs(merr.Error(dupSurv.GetStatus()), merr.ErrDuplicatePrimaryKey)

	// Flush so DropPartition markers persist to a newer manifest version on
	// every vchannel, verify the persisted DroppedPartition marker, then
	// restart StreamingNode.
	s.flush(ctx, collectionName)
	postDropManifests := s.waitForManifestAfter(ctx, collectionName, preDropVersions)
	for vch, m := range postDropManifests {
		s.Greater(m.GetVersion(), preDropVersions[vch], "vchannel %s must advance manifest version after DropPartition flush", vch)
		foundMarker := false
		for _, dp := range m.GetDroppedPartitions() {
			if dp.GetPartitionId() == p1ID && dp.GetDropTimeTick() > 0 {
				foundMarker = true
				break
			}
		}
		s.True(foundMarker, "vchannel %s manifest must persist DroppedPartition marker for p1 (%d)", vch, p1ID)
	}

	for _, sn := range s.Cluster.GetAllStreamingNodes() {
		_ = sn.Stop()
	}
	s.Cluster.AddStreamingNode()
	s.waitUntilQueryable(ctx, collectionName)

	// After restart: dropped key 3 (from p1, never re-inserted) succeeds on Insert into p2.
	insAfterRestart, err := s.rawInsertPKs(ctx, collectionName, "p2", []int64{3}, 6)
	s.Require().NoError(err)
	s.Require().True(merr.Ok(insAfterRestart.GetStatus()), insAfterRestart.GetStatus().GetReason())

	// Re-inserted key 0 and surviving key 10 must still reject duplicate Insert.
	for _, livePK := range []int64{0, 10} {
		resp, err := s.rawInsertPKs(ctx, collectionName, "p2", []int64{livePK}, 5)
		s.Require().NoError(err)
		s.ErrorIs(merr.Error(resp.GetStatus()), merr.ErrDuplicatePrimaryKey)
	}

	// Expected live rows: [10..19] (10) + [0, 1, 20] (3) + [2, 21] (2) + [3] (1) = 16.
	s.Equal(int64(16), s.queryCount(ctx, collectionName))
	s.Equal(map[int64]int64{0: 9, 2: 8, 3: 6, 10: 2, 20: 9, 21: 8},
		s.queryTags(ctx, collectionName, []int64{0, 2, 3, 4, 10, 20, 21, 22}))
}

// TestCollectionTTLSecondsExpiry verifies collection.ttl.seconds=2 on a
// KV(unique=true) collection: duplicate Insert is rejected before expiry,
// Insert of expired keys succeeds on an idle channel with companion WAL delete
// rows, Upsert/Delete of expired keys preserve their WAL delete rows, and
// Insert of absent keys emits zero WAL delete rows.
func (s *WriteDedupSuite) TestCollectionTTLSecondsExpiry() {
	ctx, cancel := context.WithCancel(s.Cluster.GetContext())
	defer cancel()

	collectionName := "TestPKIndexCollTTL" + funcutil.GenRandomStr()
	s.createPlainCollection(ctx, collectionName, []*commonpb.KeyValuePair{
		{Key: common.CollectionTTLConfigKey, Value: "2"},
	})
	pkIdxResp, err := s.Cluster.MilvusClient.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
		CollectionName: collectionName,
		FieldName:      dedupPKField,
		IndexName:      dedupPKIndexName,
		ExtraParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.KVIndexType},
			{Key: common.IndexUniqueKey, Value: "true"},
		},
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(pkIdxResp), pkIdxResp.GetReason())
	s.WaitForIndexBuiltWithIndexName(ctx, collectionName, dedupPKField, dedupPKIndexName)

	vecIdxResp, err := s.Cluster.MilvusClient.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
		CollectionName: collectionName,
		FieldName:      integration.FloatVecField,
		IndexName:      "_default",
		ExtraParams:    integration.ConstructIndexParam(dedupDim, integration.IndexFaissIvfFlat, metric.L2),
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(vecIdxResp), vecIdxResp.GetReason())
	s.WaitForIndexBuilt(ctx, collectionName, integration.FloatVecField)

	loadResp, err := s.Cluster.MilvusClient.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{
		CollectionName: collectionName,
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(loadResp), loadResp.GetReason())
	s.WaitForLoad(ctx, collectionName)

	// Insert [0..4] (tag=1).
	s.insert(ctx, collectionName, 0, 5, 1)

	// Immediately before TTL expires, duplicate Insert of 0 must fail.
	dupResp, err := s.rawInsertPKs(ctx, collectionName, "", []int64{0}, 9)
	s.Require().NoError(err)
	s.ErrorIs(merr.Error(dupResp.GetStatus()), merr.ErrDuplicatePrimaryKey)

	// Wait on an IDLE channel until TTL expires and re-inserting [0, 1] succeeds.
	// Insert hitting expired keys upgrades to Upsert V2 with AllPartitions companion deletes (+2 delete rows).
	delBeforeInsert := s.totalWALDeleteRows()
	s.Require().Eventually(func() bool {
		resp, err := s.rawInsertPKs(ctx, collectionName, "", []int64{0, 1}, 2)
		return err == nil && merr.Ok(resp.GetStatus())
	}, 20*time.Second, 250*time.Millisecond, "expired keys must become re-insertable on an idle channel")
	// Query immediately after re-insert before /metrics scrapes and subsequent DML
	// so slow/-race workers cannot expire PKs [0, 1] inside the 2s TTL window.
	s.Equal(map[int64]int64{0: 2, 1: 2}, s.queryTags(ctx, collectionName, []int64{0, 1}))
	s.Equal(delBeforeInsert+2, s.totalWALDeleteRows(), "Insert of expired PKs [0, 1] must emit 2 companion WAL delete rows")

	// Upsert of expired keys [2, 3] is TTL-agnostic and preserves its 2 WAL delete rows.
	delBeforeUpsert := s.totalWALDeleteRows()
	s.upsertPKs(ctx, collectionName, "", []int64{2, 3}, 3)
	s.Equal(map[int64]int64{2: 3, 3: 3}, s.queryTags(ctx, collectionName, []int64{2, 3}))
	s.Equal(delBeforeUpsert+2, s.totalWALDeleteRows(), "Upsert of expired PKs [2, 3] must preserve 2 WAL delete rows")

	// Explicit Delete of expired key [4] is TTL-agnostic and emits 1 WAL delete row (not skipped).
	delBeforeDelete := s.totalWALDeleteRows()
	s.deleteFromPartition(ctx, collectionName, "", []int64{4})
	s.Equal(delBeforeDelete+1, s.totalWALDeleteRows(), "Delete of expired PK [4] must not be skipped")

	// Insert of absent key [99] emits zero WAL delete rows (zero-copy Insert V2).
	delBeforeAbsent := s.totalWALDeleteRows()
	absResp, err := s.rawInsertPKs(ctx, collectionName, "", []int64{99}, 99)
	s.Require().NoError(err)
	s.Require().True(merr.Ok(absResp.GetStatus()), absResp.GetStatus().GetReason())
	s.Equal(map[int64]int64{99: 99}, s.queryTags(ctx, collectionName, []int64{4, 99}))
	s.Equal(delBeforeAbsent, s.totalWALDeleteRows(), "Insert of absent PK [99] must emit zero WAL delete rows")
}

// TestTTLFieldExpiryAndPartialUpdate verifies per-row TIMESTAMPTZ ttl_field
// semantics end-to-end: future expiry, past/0/negative immediate expiry, NULL
// never-expiring, Upsert toggling NULL <-> finite, partial-update Upsert
// preserving ttl_field, and survival across StreamingNode restart.
func (s *WriteDedupSuite) TestTTLFieldExpiryAndPartialUpdate() {
	ctx, cancel := context.WithCancel(s.Cluster.GetContext())
	defer cancel()

	collectionName := "TestPKIndexTTLField" + funcutil.GenRandomStr()
	s.createTTLFieldCollection(ctx, collectionName, true)

	now := time.Now().UTC()
	future2s := now.Add(2 * time.Second).Format(time.RFC3339Nano)
	farFutureTime := now.Add(1 * time.Hour).Truncate(time.Microsecond)
	farFuture := farFutureTime.Format(time.RFC3339Nano)
	farFutureUs := farFutureTime.UnixMicro()
	past := now.Add(-30 * time.Second).Format(time.RFC3339Nano)
	epochZero := "1970-01-01T00:00:00Z"
	beforeEpoch := "1969-12-31T23:59:59Z"

	// Insert:
	//   pk=1: future2s (strictly for post-expiry re-insert check)
	//   pk=2: NULL (never expires)
	//   pk=3: past (already expired)
	//   pk=4: epoch 0 (already expired)
	//   pk=5: negative timestamp (already expired)
	//   pk=6: farFuture (+1h, for unexpired duplicate check and partial-update Upsert test)
	resp, err := s.rawInsertTTLField(ctx, collectionName,
		[]int64{1, 2, 3, 4, 5, 6},
		[]int64{1, 2, 3, 4, 5, 6},
		[]string{future2s, past, epochZero, beforeEpoch, farFuture},
		[]bool{true, false, true, true, true, true})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(resp.GetStatus()), resp.GetStatus().GetReason())

	// Already-expired PKs (3, 4, 5) can be re-inserted immediately.
	resp, err = s.rawInsertTTLField(ctx, collectionName,
		[]int64{3, 4, 5},
		[]int64{30, 40, 50},
		[]string{farFuture, farFuture, farFuture},
		[]bool{true, true, true})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(resp.GetStatus()), resp.GetStatus().GetReason())

	// Unexpired PKs (2=NULL, 6=+1h) reject duplicate Insert without short wall-clock sensitivity.
	for _, livePK := range []int64{2, 6} {
		dupResp, err := s.rawInsertTTLField(ctx, collectionName,
			[]int64{livePK}, []int64{99}, []string{farFuture}, []bool{true})
		s.Require().NoError(err)
		s.ErrorIs(merr.Error(dupResp.GetStatus()), merr.ErrDuplicatePrimaryKey, "pk=%d must be live", livePK)
	}

	// Partial-update Upsert on pk=6 omitting expire_at preserves its farFuture TTL and updates tag=60.
	partialResp, err := s.Cluster.MilvusClient.Upsert(ctx, &milvuspb.UpsertRequest{
		CollectionName: collectionName,
		PartialUpdate:  true,
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Int64,
				FieldName: dedupPKField,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{6}}}},
				},
			},
			integration.NewInt64SameFieldData(dedupTagField, 1, 60),
		},
		HashKeys: integration.GenerateHashKeys(1),
		NumRows:  1,
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(partialResp.GetStatus()), partialResp.GetStatus().GetReason())
	s.Equal(map[int64]int64{6: 60}, s.queryTags(ctx, collectionName, []int64{6}))
	gotExpireAt, validExpireAt := s.queryExpireAt(ctx, collectionName, 6)
	s.Require().True(validExpireAt, "partial-update Upsert must not clear pk=6 expire_at to NULL")
	s.Equal(farFutureUs, gotExpireAt, "partial-update Upsert must preserve pk=6 expire_at")

	// Wait on an IDLE channel until pk=1 expires and re-insert succeeds.
	s.Require().Eventually(func() bool {
		r, err := s.rawInsertTTLField(ctx, collectionName,
			[]int64{1}, []int64{10}, []string{farFuture}, []bool{true})
		return err == nil && merr.Ok(r.GetStatus())
	}, 20*time.Second, 250*time.Millisecond, "pk=1 must expire and allow re-insert")

	// pk=2 (NULL) must STILL reject duplicate Insert.
	dupNull, err := s.rawInsertTTLField(ctx, collectionName,
		[]int64{2}, []int64{99}, []string{farFuture}, []bool{true})
	s.Require().NoError(err)
	s.ErrorIs(merr.Error(dupNull.GetStatus()), merr.ErrDuplicatePrimaryKey)

	// Upsert pk=2 switching NULL -> past, then Insert pk=2 succeeds immediately.
	s.upsertTTLField(ctx, collectionName, []int64{2}, []int64{20}, []string{past}, []bool{true})
	reins2, err := s.rawInsertTTLField(ctx, collectionName,
		[]int64{2}, []int64{21}, []string{farFuture}, []bool{true})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(reins2.GetStatus()), reins2.GetStatus().GetReason())

	// Flush + StreamingNode restart: verify farFuture keys (1, 2, 6) stay live.
	s.flush(ctx, collectionName)
	s.waitForManifest(ctx, collectionName)
	for _, sn := range s.Cluster.GetAllStreamingNodes() {
		_ = sn.Stop()
	}
	s.Cluster.AddStreamingNode()
	s.waitUntilQueryable(ctx, collectionName)

	for _, livePK := range []int64{1, 2, 6} {
		dupAfter, err := s.rawInsertTTLField(ctx, collectionName,
			[]int64{livePK}, []int64{99}, []string{farFuture}, []bool{true})
		s.Require().NoError(err)
		s.ErrorIs(merr.Error(dupAfter.GetStatus()), merr.ErrDuplicatePrimaryKey)
	}
	s.Equal(map[int64]int64{1: 10, 2: 21, 3: 30, 4: 40, 5: 50, 6: 60},
		s.queryTags(ctx, collectionName, []int64{1, 2, 3, 4, 5, 6}))
	gotExpireAtAfter, validExpireAtAfter := s.queryExpireAt(ctx, collectionName, 6)
	s.Require().True(validExpireAtAfter, "pk=6 expire_at must remain non-NULL after restart")
	s.Equal(farFutureUs, gotExpireAtAfter, "pk=6 expire_at must remain preserved after restart")
}

// TestTTLFieldPurgedEntryEventuallyAndSessionReads is a regression test for
// ttl_field collections where expired rows remain physically present in a
// sealed segment on disk (expired ratio below segment auto-compaction
// threshold) after PKIndex compaction physically purges them past the 7-day
// grace window. Subsequent re-Insert, Upsert, and Delete emit zero WAL delete
// rows, yet Eventually and Session reads (powered by Proxy deriving
// EntityTtlPhysicalTime from BeginTs) must report exact counts with neither
// duplicate rows nor resurrected deletes.
func (s *WriteDedupSuite) TestTTLFieldPurgedEntryEventuallyAndSessionReads() {
	ctx, cancel := context.WithCancel(s.Cluster.GetContext())
	defer cancel()

	collectionName := "TestPKIndexTTLPurgeNonStrong" + funcutil.GenRandomStr()
	s.createTTLFieldCollection(ctx, collectionName, true)

	now := time.Now().UTC()
	// Backdate 8 days (> hardcoded 7-day defaultTTLPurgeGrace) so real PKIndex
	// compaction purges these entries deterministically without any test hook.
	expired8d := now.Add(-8 * 24 * time.Hour).Format(time.RFC3339Nano)
	farFuture := now.Add(1 * time.Hour).Format(time.RFC3339Nano)

	// 1. Seed 3 expired rows (pk=1, 2, 3) alongside 100 live rows (pk=1000..1099)
	//    so the sealed segment's expired ratio (~2.9%) stays well below segment
	//    TTL auto-compaction threshold and the expired rows remain on disk.
	const baseLiveRows = 100
	pks := make([]int64, 0, 3+baseLiveRows)
	tags := make([]int64, 0, 3+baseLiveRows)
	tsStrs := make([]string, 0, 3+baseLiveRows)
	valid := make([]bool, 0, 3+baseLiveRows)
	for _, pk := range []int64{1, 2, 3} {
		pks = append(pks, pk)
		tags = append(tags, pk)
		tsStrs = append(tsStrs, expired8d)
		valid = append(valid, true)
	}
	for i := 0; i < baseLiveRows; i++ {
		pk := int64(1000 + i)
		pks = append(pks, pk)
		tags = append(tags, pk)
		tsStrs = append(tsStrs, farFuture)
		valid = append(valid, true)
	}
	seedResp, err := s.rawInsertTTLField(ctx, collectionName, pks, tags, tsStrs, valid)
	s.Require().NoError(err)
	s.Require().True(merr.Ok(seedResp.GetStatus()), seedResp.GetStatus().GetReason())

	// Flush #1 creates L0 SST #1 and seals the segment containing pk=1, 2, 3.
	s.flush(ctx, collectionName)
	manifests := s.waitForManifestAfter(ctx, collectionName, map[string]int64{})

	// 2. Create 3 more L0 SSTs (total 4 == default PKIndexCompactionL0Trigger)
	//    by inserting one live sentinel row per flush.
	const sentinelRows = 3
	for i := 0; i < sentinelRows; i++ {
		prevVersions := make(map[string]int64, len(manifests))
		for vch, m := range manifests {
			prevVersions[vch] = m.GetVersion()
		}
		pk := int64(2000 + i)
		r, err := s.rawInsertTTLField(ctx, collectionName, []int64{pk}, []int64{pk}, []string{farFuture}, []bool{true})
		s.Require().NoError(err)
		s.Require().True(merr.Ok(r.GetStatus()), r.GetStatus().GetReason())
		s.flush(ctx, collectionName)
		manifests = s.waitForManifestAfter(ctx, collectionName, prevVersions)
	}

	// 3. Wait for DataCoord's PKIndex compaction inspector (10s interval) to
	//    compact the 4 L0 SSTs into 1 sorted run and physically purge pk=1, 2, 3.
	var compacted *pkindexpb.Manifest
	s.Require().Eventually(func() bool {
		pointers, err := s.manifestPointers(ctx, collectionName)
		if err != nil || len(pointers) != 1 {
			return false
		}
		for _, p := range pointers {
			raw, err := s.Cluster.ChunkManager.Read(ctx, p.GetBodyKey())
			if err != nil {
				return false
			}
			var m pkindexpb.Manifest
			if err := proto.Unmarshal(raw, &m); err != nil {
				return false
			}
			if len(m.GetSsts()) == 1 && m.GetSsts()[0].GetSortedRunId() > 0 {
				compacted = &m
				return true
			}
		}
		return false
	}, 45*time.Second, 250*time.Millisecond, "PKIndex L0 compaction must compact 4 SSTs and purge >7d expired entries")
	s.Require().Equal(int64(baseLiveRows+sentinelRows), compacted.GetSsts()[0].GetNumEntries(),
		"compacted PKIndex SST must physically purge the 3 expired (>7d) entries while retaining all 103 live rows")

	// 4. Restart StreamingNode so it recovers strictly from the TTL-purged
	//    compacted manifest (pk=1, 2, 3 physically absent from PKIndex, yet
	//    still present in the sealed segment on disk).
	for _, sn := range s.Cluster.GetAllStreamingNodes() {
		_ = sn.Stop()
	}
	s.Cluster.AddStreamingNode()
	s.waitUntilQueryable(ctx, collectionName)

	// 5. Re-Insert pk=1, Upsert pk=2, and Delete pk=3. Because all three were
	//    purged from PKIndex, each emits zero WAL delete rows.
	delBeforeInsert := s.totalWALDeleteRows()
	insResp, err := s.rawInsertTTLField(ctx, collectionName, []int64{1}, []int64{101}, []string{farFuture}, []bool{true})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(insResp.GetStatus()), insResp.GetStatus().GetReason())
	s.Equal(delBeforeInsert, s.totalWALDeleteRows(), "Insert of TTL-purged pk=1 must emit zero WAL delete rows")

	delBeforeUpsert := s.totalWALDeleteRows()
	upsertResp := s.upsertTTLField(ctx, collectionName, []int64{2}, []int64{202}, []string{farFuture}, []bool{true})
	s.Equal(delBeforeUpsert, s.totalWALDeleteRows(), "Upsert of TTL-purged pk=2 must prune delete effect to zero WAL delete rows")

	delBeforeDelete := s.totalWALDeleteRows()
	s.deleteFromPartition(ctx, collectionName, "", []int64{3})
	s.Equal(delBeforeDelete, s.totalWALDeleteRows(), "Delete of TTL-purged pk=3 must be filtered out with zero WAL delete rows")

	const expectedCount = int64(baseLiveRows + sentinelRows + 2) // 100 base + 3 sentinels + pk=1 + pk=2
	expectedTags := map[int64]int64{1: 101, 2: 202}
	sessionTs := upsertResp.GetTimestamp()

	// 6. Verify Strong, Session, and Eventually queries all report exact count
	//    (105) and tags ({1:101, 2:202}) — no duplicate rows for pk=1/pk=2 and
	//    no resurrected pk=3 from the sealed segment.
	s.Equal(expectedCount, s.queryCountWithConsistency(ctx, collectionName, commonpb.ConsistencyLevel_Strong, 0))
	s.Equal(expectedTags, s.queryTagsWithConsistency(ctx, collectionName, []int64{1, 2, 3}, commonpb.ConsistencyLevel_Strong, 0))

	s.Equal(expectedCount, s.queryCountWithConsistency(ctx, collectionName, commonpb.ConsistencyLevel_Session, sessionTs),
		"Session count(*) must not double-count purged+re-written keys or resurrect purged+deleted keys")
	s.Equal(expectedTags, s.queryTagsWithConsistency(ctx, collectionName, []int64{1, 2, 3}, commonpb.ConsistencyLevel_Session, sessionTs))

	s.Require().Eventually(func() bool {
		return s.queryCountWithConsistency(ctx, collectionName, commonpb.ConsistencyLevel_Eventually, 1) == expectedCount
	}, 20*time.Second, 200*time.Millisecond, "Eventually count(*) must converge to exact count 105 without duplicates or resurrected rows")
	s.Equal(expectedTags, s.queryTagsWithConsistency(ctx, collectionName, []int64{1, 2, 3}, commonpb.ConsistencyLevel_Eventually, 1))
}

func (s *WriteDedupSuite) queryCountWithConsistency(ctx context.Context, collectionName string, level commonpb.ConsistencyLevel, guaranteeTs uint64) int64 {
	queryResp, err := s.Cluster.MilvusClient.Query(ctx, &milvuspb.QueryRequest{
		CollectionName:     collectionName,
		OutputFields:       []string{"count(*)"},
		ConsistencyLevel:   level,
		GuaranteeTimestamp: guaranteeTs,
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

func (s *WriteDedupSuite) queryTagsWithConsistency(ctx context.Context, collectionName string, pks []int64, level commonpb.ConsistencyLevel, guaranteeTs uint64) map[int64]int64 {
	values := make([]string, 0, len(pks))
	for _, pk := range pks {
		values = append(values, strconv.FormatInt(pk, 10))
	}
	queryResp, err := s.Cluster.MilvusClient.Query(ctx, &milvuspb.QueryRequest{
		CollectionName:     collectionName,
		Expr:               fmt.Sprintf("%s in [%s]", dedupPKField, strings.Join(values, ", ")),
		OutputFields:       []string{dedupPKField, dedupTagField},
		ConsistencyLevel:   level,
		GuaranteeTimestamp: guaranteeTs,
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

func (s *WriteDedupSuite) queryExpireAt(ctx context.Context, collectionName string, pk int64) (int64, bool) {
	queryResp, err := s.Cluster.MilvusClient.Query(ctx, &milvuspb.QueryRequest{
		CollectionName:   collectionName,
		Expr:             fmt.Sprintf("%s == %d", dedupPKField, pk),
		OutputFields:     []string{dedupPKField, dedupTTLField},
		ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(queryResp.GetStatus()), queryResp.GetStatus().GetReason())

	for _, field := range queryResp.GetFieldsData() {
		if field.GetFieldName() != dedupTTLField {
			continue
		}
		valid := field.GetValidData()
		if len(valid) > 0 && !valid[0] {
			return 0, false
		}
		if strs := field.GetScalars().GetStringData().GetData(); len(strs) > 0 {
			s.Require().Len(strs, 1, "expected 1 expire_at string for pk=%d", pk)
			parsed, err := time.Parse(time.RFC3339Nano, strs[0])
			s.Require().NoError(err, "failed to parse expire_at=%q", strs[0])
			return parsed.UnixMicro(), true
		}
		data := field.GetScalars().GetTimestamptzData().GetData()
		s.Require().Len(data, 1, "expected 1 expire_at value for pk=%d", pk)
		return data[0], true
	}
	s.Require().Failf("missing expire_at field", "query response missing %s for pk=%d", dedupTTLField, pk)
	return 0, false
}

func (s *WriteDedupSuite) createTTLFieldCollection(ctx context.Context, collectionName string, load bool) {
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
		&schemapb.FieldSchema{
			FieldID:  103,
			Name:     dedupTTLField,
			DataType: schemapb.DataType_Timestamptz,
			Nullable: true,
		},
	)
	marshaledSchema, err := proto.Marshal(schema)
	s.Require().NoError(err)

	createResp, err := s.Cluster.MilvusClient.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		CollectionName: collectionName,
		Schema:         marshaledSchema,
		ShardsNum:      1,
		Properties: []*commonpb.KeyValuePair{
			{Key: common.CollectionTTLFieldKey, Value: dedupTTLField},
		},
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(createResp), createResp.GetReason())

	pkIdxResp, err := s.Cluster.MilvusClient.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
		CollectionName: collectionName,
		FieldName:      dedupPKField,
		IndexName:      dedupPKIndexName,
		ExtraParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.KVIndexType},
			{Key: common.IndexUniqueKey, Value: "true"},
		},
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(pkIdxResp), pkIdxResp.GetReason())
	s.WaitForIndexBuiltWithIndexName(ctx, collectionName, dedupPKField, dedupPKIndexName)

	if !load {
		return
	}
	vecIdxResp, err := s.Cluster.MilvusClient.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
		CollectionName: collectionName,
		FieldName:      integration.FloatVecField,
		IndexName:      "_default",
		ExtraParams:    integration.ConstructIndexParam(dedupDim, integration.IndexFaissIvfFlat, metric.L2),
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(vecIdxResp), vecIdxResp.GetReason())
	s.WaitForIndexBuilt(ctx, collectionName, integration.FloatVecField)

	loadResp, err := s.Cluster.MilvusClient.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{
		CollectionName: collectionName,
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(loadResp), loadResp.GetReason())
	s.WaitForLoad(ctx, collectionName)
}

func (s *WriteDedupSuite) rawInsertTTLField(ctx context.Context, collectionName string, pks, tags []int64, validStrings []string, validData []bool) (*milvuspb.MutationResult, error) {
	return s.Cluster.MilvusClient.Insert(ctx, &milvuspb.InsertRequest{
		CollectionName: collectionName,
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Int64,
				FieldName: dedupPKField,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: pks}}},
				},
			},
			integration.NewFloatVectorFieldData(integration.FloatVecField, len(pks), dedupDim),
			{
				Type:      schemapb.DataType_Int64,
				FieldName: dedupTagField,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: tags}}},
				},
			},
			{
				Type:      schemapb.DataType_Timestamptz,
				FieldName: dedupTTLField,
				ValidData: validData,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: validStrings}}},
				},
			},
		},
		HashKeys: integration.GenerateHashKeys(len(pks)),
		NumRows:  uint32(len(pks)),
	})
}

func (s *WriteDedupSuite) upsertTTLField(ctx context.Context, collectionName string, pks, tags []int64, validStrings []string, validData []bool) *milvuspb.MutationResult {
	resp, err := s.Cluster.MilvusClient.Upsert(ctx, &milvuspb.UpsertRequest{
		CollectionName: collectionName,
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Int64,
				FieldName: dedupPKField,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: pks}}},
				},
			},
			integration.NewFloatVectorFieldData(integration.FloatVecField, len(pks), dedupDim),
			{
				Type:      schemapb.DataType_Int64,
				FieldName: dedupTagField,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: tags}}},
				},
			},
			{
				Type:      schemapb.DataType_Timestamptz,
				FieldName: dedupTTLField,
				ValidData: validData,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: validStrings}}},
				},
			},
		},
		HashKeys: integration.GenerateHashKeys(len(pks)),
		NumRows:  uint32(len(pks)),
	})
	s.Require().NoError(err)
	s.Require().True(merr.Ok(resp.GetStatus()), resp.GetStatus().GetReason())
	return resp
}
