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
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/pkindex/codec"
	"github.com/milvus-io/milvus/internal/pkindex/dedup"
	"github.com/milvus-io/milvus/internal/pkindex/engine"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func TestResolveTTLConfig(t *testing.T) {
	t.Run("none", func(t *testing.T) {
		cfg, err := resolveTTLConfig(&schemapb.CollectionSchema{Name: "c"})
		require.NoError(t, err)
		assert.Equal(t, dedup.TTLModeNone, cfg.Mode)
	})

	t.Run("collection.ttl.seconds", func(t *testing.T) {
		cfg, err := resolveTTLConfig(&schemapb.CollectionSchema{
			Name: "c",
			Properties: []*commonpb.KeyValuePair{
				{Key: common.CollectionTTLConfigKey, Value: "120"},
			},
		})
		require.NoError(t, err)
		assert.Equal(t, dedup.TTLModeCollectionSeconds, cfg.Mode)
		assert.Equal(t, int64(120), cfg.TTLSeconds)
	})

	t.Run("ttl_field nullable with int64 default and string default", func(t *testing.T) {
		cfg, err := resolveTTLConfig(&schemapb.CollectionSchema{
			Name: "c",
			Properties: []*commonpb.KeyValuePair{
				{Key: common.CollectionTTLFieldKey, Value: "exp"},
			},
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:  105,
					Name:     "exp",
					DataType: schemapb.DataType_Timestamptz,
					Nullable: true,
					DefaultValue: &schemapb.ValueField{
						Data: &schemapb.ValueField_TimestamptzData{TimestamptzData: 123456},
					},
				},
			},
		})
		require.NoError(t, err)
		assert.Equal(t, dedup.TTLModeField, cfg.Mode)
		assert.Equal(t, int64(105), cfg.FieldSpec.FieldID)
		assert.True(t, cfg.FieldSpec.Nullable)
		assert.True(t, cfg.FieldSpec.HasDefault)
		assert.Equal(t, int64(123456), cfg.FieldSpec.DefaultUs)

		cfgStr, err := resolveTTLConfig(&schemapb.CollectionSchema{
			Name: "c",
			Properties: []*commonpb.KeyValuePair{
				{Key: common.CollectionTTLFieldKey, Value: "exp"},
			},
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:  106,
					Name:     "exp",
					DataType: schemapb.DataType_Timestamptz,
					DefaultValue: &schemapb.ValueField{
						Data: &schemapb.ValueField_StringData{StringData: "1970-01-01T00:00:01Z"},
					},
				},
			},
		})
		require.NoError(t, err)
		assert.Equal(t, int64(1_000_000), cfgStr.FieldSpec.DefaultUs)
	})

	t.Run("invalid combinations rejected", func(t *testing.T) {
		_, err := resolveTTLConfig(&schemapb.CollectionSchema{
			Name: "c",
			Properties: []*commonpb.KeyValuePair{
				{Key: common.CollectionTTLConfigKey, Value: "60"},
				{Key: common.CollectionTTLFieldKey, Value: "exp"},
			},
		})
		assert.Error(t, err)

		_, err = resolveTTLConfig(&schemapb.CollectionSchema{
			Name: "c",
			Properties: []*commonpb.KeyValuePair{
				{Key: common.CollectionTTLFieldKey, Value: "missing"},
			},
		})
		assert.Error(t, err)

		_, err = resolveTTLConfig(&schemapb.CollectionSchema{
			Name: "c",
			Properties: []*commonpb.KeyValuePair{
				{Key: common.CollectionTTLFieldKey, Value: "wrong_type"},
			},
			Fields: []*schemapb.FieldSchema{
				{FieldID: 105, Name: "wrong_type", DataType: schemapb.DataType_Int64},
			},
		})
		assert.Error(t, err)
	})
}

func TestDropPartitionIdleFlushAndDualWatermarkRetirement(t *testing.T) {
	ctx := context.Background()

	t.Run("idle DropPartition flushes with 0 SSTs and persists DroppedPartitions", func(t *testing.T) {
		env := newTestEnv(t, syncScheduler{})
		ch := env.channel(0)
		idx := env.add(ch, "v0")

		// Seed pk=1 in P10 and pk=2 in P20, handover to v1 (checkpoint=10).
		require.NoError(t, ch.Apply(ctx, "v0", Write{
			Puts: []Put{
				{PK: dedup.Int64PK(1), PartitionID: 10},
				{PK: dedup.Int64PK(2), PartitionID: 20},
			},
			TimeTick: 10,
		}))
		ch.ObserveTimeTick(10, WALTailSnapshot{})
		ch.step(farFuture)
		require.EqualValues(t, 1, idx.sstStore.version())

		// DropPartition(P10) at tt=20 with zero new row writes -> marks dirty, pins LastAcked,
		// masks pk=1 in Decider immediately, and flushes to v2 with 0 new SSTs.
		require.NoError(t, ch.DropPartition(ctx, "v0", 10, 20))
		assert.True(t, idx.dirty())
		assert.EqualValues(t, 10, ch.LastAcked(), "uncommitted drop must pin LastAcked at previous committed checkpoint")

		present1, err := dedup.PresentForTest(ctx, idx.Decider(), dedup.Int64PK(1))
		require.NoError(t, err)
		assert.False(t, present1, "pk=1 in dropped P10 must be invisible immediately")
		present2, err := dedup.PresentForTest(ctx, idx.Decider(), dedup.Int64PK(2))
		require.NoError(t, err)
		assert.True(t, present2)

		ch.ObserveTimeTick(20, WALTailSnapshot{})
		ch.step(farFuture)

		m2 := env.client.manifest("v0")
		require.NotNil(t, m2)
		assert.EqualValues(t, 2, m2.Version)
		assert.EqualValues(t, 20, m2.CheckpointTimeTick)
		assert.Equal(t, []DroppedPartition{{PartitionID: 10, DropTimeTick: 20}}, m2.DroppedPartitions)
		assert.EqualValues(t, 20, ch.LastAcked())

		// Duplicate/replay DropPartition <= LastCommittedTimeTick is ignored.
		dirtied, err := idx.ObserveDropPartition(ctx, 99, 20)
		require.NoError(t, err)
		assert.False(t, dirtied)
	})

	t.Run("dual-watermark: refresh never advances retiredTT; idle retireCovered advances retiredTT", func(t *testing.T) {
		env := newTestEnv(t, syncScheduler{})
		ch := env.channel(0)
		idx := env.add(ch, "v0")

		// v1: SST with pk=1 (P10) at tt=10.
		require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1), TimeTick: 10}))
		ch.ObserveTimeTick(10, WALTailSnapshot{})
		ch.step(farFuture)
		require.EqualValues(t, 1, idx.sstStore.version())

		// Observe DropPartition(P10) at tt=20 (localDropped={10:20}, retiredTT=10).
		require.NoError(t, ch.DropPartition(ctx, "v0", 10, 20))

		// Simulate periodic manifest refresh installing compacted v3 (Checkpoint=20, Dropped=nil, empty SSTs)
		// with retireCoveredTT=0: because dropTT(20) > retiredTT(10), P10 MUST remain in localDropped!
		v1 := env.client.manifest("v0")
		v3 := ManifestView{
			Version:            3,
			SSTBasePath:        v1.SSTBasePath,
			CheckpointTimeTick: 20,
			CodecVersion:       codec.CurrentVersion,
			SSTs:               nil,
			DroppedPartitions:  nil,
		}
		require.NoError(t, idx.sstStore.installIfNewer(ctx, idx.eng, v3, nil, installGuard{
			checkEpoch: true,
			epoch:      idx.resetEpoch(),
		}))
		idx.sstStore.mu.Lock()
		assert.Contains(t, idx.sstStore.localDropped, int64(10), "refresh with retireCoveredTT=0 must not prematurely retire localDropped")
		assert.EqualValues(t, 10, idx.sstStore.retiredTT)
		idx.sstStore.mu.Unlock()

		// Now idle DropPartition handover calls installIfNewer(v2) with gens=nil and retireCoveredTT=20:
		// takes retireCovered (v2 <= v3), must NOT short-circuit, advances retiredTT to 20 and retires P10!
		v2 := ManifestView{
			Version:            2,
			SSTBasePath:        v1.SSTBasePath,
			CheckpointTimeTick: 20,
			CodecVersion:       codec.CurrentVersion,
			SSTs:               v1.SSTs,
			DroppedPartitions:  []DroppedPartition{{PartitionID: 10, DropTimeTick: 20}},
		}
		require.NoError(t, idx.sstStore.installIfNewer(ctx, idx.eng, v2, nil, installGuard{
			checkEpoch:      true,
			epoch:           idx.resetEpoch(),
			retireCoveredTT: 20,
		}))
		idx.sstStore.mu.Lock()
		assert.Empty(t, idx.sstStore.localDropped, "idle retireCovered must advance retiredTT and retire P10")
		assert.EqualValues(t, 20, idx.sstStore.retiredTT)
		idx.sstStore.mu.Unlock()
	})

	t.Run("retireCoveredLocked with gens>0 does not advance retiredTT if DropFrozen fails", func(t *testing.T) {
		env := newTestEnv(t, syncScheduler{})
		ch := env.channel(0)
		idx := env.add(ch, "v0")

		require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1), TimeTick: 10}))
		ch.ObserveTimeTick(10, WALTailSnapshot{})
		ch.step(farFuture)

		require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 2), TimeTick: 20}))
		require.NoError(t, ch.DropPartition(ctx, "v0", 10, 20))
		_, err := idx.eng.RotateGeneration(ctx)
		require.NoError(t, err)
		gens := idx.eng.FrozenGenerations()
		require.NotEmpty(t, gens)

		v1 := env.client.manifest("v0")
		v3 := ManifestView{
			Version:            3,
			SSTBasePath:        v1.SSTBasePath,
			CheckpointTimeTick: 20,
			CodecVersion:       codec.CurrentVersion,
		}
		require.NoError(t, idx.sstStore.installIfNewer(ctx, idx.eng, v3, nil, installGuard{}))

		patch := mockey.Mock((*engine.Engine).DropFrozen).Return(errors.New("drop frozen io error")).Build()
		err = idx.sstStore.installIfNewer(ctx, idx.eng, v1, nil, installGuard{retireCoveredTT: 20}, gens...)
		patch.UnPatch()
		require.NoError(t, err)

		idx.sstStore.mu.Lock()
		assert.Contains(t, idx.sstStore.localDropped, int64(10), "failed DropFrozen must NOT advance retiredTT")
		assert.EqualValues(t, 10, idx.sstStore.retiredTT)
		idx.sstStore.mu.Unlock()

		// Retry with working DropFrozen succeeds and retires P10.
		require.NoError(t, idx.sstStore.installIfNewer(ctx, idx.eng, v1, nil, installGuard{retireCoveredTT: 20}, gens...))
		idx.sstStore.mu.Lock()
		assert.Empty(t, idx.sstStore.localDropped)
		assert.EqualValues(t, 20, idx.sstStore.retiredTT)
		idx.sstStore.mu.Unlock()
	})

	t.Run("Reset clears dropDirtyTT and dropped partitions", func(t *testing.T) {
		env := newTestEnv(t, syncScheduler{})
		ch := env.channel(0)
		idx := env.add(ch, "v0")

		require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1), TimeTick: 10}))
		require.NoError(t, ch.DropPartition(ctx, "v0", 10, 20))
		require.EqualValues(t, 20, idx.dropDirtyTT.Load())

		require.NoError(t, ch.ResetIndex(ctx, "v0", 30))
		assert.Zero(t, idx.dropDirtyTT.Load())
		idx.sstStore.mu.Lock()
		assert.Empty(t, idx.sstStore.localDropped)
		assert.Empty(t, idx.sstStore.installedDropped)
		assert.EqualValues(t, 30, idx.sstStore.retiredTT)
		idx.sstStore.mu.Unlock()
	})
}

func TestColdRecoverySeedsDroppedAndClock(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, syncScheduler{})
	ch := env.channel(0)

	// Open an index with TTLModeCollectionSeconds = 5s while ch.ObservedTimeTick() == 0.
	idx, _, err := ch.OpenIndex(ctx, IndexSpec{
		VChannel:       "v0",
		CollectionID:   1,
		IndexID:        2,
		PKDataType:     schemapb.DataType_Int64,
		EnableTimeTick: 1,
		TTLConfig: TTLConfig{
			Mode:       dedup.TTLModeCollectionSeconds,
			TTLSeconds: 5,
		},
	})
	require.NoError(t, err)

	cpTT := tsoutil.ComposeTS(20_000, 0) // 20s
	idx.setCommitted(ManifestView{
		Version:            1,
		SSTBasePath:        idx.sstStore.sstBasePath,
		CheckpointTimeTick: cpTT,
		CodecVersion:       codec.CurrentVersion,
		DroppedPartitions:  []DroppedPartition{{PartitionID: 10, DropTimeTick: tsoutil.ComposeTS(15_000, 0)}},
	})
	idx.MarkReady(ctx)

	// Write an expired entry (expires at 15s < 20s) and a live entry (expires at 25s > 20s) directly
	// into engine; because setCommitted seeded Decider's clock at cpTT (20s), pk=1 is immediately expired
	// even before any TimeTick arrives!
	require.NoError(t, idx.eng.Write(ctx, []engine.Mutation{
		{Key: dedup.Int64PK(1).Encode(), Value: codec.EncodePKEntry(codec.PKEntry{PartitionID: 20, HasExpireAt: true, ExpireAtUs: 15_000_000})},
		{Key: dedup.Int64PK(2).Encode(), Value: codec.EncodePKEntry(codec.PKEntry{PartitionID: 20, HasExpireAt: true, ExpireAtUs: 25_000_000})},
		{Key: dedup.Int64PK(3).Encode(), Value: codec.EncodePKEntry(codec.PKEntry{PartitionID: 10, HasExpireAt: true, ExpireAtUs: 25_000_000})},
	}))

	p1, err := dedup.PresentForTest(ctx, idx.Decider(), dedup.Int64PK(1))
	require.NoError(t, err)
	assert.False(t, p1, "expired key must be invisible immediately after setCommitted seeds clock")

	p2, err := dedup.PresentForTest(ctx, idx.Decider(), dedup.Int64PK(2))
	require.NoError(t, err)
	assert.True(t, p2)

	p3, err := dedup.PresentForTest(ctx, idx.Decider(), dedup.Int64PK(3))
	require.NoError(t, err)
	assert.False(t, p3, "manifest DroppedPartitions must mask P10 immediately after setCommitted")
}

func TestObserveWritesTTLAndDropPartitionDeterministically(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, syncScheduler{})
	const vch = "ch_ttl_v0"

	schema := &schemapb.CollectionSchema{
		Name: "ttl_field_coll",
		Properties: []*commonpb.KeyValuePair{
			{Key: common.CollectionTTLFieldKey, Value: "exp"},
		},
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "exp", DataType: schemapb.DataType_Timestamptz, Nullable: true},
		},
	}

	rec, err := Recover(ctx, env.mgr, RecoveryParam{
		PChannelConfig: PChannelConfig{PChannel: types.PChannelInfo{Name: "ch_ttl", Term: testTerm}},
		Metas: map[string]*streamingpb.VChannelMeta{
			vch: {
				Vchannel: vch,
				State:    streamingpb.VChannelState_VCHANNEL_STATE_NORMAL,
				CollectionInfo: &streamingpb.CollectionInfoOfVChannel{
					CollectionId: 1,
					Schemas:      []*streamingpb.CollectionSchemaOfVChannel{{Schema: schema}},
					PkIndex:      &streamingpb.PKIndexOfVChannel{IndexId: 2, FieldId: 100, CheckpointTimeTick: 1},
				},
			},
		},
	})
	require.NoError(t, err)
	defer rec.Close(ctx)
	require.NoError(t, rec.Run(ctx))

	// Build an Insert V2 with 3 rows: expired (-1000 us), NULL (0x01), future (999_000_000 us).
	ins := message.NewInsertMessageBuilderV2().
		WithVChannel(vch).
		WithHeader(&message.InsertMessageHeaderV2{
			CollectionId: 1,
			Partitions: []*message.PartitionSegmentAssignment{
				{PartitionId: 10, Rows: 3, SegmentAssignment: &message.SegmentAssignment{SegmentId: 100}},
			},
		}).
		WithBody(&message.InsertMessageBody{
			Rows: &message.InsertRows{
				PrimaryKeys:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}}}},
				RowIdsEncoding: &message.InsertRows_RowIds{RowIds: &schemapb.LongArray{Data: []int64{1, 2, 3}}},
				Columns: []*schemapb.FieldData{
					{
						FieldId:   101,
						Type:      schemapb.DataType_Timestamptz,
						ValidData: []bool{true, false, true},
						Field: &schemapb.FieldData_Scalars{
							Scalars: &schemapb.ScalarField{
								Data: &schemapb.ScalarField_TimestamptzData{
									TimestamptzData: &schemapb.TimestamptzArray{Data: []int64{-1000, 0, 999_000_000}},
								},
							},
						},
					},
				},
			},
		}).
		MustBuildMutable().
		WithTimeTick(tsoutil.ComposeTS(5000, 0)).
		WithLastConfirmed(walimplstest.NewTestMessageID(1)).
		IntoImmutableMessage(walimplstest.NewTestMessageID(2))

	rec.ObserveMessage(ctx, ins)

	idx, err := rec.Manager().IndexOf(vch)
	require.NoError(t, err)
	require.NotNil(t, idx)

	// Observe must NEVER drop expired rows; all 3 entries are written deterministically.
	vals, err := idx.eng.MultiGet(ctx, [][]byte{
		dedup.Int64PK(1).Encode(),
		dedup.Int64PK(2).Encode(),
		dedup.Int64PK(3).Encode(),
	})
	require.NoError(t, err)

	e1, err := codec.DecodePKEntry(vals[0])
	require.NoError(t, err)
	assert.Equal(t, codec.PKEntry{PartitionID: 10, HasExpireAt: true, ExpireAtUs: -1000}, e1)
	assert.Len(t, vals[0], 17)

	e2, err := codec.DecodePKEntry(vals[1])
	require.NoError(t, err)
	assert.Equal(t, codec.PKEntry{PartitionID: 10, HasExpireAt: false}, e2)
	assert.Len(t, vals[1], 9)

	e3, err := codec.DecodePKEntry(vals[2])
	require.NoError(t, err)
	assert.Equal(t, codec.PKEntry{PartitionID: 10, HasExpireAt: true, ExpireAtUs: 999_000_000}, e3)
	assert.Len(t, vals[2], 17)

	// Observe DropPartition message on vch.
	dropMsg := message.NewDropPartitionMessageBuilderV1().
		WithVChannel(vch).
		WithHeader(&message.DropPartitionMessageHeader{CollectionId: 1, PartitionId: 10}).
		WithBody(&message.DropPartitionRequest{}).
		MustBuildMutable().
		WithTimeTick(tsoutil.ComposeTS(6000, 0)).
		WithLastConfirmed(walimplstest.NewTestMessageID(2)).
		IntoImmutableMessage(walimplstest.NewTestMessageID(3))

	rec.ObserveMessage(ctx, dropMsg)
	p2, err := dedup.PresentForTest(ctx, idx.Decider(), dedup.Int64PK(2))
	require.NoError(t, err)
	assert.False(t, p2, "DropPartition message observed via WAL must mask P10 in Decider")
}

func TestPendingHandoverDropsPreservedAcrossStageRetryAndReallocate(t *testing.T) {
	ctx := context.Background()
	ti := newTestIndex(t)
	ti.insert(t, 10, 1)
	dirtied, err := ti.ObserveDropPartition(ctx, 10, 15)
	require.NoError(t, err)
	_ = dirtied
	ti.observed.Store(20)

	// Fail StageFrozen once: unstaged pendingHandover must retain drops=[10@15].
	stagePatch := mockey.Mock((*engine.Engine).StageFrozen).Return(nil, errors.New("stage io error")).Build()
	committed, err := ti.Handover(ctx)
	stagePatch.UnPatch()
	require.Error(t, err)
	require.False(t, committed)
	p := ti.pending.Load()
	require.NotNil(t, p)
	require.False(t, p.staged)
	require.Equal(t, []DroppedPartition{{PartitionID: 10, DropTimeTick: 15}}, p.drops)

	// Retry prepare succeeds -> staged pendingHandover & request preserve drops=[10@15].
	// Trigger ErrSSTReclaimed once on CommitFlush so reallocateSSTIDs runs and preserves drops too.
	ti.reclaimAt(5000)
	ti.syncFloor.Store(1_000_000)
	require.True(t, ti.handover(t))

	reqs := ti.committer.requestList()
	require.Len(t, reqs, 2)
	assert.Equal(t, []DroppedPartition{{PartitionID: 10, DropTimeTick: 15}}, reqs[0].AddDroppedPartitions)
	assert.Equal(t, []DroppedPartition{{PartitionID: 10, DropTimeTick: 15}}, reqs[1].AddDroppedPartitions)
	m := ti.committer.manifest(testVChannel)
	require.NotNil(t, m)
	assert.Equal(t, []DroppedPartition{{PartitionID: 10, DropTimeTick: 15}}, m.DroppedPartitions)
}

// TestHandoverBeforeRefreshDoesNotResurrectRetiredDropMarker verifies that
// after a drop marker {P10, 15} is committed at checkpoint 20 and retired by
// compaction on DataCoord, a subsequent StreamingNode handover (before
// manifestRefresh runs) does NOT re-send {P10, 15} in CommitFlushRequest and
// does NOT resurrect P10 in the manifest.
func TestHandoverBeforeRefreshDoesNotResurrectRetiredDropMarker(t *testing.T) {
	ctx := context.Background()
	ti := newTestIndex(t)

	// 1. Insert pk=1 in P10, drop P10 at tt=15, handover at covered=20.
	ti.insert(t, 10, 1)
	_, err := ti.ObserveDropPartition(ctx, 10, 15)
	require.NoError(t, err)
	ti.observed.Store(20)
	require.True(t, ti.handover(t))

	m1 := ti.committer.manifest(testVChannel)
	require.NotNil(t, m1)
	require.Equal(t, []DroppedPartition{{PartitionID: 10, DropTimeTick: 15}}, m1.DroppedPartitions)

	// 2. Simulate full compaction retiring P10@15 on DataCoord (without SN
	//    running manifestRefresh yet — SN still has P10@15 in localDropped).
	ti.committer.mu.Lock()
	cur := ti.committer.manifests[testVChannel]
	cur.View.Version++
	cur.View.DroppedPartitions = nil
	ti.committer.mu.Unlock()

	// 3. New write in P20 and second handover at covered=40 before refresh.
	ti.insert(t, 30, 2)
	ti.observed.Store(40)
	require.True(t, ti.handover(t))

	reqs := ti.committer.requestList()
	require.Len(t, reqs, 2)
	assert.Empty(t, reqs[1].AddDroppedPartitions, "snapshotDropsUpTo must skip drops <= installedCheckpoint")

	m2 := ti.committer.manifest(testVChannel)
	require.NotNil(t, m2)
	assert.Empty(t, m2.DroppedPartitions, "retired drop marker must not be resurrected by subsequent CommitFlush")
}
