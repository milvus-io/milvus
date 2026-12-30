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
	"os"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	pkroot "github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/dedup"
	"github.com/milvus-io/milvus/internal/pkindex/engine"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility/primarykey"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// testPKFieldID is the primary key field of testMeta.
const testPKFieldID int64 = 100

// at gives a mutable message the time tick tt and a message id from tt, as
// the WAL does at the append.
func at(msg message.MutableMessage, tt uint64) message.ImmutableMessage {
	id := walimplstest.NewTestMessageID(int64(tt))
	return msg.WithTimeTick(tt).WithLastConfirmed(id).IntoImmutableMessage(id)
}

// newInsert builds an insert of pks into partition partitionID of vchannel.
func newInsert(vchannel string, partitionID int64, pks ...int64) message.MutableMessage {
	return message.NewInsertMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&message.InsertMessageHeader{
			CollectionId: 1,
			Partitions: []*message.PartitionSegmentAssignment{{
				PartitionId:       partitionID,
				Rows:              uint64(len(pks)),
				BinarySize:        1024,
				SegmentAssignment: &message.SegmentAssignment{SegmentId: partitionID},
			}},
		}).
		WithBody(&msgpb.InsertRequest{
			Base:         &commonpb.MsgBase{MsgType: commonpb.MsgType_Insert},
			CollectionID: 1,
			PartitionID:  partitionID,
			NumRows:      uint64(len(pks)),
			FieldsData: []*schemapb.FieldData{{
				Type:    schemapb.DataType_Int64,
				FieldId: testPKFieldID,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: pks}},
				}},
			}},
		}).
		MustBuildMutable()
}

// newVarCharInsert builds an insert of varchar pks into partition partitionID of
// vchannel.
func newVarCharInsert(vchannel string, partitionID int64, pks ...string) message.MutableMessage {
	return message.NewInsertMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&message.InsertMessageHeader{
			CollectionId: 1,
			Partitions: []*message.PartitionSegmentAssignment{{
				PartitionId:       partitionID,
				Rows:              uint64(len(pks)),
				BinarySize:        1024,
				SegmentAssignment: &message.SegmentAssignment{SegmentId: partitionID},
			}},
		}).
		WithBody(&msgpb.InsertRequest{
			Base:         &commonpb.MsgBase{MsgType: commonpb.MsgType_Insert},
			CollectionID: 1,
			PartitionID:  partitionID,
			NumRows:      uint64(len(pks)),
			FieldsData: []*schemapb.FieldData{{
				Type:    schemapb.DataType_VarChar,
				FieldId: testPKFieldID,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: pks}},
				}},
			}},
		}).
		MustBuildMutable()
}

// newDelete builds a collection-wide (AllPartitions) delete of pks of vchannel.
func newDelete(vchannel string, pks ...int64) message.MutableMessage {
	return newDeleteWithPartition(vchannel, common.AllPartitionsID, pks...)
}

func newDeleteWithPartition(vchannel string, partitionID int64, pks ...int64) message.MutableMessage {
	return message.NewDeleteMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&message.DeleteMessageHeader{CollectionId: 1, Rows: uint64(len(pks))}).
		WithBody(&msgpb.DeleteRequest{
			Base:         &commonpb.MsgBase{MsgType: commonpb.MsgType_Delete},
			CollectionID: 1,
			PartitionID:  partitionID,
			PrimaryKeys:  &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: pks}}},
			NumRows:      int64(len(pks)),
			Timestamps:   make([]uint64, len(pks)),
		}).
		MustBuildMutable()
}

func insertMsg(vchannel string, tt uint64, partitionID int64, pks ...int64) message.ImmutableMessage {
	return at(newInsert(vchannel, partitionID, pks...), tt)
}

func deleteMsg(vchannel string, tt uint64, pks ...int64) message.ImmutableMessage {
	return at(newDelete(vchannel, pks...), tt)
}

func timeTickMsg(tt uint64) message.ImmutableMessage {
	return at(message.NewTimeTickMessageBuilderV1().
		WithHeader(&message.TimeTickMessageHeader{}).
		WithBody(&msgpb.TimeTickMsg{Base: &commonpb.MsgBase{MsgType: commonpb.MsgType_TimeTick, Timestamp: tt}}).
		WithAllVChannel().
		MustBuildMutable(), tt)
}

// txnMsg assembles a transaction message of vchannel with bodies, committed
// at commitTT, as the WAL recovery delivers one.
func txnMsg(t *testing.T, vchannel string, commitTT uint64, txnID int64, bodies ...message.MutableMessage) message.ImmutableMessage {
	txnCtx := message.TxnContext{TxnID: message.TxnID(txnID), Keepalive: time.Second}
	beginID := walimplstest.NewTestMessageID(int64(commitTT) - 1)
	begin := message.NewBeginTxnMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.BeginTxnMessageHeader{KeepaliveMilliseconds: 1000}).
		WithBody(&message.BeginTxnMessageBody{}).
		MustBuildMutable().
		WithTxnContext(txnCtx).
		WithTimeTick(commitTT - 1).
		WithLastConfirmed(beginID).
		IntoImmutableMessage(beginID)
	builder := message.NewImmutableTxnMessageBuilder(message.MustAsImmutableBeginTxnMessageV2(begin))
	for _, body := range bodies {
		builder.Add(at(body.WithTxnContext(txnCtx), commitTT-1))
	}
	commit := message.NewCommitTxnMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.CommitTxnMessageHeader{}).
		WithBody(&message.CommitTxnMessageBody{}).
		MustBuildMutable().
		WithTxnContext(txnCtx).
		WithTimeTick(commitTT).
		WithLastConfirmed(beginID).
		IntoImmutableMessage(walimplstest.NewTestMessageID(int64(commitTT)))
	txn, err := builder.Build(message.MustAsImmutableCommitTxnMessageV2(commit))
	require.NoError(t, err)
	return txn
}

func createCollectionMsg(vchannel string, collectionID int64, tt uint64) message.ImmutableMessage {
	return at(message.NewCreateCollectionMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&message.CreateCollectionMessageHeader{CollectionId: collectionID, PartitionIds: []int64{2}}).
		WithBody(&msgpb.CreateCollectionRequest{
			Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
			CollectionID:   collectionID,
			CollectionName: "collection",
			CollectionSchema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{FieldID: testPKFieldID, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			}},
		}).
		MustBuildMutable(), tt)
}

func dropCollectionMsg(vchannel string, collectionID int64, tt uint64) message.ImmutableMessage {
	return at(message.NewDropCollectionMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&message.DropCollectionMessageHeader{CollectionId: collectionID}).
		WithBody(&msgpb.DropCollectionRequest{
			Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_DropCollection},
			CollectionID:   collectionID,
			CollectionName: "collection",
		}).
		MustBuildMutable(), tt)
}

// withReplicate marks msg as replicated from another cluster.
func manualFlushMsg(vchannel string, tt uint64) message.ImmutableMessage {
	return at(message.NewManualFlushMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.ManualFlushMessageHeader{CollectionId: 1}).
		WithBody(&message.ManualFlushMessageBody{}).
		MustBuildMutable(), tt)
}

func flushAllMsg(pchannel string, tt uint64) message.ImmutableMessage {
	return at(message.NewFlushAllMessageBuilderV2().
		WithVChannel(funcutil.GetControlChannel(pchannel)).
		WithHeader(&message.FlushAllMessageHeader{}).
		WithBody(&message.FlushAllMessageBody{}).
		MustBuildMutable(), tt)
}

func mvccBarrierMsg(tt uint64) message.ImmutableMessage {
	return at(message.NewMVCCBarrierMessageBuilderV2().
		WithHeader(&message.MVCCBarrierMessageHeader{}).
		WithBody(&message.MVCCBarrierMessageBody{}).
		WithAllVChannel().
		MustBuildMutable(), tt)
}

func alterWALMsg(tt uint64, walSwitch bool) message.ImmutableMessage {
	mutable := message.NewAlterWALMessageBuilderV2().
		WithHeader(&message.AlterWALMessageHeader{}).
		WithBody(&message.AlterWALMessageBody{}).
		WithAllVChannel().
		MustBuildMutable()
	if walSwitch {
		message.SetWALSwitchStart(mutable, walimplstest.NewTestMessageID(int64(tt)))
	}
	return at(mutable, tt)
}

func withReplicate(msg message.MutableMessage, tt uint64) message.ImmutableMessage {
	id := walimplstest.NewTestMessageID(int64(tt))
	return at(msg.WithReplicateHeader(&message.ReplicateHeader{
		ClusterID:              "source",
		MessageID:              id,
		LastConfirmedMessageID: id,
		TimeTick:               tt,
		VChannel:               msg.VChannel(),
	}), tt)
}

// present returns the keys of pks that the index of idx holds. The Index must
// be ready, else every key counts as present.
func present(t *testing.T, idx *Index, pks ...int64) []dedup.PK {
	keys := make([]dedup.PK, 0, len(pks))
	for _, pk := range pks {
		keys = append(keys, dedup.Int64PK(pk))
	}
	return presentPKs(t, idx, keys)
}

func presentPKs(t *testing.T, idx *Index, keys []dedup.PK) []dedup.PK {
	ctx := context.Background()
	require.True(t, idx.Ready())
	var partIDs []int64
	if len(keys) > 0 {
		partIDs = []int64{0}
	}
	g, err := idx.Decider().Decide(ctx, dedup.DecideRequest{PKs: keys, PartitionIDs: partIDs})
	require.NoError(t, err)
	defer g.NotAppended()
	return g.CompanionDeletePKs()
}

func recoverV1(t *testing.T, env *FakeEnv, sched nodescheduler.Scheduler) *Recovery {
	ctx := context.Background()
	rec, err := Recover(ctx, env.Manager, RecoveryParam{
		PChannelConfig: PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 1}, Seed: 10},
		Metas:          map[string]*streamingpb.VChannelMeta{"v1": testMeta("v1", 1, schemapb.DataType_Int64, false)},
		Sched:          sched,
	})
	require.NoError(t, err)
	t.Cleanup(func() { rec.Close(ctx) })
	return rec
}

func TestObserveReplaysLikeTheAppendPath(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	rec := recoverV1(t, env, env.Manager.cfg.Sched)

	rec.ObserveMessage(ctx, insertMsg("v1", 11, 7, 1, 2, 3))
	rec.ObserveMessage(ctx, deleteMsg("v1", 12, 2))
	// An insert of a key that exists is a transaction in the WAL: its
	// companion delete, then the insert.
	rec.ObserveMessage(ctx, txnMsg(t, "v1", 13, 100, newDelete("v1", 3), newInsert("v1", 8, 3)))
	rec.ObserveMessage(ctx, txnMsg(t, "v1", 14, 101, newDelete("v1", 1), newInsert("v1", 9, 4)))
	rec.ObserveMessage(ctx, timeTickMsg(15))
	require.NoError(t, rec.Run(ctx))

	m := env.Manager.GetForTest("p")
	idx := m.get("v1")
	assert.Equal(t, []dedup.PK{dedup.Int64PK(3), dedup.Int64PK(4)}, present(t, idx, 1, 2, 3, 4))
	assert.Equal(t, int64(0), partitionOf(t, idx, 1))
	assert.Equal(t, int64(0), partitionOf(t, idx, 2))
	assert.Equal(t, int64(8), partitionOf(t, idx, 3), "the insert of the transaction replaces the partition")
	assert.Equal(t, int64(9), partitionOf(t, idx, 4))
	assert.Equal(t, uint64(15), m.LastObserved())
}

func TestObserveReplaysVarCharPrimaryKeys(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	rec, err := Recover(ctx, env.Manager, RecoveryParam{
		PChannelConfig: PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 1}},
		Metas:          map[string]*streamingpb.VChannelMeta{"v1": testMeta("v1", 1, schemapb.DataType_VarChar, false)},
		Sched:          env.Manager.cfg.Sched,
	})
	require.NoError(t, err)
	t.Cleanup(func() { rec.Close(ctx) })

	rec.ObserveMessage(ctx, at(newVarCharInsert("v1", 7, "a", "b"), 11))
	require.NoError(t, rec.Run(ctx))

	idx := env.Manager.GetForTest("p").get("v1")
	keys := []dedup.PK{dedup.VarCharPK("a"), dedup.VarCharPK("b"), dedup.VarCharPK("c")}
	assert.Equal(t, keys[:2], presentPKs(t, idx, keys))
}

func TestObserveIgnoresACreateCollectionOfAnOpenedVChannel(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	env.Committer.SetManifest("v1", &FakeManifest{View: ManifestView{Version: 1, CheckpointTimeTick: 100, SSTBasePath: "root/1/v1"}})
	rec := recoverV1(t, env, env.Manager.cfg.Sched)
	m := env.Manager.GetForTest("p")
	idx := m.get("v1")
	require.False(t, idx.Ready())

	rec.ObserveMessage(ctx, createCollectionMsg("v1", 1, 11))
	assert.Same(t, idx, m.get("v1"))
	assert.False(t, idx.Ready(), "the index waits for its install")
	rec.mu.Lock()
	targets := len(rec.targets)
	rec.mu.Unlock()
	assert.Equal(t, 1, targets)
}

func TestObserveAppliesReplicatedMessagesAndSkipsTheControlChannel(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	rec := recoverV1(t, env, env.Manager.cfg.Sched)
	control := "p_" + funcutil.ControlChannelSuffix

	rec.ObserveMessage(ctx, withReplicate(newInsert("v1", 7, 1), 11))
	rec.ObserveMessage(ctx, createCollectionMsg(control, 2, 12))
	rec.ObserveMessage(ctx, dropCollectionMsg(control, 2, 13))
	require.NoError(t, rec.Run(ctx))

	m := env.Manager.GetForTest("p")
	assert.Equal(t, []dedup.PK{dedup.Int64PK(1)}, present(t, m.get("v1"), 1), "the index of a secondary cluster follows its WAL")
	assert.Nil(t, m.get(control))
}

func createIndexMsg(vchannel string, collectionID, indexID int64, indexType string, tt uint64) message.ImmutableMessage {
	return at(message.NewCreateIndexMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.CreateIndexMessageHeader{
			CollectionId: collectionID,
			FieldId:      testPKFieldID,
			IndexId:      indexID,
			IndexType:    indexType,
		}).
		WithBody(&message.CreateIndexMessageBody{}).
		MustBuildMutable(), tt)
}

func dropIndexMsg(vchannel string, collectionID int64, indexIDs []int64, indexType string, tt uint64) message.ImmutableMessage {
	return at(message.NewDropIndexMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.DropIndexMessageHeader{
			CollectionId: collectionID,
			IndexIds:     indexIDs,
			IndexType:    indexType,
		}).
		WithBody(&message.DropIndexMessageBody{}).
		MustBuildMutable(), tt)
}

func truncateCollectionMsg(vchannel string, collectionID int64, tt uint64) message.ImmutableMessage {
	return at(message.NewTruncateCollectionMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.TruncateCollectionMessageHeader{CollectionId: collectionID}).
		WithBody(&message.TruncateCollectionMessageBody{}).
		MustBuildMutable(), tt)
}

func TestObserveCreatesAndDropsIndexes(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	states := map[string]VChannelState{}
	rec, err := Recover(ctx, env.Manager, RecoveryParam{
		PChannelConfig: PChannelConfig{
			PChannel: types.PChannelInfo{Name: "p", Term: 1},
			VChannelState: func(vch string) (VChannelState, bool) {
				st, ok := states[vch]
				return st, ok
			},
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { rec.Close(ctx) })
	m := env.Manager.GetForTest("p")

	// CreateCollection alone does not open an Index.
	rec.ObserveMessage(ctx, createCollectionMsg("v2", 2, 10))
	assert.Nil(t, m.get("v2"))

	// CreateIndex(KV) opens the Index when VChannelState enabled it at tt.
	states["v2"] = VChannelState{
		EverWritten: streamingpb.VChannelWriteHistory_VCHANNEL_WRITE_HISTORY_NEVER,
		PKIndex: &streamingpb.PKIndexOfVChannel{
			IndexId:            testIndexID,
			FieldId:            testPKFieldID,
			CheckpointTimeTick: 11,
		},
		Schema: testMeta("v2", 2, schemapb.DataType_Int64, false).GetCollectionInfo().GetSchemas()[0].GetSchema(),
	}
	rec.ObserveMessage(ctx, createIndexMsg("v2", 2, testIndexID, common.KVIndexType, 11))
	idx := m.get("v2")
	require.NotNil(t, idx)
	assert.True(t, idx.Ready(), "an index enabled in this term has no manifest")
	rec.ObserveMessage(ctx, insertMsg("v2", 12, 7, 1))
	assert.Equal(t, []dedup.PK{dedup.Int64PK(1)}, present(t, idx, 1))

	// TruncateCollection resets the Index in place.
	rec.ObserveMessage(ctx, truncateCollectionMsg("v2", 2, 13))
	assert.Empty(t, present(t, idx, 1))

	// DropIndex detaches immediately and returns close closure.
	after := rec.ObserveMessage(ctx, dropIndexMsg("v2", 2, []int64{testIndexID}, common.KVIndexType, 14))
	require.NotNil(t, after)
	assert.Nil(t, m.get("v2"), "DetachIndex removes the index immediately so a new CreateIndex can open")
	after(ctx)
	assert.Nil(t, rec.ObserveMessage(ctx, dropCollectionMsg("v3", 3, 15)), "never seen: nothing happens")
	assert.Nil(t, rec.ObserveMessage(ctx, insertMsg("v2", 16, 7, 1)), "dropped: nothing happens")
	require.NoError(t, rec.Run(ctx))
}

// TestObserveClosesADroppedIndexAfterTheWritesBeforeTheDrop checks that an
// insert that the observe reaches after the drop was appended still finds
// the engine open: the observe, not the interceptor, closes the index, in
// the work that ObserveMessage returns for the drop, and the writes after
// the drop are skipped without stopping the observe.
func TestObserveClosesADroppedIndexAfterTheWritesBeforeTheDrop(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	var fatals []error
	rec, err := Recover(ctx, env.Manager, RecoveryParam{
		PChannelConfig: PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 1}, Seed: 10, OnFatal: func(err error) { fatals = append(fatals, err) }},
		Metas:          map[string]*streamingpb.VChannelMeta{"v1": testMeta("v1", 1, schemapb.DataType_Int64, false)},
	})
	require.NoError(t, err)
	t.Cleanup(func() { rec.Close(ctx) })
	require.NoError(t, rec.Run(ctx))
	m := env.Manager.GetForTest("p")
	idx := m.get("v1")

	// the interceptor appended the insert and then the drop; the observe sees
	// the insert first and the index is still open
	rec.ObserveMessage(ctx, insertMsg("v1", 11, 7, 1))
	assert.Equal(t, int64(7), partitionOf(t, idx, 1))
	after := rec.ObserveMessage(ctx, dropCollectionMsg("v1", 1, 12))
	require.NotNil(t, after)
	after(ctx)
	assert.Nil(t, m.get("v1"))
	rec.ObserveMessage(ctx, insertMsg("v1", 13, 7, 2)) // after the drop: skipped
	rec.ObserveMessage(ctx, timeTickMsg(14))
	assert.Empty(t, fatals)
	assert.Equal(t, uint64(14), m.LastObserved(), "the observe did not stop")
}

// TestObserveAppliesATransactionInOneBatch checks rule A and batching for a
// transaction: every tombstone and every put of the transaction are written in
// one engine batch (tombstones first), and in-flight entries leave only after
// the batch succeeds.
func TestObserveAppliesATransactionInOneBatch(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	rec := recoverV1(t, env, env.Manager.cfg.Sched)
	require.NoError(t, rec.Run(ctx))
	idx := env.Manager.GetForTest("p").get("v1")
	a := idx.Decider()

	g, err := a.Decide(ctx, dedup.DecideRequest{PKs: []dedup.PK{dedup.Int64PK(1), dedup.Int64PK(2)}, PartitionIDs: []int64{2}})
	require.NoError(t, err)
	g.Appended(12)
	require.Equal(t, 2, dedup.InflightLenForTest(a))

	batches := 0
	onWrite := func(muts []engine.Mutation) {
		batches++
		assert.Equal(t, 2, dedup.InflightLenForTest(a), "no entry leaves the set before the batch is written")
		require.Len(t, muts, 2)
		assert.True(t, muts[0].Delete, "the tombstone comes first")
		assert.False(t, muts[1].Delete)
	}
	idx.onWrite.Store(&onWrite)
	rec.ObserveMessage(ctx, txnMsg(t, "v1", 12, 100, newInsert("v1", 8, 2), newDelete("v1", 1)))
	assert.Equal(t, 1, batches, "one batch for the whole transaction")
	assert.Equal(t, 0, dedup.InflightLenForTest(a), "both entries left after the batch")
	assert.Equal(t, int64(8), partitionOf(t, idx, 2))
	assert.Equal(t, int64(0), partitionOf(t, idx, 1))
}

func TestObserveKeepsTheFirstErrorAndRunReturnsIt(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	rec := recoverV1(t, env, env.Manager.cfg.Sched)
	require.NoError(t, env.Manager.GetForTest("p").get("v1").eng.Close())

	rec.ObserveMessage(ctx, insertMsg("v1", 11, 7, 1))
	rec.ObserveMessage(ctx, insertMsg("v1", 12, 7, 2)) // after the first error: ignored
	err := rec.Run(ctx)
	require.Error(t, err)
	assert.True(t, errors.Is(err, engine.ErrClosed), "got %v", err)
	rec.ObserveMessage(ctx, timeTickMsg(13))
	assert.Equal(t, uint64(10), env.Manager.GetForTest("p").LastAcked(), "nothing moves after the error")
}

// TestObserveAppliesBeforeAndAfterRun checks that the replay before the
// barrier and the live messages after it go through the same apply.
func TestObserveAppliesBeforeAndAfterRun(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	rec := recoverV1(t, env, env.Manager.cfg.Sched)
	rec.ObserveMessage(ctx, insertMsg("v1", 11, 7, 1))
	require.NoError(t, rec.Run(ctx))

	rec.ObserveMessage(ctx, insertMsg("v1", 12, 8, 2))
	rec.ObserveMessage(ctx, timeTickMsg(13))
	m := env.Manager.GetForTest("p")
	idx := m.get("v1")
	assert.Equal(t, int64(7), partitionOf(t, idx, 1))
	assert.Equal(t, int64(8), partitionOf(t, idx, 2), "the live message is applied by the same observe")
	assert.Equal(t, uint64(13), m.LastObserved())
}

// TestObserveAppliesTheDeleteOfATransactionBeforeItsPut checks the apply
// order of a transaction that the index built for an insert hit: the body
// order is the insert then its companion delete, and the insert must win.
func TestObserveAppliesTheDeleteOfATransactionBeforeItsPut(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	rec := recoverV1(t, env, env.Manager.cfg.Sched)
	rec.ObserveMessage(ctx, insertMsg("v1", 11, 7, 1))
	rec.ObserveMessage(ctx, txnMsg(t, "v1", 12, 100, newInsert("v1", 8, 1), newDelete("v1", 1)))
	rec.ObserveMessage(ctx, txnMsg(t, "v1", 13, 101, newInsert("v1", 9, 2), newInsert("v1", 10, 3), newDelete("v1", 2, 3)))
	require.NoError(t, rec.Run(ctx))

	idx := env.Manager.GetForTest("p").get("v1")
	assert.Equal(t, int64(8), partitionOf(t, idx, 1), "the put of the transaction survives its delete")
	assert.Equal(t, int64(9), partitionOf(t, idx, 2), "each insert keeps its own partition")
	assert.Equal(t, int64(10), partitionOf(t, idx, 3))
}

// TestObserveRetiresTheInFlightEntriesOfTheWrite checks rule A of the
// in-flight set: the keys of a write leave the set after the engine write,
// and only the keys of writes at or below the observed time tick.
func TestObserveRetiresTheInFlightEntriesOfTheWrite(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	rec := recoverV1(t, env, env.Manager.cfg.Sched)
	require.NoError(t, rec.Run(ctx))
	idx := env.Manager.GetForTest("p").get("v1")
	a := idx.Decider()

	// the interceptor decided two writes and the WAL accepted them at 11 and 12
	g, err := a.Decide(ctx, dedup.DecideRequest{PKs: []dedup.PK{dedup.Int64PK(1)}, PartitionIDs: []int64{2}})
	require.NoError(t, err)
	g.Appended(11)
	g, err = a.Decide(ctx, dedup.DecideRequest{PKs: []dedup.PK{dedup.Int64PK(2)}, PartitionIDs: []int64{2}})
	require.NoError(t, err)
	g.Appended(12)
	require.Equal(t, 2, dedup.InflightLenForTest(a))

	rec.ObserveMessage(ctx, insertMsg("v1", 11, 7, 1))
	assert.Equal(t, 1, dedup.InflightLenForTest(a), "the insert at 11 is applied, the insert at 12 is still in flight")
	assert.Equal(t, int64(7), partitionOf(t, idx, 1))
	rec.ObserveMessage(ctx, insertMsg("v1", 12, 8, 2))
	assert.Equal(t, 0, dedup.InflightLenForTest(a))
	assert.Equal(t, int64(8), partitionOf(t, idx, 2))
}

// TestObserveWritesTheEngineBeforeItMovesTheObservedTimeTick checks the
// order a handover relies on: a write is in the engine before the TimeTick
// after it moves the observed time tick, and a write alone does not move it.
func TestObserveWritesTheEngineBeforeItMovesTheObservedTimeTick(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	rec := recoverV1(t, env, env.Manager.cfg.Sched)
	require.NoError(t, rec.Run(ctx))
	m := env.Manager.GetForTest("p")
	idx := m.get("v1")

	rec.ObserveMessage(ctx, insertMsg("v1", 11, 7, 1))
	assert.Equal(t, uint64(10), m.LastObserved(), "a write does not move the observed time tick")
	assert.Equal(t, int64(7), partitionOf(t, idx, 1), "but it is in the engine")
	rec.ObserveMessage(ctx, timeTickMsg(12))
	assert.Equal(t, uint64(12), m.LastObserved())
	p, err := idx.prepare(ctx)
	require.NoError(t, err)
	require.NotNil(t, p)
	assert.Equal(t, uint64(12), p.request.CheckpointTimeTick, "the handover covers the observed time tick it read before the rotate")
}

// TestObserveFlushRequestsACoveringHandover checks that the index observes
// a ManualFlush on its vchannel and a FlushAll on every vchannel, so a
// handover covers the flush.
func TestObserveFlushRequestsACoveringHandover(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	rec, err := Recover(ctx, env.Manager, RecoveryParam{
		PChannelConfig: PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 1}, Seed: 10},
		Metas: map[string]*streamingpb.VChannelMeta{
			"v1": testMeta("v1", 1, schemapb.DataType_Int64, false),
			"v2": testMeta("v2", 2, schemapb.DataType_Int64, false),
		},
		Sched: env.Manager.cfg.Sched,
	})
	require.NoError(t, err)
	t.Cleanup(func() { rec.Close(ctx) })
	require.NoError(t, rec.Run(ctx))
	m := env.Manager.GetForTest("p")

	rec.ObserveMessage(ctx, manualFlushMsg("v1", 12))
	assert.Equal(t, uint64(12), m.get("v1").schedule.requestedFlushTT.Load())
	assert.Zero(t, m.get("v2").schedule.requestedFlushTT.Load())
	rec.ObserveMessage(ctx, flushAllMsg("p", 13))
	assert.Equal(t, uint64(13), m.get("v1").schedule.requestedFlushTT.Load())
	assert.Equal(t, uint64(13), m.get("v2").schedule.requestedFlushTT.Load())
}

func TestCreateAllSnapshotsFlushesPKIndexOnlyAtAdmission(t *testing.T) {
	ctx := t.Context()
	env := NewFakeEnv(t, t.TempDir())
	rec, err := Recover(ctx, env.Manager, RecoveryParam{
		PChannelConfig: PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 1}, Seed: 10},
		Metas: map[string]*streamingpb.VChannelMeta{
			"v1": testMeta("v1", 1, schemapb.DataType_Int64, false),
		},
		Sched: env.Manager.cfg.Sched,
	})
	require.NoError(t, err)
	t.Cleanup(func() { rec.Close(ctx) })
	require.NoError(t, rec.Run(ctx))
	index := env.Manager.GetForTest("p").get("v1")
	control := funcutil.GetControlChannel("p")
	barrier := message.NewCreateAllSnapshotsMessageBuilderV2().
		WithHeader(&message.CreateAllSnapshotsMessageHeader{JobId: 42}).
		WithBody(&message.CreateAllSnapshotsMessageBody{Name: "nightly"}).
		WithClusterLevelBroadcast(message.ClusterChannels{Channels: []string{"p"}, ControlChannel: control},
			message.OptBuildBroadcastAckBarrier()).MustBuildBroadcast().WithBroadcastID(1)
	rec.ObserveMessage(ctx, at(barrier.SplitIntoMutableMessage()[0], 12))
	require.EqualValues(t, 12, index.schedule.requestedFlushTT.Load())
	page := message.NewCreateAllSnapshotsMessageBuilderV2().
		WithHeader(&message.CreateAllSnapshotsMessageHeader{JobId: 42}).
		WithBody(&message.CreateAllSnapshotsMessageBody{Chunk: &messagespb.BatchSnapshotChunk{Last: true}}).
		WithVChannel(control).MustBuildMutable()
	rec.ObserveMessage(ctx, at(page, 13))
	require.EqualValues(t, 12, index.schedule.requestedFlushTT.Load())
}

func TestObserveHandlesMVCCBarrierAndAlterWAL(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	rec, err := Recover(ctx, env.Manager, RecoveryParam{
		PChannelConfig: PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 1}, Seed: 10},
		Metas: map[string]*streamingpb.VChannelMeta{
			"v1": testMeta("v1", 1, schemapb.DataType_Int64, false),
			"v2": testMeta("v2", 2, schemapb.DataType_Int64, false),
		},
		Sched: env.Manager.cfg.Sched,
	})
	require.NoError(t, err)
	t.Cleanup(func() { rec.Close(ctx) })
	require.NoError(t, rec.Run(ctx))
	m := env.Manager.GetForTest("p")

	// Persisted MVCCBarrier advances lastObserved just like TimeTick.
	rec.ObserveMessage(ctx, mvccBarrierMsg(15))
	assert.Equal(t, uint64(15), m.LastObserved())

	// Legacy AlterWAL requests a flush on every vchannel without advancing lastObserved.
	rec.ObserveMessage(ctx, alterWALMsg(18, false))
	assert.Equal(t, uint64(18), m.get("v1").schedule.requestedFlushTT.Load())
	assert.Equal(t, uint64(18), m.get("v2").schedule.requestedFlushTT.Load())
	assert.Equal(t, uint64(15), m.LastObserved(), "legacy AlterWAL does not advance lastObserved")

	// Linked WALSwitch AlterWAL requests a flush and advances lastObserved.
	rec.ObserveMessage(ctx, alterWALMsg(22, true))
	assert.Equal(t, uint64(22), m.get("v1").schedule.requestedFlushTT.Load())
	assert.Equal(t, uint64(22), m.get("v2").schedule.requestedFlushTT.Load())
	assert.Equal(t, uint64(22), m.LastObserved(), "linked WALSwitch AlterWAL advances lastObserved")
}

func TestObserveDropCollectionCancelsInFlightInstall(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	env := NewFakeEnv(t, root)
	view := committedTable(t, env, false)
	env.Committer.SetManifest("v1", &FakeManifest{View: view})
	store := env.Manager.cfg.Store.(*FakeStore)
	store.FailDownloads(1 << 30) // install retries until DropCollection cancels it
	sched := nodescheduler.New(2)
	t.Cleanup(sched.Close)
	rec, err := Recover(ctx, env.Manager, RecoveryParam{
		PChannelConfig: PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 2}},
		Metas:          map[string]*streamingpb.VChannelMeta{"v1": testMeta("v1", 1, schemapb.DataType_Int64, false)},
		Sched:          sched,
	})
	require.NoError(t, err)
	t.Cleanup(func() { rec.Close(ctx) })
	require.NoError(t, rec.Run(ctx))
	time.Sleep(50 * time.Millisecond) // let the install task start retrying

	after := rec.ObserveMessage(ctx, dropCollectionMsg("v1", 1, 60))
	require.NotNil(t, after)
	done := make(chan struct{})
	go func() {
		after(ctx)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("DropCollection did not cancel and await the in-flight install task")
	}

	assert.Nil(t, env.Manager.GetForTest("p").get("v1"))
	_, err = os.Stat(vchannelDir(root, "v1"))
	assert.True(t, os.IsNotExist(err), "dropped vchannel directory must stay removed after install stops: %v", err)
}

// recoverV1WithFatal is recoverV1 with an OnFatal handler.
func recoverV1WithFatal(t *testing.T, env *FakeEnv, onFatal func(error)) *Recovery {
	ctx := context.Background()
	rec, err := Recover(ctx, env.Manager, RecoveryParam{
		PChannelConfig: PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 1}, Seed: 10, OnFatal: onFatal},
		Metas:          map[string]*streamingpb.VChannelMeta{"v1": testMeta("v1", 1, schemapb.DataType_Int64, false)},
		Sched:          env.Manager.cfg.Sched,
	})
	require.NoError(t, err)
	t.Cleanup(func() { rec.Close(ctx) })
	return rec
}

// TestObserveStopsWhenWALClosingAndKeepsTheObservedTimeTick checks that an
// observe error while the WAL is closing (PChannelIndexManager closed or
// observe ctx canceled) stops the observe without calling OnFatal, and that
// the observed time tick does not move past the write it skipped.
func TestObserveStopsWhenWALClosingAndKeepsTheObservedTimeTick(t *testing.T) {
	t.Run("manager closed", func(t *testing.T) {
		ctx := context.Background()
		env := NewFakeEnv(t, t.TempDir())
		var fatals []error
		rec := recoverV1WithFatal(t, env, func(err error) { fatals = append(fatals, err) })
		require.NoError(t, rec.Run(ctx))
		m := env.Manager.GetForTest("p")
		m.Close()

		rec.ObserveMessage(ctx, insertMsg("v1", 11, 7, 1))
		rec.ObserveMessage(ctx, timeTickMsg(12))
		assert.Equal(t, uint64(10), m.LastObserved(), "a later rotate must not cover the write the observe skipped")
		assert.Empty(t, fatals, "a closing WAL must not trigger OnFatal")
	})

	t.Run("observe ctx canceled", func(t *testing.T) {
		env := NewFakeEnv(t, t.TempDir())
		var fatals []error
		rec := recoverV1WithFatal(t, env, func(err error) { fatals = append(fatals, err) })
		require.NoError(t, rec.Run(context.Background()))
		m := env.Manager.GetForTest("p")
		idx := m.get("v1")

		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		errCanceled := context.Canceled
		idx.failWrites.Store(&errCanceled)

		rec.ObserveMessage(canceledCtx, insertMsg("v1", 11, 7, 1))
		rec.ObserveMessage(context.Background(), timeTickMsg(12))
		assert.Equal(t, uint64(10), m.LastObserved(), "observe stopped after cancellation")
		assert.Empty(t, fatals, "a canceled observe ctx means the WAL is closing")
	})
}

// TestObserveCallsOnFatalOnDependencyCanceledOrClosedWhileActive checks that a
// cancellation, deadline, or closed error returned while the WAL and observe
// ctx are still active is NOT silently swallowed as shutdown, and instead
// triggers OnFatal so the WAL becomes unavailable instead of serving a stale
// index.
func TestObserveCallsOnFatalOnDependencyCanceledOrClosedWhileActive(t *testing.T) {
	cases := []struct {
		name      string
		class     string
		setupFail func(t *testing.T, idx *Index)
	}{
		{
			name:  "dependency context.Canceled",
			class: errorClassCanceled,
			setupFail: func(t *testing.T, idx *Index) {
				err := context.Canceled
				idx.failWrites.Store(&err)
			},
		},
		{
			name:  "dependency context.DeadlineExceeded",
			class: errorClassCanceled,
			setupFail: func(t *testing.T, idx *Index) {
				err := context.DeadlineExceeded
				idx.failWrites.Store(&err)
			},
		},
		{
			name:  "unexpectedly closed engine",
			class: errorClassClosed,
			setupFail: func(t *testing.T, idx *Index) {
				require.NoError(t, idx.eng.Close())
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			env := NewFakeEnv(t, t.TempDir())
			var fatals []error
			rec := recoverV1WithFatal(t, env, func(err error) { fatals = append(fatals, err) })
			require.NoError(t, rec.Run(ctx))
			m := env.Manager.GetForTest("p")
			idx := m.get("v1")
			counter := metrics.StreamingNodePKIndexFatalTotal.WithLabelValues(paramtable.GetStringNodeID(), tc.class)
			before := testutil.ToFloat64(counter)

			tc.setupFail(t, idx)
			rec.ObserveMessage(ctx, insertMsg("v1", 11, 7, 1))
			rec.ObserveMessage(ctx, timeTickMsg(12))

			require.Len(t, fatals, 1, "active WAL must report fatal instead of silently stopping observe")
			assert.Equal(t, before+1, testutil.ToFloat64(counter))
			assert.Equal(t, uint64(10), m.LastObserved(), "lastObserved must not advance past the failed write")
		})
	}
}

// TestObserveCallsOnFatalOnAnEngineError checks that an engine error after
// Run goes to OnFatal with its class, counts in the metric, and stops the
// observe.
func TestObserveCallsOnFatalOnAnEngineError(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	var fatals []error
	rec := recoverV1WithFatal(t, env, func(err error) { fatals = append(fatals, err) })
	require.NoError(t, rec.Run(ctx))
	m := env.Manager.GetForTest("p")
	idx := m.get("v1")
	counter := metrics.StreamingNodePKIndexFatalTotal.WithLabelValues(paramtable.GetStringNodeID(), "io")
	before := testutil.ToFloat64(counter)

	diskErr := pkroot.MarkIO(errors.New("disk"), "write")
	idx.failWrites.Store(&diskErr)
	rec.ObserveMessage(ctx, insertMsg("v1", 11, 7, 1))
	require.Len(t, fatals, 1)
	assert.True(t, errors.Is(fatals[0], pkroot.ErrIO), "got %v", fatals[0])
	assert.Equal(t, before+1, testutil.ToFloat64(counter))

	idx.failWrites.Store(nil)
	rec.ObserveMessage(ctx, insertMsg("v1", 12, 7, 2))
	rec.ObserveMessage(ctx, timeTickMsg(13))
	assert.Equal(t, int64(0), partitionOf(t, idx, 2), "the observe stopped")
	assert.Equal(t, uint64(10), m.LastObserved())
	assert.Len(t, fatals, 1, "one fatal per WAL")
}

// TestCloseWipesTheVChannelAfterACorruptedWrite checks the cold start after
// a corruption error: Close removes the local directory of the vchannel.
func TestCloseWipesTheVChannelAfterACorruptedWrite(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	env := NewFakeEnv(t, root)
	var fatals []error
	rec := recoverV1WithFatal(t, env, func(err error) { fatals = append(fatals, err) })
	require.NoError(t, rec.Run(ctx))
	idx := env.Manager.GetForTest("p").get("v1")
	dir := vchannelDir(env.Manager.cfg.Root, "v1")
	_, err := os.Stat(dir)
	require.NoError(t, err)

	corruptErr := errors.Mark(errors.New("checksum"), pkroot.ErrCorrupted)
	idx.failWrites.Store(&corruptErr)
	rec.ObserveMessage(ctx, insertMsg("v1", 11, 7, 1))
	require.Len(t, fatals, 1)
	assert.True(t, errors.Is(fatals[0], pkroot.ErrCorrupted))
	rec.Close(ctx)
	_, err = os.Stat(dir)
	assert.True(t, os.IsNotExist(err), "the local index of the vchannel is gone: %v", err)
}

// TestObservePanicsOnAMalformedBody checks that a persisted body that does
// not unmarshal ends the process, like MustBody in the other modules.
func TestObservePanicsOnAMalformedBody(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	rec := recoverV1(t, env, env.Manager.cfg.Sched)
	good := insertMsg("v1", 11, 7, 1)
	bad := message.NewImmutableMesasge(good.MessageID(), []byte("not a protobuf"), good.Properties().ToRawMap())

	require.Panics(t, func() { rec.ObserveMessage(ctx, bad) })
}

// TestObserveFailsFastOnTerminalCipherError checks that a terminal body-read
// error (such as an encrypted message with no registered cipher) fails
// immediately instead of retrying forever under r.mu: before Run it fails Run,
// and after Run it triggers OnFatal and stops the observe.
func TestObserveFailsFastOnTerminalCipherError(t *testing.T) {
	cipherHeader, err := message.EncodeProto(&messagespb.CipherHeader{
		EzId:         1,
		CollectionId: 1,
		SafeKey:      []byte("safe-key"),
	})
	require.NoError(t, err)
	encrypt := func(good message.ImmutableMessage) message.ImmutableMessage {
		props := good.Properties().ToRawMap()
		props["_ch"] = cipherHeader
		return message.NewImmutableMesasge(good.MessageID(), good.IntoMessageProto().GetPayload(), props)
	}

	t.Run("startup replay before Run", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		env := NewFakeEnv(t, t.TempDir())
		rec := recoverV1(t, env, env.Manager.cfg.Sched)

		rec.ObserveMessage(ctx, encrypt(insertMsg("v1", 11, 7, 1)))
		err := rec.Run(ctx)
		require.Error(t, err)
		assert.NotErrorIs(t, err, context.DeadlineExceeded, "terminal cipher error must not spin until ctx expires")
		assert.Contains(t, err.Error(), "cipher not registered")
	})

	t.Run("live observe after Run", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		env := NewFakeEnv(t, t.TempDir())
		var fatals []error
		rec := recoverV1WithFatal(t, env, func(err error) { fatals = append(fatals, err) })
		require.NoError(t, rec.Run(ctx))

		parts := []*messagespb.PartitionSegmentAssignment{
			{PartitionId: 2, Rows: 1, SegmentAssignment: &messagespb.SegmentAssignment{SegmentId: 7}},
		}
		rec.ObserveMessage(ctx, encrypt(newInsertV2Msg("v1", 11, parts, nil, 1)))
		require.Len(t, fatals, 1)
		assert.NotErrorIs(t, fatals[0], context.DeadlineExceeded)
		assert.Contains(t, fatals[0].Error(), "cipher not registered")

		rec.ObserveMessage(ctx, timeTickMsg(12))
		assert.Equal(t, uint64(10), env.Manager.GetForTest("p").LastObserved(), "observe stopped after terminal decode error")
	})
}

func newInsertV2Msg(vchannel string, tt uint64, partitions []*messagespb.PartitionSegmentAssignment, partIdxs []uint32, pks ...int64) message.ImmutableMessage {
	rowIDs := make([]int64, len(pks))
	for i := range pks {
		rowIDs[i] = int64(i + 1)
	}
	return at(message.NewInsertMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.InsertMessageHeaderV2{
			CollectionId: 1,
			Partitions:   partitions,
		}).
		WithBody(&message.InsertMessageBody{
			Rows: &messagespb.InsertRows{
				PrimaryKeys:      &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: pks}}},
				RowIdsEncoding:   &messagespb.InsertRows_RowIds{RowIds: &schemapb.LongArray{Data: rowIDs}},
				PartitionIndexes: partIdxs,
			},
		}).
		MustBuildMutable(), tt)
}

func newUpsertV2Msg(vchannel string, tt uint64, partitions []*messagespb.PartitionSegmentAssignment, partIdxs []uint32, effects []*messagespb.UpsertDeleteEffect, pks ...int64) message.ImmutableMessage {
	rowIDs := make([]int64, len(pks))
	for i := range pks {
		rowIDs[i] = int64(i + 1)
	}
	var deleteRows uint64
	for _, eff := range effects {
		if eff.GetAllInsertedKeys() != nil {
			deleteRows += uint64(len(pks))
		} else if ids := eff.GetPrimaryKeys().GetIntId(); ids != nil {
			deleteRows += uint64(len(ids.GetData()))
		}
	}
	return at(message.NewUpsertMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.UpsertMessageHeader{
			CollectionId: 1,
			Partitions:   partitions,
			DeleteRows:   deleteRows,
		}).
		WithBody(&message.UpsertMessageBody{
			Rows: &messagespb.InsertRows{
				PrimaryKeys:      &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: pks}}},
				RowIdsEncoding:   &messagespb.InsertRows_RowIds{RowIds: &schemapb.LongArray{Data: rowIDs}},
				PartitionIndexes: partIdxs,
			},
			DeleteEffects: effects,
		}).
		MustBuildMutable(), tt)
}

func TestObserveInsertV2MultiPartition(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	rec := recoverV1(t, env, env.Manager.cfg.Sched)
	require.NoError(t, rec.Run(ctx))
	idx := env.Manager.GetForTest("p").get("v1")

	parts := []*messagespb.PartitionSegmentAssignment{
		{PartitionId: 2, Rows: 2, SegmentAssignment: &messagespb.SegmentAssignment{SegmentId: 101}},
		{PartitionId: 3, Rows: 1, SegmentAssignment: &messagespb.SegmentAssignment{SegmentId: 202}},
	}
	rec.ObserveMessage(ctx, newInsertV2Msg("v1", 11, parts, []uint32{0, 1, 0}, 10, 20, 30))

	assert.Equal(t, int64(2), partitionOf(t, idx, 10))
	assert.Equal(t, int64(3), partitionOf(t, idx, 20))
	assert.Equal(t, int64(2), partitionOf(t, idx, 30))
}

func TestObserveUpsertV2AndDeletePartitionScope(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	rec := recoverV1(t, env, env.Manager.cfg.Sched)
	require.NoError(t, rec.Run(ctx))
	idx := env.Manager.GetForTest("p").get("v1")

	singlePart := []*messagespb.PartitionSegmentAssignment{
		{PartitionId: 2, Rows: 4, SegmentAssignment: &messagespb.SegmentAssignment{SegmentId: 10}},
	}
	rec.ObserveMessage(ctx, newInsertV2Msg("v1", 11, singlePart, nil, 1, 2, 3, 4))
	require.Equal(t, int64(2), partitionOf(t, idx, 1))
	require.Equal(t, int64(2), partitionOf(t, idx, 2))
	require.Equal(t, int64(2), partitionOf(t, idx, 3))
	require.Equal(t, int64(2), partitionOf(t, idx, 4))

	// D14: single-partition standalone Delete in WAL is already verified by
	// primary Decider(KindDelete), so observe blind-writes tombstones for it.
	rec.ObserveMessage(ctx, at(newDeleteWithPartition("v1", 2, 4), 12))
	assert.Equal(t, int64(0), partitionOf(t, idx, 4), "single-partition delete in WAL writes tombstone")

	// Upsert V2 with:
	// - AllPartitions delete of pk 2 (deleted, not re-inserted -> gone)
	// - AllPartitions delete of pk 3 (re-inserted into part 5 -> survives at part 5)
	// - Partition-scoped delete of pk 1 (must still be ignored -> pk 1 stays at part 2)
	upsertPart := []*messagespb.PartitionSegmentAssignment{
		{PartitionId: 5, Rows: 1, SegmentAssignment: &messagespb.SegmentAssignment{SegmentId: 20}},
	}
	effects := []*messagespb.UpsertDeleteEffect{
		{
			Scope:     &messagespb.UpsertDeleteEffect_AllPartitions{AllPartitions: &messagespb.UpsertAllPartitions{}},
			KeySource: &messagespb.UpsertDeleteEffect_PrimaryKeys{PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{2, 3}}}}},
		},
		{
			Scope:     &messagespb.UpsertDeleteEffect_PartitionId{PartitionId: 2},
			KeySource: &messagespb.UpsertDeleteEffect_PrimaryKeys{PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}}},
		},
	}
	rec.ObserveMessage(ctx, newUpsertV2Msg("v1", 13, upsertPart, nil, effects, 3))

	assert.Equal(t, int64(2), partitionOf(t, idx, 1), "partition-scoped upsert delete effect must not write tombstone")
	assert.Equal(t, int64(0), partitionOf(t, idx, 2), "AllPartitions upsert delete effect without put removes key")
	assert.Equal(t, int64(5), partitionOf(t, idx, 3), "Upsert put overwrites AllPartitions tombstone in same batch")
}

func TestObserveSkipsPreEnableSerializedExprPlanDelete(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	meta := testMeta("v1", 1, schemapb.DataType_Int64, false)
	meta.CollectionInfo.PkIndex.CheckpointTimeTick = 30
	rec, err := Recover(ctx, env.Manager, RecoveryParam{
		PChannelConfig: PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 1}, Seed: 5},
		Metas:          map[string]*streamingpb.VChannelMeta{"v1": meta},
		Sched:          env.Manager.cfg.Sched,
	})
	require.NoError(t, err)
	t.Cleanup(func() { rec.Close(ctx) })

	// Replay a historical Delete with SerializedExprPlan at tt=10 < EnableTimeTick=30:
	// must skip cleanly BEFORE r.writeOf without panicking!
	exprDel := at(message.NewDeleteMessageBuilderV1().
		WithVChannel("v1").
		WithHeader(&message.DeleteMessageHeader{CollectionId: 1, Rows: 1}).
		WithBody(&msgpb.DeleteRequest{
			Base:               &commonpb.MsgBase{MsgType: commonpb.MsgType_Delete},
			CollectionID:       1,
			PartitionID:        common.AllPartitionsID,
			SerializedExprPlan: []byte("expr-plan"),
		}).
		MustBuildMutable(), 10)
	require.NotPanics(t, func() {
		rec.ObserveMessage(ctx, exprDel)
		rec.ObserveMessage(ctx, txnMsg(t, "v1", 15, 99, message.NewDeleteMessageBuilderV1().
			WithVChannel("v1").
			WithHeader(&message.DeleteMessageHeader{CollectionId: 1, Rows: 1}).
			WithBody(&msgpb.DeleteRequest{
				Base:               &commonpb.MsgBase{MsgType: commonpb.MsgType_Delete},
				CollectionID:       1,
				PartitionID:        common.AllPartitionsID,
				SerializedExprPlan: []byte("expr-plan-txn"),
			}).
			MustBuildMutable()))
	})
	require.NoError(t, rec.Run(ctx))
}

func TestObserveVolatileTimeTickWakesWaitUntilWithoutMovingLastObserved(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	rec := recoverV1(t, env, env.Manager.cfg.Sched)
	require.NoError(t, rec.Run(ctx))
	m := env.Manager.GetForTest("p")
	idx := m.get("v1")

	idx.Decider().WaitUntil(25)
	_, err := idx.Decider().Decide(ctx, dedup.DecideRequest{PKs: []dedup.PK{dedup.Int64PK(1)}, PartitionIDs: []int64{2}})
	var waitErr *dedup.WaitError
	require.ErrorAs(t, err, &waitErr)
	assert.Equal(t, uint64(25), waitErr.TimeTick)

	done := make(chan error, 1)
	go func() { done <- waitErr.Wait(ctx) }()

	rec.ObserveVolatileTimeTick(25)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("volatile TimeTick did not release WaitUntil")
	}
	assert.Equal(t, uint64(10), m.LastObserved(), "volatile TimeTick must not move lastObserved")
}

func TestPKsOf(t *testing.T) {
	assert.Nil(t, pksOf(primarykey.Keys{}))
	assert.Equal(t,
		[]dedup.PK{dedup.Int64PK(1), dedup.Int64PK(-2)},
		pksOf(primarykey.Keys{Int64Values: []int64{1, -2}}),
	)
	assert.Equal(t,
		[]dedup.PK{dedup.VarCharPK("a"), dedup.VarCharPK("b")},
		pksOf(primarykey.Keys{StringValues: []string{"a", "b"}}),
	)
}
