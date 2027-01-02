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

package recovery

import (
	"context"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore"
	pkroot "github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/codec"
	"github.com/milvus-io/milvus/internal/pkindex/dedup"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
	"github.com/milvus-io/milvus/internal/storage"
	snpkindex "github.com/milvus-io/milvus/internal/streamingnode/server/pkindex"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/l0materializer"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
)

type noopL0Materializer struct{}

func (noopL0Materializer) Materialize(context.Context, l0materializer.MaterializeRequest) error {
	return nil
}

type recordingTruncator struct {
	walimpls.WALImpls
	mu        sync.Mutex
	truncated []message.MessageID
}

func (r *recordingTruncator) Truncate(_ context.Context, id message.MessageID) error {
	r.mu.Lock()
	r.truncated = append(r.truncated, id)
	r.mu.Unlock()
	return nil
}

func (r *recordingTruncator) list() []message.MessageID {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]message.MessageID(nil), r.truncated...)
}

type memoryRecoveryCatalog struct {
	metastore.StreamingNodeCataLog
	mu        sync.Mutex
	vchannels map[string]*streamingpb.VChannelMeta
	cp        *streamingpb.WALCheckpoint
	saves     int
}

func newMemoryRecoveryCatalog() *memoryRecoveryCatalog {
	return &memoryRecoveryCatalog{
		vchannels: make(map[string]*streamingpb.VChannelMeta),
	}
}

func (c *memoryRecoveryCatalog) SaveRecoverySnapshot(_ context.Context, _ string, snapshot *metastore.WALRecoverySnapshot) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.saves++
	for vch, meta := range snapshot.VChannels {
		c.vchannels[vch] = proto.Clone(meta).(*streamingpb.VChannelMeta)
	}
	for vch, meta := range snapshot.VChannelBaseMetas {
		c.vchannels[vch] = proto.Clone(meta).(*streamingpb.VChannelMeta)
	}
	if snapshot.ConsumeCheckpoint != nil {
		c.cp = proto.Clone(snapshot.ConsumeCheckpoint).(*streamingpb.WALCheckpoint)
	}
	return nil
}

func (c *memoryRecoveryCatalog) metaOf(vch string) *streamingpb.VChannelMeta {
	c.mu.Lock()
	defer c.mu.Unlock()
	if m := c.vchannels[vch]; m != nil {
		return proto.Clone(m).(*streamingpb.VChannelMeta)
	}
	return nil
}

type testBackfillScanner struct {
	ch        chan message.ImmutableMessage
	closeOnce sync.Once
	closed    chan struct{}
}

func newTestBackfillScanner(buf int) *testBackfillScanner {
	return &testBackfillScanner{
		ch:     make(chan message.ImmutableMessage, buf),
		closed: make(chan struct{}),
	}
}

func (s *testBackfillScanner) Chan() <-chan message.ImmutableMessage { return s.ch }
func (s *testBackfillScanner) Error() error                          { return nil }
func (s *testBackfillScanner) Close() error {
	s.closeOnce.Do(func() { close(s.closed) })
	return nil
}

type ackEvent struct {
	msg   message.ImmutableMessage
	extra *anypb.Any
}

func uploadBaseManifestForTest(
	t *testing.T,
	env *snpkindex.FakeEnv,
	vch string,
	colID, indexID int64,
	cutTT uint64,
	entries map[int64]int64,
) {
	t.Helper()
	basePath := pkroot.SSTBasePath("root", colID, indexID, vch)
	var ssts []sst.Info
	if len(entries) > 0 {
		pks := make([]int64, 0, len(entries))
		for pk := range entries {
			pks = append(pks, pk)
		}
		for i := range pks {
			for j := i + 1; j < len(pks); j++ {
				if pks[j] < pks[i] {
					pks[i], pks[j] = pks[j], pks[i]
				}
			}
		}
		sstID := sst.ID(9001)
		dir := t.TempDir()
		w, err := sst.NewWriter(dir, sstID)
		require.NoError(t, err)
		for _, pk := range pks {
			require.NoError(t, w.Add(codec.EncodeInt64PK(pk), codec.EncodePKEntry(codec.PKEntry{PartitionID: entries[pk]})))
		}
		info, err := w.Close()
		require.NoError(t, err)
		require.NoError(t, env.Store.UploadFile(context.Background(), pkroot.SSTKey(basePath, int64(sstID)), filepath.Join(dir, sst.FileName(sstID))))
		ssts = append(ssts, info)
	}
	env.Committer.SetManifest(vch, &snpkindex.FakeManifest{
		View: snpkindex.ManifestView{
			Version:            1,
			SSTBasePath:        basePath,
			CheckpointTimeTick: cutTT,
			SSTs:               ssts,
		},
		LastFlushTerm: 0,
	})
}

func wirePKIndexCallbacks(
	t *testing.T,
	rs *recoveryStorageImpl,
	env *snpkindex.FakeEnv,
	metas map[string]*streamingpb.VChannelMeta,
	seed uint64,
	opener func(context.Context, string, message.MessageID) (snpkindex.BackfillScanner, error),
) *snpkindex.Recovery {
	t.Helper()
	rec, err := snpkindex.Recover(context.Background(), env.Manager, snpkindex.RecoveryParam{
		PChannelConfig: snpkindex.PChannelConfig{
			PChannel: rs.channel,
			Seed:     seed,
			OnFatal:  func(err error) { t.Errorf("unexpected pkindex fatal: %v", err) },
			VChannelState: func(vch string) (snpkindex.VChannelState, bool) {
				st, ok := rs.vchannelManager.PKIndexState(vch)
				if !ok {
					return snpkindex.VChannelState{}, false
				}
				return snpkindex.VChannelState{
					EverWritten:                st.EverWritten,
					PKIndex:                    st.PKIndex,
					Schema:                     st.Schema,
					VChannelCheckpointTimeTick: st.VChannelCheckpointTimeTick,
				}, true
			},
		},
		Metas:               metas,
		Sched:               rs.nodeScheduler,
		Tail:                rs.pkindexTailLocked,
		OpenBackfillScanner: opener,
		ApplyActivateOutcome: func(vchannel string, indexID int64, activateTT uint64, activateNow, deferredSecondary bool, failReason string) {
			if activateNow {
				rs.storePendingActivationHold(vchannel, indexID, activateTT, rs.currentDispatch)
				return
			}
			if rs.vchannelManager.ApplyActivatePKIndexOutcomeWithHold(
				vchannel, indexID, activateTT, false, deferredSecondary, failReason, rs.currentDispatch,
			) {
				rs.notifyPersist()
			}
		},
		MarkBackfillActivated: func(vchannel string, indexID int64, activateTT uint64) {
			hold := rs.takePendingActivationHold(vchannel, indexID, activateTT)
			changed := rs.vchannelManager.MarkBackfillActivatedWithHold(vchannel, indexID, activateTT, hold)
			if hold != nil {
				hold.Release()
			}
			if changed {
				rs.notifyPersist()
			}
		},
		OnBackfillActivationAborted: func(vchannel string, indexID int64) {
			if hold := rs.takePendingActivationHold(vchannel, indexID, 0); hold != nil {
				hold.Release()
			}
		},
	})
	require.NoError(t, err)
	rs.pkindex = rec
	return rec
}

func newDurabilityStorage(
	t *testing.T,
	pchannel string,
	term int64,
	cp *utility.WALCheckpoint,
	metas map[string]*streamingpb.VChannelMeta,
	opts ...RecoveryStorageOption,
) (*recoveryStorageImpl, *memoryRecoveryCatalog, *recordingTruncator, chan ackEvent) {
	t.Helper()
	sched := nodescheduler.New(4)
	t.Cleanup(sched.Close)
	cat := newMemoryRecoveryCatalog()
	allOpts := append([]RecoveryStorageOption{WithNodeScheduler(sched), WithWriterCatalog(cat)}, opts...)
	rs := newRecoveryStorage(types.PChannelInfo{Name: pchannel, Term: term}, cp, allOpts...)
	summaryStore := walsummary.NewStore(
		storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir())),
		pchannel,
		term,
	)
	summary := walsummary.NewManager(walsummary.ManagerConfig{
		PChannel:      pchannel,
		Term:          term,
		Store:         summaryStore,
		FlushMaxBytes: 1,
		Runtime: moduleapi.Runtime{
			Scheduler:    rs.taskScheduler,
			Notifier:     rs,
			FlushBarrier: rs.flushBarrier,
		},
	})
	if cp != nil {
		summary.InitLastAcked(cp.TimeTick)
	}
	mgr, err := vchannel.NewPChannelRecoveryManager(vchannel.PChannelManagerConfig{
		PChannel:       pchannel,
		VChannelMetas:  metas,
		SummaryManager: summary,
		L0Materializer: noopL0Materializer{},
		Runtime: moduleapi.Runtime{
			Scheduler:    rs.taskScheduler,
			Notifier:     rs,
			FlushBarrier: rs.flushBarrier,
		},
	})
	require.NoError(t, err)
	rs.vchannelManager = mgr
	rs.summaryManager = summary
	rs.installCheckpoint(rs.checkpoint)
	trunc := &recordingTruncator{}
	rs.truncator = trunc

	acks := make(chan ackEvent, 32)
	rs.broadcastAck.ack = func(_ context.Context, msg message.ImmutableMessage, extra *anypb.Any) error {
		acks <- ackEvent{msg: msg, extra: extra}
		return nil
	}
	rs.setStaging(false)
	t.Cleanup(func() { rs.closeRecoveryResources() })
	return rs, cat, trunc, acks
}

func testCreateCollectionBroadcast(t *testing.T, vch string, colID int64, tt uint64) message.ImmutableMessage {
	t.Helper()
	id := walimplstest.NewTestMessageID(int64(tt))
	msg := message.CreateTestCreateCollectionMessage(t, colID, tt, id)
	return msg.IntoImmutableMessage(id)
}

func testCreatePartitionBroadcast(t *testing.T, vch string, colID, partID int64, tt uint64) message.ImmutableMessage {
	t.Helper()
	return newBroadcastAckMessageWith(t, message.NewCreatePartitionMessageBuilderV1().
		WithHeader(&message.CreatePartitionMessageHeader{CollectionId: colID, PartitionId: partID}).
		WithBody(&msgpb.CreatePartitionRequest{CollectionID: colID, PartitionID: partID}).
		WithBroadcast([]string{vch}), tt, tt)
}

func testPrepareBackfillWithCutID(t *testing.T, vch string, colID, indexID int64, tt uint64, cutMsgID int64) message.ImmutableMessage {
	t.Helper()
	return message.NewPreparePKIndexBackfillMessageBuilderV2().
		WithHeader(&message.PreparePKIndexBackfillMessageHeader{
			DbId:         1,
			CollectionId: colID,
			FieldId:      pkTestFieldID,
			IndexId:      indexID,
			JobId:        99,
		}).
		WithBody(&message.PreparePKIndexBackfillMessageBody{}).
		WithBroadcast([]string{vch}).
		MustBuildBroadcast().
		WithBroadcastID(tt).
		SplitIntoMutableMessage()[0].
		WithTimeTick(tt).
		WithLastConfirmed(walimplstest.NewTestMessageID(cutMsgID)).
		IntoImmutableMessage(walimplstest.NewTestMessageID(int64(tt)))
}

func testActivateBroadcast(t *testing.T, vch string, colID, indexID int64, tt uint64, replicated bool) message.ImmutableMessage {
	t.Helper()
	m := message.NewActivatePKIndexMessageBuilderV2().
		WithHeader(&message.ActivatePKIndexMessageHeader{
			DbId:         1,
			CollectionId: colID,
			FieldId:      pkTestFieldID,
			IndexId:      indexID,
			JobId:        99,
		}).
		WithBody(&message.ActivatePKIndexMessageBody{}).
		WithBroadcast([]string{vch}).
		MustBuildBroadcast().
		WithBroadcastID(tt).
		SplitIntoMutableMessage()[0]
	if replicated {
		m = m.WithReplicateHeader(&message.ReplicateHeader{
			ClusterID:              "primary",
			MessageID:              walimplstest.NewTestMessageID(int64(tt)),
			LastConfirmedMessageID: walimplstest.NewTestMessageID(int64(tt)),
			TimeTick:               tt,
			VChannel:               vch,
		})
	}
	return m.WithTimeTick(tt).
		WithLastConfirmed(walimplstest.NewTestMessageID(int64(tt))).
		IntoImmutableMessage(walimplstest.NewTestMessageID(int64(tt)))
}

func testDropIndexBroadcast(t *testing.T, vch string, colID, indexID int64, tt uint64) message.ImmutableMessage {
	t.Helper()
	return newBroadcastAckMessageWith(t, message.NewDropIndexMessageBuilderV2().
		WithHeader(&message.DropIndexMessageHeader{
			CollectionId: colID,
			IndexIds:     []int64{indexID},
			IndexType:    common.KVIndexType,
		}).
		WithBody(&message.DropIndexMessageBody{}).
		WithBroadcast([]string{vch}), tt, tt)
}

func testCreateSnapshotAckBarrierBroadcast(t *testing.T, vch string, colID int64, tt uint64) message.ImmutableMessage {
	t.Helper()
	return newBroadcastAckMessageWith(t, message.NewCreateSnapshotMessageBuilderV2().
		WithHeader(&message.CreateSnapshotMessageHeader{CollectionId: colID, SnapshotId: int64(tt)}).
		WithBody(&message.CreateSnapshotMessageBody{}).
		WithBroadcast([]string{vch}, message.OptBuildBroadcastAckBarrier()), tt, tt)
}

func testDropPartitionBroadcast(t *testing.T, vch string, colID, partID int64, tt uint64) message.ImmutableMessage {
	t.Helper()
	return newBroadcastAckMessageWith(t, message.NewDropPartitionMessageBuilderV1().
		WithHeader(&message.DropPartitionMessageHeader{CollectionId: colID, PartitionId: partID}).
		WithBody(&msgpb.DropPartitionRequest{CollectionID: colID, PartitionID: partID}).
		WithBroadcast([]string{vch}), tt, tt)
}

func testInsertV2(vch string, colID, partID int64, tt uint64, pks ...int64) message.ImmutableMessage {
	rowIDs := make([]int64, len(pks))
	for i := range pks {
		rowIDs[i] = int64(10000 + i)
	}
	id := walimplstest.NewTestMessageID(int64(tt))
	return message.NewInsertMessageBuilderV2().
		WithVChannel(vch).
		WithHeader(&message.InsertMessageHeaderV2{
			CollectionId:  colID,
			Partitions:    []*message.PartitionSegmentAssignment{{PartitionId: partID, Rows: uint64(len(pks))}},
			SchemaVersion: proto.Int32(0),
		}).
		WithBody(&message.InsertMessageBody{
			Rows: &message.InsertRows{
				PrimaryKeys:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: pks}}},
				RowIdsEncoding: &message.InsertRows_RowIds{RowIds: &schemapb.LongArray{Data: rowIDs}},
			},
		}).
		MustBuildMutable().
		WithTimeTick(tt).
		WithLastConfirmed(id).
		IntoImmutableMessage(id)
}

func waitAckOfType(t *testing.T, acks <-chan ackEvent, msgType message.MessageType) ackEvent {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case ev := <-acks:
			if ev.msg.MessageType() == msgType {
				return ev
			}
		case <-deadline:
			t.Fatalf("timed out waiting for broadcast ack of type %s", msgType)
		}
	}
}

func assertNoAck(t *testing.T, acks <-chan ackEvent, wait time.Duration) {
	t.Helper()
	select {
	case ev := <-acks:
		t.Fatalf("unexpected early broadcast ack for %s (tt=%d)", ev.msg.MessageType(), ev.msg.TimeTick())
	case <-time.After(wait):
	}
}

func TestActivatePKIndexDurability_HandoverAndMetaPersistGateBroadcastAck(t *testing.T) {
	ctx := context.Background()
	const (
		pchannel = "p1"
		vch      = "v1"
		colID    = int64(1)
		indexID  = int64(200)
		cutTT    = uint64(100)
		actTT    = uint64(200)
	)

	sched := nodescheduler.New(4)
	t.Cleanup(sched.Close)
	env := snpkindex.NewFakeEnvWithScheduler(t, t.TempDir(), sched)
	env.Committer.SetAssignedTerm(1)
	uploadBaseManifestForTest(t, env, vch, colID, indexID, cutTT, map[int64]int64{1: 10})

	commitEntered := make(chan struct{}, 2)
	commitBlock := make(chan struct{})
	var blockOnce sync.Once
	unblockCommit := func() { blockOnce.Do(func() { close(commitBlock) }) }
	t.Cleanup(unblockCommit)
	env.Committer.SetCommitGate(commitEntered, commitBlock)

	rs, cat, trunc, acks := newDurabilityStorage(t, pchannel, 1, &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(1),
		TimeTick:  1,
		Magic:     utility.RecoveryMagicRecoveryStorageV2,
	}, nil)
	scanner := newTestBackfillScanner(16)
	rec := wirePKIndexCallbacks(t, rs, env, nil, 1, func(context.Context, string, message.MessageID) (snpkindex.BackfillScanner, error) {
		return scanner, nil
	})
	require.NoError(t, rec.Run(ctx))

	// 1. CreateCollection -> PreparePKIndexBackfill(100, cutMsgID=80) -> DML(150) -> TimeTick(180).
	require.NoError(t, rs.observeMessage(ctx, testCreateCollectionBroadcast(t, vch, colID, 10)))
	require.NoError(t, rs.observeMessage(ctx, testPrepareBackfillWithCutID(t, vch, colID, indexID, cutTT, 80)))
	waitAckOfType(t, acks, message.MessageTypePreparePKIndexBackfill)
	require.NoError(t, rs.observeMessage(ctx, testInsertV2(vch, colID, 10, 150, 2)))
	require.NoError(t, rs.observeMessage(ctx, newAckTestTimeTickMessage(t, 180, 180)))
	rs.summaryManager.RequestFlushThrough(180)
	require.Eventually(t, func() bool {
		return rs.ackTracker.CompletedPoint().TimeTick >= 180 && rs.summaryManager.LastAcked() >= 180
	}, 5*time.Second, time.Millisecond)

	// Persist advances WALCheckpoint to 180 (> T_cut=100) while BackfillPin blocks physical Truncate.
	require.NoError(t, rs.persistDirtySnapshot(ctx, 0))
	require.Equal(t, uint64(180), rs.GetCheckpoint(ctx).TimeTick)
	require.Empty(t, trunc.list(), "BackfillPin must block physical WAL truncation past CutMessageID/T_cut")

	// 2. Prewarm catches up to 180.
	_, err := rec.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
		Vchannel: vch, CollectionId: colID, IndexId: indexID, CutTimeTick: cutTT,
	})
	require.NoError(t, err)
	scanner.ch <- testInsertV2(vch, colID, 10, 150, 2)
	scanner.ch <- newAckTestTimeTickMessage(t, 180, 180)
	require.Eventually(t, func() bool {
		resp, qerr := rec.QueryBackfillPrewarmState(ctx, &streamingpb.QueryBackfillPrewarmStateRequest{Vchannel: vch, IndexId: indexID})
		return qerr == nil && resp.GetState() == streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP
	}, 5*time.Second, time.Millisecond)

	// 3. Observe ActivatePKIndex(200) -> promotes index in memory, keeps VChannelMeta in BACKFILLING,
	//    and holds ActivatePKIndex's RetainedImmutableMessage until handover + meta persist!
	require.NoError(t, rs.observeMessage(ctx, testActivateBroadcast(t, vch, colID, indexID, actTT, false)))
	assertNoAck(t, acks, 30*time.Millisecond)

	st, ok := rs.vchannelManager.PKIndexState(vch)
	require.True(t, ok)
	require.Equal(t, streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_BACKFILLING, st.PKIndex.GetState(),
		"VChannelMeta must stay BACKFILLING until first post-activation handover commits")
	require.Zero(t, st.PKIndex.GetActivateTimeTick())

	// 4. Interleave CreatePartition(205) and persist VChannelMeta (CheckpointTimeTick=205 > actTT=200)
	//    WHILE handover is still blocked! Neither broadcastAck nor truncation may unblock.
	require.NoError(t, rs.observeMessage(ctx, testCreatePartitionBroadcast(t, vch, colID, 55, 205)))
	require.NoError(t, rs.observeMessage(ctx, newAckTestTimeTickMessage(t, 210, 210)))

	// Handover starts and blocks on commitBlock.
	select {
	case <-commitEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("post-activation handover did not enter CommitFlush")
	}
	require.NoError(t, rs.persistDirtySnapshot(ctx, 0))
	persistedBeforeHandover := cat.metaOf(vch)
	require.NotNil(t, persistedBeforeHandover)
	require.Equal(t, uint64(205), persistedBeforeHandover.GetCheckpointTimeTick())
	require.Equal(t, streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_BACKFILLING, persistedBeforeHandover.GetCollectionInfo().GetPkIndex().GetState())
	require.Zero(t, persistedBeforeHandover.GetCollectionInfo().GetPkIndex().GetActivateTimeTick())
	assertNoAck(t, acks, 30*time.Millisecond)
	require.Empty(t, trunc.list(), "postActivateTruncateFloor must block physical WAL truncation until handover commits")

	// 5. Release CommitFlush -> Manifest V2 commits at 210 -> MarkBackfillActivated flips VChannelMeta
	//    to State=ACTIVE (preserving CheckpointTimeTick=205), transfers hold to pendingMetaPersists!
	//    Broadcast ACK MUST STILL WAIT until VChannelMeta(ACTIVE) is persisted to etcd!
	unblockCommit()
	require.Eventually(t, func() bool {
		st, ok := rs.vchannelManager.PKIndexState(vch)
		return ok && st.PKIndex != nil && st.PKIndex.GetState() == streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_ACTIVE
	}, 5*time.Second, time.Millisecond)
	require.Equal(t, int64(2), env.Committer.ManifestForTest(vch).Version)
	require.Equal(t, uint64(210), env.Committer.ManifestForTest(vch).CheckpointTimeTick)
	assertNoAck(t, acks, 30*time.Millisecond)

	// 6. Persist VChannelMeta(State=ACTIVE) -> IMMEDIATELY releases ActivatePKIndex (and CreatePartition behind it)!
	require.NoError(t, rs.persistDirtySnapshot(ctx, 0))
	persistedActive := cat.metaOf(vch)
	require.NotNil(t, persistedActive)
	require.Equal(t, streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_ACTIVE, persistedActive.GetCollectionInfo().GetPkIndex().GetState())
	require.Equal(t, cutTT, persistedActive.GetCollectionInfo().GetPkIndex().GetCheckpointTimeTick())
	require.Equal(t, actTT, persistedActive.GetCollectionInfo().GetPkIndex().GetActivateTimeTick())
	require.Equal(t, uint64(205), persistedActive.GetCheckpointTimeTick(), "interleaved CreatePartition CheckpointTimeTick must not regress")

	actAck := waitAckOfType(t, acks, message.MessageTypeActivatePKIndex)
	res := &pkindexpb.ActivatePKIndexAckResult{}
	require.NoError(t, actAck.extra.UnmarshalTo(res))
	require.Equal(t, pkindexpb.ActivatePKIndexAckResult_ACTIVATED, res.GetOutcome())
	waitAckOfType(t, acks, message.MessageTypeCreatePartition)

	// 7. After ACK completes and postActivateTruncateFloor is gone, next checkpoint persist truncates WAL cleanly.
	require.NoError(t, rs.observeMessage(ctx, newAckTestTimeTickMessage(t, 220, 220)))
	require.Eventually(t, func() bool {
		return rs.ackTracker.CompletedPoint().TimeTick >= 220
	}, 5*time.Second, time.Millisecond)
	require.NoError(t, rs.persistDirtySnapshot(ctx, 0))
	require.NotEmpty(t, trunc.list(), "physical WAL truncation must resume after first post-activation handover commits")

	// 8. Simulate crash-before-handover replay from persistedBeforeHandover (CheckpointTimeTick=205, BACKFILLING, ActivateTimeTick=0):
	//    replaying ActivatePKIndex(200) must hit Step 0b, clear PkIndex=nil without regressing CheckpointTimeTick=205,
	//    hold ACK until PkIndex=nil persists, and deliver NOT_PREWARMED.
	t.Run("crash before handover with interleaved CreatePartition replays NOT_PREWARMED", func(t *testing.T) {
		replayEnv := snpkindex.NewFakeEnv(t, t.TempDir())
		replayRS, replayCat, _, replayAcks := newDurabilityStorage(t, pchannel, 2, &utility.WALCheckpoint{
			MessageID: walimplstest.NewTestMessageID(180),
			TimeTick:  180,
			Magic:     utility.RecoveryMagicRecoveryStorageV2,
		}, map[string]*streamingpb.VChannelMeta{vch: persistedBeforeHandover})
		replayRec := wirePKIndexCallbacks(t, replayRS, replayEnv, map[string]*streamingpb.VChannelMeta{vch: persistedBeforeHandover}, 180, nil)
		require.NoError(t, replayRec.Run(ctx))

		require.NoError(t, replayRS.observeMessage(ctx, testActivateBroadcast(t, vch, colID, indexID, actTT, false)))
		// Hold waits for PkIndex=nil persistence before ACK!
		assertNoAck(t, replayAcks, 25*time.Millisecond)
		require.False(t, replayRec.Manager().HasBackfillPin(vch))

		require.NoError(t, replayRS.persistDirtySnapshot(ctx, 0))
		clearedMeta := replayCat.metaOf(vch)
		require.NotNil(t, clearedMeta)
		require.Nil(t, clearedMeta.GetCollectionInfo().GetPkIndex())
		require.Equal(t, uint64(205), clearedMeta.GetCheckpointTimeTick())

		ev := waitAckOfType(t, replayAcks, message.MessageTypeActivatePKIndex)
		replayRes := &pkindexpb.ActivatePKIndexAckResult{}
		require.NoError(t, ev.extra.UnmarshalTo(replayRes))
		require.Equal(t, pkindexpb.ActivatePKIndexAckResult_NOT_PREWARMED, replayRes.GetOutcome())
		require.Contains(t, replayRes.GetFailReason(), "not prewarmed after crash recovery")
	})

	// 9. Simulate crash-after-persist restart from persistedActive + committed Manifest V2:
	//    every key (R_base PK=1, pre-activate PK=2, post-activate PK=3) recovers with zero data loss!
	t.Run("crash after persist recovers Manifest V2 with zero data loss", func(t *testing.T) {
		restartRS, _, _, _ := newDurabilityStorage(t, pchannel, 2, &utility.WALCheckpoint{
			MessageID: walimplstest.NewTestMessageID(210),
			TimeTick:  210,
			Magic:     utility.RecoveryMagicRecoveryStorageV2,
		}, map[string]*streamingpb.VChannelMeta{vch: persistedActive})
		restartEnv := snpkindex.NewFakeEnvWithScheduler(t, t.TempDir(), sched)
		// Share committed manifest V2 and uploaded SSTs from the prior run's store/committer.
		restartEnv.Committer.SetManifest(vch, &snpkindex.FakeManifest{
			View:          env.Committer.ManifestForTest(vch),
			LastFlushTerm: 1,
		})
		// Copy SST bytes into restartEnv.Store.
		for _, info := range env.Committer.ManifestForTest(vch).SSTs {
			key := pkroot.SSTKey(env.Committer.ManifestForTest(vch).SSTBasePath, int64(info.ID))
			tmp := filepath.Join(t.TempDir(), sst.FileName(info.ID))
			require.NoError(t, env.Store.DownloadFile(ctx, key, tmp))
			require.NoError(t, restartEnv.Store.UploadFile(ctx, key, tmp))
		}
		restartRec := wirePKIndexCallbacks(t, restartRS, restartEnv, map[string]*streamingpb.VChannelMeta{vch: persistedActive}, 210, nil)
		require.NoError(t, restartRec.Run(ctx))

		idx := restartRec.Manager().IndexForTest(vch)
		require.NotNil(t, idx)
		require.Eventually(t, idx.Ready, 5*time.Second, time.Millisecond)

		require.NoError(t, restartRS.observeMessage(ctx, testInsertV2(vch, colID, 10, 220, 3)))
		vs, err := idx.EngineForTest().MultiGet(ctx, [][]byte{
			dedup.Int64PK(1).Encode(),
			dedup.Int64PK(2).Encode(),
			dedup.Int64PK(3).Encode(),
		})
		require.NoError(t, err)
		assert.NotNil(t, vs[0], "R_base PK=1 must survive crash restart")
		assert.NotNil(t, vs[1], "pre-activate PK=2 must survive crash restart via Manifest V2")
		assert.NotNil(t, vs[2], "post-activate PK=3 must be applied cleanly")
	})
}

func TestActivatePKIndexDurability_DropIndexMidHandoverReleasesAckHold(t *testing.T) {
	ctx := context.Background()
	const (
		pchannel = "p1"
		vch      = "v1"
		colID    = int64(1)
		indexID  = int64(201)
		cutTT    = uint64(100)
		actTT    = uint64(200)
	)
	sched := nodescheduler.New(4)
	t.Cleanup(sched.Close)
	env := snpkindex.NewFakeEnvWithScheduler(t, t.TempDir(), sched)
	env.Committer.SetAssignedTerm(1)
	uploadBaseManifestForTest(t, env, vch, colID, indexID, cutTT, map[int64]int64{1: 10})

	commitEntered := make(chan struct{}, 1)
	commitBlock := make(chan struct{})
	var blockOnce sync.Once
	unblockCommit := func() { blockOnce.Do(func() { close(commitBlock) }) }
	t.Cleanup(unblockCommit)
	env.Committer.SetCommitGate(commitEntered, commitBlock)

	rs, _, _, acks := newDurabilityStorage(t, pchannel, 1, &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(1),
		TimeTick:  1,
		Magic:     utility.RecoveryMagicRecoveryStorageV2,
	}, nil)
	scanner := newTestBackfillScanner(16)
	var abortedCalls atomic.Int32
	var markActivatedCalls atomic.Int32
	rec, err := snpkindex.Recover(ctx, env.Manager, snpkindex.RecoveryParam{
		PChannelConfig: snpkindex.PChannelConfig{
			PChannel: rs.channel,
			Seed:     1,
			OnFatal:  func(err error) { t.Errorf("unexpected pkindex fatal: %v", err) },
			VChannelState: func(v string) (snpkindex.VChannelState, bool) {
				st, ok := rs.vchannelManager.PKIndexState(v)
				if !ok {
					return snpkindex.VChannelState{}, false
				}
				return snpkindex.VChannelState{
					EverWritten:                st.EverWritten,
					PKIndex:                    st.PKIndex,
					Schema:                     st.Schema,
					VChannelCheckpointTimeTick: st.VChannelCheckpointTimeTick,
				}, true
			},
		},
		Sched: rs.nodeScheduler,
		Tail:  rs.pkindexTailLocked,
		OpenBackfillScanner: func(context.Context, string, message.MessageID) (snpkindex.BackfillScanner, error) {
			return scanner, nil
		},
		ApplyActivateOutcome: func(vchannel string, idxID int64, activateTT uint64, activateNow, deferredSecondary bool, failReason string) {
			if activateNow {
				rs.storePendingActivationHold(vchannel, idxID, activateTT, rs.currentDispatch)
				return
			}
			if rs.vchannelManager.ApplyActivatePKIndexOutcomeWithHold(
				vchannel, idxID, activateTT, false, deferredSecondary, failReason, rs.currentDispatch,
			) {
				rs.notifyPersist()
			}
		},
		MarkBackfillActivated: func(vchannel string, idxID int64, activateTT uint64) {
			markActivatedCalls.Add(1)
			hold := rs.takePendingActivationHold(vchannel, idxID, activateTT)
			changed := rs.vchannelManager.MarkBackfillActivatedWithHold(vchannel, idxID, activateTT, hold)
			if hold != nil {
				hold.Release()
			}
			if changed {
				rs.notifyPersist()
			}
		},
		OnBackfillActivationAborted: func(vchannel string, idxID int64) {
			abortedCalls.Add(1)
			if hold := rs.takePendingActivationHold(vchannel, idxID, 0); hold != nil {
				hold.Release()
			}
		},
	})
	require.NoError(t, err)
	rs.pkindex = rec
	require.NoError(t, rec.Run(ctx))

	require.NoError(t, rs.observeMessage(ctx, testCreateCollectionBroadcast(t, vch, colID, 10)))
	require.NoError(t, rs.observeMessage(ctx, testPrepareBackfillWithCutID(t, vch, colID, indexID, cutTT, 90)))
	waitAckOfType(t, acks, message.MessageTypePreparePKIndexBackfill)
	require.NoError(t, rs.observeMessage(ctx, testInsertV2(vch, colID, 10, 150, 2)))
	require.NoError(t, rs.observeMessage(ctx, newAckTestTimeTickMessage(t, 180, 180)))

	_, err = rec.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
		Vchannel: vch, CollectionId: colID, IndexId: indexID, CutTimeTick: cutTT,
	})
	require.NoError(t, err)
	scanner.ch <- testInsertV2(vch, colID, 10, 150, 2)
	scanner.ch <- newAckTestTimeTickMessage(t, 180, 180)
	require.Eventually(t, func() bool {
		resp, qerr := rec.QueryBackfillPrewarmState(ctx, &streamingpb.QueryBackfillPrewarmStateRequest{Vchannel: vch, IndexId: indexID})
		return qerr == nil && resp.GetState() == streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP
	}, 5*time.Second, time.Millisecond)

	require.NoError(t, rs.observeMessage(ctx, testActivateBroadcast(t, vch, colID, indexID, actTT, false)))
	require.NoError(t, rs.observeMessage(ctx, newAckTestTimeTickMessage(t, 205, 205)))
	select {
	case <-commitEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("handover did not enter CommitFlush")
	}
	assertNoAck(t, acks, 20*time.Millisecond)

	// Keep commitBlock BLOCKED while DropIndex is observed in a goroutine:
	// dropIndex's after(ctx) must fire OnBackfillActivationAborted BEFORE
	// r.m.DropIndex waits on idx.Close(), unblocking BOTH ActivatePKIndex and
	// DropIndex ACKs deterministically while CommitFlush is still blocked!
	dropDone := make(chan error, 1)
	go func() {
		dropDone <- rs.observeMessage(ctx, testDropIndexBroadcast(t, vch, colID, indexID, 210))
	}()

	waitAckOfType(t, acks, message.MessageTypeActivatePKIndex)
	waitAckOfType(t, acks, message.MessageTypeDropIndex)
	require.EqualValues(t, 1, abortedCalls.Load(), "OnBackfillActivationAborted must fire while handover is blocked")
	require.EqualValues(t, 0, markActivatedCalls.Load(), "MarkBackfillActivated must NOT have fired before DropIndex aborted activation")

	// Now unblock CommitFlush so idx.Close() and observeMessage(DropIndex) finish cleanly.
	unblockCommit()
	select {
	case derr := <-dropDone:
		require.NoError(t, derr)
	case <-time.After(5 * time.Second):
		t.Fatal("observeMessage(DropIndex) did not finish after unblocking CommitFlush")
	}
	require.False(t, rec.BlocksTruncate(210, walimplstest.NewTestMessageID(210)))
	st, ok := rs.vchannelManager.PKIndexState(vch)
	require.True(t, ok)
	require.Nil(t, st.PKIndex)
}

func TestActivatePKIndexDurability_AckBarrierAndDropPartitionDuringHandoverNoDeadlock(t *testing.T) {
	ctx := context.Background()
	const (
		pchannel = "p1"
		vch      = "v1"
		colID    = int64(1)
		partID   = int64(55)
		indexID  = int64(202)
		cutTT    = uint64(100)
		actTT    = uint64(200)
		snapTT   = uint64(202)
		dropTT   = uint64(205)
	)
	sched := nodescheduler.New(4)
	t.Cleanup(sched.Close)
	env := snpkindex.NewFakeEnvWithScheduler(t, t.TempDir(), sched)
	env.Committer.SetAssignedTerm(1)
	uploadBaseManifestForTest(t, env, vch, colID, indexID, cutTT, map[int64]int64{1: 10})

	commitEntered := make(chan struct{}, 2)
	commitBlock := make(chan struct{})
	var blockOnce sync.Once
	unblockCommit := func() { blockOnce.Do(func() { close(commitBlock) }) }
	t.Cleanup(unblockCommit)
	env.Committer.SetCommitGate(commitEntered, commitBlock)

	rs, cat, _, acks := newDurabilityStorage(t, pchannel, 1, &utility.WALCheckpoint{
		MessageID: walimplstest.NewTestMessageID(1),
		TimeTick:  1,
		Magic:     utility.RecoveryMagicRecoveryStorageV2,
	}, nil)
	scanner := newTestBackfillScanner(16)
	rec := wirePKIndexCallbacks(t, rs, env, nil, 1, func(context.Context, string, message.MessageID) (snpkindex.BackfillScanner, error) {
		return scanner, nil
	})
	require.NoError(t, rec.Run(ctx))

	// 1. Setup collection + partition 55 + PreparePKIndexBackfill(100) + prewarm CAUGHT_UP.
	require.NoError(t, rs.observeMessage(ctx, testCreateCollectionBroadcast(t, vch, colID, 10)))
	require.NoError(t, rs.observeMessage(ctx, testCreatePartitionBroadcast(t, vch, colID, partID, 15)))
	waitAckOfType(t, acks, message.MessageTypeCreatePartition)
	require.NoError(t, rs.observeMessage(ctx, testPrepareBackfillWithCutID(t, vch, colID, indexID, cutTT, 90)))
	waitAckOfType(t, acks, message.MessageTypePreparePKIndexBackfill)
	require.NoError(t, rs.observeMessage(ctx, testInsertV2(vch, colID, 10, 150, 2)))
	require.NoError(t, rs.observeMessage(ctx, newAckTestTimeTickMessage(t, 180, 180)))
	require.NoError(t, rs.persistDirtySnapshot(ctx, 0))

	_, err := rec.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
		Vchannel: vch, CollectionId: colID, IndexId: indexID, CutTimeTick: cutTT,
	})
	require.NoError(t, err)
	scanner.ch <- testInsertV2(vch, colID, 10, 150, 2)
	scanner.ch <- newAckTestTimeTickMessage(t, 180, 180)
	require.Eventually(t, func() bool {
		resp, qerr := rec.QueryBackfillPrewarmState(ctx, &streamingpb.QueryBackfillPrewarmStateRequest{Vchannel: vch, IndexId: indexID})
		return qerr == nil && resp.GetState() == streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP
	}, 5*time.Second, time.Millisecond)

	// 2. Observe ActivatePKIndex(200) -> CreateSnapshot(202, AckBarrier) -> DropPartition(205)
	//    all while post-activation handover is blocked on commitBlock!
	require.NoError(t, rs.observeMessage(ctx, testActivateBroadcast(t, vch, colID, indexID, actTT, false)))
	require.NoError(t, rs.observeMessage(ctx, testCreateSnapshotAckBarrierBroadcast(t, vch, colID, snapTT)))
	require.NoError(t, rs.observeMessage(ctx, testDropPartitionBroadcast(t, vch, colID, partID, dropTT)))
	require.NoError(t, rs.observeMessage(ctx, newAckTestTimeTickMessage(t, 210, 210)))

	// Verify FlushBarrier(202) is actively fencing work past 202 and handover is blocked.
	require.Equal(t, snapTT, rs.flushBarrier.AllowedUpperBound(vch))
	select {
	case <-commitEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("post-activation handover did not enter CommitFlush")
	}
	require.NoError(t, rs.persistDirtySnapshot(ctx, 0))
	assertNoAck(t, acks, 30*time.Millisecond)

	// 3. Unblock handover -> MarkBackfillActivatedWithHold mirrors State=ACTIVE into
	//    DropPartition(205)'s pre-drop snapshot! Persisting it MUST release ActivatePKIndex(200),
	//    which unblocks CreateSnapshot(202) (releasing FlushBarrier(202)), which lets
	//    DropPartition(205)'s L0 materialization & CompleteDrop finish with zero deadlock!
	unblockCommit()
	require.Eventually(t, func() bool {
		st, ok := rs.vchannelManager.PKIndexState(vch)
		return ok && st.PKIndex != nil && st.PKIndex.GetState() == streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_ACTIVE
	}, 5*time.Second, time.Millisecond)

	require.NoError(t, rs.persistDirtySnapshot(ctx, 0))
	preDropMeta := cat.metaOf(vch)
	require.NotNil(t, preDropMeta)
	require.Equal(t, streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_ACTIVE, preDropMeta.GetCollectionInfo().GetPkIndex().GetState())

	actAck := waitAckOfType(t, acks, message.MessageTypeActivatePKIndex)
	res := &pkindexpb.ActivatePKIndexAckResult{}
	require.NoError(t, actAck.extra.UnmarshalTo(res))
	require.Equal(t, pkindexpb.ActivatePKIndexAckResult_ACTIVATED, res.GetOutcome())

	waitAckOfType(t, acks, message.MessageTypeCreateSnapshot)
	waitAckOfType(t, acks, message.MessageTypeDropPartition)

	// Final persist captures tombstoned partition 55 alongside ACTIVE PKIndex.
	require.NoError(t, rs.persistDirtySnapshot(ctx, 0))
	finalMeta := cat.metaOf(vch)
	require.NotNil(t, finalMeta)
	require.Equal(t, streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_ACTIVE, finalMeta.GetCollectionInfo().GetPkIndex().GetState())
	foundTombstoned := false
	for _, p := range finalMeta.GetCollectionInfo().GetPartitions() {
		if p.GetPartitionId() == partID {
			require.Equal(t, streamingpb.PartitionState_PARTITION_STATE_TOMBSTONED, p.GetState())
			foundTombstoned = true
		}
	}
	require.True(t, foundTombstoned, "dropped partition 55 must reach TOMBSTONED once FlushBarrier releases")
}

func TestBackfillPin_DecouplesRecoveryTailFromPhysicalTruncation(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name              string
		deferredSecondary bool
	}{
		{name: "primary backfilling", deferredSecondary: false},
		{name: "CDC secondary deferred activation", deferredSecondary: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const (
				pchannel = "p1"
				vch      = "v1"
				colID    = int64(1)
				indexID  = int64(300)
				cutTT    = uint64(100)
				cutMsgID = int64(80) // CutMessageID < T_cut!
			)
			sched := nodescheduler.New(4)
			t.Cleanup(sched.Close)
			env := snpkindex.NewFakeEnvWithScheduler(t, t.TempDir(), sched)
			env.Committer.SetAssignedTerm(1)
			uploadBaseManifestForTest(t, env, vch, colID, indexID, cutTT, map[int64]int64{1: 10})

			limiter := &recordingRecoveryTailRateLimiter{}
			rs, _, trunc, acks := newDurabilityStorage(t, pchannel, 1, &utility.WALCheckpoint{
				MessageID: walimplstest.NewTestMessageID(1),
				TimeTick:  1,
				Magic:     utility.RecoveryMagicRecoveryStorageV2,
			}, nil, WithRecoveryTailRateLimiter(limiter))
			// Configure tight tail watermarks so stalling WALCheckpoint would immediately trigger EnterRejectMode.
			rs.tailController = newRecoveryTailController(&config{
				tailLowWatermarkBytes:  128,
				tailSoftWatermarkBytes: 256,
				tailHighWatermarkBytes: 512,
				flushSizeBytes:         256,
			}, limiter, rs.metrics)

			scanner := newTestBackfillScanner(64)
			rec := wirePKIndexCallbacks(t, rs, env, nil, 1, func(context.Context, string, message.MessageID) (snpkindex.BackfillScanner, error) {
				return scanner, nil
			})
			require.NoError(t, rec.Run(ctx))

			// Before PreparePKIndexBackfill, physical Truncate proceeds at cp(tt=70, msgID=70).
			require.NoError(t, rs.observeMessage(ctx, testCreateCollectionBroadcast(t, vch, colID, 10)))
			require.NoError(t, rs.observeMessage(ctx, newAckTestTimeTickMessage(t, 70, 70)))
			require.NoError(t, rs.persistDirtySnapshot(ctx, 0))
			require.Len(t, trunc.list(), 1, "checkpoint before T_cut/CutMessageID must truncate normally")

			// PreparePKIndexBackfill(100, cutMsgID=80).
			require.NoError(t, rs.observeMessage(ctx, testPrepareBackfillWithCutID(t, vch, colID, indexID, cutTT, cutMsgID)))
			waitAckOfType(t, acks, message.MessageTypePreparePKIndexBackfill)

			// Verify simpleTruncateCheckpoint directly blocks cp(tt=90, msgID=80) where tt < T_cut but msgID >= CutMessageID!
			rs.simpleTruncateCheckpoint(ctx, &WALCheckpoint{TimeTick: 90, MessageID: walimplstest.NewTestMessageID(80)})
			require.Len(t, trunc.list(), 1, "msgID >= CutMessageID must block physical truncate even when cpTT < T_cut")

			if tc.deferredSecondary {
				// Replicated ActivatePKIndex(120) defers promotion on secondary.
				require.NoError(t, rs.observeMessage(ctx, testActivateBroadcast(t, vch, colID, indexID, 120, true)))
				require.NoError(t, rs.persistDirtySnapshot(ctx, 0))
				waitAckOfType(t, acks, message.MessageTypeActivatePKIndex)
			}

			// Ingest >5x tailHighWatermarkBytes of WAL messages while BackfillPin is active,
			// persisting checkpoints periodically. Because BackfillPin no longer clamps LastAcked(),
			// WALCheckpoint advances freely and recoveryTailController NEVER enters RejectMode!
			for i := 0; i < 20; i++ {
				tt := uint64(130 + i*10)
				msg := newAckTestTimeTickMessage(t, tt, int64(tt))
				require.NoError(t, rs.observeMessage(ctx, msg))
				require.Eventually(t, func() bool {
					return rs.ackTracker.CompletedPoint().TimeTick >= tt
				}, 5*time.Second, time.Millisecond)
				require.NoError(t, rs.persistDirtySnapshot(ctx, 0))
			}

			require.GreaterOrEqual(t, rs.GetCheckpoint(ctx).TimeTick, uint64(320),
				"WALCheckpoint must advance freely past T_cut during long-running backfill")
			actions, _ := limiter.snapshot()
			for _, act := range actions {
				assert.NotEqual(t, recoveryTailActionReject, act,
					"active BackfillPin must NEVER push recoveryTailController into RejectMode")
			}
			require.Len(t, trunc.list(), 1,
				"physical WAL Truncate must remain blocked throughout BACKFILLING even while WALCheckpoint advances")

			// Now finish prewarm + activation + handover -> physical Truncate must resume!
			_, err := rec.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
				Vchannel: vch, CollectionId: colID, IndexId: indexID, CutTimeTick: cutTT,
			})
			require.NoError(t, err)
			scanner.ch <- newAckTestTimeTickMessage(t, 320, 320)

			if !tc.deferredSecondary {
				require.Eventually(t, func() bool {
					resp, qerr := rec.QueryBackfillPrewarmState(ctx, &streamingpb.QueryBackfillPrewarmStateRequest{Vchannel: vch, IndexId: indexID})
					return qerr == nil && resp.GetState() == streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP
				}, 5*time.Second, time.Millisecond)
				require.NoError(t, rs.observeMessage(ctx, testActivateBroadcast(t, vch, colID, indexID, 330, false)))
				require.NoError(t, rs.observeMessage(ctx, newAckTestTimeTickMessage(t, 340, 340)))
			}

			require.Eventually(t, func() bool {
				st, ok := rs.vchannelManager.PKIndexState(vch)
				return ok && st.PKIndex != nil && st.PKIndex.GetState() == streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_ACTIVE
			}, 5*time.Second, time.Millisecond)
			require.NoError(t, rs.persistDirtySnapshot(ctx, 0))
			if !tc.deferredSecondary {
				waitAckOfType(t, acks, message.MessageTypeActivatePKIndex)
			}

			require.NoError(t, rs.observeMessage(ctx, newAckTestTimeTickMessage(t, 350, 350)))
			require.Eventually(t, func() bool {
				return rs.ackTracker.CompletedPoint().TimeTick >= 350
			}, 5*time.Second, time.Millisecond)
			require.NoError(t, rs.persistDirtySnapshot(ctx, 0))
			require.Greater(t, len(trunc.list()), 1, "physical WAL truncation must resume once post-activation handover commits")
		})
	}
}
