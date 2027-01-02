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
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	pkroot "github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/codec"
	"github.com/milvus-io/milvus/internal/pkindex/dedup"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

type fakeBackfillScanner struct {
	ch        chan message.ImmutableMessage
	err       error
	closeOnce sync.Once
	closed    chan struct{}
}

func newFakeBackfillScanner(buf int) *fakeBackfillScanner {
	return &fakeBackfillScanner{
		ch:     make(chan message.ImmutableMessage, buf),
		closed: make(chan struct{}),
	}
}

func (s *fakeBackfillScanner) Chan() <-chan message.ImmutableMessage { return s.ch }
func (s *fakeBackfillScanner) Error() error                          { return s.err }
func (s *fakeBackfillScanner) Close() error {
	s.closeOnce.Do(func() {
		close(s.closed)
	})
	return nil
}

func bfSchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name: "bf_col",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
	}
}

func bfImm(m message.MutableMessage, tt uint64) message.ImmutableMessage {
	return m.WithTimeTick(tt).
		WithLastConfirmed(walimplstest.NewTestMessageID(int64(tt))).
		IntoImmutableMessage(walimplstest.NewTestMessageID(int64(tt)))
}

func bfPrepareMsg(vch string, colID, indexID int64, tt uint64, cutID int64) message.ImmutableMessage {
	return message.NewPreparePKIndexBackfillMessageBuilderV2().
		WithVChannel(vch).
		WithHeader(&message.PreparePKIndexBackfillMessageHeader{
			DbId:         1,
			CollectionId: colID,
			FieldId:      100,
			IndexId:      indexID,
			JobId:        99,
		}).
		WithBody(&message.PreparePKIndexBackfillMessageBody{}).
		MustBuildMutable().
		WithTimeTick(tt).
		WithLastConfirmed(walimplstest.NewTestMessageID(cutID)).
		IntoImmutableMessage(walimplstest.NewTestMessageID(int64(tt)))
}

func bfActivateMsg(vch string, colID, indexID int64, tt uint64, replicated bool) message.ImmutableMessage {
	m := message.NewActivatePKIndexMessageBuilderV2().
		WithVChannel(vch).
		WithHeader(&message.ActivatePKIndexMessageHeader{
			DbId:         1,
			CollectionId: colID,
			FieldId:      100,
			IndexId:      indexID,
			JobId:        99,
		}).
		WithBody(&message.ActivatePKIndexMessageBody{}).
		MustBuildMutable()
	if replicated {
		m = m.WithReplicateHeader(&message.ReplicateHeader{
			ClusterID:              "primary",
			MessageID:              walimplstest.NewTestMessageID(int64(tt)),
			LastConfirmedMessageID: walimplstest.NewTestMessageID(int64(tt)),
			TimeTick:               tt,
			VChannel:               vch,
		})
	}
	return bfImm(m, tt)
}

func bfInsertV2Msg(vch string, colID, partID int64, tt uint64, pks ...int64) message.ImmutableMessage {
	rowIDs := make([]int64, len(pks))
	for i := range pks {
		rowIDs[i] = int64(10000 + i)
	}
	return bfImm(message.NewInsertMessageBuilderV2().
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
		MustBuildMutable(), tt)
}

func bfUpsertV2Msg(vch string, colID, partID int64, tt uint64, pks []int64, effects []*messagespb.UpsertDeleteEffect) message.ImmutableMessage {
	rowIDs := make([]int64, len(pks))
	for i := range pks {
		rowIDs[i] = int64(20000 + i)
	}
	return bfImm(message.NewUpsertMessageBuilderV2().
		WithVChannel(vch).
		WithHeader(&message.UpsertMessageHeader{
			CollectionId:  colID,
			Partitions:    []*message.PartitionSegmentAssignment{{PartitionId: partID, Rows: uint64(len(pks))}},
			SchemaVersion: proto.Int32(0),
		}).
		WithBody(&message.UpsertMessageBody{
			Rows: &message.InsertRows{
				PrimaryKeys:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: pks}}},
				RowIdsEncoding: &message.InsertRows_RowIds{RowIds: &schemapb.LongArray{Data: rowIDs}},
			},
			DeleteEffects: effects,
		}).
		MustBuildMutable(), tt)
}

func bfDeleteMsg(vch string, colID, partID int64, tt uint64, pks ...int64) message.ImmutableMessage {
	return bfImm(message.NewDeleteMessageBuilderV1().
		WithVChannel(vch).
		WithHeader(&message.DeleteMessageHeader{CollectionId: colID, Rows: uint64(len(pks))}).
		WithBody(&msgpb.DeleteRequest{
			CollectionID: colID,
			PartitionID:  partID,
			NumRows:      int64(len(pks)),
			PrimaryKeys:  &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: pks}}},
		}).
		MustBuildMutable(), tt)
}

func bfExprDeleteMsg(vch string, colID int64, tt uint64) message.ImmutableMessage {
	return bfImm(message.NewDeleteMessageBuilderV1().
		WithVChannel(vch).
		WithHeader(&message.DeleteMessageHeader{CollectionId: colID}).
		WithBody(&msgpb.DeleteRequest{
			CollectionID:       colID,
			PartitionID:        common.AllPartitionsID,
			SerializedExprPlan: []byte("expr-plan"),
		}).
		MustBuildMutable(), tt)
}

func bfTruncateMsg(vch string, colID int64, tt uint64) message.ImmutableMessage {
	return bfImm(message.NewTruncateCollectionMessageBuilderV2().
		WithVChannel(vch).
		WithHeader(&message.TruncateCollectionMessageHeader{CollectionId: colID}).
		WithBody(&message.TruncateCollectionMessageBody{}).
		MustBuildMutable(), tt)
}

func bfDropIndexMsg(vch string, colID int64, tt uint64, indexIDs ...int64) message.ImmutableMessage {
	return bfImm(message.NewDropIndexMessageBuilderV2().
		WithVChannel(vch).
		WithHeader(&message.DropIndexMessageHeader{
			CollectionId: colID,
			IndexIds:     indexIDs,
			IndexType:    common.KVIndexType,
		}).
		WithBody(&message.DropIndexMessageBody{}).
		MustBuildMutable(), tt)
}

func bfDropCollectionMsg(vch string, colID int64, tt uint64) message.ImmutableMessage {
	return bfImm(message.NewDropCollectionMessageBuilderV1().
		WithVChannel(vch).
		WithHeader(&message.DropCollectionMessageHeader{CollectionId: colID}).
		WithBody(&msgpb.DropCollectionRequest{CollectionID: colID}).
		MustBuildMutable(), tt)
}

func bfTimeTickMsg(tt uint64) message.ImmutableMessage {
	return bfImm(message.NewTimeTickMessageBuilderV1().
		WithHeader(&message.TimeTickMessageHeader{}).
		WithBody(&msgpb.TimeTickMsg{Base: &commonpb.MsgBase{MsgType: commonpb.MsgType_TimeTick, Timestamp: tt}}).
		WithAllVChannel().
		MustBuildMutable(), tt)
}

func bfTxnMsg(t *testing.T, vch string, colID int64, tt uint64) message.ImmutableMessage {
	t.Helper()
	txnCtx := message.TxnContext{TxnID: 42, Keepalive: time.Minute}
	begin := message.NewBeginTxnMessageBuilderV2().WithVChannel(vch).
		WithHeader(&message.BeginTxnMessageHeader{}).WithBody(&message.BeginTxnMessageBody{}).
		MustBuildMutable().WithTimeTick(tt - 1).WithLastConfirmed(walimplstest.NewTestMessageID(int64(tt - 1))).
		WithTxnContext(txnCtx).IntoImmutableMessage(walimplstest.NewTestMessageID(int64(tt*10 + 1)))
	body := message.NewInsertMessageBuilderV2().WithVChannel(vch).
		WithHeader(&message.InsertMessageHeaderV2{
			CollectionId:  colID,
			Partitions:    []*message.PartitionSegmentAssignment{{PartitionId: 10, Rows: 1}},
			SchemaVersion: proto.Int32(0),
		}).
		WithBody(&message.InsertMessageBody{
			Rows: &message.InsertRows{
				PrimaryKeys:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{777}}}},
				RowIdsEncoding: &message.InsertRows_RowIds{RowIds: &schemapb.LongArray{Data: []int64{1}}},
			},
		}).
		MustBuildMutable().WithTimeTick(tt - 1).WithLastConfirmed(walimplstest.NewTestMessageID(int64(tt - 1))).
		WithTxnContext(txnCtx).IntoImmutableMessage(walimplstest.NewTestMessageID(int64(tt*10 + 2)))
	commit := message.NewCommitTxnMessageBuilderV2().WithVChannel(vch).
		WithHeader(&message.CommitTxnMessageHeader{}).WithBody(&message.CommitTxnMessageBody{}).
		MustBuildMutable().WithTimeTick(tt).WithLastConfirmed(walimplstest.NewTestMessageID(int64(tt))).
		WithTxnContext(txnCtx).IntoImmutableMessage(walimplstest.NewTestMessageID(int64(tt*10 + 3)))
	txn, err := message.NewImmutableTxnMessageBuilder(message.MustAsImmutableBeginTxnMessageV2(begin)).
		Add(body).Build(message.MustAsImmutableCommitTxnMessageV2(commit))
	require.NoError(t, err)
	return txn
}

// buildBaseManifest uploads one Run-1 SST containing entries (pk -> partID, sorted by pk)
// into env.store and installs Version=1 at cutTT in env.client.
func buildBaseManifest(t *testing.T, env *testEnv, vch string, colID, indexID int64, cutTT uint64, entries map[int64]int64) ManifestView {
	t.Helper()
	basePath := pkroot.SSTBasePath(testStorageRoot, colID, indexID, vch)
	var ssts []sst.Info
	if len(entries) > 0 {
		// Sort keys in ascending encoded order.
		pks := make([]int64, 0, len(entries))
		for pk := range entries {
			pks = append(pks, pk)
		}
		for i := 0; i < len(pks); i++ {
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
		localPath := filepath.Join(dir, sst.FileName(sstID))
		require.NoError(t, env.store.UploadFile(context.Background(), pkroot.SSTKey(basePath, int64(sstID)), localPath))
		ssts = append(ssts, info)
	}
	view := ManifestView{
		Version:            1,
		SSTBasePath:        basePath,
		CheckpointTimeTick: cutTT,
		SSTs:               ssts,
	}
	env.client.SetManifest(vch, &FakeManifest{
		View:          view,
		LastFlushTerm: 0,
	})
	return view
}

// statefulVChannelTracker mimics VChannelView metadata for pkindex.Recovery tests.
type statefulVChannelTracker struct {
	mu                sync.Mutex
	states            map[string]VChannelState
	applyCalls        int
	markActivatedCall int
	persistNotifies   int
}

func newStatefulVChannelTracker(vch string) *statefulVChannelTracker {
	return &statefulVChannelTracker{
		states: map[string]VChannelState{
			vch: {
				EverWritten:                streamingpb.VChannelWriteHistory_VCHANNEL_WRITE_HISTORY_WRITTEN,
				Schema:                     bfSchema(),
				VChannelCheckpointTimeTick: 1,
			},
		},
	}
}

func (s *statefulVChannelTracker) get(vch string) (VChannelState, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.states[vch]
	if !ok {
		return VChannelState{}, false
	}
	if st.PKIndex != nil {
		st.PKIndex = proto.Clone(st.PKIndex).(*streamingpb.PKIndexOfVChannel)
	}
	return st, true
}

func (s *statefulVChannelTracker) setPrepared(vch string, indexID int64, cutTT uint64, cutMsgID int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.states[vch]
	st.PKIndex = &streamingpb.PKIndexOfVChannel{
		IndexId:            indexID,
		FieldId:            100,
		CheckpointTimeTick: cutTT,
		State:              streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_BACKFILLING,
		CutMessageId:       message.MustMarshalMessageID(walimplstest.NewTestMessageID(cutMsgID)),
	}
	st.VChannelCheckpointTimeTick = cutTT
	s.states[vch] = st
}

func (s *statefulVChannelTracker) applyActivate(vch string, indexID int64, activateTT uint64, activateNow, deferredSecondary bool, _ string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.applyCalls++
	st := s.states[vch]
	switch {
	case activateNow:
		if st.PKIndex != nil && st.PKIndex.GetIndexId() == indexID {
			st.PKIndex.State = streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_ACTIVE
			st.PKIndex.ActivateTimeTick = activateTT
			st.PKIndex.CutMessageId = nil
		}
	case deferredSecondary:
		if st.PKIndex != nil && st.PKIndex.GetIndexId() == indexID {
			st.PKIndex.ActivateTimeTick = activateTT
		}
	default:
		if st.PKIndex != nil && st.PKIndex.GetIndexId() == indexID {
			st.PKIndex = nil
		}
	}
	st.VChannelCheckpointTimeTick = activateTT
	s.states[vch] = st
	s.persistNotifies++
}

func (s *statefulVChannelTracker) markActivated(vch string, indexID int64, activateTT uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.markActivatedCall++
	st := s.states[vch]
	if st.PKIndex == nil || st.PKIndex.GetIndexId() != indexID ||
		st.PKIndex.GetState() != streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_BACKFILLING {
		return
	}
	if st.PKIndex.GetActivateTimeTick() == 0 {
		if activateTT == 0 {
			return
		}
		st.PKIndex.ActivateTimeTick = activateTT
	}
	if activateTT > st.VChannelCheckpointTimeTick {
		st.VChannelCheckpointTimeTick = activateTT
	}
	st.PKIndex.State = streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_ACTIVE
	st.PKIndex.CutMessageId = nil
	s.states[vch] = st
	s.persistNotifies++
}

func waitPrewarmState(t *testing.T, rec *Recovery, vch string, indexID int64, want streamingpb.BackfillPrewarmState) *streamingpb.QueryBackfillPrewarmStateResponse {
	t.Helper()
	var resp *streamingpb.QueryBackfillPrewarmStateResponse
	require.Eventually(t, func() bool {
		var err error
		resp, err = rec.QueryBackfillPrewarmState(context.Background(), &streamingpb.QueryBackfillPrewarmStateRequest{
			Vchannel: vch,
			IndexId:  indexID,
		})
		require.NoError(t, err)
		return resp.GetState() == want
	}, waitTimeout, time.Millisecond)
	return resp
}

func TestBackfillPin_HoldsLastAckedOnFreshPChannel(t *testing.T) {
	env := newTestEnv(t, syncScheduler{})
	ch := env.channel(50)
	// No active index and no backfill pin -> math.MaxUint64.
	require.EqualValues(t, uint64(math.MaxUint64), ch.LastAcked())
	require.False(t, ch.BlocksTruncate(100, walimplstest.NewTestMessageID(100)))

	// Register pin at T_cut=100 with CutMessageID=80 (< T_cut) on a fresh PChannel (!hadIndex).
	ch.SetBackfillPin("v_a", BackfillPin{
		CollectionID: 1,
		IndexID:      10,
		CutTimeTick:  100,
		CutMessageID: walimplstest.NewTestMessageID(80),
	})
	ch.ObserveTimeTick(200, WALTailSnapshot{CompletedTimeTick: 180})
	// BackfillPin must NOT clamp LastAcked so WALCheckpoint and recovery tail advance freely.
	require.EqualValues(t, uint64(math.MaxUint64), ch.LastAcked())
	require.EqualValues(t, uint64(math.MaxUint64), ch.lastAckedReadOnly())
	require.False(t, ch.holdsCheckpointBack(WALTailSnapshot{CompletedTimeTick: 180}),
		"backfill pin alone must not trigger holdsCheckpointBack stall")

	// Physical WAL truncation MUST be blocked at both >= T_cut and >= CutMessageID (including CutMessageID < T_cut).
	require.False(t, ch.BlocksTruncate(90, walimplstest.NewTestMessageID(79)))
	require.True(t, ch.BlocksTruncate(90, walimplstest.NewTestMessageID(80)), "cpMsgID >= CutMessageID must block truncate even when cpTT < T_cut")
	require.True(t, ch.BlocksTruncate(100, walimplstest.NewTestMessageID(79)), "cpTT >= T_cut must block truncate")
	require.True(t, ch.BlocksTruncate(150, walimplstest.NewTestMessageID(150)))

	// Add an unrelated active dirty index on v_b whose committed TT (190) >= CompletedTimeTick (180).
	b := env.add(ch, "v_b")
	b.lastCommitted.Store(190)
	b.markDirty()
	ch.trackDirty(b)
	require.EqualValues(t, 190, ch.LastAcked(), "unrelated dirty index determines LastAcked without backfill pin clamp")
	require.False(t, ch.holdsCheckpointBack(WALTailSnapshot{CompletedTimeTick: 180}),
		"backfill pin on v_a must not cause spurious stall handover on unrelated dirty v_b")
	require.True(t, ch.holdsCheckpointBack(WALTailSnapshot{CompletedTimeTick: 195}),
		"real dirty lag on v_b still reports holdsCheckpointBack")
}

func TestRecover_BackfillingStateOpensZeroEngines(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, syncScheduler{})
	const vch = "p0_1v0"
	cutMsgID := walimplstest.NewTestMessageID(77)

	metas := map[string]*streamingpb.VChannelMeta{
		vch: {
			Vchannel:           vch,
			State:              streamingpb.VChannelState_VCHANNEL_STATE_NORMAL,
			CheckpointTimeTick: 100,
			CollectionInfo: &streamingpb.CollectionInfoOfVChannel{
				CollectionId: 1,
				EverWritten:  streamingpb.VChannelWriteHistory_VCHANNEL_WRITE_HISTORY_WRITTEN,
				Schemas:      []*streamingpb.CollectionSchemaOfVChannel{{Schema: bfSchema()}},
				PkIndex: &streamingpb.PKIndexOfVChannel{
					IndexId:            200,
					FieldId:            100,
					CheckpointTimeTick: 100,
					State:              streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_BACKFILLING,
					CutMessageId:       message.MustMarshalMessageID(cutMsgID),
				},
			},
		},
	}

	rec, err := Recover(ctx, env.mgr, RecoveryParam{
		PChannelConfig: PChannelConfig{
			PChannel: types.PChannelInfo{Name: "p0", Term: testTerm},
			Seed:     99,
		},
		Metas: metas,
	})
	require.NoError(t, err)
	require.NoError(t, rec.Run(ctx))
	defer rec.Close(ctx)

	// Zero active engines opened, zero Lookup exposure, zero manifest lookups.
	dec, _, err := rec.Manager().Lookup(vch)
	require.NoError(t, err)
	require.Nil(t, dec)
	idx, err := rec.Manager().IndexOf(vch)
	require.NoError(t, err)
	require.Nil(t, idx)
	require.Empty(t, env.client.lookups)

	// Backfill pin restored with cut_message_id: leaves LastAcked unblocked
	// while blocking physical WAL truncation at >= T_cut or >= cut_message_id.
	pin, ok := rec.Manager().BackfillPinOf(vch)
	require.True(t, ok)
	require.Equal(t, int64(200), pin.IndexID)
	require.Equal(t, uint64(100), pin.CutTimeTick)
	require.True(t, pin.CutMessageID.EQ(cutMsgID))
	rec.ObserveMessage(ctx, bfTimeTickMsg(150))
	require.EqualValues(t, uint64(math.MaxUint64), rec.LastAcked())
	require.False(t, rec.BlocksTruncate(90, walimplstest.NewTestMessageID(76)))
	require.True(t, rec.BlocksTruncate(90, cutMsgID))
	require.True(t, rec.BlocksTruncate(100, walimplstest.NewTestMessageID(50)))

	// QueryBackfillPrewarmState reports NOT_STARTED before StartBackfillPrewarm.
	qResp, err := rec.QueryBackfillPrewarmState(ctx, &streamingpb.QueryBackfillPrewarmStateRequest{
		Vchannel: vch,
		IndexId:  200,
	})
	require.NoError(t, err)
	require.Equal(t, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_NOT_STARTED, qResp.GetState())
	require.EqualValues(t, 100, qResp.GetReplayedTimeTick())
}

func TestBackfillPrewarm_TwoPhaseStagingBufferHandoff(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, syncScheduler{})
	const (
		vch     = "p0_1v0"
		colID   = int64(1)
		indexID = int64(201)
		cutTT   = uint64(100)
	)
	buildBaseManifest(t, env, vch, colID, indexID, cutTT, map[int64]int64{1: 10})
	tracker := newStatefulVChannelTracker(vch)
	scanner := newFakeBackfillScanner(16)

	rec, err := Recover(ctx, env.mgr, RecoveryParam{
		PChannelConfig: PChannelConfig{
			PChannel:      types.PChannelInfo{Name: "p0", Term: testTerm},
			Seed:          90,
			VChannelState: tracker.get,
		},
		OpenBackfillScanner: func(context.Context, string, message.MessageID) (BackfillScanner, error) {
			return scanner, nil
		},
		ApplyActivateOutcome: tracker.applyActivate,
	})
	require.NoError(t, err)
	require.NoError(t, rec.Run(ctx))
	defer rec.Close(ctx)

	// Prepare at T_cut=100, live observe advances to 120.
	tracker.setPrepared(vch, indexID, cutTT, 99)
	rec.ObserveMessage(ctx, bfPrepareMsg(vch, colID, indexID, cutTT, 99))
	rec.ObserveMessage(ctx, bfTimeTickMsg(120))

	resp, err := rec.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
		Vchannel:     vch,
		CollectionId: colID,
		IndexId:      indexID,
		CutTimeTick:  cutTT,
	})
	require.NoError(t, err)
	require.Equal(t, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_LOADING_BASE, resp.GetState())

	// Wait until Phase 1 sets handoffTT=120.
	require.Eventually(t, func() bool {
		rec.mu.Lock()
		defer rec.mu.Unlock()
		s := rec.prewarms[vch]
		return s != nil && s.handoffTT == 120
	}, waitTimeout, time.Millisecond)

	// Concurrent live writes arrive with tt > handoffTT (120) while Phase 2 is still draining scanner!
	rec.ObserveMessage(ctx, bfInsertV2Msg(vch, colID, 10, 125, 3))
	rec.ObserveMessage(ctx, bfInsertV2Msg(vch, colID, 10, 130, 4))

	// Feed scanner messages <= handoffTT (110) and barrier at 120.
	scanner.ch <- bfInsertV2Msg(vch, colID, 10, 110, 2)
	scanner.ch <- bfTimeTickMsg(120)

	qResp := waitPrewarmState(t, rec, vch, indexID, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP)
	require.EqualValues(t, 130, qResp.GetReplayedTimeTick())

	// Additional live message after attachedLive=true.
	rec.ObserveMessage(ctx, bfInsertV2Msg(vch, colID, 10, 135, 5))

	// Activate at T_activate=140.
	if after := rec.ObserveMessage(ctx, bfActivateMsg(vch, colID, indexID, 140, false)); after != nil {
		after(ctx)
	}
	outcome, _, ok := rec.TakeActivateOutcome(vch, indexID, 140)
	require.True(t, ok)
	require.Equal(t, pkindexpb.ActivatePKIndexAckResult_ACTIVATED, outcome)

	// Verify active engine holds R_base (1) + scanner (2) + staging (3, 4) + live (5).
	activeIdx, err := rec.Manager().IndexOf(vch)
	require.NoError(t, err)
	require.NotNil(t, activeIdx)
	require.True(t, activeIdx.Ready())
	require.EqualValues(t, cutTT, activeIdx.EnableTimeTick())
	require.EqualValues(t, 140, activeIdx.ActivateTimeTick())
	for _, pk := range []int64{1, 2, 3, 4, 5} {
		require.Equal(t, int64(10), partitionOf(t, activeIdx, pk), "pk %d must be present", pk)
	}
	require.False(t, rec.Manager().HasBackfillPin(vch))
}

func TestBackfillPrewarm_HandoffSkipsAlreadyReplayedLiveMessages(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, syncScheduler{})
	const (
		vch     = "p0_1v0"
		colID   = int64(1)
		indexID = int64(202)
		cutTT   = uint64(100)
	)
	buildBaseManifest(t, env, vch, colID, indexID, cutTT, nil)
	tracker := newStatefulVChannelTracker(vch)
	scanner := newFakeBackfillScanner(16)

	rec, err := Recover(ctx, env.mgr, RecoveryParam{
		PChannelConfig: PChannelConfig{
			PChannel:      types.PChannelInfo{Name: "p0", Term: testTerm},
			Seed:          90,
			VChannelState: tracker.get,
		},
		OpenBackfillScanner: func(context.Context, string, message.MessageID) (BackfillScanner, error) {
			return scanner, nil
		},
		ApplyActivateOutcome: tracker.applyActivate,
	})
	require.NoError(t, err)
	require.NoError(t, rec.Run(ctx))
	defer rec.Close(ctx)

	tracker.setPrepared(vch, indexID, cutTT, 99)
	rec.ObserveMessage(ctx, bfPrepareMsg(vch, colID, indexID, cutTT, 99))
	// Volatile TimeTick advances ObservedTimeTick to 200 ahead of runLiveScanner's DML delivery!
	rec.ObserveVolatileTimeTick(200)

	_, err = rec.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
		Vchannel: vch, CollectionId: colID, IndexId: indexID, CutTimeTick: cutTT,
	})
	require.NoError(t, err)

	// Independent scanner replays DML(150, PK=50) and confirms 200 -> attachedLive=true with replayedTT=200.
	scanner.ch <- bfInsertV2Msg(vch, colID, 10, 150, 50)
	scanner.ch <- bfTimeTickMsg(200)
	waitPrewarmState(t, rec, vch, indexID, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP)

	// Now lagging runLiveScanner delivers the ALREADY-REPLAYED DML(150, PK=50) and a new DML(210, PK=60).
	rec.ObserveMessage(ctx, bfInsertV2Msg(vch, colID, 10, 150, 50))
	rec.ObserveMessage(ctx, bfInsertV2Msg(vch, colID, 10, 210, 60))

	// Must NOT fail with false DUPLICATE_PK!
	qResp, err := rec.QueryBackfillPrewarmState(ctx, &streamingpb.QueryBackfillPrewarmStateRequest{Vchannel: vch, IndexId: indexID})
	require.NoError(t, err)
	require.Equal(t, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP, qResp.GetState())

	rec.ObserveMessage(ctx, bfActivateMsg(vch, colID, indexID, 220, false))
	outcome, _, ok := rec.TakeActivateOutcome(vch, indexID, 220)
	require.True(t, ok)
	require.Equal(t, pkindexpb.ActivatePKIndexAckResult_ACTIVATED, outcome)
	activeIdx, err := rec.Manager().IndexOf(vch)
	require.NoError(t, err)
	require.Equal(t, int64(10), partitionOf(t, activeIdx, 50))
	require.Equal(t, int64(10), partitionOf(t, activeIdx, 60))
}

func TestBackfillPrewarm_Phase2IdleChannelNoStall(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, syncScheduler{})
	const (
		vch     = "p0_1v0"
		colID   = int64(1)
		indexID = int64(203)
	)
	// Use real physical timestamps separated by 5 seconds (> 100ms handoff window)
	// so Phase 1 runs first, scanner receives a single barrier at liveTT, and
	// Phase 2 must immediately exit without waiting for a second barrier.
	base := time.Now().Add(-10 * time.Second)
	cutTT := tsoutil.ComposeTSByTime(base)
	liveTT := tsoutil.ComposeTSByTime(base.Add(5 * time.Second))

	buildBaseManifest(t, env, vch, colID, indexID, cutTT, nil)
	tracker := newStatefulVChannelTracker(vch)
	scanner := newFakeBackfillScanner(4)

	rec, err := Recover(ctx, env.mgr, RecoveryParam{
		PChannelConfig: PChannelConfig{
			PChannel:      types.PChannelInfo{Name: "p0", Term: testTerm},
			Seed:          cutTT - 1,
			VChannelState: tracker.get,
		},
		OpenBackfillScanner: func(context.Context, string, message.MessageID) (BackfillScanner, error) {
			return scanner, nil
		},
		ApplyActivateOutcome: tracker.applyActivate,
	})
	require.NoError(t, err)
	require.NoError(t, rec.Run(ctx))
	defer rec.Close(ctx)

	tracker.setPrepared(vch, indexID, cutTT, 1)
	rec.ObserveMessage(ctx, bfPrepareMsg(vch, colID, indexID, cutTT, 1))
	rec.ObserveMessage(ctx, bfTimeTickMsg(liveTT))

	_, err = rec.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
		Vchannel: vch, CollectionId: colID, IndexId: indexID, CutTimeTick: cutTT,
	})
	require.NoError(t, err)

	// Send ONLY ONE confirm barrier at liveTT (channel then stays completely idle).
	scanner.ch <- bfTimeTickMsg(liveTT)

	qResp := waitPrewarmState(t, rec, vch, indexID, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP)
	require.Equal(t, liveTT, qResp.GetReplayedTimeTick())
	select {
	case <-scanner.closed:
	case <-time.After(waitTimeout):
		t.Fatal("scanner was not closed after idle-channel Phase 2 fast path")
	}
}

func TestBackfillPrewarm_StagingBufferTruncateAndCap(t *testing.T) {
	t.Run("TruncateCollection during handoff is staged and applied in order", func(t *testing.T) {
		ctx := context.Background()
		env := newTestEnv(t, syncScheduler{})
		const (
			vch     = "p0_1v0"
			colID   = int64(1)
			indexID = int64(204)
			cutTT   = uint64(100)
		)
		buildBaseManifest(t, env, vch, colID, indexID, cutTT, map[int64]int64{1: 10})
		tracker := newStatefulVChannelTracker(vch)
		scanner := newFakeBackfillScanner(16)

		rec, err := Recover(ctx, env.mgr, RecoveryParam{
			PChannelConfig: PChannelConfig{
				PChannel:      types.PChannelInfo{Name: "p0", Term: testTerm},
				Seed:          90,
				VChannelState: tracker.get,
			},
			OpenBackfillScanner: func(context.Context, string, message.MessageID) (BackfillScanner, error) {
				return scanner, nil
			},
			ApplyActivateOutcome: tracker.applyActivate,
		})
		require.NoError(t, err)
		require.NoError(t, rec.Run(ctx))
		defer rec.Close(ctx)

		tracker.setPrepared(vch, indexID, cutTT, 99)
		rec.ObserveMessage(ctx, bfPrepareMsg(vch, colID, indexID, cutTT, 99))
		rec.ObserveMessage(ctx, bfTimeTickMsg(120))

		_, err = rec.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
			Vchannel: vch, CollectionId: colID, IndexId: indexID, CutTimeTick: cutTT,
		})
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			rec.mu.Lock()
			defer rec.mu.Unlock()
			s := rec.prewarms[vch]
			return s != nil && s.handoffTT == 120
		}, waitTimeout, time.Millisecond)

		// Truncate at 125 followed by re-insert of PK=1 (from R_base) at 130 into Part=20!
		rec.ObserveMessage(ctx, bfTruncateMsg(vch, colID, 125))
		rec.ObserveMessage(ctx, bfInsertV2Msg(vch, colID, 20, 130, 1))

		scanner.ch <- bfTimeTickMsg(120)
		waitPrewarmState(t, rec, vch, indexID, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP)

		rec.ObserveMessage(ctx, bfActivateMsg(vch, colID, indexID, 140, false))
		outcome, _, ok := rec.TakeActivateOutcome(vch, indexID, 140)
		require.True(t, ok)
		require.Equal(t, pkindexpb.ActivatePKIndexAckResult_ACTIVATED, outcome)
		activeIdx, err := rec.Manager().IndexOf(vch)
		require.NoError(t, err)
		require.Equal(t, int64(20), partitionOf(t, activeIdx, 1))
	})

	t.Run("exceeding stagingBuffer cap fails prewarm transiently without blocking", func(t *testing.T) {
		ctx := context.Background()
		env := newTestEnv(t, syncScheduler{})
		const (
			vch     = "p0_1v0"
			colID   = int64(1)
			indexID = int64(205)
			cutTT   = uint64(100)
		)
		buildBaseManifest(t, env, vch, colID, indexID, cutTT, nil)
		tracker := newStatefulVChannelTracker(vch)
		scanner := newFakeBackfillScanner(16)

		rec, err := Recover(ctx, env.mgr, RecoveryParam{
			PChannelConfig: PChannelConfig{
				PChannel:      types.PChannelInfo{Name: "p0", Term: testTerm},
				Seed:          90,
				VChannelState: tracker.get,
			},
			OpenBackfillScanner: func(context.Context, string, message.MessageID) (BackfillScanner, error) {
				return scanner, nil
			},
		})
		require.NoError(t, err)
		require.NoError(t, rec.Run(ctx))
		defer rec.Close(ctx)

		tracker.setPrepared(vch, indexID, cutTT, 99)
		rec.ObserveMessage(ctx, bfPrepareMsg(vch, colID, indexID, cutTT, 99))
		rec.ObserveMessage(ctx, bfTimeTickMsg(120))

		_, err = rec.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
			Vchannel: vch, CollectionId: colID, IndexId: indexID, CutTimeTick: cutTT,
		})
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			rec.mu.Lock()
			defer rec.mu.Unlock()
			s := rec.prewarms[vch]
			return s != nil && s.handoffTT == 120
		}, waitTimeout, time.Millisecond)

		// Pre-fill stagingBuffer to cap so the next ObserveMessage hits the cap deterministically.
		rec.mu.Lock()
		rec.prewarms[vch].stagingBuffer = make([]message.ImmutableMessage, maxBackfillStagingBufferMessages)
		rec.mu.Unlock()

		rec.ObserveMessage(ctx, bfInsertV2Msg(vch, colID, 10, 125, 1))
		qResp := waitPrewarmState(t, rec, vch, indexID, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_FAILED)
		require.Equal(t, streamingpb.BackfillPrewarmFailKind_BACKFILL_PREWARM_FAIL_KIND_TRANSIENT, qResp.GetFailKind())
		require.Contains(t, qResp.GetFailReason(), "staging buffer cap exceeded")
	})
}

func TestActivatePKIndex_RestartReplayDoesNotWipeActiveIndex(t *testing.T) {
	ctx := context.Background()
	const (
		vch     = "p0_1v0"
		colID   = int64(1)
		indexID = int64(206)
		cutTT   = uint64(100)
		actTT   = uint64(200)
	)

	t.Run("replay after activation before first handover keeps active index intact", func(t *testing.T) {
		env := newTestEnv(t, syncScheduler{})
		buildBaseManifest(t, env, vch, colID, indexID, cutTT, map[int64]int64{1: 10})
		tracker := newStatefulVChannelTracker(vch)
		tracker.mu.Lock()
		tracker.states[vch] = VChannelState{
			EverWritten:                streamingpb.VChannelWriteHistory_VCHANNEL_WRITE_HISTORY_WRITTEN,
			Schema:                     bfSchema(),
			VChannelCheckpointTimeTick: actTT,
			PKIndex: &streamingpb.PKIndexOfVChannel{
				IndexId:            indexID,
				FieldId:            100,
				CheckpointTimeTick: cutTT,
				State:              streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_ACTIVE,
				ActivateTimeTick:   actTT,
			},
		}
		tracker.mu.Unlock()

		metas := map[string]*streamingpb.VChannelMeta{
			vch: {
				Vchannel:           vch,
				State:              streamingpb.VChannelState_VCHANNEL_STATE_NORMAL,
				CheckpointTimeTick: actTT,
				CollectionInfo: &streamingpb.CollectionInfoOfVChannel{
					CollectionId: colID,
					Schemas:      []*streamingpb.CollectionSchemaOfVChannel{{Schema: bfSchema()}},
					PkIndex: &streamingpb.PKIndexOfVChannel{
						IndexId:            indexID,
						FieldId:            100,
						CheckpointTimeTick: cutTT,
						State:              streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_ACTIVE,
						ActivateTimeTick:   actTT,
					},
				},
			},
		}

		rec, err := Recover(ctx, env.mgr, RecoveryParam{
			PChannelConfig: PChannelConfig{
				PChannel:      types.PChannelInfo{Name: "p0", Term: testTerm},
				Seed:          99,
				VChannelState: tracker.get,
			},
			Metas:                metas,
			ApplyActivateOutcome: tracker.applyActivate,
		})
		require.NoError(t, err)
		require.NoError(t, rec.Run(ctx))
		defer rec.Close(ctx)

		// Replay Prepare(100), DML(150), Activate(200) from WAL checkpoint 99.
		rec.ObserveMessage(ctx, bfPrepareMsg(vch, colID, indexID, cutTT, 99))
		rec.ObserveMessage(ctx, bfInsertV2Msg(vch, colID, 10, 150, 2))
		if after := rec.ObserveMessage(ctx, bfActivateMsg(vch, colID, indexID, actTT, false)); after != nil {
			after(ctx)
		}

		outcome, _, ok := rec.TakeActivateOutcome(vch, indexID, actTT)
		require.True(t, ok)
		require.Equal(t, pkindexpb.ActivatePKIndexAckResult_ACTIVATED, outcome)
		require.Zero(t, tracker.applyCalls, "restart replay must not mutate VChannelView")
		activeIdx, err := rec.Manager().IndexOf(vch)
		require.NoError(t, err)
		require.NotNil(t, activeIdx, "live active index must NOT be wiped by ActivatePKIndex replay")
		require.Equal(t, int64(10), partitionOf(t, activeIdx, 1))
		require.Equal(t, int64(10), partitionOf(t, activeIdx, 2))
	})

	t.Run("replay after prior failed activation does not mutate VChannelView", func(t *testing.T) {
		env := newTestEnv(t, syncScheduler{})
		tracker := newStatefulVChannelTracker(vch)
		tracker.mu.Lock()
		tracker.states[vch] = VChannelState{
			EverWritten:                streamingpb.VChannelWriteHistory_VCHANNEL_WRITE_HISTORY_WRITTEN,
			Schema:                     bfSchema(),
			VChannelCheckpointTimeTick: actTT,
			PKIndex:                    nil,
		}
		tracker.mu.Unlock()

		rec, err := Recover(ctx, env.mgr, RecoveryParam{
			PChannelConfig: PChannelConfig{
				PChannel:      types.PChannelInfo{Name: "p0", Term: testTerm},
				Seed:          99,
				VChannelState: tracker.get,
			},
			ApplyActivateOutcome: tracker.applyActivate,
		})
		require.NoError(t, err)
		require.NoError(t, rec.Run(ctx))
		defer rec.Close(ctx)

		rec.ObserveMessage(ctx, bfActivateMsg(vch, colID, indexID, actTT, false))
		outcome, _, ok := rec.TakeActivateOutcome(vch, indexID, actTT)
		require.True(t, ok)
		require.Equal(t, pkindexpb.ActivatePKIndexAckResult_NOT_PREWARMED, outcome)
		require.Zero(t, tracker.applyCalls)
	})
}

func TestApplyBackfill_DuplicatePKDetection(t *testing.T) {
	const (
		vch     = "p0_1v0"
		colID   = int64(1)
		indexID = int64(207)
		cutTT   = uint64(100)
	)
	for _, tc := range []struct {
		name string
		base map[int64]int64
		msgs []message.ImmutableMessage
	}{
		{
			name: "intra-batch duplicate insert",
			base: nil,
			msgs: []message.ImmutableMessage{bfInsertV2Msg(vch, colID, 10, 110, 5, 5)},
		},
		{
			name: "insert colliding with R_base",
			base: map[int64]int64{42: 10},
			msgs: []message.ImmutableMessage{bfInsertV2Msg(vch, colID, 10, 110, 42)},
		},
		{
			name: "insert colliding with earlier replay write",
			base: nil,
			msgs: []message.ImmutableMessage{
				bfInsertV2Msg(vch, colID, 10, 110, 99),
				bfInsertV2Msg(vch, colID, 20, 115, 99),
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			env := newTestEnv(t, syncScheduler{})
			buildBaseManifest(t, env, vch, colID, indexID, cutTT, tc.base)
			tracker := newStatefulVChannelTracker(vch)
			scanner := newFakeBackfillScanner(16)

			rec, err := Recover(ctx, env.mgr, RecoveryParam{
				PChannelConfig: PChannelConfig{
					PChannel:      types.PChannelInfo{Name: "p0", Term: testTerm},
					Seed:          90,
					VChannelState: tracker.get,
				},
				OpenBackfillScanner: func(context.Context, string, message.MessageID) (BackfillScanner, error) {
					return scanner, nil
				},
				ApplyActivateOutcome: tracker.applyActivate,
			})
			require.NoError(t, err)
			require.NoError(t, rec.Run(ctx))
			defer rec.Close(ctx)

			tracker.setPrepared(vch, indexID, cutTT, 99)
			rec.ObserveMessage(ctx, bfPrepareMsg(vch, colID, indexID, cutTT, 99))
			rec.ObserveMessage(ctx, bfTimeTickMsg(120))

			_, err = rec.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
				Vchannel: vch, CollectionId: colID, IndexId: indexID, CutTimeTick: cutTT,
			})
			require.NoError(t, err)

			for _, m := range tc.msgs {
				scanner.ch <- m
			}
			scanner.ch <- bfTimeTickMsg(120)

			qResp := waitPrewarmState(t, rec, vch, indexID, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_FAILED)
			require.Equal(t, streamingpb.BackfillPrewarmFailKind_BACKFILL_PREWARM_FAIL_KIND_DUPLICATE_PK, qResp.GetFailKind())

			if after := rec.ObserveMessage(ctx, bfActivateMsg(vch, colID, indexID, 130, false)); after != nil {
				after(ctx)
			}
			outcome, reason, ok := rec.TakeActivateOutcome(vch, indexID, 130)
			require.True(t, ok)
			require.Equal(t, pkindexpb.ActivatePKIndexAckResult_DUPLICATE_PK, outcome)
			require.NotEmpty(t, reason)
			require.False(t, rec.Manager().HasBackfillPin(vch))
			st, _ := tracker.get(vch)
			require.Nil(t, st.PKIndex)
		})
	}
}

func TestApplyBackfill_PartitionScopedDeleteAndUpsert(t *testing.T) {
	const (
		vch     = "p0_1v0"
		colID   = int64(1)
		indexID = int64(208)
		cutTT   = uint64(100)
	)
	runCase := func(t *testing.T, msgs []message.ImmutableMessage, wantFail bool, wantPart int64) {
		ctx := context.Background()
		env := newTestEnv(t, syncScheduler{})
		// R_base has PK=1 in Part=10.
		buildBaseManifest(t, env, vch, colID, indexID, cutTT, map[int64]int64{1: 10})
		tracker := newStatefulVChannelTracker(vch)
		scanner := newFakeBackfillScanner(16)

		rec, err := Recover(ctx, env.mgr, RecoveryParam{
			PChannelConfig: PChannelConfig{
				PChannel:      types.PChannelInfo{Name: "p0", Term: testTerm},
				Seed:          90,
				VChannelState: tracker.get,
			},
			OpenBackfillScanner: func(context.Context, string, message.MessageID) (BackfillScanner, error) {
				return scanner, nil
			},
			ApplyActivateOutcome: tracker.applyActivate,
		})
		require.NoError(t, err)
		require.NoError(t, rec.Run(ctx))
		defer rec.Close(ctx)

		tracker.setPrepared(vch, indexID, cutTT, 99)
		rec.ObserveMessage(ctx, bfPrepareMsg(vch, colID, indexID, cutTT, 99))
		rec.ObserveMessage(ctx, bfTimeTickMsg(150))

		_, err = rec.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
			Vchannel: vch, CollectionId: colID, IndexId: indexID, CutTimeTick: cutTT,
		})
		require.NoError(t, err)
		for _, m := range msgs {
			scanner.ch <- m
		}
		scanner.ch <- bfTimeTickMsg(150)

		if wantFail {
			qResp := waitPrewarmState(t, rec, vch, indexID, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_FAILED)
			require.Equal(t, streamingpb.BackfillPrewarmFailKind_BACKFILL_PREWARM_FAIL_KIND_DUPLICATE_PK, qResp.GetFailKind())
			return
		}
		waitPrewarmState(t, rec, vch, indexID, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP)
		if after := rec.ObserveMessage(ctx, bfActivateMsg(vch, colID, indexID, 160, false)); after != nil {
			after(ctx)
		}
		outcome, _, ok := rec.TakeActivateOutcome(vch, indexID, 160)
		require.True(t, ok)
		require.Equal(t, pkindexpb.ActivatePKIndexAckResult_ACTIVATED, outcome)
		activeIdx, err := rec.Manager().IndexOf(vch)
		require.NoError(t, err)
		require.Equal(t, wantPart, partitionOf(t, activeIdx, 1))
	}

	t.Run("cross-partition single-partition delete does not mask duplicate", func(t *testing.T) {
		runCase(t, []message.ImmutableMessage{
			bfDeleteMsg(vch, colID, 20, 110, 1), // wrong partition (PK=1 is in Part=10)
			bfInsertV2Msg(vch, colID, 20, 120, 1),
		}, true, 0)
	})

	t.Run("matching single-partition delete removes PK cleanly", func(t *testing.T) {
		runCase(t, []message.ImmutableMessage{
			bfDeleteMsg(vch, colID, 10, 110, 1), // matching partition Part=10
			bfInsertV2Msg(vch, colID, 20, 120, 1),
		}, false, 20)
	})

	t.Run("upsert with AllPartitions delete effect succeeds", func(t *testing.T) {
		runCase(t, []message.ImmutableMessage{
			bfUpsertV2Msg(vch, colID, 20, 110, []int64{1}, []*messagespb.UpsertDeleteEffect{{
				Scope:     &messagespb.UpsertDeleteEffect_AllPartitions{AllPartitions: &messagespb.UpsertAllPartitions{}},
				KeySource: &messagespb.UpsertDeleteEffect_AllInsertedKeys{AllInsertedKeys: &messagespb.UpsertAllInsertedKeys{}},
			}}),
		}, false, 20)
	})

	t.Run("upsert with matching PartitionId delete effect succeeds", func(t *testing.T) {
		runCase(t, []message.ImmutableMessage{
			bfUpsertV2Msg(vch, colID, 10, 110, []int64{1}, []*messagespb.UpsertDeleteEffect{{
				Scope:     &messagespb.UpsertDeleteEffect_PartitionId{PartitionId: 10},
				KeySource: &messagespb.UpsertDeleteEffect_AllInsertedKeys{AllInsertedKeys: &messagespb.UpsertAllInsertedKeys{}},
			}}),
		}, false, 10)
	})

	t.Run("upsert with mismatched PartitionId delete effect detects duplicate against live Part=10", func(t *testing.T) {
		runCase(t, []message.ImmutableMessage{
			bfUpsertV2Msg(vch, colID, 20, 110, []int64{1}, []*messagespb.UpsertDeleteEffect{{
				Scope:     &messagespb.UpsertDeleteEffect_PartitionId{PartitionId: 20},
				KeySource: &messagespb.UpsertDeleteEffect_AllInsertedKeys{AllInsertedKeys: &messagespb.UpsertAllInsertedKeys{}},
			}}),
		}, true, 0)
	})
}

func TestApplyBackfill_UnsupportedExprDeleteAndTxnNoPanic(t *testing.T) {
	const (
		vch     = "p0_1v0"
		colID   = int64(1)
		indexID = int64(209)
		cutTT   = uint64(100)
	)
	for _, tc := range []struct {
		name string
		msg  func(t *testing.T) message.ImmutableMessage
	}{
		{"serialized expr plan delete", func(t *testing.T) message.ImmutableMessage { return bfExprDeleteMsg(vch, colID, 110) }},
		{"non-empty transaction", func(t *testing.T) message.ImmutableMessage { return bfTxnMsg(t, vch, colID, 110) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			env := newTestEnv(t, syncScheduler{})
			buildBaseManifest(t, env, vch, colID, indexID, cutTT, nil)
			tracker := newStatefulVChannelTracker(vch)
			scanner := newFakeBackfillScanner(16)

			rec, err := Recover(ctx, env.mgr, RecoveryParam{
				PChannelConfig: PChannelConfig{
					PChannel:      types.PChannelInfo{Name: "p0", Term: testTerm},
					Seed:          90,
					VChannelState: tracker.get,
				},
				OpenBackfillScanner: func(context.Context, string, message.MessageID) (BackfillScanner, error) {
					return scanner, nil
				},
				ApplyActivateOutcome: tracker.applyActivate,
			})
			require.NoError(t, err)
			require.NoError(t, rec.Run(ctx))
			defer rec.Close(ctx)

			tracker.setPrepared(vch, indexID, cutTT, 99)
			rec.ObserveMessage(ctx, bfPrepareMsg(vch, colID, indexID, cutTT, 99))
			rec.ObserveMessage(ctx, bfTimeTickMsg(120))

			_, err = rec.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
				Vchannel: vch, CollectionId: colID, IndexId: indexID, CutTimeTick: cutTT,
			})
			require.NoError(t, err)

			scanner.ch <- tc.msg(t)
			scanner.ch <- bfTimeTickMsg(120)

			qResp := waitPrewarmState(t, rec, vch, indexID, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_FAILED)
			require.Equal(t, streamingpb.BackfillPrewarmFailKind_BACKFILL_PREWARM_FAIL_KIND_UNSUPPORTED_OP, qResp.GetFailKind())

			if after := rec.ObserveMessage(ctx, bfActivateMsg(vch, colID, indexID, 130, false)); after != nil {
				after(ctx)
			}
			outcome, _, ok := rec.TakeActivateOutcome(vch, indexID, 130)
			require.True(t, ok)
			require.Equal(t, pkindexpb.ActivatePKIndexAckResult_UNSUPPORTED_OP, outcome)
			require.Empty(t, env.fatalList(), "unsupported op during backfill must never crash or trigger OnFatal")
		})
	}
}

func TestActivatePKIndex_WaitObservedWakesWithoutStall(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, syncScheduler{})
	ch := env.channel(200)
	const (
		vch     = "p0_1v0"
		colID   = int64(1)
		indexID = int64(210)
		cutTT   = uint64(100)
		actTT   = uint64(200)
	)
	ch.SetBackfillPin(vch, BackfillPin{CollectionID: colID, IndexID: indexID, CutTimeTick: cutTT})
	_, err := ch.OpenBackfillIndex(ctx, IndexSpec{
		VChannel:       vch,
		CollectionID:   colID,
		IndexID:        indexID,
		PKDataType:     schemapb.DataType_Int64,
		EnableTimeTick: cutTT,
	})
	require.NoError(t, err)

	// observedTT is exactly actTT (200) on an idle channel, and EnableTimeTick == cutTT (100) < actTT.
	waitDone := make(chan error, 1)
	go func() {
		waitDone <- ch.WaitObserved(ctx, vch, actTT)
	}()
	select {
	case werr := <-waitDone:
		t.Fatalf("WaitObserved woke before promotion: %v", werr)
	case <-time.After(15 * time.Millisecond):
	}

	idx, err := ch.PromoteBackfillIndex(ctx, vch, indexID, actTT)
	require.NoError(t, err)
	require.EqualValues(t, cutTT, idx.EnableTimeTick())
	require.EqualValues(t, actTT, idx.ActivateTimeTick())
	require.True(t, idx.Ready())

	select {
	case werr := <-waitDone:
		require.NoError(t, werr)
	case <-time.After(waitTimeout):
		t.Fatal("WaitObserved stalled after PromoteBackfillIndex")
	}
}

func TestCrashRecoveryAfterActivateBeforeFirstHandover(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, syncScheduler{})
	const (
		vch     = "p0_1v0"
		colID   = int64(1)
		indexID = int64(211)
		cutTT   = uint64(100)
		actTT   = uint64(200)
	)
	// Only R_base (at T_cut=100) was committed before the crash.
	// PK=1,2,3 live in Part=10; PK=4 lives in Part=20.
	buildBaseManifest(t, env, vch, colID, indexID, cutTT, map[int64]int64{
		1: 10,
		2: 10,
		3: 10,
		4: 20,
	})
	metas := map[string]*streamingpb.VChannelMeta{
		vch: {
			Vchannel:           vch,
			State:              streamingpb.VChannelState_VCHANNEL_STATE_NORMAL,
			CheckpointTimeTick: actTT,
			CollectionInfo: &streamingpb.CollectionInfoOfVChannel{
				CollectionId: colID,
				Schemas:      []*streamingpb.CollectionSchemaOfVChannel{{Schema: bfSchema()}},
				PkIndex: &streamingpb.PKIndexOfVChannel{
					IndexId:            indexID,
					FieldId:            100,
					CheckpointTimeTick: cutTT, // preserved T_cut!
					State:              streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_ACTIVE,
					ActivateTimeTick:   actTT,
				},
			},
		},
	}

	rec, err := Recover(ctx, env.mgr, RecoveryParam{
		PChannelConfig: PChannelConfig{
			PChannel: types.PChannelInfo{Name: "p0", Term: testTerm},
			Seed:     cutTT,
		},
		Metas: metas,
	})
	require.NoError(t, err)
	defer rec.Close(ctx)

	// Replay writes in (T_cut, T_activate) BEFORE Run() (matching real WAL startup replay):
	// 1. Wrong-partition single-partition Delete(Part=20, PK=1) -> PK=1 in Part=10 MUST survive!
	rec.ObserveMessage(ctx, bfDeleteMsg(vch, colID, 20, 110, 1))
	// 2. Matching-partition single-partition Delete(Part=10, PK=2) -> PK=2 MUST be deleted!
	rec.ObserveMessage(ctx, bfDeleteMsg(vch, colID, 10, 115, 2))
	// 3. Partition-scoped Upsert(Part=20, Puts=[5], DeleteEffect=PartitionId(20, [3, 4]))
	//    -> PK=3 (in Part=10) MUST survive; PK=4 (in Part=20) MUST be deleted; PK=5 MUST exist!
	rec.ObserveMessage(ctx, bfUpsertV2Msg(vch, colID, 20, 120, []int64{5}, []*messagespb.UpsertDeleteEffect{{
		Scope: &messagespb.UpsertDeleteEffect_PartitionId{PartitionId: 20},
		KeySource: &messagespb.UpsertDeleteEffect_PrimaryKeys{
			PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{3, 4}}}},
		},
	}}))
	// 4. Insert(Part=10, PK=6) followed by wrong-partition Delete(Part=20, PK=6) in (T_cut, T_activate)
	//    -> PK=6 MUST survive!
	rec.ObserveMessage(ctx, bfInsertV2Msg(vch, colID, 10, 180, 6))
	rec.ObserveMessage(ctx, bfDeleteMsg(vch, colID, 20, 185, 6))
	// 5. Post-activation Insert(Part=20, PK=7) -> MUST exist!
	rec.ObserveMessage(ctx, bfInsertV2Msg(vch, colID, 20, 210, 7))

	require.NoError(t, rec.Run(ctx))

	activeIdx, err := rec.Manager().IndexOf(vch)
	require.NoError(t, err)
	waitReady(t, activeIdx)
	require.Equal(t, int64(10), partitionOf(t, activeIdx, 1), "wrong-partition delete in (T_cut, T_activate) must not shadow live PK=1")
	require.Equal(t, int64(0), partitionOf(t, activeIdx, 2), "matching-partition delete in (T_cut, T_activate) must delete PK=2")
	require.Equal(t, int64(10), partitionOf(t, activeIdx, 3), "wrong-partition upsert delete effect must not shadow live PK=3")
	require.Equal(t, int64(0), partitionOf(t, activeIdx, 4), "matching-partition upsert delete effect must delete PK=4")
	require.Equal(t, int64(20), partitionOf(t, activeIdx, 5))
	require.Equal(t, int64(10), partitionOf(t, activeIdx, 6), "wrong-partition delete must not shadow earlier replayed PK=6")
	require.Equal(t, int64(20), partitionOf(t, activeIdx, 7))

	// Verify write-path Decider sees surviving PK=1 (emits companion delete) and sees deleted PK=2 as absent.
	intent1, err := activeIdx.Decider().Decide(ctx, dedup.DecideRequest{
		PKs:          []dedup.PK{dedup.Int64PK(1)},
		PartitionIDs: []int64{10},
	})
	require.NoError(t, err)
	require.Equal(t, []dedup.PK{dedup.Int64PK(1)}, intent1.CompanionDeletePKs(), "Decider must still see surviving PK=1")
	intent1.NotAppended()

	intent2, err := activeIdx.Decider().Decide(ctx, dedup.DecideRequest{
		PKs:          []dedup.PK{dedup.Int64PK(2)},
		PartitionIDs: []int64{10},
	})
	require.NoError(t, err)
	require.Empty(t, intent2.CompanionDeletePKs(), "Decider must see deleted PK=2 as absent")
	intent2.NotAppended()
}

func TestDropIndexAndDropCollectionDuringBackfill(t *testing.T) {
	const (
		vch     = "p0_1v0"
		colID   = int64(1)
		indexID = int64(212)
		cutTT   = uint64(100)
	)
	for _, stage := range []string{"LOADING_BASE", "REPLAYING", "CAUGHT_UP"} {
		for _, dropByCollection := range []bool{false, true} {
			name := stage
			if dropByCollection {
				name += "_DropCollection"
			} else {
				name += "_DropIndex"
			}
			t.Run(name, func(t *testing.T) {
				ctx := context.Background()
				env := newTestEnv(t, syncScheduler{})
				buildBaseManifest(t, env, vch, colID, indexID, cutTT, nil)
				tracker := newStatefulVChannelTracker(vch)
				scanner := newFakeBackfillScanner(16)

				lookupBlock := make(chan struct{})
				if stage == "LOADING_BASE" {
					env.client.set(func(c *FakeCommitter) { c.lookupBlock = lookupBlock })
				}

				rec, err := Recover(ctx, env.mgr, RecoveryParam{
					PChannelConfig: PChannelConfig{
						PChannel:      types.PChannelInfo{Name: "p0", Term: testTerm},
						Seed:          90,
						VChannelState: tracker.get,
					},
					OpenBackfillScanner: func(context.Context, string, message.MessageID) (BackfillScanner, error) {
						return scanner, nil
					},
				})
				require.NoError(t, err)
				require.NoError(t, rec.Run(ctx))
				defer rec.Close(ctx)

				tracker.setPrepared(vch, indexID, cutTT, 99)
				rec.ObserveMessage(ctx, bfPrepareMsg(vch, colID, indexID, cutTT, 99))
				rec.ObserveMessage(ctx, bfTimeTickMsg(150))
				require.EqualValues(t, uint64(math.MaxUint64), rec.LastAcked())
				require.True(t, rec.BlocksTruncate(150, walimplstest.NewTestMessageID(150)))

				_, err = rec.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
					Vchannel: vch, CollectionId: colID, IndexId: indexID, CutTimeTick: cutTT,
				})
				require.NoError(t, err)

				switch stage {
				case "LOADING_BASE":
					waitPrewarmState(t, rec, vch, indexID, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_LOADING_BASE)
				case "REPLAYING":
					waitPrewarmState(t, rec, vch, indexID, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_REPLAYING)
				case "CAUGHT_UP":
					scanner.ch <- bfTimeTickMsg(150)
					waitPrewarmState(t, rec, vch, indexID, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP)
				}

				var dropMsg message.ImmutableMessage
				if dropByCollection {
					dropMsg = bfDropCollectionMsg(vch, colID, 160)
				} else {
					dropMsg = bfDropIndexMsg(vch, colID, 160, indexID)
				}
				after := rec.ObserveMessage(ctx, dropMsg)
				require.False(t, rec.Manager().HasBackfillPin(vch), "pin must be cleared immediately under observe")
				// Physical WAL truncation unblocks immediately once pin is deleted!
				require.EqualValues(t, uint64(math.MaxUint64), rec.LastAcked())
				require.False(t, rec.BlocksTruncate(150, walimplstest.NewTestMessageID(150)))

				if after != nil {
					after(ctx)
				}
				_, statErr := os.Stat(indexDir(env.root, vch, indexID))
				require.True(t, os.IsNotExist(statErr), "local backfill dir must be removed after drop")
			})
		}
	}
}

func TestCDCSecondaryDeferredActivationAndPromote(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, syncScheduler{})
	env.client.assign(testTerm)
	const (
		vch     = "p0_1v0"
		colID   = int64(1)
		indexID = int64(213)
		cutTT   = uint64(100)
		actTT   = uint64(150)
	)
	buildBaseManifest(t, env, vch, colID, indexID, cutTT, map[int64]int64{1: 10})
	tracker := newStatefulVChannelTracker(vch)
	scanner := newFakeBackfillScanner(16)

	rec, err := Recover(ctx, env.mgr, RecoveryParam{
		PChannelConfig: PChannelConfig{
			PChannel:      types.PChannelInfo{Name: "p0", Term: testTerm},
			Seed:          90,
			VChannelState: tracker.get,
		},
		OpenBackfillScanner: func(context.Context, string, message.MessageID) (BackfillScanner, error) {
			return scanner, nil
		},
		ApplyActivateOutcome:  tracker.applyActivate,
		MarkBackfillActivated: tracker.markActivated,
	})
	require.NoError(t, err)
	require.NoError(t, rec.Run(ctx))
	defer rec.Close(ctx)

	tracker.setPrepared(vch, indexID, cutTT, 99)
	rec.ObserveMessage(ctx, bfPrepareMsg(vch, colID, indexID, cutTT, 99))

	// Replicated ActivatePKIndex arrives BEFORE secondary starts prewarm!
	if after := rec.ObserveMessage(ctx, bfActivateMsg(vch, colID, indexID, actTT, true)); after != nil {
		after(ctx)
	}
	outcome, _, ok := rec.TakeActivateOutcome(vch, indexID, actTT)
	require.True(t, ok)
	require.Equal(t, pkindexpb.ActivatePKIndexAckResult_ACTIVATED, outcome, "secondary WAL must never stall")

	// Pin stays intact with ActivateTimeTick=150; LastAcked stays unblocked while
	// physical WAL truncation remains protected from T_cut / CutMessageID onward.
	rec.ObserveMessage(ctx, bfTimeTickMsg(200))
	require.EqualValues(t, uint64(math.MaxUint64), rec.LastAcked())
	require.True(t, rec.BlocksTruncate(200, walimplstest.NewTestMessageID(200)))
	gotActTT, deferred := rec.Manager().HasDeferredBackfillActivation(vch)
	require.True(t, deferred)
	require.EqualValues(t, actTT, gotActTT)

	// WaitBackfillActivation blocks even though observedTT=200 > actTT=150.
	waitDone := make(chan error, 1)
	go func() {
		waitDone <- rec.Manager().WaitBackfillActivation(ctx, vch, actTT)
	}()
	select {
	case werr := <-waitDone:
		t.Fatalf("WaitBackfillActivation woke before local prewarm promoted: %v", werr)
	case <-time.After(15 * time.Millisecond):
	}

	// Start secondary prewarm; scanner replays (100, 200] -> catches up past actTT=150 -> auto-promotes!
	_, err = rec.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
		Vchannel: vch, CollectionId: colID, IndexId: indexID, CutTimeTick: cutTT,
	})
	require.NoError(t, err)
	scanner.ch <- bfInsertV2Msg(vch, colID, 10, 140, 2)
	scanner.ch <- bfTimeTickMsg(200)

	select {
	case werr := <-waitDone:
		require.NoError(t, werr)
	case <-time.After(waitTimeout):
		t.Fatal("WaitBackfillActivation did not wake after secondary auto-promotion")
	}

	activeIdx, err := rec.Manager().IndexOf(vch)
	require.NoError(t, err)
	require.NotNil(t, activeIdx)
	require.True(t, activeIdx.Ready())
	require.Equal(t, int64(10), partitionOf(t, activeIdx, 1))
	require.Equal(t, int64(10), partitionOf(t, activeIdx, 2))
	require.False(t, rec.Manager().HasBackfillPin(vch))

	// Post-activation handover commits immediately at lastObserved=200 (syncScheduler),
	// clearing postActivateTruncateFloor and firing MarkBackfillActivated.
	require.Eventually(t, func() bool {
		tracker.mu.Lock()
		defer tracker.mu.Unlock()
		return tracker.markActivatedCall == 1
	}, waitTimeout, time.Millisecond)
	require.False(t, rec.BlocksTruncate(200, walimplstest.NewTestMessageID(200)))
	tracker.mu.Lock()
	assert.Equal(t, 1, tracker.markActivatedCall)
	assert.GreaterOrEqual(t, tracker.persistNotifies, 2, "deferred promotion must trigger persist notification on quiet channel")
	assert.Equal(t, streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_ACTIVE, tracker.states[vch].PKIndex.GetState())
	tracker.mu.Unlock()

	t.Run("Step-0b replay of persisted deferred CDC secondary activation promotes caught-up prewarm", func(t *testing.T) {
		ctx := context.Background()
		env := newTestEnv(t, syncScheduler{})
		env.client.assign(testTerm)
		const (
			rVch     = "p0_2v0"
			rColID   = int64(2)
			rIndexID = int64(313)
			rCutTT   = uint64(100)
			rActTT   = uint64(150)
		)
		buildBaseManifest(t, env, rVch, rColID, rIndexID, rCutTT, map[int64]int64{1: 10})
		rTracker := newStatefulVChannelTracker(rVch)
		rTracker.mu.Lock()
		rTracker.states[rVch] = VChannelState{
			EverWritten:                streamingpb.VChannelWriteHistory_VCHANNEL_WRITE_HISTORY_WRITTEN,
			Schema:                     bfSchema(),
			VChannelCheckpointTimeTick: rActTT,
			PKIndex: &streamingpb.PKIndexOfVChannel{
				IndexId:            rIndexID,
				FieldId:            100,
				CheckpointTimeTick: rCutTT,
				State:              streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_BACKFILLING,
				ActivateTimeTick:   rActTT,
				CutMessageId:       message.MustMarshalMessageID(walimplstest.NewTestMessageID(99)),
			},
		}
		rTracker.mu.Unlock()
		metas := map[string]*streamingpb.VChannelMeta{
			rVch: {
				Vchannel:           rVch,
				State:              streamingpb.VChannelState_VCHANNEL_STATE_NORMAL,
				CheckpointTimeTick: rActTT,
				CollectionInfo: &streamingpb.CollectionInfoOfVChannel{
					CollectionId: rColID,
					Schemas:      []*streamingpb.CollectionSchemaOfVChannel{{Schema: bfSchema()}},
					PkIndex: &streamingpb.PKIndexOfVChannel{
						IndexId:            rIndexID,
						FieldId:            100,
						CheckpointTimeTick: rCutTT,
						State:              streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_BACKFILLING,
						ActivateTimeTick:   rActTT,
						CutMessageId:       message.MustMarshalMessageID(walimplstest.NewTestMessageID(99)),
					},
				},
			},
		}
		rScanner := newFakeBackfillScanner(16)
		rRec, err := Recover(ctx, env.mgr, RecoveryParam{
			PChannelConfig: PChannelConfig{
				PChannel:      types.PChannelInfo{Name: "p0", Term: testTerm},
				Seed:          140,
				VChannelState: rTracker.get,
			},
			Metas: metas,
			OpenBackfillScanner: func(context.Context, string, message.MessageID) (BackfillScanner, error) {
				return rScanner, nil
			},
			ApplyActivateOutcome:  rTracker.applyActivate,
			MarkBackfillActivated: rTracker.markActivated,
		})
		require.NoError(t, err)
		require.NoError(t, rRec.Run(ctx))
		defer rRec.Close(ctx)

		_, err = rRec.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
			Vchannel: rVch, CollectionId: rColID, IndexId: rIndexID, CutTimeTick: rCutTT,
		})
		require.NoError(t, err)
		// Reach CAUGHT_UP at 140 (< rActTT=150), so not promoted yet.
		rScanner.ch <- bfInsertV2Msg(rVch, rColID, 10, 130, 2)
		rScanner.ch <- bfTimeTickMsg(140)
		waitPrewarmState(t, rRec, rVch, rIndexID, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP)
		require.True(t, rRec.Manager().HasBackfillPin(rVch))

		// Replaying ActivatePKIndex at 150 hits Step 0b (VChannelCheckpointTimeTick >= 150)
		// and must immediately promote the caught-up prewarm!
		if after := rRec.ObserveMessage(ctx, bfActivateMsg(rVch, rColID, rIndexID, rActTT, true)); after != nil {
			after(ctx)
		}
		outcome, _, ok := rRec.TakeActivateOutcome(rVch, rIndexID, rActTT)
		require.True(t, ok)
		require.Equal(t, pkindexpb.ActivatePKIndexAckResult_ACTIVATED, outcome)
		require.False(t, rRec.Manager().HasBackfillPin(rVch))
		idx, err := rRec.Manager().IndexOf(rVch)
		require.NoError(t, err)
		require.NotNil(t, idx)
		require.True(t, idx.Ready())
		require.Equal(t, int64(10), partitionOf(t, idx, 1))
		require.Equal(t, int64(10), partitionOf(t, idx, 2))
		// Physical truncation stays protected until persisted TimeTick reaches flushTargetTT=150
		// and post-activation handover commits Manifest V2.
		require.True(t, rRec.BlocksTruncate(150, walimplstest.NewTestMessageID(150)))
		rRec.ObserveMessage(ctx, bfTimeTickMsg(rActTT))
		require.Eventually(t, func() bool {
			rTracker.mu.Lock()
			defer rTracker.mu.Unlock()
			return rTracker.markActivatedCall == 1
		}, waitTimeout, time.Millisecond)
		require.False(t, rRec.BlocksTruncate(150, walimplstest.NewTestMessageID(150)))
		rTracker.mu.Lock()
		assert.Equal(t, 1, rTracker.markActivatedCall)
		assert.Equal(t, streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_ACTIVE, rTracker.states[rVch].PKIndex.GetState())
		rTracker.mu.Unlock()
	})

	t.Run("quiet channel volatile-only ObserveVolatileTimeTick promotes deferred CDC secondary", func(t *testing.T) {
		ctx := context.Background()
		env := newTestEnv(t, syncScheduler{})
		env.client.assign(testTerm)
		const (
			qVch     = "p0_3v0"
			qColID   = int64(3)
			qIndexID = int64(314)
			qCutTT   = uint64(100)
			qActTT   = uint64(150)
		)
		buildBaseManifest(t, env, qVch, qColID, qIndexID, qCutTT, map[int64]int64{1: 10})
		qTracker := newStatefulVChannelTracker(qVch)
		qTracker.mu.Lock()
		qTracker.states[qVch] = VChannelState{
			EverWritten:                streamingpb.VChannelWriteHistory_VCHANNEL_WRITE_HISTORY_WRITTEN,
			Schema:                     bfSchema(),
			VChannelCheckpointTimeTick: qActTT,
			PKIndex: &streamingpb.PKIndexOfVChannel{
				IndexId:            qIndexID,
				FieldId:            100,
				CheckpointTimeTick: qCutTT,
				State:              streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_BACKFILLING,
				ActivateTimeTick:   qActTT,
				CutMessageId:       message.MustMarshalMessageID(walimplstest.NewTestMessageID(99)),
			},
		}
		qTracker.mu.Unlock()
		metas := map[string]*streamingpb.VChannelMeta{
			qVch: {
				Vchannel:           qVch,
				State:              streamingpb.VChannelState_VCHANNEL_STATE_NORMAL,
				CheckpointTimeTick: qActTT,
				CollectionInfo: &streamingpb.CollectionInfoOfVChannel{
					CollectionId: qColID,
					Schemas:      []*streamingpb.CollectionSchemaOfVChannel{{Schema: bfSchema()}},
					PkIndex: &streamingpb.PKIndexOfVChannel{
						IndexId:            qIndexID,
						FieldId:            100,
						CheckpointTimeTick: qCutTT,
						State:              streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_BACKFILLING,
						ActivateTimeTick:   qActTT,
						CutMessageId:       message.MustMarshalMessageID(walimplstest.NewTestMessageID(99)),
					},
				},
			},
		}
		qScanner := newFakeBackfillScanner(16)
		qRec, err := Recover(ctx, env.mgr, RecoveryParam{
			PChannelConfig: PChannelConfig{
				PChannel:      types.PChannelInfo{Name: "p0", Term: testTerm},
				Seed:          130,
				VChannelState: qTracker.get,
			},
			Metas: metas,
			OpenBackfillScanner: func(context.Context, string, message.MessageID) (BackfillScanner, error) {
				return qScanner, nil
			},
			ApplyActivateOutcome:  qTracker.applyActivate,
			MarkBackfillActivated: qTracker.markActivated,
		})
		require.NoError(t, err)
		require.NoError(t, qRec.Run(ctx))
		defer qRec.Close(ctx)

		_, err = qRec.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
			Vchannel: qVch, CollectionId: qColID, IndexId: qIndexID, CutTimeTick: qCutTT,
		})
		require.NoError(t, err)
		// Reach CAUGHT_UP at 130 (< qActTT=150).
		qScanner.ch <- bfInsertV2Msg(qVch, qColID, 10, 125, 2)
		qScanner.ch <- bfTimeTickMsg(130)
		waitPrewarmState(t, qRec, qVch, qIndexID, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP)
		require.True(t, qRec.Manager().HasBackfillPin(qVch))

		waitDone := make(chan error, 1)
		go func() {
			waitDone <- qRec.Manager().WaitBackfillActivation(ctx, qVch, qActTT)
		}()
		select {
		case werr := <-waitDone:
			t.Fatalf("WaitBackfillActivation woke before volatile tick passed ActivateTimeTick: %v", werr)
		case <-time.After(15 * time.Millisecond):
		}

		// Quiet channel receives ONLY a volatile TimeTick >= qActTT (zero persisted messages).
		// WaitBackfillActivation unblocks immediately while postActivateTruncateFloor protects
		// WAL until persisted TimeTick covers flushTargetTT=qActTT and handover commits.
		qRec.ObserveVolatileTimeTick(160)

		select {
		case werr := <-waitDone:
			require.NoError(t, werr)
		case <-time.After(waitTimeout):
			t.Fatal("WaitBackfillActivation stalled on quiet channel volatile TimeTick")
		}
		require.False(t, qRec.Manager().HasBackfillPin(qVch))
		idx, err := qRec.Manager().IndexOf(qVch)
		require.NoError(t, err)
		require.NotNil(t, idx)
		require.True(t, idx.Ready())
		require.Equal(t, int64(10), partitionOf(t, idx, 1))
		require.Equal(t, int64(10), partitionOf(t, idx, 2))
		require.True(t, qRec.BlocksTruncate(160, walimplstest.NewTestMessageID(160)))

		qRec.ObserveMessage(ctx, bfTimeTickMsg(160))
		require.Eventually(t, func() bool {
			qTracker.mu.Lock()
			defer qTracker.mu.Unlock()
			return qTracker.markActivatedCall == 1
		}, waitTimeout, time.Millisecond)
		require.False(t, qRec.BlocksTruncate(160, walimplstest.NewTestMessageID(160)))
		qTracker.mu.Lock()
		assert.Equal(t, 1, qTracker.markActivatedCall)
		assert.Equal(t, 1, qTracker.persistNotifies)
		assert.Equal(t, streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_ACTIVE, qTracker.states[qVch].PKIndex.GetState())
		qTracker.mu.Unlock()
	})

	t.Run("quiet channel already persisted at ActivateTimeTick completes handover on volatile tick without stalling", func(t *testing.T) {
		ctx := context.Background()
		env := newTestEnv(t, syncScheduler{})
		env.client.assign(testTerm)
		const (
			qVch     = "p0_4v0"
			qColID   = int64(4)
			qIndexID = int64(315)
			qCutTT   = uint64(100)
			qActTT   = uint64(150)
		)
		buildBaseManifest(t, env, qVch, qColID, qIndexID, qCutTT, map[int64]int64{1: 10})
		qTracker := newStatefulVChannelTracker(qVch)
		qTracker.mu.Lock()
		qTracker.states[qVch] = VChannelState{
			EverWritten:                streamingpb.VChannelWriteHistory_VCHANNEL_WRITE_HISTORY_WRITTEN,
			Schema:                     bfSchema(),
			VChannelCheckpointTimeTick: qActTT,
			PKIndex: &streamingpb.PKIndexOfVChannel{
				IndexId:            qIndexID,
				FieldId:            100,
				CheckpointTimeTick: qCutTT,
				State:              streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_BACKFILLING,
				ActivateTimeTick:   qActTT,
				CutMessageId:       message.MustMarshalMessageID(walimplstest.NewTestMessageID(99)),
			},
		}
		qTracker.mu.Unlock()
		metas := map[string]*streamingpb.VChannelMeta{
			qVch: {
				Vchannel:           qVch,
				State:              streamingpb.VChannelState_VCHANNEL_STATE_NORMAL,
				CheckpointTimeTick: qActTT,
				CollectionInfo: &streamingpb.CollectionInfoOfVChannel{
					CollectionId: qColID,
					Schemas:      []*streamingpb.CollectionSchemaOfVChannel{{Schema: bfSchema()}},
					PkIndex: &streamingpb.PKIndexOfVChannel{
						IndexId:            qIndexID,
						FieldId:            100,
						CheckpointTimeTick: qCutTT,
						State:              streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_BACKFILLING,
						ActivateTimeTick:   qActTT,
						CutMessageId:       message.MustMarshalMessageID(walimplstest.NewTestMessageID(99)),
					},
				},
			},
		}
		qScanner := newFakeBackfillScanner(16)
		qRec, err := Recover(ctx, env.mgr, RecoveryParam{
			PChannelConfig: PChannelConfig{
				PChannel:      types.PChannelInfo{Name: "p0", Term: testTerm},
				Seed:          qActTT, // persisted lastObserved is already at ActivateTimeTick=150
				VChannelState: qTracker.get,
			},
			Metas: metas,
			OpenBackfillScanner: func(context.Context, string, message.MessageID) (BackfillScanner, error) {
				return qScanner, nil
			},
			ApplyActivateOutcome:  qTracker.applyActivate,
			MarkBackfillActivated: qTracker.markActivated,
		})
		require.NoError(t, err)
		require.NoError(t, qRec.Run(ctx))
		defer qRec.Close(ctx)

		_, err = qRec.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
			Vchannel: qVch, CollectionId: qColID, IndexId: qIndexID, CutTimeTick: qCutTT,
		})
		require.NoError(t, err)
		qScanner.ch <- bfInsertV2Msg(qVch, qColID, 10, 140, 2)
		qScanner.ch <- bfTimeTickMsg(145)
		// Channel is completely quiet after Seed=150; volatile tick 250 arrives.
		// flushTargetTT MUST use persisted max(150, 0, 150)=150 (NEVER volatile 250!),
		// so post-activation handover commits immediately with zero extra persisted ticks!
		qRec.ObserveVolatileTimeTick(250)
		qScanner.ch <- bfTimeTickMsg(250)

		require.Eventually(t, func() bool {
			qTracker.mu.Lock()
			defer qTracker.mu.Unlock()
			return qTracker.markActivatedCall == 1
		}, waitTimeout, time.Millisecond)
		require.False(t, qRec.BlocksTruncate(250, walimplstest.NewTestMessageID(250)))
		qTracker.mu.Lock()
		assert.Equal(t, streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_ACTIVE, qTracker.states[qVch].PKIndex.GetState())
		qTracker.mu.Unlock()
	})
}

func TestBackfillPrewarm_DelayedCloseAfterConcurrentRestartDoesNotDestroyNewEngine(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, syncScheduler{})
	const (
		vch     = "p0_1v0"
		colID   = int64(1)
		indexID = int64(215)
		cutTT   = uint64(100)
	)
	buildBaseManifest(t, env, vch, colID, indexID, cutTT, map[int64]int64{1: 10})
	tracker := newStatefulVChannelTracker(vch)
	scanner1 := newFakeBackfillScanner(16)
	scanner2 := newFakeBackfillScanner(16)
	openCalls := 0

	rec, err := Recover(ctx, env.mgr, RecoveryParam{
		PChannelConfig: PChannelConfig{
			PChannel:      types.PChannelInfo{Name: "p0", Term: testTerm},
			Seed:          90,
			VChannelState: tracker.get,
		},
		OpenBackfillScanner: func(context.Context, string, message.MessageID) (BackfillScanner, error) {
			openCalls++
			if openCalls == 1 {
				return scanner1, nil
			}
			return scanner2, nil
		},
		ApplyActivateOutcome: tracker.applyActivate,
	})
	require.NoError(t, err)
	require.NoError(t, rec.Run(ctx))
	defer rec.Close(ctx)

	tracker.setPrepared(vch, indexID, cutTT, 99)
	rec.ObserveMessage(ctx, bfPrepareMsg(vch, colID, indexID, cutTT, 99))
	rec.ObserveMessage(ctx, bfTimeTickMsg(120))

	// 1. First prewarm session reaches CAUGHT_UP (sess1.done is now closed).
	_, err = rec.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
		Vchannel: vch, CollectionId: colID, IndexId: indexID, CutTimeTick: cutTT,
	})
	require.NoError(t, err)
	scanner1.ch <- bfTimeTickMsg(120)
	waitPrewarmState(t, rec, vch, indexID, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP)

	// 2. Inject a transient write error on sess1's live engine so observeBackfillMessageLocked
	// fails transiently and returns a delayed after(ctx) closure.
	rec.mu.Lock()
	sess1Idx := rec.prewarms[vch].idx
	require.NotNil(t, sess1Idx)
	injectedErr := merr.WrapErrServiceUnavailableMsg("injected transient write error")
	sess1Idx.failWrites.Store(&injectedErr)
	rec.mu.Unlock()

	delayedAfter := rec.ObserveMessage(ctx, bfInsertV2Msg(vch, colID, 10, 130, 77))
	require.NotNil(t, delayedAfter)

	qResp, err := rec.QueryBackfillPrewarmState(ctx, &streamingpb.QueryBackfillPrewarmStateRequest{Vchannel: vch, IndexId: indexID})
	require.NoError(t, err)
	require.Equal(t, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_FAILED, qResp.GetState())
	require.Equal(t, streamingpb.BackfillPrewarmFailKind_BACKFILL_PREWARM_FAIL_KIND_TRANSIENT, qResp.GetFailKind())

	// 3. BEFORE delayedAfter runs, a concurrent StartBackfillPrewarm restarts prewarm for the SAME (vch, indexID)!
	resp2, err := rec.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
		Vchannel: vch, CollectionId: colID, IndexId: indexID, CutTimeTick: cutTT,
	})
	require.NoError(t, err)
	require.Equal(t, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_LOADING_BASE, resp2.GetState())
	scanner2.ch <- bfInsertV2Msg(vch, colID, 10, 130, 77)
	scanner2.ch <- bfTimeTickMsg(130)
	waitPrewarmState(t, rec, vch, indexID, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP)

	// 4. Now execute sess1's delayed after(ctx) closure — it MUST NOT close sess2's engine or delete indexDir!
	delayedAfter(ctx)

	_, statErr := os.Stat(indexDir(env.root, vch, indexID))
	require.NoError(t, statErr, "delayed close of old prewarm instance must not remove active replacement indexDir")

	// 5. sess2's engine continues accepting live writes and activates cleanly with all keys intact.
	require.Nil(t, rec.ObserveMessage(ctx, bfInsertV2Msg(vch, colID, 20, 140, 88)))
	if after := rec.ObserveMessage(ctx, bfActivateMsg(vch, colID, indexID, 150, false)); after != nil {
		after(ctx)
	}
	outcome, _, ok := rec.TakeActivateOutcome(vch, indexID, 150)
	require.True(t, ok)
	require.Equal(t, pkindexpb.ActivatePKIndexAckResult_ACTIVATED, outcome)
	activeIdx, err := rec.Manager().IndexOf(vch)
	require.NoError(t, err)
	require.NotNil(t, activeIdx)
	require.Equal(t, int64(10), partitionOf(t, activeIdx, 1))
	require.Equal(t, int64(10), partitionOf(t, activeIdx, 77))
	require.Equal(t, int64(20), partitionOf(t, activeIdx, 88))
}

func TestStartBackfillPrewarm_IdempotentAndTransientRetry(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, syncScheduler{})
	const (
		vch     = "p0_1v0"
		colID   = int64(1)
		indexID = int64(214)
		cutTT   = uint64(100)
	)
	tracker := newStatefulVChannelTracker(vch)
	scanner := newFakeBackfillScanner(16)

	rec, err := Recover(ctx, env.mgr, RecoveryParam{
		PChannelConfig: PChannelConfig{
			PChannel:      types.PChannelInfo{Name: "p0", Term: testTerm},
			Seed:          90,
			VChannelState: tracker.get,
		},
		OpenBackfillScanner: func(context.Context, string, message.MessageID) (BackfillScanner, error) {
			return scanner, nil
		},
	})
	require.NoError(t, err)
	require.NoError(t, rec.Run(ctx))
	defer rec.Close(ctx)

	tracker.setPrepared(vch, indexID, cutTT, 99)
	rec.ObserveMessage(ctx, bfPrepareMsg(vch, colID, indexID, cutTT, 99))
	rec.ObserveMessage(ctx, bfTimeTickMsg(120))

	// First attempt: base manifest not yet visible -> fails with TRANSIENT after bounded retries.
	_, err = rec.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
		Vchannel: vch, CollectionId: colID, IndexId: indexID, CutTimeTick: cutTT,
	})
	require.NoError(t, err)
	qResp := waitPrewarmState(t, rec, vch, indexID, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_FAILED)
	require.Equal(t, streamingpb.BackfillPrewarmFailKind_BACKFILL_PREWARM_FAIL_KIND_TRANSIENT, qResp.GetFailKind())
	// Pin must remain alive across transient failure so retry succeeds!
	require.True(t, rec.Manager().HasBackfillPin(vch))

	// Install base manifest and retry StartBackfillPrewarm -> succeeds cleanly!
	buildBaseManifest(t, env, vch, colID, indexID, cutTT, map[int64]int64{1: 10})
	resp, err := rec.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
		Vchannel: vch, CollectionId: colID, IndexId: indexID, CutTimeTick: cutTT,
	})
	require.NoError(t, err)
	require.Equal(t, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_LOADING_BASE, resp.GetState())

	scanner.ch <- bfTimeTickMsg(120)
	waitPrewarmState(t, rec, vch, indexID, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP)

	// Idempotent second call while CAUGHT_UP returns CAUGHT_UP without restarting.
	resp2, err := rec.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
		Vchannel: vch, CollectionId: colID, IndexId: indexID, CutTimeTick: cutTT,
	})
	require.NoError(t, err)
	require.Equal(t, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP, resp2.GetState())
}

func TestBackfillPrewarm_Phase2TimeoutFailsTransiently(t *testing.T) {
	origTimeout := backfillPhase2Timeout
	backfillPhase2Timeout = 40 * time.Millisecond
	t.Cleanup(func() { backfillPhase2Timeout = origTimeout })

	ctx := context.Background()
	env := newTestEnv(t, syncScheduler{})
	const (
		vch     = "p0_1v0"
		colID   = int64(1)
		indexID = int64(215)
		cutTT   = uint64(100)
	)
	tracker := newStatefulVChannelTracker(vch)
	scanner := newFakeBackfillScanner(16)

	rec, err := Recover(ctx, env.mgr, RecoveryParam{
		PChannelConfig: PChannelConfig{
			PChannel:      types.PChannelInfo{Name: "p0", Term: testTerm},
			Seed:          90,
			VChannelState: tracker.get,
		},
		OpenBackfillScanner: func(context.Context, string, message.MessageID) (BackfillScanner, error) {
			return scanner, nil
		},
	})
	require.NoError(t, err)
	require.NoError(t, rec.Run(ctx))
	defer rec.Close(ctx)

	tracker.setPrepared(vch, indexID, cutTT, 99)
	rec.ObserveMessage(ctx, bfPrepareMsg(vch, colID, indexID, cutTT, 99))
	// Advance live ObservedTimeTick just slightly above cutTT so Phase 1 exits
	// immediately into Phase 2, then leave scanner silent (stalled quiet channel).
	rec.ObserveMessage(ctx, bfTimeTickMsg(105))
	buildBaseManifest(t, env, vch, colID, indexID, cutTT, map[int64]int64{1: 10})

	_, err = rec.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
		Vchannel: vch, CollectionId: colID, IndexId: indexID, CutTimeTick: cutTT,
	})
	require.NoError(t, err)

	qResp := waitPrewarmState(t, rec, vch, indexID, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_FAILED)
	require.Equal(t, streamingpb.BackfillPrewarmFailKind_BACKFILL_PREWARM_FAIL_KIND_TRANSIENT, qResp.GetFailKind())
	require.Contains(t, qResp.GetFailReason(), "phase 2 handoff timed out")
	// Pin stays alive and scanner was closed so coordinator can retry cleanly.
	require.True(t, rec.Manager().HasBackfillPin(vch))
	select {
	case <-scanner.closed:
	case <-time.After(waitTimeout):
		t.Fatal("scanner was not closed after phase 2 timeout")
	}
}

func TestBackfillPrewarm_OutOfLockBatchedStagingDrainAndRoundCap(t *testing.T) {
	t.Run("out-of-lock drain preserves order across concurrent live appends", func(t *testing.T) {
		ctx := context.Background()
		env := newTestEnv(t, syncScheduler{})
		const (
			vch     = "p0_1v0"
			colID   = int64(1)
			indexID = int64(216)
			cutTT   = uint64(100)
		)
		tracker := newStatefulVChannelTracker(vch)
		scanner := newFakeBackfillScanner(16)

		rec, err := Recover(ctx, env.mgr, RecoveryParam{
			PChannelConfig: PChannelConfig{
				PChannel:      types.PChannelInfo{Name: "p0", Term: testTerm},
				Seed:          90,
				VChannelState: tracker.get,
			},
			OpenBackfillScanner: func(context.Context, string, message.MessageID) (BackfillScanner, error) {
				return scanner, nil
			},
		})
		require.NoError(t, err)
		require.NoError(t, rec.Run(ctx))
		defer rec.Close(ctx)

		tracker.setPrepared(vch, indexID, cutTT, 99)
		rec.ObserveMessage(ctx, bfPrepareMsg(vch, colID, indexID, cutTT, 99))
		rec.ObserveMessage(ctx, bfTimeTickMsg(105))
		buildBaseManifest(t, env, vch, colID, indexID, cutTT, map[int64]int64{1: 10})

		// Hold Phase 2 open until live observe appends messages > handoffTT into stagingBuffer.
		_, err = rec.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
			Vchannel: vch, CollectionId: colID, IndexId: indexID, CutTimeTick: cutTT,
		})
		require.NoError(t, err)

		require.Eventually(t, func() bool {
			rec.mu.Lock()
			defer rec.mu.Unlock()
			s := rec.prewarms[vch]
			return s != nil && s.handoffTT >= 105
		}, waitTimeout, time.Millisecond)

		// Stage ordered mutations > handoffTT (105):
		// #106 deletes PK 1 (from R_base), #107 re-inserts PK 1 in partition 20, #108 inserts PK 2.
		// Strict ordering during out-of-lock drain MUST allow #107 after #106 without DUPLICATE_PK.
		rec.ObserveMessage(ctx, bfDeleteMsg(vch, colID, common.AllPartitionsID, 106, 1))
		rec.ObserveMessage(ctx, bfInsertV2Msg(vch, colID, 20, 107, 1))
		rec.ObserveMessage(ctx, bfInsertV2Msg(vch, colID, 20, 108, 2))

		// Release scanner through handoffTT = 105 and immediately stream concurrent
		// live inserts while attachLiveFromStaging is draining out-of-lock.
		scanner.ch <- bfTimeTickMsg(105)
		for tt := uint64(109); tt <= 118; tt++ {
			rec.ObserveMessage(ctx, bfInsertV2Msg(vch, colID, 30, tt, int64(tt)))
		}
		rec.ObserveMessage(ctx, bfTimeTickMsg(119))

		qResp := waitPrewarmState(t, rec, vch, indexID, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP)
		require.EqualValues(t, 119, qResp.GetReplayedTimeTick())

		// Activate and verify every staged + concurrent live mutation landed in exact order.
		if after := rec.ObserveMessage(ctx, bfActivateMsg(vch, colID, indexID, 120, false)); after != nil {
			after(ctx)
		}
		outcome, reason, ok := rec.TakeActivateOutcome(vch, indexID, 120)
		require.True(t, ok)
		require.Equal(t, pkindexpb.ActivatePKIndexAckResult_ACTIVATED, outcome, "reason=%s", reason)

		activeIdx, err := rec.Manager().IndexOf(vch)
		require.NoError(t, err)
		require.NotNil(t, activeIdx)
		require.Equal(t, int64(20), partitionOf(t, activeIdx, 1))
		require.Equal(t, int64(20), partitionOf(t, activeIdx, 2))
		for pk := int64(109); pk <= 118; pk++ {
			require.Equal(t, int64(30), partitionOf(t, activeIdx, pk), "pk %d must survive concurrent handoff drain", pk)
		}
	})

	t.Run("non-converging drain round cap fails transiently and allows retry", func(t *testing.T) {
		origRounds := maxBackfillStagingDrainRounds
		maxBackfillStagingDrainRounds = 0
		t.Cleanup(func() { maxBackfillStagingDrainRounds = origRounds })

		ctx := context.Background()
		env := newTestEnv(t, syncScheduler{})
		const (
			vch     = "p0_1v0"
			colID   = int64(1)
			indexID = int64(217)
			cutTT   = uint64(100)
		)
		tracker := newStatefulVChannelTracker(vch)
		scanner1 := newFakeBackfillScanner(16)
		scanner2 := newFakeBackfillScanner(16)
		openCalls := 0

		rec, err := Recover(ctx, env.mgr, RecoveryParam{
			PChannelConfig: PChannelConfig{
				PChannel:      types.PChannelInfo{Name: "p0", Term: testTerm},
				Seed:          90,
				VChannelState: tracker.get,
			},
			OpenBackfillScanner: func(context.Context, string, message.MessageID) (BackfillScanner, error) {
				openCalls++
				if openCalls == 1 {
					return scanner1, nil
				}
				return scanner2, nil
			},
		})
		require.NoError(t, err)
		require.NoError(t, rec.Run(ctx))
		defer rec.Close(ctx)

		tracker.setPrepared(vch, indexID, cutTT, 99)
		rec.ObserveMessage(ctx, bfPrepareMsg(vch, colID, indexID, cutTT, 99))
		rec.ObserveMessage(ctx, bfTimeTickMsg(105))
		buildBaseManifest(t, env, vch, colID, indexID, cutTT, map[int64]int64{1: 10})

		_, err = rec.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
			Vchannel: vch, CollectionId: colID, IndexId: indexID, CutTimeTick: cutTT,
		})
		require.NoError(t, err)

		require.Eventually(t, func() bool {
			rec.mu.Lock()
			defer rec.mu.Unlock()
			s := rec.prewarms[vch]
			return s != nil && s.handoffTT >= 105
		}, waitTimeout, time.Millisecond)

		// Stage one message > handoffTT while maxBackfillStagingDrainRounds == 0.
		rec.ObserveMessage(ctx, bfInsertV2Msg(vch, colID, 20, 106, 2))
		scanner1.ch <- bfTimeTickMsg(105)

		qResp := waitPrewarmState(t, rec, vch, indexID, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_FAILED)
		require.Equal(t, streamingpb.BackfillPrewarmFailKind_BACKFILL_PREWARM_FAIL_KIND_TRANSIENT, qResp.GetFailKind())
		require.Contains(t, qResp.GetFailReason(), "did not converge")
		require.True(t, rec.Manager().HasBackfillPin(vch))

		// Restore round budget and retry StartBackfillPrewarm -> recovers cleanly.
		maxBackfillStagingDrainRounds = origRounds
		_, err = rec.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
			Vchannel: vch, CollectionId: colID, IndexId: indexID, CutTimeTick: cutTT,
		})
		require.NoError(t, err)
		scanner2.ch <- bfInsertV2Msg(vch, colID, 20, 106, 2)
		scanner2.ch <- bfTimeTickMsg(106)
		waitPrewarmState(t, rec, vch, indexID, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP)
	})
}

type blockingCloseScanner struct {
	*fakeBackfillScanner
	closeEntered chan struct{}
	closeRelease chan struct{}
	enterOnce    sync.Once
}

func (s *blockingCloseScanner) Close() error {
	s.enterOnce.Do(func() {
		if s.closeEntered != nil {
			close(s.closeEntered)
		}
	})
	if s.closeRelease != nil {
		<-s.closeRelease
	}
	return s.fakeBackfillScanner.Close()
}

func TestStartBackfillPrewarm_ConcurrentRetryTimeoutDoesNotRaceRunningSession(t *testing.T) {
	t.Run("transient retry caller timeout preserves r.prewarms and indexDir until old goroutine exits", func(t *testing.T) {
		ctx := context.Background()
		env := newTestEnv(t, syncScheduler{})
		const (
			vch     = "p0_1v0"
			colID   = int64(1)
			indexID = int64(220)
			cutTT   = uint64(100)
		)
		buildBaseManifest(t, env, vch, colID, indexID, cutTT, map[int64]int64{1: 10})
		tracker := newStatefulVChannelTracker(vch)

		closeEntered := make(chan struct{})
		closeRelease := make(chan struct{})
		var releaseOnce sync.Once
		releaseOld := func() { releaseOnce.Do(func() { close(closeRelease) }) }
		t.Cleanup(releaseOld)

		scanner1 := &blockingCloseScanner{
			fakeBackfillScanner: newFakeBackfillScanner(16),
			closeEntered:        closeEntered,
			closeRelease:        closeRelease,
		}
		scanner2 := newFakeBackfillScanner(16)
		var openMu sync.Mutex
		openCount := 0

		rec, err := Recover(ctx, env.mgr, RecoveryParam{
			PChannelConfig: PChannelConfig{
				PChannel:      types.PChannelInfo{Name: "p0", Term: testTerm},
				Seed:          90,
				VChannelState: tracker.get,
			},
			OpenBackfillScanner: func(context.Context, string, message.MessageID) (BackfillScanner, error) {
				openMu.Lock()
				defer openMu.Unlock()
				openCount++
				if openCount == 1 {
					return scanner1, nil
				}
				return scanner2, nil
			},
			ApplyActivateOutcome: tracker.applyActivate,
		})
		require.NoError(t, err)
		require.NoError(t, rec.Run(ctx))
		defer rec.Close(ctx)

		tracker.setPrepared(vch, indexID, cutTT, 99)
		rec.ObserveMessage(ctx, bfPrepareMsg(vch, colID, indexID, cutTT, 99))
		rec.ObserveMessage(ctx, bfTimeTickMsg(120))

		_, err = rec.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
			Vchannel: vch, CollectionId: colID, IndexId: indexID, CutTimeTick: cutTT,
		})
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			rec.mu.Lock()
			defer rec.mu.Unlock()
			s := rec.prewarms[vch]
			return s != nil && s.handoffTT == 120
		}, waitTimeout, time.Millisecond)

		// Force transient failure via staging buffer cap while old runBackfillPrewarm
		// goroutine blocks inside scanner1.Close() (before sess1.done closes).
		rec.mu.Lock()
		oldSess := rec.prewarms[vch]
		oldSess.stagingBuffer = make([]message.ImmutableMessage, maxBackfillStagingBufferMessages)
		rec.mu.Unlock()

		rec.ObserveMessage(ctx, bfInsertV2Msg(vch, colID, 10, 125, 2))
		select {
		case <-closeEntered:
		case <-time.After(waitTimeout):
			t.Fatal("old prewarm goroutine did not enter scanner1.Close()")
		}

		// Caller 1 retries with a short timeout while oldSess is STILL active.
		shortCtx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
		defer cancel()
		_, err = rec.StartBackfillPrewarm(shortCtx, &streamingpb.StartBackfillPrewarmRequest{
			Vchannel: vch, CollectionId: colID, IndexId: indexID, CutTimeTick: cutTT,
		})
		require.ErrorIs(t, err, context.DeadlineExceeded)

		// r.prewarms[vch] MUST still point to oldSess and indexDir MUST still exist!
		rec.mu.Lock()
		require.Same(t, oldSess, rec.prewarms[vch], "timed-out retry must not strip r.prewarms while old goroutine is active")
		require.NotNil(t, oldSess.idx, "timed-out retry must not detach oldSess.idx while old goroutine is active")
		rec.mu.Unlock()
		_, statErr := os.Stat(indexDir(env.root, vch, indexID))
		require.NoError(t, statErr, "timed-out retry must not RemoveAll shared indexDir while old goroutine is active")

		// Concurrent callers 2 & 3 wait cleanly on <-oldSess.done without starting duplicate engines.
		var wg sync.WaitGroup
		errCh := make(chan error, 2)
		for range 2 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, callErr := rec.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
					Vchannel: vch, CollectionId: colID, IndexId: indexID, CutTimeTick: cutTT,
				})
				errCh <- callErr
			}()
		}
		time.Sleep(20 * time.Millisecond)
		openMu.Lock()
		require.Equal(t, 1, openCount, "must not open replacement scanner before old prewarm exits")
		openMu.Unlock()

		// Unblock old goroutine -> both callers complete cleanly, single replacement session starts and catches up.
		releaseOld()
		wg.Wait()
		close(errCh)
		for callErr := range errCh {
			require.NoError(t, callErr)
		}

		scanner2.ch <- bfInsertV2Msg(vch, colID, 10, 125, 2)
		scanner2.ch <- bfTimeTickMsg(125)
		waitPrewarmState(t, rec, vch, indexID, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP)
		if after := rec.ObserveMessage(ctx, bfActivateMsg(vch, colID, indexID, 130, false)); after != nil {
			after(ctx)
		}
		activeIdx, err := rec.Manager().IndexOf(vch)
		require.NoError(t, err)
		require.NotNil(t, activeIdx)
		require.Equal(t, int64(10), partitionOf(t, activeIdx, 1))
		require.Equal(t, int64(10), partitionOf(t, activeIdx, 2))
	})

	t.Run("stale different-indexID replacement timeout preserves old session until exit", func(t *testing.T) {
		ctx := context.Background()
		env := newTestEnv(t, syncScheduler{})
		const (
			vch      = "p0_2v0"
			colID    = int64(2)
			oldIdxID = int64(221)
			newIdxID = int64(222)
			cutTT    = uint64(100)
		)
		buildBaseManifest(t, env, vch, colID, oldIdxID, cutTT, map[int64]int64{1: 10})
		tracker := newStatefulVChannelTracker(vch)

		closeEntered := make(chan struct{})
		closeRelease := make(chan struct{})
		var releaseOnce sync.Once
		releaseOld := func() { releaseOnce.Do(func() { close(closeRelease) }) }
		t.Cleanup(releaseOld)

		scanner1 := &blockingCloseScanner{
			fakeBackfillScanner: newFakeBackfillScanner(16),
			closeEntered:        closeEntered,
			closeRelease:        closeRelease,
		}
		scanner2 := newFakeBackfillScanner(16)
		var openMu sync.Mutex
		openCount := 0

		rec, err := Recover(ctx, env.mgr, RecoveryParam{
			PChannelConfig: PChannelConfig{
				PChannel:      types.PChannelInfo{Name: "p0", Term: testTerm},
				Seed:          90,
				VChannelState: tracker.get,
			},
			OpenBackfillScanner: func(context.Context, string, message.MessageID) (BackfillScanner, error) {
				openMu.Lock()
				defer openMu.Unlock()
				openCount++
				if openCount == 1 {
					return scanner1, nil
				}
				return scanner2, nil
			},
		})
		require.NoError(t, err)
		require.NoError(t, rec.Run(ctx))
		defer rec.Close(ctx)

		tracker.setPrepared(vch, oldIdxID, cutTT, 99)
		rec.ObserveMessage(ctx, bfPrepareMsg(vch, colID, oldIdxID, cutTT, 99))
		rec.ObserveMessage(ctx, bfTimeTickMsg(120))

		_, err = rec.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
			Vchannel: vch, CollectionId: colID, IndexId: oldIdxID, CutTimeTick: cutTT,
		})
		require.NoError(t, err)
		waitPrewarmState(t, rec, vch, oldIdxID, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_REPLAYING)

		// Replace pin with newIdxID while oldIdxID session is still running.
		buildBaseManifest(t, env, vch, colID, newIdxID, 130, map[int64]int64{1: 10})
		tracker.setPrepared(vch, newIdxID, 130, 129)
		rec.Manager().SetBackfillPin(vch, BackfillPin{
			CollectionID: colID,
			IndexID:      newIdxID,
			CutTimeTick:  130,
			CutMessageID: walimplstest.NewTestMessageID(129),
		})
		rec.mu.Lock()
		oldSess := rec.prewarms[vch]
		rec.mu.Unlock()

		// Short-timeout StartBackfillPrewarm for newIdxID cancels oldSess, hits timeout while
		// oldSess blocks in scanner1.Close(), and MUST NOT delete r.prewarms[vch] prematurely.
		shortCtx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
		defer cancel()
		_, err = rec.StartBackfillPrewarm(shortCtx, &streamingpb.StartBackfillPrewarmRequest{
			Vchannel: vch, CollectionId: colID, IndexId: newIdxID, CutTimeTick: 130,
		})
		require.ErrorIs(t, err, context.DeadlineExceeded)
		select {
		case <-closeEntered:
		case <-time.After(waitTimeout):
			t.Fatal("stale session was not canceled")
		}
		rec.mu.Lock()
		require.Same(t, oldSess, rec.prewarms[vch])
		rec.mu.Unlock()

		// Once oldSess finishes exiting, subsequent StartBackfillPrewarm for newIdxID succeeds.
		releaseOld()
		_, err = rec.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
			Vchannel: vch, CollectionId: colID, IndexId: newIdxID, CutTimeTick: 130,
		})
		require.NoError(t, err)
		scanner2.ch <- bfTimeTickMsg(130)
		waitPrewarmState(t, rec, vch, newIdxID, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP)
	})
}

func TestPostActivateFloor_PartialHandoverBelowFlushTargetStillCompletes(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, asyncScheduler{})
	env.client.assign(testTerm)
	// Set ActiveBytes = 1 so the promoted index immediately triggers a size-based handover
	// at lastObserved=150 (< flushTargetTT=200), clearing dirtyFlag before TimeTick(205) arrives.
	env.setParams(func(p *Params) { p.ActiveBytes = 1 })
	const (
		vch     = "p0_1v0"
		colID   = int64(1)
		indexID = int64(225)
		cutTT   = uint64(100)
		actTT   = uint64(200)
	)
	buildBaseManifest(t, env, vch, colID, indexID, cutTT, map[int64]int64{1: 10})
	tracker := newStatefulVChannelTracker(vch)
	scanner := newFakeBackfillScanner(16)

	rec, err := Recover(ctx, env.mgr, RecoveryParam{
		PChannelConfig: PChannelConfig{
			PChannel:      types.PChannelInfo{Name: "p0", Term: testTerm},
			Seed:          90,
			VChannelState: tracker.get,
		},
		OpenBackfillScanner: func(context.Context, string, message.MessageID) (BackfillScanner, error) {
			return scanner, nil
		},
		ApplyActivateOutcome: func(vchannel string, idxID int64, activateTT uint64, activateNow, deferredSecondary bool, failReason string) {
			if !activateNow {
				tracker.applyActivate(vchannel, idxID, activateTT, false, deferredSecondary, failReason)
			}
		},
		MarkBackfillActivated: tracker.markActivated,
	})
	require.NoError(t, err)
	require.NoError(t, rec.Run(ctx))
	defer rec.Close(ctx)

	tracker.setPrepared(vch, indexID, cutTT, 99)
	rec.ObserveMessage(ctx, bfPrepareMsg(vch, colID, indexID, cutTT, 99))
	rec.ObserveMessage(ctx, bfInsertV2Msg(vch, colID, 10, 140, 2))
	rec.ObserveMessage(ctx, bfTimeTickMsg(150))

	_, err = rec.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
		Vchannel: vch, CollectionId: colID, IndexId: indexID, CutTimeTick: cutTT,
	})
	require.NoError(t, err)
	scanner.ch <- bfInsertV2Msg(vch, colID, 10, 140, 2)
	scanner.ch <- bfTimeTickMsg(150)
	waitPrewarmState(t, rec, vch, indexID, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP)

	// Activate at 200 while lastObserved is still 150: size-triggered handover runs immediately
	// and commits at 150 (< flushTargetTT=200)!
	if after := rec.ObserveMessage(ctx, bfActivateMsg(vch, colID, indexID, actTT, false)); after != nil {
		after(ctx)
	}
	activeIdx, err := rec.Manager().IndexOf(vch)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		return activeIdx.LastCommittedTimeTick() == 150
	}, waitTimeout, time.Millisecond)

	// Floor and dirty status MUST remain intact; MarkBackfillActivated MUST NOT have fired yet.
	require.True(t, rec.BlocksTruncate(200, walimplstest.NewTestMessageID(200)))
	require.True(t, activeIdx.dirty(), "refreshDirty must keep idx dirty while postActivateTruncateFloor is unsatisfied")
	tracker.mu.Lock()
	require.Zero(t, tracker.markActivatedCall)
	tracker.mu.Unlock()

	// Now advance persisted TimeTick to 205 with NO further DML writes on vch:
	// the explicit flush at flushTargetTT=200 MUST still trigger, clear the floor, and fire MarkBackfillActivated!
	rec.ObserveMessage(ctx, bfTimeTickMsg(205))
	require.Eventually(t, func() bool {
		tracker.mu.Lock()
		defer tracker.mu.Unlock()
		return tracker.markActivatedCall == 1
	}, waitTimeout, time.Millisecond)
	require.False(t, rec.BlocksTruncate(205, walimplstest.NewTestMessageID(205)))
	require.EqualValues(t, 205, activeIdx.LastCommittedTimeTick())
}
