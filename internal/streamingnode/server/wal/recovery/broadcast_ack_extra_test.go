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
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	snpkindex "github.com/milvus-io/milvus/internal/streamingnode/server/pkindex"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/messageack"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func newAckExtraCreateIndex(t *testing.T, vchannel string, timeTick uint64, indexType string) message.ImmutableMessage {
	return newBroadcastAckMessageWith(t, message.NewCreateIndexMessageBuilderV2().
		WithHeader(&message.CreateIndexMessageHeader{CollectionId: 1, FieldId: 100, IndexId: 7, IndexType: indexType}).
		WithBody(&message.CreateIndexMessageBody{}).
		WithBroadcast([]string{vchannel}), 1, timeTick)
}

func newAckExtraInsert(t *testing.T, timeTick uint64) message.ImmutableMessage {
	return message.CreateTestInsertMessage(t, 1, 1, timeTick, walimplstest.NewTestMessageID(int64(timeTick))).
		IntoImmutableMessage(walimplstest.NewTestMessageID(int64(timeTick)))
}

// newAckExtraStorage returns a recovery storage whose vchannel manager has
// observed msgs on vchannel v1.
func newAckExtraStorage(t *testing.T, msgs ...message.ImmutableMessage) *recoveryStorageImpl {
	manager, err := vchannel.NewPChannelRecoveryManager(vchannel.PChannelManagerConfig{PChannel: "p1"})
	require.NoError(t, err)
	t.Cleanup(manager.Close)
	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	createID := walimplstest.NewTestMessageID(1)
	all := append([]message.ImmutableMessage{
		message.CreateTestCreateCollectionMessage(t, 1, 1, createID).IntoImmutableMessage(createID),
	}, msgs...)
	for _, msg := range all {
		owner := tracker.Track(msg)
		retained := owner.Clone()
		manager.ObserveMessage(context.Background(), retained)
		retained.Release()
		owner.Release()
	}
	return &recoveryStorageImpl{vchannelManager: manager}
}

func ackExtraOutcome(t *testing.T, extra *anypb.Any) pkindexpb.CreateIndexAckResult_Outcome {
	t.Helper()
	require.NotNil(t, extra)
	result := &pkindexpb.CreateIndexAckResult{}
	require.NoError(t, extra.UnmarshalTo(result))
	return result.GetOutcome()
}

func setNodePKIndexEnabled(t *testing.T, value string) {
	params := paramtable.Get()
	params.Save(params.StreamingCfg.PKIndexEnabled.Key, value)
	t.Cleanup(func() { params.Reset(params.StreamingCfg.PKIndexEnabled.Key) })
}

func TestBroadcastAckExtra(t *testing.T) {
	paramtable.Init()
	pk := common.KVIndexType

	t.Run("enabled on an empty vchannel", func(t *testing.T) {
		setNodePKIndexEnabled(t, "true")
		msg := newAckExtraCreateIndex(t, "v1", 5, pk)
		r := newAckExtraStorage(t, msg)
		require.Equal(t, pkindexpb.CreateIndexAckResult_ENABLED, ackExtraOutcome(t, r.broadcastAckExtraLocked(msg)))
	})

	t.Run("not empty after a write", func(t *testing.T) {
		setNodePKIndexEnabled(t, "true")
		msg := newAckExtraCreateIndex(t, "v1", 5, pk)
		r := newAckExtraStorage(t, newAckExtraInsert(t, 3), msg)
		require.Equal(t, pkindexpb.CreateIndexAckResult_NOT_EMPTY, ackExtraOutcome(t, r.broadcastAckExtraLocked(msg)))
	})

	t.Run("not empty when the index was enabled by another CreateIndex", func(t *testing.T) {
		setNodePKIndexEnabled(t, "true")
		r := newAckExtraStorage(t, newAckExtraCreateIndex(t, "v1", 5, pk))
		require.Equal(t, pkindexpb.CreateIndexAckResult_NOT_EMPTY,
			ackExtraOutcome(t, r.broadcastAckExtraLocked(newAckExtraCreateIndex(t, "v1", 6, pk))))
	})

	t.Run("enabled even when node create switch is off", func(t *testing.T) {
		setNodePKIndexEnabled(t, "false")
		msg := newAckExtraCreateIndex(t, "v1", 5, pk)
		r := newAckExtraStorage(t, msg)
		require.Equal(t, pkindexpb.CreateIndexAckResult_ENABLED, ackExtraOutcome(t, r.broadcastAckExtraLocked(msg)))
	})

	t.Run("no extra for other messages", func(t *testing.T) {
		setNodePKIndexEnabled(t, "true")
		r := newAckExtraStorage(t)
		require.Nil(t, r.broadcastAckExtraLocked(newAckExtraCreateIndex(t, "p1_vcchan", 5, pk)))
		require.Nil(t, r.broadcastAckExtraLocked(newAckExtraCreateIndex(t, "v1", 5, "STL_SORT")))
		require.Nil(t, r.broadcastAckExtraLocked(newAckExtraInsert(t, 5)))
	})
}

func TestBroadcastAckModulePassesExtraAcrossRetry(t *testing.T) {
	module := newBroadcastAckModule(moduleapi.Runtime{})
	module.retryDelay = time.Millisecond
	t.Cleanup(module.Close)
	extra, err := anypb.New(&pkindexpb.CreateIndexAckResult{Outcome: pkindexpb.CreateIndexAckResult_ENABLED})
	require.NoError(t, err)
	got := make(chan *anypb.Any, 2)
	attempt := 0
	module.ack = func(_ context.Context, _ message.ImmutableMessage, e *anypb.Any) error {
		attempt++
		got <- e
		if attempt == 1 {
			return errors.New("coordinator unavailable")
		}
		return nil
	}
	msg := newAckExtraCreateIndex(t, "v1", 10, common.KVIndexType)
	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	module.Accept(tracker.Track(msg), extra)

	for range 2 {
		select {
		case e := <-got:
			require.True(t, proto.Equal(extra, e))
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for broadcast ack attempts")
		}
	}
}

func newAckExtraPrepareBackfill(t *testing.T, vchannel string, indexID int64, timeTick uint64) message.ImmutableMessage {
	return newBroadcastAckMessageWith(t, message.NewPreparePKIndexBackfillMessageBuilderV2().
		WithHeader(&message.PreparePKIndexBackfillMessageHeader{
			DbId:         1,
			CollectionId: 1,
			FieldId:      100,
			IndexId:      indexID,
			JobId:        99,
		}).
		WithBody(&message.PreparePKIndexBackfillMessageBody{}).
		WithBroadcast([]string{vchannel}), 1, timeTick)
}

func newAckExtraActivatePKIndex(t *testing.T, vchannel string, indexID int64, timeTick uint64) message.ImmutableMessage {
	return newBroadcastAckMessageWith(t, message.NewActivatePKIndexMessageBuilderV2().
		WithHeader(&message.ActivatePKIndexMessageHeader{
			DbId:         1,
			CollectionId: 1,
			FieldId:      100,
			IndexId:      indexID,
			JobId:        99,
		}).
		WithBody(&message.ActivatePKIndexMessageBody{}).
		WithBroadcast([]string{vchannel}), 1, timeTick)
}

func TestBroadcastAckExtraPKIndexBackfill(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()

	t.Run("disabled when pkindex recovery module is nil leaves PKIndex nil and allows WAL reopen", func(t *testing.T) {
		prep := newAckExtraPrepareBackfill(t, "v1", 7, 10)
		act := newAckExtraActivatePKIndex(t, "v1", 7, 20)
		r := newAckExtraStorage(t)
		tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
		for _, m := range []message.ImmutableMessage{prep, act} {
			owner := tracker.Track(m)
			dispatch := owner.Clone()
			after, err := r.observeModulesMessage(ctx, dispatch)
			dispatch.Release()
			owner.Release()
			require.NoError(t, err)
			if after != nil {
				after(ctx)
			}
		}

		extra := r.broadcastAckExtraLocked(prep)
		require.NotNil(t, extra)
		prepRes := &pkindexpb.PreparePKIndexBackfillAckResult{}
		require.NoError(t, extra.UnmarshalTo(prepRes))
		require.Equal(t, pkindexpb.PreparePKIndexBackfillAckResult_DISABLED, prepRes.GetOutcome())

		extra = r.broadcastAckExtraLocked(act)
		require.NotNil(t, extra)
		actRes := &pkindexpb.ActivatePKIndexAckResult{}
		require.NoError(t, extra.UnmarshalTo(actRes))
		require.Equal(t, pkindexpb.ActivatePKIndexAckResult_DISABLED, actRes.GetOutcome())

		// Verify VChannelMeta did NOT persist a BACKFILLING PKIndex and passes WAL reopen guard.
		st, ok := r.vchannelManager.PKIndexState("v1")
		require.True(t, ok)
		require.Nil(t, st.PKIndex)
		persisted := map[string]*streamingpb.VChannelMeta{}
		for _, snap := range r.vchannelManager.ConsumeDirtySnapshots() {
			if snap.ModuleName() == moduleapi.ModuleNameVChannel {
				meta := proto.Clone(snap.Payload()).(*streamingpb.VChannelMeta)
				persisted[meta.GetVchannel()] = meta
			}
			snap.MarkPersisted()
		}
		require.NoError(t, checkNoActivePKIndexWhenManagerNil(persisted))

		// Control channel messages produce no extra.
		require.Nil(t, r.broadcastAckExtraLocked(newAckExtraPrepareBackfill(t, "p1_vcchan", 7, 10)))
		require.Nil(t, r.broadcastAckExtraLocked(newAckExtraActivatePKIndex(t, "p1_vcchan", 7, 20)))
	})

	t.Run("prepared, already exists, and activate outcome with live pkindex module", func(t *testing.T) {
		prep1 := newAckExtraPrepareBackfill(t, "v1", 7, 10)
		prep2 := newAckExtraPrepareBackfill(t, "v1", 8, 12)
		act := newAckExtraActivatePKIndex(t, "v1", 7, 20)

		r := newAckExtraStorage(t)
		env := snpkindex.NewFakeEnv(t, t.TempDir())
		rec, err := snpkindex.Recover(ctx, env.Manager, snpkindex.RecoveryParam{
			PChannelConfig: snpkindex.PChannelConfig{
				PChannel: types.PChannelInfo{Name: "p1", Term: 1},
				VChannelState: func(vch string) (snpkindex.VChannelState, bool) {
					st, ok := r.vchannelManager.PKIndexState(vch)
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
			ApplyActivateOutcome: func(vchannel string, indexID int64, activateTT uint64, activateNow, deferredSecondary bool, failReason string) {
				r.vchannelManager.ApplyActivatePKIndexOutcome(vchannel, indexID, activateTT, activateNow, deferredSecondary, failReason)
			},
		})
		require.NoError(t, err)
		require.NoError(t, rec.Run(ctx))
		t.Cleanup(func() { rec.Close(ctx) })
		r.pkindex = rec

		tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
		observeThroughModules := func(m message.ImmutableMessage) {
			owner := tracker.Track(m)
			dispatch := owner.Clone()
			after, err := r.observeModulesMessage(ctx, dispatch)
			dispatch.Release()
			owner.Release()
			require.NoError(t, err)
			if after != nil {
				after(ctx)
			}
		}

		observeThroughModules(prep1)
		prepRes := &pkindexpb.PreparePKIndexBackfillAckResult{}
		require.NoError(t, r.broadcastAckExtraLocked(prep1).UnmarshalTo(prepRes))
		require.Equal(t, pkindexpb.PreparePKIndexBackfillAckResult_PREPARED, prepRes.GetOutcome())

		// Second prepare sees existing BACKFILLING entry -> ALREADY_EXISTS.
		observeThroughModules(prep2)
		prepRes2 := &pkindexpb.PreparePKIndexBackfillAckResult{}
		require.NoError(t, r.broadcastAckExtraLocked(prep2).UnmarshalTo(prepRes2))
		require.Equal(t, pkindexpb.PreparePKIndexBackfillAckResult_ALREADY_EXISTS, prepRes2.GetOutcome())

		// Activate without prewarm -> NOT_PREWARMED with non-empty reason.
		observeThroughModules(act)
		actRes := &pkindexpb.ActivatePKIndexAckResult{}
		require.NoError(t, r.broadcastAckExtraLocked(act).UnmarshalTo(actRes))
		require.Equal(t, pkindexpb.ActivatePKIndexAckResult_NOT_PREWARMED, actRes.GetOutcome())
		require.NotEmpty(t, actRes.GetFailReason())
	})
}

func TestWithBackfillScannerOpenerPropagatesToStagedPKIndex(t *testing.T) {
	ctx := context.Background()
	r := newAckExtraStorage(t)
	env := snpkindex.NewFakeEnv(t, t.TempDir())
	// Stage-time initRecoveryModules creates r.pkindex while openBackfillScanner is still nil.
	rec, err := snpkindex.Recover(ctx, env.Manager, snpkindex.RecoveryParam{
		PChannelConfig: snpkindex.PChannelConfig{
			PChannel: types.PChannelInfo{Name: "p1", Term: 2},
			VChannelState: func(vch string) (snpkindex.VChannelState, bool) {
				st, ok := r.vchannelManager.PKIndexState(vch)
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
	})
	require.NoError(t, err)
	require.NoError(t, rec.Run(ctx))
	t.Cleanup(func() { rec.Close(ctx) })
	r.pkindex = rec

	// Prepare backfill on v1 so StartBackfillPrewarm reaches the opener check.
	prep := newAckExtraPrepareBackfill(t, "v1", 7, 10)
	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	owner := tracker.Track(prep)
	dispatch := owner.Clone()
	after, err := r.observeModulesMessage(ctx, dispatch)
	dispatch.Release()
	owner.Release()
	require.NoError(t, err)
	if after != nil {
		after(ctx)
	}

	// Before WithBackfillScannerOpener is applied, StartBackfillPrewarm rejects with unavailable opener.
	_, err = r.pkindex.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
		Vchannel:     "v1",
		CollectionId: 1,
		IndexId:      7,
		CutTimeTick:  10,
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "backfill scanner opener is unavailable")

	// Simulating FrozenSnapshot.Recover applying opts after Stage must propagate the opener into r.pkindex.
	WithBackfillScannerOpener(func(context.Context, string, message.MessageID) (snpkindex.BackfillScanner, error) {
		return nil, errors.New("test scanner sentinel")
	})(r)

	resp, err := r.pkindex.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
		Vchannel:     "v1",
		CollectionId: 1,
		IndexId:      7,
		CutTimeTick:  10,
	})
	require.NoError(t, err)
	require.NotNil(t, resp)
}
