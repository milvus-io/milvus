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

package vchannel

import (
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

// PKIndexState is the primary key index state of a vchannel as the observe
// sees it now.
type PKIndexState struct {
	EverWritten streamingpb.VChannelWriteHistory
	// PKIndex is a copy of the enabled or backfilling primary key index, nil when not present.
	PKIndex *streamingpb.PKIndexOfVChannel
	// Schema is the latest schema of the collection. It is shared and read only.
	Schema *schemapb.CollectionSchema
	// VChannelCheckpointTimeTick is the persisted/in-memory checkpoint timetick of the vchannel meta.
	VChannelCheckpointTimeTick uint64
}

// ObserveWrite records that rows were written to the vchannel at timetick.
// It returns true when the write history changed from NEVER to WRITTEN.
// It does not move the checkpoint: the replay of a write is idempotent.
func (info *VChannelView) ObserveWrite(timetick uint64) bool {
	info.mu.Lock()
	defer info.mu.Unlock()
	if !info.shouldObserveLocked(timetick) || !info.isNormalLocked() {
		return false
	}
	if info.meta.CollectionInfo.GetEverWritten() != streamingpb.VChannelWriteHistory_VCHANNEL_WRITE_HISTORY_NEVER {
		return false
	}
	info.meta.CollectionInfo.EverWritten = streamingpb.VChannelWriteHistory_VCHANNEL_WRITE_HISTORY_WRITTEN
	info.dirty = true
	return true
}

// ObserveRestoreSnapshot marks a vchannel created by RestoreSnapshot as WRITTEN
// so a subsequent CreateIndex(KV) never treats restored rows as empty.
// Unlike ObserveWrite, it accepts timetick == CheckpointTimeTick because the
// RestoreSnapshot message itself just created the view at that timetick; a
// replay of an older RestoreSnapshot before a later TruncateCollection has
// timetick < CheckpointTimeTick and is skipped.
func (info *VChannelView) ObserveRestoreSnapshot(timetick uint64) bool {
	info.mu.Lock()
	defer info.mu.Unlock()
	if timetick < info.meta.GetCheckpointTimeTick() || !info.isNormalLocked() {
		return false
	}
	if info.meta.CollectionInfo.GetEverWritten() != streamingpb.VChannelWriteHistory_VCHANNEL_WRITE_HISTORY_NEVER {
		return false
	}
	info.meta.CollectionInfo.EverWritten = streamingpb.VChannelWriteHistory_VCHANNEL_WRITE_HISTORY_WRITTEN
	info.dirty = true
	return true
}

// ObserveCreateIndexMessageV2 decides at the CreateIndex of a primary key
// index whether the index is enabled on the vchannel: it is enabled only when
// no row was ever written. It moves the checkpoint to the message, so a replay
// of the message does not decide again.
func (info *VChannelView) ObserveCreateIndexMessageV2(msg message.ImmutableCreateIndexMessageV2) bool {
	header := msg.Header()
	if header.GetIndexType() != common.KVIndexType {
		return false
	}
	info.mu.Lock()
	defer info.mu.Unlock()
	if !info.shouldObserveLocked(msg.TimeTick()) || !info.isNormalLocked() {
		return false
	}
	if info.meta.CollectionInfo.GetEverWritten() == streamingpb.VChannelWriteHistory_VCHANNEL_WRITE_HISTORY_NEVER &&
		info.meta.CollectionInfo.GetPkIndex() == nil {
		info.meta.CollectionInfo.PkIndex = &streamingpb.PKIndexOfVChannel{
			IndexId:            header.GetIndexId(),
			FieldId:            header.GetFieldId(),
			CheckpointTimeTick: msg.TimeTick(),
		}
	}
	info.meta.CheckpointTimeTick = msg.TimeTick()
	info.dirty = true
	return true
}

// ObserveDropIndexMessageV2 disables the primary key index of the vchannel
// when the DropIndex names it, or names no index.
func (info *VChannelView) ObserveDropIndexMessageV2(msg message.ImmutableDropIndexMessageV2) bool {
	header := msg.Header()
	if header.GetIndexType() != common.KVIndexType {
		return false
	}
	info.mu.Lock()
	defer info.mu.Unlock()
	if !info.shouldObserveLocked(msg.TimeTick()) || !info.isNormalLocked() {
		return false
	}
	pkIndex := info.meta.CollectionInfo.GetPkIndex()
	if pkIndex == nil {
		return false
	}
	if len(header.GetIndexIds()) > 0 && !containsIndexID(header.GetIndexIds(), pkIndex.GetIndexId()) {
		return false
	}
	info.meta.CollectionInfo.PkIndex = nil
	info.meta.CheckpointTimeTick = msg.TimeTick()
	info.dirty = true
	return true
}

// ObservePreparePKIndexBackfillMessageV2 transitions a vchannel with no
// existing PK index into PK_INDEX_VCHANNEL_STATE_BACKFILLING at T_cut,
// persisting cut_message_id = msg.LastConfirmedMessageID() for restart recovery.
// Returns true when VChannelView was mutated (must be called only when PK
// indexing is enabled on the node).
func (info *VChannelView) ObservePreparePKIndexBackfillMessageV2(
	msg message.ImmutablePreparePKIndexBackfillMessageV2,
) bool {
	header := msg.Header()
	info.mu.Lock()
	defer info.mu.Unlock()
	if !info.shouldObserveLocked(msg.TimeTick()) || !info.isNormalLocked() {
		return false
	}
	if info.meta.CollectionInfo.GetPkIndex() == nil {
		var cutMsgID *commonpb.MessageID
		if lcm := msg.LastConfirmedMessageID(); lcm != nil {
			cutMsgID = message.MustMarshalMessageID(lcm)
		}
		info.meta.CollectionInfo.PkIndex = &streamingpb.PKIndexOfVChannel{
			IndexId:            header.GetIndexId(),
			FieldId:            header.GetFieldId(),
			CheckpointTimeTick: msg.TimeTick(),
			State:              streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_BACKFILLING,
			CutMessageId:       cutMsgID,
		}
	}
	info.meta.CheckpointTimeTick = msg.TimeTick()
	info.dirty = true
	return true
}

// ApplyActivatePKIndexOutcome records activation (or failure/deferral) of
// indexID at activateTT under VChannelView.mu.
// Guards: requires info.isNormalLocked() and either info.shouldObserveLocked(activateTT)
// or a matching BACKFILLING entry whose ActivateTimeTick is still 0 (for example,
// crash replay after an interleaved CreatePartition advanced CheckpointTimeTick
// before post-activation handover/persistence completed).
//   - If activateNow == true (primary CAUGHT_UP, or secondary already CAUGHT_UP):
//     requires pk != nil && pk.GetIndexId() == indexID;
//     sets State = PK_INDEX_VCHANNEL_STATE_ACTIVE, ActivateTimeTick = activateTT,
//     preserves pk.CheckpointTimeTick = T_cut, clears CutMessageId & BackfillFailReason.
//   - If activateNow == false && deferredSecondary == true (CDC secondary lag):
//     requires pk != nil && pk.GetIndexId() == indexID;
//     records ActivateTimeTick = activateTT while keeping State = BACKFILLING and CutMessageId.
//   - Otherwise (primary failed: duplicate/unsupported/not-prewarmed):
//     if pk != nil && pk.GetIndexId() == indexID, clears PkIndex = nil so the
//     vchannel returns to unindexed state cleanly.
//
// Advances info.meta.CheckpointTimeTick monotonically to max(current, activateTT),
// bumps metaVersion, sets info.dirty = true, and returns true when mutated.
func (info *VChannelView) ApplyActivatePKIndexOutcome(
	indexID int64,
	activateTT uint64,
	activateNow bool,
	deferredSecondary bool,
	failReason string,
) bool {
	_, changed := info.applyActivatePKIndexOutcome(indexID, activateTT, activateNow, deferredSecondary, failReason)
	return changed
}

func (info *VChannelView) applyActivatePKIndexOutcome(
	indexID int64,
	activateTT uint64,
	activateNow bool,
	deferredSecondary bool,
	failReason string,
) (uint64, bool) {
	info.mu.Lock()
	defer info.mu.Unlock()
	if !info.isNormalLocked() {
		return 0, false
	}
	pk := info.meta.CollectionInfo.GetPkIndex()
	pendingBackfill := pk != nil &&
		pk.GetIndexId() == indexID &&
		pk.GetState() == streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_BACKFILLING &&
		pk.GetActivateTimeTick() == 0
	if !info.shouldObserveLocked(activateTT) && !pendingBackfill {
		return 0, false
	}
	switch {
	case activateNow:
		if pk != nil && pk.GetIndexId() == indexID {
			pk.State = streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_ACTIVE
			pk.ActivateTimeTick = activateTT
			pk.CutMessageId = nil
			pk.BackfillFailReason = ""
		}
	case deferredSecondary:
		if pk != nil && pk.GetIndexId() == indexID {
			pk.State = streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_BACKFILLING
			pk.ActivateTimeTick = activateTT
		}
	default:
		if pk != nil && pk.GetIndexId() == indexID {
			info.meta.CollectionInfo.PkIndex = nil
		}
	}
	if activateTT > info.meta.GetCheckpointTimeTick() {
		info.meta.CheckpointTimeTick = activateTT
	}
	info.metaVersion++
	info.dirty = true
	return info.metaVersion, true
}

// MarkBackfillActivated completes a deferred CDC secondary activation once
// local prewarm reaches CAUGHT_UP past ActivateTimeTick (may be called outside
// recoveryStorageImpl.mu). Under VChannelView.mu, verifies info.isNormalLocked()
// AND pk != nil && pk.GetIndexId() == indexID && pk.GetState() == BACKFILLING
// && pk.GetActivateTimeTick() > 0 (does NOT re-check shouldObserveLocked because
// info.meta.CheckpointTimeTick is already >= ActivateTimeTick). Sets State = ACTIVE,
// clears CutMessageId & BackfillFailReason, bumps metaVersion, sets info.dirty = true,
// and returns true so the caller marks the module dirty and invokes
// recoveryStorageImpl.notifyPersist().
func (info *VChannelView) MarkBackfillActivated(indexID int64) bool {
	_, changed := info.markBackfillActivated(indexID, 0)
	return changed
}

func (info *VChannelView) markBackfillActivated(indexID int64, activateTT uint64) (uint64, bool) {
	info.mu.Lock()
	defer info.mu.Unlock()
	if !info.isNormalLocked() {
		return 0, false
	}
	pk := info.meta.CollectionInfo.GetPkIndex()
	if pk == nil || pk.GetIndexId() != indexID ||
		pk.GetState() != streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_BACKFILLING {
		return 0, false
	}
	effActivateTT := pk.GetActivateTimeTick()
	if effActivateTT == 0 {
		if activateTT == 0 {
			return 0, false
		}
		effActivateTT = activateTT
		pk.ActivateTimeTick = effActivateTT
	}
	if effActivateTT > info.meta.GetCheckpointTimeTick() {
		info.meta.CheckpointTimeTick = effActivateTT
	}
	pk.State = streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_ACTIVE
	pk.CutMessageId = nil
	pk.BackfillFailReason = ""
	prevVersion := info.metaVersion
	info.metaVersion++
	// Mirror the activation into any pending drop strictly after effActivateTT
	// (e.g. ActivatePKIndex -> AckBarrier -> DropPartition) so stableMetaLocked()
	// persists State=ACTIVE ahead of the fenced drop and unblocks ActivatePKIndex
	// ACK without deadlocking on FlushBarrier. Pre-activation drops
	// (drop.timeTick <= effActivateTT) remain untouched and strictly fenced.
	for i := range info.pendingDrops {
		drop := &info.pendingDrops[i]
		if drop.timeTick <= effActivateTT {
			continue
		}
		dropPK := drop.before.GetCollectionInfo().GetPkIndex()
		if dropPK == nil || dropPK.GetIndexId() != indexID ||
			dropPK.GetState() != streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_BACKFILLING {
			continue
		}
		if dropPK.GetActivateTimeTick() == 0 {
			dropPK.ActivateTimeTick = effActivateTT
		}
		dropPK.State = streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_ACTIVE
		dropPK.CutMessageId = nil
		dropPK.BackfillFailReason = ""
		if effActivateTT > drop.before.GetCheckpointTimeTick() {
			drop.before.CheckpointTimeTick = effActivateTT
		}
		if drop.beforeVersion == prevVersion {
			drop.beforeVersion = info.metaVersion
		}
	}
	info.dirty = true
	return info.metaVersion, true
}

// PKIndexState returns the primary key index state of the vchannel, false
// when the vchannel has no collection info.
func (info *VChannelView) PKIndexState() (PKIndexState, bool) {
	info.mu.Lock()
	defer info.mu.Unlock()
	collection := info.meta.GetCollectionInfo()
	if collection == nil {
		return PKIndexState{}, false
	}
	state := PKIndexState{
		EverWritten:                collection.GetEverWritten(),
		VChannelCheckpointTimeTick: info.meta.GetCheckpointTimeTick(),
	}
	if pkIndex := collection.GetPkIndex(); pkIndex != nil {
		state.PKIndex = proto.Clone(pkIndex).(*streamingpb.PKIndexOfVChannel)
	}
	_, state.Schema = info.GetSchemaLocked(0)
	return state, true
}

func (info *VChannelView) isNormalLocked() bool {
	return !info.closingLocked(0) &&
		info.meta.GetState() == streamingpb.VChannelState_VCHANNEL_STATE_NORMAL &&
		info.meta.GetCollectionInfo() != nil
}

func containsIndexID(indexIDs []int64, indexID int64) bool {
	for _, id := range indexIDs {
		if id == indexID {
			return true
		}
	}
	return false
}

func (m *VChannelRecoveryModule) observeWrite(timetick uint64) {
	if m.vchannelView != nil {
		m.vchannelView.ObserveWrite(timetick)
	}
}

func (m *VChannelRecoveryModule) observeRestoreSnapshot(timetick uint64) {
	if m.vchannelView != nil {
		m.vchannelView.ObserveRestoreSnapshot(timetick)
	}
}

func (m *VChannelRecoveryModule) handleCreateIndexMessage(msg message.ImmutableCreateIndexMessageV2) {
	if m.vchannelView != nil {
		m.vchannelView.ObserveCreateIndexMessageV2(msg)
	}
}

func (m *VChannelRecoveryModule) handleDropIndexMessage(msg message.ImmutableDropIndexMessageV2) {
	if m.vchannelView != nil {
		m.vchannelView.ObserveDropIndexMessageV2(msg)
	}
}

// ObservePreparePKIndexBackfill records PreparePKIndexBackfill on the
// vchannel view under m.mu. Called by recovery storage only when PK indexing
// is enabled on the node so disabled nodes never persist a BACKFILLING entry.
func (m *VChannelRecoveryModule) ObservePreparePKIndexBackfill(msg message.ImmutablePreparePKIndexBackfillMessageV2) bool {
	if m == nil {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.removed || m.vchannelView == nil {
		return false
	}
	return m.vchannelView.ObservePreparePKIndexBackfillMessageV2(msg)
}

// ApplyActivatePKIndexOutcome records the ActivatePKIndex outcome on the
// vchannel view under m.mu.
func (m *VChannelRecoveryModule) ApplyActivatePKIndexOutcome(
	indexID int64,
	activateTT uint64,
	activateNow bool,
	deferredSecondary bool,
	failReason string,
) bool {
	return m.ApplyActivatePKIndexOutcomeWithHold(indexID, activateTT, activateNow, deferredSecondary, failReason, nil)
}

// ApplyActivatePKIndexOutcomeWithHold records the ActivatePKIndex outcome on
// the vchannel view under m.mu and, when mutated with a non-nil hold, clones
// hold into pendingMetaPersists atomically under m.mu so it is released only
// after a catalog snapshot covering the resulting metaVersion persists.
func (m *VChannelRecoveryModule) ApplyActivatePKIndexOutcomeWithHold(
	indexID int64,
	activateTT uint64,
	activateNow bool,
	deferredSecondary bool,
	failReason string,
	hold message.RetainedImmutableMessage,
) bool {
	if m == nil {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.removed || m.vchannelView == nil {
		return false
	}
	ver, changed := m.vchannelView.applyActivatePKIndexOutcome(indexID, activateTT, activateNow, deferredSecondary, failReason)
	if changed && hold != nil {
		m.pendingMetaPersists = append(m.pendingMetaPersists, pendingMetaPersist{
			targetVersion: ver,
			handle:        hold.Clone(),
		})
	}
	return changed
}

// MarkBackfillActivated completes a deferred CDC secondary activation under m.mu.
func (m *VChannelRecoveryModule) MarkBackfillActivated(indexID int64) bool {
	return m.MarkBackfillActivatedWithHold(indexID, 0, nil)
}

// MarkBackfillActivatedWithHold transitions BACKFILLING -> ACTIVE under m.mu
// (recording activateTT when not yet populated) and, when mutated with a
// non-nil hold, clones hold into pendingMetaPersists atomically under m.mu so
// it is released only after a catalog snapshot covering the resulting
// metaVersion persists.
func (m *VChannelRecoveryModule) MarkBackfillActivatedWithHold(
	indexID int64,
	activateTT uint64,
	hold message.RetainedImmutableMessage,
) bool {
	if m == nil {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.removed || m.vchannelView == nil {
		return false
	}
	ver, changed := m.vchannelView.markBackfillActivated(indexID, activateTT)
	if changed && hold != nil {
		m.pendingMetaPersists = append(m.pendingMetaPersists, pendingMetaPersist{
			targetVersion: ver,
			handle:        hold.Clone(),
		})
	}
	return changed
}

// PKIndexState returns the primary key index state of the vchannel, false
// when the module has no vchannel view.
func (m *VChannelRecoveryModule) PKIndexState() (PKIndexState, bool) {
	if m == nil {
		return PKIndexState{}, false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.vchannelView == nil {
		return PKIndexState{}, false
	}
	return m.vchannelView.PKIndexState()
}

// PKIndexState returns the primary key index state of vchannel, false when
// the pchannel has no recovery module of the vchannel.
func (m *PChannelRecoveryManager) PKIndexState(vchannel string) (PKIndexState, bool) {
	if m == nil {
		return PKIndexState{}, false
	}
	return m.Module(vchannel).PKIndexState()
}

// ObservePreparePKIndexBackfill records PreparePKIndexBackfill on msg.VChannel()
// and marks the module dirty when mutated.
func (m *PChannelRecoveryManager) ObservePreparePKIndexBackfill(msg message.ImmutablePreparePKIndexBackfillMessageV2) bool {
	if m == nil {
		return false
	}
	mod := m.Module(msg.VChannel())
	if mod == nil {
		return false
	}
	changed := mod.ObservePreparePKIndexBackfill(msg)
	if changed {
		m.markModuleUpdated(mod)
	}
	return changed
}

// ApplyActivatePKIndexOutcome applies the ActivatePKIndex decision to vchannel
// and marks the module dirty when mutated.
func (m *PChannelRecoveryManager) ApplyActivatePKIndexOutcome(
	vchannel string,
	indexID int64,
	activateTT uint64,
	activateNow bool,
	deferredSecondary bool,
	failReason string,
) bool {
	return m.ApplyActivatePKIndexOutcomeWithHold(vchannel, indexID, activateTT, activateNow, deferredSecondary, failReason, nil)
}

// ApplyActivatePKIndexOutcomeWithHold applies the ActivatePKIndex decision to
// vchannel, attaches a durability hold released upon catalog persistence of
// the updated snapshot, and marks the module dirty when mutated.
func (m *PChannelRecoveryManager) ApplyActivatePKIndexOutcomeWithHold(
	vchannel string,
	indexID int64,
	activateTT uint64,
	activateNow bool,
	deferredSecondary bool,
	failReason string,
	hold message.RetainedImmutableMessage,
) bool {
	if m == nil {
		return false
	}
	mod := m.Module(vchannel)
	if mod == nil {
		return false
	}
	changed := mod.ApplyActivatePKIndexOutcomeWithHold(indexID, activateTT, activateNow, deferredSecondary, failReason, hold)
	if changed {
		m.markModuleUpdated(mod)
	}
	return changed
}

// MarkBackfillActivated completes a deferred CDC secondary activation on
// vchannel and marks the module dirty when mutated.
func (m *PChannelRecoveryManager) MarkBackfillActivated(vchannel string, indexID int64) bool {
	return m.MarkBackfillActivatedWithHold(vchannel, indexID, 0, nil)
}

// MarkBackfillActivatedWithHold transitions BACKFILLING -> ACTIVE on vchannel,
// attaches a durability hold released upon catalog persistence of the updated
// snapshot, and marks the module dirty when mutated.
func (m *PChannelRecoveryManager) MarkBackfillActivatedWithHold(
	vchannel string,
	indexID int64,
	activateTT uint64,
	hold message.RetainedImmutableMessage,
) bool {
	if m == nil {
		return false
	}
	mod := m.Module(vchannel)
	if mod == nil {
		return false
	}
	changed := mod.MarkBackfillActivatedWithHold(indexID, activateTT, hold)
	if changed {
		m.markModuleUpdated(mod)
	}
	return changed
}
