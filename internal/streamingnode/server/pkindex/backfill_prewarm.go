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
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	pkroot "github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/codec"
	"github.com/milvus-io/milvus/internal/pkindex/dedup"
	"github.com/milvus-io/milvus/internal/pkindex/engine"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility/primarykey"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	// maxBackfillStagingBufferMessages bounds the Phase 1 -> Phase 2 staging
	// buffer so a traffic spike during handoff cannot OOM the StreamingNode or
	// stall runLiveScanner. Exceeding the cap fails the prewarm transiently so
	// the coordinator can retry cleanly.
	maxBackfillStagingBufferMessages = 65536

	// backfillHandoffWindow is the physical-time proximity to live observe at
	// which the independent backfill scanner initiates Phase 1 handoff.
	backfillHandoffWindow = 100 * time.Millisecond

	// backfillBaseLoadMaxAttempts bounds manifest lookup / base SST install
	// retries inside one StartBackfillPrewarm session before surfacing TRANSIENT.
	backfillBaseLoadMaxAttempts = 5
)

var (
	// backfillPhase2Timeout bounds how long Phase 2 waits for the independent WAL
	// scanner to reach handoffTT before failing transiently (prevents a stalled
	// scanner on a quiet channel from waiting for the outer job timeout). Declared
	// as var so unit tests can shorten it.
	backfillPhase2Timeout = 30 * time.Second

	// maxBackfillStagingDrainRounds bounds the out-of-lock batched stagingBuffer
	// drain loops during handoff so sustained extreme write traffic cannot spin
	// forever; exceeding the cap fails transiently for clean coordinator retry.
	// Declared as var so unit tests can exercise the cap deterministically.
	maxBackfillStagingDrainRounds = 8
)

// Unexported in-process sentinels caught inside backfill_prewarm.go and
// translated to typed protobuf enums (BackfillPrewarmFailKind /
// ActivatePKIndexAckResult.Outcome); never returned directly over gRPC.
var (
	errBackfillDuplicatePK   = errors.New("duplicate primary key detected during backfill")
	errBackfillUnsupportedOp = errors.New("unsupported operation detected during backfill")
)

type backfillPrewarmSession struct {
	vchannel     string
	collectionID int64
	indexID      int64
	ezID         int64
	cutTT        uint64
	cutMsgID     message.MessageID
	pkFieldID    int64
	pkDataType   schemapb.DataType

	// All mutable progress fields below are protected by r.mu.
	state         streamingpb.BackfillPrewarmState
	failKind      streamingpb.BackfillPrewarmFailKind
	failReason    string
	replayedTT    uint64
	handoffTT     uint64
	attachedLive  bool
	stagingBuffer []message.ImmutableMessage
	idx           *Index

	// Lifecycle fields set once at session creation.
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
}

type activateOutcome struct {
	indexID    int64
	activateTT uint64
	outcome    pkindexpb.ActivatePKIndexAckResult_Outcome
	failReason string
}

type partitionScopedDelete struct {
	partitionID int64
	pks         []dedup.PK
}

// StartBackfillPrewarm idempotently starts loading the R_base manifest and
// replaying (T_cut, live] through an independent read-only WAL scanner for a
// vchannel in PK_INDEX_VCHANNEL_STATE_BACKFILLING.
func (r *Recovery) StartBackfillPrewarm(
	ctx context.Context,
	req *streamingpb.StartBackfillPrewarmRequest,
) (*streamingpb.StartBackfillPrewarmResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	vchannel := req.GetVchannel()
	indexID := req.GetIndexId()
	if vchannel == "" || indexID <= 0 {
		return nil, status.NewInvalidArgument("start backfill prewarm requires vchannel and positive index_id")
	}

	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		r.mu.Lock()
		if r.closed || r.stopped {
			r.mu.Unlock()
			return nil, status.NewOnShutdownError("primary key index recovery is closing on pchannel %s", r.m.info.Name)
		}
		if t, ok := r.targets[vchannel]; ok && t.idx.IndexID() == indexID {
			r.mu.Unlock()
			return &streamingpb.StartBackfillPrewarmResponse{
				State: streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP,
			}, nil
		}
		if sess := r.prewarms[vchannel]; sess != nil && sess.indexID == indexID {
			if sess.state == streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_FAILED &&
				sess.failKind == streamingpb.BackfillPrewarmFailKind_BACKFILL_PREWARM_FAIL_KIND_TRANSIENT {
				// Allow idempotent restart after a transient prewarm failure.
				// Cancel first and wait for sess.done before detaching or
				// removing r.prewarms[vchannel] so a caller timeout never
				// races with a still-running old prewarm goroutine or deletes
				// its shared indexDir.
				sess.cancel()
				r.mu.Unlock()
				select {
				case <-sess.done:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				var oldIdx *Index
				r.mu.Lock()
				if r.prewarms[vchannel] == sess {
					oldIdx = sess.idx
					sess.idx = nil
					r.m.DetachBackfillIndexInstance(vchannel, oldIdx)
					delete(r.prewarms, vchannel)
				}
				r.mu.Unlock()
				if oldIdx != nil {
					_ = r.m.CloseDetachedBackfillIndex(context.WithoutCancel(ctx), oldIdx)
				}
				continue
			}
			resp := &streamingpb.StartBackfillPrewarmResponse{
				State:      sess.state,
				FailKind:   sess.failKind,
				FailReason: sess.failReason,
			}
			r.mu.Unlock()
			return resp, nil
		}

		pin, hasPin := r.m.BackfillPinOf(vchannel)
		vchState, hasState := r.m.VChannelState(vchannel)
		if !hasPin {
			if hasState && vchState.PKIndex != nil &&
				vchState.PKIndex.GetIndexId() == indexID &&
				vchState.PKIndex.GetState() == streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_ACTIVE {
				r.mu.Unlock()
				return &streamingpb.StartBackfillPrewarmResponse{
					State: streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP,
				}, nil
			}
			r.mu.Unlock()
			return nil, status.NewUnrecoverableError("vchannel %s is not in backfilling state for index %d", vchannel, indexID)
		}
		if pin.IndexID != indexID {
			r.mu.Unlock()
			return nil, status.NewUnrecoverableError("vchannel %s backfill pin index %d does not match requested index %d",
				vchannel, pin.IndexID, indexID)
		}
		if req.GetCollectionId() != 0 && pin.CollectionID != req.GetCollectionId() {
			r.mu.Unlock()
			return nil, status.NewUnrecoverableError("vchannel %s backfill pin collection %d does not match requested collection %d",
				vchannel, pin.CollectionID, req.GetCollectionId())
		}
		if req.GetCutTimeTick() != 0 && pin.CutTimeTick != req.GetCutTimeTick() {
			r.mu.Unlock()
			return nil, status.NewUnrecoverableError("vchannel %s backfill pin cut_time_tick %d does not match requested %d",
				vchannel, pin.CutTimeTick, req.GetCutTimeTick())
		}
		if r.openBackfillScanner == nil {
			r.mu.Unlock()
			return nil, status.NewUnrecoverableError("backfill scanner opener is unavailable on pchannel %s", r.m.info.Name)
		}
		if !hasState || vchState.Schema == nil {
			r.mu.Unlock()
			return nil, status.NewUnrecoverableError("vchannel %s schema is unavailable for backfill prewarm", vchannel)
		}
		var fieldID int64
		if vchState.PKIndex != nil {
			fieldID = vchState.PKIndex.GetFieldId()
		}
		pkField := typeutil.GetField(vchState.Schema, fieldID)
		if pkField == nil {
			var err error
			pkField, err = typeutil.GetPrimaryFieldSchema(vchState.Schema)
			if err != nil {
				r.mu.Unlock()
				return nil, status.NewUnrecoverableError("resolve primary key field on vchannel %s: %v", vchannel, err)
			}
		}
		dt := pkField.GetDataType()
		if dt != schemapb.DataType_Int64 && dt != schemapb.DataType_VarChar {
			r.mu.Unlock()
			return nil, status.NewUnrecoverableError("unsupported primary key data type %s on vchannel %s", dt, vchannel)
		}
		ezID, err := parseCollectionEzID(vchState.Schema.GetProperties())
		if err != nil {
			r.mu.Unlock()
			return nil, status.NewUnrecoverableError("parse encryption zone on vchannel %s: %v", vchannel, err)
		}

		// Cancel any stale prewarm left from a different index ID and wait for
		// its goroutine to exit before detaching or removing r.prewarms[vchannel].
		if prev := r.prewarms[vchannel]; prev != nil {
			prev.cancel()
			r.mu.Unlock()
			select {
			case <-prev.done:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			var oldIdx *Index
			r.mu.Lock()
			if r.prewarms[vchannel] == prev {
				oldIdx = prev.idx
				prev.idx = nil
				r.m.DetachBackfillIndexInstance(vchannel, oldIdx)
				delete(r.prewarms, vchannel)
			}
			r.mu.Unlock()
			if oldIdx != nil {
				_ = r.m.CloseDetachedBackfillIndex(context.WithoutCancel(ctx), oldIdx)
			}
			continue
		}

		sessCtx, cancel := context.WithCancel(r.m.ctx) //nolint:gosec // G118: cancel is stored in sess.cancel and invoked by runBackfillPrewarm defer, DropIndex, and Recovery.Close.
		sess := &backfillPrewarmSession{
			vchannel:     vchannel,
			collectionID: pin.CollectionID,
			indexID:      pin.IndexID,
			ezID:         ezID,
			cutTT:        pin.CutTimeTick,
			cutMsgID:     pin.CutMessageID,
			pkFieldID:    pkField.GetFieldID(),
			pkDataType:   dt,
			state:        streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_LOADING_BASE,
			replayedTT:   pin.CutTimeTick,
			ctx:          sessCtx,
			cancel:       cancel,
			done:         make(chan struct{}),
		}
		r.prewarms[vchannel] = sess
		r.prewarmWG.Add(1)
		r.mu.Unlock()

		go r.runBackfillPrewarm(sess)
		return &streamingpb.StartBackfillPrewarmResponse{
			State: streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_LOADING_BASE,
		}, nil
	}
}

// QueryBackfillPrewarmState polls the local prewarm progress of a backfilling
// vchannel on this PChannel WAL owner.
func (r *Recovery) QueryBackfillPrewarmState(
	ctx context.Context,
	req *streamingpb.QueryBackfillPrewarmStateRequest,
) (*streamingpb.QueryBackfillPrewarmStateResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	vchannel := req.GetVchannel()
	if vchannel == "" {
		return nil, status.NewInvalidArgument("query backfill prewarm state requires vchannel")
	}
	indexID := req.GetIndexId()

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.stopped {
		return nil, status.NewOnShutdownError("primary key index recovery is closing on pchannel %s", r.m.info.Name)
	}
	obsTT := r.m.ObservedTimeTick()
	if t, ok := r.targets[vchannel]; ok && (indexID == 0 || t.idx.IndexID() == indexID) {
		return &streamingpb.QueryBackfillPrewarmStateResponse{
			State:            streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP,
			ReplayedTimeTick: obsTT,
			ObservedTimeTick: obsTT,
		}, nil
	}
	if sess, ok := r.prewarms[vchannel]; ok && (indexID == 0 || sess.indexID == indexID) {
		return &streamingpb.QueryBackfillPrewarmStateResponse{
			State:            sess.state,
			ReplayedTimeTick: sess.replayedTT,
			ObservedTimeTick: obsTT,
			FailKind:         sess.failKind,
			FailReason:       sess.failReason,
		}, nil
	}
	if pin, ok := r.m.BackfillPinOf(vchannel); ok && (indexID == 0 || pin.IndexID == indexID) {
		return &streamingpb.QueryBackfillPrewarmStateResponse{
			State:            streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_NOT_STARTED,
			ReplayedTimeTick: pin.CutTimeTick,
			ObservedTimeTick: obsTT,
		}, nil
	}
	return &streamingpb.QueryBackfillPrewarmStateResponse{
		State:            streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_UNKNOWN,
		ObservedTimeTick: obsTT,
	}, nil
}

// TakeActivateOutcome pops the ActivatePKIndex decision recorded during the
// preceding ObserveMessage call for recoveryStorageImpl.broadcastAckExtraLocked.
func (r *Recovery) TakeActivateOutcome(vchannel string, indexID int64, activateTT uint64) (pkindexpb.ActivatePKIndexAckResult_Outcome, string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	o, ok := r.lastActivateOutcome[vchannel]
	if !ok || o.indexID != indexID || o.activateTT != activateTT {
		return pkindexpb.ActivatePKIndexAckResult_OUTCOME_UNSPECIFIED, "", false
	}
	delete(r.lastActivateOutcome, vchannel)
	return o.outcome, o.failReason, true
}

func (r *Recovery) recordActivateOutcomeLocked(
	vchannel string,
	indexID int64,
	activateTT uint64,
	outcome pkindexpb.ActivatePKIndexAckResult_Outcome,
	failReason string,
) {
	r.lastActivateOutcome[vchannel] = activateOutcome{
		indexID:    indexID,
		activateTT: activateTT,
		outcome:    outcome,
		failReason: failReason,
	}
}

func (r *Recovery) runBackfillPrewarm(sess *backfillPrewarmSession) {
	defer r.prewarmWG.Done()
	defer close(sess.done)
	defer sess.cancel()

	ctx := sess.ctx
	cleanupCtx := context.WithoutCancel(ctx)
	var (
		openedIdx    *Index
		attachedLive bool
	)
	defer func() {
		if !attachedLive && openedIdx != nil {
			r.mu.Lock()
			if sess.idx == openedIdx {
				sess.idx = nil
			}
			r.m.DetachBackfillIndexInstance(sess.vchannel, openedIdx)
			r.mu.Unlock()
			_ = r.m.CloseDetachedBackfillIndex(cleanupCtx, openedIdx)
		}
	}()

	failAndClose := func(err error) {
		if ctx.Err() != nil {
			return
		}
		kind, reason := classifyBackfillErr(err)
		r.mu.Lock()
		r.failPrewarmLocked(sess, kind, reason)
		r.mu.Unlock()
		r.logger.Warn(ctx, "backfill prewarm failed",
			mlog.FieldVChannel(sess.vchannel),
			mlog.FieldCollectionID(sess.collectionID),
			mlog.FieldIndexID(sess.indexID),
			mlog.String("failKind", kind.String()),
			mlog.String("failReason", reason))
	}

	// Stage 1: LOADING_BASE — fetch R_base manifest, open engine, install base SSTs.
	var (
		replayedTT uint64
		opener     func(ctx context.Context, vchannel string, startFrom message.MessageID) (BackfillScanner, error)
		proceed    bool
		err        error
	)
	openedIdx, replayedTT, opener, proceed, err = r.loadAndInstallBase(ctx, sess)
	if err != nil {
		failAndClose(err)
		return
	}
	if !proceed {
		return
	}

	// Stage 2: REPLAYING — independent read-only ordered WAL scanner.
	if sess.cutMsgID == nil {
		failAndClose(errors.Wrap(pkroot.ErrCorrupted, "missing cut_message_id for backfill scanner"))
		return
	}
	if opener == nil {
		failAndClose(errors.Wrap(pkroot.ErrUnavailable, "backfill scanner opener is unavailable"))
		return
	}
	scanner, err := opener(ctx, sess.vchannel, sess.cutMsgID)
	if err != nil {
		failAndClose(err)
		return
	}
	scannerClosed := false
	closeScanner := func() {
		if !scannerClosed {
			scannerClosed = true
			_ = scanner.Close()
		}
	}
	defer closeScanner()

	// Phase 1: replay until physically close to live observe.
	var lastConfirmBarrierTT uint64
	replayedTT, lastConfirmBarrierTT, proceed, err = r.replayUntilNearLive(ctx, sess, openedIdx, scanner, replayedTT)
	if err != nil {
		failAndClose(err)
		return
	}
	if !proceed {
		return
	}

	// Phase 2: anchor handoffTT so live observe buffers > handoffTT, then drain scanner <= handoffTT.
	var handoffTT uint64
	replayedTT, handoffTT, proceed, err = r.drainScannerToHandoff(ctx, sess, openedIdx, scanner, replayedTT, lastConfirmBarrierTT)
	if err != nil {
		failAndClose(err)
		return
	}
	if !proceed {
		return
	}

	// Close scanner strictly OUTSIDE r.mu before draining stagingBuffer.
	closeScanner()

	// Batched out-of-lock drain of stagingBuffer, then atomic live attachment.
	attachedLive, err = r.attachLiveFromStaging(ctx, sess, openedIdx, max(replayedTT, handoffTT))
	if err != nil {
		failAndClose(err)
	}
}

// loadAndInstallBase executes Stage 1 (LOADING_BASE): fetches the installed
// R_base manifest, opens the isolated local backfill Index, installs its base
// SSTs, and transitions the session to REPLAYING. It returns openedIdx even on
// error/cancel so the caller's defer always cleans up an opened Index.
func (r *Recovery) loadAndInstallBase(
	ctx context.Context,
	sess *backfillPrewarmSession,
) (
	openedIdx *Index,
	replayedTT uint64,
	opener func(ctx context.Context, vchannel string, startFrom message.MessageID) (BackfillScanner, error),
	proceed bool,
	err error,
) {
	view, err := r.loadBaseManifest(ctx, sess)
	if err != nil {
		return nil, 0, nil, false, err
	}
	if view.CheckpointTimeTick < sess.cutTT {
		return nil, 0, nil, false, errors.Wrapf(pkroot.ErrCorrupted,
			"base manifest checkpoint %d is below backfill cut %d", view.CheckpointTimeTick, sess.cutTT)
	}

	idx, err := r.m.OpenBackfillIndex(ctx, IndexSpec{
		VChannel:       sess.vchannel,
		CollectionID:   sess.collectionID,
		IndexID:        sess.indexID,
		EzID:           sess.ezID,
		PKDataType:     sess.pkDataType,
		EnableTimeTick: sess.cutTT,
	})
	if err != nil {
		return nil, 0, nil, false, err
	}
	openedIdx = idx

	r.mu.Lock()
	if r.closed || r.prewarms[sess.vchannel] != sess || ctx.Err() != nil {
		r.mu.Unlock()
		return openedIdx, 0, nil, false, nil
	}
	sess.idx = idx
	r.mu.Unlock()

	if err := r.installBaseWithRetry(ctx, idx, view); err != nil {
		return openedIdx, 0, nil, false, err
	}

	replayedTT = max(sess.cutTT, view.CheckpointTimeTick)
	r.mu.Lock()
	if r.closed || r.prewarms[sess.vchannel] != sess || sess.state != streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_LOADING_BASE {
		r.mu.Unlock()
		return openedIdx, 0, nil, false, nil
	}
	sess.replayedTT = replayedTT
	sess.state = streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_REPLAYING
	opener = r.openBackfillScanner
	r.mu.Unlock()
	return openedIdx, replayedTT, opener, true, nil
}

// replayUntilNearLive executes Stage 2 Phase 1: replays WAL messages for
// sess.vchannel from the independent scanner until replayedTT is within
// backfillHandoffWindow of live ObservedTimeTick.
func (r *Recovery) replayUntilNearLive(
	ctx context.Context,
	sess *backfillPrewarmSession,
	idx *Index,
	scanner BackfillScanner,
	replayedTT uint64,
) (uint64, uint64, bool, error) {
	var lastConfirmBarrierTT uint64
	shouldEnterPhase2 := func(curTT uint64) bool {
		liveObs := r.m.ObservedTimeTick()
		if curTT >= liveObs {
			return true
		}
		gap := tsoutil.PhysicalTime(liveObs).Sub(tsoutil.PhysicalTime(curTT))
		return gap < backfillHandoffWindow
	}

	for !shouldEnterPhase2(replayedTT) {
		select {
		case <-ctx.Done():
			return replayedTT, lastConfirmBarrierTT, false, nil
		case msg, ok := <-scanner.Chan():
			if !ok {
				if serr := scanner.Error(); serr != nil {
					return replayedTT, lastConfirmBarrierTT, false, serr
				}
				return replayedTT, lastConfirmBarrierTT, false, merr.WrapErrServiceUnavailableMsg("backfill scanner closed unexpectedly during phase 1")
			}
			if message.IsTimeTickConfirmBarrier(msg) {
				if msg.TimeTick() > lastConfirmBarrierTT {
					lastConfirmBarrierTT = msg.TimeTick()
				}
				if msg.TimeTick() > replayedTT {
					replayedTT = msg.TimeTick()
					r.updatePrewarmReplayedTT(sess, replayedTT)
				}
				continue
			}
			if msg.VChannel() == sess.vchannel && msg.TimeTick() > replayedTT && msg.TimeTick() > sess.cutTT {
				if err := r.applyBackfillMessage(ctx, sess, idx, msg); err != nil {
					return replayedTT, lastConfirmBarrierTT, false, err
				}
				replayedTT = msg.TimeTick()
				r.updatePrewarmReplayedTT(sess, replayedTT)
			}
		}
	}
	return replayedTT, lastConfirmBarrierTT, true, nil
}

// drainScannerToHandoff executes Stage 2 Phase 2: pins handoffTT under r.mu so
// live ObserveMessage buffers messages with tt > handoffTT into stagingBuffer,
// then drains the independent scanner up through handoffTT with a bounded timeout.
func (r *Recovery) drainScannerToHandoff(
	ctx context.Context,
	sess *backfillPrewarmSession,
	idx *Index,
	scanner BackfillScanner,
	replayedTT uint64,
	lastConfirmBarrierTT uint64,
) (uint64, uint64, bool, error) {
	r.mu.Lock()
	if r.closed || r.prewarms[sess.vchannel] != sess ||
		sess.state != streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_REPLAYING || ctx.Err() != nil {
		r.mu.Unlock()
		return replayedTT, 0, false, nil
	}
	handoffTT := max(r.lastLiveMsgTT, r.m.ObservedTimeTick(), replayedTT)
	sess.handoffTT = handoffTT
	sess.replayedTT = replayedTT
	r.mu.Unlock()

	if lastConfirmBarrierTT >= handoffTT {
		// Idle-channel fast path: scanner already confirmed >= handoffTT.
		return replayedTT, handoffTT, true, nil
	}

	timer := time.NewTimer(backfillPhase2Timeout)
	defer timer.Stop()

	for lastConfirmBarrierTT < handoffTT {
		select {
		case <-ctx.Done():
			return replayedTT, handoffTT, false, nil
		case <-timer.C:
			return replayedTT, handoffTT, false, merr.WrapErrServiceUnavailableMsg(
				"backfill phase 2 handoff timed out after %s waiting for scanner to reach handoffTT %d on vchannel %s",
				backfillPhase2Timeout, handoffTT, sess.vchannel)
		case msg, ok := <-scanner.Chan():
			if !ok {
				if serr := scanner.Error(); serr != nil {
					return replayedTT, handoffTT, false, serr
				}
				return replayedTT, handoffTT, false, merr.WrapErrServiceUnavailableMsg("backfill scanner closed unexpectedly during phase 2")
			}
			if msg.TimeTick() > handoffTT {
				// Strictly ordered delivery guarantees all messages <= handoffTT
				// have been delivered; messages > handoffTT belong to stagingBuffer.
				return replayedTT, handoffTT, true, nil
			}
			if message.IsTimeTickConfirmBarrier(msg) {
				if msg.TimeTick() > lastConfirmBarrierTT {
					lastConfirmBarrierTT = msg.TimeTick()
				}
				// Clamp replayedTT to handoffTT so stagingBuffer messages > handoffTT
				// are never skipped when draining.
				clamped := min(msg.TimeTick(), handoffTT)
				if clamped > replayedTT {
					replayedTT = clamped
					r.updatePrewarmReplayedTT(sess, replayedTT)
				}
				if lastConfirmBarrierTT >= handoffTT {
					return replayedTT, handoffTT, true, nil
				}
				continue
			}
			if msg.VChannel() == sess.vchannel && msg.TimeTick() > replayedTT && msg.TimeTick() > sess.cutTT {
				if err := r.applyBackfillMessage(ctx, sess, idx, msg); err != nil {
					return replayedTT, handoffTT, false, err
				}
				replayedTT = msg.TimeTick()
				r.updatePrewarmReplayedTT(sess, replayedTT)
			}
		}
	}
	return replayedTT, handoffTT, true, nil
}

// attachLiveFromStaging drains stagingBuffer in out-of-lock batches (holding
// r.mu only for O(1) slice swaps) so Pebble writes never stall the PChannel-wide
// runLiveScanner loop, then atomically marks the session CAUGHT_UP + attachedLive
// once stagingBuffer is observed empty under r.mu.
func (r *Recovery) attachLiveFromStaging(
	ctx context.Context,
	sess *backfillPrewarmSession,
	idx *Index,
	replayedTT uint64,
) (bool, error) {
	for round := 0; round <= maxBackfillStagingDrainRounds; round++ {
		r.mu.Lock()
		if r.closed || r.prewarms[sess.vchannel] != sess ||
			sess.state != streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_REPLAYING || ctx.Err() != nil {
			r.mu.Unlock()
			return false, nil
		}
		if replayedTT > sess.replayedTT {
			sess.replayedTT = replayedTT
		}
		if len(sess.stagingBuffer) == 0 {
			sess.replayedTT = max(sess.replayedTT, replayedTT, r.lastLiveMsgTT)
			sess.attachedLive = true
			sess.state = streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP
			r.logger.Info(ctx, "backfill prewarm caught up and attached to live observe",
				mlog.FieldVChannel(sess.vchannel),
				mlog.FieldCollectionID(sess.collectionID),
				mlog.FieldIndexID(sess.indexID),
				mlog.Uint64("replayedTT", sess.replayedTT),
				mlog.Int("drainRounds", round))
			// Complete deferred CDC secondary activation immediately if already past ActivateTimeTick.
			r.maybePromoteDeferredSecondaryLocked(ctx, sess)
			r.mu.Unlock()
			return true, nil
		}
		if round == maxBackfillStagingDrainRounds {
			r.mu.Unlock()
			return false, merr.WrapErrServiceUnavailableMsg(
				"staging buffer did not converge after %d out-of-lock drain rounds on vchannel %s",
				maxBackfillStagingDrainRounds, sess.vchannel)
		}
		staged := sess.stagingBuffer
		sess.stagingBuffer = nil
		r.mu.Unlock()

		for _, m := range staged {
			if ctx.Err() != nil {
				return false, nil
			}
			if m.TimeTick() <= replayedTT {
				continue
			}
			if err := r.applyBackfillMessage(ctx, sess, idx, m); err != nil {
				return false, err
			}
			replayedTT = m.TimeTick()
		}
	}
	return false, nil
}

func (r *Recovery) loadBaseManifest(ctx context.Context, sess *backfillPrewarmSession) (ManifestView, error) {
	committer := r.mgr.cfg.Committer
	ref := VChannelRef{
		CollectionID: sess.collectionID,
		IndexID:      sess.indexID,
		VChannel:     sess.vchannel,
	}
	p := r.mgr.cfg.Params()
	retryOpts := []retry.Option{
		retry.Attempts(backfillBaseLoadMaxAttempts),
		retry.Sleep(p.BackoffBase),
		retry.MaxSleepTime(p.MaxBackoff),
	}

	var found RecoveryManifest
	if err := retry.Do(ctx, func() error {
		answers, err := committer.GetRecoveryManifests(ctx, []VChannelRef{ref})
		if err != nil {
			return unrecoverableIfFatal(err)
		}
		if len(answers) != 1 {
			return retry.Unrecoverable(errors.Wrapf(ErrRejected, "%d answers for 1 ref", len(answers)))
		}
		a := answers[0]
		if a.Err != nil {
			return unrecoverableIfFatal(a.Err)
		}
		if !a.Found {
			return merr.WrapErrServiceUnavailableMsg("base manifest not yet visible for vchannel %s index %d", sess.vchannel, sess.indexID)
		}
		found = a
		return nil
	}, retryOpts...); err != nil {
		return ManifestView{}, err
	}

	var view ManifestView
	if err := retry.Do(ctx, func() error {
		v, err := committer.ReadManifest(ctx, found.BodyKey)
		if err != nil {
			return unrecoverableIfFatal(err)
		}
		if v.Version != found.Version {
			return retry.Unrecoverable(errors.Wrapf(pkroot.ErrCorrupted,
				"manifest body %s has version %d, pointer says %d", found.BodyKey, v.Version, found.Version))
		}
		view = v
		return nil
	}, retryOpts...); err != nil {
		return ManifestView{}, err
	}
	return view, nil
}

func (r *Recovery) installBaseWithRetry(ctx context.Context, idx *Index, view ManifestView) error {
	p := r.mgr.cfg.Params()
	return retry.Do(ctx, func() error {
		err := idx.installBaseForBackfill(ctx, view)
		if err != nil {
			return unrecoverableIfFatal(err)
		}
		return nil
	}, retry.Attempts(backfillBaseLoadMaxAttempts), retry.Sleep(p.BackoffBase), retry.MaxSleepTime(p.MaxBackoff))
}

func (r *Recovery) updatePrewarmReplayedTT(sess *backfillPrewarmSession, tt uint64) {
	r.mu.Lock()
	if r.prewarms[sess.vchannel] == sess && tt > sess.replayedTT {
		sess.replayedTT = tt
	}
	r.mu.Unlock()
}

func (r *Recovery) failPrewarmLocked(sess *backfillPrewarmSession, kind streamingpb.BackfillPrewarmFailKind, reason string) {
	if r.prewarms[sess.vchannel] != sess {
		return
	}
	sess.state = streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_FAILED
	sess.failKind = kind
	sess.failReason = reason
	sess.attachedLive = false
	sess.stagingBuffer = nil
}

// observeBackfillMessageLocked feeds a live WAL message to an active prewarm
// session on msg.VChannel() (either staging during Phase 1->2 handoff or
// applying synchronously once attachedLive && CAUGHT_UP). Caller holds r.mu.
func (r *Recovery) observeBackfillMessageLocked(ctx context.Context, msg message.ImmutableMessage) func(context.Context) {
	sess := r.prewarms[msg.VChannel()]
	if sess == nil {
		return nil
	}
	if sess.state == streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_REPLAYING &&
		sess.handoffTT > 0 && msg.TimeTick() > sess.handoffTT {
		if len(sess.stagingBuffer) >= maxBackfillStagingBufferMessages {
			r.failPrewarmLocked(sess,
				streamingpb.BackfillPrewarmFailKind_BACKFILL_PREWARM_FAIL_KIND_TRANSIENT,
				"staging buffer cap exceeded during handoff")
			sess.cancel()
			return nil
		}
		sess.stagingBuffer = append(sess.stagingBuffer, msg)
		return nil
	}
	if !sess.attachedLive || sess.state != streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP {
		return nil
	}
	if msg.TimeTick() <= sess.replayedTT {
		return nil
	}
	if err := r.applyBackfillMessage(ctx, sess, sess.idx, msg); err != nil {
		kind, reason := classifyBackfillErr(err)
		oldIdx := sess.idx
		sess.idx = nil
		r.m.DetachBackfillIndexInstance(sess.vchannel, oldIdx)
		r.failPrewarmLocked(sess, kind, reason)
		return func(afterCtx context.Context) {
			_ = r.m.CloseDetachedBackfillIndex(afterCtx, oldIdx)
		}
	}
	sess.replayedTT = msg.TimeTick()
	r.maybePromoteDeferredSecondaryLocked(ctx, sess)
	return nil
}

// advanceLivePrewarmsLocked advances replayedTT on every live-attached CAUGHT_UP
// prewarm session when a PChannel confirm barrier arrives, and completes any
// deferred CDC secondary activation whose ActivateTimeTick has been reached.
// Caller holds r.mu.
func (r *Recovery) advanceLivePrewarmsLocked(ctx context.Context, barrierTT uint64) {
	for _, sess := range r.prewarms {
		if !sess.attachedLive || sess.state != streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP {
			continue
		}
		if barrierTT > sess.replayedTT {
			sess.replayedTT = barrierTT
		}
		r.maybePromoteDeferredSecondaryLocked(ctx, sess)
	}
}

// maybePromoteDeferredSecondaryLocked promotes a caught-up CDC secondary
// prewarm session once replay has passed the persisted ActivateTimeTick.
// Caller holds r.mu.
func (r *Recovery) maybePromoteDeferredSecondaryLocked(ctx context.Context, sess *backfillPrewarmSession) {
	pin, ok := r.m.BackfillPinOf(sess.vchannel)
	if !ok || pin.IndexID != sess.indexID || pin.ActivateTimeTick == 0 {
		return
	}
	if max(sess.replayedTT, r.lastLiveMsgTT) < pin.ActivateTimeTick {
		return
	}
	// Use strictly persisted ticks (never volatile sess.replayedTT) so quiet
	// CDC secondary channels do not stall waiting for a future persisted tick.
	flushTargetTT := max(pin.ActivateTimeTick, r.lastLiveMsgTT, r.m.LastObserved())
	alreadyDurable, err := r.promotePrewarmLocked(ctx, sess, pin.ActivateTimeTick, flushTargetTT, nil)
	if err != nil {
		r.logger.Warn(ctx, "failed to promote deferred CDC secondary backfill index",
			mlog.FieldVChannel(sess.vchannel),
			mlog.FieldIndexID(sess.indexID),
			mlog.Err(err))
		return
	}
	if alreadyDurable && r.markBackfillActivated != nil {
		r.markBackfillActivated(sess.vchannel, sess.indexID, pin.ActivateTimeTick)
	}
}

// promotePrewarmLocked atomically promotes a caught-up prewarm session into
// the live active index set and registers it in r.targets. onInstalled (if
// non-nil) runs strictly BEFORE MarkReady / handover arming so recovery storage
// can register ActivatePKIndex's durability hold before a fast handover can
// commit and fire onActivationDurable. Caller holds r.mu.
func (r *Recovery) promotePrewarmLocked(
	ctx context.Context,
	sess *backfillPrewarmSession,
	activateTT uint64,
	flushTargetTT uint64,
	onInstalled func(),
) (bool, error) {
	idx, alreadyDurable, err := r.m.installPromotedBackfillIndex(sess.vchannel, sess.indexID, activateTT, flushTargetTT)
	if err != nil {
		return false, err
	}
	delete(r.prewarms, sess.vchannel)
	r.targets[sess.vchannel] = &target{
		idx:        idx,
		pkFieldID:  sess.pkFieldID,
		pkDataType: sess.pkDataType,
	}
	if onInstalled != nil {
		onInstalled()
	}
	r.m.finishPromotedBackfillIndex(ctx, idx, flushTargetTT, alreadyDurable)
	r.logger.Info(ctx, "promoted backfilled primary key index to active",
		mlog.FieldVChannel(sess.vchannel),
		mlog.FieldCollectionID(sess.collectionID),
		mlog.FieldIndexID(sess.indexID),
		mlog.Uint64("cutTimeTick", sess.cutTT),
		mlog.Uint64("activateTimeTick", activateTT),
		mlog.Uint64("flushTargetTimeTick", flushTargetTT),
		mlog.Bool("alreadyDurable", alreadyDurable))
	return alreadyDurable, nil
}

// dropBackfillLocked detaches any matching backfill prewarm session and clears
// its WAL truncation pin immediately. The returned after closure waits for the
// canceled prewarm goroutine and removes local files outside recovery locks.
// Caller holds r.mu.
func (r *Recovery) dropBackfillLocked(vchannel string, indexID int64) func(context.Context) {
	var sess *backfillPrewarmSession
	if s := r.prewarms[vchannel]; s != nil && (indexID == 0 || s.indexID == indexID) {
		sess = s
		delete(r.prewarms, vchannel)
		sess.cancel()
	}
	cleared := r.m.ClearBackfillPin(vchannel, indexID)
	detached := r.m.DetachBackfillIndex(vchannel, indexID)
	if sess == nil && !cleared && !detached {
		return nil
	}
	return func(ctx context.Context) {
		if sess != nil {
			<-sess.done
		}
		if err := r.m.DropBackfillIndex(ctx, vchannel, indexID); err != nil {
			r.logger.Warn(ctx, "failed to drop backfilling primary key index",
				mlog.FieldVChannel(vchannel), mlog.FieldIndexID(indexID), mlog.Err(err))
		}
	}
}

// observeActivatePKIndex handles ActivatePKIndex in WAL order under r.mu.
func (r *Recovery) observeActivatePKIndex(
	ctx context.Context,
	vchannel string,
	header *message.ActivatePKIndexMessageHeader,
	activateTT uint64,
	replicated bool,
) (func(context.Context), error) {
	indexID := header.GetIndexId()

	// Step 0a: Active-index crash-replay guard (mirrors observeCreateIndex).
	// Prevents replaying ActivatePKIndex after a crash before the first handover
	// from wiping a live active PK index.
	if t, ok := r.targets[vchannel]; ok &&
		(t.idx.IndexID() == indexID || t.idx.EnableTimeTick() > activateTT || t.idx.ActivateTimeTick() >= activateTT) {
		r.recordActivateOutcomeLocked(vchannel, indexID, activateTT, pkindexpb.ActivatePKIndexAckResult_ACTIVATED, "")
		return nil, nil
	}

	// Step 0b: Already-checkpointed replay guard.
	vchState, hasVchState := r.m.VChannelState(vchannel)
	if !hasVchState || vchState.VChannelCheckpointTimeTick >= activateTT {
		if hasVchState && vchState.PKIndex != nil &&
			vchState.PKIndex.GetIndexId() == indexID &&
			vchState.PKIndex.GetState() == streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_BACKFILLING {
			if vchState.PKIndex.GetActivateTimeTick() == activateTT {
				// Replaying an already-persisted deferred CDC secondary activation.
				if sess := r.prewarms[vchannel]; sess != nil && sess.indexID == indexID &&
					sess.attachedLive && sess.state == streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP {
					r.maybePromoteDeferredSecondaryLocked(ctx, sess)
				}
				r.recordActivateOutcomeLocked(vchannel, indexID, activateTT, pkindexpb.ActivatePKIndexAckResult_ACTIVATED, "")
				return nil, nil
			}
			if vchState.PKIndex.GetActivateTimeTick() == 0 {
				// Interleaved metadata update (e.g. CreatePartition) advanced
				// VChannelCheckpointTimeTick past activateTT before a crash
				// that occurred prior to post-activation handover/persistence.
				if replicated {
					r.m.SetBackfillPinActivateTimeTick(vchannel, indexID, activateTT)
					if r.applyActivateOutcome != nil {
						r.applyActivateOutcome(vchannel, indexID, activateTT, false, true, "")
					}
					if sess := r.prewarms[vchannel]; sess != nil && sess.indexID == indexID &&
						sess.attachedLive && sess.state == streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP {
						r.maybePromoteDeferredSecondaryLocked(ctx, sess)
					}
					r.recordActivateOutcomeLocked(vchannel, indexID, activateTT, pkindexpb.ActivatePKIndexAckResult_ACTIVATED, "")
					return nil, nil
				}
				failReason := "not prewarmed after crash recovery"
				r.recordActivateOutcomeLocked(vchannel, indexID, activateTT, pkindexpb.ActivatePKIndexAckResult_NOT_PREWARMED, failReason)
				if r.applyActivateOutcome != nil {
					r.applyActivateOutcome(vchannel, indexID, activateTT, false, false, failReason)
				}
				return r.dropBackfillLocked(vchannel, indexID), nil
			}
		}
		outcome := pkindexpb.ActivatePKIndexAckResult_NOT_PREWARMED
		if replicated {
			outcome = pkindexpb.ActivatePKIndexAckResult_ACTIVATED
		}
		r.recordActivateOutcomeLocked(vchannel, indexID, activateTT, outcome, "")
		return nil, nil
	}

	sess := r.prewarms[vchannel]
	if sess != nil && sess.indexID != indexID {
		sess = nil
	}

	// Ready to activate immediately on either primary or CDC secondary.
	if sess != nil && sess.state == streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP && sess.attachedLive {
		// Use strictly persisted ticks (never volatile sess.replayedTT) so
		// quiet channels do not stall explicit handover waiting for a future tick.
		flushTargetTT := max(activateTT, r.lastLiveMsgTT, r.m.LastObserved())
		alreadyDurable, err := r.promotePrewarmLocked(ctx, sess, activateTT, flushTargetTT, func() {
			if r.applyActivateOutcome != nil {
				r.applyActivateOutcome(vchannel, indexID, activateTT, true, false, "")
			}
		})
		if err != nil {
			failReason := err.Error()
			r.recordActivateOutcomeLocked(vchannel, indexID, activateTT, pkindexpb.ActivatePKIndexAckResult_NOT_PREWARMED, failReason)
			if r.applyActivateOutcome != nil {
				r.applyActivateOutcome(vchannel, indexID, activateTT, false, false, failReason)
			}
			return r.dropBackfillLocked(vchannel, indexID), nil
		}
		r.recordActivateOutcomeLocked(vchannel, indexID, activateTT, pkindexpb.ActivatePKIndexAckResult_ACTIVATED, "")
		if alreadyDurable && r.markBackfillActivated != nil {
			return func(context.Context) {
				r.markBackfillActivated(vchannel, indexID, activateTT)
			}, nil
		}
		return nil, nil
	}

	// Deterministic data/op failure observed during prewarm (both primary and secondary).
	if sess != nil && sess.state == streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_FAILED {
		switch sess.failKind {
		case streamingpb.BackfillPrewarmFailKind_BACKFILL_PREWARM_FAIL_KIND_DUPLICATE_PK:
			r.recordActivateOutcomeLocked(vchannel, indexID, activateTT, pkindexpb.ActivatePKIndexAckResult_DUPLICATE_PK, sess.failReason)
			if r.applyActivateOutcome != nil {
				r.applyActivateOutcome(vchannel, indexID, activateTT, false, false, sess.failReason)
			}
			return r.dropBackfillLocked(vchannel, indexID), nil
		case streamingpb.BackfillPrewarmFailKind_BACKFILL_PREWARM_FAIL_KIND_UNSUPPORTED_OP:
			r.recordActivateOutcomeLocked(vchannel, indexID, activateTT, pkindexpb.ActivatePKIndexAckResult_UNSUPPORTED_OP, sess.failReason)
			if r.applyActivateOutcome != nil {
				r.applyActivateOutcome(vchannel, indexID, activateTT, false, false, sess.failReason)
			}
			return r.dropBackfillLocked(vchannel, indexID), nil
		}
	}

	// CDC Secondary async lag: defer promotion while keeping backfillPin alive
	// so secondary WAL consumption is never stalled.
	if replicated {
		if pin, ok := r.m.BackfillPinOf(vchannel); ok && pin.IndexID == indexID {
			r.m.SetBackfillPinActivateTimeTick(vchannel, indexID, activateTT)
			if r.applyActivateOutcome != nil {
				r.applyActivateOutcome(vchannel, indexID, activateTT, false, true, "")
			}
		} else if r.applyActivateOutcome != nil {
			r.applyActivateOutcome(vchannel, indexID, activateTT, false, false, "")
		}
		r.recordActivateOutcomeLocked(vchannel, indexID, activateTT, pkindexpb.ActivatePKIndexAckResult_ACTIVATED, "")
		return nil, nil
	}

	// Primary not caught up / not prewarmed / failed with transient or corrupted error.
	failReason := "prewarm not caught up"
	if sess == nil {
		failReason = "not prewarmed"
	} else if sess.state == streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_FAILED && sess.failReason != "" {
		failReason = sess.failReason
	}
	r.recordActivateOutcomeLocked(vchannel, indexID, activateTT, pkindexpb.ActivatePKIndexAckResult_NOT_PREWARMED, failReason)
	if r.applyActivateOutcome != nil {
		r.applyActivateOutcome(vchannel, indexID, activateTT, false, false, failReason)
	}
	return r.dropBackfillLocked(vchannel, indexID), nil
}

// applyBackfillMessage applies one WAL message in (T_cut, T_activate] to a
// prewarming Index while strictly enforcing primary key uniqueness (detecting
// duplicates against R_base, prior replay writes, and intra-batch repeats) and
// partition-scoped delete accuracy via 9-byte PKEntry decoding.
//
// Callers executing outside r.mu pass their local openedIdx reference rather
// than reading sess.idx so concurrent cancellation cannot race on sess.idx.
func (r *Recovery) applyBackfillMessage(ctx context.Context, sess *backfillPrewarmSession, idx *Index, msg message.ImmutableMessage) error {
	switch msg.MessageType() {
	case message.MessageTypeTruncateCollection:
		_, err := idx.Reset(ctx, msg.TimeTick())
		return err
	case message.MessageTypeTxn:
		txn := message.AsImmutableTxnMessage(msg)
		if txn != nil && txn.Size() == 0 {
			return nil
		}
		return errors.Wrapf(errBackfillUnsupportedOp, "transactional write at timetick %d on vchannel %s", msg.TimeTick(), msg.VChannel())
	case message.MessageTypeDelete:
		return r.applyBackfillDelete(ctx, idx, msg)
	case message.MessageTypeInsert, message.MessageTypeUpsert:
		return r.applyBackfillInsertOrUpsert(ctx, sess, idx, msg)
	default:
		return nil
	}
}

// filterPartitionMatchedDeletes returns the subset of pks whose current
// PKEntry in eng belongs to partID. Used whenever a single-partition Delete or
// partition-scoped UpsertDeleteEffect was admitted to the WAL without
// Decider(KindDelete) filtering (both during backfill prewarm and when
// crash-replaying (T_cut, T_activate) before the first post-activation handover).
func filterPartitionMatchedDeletes(
	ctx context.Context,
	eng *engine.Engine,
	partID int64,
	pks []dedup.PK,
) ([]dedup.PK, error) {
	if len(pks) == 0 {
		return nil, nil
	}
	encKeys := make([][]byte, len(pks))
	for i, pk := range pks {
		encKeys[i] = pk.Encode()
	}
	vals, err := eng.MultiGet(ctx, encKeys)
	if err != nil {
		return nil, err
	}
	var matched []dedup.PK
	for i, val := range vals {
		if val == nil {
			continue
		}
		entry, err := codec.DecodePKEntry(val)
		if err != nil {
			return nil, err
		}
		if entry.PartitionID == partID {
			matched = append(matched, pks[i])
		}
	}
	return matched, nil
}

func (r *Recovery) applyBackfillDelete(ctx context.Context, idx *Index, msg message.ImmutableMessage) error {
	del := message.MustAsImmutableDeleteMessageV1(msg)
	body, err := del.Body(ctx)
	if err != nil {
		if errors.Is(err, message.ErrMalformedBody) {
			return errors.Mark(errors.Wrap(err, "malformed delete body during backfill"), pkroot.ErrCorrupted)
		}
		return err
	}
	if len(body.GetSerializedExprPlan()) > 0 {
		return errors.Wrapf(errBackfillUnsupportedOp, "delete by serialized expression plan at timetick %d on vchannel %s", msg.TimeTick(), msg.VChannel())
	}
	keys, err := primarykey.KeysOfDelete(body)
	if err != nil {
		return errors.Mark(errors.Wrap(err, "decode delete primary keys during backfill"), pkroot.ErrCorrupted)
	}
	pks := pksOf(keys)
	if len(pks) == 0 {
		return nil
	}

	if body.GetPartitionID() != common.AllPartitionsID {
		pks, err = filterPartitionMatchedDeletes(ctx, idx.eng, body.GetPartitionID(), pks)
		if err != nil {
			return err
		}
		if len(pks) == 0 {
			return nil
		}
	}
	muts := make([]engine.Mutation, len(pks))
	for i, pk := range pks {
		muts[i] = engine.Mutation{Key: pk.Encode(), Delete: true}
	}
	return idx.write(ctx, muts)
}

func (r *Recovery) applyBackfillInsertOrUpsert(ctx context.Context, sess *backfillPrewarmSession, idx *Index, msg message.ImmutableMessage) error {
	var (
		puts              []Put
		allPartDeletes    []dedup.PK
		partScopedDeletes []partitionScopedDelete
	)

	if message.IsInsertOrUpsertMessage(msg) {
		header, err := message.ReadInsertOrUpsertHeader(msg)
		if err != nil {
			return errors.Mark(errors.Wrapf(err, "read %s header during backfill", msg.MessageType()), pkroot.ErrCorrupted)
		}
		proj, err := message.ReadInsertOrUpsertProjection(ctx, msg)
		if err != nil {
			if errors.Is(err, message.ErrMalformedBody) {
				return errors.Mark(errors.Wrapf(err, "malformed %s projection during backfill", msg.MessageType()), pkroot.ErrCorrupted)
			}
			return err
		}
		rows := proj.GetRows()
		pks, err := pksFromProtoIDs(rows.GetPrimaryKeys(), sess.pkDataType)
		if err != nil {
			return errors.Mark(err, pkroot.ErrCorrupted)
		}
		partitions := header.GetPartitions()
		partIdxs := rows.GetPartitionIndexes()
		if len(partIdxs) != 0 && len(partIdxs) != len(pks) {
			return errors.Mark(
				merr.WrapErrDataIntegrityMsg("persisted %s on vchannel %s has %d partition indexes for %d rows",
					msg.MessageType(), msg.VChannel(), len(partIdxs), len(pks)),
				pkroot.ErrCorrupted)
		}
		puts = make([]Put, len(pks))
		for i, pk := range pks {
			var partID int64
			if len(partitions) > 0 {
				partIdx := 0
				if len(partIdxs) > 0 {
					partIdx = int(partIdxs[i])
				}
				if partIdx < 0 || partIdx >= len(partitions) {
					return errors.Mark(
						merr.WrapErrDataIntegrityMsg("persisted %s on vchannel %s has out-of-range partition index %d for %d partitions",
							msg.MessageType(), msg.VChannel(), partIdx, len(partitions)),
						pkroot.ErrCorrupted)
				}
				partID = partitions[partIdx].GetPartitionId()
			}
			puts[i] = Put{PK: pk, PartitionID: partID}
		}

		if msg.MessageType() == message.MessageTypeUpsert {
			for _, effect := range proj.GetDeleteEffects() {
				keys := effect.GetPrimaryKeys()
				if effect.GetAllInsertedKeys() != nil {
					keys = rows.GetPrimaryKeys()
				}
				delPKs, err := pksFromProtoIDs(keys, sess.pkDataType)
				if err != nil {
					return errors.Mark(err, pkroot.ErrCorrupted)
				}
				if len(delPKs) == 0 {
					continue
				}
				switch scope := effect.GetScope().(type) {
				case *messagespb.UpsertDeleteEffect_AllPartitions:
					allPartDeletes = append(allPartDeletes, delPKs...)
				case *messagespb.UpsertDeleteEffect_PartitionId:
					partScopedDeletes = append(partScopedDeletes, partitionScopedDelete{
						partitionID: scope.PartitionId,
						pks:         delPKs,
					})
				}
			}
		}
	} else {
		// Legacy Insert V1.
		insert := message.MustAsImmutableInsertMessageV1(msg)
		body, err := insert.Body(ctx)
		if err != nil {
			if errors.Is(err, message.ErrMalformedBody) {
				return errors.Mark(errors.Wrap(err, "malformed insert v1 body during backfill"), pkroot.ErrCorrupted)
			}
			return err
		}
		keys, err := primarykey.KeysOfInsert(body, sess.pkFieldID, sess.pkDataType)
		if err != nil {
			return errors.Mark(errors.Wrap(err, "decode insert v1 primary keys during backfill"), pkroot.ErrCorrupted)
		}
		var partID int64
		if partitions := insert.Header().GetPartitions(); len(partitions) > 0 {
			partID = partitions[0].GetPartitionId()
		}
		pks := pksOf(keys)
		puts = make([]Put, len(pks))
		for i, pk := range pks {
			puts[i] = Put{PK: pk, PartitionID: partID}
		}
	}

	muts := make([]engine.Mutation, 0, len(allPartDeletes)+len(puts))
	deletedInBatch := make(map[string]struct{}, len(allPartDeletes))

	// Step 1: Resolve deletes (AllPartitions and partition-scoped).
	for _, pk := range allPartDeletes {
		k := pk.Encode()
		muts = append(muts, engine.Mutation{Key: k, Delete: true})
		deletedInBatch[string(k)] = struct{}{}
	}
	for _, pd := range partScopedDeletes {
		matched, err := filterPartitionMatchedDeletes(ctx, idx.eng, pd.partitionID, pd.pks)
		if err != nil {
			return err
		}
		for _, pk := range matched {
			k := pk.Encode()
			muts = append(muts, engine.Mutation{Key: k, Delete: true})
			deletedInBatch[string(k)] = struct{}{}
		}
	}

	// Step 2: Enforce uniqueness across intra-batch puts and existing engine state.
	seen := make(map[string]struct{}, len(puts))
	encPutKeys := make([][]byte, len(puts))
	var probeKeys [][]byte
	for i, p := range puts {
		k := p.PK.Encode()
		ks := string(k)
		if _, dup := seen[ks]; dup {
			return errors.Wrapf(errBackfillDuplicatePK, "intra-batch duplicate primary key at offset %d on vchannel %s", i, msg.VChannel())
		}
		seen[ks] = struct{}{}
		encPutKeys[i] = k
		if _, deleted := deletedInBatch[ks]; !deleted {
			probeKeys = append(probeKeys, k)
		}
	}

	if len(probeKeys) > 0 {
		vals, err := idx.eng.MultiGet(ctx, probeKeys)
		if err != nil {
			return err
		}
		for i, val := range vals {
			if val != nil {
				return errors.Wrapf(errBackfillDuplicatePK, "duplicate primary key collision at offset %d on vchannel %s", i, msg.VChannel())
			}
		}
	}

	var cachedPartID int64
	var cachedVal []byte
	for i, p := range puts {
		if cachedVal == nil || p.PartitionID != cachedPartID {
			cachedPartID = p.PartitionID
			cachedVal = codec.EncodePKEntry(codec.PKEntry{PartitionID: cachedPartID})
		}
		muts = append(muts, engine.Mutation{Key: encPutKeys[i], Value: cachedVal})
	}
	if len(muts) == 0 {
		return nil
	}
	return idx.write(ctx, muts)
}

func classifyBackfillErr(err error) (streamingpb.BackfillPrewarmFailKind, string) {
	if err == nil {
		return streamingpb.BackfillPrewarmFailKind_BACKFILL_PREWARM_FAIL_KIND_NONE, ""
	}
	switch {
	case errors.Is(err, errBackfillDuplicatePK):
		return streamingpb.BackfillPrewarmFailKind_BACKFILL_PREWARM_FAIL_KIND_DUPLICATE_PK, err.Error()
	case errors.Is(err, errBackfillUnsupportedOp):
		return streamingpb.BackfillPrewarmFailKind_BACKFILL_PREWARM_FAIL_KIND_UNSUPPORTED_OP, err.Error()
	case errors.Is(err, pkroot.ErrCorrupted), errors.Is(err, ErrRejected):
		return streamingpb.BackfillPrewarmFailKind_BACKFILL_PREWARM_FAIL_KIND_CORRUPTED, err.Error()
	default:
		return streamingpb.BackfillPrewarmFailKind_BACKFILL_PREWARM_FAIL_KIND_TRANSIENT, fmt.Sprintf("transient backfill error: %v", err)
	}
}
