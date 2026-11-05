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

package compaction

import (
	"context"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/samber/lo"
	"golang.org/x/time/rate"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/view"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/util/vecindexmgr"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/lifetime"
	"github.com/milvus-io/milvus/pkg/v3/util/logutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// todo: migrate to compaction_trigger_v2
type Trigger interface {
	Start()
	Stop()
	TriggerCompaction(ctx context.Context, signal *CompactionSignal) (signalID UniqueID, err error)
}

type CompactionSignal struct {
	id           UniqueID
	IsForce      bool
	CollectionID UniqueID
	partitionID  UniqueID
	channel      string
	segmentIDs   []UniqueID
	pos          *msgpb.MsgPosition
	resultCh     chan error
	waitResult   bool
	ctx          context.Context
}

func NewCompactionSignal() *CompactionSignal {
	return &CompactionSignal{
		resultCh:   make(chan error, 1),
		waitResult: true,
	}
}

// isGlobal reports whether the signal spans every collection (the periodic
// tick) rather than one collection's channel (a flush).
func (cs *CompactionSignal) isGlobal() bool {
	return cs.CollectionID == 0
}

func (cs *CompactionSignal) WithID(id UniqueID) *CompactionSignal {
	cs.id = id
	return cs
}

func (cs *CompactionSignal) WithIsForce(isForce bool) *CompactionSignal {
	cs.IsForce = isForce
	return cs
}

func (cs *CompactionSignal) WithCollectionID(collectionID UniqueID) *CompactionSignal {
	cs.CollectionID = collectionID
	return cs
}

func (cs *CompactionSignal) WithPartitionID(partitionID UniqueID) *CompactionSignal {
	cs.partitionID = partitionID
	return cs
}

func (cs *CompactionSignal) WithChannel(channel string) *CompactionSignal {
	cs.channel = channel
	return cs
}

func (cs *CompactionSignal) WithSegmentIDs(segmentIDs ...UniqueID) *CompactionSignal {
	cs.segmentIDs = segmentIDs
	return cs
}

func (cs *CompactionSignal) WithWaitResult(waitResult bool) *CompactionSignal {
	cs.waitResult = waitResult
	return cs
}

func (cs *CompactionSignal) Notify(result error) {
	select {
	case cs.resultCh <- result:
	default:
	}
}

var _ Trigger = (*compactionTrigger)(nil)

type compactionTrigger struct {
	handler       meta.Handler
	meta          *meta.Meta
	indexMeta     *index.IndexMeta
	allocator     allocator.Allocator
	Signals       chan *CompactionSignal
	manualSignals chan *CompactionSignal
	inspector     CompactionInspector
	globalTrigger *time.Ticker
	// globalLoopRunning is set while schedule() emits global signals. Without
	// it (auto compaction disabled globally at startup) collection-scoped
	// signals are the only rounds left and plan single compaction themselves.
	globalLoopRunning atomic.Bool
	// deferredRetries holds, per collection, the retry armed when one of its
	// collection-scoped rounds deferred single compaction candidates while no
	// global round runs: no later round would reconsider them otherwise,
	// unless the collection happened to flush again.
	deferredRetryMu sync.Mutex
	deferredRetries map[int64]*time.Timer
	closeCh         lifetime.SafeChan
	closeWaiter     sync.WaitGroup
	workDoneOnce    sync.Once
	workDone        chan struct{}

	// ctx is the trigger's lifecycle context: it carries the admission logs
	// and metrics of a round and ends when the trigger stops.
	ctxOnce sync.Once
	ctx     context.Context
	cancel  context.CancelFunc

	indexEngineVersionManager index.IndexEngineVersionManager

	// A sloopy hack, so we can test with different segment row count without worrying that
	// they are re-calculated in every compaction.
	testingOnly bool
}

func NewCompactionTrigger(
	mt *meta.Meta,
	indexMeta *index.IndexMeta,
	inspector CompactionInspector,
	allocator allocator.Allocator,
	handler meta.Handler,
	indexVersionManager index.IndexEngineVersionManager,
) *compactionTrigger {
	t := &compactionTrigger{
		meta:                      mt,
		indexMeta:                 indexMeta,
		allocator:                 allocator,
		Signals:                   make(chan *CompactionSignal, 100),
		manualSignals:             make(chan *CompactionSignal, 100),
		inspector:                 inspector,
		indexEngineVersionManager: indexVersionManager,
		handler:                   handler,
		deferredRetries:           make(map[int64]*time.Timer),
		closeCh:                   lifetime.NewSafeChan(),
		workDone:                  make(chan struct{}),
	}
	_ = t.lifecycleCtx()
	return t
}

func (t *compactionTrigger) lifecycleCtx() context.Context {
	t.ctxOnce.Do(func() {
		t.ctx, t.cancel = context.WithCancel(context.Background())
		if t.closeCh != nil && t.closeCh.IsClosed() {
			t.cancel()
		}
	})
	return t.ctx
}

func (t *compactionTrigger) isStopped() bool {
	return t.lifecycleCtx().Err() != nil || (t.closeCh != nil && t.closeCh.IsClosed())
}

func (t *compactionTrigger) drainSignals(err error) {
	for {
		select {
		case sig := <-t.manualSignals:
			if sig != nil {
				sig.Notify(err)
			}
		case sig := <-t.Signals:
			if sig != nil {
				sig.Notify(err)
			}
		default:
			return
		}
	}
}

func (t *compactionTrigger) Start() {
	_ = t.lifecycleCtx()
	t.globalTrigger = time.NewTicker(Params.DataCoordCfg.MixCompactionTriggerInterval.GetAsDuration(time.Second))
	t.closeWaiter.Add(2)
	go func() {
		defer t.closeWaiter.Done()
		t.work()
	}()

	go func() {
		defer t.closeWaiter.Done()
		t.schedule()
	}()
}

// schedule method triggers global signal by configured interval.
func (t *compactionTrigger) schedule() {
	defer logutil.LogPanic()
	ctx := t.lifecycleCtx()

	// If AutoCompaction disabled, global loop will not start
	if !Params.DataCoordCfg.EnableAutoCompaction.GetAsBool() {
		return
	}
	t.globalLoopRunning.Store(true)
	defer t.globalLoopRunning.Store(false)

	for {
		select {
		case <-t.closeCh.CloseCh():
			t.globalTrigger.Stop()
			mlog.Info(ctx, "global compaction loop exit")
			return
		case <-ctx.Done():
			t.globalTrigger.Stop()
			mlog.Info(ctx, "global compaction loop exit")
			return
		case <-t.globalTrigger.C:
			if t.isStopped() {
				t.globalTrigger.Stop()
				mlog.Info(ctx, "global compaction loop exit")
				return
			}
			// default signal, all collections withi isGlobal = true
			_, err := t.TriggerCompaction(ctx,
				NewCompactionSignal())
			if err != nil {
				mlog.Warn(ctx, "unable to triggerCompaction", mlog.Err(err))
			}
		}
	}
}

// work method listens the signal channels and generate plans from them.
func (t *compactionTrigger) closeWorkDone() {
	t.workDoneOnce.Do(func() {
		if t.workDone != nil {
			close(t.workDone)
		}
	})
}

func (t *compactionTrigger) work() {
	defer logutil.LogPanic()
	ctx := t.lifecycleCtx()
	stoppedErr := merr.WrapErrServiceUnavailable("compaction trigger is stopped")
	defer t.closeWorkDone()
	defer t.drainSignals(stoppedErr)

	for {
		var signal *CompactionSignal
		select {
		case <-t.closeCh.CloseCh():
			mlog.Info(ctx, "compaction trigger quit")
			return
		case <-ctx.Done():
			mlog.Info(ctx, "compaction trigger quit")
			return
		case signal = <-t.Signals:
		case signal = <-t.manualSignals:
		}
		if t.isStopped() {
			if signal != nil {
				signal.Notify(stoppedErr)
			}
			mlog.Info(ctx, "compaction trigger quit")
			return
		}
		err := t.handleSignal(signal)
		if err != nil {
			if t.isStopped() {
				err = stoppedErr
			}
			mlog.Warn(ctx, "unable to handleSignal", mlog.Int64("signalID", signal.id), mlog.Err(err))
		}
		signal.Notify(err)
	}
}

func (t *compactionTrigger) Stop() {
	_ = t.lifecycleCtx()
	t.cancel()
	if t.closeCh != nil {
		t.closeCh.Close()
	}
	t.closeWaiter.Wait()
	t.closeWorkDone()
	t.deferredRetryMu.Lock()
	for collectionID, timer := range t.deferredRetries {
		timer.Stop()
		delete(t.deferredRetries, collectionID)
	}
	t.deferredRetryMu.Unlock()
}

// armDeferredRetry schedules one retry for a collection whose
// collection-scoped round left single compaction candidates unsubmitted while
// no global round runs, whether admission deferred them, the inspector was
// full or the queue refused their plans. After the cadence a global round
// would have had, the collection gets a plain signal, so its segments are
// reconsidered once the bucket has refilled or the inspector has room, even if
// it never flushes again. One retry per collection is pending at a time; a
// retry round that still leaves candidates behind arms the next one.
func (t *compactionTrigger) armDeferredRetry(collectionID int64) {
	t.deferredRetryMu.Lock()
	defer t.deferredRetryMu.Unlock()
	if t.isStopped() {
		return
	}
	if _, pending := t.deferredRetries[collectionID]; pending {
		return
	}
	if t.deferredRetries == nil {
		t.deferredRetries = make(map[int64]*time.Timer)
	}
	delay := Params.DataCoordCfg.MixCompactionTriggerInterval.GetAsDuration(time.Second)
	t.deferredRetries[collectionID] = time.AfterFunc(delay, func() { t.fireDeferredRetry(collectionID) })
}

// fireDeferredRetry sends the retry signal armed by armDeferredRetry. A
// signal that cannot be queued is armed again rather than dropped, since
// nothing else would reconsider the deferred segments.
func (t *compactionTrigger) fireDeferredRetry(collectionID int64) {
	t.deferredRetryMu.Lock()
	delete(t.deferredRetries, collectionID)
	t.deferredRetryMu.Unlock()
	if t.isStopped() {
		return
	}
	ctx := t.lifecycleCtx()
	_, err := t.TriggerCompaction(ctx, NewCompactionSignal().WithWaitResult(false).WithCollectionID(collectionID))
	if err != nil {
		mlog.Warn(ctx, "failed to retry deferred single compaction candidates, will retry later",
			mlog.FieldCollectionID(collectionID), mlog.Err(err))
		t.armDeferredRetry(collectionID)
	}
}

// plansSingleCompaction reports whether a signal's round plans single
// compaction. Only the global round does, unless no global round runs (auto
// compaction disabled globally while a collection enables it): then the
// collection-scoped signals take its place.
func (t *compactionTrigger) plansSingleCompaction(signal *CompactionSignal) bool {
	return signal.isGlobal() || !t.globalLoopRunning.Load()
}

func (t *compactionTrigger) getCollection(ctx context.Context, collectionID UniqueID) (*meta.CollectionInfo, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	coll, err := t.handler.GetCollection(ctx, collectionID)
	if err != nil {
		return nil, merr.Wrapf(err, "collection ID %d not found", collectionID)
	}
	return coll, nil
}

func getCompactTime(ts Timestamp, coll *meta.CollectionInfo) (*view.CompactTime, error) {
	collectionTTL, err := common.GetCollectionTTL(coll.Properties)
	if err != nil {
		return nil, err
	}

	pts, _ := tsoutil.ParseTS(ts)

	if collectionTTL > 0 {
		ttexpired := pts.Add(-collectionTTL)
		ttexpiredLogic := tsoutil.ComposeTS(ttexpired.UnixNano()/int64(time.Millisecond), 0)
		return &view.CompactTime{StartTime: ts, ExpireTime: ttexpiredLogic, CollectionTTL: collectionTTL}, nil
	}

	// no expiration time
	return &view.CompactTime{StartTime: ts, ExpireTime: 0, CollectionTTL: 0}, nil
}

// TrigerCompaction is the public interface to send compaction signal to work queue.
// when waitResult = true, it waits until the result is returned from worker(via `signal.resultCh`)
// or the context is timeouted/canceled
// otherwise, it just try best to submit the signal to the channel, if the channel is full it just returns err
//
// by default, `signals` channel will be used to send compaction signal
// however, when the `isForce` flag is true, the `manualSignals` channel will be used to skip the queueing
// since manual signals shall have higher priority.
func (t *compactionTrigger) TriggerCompaction(ctx context.Context, signal *CompactionSignal) (signalID UniqueID, err error) {
	// If AutoCompaction disabled, flush request will not trigger compaction
	if !paramtable.Get().DataCoordCfg.EnableAutoCompaction.GetAsBool() && !paramtable.Get().DataCoordCfg.EnableCompaction.GetAsBool() {
		return -1, nil
	}

	lifecycleCtx := t.lifecycleCtx()
	stoppedErr := merr.WrapErrServiceUnavailable("compaction trigger is stopped")
	if t.isStopped() {
		return -1, stoppedErr
	}

	allocCtx, cancelAlloc := contextutil.MergeContext(ctx, lifecycleCtx)
	id, err := t.allocSignalID(allocCtx)
	cancelAlloc()
	if err != nil {
		if t.isStopped() && ctx.Err() == nil {
			return -1, stoppedErr
		}
		return -1, err
	}

	signal.WithID(id)

	signalCh := t.Signals
	// use force signal channel to skip non-force signal queue
	if signal.IsForce {
		signalCh = t.manualSignals
	}

	// non force mode, try best to sent signal only
	if !signal.waitResult {
		if t.isStopped() {
			return -1, stoppedErr
		}
		select {
		case <-lifecycleCtx.Done():
			return -1, stoppedErr
		case signalCh <- signal:
		default:
			mlog.Info(ctx, "no space to send compaction signal",
				mlog.FieldCollectionID(signal.CollectionID),
				mlog.Int64s("segmentID", signal.segmentIDs),
				mlog.String("channel", signal.channel))
			return -1, merr.WrapErrServiceUnavailable("signal channel is full")
		}
		return id, nil
	}

	// force flag make sure signal is handle and returns error if any
	signal.ctx = ctx
	select {
	case <-lifecycleCtx.Done():
		return -1, stoppedErr
	case <-ctx.Done():
		return -1, ctx.Err()
	case signalCh <- signal:
	}

	return t.awaitSignalResult(ctx, id, signal, stoppedErr)
}

func (t *compactionTrigger) awaitSignalResult(ctx context.Context, id UniqueID, signal *CompactionSignal, stoppedErr error) (UniqueID, error) {
	select {
	case err := <-signal.resultCh:
		return id, err
	case <-t.workDone:
		select {
		case err := <-signal.resultCh:
			return id, err
		default:
			return -1, stoppedErr
		}
	case <-ctx.Done():
		return -1, ctx.Err()
	}
}

func (t *compactionTrigger) allocSignalID(ctx context.Context) (UniqueID, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return t.allocator.AllocID(ctx)
}

// handleSignal is the internal logic to convert compactionSignal into compaction tasks.
func (t *compactionTrigger) handleSignal(signal *CompactionSignal) error {
	ctx := t.lifecycleCtx()
	if signal.waitResult && signal.ctx != nil {
		var cancel context.CancelFunc
		ctx, cancel = contextutil.MergeContext(signal.ctx, ctx)
		defer cancel()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	log := mlog.With(mlog.Int64("compactionID", signal.id),
		mlog.Int64("signal.collectionID", signal.CollectionID),
		mlog.Int64("signal.partitionID", signal.partitionID),
		mlog.Int64s("signal.segmentIDs", signal.segmentIDs))

	// A full inspector is back-pressure, not an error: an automatic signal stops
	// planning and leaves the rest to later signals. A force signal is a manual
	// compaction request, which is not capped.
	inspectorFull := func() bool {
		if signal.IsForce || !t.inspector.isFull() {
			return false
		}
		log.RatedInfo(ctx, rate.Limit(1), "stop generating compaction plans since inspector is full")
		return true
	}

	// A collection-scoped round that runs without a global loop is the only
	// round that reconsiders its single compaction candidates, so when it ends
	// with candidates it could not submit, deferred by admission, held back by
	// a full inspector, refused by the queue or left behind by an error before
	// planning, it arms its own retry. The retry signal takes this same path,
	// so a retry that finds the inspector full is re-armed rather than lost.
	// A collection whose segments are gone yields no candidate group and arms
	// nothing, so the retries end with the collection.
	plansSingle := t.plansSingleCompaction(signal)
	retryLater := false
	defer func() {
		if retryLater && plansSingle && !signal.isGlobal() && !signal.IsForce {
			t.armDeferredRetry(signal.CollectionID)
		}
	}()

	if inspectorFull() {
		retryLater = true
		return nil
	}

	log.Info(ctx, "handleSignal receive")
	groups, err := t.getCandidates(signal)
	if err != nil {
		log.Warn(ctx, "handle signal failed, get candidates return error", mlog.Err(err))
		retryLater = true
		return err
	}

	if len(groups) == 0 {
		log.Info(ctx, "the length of candidate group is 0, skip to handle signal")
		return nil
	}

	// A canceled round leaves its candidates unsubmitted, so it asks for a
	// retry like any other round that stops early; armDeferredRetry does
	// nothing once the trigger is stopped.
	enqueued := false
	finishOnCtxErr := func(err error) error {
		retryLater = true
		if enqueued {
			log.Warn(ctx, "compaction tasks already enqueued before cancellation; preserving signal ID", mlog.Err(err))
			return nil
		}
		return err
	}

	// Every group is prepared before any plan is made, so the single
	// compaction candidates of the whole signal go through admission in one
	// pass: the budget is then shared across collections instead of being
	// drained by whichever group comes first.
	type preparedGroup struct {
		group        meta.ChanPartSegments
		coll         *meta.CollectionInfo
		compactTime  *view.CompactTime
		expectedSize int64
		candidates   []*policy.SingleCandidate
	}
	prepared := make([]*preparedGroup, 0, len(groups))
	for _, group := range groups {
		if err := ctx.Err(); err != nil {
			return finishOnCtxErr(err)
		}
		log := mlog.WithLazy(
			mlog.Int64("group.partitionID", group.PartitionID),
			mlog.String("group.channel", group.ChannelName),
		)

		if Params.DataCoordCfg.IndexBasedCompaction.GetAsBool() {
			group.Segments = index.FilterInIndexedSegments(ctx, t.handler, t.indexMeta, signal.IsForce, group.Segments...)
			if err := ctx.Err(); err != nil {
				return finishOnCtxErr(err)
			}
		}

		coll, err := t.getCollection(ctx, group.CollectionID)
		if err != nil {
			if ctx.Err() != nil {
				return finishOnCtxErr(ctx.Err())
			}
			log.Warn(ctx, "get collection info failed, skip handling compaction", mlog.Err(err))
			if signal.CollectionID != 0 {
				retryLater = true
				return err
			}
			continue
		}

		if !signal.IsForce && !policy.IsCollectionAutoCompactionEnabled(coll) {
			log.RatedInfo(ctx, rate.Limit(20), "collection auto compaction disabled")
			if signal.CollectionID != 0 {
				return nil
			}
			// A global signal spans every collection, so one collection opting
			// out must only skip its own group, not end the whole tick.
			continue
		}

		ct, err := getCompactTime(tsoutil.ComposeTSByTime(time.Now()), coll)
		if err != nil {
			log.Warn(ctx, "get compact time failed, skip to handle compaction", mlog.Err(err))
			if signal.CollectionID != 0 {
				retryLater = true
				return err
			}
			continue
		}

		pg := &preparedGroup{group: group, coll: coll, compactTime: ct, expectedSize: policy.GetExpectedSegmentSize(t.indexMeta, coll.ID, coll.Schema)}
		if plansSingle {
			for _, segment := range group.Segments {
				if reason := t.singleCompactionReason(segment, ct); reason != policy.SingleReasonNone {
					pg.candidates = append(pg.candidates, policy.NewSingleCandidate(segment, reason))
				}
			}
		}
		prepared = append(prepared, pg)
	}

	// Admission limits how many single compaction candidates this round may
	// submit (see policy/admission.go). Only the round that plans single
	// compaction takes part: a manual signal expresses operator intent and
	// bypasses admission, and while the global loop runs a collection-scoped
	// signal (a flush) plans no single compaction at all, leaving its segments
	// to the next global round, so a busy collection cannot drain the shared
	// budget with its flush signals. The limit is also
	// bounded by the room left in the inspector so no token is spent on a plan
	// that would be dropped, and tokens of admitted segments that still do not
	// reach the queue are given back when the signal is done.
	var admission *singleAdmission
	if !signal.IsForce {
		var candidates []*policy.SingleCandidate
		for _, pg := range prepared {
			candidates = append(candidates, pg.candidates...)
		}
		admitted, deferred := 0, 0
		if plansSingle {
			var admittedCandidates []*policy.SingleCandidate
			admittedCandidates, deferred = policy.GetSingleCompactionAdmitter().Admit(ctx, policy.AdmissionSourceTrigger, candidates, t.inspector.getRemainingCapacity())
			admission = newSingleAdmission(admittedCandidates, deferred, candidates)
			admitted = len(admittedCandidates)
		} else {
			admission = newSingleAdmission(nil, 0, nil)
		}
		defer func() {
			// Admitted candidates whose plan never reached the queue get
			// their tokens back and are reconsidered by the retry.
			if admission.settle(policy.GetSingleCompactionAdmitter()) > 0 {
				retryLater = true
			}
		}()
		if deferred > 0 {
			log.RatedInfo(ctx, rate.Limit(10), "deferred single compaction candidates by admission limit",
				mlog.Int("admitted", admitted),
				mlog.Int("deferred", deferred))
			retryLater = true
		}
	}

	maxRows := policy.GetSegmentMaxRows()
	for _, pg := range prepared {
		group, coll, ct, expectedSize := pg.group, pg.coll, pg.compactTime, pg.expectedSize
		log := mlog.WithLazy(
			mlog.Int64("group.PartitionID", group.PartitionID),
			mlog.String("group.channel", group.ChannelName),
		)

		if err := ctx.Err(); err != nil {
			return finishOnCtxErr(err)
		}
		if inspectorFull() {
			retryLater = true
			return nil
		}

		plans := t.generatePlansWithAdmission(group.Segments, signal, ct, expectedSize, maxRows, admission)
		for _, bucket := range plans {
			if err := ctx.Err(); err != nil {
				return finishOnCtxErr(err)
			}
			if inspectorFull() {
				retryLater = true
				return nil
			}
			inputSegmentIDs := lo.Map(bucket.segments, func(s *meta.SegmentInfo, _ int) int64 { return s.GetID() })

			// The bucket holds the copies the planner sized, so under a row
			// cap the total counts every row at its minimum size and the
			// writer gets enough segment IDs to cut its outputs on rows.
			totalSize := lo.SumBy(bucket.segments, func(s *meta.SegmentInfo) int64 { return s.GetSegmentSize() })
			planID, preAllocatedSegmentIDs, err := allocCompactionPlanIDs(ctx, t.allocator, float64(totalSize), float64(expectedSize))
			if err != nil {
				log.Warn(ctx, "fail to allocate id", mlog.Err(err))
				if ctx.Err() != nil {
					return finishOnCtxErr(err)
				}
				return err
			}
			if err := ctx.Err(); err != nil {
				return finishOnCtxErr(err)
			}
			start := time.Now()
			pts, _ := tsoutil.ParseTS(ct.StartTime)
			task := &datapb.CompactionTask{
				PlanID:                 planID,
				TriggerID:              signal.id,
				State:                  datapb.CompactionTaskState_pipelining,
				StartTime:              pts.Unix(),
				Type:                   datapb.CompactionType_MixCompaction,
				CollectionTtl:          ct.CollectionTTL.Nanoseconds(),
				CollectionID:           group.CollectionID,
				PartitionID:            group.PartitionID,
				Channel:                group.ChannelName,
				InputSegments:          inputSegmentIDs,
				ResultSegments:         []int64{},
				TotalRows:              bucket.totalRows,
				Schema:                 coll.Schema,
				MaxSize:                bucket.maxSize,
				MaxSegmentRows:         policy.PlanMaxSegmentRows(bucket.maxSize, expectedSize, maxRows),
				PreAllocatedSegmentIDs: preAllocatedSegmentIDs,
			}
			err = enqueueCompaction(ctx, t.inspector, task)
			if err != nil {
				log.Warn(ctx, "failed to execute compaction task",
					mlog.Int64("planID", task.GetPlanID()),
					mlog.Int64s("inputSegments", inputSegmentIDs),
					mlog.Err(err))
				if ctxErr := ctx.Err(); ctxErr != nil {
					return finishOnCtxErr(ctxErr)
				}
				continue
			}
			enqueued = true
			admission.enqueued(inputSegmentIDs...)

			log.Info(ctx, "time cost of generating compaction",
				mlog.Int64("planID", task.GetPlanID()),
				mlog.Int64("time cost", time.Since(start).Milliseconds()),
				mlog.Int64("target size", task.GetMaxSize()),
				mlog.Int64s("inputSegments", inputSegmentIDs))
		}
	}
	return nil
}

// compactionBucket groups the segments selected for a single compaction
// task, together with the row count and the target output size to use
// when building the task.
type compactionBucket struct {
	segments  []*meta.SegmentInfo
	totalRows int64
	maxSize   int64
}

// generatePlans packs the candidate segments of one partition and channel into
// compaction buckets against expectedSize bytes. maxRows is the row cap of the
// collection (0 for none): every segment is then charged at least
// expectedSize / maxRows bytes per row, so a segment holding maxRows rows is
// full however few bytes it stores, and the packing below stays byte based.
func (t *compactionTrigger) generatePlans(segments []*meta.SegmentInfo, signal *CompactionSignal, compactTime *view.CompactTime, expectedSize int64, maxRows int64) []*compactionBucket {
	return t.generatePlansWithAdmission(segments, signal, compactTime, expectedSize, maxRows, nil)
}

// generatePlansWithAdmission generates plans with the single compaction
// candidates restricted to the ones admission let through this round. A nil
// admission plans every eligible segment, as a force signal does.
func (t *compactionTrigger) generatePlansWithAdmission(segments []*meta.SegmentInfo, signal *CompactionSignal, compactTime *view.CompactTime, expectedSize int64, maxRows int64, admission *singleAdmission) []*compactionBucket {
	if minRowSize := policy.MinRowSize(expectedSize, maxRows); minRowSize > 0 {
		segments = lo.Map(segments, func(s *meta.SegmentInfo, _ int) *meta.SegmentInfo {
			return s.ShadowClone(meta.WithMinRowSize(minRowSize))
		})
	}
	if Params.DataCoordCfg.TwoTierCompaction.GetAsBool() {
		return t.generatePlansTwoTier(segments, signal, compactTime, expectedSize, admission)
	}
	return t.generatePlansLegacy(segments, signal, compactTime, expectedSize, admission)
}

// singleAdmission is the outcome of one admission round: which segments are
// eligible, which of them may be planned as single compaction, and which of
// those actually reached the queue, so the rest can be refunded. The planner
// reads the classification from it instead of classifying again.
type singleAdmission struct {
	eligible map[int64]struct{}
	admitted map[int64]struct{}
	deferred int
	reached  map[int64]struct{}
}

func newSingleAdmission(admitted []*policy.SingleCandidate, deferred int, eligible []*policy.SingleCandidate) *singleAdmission {
	a := &singleAdmission{
		eligible: make(map[int64]struct{}, len(eligible)),
		admitted: make(map[int64]struct{}, len(admitted)),
		deferred: deferred,
		reached:  make(map[int64]struct{}),
	}
	for _, c := range eligible {
		a.eligible[c.Segment().GetID()] = struct{}{}
	}
	for _, c := range admitted {
		a.admitted[c.Segment().GetID()] = struct{}{}
	}
	return a
}

// single reports whether the planner should treat the segment as a single
// compaction candidate: eligible and admitted this round. A nil admission
// (force signal, or a planner called outside handleSignal) classifies the
// segment itself. isSingle is the planner-side answer, heldBack says the
// segment is eligible but deferred, so it must not be merged either.
func (a *singleAdmission) single(t *compactionTrigger, segment *meta.SegmentInfo, compactTime *view.CompactTime) (isSingle, heldBack bool) {
	if a == nil {
		return t.ShouldDoSingleCompaction(segment, compactTime), false
	}
	id := segment.GetID()
	if _, ok := a.admitted[id]; ok {
		return true, false
	}
	_, eligible := a.eligible[id]
	return false, eligible
}

// enqueued records that a task carrying these segments reached the queue.
func (a *singleAdmission) enqueued(segmentIDs ...int64) {
	if a == nil {
		return
	}
	for _, id := range segmentIDs {
		if _, ok := a.admitted[id]; ok {
			a.reached[id] = struct{}{}
		}
	}
}

// settle gives back the tokens of admitted segments that never reached the
// queue, whether the planner left them out or the enqueue failed.
func (a *singleAdmission) settle(admitter *policy.SingleCompactionAdmitter) (refunded int) {
	if a == nil {
		return 0
	}
	refunded = len(a.admitted) - len(a.reached)
	admitter.Refund(policy.AdmissionSourceTrigger, refunded)
	return refunded
}

func (t *compactionTrigger) generatePlansTwoTier(segments []*meta.SegmentInfo, signal *CompactionSignal, compactTime *view.CompactTime, expectedSize int64, admission *singleAdmission) []*compactionBucket {
	if len(segments) == 0 {
		mlog.Warn(context.TODO(), "the number of candidate segments is 0, skip to generate compaction plan")
		return nil
	}

	maxFragments := Params.DataCoordCfg.MaxFragmentsPerGroup.GetAsInt64()
	middleSize := compactionMiddleSize(expectedSize)

	// Step 1: Classify segments.
	// Force compaction (manual trigger) bypasses the single-compaction
	// classification so all segments are packed together.
	var prioritized []*meta.SegmentInfo
	var compactable []*meta.SegmentInfo

	for _, segment := range segments {
		segment := segment.ShadowClone()
		if signal.IsForce {
			compactable = append(compactable, segment)
			continue
		}
		// A candidate held back by admission is neither rewritten now nor
		// merged as compactable: it is re-evaluated on a later round.
		isSingle, heldBack := admission.single(t, segment, compactTime)
		if isSingle {
			prioritized = append(prioritized, segment)
		} else if !heldBack && !isFullSegment(expectedSize, segment.GetResidualSegmentSize()) {
			compactable = append(compactable, segment)
		}
	}

	var buckets []*compactionBucket

	// Prioritized segments -> single-segment compaction tasks
	for _, s := range prioritized {
		buckets = append(buckets, &compactionBucket{
			segments:  []*meta.SegmentInfo{s},
			totalRows: s.GetNumOfRows(),
			maxSize:   expectedSize,
		})
	}

	// Step 2: Full-tier composition.
	// Force compaction bypasses the fill-rate gate and minimum-segment
	// count so every candidate is packed.
	packer := view.NewSegmentPacker("full-tier", compactable, compactTime)
	fullMaxLeftSize := expectedSize - compactionFullThreshold(expectedSize)
	minSegs := int64(2)
	if signal.IsForce {
		fullMaxLeftSize = math.MaxInt64
		minSegs = 1
	}
	for {
		pack, _ := packer.PackSliding(expectedSize, fullMaxLeftSize, minSegs, math.MaxInt64)
		if len(pack) == 0 {
			break
		}
		var rows int64
		for _, s := range pack {
			rows += s.GetNumOfRows()
		}
		buckets = append(buckets, &compactionBucket{
			segments:  pack,
			totalRows: rows,
			maxSize:   expectedSize,
		})
	}

	// Force compaction: segments too large for the target size still
	// need individual compaction tasks (e.g. to apply deletes).
	if signal.IsForce {
		for _, s := range packer.Candidates {
			buckets = append(buckets, &compactionBucket{
				segments:  []*meta.SegmentInfo{s},
				totalRows: s.GetNumOfRows(),
				maxSize:   expectedSize,
			})
		}
		packer.Candidates = nil
	}

	// Step 3: Fragment-tier composition
	var fragmentCount int64
	for _, s := range packer.Candidates {
		if isFragmentSegment(expectedSize, s.GetResidualSegmentSize()) {
			fragmentCount++
		}
	}

	if fragmentCount > maxFragments {
		var fragments []*meta.SegmentInfo
		for _, s := range packer.Candidates {
			if isFragmentSegment(expectedSize, s.GetResidualSegmentSize()) {
				fragments = append(fragments, s)
			}
		}

		fragPacker := view.NewSegmentPacker("fragment-tier", fragments, compactTime)
		for {
			pack, _ := fragPacker.Pack(middleSize, math.MaxInt64, 2, math.MaxInt64)
			if len(pack) == 0 {
				break
			}
			var rows int64
			for _, s := range pack {
				rows += s.GetNumOfRows()
			}
			buckets = append(buckets, &compactionBucket{
				segments:  pack,
				totalRows: rows,
				maxSize:   middleSize,
			})
		}
	}

	if len(buckets) > 0 {
		mlog.Info(context.TODO(), "generated compaction plans",
			mlog.FieldCollectionID(signal.CollectionID),
			mlog.Int("prioritized", len(prioritized)),
			mlog.Int("compactable", len(compactable)),
			mlog.Int("buckets", len(buckets)),
			mlog.Int64("fragmentCount", fragmentCount),
			mlog.Int64("maxFragments", maxFragments))
	}

	return buckets
}

func (t *compactionTrigger) generatePlansLegacy(segments []*meta.SegmentInfo, signal *CompactionSignal, compactTime *view.CompactTime, expectedSize int64, admission *singleAdmission) []*compactionBucket {
	if len(segments) == 0 {
		mlog.Warn(context.TODO(), "the number of candidate segments is 0, skip to generate compaction plan")
		return nil
	}

	var prioritizedCandidates []*meta.SegmentInfo
	var smallCandidates []*meta.SegmentInfo
	var nonPlannedSegments []*meta.SegmentInfo

	for _, segment := range segments {
		segment := segment.ShadowClone()
		if signal.IsForce {
			prioritizedCandidates = append(prioritizedCandidates, segment)
			continue
		}
		// A candidate held back by admission is neither rewritten now nor
		// merged as a small segment: it is re-evaluated on a later round.
		isSingle, heldBack := admission.single(t, segment, compactTime)
		switch {
		case isSingle:
			prioritizedCandidates = append(prioritizedCandidates, segment)
		case heldBack:
			nonPlannedSegments = append(nonPlannedSegments, segment)
		case t.isSmallSegment(segment, expectedSize):
			smallCandidates = append(smallCandidates, segment)
		default:
			nonPlannedSegments = append(nonPlannedSegments, segment)
		}
	}

	buckets := [][]*meta.SegmentInfo{}
	toUpdate := view.NewSegmentPacker("update", prioritizedCandidates, compactTime)
	toMerge := view.NewSegmentPacker("merge", smallCandidates, compactTime)

	maxSegs := int64(4096)
	minSegs := Params.DataCoordCfg.MinSegmentToMerge.GetAsInt64()
	compactableProportion := Params.DataCoordCfg.SegmentCompactableProportion.GetAsFloat()
	satisfiedSize := int64(float64(expectedSize) * compactableProportion)
	maxLeftSize := expectedSize - satisfiedSize
	reasons := make([]string, 0)

	for {
		pack, left := toMerge.Pack(expectedSize, maxLeftSize, minSegs, maxSegs)
		if len(pack) == 0 {
			break
		}
		reasons = append(reasons, fmt.Sprintf("merging %d small segments with left size %d", len(pack), left))
		buckets = append(buckets, pack)
	}

	for {
		pack, _ := toUpdate.PackWith(expectedSize, math.MaxInt64, 0, maxSegs, toMerge)
		if len(pack) == 0 {
			break
		}
		reasons = append(reasons, fmt.Sprintf("packing %d prioritized segments", len(pack)))
		buckets = append(buckets, pack)
	}
	for _, s := range toUpdate.Candidates {
		buckets = append(buckets, []*meta.SegmentInfo{s})
		reasons = append(reasons, fmt.Sprintf("force packing prioritized segment %d", s.GetID()))
	}

	for {
		pack, _ := toMerge.Pack(expectedSize, math.MaxInt64, minSegs, maxSegs)
		if len(pack) == 0 {
			break
		}
		reasons = append(reasons, fmt.Sprintf("packing all %d small segments", len(pack)))
		buckets = append(buckets, pack)
	}
	t.squeezeSmallSegmentsToBuckets(toMerge.Candidates, buckets, expectedSize)

	result := make([]*compactionBucket, 0, len(buckets))
	for _, b := range buckets {
		var totalRows int64
		for _, s := range b {
			totalRows += s.GetNumOfRows()
		}
		result = append(result, &compactionBucket{
			segments:  b,
			totalRows: totalRows,
			maxSize:   expectedSize,
		})
	}

	if len(result) > 0 {
		mlog.Info(context.TODO(), "generated nontrivial compaction tasks",
			mlog.FieldCollectionID(signal.CollectionID),
			mlog.Int("prioritizedCandidates", len(prioritizedCandidates)),
			mlog.Int("smallCandidates", len(smallCandidates)),
			mlog.Int("nonPlannedSegments", len(nonPlannedSegments)),
			mlog.Strings("reasons", reasons))
	}
	return result
}

func (t *compactionTrigger) isSmallSegment(segment *meta.SegmentInfo, expectedSize int64) bool {
	return segment.GetSegmentSize() < int64(float64(expectedSize)*Params.DataCoordCfg.SegmentSmallProportion.GetAsFloat())
}

func isExpandableSmallSegment(segment *meta.SegmentInfo, expectedSize int64) bool {
	return segment.GetSegmentSize() < int64(float64(expectedSize)*(Params.DataCoordCfg.SegmentExpansionRate.GetAsFloat()-1))
}

func (t *compactionTrigger) squeezeSmallSegmentsToBuckets(small []*meta.SegmentInfo, buckets [][]*meta.SegmentInfo, expectedSize int64) {
	for i := len(small) - 1; i >= 0; i-- {
		s := small[i]
		if !isExpandableSmallSegment(s, expectedSize) {
			continue
		}
		for bidx, b := range buckets {
			totalSize := lo.SumBy(b, func(s *meta.SegmentInfo) int64 { return s.GetSegmentSize() })
			if totalSize+s.GetSegmentSize() > int64(Params.DataCoordCfg.SegmentExpansionRate.GetAsFloat()*float64(expectedSize)) {
				continue
			}
			buckets[bidx] = append(buckets[bidx], s)
			break
		}
	}
}

// getCandidates converts signal criterion into corresponding compaction candidate groups
// since non-major compaction happens under channel+partition level
// the selected segments are grouped into these categories.
func (t *compactionTrigger) getCandidates(signal *CompactionSignal) ([]meta.ChanPartSegments, error) {
	// Fail-closed: if any protected snapshot's RefIndex hasn't loaded yet,
	// block compaction for the entire collection.
	if signal.CollectionID > 0 && t.meta.IsCollectionCompactionBlocked(signal.CollectionID) {
		mlog.Info(context.TODO(), "skip compaction candidates for collection due to unloaded protected snapshot RefIndex",
			mlog.FieldCollectionID(signal.CollectionID))
		return nil, nil
	}

	// default filter, select segments which could be compacted
	filters := []meta.SegmentFilter{
		meta.SegmentFilterFunc(func(segment *meta.SegmentInfo) bool {
			return policy.IsNormalManualCompactionCandidate(t.meta, segment)
		}),
	}

	// add segment filter if criterion provided
	if signal.CollectionID > 0 {
		filters = append(filters, meta.WithCollection(signal.CollectionID))
	}
	if signal.channel != "" {
		filters = append(filters, meta.WithChannel(signal.channel))
	}
	if signal.partitionID > 0 {
		filters = append(filters, meta.SegmentFilterFunc(func(si *meta.SegmentInfo) bool {
			return si.GetPartitionID() == signal.partitionID
		}))
	}
	// segment id provided
	// select these segments only
	if len(signal.segmentIDs) > 0 {
		idSet := typeutil.NewSet(signal.segmentIDs...)
		filters = append(filters, meta.SegmentFilterFunc(func(si *meta.SegmentInfo) bool {
			return idSet.Contain(si.GetID())
		}))
	}

	segments := t.meta.SelectSegments(context.TODO(), filters...)
	// some criterion not met or conflicted
	if len(signal.segmentIDs) > 0 && len(segments) != len(signal.segmentIDs) {
		// SelectSegments also filters segments that are transiently mid-flush /
		// compacting / just dropped, so a count mismatch is usually server-side
		// state, not a bad id from the caller.
		return nil, merr.WrapErrServiceInternalMsg("not all segment ids provided could be compacted")
	}

	type category struct {
		collectionID int64
		partitionID  int64
		channelName  string
	}
	groups := lo.GroupBy(segments, func(segment *meta.SegmentInfo) category {
		return category{
			collectionID: segment.CollectionID,
			partitionID:  segment.PartitionID,
			channelName:  segment.InsertChannel,
		}
	})

	return lo.MapToSlice(groups, func(c category, segments []*meta.SegmentInfo) meta.ChanPartSegments {
		return meta.ChanPartSegments{
			CollectionID: c.collectionID,
			PartitionID:  c.partitionID,
			ChannelName:  c.channelName,
			Segments:     segments,
		}
	}), nil
}

func (t *compactionTrigger) ShouldCompactExpiry(fromTs uint64, compactTime *view.CompactTime, segment *meta.SegmentInfo) bool {
	if Params.DataCoordCfg.CompactionExpiryTolerance.GetAsInt() >= 0 {
		tolerantDuration := Params.DataCoordCfg.CompactionExpiryTolerance.GetAsDuration(time.Hour)
		expireTime, _ := tsoutil.ParseTS(compactTime.ExpireTime)
		earliestTolerance := expireTime.Add(-tolerantDuration)
		earliestFromTime, _ := tsoutil.ParseTS(fromTs)
		if earliestFromTime.Before(earliestTolerance) {
			mlog.Info(context.TODO(), "Trigger strict expiry compaction for segment",
				mlog.FieldSegmentID(segment.GetID()),
				mlog.FieldCollectionID(segment.GetCollectionID()),
				mlog.Int64("partition", segment.GetPartitionID()),
				mlog.String("channel", segment.GetInsertChannel()),
				mlog.Time("compaction expire time", expireTime),
				mlog.Time("earliest tolerance", earliestTolerance),
				mlog.Time("segment earliest from time", earliestFromTime),
			)
			return true
		}
	}
	return false
}

func getExpirQuantilesIndexByRatio(ratio float64, percentilesLen int) int {
	// expirQuantiles is [20%, 40%, 60%, 80%, 100%] (len = 5).
	// We map ratio to the nearest lower 20% bucket:
	// 0~0.39 -> 20%, 0.4~0.59 -> 40%, 0.6~0.79 -> 60%, 0.8~0.99 -> 80%, >=1.0 -> 100%
	if percentilesLen <= 0 {
		return 0
	}
	step := 0.2
	idx := int((ratio+0.01)/step) - 1 // add 0.01 to avoid rounding error
	if idx < 0 {
		idx = 0
	}
	if idx >= percentilesLen {
		idx = percentilesLen - 1
	}
	return idx
}

func (t *compactionTrigger) ShouldCompactExpiryWithTTLField(compactTime *view.CompactTime, segment *meta.SegmentInfo) bool {
	percentiles := segment.GetExpirQuantiles()
	if len(percentiles) == 0 {
		return false
	}

	ratio := Params.DataCoordCfg.SingleCompactionRatioThreshold.GetAsFloat()

	idx := getExpirQuantilesIndexByRatio(ratio, len(percentiles))
	expirationTime := percentiles[idx]
	// The quantiles are 20% buckets, so jittering the ratio would rarely move
	// the index. The jitter is applied in time instead: the expiration is
	// pushed later by (multiplier-1) x the width of the neighboring quantile
	// step, which spreads a same-aged cohort over the shape of its own TTL
	// distribution. Quantile slots past the rows that carry a positive TTL hold
	// the never-expire sentinel (math.MaxInt64, see calculateExpirQuantiles);
	// they are not a real step, so the jitter never measures against them.
	if mult := policy.SingleCompactionThresholdMultiplier(segment.ID); mult > 1 && expirationTime != math.MaxInt64 {
		var step int64
		if idx+1 < len(percentiles) && percentiles[idx+1] != math.MaxInt64 && percentiles[idx+1] > expirationTime {
			step = percentiles[idx+1] - expirationTime
		} else if idx > 0 && expirationTime > percentiles[idx-1] {
			step = expirationTime - percentiles[idx-1]
		}
		expirationTime += int64(float64(step) * (mult - 1))
	}
	// If current time (startTime) is greater than the expiration time at this percentile, trigger compaction
	startTs := tsoutil.PhysicalTime(compactTime.StartTime)
	return startTs.UnixMicro() >= expirationTime && expirationTime > 0
}

func (t *compactionTrigger) ShouldDoSingleCompaction(segment *meta.SegmentInfo, compactTime *view.CompactTime) bool {
	return t.singleCompactionReason(segment, compactTime) != policy.SingleReasonNone
}

// singleCompactionReason classifies why a segment is eligible for single
// compaction, so the admission limiter can pace the two shapes fairly.
func (t *compactionTrigger) singleCompactionReason(segment *meta.SegmentInfo, compactTime *view.CompactTime) policy.SingleCompactionReason {
	// no longer restricted binlog numbers because this is now related to field numbers

	stats := segment.EnsureStats()
	commitTs := segment.GetCommitTimestamp()

	// Strict-tolerance path: exact min via Stats.TimestampFrom. For import
	// segments commit_timestamp overrides every row's effective timestamp.
	earliestFromTs := tsoutil.EffectiveTimestamp(stats.GetTimestampFrom(), commitTs)
	// Pure age-based TTL retention: not delete-driven, deliberately not
	// jittered (delaying retention cleanup is a semantic change), and served
	// in its own admission class so it cannot be starved.
	if t.ShouldCompactExpiry(earliestFromTs, compactTime, segment) {
		return policy.SingleReasonRetention
	}

	// Ratio + size path: derive an expired-row fraction from the quantile
	// distribution (20%-bucket granularity). Approximate; the strict-
	// tolerance check above covers the precise edges.
	//
	// We deliberately UNDER-estimate. Q[i] < expireTime guarantees
	// percentiles[i] of rows are expired; that fraction times
	// InsertBinlogSize is the byte estimate under a uniform-per-row-size
	// assumption that does NOT hold when expired binlogs are smaller than
	// the segment-wide average. To prevent over-triggering on segments
	// whose precise expired-byte sum sits exactly at threshold, we shift
	// the fraction down one 20% bucket.
	// The expiry thresholds share the per-segment jitter; the jittered ratio is
	// capped at 1 so a fully expired segment always qualifies.
	expiryMult := policy.SingleCompactionThresholdMultiplier(segment.ID)
	ratio := min(Params.DataCoordCfg.SingleCompactionRatioThreshold.GetAsFloat()*expiryMult, 1)
	expiredFraction := 0.0
	if commitTs > 0 {
		if commitTs < compactTime.ExpireTime {
			expiredFraction = 1.0
		}
	} else {
		// Quantile i covers fraction (i+1)/len(quantiles) of rows. Count the
		// prefix of quantiles older than the expiration horizon, then shift
		// down one bucket (the deliberate under-estimate described above).
		quantiles := stats.GetTimestampQuantiles()
		qualifying := 0
		for _, q := range quantiles {
			if q <= 0 || uint64(q) >= compactTime.ExpireTime {
				break
			}
			qualifying++
		}
		if qualifying >= 2 {
			expiredFraction = float64(qualifying-1) / float64(len(quantiles))
		}
	}
	expiredApproxSize := int64(expiredFraction * float64(stats.GetInsertBinlogSize()))
	if expiredFraction >= ratio ||
		float64(expiredApproxSize) > float64(Params.DataCoordCfg.SingleCompactionExpiredLogMaxSize.GetAsInt64())*expiryMult {
		mlog.Info(context.TODO(), "expired entities exceed ratio/size threshold, trigger compaction",
			mlog.Int64("segmentID", segment.ID),
			mlog.Float64("expiredFraction", expiredFraction),
			mlog.Int64("approxExpiredSize", expiredApproxSize),
			mlog.Bool("createdByCompaction", segment.CreatedByCompaction),
			mlog.Int64s("compactionFrom", segment.CompactionFrom),
			mlog.Float64("jitterMultiplier", expiryMult))
		return policy.SingleReasonRetention
	}

	// check if deltalog count, size, and deleted rowcount ratio exceeds threshold
	if policy.HasTooManyDeletions(segment) {
		return policy.SingleReasonAccumulation
	}

	if t.ShouldRebuildSegmentIndex(segment) {
		return policy.SingleReasonRetention
	}

	if t.ShouldCompactExpiryWithTTLField(compactTime, segment) {
		mlog.Info(context.TODO(), "ttl field is expired, trigger compaction", mlog.FieldSegmentID(segment.ID),
			mlog.FieldCollectionID(segment.CollectionID),
			mlog.FieldPartitionID(segment.PartitionID),
			mlog.String("channel", segment.InsertChannel))
		return policy.SingleReasonRetention
	}

	return policy.SingleReasonNone
}

func (t *compactionTrigger) ShouldRebuildSegmentIndex(segment *meta.SegmentInfo) bool {
	if t.indexMeta != nil {
		indexIDToSegIdxes := t.indexMeta.GetSegmentIndexTasks(segment.CollectionID, segment.ID)
		for _, idx := range indexIDToSegIdxes {
			if idx.LegacyRowDomain && !idx.IsDeleted && idx.IndexState == commonpb.IndexState_Finished && idx.HasArtifact() {
				if t.indexEngineVersionManager != nil && t.indexEngineVersionManager.ResolveScalarIndexVersion() >= 4 {
					mlog.Info(context.TODO(), "segment has legacy row-domain scalar index, trigger compaction",
						mlog.FieldSegmentID(segment.ID),
						mlog.FieldIndexID(idx.IndexID),
						mlog.Strings("indexFileKeys", idx.IndexFileKeys))
					return true
				}
				break
			}
		}
	}

	if Params.DataCoordCfg.AutoUpgradeSegmentIndex.GetAsBool() {
		// Rebuild an existing artifact when its engine version is below the resolved version.
		summaries := t.indexMeta.GetSegmentIndexSummaries(segment.CollectionID, segment.ID)
		for _, idx := range summaries {
			if !idx.HasArtifact {
				continue
			}

			indexParams := t.indexMeta.GetIndexParams(segment.CollectionID, idx.IndexID)
			indexType := meta.GetIndexType(indexParams)
			isVectorIndex := vecindexmgr.GetVecIndexMgrInstance().IsVecIndex(indexType)

			var resolvedEngineVersion int32
			var segmentIndexVersion int32
			if isVectorIndex {
				resolvedEngineVersion = t.indexEngineVersionManager.ResolveVecIndexVersion()
				segmentIndexVersion = idx.CurrentIndexVersion
			} else {
				resolvedEngineVersion = t.indexEngineVersionManager.ResolveScalarIndexVersion()
				segmentIndexVersion = idx.CurrentScalarIndexVersion
			}

			if segmentIndexVersion < resolvedEngineVersion {
				mlog.Info(context.TODO(), "index version is too old, trigger compaction",
					mlog.FieldSegmentID(segment.ID),
					mlog.FieldIndexID(idx.IndexID),
					mlog.String("indexType", indexType),
					mlog.Bool("isVectorIndex", isVectorIndex),
					mlog.FieldBuildID(idx.BuildID),
					mlog.Int32("segmentIndexVersion", segmentIndexVersion),
					mlog.Int32("resolvedEngineVersion", resolvedEngineVersion))
				return true
			}
		}
	}

	// enable force rebuild index with target index version (only for vector index)
	if Params.DataCoordCfg.ForceRebuildSegmentIndex.GetAsBool() && Params.DataCoordCfg.TargetVecIndexVersion.GetAsInt64() != -1 {
		resolvedVecTarget := t.indexEngineVersionManager.ResolveVecIndexVersion()
		summaries := t.indexMeta.GetSegmentIndexSummaries(segment.CollectionID, segment.ID)
		for _, idx := range summaries {
			if !idx.HasArtifact {
				continue
			}

			indexParams := t.indexMeta.GetIndexParams(segment.CollectionID, idx.IndexID)
			indexType := meta.GetIndexType(indexParams)
			isVectorIndex := vecindexmgr.GetVecIndexMgrInstance().IsVecIndex(indexType)

			// ForceRebuildSegmentIndex with TargetVecIndexVersion only applies to vector indexes
			if !isVectorIndex {
				continue
			}

			if idx.CurrentIndexVersion != resolvedVecTarget {
				mlog.Info(context.TODO(), "index version is not equal to target vec index version, trigger compaction",
					mlog.FieldSegmentID(segment.ID),
					mlog.FieldIndexID(idx.IndexID),
					mlog.String("indexType", indexType),
					mlog.FieldBuildID(idx.BuildID),
					mlog.Int32("currentIndexVersion", idx.CurrentIndexVersion),
					mlog.Int32("resolvedTargetVersion", resolvedVecTarget))
				return true
			}
		}
	}

	// enable force rebuild scalar index with target scalar index version
	if Params.DataCoordCfg.ForceRebuildScalarSegmentIndex.GetAsBool() && Params.DataCoordCfg.TargetScalarIndexVersion.GetAsInt64() != -1 {
		resolvedScalarTarget := t.indexEngineVersionManager.ResolveScalarIndexVersion()
		summaries := t.indexMeta.GetSegmentIndexSummaries(segment.CollectionID, segment.ID)
		for _, idx := range summaries {
			if !idx.HasArtifact {
				continue
			}

			indexParams := t.indexMeta.GetIndexParams(segment.CollectionID, idx.IndexID)
			indexType := meta.GetIndexType(indexParams)
			isVectorIndex := vecindexmgr.GetVecIndexMgrInstance().IsVecIndex(indexType)

			if isVectorIndex {
				continue
			}

			if idx.CurrentScalarIndexVersion != resolvedScalarTarget {
				mlog.Info(context.TODO(), "scalar index version != target, trigger compaction",
					mlog.FieldSegmentID(segment.ID),
					mlog.FieldIndexID(idx.IndexID),
					mlog.String("indexType", indexType),
					mlog.Int32("currentScalarIndexVersion", idx.CurrentScalarIndexVersion),
					mlog.Int32("resolvedTargetVersion", resolvedScalarTarget))
				return true
			}
		}
	}

	return false
}
