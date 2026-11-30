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

package datacoord

import (
	"context"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/samber/lo"
	"go.uber.org/zap"

	"github.com/milvus-io/milvus-proto/go-api/v2/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v2/msgpb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/util/vecindexmgr"
	"github.com/milvus-io/milvus/pkg/v2/common"
	"github.com/milvus-io/milvus/pkg/v2/log"
	"github.com/milvus-io/milvus/pkg/v2/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v2/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v2/util/lifetime"
	"github.com/milvus-io/milvus/pkg/v2/util/logutil"
	"github.com/milvus-io/milvus/pkg/v2/util/merr"
	"github.com/milvus-io/milvus/pkg/v2/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v2/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v2/util/typeutil"
)

type compactTime struct {
	startTime     Timestamp
	expireTime    Timestamp
	collectionTTL time.Duration
}

// todo: migrate to compaction_trigger_v2
type trigger interface {
	start()
	stop()
	TriggerCompaction(ctx context.Context, signal *compactionSignal) (signalID UniqueID, err error)
}

type compactionSignal struct {
	id           UniqueID
	isForce      bool
	collectionID UniqueID
	partitionID  UniqueID
	channel      string
	segmentIDs   []UniqueID
	pos          *msgpb.MsgPosition
	resultCh     chan error
	waitResult   bool
	ctx          context.Context
}

func NewCompactionSignal() *compactionSignal {
	return &compactionSignal{
		resultCh:   make(chan error, 1),
		waitResult: true,
	}
}

func (cs *compactionSignal) WithID(id UniqueID) *compactionSignal {
	cs.id = id
	return cs
}

func (cs *compactionSignal) WithIsForce(isForce bool) *compactionSignal {
	cs.isForce = isForce
	return cs
}

func (cs *compactionSignal) WithCollectionID(collectionID UniqueID) *compactionSignal {
	cs.collectionID = collectionID
	return cs
}

func (cs *compactionSignal) WithPartitionID(partitionID UniqueID) *compactionSignal {
	cs.partitionID = partitionID
	return cs
}

func (cs *compactionSignal) WithChannel(channel string) *compactionSignal {
	cs.channel = channel
	return cs
}

func (cs *compactionSignal) WithSegmentIDs(segmentIDs ...UniqueID) *compactionSignal {
	cs.segmentIDs = segmentIDs
	return cs
}

func (cs *compactionSignal) WithWaitResult(waitResult bool) *compactionSignal {
	cs.waitResult = waitResult
	return cs
}

func (cs *compactionSignal) Notify(result error) {
	select {
	case cs.resultCh <- result:
	default:
	}
}

var _ trigger = (*compactionTrigger)(nil)

type compactionTrigger struct {
	handler       Handler
	meta          *meta
	allocator     allocator.Allocator
	signals       chan *compactionSignal
	manualSignals chan *compactionSignal
	inspector     CompactionInspector
	globalTrigger *time.Ticker
	closeCh       lifetime.SafeChan
	closeWaiter   sync.WaitGroup
	workDoneOnce  sync.Once
	workDone      chan struct{}

	ctxOnce sync.Once
	ctx     context.Context
	cancel  context.CancelFunc

	indexEngineVersionManager IndexEngineVersionManager

	// A sloopy hack, so we can test with different segment row count without worrying that
	// they are re-calculated in every compaction.
	testingOnly bool
}

func newCompactionTrigger(
	meta *meta,
	inspector CompactionInspector,
	allocator allocator.Allocator,
	handler Handler,
	indexVersionManager IndexEngineVersionManager,
) *compactionTrigger {
	t := &compactionTrigger{
		meta:                      meta,
		allocator:                 allocator,
		signals:                   make(chan *compactionSignal, 100),
		manualSignals:             make(chan *compactionSignal, 100),
		inspector:                 inspector,
		indexEngineVersionManager: indexVersionManager,
		handler:                   handler,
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
		case sig := <-t.signals:
			if sig != nil {
				sig.Notify(err)
			}
		default:
			return
		}
	}
}

func (t *compactionTrigger) start() {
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

	for {
		select {
		case <-t.closeCh.CloseCh():
			t.globalTrigger.Stop()
			log.Info("global compaction loop exit")
			return
		case <-ctx.Done():
			t.globalTrigger.Stop()
			log.Info("global compaction loop exit")
			return
		case <-t.globalTrigger.C:
			if t.isStopped() {
				t.globalTrigger.Stop()
				log.Info("global compaction loop exit")
				return
			}
			// default signal, all collections withi isGlobal = true
			_, err := t.TriggerCompaction(ctx,
				NewCompactionSignal())
			if err != nil {
				log.Warn("unable to triggerCompaction", zap.Error(err))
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
		var signal *compactionSignal
		select {
		case <-t.closeCh.CloseCh():
			log.Info("compaction trigger quit")
			return
		case <-ctx.Done():
			log.Info("compaction trigger quit")
			return
		case signal = <-t.signals:
		case signal = <-t.manualSignals:
		}
		if t.isStopped() {
			if signal != nil {
				signal.Notify(stoppedErr)
			}
			log.Info("compaction trigger quit")
			return
		}
		err := t.handleSignal(signal)
		if err != nil {
			if t.isStopped() {
				err = stoppedErr
			}
			log.Warn("unable to handleSignal", zap.Int64("signalID", signal.id), zap.Error(err))
		}
		signal.Notify(err)
	}
}

func (t *compactionTrigger) stop() {
	_ = t.lifecycleCtx()
	t.cancel()
	if t.closeCh != nil {
		t.closeCh.Close()
	}
	t.closeWaiter.Wait()
	t.closeWorkDone()
}

func (t *compactionTrigger) getCollection(ctx context.Context, collectionID UniqueID) (*collectionInfo, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	coll, err := t.handler.GetCollection(ctx, collectionID)
	if err != nil {
		return nil, merr.Wrapf(err, "collection ID %d not found", collectionID)
	}
	return coll, nil
}

func isCollectionAutoCompactionEnabled(coll *collectionInfo) bool {
	enabled, err := getCollectionAutoCompactionEnabled(coll.Properties)
	if err != nil {
		log.Warn("collection properties auto compaction not valid, returning false", zap.Error(err))
		return false
	}
	return enabled
}

func getCompactTime(ts Timestamp, coll *collectionInfo) (*compactTime, error) {
	collectionTTL, err := common.GetCollectionTTLFromMap(coll.Properties, paramtable.Get().CommonCfg.EntityExpirationTTL.GetAsDuration(time.Second))
	if err != nil {
		return nil, err
	}

	pts, _ := tsoutil.ParseTS(ts)

	if collectionTTL > 0 {
		ttexpired := pts.Add(-collectionTTL)
		ttexpiredLogic := tsoutil.ComposeTS(ttexpired.UnixNano()/int64(time.Millisecond), 0)
		return &compactTime{ts, ttexpiredLogic, collectionTTL}, nil
	}

	// no expiration time
	return &compactTime{ts, 0, 0}, nil
}

// TrigerCompaction is the public interface to send compaction signal to work queue.
// when waitResult = true, it waits until the result is returned from worker(via `signal.resultCh`)
// or the context is timeouted/canceled
// otherwise, it just try best to submit the signal to the channel, if the channel is full it just returns err
//
// by default, `signals` channel will be used to send compaction signal
// however, when the `isForce` flag is true, the `manualSignals` channel will be used to skip the queueing
// since manual signals shall have higher priority.
func (t *compactionTrigger) TriggerCompaction(ctx context.Context, signal *compactionSignal) (signalID UniqueID, err error) {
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

	signalCh := t.signals
	// use force signal channel to skip non-force signal queue
	if signal.isForce {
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
			log.Info("no space to send compaction signal",
				zap.Int64("collectionID", signal.collectionID),
				zap.Int64s("segmentID", signal.segmentIDs),
				zap.String("channel", signal.channel))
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

func (t *compactionTrigger) awaitSignalResult(ctx context.Context, id UniqueID, signal *compactionSignal, stoppedErr error) (UniqueID, error) {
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
func (t *compactionTrigger) handleSignal(signal *compactionSignal) error {
	ctx := t.lifecycleCtx()
	if signal.waitResult && signal.ctx != nil {
		var cancel context.CancelFunc
		ctx, cancel = contextutil.MergeContext(signal.ctx, ctx)
		defer cancel()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	log := log.Ctx(ctx).With(zap.Int64("compactionID", signal.id),
		zap.Int64("signal.collectionID", signal.collectionID),
		zap.Int64("signal.partitionID", signal.partitionID),
		zap.Int64s("signal.segmentIDs", signal.segmentIDs))

	if !signal.isForce && t.inspector.isFull() {
		log.Warn("skip to generate compaction plan due to handler full")
		return merr.WrapErrServiceQuotaExceeded("compaction handler full")
	}

	log.Info("handleSignal receive")
	groups, err := t.getCandidates(signal)
	if err != nil {
		log.Warn("handle signal failed, get candidates return error", zap.Error(err))
		return err
	}

	if len(groups) == 0 {
		log.Info("the length of candidate group is 0, skip to handle signal")
		return nil
	}

	enqueued := false
	finishOnCtxErr := func(err error) error {
		if enqueued {
			log.Warn("compaction tasks already enqueued before cancellation; preserving signal ID", zap.Error(err))
			return nil
		}
		return err
	}
	for _, group := range groups {
		if err := ctx.Err(); err != nil {
			return finishOnCtxErr(err)
		}

		log := log.With(
			zap.Int64("group.partitionID", group.partitionID),
			zap.String("group.channel", group.channelName),
		)

		if !signal.isForce && t.inspector.isFull() {
			log.Warn("skip to generate compaction plan due to handler full")
			return merr.WrapErrServiceQuotaExceeded("compaction handler full")
		}

		if Params.DataCoordCfg.IndexBasedCompaction.GetAsBool() {
			group.segments = FilterInIndexedSegments(ctx, t.handler, t.meta, signal.isForce, group.segments...)
			if err := ctx.Err(); err != nil {
				return finishOnCtxErr(err)
			}
		}

		coll, err := t.getCollection(ctx, group.collectionID)
		if err != nil {
			if ctx.Err() != nil {
				return finishOnCtxErr(ctx.Err())
			}
			log.Warn("get collection info failed, skip handling compaction", zap.Error(err))
			if signal.collectionID != 0 {
				return err
			}
			continue
		}

		if !signal.isForce && !isCollectionAutoCompactionEnabled(coll) {
			log.RatedInfo(20, "collection auto compaction disabled")
			if signal.collectionID != 0 {
				return nil
			}
			continue
		}

		ct, err := getCompactTime(tsoutil.ComposeTSByTime(time.Now(), 0), coll)
		if err != nil {
			log.Warn("get compact time failed, skip to handle compaction", zap.Error(err))
			if signal.collectionID != 0 {
				return err
			}
			continue
		}

		expectedSize := getExpectedSegmentSize(t.meta, coll.ID, coll.Schema)
		plans := t.generatePlans(group.segments, signal, ct, expectedSize)
		for _, bucket := range plans {
			if err := ctx.Err(); err != nil {
				return finishOnCtxErr(err)
			}
			if !signal.isForce && t.inspector.isFull() {
				log.Warn("skip to generate compaction plan due to handler full")
				return merr.WrapErrServiceQuotaExceeded("compaction handler full")
			}
			inputSegmentIDs := lo.Map(bucket.segments, func(s *SegmentInfo, _ int) int64 { return s.GetID() })

			n := 11 * paramtable.Get().DataCoordCfg.CompactionPreAllocateIDExpansionFactor.GetAsInt64()
			startID, endID, err := allocator.AllocNWithContext(ctx, t.allocator, n)
			if err != nil {
				log.Warn("fail to allocate id", zap.Error(err))
				if ctx.Err() != nil {
					return finishOnCtxErr(err)
				}
				return err
			}
			if err := ctx.Err(); err != nil {
				return finishOnCtxErr(err)
			}
			start := time.Now()
			pts, _ := tsoutil.ParseTS(ct.startTime)
			task := &datapb.CompactionTask{
				PlanID:         startID,
				TriggerID:      signal.id,
				State:          datapb.CompactionTaskState_pipelining,
				StartTime:      pts.Unix(),
				Type:           datapb.CompactionType_MixCompaction,
				CollectionTtl:  ct.collectionTTL.Nanoseconds(),
				CollectionID:   group.collectionID,
				PartitionID:    group.partitionID,
				Channel:        group.channelName,
				InputSegments:  inputSegmentIDs,
				ResultSegments: []int64{},
				TotalRows:      bucket.totalRows,
				Schema:         coll.Schema,
				MaxSize:        bucket.maxSize,
				PreAllocatedSegmentIDs: &datapb.IDRange{
					Begin: startID + 1,
					End:   endID,
				},
			}
			err = enqueueCompaction(ctx, t.inspector, task)
			if err != nil {
				log.Warn("failed to execute compaction task",
					zap.Int64("planID", task.GetPlanID()),
					zap.Int64s("inputSegments", inputSegmentIDs),
					zap.Error(err))
				if ctxErr := ctx.Err(); ctxErr != nil {
					return finishOnCtxErr(ctxErr)
				}
				continue
			}

			enqueued = true

			log.Info("time cost of generating compaction",
				zap.Int64("planID", task.GetPlanID()),
				zap.Int64("time cost", time.Since(start).Milliseconds()),
				zap.Int64("target size", task.GetMaxSize()),
				zap.Int64s("inputSegments", inputSegmentIDs))
		}
	}
	return nil
}

// compactionBucket groups the segments selected for a single compaction
// task, together with the row count and the target output size to use
// when building the task.
type compactionBucket struct {
	segments  []*SegmentInfo
	totalRows int64
	maxSize   int64
}

func (t *compactionTrigger) generatePlans(segments []*SegmentInfo, signal *compactionSignal, compactTime *compactTime, expectedSize int64) []*compactionBucket {
	if Params.DataCoordCfg.TwoTierCompaction.GetAsBool() {
		return t.generatePlansTwoTier(segments, signal, compactTime, expectedSize)
	}
	return t.generatePlansLegacy(segments, signal, compactTime, expectedSize)
}

func (t *compactionTrigger) generatePlansTwoTier(segments []*SegmentInfo, signal *compactionSignal, compactTime *compactTime, expectedSize int64) []*compactionBucket {
	if len(segments) == 0 {
		log.Warn("the number of candidate segments is 0, skip to generate compaction plan")
		return nil
	}

	maxFragments := Params.DataCoordCfg.MaxFragmentsPerGroup.GetAsInt64()
	middleSize := compactionMiddleSize(expectedSize)

	// Step 1: Classify segments.
	// Force compaction (manual trigger) bypasses the single-compaction
	// classification so all segments are packed together.
	var prioritized []*SegmentInfo
	var compactable []*SegmentInfo

	for _, segment := range segments {
		segment := segment.ShadowClone()
		if signal.isForce {
			compactable = append(compactable, segment)
		} else if t.ShouldDoSingleCompaction(segment, compactTime) {
			prioritized = append(prioritized, segment)
		} else if !isFullSegment(expectedSize, segment.GetResidualSegmentSize()) {
			compactable = append(compactable, segment)
		}
	}

	var buckets []*compactionBucket

	// Prioritized segments -> single-segment compaction tasks
	for _, s := range prioritized {
		buckets = append(buckets, &compactionBucket{
			segments:  []*SegmentInfo{s},
			totalRows: s.GetNumOfRows(),
			maxSize:   expectedSize,
		})
	}

	// Step 2: Full-tier composition.
	// Force compaction bypasses the fill-rate gate and minimum-segment
	// count so every candidate is packed.
	packer := newSegmentPacker("full-tier", compactable, compactTime)
	fullMaxLeftSize := expectedSize - compactionFullThreshold(expectedSize)
	minSegs := int64(2)
	if signal.isForce {
		fullMaxLeftSize = math.MaxInt64
		minSegs = 1
	}
	for {
		pack, _ := packer.packSliding(expectedSize, fullMaxLeftSize, minSegs, math.MaxInt64)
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
	if signal.isForce {
		for _, s := range packer.candidates {
			buckets = append(buckets, &compactionBucket{
				segments:  []*SegmentInfo{s},
				totalRows: s.GetNumOfRows(),
				maxSize:   expectedSize,
			})
		}
		packer.candidates = nil
	}

	// Step 3: Fragment-tier composition
	var fragmentCount int64
	for _, s := range packer.candidates {
		if isFragmentSegment(expectedSize, s.GetResidualSegmentSize()) {
			fragmentCount++
		}
	}

	if fragmentCount > maxFragments {
		var fragments []*SegmentInfo
		for _, s := range packer.candidates {
			if isFragmentSegment(expectedSize, s.GetResidualSegmentSize()) {
				fragments = append(fragments, s)
			}
		}

		fragPacker := newSegmentPacker("fragment-tier", fragments, compactTime)
		for {
			pack, _ := fragPacker.pack(middleSize, math.MaxInt64, 2, math.MaxInt64)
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
		log.Info("generated compaction plans",
			zap.Int64("collectionID", signal.collectionID),
			zap.Int("prioritized", len(prioritized)),
			zap.Int("compactable", len(compactable)),
			zap.Int("buckets", len(buckets)),
			zap.Int64("fragmentCount", fragmentCount),
			zap.Int64("maxFragments", maxFragments))
	}

	return buckets
}

func (t *compactionTrigger) generatePlansLegacy(segments []*SegmentInfo, signal *compactionSignal, compactTime *compactTime, expectedSize int64) []*compactionBucket {
	if len(segments) == 0 {
		log.Warn("the number of candidate segments is 0, skip to generate compaction plan")
		return nil
	}

	var prioritizedCandidates []*SegmentInfo
	var smallCandidates []*SegmentInfo
	var nonPlannedSegments []*SegmentInfo

	for _, segment := range segments {
		segment := segment.ShadowClone()
		if signal.isForce || t.ShouldDoSingleCompaction(segment, compactTime) {
			prioritizedCandidates = append(prioritizedCandidates, segment)
		} else if t.isSmallSegment(segment, expectedSize) {
			smallCandidates = append(smallCandidates, segment)
		} else {
			nonPlannedSegments = append(nonPlannedSegments, segment)
		}
	}

	buckets := [][]*SegmentInfo{}
	toUpdate := newSegmentPacker("update", prioritizedCandidates, compactTime)
	toMerge := newSegmentPacker("merge", smallCandidates, compactTime)

	maxSegs := int64(4096)
	minSegs := Params.DataCoordCfg.MinSegmentToMerge.GetAsInt64()
	compactableProportion := Params.DataCoordCfg.SegmentCompactableProportion.GetAsFloat()
	satisfiedSize := int64(float64(expectedSize) * compactableProportion)
	maxLeftSize := expectedSize - satisfiedSize
	reasons := make([]string, 0)

	for {
		pack, left := toMerge.pack(expectedSize, maxLeftSize, minSegs, maxSegs)
		if len(pack) == 0 {
			break
		}
		reasons = append(reasons, fmt.Sprintf("merging %d small segments with left size %d", len(pack), left))
		buckets = append(buckets, pack)
	}

	for {
		pack, _ := toUpdate.packWith(expectedSize, math.MaxInt64, 0, maxSegs, toMerge)
		if len(pack) == 0 {
			break
		}
		reasons = append(reasons, fmt.Sprintf("packing %d prioritized segments", len(pack)))
		buckets = append(buckets, pack)
	}
	for _, s := range toUpdate.candidates {
		buckets = append(buckets, []*SegmentInfo{s})
		reasons = append(reasons, fmt.Sprintf("force packing prioritized segment %d", s.GetID()))
	}

	for {
		pack, _ := toMerge.pack(expectedSize, math.MaxInt64, minSegs, maxSegs)
		if len(pack) == 0 {
			break
		}
		reasons = append(reasons, fmt.Sprintf("packing all %d small segments", len(pack)))
		buckets = append(buckets, pack)
	}
	smallRemaining := t.squeezeSmallSegmentsToBuckets(toMerge.candidates, buckets, expectedSize)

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
		log.Info("generated nontrivial compaction tasks",
			zap.Int64("collectionID", signal.collectionID),
			zap.Int("prioritizedCandidates", len(prioritizedCandidates)),
			zap.Int("smallCandidates", len(smallCandidates)),
			zap.Int("nonPlannedSegments", len(nonPlannedSegments)),
			zap.Strings("reasons", reasons))
	}
	if len(smallRemaining) > 0 {
		log.RatedInfo(300, "remain small segments",
			zap.Int64("collectionID", signal.collectionID),
			zap.Int64("partitionID", signal.partitionID),
			zap.String("channel", signal.channel),
			zap.Int("smallRemainingCount", len(smallRemaining)))
	}
	return result
}

func (t *compactionTrigger) isSmallSegment(segment *SegmentInfo, expectedSize int64) bool {
	return segment.getSegmentSize() < int64(float64(expectedSize)*Params.DataCoordCfg.SegmentSmallProportion.GetAsFloat())
}

func isExpandableSmallSegment(segment *SegmentInfo, expectedSize int64) bool {
	return segment.getSegmentSize() < int64(float64(expectedSize)*(Params.DataCoordCfg.SegmentExpansionRate.GetAsFloat()-1))
}

func (t *compactionTrigger) squeezeSmallSegmentsToBuckets(small []*SegmentInfo, buckets [][]*SegmentInfo, expectedSize int64) (remaining []*SegmentInfo) {
	for i := len(small) - 1; i >= 0; i-- {
		s := small[i]
		if !isExpandableSmallSegment(s, expectedSize) {
			continue
		}
		for bidx, b := range buckets {
			totalSize := lo.SumBy(b, func(s *SegmentInfo) int64 { return s.getSegmentSize() })
			if totalSize+s.getSegmentSize() > int64(Params.DataCoordCfg.SegmentExpansionRate.GetAsFloat()*float64(expectedSize)) {
				continue
			}
			buckets[bidx] = append(buckets[bidx], s)
			small = append(small[:i], small[i+1:]...)
			break
		}
	}
	return small
}

// getCandidates converts signal criterion into corresponding compaction candidate groups
// since non-major compaction happens under channel+partition level
// the selected segments are grouped into these categories.
func (t *compactionTrigger) getCandidates(signal *compactionSignal) ([]chanPartSegments, error) {
	// default filter, select segments which could be compacted
	filters := []SegmentFilter{
		SegmentFilterFunc(isNormalManualCompactionCandidate),
	}

	// add segment filter if criterion provided
	if signal.collectionID > 0 {
		filters = append(filters, WithCollection(signal.collectionID))
	}
	if signal.channel != "" {
		filters = append(filters, WithChannel(signal.channel))
	}
	if signal.partitionID > 0 {
		filters = append(filters, SegmentFilterFunc(func(si *SegmentInfo) bool {
			return si.GetPartitionID() == signal.partitionID
		}))
	}
	// segment id provided
	// select these segments only
	if len(signal.segmentIDs) > 0 {
		idSet := typeutil.NewSet(signal.segmentIDs...)
		filters = append(filters, SegmentFilterFunc(func(si *SegmentInfo) bool {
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
	groups := lo.GroupBy(segments, func(segment *SegmentInfo) category {
		return category{
			collectionID: segment.CollectionID,
			partitionID:  segment.PartitionID,
			channelName:  segment.InsertChannel,
		}
	})

	return lo.MapToSlice(groups, func(c category, segments []*SegmentInfo) chanPartSegments {
		return chanPartSegments{
			collectionID: c.collectionID,
			partitionID:  c.partitionID,
			channelName:  c.channelName,
			segments:     segments,
		}
	}), nil
}

func hasTooManyDeletions(segment *SegmentInfo) bool {
	deltaLogCount := 0
	totalDeletedRows := 0
	totalDeleteLogSize := int64(0)
	for _, deltaLogs := range segment.GetDeltalogs() {
		for _, l := range deltaLogs.GetBinlogs() {
			totalDeletedRows += int(l.GetEntriesNum())
			totalDeleteLogSize += l.GetMemorySize()
		}
		deltaLogCount += len(deltaLogs.GetBinlogs())
	}

	// Too many deltalog files, accumulates IO count.
	if deltaLogCount > Params.DataCoordCfg.SingleCompactionDeltalogMaxNum.GetAsInt() {
		log.Ctx(context.TODO()).Info("delta logs file count exceeds threshold",
			zap.Int64("segmentID", segment.ID),
			zap.Int("delta log count", deltaLogCount),
			zap.Int("file number threshold", Params.DataCoordCfg.SingleCompactionDeltalogMaxNum.GetAsInt()),
		)
		return true
	}

	// The proportion of deleted rows is too large, int64 PK tends to accumulates deleted row counts.
	if float64(totalDeletedRows)/float64(segment.GetNumOfRows()) >= Params.DataCoordCfg.SingleCompactionRatioThreshold.GetAsFloat() {
		log.Ctx(context.TODO()).Info("deleted entities rows proportion exceeds threshold",
			zap.Int64("segmentID", segment.ID),
			zap.Int64("number of rows", segment.GetNumOfRows()),
			zap.Int("deleted rows", totalDeletedRows),
			zap.Float64("proportion threshold", Params.DataCoordCfg.SingleCompactionRatioThreshold.GetAsFloat()),
		)
		return true
	}

	// Delete size is too large, varchar PK tends to accumulates deltalog size.
	if totalDeleteLogSize > Params.DataCoordCfg.SingleCompactionDeltaLogMaxSize.GetAsInt64() {
		log.Ctx(context.TODO()).Info("total delete entries size exceeds threshold",
			zap.Int64("segmentID", segment.ID),
			zap.Int64("numRows", segment.GetNumOfRows()),
			zap.Int64("delete entries size", totalDeleteLogSize),
			zap.Int64("size threshold", Params.DataCoordCfg.SingleCompactionDeltaLogMaxSize.GetAsInt64()),
		)
		return true
	}

	return false
}

func (t *compactionTrigger) ShouldCompactExpiry(fromTs uint64, compactTime *compactTime, segment *SegmentInfo) bool {
	if Params.DataCoordCfg.CompactionExpiryTolerance.GetAsInt() >= 0 {
		tolerantDuration := Params.DataCoordCfg.CompactionExpiryTolerance.GetAsDuration(time.Hour)
		expireTime, _ := tsoutil.ParseTS(compactTime.expireTime)
		earliestTolerance := expireTime.Add(-tolerantDuration)
		earliestFromTime, _ := tsoutil.ParseTS(fromTs)
		if earliestFromTime.Before(earliestTolerance) {
			log.Info("Trigger strict expiry compaction for segment",
				zap.Int64("segmentID", segment.GetID()),
				zap.Int64("collectionID", segment.GetCollectionID()),
				zap.Int64("partition", segment.GetPartitionID()),
				zap.String("channel", segment.GetInsertChannel()),
				zap.Time("compaction expire time", expireTime),
				zap.Time("earliest tolerance", earliestTolerance),
				zap.Time("segment earliest from time", earliestFromTime),
			)
			return true
		}
	}
	return false
}

func (t *compactionTrigger) ShouldDoSingleCompaction(segment *SegmentInfo, compactTime *compactTime) bool {
	// no longer restricted binlog numbers because this is now related to field numbers
	log := log.Ctx(context.TODO())

	// if expire time is enabled, put segment into compaction candidate
	totalExpiredSize := int64(0)
	totalExpiredRows := 0
	var earliestFromTs uint64 = math.MaxUint64
	for _, binlogs := range segment.GetBinlogs() {
		for _, l := range binlogs.GetBinlogs() {
			// TODO, we should probably estimate expired log entries by total rows in binlog and the ralationship of timeTo, timeFrom and expire time
			if l.TimestampTo < compactTime.expireTime {
				log.RatedDebug(10, "mark binlog as expired",
					zap.Int64("segmentID", segment.ID),
					zap.Int64("binlogID", l.GetLogID()),
					zap.Uint64("binlogTimestampTo", l.TimestampTo),
					zap.Uint64("compactExpireTime", compactTime.expireTime))
				totalExpiredRows += int(l.GetEntriesNum())
				totalExpiredSize += l.GetMemorySize()
			}
			earliestFromTs = min(earliestFromTs, l.TimestampFrom)
		}
	}
	if t.ShouldCompactExpiry(earliestFromTs, compactTime, segment) {
		return true
	}

	if float64(totalExpiredRows)/float64(segment.GetNumOfRows()) >= Params.DataCoordCfg.SingleCompactionRatioThreshold.GetAsFloat() ||
		totalExpiredSize > Params.DataCoordCfg.SingleCompactionExpiredLogMaxSize.GetAsInt64() {
		log.Info("total expired entities is too much, trigger compaction", zap.Int64("segmentID", segment.ID),
			zap.Int("expiredRows", totalExpiredRows), zap.Int64("expiredLogSize", totalExpiredSize),
			zap.Bool("createdByCompaction", segment.CreatedByCompaction), zap.Int64s("compactionFrom", segment.CompactionFrom))
		return true
	}

	// check if deltalog count, size, and deleted rowcount ratio exceeds threshold
	if hasTooManyDeletions(segment) {
		return true
	}

	if t.ShouldRebuildSegmentIndex(segment) {
		return true
	}

	return false
}

func (t *compactionTrigger) ShouldRebuildSegmentIndex(segment *SegmentInfo) bool {
	if Params.DataCoordCfg.AutoUpgradeSegmentIndex.GetAsBool() {
		// index version of segment lower than current version and IndexFileKeys should have value, trigger compaction
		indexIDToSegIdxes := t.meta.indexMeta.GetSegmentIndexes(segment.CollectionID, segment.ID)
		for _, index := range indexIDToSegIdxes {
			if len(index.IndexFileKeys) == 0 {
				continue
			}

			indexParams := t.meta.indexMeta.GetIndexParams(segment.CollectionID, index.IndexID)
			indexType := GetIndexType(indexParams)
			isVectorIndex := vecindexmgr.GetVecIndexMgrInstance().IsVecIndex(indexType)

			var currentEngineVersion int32
			var segmentIndexVersion int32
			if isVectorIndex {
				currentEngineVersion = t.indexEngineVersionManager.GetCurrentIndexEngineVersion()
				segmentIndexVersion = index.CurrentIndexVersion
			} else {
				currentEngineVersion = t.indexEngineVersionManager.GetCurrentScalarIndexEngineVersion()
				segmentIndexVersion = index.CurrentScalarIndexVersion
			}

			if segmentIndexVersion < currentEngineVersion {
				log.Info("index version is too old, trigger compaction",
					zap.Int64("segmentID", segment.ID),
					zap.Int64("indexID", index.IndexID),
					zap.String("indexType", indexType),
					zap.Bool("isVectorIndex", isVectorIndex),
					zap.Strings("indexFileKeys", index.IndexFileKeys),
					zap.Int32("segmentIndexVersion", segmentIndexVersion),
					zap.Int32("currentEngineVersion", currentEngineVersion))
				return true
			}
		}
	}

	// enable force rebuild index with target index version (only for vector index)
	if Params.DataCoordCfg.ForceRebuildSegmentIndex.GetAsBool() && Params.DataCoordCfg.TargetVecIndexVersion.GetAsInt64() != -1 {
		resolvedVecTarget := t.indexEngineVersionManager.ResolveVecIndexVersion()
		indexIDToSegIdxes := t.meta.indexMeta.GetSegmentIndexes(segment.CollectionID, segment.ID)
		for _, index := range indexIDToSegIdxes {
			if len(index.IndexFileKeys) == 0 {
				continue
			}

			indexParams := t.meta.indexMeta.GetIndexParams(segment.CollectionID, index.IndexID)
			indexType := GetIndexType(indexParams)
			isVectorIndex := vecindexmgr.GetVecIndexMgrInstance().IsVecIndex(indexType)

			// ForceRebuildSegmentIndex with TargetVecIndexVersion only applies to vector indexes
			if !isVectorIndex {
				continue
			}

			if index.CurrentIndexVersion != resolvedVecTarget {
				log.Info("index version is not equal to target vec index version, trigger compaction",
					zap.Int64("segmentID", segment.ID),
					zap.Int64("indexID", index.IndexID),
					zap.String("indexType", indexType),
					zap.Strings("indexFileKeys", index.IndexFileKeys),
					zap.Int32("currentIndexVersion", index.CurrentIndexVersion),
					zap.Int32("resolvedTargetVersion", resolvedVecTarget))
				return true
			}
		}
	}

	// enable force rebuild scalar index with target scalar index version
	if Params.DataCoordCfg.ForceRebuildScalarSegmentIndex.GetAsBool() && Params.DataCoordCfg.TargetScalarIndexVersion.GetAsInt64() != -1 {
		resolvedScalarTarget := t.indexEngineVersionManager.ResolveScalarIndexVersion()
		indexIDToSegIdxes := t.meta.indexMeta.GetSegmentIndexes(segment.CollectionID, segment.ID)
		for _, index := range indexIDToSegIdxes {
			if len(index.IndexFileKeys) == 0 {
				continue
			}

			indexParams := t.meta.indexMeta.GetIndexParams(segment.CollectionID, index.IndexID)
			indexType := GetIndexType(indexParams)
			isVectorIndex := vecindexmgr.GetVecIndexMgrInstance().IsVecIndex(indexType)

			if isVectorIndex {
				continue
			}

			if index.CurrentScalarIndexVersion != resolvedScalarTarget {
				log.Info("scalar index version != target, trigger compaction",
					zap.Int64("segmentID", segment.ID),
					zap.Int64("indexID", index.IndexID),
					zap.String("indexType", indexType),
					zap.Int32("currentScalarIndexVersion", index.CurrentScalarIndexVersion),
					zap.Int32("resolvedTargetVersion", resolvedScalarTarget))
				return true
			}
		}
	}

	return false
}

func isFlushed(segment *SegmentInfo) bool {
	return segment.GetState() == commonpb.SegmentState_Flushed
}

func isFlush(segment *SegmentInfo) bool {
	return segment.GetState() == commonpb.SegmentState_Flushed || segment.GetState() == commonpb.SegmentState_Flushing
}

func canTriggerSortCompaction(segment *SegmentInfo) bool {
	return segment.GetState() == commonpb.SegmentState_Flushed &&
		segment.GetLevel() != datapb.SegmentLevel_L0 &&
		!segment.GetIsSorted() &&
		!segment.GetIsImporting() &&
		!segment.isCompacting
}
