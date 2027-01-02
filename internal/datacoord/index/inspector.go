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

package index

import (
	"context"
	"maps"
	"runtime"
	"slices"
	"sync"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/vecindexmgr"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Bound unverified buildIndexCh hints independently of worker capacity. Four
// channel buffers absorb bursts even when the forwarder outruns the inspector.
const maxIndexSegmentHints = 4096

// segmentQueue is a deduplicating FIFO. Store the successor in the membership
// map so a large backlog needs neither per-segment objects nor a second list.
// The tail's successor is unused. Segment ID zero is valid.
type segmentQueue struct {
	next       map[UniqueID]UniqueID
	head, tail UniqueID

	// On the first missed hint, remember how many IDs were ahead of it.
	// Later arrivals must neither postpone the scan nor trigger another
	// scan every time a single build slot opens.
	overflow       bool
	beforeOverflow int
}

func (q *segmentQueue) pushHint(id UniqueID) bool {
	if len(q.next) < maxIndexSegmentHints {
		q.push(id)
		return true
	}
	if _, queued := q.next[id]; queued {
		return true
	}
	if !q.overflow {
		q.overflow = true
		q.beforeOverflow = len(q.next)
	}
	return false
}

func (q *segmentQueue) push(id UniqueID) {
	if _, exists := q.next[id]; exists {
		return
	}
	if q.next == nil {
		q.next = make(map[UniqueID]UniqueID)
		q.head = id
	} else {
		q.next[q.tail] = id
	}
	q.tail = id
	q.next[id] = 0
}

func (q *segmentQueue) pop() UniqueID {
	id := q.head
	q.head = q.next[id]
	delete(q.next, id)
	if q.beforeOverflow > 0 {
		q.beforeOverflow--
	}
	if len(q.next) == 0 {
		q.next = nil // release the backing map after draining a large backlog
	}
	return id
}

type IndexInspector struct {
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	notifyIndexChan     chan int64
	notifiedIndexSegsCh chan struct{}
	pendingIndexMu      sync.Mutex
	// Notifications and retries promoted by the ticker join the same FIFO.
	// A full queue leaves the unvisited suffix in place for the next refill.
	ready            segmentQueue
	pendingIndexSegs typeutil.UniqueSet

	meta                      *meta.Meta
	indexMeta                 *IndexMeta
	scheduler                 task.GlobalScheduler
	allocator                 allocator.Allocator
	Handler                   meta.Handler
	storageCli                storage.ChunkManager
	indexEngineVersionManager IndexEngineVersionManager

	// pkIndexCompensateCh and dropFailedPKIndex run the compensation of a
	// failed primary key index, see SetPKIndexCompensation.
	pkIndexCompensateCh <-chan int64
	dropFailedPKIndex   func(ctx context.Context, index *model.Index) error
}

func NewIndexInspector(
	ctx context.Context,
	notifyIndexChan chan int64,
	mt *meta.Meta,
	indexMeta *IndexMeta,
	scheduler task.GlobalScheduler,
	allocator allocator.Allocator,
	handler meta.Handler,
	storageCli storage.ChunkManager,
	indexEngineVersionManager IndexEngineVersionManager,
) *IndexInspector {
	ctx, cancel := context.WithCancel(ctx)
	return &IndexInspector{
		ctx:                       ctx,
		cancel:                    cancel,
		meta:                      mt,
		indexMeta:                 indexMeta,
		notifyIndexChan:           notifyIndexChan,
		notifiedIndexSegsCh:       make(chan struct{}, 1),
		pendingIndexSegs:          typeutil.NewUniqueSet(),
		scheduler:                 scheduler,
		allocator:                 allocator,
		Handler:                   handler,
		storageCli:                storageCli,
		indexEngineVersionManager: indexEngineVersionManager,
	}
}

// A hint may refer to a deleted segment or a collection with no indexes.
// Never retain an unbounded history while admission is paused.
func (i *IndexInspector) notifyIndexSegments(segIDs ...UniqueID) {
	if len(segIDs) == 0 {
		return
	}

	i.pendingIndexMu.Lock()
	defer i.pendingIndexMu.Unlock()
	for _, id := range segIDs {
		if !i.ready.pushHint(id) {
			break // the same reconciliation covers the rest of this batch
		}
		i.pendingIndexSegs.Remove(id)
	}
	i.wakeInspector()
}

// Scans and retries already identified missing builds. Keep their full FIFO
// suffix even when it exceeds the hint budget, or each refill could rediscover
// the same prefix. Release the lock between batches for the forwarder.
func (i *IndexInspector) enqueueIndexSegments(segIDs ...UniqueID) {
	for batch := range slices.Chunk(segIDs, 1024) {
		i.pendingIndexMu.Lock()
		for _, id := range batch {
			i.pendingIndexSegs.Remove(id)
			i.ready.push(id)
		}
		i.pendingIndexMu.Unlock()
		i.wakeInspector()
	}
}

// A startup or periodic reconciliation also covers earlier missed hints.
// Claim the overflow before taking the metadata snapshot so a concurrent
// overflow schedules a follow-up scan, even if the snapshot misses it.
func (i *IndexInspector) takeReconcile(periodic bool) bool {
	i.pendingIndexMu.Lock()
	defer i.pendingIndexMu.Unlock()
	if !periodic && (!i.ready.overflow || i.ready.beforeOverflow > 0) {
		return false
	}
	i.ready.overflow = false
	i.ready.beforeOverflow = 0
	return true
}

func (i *IndexInspector) wakeInspector() {
	select {
	case i.notifiedIndexSegsCh <- struct{}{}:
	default:
	}
}

// Release the lock between startup batches so the forwarder can drain hints.
func (i *IndexInspector) requeuePendingIndexSegments(segIDs ...UniqueID) {
	for batch := range slices.Chunk(segIDs, 1024) {
		i.pendingIndexMu.Lock()
		for _, id := range batch {
			if _, ready := i.ready.next[id]; !ready {
				i.pendingIndexSegs.Insert(id)
			}
		}
		i.pendingIndexMu.Unlock()
	}
}

// A notification supersedes a pending retry. Move retries only once per
// inspection tick, never once per free slot or incoming notification.
func (i *IndexInspector) promotePending() {
	i.pendingIndexMu.Lock()
	pending := i.pendingIndexSegs
	i.pendingIndexSegs = typeutil.NewUniqueSet()
	i.pendingIndexMu.Unlock()

	// The startup set can contain millions of IDs. Let the channel forwarder
	// take the lock between batches. Concurrent notifications deduplicate
	// against the FIFO, whose only consumer is the inspection loop.
	const batchSize = 1024
	batch := make([]UniqueID, 0, min(batchSize, len(pending)))
	for id := range pending {
		batch = append(batch, id)
		if len(batch) == batchSize {
			i.enqueueIndexSegments(batch...)
			batch = batch[:0]
		}
	}
	i.enqueueIndexSegments(batch...)
}

func (i *IndexInspector) canSubmitIndexTask() bool {
	limit := Params.DataCoordCfg.IndexTaskPendingLimit.GetAsInt()
	return limit <= 0 || i.scheduler.GetPendingTaskCount(taskcommon.Index) < limit
}

// SetPKIndexCompensation makes the inspector drop every primary key index
// whose CreateIndex failed: on each tick, and when ch receives a collection
// ID. dropFailed broadcasts the DropIndex of one index. Call it before Start.
func (i *IndexInspector) SetPKIndexCompensation(ch <-chan int64, dropFailed func(ctx context.Context, index *model.Index) error) {
	i.pkIndexCompensateCh = ch
	i.dropFailedPKIndex = dropFailed
}

func (i *IndexInspector) Start() {
	// Become the buildIndexCh consumer before any producer starts.
	meta.SetBuildIndexConsumer(i.ctx.Done())
	i.wg.Add(1)
	go i.forwardBuildIndexCh(i.ctx)
	i.wg.Add(1)
	go i.createIndexForSegmentLoop(i.ctx)
	if i.dropFailedPKIndex != nil {
		i.wg.Add(1)
		go i.pkIndexCompensationLoop(i.ctx)
	}
}

// pkIndexCompensationLoop drops the failed primary key indexes on every tick
// and on every notification, until ctx is done.
func (i *IndexInspector) pkIndexCompensationLoop(ctx context.Context) {
	defer i.wg.Done()
	ticker := time.NewTicker(Params.DataCoordCfg.TaskCheckInterval.GetAsDuration(time.Second))
	defer ticker.Stop()
	// skipped holds the indexes that a secondary cluster does not drop, so
	// that each one is logged once.
	skipped := typeutil.NewUniqueSet()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-i.pkIndexCompensateCh:
		}
		i.dropFailedPKIndexes(ctx, skipped)
	}
}

func (i *IndexInspector) dropFailedPKIndexes(ctx context.Context, skipped typeutil.UniqueSet) {
	for _, idx := range i.indexMeta.ListAllIndexes() {
		if ctx.Err() != nil {
			return
		}
		if !IsPKIndex(idx) || idx.State != commonpb.IndexState_Failed {
			continue
		}
		if err := i.dropFailedPKIndex(ctx, idx); err != nil {
			if errors.Is(err, ErrNotPrimaryCluster) {
				if !skipped.Contain(idx.IndexID) {
					skipped.Insert(idx.IndexID)
					mlog.Info(ctx, "secondary cluster waits for the primary to drop the failed primary key index",
						mlog.FieldCollectionID(idx.CollectionID), mlog.FieldIndexID(idx.IndexID))
				}
				continue
			}
			mlog.Warn(ctx, "failed to drop the failed primary key index, retry later",
				mlog.FieldCollectionID(idx.CollectionID), mlog.FieldIndexID(idx.IndexID), mlog.Err(err))
		}
	}
}

func (i *IndexInspector) Stop() {
	i.cancel()
	i.wg.Wait()
}

func (i *IndexInspector) createIndexForSegmentLoop(ctx context.Context) {
	defer i.wg.Done()
	// Only this loop creates index builds and consumes the pending segments,
	// so it re-enqueues the unfinished builds and queues the unindexed segments
	// itself before its first round, instead of holding DataCoord's startup on
	// scans of every segment index and every segment.
	i.reloadFromMeta()
	reconcileDue := !i.canSubmitIndexTask()
	if !reconcileDue {
		i.takeReconcile(true)
		i.requeuePendingIndexSegments(i.getUnIndexTaskSegments(ctx)...)
	}
	mlog.Info(ctx, "start create index for segment loop...",
		mlog.Int64("TaskCheckInterval", Params.DataCoordCfg.TaskCheckInterval.GetAsInt64()))

	ticker := time.NewTicker(Params.DataCoordCfg.TaskCheckInterval.GetAsDuration(time.Second))
	defer ticker.Stop()
	reconcileInterval := getIndexReconcileInterval()
	reconcileTicker := time.NewTicker(reconcileInterval)
	defer reconcileTicker.Stop()
	lastReconcileAt := time.Now()
	// A backlog should not have to wait a full TaskCheckInterval (60s by
	// default) to use freed capacity. Poll only while admission is blocked.
	refill := time.NewTicker(time.Second)
	defer refill.Stop()
	var withPending, paused bool
	// A flood of stale IDs can drain an entire FIFO prefix very quickly.
	// Share one overflow scan per tick. A deferred collection notification
	// may trigger one extra scan if the FIFO would otherwise sit idle.
	allowOverflowScan, allowIdleScan := true, true
	var scanWhenIdle bool
	for {
		collectionCh, readyCh := i.notifyIndexChan, i.notifiedIndexSegsCh
		var retry <-chan time.Time
		canSubmit := i.canSubmitIndexTask()
		if paused && canSubmit && cap(collectionCh) > 0 && len(collectionCh) == cap(collectionCh) {
			// This loop is the only receiver. A nonblocking send dropped
			// during the pause leaves the channel full until we resume.
			// Coalesce the buffered prefix before taking the snapshot so
			// newer notifications can still request work during the scan.
			for range cap(collectionCh) {
				<-collectionCh
			}
			i.pendingIndexMu.Lock()
			i.ready.overflow = true
			i.ready.beforeOverflow = 0
			i.pendingIndexMu.Unlock()
			scanWhenIdle = allowIdleScan
		}
		if canSubmit && scanWhenIdle && !allowOverflowScan && !reconcileDue {
			i.pendingIndexMu.Lock()
			if len(i.ready.next) == 0 {
				allowOverflowScan = true
				allowIdleScan = false
			}
			i.pendingIndexMu.Unlock()
		}
		paused = !canSubmit
		if paused {
			collectionCh, readyCh = nil, nil
			retry = refill.C
		} else if (reconcileDue || allowOverflowScan) && i.takeReconcile(reconcileDue) {
			i.enqueueIndexSegments(i.getUnIndexTaskSegments(ctx)...)
			if reconcileDue {
				lastReconcileAt = time.Now()
			}
			reconcileDue = false
			allowOverflowScan = false
			scanWhenIdle = false
		}
		select {
		case <-ctx.Done():
			mlog.Warn(ctx, "DataCoord context done, exit...")
			return
		case <-ticker.C:
			// Coalesce retry ticks without walking the startup set while full.
			withPending = true
			allowOverflowScan, allowIdleScan = true, true
			i.wakeInspector()
			if nextInterval := getIndexReconcileInterval(); nextInterval != reconcileInterval {
				reconcileInterval = nextInterval
				resetTicker(reconcileTicker, reconcileInterval)
				if time.Since(lastReconcileAt) >= reconcileInterval {
					reconcileDue = true
				}
			}
		case <-retry:
			continue
		case <-readyCh:
			i.processIndexSegments(ctx, withPending)
			withPending = false
		case <-reconcileTicker.C:
			reconcileDue = true
			if nextInterval := getIndexReconcileInterval(); nextInterval != reconcileInterval {
				reconcileInterval = nextInterval
				resetTicker(reconcileTicker, reconcileInterval)
			}
		case collectionID := <-collectionCh:
			mlog.Info(ctx, "receive create index notify", mlog.FieldCollectionID(collectionID))
			i.enqueueIndexSegments(i.getUnIndexTaskSegments(ctx, meta.WithCollection(collectionID))...)
		}
	}
}

// forwardBuildIndexCh moves segments from buildIndexCh into the ready FIFO.
// It runs apart from createIndexForSegmentLoop so that a sender waiting on a
// full channel never waits for a create-index round to finish.
func (i *IndexInspector) forwardBuildIndexCh(ctx context.Context) {
	defer i.wg.Done()
	ch := meta.GetBuildIndexChSingleton()
	for {
		select {
		case <-ctx.Done():
			return
		case segID := <-ch:
			// Take what is already buffered too, so a burst costs one log line
			// and one wake-up of the create-index loop.
			segIDs := []UniqueID{segID}
		drain:
			for len(segIDs) < cap(ch) {
				select {
				case segID = <-ch:
					segIDs = append(segIDs, segID)
				default:
					break drain
				}
			}
			mlog.Info(ctx, "receive segments to build index", mlog.Int64s("segmentIDs", segIDs))
			i.notifyIndexSegments(segIDs...)
		}
	}
}

const (
	indexReconcileSegmentYieldBatch       = 4096
	indexReconcileCollectionYieldBatch    = 1024
	defaultIndexReconcileFallbackInterval = 100 * time.Second
)

func getIndexReconcileInterval() time.Duration {
	if interval := Params.DataCoordCfg.IndexReconcileInterval.GetAsDuration(time.Second); interval > 0 {
		return interval
	}
	if checkInterval := Params.DataCoordCfg.TaskCheckInterval.GetAsDuration(time.Second); checkInterval > 0 {
		return checkInterval * 10
	}
	return defaultIndexReconcileFallbackInterval
}

func resetTicker(t *time.Ticker, d time.Duration) {
	t.Stop()
	select {
	case <-t.C:
	default:
	}
	t.Reset(d)
}

// getUnIndexTaskSegments returns the IDs of the segments that can build index
// now but still miss an index task.
func (i *IndexInspector) getUnIndexTaskSegments(ctx context.Context, filters ...meta.SegmentFilter) []UniqueID {
	if i.meta == nil || i.meta.Segments == nil {
		return nil
	}
	type collIndexPolicy struct {
		pk          meta.PKLookupPolicy
		requireSort bool
	}
	policyByCollection := make(map[UniqueID]collIndexPolicy)
	segmentFilters := append([]meta.SegmentFilter{}, filters...)
	segmentFilters = append(segmentFilters, meta.SegmentFilterFunc(func(segment *meta.SegmentInfo) bool {
		return meta.IsFlush(segment) && segment.GetLevel() != datapb.SegmentLevel_L0
	}))

	segmentIDsByCollection := make(map[UniqueID][]UniqueID)
	var pkCandidatesByCollection map[UniqueID][]UniqueID
	scanned := 0
	i.meta.Segments.RangeReused(func(segment *meta.SegmentInfo) bool {
		scanned++
		if scanned%indexReconcileSegmentYieldBatch == 0 {
			if ctx.Err() != nil {
				return false
			}
			runtime.Gosched()
		}
		collID := segment.CollectionID
		pol, ok := policyByCollection[collID]
		if !ok {
			pk, requireSort := i.segmentIndexPolicy(collID)
			pol = collIndexPolicy{pk: pk, requireSort: requireSort}
			policyByCollection[collID] = pol
		}
		if pol.pk.Builds(segment) {
			if pkCandidatesByCollection == nil {
				pkCandidatesByCollection = make(map[UniqueID][]UniqueID)
			}
			pkCandidatesByCollection[collID] = append(pkCandidatesByCollection[collID], segment.GetID())
		} else if pol.requireSort && !segment.GetIsSorted() {
			return true
		}
		segmentIDsByCollection[collID] = append(segmentIDsByCollection[collID], segment.GetID())
		return true
	}, segmentFilters...)
	if ctx.Err() != nil {
		return nil
	}

	var unindexedIDs []UniqueID
	collCount := 0
	for collectionID, segIDs := range segmentIDsByCollection {
		collCount++
		if collCount%indexReconcileCollectionYieldBatch == 0 {
			if ctx.Err() != nil {
				return unindexedIDs
			}
			runtime.Gosched()
		}
		missing := i.missingIndexTaskIDs(collectionID, policyByCollection[collectionID].pk, pkCandidatesByCollection[collectionID], segIDs)
		unindexedIDs = append(unindexedIDs, missing.Collect()...)
	}
	return unindexedIDs
}

// Resolve the write policy once per collection. With no local collection
// cache the inspector can still process already sorted user-index tasks.
func (i *IndexInspector) segmentIndexPolicy(collectionID int64) (meta.PKLookupPolicy, bool) {
	var collection *meta.CollectionInfo
	if i.meta != nil && i.meta.MetaStore != nil {
		collection = i.meta.GetCollection(collectionID)
	}
	return meta.NewPKLookupPolicy(collection), meta.EnableSortCompaction() && !collection.IsExternal()
}

// missingIndexTasks also covers collections without user indexes. Retained
// builds and retired manifest summaries both suppress duplicate scheduling.
func (i *IndexInspector) missingIndexTasks(collectionID UniqueID, segments []*meta.SegmentInfo) typeutil.UniqueSet {
	pk, requireSort := i.segmentIndexPolicy(collectionID)
	ids := make([]UniqueID, 0, len(segments))
	var pkCandidates []UniqueID
	for _, segment := range segments {
		if pk.Builds(segment) {
			pkCandidates = append(pkCandidates, segment.GetID())
		} else if requireSort && !segment.GetIsSorted() {
			continue
		}
		ids = append(ids, segment.GetID())
	}
	return i.missingIndexTaskIDs(collectionID, pk, pkCandidates, ids)
}

func (i *IndexInspector) missingIndexTaskIDs(collectionID UniqueID, pk meta.PKLookupPolicy, pkCandidates, userCandidates []UniqueID) typeutil.UniqueSet {
	missing := i.indexMeta.GetUnIndexedSegmentIDsForIndexTask(collectionID, userCandidates)
	if len(pkCandidates) == 0 {
		return missing
	}
	if missing == nil {
		missing = typeutil.NewUniqueSet()
	}
	for _, segID := range pkCandidates {
		if missing.Contain(segID) {
			continue
		}
		i.indexMeta.readSegmentIndexRecords(segID, func(records segmentIndexRecords) {
			task, summary := records.lookup(-pk.FieldID)
			if (task == nil || task.IsDeleted) && summary == nil {
				missing.Insert(segID)
			}
		})
	}
	return missing
}

// Peek at a bounded FIFO prefix. Producers can only append, so the loop
// can batch metadata reads without removing the unvisited suffix.
func (i *IndexInspector) peekIndexSegments(limit int) []UniqueID {
	i.pendingIndexMu.Lock()
	defer i.pendingIndexMu.Unlock()
	ids := make([]UniqueID, min(limit, len(i.ready.next)))
	id := i.ready.head
	for n := range ids {
		ids[n] = id
		id = i.ready.next[id]
	}
	return ids
}

func (i *IndexInspector) processIndexSegments(ctx context.Context, withPending bool) {
	if withPending {
		i.promotePending()
	}
	if ctx.Err() != nil {
		return
	}
	if !i.canSubmitIndexTask() {
		i.wakeInspector()
		return
	}

	const batchSize = 1024
	ids := i.peekIndexSegments(batchSize)
	if len(ids) == 0 {
		return
	}

	segments := i.meta.Segments.GetSegmentsByIDs(ids)
	byCollection := make(map[UniqueID][]*meta.SegmentInfo)
	for _, id := range ids {
		if seg := segments[id]; seg != nil && meta.IsFlush(seg) && seg.GetLevel() != datapb.SegmentLevel_L0 {
			byCollection[seg.CollectionID] = append(byCollection[seg.CollectionID], seg)
		}
	}
	missing := typeutil.NewUniqueSet()
	for collectionID, batch := range byCollection {
		maps.Copy(missing, i.missingIndexTasks(collectionID, batch))
		// Reuse the slice for the post-check of attempted segments only.
		byCollection[collectionID] = batch[:0]
	}

	for _, id := range ids {
		if ctx.Err() != nil {
			return
		}
		if !i.canSubmitIndexTask() {
			i.wakeInspector()
			break
		}
		i.pendingIndexMu.Lock()
		i.ready.pop()
		i.pendingIndexMu.Unlock()

		// Earlier catalog writes may have taken time. Submit from current
		// metadata and skip segments dropped since the batch snapshot.
		segment := i.meta.GetSegment(ctx, id)
		if segment == nil || !meta.IsFlush(segment) || segment.GetLevel() == datapb.SegmentLevel_L0 {
			continue
		}
		if !missing.Contain(id) {
			// A hint for a newly eligible segment may have coalesced
			// with this ID while it was still in the FIFO.
			if old := segments[id]; old == nil || old.SegmentInfo != segment.SegmentInfo {
				i.notifyIndexSegments(id)
			}
			continue
		}
		if err := i.createIndexesForSegment(ctx, segment); err != nil {
			mlog.Warn(ctx, "create index for segment fail, wait for retry",
				mlog.FieldSegmentID(id), mlog.Err(err))
			i.requeuePendingIndexSegments(id)
			continue
		}
		byCollection[segment.CollectionID] = append(byCollection[segment.CollectionID], segment)
	}
	for collectionID, batch := range byCollection {
		if len(batch) > 0 {
			i.requeuePendingIndexSegments(i.missingIndexTasks(collectionID, batch).Collect()...)
		}
	}
	if len(ids) == batchSize {
		i.wakeInspector()
	}
}

func (i *IndexInspector) createIndexesForSegment(ctx context.Context, segment *meta.SegmentInfo) error {
	pk, requireSort := i.segmentIndexPolicy(segment.CollectionID)
	if requireSort && !segment.GetIsSorted() && !pk.Builds(segment) {
		mlog.Debug(ctx, "segment is not sorted by pk, skip create indexes", mlog.FieldSegmentID(segment.GetID()))
		return nil
	}
	if segment.GetLevel() == datapb.SegmentLevel_L0 {
		mlog.Debug(ctx, "segment is level zero, skip create indexes", mlog.FieldSegmentID(segment.GetID()))
		return nil
	}

	classify := i.indexMeta.indexClassifier(segment.CollectionID)
	indexes := i.indexMeta.GetIndexesForCollection(segment.CollectionID, "")
	if pk.Builds(segment) {
		indexes = append([]*model.Index{pkLookupDefinition(segment.CollectionID, pk.FieldID)}, indexes...)
	}
	// Keep cold-schema and retired builds visible while deduplicating; the
	// physical projection must not hide a current task or completed summary.
	indexSummaries := i.indexMeta.segmentIndexSummaries(segment.ID)
	for _, index := range indexes {
		kind := classify(index)
		if kind == indexLogicalOnlyJSONFlat || kind == indexChannelLevel {
			continue
		}
		if summary := indexSummaries[index.IndexID]; summary != nil && !summary.IsDeleted {
			continue
		}
		collection, ok := i.CanCreateIndexForSegment(ctx, segment, index)
		if !ok {
			continue
		}
		admitted, err := i.createIndexForSegment(ctx, collection, segment, index.IndexID)
		if err != nil {
			mlog.Warn(ctx, "create index for segment fail", mlog.FieldSegmentID(segment.ID),
				mlog.FieldIndexID(index.IndexID))
			return err
		}
		if !admitted {
			// The remaining indexes compete at the tail on the next refill.
			i.enqueueIndexSegments(segment.ID)
			break
		}
	}
	return nil
}

// canCreateIndexForSegment reports whether the segment is ready to build the
// index, returning the resolved collection so the caller does not have to look
// it up again. The handler uses local metadata with bounded retry on a cache
// miss; the check fails closed,
// deferring to the next inspection round on an unresolvable or inconsistent
// view.
func (i *IndexInspector) CanCreateIndexForSegment(ctx context.Context, segment *meta.SegmentInfo, index *model.Index) (*meta.CollectionInfo, bool) {
	collection, err := i.Handler.GetCollection(ctx, segment.CollectionID)
	if err != nil || collection == nil || collection.Schema == nil {
		mlog.Warn(ctx, "cannot resolve collection schema, defer index build",
			mlog.FieldSegmentID(segment.ID), mlog.FieldFieldID(index.FieldID), mlog.FieldIndexID(index.IndexID), mlog.Err(err))
		return nil, false
	}
	if index.IsDeleted || classifyIndex(collection.Schema, index) != indexPhysical {
		return nil, false
	}
	field := typeutil.GetFieldByID(collection.Schema, index.FieldID)
	if field == nil {
		mlog.Warn(ctx, "indexed field not found in cached collection schema, defer index build",
			mlog.FieldSegmentID(segment.ID), mlog.FieldFieldID(index.FieldID), mlog.FieldIndexID(index.IndexID))
		return nil, false
	}
	// Keep the schema-version gate for function outputs.
	// Create/alter schema paths normalize FieldSchema.IsFunctionOutput.
	// Ordinary fields retain the existing index-build path.
	if typeutil.IsFunctionOutputField(collection.Schema, field) &&
		segment.GetSchemaVersion() < collection.Schema.GetVersion() {
		mlog.Debug(ctx, "segment schema behind collection, function outputs may be unmaterialized, defer index build",
			mlog.FieldSegmentID(segment.ID), mlog.FieldFieldID(index.FieldID), mlog.FieldIndexID(index.IndexID),
			mlog.Int32("segmentSchemaVersion", segment.GetSchemaVersion()), mlog.Int32("collectionSchemaVersion", collection.Schema.GetVersion()))
		return nil, false
	}
	return collection, true
}

// A false result without an error means admission was deferred. Check each
// build, not each segment: a segment may need multiple physical indexes.
func (i *IndexInspector) createIndexForSegment(ctx context.Context, collection *meta.CollectionInfo, segment *meta.SegmentInfo, indexID UniqueID) (bool, error) {
	// createIndexForSegmentLoop is the sole submitter. It checks the segment's
	// existing builds and summaries, then enqueues synchronously before the
	// next submission. Concurrent producers only queue notifications.
	if !i.canSubmitIndexTask() {
		return false, nil
	}
	mlog.Info(ctx, "create index for segment", mlog.FieldSegmentID(segment.ID), mlog.FieldIndexID(indexID))
	buildID, err := i.allocator.AllocID(context.Background())
	if err != nil {
		return false, err
	}

	indexParams := i.indexMeta.GetIndexParams(segment.CollectionID, indexID)
	indexType := meta.GetIndexType(indexParams)
	isVectorIndex := vecindexmgr.GetVecIndexMgrInstance().IsVecIndex(indexType)
	fieldID := i.indexMeta.GetFieldIDByIndexID(segment.CollectionID, indexID)
	fieldSize := i.estimateIndexFieldSize(ctx, collection, segment, fieldID)
	taskSlot := CalculateIndexTaskSlot(fieldSize, segment.NumOfRows, indexParams)

	// rewrite the index type if needed, and this final index type will be persisted in the meta
	if isVectorIndex && Params.KnowhereConfig.Enable.GetAsBool() {
		var err error
		indexParams, err = updateBuildIndexParams(indexType, indexParams)
		if err != nil {
			return false, err
		}
	}
	newIndexType := meta.GetIndexType(indexParams)
	if newIndexType != "" && newIndexType != indexType {
		mlog.Info(ctx, "override index type", mlog.String("indexType", indexType), mlog.String("newIndexType", newIndexType))
		indexType = newIndexType
	}

	// Persist the layout and publication mode before dispatch. Retries and
	// recovery must not redirect this build when the switch changes.
	pathVersion := i.indexEngineVersionManager.GetClusterMinIndexStorePathVersion()
	if segment.GetStorageVersion() == storage.StorageV3 && WriteSegmentIndexToManifest() {
		pathVersion = indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED
	}

	segIndex := &model.SegmentIndex{
		SegmentID:             segment.ID,
		CollectionID:          segment.CollectionID,
		PartitionID:           segment.PartitionID,
		NumRows:               segment.NumOfRows,
		IndexID:               indexID,
		BuildID:               buildID,
		CreatedUTCTime:        uint64(time.Now().Unix()),
		WriteHandoff:          false,
		IndexType:             indexType,
		IndexStorePathVersion: pathVersion,
	}
	if err = i.indexMeta.AddSegmentIndex(ctx, segIndex); err != nil {
		return false, err
	}
	i.scheduler.Enqueue(NewIndexBuildTask(model.CloneSegmentIndex(segIndex),
		taskSlot,
		i.meta,
		i.indexMeta,
		i.Handler,
		i.storageCli,
		i.indexEngineVersionManager))
	mlog.Info(ctx, "indexInspector create index for segment success",
		mlog.FieldSegmentID(segment.ID),
		mlog.FieldIndexID(indexID),
		mlog.FieldFieldID(fieldID),
		mlog.Int64("segment size", segment.GetSegmentSize()),
		mlog.Int64("field size", fieldSize),
		mlog.Int64("task slot", taskSlot))
	return true, nil
}

// estimateIndexFieldSize returns the amount of data the index build task reads
// for fieldID, which drives the task slot estimation.
//
// A manifest-backed StorageV3 index build projects the indexed column, while
// the binlog size covers the whole column group holding it. StorageV2 reads the
// whole group and therefore keeps the binlog size. An unresolved collection
// also keeps that previous conservative behavior.
//
// V3 segments do not persist their FieldBinlog arrays (the catalog skips the
// per-FieldBinlog KVs, see isV3Segment), so the per-column attribution only
// applies to segments flushed or refreshed during the current DataCoord
// process lifetime; a segment recovered after a restart carries no binlogs and
// keeps the whole-segment size until it is rewritten.
func (i *IndexInspector) estimateIndexFieldSize(ctx context.Context, coll *meta.CollectionInfo, segment *meta.SegmentInfo, fieldID int64) int64 {
	binlogSize := segment.GetFieldBinlogSize(fieldID)
	if !meta.SupportsFieldProjection(segment) {
		return binlogSize
	}
	if len(segment.GetBinlogs()) == 0 {
		// a manifest-backed segment recovered from the catalog: there is
		// nothing to attribute, keep the whole-segment size
		mlog.Debug(ctx, "no binlogs recorded for manifest-backed segment, fallback to segment size for index task slot",
			mlog.FieldSegmentID(segment.GetID()),
			mlog.Int64("binlogSize", binlogSize))
		return binlogSize
	}
	if coll == nil {
		// The collection is not cached yet, e.g. task recovery right after a
		// restart, before the async cache reload catches up. Keep the
		// conservative binlog size instead of loading through rootcoord here.
		mlog.Debug(ctx, "collection not cached, fallback to binlog size for index task slot",
			mlog.FieldCollectionID(segment.GetCollectionID()),
			mlog.FieldSegmentID(segment.GetID()),
			mlog.Int64("binlogSize", binlogSize))
		return binlogSize
	}

	fieldSize, err := meta.EstimateFieldsReadSize(coll.Schema, segment, []int64{fieldID})
	if err != nil {
		mlog.Warn(ctx, "failed to estimate index field size, fallback to binlog size",
			mlog.FieldSegmentID(segment.GetID()),
			mlog.FieldFieldID(fieldID),
			mlog.Int64("binlogSize", binlogSize),
			mlog.Err(err))
		return binlogSize
	}
	return fieldSize
}

// reloadFromMeta re-enqueues the Unissued, Retry and InProgress builds of the
// segments in meta. Builds for dropped field indexes also need to reach the
// scheduler so it can cancel them and let GC reclaim their artifacts.
func (i *IndexInspector) reloadFromMeta() {
	// The scheduler is already running. An Unissued build can be visited
	// before the InProgress builds that occupy all available slots.
	if gate, ok := i.scheduler.(task.IndexRecoveryGate); ok {
		finish := gate.BeginIndexRecovery()
		defer finish()
	}

	// Historical JSON flat tasks also reach the scheduler so it can retire
	// pending work without admitting new physical builds.
	i.indexMeta.rangeSegmentIndexesBySegment(func(segIndex *model.SegmentIndex) bool {
		if segIndex.IsDeleted || (segIndex.IndexState != commonpb.IndexState_Unissued &&
			segIndex.IndexState != commonpb.IndexState_Retry &&
			segIndex.IndexState != commonpb.IndexState_InProgress) {
			return true
		}
		// A segment in meta in any state, dropped included.
		segment := i.meta.GetSegment(i.ctx, segIndex.SegmentID)
		if segment == nil {
			return true
		}
		// Preserve the segment's collection lookup when the build record
		// carries a different collection ID.
		if segIndex.CollectionID != segment.CollectionID &&
			!i.indexMeta.IsIndexExist(segment.CollectionID, segIndex.IndexID) {
			return true
		}

		indexParams := i.indexMeta.GetIndexParams(segment.CollectionID, segIndex.IndexID)
		fieldID := i.indexMeta.GetFieldIDByIndexID(segment.CollectionID, segIndex.IndexID)
		// Only the local cache is consulted: this recovery pass must not load
		// collections through rootcoord. On a cold cache the estimation falls
		// back to the conservative binlog size, which is the pre-optimization
		// behavior.
		fieldSize := i.estimateIndexFieldSize(i.ctx, i.meta.GetCollection(segment.GetCollectionID()), segment, fieldID)
		taskSlot := CalculateIndexTaskSlot(fieldSize, segment.NumOfRows, indexParams)

		i.scheduler.Enqueue(NewIndexBuildTask(
			model.CloneSegmentIndex(segIndex),
			taskSlot,
			i.meta,
			i.indexMeta,
			i.Handler,
			i.storageCli,
			i.indexEngineVersionManager,
		))
		return true
	})
}
