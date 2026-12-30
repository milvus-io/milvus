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
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// The real scheduler registers builds synchronously. Each test controls
// when capacity is released, either explicitly or by starting the scheduler.
func newPendingInspector(t *testing.T, limit string) (*IndexInspector, *atomic.Int64) {
	t.Helper()
	param := &Params.DataCoordCfg.IndexTaskPendingLimit
	old := param.SwapTempValue(limit)
	t.Cleanup(func() { param.SwapTempValue(old) })

	m := meta.NewEmptyTestMeta()
	im := NewSegmentIndexMeta(&taskCountsCatalog{})
	m.IndexCatalog = im
	for _, collID := range []int64{1, 2} {
		im.Indexes[collID] = map[int64]*model.Index{
			10: {CollectionID: collID, IndexID: 10, FieldID: 101},
		}
		m.AddCollection(&meta.CollectionInfo{
			ID: collID, Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{FieldID: 101, Name: "f101"}, {FieldID: 102, Name: "f102"},
			}},
		})
	}
	for id := int64(1); id <= 8; id++ {
		m.Segments.SetSegment(id, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: id, CollectionID: 1 + (id-1)/4, State: commonpb.SegmentState_Flushed, IsSorted: true,
		}})
	}
	handler := meta.NewNMockHandler(t)
	handler.EXPECT().GetCollection(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, id int64) (*meta.CollectionInfo, error) {
		return m.GetCollection(id), nil
	}).Maybe()
	var allocated atomic.Int64
	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocID(mock.Anything).RunAndReturn(func(context.Context) (int64, error) {
		return allocated.Add(1), nil
	}).Maybe()
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Maybe()
	scheduler := task.NewGlobalTaskScheduler(context.Background(), cluster)
	t.Cleanup(scheduler.Stop)
	return NewIndexInspector(context.Background(), make(chan int64, 1), m, im, scheduler, alloc, handler, nil, NewIndexEngineVersionManager()), &allocated
}

func TestIndexPendingLimitFullDoesNotVisitBacklog(t *testing.T) {
	limit := &Params.DataCoordCfg.IndexTaskPendingLimit
	defer limit.SwapTempValue(limit.SwapTempValue("1"))
	scheduler := task.NewMockGlobalScheduler(t)
	scheduler.EXPECT().GetPendingTaskCount(taskcommon.Index).Return(1).Times(2)
	// No metadata access should be needed for either wake-up.
	i := NewIndexInspector(context.Background(), nil, nil, nil, scheduler, nil, nil, nil, nil)
	ids := make([]int64, 10000)
	for n := range ids {
		ids[n] = int64(n)
	}
	i.notifyIndexSegments(ids...)
	i.processIndexSegments(i.ctx, false)
	i.notifyIndexSegments(0, 5, 0)
	i.processIndexSegments(i.ctx, false)
	require.Len(t, i.ready.next, maxIndexSegmentHints)
	require.False(t, i.takeReconcile(false))
	require.Equal(t, ids[:maxIndexSegmentHints], i.popIndexSegments(false))
	require.True(t, i.takeReconcile(false))
	require.False(t, i.takeReconcile(false))
}

func TestIndexHintOverflowFIFO(t *testing.T) {
	i := NewIndexInspector(context.Background(), nil, nil, nil, nil, nil, nil, nil, nil)
	defer i.Stop()
	ids := make([]int64, maxIndexSegmentHints+10)
	for n := range ids {
		ids[n] = int64(n)
	}
	// Do not truncate work identified by a scan. A duplicate, even at
	// capacity, is not an overflow.
	i.enqueueIndexSegments(ids...)
	i.notifyIndexSegments(0, 1, 0)
	require.False(t, i.ready.overflow)
	i.notifyIndexSegments(-1)
	for _, id := range ids {
		require.False(t, i.takeReconcile(false))
		require.Equal(t, id, i.ready.pop())
		// Continuously refill the tail. Neither new overflows nor a hot
		// segment can postpone the scan past the original prefix.
		i.notifyIndexSegments(id, 0, -2)
	}
	require.NotEmpty(t, i.ready.next)
	require.True(t, i.takeReconcile(false))
	require.False(t, i.takeReconcile(false))

	i.notifyIndexSegments(-3)
	require.True(t, i.ready.overflow)
	require.True(t, i.takeReconcile(true), "periodic scan covers earlier overflow")
	i.popIndexSegments(false)
	require.False(t, i.takeReconcile(false))
}

func TestIndexHintOverflowForwarder(t *testing.T) {
	meta.DrainBuildIndexChForTest()
	defer meta.DrainBuildIndexChForTest()
	i, allocated := newPendingInspector(t, "1")
	meta.SetBuildIndexConsumerForTest(t, i.ctx.Done())
	interval := &Params.DataCoordCfg.TaskCheckInterval
	// A second overflow gets another scan budget on the next retry tick.
	// Periodic reconciliation (20s) is far beyond the expected run time.
	defer interval.SwapTempValue(interval.SwapTempValue("2"))
	for id := int64(4); id <= 8; id++ {
		i.meta.Segments.DropSegment(id)
	}

	// Count real scans. Pause after the first overflow snapshot so the next
	// valid segment cannot be discovered by that snapshot.
	var scans atomic.Int32
	snapshot, resume := make(chan struct{}), make(chan struct{})
	var original func(*IndexInspector, context.Context, ...meta.SegmentFilter) []UniqueID
	patch := mockey.Mock((*IndexInspector).getUnIndexTaskSegments).Origin(&original).To(
		func(inspector *IndexInspector, ctx context.Context, filters ...meta.SegmentFilter) []UniqueID {
			ids := original(inspector, ctx, filters...)
			if inspector == i && len(filters) == 0 && scans.Add(1) == 2 {
				close(snapshot)
				select {
				case <-resume:
				case <-ctx.Done():
				}
			}
			return ids
		}).Build()
	defer patch.UnPatch()
	i.Start()
	defer i.Stop()
	const timeout = 5 * time.Second
	require.Eventually(t, func() bool {
		i.pendingIndexMu.Lock()
		defer i.pendingIndexMu.Unlock()
		return len(i.pendingIndexSegs) == 3
	}, timeout, 10*time.Millisecond)

	waitBuild := func(buildID, segmentID int64) {
		t.Helper()
		require.Eventually(t, func() bool {
			build, ok := i.indexMeta.GetIndexJob(buildID)
			return ok && build.SegmentID == segmentID && i.scheduler.GetPendingTaskCount(taskcommon.Index) == 1
		}, timeout, 10*time.Millisecond)
	}
	meta.NotifySegmentIndexBuild(1)
	waitBuild(1, 1)
	meta.NotifySegmentIndexBuild(2, 3)

	// Send many more distinct IDs than either buffer can hold, as for
	// already reclaimed compaction outputs. The new live segment appears
	// only once and only after the hint budget has been exhausted.
	flood := func(liveID int64) {
		t.Helper()
		i.meta.Segments.SetSegment(liveID, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: liveID, CollectionID: 2, State: commonpb.SegmentState_Flushed, IsSorted: true,
		}})
		sent := make(chan struct{})
		go func() {
			defer close(sent)
			for batch := range 5 {
				ids := make([]int64, maxIndexSegmentHints)
				for n := range ids {
					ids[n] = liveID*100000 + int64(batch*len(ids)+n)
				}
				if batch == 2 {
					ids[0] = liveID
				}
				// Rotate a fixed working set in a collection without any index.
				// The remaining IDs model segments already absent from meta.
				for _, id := range ids[1:33] {
					i.meta.Segments.SetSegment(id, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
						ID: id, CollectionID: 3, State: commonpb.SegmentState_Flushed, IsSorted: true,
					}})
				}
				meta.NotifySegmentIndexBuild(ids...)
				for _, id := range ids[1:33] {
					i.meta.Segments.DropSegment(id)
				}
			}
		}()
		select {
		case <-sent:
		case <-time.After(timeout):
			t.Fatal("forwarder stalled a segment producer")
		}
		// More than two full channel buffers followed the live notification,
		// so it has already passed through the forwarder.
		i.pendingIndexMu.Lock()
		defer i.pendingIndexMu.Unlock()
		require.Len(t, i.ready.next, maxIndexSegmentHints)
		require.True(t, i.ready.overflow)
		require.NotContains(t, i.ready.next, liveID)
		require.NotContains(t, i.pendingIndexSegs, liveID)
	}
	flood(9)
	require.EqualValues(t, 1, scans.Load())
	for id := int64(2); id <= 3; id++ {
		i.scheduler.RemoveTask(id - 1)
		waitBuild(id, id)
		require.EqualValues(t, 1, scans.Load(), "no scan per free slot")
	}
	i.scheduler.RemoveTask(3)
	select {
	case <-snapshot:
	case <-time.After(timeout):
		t.Fatal("overflow was not reconciled")
	}
	flood(10)
	close(resume)
	waitBuild(4, 9)
	i.scheduler.RemoveTask(4)
	waitBuild(5, 10)
	require.EqualValues(t, 3, scans.Load(), "startup and one scan per overflow wave")
	require.EqualValues(t, 5, allocated.Load())
}

func TestIndexPendingLimitDynamic(t *testing.T) {
	i, allocated := newPendingInspector(t, "2")
	ctx := context.Background()
	i.notifyIndexSegments(1, 2, 3, 4, 5)
	i.processIndexSegments(ctx, false)
	require.EqualValues(t, 2, allocated.Load())
	require.True(t, i.indexMeta.IsUnIndexedSegment(1, 3))

	limit := &Params.DataCoordCfg.IndexTaskPendingLimit
	limit.SwapTempValue("1")
	i.processIndexSegments(ctx, true)
	require.Equal(t, 2, i.scheduler.GetPendingTaskCount(taskcommon.Index))
	i.scheduler.RemoveTask(1)
	i.processIndexSegments(ctx, false)
	require.EqualValues(t, 2, allocated.Load(), "equal to the new limit")
	limit.SwapTempValue("3")
	i.processIndexSegments(ctx, false)
	require.EqualValues(t, 4, allocated.Load())
	require.Equal(t, 3, i.scheduler.GetPendingTaskCount(taskcommon.Index))
	limit.SwapTempValue("0")
	i.processIndexSegments(ctx, false)
	require.EqualValues(t, 5, allocated.Load())
	limit.SwapTempValue("-1")
	i.notifyIndexSegments(6)
	i.processIndexSegments(ctx, false)
	require.EqualValues(t, 6, allocated.Load())
}

func TestIndexPendingLimitPKLookupAndUserIndex(t *testing.T) {
	i, allocated := newPendingInspector(t, "1")
	i.meta.AddCollection(&meta.CollectionInfo{ID: 1, Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_VarChar},
		{FieldID: 101, Name: "f101", DataType: schemapb.DataType_Int64},
	}}})
	i.indexMeta.SetCollectionSchemaGetter(func(id int64) *schemapb.CollectionSchema { return i.meta.GetCollection(id).Schema })
	i.meta.Segments.SetSegment(9, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID: 9, CollectionID: 1, NumOfRows: 1, State: commonpb.SegmentState_Flushed,
		Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3, ManifestPath: "files/manifest/1/1",
	}})

	i.notifyIndexSegments(9)
	i.processIndexSegments(i.ctx, false)
	require.EqualValues(t, 1, allocated.Load())
	require.NotNil(t, i.indexMeta.GetSegmentIndexTasks(1, 9)[-100])
	require.Contains(t, i.getUnIndexTaskSegments(i.ctx), int64(9))

	i.scheduler.RemoveTask(1)
	i.processIndexSegments(i.ctx, false)
	require.EqualValues(t, 2, allocated.Load())
	require.NotNil(t, i.indexMeta.GetSegmentIndexTasks(1, 9)[10])
	require.NotContains(t, i.getUnIndexTaskSegments(i.ctx), int64(9))
}

func TestIndexPendingLimitMultiIndexAndFairness(t *testing.T) {
	i, allocated := newPendingInspector(t, "1")
	ctx := context.Background()
	i.indexMeta.Indexes[1][11] = &model.Index{CollectionID: 1, IndexID: 11, FieldID: 102}
	i.notifyIndexSegments(1, 2)
	i.processIndexSegments(ctx, false)
	require.Len(t, i.indexMeta.GetSegmentIndexTasks(1, 1), 1)
	require.EqualValues(t, 1, allocated.Load())

	// A ticker retry joins behind both ready segments. Repeated events for
	// the hot segment cannot jump it ahead of the other collection.
	i.requeuePendingIndexSegments(5)
	i.processIndexSegments(ctx, true)
	for n, segID := range []int64{2, 1, 5, 2} {
		i.notifyIndexSegments(1, 1, 1)
		i.scheduler.RemoveTask(int64(n + 1))
		i.processIndexSegments(ctx, false)
		require.EqualValues(t, n+2, allocated.Load())
		build, ok := i.indexMeta.GetIndexJob(int64(n + 2))
		require.True(t, ok)
		require.Equal(t, segID, build.SegmentID)
	}
	require.Len(t, i.indexMeta.GetSegmentIndexTasks(1, 1), 2)
	require.Len(t, i.indexMeta.GetSegmentIndexTasks(1, 2), 2)
}

func TestIndexPendingLimitFailureDoesNotBlockTail(t *testing.T) {
	i, allocated := newPendingInspector(t, "1")
	ctx := context.Background()
	catalog := i.indexMeta.Catalog.(*taskCountsCatalog)
	catalog.err = context.Canceled
	i.notifyIndexSegments(1)
	i.processIndexSegments(ctx, false)
	require.Zero(t, i.scheduler.GetPendingTaskCount(taskcommon.Index))
	require.True(t, i.indexMeta.IsUnIndexedSegment(1, 1))
	require.EqualValues(t, 1, allocated.Load())

	catalog.err = nil
	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocID(mock.Anything).Return(0, context.Canceled).Once()
	alloc.EXPECT().AllocID(mock.Anything).Return(2, nil).Once()
	i.allocator = alloc
	i.notifyIndexSegments(2, 5)
	i.processIndexSegments(ctx, false)
	require.False(t, i.indexMeta.IsUnIndexedSegment(2, 5))
	require.True(t, i.indexMeta.IsUnIndexedSegment(1, 2))
	require.Equal(t, 1, i.scheduler.GetPendingTaskCount(taskcommon.Index))
	require.ElementsMatch(t, []int64{1, 2}, i.popIndexSegments(true))
}

func TestIndexPendingLimitConcurrent(t *testing.T) {
	i, allocated := newPendingInspector(t, "3")
	i.wg.Add(1)
	go i.createIndexForSegmentLoop(i.ctx)
	defer i.Stop()

	// Only the loop submits. Race producers against the consumer, including
	// repeat notifications after the original IDs have left the FIFO.
	notify := func() {
		var wg sync.WaitGroup
		for n := range 64 {
			wg.Go(func() { i.notifyIndexSegments(int64(n%8 + 1)) })
		}
		wg.Wait()
	}
	notify()
	require.Eventually(t, func() bool {
		return i.scheduler.GetPendingTaskCount(taskcommon.Index) == 3
	}, 5*time.Second, 10*time.Millisecond)
	notify()
	require.EqualValues(t, 3, allocated.Load())
	Params.DataCoordCfg.IndexTaskPendingLimit.SwapTempValue("100")
	require.Eventually(t, func() bool {
		return i.scheduler.GetPendingTaskCount(taskcommon.Index) == 8
	}, 5*time.Second, 10*time.Millisecond)

	notify()
	// A new ID behind every duplicate is a barrier for the single consumer.
	i.meta.Segments.SetSegment(9, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID: 9, CollectionID: 1, State: commonpb.SegmentState_Flushed, IsSorted: true,
	}})
	i.notifyIndexSegments(9)
	require.Eventually(t, func() bool {
		return !i.indexMeta.IsUnIndexedSegment(1, 9)
	}, 5*time.Second, 10*time.Millisecond)
	require.EqualValues(t, 9, allocated.Load())
	for id := int64(1); id <= 8; id++ {
		require.False(t, i.indexMeta.IsUnIndexedSegment(1+(id-1)/4, id))
	}
}

func TestIndexPendingLimitRecoveryAndRefill(t *testing.T) {
	i, allocated := newPendingInspector(t, "1")
	interval := &Params.DataCoordCfg.TaskCheckInterval
	defer interval.SwapTempValue(interval.SwapTempValue("3600"))
	for id := int64(1); id <= 2; id++ {
		i.indexMeta.updateSegmentIndex(&model.SegmentIndex{
			CollectionID: 1, SegmentID: id, IndexID: 10, BuildID: 100 + id, IndexState: commonpb.IndexState_Unissued,
		})
	}
	i.wg.Add(1)
	go i.createIndexForSegmentLoop(i.ctx)
	defer i.Stop()
	require.Eventually(t, func() bool {
		return i.scheduler.GetPendingTaskCount(taskcommon.Index) == 2
	}, 5*time.Second, 10*time.Millisecond)
	i.notifyIndexChan <- 2
	i.notifyIndexSegments(3)
	require.Zero(t, allocated.Load())
	// The scheduler completes these small segments locally. Both historical
	// builds must drain even above the limit; no worker slots, additional
	// notifications or regular inspection tick are needed to admit segment 3.
	i.scheduler.Start()
	require.Eventually(t, func() bool {
		for _, id := range []int64{101, 102, 1} {
			build, ok := i.indexMeta.GetIndexJob(id)
			if !ok || build.IndexState != commonpb.IndexState_Finished {
				return false
			}
		}
		return true
	}, 5*time.Second, 10*time.Millisecond)
	build, _ := i.indexMeta.GetIndexJob(1)
	require.EqualValues(t, 3, build.SegmentID)
}

func TestIndexPendingLimitCollectionNotification(t *testing.T) {
	i, allocated := newPendingInspector(t, "1")
	interval := &Params.DataCoordCfg.TaskCheckInterval
	defer interval.SwapTempValue(interval.SwapTempValue("3600"))
	i.wg.Add(1)
	go i.createIndexForSegmentLoop(i.ctx)
	defer i.Stop()
	i.notifyIndexChan <- 1
	require.Eventually(t, func() bool {
		return i.scheduler.GetPendingTaskCount(taskcommon.Index) == 1
	}, 5*time.Second, 10*time.Millisecond)

	// A collection notification while saturated must survive even with
	// neither reconciliation nor a retry tick during this test.
	i.notifyIndexChan <- 2
	Params.DataCoordCfg.IndexTaskPendingLimit.SwapTempValue("8")
	require.Eventually(t, func() bool {
		return i.scheduler.GetPendingTaskCount(taskcommon.Index) == 8
	}, 5*time.Second, 10*time.Millisecond)
	require.EqualValues(t, 8, allocated.Load())
}

func TestIndexPendingLimitCollectionOverflow(t *testing.T) {
	i, allocated := newPendingInspector(t, "1")
	interval := &Params.DataCoordCfg.TaskCheckInterval
	defer interval.SwapTempValue(interval.SwapTempValue("3600"))
	i.notifyIndexChan = make(chan int64, 2)

	// With one ready segment and one index, all inner admission checks
	// precede the only Enqueue. The first false result is therefore the
	// outer loop's pause decision, even if we raise the limit immediately.
	paused := make(chan struct{})
	signalPause := sync.OnceFunc(func() { close(paused) })
	var original func(*IndexInspector) bool
	patch := mockey.Mock((*IndexInspector).canSubmitIndexTask).Origin(&original).To(
		func(inspector *IndexInspector) bool {
			canSubmit := original(inspector)
			if inspector == i && !canSubmit {
				signalPause()
			}
			return canSubmit
		}).Build()
	defer patch.UnPatch()

	i.notifyIndexSegments(1)
	i.wg.Add(1)
	go i.createIndexForSegmentLoop(i.ctx)
	defer i.Stop()

	select {
	case <-paused:
	case <-time.After(5 * time.Second):
		t.Fatal("inspector did not pause after the first build")
	}
	require.Equal(t, 1, i.scheduler.GetPendingTaskCount(taskcommon.Index))
	meta.NotifyCollectionIndexBuild(i.notifyIndexChan, 1)
	meta.NotifyCollectionIndexBuild(i.notifyIndexChan, 1)
	require.Len(t, i.notifyIndexChan, 2)
	meta.NotifyCollectionIndexBuild(i.notifyIndexChan, 2)
	require.Len(t, i.notifyIndexChan, 2)
	require.EqualValues(t, 1, allocated.Load())
	Params.DataCoordCfg.IndexTaskPendingLimit.SwapTempValue("8")
	require.Eventually(t, func() bool {
		return i.scheduler.GetPendingTaskCount(taskcommon.Index) == 8
	}, 5*time.Second, 10*time.Millisecond, "recover the dropped collection without waiting for a tick")
	require.EqualValues(t, 8, allocated.Load())
}

func TestIndexReconcileIntervalRefreshDefersWhileFull(t *testing.T) {
	i, _ := newPendingInspector(t, "1")
	synctest.Test(t, func(t *testing.T) {
		i.notifyIndexChan = make(chan int64, 1)
		i.notifiedIndexSegsCh = make(chan struct{}, 1)
		checkInterval := &Params.DataCoordCfg.TaskCheckInterval
		defer checkInterval.SwapTempValue(checkInterval.SwapTempValue("5"))
		reconcileInterval := &Params.DataCoordCfg.IndexReconcileInterval
		defer reconcileInterval.SwapTempValue(reconcileInterval.SwapTempValue("60"))

		var scans atomic.Int32
		var scan func(*IndexInspector, context.Context, ...meta.SegmentFilter) []UniqueID
		patch := mockey.Mock((*IndexInspector).getUnIndexTaskSegments).Origin(&scan).To(
			func(inspector *IndexInspector, ctx context.Context, filters ...meta.SegmentFilter) []UniqueID {
				if inspector == i && len(filters) == 0 {
					scans.Add(1)
				}
				return scan(inspector, ctx, filters...)
			}).Build()
		defer patch.UnPatch()

		i.notifyIndexSegments(1)
		i.wg.Add(1)
		go i.createIndexForSegmentLoop(i.ctx)
		defer i.Stop()
		synctest.Wait()
		require.EqualValues(t, 1, scans.Load(), "startup")
		require.Equal(t, 1, i.scheduler.GetPendingTaskCount(taskcommon.Index))
		time.Sleep(5 * time.Second)
		synctest.Wait()

		reconcileInterval.SwapTempValue("2")
		time.Sleep(5 * time.Second)
		synctest.Wait()
		require.EqualValues(t, 1, scans.Load(), "the shortened interval cannot scan while admission is full")

		Params.DataCoordCfg.IndexTaskPendingLimit.SwapTempValue("9")
		time.Sleep(time.Second)
		synctest.Wait()
		require.EqualValues(t, 2, scans.Load(), "refill must run the deferred scan before the next reconcile tick")
		require.Equal(t, 8, i.scheduler.GetPendingTaskCount(taskcommon.Index))
	})
}

func TestIndexCollectionOverflowCooldown(t *testing.T) {
	// Keep the scheduler's worker pools outside the bubble. Only the loop's
	// channels and timers need to participate in virtual time.
	i, allocated := newPendingInspector(t, "1")
	synctest.Test(t, func(t *testing.T) {
		i.notifyIndexChan = make(chan int64, 1)
		i.notifiedIndexSegsCh = make(chan struct{}, 1)
		interval := &Params.DataCoordCfg.TaskCheckInterval
		defer interval.SwapTempValue(interval.SwapTempValue("60"))
		var scans atomic.Int32
		var original func(*IndexInspector, context.Context, ...meta.SegmentFilter) []UniqueID
		patch := mockey.Mock((*IndexInspector).getUnIndexTaskSegments).Origin(&original).To(
			func(inspector *IndexInspector, ctx context.Context, filters ...meta.SegmentFilter) []UniqueID {
				if inspector == i && len(filters) == 0 {
					scans.Add(1)
				}
				return original(inspector, ctx, filters...)
			}).Build()
		defer patch.UnPatch()
		i.notifyIndexSegments(1, 2, 3, 4, 5, 6, 7, 8)
		i.wg.Add(1)
		go i.createIndexForSegmentLoop(i.ctx)
		defer i.Stop()
		synctest.Wait()
		require.EqualValues(t, 1, scans.Load(), "startup")

		limit := &Params.DataCoordCfg.IndexTaskPendingLimit
		refill := func(capacity string) {
			t.Helper()
			meta.NotifyCollectionIndexBuild(i.notifyIndexChan, 1)
			meta.NotifyCollectionIndexBuild(i.notifyIndexChan, 2)
			limit.SwapTempValue(capacity)
			time.Sleep(time.Second)
			synctest.Wait()
			require.Empty(t, i.notifyIndexChan)
		}
		refill("2")
		require.EqualValues(t, 2, scans.Load(), "first overflow scans immediately")
		refill("3")
		refill("4")
		require.EqualValues(t, 4, allocated.Load())
		require.EqualValues(t, 2, scans.Load(), "keep submitting from the FIFO during cooldown")
		time.Sleep(time.Minute)
		synctest.Wait()
		limit.SwapTempValue("5")
		time.Sleep(time.Second)
		synctest.Wait()
		require.EqualValues(t, 3, scans.Load(), "one deferred scan after the tick")

		refill("6")
		refill("7")
		require.EqualValues(t, 3, scans.Load(), "still draining the FIFO")
		refill("9")
		require.EqualValues(t, 8, allocated.Load())
		require.EqualValues(t, 4, scans.Load(), "scan once when the FIFO drains before the tick")
		for range 3 {
			limit.SwapTempValue("8")
			i.wakeInspector()
			synctest.Wait()
			refill("9")
			require.EqualValues(t, 4, scans.Load(), "an empty FIFO cannot bypass cooldown again")
		}
		time.Sleep(time.Minute)
		synctest.Wait()
		require.EqualValues(t, 5, scans.Load(), "the next tick covers all later overflows")
		time.Sleep(time.Minute)
		synctest.Wait()
		require.EqualValues(t, 5, scans.Load(), "no new overflow")
	})
}

func TestRequeuePendingIndexSegmentsAcrossChunks(t *testing.T) {
	i := NewIndexInspector(context.Background(), nil, nil, nil, nil, nil, nil, nil, nil)
	defer i.Stop()
	ids := make([]UniqueID, 2049)
	for n := range ids {
		ids[n] = UniqueID(n)
	}
	i.notifyIndexSegments(1023, 1024, 2048)
	i.requeuePendingIndexSegments(append(ids, 0, 1023, 1024)...)
	want := typeutil.NewUniqueSet(ids...)
	want.Remove(1023, 1024, 2048)
	require.Equal(t, want, i.pendingIndexSegs)
	i.notifyIndexSegments(0)
	want.Remove(0)
	require.Equal(t, want, i.pendingIndexSegs)
	require.Equal(t, []UniqueID{1023, 1024, 2048, 0}, i.peekIndexSegments(5))
}

func TestIndexStartupClaimsOverflowBeforeSnapshot(t *testing.T) {
	i, allocated := newPendingInspector(t, "1")
	interval := &Params.DataCoordCfg.TaskCheckInterval
	defer interval.SwapTempValue(interval.SwapTempValue("3600"))
	for id := int64(1); id <= 8; id++ {
		i.meta.Segments.DropSegment(id)
	}
	ids := make([]int64, maxIndexSegmentHints+1)
	for n := range ids {
		ids[n] = -int64(n + 1)
	}
	i.notifyIndexSegments(ids...)
	require.True(t, i.ready.overflow)

	var scans atomic.Int32
	snapshot, resume := make(chan struct{}), make(chan struct{})
	var original func(*IndexInspector, context.Context, ...meta.SegmentFilter) []UniqueID
	patch := mockey.Mock((*IndexInspector).getUnIndexTaskSegments).Origin(&original).To(
		func(inspector *IndexInspector, ctx context.Context, filters ...meta.SegmentFilter) []UniqueID {
			result := original(inspector, ctx, filters...)
			if inspector == i && scans.Add(1) == 1 {
				close(snapshot)
				select {
				case <-resume:
				case <-ctx.Done():
				}
			}
			return result
		}).Build()
	defer patch.UnPatch()
	i.wg.Add(1)
	go i.createIndexForSegmentLoop(i.ctx)
	defer i.Stop()
	select {
	case <-snapshot:
	case <-time.After(5 * time.Second):
		t.Fatal("startup scan did not run")
	}
	require.False(t, i.ready.overflow)
	require.Zero(t, i.ready.beforeOverflow)

	// The startup snapshot cannot see this segment. Its hint overflows
	// the same prefix and must trigger a new scan once the prefix drains.
	i.meta.Segments.SetSegment(9, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID: 9, CollectionID: 1, State: commonpb.SegmentState_Flushed, IsSorted: true,
	}})
	i.notifyIndexSegments(9)
	require.True(t, i.ready.overflow)
	close(resume)
	require.Eventually(t, func() bool {
		return i.scheduler.GetPendingTaskCount(taskcommon.Index) == 1
	}, 5*time.Second, 10*time.Millisecond)
	require.EqualValues(t, 2, scans.Load())
	require.EqualValues(t, 1, allocated.Load())
	require.False(t, i.indexMeta.IsUnIndexedSegment(1, 9))
}

func TestIndexPendingBatchChecksAndFIFO(t *testing.T) {
	for _, limit := range []string{"0", "3"} {
		t.Run("limit="+limit, func(t *testing.T) {
			i, allocated := newPendingInspector(t, limit)
			i.indexMeta.summarySource = i.meta.MetaStore
			require.True(t, i.indexMeta.UsesSegmentSummaries())
			checks := make(map[int64][][]int64)
			var original func(*IndexMeta, int64, []int64) typeutil.UniqueSet
			patch := mockey.Mock((*IndexMeta).GetUnIndexedSegmentIDsForIndexTask).Origin(&original).To(
				func(m *IndexMeta, collectionID int64, ids []int64) typeutil.UniqueSet {
					checks[collectionID] = append(checks[collectionID], ids)
					return original(m, collectionID, ids)
				}).Build()
			defer patch.UnPatch()

			order := []int64{1, 5, 2, 6, 3, 7, 4, 8}
			i.notifyIndexSegments(order...)
			i.processIndexSegments(i.ctx, false)
			if limit == "0" {
				require.Equal(t, [][]int64{{1, 2, 3, 4}, {1, 2, 3, 4}}, checks[1])
				require.Equal(t, [][]int64{{5, 6, 7, 8}, {5, 6, 7, 8}}, checks[2])
			} else {
				require.EqualValues(t, 3, allocated.Load())
				require.Equal(t, [][]int64{{1, 2, 3, 4}, {1, 2}}, checks[1])
				require.Equal(t, [][]int64{{5, 6, 7, 8}, {5}}, checks[2])
				require.Len(t, i.ready.next, 5)
				require.EqualValues(t, 6, i.ready.head)
				Params.DataCoordCfg.IndexTaskPendingLimit.SwapTempValue("8")
				i.processIndexSegments(i.ctx, false)
			}
			require.EqualValues(t, len(order), allocated.Load())
			for n, id := range order {
				build, ok := i.indexMeta.GetIndexJob(int64(n + 1))
				require.True(t, ok)
				require.Equal(t, id, build.SegmentID)
			}
			require.Empty(t, i.popIndexSegments(true))
		})
	}
}

func TestIndexPendingBatchBound(t *testing.T) {
	i, allocated := newPendingInspector(t, "0")
	ids := make([]int64, 1025)
	for n := range ids {
		ids[n] = int64(n + 100)
	}
	ids[1024] = 1
	i.notifyIndexSegments(ids...)
	i.processIndexSegments(i.ctx, false)
	require.Zero(t, allocated.Load())
	require.Len(t, i.ready.next, 1)
	i.processIndexSegments(i.ctx, false)
	require.EqualValues(t, 1, allocated.Load())
}

func TestIndexSubmissionReadsSummariesOnce(t *testing.T) {
	i, allocated := newPendingInspector(t, "0")
	i.indexMeta.summarySource = i.meta.MetaStore
	i.indexMeta.Indexes[1][11] = &model.Index{CollectionID: 1, IndexID: 11, FieldID: 102}
	var original func(*IndexMeta, int64, func(segmentIndexRecords))
	reads := 0
	patch := mockey.Mock((*IndexMeta).readSegmentIndexRecords).Origin(&original).To(
		func(m *IndexMeta, id int64, read func(segmentIndexRecords)) {
			reads++
			original(m, id, read)
		}).Build()
	defer patch.UnPatch()
	segment := i.meta.GetSegment(i.ctx, 1)
	require.NoError(t, i.createIndexesForSegment(i.ctx, segment))
	require.Equal(t, 1, reads)
	require.EqualValues(t, 2, allocated.Load())
	require.NoError(t, i.createIndexesForSegment(i.ctx, segment))
	require.Equal(t, 2, reads)
	require.EqualValues(t, 2, allocated.Load())
}

func TestIndexPendingBatchRefreshesSegments(t *testing.T) {
	i, _ := newPendingInspector(t, "0")
	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocID(mock.Anything).RunAndReturn(func(context.Context) (int64, error) {
		// While the first submission is in flight, segment 2 disappears
		// and a second hint for newly flushed segment 9 is coalesced.
		i.meta.Segments.DropSegment(2)
		i.meta.Segments.SetSegment(9, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 9, CollectionID: 1, State: commonpb.SegmentState_Flushed, IsSorted: true,
		}})
		i.notifyIndexSegments(9)
		return 1, nil
	}).Once()
	alloc.EXPECT().AllocID(mock.Anything).Return(2, nil).Once()
	alloc.EXPECT().AllocID(mock.Anything).Return(3, nil).Once()
	i.allocator = alloc

	i.notifyIndexSegments(1, 2, 9, 5)
	i.processIndexSegments(i.ctx, false)
	require.Equal(t, []int64{9}, i.peekIndexSegments(4))
	i.processIndexSegments(i.ctx, false)
	for n, id := range []int64{1, 5, 9} {
		build, ok := i.indexMeta.GetIndexJob(int64(n + 1))
		require.True(t, ok)
		require.Equal(t, id, build.SegmentID)
	}
	require.Empty(t, i.popIndexSegments(true))
}
