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
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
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
	require.Equal(t, ids, i.popIndexSegments(false))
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
	ctx := context.Background()
	var wg sync.WaitGroup
	start := make(chan struct{})
	for n := range 64 {
		wg.Go(func() {
			<-start
			seg := i.meta.GetSegment(ctx, int64(n%8+1))
			if err := i.createIndexesForSegment(ctx, seg); err != nil {
				t.Error(err)
			}
		})
	}
	close(start)
	wg.Wait()
	require.EqualValues(t, 3, allocated.Load())
	require.Equal(t, 3, i.scheduler.GetPendingTaskCount(taskcommon.Index))
	// Even concurrent attempts for the same segment must not create
	// duplicate build IDs while slots are still available.
	Params.DataCoordCfg.IndexTaskPendingLimit.SwapTempValue("100")
	i.notifyIndexSegments(1, 2, 3, 4, 5, 6, 7, 8)
	i.processIndexSegments(ctx, true)
	require.EqualValues(t, 8, allocated.Load())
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
