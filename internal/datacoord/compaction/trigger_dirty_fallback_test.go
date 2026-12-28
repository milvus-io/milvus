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
	"math"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metacache"
	metastoremocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestCompactionTriggerDirtyAndFullFallback(t *testing.T) {
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.IndexBasedCompaction.Key, "false")
	pt.Save(pt.DataCoordCfg.EnableAutoCompaction.Key, "true")
	pt.Save(pt.DataCoordCfg.MixCompactionTriggerInterval.Key, "60")
	pt.Save(pt.DataCoordCfg.CompactionFullFallbackInterval.Key, "180") // 3 batches of 2 for 6 collections
	defer func() {
		pt.Reset(pt.DataCoordCfg.IndexBasedCompaction.Key)
		pt.Reset(pt.DataCoordCfg.EnableAutoCompaction.Key)
		pt.Reset(pt.DataCoordCfg.MixCompactionTriggerInterval.Key)
		pt.Reset(pt.DataCoordCfg.CompactionFullFallbackInterval.Key)
		pt.Reset(pt.DataCoordCfg.SegmentMaxSize.Key)
	}()

	store := metacache.NewMetaStore(nil)
	segs := meta.NewSegmentsInfo(store)
	mt := &meta.Meta{MetaStore: store, Segments: segs}

	// Register 6 collections: coll 1..5 normal, coll 6 has collection TTL.
	for collID := int64(1); collID <= 6; collID++ {
		var props []*commonpb.KeyValuePair
		if collID == 6 {
			props = []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "60"}}
		}
		store.PutCollection(&meta.CollectionInfo{
			ID:         collID,
			Schema:     &schemapb.CollectionSchema{Name: "c"},
			Properties: props,
		})
		segs.SetSegment(collID*10+1, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:            collID*10 + 1,
			CollectionID:  collID,
			PartitionID:   collID * 100,
			InsertChannel: "ch-1",
			State:         commonpb.SegmentState_Flushed,
			Level:         datapb.SegmentLevel_L1,
			IsSorted:      true,
			NumOfRows:     100,
		}))
	}

	var mu sync.Mutex
	visited := make([]int64, 0)
	resetVisited := func() {
		mu.Lock()
		visited = visited[:0]
		mu.Unlock()
	}
	getVisited := func() []int64 {
		mu.Lock()
		defer mu.Unlock()
		return append([]int64(nil), visited...)
	}

	handler := newFuncHandler(t, func(_ context.Context, collID UniqueID) (*meta.CollectionInfo, error) {
		mu.Lock()
		visited = append(visited, collID)
		mu.Unlock()
		coll := mt.GetCollection(collID)
		return coll, nil
	})
	im := &index.IndexMeta{
		Indexes:        make(map[UniqueID]map[UniqueID]*model.Index),
		SegmentIndexes: typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
	}
	_, alloc := newIncrementingRootCoordAllocator(t)
	tr := NewCompactionTrigger(mt, im, &recordingInspector{}, alloc, handler, index.NewTestVersionManager())
	tr.fallbackMinBatch = 2 // force small batches for deterministic multi-tick testing

	// 1. Periodic batched fallback is always active: cursor smoothly covers all 6 collections across 3 ticks.
	seenFallback := typeutil.NewUniqueSet()
	for i := 0; i < 3; i++ {
		resetVisited()
		require.NoError(t, tr.handleSignal(NewCompactionSignal()))
		v := getVisited()
		assert.Contains(t, v, int64(6), "TTL collection must be inspected on every global tick")
		assert.LessOrEqual(t, len(v), 3, "each tick scans only a bounded fallback batch plus TTL collection")
		seenFallback.Insert(v...)
	}
	assert.ElementsMatch(t, []int64{1, 2, 3, 4, 5, 6}, seenFallback.Collect())
	assert.Equal(t, 0, tr.fallbackCursor)

	// 2. Marking collection 5 dirty via segment publish prioritizes it immediately on next tick
	// even though fallback batch 1 is [1, 2].
	segs.SetSegment(52, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            52,
		CollectionID:  5,
		PartitionID:   500,
		InsertChannel: "ch-1",
		State:         commonpb.SegmentState_Flushed,
		Level:         datapb.SegmentLevel_L1,
		IsSorted:      true,
		NumOfRows:     100,
	}))
	resetVisited()
	require.NoError(t, tr.handleSignal(NewCompactionSignal()))
	v := getVisited()
	require.NotEmpty(t, v)
	assert.Equal(t, int64(5), v[0], "dirty collection must be inspected ahead of TTL and fallback batch")
	assert.ElementsMatch(t, []int64{1, 2, 5, 6}, v)

	// Next global tick without new changes inspects only TTL (6) and fallback batch 2 ([3, 4]).
	resetVisited()
	require.NoError(t, tr.handleSignal(NewCompactionSignal()))
	assert.ElementsMatch(t, []int64{3, 4, 6}, getVisited())

	// 3. Manual / single-collection signal (collectionID > 0) always bypasses dirty/fallback filter.
	resetVisited()
	require.NoError(t, tr.handleSignal(NewCompactionSignal().WithCollectionID(3).WithIsForce(true)))
	assert.ElementsMatch(t, []int64{3}, getVisited())

	// 4. Segment SetIsCompacting(..., false) marks already-passed collection 1 dirty immediately,
	// whereas SetIsCompacting(..., true) does not.
	segs.SetIsCompacting(11, true)
	resetVisited()
	require.NoError(t, tr.handleSignal(NewCompactionSignal()))
	assert.ElementsMatch(t, []int64{5, 6}, getVisited(), "batch 3 completes sweep without re-visiting coll 1")
	assert.Equal(t, 0, tr.fallbackCursor)

	// Advance cursor past batch 1 ([1, 2]) so coll 1 is no longer in the next fallback batch.
	resetVisited()
	require.NoError(t, tr.handleSignal(NewCompactionSignal()))
	assert.ElementsMatch(t, []int64{1, 2, 6}, getVisited())
	assert.Equal(t, 2, tr.fallbackCursor)

	segs.SetIsCompacting(11, false)
	resetVisited()
	require.NoError(t, tr.handleSignal(NewCompactionSignal()))
	assert.ElementsMatch(t, []int64{1, 3, 4, 6}, getVisited(), "SetIsCompacting(false) must wake coll 1 immediately")
	assert.Equal(t, 4, tr.fallbackCursor)

	// 5. Dynamic compaction config change resets fallback cursor to restart from batch 1 ([1, 2])
	// instead of continuing to batch 3 ([5, 6]).
	pt.Save(pt.DataCoordCfg.SegmentMaxSize.Key, "2048")
	resetVisited()
	require.NoError(t, tr.handleSignal(NewCompactionSignal()))
	assert.ElementsMatch(t, []int64{1, 2, 6}, getVisited(), "config change must restart fallback sweep from batch 1")
	assert.Equal(t, 2, tr.fallbackCursor)

	seenAcrossConfigPass := typeutil.NewUniqueSet(getVisited()...)
	for i := 0; i < 2; i++ {
		resetVisited()
		require.NoError(t, tr.handleSignal(NewCompactionSignal()))
		seenAcrossConfigPass.Insert(getVisited()...)
	}
	assert.ElementsMatch(t, []int64{1, 2, 3, 4, 5, 6}, seenAcrossConfigPass.Collect())
	assert.Equal(t, 0, tr.fallbackCursor)
}

func TestCompactionTriggerFallbackPicksUpQuiescentCollection(t *testing.T) {
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.IndexBasedCompaction.Key, "false")
	pt.Save(pt.DataCoordCfg.EnableAutoCompaction.Key, "true")
	pt.Save(pt.DataCoordCfg.EnableCompaction.Key, "true")
	pt.Save(pt.DataCoordCfg.MixCompactionTriggerInterval.Key, "60")
	pt.Save(pt.DataCoordCfg.CompactionFullFallbackInterval.Key, "180") // 3 batches of 2 for 6 collections
	defer func() {
		pt.Reset(pt.DataCoordCfg.IndexBasedCompaction.Key)
		pt.Reset(pt.DataCoordCfg.EnableAutoCompaction.Key)
		pt.Reset(pt.DataCoordCfg.EnableCompaction.Key)
		pt.Reset(pt.DataCoordCfg.MixCompactionTriggerInterval.Key)
		pt.Reset(pt.DataCoordCfg.CompactionFullFallbackInterval.Key)
	}()

	setup := func(t *testing.T) (*compactionTrigger, *recordingInspector, int64) {
		t.Helper()
		const targetCollID int64 = 6
		store := metacache.NewMetaStore(nil)
		segs := meta.NewSegmentsInfo(store)
		mt := &meta.Meta{MetaStore: store, Segments: segs}
		for collID := int64(1); collID <= 6; collID++ {
			store.PutCollection(&meta.CollectionInfo{
				ID:     collID,
				State:  etcdpb.CollectionState_CollectionCreated,
				Schema: &schemapb.CollectionSchema{Name: "c"},
			})
		}
		// Pre-populate compactable segments on coll 6 BEFORE creating compactionTrigger
		// (simulates restart-ready segments with no post-start dirty notification).
		for segID := int64(600); segID < 612; segID++ {
			segs.SetSegment(segID, meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID:            segID,
				CollectionID:  targetCollID,
				PartitionID:   60,
				InsertChannel: "ch-6",
				State:         commonpb.SegmentState_Flushed,
				Level:         datapb.SegmentLevel_L1,
				IsSorted:      true,
				NumOfRows:     100,
				MaxRowNum:     100000,
				Binlogs: []*datapb.FieldBinlog{
					{Binlogs: []*datapb.Binlog{{EntriesNum: 100, LogPath: "p", LogSize: 1024, MemorySize: 1024}}},
				},
			}))
		}
		handler := newFuncHandler(t, func(_ context.Context, collID UniqueID) (*meta.CollectionInfo, error) {
			return mt.GetCollection(collID), nil
		})
		insp := &recordingInspector{}
		_, alloc := newIncrementingRootCoordAllocator(t)
		tr := NewCompactionTrigger(mt, nil, insp, alloc, handler, index.NewTestVersionManager())
		tr.fallbackMinBatch = 2
		return tr, insp, targetCollID
	}

	t.Run("picks up restart-ready non-dirty collection via periodic fallback", func(t *testing.T) {
		tr, insp, targetCollID := setup(t)

		// Tick 1 ([1, 2]) and Tick 2 ([3, 4]) do not reach quiescent coll 6.
		require.NoError(t, tr.handleSignal(NewCompactionSignal()))
		require.NoError(t, tr.handleSignal(NewCompactionSignal()))
		insp.mu.Lock()
		assert.Empty(t, insp.tasks)
		insp.mu.Unlock()

		// Tick 3 ([5, 6]) automatically picks up quiescent coll 6 and enqueues compaction.
		require.NoError(t, tr.handleSignal(NewCompactionSignal()))
		insp.mu.Lock()
		tasks := append([]*datapb.CompactionTask(nil), insp.tasks...)
		insp.mu.Unlock()
		require.NotEmpty(t, tasks, "periodic fallback must pick up restart-ready quiescent collection")
		assert.Equal(t, targetCollID, tasks[0].GetCollectionID())
	})

	t.Run("picks up quiescent collection after snapshot protection expires without segment mutation", func(t *testing.T) {
		tr, insp, targetCollID := setup(t)

		pendingSnapshot := true
		defer mockey.Mock(broadcast.HasPendingBroadcast).To(func(collectionID int64, types ...message.MessageType) bool {
			return pendingSnapshot && collectionID == targetCollID && slices.Contains(types, message.MessageTypeCreateSnapshot)
		}).Build().UnPatch()

		// Tick 1: coll 6 is dirty while snapshot is pending -> deferred and dirty flag is consumed.
		tr.MarkCollectionDirty(targetCollID)
		require.NoError(t, tr.handleSignal(NewCompactionSignal()))
		insp.mu.Lock()
		assert.Empty(t, insp.tasks, "pending snapshot must defer compaction on tick 1")
		insp.mu.Unlock()

		// Snapshot protection clears without any segment mutation (coll 6 stays clean/quiescent).
		pendingSnapshot = false

		// Tick 2 ([3, 4]) does not visit coll 6 yet.
		require.NoError(t, tr.handleSignal(NewCompactionSignal()))
		insp.mu.Lock()
		assert.Empty(t, insp.tasks)
		insp.mu.Unlock()

		// Tick 3 ([5, 6]) reaches coll 6 via always-on periodic fallback and enqueues compaction.
		require.NoError(t, tr.handleSignal(NewCompactionSignal()))
		insp.mu.Lock()
		tasks := append([]*datapb.CompactionTask(nil), insp.tasks...)
		insp.mu.Unlock()
		require.NotEmpty(t, tasks, "periodic fallback must pick up quiescent collection after snapshot protection expires")
		assert.Equal(t, targetCollID, tasks[0].GetCollectionID())
	})
}

func TestCompactionTriggerFallbackIntervalNonPositiveAndDynamic(t *testing.T) {
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.MixCompactionTriggerInterval.Key, "60")
	defer func() {
		pt.Reset(pt.DataCoordCfg.MixCompactionTriggerInterval.Key)
		pt.Reset(pt.DataCoordCfg.CompactionFullFallbackInterval.Key)
	}()

	store := metacache.NewMetaStore(nil)
	segs := meta.NewSegmentsInfo(store)
	mt := &meta.Meta{MetaStore: store, Segments: segs}
	for collID := int64(1); collID <= 60; collID++ {
		store.PutCollection(&meta.CollectionInfo{
			ID:     collID,
			State:  etcdpb.CollectionState_CollectionCreated,
			Schema: &schemapb.CollectionSchema{Name: "c"},
		})
	}
	_, alloc := newIncrementingRootCoordAllocator(t)

	// Non-positive fallback intervals (0 and negative) must safely fall back to the default (1800s -> 30 batches of 2)
	// rather than scanning all 60 collections in one tick or panicking.
	for _, rawVal := range []string{"1800", "0", "-60"} {
		pt.Save(pt.DataCoordCfg.CompactionFullFallbackInterval.Key, rawVal)
		tr := NewCompactionTrigger(mt, nil, &recordingInspector{}, alloc, nil, index.NewTestVersionManager())
		tr.fallbackMinBatch = 1
		batch, start, end, legacy := tr.peekFallbackBatch()
		assert.False(t, legacy, "interval=%s", rawVal)
		assert.Equal(t, 0, start, "interval=%s", rawVal)
		assert.Equal(t, 2, end, "interval=%s must fall back to 1800s (30 batches of 2 for 60 collections)", rawVal)
		assert.Equal(t, []UniqueID{1, 2}, batch, "interval=%s", rawVal)
	}

	// Dynamic interval update takes effect on the next tick without losing cursor progress.
	pt.Save(pt.DataCoordCfg.CompactionFullFallbackInterval.Key, "1800")
	tr := NewCompactionTrigger(mt, nil, &recordingInspector{}, alloc, nil, index.NewTestVersionManager())
	tr.fallbackMinBatch = 1
	plan1 := tr.selectGlobalTargetCollections()
	assert.Len(t, plan1.targets, 2)
	processed1 := map[UniqueID]struct{}{1: {}, 2: {}}
	tr.commitFallbackProgress(&plan1, processed1)
	assert.Equal(t, 2, tr.fallbackCursor)

	// Tighten interval dynamically from 1800s (30 batches) to 300s (5 batches -> batch size 12).
	pt.Save(pt.DataCoordCfg.CompactionFullFallbackInterval.Key, "300")
	plan2 := tr.selectGlobalTargetCollections()
	assert.Equal(t, 2, plan2.fallbackStart)
	assert.Equal(t, 14, plan2.fallbackEnd)
	assert.Len(t, plan2.targets, 12)
	processed2 := make(map[UniqueID]struct{}, len(plan2.targets))
	for _, id := range plan2.targets {
		processed2[id] = struct{}{}
	}
	tr.commitFallbackProgress(&plan2, processed2)
	assert.Equal(t, 14, tr.fallbackCursor)

	// Tighten interval to 60s (1 batch) -> sweeps all remaining 46 collections and resets cursor.
	pt.Save(pt.DataCoordCfg.CompactionFullFallbackInterval.Key, "60")
	plan3 := tr.selectGlobalTargetCollections()
	assert.Equal(t, 14, plan3.fallbackStart)
	assert.Equal(t, 60, plan3.fallbackEnd)
	assert.Len(t, plan3.targets, 46)
	processed3 := make(map[UniqueID]struct{}, len(plan3.targets))
	for _, id := range plan3.targets {
		processed3[id] = struct{}{}
	}
	tr.commitFallbackProgress(&plan3, processed3)
	assert.Equal(t, 0, tr.fallbackCursor)
	assert.Nil(t, tr.fallbackIDs)

	// Non-positive fallbackMinBatch safely falls back to defaultCompactionFallbackMinBatch (64).
	for collID := int64(61); collID <= 100; collID++ {
		store.PutCollection(&meta.CollectionInfo{
			ID:     collID,
			State:  etcdpb.CollectionState_CollectionCreated,
			Schema: &schemapb.CollectionSchema{Name: "c"},
		})
	}
	pt.Save(pt.DataCoordCfg.CompactionFullFallbackInterval.Key, "3600") // 60 batches -> 2 per batch < default min 64
	trMin := NewCompactionTrigger(mt, nil, &recordingInspector{}, alloc, nil, index.NewTestVersionManager())
	trMin.fallbackMinBatch = 0
	batch, start, end, legacy := trMin.peekFallbackBatch()
	assert.False(t, legacy)
	assert.Equal(t, 0, start)
	assert.Equal(t, defaultCompactionFallbackMinBatch, end)
	assert.Len(t, batch, defaultCompactionFallbackMinBatch)
}

func TestCompactionTriggerSkipsAutoCompactionDisabledBeforeIndexFilter(t *testing.T) {
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.IndexBasedCompaction.Key, "true")
	defer func() {
		pt.Reset(pt.DataCoordCfg.IndexBasedCompaction.Key)
	}()

	store := metacache.NewMetaStore(nil)
	segs := meta.NewSegmentsInfo(store)
	mt := &meta.Meta{MetaStore: store, Segments: segs}
	store.PutCollection(&meta.CollectionInfo{
		ID:     1,
		Schema: &schemapb.CollectionSchema{Name: "disabled_coll"},
		Properties: []*commonpb.KeyValuePair{
			{Key: common.CollectionAutoCompactionKey, Value: "false"},
		},
	})
	segs.SetSegment(10, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            10,
		CollectionID:  1,
		PartitionID:   100,
		InsertChannel: "ch-1",
		State:         commonpb.SegmentState_Flushed,
		Level:         datapb.SegmentLevel_L1,
		IsSorted:      true,
	}))

	getCollCalls := 0
	handler := newFuncHandler(t, func(_ context.Context, collID UniqueID) (*meta.CollectionInfo, error) {
		getCollCalls++
		return mt.GetCollection(collID), nil
	})
	_, alloc := newIncrementingRootCoordAllocator(t)
	tr := NewCompactionTrigger(mt, nil, &recordingInspector{}, alloc, handler, index.NewTestVersionManager())

	// If FilterInIndexedSegments ran before IsCollectionAutoCompactionEnabled, it would panic on nil indexMeta
	// or call handler.GetCollection twice. Now it checks auto compaction first and returns cleanly with 1 call.
	require.NoError(t, tr.handleSignal(NewCompactionSignal()))
	assert.Equal(t, 1, getCollCalls)
}

type dynamicFullInspector struct {
	recordingInspector
	fullFn func() bool
}

func (d *dynamicFullInspector) isFull() bool {
	if d.fullFn != nil {
		return d.fullFn()
	}
	return false
}

func TestCompactionTriggerFallbackCursorPreservedOnEarlyInterrupt(t *testing.T) {
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.IndexBasedCompaction.Key, "false")
	pt.Save(pt.DataCoordCfg.EnableAutoCompaction.Key, "true")
	pt.Save(pt.DataCoordCfg.MixCompactionTriggerInterval.Key, "60")
	pt.Save(pt.DataCoordCfg.CompactionFullFallbackInterval.Key, "60")
	defer func() {
		pt.Reset(pt.DataCoordCfg.IndexBasedCompaction.Key)
		pt.Reset(pt.DataCoordCfg.EnableAutoCompaction.Key)
		pt.Reset(pt.DataCoordCfg.MixCompactionTriggerInterval.Key)
		pt.Reset(pt.DataCoordCfg.CompactionFullFallbackInterval.Key)
		pt.Reset(pt.DataCoordCfg.SegmentMaxSize.Key)
	}()

	store := metacache.NewMetaStore(nil)
	segs := meta.NewSegmentsInfo(store)
	mt := &meta.Meta{MetaStore: store, Segments: segs}
	for collID := int64(1); collID <= 4; collID++ {
		store.PutCollection(&meta.CollectionInfo{
			ID:     collID,
			Schema: &schemapb.CollectionSchema{Name: "coll"},
		})
	}

	var visited []int64
	handler := newFuncHandler(t, func(_ context.Context, collID UniqueID) (*meta.CollectionInfo, error) {
		visited = append(visited, collID)
		return mt.GetCollection(collID), nil
	})
	_, alloc := newIncrementingRootCoordAllocator(t)

	// Allow processing 2 collections, then report inspectorFull() == true on the 3rd.
	fullChecks := 0
	insp := &dynamicFullInspector{
		fullFn: func() bool {
			fullChecks++
			// Check 1 is top-level inspectorFull(); checks 2 & 3 allow coll 1 & 2; check 4 stops before coll 3.
			return fullChecks >= 4
		},
	}

	tr := NewCompactionTrigger(mt, nil, insp, alloc, handler, index.NewTestVersionManager())
	tr.fallbackMinBatch = 4

	// Trigger a fallback sweep and interrupt mid-batch when inspector reports full.
	pt.Save(pt.DataCoordCfg.SegmentMaxSize.Key, "2048")
	require.NoError(t, tr.handleSignal(NewCompactionSignal()))
	assert.Equal(t, []int64{1, 2}, visited, "first tick should stop cleanly after 2 collections")
	assert.Equal(t, 2, tr.fallbackCursor, "fallbackCursor must only advance past processed collections")

	// Next tick with inspector available must resume at coll 3 & 4 and then complete the sweep.
	insp.fullFn = func() bool { return false }
	visited = nil
	require.NoError(t, tr.handleSignal(NewCompactionSignal()))
	assert.Equal(t, []int64{3, 4}, visited, "second tick must resume unprocessed fallback collections without skipping")
	assert.Equal(t, 0, tr.fallbackCursor)
	assert.Nil(t, tr.fallbackIDs)

	// Second early-interrupt scenario: context cancellation mid-batch must preserve fallbackCursor
	// and commit only the contiguous prefix processed before cancellation.
	ctxVisited := make([]int64, 0, 4)
	var trCtx *compactionTrigger
	ctxHandler := newFuncHandler(t, func(_ context.Context, collID UniqueID) (*meta.CollectionInfo, error) {
		ctxVisited = append(ctxVisited, collID)
		if len(ctxVisited) == 2 {
			// Cancel trigger lifecycle context mid-tick after processing 2 collections.
			trCtx.cancel()
		}
		return mt.GetCollection(collID), nil
	})
	trCtx = NewCompactionTrigger(mt, nil, &recordingInspector{}, alloc, ctxHandler, index.NewTestVersionManager())
	trCtx.fallbackMinBatch = 4
	trCtx.MarkCollectionDirty(4) // processed first (dirty prioritized)
	pt.Save(pt.DataCoordCfg.SegmentMaxSize.Key, "4096")

	err := trCtx.handleSignal(NewCompactionSignal())
	require.ErrorIs(t, err, context.Canceled)
	assert.Len(t, ctxVisited, 2)
	assert.Equal(t, 1, trCtx.fallbackCursor, "fallbackCursor must commit only the contiguous prefix processed before cancel")
}

func TestCompactionTriggerRestoresDirtyOnTransientErrors(t *testing.T) {
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.IndexBasedCompaction.Key, "false")
	pt.Save(pt.DataCoordCfg.EnableAutoCompaction.Key, "true")
	defer func() {
		pt.Reset(pt.DataCoordCfg.IndexBasedCompaction.Key)
		pt.Reset(pt.DataCoordCfg.EnableAutoCompaction.Key)
	}()

	t.Run("transient getCollection failure restores dirty collection while ErrCollectionNotFound does not", func(t *testing.T) {
		store := metacache.NewMetaStore(nil)
		segs := meta.NewSegmentsInfo(store)
		mt := &meta.Meta{MetaStore: store, Segments: segs}
		store.PutCollection(&meta.CollectionInfo{ID: 1, Schema: &schemapb.CollectionSchema{Name: "c1"}})
		store.PutCollection(&meta.CollectionInfo{ID: 2, Schema: &schemapb.CollectionSchema{Name: "c2"}})

		failTransient := true
		handler := newFuncHandler(t, func(_ context.Context, collID UniqueID) (*meta.CollectionInfo, error) {
			if collID == 1 && failTransient {
				return nil, errors.New("temporary RPC timeout")
			}
			if collID == 2 {
				return nil, merr.WrapErrCollectionNotFound(2)
			}
			return mt.GetCollection(collID), nil
		})
		_, alloc := newIncrementingRootCoordAllocator(t)
		tr := NewCompactionTrigger(mt, nil, &recordingInspector{}, alloc, handler, index.NewTestVersionManager())
		tr.MarkCollectionDirty(1)
		tr.MarkCollectionDirty(2)

		require.NoError(t, tr.handleSignal(NewCompactionSignal()))
		tr.dirtyMu.Lock()
		_, has1 := tr.dirtyColls[1]
		_, has2 := tr.dirtyColls[2]
		tr.dirtyMu.Unlock()
		assert.True(t, has1, "dirty collection must be restored on transient getCollection error")
		assert.False(t, has2, "dropped collection (ErrCollectionNotFound) must not be re-dirtied forever")
	})

	t.Run("non-context planAndEnqueueGroup error restores remaining dirty collections", func(t *testing.T) {
		store := metacache.NewMetaStore(nil)
		segs := meta.NewSegmentsInfo(store)
		mt := &meta.Meta{MetaStore: store, Segments: segs}
		schema := &schemapb.CollectionSchema{Name: "c1"}
		store.PutCollection(&meta.CollectionInfo{ID: 1, Schema: schema})
		// Add enough small flushed sorted segments to force a mix compaction plan and hit AllocID.
		for segID := int64(1); segID <= 12; segID++ {
			segs.SetSegment(segID, meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID:            segID,
				CollectionID:  1,
				PartitionID:   10,
				InsertChannel: "ch-1",
				State:         commonpb.SegmentState_Flushed,
				Level:         datapb.SegmentLevel_L1,
				IsSorted:      true,
				NumOfRows:     100,
				MaxRowNum:     100000,
				Binlogs: []*datapb.FieldBinlog{
					{Binlogs: []*datapb.Binlog{{EntriesNum: 100, LogPath: "p", LogSize: 1024, MemorySize: 1024}}},
				},
			}))
		}

		handler := newFuncHandler(t, func(_ context.Context, collID UniqueID) (*meta.CollectionInfo, error) {
			return mt.GetCollection(collID), nil
		})
		failAlloc := allocator.NewMockAllocator(t)
		failAlloc.EXPECT().AllocN(mock.Anything).Return(int64(0), int64(0), errors.New("id allocator unavailable")).Once()

		tr := NewCompactionTrigger(mt, nil, &recordingInspector{}, failAlloc, handler, index.NewTestVersionManager())
		tr.MarkCollectionDirty(1)

		err := tr.handleSignal(NewCompactionSignal())
		require.Error(t, err)
		tr.dirtyMu.Lock()
		_, has1 := tr.dirtyColls[1]
		tr.dirtyMu.Unlock()
		assert.True(t, has1, "dirty collection must be restored when planAndEnqueueGroup returns non-context error")
	})
}

func TestCompactionTriggerFallbackIntervalMaxInt64NoOverflow(t *testing.T) {
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.MixCompactionTriggerInterval.Key, "60")
	defer func() {
		pt.Reset(pt.DataCoordCfg.MixCompactionTriggerInterval.Key)
		pt.Reset(pt.DataCoordCfg.CompactionFullFallbackInterval.Key)
	}()

	store := metacache.NewMetaStore(nil)
	segs := meta.NewSegmentsInfo(store)
	mt := &meta.Meta{MetaStore: store, Segments: segs}
	for collID := int64(1); collID <= 5; collID++ {
		store.PutCollection(&meta.CollectionInfo{ID: collID, Schema: &schemapb.CollectionSchema{Name: "c"}})
	}
	_, alloc := newIncrementingRootCoordAllocator(t)

	// Case 1: max positive time.Duration in seconds (~292 years), where old
	// (fallbackInterval + tickInterval - 1) / tickInterval overflowed int64 and divided by zero.
	maxDurSeconds := math.MaxInt64 / int64(1e9)
	pt.Save(pt.DataCoordCfg.CompactionFullFallbackInterval.Key, strconv.FormatInt(maxDurSeconds, 10))
	tr := NewCompactionTrigger(mt, nil, &recordingInspector{}, alloc, nil, index.NewTestVersionManager())
	tr.fallbackMinBatch = 1
	require.NotPanics(t, func() {
		batch, start, end, legacy := tr.peekFallbackBatch()
		assert.False(t, legacy)
		assert.Equal(t, 0, start)
		assert.Equal(t, 1, end)
		assert.Equal(t, []UniqueID{1}, batch)
	})

	// Case 2: raw math.MaxInt64 seconds (wraps to negative inside GetAsDuration) falls back
	// safely to the positive default (1800s) and never panics.
	pt.Save(pt.DataCoordCfg.CompactionFullFallbackInterval.Key, strconv.FormatInt(math.MaxInt64, 10))
	tr2 := NewCompactionTrigger(mt, nil, &recordingInspector{}, alloc, nil, index.NewTestVersionManager())
	tr2.fallbackMinBatch = 1
	require.NotPanics(t, func() {
		batch, start, end, legacy := tr2.peekFallbackBatch()
		assert.False(t, legacy)
		assert.Equal(t, 0, start)
		assert.Equal(t, 1, end)
		assert.Equal(t, []UniqueID{1}, batch)
	})
}

func TestCompactionTriggerCrossBatchDeletedCollectionsSkipGetCollection(t *testing.T) {
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.IndexBasedCompaction.Key, "false")
	pt.Save(pt.DataCoordCfg.EnableAutoCompaction.Key, "true")
	pt.Save(pt.DataCoordCfg.EnableCompaction.Key, "true")
	pt.Save(pt.DataCoordCfg.MixCompactionTriggerInterval.Key, "60")
	pt.Save(pt.DataCoordCfg.CompactionFullFallbackInterval.Key, "180") // 3 batches of 2 for 6 collections
	defer func() {
		pt.Reset(pt.DataCoordCfg.IndexBasedCompaction.Key)
		pt.Reset(pt.DataCoordCfg.EnableAutoCompaction.Key)
		pt.Reset(pt.DataCoordCfg.EnableCompaction.Key)
		pt.Reset(pt.DataCoordCfg.MixCompactionTriggerInterval.Key)
		pt.Reset(pt.DataCoordCfg.CompactionFullFallbackInterval.Key)
	}()

	store := metacache.NewMetaStore(nil)
	segs := meta.NewSegmentsInfo(store)
	mt := &meta.Meta{MetaStore: store, Segments: segs}
	for collID := int64(1); collID <= 6; collID++ {
		store.PutCollection(&meta.CollectionInfo{
			ID:     collID,
			State:  etcdpb.CollectionState_CollectionCreated,
			Schema: &schemapb.CollectionSchema{Name: "c"},
		})
	}
	// Populate collection 6 with enough small sorted L1 segments to enqueue a mix compaction task.
	for segID := int64(600); segID < 612; segID++ {
		segs.SetSegment(segID, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:            segID,
			CollectionID:  6,
			PartitionID:   60,
			InsertChannel: "ch-6",
			State:         commonpb.SegmentState_Flushed,
			Level:         datapb.SegmentLevel_L1,
			IsSorted:      true,
			NumOfRows:     100,
			MaxRowNum:     100000,
			Binlogs: []*datapb.FieldBinlog{
				{Binlogs: []*datapb.Binlog{{EntriesNum: 100, LogPath: "p", LogSize: 1024, MemorySize: 1024}}},
			},
		}))
	}

	var mu sync.Mutex
	getCollCalls := make([]int64, 0)
	resetCalls := func() {
		mu.Lock()
		getCollCalls = getCollCalls[:0]
		mu.Unlock()
	}
	snapshotCalls := func() []int64 {
		mu.Lock()
		defer mu.Unlock()
		return append([]int64(nil), getCollCalls...)
	}

	var failPrepColl2 bool
	handler := newFuncHandler(t, func(_ context.Context, collID UniqueID) (*meta.CollectionInfo, error) {
		mu.Lock()
		getCollCalls = append(getCollCalls, collID)
		fail2 := failPrepColl2
		mu.Unlock()
		if collID == 2 && fail2 {
			return nil, errors.New("schema preparation not ready")
		}
		coll := mt.GetCollection(collID)
		if coll == nil {
			// Simulate ServerHandler.GetCollection retry failure if mistakenly called for a deleted ID.
			return nil, merr.WrapErrCollectionNotFound(collID)
		}
		return coll, nil
	})
	insp := &recordingInspector{}
	_, alloc := newIncrementingRootCoordAllocator(t)
	tr := NewCompactionTrigger(mt, nil, insp, alloc, handler, index.NewTestVersionManager())
	tr.fallbackMinBatch = 2

	// Tick 1: processes batch 1 ([1, 2]) and caches fallbackIDs [1..6], cursor advances to 2.
	resetCalls()
	require.NoError(t, tr.handleSignal(NewCompactionSignal()))
	assert.Equal(t, []int64{1, 2}, snapshotCalls())
	assert.Equal(t, 2, tr.fallbackCursor)

	// Delete collections 3 & 4 and mark collection 5 Dropping between batches.
	store.RemoveCollection(3)
	store.RemoveCollection(4)
	store.PutCollection(&meta.CollectionInfo{
		ID:     5,
		State:  etcdpb.CollectionState_CollectionDropping,
		Schema: &schemapb.CollectionSchema{Name: "c"},
	})

	// Tick 2: batch 2 ([3, 4]) must skip both deleted IDs without calling handler.GetCollection,
	// while advancing fallbackCursor to 4.
	resetCalls()
	require.NoError(t, tr.handleSignal(NewCompactionSignal()))
	assert.Empty(t, snapshotCalls(), "deleted collections must not invoke handler.GetCollection")
	assert.Equal(t, 4, tr.fallbackCursor)

	// Tick 3: batch 3 ([5, 6]) must skip Dropping collection 5 without calling handler.GetCollection,
	// inspect live collection 6, enqueue compaction, and finish the sweep.
	resetCalls()
	require.NoError(t, tr.handleSignal(NewCompactionSignal()))
	assert.Equal(t, []int64{6}, snapshotCalls(), "dropping collection 5 must be skipped while live collection 6 is scheduled")
	assert.Equal(t, 0, tr.fallbackCursor)
	assert.Nil(t, tr.fallbackIDs)
	insp.mu.Lock()
	assert.NotEmpty(t, insp.tasks, "live collection 6 must still enqueue compaction")
	insp.mu.Unlock()

	// Real preparation error on a live Created collection still invokes handler.GetCollection
	// and restores its dirty mark.
	mu.Lock()
	failPrepColl2 = true
	mu.Unlock()
	tr.MarkCollectionDirty(2)
	resetCalls()
	require.NoError(t, tr.handleSignal(NewCompactionSignal()))
	assert.Contains(t, snapshotCalls(), int64(2))
	tr.dirtyMu.Lock()
	_, coll2StillDirty := tr.dirtyColls[2]
	tr.dirtyMu.Unlock()
	assert.True(t, coll2StillDirty, "real preparation error on live Created collection must keep dirty mark")

	// End-to-end work() loop check:
	// - Batch 1 covers live collections [1..20].
	// - Batch 2 covers 19 deleted collections [100..118] plus live collection [200].
	// - Assert EVERY deleted ID in Batch 2 has zero handler.GetCollection calls.
	// - Use a barrier inside Batch 2 so a manual compaction signal for live collection 1
	//   is confirmed queued on manualSignals WHILE the global scan is actively executing,
	//   and verify the manual task is enqueued with the exact triggerID.
	pt.Save(pt.DataCoordCfg.CompactionFullFallbackInterval.Key, "120") // 2 batches of 20 for 40 collections
	liveStore := metacache.NewMetaStore(nil)
	liveSegs := meta.NewSegmentsInfo(liveStore)
	liveMeta := &meta.Meta{MetaStore: liveStore, Segments: liveSegs}
	addCompactableSegments := func(segsInfo *meta.SegmentsInfo, collID, segBase int64) {
		for i := int64(0); i < 12; i++ {
			segsInfo.SetSegment(segBase+i, meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID:            segBase + i,
				CollectionID:  collID,
				PartitionID:   collID * 10,
				InsertChannel: "ch-" + strconv.FormatInt(collID, 10),
				State:         commonpb.SegmentState_Flushed,
				Level:         datapb.SegmentLevel_L1,
				IsSorted:      true,
				NumOfRows:     100,
				MaxRowNum:     100000,
				Binlogs: []*datapb.FieldBinlog{
					{Binlogs: []*datapb.Binlog{{EntriesNum: 100, LogPath: "p", LogSize: 1024, MemorySize: 1024}}},
				},
			}))
		}
	}
	for collID := int64(1); collID <= 20; collID++ {
		liveStore.PutCollection(&meta.CollectionInfo{
			ID:     collID,
			State:  etcdpb.CollectionState_CollectionCreated,
			Schema: &schemapb.CollectionSchema{Name: "c"},
		})
	}
	for collID := int64(100); collID <= 118; collID++ {
		liveStore.PutCollection(&meta.CollectionInfo{
			ID:     collID,
			State:  etcdpb.CollectionState_CollectionCreated,
			Schema: &schemapb.CollectionSchema{Name: "c"},
		})
	}
	liveStore.PutCollection(&meta.CollectionInfo{
		ID:     200,
		State:  etcdpb.CollectionState_CollectionCreated,
		Schema: &schemapb.CollectionSchema{Name: "c"},
	})
	addCompactableSegments(liveSegs, 1, 10000)

	var liveMu sync.Mutex
	liveCalls := make([]int64, 0)
	inBatch2Live := make(chan struct{})
	releaseBatch2Live := make(chan struct{})
	var blockOn200Once sync.Once
	liveHandler := newFuncHandler(t, func(_ context.Context, collID UniqueID) (*meta.CollectionInfo, error) {
		liveMu.Lock()
		liveCalls = append(liveCalls, collID)
		liveMu.Unlock()
		if collID == 200 {
			blockOn200Once.Do(func() {
				close(inBatch2Live)
				<-releaseBatch2Live
			})
		}
		coll := liveMeta.GetCollection(collID)
		if coll == nil {
			return nil, merr.WrapErrCollectionNotFound(collID)
		}
		return coll, nil
	})
	liveInsp := &recordingInspector{}
	trLive := NewCompactionTrigger(liveMeta, nil, liveInsp, alloc, liveHandler, index.NewTestVersionManager())
	trLive.fallbackMinBatch = 20
	trLive.Start()
	defer trLive.Stop()

	// Seed fallbackIDs [1..20, 100..118, 200] with Batch 1 ([1..20]).
	_, err := trLive.TriggerCompaction(context.Background(), NewCompactionSignal().WithWaitResult(true))
	require.NoError(t, err)

	// Delete ALL 19 collections in Batch 2 ([100..118]) before Batch 2 executes.
	for collID := int64(100); collID <= 118; collID++ {
		liveStore.RemoveCollection(collID)
	}
	liveMu.Lock()
	liveCalls = liveCalls[:0]
	liveMu.Unlock()

	// Launch Batch 2 global scan; it will skip all 19 deleted IDs and block on live coll 200.
	globalDone := make(chan error, 1)
	go func() {
		_, gErr := trLive.TriggerCompaction(context.Background(), NewCompactionSignal().WithWaitResult(true))
		globalDone <- gErr
	}()

	select {
	case <-inBatch2Live:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for batch 2 global scan to reach live collection 200")
	}

	// Enqueue manual compaction on collection 1 WHILE Batch 2 global scan is actively running.
	type manualRes struct {
		triggerID UniqueID
		err       error
	}
	manualDone := make(chan manualRes, 1)
	manualCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	go func() {
		sigID, mErr := trLive.TriggerCompaction(manualCtx, NewCompactionSignal().WithCollectionID(1).WithIsForce(true).WithWaitResult(true))
		manualDone <- manualRes{triggerID: sigID, err: mErr}
	}()

	// Confirm manual signal is queued in manualSignals before releasing the global scan.
	require.Eventually(t, func() bool {
		return len(trLive.manualSignals) == 1
	}, 2*time.Second, time.Millisecond, "manual signal must queue while global scan is actively executing")
	close(releaseBatch2Live)

	require.NoError(t, <-globalDone)
	mRes := <-manualDone
	require.NoError(t, mRes.err, "manual compaction signal must succeed promptly after global scan")
	require.Greater(t, mRes.triggerID, int64(0))

	liveMu.Lock()
	batch2Calls := append([]int64(nil), liveCalls...)
	liveMu.Unlock()
	for collID := int64(100); collID <= 118; collID++ {
		assert.NotContains(t, batch2Calls, collID, "deleted batch-2 collection %d must not invoke GetCollection", collID)
	}
	assert.Contains(t, batch2Calls, int64(200))

	liveInsp.mu.Lock()
	foundManual := false
	for _, task := range liveInsp.tasks {
		if task.GetTriggerID() == mRes.triggerID && task.GetCollectionID() == 1 {
			foundManual = true
			break
		}
	}
	liveInsp.mu.Unlock()
	assert.True(t, foundManual, "manual compaction task with triggerID %d must be enqueued for collection 1", mRes.triggerID)
}

func TestCompactionTriggerDroppingTOCTOUBetweenPrecheckAndGetCollection(t *testing.T) {
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.IndexBasedCompaction.Key, "false")
	pt.Save(pt.DataCoordCfg.EnableAutoCompaction.Key, "true")
	pt.Save(pt.DataCoordCfg.MixCompactionTriggerInterval.Key, "60")
	pt.Save(pt.DataCoordCfg.CompactionFullFallbackInterval.Key, "60")
	defer func() {
		pt.Reset(pt.DataCoordCfg.IndexBasedCompaction.Key)
		pt.Reset(pt.DataCoordCfg.EnableAutoCompaction.Key)
		pt.Reset(pt.DataCoordCfg.MixCompactionTriggerInterval.Key)
		pt.Reset(pt.DataCoordCfg.CompactionFullFallbackInterval.Key)
	}()

	addCompactableSegments := func(segs *meta.SegmentsInfo, collID, segBase int64) {
		for i := int64(0); i < 12; i++ {
			segs.SetSegment(segBase+i, meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID:            segBase + i,
				CollectionID:  collID,
				PartitionID:   collID * 10,
				InsertChannel: "ch-" + strconv.FormatInt(collID, 10),
				State:         commonpb.SegmentState_Flushed,
				Level:         datapb.SegmentLevel_L1,
				IsSorted:      true,
				NumOfRows:     100,
				MaxRowNum:     100000,
				Binlogs: []*datapb.FieldBinlog{
					{Binlogs: []*datapb.Binlog{{EntriesNum: 100, LogPath: "p", LogSize: 1024, MemorySize: 1024}}},
				},
			}))
		}
	}

	for _, returnStaleCreated := range []bool{false, true} {
		name := "GetCollection_observes_Dropping"
		if returnStaleCreated {
			name = "Dropping_published_after_stale_Created_returned"
		}
		t.Run(name, func(t *testing.T) {
			store := metacache.NewMetaStore(nil)
			segs := meta.NewSegmentsInfo(store)
			mt := &meta.Meta{MetaStore: store, Segments: segs}
			for _, collID := range []int64{1, 2} {
				store.PutCollection(&meta.CollectionInfo{
					ID:     collID,
					State:  etcdpb.CollectionState_CollectionCreated,
					Schema: &schemapb.CollectionSchema{Name: "c"},
				})
				addCompactableSegments(segs, collID, collID*100)
			}

			enteredGetColl1 := make(chan struct{})
			releaseGetColl1 := make(chan struct{})
			var once sync.Once
			handler := newFuncHandler(t, func(_ context.Context, collID UniqueID) (*meta.CollectionInfo, error) {
				if collID == 1 {
					staleCreated := mt.GetCollection(collID)
					once.Do(func() {
						close(enteredGetColl1)
						<-releaseGetColl1
					})
					if returnStaleCreated {
						return staleCreated, nil
					}
				}
				return mt.GetCollection(collID), nil
			})
			insp := &recordingInspector{}
			_, alloc := newIncrementingRootCoordAllocator(t)
			tr := NewCompactionTrigger(mt, nil, insp, alloc, handler, index.NewTestVersionManager())
			tr.fallbackMinBatch = 2

			// Run global tick in background; after pre-check passes for coll 1, publish Dropping concurrently.
			done := make(chan error, 1)
			go func() {
				done <- tr.handleSignal(NewCompactionSignal())
			}()

			select {
			case <-enteredGetColl1:
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for coll 1 to pass pre-check and enter GetCollection")
			}

			store.PutCollection(&meta.CollectionInfo{
				ID:     1,
				State:  etcdpb.CollectionState_CollectionDropping,
				Schema: &schemapb.CollectionSchema{Name: "c"},
			})
			close(releaseGetColl1)

			require.NoError(t, <-done)
			// Sweep must complete cleanly (cursor advanced past both coll 1 and coll 2).
			assert.Equal(t, 0, tr.fallbackCursor)
			assert.Nil(t, tr.fallbackIDs)

			// Coll 1 must not be left dirty and must NOT have any compaction task enqueued.
			tr.dirtyMu.Lock()
			_, has1 := tr.dirtyColls[1]
			tr.dirtyMu.Unlock()
			assert.False(t, has1, "Dropping collection must not remain dirty")

			insp.mu.Lock()
			coll1Tasks, coll2Tasks := 0, 0
			for _, task := range insp.tasks {
				switch task.GetCollectionID() {
				case 1:
					coll1Tasks++
				case 2:
					coll2Tasks++
				}
			}
			insp.mu.Unlock()
			assert.Zero(t, coll1Tasks, "Dropping collection must never have compaction tasks planned or enqueued")
			assert.Greater(t, coll2Tasks, 0, "subsequent live Created collection must continue planning and enqueueing")
		})
	}
}

func TestCompactionTriggerIndexReadinessRelaxationWakesImmediately(t *testing.T) {
	setupScenario := func(t *testing.T, totalColls int64, targetCollID UniqueID) (
		*compactionTrigger,
		*index.IndexMeta,
		*recordingInspector,
		*metastoremocks.GenericCatalog,
		UniqueID,
	) {
		t.Helper()
		const (
			vecFieldID  UniqueID = 101
			scalFieldID UniqueID = 102
			vecIdxID    UniqueID = 1001
			scalIdxID   UniqueID = 1002
		)
		schema := &schemapb.CollectionSchema{
			Name: "no_ttl_coll",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: vecFieldID, Name: "vec", DataType: schemapb.DataType_FloatVector},
				{FieldID: scalFieldID, Name: "tag", DataType: schemapb.DataType_VarChar},
			},
		}

		store := metacache.NewMetaStore(nil)
		segs := meta.NewSegmentsInfo(store)
		mt := &meta.Meta{MetaStore: store, Segments: segs}
		for id := int64(1); id <= totalColls; id++ {
			s := &schemapb.CollectionSchema{Name: "other_coll"}
			if id == targetCollID {
				s = schema
			}
			store.PutCollection(&meta.CollectionInfo{
				ID:     id,
				State:  etcdpb.CollectionState_CollectionCreated,
				Schema: s,
			})
		}

		cat := metastoremocks.NewGenericCatalog(t)
		im := &index.IndexMeta{
			Catalog:        cat,
			Indexes:        make(map[UniqueID]map[UniqueID]*model.Index),
			SegmentIndexes: typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
		}
		im.SetCollectionSchemaGetter(func(id UniqueID) *schemapb.CollectionSchema {
			if c := mt.GetCollection(id); c != nil {
				return c.Schema
			}
			return nil
		})
		im.Indexes[targetCollID] = map[UniqueID]*model.Index{
			vecIdxID:  {CollectionID: targetCollID, FieldID: vecFieldID, IndexID: vecIdxID, IndexName: "vec_idx"},
			scalIdxID: {CollectionID: targetCollID, FieldID: scalFieldID, IndexID: scalIdxID, IndexName: "scal_idx"},
		}

		// 12 sorted small L1 segments: vector index Finished, scalar index Failed.
		for segID := int64(1); segID <= 12; segID++ {
			segs.SetSegment(segID, meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID:            segID,
				CollectionID:  targetCollID,
				PartitionID:   100,
				InsertChannel: "ch-1",
				State:         commonpb.SegmentState_Flushed,
				Level:         datapb.SegmentLevel_L1,
				IsSorted:      true,
				NumOfRows:     100,
				MaxRowNum:     100000,
				Binlogs: []*datapb.FieldBinlog{
					{Binlogs: []*datapb.Binlog{{EntriesNum: 100, LogPath: "p", LogSize: 1024, MemorySize: 1024}}},
				},
			}))
			tmap := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
			tmap.Insert(vecIdxID, &model.SegmentIndex{
				SegmentID:     segID,
				CollectionID:  targetCollID,
				IndexID:       vecIdxID,
				BuildID:       segID*10 + 1,
				IndexState:    commonpb.IndexState_Finished,
				IndexFileKeys: []string{"vec_file"},
			})
			tmap.Insert(scalIdxID, &model.SegmentIndex{
				SegmentID:    segID,
				CollectionID: targetCollID,
				IndexID:      scalIdxID,
				BuildID:      segID*10 + 2,
				IndexState:   commonpb.IndexState_Failed,
				FailReason:   "scalar index failed",
			})
			im.SegmentIndexes.Insert(segID, tmap)
		}

		handler := newFuncHandler(t, func(_ context.Context, id UniqueID) (*meta.CollectionInfo, error) {
			return mt.GetCollection(id), nil
		})
		insp := &recordingInspector{}
		_, alloc := newIncrementingRootCoordAllocator(t)
		tr := NewCompactionTrigger(mt, im, insp, alloc, handler, index.NewTestVersionManager())
		tr.fallbackMinBatch = 2
		tr.MarkCollectionDirty(targetCollID)
		return tr, im, insp, cat, scalIdxID
	}

	t.Run("dropping failed scalar index wakes collection immediately before fallback cursor reaches it", func(t *testing.T) {
		pt := paramtable.Get()
		pt.Save(pt.DataCoordCfg.EnableAutoCompaction.Key, "true")
		pt.Save(pt.DataCoordCfg.IndexBasedCompaction.Key, "true")
		pt.Save(pt.DataCoordCfg.DVForceAllIndexReady.Key, "true")
		pt.Save(pt.DataCoordCfg.MixCompactionTriggerInterval.Key, "60")
		pt.Save(pt.DataCoordCfg.CompactionFullFallbackInterval.Key, "240") // 4 batches of 2 for 8 collections
		defer func() {
			pt.Reset(pt.DataCoordCfg.EnableAutoCompaction.Key)
			pt.Reset(pt.DataCoordCfg.IndexBasedCompaction.Key)
			pt.Reset(pt.DataCoordCfg.DVForceAllIndexReady.Key)
			pt.Reset(pt.DataCoordCfg.MixCompactionTriggerInterval.Key)
			pt.Reset(pt.DataCoordCfg.CompactionFullFallbackInterval.Key)
		}()

		const targetCollID UniqueID = 8
		tr, im, insp, cat, scalIdxID := setupScenario(t, 8, targetCollID)

		// Tick 1: dirty coll 8 consumed (filtered out due to failed scalar index -> 0 tasks); fallback scans [1, 2].
		require.NoError(t, tr.handleSignal(NewCompactionSignal()))
		insp.mu.Lock()
		assert.Empty(t, insp.tasks)
		insp.mu.Unlock()
		assert.Equal(t, 2, tr.fallbackCursor)

		// Tick 2: fallback scans [3, 4] (coll 8 not visited) -> still 0 tasks.
		require.NoError(t, tr.handleSignal(NewCompactionSignal()))
		insp.mu.Lock()
		assert.Empty(t, insp.tasks)
		insp.mu.Unlock()
		assert.Equal(t, 4, tr.fallbackCursor)

		// Drop the failed scalar index: MarkIndexAsDeleted notifies trigger outside locks.
		cat.EXPECT().Update(mock.Anything, mock.Anything).Return(nil).Once()
		require.NoError(t, im.MarkIndexAsDeleted(context.Background(), targetCollID, []UniqueID{scalIdxID}))

		// Tick 3: fallback scans [5, 6] (still before coll 8), yet coll 8 wakes immediately via dirty mark.
		require.NoError(t, tr.handleSignal(NewCompactionSignal()))
		assert.Equal(t, 6, tr.fallbackCursor)
		insp.mu.Lock()
		assert.NotEmpty(t, insp.tasks, "dropping failed scalar index must schedule compaction on next tick without waiting for fallback cursor")
		insp.mu.Unlock()
	})

	t.Run("hot-updating DVForceAllIndexReady=false resets fallback sweep to revisit collection immediately", func(t *testing.T) {
		pt := paramtable.Get()
		pt.Save(pt.DataCoordCfg.EnableAutoCompaction.Key, "true")
		pt.Save(pt.DataCoordCfg.IndexBasedCompaction.Key, "true")
		pt.Save(pt.DataCoordCfg.DVForceAllIndexReady.Key, "true")
		pt.Save(pt.DataCoordCfg.MixCompactionTriggerInterval.Key, "60")
		pt.Save(pt.DataCoordCfg.CompactionFullFallbackInterval.Key, "180") // 3 batches of 2 for 6 collections
		defer func() {
			pt.Reset(pt.DataCoordCfg.EnableAutoCompaction.Key)
			pt.Reset(pt.DataCoordCfg.IndexBasedCompaction.Key)
			pt.Reset(pt.DataCoordCfg.DVForceAllIndexReady.Key)
			pt.Reset(pt.DataCoordCfg.MixCompactionTriggerInterval.Key)
			pt.Reset(pt.DataCoordCfg.CompactionFullFallbackInterval.Key)
		}()

		const targetCollID UniqueID = 1
		tr, _, insp, _, _ := setupScenario(t, 6, targetCollID)

		// Tick 1: coll 1 inspected (dirty + batch [1, 2]), filtered out due to failed scalar index -> 0 tasks.
		require.NoError(t, tr.handleSignal(NewCompactionSignal()))
		insp.mu.Lock()
		assert.Empty(t, insp.tasks)
		insp.mu.Unlock()
		assert.Equal(t, 2, tr.fallbackCursor)

		// Tick 2: fallback scans [3, 4] (coll 1 already passed) -> still 0 tasks.
		require.NoError(t, tr.handleSignal(NewCompactionSignal()))
		insp.mu.Lock()
		assert.Empty(t, insp.tasks)
		insp.mu.Unlock()
		assert.Equal(t, 4, tr.fallbackCursor)

		// Hot-update DVForceAllIndexReady=false: config signature change resets fallback cursor to 0.
		pt.Save(pt.DataCoordCfg.DVForceAllIndexReady.Key, "false")

		// Tick 3: fallback restarts at [1, 2] instead of continuing to [5, 6] and enqueues compaction for coll 1.
		require.NoError(t, tr.handleSignal(NewCompactionSignal()))
		assert.Equal(t, 2, tr.fallbackCursor)
		insp.mu.Lock()
		assert.NotEmpty(t, insp.tasks, "hot-updating DVForceAllIndexReady=false must reset fallback sweep and schedule compaction on next tick")
		insp.mu.Unlock()
	})
}
