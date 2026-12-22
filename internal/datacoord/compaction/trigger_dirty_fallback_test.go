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
	"strconv"
	"sync"
	"testing"
	"time"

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
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestCompactionTriggerDirtyAndFullFallback(t *testing.T) {
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.IndexBasedCompaction.Key, "false")
	pt.Save(pt.DataCoordCfg.EnableAutoCompaction.Key, "true")
	pt.Save(pt.DataCoordCfg.MixCompactionTriggerInterval.Key, "60")
	pt.Save(pt.DataCoordCfg.CompactionFullFallbackInterval.Key, "180") // 3 batches
	defer func() {
		pt.Reset(pt.DataCoordCfg.IndexBasedCompaction.Key)
		pt.Reset(pt.DataCoordCfg.EnableAutoCompaction.Key)
		pt.Reset(pt.DataCoordCfg.MixCompactionTriggerInterval.Key)
		pt.Reset(pt.DataCoordCfg.CompactionFullFallbackInterval.Key)
		pt.Reset(pt.DataCoordCfg.CompactionFullFallbackEnabled.Key)
		pt.Reset(pt.DataCoordCfg.SegmentMaxSize.Key)
	}()

	store := metacache.NewMetaStore(nil)
	segs := meta.NewSegmentsInfo(store)
	mt := &meta.Meta{MetaStore: store, Segments: segs}

	// Register 5 collections: coll 1..4 normal, coll 5 has collection TTL.
	for collID := int64(1); collID <= 5; collID++ {
		var props []*commonpb.KeyValuePair
		if collID == 5 {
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

	// 1. fullFallback.enabled=false: only TTL collection (5) is inspected when clean.
	pt.Save(pt.DataCoordCfg.CompactionFullFallbackEnabled.Key, "false")
	resetVisited()
	require.NoError(t, tr.handleSignal(NewCompactionSignal()))
	assert.ElementsMatch(t, []int64{5}, getVisited())

	// 2. Marking collection 2 dirty via segment publish wakes it on next global tick.
	segs.SetSegment(22, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            22,
		CollectionID:  2,
		PartitionID:   200,
		InsertChannel: "ch-1",
		State:         commonpb.SegmentState_Flushed,
		Level:         datapb.SegmentLevel_L1,
		IsSorted:      true,
		NumOfRows:     100,
	}))
	resetVisited()
	require.NoError(t, tr.handleSignal(NewCompactionSignal()))
	assert.ElementsMatch(t, []int64{2, 5}, getVisited())

	// Next global tick without new changes inspects only TTL collection (5).
	resetVisited()
	require.NoError(t, tr.handleSignal(NewCompactionSignal()))
	assert.ElementsMatch(t, []int64{5}, getVisited())

	// 3. Manual / single-collection signal (collectionID > 0) always bypasses dirty filter.
	resetVisited()
	require.NoError(t, tr.handleSignal(NewCompactionSignal().WithCollectionID(3).WithIsForce(true)))
	assert.ElementsMatch(t, []int64{3}, getVisited())

	// 4. Segment SetIsCompacting(..., false) marks collection dirty.
	segs.SetIsCompacting(41, true)
	resetVisited()
	require.NoError(t, tr.handleSignal(NewCompactionSignal()))
	assert.ElementsMatch(t, []int64{5}, getVisited())
	segs.SetIsCompacting(41, false)
	resetVisited()
	require.NoError(t, tr.handleSignal(NewCompactionSignal()))
	assert.ElementsMatch(t, []int64{4, 5}, getVisited())

	// 5. Dynamic config change triggers one full pass over all collections even with fullFallback=false.
	pt.Save(pt.DataCoordCfg.SegmentMaxSize.Key, "2048")
	seenAcrossConfigPass := typeutil.NewUniqueSet()
	for i := 0; i < 3; i++ {
		resetVisited()
		require.NoError(t, tr.handleSignal(NewCompactionSignal()))
		seenAcrossConfigPass.Insert(getVisited()...)
	}
	assert.ElementsMatch(t, []int64{1, 2, 3, 4, 5}, seenAcrossConfigPass.Collect())
	// Once config refresh pass completes, returns to TTL-only (5).
	resetVisited()
	require.NoError(t, tr.handleSignal(NewCompactionSignal()))
	assert.ElementsMatch(t, []int64{5}, getVisited())

	// 6. fullFallback.enabled=true: cursor smoothly covers all 5 collections across 3 ticks (batch size 2).
	pt.Save(pt.DataCoordCfg.CompactionFullFallbackEnabled.Key, "true")
	seenFallback := typeutil.NewUniqueSet()
	batchSizes := make([]int, 0, 3)
	for i := 0; i < 3; i++ {
		resetVisited()
		require.NoError(t, tr.handleSignal(NewCompactionSignal()))
		v := getVisited()
		batchSizes = append(batchSizes, len(v))
		seenFallback.Insert(v...)
	}
	assert.ElementsMatch(t, []int64{1, 2, 3, 4, 5}, seenFallback.Collect())
	// Each tick only scanned a bounded subset (2 fallback + TTL coll 5 deduplicated), never all 5 at once.
	for _, sz := range batchSizes {
		assert.LessOrEqual(t, sz, 3)
	}
}

func TestCompactionTriggerSkipsAutoCompactionDisabledBeforeIndexFilter(t *testing.T) {
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.IndexBasedCompaction.Key, "true")
	pt.Save(pt.DataCoordCfg.CompactionFullFallbackEnabled.Key, "true")
	defer func() {
		pt.Reset(pt.DataCoordCfg.IndexBasedCompaction.Key)
		pt.Reset(pt.DataCoordCfg.CompactionFullFallbackEnabled.Key)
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
	pt.Save(pt.DataCoordCfg.CompactionFullFallbackEnabled.Key, "false")
	pt.Save(pt.DataCoordCfg.MixCompactionTriggerInterval.Key, "60")
	pt.Save(pt.DataCoordCfg.CompactionFullFallbackInterval.Key, "60")
	defer func() {
		pt.Reset(pt.DataCoordCfg.IndexBasedCompaction.Key)
		pt.Reset(pt.DataCoordCfg.EnableAutoCompaction.Key)
		pt.Reset(pt.DataCoordCfg.CompactionFullFallbackEnabled.Key)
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

	// Trigger a config refresh sweep while fullFallback.enabled=false.
	pt.Save(pt.DataCoordCfg.SegmentMaxSize.Key, "2048")
	require.NoError(t, tr.handleSignal(NewCompactionSignal()))
	assert.Equal(t, []int64{1, 2}, visited, "first tick should stop cleanly after 2 collections")
	assert.True(t, tr.configRefreshPending, "configRefreshPending must remain true until full sweep completes")
	assert.Equal(t, 2, tr.fallbackCursor, "fallbackCursor must only advance past processed collections")

	// Next tick with inspector available must resume at coll 3 & 4 and then clear configRefreshPending.
	insp.fullFn = func() bool { return false }
	visited = nil
	require.NoError(t, tr.handleSignal(NewCompactionSignal()))
	assert.Equal(t, []int64{3, 4}, visited, "second tick must resume unprocessed fallback collections without skipping")
	assert.False(t, tr.configRefreshPending, "configRefreshPending must clear once sweep finishes")
	assert.Equal(t, 0, tr.fallbackCursor)

	// Second early-interrupt scenario: context cancellation mid-batch must preserve fallbackCursor,
	// keep configRefreshPending=true, and restore remaining dirty collections.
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
	assert.True(t, trCtx.configRefreshPending, "configRefreshPending must remain true when canceled mid-sweep")
	assert.Equal(t, 1, trCtx.fallbackCursor, "fallbackCursor must commit only the contiguous prefix processed before cancel")
}

func TestCompactionTriggerRestoresDirtyOnTransientErrors(t *testing.T) {
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.IndexBasedCompaction.Key, "false")
	pt.Save(pt.DataCoordCfg.EnableAutoCompaction.Key, "true")
	pt.Save(pt.DataCoordCfg.CompactionFullFallbackEnabled.Key, "false")
	defer func() {
		pt.Reset(pt.DataCoordCfg.IndexBasedCompaction.Key)
		pt.Reset(pt.DataCoordCfg.EnableAutoCompaction.Key)
		pt.Reset(pt.DataCoordCfg.CompactionFullFallbackEnabled.Key)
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
	pt.Save(pt.DataCoordCfg.CompactionFullFallbackEnabled.Key, "true")
	defer func() {
		pt.Reset(pt.DataCoordCfg.MixCompactionTriggerInterval.Key)
		pt.Reset(pt.DataCoordCfg.CompactionFullFallbackInterval.Key)
		pt.Reset(pt.DataCoordCfg.CompactionFullFallbackEnabled.Key)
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

	// Case 2: raw math.MaxInt64 seconds (wraps inside GetAsDuration) must also never panic.
	pt.Save(pt.DataCoordCfg.CompactionFullFallbackInterval.Key, strconv.FormatInt(math.MaxInt64, 10))
	tr2 := NewCompactionTrigger(mt, nil, &recordingInspector{}, alloc, nil, index.NewTestVersionManager())
	tr2.fallbackMinBatch = 1
	require.NotPanics(t, func() {
		batch, start, end, legacy := tr2.peekFallbackBatch()
		assert.False(t, legacy)
		assert.Equal(t, 0, start)
		assert.GreaterOrEqual(t, end, 1)
		assert.LessOrEqual(t, end, 5)
		assert.Equal(t, end-start, len(batch))
	})
}

func TestCompactionTriggerCrossBatchDeletedCollectionsSkipGetCollection(t *testing.T) {
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.IndexBasedCompaction.Key, "false")
	pt.Save(pt.DataCoordCfg.EnableAutoCompaction.Key, "true")
	pt.Save(pt.DataCoordCfg.EnableCompaction.Key, "true")
	pt.Save(pt.DataCoordCfg.CompactionFullFallbackEnabled.Key, "true")
	pt.Save(pt.DataCoordCfg.MixCompactionTriggerInterval.Key, "60")
	pt.Save(pt.DataCoordCfg.CompactionFullFallbackInterval.Key, "180") // 3 batches of 2 for 6 collections
	defer func() {
		pt.Reset(pt.DataCoordCfg.IndexBasedCompaction.Key)
		pt.Reset(pt.DataCoordCfg.EnableAutoCompaction.Key)
		pt.Reset(pt.DataCoordCfg.EnableCompaction.Key)
		pt.Reset(pt.DataCoordCfg.CompactionFullFallbackEnabled.Key)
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

	// End-to-end work() loop check: deleted collections in fallbackIDs must not block
	// a subsequent manual compaction signal, and concurrent RemoveCollection stays race-free.
	mu.Lock()
	failPrepColl2 = false
	mu.Unlock()
	for collID := int64(100); collID < 120; collID++ {
		store.PutCollection(&meta.CollectionInfo{
			ID:     collID,
			State:  etcdpb.CollectionState_CollectionCreated,
			Schema: &schemapb.CollectionSchema{Name: "c"},
		})
	}
	trLive := NewCompactionTrigger(mt, nil, &recordingInspector{}, alloc, handler, index.NewTestVersionManager())
	trLive.fallbackMinBatch = 20
	trLive.Start()
	defer trLive.Stop()

	// Seed fallbackIDs with a first global tick, then remove all 100..119 concurrently with work().
	_, err := trLive.TriggerCompaction(context.Background(), NewCompactionSignal().WithWaitResult(true))
	require.NoError(t, err)
	for collID := int64(100); collID < 120; collID++ {
		store.RemoveCollection(collID)
	}
	resetCalls()
	_, err = trLive.TriggerCompaction(context.Background(), NewCompactionSignal().WithWaitResult(true))
	require.NoError(t, err)
	for _, calledID := range snapshotCalls() {
		assert.NotContains(t, []int64{100, 101, 102, 119}, calledID, "deleted cross-batch ID must not call GetCollection")
	}

	manualCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err = trLive.TriggerCompaction(manualCtx, NewCompactionSignal().WithCollectionID(6).WithIsForce(true).WithWaitResult(true))
	require.NoError(t, err, "manual compaction signal must proceed without being stalled by deleted collections")
}

func TestCompactionTriggerIndexReadinessRelaxationWakesWithoutFallback(t *testing.T) {
	setupScenario := func(t *testing.T) (
		*compactionTrigger,
		*index.IndexMeta,
		*recordingInspector,
		*metastoremocks.GenericCatalog,
		UniqueID,
		UniqueID,
	) {
		t.Helper()
		const (
			collID      UniqueID = 10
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
		store.PutCollection(&meta.CollectionInfo{
			ID:     collID,
			State:  etcdpb.CollectionState_CollectionCreated,
			Schema: schema,
		})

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
		im.Indexes[collID] = map[UniqueID]*model.Index{
			vecIdxID:  {CollectionID: collID, FieldID: vecFieldID, IndexID: vecIdxID, IndexName: "vec_idx"},
			scalIdxID: {CollectionID: collID, FieldID: scalFieldID, IndexID: scalIdxID, IndexName: "scal_idx"},
		}

		// 12 sorted small L1 segments: vector index Finished, scalar index Failed.
		for segID := int64(1); segID <= 12; segID++ {
			segs.SetSegment(segID, meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID:            segID,
				CollectionID:  collID,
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
				CollectionID:  collID,
				IndexID:       vecIdxID,
				BuildID:       segID*10 + 1,
				IndexState:    commonpb.IndexState_Finished,
				IndexFileKeys: []string{"vec_file"},
			})
			tmap.Insert(scalIdxID, &model.SegmentIndex{
				SegmentID:    segID,
				CollectionID: collID,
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
		tr.MarkCollectionDirty(collID)
		return tr, im, insp, cat, collID, scalIdxID
	}

	t.Run("dropping failed scalar index wakes collection on next tick with fallback disabled", func(t *testing.T) {
		pt := paramtable.Get()
		pt.Save(pt.DataCoordCfg.EnableAutoCompaction.Key, "true")
		pt.Save(pt.DataCoordCfg.IndexBasedCompaction.Key, "true")
		pt.Save(pt.DataCoordCfg.DVForceAllIndexReady.Key, "true")
		pt.Save(pt.DataCoordCfg.CompactionFullFallbackEnabled.Key, "false")
		defer func() {
			pt.Reset(pt.DataCoordCfg.EnableAutoCompaction.Key)
			pt.Reset(pt.DataCoordCfg.IndexBasedCompaction.Key)
			pt.Reset(pt.DataCoordCfg.DVForceAllIndexReady.Key)
			pt.Reset(pt.DataCoordCfg.CompactionFullFallbackEnabled.Key)
		}()

		tr, im, insp, cat, collID, scalIdxID := setupScenario(t)

		// Tick 1: dirty consumed, segments filtered out due to failed scalar index -> 0 tasks.
		require.NoError(t, tr.handleSignal(NewCompactionSignal()))
		insp.mu.Lock()
		assert.Empty(t, insp.tasks)
		insp.mu.Unlock()

		// Tick 2: clean & fallback disabled -> still 0 tasks.
		require.NoError(t, tr.handleSignal(NewCompactionSignal()))
		insp.mu.Lock()
		assert.Empty(t, insp.tasks)
		insp.mu.Unlock()

		// Drop the failed scalar index: MarkIndexAsDeleted notifies trigger outside locks.
		cat.EXPECT().Update(mock.Anything, mock.Anything).Return(nil).Once()
		require.NoError(t, im.MarkIndexAsDeleted(context.Background(), collID, []UniqueID{scalIdxID}))

		// Tick 3: next global tick must wake collection immediately and enqueue compaction.
		require.NoError(t, tr.handleSignal(NewCompactionSignal()))
		insp.mu.Lock()
		assert.NotEmpty(t, insp.tasks, "dropping failed scalar index must schedule compaction on next tick even with fallback disabled")
		insp.mu.Unlock()
	})

	t.Run("hot-updating DVForceAllIndexReady=false wakes collection on next tick with fallback disabled", func(t *testing.T) {
		pt := paramtable.Get()
		pt.Save(pt.DataCoordCfg.EnableAutoCompaction.Key, "true")
		pt.Save(pt.DataCoordCfg.IndexBasedCompaction.Key, "true")
		pt.Save(pt.DataCoordCfg.DVForceAllIndexReady.Key, "true")
		pt.Save(pt.DataCoordCfg.CompactionFullFallbackEnabled.Key, "false")
		defer func() {
			pt.Reset(pt.DataCoordCfg.EnableAutoCompaction.Key)
			pt.Reset(pt.DataCoordCfg.IndexBasedCompaction.Key)
			pt.Reset(pt.DataCoordCfg.DVForceAllIndexReady.Key)
			pt.Reset(pt.DataCoordCfg.CompactionFullFallbackEnabled.Key)
		}()

		tr, _, insp, _, _, _ := setupScenario(t)

		// Tick 1: dirty consumed, segments filtered out due to failed scalar index -> 0 tasks.
		require.NoError(t, tr.handleSignal(NewCompactionSignal()))
		insp.mu.Lock()
		assert.Empty(t, insp.tasks)
		insp.mu.Unlock()

		// Tick 2: clean & fallback disabled -> still 0 tasks.
		require.NoError(t, tr.handleSignal(NewCompactionSignal()))
		insp.mu.Lock()
		assert.Empty(t, insp.tasks)
		insp.mu.Unlock()

		// Hot-update DVForceAllIndexReady=false: config signature change triggers refresh sweep.
		pt.Save(pt.DataCoordCfg.DVForceAllIndexReady.Key, "false")

		// Tick 3: next global tick must inspect collection and enqueue compaction.
		require.NoError(t, tr.handleSignal(NewCompactionSignal()))
		insp.mu.Lock()
		assert.NotEmpty(t, insp.tasks, "hot-updating DVForceAllIndexReady=false must schedule compaction on next tick even with fallback disabled")
		insp.mu.Unlock()
	})
}
