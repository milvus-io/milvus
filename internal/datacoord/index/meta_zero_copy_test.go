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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metacache"
	metastoremocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestGetIndexedSegmentsZeroCopyEdgeCases(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "vec1", DataType: schemapb.DataType_FloatVector},
			{FieldID: 102, Name: "vec2", DataType: schemapb.DataType_FloatVector},
			{FieldID: 103, Name: "json_col", DataType: schemapb.DataType_JSON},
		},
	}

	store := metacache.NewMetaStore(nil)
	store.LoadSegments([]*datapb.SegmentInfo{
		{
			// Seg 1: finished summary for idx 10 and idx 20
			ID: 1, CollectionID: 1, State: commonpb.SegmentState_Flushed,
			IndexSummaries: []*datapb.SegmentIndexSummary{
				{IndexId: 10, BuildId: 100, HasArtifact: true},
				{IndexId: 20, BuildId: 101, HasArtifact: true},
			},
		},
		{
			// Seg 2: finished summary for idx 10 only (missing idx 20)
			ID: 2, CollectionID: 1, State: commonpb.SegmentState_Flushed,
			IndexSummaries: []*datapb.SegmentIndexSummary{
				{IndexId: 10, BuildId: 200, HasArtifact: true},
			},
		},
		{
			// Seg 3: summary for idx 10 (build 300), but newer unfinished task (build 301) overrides it
			ID: 3, CollectionID: 1, State: commonpb.SegmentState_Flushed,
			IndexSummaries: []*datapb.SegmentIndexSummary{
				{IndexId: 10, BuildId: 300, HasArtifact: true},
				{IndexId: 20, BuildId: 302, HasArtifact: true},
			},
		},
		{
			// Seg 4: older unfinished task (build 400), but newer summary (build 401) beats it
			ID: 4, CollectionID: 1, State: commonpb.SegmentState_Flushed,
			IndexSummaries: []*datapb.SegmentIndexSummary{
				{IndexId: 10, BuildId: 401, HasArtifact: true},
				{IndexId: 20, BuildId: 402, HasArtifact: true},
			},
		},
		{
			// Seg 5: no summaries, task-only finished for idx 10 and deleted task for idx 20
			ID: 5, CollectionID: 1, State: commonpb.SegmentState_Flushed,
		},
		{
			// Seg 6: no records at all
			ID: 6, CollectionID: 1, State: commonpb.SegmentState_Flushed,
		},
	})

	im := &IndexMeta{
		summarySource:  store,
		Indexes:        make(map[UniqueID]map[UniqueID]*model.Index),
		SegmentIndexes: typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
	}
	im.SetCollectionSchemaGetter(func(UniqueID) *schemapb.CollectionSchema { return schema })

	im.Indexes[1] = map[UniqueID]*model.Index{
		10: {CollectionID: 1, FieldID: 101, IndexID: 10, IndexName: "idx_vec1"},
		20: {CollectionID: 1, FieldID: 102, IndexID: 20, IndexName: "idx_vec2"},
		30: {CollectionID: 1, FieldID: 100, IndexID: 30, IndexName: "deleted_idx", IsDeleted: true},
	}

	// Seg 3: newer InProgress task (build 301 > summary 300)
	seg3Tasks := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	seg3Tasks.Insert(10, &model.SegmentIndex{SegmentID: 3, CollectionID: 1, IndexID: 10, BuildID: 301, IndexState: commonpb.IndexState_InProgress})
	im.SegmentIndexes.Insert(3, seg3Tasks)

	// Seg 4: older Failed task (build 400 < summary 401)
	seg4Tasks := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	seg4Tasks.Insert(10, &model.SegmentIndex{SegmentID: 4, CollectionID: 1, IndexID: 10, BuildID: 400, IndexState: commonpb.IndexState_Failed})
	im.SegmentIndexes.Insert(4, seg4Tasks)

	// Seg 5: task-only finished idx 10, deleted finished idx 20
	seg5Tasks := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	seg5Tasks.Insert(10, &model.SegmentIndex{SegmentID: 5, CollectionID: 1, IndexID: 10, BuildID: 500, IndexState: commonpb.IndexState_Finished})
	seg5Tasks.Insert(20, &model.SegmentIndex{SegmentID: 5, CollectionID: 1, IndexID: 20, BuildID: 501, IndexState: commonpb.IndexState_Finished, IsDeleted: true})
	im.SegmentIndexes.Insert(5, seg5Tasks)

	allSegs := []int64{1, 2, 3, 4, 5, 6}

	// Non-existent collection -> nil
	assert.Nil(t, im.GetIndexedSegments(999, allSegs, []int64{101}))

	// Missing index on field 100 (only deleted index 30 exists) -> nil
	assert.Nil(t, im.GetIndexedSegments(1, allSegs, []int64{100}))

	// Single field 101 (with duplicate fieldIDs): segs 1, 2, 4, 5 are finished (seg 3 overridden by newer InProgress task, seg 6 has no record)
	assert.Equal(t, []int64{1, 2, 4, 5}, im.GetIndexedSegments(1, allSegs, []int64{101, 101}))

	// Multi-index fields [101, 102]: only seg 1 and seg 4 have both finished
	assert.Equal(t, []int64{1, 4}, im.GetIndexedSegments(1, allSegs, []int64{101, 102}))

	// Empty fieldIDs on ordinary collection: returns segments that have at least one record (segs 1..5, excludes seg 6)
	assert.Equal(t, []int64{1, 2, 3, 4, 5}, im.GetIndexedSegments(1, allSegs, nil))

	// Logical-only JSON flat index collection bypasses segment record check
	im.Indexes[2] = map[UniqueID]*model.Index{
		40: {
			CollectionID: 2, FieldID: 103, IndexID: 40, IndexName: "json_flat",
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "INVERTED"},
				{Key: common.JSONCastTypeKey, Value: "JSON"},
			},
		},
	}
	// Unknown schema for JSON flat index returns nil
	im.SetCollectionSchemaGetter(func(UniqueID) *schemapb.CollectionSchema { return nil })
	assert.Nil(t, im.GetIndexedSegments(2, []int64{6}, []int64{103}))

	// Confirmed schema: logical-only JSON flat returns segments without segment records (both explicit and empty fieldIDs)
	im.SetCollectionSchemaGetter(func(UniqueID) *schemapb.CollectionSchema { return schema })
	assert.Equal(t, []int64{6}, im.GetIndexedSegments(2, []int64{6}, []int64{103}))
	assert.Equal(t, []int64{6}, im.GetIndexedSegments(2, []int64{6}, nil))
}

func TestHasLegacyRowDomainScalarIndex(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "s1", DataType: schemapb.DataType_VarChar},
		},
	}

	im := &IndexMeta{
		Indexes: map[UniqueID]map[UniqueID]*model.Index{
			1: {
				10: {CollectionID: 1, FieldID: 101, IndexID: 10, IndexName: "scalar_idx"},
				20: {CollectionID: 1, FieldID: 101, IndexID: 20, IndexName: "deleted_idx", IsDeleted: true},
			},
		},
		SegmentIndexes: typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
	}
	im.SetCollectionSchemaGetter(func(UniqueID) *schemapb.CollectionSchema { return schema })

	// No record -> false
	ok, _, _ := im.HasLegacyRowDomainScalarIndex(1, 100)
	assert.False(t, ok)

	// Non-legacy finished -> false (0 allocs)
	m1 := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	m1.Insert(10, &model.SegmentIndex{
		SegmentID: 101, CollectionID: 1, IndexID: 10, BuildID: 1,
		IndexState: commonpb.IndexState_Finished, IndexFileKeys: []string{"k1"}, LegacyRowDomain: false,
	})
	im.SegmentIndexes.Insert(101, m1)
	ok, _, _ = im.HasLegacyRowDomainScalarIndex(1, 101)
	assert.False(t, ok)

	// Legacy but unfinished / deleted / no artifact / deleted definition -> false
	m2 := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	m2.Insert(10, &model.SegmentIndex{
		SegmentID: 102, CollectionID: 1, IndexID: 10, BuildID: 2,
		IndexState: commonpb.IndexState_InProgress, IndexFileKeys: []string{"k1"}, LegacyRowDomain: true,
	})
	m2.Insert(20, &model.SegmentIndex{
		SegmentID: 102, CollectionID: 1, IndexID: 20, BuildID: 3,
		IndexState: commonpb.IndexState_Finished, IndexFileKeys: []string{"k2"}, LegacyRowDomain: true,
	})
	im.SegmentIndexes.Insert(102, m2)
	ok, _, _ = im.HasLegacyRowDomainScalarIndex(1, 102)
	assert.False(t, ok)

	// Legacy finished with artifact on live physical definition -> true
	m3 := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	m3.Insert(10, &model.SegmentIndex{
		SegmentID: 103, CollectionID: 1, IndexID: 10, BuildID: 4,
		IndexState: commonpb.IndexState_Finished, IndexFileKeys: []string{"legacy_a", "legacy_b"}, LegacyRowDomain: true,
	})
	im.SegmentIndexes.Insert(103, m3)
	ok, idxID, keys := im.HasLegacyRowDomainScalarIndex(1, 103)
	assert.True(t, ok)
	assert.Equal(t, int64(10), idxID)
	assert.Equal(t, []string{"legacy_a", "legacy_b"}, keys)
}

func TestGetIndexedSegmentsConcurrentRetirementRace(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "vec1", DataType: schemapb.DataType_FloatVector},
		},
	}

	const (
		collID  = int64(1)
		idxID   = int64(10)
		numSegs = 200
	)

	store := metacache.NewMetaStore(nil)
	segIDs := make([]UniqueID, numSegs)
	initialSegs := make([]*datapb.SegmentInfo, numSegs)
	for i := 0; i < numSegs; i++ {
		sid := int64(5000 + i)
		segIDs[i] = sid
		initialSegs[i] = &datapb.SegmentInfo{ID: sid, CollectionID: collID, State: commonpb.SegmentState_Flushed}
	}
	store.LoadSegments(initialSegs)

	im := &IndexMeta{
		Indexes: map[UniqueID]map[UniqueID]*model.Index{
			collID: {
				idxID: {CollectionID: collID, FieldID: 101, IndexID: idxID, IndexName: "vec1_idx"},
			},
		},
		SegmentIndexes: typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
		summarySource:  store,
	}
	im.SetCollectionSchemaGetter(func(UniqueID) *schemapb.CollectionSchema { return schema })

	// Seed every segment with a finished resident task before monotonic retirement.
	taskMaps := make([]*typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex], numSegs)
	for i, sid := range segIDs {
		tmap := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
		tmap.Insert(idxID, &model.SegmentIndex{
			SegmentID: sid, CollectionID: collID, IndexID: idxID, BuildID: int64(i + 1),
			IndexState: commonpb.IndexState_Finished, IndexFileKeys: []string{"k1"},
		})
		im.SegmentIndexes.Insert(sid, tmap)
		taskMaps[i] = tmap
	}

	var missed atomic.Int64
	var reads atomic.Int64
	var stop atomic.Bool
	var readyWg sync.WaitGroup
	var wg sync.WaitGroup

	// Concurrent readers calling GetIndexedSegments continuously while the writer
	// monotonically publishes summaries and retires tasks under the segment lock.
	const readers = 4
	readyWg.Add(readers)
	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Complete one read before signaling ready so the writer cannot finish
			// retirement before every reader goroutine has started executing.
			got := im.GetIndexedSegments(collID, segIDs, []UniqueID{101})
			reads.Add(1)
			if len(got) != numSegs {
				missed.Add(1)
			}
			readyWg.Done()
			for !stop.Load() {
				got := im.GetIndexedSegments(collID, segIDs, []UniqueID{101})
				reads.Add(1)
				if len(got) != numSegs {
					missed.Add(1)
				}
			}
		}()
	}
	readyWg.Wait()

	locks := im.getSegmentIndexMapLocks()
	for i, sid := range segIDs {
		// Publish summary to summarySource BEFORE retiring task from SegmentIndexes under segment Lock.
		locks.Lock(sid)
		store.LoadSegments([]*datapb.SegmentInfo{
			{
				ID: sid, CollectionID: collID, State: commonpb.SegmentState_Flushed,
				IndexSummaries: []*datapb.SegmentIndexSummary{
					{IndexId: idxID, BuildId: int64(i + 1)},
				},
			},
		})
		taskMaps[i].Remove(idxID)
		im.SegmentIndexes.Remove(sid)
		locks.Unlock(sid)
	}

	stop.Store(true)
	wg.Wait()
	require.GreaterOrEqual(t, reads.Load(), int64(readers), "concurrent readers must execute GetIndexedSegments during retirement")
	require.Zero(t, missed.Load(), "GetIndexedSegments must never observe false during concurrent summary retirement")
}

func TestGetIndexedSegmentsMultiPhysicalIndexAndSameBuildIDPrecedence(t *testing.T) {
	cases := []struct {
		name       string
		numIndexes int
	}{
		{name: "linear_path_4_indexes", numIndexes: 4},
		{name: "boundary_linear_16_indexes", numIndexes: summaryLinearScanThreshold},
		{name: "boundary_map_17_indexes", numIndexes: summaryLinearScanThreshold + 1},
		{name: "map_path_above_threshold", numIndexes: summaryLinearScanThreshold + 4},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			const (
				collID      UniqueID = 1
				scalarField UniqueID = 101
			)
			numIndexes := tc.numIndexes
			schema := &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
					{FieldID: scalarField, Name: "str_col", DataType: schemapb.DataType_VarChar},
				},
			}

			im := &IndexMeta{
				Indexes:        make(map[UniqueID]map[UniqueID]*model.Index),
				SegmentIndexes: typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
			}
			im.SetCollectionSchemaGetter(func(UniqueID) *schemapb.CollectionSchema { return schema })

			im.Indexes[collID] = make(map[UniqueID]*model.Index, numIndexes)
			indexIDs := make([]UniqueID, 0, numIndexes)
			for i := 0; i < numIndexes; i++ {
				idxID := UniqueID(1000 + i)
				indexIDs = append(indexIDs, idxID)
				im.Indexes[collID][idxID] = &model.Index{
					CollectionID: collID,
					FieldID:      scalarField,
					IndexID:      idxID,
					IndexName:    "scalar_idx",
				}
			}

			makeFullSummaries := func(baseBuildID int64) []*datapb.SegmentIndexSummary {
				res := make([]*datapb.SegmentIndexSummary, 0, numIndexes)
				for i, idxID := range indexIDs {
					res = append(res, &datapb.SegmentIndexSummary{
						IndexId:     idxID,
						BuildId:     baseBuildID + int64(i),
						HasArtifact: true,
					})
				}
				return res
			}

			// Seg 1: all summaries finished, no tasks -> ready.
			// Seg 2: missing last summary (numIndexes-1 summaries) -> not ready (O(1) count fast reject).
			// Seg 3: missing last summary + 1 unrelated summary (numIndexes summaries total) -> not ready (map path must not leak Seg 1 entries).
			// Seg 4: all summaries finished, BUT task on last index has SAME BuildID with state Failed -> NOT ready (task takes precedence).
			// Seg 5: all summaries finished, BUT task on last index has SAME BuildID with IsDeleted=true -> NOT ready (task takes precedence).
			// Seg 6: all summaries finished, task on last index has SAME BuildID with state Finished -> ready.
			// Seg 7: all summaries finished, task on last index has OLDER BuildID with state Failed -> ready (newer summary wins).
			// Seg 8: all summaries finished, task on last index has NEWER BuildID with state InProgress -> NOT ready (newer task wins).
			seg2Sums := makeFullSummaries(200)[:numIndexes-1]
			seg3Sums := append(append([]*datapb.SegmentIndexSummary(nil), makeFullSummaries(300)[:numIndexes-1]...), &datapb.SegmentIndexSummary{
				IndexId: 9999, BuildId: 399, HasArtifact: true,
			})

			store := metacache.NewMetaStore(nil)
			store.LoadSegments([]*datapb.SegmentInfo{
				{ID: 1, CollectionID: collID, State: commonpb.SegmentState_Flushed, IndexSummaries: makeFullSummaries(100)},
				{ID: 2, CollectionID: collID, State: commonpb.SegmentState_Flushed, IndexSummaries: seg2Sums},
				{ID: 3, CollectionID: collID, State: commonpb.SegmentState_Flushed, IndexSummaries: seg3Sums},
				{ID: 4, CollectionID: collID, State: commonpb.SegmentState_Flushed, IndexSummaries: makeFullSummaries(400)},
				{ID: 5, CollectionID: collID, State: commonpb.SegmentState_Flushed, IndexSummaries: makeFullSummaries(500)},
				{ID: 6, CollectionID: collID, State: commonpb.SegmentState_Flushed, IndexSummaries: makeFullSummaries(600)},
				{ID: 7, CollectionID: collID, State: commonpb.SegmentState_Flushed, IndexSummaries: makeFullSummaries(700)},
				{ID: 8, CollectionID: collID, State: commonpb.SegmentState_Flushed, IndexSummaries: makeFullSummaries(800)},
			})
			im.summarySource = store

			lastIdx := indexIDs[numIndexes-1]
			lastOffset := int64(numIndexes - 1)
			addTask := func(segID, buildID UniqueID, state commonpb.IndexState, deleted bool) {
				m := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
				m.Insert(lastIdx, &model.SegmentIndex{
					SegmentID:    segID,
					CollectionID: collID,
					IndexID:      lastIdx,
					BuildID:      buildID,
					IndexState:   state,
					IsDeleted:    deleted,
				})
				im.SegmentIndexes.Insert(segID, m)
			}
			addTask(4, 400+lastOffset, commonpb.IndexState_Failed, false)
			addTask(5, 500+lastOffset, commonpb.IndexState_Finished, true)
			addTask(6, 600+lastOffset, commonpb.IndexState_Finished, false)
			addTask(7, 700+lastOffset-1, commonpb.IndexState_Failed, false)
			addTask(8, 800+lastOffset+1, commonpb.IndexState_InProgress, false)

			got := im.GetIndexedSegments(collID, []UniqueID{1, 2, 3, 4, 5, 6, 7, 8}, []UniqueID{scalarField})
			assert.Equal(t, []int64{1, 6, 7}, got)
		})
	}
}

func TestIndexMeta_RegisterIndexDropCallbackOutsideLocks(t *testing.T) {
	const (
		collID UniqueID = 42
		idxID  UniqueID = 1001
	)
	cat := metastoremocks.NewGenericCatalog(t)
	im := &IndexMeta{
		Catalog:        cat,
		Indexes:        make(map[UniqueID]map[UniqueID]*model.Index),
		SegmentIndexes: typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
	}
	im.Indexes[collID] = map[UniqueID]*model.Index{
		idxID: {CollectionID: collID, FieldID: 102, IndexID: idxID, IndexName: "scalar_idx"},
	}

	var notified []UniqueID
	var remainingInCallback int
	im.RegisterIndexDropCallback(func(id UniqueID) {
		notified = append(notified, id)
		// Acquiring fieldIndexLock.RLock inside callback proves notification runs outside fieldIndexLock.
		remainingInCallback = len(im.GetIndexesForCollection(id, ""))
	})

	cat.EXPECT().Update(mock.Anything, mock.Anything).Return(nil).Once()
	require.NoError(t, im.MarkIndexAsDeleted(context.Background(), collID, []UniqueID{idxID}))
	assert.Equal(t, []UniqueID{collID}, notified)
	assert.Equal(t, 0, remainingInCallback, "deleted index must already be published before callback fires")

	// Idempotent re-drop of already deleted index must not notify again.
	require.NoError(t, im.MarkIndexAsDeleted(context.Background(), collID, []UniqueID{idxID}))
	assert.Len(t, notified, 1)
}
