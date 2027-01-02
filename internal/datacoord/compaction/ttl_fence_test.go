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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/view"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

type testSnapshotProtection struct {
	blocked map[int64]bool
}

func (p testSnapshotProtection) IsSegmentCompactionProtected(int64) bool { return false }
func (p testSnapshotProtection) IsCollectionCompactionBlocked(collectionID int64) bool {
	return p.blocked[collectionID]
}

type testPKUniqueJobFence struct {
	blocked   map[int64]bool
	ttlPaused map[int64]bool
}

func (f testPKUniqueJobFence) IsCollectionCompactionBlocked(collectionID int64) bool {
	return f.blocked[collectionID]
}

func (f testPKUniqueJobFence) IsCollectionTTLCompactionPaused(collectionID int64) bool {
	return f.ttlPaused[collectionID]
}

func TestTTLCompactionFence_BlocksExpiryAndL0(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()

	const (
		blockedCollID int64 = 101
		snapCollID    int64 = 102
		freeCollID    int64 = 103
	)

	t.Run("meta 3-way split isolates snapshot protection and PKUniqueJob fence", func(t *testing.T) {
		mt := &meta.Meta{
			CompactionProtection: testSnapshotProtection{blocked: map[int64]bool{snapCollID: true}},
		}
		mt.SetPKUniqueJobFence(testPKUniqueJobFence{
			blocked:   map[int64]bool{blockedCollID: true},
			ttlPaused: map[int64]bool{blockedCollID: true},
		})

		assert.False(t, mt.IsSnapshotCompactionBlocked(blockedCollID))
		assert.True(t, mt.IsPKUniqueJobCompactionBlocked(blockedCollID))
		assert.True(t, mt.IsCollectionCompactionBlocked(blockedCollID))
		assert.True(t, mt.IsCollectionTTLCompactionPaused(blockedCollID))

		assert.True(t, mt.IsSnapshotCompactionBlocked(snapCollID))
		assert.False(t, mt.IsPKUniqueJobCompactionBlocked(snapCollID))
		assert.True(t, mt.IsCollectionCompactionBlocked(snapCollID))
		assert.False(t, mt.IsCollectionTTLCompactionPaused(snapCollID))

		assert.False(t, mt.IsCollectionCompactionBlocked(freeCollID))
		assert.False(t, mt.IsCollectionTTLCompactionPaused(freeCollID))
	})

	t.Run("ShouldCompactExpiry, ShouldCompactExpiryWithTTLField, and ShouldDoSingleCompaction respect TTL pause", func(t *testing.T) {
		Params.Save(Params.DataCoordCfg.CompactionExpiryTolerance.Key, "0")
		t.Cleanup(func() { Params.Reset(Params.DataCoordCfg.CompactionExpiryTolerance.Key) })

		mt := &meta.Meta{}
		fence := testPKUniqueJobFence{
			ttlPaused: map[int64]bool{blockedCollID: true},
		}
		mt.SetPKUniqueJobFence(fence)
		trigger := &compactionTrigger{meta: mt}

		now := time.Now()
		expireTS := tsoutil.ComposeTSByTime(now)
		oldTS := tsoutil.ComposeTSByTime(now.Add(-2 * time.Hour))
		ct := &view.CompactTime{
			StartTime:     expireTS,
			ExpireTime:    expireTS,
			CollectionTTL: time.Hour,
		}

		makeExpiredSeg := func(collID int64, withDeletes bool) *meta.SegmentInfo {
			seg := &meta.SegmentInfo{
				SegmentInfo: &datapb.SegmentInfo{
					ID:            10,
					CollectionID:  collID,
					PartitionID:   20,
					InsertChannel: "ch-1",
					State:         commonpb.SegmentState_Flushed,
					NumOfRows:     100,
					Stats: &datapb.Statistics{
						TimestampFrom:      oldTS,
						TimestampQuantiles: []int64{int64(oldTS), int64(oldTS), int64(oldTS), int64(oldTS), int64(oldTS)},
						InsertBinlogSize:   100 << 20,
					},
					ExpirQuantiles: []int64{
						now.Add(-time.Hour).UnixMicro(),
						now.Add(-time.Minute).UnixMicro(),
						now.Add(time.Hour).UnixMicro(),
						now.Add(2 * time.Hour).UnixMicro(),
						now.Add(3 * time.Hour).UnixMicro(),
					},
				},
			}
			if withDeletes {
				seg.Stats.DeleteNumRows = 90
			}
			return seg
		}

		// Baseline: unpaused collection triggers all three TTL paths.
		freeSeg := makeExpiredSeg(freeCollID, false)
		assert.True(t, trigger.ShouldCompactExpiry(oldTS, ct, freeSeg))
		assert.True(t, trigger.ShouldCompactExpiryWithTTLField(ct, freeSeg))
		assert.True(t, trigger.ShouldDoSingleCompaction(freeSeg, ct))

		// Paused collection: all TTL expiry triggers return false.
		pausedSeg := makeExpiredSeg(blockedCollID, false)
		assert.False(t, trigger.ShouldCompactExpiry(oldTS, ct, pausedSeg))
		assert.False(t, trigger.ShouldCompactExpiryWithTTLField(ct, pausedSeg))
		assert.False(t, trigger.ShouldDoSingleCompaction(pausedSeg, ct))

		// Paused collection with heavy deletions still passes deletion check in ShouldDoSingleCompaction.
		pausedDelSeg := makeExpiredSeg(blockedCollID, true)
		assert.True(t, trigger.ShouldDoSingleCompaction(pausedDelSeg, ct))
	})

	t.Run("L0CompactionPolicy blocks PKUniqueJob collection while keeping snapshot exemption", func(t *testing.T) {
		store := metacache.NewMetaStore(nil)
		mt := &meta.Meta{
			Segments:             meta.NewSegmentsInfo(store),
			MetaStore:            store,
			CompactionProtection: testSnapshotProtection{blocked: map[int64]bool{snapCollID: true}},
		}
		mt.SetPKUniqueJobFence(testPKUniqueJobFence{
			blocked:   map[int64]bool{blockedCollID: true},
			ttlPaused: map[int64]bool{blockedCollID: true},
		})

		addCollWithL0 := func(collID, segID int64) {
			store.PutCollection(&meta.CollectionInfo{
				ID:     collID,
				Schema: &schemapb.CollectionSchema{},
			})
			label := &view.CompactionGroupLabel{
				CollectionID: collID,
				PartitionID:  10,
				Channel:      "ch-1",
			}
			seg := policy.GenTestSegmentInfo(label, segID, datapb.SegmentLevel_L0, commonpb.SegmentState_Flushed)
			seg.DmlPosition = &msgpb.MsgPosition{Timestamp: 1}
			mt.Segments.SetSegment(segID, seg)
		}
		addCollWithL0(blockedCollID, 1)
		addCollWithL0(snapCollID, 2)

		alloc := allocator.NewMockAllocator(t)
		alloc.EXPECT().AllocID(mock.Anything).Return(int64(99), nil).Maybe()
		l0Policy := policy.NewL0CompactionPolicy(mt, alloc)

		events, err := l0Policy.Trigger(ctx)
		require.NoError(t, err)
		idleViews := events[policy.TriggerTypeLevelZeroViewIDLE]
		require.Len(t, idleViews, 1, "only snapshot-protected collection should emit L0 view; PKUniqueJob collection must be skipped")
		assert.Equal(t, snapCollID, idleViews[0].GetGroupLabel().CollectionID)

		// TriggerOneCollection (manual L0 trigger): PKUniqueJob blocked, snapshot allowed.
		viewsBlocked, _, err := l0Policy.TriggerOneCollection(ctx, blockedCollID)
		require.NoError(t, err)
		assert.Empty(t, viewsBlocked)

		viewsSnap, _, err := l0Policy.TriggerOneCollection(ctx, snapCollID)
		require.NoError(t, err)
		assert.Len(t, viewsSnap, 1)
	})

	t.Run("SingleCompactionPolicy TriggerSegmentSortCompaction and Clustering TriggerOneCollection honor PKUniqueJob block", func(t *testing.T) {
		store := metacache.NewMetaStore(nil)
		mt := &meta.Meta{
			Segments:  meta.NewSegmentsInfo(store),
			MetaStore: store,
		}
		mt.SetPKUniqueJobFence(testPKUniqueJobFence{
			blocked: map[int64]bool{blockedCollID: true},
		})
		seg := &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:            500,
				CollectionID:  blockedCollID,
				PartitionID:   10,
				InsertChannel: "ch-1",
				Level:         datapb.SegmentLevel_L1,
				State:         commonpb.SegmentState_Flushed,
				IsSorted:      false,
			},
		}
		mt.Segments.SetSegment(500, seg)

		handler := meta.NewNMockHandler(t)
		alloc := allocator.NewMockAllocator(t)
		singlePolicy := policy.NewSingleCompactionPolicy(mt, nil, alloc, handler)
		assert.Nil(t, singlePolicy.TriggerSegmentSortCompaction(ctx, 500))

		clusteringPolicy := policy.NewClusteringCompactionPolicy(mt, nil, nil, alloc, handler)
		views, _, err := clusteringPolicy.TriggerOneCollection(ctx, blockedCollID, true)
		require.NoError(t, err)
		assert.Empty(t, views)
	})

	t.Run("CompactionTask BuildCompactionRequest propagates DisableTtlFilter and zeroes CollectionTtl", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Version: 2,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
			},
		}
		segInfo := &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:            200,
				CollectionID:  blockedCollID,
				PartitionID:   10,
				InsertChannel: "ch-1",
				Level:         datapb.SegmentLevel_L1,
				State:         commonpb.SegmentState_Flushed,
				SchemaVersion: 2,
				Binlogs:       []*datapb.FieldBinlog{meta.GetFieldBinlogIDs(100, 1)},
			},
		}
		const ttl = int64(time.Hour)

		for _, tc := range []struct {
			name             string
			taskDisableFlag  bool
			metaTTLPaused    bool
			expectDisableTTL bool
			expectTTL        int64
		}{
			{
				name:             "neither task nor meta paused",
				taskDisableFlag:  false,
				metaTTLPaused:    false,
				expectDisableTTL: false,
				expectTTL:        ttl,
			},
			{
				name:             "persisted task DisableTtlFilter=true",
				taskDisableFlag:  true,
				metaTTLPaused:    false,
				expectDisableTTL: true,
				expectTTL:        0,
			},
			{
				name:             "live meta TTL pause on queued task",
				taskDisableFlag:  false,
				metaTTLPaused:    true,
				expectDisableTTL: true,
				expectTTL:        0,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				newMockMeta := func() *ctask.MockCompactionMeta {
					mt := ctask.NewMockCompactionMeta(t)
					mt.EXPECT().CompactionContext().Return(ctx).Maybe()
					mt.EXPECT().CompactionStorageRoot().Return("/tmp").Maybe()
					mt.EXPECT().GetSegmentChangeGroupBySegmentID(mock.Anything, mock.Anything).Return(nil).Maybe()
					mt.EXPECT().GetHealthySegment(mock.Anything, int64(200)).Return(segInfo).Maybe()
					mt.EXPECT().IsCollectionTTLCompactionPaused(blockedCollID).Return(tc.metaTTLPaused).Maybe()
					return mt
				}
				newAlloc := func() *allocator.MockAllocator {
					alloc := allocator.NewMockAllocator(t)
					alloc.EXPECT().AllocN(mock.Anything).Return(int64(1000), int64(1100), nil).Maybe()
					return alloc
				}

				mixTask := ctask.NewMixCompactionTask(&datapb.CompactionTask{
					PlanID:                 1,
					CollectionID:           blockedCollID,
					PartitionID:            10,
					Channel:                "ch-1",
					Type:                   datapb.CompactionType_MixCompaction,
					CollectionTtl:          ttl,
					DisableTtlFilter:       tc.taskDisableFlag,
					InputSegments:          []int64{200},
					Schema:                 schema,
					MaxSize:                1 << 20,
					PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 500, End: 600},
				}, newAlloc(), newMockMeta(), nil, index.NewTestVersionManager())
				mixPlan, err := mixTask.BuildCompactionRequest()
				require.NoError(t, err)
				assert.Equal(t, tc.expectDisableTTL, mixPlan.GetDisableTtlFilter())
				assert.Equal(t, tc.expectTTL, mixPlan.GetCollectionTtl())

				clusteringTask := ctask.NewClusteringCompactionTask(&datapb.CompactionTask{
					PlanID:                 2,
					CollectionID:           blockedCollID,
					PartitionID:            10,
					Channel:                "ch-1",
					Type:                   datapb.CompactionType_ClusteringCompaction,
					CollectionTtl:          ttl,
					DisableTtlFilter:       tc.taskDisableFlag,
					InputSegments:          []int64{200},
					Schema:                 schema,
					ClusteringKeyField:     schema.Fields[1],
					MaxSize:                1 << 20,
					PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 500, End: 600},
				}, newAlloc(), newMockMeta(), nil, nil, nil, nil, nil, nil, nil, index.NewTestVersionManager())
				clusteringPlan, err := clusteringTask.BuildCompactionRequest()
				require.NoError(t, err)
				assert.Equal(t, tc.expectDisableTTL, clusteringPlan.GetDisableTtlFilter())
				assert.Equal(t, tc.expectTTL, clusteringPlan.GetCollectionTtl())

				bumpTask := ctask.NewBumpSchemaVersionTask(&datapb.CompactionTask{
					PlanID:                 3,
					CollectionID:           blockedCollID,
					PartitionID:            10,
					Channel:                "ch-1",
					Type:                   datapb.CompactionType_BumpSchemaVersionCompaction,
					CollectionTtl:          ttl,
					DisableTtlFilter:       tc.taskDisableFlag,
					InputSegments:          []int64{200},
					Schema:                 schema,
					MaxSize:                1 << 20,
					PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 500, End: 600},
				}, newAlloc(), newMockMeta(), nil, index.NewTestVersionManager())
				bumpPlan, err := bumpTask.BuildCompactionRequest()
				require.NoError(t, err)
				assert.Equal(t, tc.expectDisableTTL, bumpPlan.GetDisableTtlFilter())
				assert.Equal(t, tc.expectTTL, bumpPlan.GetCollectionTtl())
			})
		}
	})

	t.Run("CompactionTriggerManager submits tasks with DisableTtlFilter=true when TTL paused", func(t *testing.T) {
		mt := &meta.Meta{}
		mt.SetPKUniqueJobFence(testPKUniqueJobFence{
			ttlPaused: map[int64]bool{blockedCollID: true},
		})
		handler := meta.NewNMockHandler(t)
		schema := &schemapb.CollectionSchema{
			Version: 2,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
			},
		}
		coll := &meta.CollectionInfo{
			ID:     blockedCollID,
			Schema: schema,
			Properties: []*commonpb.KeyValuePair{
				{Key: common.CollectionTTLConfigKey, Value: "3600"},
			},
		}
		handler.EXPECT().GetCollection(mock.Anything, blockedCollID).Return(coll, nil).Maybe()

		alloc := allocator.NewMockAllocator(t)
		alloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
			return 1000, 1000 + n, nil
		}).Maybe()

		var submitted []*datapb.CompactionTask
		inspector := NewMockCompactionInspector(t)
		inspector.EXPECT().EnqueueCompaction(mock.Anything).RunAndReturn(func(task *datapb.CompactionTask) error {
			submitted = append(submitted, task)
			return nil
		}).Times(4)

		indexMeta := &index.IndexMeta{}
		mgr := &CompactionTriggerManager{
			meta:      mt,
			handler:   handler,
			allocator: alloc,
			inspector: inspector,
			indexMeta: indexMeta,
		}
		label := &view.CompactionGroupLabel{CollectionID: blockedCollID, PartitionID: 10, Channel: "ch-1"}
		segView := &view.SegmentView{
			ID:        200,
			Label:     label,
			Size:      1024,
			NumOfRows: 100,
		}
		segInfo := &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:            200,
				CollectionID:  blockedCollID,
				PartitionID:   10,
				InsertChannel: "ch-1",
				NumOfRows:     100,
			},
		}

		require.True(t, mgr.SubmitSingleViewToScheduler(ctx, &policy.MixSegmentView{
			Label: label, Segments: []*view.SegmentView{segView}, CollectionTTL: time.Hour, TriggerID: 1,
		}, policy.TriggerTypeSingle))
		require.True(t, mgr.SubmitClusteringViewToScheduler(ctx, &policy.ClusteringSegmentsView{
			Label: label, Segments: []*view.SegmentView{segView}, ClusteringKeyField: schema.Fields[1], CollectionTTL: time.Hour, TriggerID: 2,
		}))
		require.True(t, mgr.SubmitForceMergeViewToScheduler(ctx, &view.ForceMergeSegmentView{
			Label: label, Segments: []*meta.SegmentInfo{segInfo}, CollectionTTL: time.Hour, TriggerID: 3,
			ConfigMaxSize: 1 << 20, ExpectedTargetSize: 2 << 20, TargetSegmentSize: 2 << 20,
		}))
		require.True(t, mgr.SubmitBumpSchemaVersionViewToScheduler(ctx, &policy.BumpSchemaVersionView{
			Label: label, Segments: []*view.SegmentView{segView}, TriggerID: 4, Schema: schema,
		}))

		require.Len(t, submitted, 4)
		for _, task := range submitted {
			assert.True(t, task.GetDisableTtlFilter(), "task type %s must inherit DisableTtlFilter=true", task.GetType())
		}
	})

	t.Run("saveManualRewriteCompactionTarget distinguishes snapshot vs PKUniqueJob block reason", func(t *testing.T) {
		mt := &meta.Meta{
			CompactionProtection: testSnapshotProtection{blocked: map[int64]bool{snapCollID: true}},
		}
		mt.SetPKUniqueJobFence(testPKUniqueJobFence{
			blocked: map[int64]bool{blockedCollID: true},
		})
		mgr := &CompactionTriggerManager{meta: mt}

		_, err := mgr.saveManualRewriteCompactionTarget(ctx, &milvuspb.ManualCompactionRequest{CollectionID: blockedCollID})
		require.ErrorIs(t, err, merr.ErrCompactionBlocked)
		assert.Contains(t, err.Error(), "active primary key unique job")

		_, err = mgr.saveManualRewriteCompactionTarget(ctx, &milvuspb.ManualCompactionRequest{CollectionID: snapCollID})
		require.ErrorIs(t, err, merr.ErrCompactionBlocked)
		assert.Contains(t, err.Error(), "pending snapshot or unloaded snapshot RefIndex")
	})

	t.Run("Inspector EnqueueCompaction rejects L0 admission under PKUniqueJobFence while preserving snapshot exemption", func(t *testing.T) {
		mt, err := meta.NewMemoryMeta(t)
		require.NoError(t, err)
		mt.CompactionProtection = testSnapshotProtection{blocked: map[int64]bool{snapCollID: true}}
		mt.SetPKUniqueJobFence(testPKUniqueJobFence{
			blocked: map[int64]bool{blockedCollID: true},
		})
		plans, err := ctask.NewCompactionTaskMeta(ctx, mt.Catalog)
		require.NoError(t, err)

		require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:            601,
			CollectionID:  blockedCollID,
			PartitionID:   10,
			InsertChannel: "ch-1",
			Level:         datapb.SegmentLevel_L0,
			State:         commonpb.SegmentState_Flushed,
		})))
		require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:            602,
			CollectionID:  snapCollID,
			PartitionID:   10,
			InsertChannel: "ch-1",
			Level:         datapb.SegmentLevel_L0,
			State:         commonpb.SegmentState_Flushed,
		})))

		alloc := allocator.NewMockAllocator(t)
		alloc.EXPECT().AllocTimestamp(mock.Anything).Return(uint64(100), nil).Once()
		inspector := NewCompactionInspector(mt, plans, nil, nil, nil, nil, nil, alloc, nil, nil, nil, index.NewTestVersionManager())

		blockedL0 := &datapb.CompactionTask{
			PlanID:        8001,
			TriggerID:     1,
			Type:          datapb.CompactionType_Level0DeleteCompaction,
			CollectionID:  blockedCollID,
			PartitionID:   10,
			Channel:       "ch-1",
			InputSegments: []int64{601},
		}
		err = inspector.EnqueueCompaction(blockedL0)
		require.ErrorIs(t, err, merr.ErrCompactionPlanConflict)
		assert.Contains(t, err.Error(), "active pk unique job")
		assert.False(t, mt.GetSegment(ctx, 601).IsCompacting)
		assert.Zero(t, inspector.queueTasks.Len())

		// Recovery/direct claim path also enforces the fence via ValidateSegmentStateBeforeCompleteCompactionMutation.
		err = inspector.claimCompactionInputs(blockedL0)
		require.ErrorIs(t, err, merr.ErrCompactionBlocked)
		assert.Contains(t, err.Error(), "active primary key unique job")
		assert.False(t, mt.GetSegment(ctx, 601).IsCompacting)

		err = inspector.EnqueueCompaction(&datapb.CompactionTask{
			PlanID:        8002,
			TriggerID:     2,
			Type:          datapb.CompactionType_Level0DeleteCompaction,
			CollectionID:  snapCollID,
			PartitionID:   10,
			Channel:       "ch-1",
			InputSegments: []int64{602},
		})
		require.NoError(t, err)
		assert.True(t, mt.GetSegment(ctx, 602).IsCompacting)
		assert.Equal(t, 1, inspector.queueTasks.Len())
	})

	t.Run("global mix-compaction tick skips blocked collections before collection lookup or ID allocation", func(t *testing.T) {
		pt := paramtable.Get()
		pt.Save(pt.DataCoordCfg.IndexBasedCompaction.Key, "false")
		pt.Save(pt.DataCoordCfg.MinSegmentToMerge.Key, "2")
		t.Cleanup(func() {
			pt.Reset(pt.DataCoordCfg.IndexBasedCompaction.Key)
			pt.Reset(pt.DataCoordCfg.MinSegmentToMerge.Key)
		})

		mt, err := meta.NewMemoryMeta(t)
		require.NoError(t, err)
		mt.CompactionProtection = testSnapshotProtection{blocked: map[int64]bool{snapCollID: true}}
		mt.SetPKUniqueJobFence(testPKUniqueJobFence{
			blocked: map[int64]bool{blockedCollID: true},
		})

		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			},
		}
		addMergeablePair := func(collID, firstSegID int64, ch string) {
			mt.AddCollection(&meta.CollectionInfo{ID: collID, Schema: schema})
			for i := int64(0); i < 2; i++ {
				seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
					ID:             firstSegID + i,
					CollectionID:   collID,
					PartitionID:    10,
					InsertChannel:  ch,
					Level:          datapb.SegmentLevel_L1,
					State:          commonpb.SegmentState_Flushed,
					NumOfRows:      10,
					MaxRowNum:      1000,
					LastExpireTime: 100,
					IsSorted:       true,
					Binlogs: []*datapb.FieldBinlog{{
						FieldID: 100,
						Binlogs: []*datapb.Binlog{{LogID: firstSegID + i, EntriesNum: 10, LogSize: 100, MemorySize: 100}},
					}},
				})
				seg.LastFlushTime = time.Now()
				require.NoError(t, mt.AddSegment(ctx, seg))
			}
		}
		addMergeablePair(blockedCollID, 701, "ch-blocked")
		addMergeablePair(snapCollID, 711, "ch-snap")
		addMergeablePair(freeCollID, 721, "ch-free")

		// Only freeCollID may be looked up, allocated IDs, or enqueued.
		handler := meta.NewNMockHandler(t)
		handler.EXPECT().GetCollection(mock.Anything, freeCollID).Return(&meta.CollectionInfo{
			ID:     freeCollID,
			Schema: schema,
		}, nil).Once()

		alloc := allocator.NewMockAllocator(t)
		alloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
			return 9000, 9000 + n, nil
		}).Once()

		var enqueuedColls []int64
		inspector := NewMockCompactionInspector(t)
		inspector.EXPECT().isFull().Return(false).Maybe()
		inspector.EXPECT().EnqueueCompaction(mock.Anything).RunAndReturn(func(task *datapb.CompactionTask) error {
			enqueuedColls = append(enqueuedColls, task.GetCollectionID())
			return nil
		}).Once()

		tr := &compactionTrigger{
			meta:      mt,
			handler:   handler,
			allocator: alloc,
			inspector: inspector,
			indexMeta: &index.IndexMeta{},
		}
		require.NoError(t, tr.handleSignal(NewCompactionSignal()))
		assert.Equal(t, []int64{freeCollID}, enqueuedColls)
	})
}
