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

package task

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const (
	mib = int64(1) << 20
	gib = int64(1) << 30
)

// newTaskMeta is a compaction task meta whose catalog accepts every save, for
// tests that drive CreateTaskOnWorker.
func newTaskMeta(t *testing.T) *CompactionTaskMeta {
	catalog := mocks.NewGenericCatalog(t)
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).Return(nil).Maybe()
	return NewCompactionTaskMetaOverCatalog(catalog)
}

func TestCompactionTaskResource_Mix(t *testing.T) {
	paramtable.Init()
	mt := NewDefaultMockCompactionMeta(t)
	calls := 0
	mt.EXPECT().GetHealthySegment(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, id int64) *meta.SegmentInfo {
		calls++
		return &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: id, NumOfRows: 100, Stats: &datapb.Statistics{InsertBinlogSize: 100 * mib},
		}}
	})
	task := NewMixCompactionTask(&datapb.CompactionTask{PlanID: 1, Type: datapb.CompactionType_MixCompaction, InputSegments: []int64{10, 11}, Schema: taskresource.FixtureSchema()},
		nil, mt, nil, index.NewTestVersionManager())
	// Streamed input: the sum of both segments, well under one output segment.
	assert.Equal(t, taskresource.MixCompaction(200*mib, 0, 0, nil, false), task.GetTaskResource())
	assert.Equal(t, taskcommon.Resource{CPU: taskresource.MixCompactionCPU(), Memory: 400 * mib}, task.GetTaskResource())
	assert.Equal(t, 2, calls) // cached after the first walk
}

// Exercise the legacy merge-sort estimates even when the default PK
// policy sends all-sorted mix inputs through merge split.
func useSortedPKPolicy(t *testing.T) {
	t.Helper()
	key := &paramtable.Get().DataCoordCfg.SegmentPKReadyPolicy
	previous := key.SwapTempValue("sorted")
	t.Cleanup(func() { key.SwapTempValue(previous) })
}

func TestCompactionTaskResource_InlineText(t *testing.T) {
	paramtable.Init()
	useSortedPKPolicy(t)
	key := paramtable.Get().DataNodeCfg.UseMergeSort.Key
	defer paramtable.Get().Reset(key)
	assert.NoError(t, paramtable.Get().Save(key, "true"))
	for _, tc := range []struct {
		name       string
		kind       datapb.CompactionType
		sorted     bool
		size, want int64
	}{
		{"merge split", datapb.CompactionType_MixCompaction, false, 100, 200},
		{"merge sort", datapb.CompactionType_MixCompaction, true, 100, 1024},
		{"merge sort below floor", datapb.CompactionType_MixCompaction, true, 400, 1024},
		{"merge sort at floor", datapb.CompactionType_MixCompaction, true, 512, 1024},
		{"large merge sort", datapb.CompactionType_MixCompaction, true, 768, 1536},
		{"sort", datapb.CompactionType_SortCompaction, false, 100, 1024},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mt := NewDefaultMockCompactionMeta(t)
			mt.EXPECT().GetHealthySegment(mock.Anything, int64(10)).Return(&meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
				ID: 10, NumOfRows: 100, IsSorted: tc.sorted, StorageVersion: 3,
				Stats: &datapb.Statistics{InsertBinlogSize: tc.size * mib},
			}})
			schema := taskresource.FixtureSchema()
			schema.Fields[2].TypeParams = append(schema.Fields[2].TypeParams,
				&commonpb.KeyValuePair{Key: "enable_match", Value: "true"},
				&commonpb.KeyValuePair{Key: "enable_analyzer", Value: "true"})
			task := NewMixCompactionTask(&datapb.CompactionTask{PlanID: 1, Type: tc.kind, InputSegments: []int64{10}, Schema: schema, MaxSize: 1024 * mib}, nil, mt, nil, index.NewTestVersionManager())
			assert.Equal(t, tc.want*mib, task.GetTaskResource().Memory)
		})
	}
}

func TestCompactionTaskResource_MixBoundedByOutput(t *testing.T) {
	paramtable.Init()
	for _, tc := range []struct {
		name          string
		version, want int64
	}{
		// Packed inputs stream through a single output segment.
		{"packed", 2, 2048 * mib},
		// A V1 input without per-chunk sizes may need its entire encoded and decoded data.
		{"legacy without chunk sizes", 0, (1024 + 2*900) * mib},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mt := NewDefaultMockCompactionMeta(t)
			mt.EXPECT().GetHealthySegment(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, id int64) *meta.SegmentInfo {
				return &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
					ID: id, StorageVersion: tc.version, NumOfRows: 100, Stats: &datapb.Statistics{InsertBinlogSize: 900 * mib},
				}}
			})
			task := NewMixCompactionTask(&datapb.CompactionTask{
				PlanID: 1, Type: datapb.CompactionType_MixCompaction, InputSegments: []int64{10, 11, 12},
				Schema: taskresource.FixtureSchema(), MaxSize: gib,
			}, nil, mt, nil, index.NewTestVersionManager())
			assert.Equal(t, taskcommon.Resource{CPU: taskresource.MixCompactionCPU(), Memory: tc.want}, task.GetTaskResource())
		})
	}
}

func TestGlobalStatsBackfillResourceSkipsDeleteMap(t *testing.T) {
	paramtable.Init()
	mt := NewDefaultMockCompactionMeta(t)
	mt.EXPECT().GetHealthySegment(mock.Anything, int64(10)).Return(&meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID: 10, StorageVersion: 3, ManifestPath: "manifest",
		Stats: &datapb.Statistics{InsertBinlogSize: 128 * mib, DeleteNumRows: 4 << 20},
	}}).Once()
	task := NewMixCompactionTask(&datapb.CompactionTask{
		Type: datapb.CompactionType_UpdateGlobalStatsCompaction, InputSegments: []int64{10},
		Schema: taskresource.FixtureSchema(), MaxSize: 128 * mib,
	}, nil, mt, nil, index.NewTestVersionManager())
	assert.Equal(t, taskresource.MixCompaction(128*mib, 0, 128*mib, nil, false), task.GetTaskResource())
}

func TestCompactionTaskResource_MixDeleteMaps(t *testing.T) {
	paramtable.Init()
	useSortedPKPolicy(t)
	for _, sorted := range []bool{false, true} {
		mt := NewDefaultMockCompactionMeta(t)
		for _, id := range []int64{10, 11} {
			mt.EXPECT().GetHealthySegment(mock.Anything, id).Return(&meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
				ID: id, StorageVersion: 3, IsSorted: sorted, ManifestPath: "manifest",
				Stats: &datapb.Statistics{InsertBinlogSize: 128 * mib, DeleteNumRows: 4 << 20},
			}}).Once()
		}
		task := NewMixCompactionTask(&datapb.CompactionTask{
			Type:          datapb.CompactionType_MixCompaction,
			InputSegments: []int64{10, 11}, Schema: taskresource.FixtureSchema(), MaxSize: 128 * mib,
		},
			nil, mt, nil, index.NewTestVersionManager())
		expected := 128*mib + 256*mib
		if sorted {
			expected += 256 * mib
		}
		assert.Equal(t, expected, task.GetTaskResource().Memory)
	}
}

func TestCompactionTaskResource_MergeSplitResidentReader(t *testing.T) {
	paramtable.Init()
	mt := NewDefaultMockCompactionMeta(t)
	for i, size := range []int64{192 * mib, 64 * mib} {
		id := int64(i + 10)
		mt.EXPECT().GetHealthySegment(mock.Anything, id).Return(&meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: id, Stats: &datapb.Statistics{InsertBinlogSize: size, DeleteNumRows: int64(i+1) << 20},
			Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{MemorySize: size, LogSize: size / 2}}}},
		}}).Once()
	}
	task := NewMixCompactionTask(&datapb.CompactionTask{
		Type:          datapb.CompactionType_MixCompaction,
		InputSegments: []int64{10, 11}, Schema: taskresource.FixtureSchema(), MaxSize: 128 * mib,
	},
		nil, mt, nil, index.NewTestVersionManager())
	// The two resident sets are 288+64 and 96+128 MiB. Only one is live at a time.
	assert.Equal(t, (128+288+64)*mib, task.GetTaskResource().Memory)
}

func TestCompactionTaskResource_MergeSortResidentReaders(t *testing.T) {
	paramtable.Init()
	useSortedPKPolicy(t)
	params := paramtable.Get()
	params.Save(params.DataNodeCfg.UseMergeSort.Key, "true")
	params.Save(params.DataNodeCfg.MaxSegmentMergeSort.Key, "30")
	defer params.Reset(params.DataNodeCfg.UseMergeSort.Key)
	defer params.Reset(params.DataNodeCfg.MaxSegmentMergeSort.Key)

	mt := NewDefaultMockCompactionMeta(t)
	ids := make([]int64, 30)
	for i := range ids {
		ids[i] = int64(i + 1)
		mt.EXPECT().GetHealthySegment(mock.Anything, ids[i]).Return(&meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: ids[i], IsSorted: true,
			Stats: &datapb.Statistics{InsertBinlogSize: 64 * mib},
			Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{
				{MemorySize: 64 * mib, LogSize: 32 * mib},
			}}},
		}}).Once()
	}
	task := NewMixCompactionTask(&datapb.CompactionTask{PlanID: 1, Type: datapb.CompactionType_MixCompaction, InputSegments: ids, Schema: taskresource.FixtureSchema()},
		nil, mt, nil, index.NewTestVersionManager())
	// Every V1 reader retains a 32MiB binlog while decoding its 64MiB input.
	// The sum alone exceeds segment.maxSize; the writer needs its own budget.
	output := params.DataCoordCfg.SegmentMaxSize.GetAsInt64() * mib
	want := taskcommon.Resource{CPU: taskresource.MixCompactionCPU(), Memory: 30*96*mib + output}
	assert.Equal(t, want, task.GetTaskResource())
	assert.Equal(t, want, task.GetTaskResource()) // cached
}

func TestCompactionTaskResource_MixSegmentMissing(t *testing.T) {
	paramtable.Init()
	mt := NewDefaultMockCompactionMeta(t)
	mt.EXPECT().GetHealthySegment(mock.Anything, int64(10)).Return(nil).Twice()
	task := NewMixCompactionTask(&datapb.CompactionTask{PlanID: 1, Type: datapb.CompactionType_MixCompaction, InputSegments: []int64{10}, Schema: taskresource.FixtureSchema()},
		nil, mt, nil, index.NewTestVersionManager())
	// Not resolvable: floor, and NOT cached so the next round retries.
	assert.Equal(t, taskresource.Default(), task.GetTaskResource())
	assert.Equal(t, taskresource.Default(), task.GetTaskResource())
}

func TestCompactionTaskResource_Sort(t *testing.T) {
	paramtable.Init()
	mt := NewDefaultMockCompactionMeta(t)
	calls := 0
	mt.EXPECT().GetHealthySegment(mock.Anything, int64(10)).RunAndReturn(func(ctx context.Context, id int64) *meta.SegmentInfo {
		calls++
		return &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 10, NumOfRows: 100,
			Stats: &datapb.Statistics{InsertBinlogSize: 3 * gib},
		}}
	})
	task := NewMixCompactionTask(&datapb.CompactionTask{PlanID: 1, Type: datapb.CompactionType_SortCompaction, InputSegments: []int64{10}},
		nil, mt, nil, index.NewTestVersionManager())
	assert.Equal(t, taskresource.SortCompaction(3*gib, nil, false), task.GetTaskResource())
	// Cached: the second call does not walk meta again.
	assert.Equal(t, taskresource.SortCompaction(3*gib, nil, false), task.GetTaskResource())
	assert.Equal(t, 1, calls)
}

func TestCompactionTaskResource_SortSegmentMissing(t *testing.T) {
	paramtable.Init()
	mt := NewDefaultMockCompactionMeta(t)
	mt.EXPECT().GetHealthySegment(mock.Anything, int64(10)).Return(nil).Twice()
	task := NewMixCompactionTask(&datapb.CompactionTask{PlanID: 1, Type: datapb.CompactionType_SortCompaction, InputSegments: []int64{10}},
		nil, mt, nil, index.NewTestVersionManager())
	// Not resolvable: floor, and NOT cached so the next round retries.
	assert.Equal(t, taskresource.Default(), task.GetTaskResource())
	assert.Equal(t, taskresource.Default(), task.GetTaskResource())
}

// TestCompactionTaskResource_SortUnsizedSegment covers a sort compaction whose
// input has neither a size nor a task target. Retry the estimate next round.
func TestCompactionTaskResource_SortUnsizedSegment(t *testing.T) {
	paramtable.Init()
	mt := NewDefaultMockCompactionMeta(t)
	mt.EXPECT().GetHealthySegment(mock.Anything, int64(10)).
		Return(&meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{ID: 10}}).Twice()
	task := NewMixCompactionTask(&datapb.CompactionTask{PlanID: 1, Type: datapb.CompactionType_SortCompaction, InputSegments: []int64{10}},
		nil, mt, nil, index.NewTestVersionManager())
	assert.Equal(t, taskresource.SortCompaction(taskresource.SegmentMaxSizeBytes(), nil, false), task.GetTaskResource())
	assert.Equal(t, taskresource.SortCompaction(taskresource.SegmentMaxSizeBytes(), nil, false), task.GetTaskResource())
}

func TestSortUsesTargetUntilInputIsMeasured(t *testing.T) {
	paramtable.Init()
	mt := NewDefaultMockCompactionMeta(t)
	segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{ID: 10}}
	mt.EXPECT().GetHealthySegment(mock.Anything, int64(10)).Return(segment).Twice()
	task := NewMixCompactionTask(&datapb.CompactionTask{
		PlanID: 1, Type: datapb.CompactionType_SortCompaction,
		InputSegments: []int64{10}, MaxSize: 128 * mib,
	}, nil, mt, nil, index.NewTestVersionManager())
	assert.Equal(t, taskresource.SortCompaction(128*mib, nil, false), task.GetTaskResource())
	segment.Stats = &datapb.Statistics{InsertBinlogSize: 3 * gib}
	assert.Equal(t, taskresource.SortCompaction(3*gib, nil, false), task.GetTaskResource())
}

func TestCompactionTaskResource_L0(t *testing.T) {
	paramtable.Init()
	mt := NewDefaultMockCompactionMeta(t)
	mt.EXPECT().GetHealthySegment(mock.Anything, int64(10)).Return(&meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID: 10, Stats: &datapb.Statistics{DeltaBinlogSize: 300 * mib},
	}}).Once()
	mt.EXPECT().GetHealthySegment(mock.Anything, int64(11)).Return(&meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID: 11, Stats: &datapb.Statistics{DeltaBinlogSize: 200 * mib},
	}}).Once()
	// The targets the plan will select: their PK stats logs are loaded in full.
	mt.EXPECT().SelectSegments(mock.Anything, mock.Anything, mock.Anything).Return([]*meta.SegmentInfo{
		{SegmentInfo: &datapb.SegmentInfo{ID: 20, Level: datapb.SegmentLevel_L1, Stats: &datapb.Statistics{StatsBinlogSize: 40 * mib}}},
		{SegmentInfo: &datapb.SegmentInfo{ID: 21, Level: datapb.SegmentLevel_L1, Stats: &datapb.Statistics{StatsBinlogSize: 60 * mib}}},
	}).Once()
	task := NewL0CompactionTask(&datapb.CompactionTask{PlanID: 1, Type: datapb.CompactionType_Level0DeleteCompaction, InputSegments: []int64{10, 11}}, nil, mt, nil)
	assert.Equal(t, taskresource.L0Compaction(500*mib, 100*mib), task.GetTaskResource())
	assert.Equal(t, taskresource.L0Compaction(500*mib, 100*mib), task.GetTaskResource()) // cached
	assert.Greater(t, task.GetTaskResource().Memory, taskresource.L0Compaction(500*mib, 0).Memory)
}

// A Sealed target cannot be dispatched yet and its final flush still adds
// stats logs, so a price that includes one is not cached: the round that
// dispatches the task prices the flushed target the plan will carry.
func TestCompactionTaskResource_L0SealedTargetNotCached(t *testing.T) {
	paramtable.Init()
	mt := NewDefaultMockCompactionMeta(t)
	mt.EXPECT().GetHealthySegment(mock.Anything, int64(10)).Return(&meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID: 10, Stats: &datapb.Statistics{DeltaBinlogSize: 300 * mib},
	}}).Times(2)
	target := func(state commonpb.SegmentState, stats int64) []*meta.SegmentInfo {
		return []*meta.SegmentInfo{{SegmentInfo: &datapb.SegmentInfo{
			ID: 20, Level: datapb.SegmentLevel_L1, State: state, Stats: &datapb.Statistics{StatsBinlogSize: stats},
		}}}
	}
	mt.EXPECT().SelectSegments(mock.Anything, mock.Anything, mock.Anything).Return(target(commonpb.SegmentState_Sealed, 10*mib)).Once()
	mt.EXPECT().SelectSegments(mock.Anything, mock.Anything, mock.Anything).Return(target(commonpb.SegmentState_Flushed, 80*mib)).Once()
	task := NewL0CompactionTask(&datapb.CompactionTask{PlanID: 1, Type: datapb.CompactionType_Level0DeleteCompaction, InputSegments: []int64{10}}, nil, mt, nil)

	res := task.GetTaskResource()
	assert.Equal(t, taskresource.L0Compaction(300*mib, 10*mib), res)

	// The target flushed: the full stats logs are priced, and now cached.
	res = task.GetTaskResource()
	assert.Equal(t, taskresource.L0Compaction(300*mib, 80*mib), res)
	assert.Equal(t, res, task.GetTaskResource()) // cached: Times(2)/Once hold
}

func TestCompactionTaskResource_L0SegmentMissing(t *testing.T) {
	paramtable.Init()
	mt := NewDefaultMockCompactionMeta(t)
	mt.EXPECT().GetHealthySegment(mock.Anything, int64(10)).Return(nil)
	task := NewL0CompactionTask(&datapb.CompactionTask{PlanID: 1, Type: datapb.CompactionType_Level0DeleteCompaction, InputSegments: []int64{10}}, nil, mt, nil)
	assert.Equal(t, taskresource.Default(), task.GetTaskResource())
}

func TestCompactionTaskResource_ClusteringAndBump(t *testing.T) {
	paramtable.Init()
	segmentOf := func(size int64) func(ctx context.Context, id int64) *meta.SegmentInfo {
		return func(ctx context.Context, id int64) *meta.SegmentInfo {
			return &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{ID: id, NumOfRows: 100, Stats: &datapb.Statistics{InsertBinlogSize: size}}}
		}
	}

	mt := NewDefaultMockCompactionMeta(t)
	makeSegment := segmentOf(128 * mib)
	for _, tc := range []struct {
		key    schemapb.DataType
		memory int64
	}{
		{schemapb.DataType_Int64, 2 * 384 * mib},
		{schemapb.DataType_FloatVector, 256 * mib},
	} {
		task := &datapb.CompactionTask{
			PlanID:             1,
			Type:               datapb.CompactionType_ClusteringCompaction,
			InputSegments:      []int64{10, 11, 12},
			MaxSize:            128 * mib,
			ClusteringKeyField: &schemapb.FieldSchema{DataType: tc.key},
		}
		clustering := NewClusteringCompactionTask(task,
			nil, mt, nil, nil, nil, nil, nil, nil, nil, index.NewTestVersionManager())
		mt.EXPECT().GetSegmentInfos(task.InputSegments).Return([]*meta.SegmentInfo{
			makeSegment(t.Context(), 10), makeSegment(t.Context(), 11), makeSegment(t.Context(), 12),
		}).Once()
		assert.Equal(t, taskcommon.Resource{CPU: 8, Memory: tc.memory}, clustering.GetTaskResource())
	}
	mt.EXPECT().GetSegmentInfos([]int64(nil)).Return(nil).Once()
	small := NewClusteringCompactionTask(&datapb.CompactionTask{PlanID: 2, Type: datapb.CompactionType_ClusteringCompaction, MaxSize: 128 * mib},
		nil, mt, nil, nil, nil, nil, nil, nil, nil, index.NewTestVersionManager())
	assert.Equal(t, 256*mib, small.GetTaskResource().Memory)

	bumpMeta := NewDefaultMockCompactionMeta(t)
	bumpMeta.EXPECT().GetHealthySegment(mock.Anything, int64(10)).RunAndReturn(segmentOf(300 * mib)).Once()
	bump := NewBumpSchemaVersionTask(&datapb.CompactionTask{PlanID: 1, Type: datapb.CompactionType_BumpSchemaVersionCompaction, InputSegments: []int64{10}, Schema: taskresource.FixtureSchema()},
		nil, bumpMeta, nil, index.NewTestVersionManager())
	assert.Equal(t, taskcommon.Resource{CPU: taskresource.MixCompactionCPU(), Memory: 600 * mib}, bump.GetTaskResource())

	bumpMissing := NewDefaultMockCompactionMeta(t)
	bumpMissing.EXPECT().GetHealthySegment(mock.Anything, int64(10)).Return(nil).Twice()
	bumpOrphan := NewBumpSchemaVersionTask(&datapb.CompactionTask{PlanID: 2, Type: datapb.CompactionType_BumpSchemaVersionCompaction, InputSegments: []int64{10}, Schema: taskresource.FixtureSchema()},
		nil, bumpMissing, nil, index.NewTestVersionManager())
	assert.Equal(t, taskresource.Default(), bumpOrphan.GetTaskResource())
	assert.Equal(t, taskresource.Default(), bumpOrphan.GetTaskResource())
}

// TestCompactionTaskResource_RequestCarriesEstimate proves the dispatch the
// worker receives ships exactly what GetTaskResource priced, for every
// compaction family whose plan is buildable without a full meta. The estimate
// travels in the CreateTask properties, not in the plan, so the assertion is on
// the argument handed to session.Cluster.CreateCompaction.
func TestCompactionTaskResource_RequestCarriesEstimate(t *testing.T) {
	paramtable.Init()

	newSegment := func(segID int64) *meta.SegmentInfo {
		return &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: segID, NumOfRows: 10, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed,
			Stats: &datapb.Statistics{InsertBinlogSize: 1024, DeltaBinlogSize: 1024},
		}}
	}
	newAlloc := func(t *testing.T) allocator.Allocator {
		alloc := allocator.NewMockAllocator(t)
		alloc.EXPECT().AllocN(mock.Anything).Return(100, 200, nil).Maybe()
		return alloc
	}

	// dispatched runs the task's real CreateTaskOnWorker against a mock cluster
	// and returns the resource it handed to CreateCompaction.
	dispatched := func(t *testing.T, task CompactionTask) taskcommon.Resource {
		var placed taskcommon.Resource
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().CreateCompaction(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
			func(_ int64, _ *datapb.CompactionPlan, _ int64, resource taskcommon.Resource) error {
				placed = resource
				return nil
			})
		task.CreateTaskOnWorker(1, cluster, task.GetTaskResource())
		return placed
	}

	t.Run("mix", func(t *testing.T) {
		mt := NewDefaultMockCompactionMeta(t)
		mt.EXPECT().GetHealthySegment(mock.Anything, mock.Anything).RunAndReturn(
			func(_ context.Context, segID int64) *meta.SegmentInfo { return newSegment(segID) })
		task := NewMixCompactionTask(&datapb.CompactionTask{
			PlanID: 1, Type: datapb.CompactionType_MixCompaction, InputSegments: []int64{10},
			Schema: &schemapb.CollectionSchema{Version: 1, Fields: taskresource.FixtureSchema().GetFields()},
		}, newAlloc(t), mt, newTaskMeta(t), index.NewTestVersionManager())
		assert.Equal(t, task.GetTaskResource(), dispatched(t, task))
	})

	t.Run("sort", func(t *testing.T) {
		mt := NewDefaultMockCompactionMeta(t)
		mt.EXPECT().GetHealthySegment(mock.Anything, mock.Anything).RunAndReturn(
			func(_ context.Context, segID int64) *meta.SegmentInfo { return newSegment(segID) })
		task := NewMixCompactionTask(&datapb.CompactionTask{
			PlanID: 1, Type: datapb.CompactionType_SortCompaction, InputSegments: []int64{10},
			Schema: &schemapb.CollectionSchema{Version: 1, Fields: taskresource.FixtureSchema().GetFields()},
		}, newAlloc(t), mt, newTaskMeta(t), index.NewTestVersionManager())
		assert.Equal(t, taskresource.SortCompaction(2048, task.GetTaskProto().GetSchema(), false), task.GetTaskResource())
		assert.Equal(t, task.GetTaskResource(), dispatched(t, task))
	})

	t.Run("l0", func(t *testing.T) {
		mt := NewDefaultMockCompactionMeta(t)
		mt.EXPECT().GetHealthySegment(mock.Anything, mock.Anything).RunAndReturn(
			func(_ context.Context, segID int64) *meta.SegmentInfo { return newSegment(segID) })
		// A target L1 segment, so the plan is a real compaction rather than the
		// fast-finish path that never reaches the worker.
		mt.EXPECT().SelectSegments(mock.Anything, mock.Anything, mock.Anything).Return(
			[]*meta.SegmentInfo{{SegmentInfo: &datapb.SegmentInfo{
				ID: 11, Level: datapb.SegmentLevel_L1, InsertChannel: "ch-1",
			}}}).Maybe()
		task := NewL0CompactionTask(&datapb.CompactionTask{
			PlanID: 1, Type: datapb.CompactionType_Level0DeleteCompaction, InputSegments: []int64{10},
			Channel: "ch-1", Schema: &schemapb.CollectionSchema{Version: 1, Fields: taskresource.FixtureSchema().GetFields()},
		}, newAlloc(t), mt, newTaskMeta(t))
		assert.Equal(t, task.GetTaskResource(), dispatched(t, task))
	})

	t.Run("bumpSchemaVersion", func(t *testing.T) {
		mt := NewDefaultMockCompactionMeta(t)
		mt.EXPECT().GetHealthySegment(mock.Anything, mock.Anything).RunAndReturn(
			func(_ context.Context, segID int64) *meta.SegmentInfo { return newSegment(segID) })
		task := NewBumpSchemaVersionTask(&datapb.CompactionTask{
			PlanID: 1, Type: datapb.CompactionType_BumpSchemaVersionCompaction, InputSegments: []int64{10},
			Schema: &schemapb.CollectionSchema{Version: 1, Fields: taskresource.FixtureSchema().GetFields()},
		}, newAlloc(t), mt, newTaskMeta(t), index.NewTestVersionManager())
		assert.Equal(t, task.GetTaskResource(), dispatched(t, task))
	})
}

func TestCompactionTaskResourcePackedMergeReaders(t *testing.T) {
	paramtable.Init()
	useSortedPKPolicy(t)
	params := paramtable.Get()
	params.Save(params.DataNodeCfg.UseMergeSort.Key, "true")
	params.Save(params.DataNodeCfg.MaxSegmentMergeSort.Key, "30")
	defer params.Reset(params.DataNodeCfg.UseMergeSort.Key)
	defer params.Reset(params.DataNodeCfg.MaxSegmentMergeSort.Key)
	for _, version := range []int64{2, 3} {
		mt := NewDefaultMockCompactionMeta(t)
		ids := make([]int64, 10)
		for i := range ids {
			ids[i] = int64(i + 1)
			segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
				ID: ids[i], NumOfRows: 1_000_000, IsSorted: true, StorageVersion: version,
				Stats: &datapb.Statistics{InsertBinlogSize: 512 * mib},
			}}
			if version == 3 {
				segment.ManifestPath = "manifest"
			}
			mt.EXPECT().GetHealthySegment(mock.Anything, ids[i]).Return(segment).Once()
		}
		task := NewMixCompactionTask(&datapb.CompactionTask{PlanID: 1, Type: datapb.CompactionType_MixCompaction, InputSegments: ids, Schema: taskresource.FixtureSchema(), MaxSize: 2 * gib}, nil, mt, nil, index.NewTestVersionManager())
		want := taskresource.MixCompaction(10*512*mib, 0, 2*gib, nil, true)
		assert.Equal(t, want, task.GetTaskResource())
	}
}
