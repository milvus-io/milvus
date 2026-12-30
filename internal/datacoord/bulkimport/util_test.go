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

package bulkimport

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/broker"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	mocks2 "github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/internal/util/importutilv2/importid"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
)

func TestCalculateTaskSlotMissingJob(t *testing.T) {
	mt := &Meta{Jobs: map[int64]ImportJob{}}
	pre := &PreImportTask{ImportMeta: mt}
	pre.Task.Store(&datapb.PreImportTask{JobID: 1})
	imp := &Task{ImportMeta: mt}
	imp.Task.Store(&datapb.ImportTaskV2{JobID: 1})
	require.EqualValues(t, 1, pre.GetTaskSlot())
	require.EqualValues(t, 1, imp.GetTaskSlot())
}

func TestCalculateTaskSlotSnapshotBudgets(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	for item, value := range map[*paramtable.ParamItem]string{
		&params.DataNodeCfg.ImportDeleteBufferSize:    "134217728",
		&params.DataCoordCfg.ImportMemoryLimitPerSlot: "167772160",
		&params.DataCoordCfg.ImportFileNumPerSlot:     "4",
	} {
		old := item.SwapTempValue(value)
		t.Cleanup(func() { item.SwapTempValue(old) })
	}
	for _, tc := range []struct {
		name                        string
		version                     uint32
		files, channels, partitions int
		mapped, l0                  bool
		preSlots, importSlots       int
	}{
		{"empty", 0, 0, 1, 1, false, false, 1, 1},
		{"ordinary_cpu", 0, 8, 2, 3, false, false, 2, max(2, int(importV2Slot(0, 0)))},
		{"ordinary_memory", 0, 1, 20, 1, false, false, 1, int(importV2Slot(0, 0))},
		{"legacy_l0", 0, 8, 20, 3, false, true, 2, 2},
		{"no_shared_l0", 1, 3, 2, 3, false, false, 3, 5},
		{"external_only", 2, 3, 2, 3, false, false, 3, 5},
		{"mapped", 3, 3, 2, 3, true, false, 3, 3},
		{"external_mapped", 4, 3, 2, 3, true, false, 3, 3},
		{"shared_once", 5, 3, 2, 3, false, false, 4, 5},
		{"external_shared", 6, 3, 2, 3, false, false, 4, 5},
		{"shared_mapped", 7, 3, 2, 3, true, false, 4, 4},
		{"external_shared_mapped", 8, 3, 2, 3, true, false, 4, 4},
		{"single_shared_reader", 5, 1, 1, 1, false, false, 2, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job := &Job{ImportJob: &datapb.ImportJob{
				JobID: 1, Vchannels: make([]string, tc.channels), PartitionIDs: make([]int64, tc.partitions),
			}}
			if tc.l0 {
				job.Options = []*commonpb.KeyValuePair{{Key: importutilv2.L0Import, Value: "true"}}
			}
			mt := &Meta{Jobs: map[int64]ImportJob{1: job}}
			files := make([]*datapb.ImportFileStats, tc.files)
			for i := range files {
				file := &internalpb.ImportFile{Id: int64(i + 1)}
				if tc.version != 0 {
					file.SnapshotSource = &internalpb.SnapshotImportSource{Version: tc.version}
					if tc.mapped {
						file.SnapshotSource.TargetPartitionId = 10
					}
				}
				files[i] = &datapb.ImportFileStats{ImportFile: file}
			}
			pre := &PreImportTask{ImportMeta: mt}
			pre.Task.Store(&datapb.PreImportTask{JobID: 1, FileStats: files})
			imp := &Task{ImportMeta: mt}
			imp.Task.Store(&datapb.ImportTaskV2{JobID: 1, FileStats: files})
			if tc.version != 0 {
				tc.preSlots = int(meta.CeilDiv(pre.GetTaskResource().Memory, 160<<20))
				tc.importSlots = int(meta.CeilDiv(imp.GetTaskResource().Memory, 160<<20))
			}
			require.EqualValues(t, tc.preSlots, pre.GetTaskSlot())
			require.EqualValues(t, tc.importSlots, imp.GetTaskSlot())
		})
	}
	t.Run("legacy_l0_configured_budget", func(t *testing.T) {
		oldSlot := params.DataCoordCfg.ImportMemoryLimitPerSlot.SwapTempValue("67108864")
		defer params.DataCoordCfg.ImportMemoryLimitPerSlot.SwapTempValue(oldSlot)
		job := &Job{ImportJob: &datapb.ImportJob{
			JobID: 1, Options: []*commonpb.KeyValuePair{{Key: importutilv2.L0Import, Value: "true"}},
		}}
		mt := &Meta{Jobs: map[int64]ImportJob{1: job}}
		pre := &PreImportTask{ImportMeta: mt}
		pre.Task.Store(&datapb.PreImportTask{JobID: 1})
		require.EqualValues(t, 2, pre.GetTaskSlot(), "128 MiB uses two 64 MiB slots")
		oldDelete := params.DataNodeCfg.ImportDeleteBufferSize.SwapTempValue("16777216")
		defer params.DataNodeCfg.ImportDeleteBufferSize.SwapTempValue(oldDelete)
		require.EqualValues(t, 1, pre.GetTaskSlot(), "explicit 16 MiB retains the old slot cost")
	})
}

func TestImportUtil_NewPreImportTasks(t *testing.T) {
	fileGroups := [][]*internalpb.ImportFile{
		{
			{Id: 0, Paths: []string{"a.json"}},
			{Id: 1, Paths: []string{"b.json"}},
		},
		{
			{Id: 2, Paths: []string{"c.npy", "d.npy"}},
			{Id: 3, Paths: []string{"e.npy", "f.npy"}},
		},
	}
	job := &Job{
		ImportJob: &datapb.ImportJob{JobID: 1, CollectionID: 2},
	}
	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		id := rand.Int63()
		return id, id + n, nil
	})
	fileSizes := map[int64]int64{0: 8 << 20, 1: 16 << 20}
	tasks, err := NewPreImportTasks(fileGroups, job, alloc, nil, 128<<20, fileSizes)
	assert.NoError(t, err)
	assert.Equal(t, 2, len(tasks))
	for _, task := range tasks {
		require.EqualValues(t, 128<<20, task.(*PreImportTask).Task.Load().GetSegmentTargetBytes())
		for _, stat := range task.GetFileStats() {
			require.Equal(t, fileSizes[stat.GetImportFile().GetId()], stat.GetFileSize())
		}
	}
}

func TestPreImportFileSizes(t *testing.T) {
	paramtable.Init()
	cm := mocks2.NewChunkManager(t)
	cm.EXPECT().Size(mock.Anything, "a.json").Return(int64(8<<20), nil).Once()
	cm.EXPECT().Size(mock.Anything, "b.csv").Return(int64(2<<20), nil).Once()
	cm.EXPECT().Size(mock.Anything, "c.parquet").Return(int64(4<<20), nil).Once()
	cm.EXPECT().Size(mock.Anything, "d.npy").Return(int64(1<<20), nil).Once()
	cm.EXPECT().Size(mock.Anything, "e.npy").Return(int64(3<<20), nil).Once()
	cm.EXPECT().Size(mock.Anything, "missing.json").Return(0, errors.New("missing")).Once()
	job := &Job{ImportJob: &datapb.ImportJob{JobID: 1}}
	files := []*internalpb.ImportFile{
		{Id: 1, Paths: []string{"a.json"}},
		{Id: 2, Paths: []string{"b.csv"}},
		{Id: 3, Paths: []string{"c.parquet"}},
		{Id: 4, Paths: []string{"d.npy", "e.npy"}},
		{Id: 5, Paths: []string{"missing.json"}},
	}
	sizes := preImportFileSizes(context.Background(), &meta.Meta{ChunkManager: cm}, job, files)
	require.Equal(t, map[int64]int64{1: 8 << 20, 2: 2 << 20, 3: 4 << 20, 4: 4 << 20}, sizes)
}

func TestPreImportFileSizesPrefixes(t *testing.T) {
	for _, tc := range []struct {
		name    string
		paths   []string
		option  string
		objects map[string][]string
	}{
		{
			name: "backup", paths: []string{"insert", "delta"}, option: importutilv2.BackupFlag,
			objects: map[string][]string{"insert": {"insert/100/log1", "insert/100/log2"}, "delta": {"delta/log3"}},
		},
		{
			name: "l0", paths: []string{"delta"}, option: importutilv2.L0Import,
			objects: map[string][]string{"delta": {"delta/log1", "delta/log2", "delta/log3"}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cm := mocks2.NewChunkManager(t)
			for prefix, objects := range tc.objects {
				cm.EXPECT().WalkWithPrefix(mock.Anything, prefix, true, mock.Anything).RunAndReturn(
					func(_ context.Context, _ string, _ bool, walk storage.ChunkObjectWalkFunc) error {
						for _, object := range objects {
							if !walk(&storage.ChunkObjectInfo{FilePath: object}) {
								break
							}
						}
						return nil
					}).Once()
				for _, object := range objects {
					cm.EXPECT().Size(mock.Anything, object).Return(int64(8<<20), nil).Once()
				}
			}
			job := &Job{ImportJob: &datapb.ImportJob{JobID: 1, Options: []*commonpb.KeyValuePair{{Key: tc.option, Value: "true"}}}}
			files := []*internalpb.ImportFile{{Id: 1, Paths: tc.paths}}
			require.Equal(t, map[int64]int64{1: 24 << 20}, preImportFileSizes(context.Background(), &meta.Meta{ChunkManager: cm}, job, files))
		})
	}
}

func TestRestorePreImportSizes(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	cm := mocks2.NewChunkManager(t)
	cm.EXPECT().Size(mock.Anything, "old.json").Return(int64(1024), nil).Once()
	cm.EXPECT().Size(mock.Anything, "scan.csv").Return(int64(1024), nil).Once()
	cm.EXPECT().Size(mock.Anything, "missing.json").Return(0, errors.New("missing")).Once()
	files := []*internalpb.ImportFile{
		{Id: 1, Paths: []string{"old.json"}},
		{Id: 2, Paths: []string{"known.json"}},
		{Id: 3, Paths: []string{"scan.csv"}},
		{Id: 4, Paths: []string{"footer.parquet"}},
		{Id: 5, Paths: []string{"missing.json"}},
	}
	job := &Job{ImportJob: &datapb.ImportJob{JobID: 1, Files: files}}
	im := &Meta{Jobs: map[int64]ImportJob{1: job}}
	v2 := &PreImportTask{ImportMeta: im}
	v2.Task.Store(&datapb.PreImportTask{
		JobID: 1, State: datapb.ImportTaskStateV2_Pending, SegmentTargetBytes: 1 << 30,
		FileStats: []*datapb.ImportFileStats{{ImportFile: files[0]}, {ImportFile: files[1], FileSize: 2048}},
	})
	newScan := func(id int64) *preImportV3Task {
		return newPreImportTaskV3(&datapb.PreImportTaskV3{
			JobId: 1, State: datapb.ImportTaskStateV2_Pending, SegmentTargetBytes: 1 << 30,
			FileStats: []*datapb.ImportV3FileStats{{FileId: id}},
		}, im)
	}
	scan, footer, unavailable := newScan(3), newScan(4), newScan(5)
	completed := newScan(2)
	completed.setState(datapb.ImportTaskStateV2_Completed)
	restoreImportTaskSizes(ctx, &meta.Meta{ChunkManager: cm}, job, []ImportTask{v2, scan, footer, unavailable, completed})
	require.Equal(t, int64(3072), v2.ioBasis())
	require.Equal(t, int64(192<<20), v2.GetTaskResource().Memory)
	require.Equal(t, int64(1024), scan.ioBasis())
	require.Equal(t, int64(192<<20), scan.GetTaskResource().Memory)
	require.Zero(t, footer.GetV3FileStats()[0].GetFileSize())
	require.Zero(t, completed.GetV3FileStats()[0].GetFileSize())
	require.Equal(t, int64(3<<30), unavailable.GetTaskResource().Memory)
}

func TestRestoreReshardSizes(t *testing.T) {
	paramtable.Init()
	job := &Job{ImportJob: &datapb.ImportJob{JobID: 1}}
	im := &Meta{Jobs: map[int64]ImportJob{1: job}}
	stats := newPreImportTaskV3(&datapb.PreImportTaskV3{
		JobId: 1, State: datapb.ImportTaskStateV2_Completed,
		FileStats: []*datapb.ImportV3FileStats{
			{FileId: 1, TotalMemorySize: 48 << 20, FileSize: 1 << 20},
			{FileId: 2, FileSize: 16 << 20},
		},
	}, im)
	// All sizes below are in MiB. A partial sum must never reduce admission.
	for _, tc := range []struct {
		name                          string
		input, decoded, basis, memory int64
		ids                           []int64
	}{
		{"current", 256, 192, 256, 768, []int64{1}},
		{"legacy", 0, 192, 192, 576, []int64{1}},
		{"preimport", 0, 0, 64, 384, []int64{1, 2}},
		{"partial", 0, 0, 0, 3072, []int64{1, 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			record := &datapb.ReshardTask{
				JobId: 1, State: datapb.ImportTaskStateV2_Pending, FileIds: tc.ids,
				InputBytes: tc.input << 20, DecodedBytes: tc.decoded << 20,
				SegmentTargetBytes: 1 << 30, FragmentSizeBytes: 128 << 20,
			}
			task := newReshardTask(record, im, nil, nil)
			restoreImportTaskSizes(context.Background(), nil, job, []ImportTask{task, stats})
			require.Equal(t, tc.basis<<20, record.GetInputBytes())
			require.Equal(t, tc.decoded<<20, record.GetDecodedBytes())
			require.Equal(t, tc.memory<<20, task.GetTaskResource().Memory)
		})
	}
}

func TestPreImportFileSizesConcurrent(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cm := mocks2.NewChunkManager(t)
	started := make(chan struct{}, cap(preImportSizeSlots)+1)
	cm.EXPECT().Size(mock.Anything, "source").RunAndReturn(func(ctx context.Context, _ string) (int64, error) {
		started <- struct{}{}
		<-ctx.Done()
		return 0, ctx.Err()
	}).Times(cap(preImportSizeSlots))
	files := make([]*internalpb.ImportFile, cap(preImportSizeSlots)+1)
	for i := range files {
		files[i] = &internalpb.ImportFile{Id: int64(i + 1), Paths: []string{"source"}}
	}
	done := make(chan map[int64]int64, 1)
	go func() {
		done <- preImportFileSizes(ctx, &meta.Meta{ChunkManager: cm}, &Job{ImportJob: &datapb.ImportJob{JobID: 1}}, files)
	}()
	for range cap(preImportSizeSlots) {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("size lookups did not overlap")
		}
	}
	cancel()
	require.Empty(t, <-done)
}

func TestPreImportFileSizesSharedDeadline(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cm := mocks2.NewChunkManager(t)
	cm.EXPECT().Size(mock.Anything, "a.json").RunAndReturn(func(context.Context, string) (int64, error) {
		cancel()
		return 0, context.Canceled
	}).Once()
	mt := &meta.Meta{ChunkManager: cm}
	job := &Job{ImportJob: &datapb.ImportJob{JobID: 1}}
	require.Empty(t, preImportFileSizes(ctx, mt, job, []*internalpb.ImportFile{{Id: 1, Paths: []string{"a.json"}}}))
	require.Empty(t, preImportFileSizes(ctx, mt, job, []*internalpb.ImportFile{{Id: 2, Paths: []string{"b.json"}}}))
}

func TestImportUtil_NewImportTasks(t *testing.T) {
	dataSize := paramtable.Get().DataCoordCfg.SegmentMaxSize.GetAsInt64() * 1024 * 1024
	fileGroups := [][]*datapb.ImportFileStats{
		{
			{
				ImportFile:  &internalpb.ImportFile{Id: 0, Paths: []string{"a.json"}},
				HashedStats: map[string]*datapb.PartitionImportStats{"c0": {PartitionDataSize: map[int64]int64{100: dataSize}}},
			},
			{
				ImportFile:  &internalpb.ImportFile{Id: 1, Paths: []string{"b.json"}},
				HashedStats: map[string]*datapb.PartitionImportStats{"c0": {PartitionDataSize: map[int64]int64{100: dataSize * 2}}},
			},
		},
		{
			{
				ImportFile:  &internalpb.ImportFile{Id: 2, Paths: []string{"c.npy", "d.npy"}},
				HashedStats: map[string]*datapb.PartitionImportStats{"c0": {PartitionDataSize: map[int64]int64{100: dataSize}}},
			},
			{
				ImportFile:  &internalpb.ImportFile{Id: 3, Paths: []string{"e.npy", "f.npy"}},
				HashedStats: map[string]*datapb.PartitionImportStats{"c0": {PartitionDataSize: map[int64]int64{100: dataSize * 2}}},
			},
		},
	}
	job := &Job{
		ImportJob: &datapb.ImportJob{
			JobID:        1,
			CollectionID: 2,
			Schema: &schemapb.CollectionSchema{
				Version: 3,
				Fields: []*schemapb.FieldSchema{
					{
						FieldID:      100,
						Name:         "pk",
						DataType:     schemapb.DataType_Int64,
						IsPrimaryKey: true,
					},
				},
			},
		},
	}
	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		id := rand.Int63()
		return id, id + n, nil
	})
	var segmentID int64
	alloc.EXPECT().AllocID(mock.Anything).RunAndReturn(func(context.Context) (int64, error) {
		segmentID++
		return segmentID, nil
	})
	alloc.EXPECT().AllocTimestamp(mock.Anything).Return(rand.Uint64(), nil)

	catalog := mocks.NewGenericCatalog(t)
	catalog.EXPECT().List(mock.Anything, mocks.TypeIn(metastore.SegmentGroupType, metastore.AnalyzeTaskType), mock.Anything, mock.Anything).Return(metastore.ListResult{}, nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ChannelCheckpointType, mock.Anything, mock.Anything).Return(mocks.ChannelCheckpointsResult(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.IndexType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.SegmentIndexType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	mocks.ExpectSegmentWrites(catalog, nil)
	catalog.EXPECT().List(mock.Anything, metastore.CompactionTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.CompactionTargetType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.PartitionStatsInfoType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.StatsTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.SnapshotType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.RefreshJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.RefreshTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()

	broker := broker.NewMockBroker(t)
	mt, err := meta.NewMeta(context.TODO(), catalog, nil, metacache.NewMetaStore(catalog), broker, meta.NoDomainMetas)
	assert.NoError(t, err)

	tasks, err := NewImportTasks(fileGroups, job, alloc, mt, nil, 1*1024*1024*1024)
	assert.NoError(t, err)
	assert.Equal(t, 2, len(tasks))
	for _, task := range tasks {
		require.EqualValues(t, 1<<30, task.(*Task).Task.Load().GetSegmentTargetBytes())
		segmentIDs := task.(*Task).GetSegmentIDs()
		assert.Equal(t, 3, len(segmentIDs))
		for _, id := range segmentIDs {
			assert.Equal(t, job.GetSchema().GetVersion(), mt.GetSegment(t.Context(), id).GetSchemaVersion())
		}
	}
}

func TestImportUtil_NewImportTasksWithDataTt(t *testing.T) {
	dataSize := paramtable.Get().DataCoordCfg.SegmentMaxSize.GetAsInt64() * 1024 * 1024
	fileGroups := [][]*datapb.ImportFileStats{
		{
			{
				ImportFile:  &internalpb.ImportFile{Id: 0, Paths: []string{"a.json"}},
				HashedStats: map[string]*datapb.PartitionImportStats{"c0": {PartitionDataSize: map[int64]int64{100: dataSize}}},
			},
			{
				ImportFile:  &internalpb.ImportFile{Id: 1, Paths: []string{"b.json"}},
				HashedStats: map[string]*datapb.PartitionImportStats{"c0": {PartitionDataSize: map[int64]int64{100: dataSize * 2}}},
			},
		},
		{
			{
				ImportFile:  &internalpb.ImportFile{Id: 2, Paths: []string{"c.npy", "d.npy"}},
				HashedStats: map[string]*datapb.PartitionImportStats{"c0": {PartitionDataSize: map[int64]int64{100: dataSize}}},
			},
			{
				ImportFile:  &internalpb.ImportFile{Id: 3, Paths: []string{"e.npy", "f.npy"}},
				HashedStats: map[string]*datapb.PartitionImportStats{"c0": {PartitionDataSize: map[int64]int64{100: dataSize * 2}}},
			},
		},
	}
	job := &Job{
		ImportJob: &datapb.ImportJob{
			JobID:        1,
			CollectionID: 2,
			Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{
						FieldID:      100,
						Name:         "pk",
						DataType:     schemapb.DataType_Int64,
						IsPrimaryKey: true,
					},
				},
			},
			DataTs: 100,
		},
	}
	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		id := rand.Int63()
		return id, id + n, nil
	})
	alloc.EXPECT().AllocID(mock.Anything).Return(rand.Int63(), nil)

	catalog := mocks.NewGenericCatalog(t)
	catalog.EXPECT().List(mock.Anything, mocks.TypeIn(metastore.SegmentGroupType, metastore.AnalyzeTaskType), mock.Anything, mock.Anything).Return(metastore.ListResult{}, nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ChannelCheckpointType, mock.Anything, mock.Anything).Return(mocks.ChannelCheckpointsResult(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.IndexType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.SegmentIndexType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	mocks.ExpectSegmentWrites(catalog, nil)
	catalog.EXPECT().List(mock.Anything, metastore.CompactionTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.CompactionTargetType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.PartitionStatsInfoType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.StatsTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.SnapshotType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.RefreshJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.RefreshTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()

	broker := broker.NewMockBroker(t)
	mt, err := meta.NewMeta(context.TODO(), catalog, nil, metacache.NewMetaStore(catalog), broker, meta.NoDomainMetas)
	assert.NoError(t, err)

	tasks, err := NewImportTasks(fileGroups, job, alloc, mt, nil, 1*1024*1024*1024)
	assert.NoError(t, err)
	assert.Equal(t, 2, len(tasks))
	for _, task := range tasks {
		require.EqualValues(t, 1<<30, task.(*Task).Task.Load().GetSegmentTargetBytes())
		segmentIDs := task.(*Task).GetSegmentIDs()
		assert.Equal(t, 3, len(segmentIDs))
	}
}

func TestImportUtil_AssembleRequest(t *testing.T) {
	var job ImportJob = &Job{
		ImportJob: &datapb.ImportJob{
			JobID:        0,
			CollectionID: 1,
			PartitionIDs: []int64{2},
			Vchannels:    []string{"v0"},
		},
	}
	importMeta := NewMockImportMeta(t)
	importMeta.EXPECT().GetJob(mock.Anything, mock.Anything).Return(job)

	preImportTaskProto := &datapb.PreImportTask{
		JobID:        0,
		TaskID:       3,
		CollectionID: 1,
		State:        datapb.ImportTaskStateV2_Pending,
	}

	var pt ImportTask = &PreImportTask{
		ImportMeta: importMeta,
	}
	pt.(*PreImportTask).Task.Store(preImportTaskProto)
	preimportReq, err := AssemblePreImportRequest(pt, job)
	assert.NoError(t, err)
	assert.Equal(t, pt.GetJobID(), preimportReq.GetJobID())
	assert.Equal(t, pt.GetTaskID(), preimportReq.GetTaskID())
	assert.Equal(t, pt.GetCollectionID(), preimportReq.GetCollectionID())
	assert.Equal(t, job.GetPartitionIDs(), preimportReq.GetPartitionIDs())
	assert.Equal(t, job.GetVchannels(), preimportReq.GetVchannels())

	importTaskProto := &datapb.ImportTaskV2{
		JobID:        0,
		TaskID:       4,
		CollectionID: 1,
		SegmentIDs:   []int64{5, 6},
	}
	var task ImportTask = &Task{
		ImportMeta: importMeta,
	}
	task.(*Task).Task.Store(importTaskProto)

	catalog := mocks.NewGenericCatalog(t)
	catalog.EXPECT().List(mock.Anything, mocks.TypeIn(metastore.SegmentGroupType, metastore.AnalyzeTaskType), mock.Anything, mock.Anything).Return(metastore.ListResult{}, nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ChannelCheckpointType, mock.Anything, mock.Anything).Return(mocks.ChannelCheckpointsResult(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.IndexType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.SegmentIndexType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	mocks.ExpectSegmentWrites(catalog, nil)
	catalog.EXPECT().List(mock.Anything, metastore.CompactionTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.CompactionTargetType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.PartitionStatsInfoType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.StatsTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.SnapshotType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.RefreshJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.RefreshTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()

	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		id := rand.Int63()
		return id, id + n, nil
	})
	alloc.EXPECT().AllocTimestamp(mock.Anything).Return(800, nil)

	broker := broker.NewMockBroker(t)
	mt, err := meta.NewMeta(context.TODO(), catalog, nil, metacache.NewMetaStore(catalog), broker, meta.NoDomainMetas)
	assert.NoError(t, err)
	segment := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{ID: 5, IsImporting: true},
	}
	err = mt.AddSegment(context.Background(), segment)
	assert.NoError(t, err)
	segment.ID = 6
	err = mt.AddSegment(context.Background(), segment)
	assert.NoError(t, err)

	importReq, err := AssembleImportRequest(task, job, mt, alloc)
	assert.NoError(t, err)
	assert.Equal(t, task.GetJobID(), importReq.GetJobID())
	assert.Equal(t, task.GetTaskID(), importReq.GetTaskID())
	assert.Equal(t, task.GetCollectionID(), importReq.GetCollectionID())
	assert.Equal(t, job.GetPartitionIDs(), importReq.GetPartitionIDs())
	assert.Equal(t, job.GetVchannels(), importReq.GetVchannels())
}

func TestImportUtil_AssembleRequestWithDataTt(t *testing.T) {
	var job ImportJob = &Job{
		ImportJob: &datapb.ImportJob{JobID: 0, CollectionID: 1, PartitionIDs: []int64{2}, Vchannels: []string{"v0"}, DataTs: 100},
	}
	importMeta := NewMockImportMeta(t)
	importMeta.EXPECT().GetJob(mock.Anything, mock.Anything).Return(job)

	preImportTaskProto := &datapb.PreImportTask{
		JobID:        0,
		TaskID:       3,
		CollectionID: 1,
		State:        datapb.ImportTaskStateV2_Pending,
	}

	var pt ImportTask = &PreImportTask{
		ImportMeta: importMeta,
	}
	pt.(*PreImportTask).Task.Store(preImportTaskProto)
	preimportReq, err := AssemblePreImportRequest(pt, job)
	assert.NoError(t, err)
	assert.Equal(t, pt.GetJobID(), preimportReq.GetJobID())
	assert.Equal(t, pt.GetTaskID(), preimportReq.GetTaskID())
	assert.Equal(t, pt.GetCollectionID(), preimportReq.GetCollectionID())
	assert.Equal(t, job.GetPartitionIDs(), preimportReq.GetPartitionIDs())
	assert.Equal(t, job.GetVchannels(), preimportReq.GetVchannels())

	importTaskProto := &datapb.ImportTaskV2{
		JobID:        0,
		TaskID:       4,
		CollectionID: 1,
		SegmentIDs:   []int64{5, 6},
	}
	var task ImportTask = &Task{
		ImportMeta: importMeta,
	}
	task.(*Task).Task.Store(importTaskProto)

	catalog := mocks.NewGenericCatalog(t)
	catalog.EXPECT().List(mock.Anything, mocks.TypeIn(metastore.SegmentGroupType, metastore.AnalyzeTaskType), mock.Anything, mock.Anything).Return(metastore.ListResult{}, nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ChannelCheckpointType, mock.Anything, mock.Anything).Return(mocks.ChannelCheckpointsResult(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.IndexType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.SegmentIndexType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	mocks.ExpectSegmentWrites(catalog, nil)
	catalog.EXPECT().List(mock.Anything, metastore.CompactionTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.CompactionTargetType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.PartitionStatsInfoType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.StatsTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.SnapshotType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.RefreshJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.RefreshTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()

	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		id := rand.Int63()
		return id, id + n, nil
	})

	broker := broker.NewMockBroker(t)
	mt, err := meta.NewMeta(context.TODO(), catalog, nil, metacache.NewMetaStore(catalog), broker, meta.NoDomainMetas)
	assert.NoError(t, err)
	segment := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{ID: 5, IsImporting: true},
	}
	err = mt.AddSegment(context.Background(), segment)
	assert.NoError(t, err)
	segment.ID = 6
	err = mt.AddSegment(context.Background(), segment)
	assert.NoError(t, err)

	importReq, err := AssembleImportRequest(task, job, mt, alloc)
	assert.NoError(t, err)
	assert.Equal(t, task.GetJobID(), importReq.GetJobID())
	assert.Equal(t, task.GetTaskID(), importReq.GetTaskID())
	assert.Equal(t, task.GetCollectionID(), importReq.GetCollectionID())
	assert.Equal(t, job.GetPartitionIDs(), importReq.GetPartitionIDs())
	assert.Equal(t, job.GetVchannels(), importReq.GetVchannels())
}

func TestImportUtil_L0ImportUsesStorageV2WhenLoonFFIEnabled(t *testing.T) {
	paramtable.Get().Save(paramtable.Get().CommonCfg.UseLoonFFI.Key, "true")
	defer paramtable.Get().Reset(paramtable.Get().CommonCfg.UseLoonFFI.Key)

	job := &Job{
		ImportJob: &datapb.ImportJob{
			JobID:        1,
			CollectionID: 2,
			PartitionIDs: []int64{3},
			Vchannels:    []string{"c0"},
			Options: []*commonpb.KeyValuePair{
				{Key: importutilv2.L0Import, Value: "true"},
			},
			Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{
						FieldID:      100,
						Name:         "pk",
						DataType:     schemapb.DataType_Int64,
						IsPrimaryKey: true,
					},
				},
			},
		},
	}
	taskProto := &datapb.ImportTaskV2{
		JobID:        job.GetJobID(),
		TaskID:       4,
		CollectionID: job.GetCollectionID(),
		FileStats: []*datapb.ImportFileStats{
			{
				ImportFile: &internalpb.ImportFile{Id: 0, Paths: []string{"l0-prefix"}},
				HashedStats: map[string]*datapb.PartitionImportStats{
					"c0": {PartitionDataSize: map[int64]int64{3: 1}},
				},
			},
		},
	}
	importMeta := NewMockImportMeta(t)
	importMeta.EXPECT().GetJob(mock.Anything, mock.Anything).Return(job)
	task := &Task{
		ImportMeta: importMeta,
	}
	task.Task.Store(taskProto)

	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocID(mock.Anything).Return(int64(10), nil)
	alloc.EXPECT().AllocTimestamp(mock.Anything).Return(uint64(100), nil)
	alloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		return 1000, 1000 + n, nil
	})

	catalog := mocks.NewGenericCatalog(t)
	catalog.EXPECT().List(mock.Anything, mocks.TypeIn(metastore.SegmentGroupType, metastore.AnalyzeTaskType), mock.Anything, mock.Anything).Return(metastore.ListResult{}, nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ChannelCheckpointType, mock.Anything, mock.Anything).Return(mocks.ChannelCheckpointsResult(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.IndexType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.SegmentIndexType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	mocks.ExpectSegmentWrites(catalog, nil)
	catalog.EXPECT().List(mock.Anything, metastore.CompactionTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.PartitionStatsInfoType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.StatsTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.SnapshotType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.RefreshJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.RefreshTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()

	broker := broker.NewMockBroker(t)
	mt, err := meta.NewMeta(context.TODO(), catalog, nil, metacache.NewMetaStore(catalog), broker, meta.NoDomainMetas)
	assert.NoError(t, err)

	segments, err := AssignSegments(job, task, alloc, mt, 1024)
	assert.NoError(t, err)
	assert.Equal(t, []int64{10}, segments)
	segment := mt.GetSegment(context.Background(), 10)
	assert.NotNil(t, segment)
	assert.Equal(t, datapb.SegmentLevel_L0, segment.GetLevel())
	assert.EqualValues(t, storage.StorageV2, segment.GetStorageVersion())

	importReq, err := AssembleImportRequest(task, job, mt, alloc)
	assert.NoError(t, err)
	assert.EqualValues(t, storage.StorageV2, importReq.GetStorageVersion())
	assert.False(t, importReq.GetUseLoonFfi())
}

func TestImportUtil_ImportSegmentCount(t *testing.T) {
	for _, c := range []struct {
		name                                string
		size, rows, segmentMaxSize, maxRows int64
		expected                            int64
	}{
		{"no data", 0, 0, 1024, 0, 0},
		{"one byte", 1, 0, 1024, 0, 1},
		{"exactly one segment of bytes", 1024, 0, 1024, 0, 1},
		{"one byte over", 1025, 0, 1024, 0, 2},
		{"no row cap ignores the rows", 1024, 1 << 40, 1024, 0, 1},
		{"rows within the cap", 1024, 4_000_000, 1024, 4_000_000, 1},
		{"one row over the cap", 1024, 4_000_001, 1024, 4_000_000, 2},
		{"the rows need more segments than the bytes", 1024, 10_000_000, 1024, 4_000_000, 3},
		{"the bytes need more segments than the rows", 4096, 4_000_001, 1024, 4_000_000, 4},
		{"rows without a size", 0, 1, 1024, 4_000_000, 1},
		{"unknown rows keep the byte count", 2048, 0, 1024, 4_000_000, 2},
		{"a non-positive byte target counts as one byte", 3, 0, 0, 0, 3},
		{"a huge row cap", 1024, math.MaxInt64, 1024, math.MaxInt64, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			assert.Equal(t, c.expected, importSegmentCount(c.size, c.rows, c.segmentMaxSize, c.maxRows))
		})
	}
}

// PreImport reports the memory size of the decoded columns per file and the
// summed row sizes per partition. For 6.4M rows of an Int64 primary key and a
// nullable FloatVector(4) the first is 41 bytes per row and the second 24, so
// the byte target that CapSegmentMaxSizeByRows derives for a 4M row cap is
// larger than the partition data size, and the bytes alone ask for one segment.
func TestImportUtil_AssignSegmentsKeepsRowCap(t *testing.T) {
	const (
		rows          = int64(6_400_000)
		maxRows       = int64(4_000_000)
		memoryPerRow  = int64(41)
		rowSizePerRow = int64(24)
	)
	params := paramtable.Get()

	run := func(t *testing.T, maxRowsValue string, l0 bool) []int64 {
		require.NoError(t, params.Save(params.DataCoordCfg.SegmentMaxRows.Key, maxRowsValue))
		t.Cleanup(func() { params.Reset(params.DataCoordCfg.SegmentMaxRows.Key) })

		jobProto := &datapb.ImportJob{
			JobID:        1,
			CollectionID: 2,
			PartitionIDs: []int64{3},
			Vchannels:    []string{"c0"},
			Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				},
			},
		}
		if l0 {
			jobProto.Options = []*commonpb.KeyValuePair{{Key: importutilv2.L0Import, Value: "true"}}
		}
		job := &Job{ImportJob: jobProto}
		taskProto := &datapb.ImportTaskV2{
			JobID:        job.GetJobID(),
			TaskID:       4,
			CollectionID: job.GetCollectionID(),
			FileStats: []*datapb.ImportFileStats{
				{
					ImportFile:      &internalpb.ImportFile{Id: 0, Paths: []string{"a.parquet"}},
					TotalRows:       rows,
					TotalMemorySize: rows * memoryPerRow,
					HashedStats: map[string]*datapb.PartitionImportStats{
						"c0": {
							PartitionRows:     map[int64]int64{3: rows},
							PartitionDataSize: map[int64]int64{3: rows * rowSizePerRow},
						},
					},
				},
			},
		}
		importMeta := NewMockImportMeta(t)
		importMeta.EXPECT().GetJob(mock.Anything, mock.Anything).Return(job).Maybe()
		task := &Task{ImportMeta: importMeta}
		task.Task.Store(taskProto)

		nextID := int64(10)
		alloc := allocator.NewMockAllocator(t)
		alloc.EXPECT().AllocID(mock.Anything).RunAndReturn(func(context.Context) (int64, error) {
			nextID++
			return nextID, nil
		})
		alloc.EXPECT().AllocTimestamp(mock.Anything).Return(uint64(100), nil).Maybe()
		alloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
			return 1000, 1000 + n, nil
		}).Maybe()

		catalog := mocks.NewGenericCatalog(t)
		catalog.EXPECT().List(mock.Anything, mocks.TypeIn(metastore.SegmentGroupType, metastore.AnalyzeTaskType), mock.Anything, mock.Anything).Return(metastore.ListResult{}, nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ChannelCheckpointType, mock.Anything, mock.Anything).Return(mocks.ChannelCheckpointsResult(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.IndexType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.SegmentIndexType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		mocks.ExpectSegmentWrites(catalog, nil)
		catalog.EXPECT().List(mock.Anything, metastore.CompactionTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.PartitionStatsInfoType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.StatsTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.SnapshotType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.RefreshJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.RefreshTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		mt, err := meta.NewMeta(context.TODO(), catalog, nil, metacache.NewMetaStore(catalog), broker.NewMockBroker(t), meta.NoDomainMetas)
		require.NoError(t, err)

		// the byte target the checker passes: 164 MB, above the 153.6 MB the partition reports
		segmentMaxSize := CapSegmentMaxSizeByRows(job, 1024*1024*1024, rows*memoryPerRow, rows)
		if !l0 && maxRowsValue != "0" {
			require.Equal(t, maxRows*memoryPerRow, segmentMaxSize)
			require.Greater(t, segmentMaxSize, rows*rowSizePerRow)
		}
		segments, err := AssignSegments(job, task, alloc, mt, segmentMaxSize)
		require.NoError(t, err)
		return segments
	}

	t.Run("the row cap adds the second segment", func(t *testing.T) {
		assert.Len(t, run(t, strconv.FormatInt(maxRows, 10), false), 2)
	})
	t.Run("without a row cap the bytes decide", func(t *testing.T) {
		assert.Len(t, run(t, "0", false), 1)
	})
	t.Run("an L0 import ignores the row cap", func(t *testing.T) {
		assert.Len(t, run(t, strconv.FormatInt(maxRows, 10), true), 1)
	})
}

func TestImportUtil_RegroupImportFiles(t *testing.T) {
	fileNum := 4096
	dataSize := paramtable.Get().DataCoordCfg.SegmentMaxSize.GetAsInt64() * 1024 * 1024
	threshold := paramtable.Get().DataCoordCfg.MaxSizeInMBPerImportTask.GetAsInt64() * 1024 * 1024

	files := make([]*datapb.ImportFileStats, 0, fileNum)
	for i := 0; i < fileNum; i++ {
		files = append(files, &datapb.ImportFileStats{
			ImportFile: &internalpb.ImportFile{
				Id:    int64(i),
				Paths: []string{fmt.Sprintf("%d.json", i)},
			},
			TotalMemorySize: dataSize * (rand.Int63n(99) + 1) / 100,
		})
	}
	job := &Job{
		ImportJob: &datapb.ImportJob{
			JobID:        1,
			CollectionID: 2,
			PartitionIDs: []int64{3, 4, 5, 6, 7},
			Vchannels:    []string{"v0", "v1", "v2", "v3"},
		},
	}

	groups := RegroupImportFiles(job, files, 1*1024*1024*1024)
	total := 0
	for i, fs := range groups {
		sum := lo.SumBy(fs, func(f *datapb.ImportFileStats) int64 {
			return f.GetTotalMemorySize()
		})
		assert.True(t, sum <= threshold)
		if i != len(groups)-1 {
			assert.True(t, len(fs) >= int(threshold/dataSize))
			assert.True(t, sum >= threshold-dataSize)
		}
		total += len(fs)
	}
	assert.Equal(t, fileNum, total)
}

func TestImportUtil_CheckDiskQuota(t *testing.T) {
	catalog := mocks.NewGenericCatalog(t)
	catalog.EXPECT().List(mock.Anything, mocks.TypeIn(metastore.SegmentGroupType, metastore.AnalyzeTaskType), mock.Anything, mock.Anything).Return(metastore.ListResult{}, nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil)
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.PreImportTaskType)).Return(nil)
	catalog.EXPECT().List(mock.Anything, metastore.IndexType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.SegmentIndexType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ChannelCheckpointType, mock.Anything, mock.Anything).Return(mocks.ChannelCheckpointsResult(nil), nil)
	mocks.ExpectSegmentWrites(catalog, nil)
	catalog.EXPECT().List(mock.Anything, metastore.CompactionTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.CompactionTargetType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.PartitionStatsInfoType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.StatsTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.SnapshotType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.RefreshJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.RefreshTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()

	importMeta, err := NewImportMeta(context.TODO(), catalog, nil, nil)
	assert.NoError(t, err)

	broker := broker.NewMockBroker(t)
	mt, err := meta.NewMeta(context.TODO(), catalog, nil, metacache.NewMetaStore(catalog), broker, meta.NoDomainMetas)
	assert.NoError(t, err)

	job := &Job{
		ImportJob: &datapb.ImportJob{
			JobID:        0,
			CollectionID: 100,
		},
	}
	err = importMeta.AddJob(context.TODO(), job)
	assert.NoError(t, err)

	preImportTaskProto := &datapb.PreImportTask{
		JobID:  job.GetJobID(),
		TaskID: 1,
		FileStats: []*datapb.ImportFileStats{
			{TotalMemorySize: 1000 * 1024 * 1024},
			{TotalMemorySize: 2000 * 1024 * 1024},
		},
	}
	pit := &PreImportTask{}
	pit.Task.Store(preImportTaskProto)
	err = importMeta.AddTask(context.TODO(), pit)
	assert.NoError(t, err)

	Params.Save(Params.QuotaConfig.DiskProtectionEnabled.Key, "false")
	defer Params.Reset(Params.QuotaConfig.DiskProtectionEnabled.Key)
	_, err = CheckDiskQuota(context.TODO(), job, mt, importMeta)
	assert.NoError(t, err)

	segment := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID: 5, CollectionID: 100, State: commonpb.SegmentState_Flushed,
			Stats: &datapb.Statistics{InsertBinlogSize: 3000 * 1024 * 1024},
		},
	}
	err = mt.AddSegment(context.Background(), segment)
	assert.NoError(t, err)

	Params.Save(Params.QuotaConfig.DiskProtectionEnabled.Key, "true")
	job.Options = []*commonpb.KeyValuePair{
		{Key: importutilv2.BackupFlag, Value: "true"},
		{Key: importutilv2.SkipDQC, Value: "true"},
	}
	_, err = CheckDiskQuota(context.TODO(), job, mt, importMeta)
	assert.NoError(t, err)

	job.Options = nil
	Params.Save(Params.QuotaConfig.DiskQuota.Key, "10000")
	Params.Save(Params.QuotaConfig.DiskQuotaPerCollection.Key, "10000")
	defer Params.Reset(Params.QuotaConfig.DiskQuota.Key)
	defer Params.Reset(Params.QuotaConfig.DiskQuotaPerCollection.Key)
	requestSize, err := CheckDiskQuota(context.TODO(), job, mt, importMeta)
	assert.NoError(t, err)
	assert.Equal(t, int64(3000*1024*1024), requestSize)

	Params.Save(Params.QuotaConfig.DiskQuota.Key, "5000")
	_, err = CheckDiskQuota(context.TODO(), job, mt, importMeta)
	assert.True(t, errors.Is(err, merr.ErrServiceQuotaExceeded))

	Params.Save(Params.QuotaConfig.DiskQuota.Key, "10000")
	Params.Save(Params.QuotaConfig.DiskQuotaPerCollection.Key, "5000")
	_, err = CheckDiskQuota(context.TODO(), job, mt, importMeta)
	assert.True(t, errors.Is(err, merr.ErrServiceQuotaExceeded))
}

func TestImportUtil_CheckImportV3DiskQuota(t *testing.T) {
	ctx := t.Context()
	mt, err := meta.NewMemoryMeta(t)
	assert.NoError(t, err)

	otherJob := &Job{
		ImportJob: &datapb.ImportJob{
			JobID:             1,
			CollectionID:      200,
			RequestedDiskSize: 2000 * 1024 * 1024,
		},
	}
	sameColJob := &Job{
		ImportJob: &datapb.ImportJob{
			JobID:             2,
			CollectionID:      100,
			RequestedDiskSize: 1000 * 1024 * 1024,
		},
	}
	job := &Job{
		ImportJob: &datapb.ImportJob{
			JobID:        3,
			CollectionID: 100,
		},
	}

	assert.NoError(t, mt.AddSegment(ctx, &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID: 10, CollectionID: 100, State: commonpb.SegmentState_Flushed,
			Stats: &datapb.Statistics{InsertBinlogSize: 2500 * 1024 * 1024},
		},
	}))
	assert.NoError(t, mt.AddSegment(ctx, &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID: 11, CollectionID: 200, State: commonpb.SegmentState_Flushed,
			Stats: &datapb.Statistics{InsertBinlogSize: 1500 * 1024 * 1024},
		},
	}))

	const fragmentBytes = int64(2000 * 1024 * 1024)

	defer Params.Reset(Params.QuotaConfig.DiskProtectionEnabled.Key)
	defer Params.Reset(Params.QuotaConfig.DiskQuota.Key)
	defer Params.Reset(Params.QuotaConfig.DiskQuotaPerCollection.Key)
	defer Params.Reset(Params.QuotaConfig.CollectionStatsCacheEnabled.Key)

	// Disk protection disabled -> returns 0 without querying importMeta.
	Params.Save(Params.QuotaConfig.DiskProtectionEnabled.Key, "false")
	reserved, err := CheckImportV3DiskQuota(ctx, job, mt, NewMockImportMeta(t), fragmentBytes)
	assert.NoError(t, err)
	assert.Zero(t, reserved)

	// SkipDiskQuotaCheck option -> returns 0 without querying importMeta.
	Params.Save(Params.QuotaConfig.DiskProtectionEnabled.Key, "true")
	job.Options = []*commonpb.KeyValuePair{
		{Key: importutilv2.BackupFlag, Value: "true"},
		{Key: importutilv2.SkipDQC, Value: "true"},
	}
	reserved, err = CheckImportV3DiskQuota(ctx, job, mt, NewMockImportMeta(t), fragmentBytes)
	assert.NoError(t, err)
	assert.Zero(t, reserved)

	// Unlimited quotas (default -1) -> short-circuits without querying importMeta or meta,
	// while still returning fragmentBytes to record RequestedDiskSize.
	job.Options = nil
	Params.Save(Params.QuotaConfig.DiskQuota.Key, "-1")
	Params.Save(Params.QuotaConfig.DiskQuotaPerCollection.Key, "-1")
	reserved, err = CheckImportV3DiskQuota(ctx, job, mt, NewMockImportMeta(t), fragmentBytes)
	assert.NoError(t, err)
	assert.Equal(t, fragmentBytes, reserved)

	for _, cacheEnabled := range []string{"false", "true"} {
		t.Run("cache="+cacheEnabled, func(t *testing.T) {
			Params.Save(Params.QuotaConfig.CollectionStatsCacheEnabled.Key, cacheEnabled)
			importMeta := NewMockImportMeta(t)
			importMeta.EXPECT().GetJobBy(mock.Anything, mock.Anything).Return([]ImportJob{otherJob, sameColJob, job})

			// Total usage = 4000MB, total requested = 3000MB, request = 2000MB -> 9000MB.
			// Col 100 usage = 2500MB, col 100 requested = 1000MB, request = 2000MB -> 5500MB.
			Params.Save(Params.QuotaConfig.DiskQuota.Key, "10000")
			Params.Save(Params.QuotaConfig.DiskQuotaPerCollection.Key, "6000")
			reserved, err := CheckImportV3DiskQuota(ctx, job, mt, importMeta, fragmentBytes)
			assert.NoError(t, err)
			assert.Equal(t, fragmentBytes, reserved)

			// Global quota exceeded (8500MB < 9000MB).
			Params.Save(Params.QuotaConfig.DiskQuota.Key, "8500")
			_, err = CheckImportV3DiskQuota(ctx, job, mt, importMeta, fragmentBytes)
			assert.True(t, errors.Is(err, merr.ErrServiceQuotaExceeded))

			// Global quota sufficient, per-collection quota exceeded (5000MB < 5500MB).
			Params.Save(Params.QuotaConfig.DiskQuota.Key, "10000")
			Params.Save(Params.QuotaConfig.DiskQuotaPerCollection.Key, "5000")
			_, err = CheckImportV3DiskQuota(ctx, job, mt, importMeta, fragmentBytes)
			assert.True(t, errors.Is(err, merr.ErrServiceQuotaExceeded))

			// Per-collection quota only (global quota unlimited).
			Params.Save(Params.QuotaConfig.DiskQuota.Key, "-1")
			Params.Save(Params.QuotaConfig.DiskQuotaPerCollection.Key, "6000")
			reserved, err = CheckImportV3DiskQuota(ctx, job, mt, importMeta, fragmentBytes)
			assert.NoError(t, err)
			assert.Equal(t, fragmentBytes, reserved)

			Params.Save(Params.QuotaConfig.DiskQuotaPerCollection.Key, "5000")
			_, err = CheckImportV3DiskQuota(ctx, job, mt, importMeta, fragmentBytes)
			assert.True(t, errors.Is(err, merr.ErrServiceQuotaExceeded))
		})
	}
}

func TestImportUtil_DropImportTask(t *testing.T) {
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().DropImport(mock.Anything, mock.Anything).Return(nil)

	catalog := mocks.NewGenericCatalog(t)
	catalog.EXPECT().List(mock.Anything, mocks.TypeIn(metastore.SegmentGroupType, metastore.AnalyzeTaskType), mock.Anything, mock.Anything).Return(metastore.ListResult{}, nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportTaskType)).Return(nil)

	importMeta, err := NewImportMeta(context.TODO(), catalog, nil, nil)
	assert.NoError(t, err)

	taskProto := &datapb.ImportTaskV2{
		JobID:  0,
		TaskID: 1,
	}
	task := &Task{}
	task.Task.Store(taskProto)
	err = importMeta.AddTask(context.TODO(), task)
	assert.NoError(t, err)

	err = DropImportTask(task, cluster, importMeta)
	assert.NoError(t, err)
}

func TestImportUtil_ListBinlogsAndGroupBySegment(t *testing.T) {
	const (
		insertPrefix = "mock-insert-binlog-prefix"
		deltaPrefix  = "mock-delta-binlog-prefix"
	)

	t.Run("normal case", func(t *testing.T) {
		segmentInsertPaths := []string{
			// segment 435978159261483008
			"backup/bak1/data/insert_log/435978159196147009/435978159196147010/435978159261483008",
			// segment 435978159261483009
			"backup/bak1/data/insert_log/435978159196147009/435978159196147010/435978159261483009",
		}

		segmentDeltaPaths := []string{
			"backup/bak1/data/delta_log/435978159196147009/435978159196147010/435978159261483008",
			"backup/bak1/data/delta_log/435978159196147009/435978159196147010/435978159261483009",
		}

		cm := mocks2.NewChunkManager(t)
		cm.EXPECT().WalkWithPrefix(mock.Anything, insertPrefix, mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, s string, b bool, cowf storage.ChunkObjectWalkFunc) error {
				for _, p := range segmentInsertPaths {
					if !cowf(&storage.ChunkObjectInfo{FilePath: p}) {
						return nil
					}
				}
				return nil
			})
		cm.EXPECT().WalkWithPrefix(mock.Anything, deltaPrefix, mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, s string, b bool, cowf storage.ChunkObjectWalkFunc) error {
				for _, p := range segmentDeltaPaths {
					if !cowf(&storage.ChunkObjectInfo{FilePath: p}) {
						return nil
					}
				}
				return nil
			})

		file := &internalpb.ImportFile{
			Id:    1,
			Paths: []string{insertPrefix, deltaPrefix},
		}

		files, err := ListBinlogsAndGroupBySegment(context.Background(), cm, file)
		assert.NoError(t, err)
		assert.Equal(t, 2, len(files))
		for _, f := range files {
			assert.Equal(t, 2, len(f.GetPaths()))
			for _, p := range f.GetPaths() {
				segmentID := path.Base(p)
				assert.True(t, segmentID == "435978159261483008" || segmentID == "435978159261483009")
			}
		}
	})

	t.Run("invalid input", func(t *testing.T) {
		file := &internalpb.ImportFile{
			Paths: []string{},
		}
		_, err := ListBinlogsAndGroupBySegment(context.Background(), nil, file)
		assert.Error(t, err)
		t.Logf("%s", err)

		file.Paths = []string{insertPrefix, deltaPrefix, "dummy_prefix"}
		_, err = ListBinlogsAndGroupBySegment(context.Background(), nil, file)
		assert.Error(t, err)
		t.Logf("%s", err)
	})
}

func TestImportUtil_GetImportProgress(t *testing.T) {
	ctx := context.Background()
	mockErr := "mock err"

	catalog := mocks.NewGenericCatalog(t)
	catalog.EXPECT().List(mock.Anything, mocks.TypeIn(metastore.SegmentGroupType, metastore.AnalyzeTaskType), mock.Anything, mock.Anything).Return(metastore.ListResult{}, nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.ChannelCheckpointType, mock.Anything, mock.Anything).Return(mocks.ChannelCheckpointsResult(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.IndexType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.SegmentIndexType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil)
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.PreImportTaskType)).Return(nil)
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportTaskType)).Return(nil)
	mocks.ExpectSegmentWrites(catalog, nil)
	mocks.ExpectSegmentWrites(catalog, nil)
	catalog.EXPECT().List(mock.Anything, metastore.CompactionTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.CompactionTargetType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.PartitionStatsInfoType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.StatsTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.SnapshotType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.RefreshJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.RefreshTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()

	importMeta, err := NewImportMeta(context.TODO(), catalog, nil, nil)
	assert.NoError(t, err)

	broker := broker.NewMockBroker(t)
	dm := &index.IndexTestMetas{}
	mt, err := meta.NewMeta(context.TODO(), catalog, nil, metacache.NewMetaStore(catalog), broker, index.LoadIndexTestMetas(catalog, dm))
	assert.NoError(t, err)

	file1 := &internalpb.ImportFile{
		Id:    1,
		Paths: []string{"a.json"},
	}
	file2 := &internalpb.ImportFile{
		Id:    2,
		Paths: []string{"b.json"},
	}
	file3 := &internalpb.ImportFile{
		Id:    3,
		Paths: []string{"c.json"},
	}
	job := &Job{
		ImportJob: &datapb.ImportJob{
			JobID: 0,
			Files: []*internalpb.ImportFile{file1, file2, file3},
		},
	}
	err = importMeta.AddJob(context.TODO(), job)
	assert.NoError(t, err)

	preImportTaskProto := &datapb.PreImportTask{
		JobID:  job.GetJobID(),
		TaskID: 1,
		State:  datapb.ImportTaskStateV2_Completed,
		Reason: mockErr,
		FileStats: []*datapb.ImportFileStats{
			{
				ImportFile: file1,
			},
			{
				ImportFile: file2,
			},
		},
	}

	pit1 := &PreImportTask{}
	pit1.Task.Store(preImportTaskProto)
	err = importMeta.AddTask(context.TODO(), pit1)
	assert.NoError(t, err)

	preImportTaskProto2 := &datapb.PreImportTask{
		JobID:  job.GetJobID(),
		TaskID: 2,
		State:  datapb.ImportTaskStateV2_Completed,
		FileStats: []*datapb.ImportFileStats{
			{
				ImportFile: file3,
			},
		},
	}
	pit2 := &PreImportTask{}
	pit2.Task.Store(preImportTaskProto2)
	err = importMeta.AddTask(context.TODO(), pit2)
	assert.NoError(t, err)

	taskProto1 := &datapb.ImportTaskV2{
		JobID:      job.GetJobID(),
		TaskID:     3,
		SegmentIDs: []int64{10, 11, 12},
		State:      datapb.ImportTaskStateV2_Pending,
		FileStats: []*datapb.ImportFileStats{
			{
				ImportFile: file1,
				TotalRows:  100,
			},
			{
				ImportFile: file2,
				TotalRows:  200,
			},
		},
		SortedSegmentIDs: []int64{100, 110, 120},
	}
	it1 := &Task{}
	it1.Task.Store(taskProto1)
	err = importMeta.AddTask(context.TODO(), it1)
	assert.NoError(t, err)
	err = mt.AddSegment(ctx, &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{ID: 10, IsImporting: true, State: commonpb.SegmentState_Flushed, NumOfRows: 50},
	})
	assert.NoError(t, err)
	err = mt.AddSegment(ctx, &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{ID: 11, IsImporting: true, State: commonpb.SegmentState_Flushed, NumOfRows: 50},
	})
	assert.NoError(t, err)
	err = mt.AddSegment(ctx, &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{ID: 12, IsImporting: true, State: commonpb.SegmentState_Flushed, NumOfRows: 50},
	})
	assert.NoError(t, err)

	taskProto2 := &datapb.ImportTaskV2{
		JobID:      job.GetJobID(),
		TaskID:     4,
		SegmentIDs: []int64{20, 21, 22},
		State:      datapb.ImportTaskStateV2_Pending,
		FileStats: []*datapb.ImportFileStats{
			{
				ImportFile: file3,
				TotalRows:  300,
			},
		},
		SortedSegmentIDs: []int64{200, 210, 220},
	}
	it2 := &Task{}
	it2.Task.Store(taskProto2)
	err = importMeta.AddTask(context.TODO(), it2)
	assert.NoError(t, err)
	err = mt.AddSegment(ctx, &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{ID: 20, IsImporting: true, State: commonpb.SegmentState_Flushed, NumOfRows: 50},
	})
	assert.NoError(t, err)
	err = mt.AddSegment(ctx, &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{ID: 21, IsImporting: true, State: commonpb.SegmentState_Flushed, NumOfRows: 50},
	})
	assert.NoError(t, err)
	err = mt.AddSegment(ctx, &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{ID: 22, IsImporting: true, State: commonpb.SegmentState_Flushed, NumOfRows: 50},
	})
	assert.NoError(t, err)

	progressForJob := func() (int64, internalpb.ImportJobState, int64, int64, string) {
		return GetJobProgress(ctx, importMeta.GetJob(ctx, job.GetJobID()), importMeta, mt, dm.IndexMeta)
	}

	// pending state
	err = importMeta.UpdateJob(context.TODO(), job.GetJobID(), UpdateJobState(internalpb.ImportJobState_Pending))
	assert.NoError(t, err)
	progress, state, _, _, reason := progressForJob()
	assert.Equal(t, int64(10), progress)
	assert.Equal(t, internalpb.ImportJobState_Pending, state)
	assert.Equal(t, "", reason)

	// preImporting state
	err = importMeta.UpdateJob(context.TODO(), job.GetJobID(), UpdateJobState(internalpb.ImportJobState_PreImporting))
	assert.NoError(t, err)
	progress, state, _, _, reason = progressForJob()
	assert.Equal(t, int64(10+30), progress)
	assert.Equal(t, internalpb.ImportJobState_Importing, state)
	assert.Equal(t, "", reason)

	// importing state, segmentImportedRows/totalRows = 0.5
	err = importMeta.UpdateJob(context.TODO(), job.GetJobID(), UpdateJobState(internalpb.ImportJobState_Importing))
	assert.NoError(t, err)
	progress, state, _, _, reason = progressForJob()
	assert.Equal(t, int64(10+30+30*0.5), progress)
	assert.Equal(t, internalpb.ImportJobState_Importing, state)
	assert.Equal(t, "", reason)

	// importing state, segmentImportedRows/totalRows = 1
	err = mt.UpdateSegmentsInfo(context.TODO(), meta.UpdateImportedRows(10, 100))
	assert.NoError(t, err)
	err = mt.UpdateSegmentsInfo(context.TODO(), meta.UpdateImportedRows(20, 100))
	assert.NoError(t, err)
	err = mt.UpdateSegmentsInfo(context.TODO(), meta.UpdateImportedRows(11, 100))
	assert.NoError(t, err)
	err = mt.UpdateSegmentsInfo(context.TODO(), meta.UpdateImportedRows(12, 100))
	assert.NoError(t, err)
	err = mt.UpdateSegmentsInfo(context.TODO(), meta.UpdateImportedRows(21, 100))
	assert.NoError(t, err)
	err = mt.UpdateSegmentsInfo(context.TODO(), meta.UpdateImportedRows(22, 100))
	assert.NoError(t, err)
	progress, state, _, _, reason = progressForJob()
	assert.Equal(t, int64(float32(10+30+30)), progress)
	assert.Equal(t, internalpb.ImportJobState_Importing, state)
	assert.Equal(t, "", reason)

	// stats state, len(statsSegmentIDs) / (len(originalSegmentIDs) = 0.5
	err = importMeta.UpdateJob(context.TODO(), job.GetJobID(), UpdateJobState(internalpb.ImportJobState_Sorting))
	assert.NoError(t, err)

	_ = mt.AddSegment(ctx, &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             100,
			IsImporting:    true,
			State:          commonpb.SegmentState_Flushed,
			NumOfRows:      100,
			IsSorted:       true,
			CompactionFrom: []int64{10},
		},
	})
	_ = mt.AddSegment(ctx, &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             110,
			IsImporting:    true,
			State:          commonpb.SegmentState_Flushed,
			NumOfRows:      100,
			IsSorted:       true,
			CompactionFrom: []int64{11},
		},
	})
	_ = mt.AddSegment(ctx, &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             120,
			IsImporting:    true,
			State:          commonpb.SegmentState_Flushed,
			NumOfRows:      100,
			IsSorted:       true,
			CompactionFrom: []int64{12},
		},
	})
	progress, state, _, _, reason = progressForJob()
	assert.Equal(t, int64(10+30+30+10*0.5), progress)
	assert.Equal(t, internalpb.ImportJobState_Importing, state)
	assert.Equal(t, "", reason)

	_ = mt.AddSegment(ctx, &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             200,
			IsImporting:    true,
			State:          commonpb.SegmentState_Flushed,
			NumOfRows:      100,
			IsSorted:       true,
			CompactionFrom: []int64{20},
		},
	})
	_ = mt.AddSegment(ctx, &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             210,
			IsImporting:    true,
			State:          commonpb.SegmentState_Flushed,
			NumOfRows:      100,
			IsSorted:       true,
			CompactionFrom: []int64{21},
		},
	})
	_ = mt.AddSegment(ctx, &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             220,
			IsImporting:    true,
			State:          commonpb.SegmentState_Flushed,
			NumOfRows:      100,
			IsSorted:       true,
			CompactionFrom: []int64{22},
		},
	})
	progress, state, _, _, reason = progressForJob()
	assert.Equal(t, int64(10+30+30+10), progress)
	assert.Equal(t, internalpb.ImportJobState_Importing, state)
	assert.Equal(t, "", reason)

	require.NoError(t, importMeta.UpdateJob(ctx, job.GetJobID(), UpdateJobState(internalpb.ImportJobState_IndexBuilding)))
	progress, state, _, _, reason = progressForJob()
	assert.Equal(t, int64(90), progress)
	assert.Equal(t, internalpb.ImportJobState_Importing, state)
	assert.Empty(t, reason)
	assert.Len(t, GetTaskProgresses(ctx, importMeta.GetJob(ctx, job.GetJobID()), importMeta, mt), 3)

	// auto-commit jobs should not expose transient commit states to progress callers.
	err = importMeta.UpdateJob(context.TODO(), job.GetJobID(), func(job ImportJob) {
		job.(*Job).AutoCommit = true
	}, UpdateJobState(internalpb.ImportJobState_Uncommitted))
	assert.NoError(t, err)
	progress, state, _, _, reason = progressForJob()
	assert.Equal(t, int64(99), progress)
	assert.Equal(t, internalpb.ImportJobState_Importing, state)
	assert.Equal(t, "", reason)

	err = importMeta.UpdateJob(context.TODO(), job.GetJobID(), UpdateJobState(internalpb.ImportJobState_Committing))
	assert.NoError(t, err)
	progress, state, _, _, reason = progressForJob()
	assert.Equal(t, int64(99), progress)
	assert.Equal(t, internalpb.ImportJobState_Importing, state)
	assert.Equal(t, "", reason)

	err = importMeta.UpdateJob(context.TODO(), job.GetJobID(), func(job ImportJob) {
		job.(*Job).AutoCommit = false
	}, UpdateJobState(internalpb.ImportJobState_Uncommitted))
	assert.NoError(t, err)
	progress, state, _, _, reason = progressForJob()
	assert.Equal(t, int64(99), progress)
	assert.Equal(t, internalpb.ImportJobState_Uncommitted, state)
	assert.Equal(t, "", reason)

	err = importMeta.UpdateJob(context.TODO(), job.GetJobID(), UpdateJobState(internalpb.ImportJobState_Committing))
	assert.NoError(t, err)
	progress, state, _, _, reason = progressForJob()
	assert.Equal(t, int64(99), progress)
	assert.Equal(t, internalpb.ImportJobState_Committing, state)
	assert.Equal(t, "", reason)

	// completed state
	err = importMeta.UpdateJob(context.TODO(), job.GetJobID(), UpdateJobState(internalpb.ImportJobState_Completed))
	assert.NoError(t, err)
	progress, state, _, _, reason = progressForJob()
	assert.Equal(t, int64(100), progress)
	assert.Equal(t, internalpb.ImportJobState_Completed, state)
	assert.Equal(t, "", reason)
}

// TestImportUtil_GetV3ImportProgress pins the Import V3 progress bands:
// 10 Pending, 5 PreImporting/AssigningIDRange, 30 Resharding, 5 Planning,
// 10 Importing, 30 IndexBuilding, 10 Completed. An empty job drives every
// per-stage helper to its completed fraction, so each state lands on a band
// boundary.
func TestImportUtil_GetV3ImportProgress(t *testing.T) {
	ctx := context.Background()

	catalog := mocks.NewGenericCatalog(t)
	catalog.EXPECT().List(mock.Anything, mocks.TypeIn(metastore.SegmentGroupType, metastore.AnalyzeTaskType), mock.Anything, mock.Anything).Return(metastore.ListResult{}, nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.ChannelCheckpointType, mock.Anything, mock.Anything).Return(mocks.ChannelCheckpointsResult(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.IndexType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.SegmentIndexType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil)
	mocks.ExpectSegmentWrites(catalog, nil)
	mocks.ExpectSegmentWrites(catalog, nil)
	catalog.EXPECT().List(mock.Anything, metastore.CompactionTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.CompactionTargetType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.PartitionStatsInfoType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.StatsTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.SnapshotType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.RefreshJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.RefreshTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()

	importMeta, err := NewImportMeta(context.TODO(), catalog, nil, nil)
	assert.NoError(t, err)

	broker := broker.NewMockBroker(t)
	dm := &index.IndexTestMetas{}
	mt, err := meta.NewMeta(context.TODO(), catalog, nil, metacache.NewMetaStore(catalog), broker, index.LoadIndexTestMetas(catalog, dm))
	assert.NoError(t, err)

	job := &Job{ImportJob: &datapb.ImportJob{
		Version: internalpb.ImportVersion_ImportVersionV3,
	}}
	assert.NoError(t, importMeta.AddJob(ctx, job))

	for _, tc := range []struct {
		state     internalpb.ImportJobState
		progress  int64
		userState internalpb.ImportJobState
	}{
		{internalpb.ImportJobState_Pending, 10, internalpb.ImportJobState_Pending},
		{internalpb.ImportJobState_PreImporting, 10 + 5, internalpb.ImportJobState_Importing},
		{internalpb.ImportJobState_AssigningIDRange, 10 + 5, internalpb.ImportJobState_Importing},
		{internalpb.ImportJobState_Resharding, 10 + 5 + 30, internalpb.ImportJobState_Importing},
		{internalpb.ImportJobState_Planning, 10 + 5 + 30, internalpb.ImportJobState_Importing},
		{internalpb.ImportJobState_Importing, 10 + 5 + 30 + 5 + 10, internalpb.ImportJobState_Importing},
		{internalpb.ImportJobState_IndexBuilding, 10 + 5 + 30 + 5 + 10 + 30, internalpb.ImportJobState_Importing},
		{internalpb.ImportJobState_Uncommitted, 99, internalpb.ImportJobState_Uncommitted},
		{internalpb.ImportJobState_Committing, 99, internalpb.ImportJobState_Committing},
	} {
		t.Run(tc.state.String(), func(t *testing.T) {
			assert.NoError(t, importMeta.UpdateJob(ctx, job.GetJobID(), UpdateJobState(tc.state)))
			progress, state, _, _, reason := GetJobProgress(ctx, importMeta.GetJob(ctx, job.GetJobID()), importMeta, mt, dm.IndexMeta)
			assert.Equal(t, tc.progress, progress)
			assert.Equal(t, tc.userState, state)
			assert.Equal(t, "", reason)
		})
	}

	// Terminal states. UpdateJob refuses to leave Completed/Failed, so drive
	// each on its own job.
	assert.NoError(t, importMeta.UpdateJob(ctx, job.GetJobID(), UpdateJobState(internalpb.ImportJobState_Completed)))
	progress, state, _, _, reason := GetJobProgress(ctx, importMeta.GetJob(ctx, job.GetJobID()), importMeta, mt, dm.IndexMeta)
	assert.Equal(t, int64(100), progress)
	assert.Equal(t, internalpb.ImportJobState_Completed, state)
	assert.Equal(t, "", reason)

	failed := &Job{ImportJob: &datapb.ImportJob{
		JobID:   1,
		Version: internalpb.ImportVersion_ImportVersionV3,
	}}
	assert.NoError(t, importMeta.AddJob(ctx, failed))
	assert.NoError(t, importMeta.UpdateJob(ctx, failed.GetJobID(), UpdateJobState(internalpb.ImportJobState_Failed), UpdateJobReason("boom")))
	progress, state, _, _, reason = GetJobProgress(ctx, importMeta.GetJob(ctx, failed.GetJobID()), importMeta, mt, dm.IndexMeta)
	assert.Equal(t, int64(0), progress)
	assert.Equal(t, internalpb.ImportJobState_Failed, state)
	assert.Equal(t, "boom", reason)
}

func TestPreImportTask_MarshalJSON(t *testing.T) {
	taskProto := &datapb.PreImportTask{
		JobID:        1,
		TaskID:       2,
		CollectionID: 3,
		NodeID:       4,
		State:        datapb.ImportTaskStateV2_Pending,
		Reason:       "test reason",
		CreatedTime:  time.Now().Format(time.RFC3339),
		CompleteTime: time.Now().Add(time.Hour).Format(time.RFC3339),
	}
	task := &PreImportTask{
		Tr: timerecord.NewTimeRecorder("test"),
	}
	task.Task.Store(taskProto)
	jsonData, err := task.MarshalJSON()
	assert.NoError(t, err)

	var importTask metricsinfo.ImportTask
	err = json.Unmarshal(jsonData, &importTask)
	assert.NoError(t, err)

	assert.Equal(t, task.GetJobID(), importTask.JobID)
	assert.Equal(t, task.GetTaskID(), importTask.TaskID)
	assert.Equal(t, task.GetCollectionID(), importTask.CollectionID)
	assert.Equal(t, task.GetNodeID(), importTask.NodeID)
	assert.Equal(t, task.GetState().String(), importTask.State)
	assert.Equal(t, task.GetReason(), importTask.Reason)
	assert.Equal(t, "PreImportTask", importTask.TaskType)
	assert.Equal(t, task.GetCreatedTime(), importTask.CreatedTime)
	assert.Equal(t, task.GetCompleteTime(), importTask.CompleteTime)
}

func TestImportTask_MarshalJSON(t *testing.T) {
	taskProto := &datapb.ImportTaskV2{
		JobID:        1,
		TaskID:       2,
		CollectionID: 3,
		NodeID:       4,
		State:        datapb.ImportTaskStateV2_Pending,
		Reason:       "test reason",
		CreatedTime:  time.Now().Format(time.RFC3339),
		CompleteTime: time.Now().Add(time.Hour).Format(time.RFC3339),
	}
	task := &Task{
		Tr: timerecord.NewTimeRecorder("test"),
	}
	task.Task.Store(taskProto)
	jsonData, err := task.MarshalJSON()
	assert.NoError(t, err)

	var importTask metricsinfo.ImportTask
	err = json.Unmarshal(jsonData, &importTask)
	assert.NoError(t, err)

	assert.Equal(t, task.GetJobID(), importTask.JobID)
	assert.Equal(t, task.GetTaskID(), importTask.TaskID)
	assert.Equal(t, task.GetCollectionID(), importTask.CollectionID)
	assert.Equal(t, task.GetNodeID(), importTask.NodeID)
	assert.Equal(t, task.GetState().String(), importTask.State)
	assert.Equal(t, task.GetReason(), importTask.Reason)
	assert.Equal(t, "ImportTask", importTask.TaskType)
	assert.Equal(t, task.GetCreatedTime(), importTask.CreatedTime)
	assert.Equal(t, task.GetCompleteTime(), importTask.CompleteTime)
}

func TestLogResultSegmentsInfo(t *testing.T) {
	// Create mock catalog and broker
	mockCatalog := mocks.NewGenericCatalog(t)
	mockCatalog.EXPECT().List(mock.Anything, mocks.TypeIn(metastore.SegmentGroupType, metastore.AnalyzeTaskType), mock.Anything, mock.Anything).Return(metastore.ListResult{}, nil).Maybe()
	mt := &meta.Meta{
		Segments:  meta.NewSegmentsInfo(metacache.NewMetaStore(mockCatalog)),
		MetaStore: metacache.NewMetaStore(mockCatalog),
	}

	// Create test segments
	segments := []*meta.SegmentInfo{
		{
			SegmentInfo: &datapb.SegmentInfo{
				ID:            1,
				CollectionID:  1,
				PartitionID:   1,
				InsertChannel: "ch1",
				NumOfRows:     100,
				State:         commonpb.SegmentState_Flushed,
			},
		},
		{
			SegmentInfo: &datapb.SegmentInfo{
				ID:            2,
				CollectionID:  1,
				PartitionID:   1,
				InsertChannel: "ch1",
				NumOfRows:     200,
				State:         commonpb.SegmentState_Flushed,
			},
		},
		{
			SegmentInfo: &datapb.SegmentInfo{
				ID:            3,
				CollectionID:  1,
				PartitionID:   2,
				InsertChannel: "ch2",
				NumOfRows:     300,
				State:         commonpb.SegmentState_Flushed,
			},
		},
	}

	// Add segments to meta
	for _, segment := range segments {
		mt.Segments.SetSegment(segment.ID, segment)
	}

	jobID := int64(2)
	segmentIDs := []int64{1, 2, 3}

	// Call the function
	LogResultSegmentsInfo(jobID, mt, segmentIDs)
}

// TestImportUtil_ValidateBinlogImportRequest tests the validation of binlog import request
func TestImportUtil_ValidateBinlogImportRequest(t *testing.T) {
	ctx := context.Background()
	mockCM := mocks2.NewChunkManager(t)

	t.Run("empty files", func(t *testing.T) {
		options := []*commonpb.KeyValuePair{
			{
				Key:   importutilv2.BackupFlag,
				Value: "true",
			},
		}
		err := ValidateBinlogImportRequest(ctx, mockCM, nil, options)
		assert.Error(t, err)
	})

	t.Run("valid files - not backup", func(t *testing.T) {
		files := []*msgpb.ImportFile{
			{
				Id:    1,
				Paths: []string{"path1"},
			},
		}
		err := ValidateBinlogImportRequest(ctx, mockCM, files, nil)
		assert.NoError(t, err)
	})

	t.Run("invalid files - too many paths", func(t *testing.T) {
		files := []*msgpb.ImportFile{
			{
				Id:    1,
				Paths: []string{"path1", "path2", "path3"},
			},
		}
		options := []*commonpb.KeyValuePair{
			{
				Key:   importutilv2.BackupFlag,
				Value: "true",
			},
		}
		err := ValidateBinlogImportRequest(ctx, mockCM, files, options)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "too many input paths")
	})
}

// TestImportUtil_ListBinlogImportRequestFiles tests listing binlog files from import request
func TestImportUtil_ListBinlogImportRequestFiles(t *testing.T) {
	ctx := context.Background()

	t.Run("empty files", func(t *testing.T) {
		options := []*commonpb.KeyValuePair{
			{
				Key:   importutilv2.BackupFlag,
				Value: "true",
			},
		}
		files, err := ListBinlogImportRequestFiles(ctx, nil, nil, options)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "no binlog to import")
		assert.Nil(t, files)
	})

	t.Run("not backup files", func(t *testing.T) {
		reqFiles := []*internalpb.ImportFile{
			{
				Paths: []string{"path1"},
			},
		}
		files, err := ListBinlogImportRequestFiles(ctx, nil, reqFiles, nil)
		assert.NoError(t, err)
		assert.Equal(t, reqFiles, files)
	})

	t.Run("backup files - list error", func(t *testing.T) {
		reqFiles := []*internalpb.ImportFile{
			{
				Paths: []string{"path1"},
			},
		}
		options := []*commonpb.KeyValuePair{
			{
				Key:   importutilv2.BackupFlag,
				Value: "true",
			},
		}
		mockCM := mocks2.NewChunkManager(t)
		mockCM.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).
			Return(errors.New("mock error"))
		files, err := ListBinlogImportRequestFiles(ctx, mockCM, reqFiles, options)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "list binlogs failed")
		assert.Nil(t, files)
	})

	t.Run("backup files - invalid paths take precedence over storage errors", func(t *testing.T) {
		for _, invalidPaths := range [][]string{nil, {"insert", "delta", "extra"}} {
			for _, invalidFirst := range []bool{false, true} {
				t.Run(fmt.Sprintf("paths_%d/invalid_first_%t", len(invalidPaths), invalidFirst), func(t *testing.T) {
					mockCM := mocks2.NewChunkManager(t)
					mockCM.EXPECT().WalkWithPrefix(mock.Anything, "valid", false, mock.Anything).
						Return(merr.WrapErrIoTooManyRequests("valid", errors.New("SlowDown"))).Maybe()
					reqFiles := []*internalpb.ImportFile{
						{Paths: []string{"valid"}},
						{Paths: invalidPaths},
					}
					if invalidFirst {
						reqFiles[0], reqFiles[1] = reqFiles[1], reqFiles[0]
					}

					files, err := ListBinlogImportRequestFiles(ctx, mockCM, reqFiles,
						[]*commonpb.KeyValuePair{{Key: importutilv2.BackupFlag, Value: "true"}})
					require.Error(t, err)
					assert.Nil(t, files)
					assert.ErrorIs(t, err, merr.ErrImportFailed)
					status := merr.Status(err)
					assert.Equal(t, merr.Code(merr.ErrImportFailed), status.GetCode())
					assert.False(t, status.GetRetriable())
					assert.Equal(t, merr.InputError, merr.GetErrorType(merr.Error(status)))
					mockCM.AssertNotCalled(t, "WalkWithPrefix", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
				})
			}
		}
	})

	t.Run("backup files - storage errors remain retryable", func(t *testing.T) {
		for _, test := range []struct {
			name string
			err  error
		}{
			{"untyped", errors.New("object storage unavailable")},
			{"throttled", merr.WrapErrIoTooManyRequests("insert", errors.New("SlowDown"))},
			{"missing object", merr.WrapErrIoKeyNotFound("insert")},
		} {
			t.Run(test.name, func(t *testing.T) {
				mockCM := mocks2.NewChunkManager(t)
				mockCM.EXPECT().WalkWithPrefix(mock.Anything, "insert", false, mock.Anything).
					Return(test.err).Once()
				files, err := ListBinlogImportRequestFiles(ctx, mockCM,
					[]*internalpb.ImportFile{{Paths: []string{"insert"}}},
					[]*commonpb.KeyValuePair{{Key: importutilv2.BackupFlag, Value: "true"}})
				require.Error(t, err)
				assert.Nil(t, files)
				assert.ErrorIs(t, err, test.err)
				status := merr.Status(err)
				assert.Equal(t, merr.Code(merr.ErrServiceUnavailable), status.GetCode())
				assert.True(t, status.GetRetriable())
				assert.Equal(t, merr.SystemError, merr.GetErrorType(merr.Error(status)))
				assert.True(t, merr.IsRetryableErr(merr.Error(status)))
			})
		}
	})

	t.Run("backup files - success", func(t *testing.T) {
		reqFiles := []*internalpb.ImportFile{
			{
				Paths: []string{"path1"},
			},
		}
		options := []*commonpb.KeyValuePair{
			{
				Key:   importutilv2.BackupFlag,
				Value: "true",
			},
		}
		mockCM := mocks2.NewChunkManager(t)
		mockCM.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, prefix string, recursive bool, walkFunc storage.ChunkObjectWalkFunc) error {
				walkFunc(&storage.ChunkObjectInfo{
					FilePath: "path1",
				})
				return nil
			})
		files, err := ListBinlogImportRequestFiles(ctx, mockCM, reqFiles, options)
		assert.NoError(t, err)
		assert.Equal(t, 1, len(files))
		assert.Equal(t, "path1", files[0].GetPaths()[0])
	})

	t.Run("backup files - empty result", func(t *testing.T) {
		reqFiles := []*internalpb.ImportFile{
			{
				Paths: []string{"path1"},
			},
		}
		options := []*commonpb.KeyValuePair{
			{
				Key:   importutilv2.BackupFlag,
				Value: "true",
			},
		}
		mockCM := mocks2.NewChunkManager(t)
		mockCM.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, prefix string, recursive bool, walkFunc storage.ChunkObjectWalkFunc) error {
				return nil
			})
		files, err := ListBinlogImportRequestFiles(ctx, mockCM, reqFiles, options)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "no binlog to import")
		assert.Nil(t, files)
	})

	t.Run("backup files - too many files", func(t *testing.T) {
		maxFiles := paramtable.Get().DataCoordCfg.MaxFilesPerImportReq.GetAsInt()
		reqFiles := make([]*internalpb.ImportFile, maxFiles+1)
		for i := 0; i < maxFiles+1; i++ {
			reqFiles[i] = &internalpb.ImportFile{
				Paths: []string{fmt.Sprintf("path%d", i)},
			}
		}
		options := []*commonpb.KeyValuePair{
			{
				Key:   importutilv2.BackupFlag,
				Value: "true",
			},
		}
		mockCM := mocks2.NewChunkManager(t)
		mockCM.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, prefix string, recursive bool, walkFunc storage.ChunkObjectWalkFunc) error {
				for i := 0; i < maxFiles+1; i++ {
					walkFunc(&storage.ChunkObjectInfo{
						FilePath: fmt.Sprintf("path%d", i),
					})
				}
				return nil
			})
		files, err := ListBinlogImportRequestFiles(ctx, mockCM, reqFiles, options)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), fmt.Sprintf("The max number of import files should not exceed %d", maxFiles))
		assert.Nil(t, files)
	})

	t.Run("backup files - multiple files with delta", func(t *testing.T) {
		reqFiles := []*internalpb.ImportFile{
			{
				Paths: []string{"insert/path1", "delta/path1"},
			},
		}
		options := []*commonpb.KeyValuePair{
			{
				Key:   importutilv2.BackupFlag,
				Value: "true",
			},
		}
		mockCM := mocks2.NewChunkManager(t)
		mockCM.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, prefix string, recursive bool, walkFunc storage.ChunkObjectWalkFunc) error {
				if strings.Contains(prefix, "insert") {
					walkFunc(&storage.ChunkObjectInfo{
						FilePath: "insert/path1",
					})
				} else if strings.Contains(prefix, "delta") {
					walkFunc(&storage.ChunkObjectInfo{
						FilePath: "delta/path1",
					})
				}
				return nil
			}).Times(2)
		files, err := ListBinlogImportRequestFiles(ctx, mockCM, reqFiles, options)
		assert.NoError(t, err)
		assert.Equal(t, 1, len(files))
		assert.Equal(t, 2, len(files[0].GetPaths()))
		assert.Equal(t, "insert/path1", files[0].GetPaths()[0])
		assert.Equal(t, "delta/path1", files[0].GetPaths()[1])
	})
}

// TestImportUtil_ValidateMaxImportJobExceed tests validation of maximum import jobs
func TestImportUtil_ValidateMaxImportJobExceed(t *testing.T) {
	ctx := context.Background()

	t.Run("job count within limit", func(t *testing.T) {
		mockImportMeta := NewMockImportMeta(t)
		mockImportMeta.EXPECT().CountJobBy(mock.Anything, mock.Anything).Return(1)
		err := ValidateMaxImportJobExceed(ctx, mockImportMeta)
		assert.NoError(t, err)
	})

	t.Run("job count exceeds limit", func(t *testing.T) {
		mockImportMeta := NewMockImportMeta(t)
		mockImportMeta.EXPECT().CountJobBy(mock.Anything, mock.Anything).
			Return(paramtable.Get().DataCoordCfg.MaxImportJobNum.GetAsInt() + 1)
		err := ValidateMaxImportJobExceed(ctx, mockImportMeta)
		assert.Error(t, err)
		// Job-count backpressure is a server-side condition -> ErrImportSysFailed
		// (must not be bucketed as a user-caused failure).
		assert.ErrorIs(t, err, merr.ErrImportSysFailed)
		assert.Contains(t, err.Error(), "The number of jobs has reached the limit")
	})
}

func TestImportUtil_AssembleRequestCarriesIDRange(t *testing.T) {
	var job ImportJob = &Job{
		ImportJob: &datapb.ImportJob{JobID: 0, CollectionID: 1, PartitionIDs: []int64{2}, Vchannels: []string{"v0"}},
	}
	importMeta := NewMockImportMeta(t)
	importMeta.EXPECT().GetJob(mock.Anything, mock.Anything).Return(job)

	// import task whose file carries a primary-allocated exact ID range
	importTaskProto := &datapb.ImportTaskV2{
		JobID:        0,
		TaskID:       4,
		CollectionID: 1,
		SegmentIDs:   []int64{5},
		FileStats: []*datapb.ImportFileStats{
			{
				ImportFile: &internalpb.ImportFile{Id: 1, Paths: []string{"f1"}, IdRange: &commonpb.IDRange{Begin: 5000, End: 5050}},
				TotalRows:  50,
			},
		},
	}
	var task ImportTask = &Task{ImportMeta: importMeta}
	task.(*Task).Task.Store(importTaskProto)

	catalog := mocks.NewGenericCatalog(t)
	catalog.EXPECT().List(mock.Anything, mocks.TypeIn(metastore.SegmentGroupType, metastore.AnalyzeTaskType), mock.Anything, mock.Anything).Return(metastore.ListResult{}, nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ChannelCheckpointType, mock.Anything, mock.Anything).Return(mocks.ChannelCheckpointsResult(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.IndexType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.SegmentIndexType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	mocks.ExpectSegmentWrites(catalog, nil)
	catalog.EXPECT().List(mock.Anything, metastore.CompactionTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.PartitionStatsInfoType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.StatsTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.SnapshotType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.RefreshJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.RefreshTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()

	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		id := rand.Int63()
		return id, id + n, nil
	})
	alloc.EXPECT().AllocTimestamp(mock.Anything).Return(800, nil)

	broker := broker.NewMockBroker(t)
	mt, err := meta.NewMeta(context.TODO(), catalog, nil, metacache.NewMetaStore(catalog), broker, meta.NoDomainMetas)
	assert.NoError(t, err)
	err = mt.AddSegment(context.Background(), &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{ID: 5, IsImporting: true}})
	assert.NoError(t, err)

	importReq, err := AssembleImportRequest(task, job, mt, alloc)
	assert.NoError(t, err)
	// ID range is carried through to the datanode request, per file.
	assert.Equal(t, int64(5000), importReq.GetFiles()[0].GetIdRange().GetBegin())
	assert.Equal(t, int64(5050), importReq.GetFiles()[0].GetIdRange().GetEnd())
	// logID IDRange is still allocated locally and independently.
	assert.Greater(t, importReq.GetIDRange().GetEnd(), importReq.GetIDRange().GetBegin())
}

// The per-file range guard: a range smaller than the file's row count is terminal (the
// cursor cannot cover the file), a range at least as large is allowed (the extra ids are
// never consumed), a nil range falls back to the task-level local allocator, and the
// zero-width range a zero-row file legitimately carries is accepted.
func TestImportUtil_AssembleRangeGuard(t *testing.T) {
	const rangeBegin = int64(5000)
	cases := []struct {
		name     string
		begin    int64
		end      int64
		nilRange bool
		rows     int64
		wantErr  bool
	}{
		{name: "exact range", begin: rangeBegin, end: rangeBegin + 100, rows: 100},
		{name: "over-reserved range is allowed", begin: rangeBegin, end: rangeBegin + 100, rows: 99},
		{name: "under-reserved range is terminal", begin: rangeBegin, end: rangeBegin + 100, rows: 101, wantErr: true},
		{name: "zero-width range on a zero-row file is allowed", begin: rangeBegin, end: rangeBegin, rows: 0},
		{name: "zero-width range on a non-empty file is terminal", begin: rangeBegin, end: rangeBegin, rows: 101, wantErr: true},
		{name: "nil range falls back to the local allocator", nilRange: true, rows: 101},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var job ImportJob = &Job{
				ImportJob: &datapb.ImportJob{
					JobID: 0, CollectionID: 1, PartitionIDs: []int64{2}, Vchannels: []string{"v0"},
				},
			}
			importMeta := NewMockImportMeta(t)
			importMeta.EXPECT().GetJob(mock.Anything, mock.Anything).Return(job).Maybe()

			importFile := &internalpb.ImportFile{Id: 1, Paths: []string{"f1"}}
			if !tc.nilRange {
				importFile.IdRange = &commonpb.IDRange{Begin: tc.begin, End: tc.end}
			}
			importTaskProto := &datapb.ImportTaskV2{
				JobID:        0,
				TaskID:       4,
				CollectionID: 1,
				FileStats: []*datapb.ImportFileStats{
					{
						ImportFile: importFile,
						TotalRows:  tc.rows,
					},
				},
			}
			var task ImportTask = &Task{ImportMeta: importMeta}
			task.(*Task).Task.Store(importTaskProto)

			alloc := allocator.NewMockAllocator(t)
			alloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
				return 1, 1 + n, nil
			}).Maybe()
			alloc.EXPECT().AllocTimestamp(mock.Anything).Return(800, nil).Maybe()

			req, err := AssembleImportRequest(task, job, nil, alloc)
			if tc.wantErr {
				require.Error(t, err)
				assert.Nil(t, req)
				assert.True(t, errors.Is(err, importid.ErrIDRangeTooSmall),
					"the sentinel must survive so the scheduler fails the job instead of retrying")
				assert.True(t, errors.Is(err, merr.ErrImportSysFailed))
				assert.True(t, merr.IsMilvusError(err))
				assert.Equal(t, merr.Code(merr.ErrImportSysFailed), merr.Code(err))
				assert.False(t, merr.IsRetryableErr(err))
				assert.Contains(t, err.Error(),
					fmt.Sprintf("%d rows, %d ids reserved", tc.rows, tc.end-tc.begin))
				return
			}
			require.NoError(t, err)
			require.NotNil(t, req)
			if tc.nilRange {
				assert.Nil(t, req.GetFiles()[0].GetIdRange())
				return
			}
			assert.Equal(t, tc.begin, req.GetFiles()[0].GetIdRange().GetBegin())
			assert.Equal(t, tc.end, req.GetFiles()[0].GetIdRange().GetEnd())
		})
	}
}

func TestAssembleImportRequestAllocErrorClassification(t *testing.T) {
	for _, tc := range []struct {
		name          string
		dataTs        uint64
		fileRange     *commonpb.IDRange
		tsErr         error
		allocNErr     error
		wantRetryable bool
		wantErrIs     []error
	}{
		{name: "transient AllocTimestamp", tsErr: errors.New("tso rpc failed"), wantRetryable: true, wantErrIs: []error{merr.ErrServiceUnavailable}},
		{name: "AllocTimestamp canceled", tsErr: merr.Wrap(context.Canceled, "tso canceled"), wantErrIs: []error{context.Canceled}},
		{name: "AllocTimestamp deadline", tsErr: merr.Wrap(context.DeadlineExceeded, "tso timed out"), wantErrIs: []error{context.DeadlineExceeded}},
		{name: "ErrServiceInternal from AllocTimestamp", tsErr: merr.WrapErrServiceInternalMsg("tso invariant failed"), wantErrIs: []error{merr.ErrServiceInternal}},
		{name: "ErrParameterInvalid from AllocTimestamp", tsErr: merr.WrapErrParameterInvalidMsg("invalid timestamp count"), wantErrIs: []error{merr.ErrParameterInvalid}},
		{name: "ErrImportSysFailed from AllocTimestamp", tsErr: merr.Wrap(merr.ErrImportSysFailed, "timestamp allocation failed"), wantErrIs: []error{merr.ErrImportSysFailed}},
		{name: "retryable merr from AllocTimestamp", tsErr: merr.Wrap(merr.ErrServiceNotReady, "tso not ready"), wantRetryable: true, wantErrIs: []error{merr.ErrServiceNotReady}},
		{name: "transient AllocN", dataTs: 1000, allocNErr: errors.New("alloc id rpc failed"), wantRetryable: true, wantErrIs: []error{merr.ErrServiceUnavailable}},
		{name: "AllocN canceled", dataTs: 1000, allocNErr: merr.Wrap(context.Canceled, "alloc id canceled"), wantErrIs: []error{context.Canceled}},
		{name: "AllocN deadline", dataTs: 1000, allocNErr: merr.Wrap(context.DeadlineExceeded, "alloc id timed out"), wantErrIs: []error{context.DeadlineExceeded}},
		{name: "ErrServiceInternal from AllocN", dataTs: 1000, allocNErr: merr.WrapErrServiceInternalMsg("alloc id invariant failed"), wantErrIs: []error{merr.ErrServiceInternal}},
		{name: "ErrParameterInvalid from AllocN", dataTs: 1000, allocNErr: merr.WrapErrParameterInvalidMsg("too large to allocate IDs"), wantErrIs: []error{merr.ErrParameterInvalid}},
		{name: "ErrImportSysFailed from AllocN", dataTs: 1000, allocNErr: merr.Wrap(merr.ErrImportSysFailed, "ID allocation failed"), wantErrIs: []error{merr.ErrImportSysFailed}},
		{name: "retryable merr from AllocN", dataTs: 1000, allocNErr: merr.Wrap(merr.ErrServiceNotReady, "allocator not ready"), wantRetryable: true, wantErrIs: []error{merr.ErrServiceNotReady}},
		{name: "ErrIDRangeTooSmall", dataTs: 1000, fileRange: &commonpb.IDRange{Begin: 100, End: 105}, wantErrIs: []error{merr.ErrImportSysFailed, importid.ErrIDRangeTooSmall}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			file := &internalpb.ImportFile{Id: 41, Paths: []string{"input.parquet"}, IdRange: tc.fileRange}
			job := &Job{ImportJob: &datapb.ImportJob{
				JobID: 11, CollectionID: 23, Version: internalpb.ImportVersion_ImportVersionV2,
				State: internalpb.ImportJobState_Importing, DataTs: tc.dataTs, Files: []*internalpb.ImportFile{file},
			}}
			task := &Task{}
			task.Task.Store(&datapb.ImportTaskV2{
				JobID: 11, TaskID: 32, CollectionID: 23,
				FileStats: []*datapb.ImportFileStats{{ImportFile: file, TotalRows: 10}},
			})
			alloc := allocator.NewMockAllocator(t)
			if tc.tsErr != nil {
				alloc.EXPECT().AllocTimestamp(mock.Anything).Return(uint64(0), tc.tsErr).Once()
			}
			if tc.allocNErr != nil {
				alloc.EXPECT().AllocN(mock.Anything).Return(int64(0), int64(0), tc.allocNErr).Once()
			}
			req, err := AssembleImportRequest(task, job, nil, alloc)
			require.Error(t, err)
			require.Nil(t, req)
			require.Equal(t, merr.Code(tc.wantErrIs[0]), merr.Code(err))
			require.Equal(t, tc.wantRetryable, merr.IsRetryableErr(err))
			if tc.tsErr != nil {
				require.True(t, errors.Is(err, tc.tsErr))
				require.Contains(t, err.Error(), "allocate import timestamp")
			} else {
				if tc.allocNErr != nil {
					require.True(t, errors.Is(err, tc.allocNErr))
				}
				require.Contains(t, err.Error(), "reserve import log IDs")
			}
			for _, target := range tc.wantErrIs {
				require.True(t, errors.Is(err, target), "expected %v in %v", target, err)
			}
		})
	}
}

func TestValidateImportFilePaths(t *testing.T) {
	backupOptions := []*commonpb.KeyValuePair{{Key: "backup", Value: "true"}}
	l0Options := []*commonpb.KeyValuePair{{Key: "l0_import", Value: "true"}}

	tests := []struct {
		name        string
		rootPath    string
		path        string
		options     []*commonpb.KeyValuePair
		wantReject  bool
		storageType string // "" means leave the configured default (remote)
	}{
		{"plain internal insert_log", "files", "files/insert_log/1/2/3/100/4", nil, true, ""},
		{"dot dot escape back into insert_log", "files", "files/../files/insert_log/1/2/3/100/4", nil, true, ""},
		{"leading slash", "files", "/files/insert_log/1/2/3/100/4", nil, true, ""},
		{"single dot segment", "files", "files/./insert_log/1/2/3/100/4", nil, true, ""},
		{"delta_log", "files", "files/delta_log/1/2/3/4", nil, true, ""},
		{"snapshots", "files", "files/snapshots/449/metadata/12.json", nil, true, ""},
		// Woodpecker's WAL lives under the same root; its segment reached the
		// registry only after the milvus#51894 review flagged the omission.
		{"woodpecker wal", "files", "files/wp/0/1/2.log", nil, true, ""},

		// The node-local cache subtree is at the storage root under
		// storageType=local, so it is denied there.
		{"local cache dir", "/var/lib/milvus/data", "/var/lib/milvus/data/cache/1/local_chunk/x", nil, true, "local"},
		{"pkindex compaction scratch", "/var/lib/milvus/data", "/var/lib/milvus/data/pk_index/_compaction/batch.csv", nil, true, "local"},
		{"former pkindex scratch is caller-owned", "/var/lib/milvus/data", "/var/lib/milvus/data/pkindex_compaction/batch.csv", nil, false, "local"},

		// Everything segcore writes lives INSIDE that subtree, because its
		// ChunkManager is initialized with pathutil.GetPath(LocalChunkPath, nodeID)
		// = {localStorage.path}/cache/{nodeID}/local_chunk. The cache entry
		// therefore already covers raw_datas / ngram_log / tmp / rtree-index; they
		// must not be registered at the root as well.
		{"segcore raw_datas under the cache subtree", "/var/lib/milvus/data", "/var/lib/milvus/data/cache/1/local_chunk/raw_datas/449_100/0", nil, true, "local"},
		{"segcore temp index under the cache subtree", "/var/lib/milvus/data", "/var/lib/milvus/data/cache/1/local_chunk/tmp/HNSW/1", nil, true, "local"},

		// ...and the root-level names must stay ALLOWED, since Milvus never writes
		// them there. Denying <root>/tmp/ would break a caller staging imports in
		// a directory of that name while claiming it is Milvus-internal.
		{"local root, tmp is not internal", "/var/lib/milvus/data", "/var/lib/milvus/data/tmp/data.parquet", nil, false, "local"},
		{"local root, raw_datas is not internal", "/var/lib/milvus/data", "/var/lib/milvus/data/raw_datas/a.json", nil, false, "local"},
		{"remote root, tmp staging", "files", "files/tmp/data.parquet", nil, false, "remote"},

		// The cache entry itself is local-only: on a remote root Milvus does not
		// write it, so a caller directory of that name must pass.
		{"remote root, cache-named dir", "files", "files/cache/mine.json", nil, false, "remote"},

		// Explore planning manifests are written at the local root, and at the
		// bucket root outside minio.rootPath on remote storage -- so the segment
		// is denied under the root only when the storage type is local.
		{"local root, explore temp dir", "/var/lib/milvus/data", "/var/lib/milvus/data/__explore_temp__/coord_1/attempt_1/manifest.json", nil, true, "local"},
		{"remote root, explore-named dir", "files", "files/__explore_temp__/mine.json", nil, false, "remote"},
		// On remote storage the manifests themselves live at the bucket root,
		// outside minio.rootPath, so no root-anchored entry reaches them.
		{"remote root, explore temp at bucket root", "files", "__explore_temp__/coord_1/attempt_1/milvus-table-explore.json", nil, true, "remote"},

		// External refresh task results are root-anchored on both storage types.
		{"remote root, external refresh results", "files", "files/external_refresh_results/1/2/3/4/a.json", nil, true, "remote"},
		{"local root, external refresh results", "/var/lib/milvus/data", "/var/lib/milvus/data/external_refresh_results/1/2/3/4/a.json", nil, true, "local"},

		// Legacy StorageV3 segments keep living under <root>/<minio.rootPath>/insert_log
		// after an upgrade of a local deployment, so that directory is internal too.
		// On a remote root the same spelling is an ordinary caller directory.
		{"local root, legacy V3 insert_log", "/var/lib/milvus/data", "/var/lib/milvus/data/files/insert_log/1/2/3/_data/data.parquet", nil, true, "local"},
		{"local root, legacy prefix without insert_log", "/var/lib/milvus/data", "/var/lib/milvus/data/files/staging/a.json", nil, false, "local"},
		{"remote root, legacy prefix is not internal", "files", "files/files/insert_log/1/2/3/a.parquet", nil, false, "remote"},

		// A relative key is resolved by os.Open against the datanode working
		// directory, not against the storage root the deny entries are anchored
		// at, so it could never match one. With WORKDIR /milvus and
		// localStorage.path=/milvus/data this reads the snapshot dir while
		// comparing as "/data/snapshots/...".
		{"local root, relative path refused", "/milvus/data", "data/snapshots/449/metadata/12.json", nil, true, "local"},
		{"local root, relative staging path refused too", "/milvus/data", "staging/a.json", nil, true, "local"},

		// Remote keys are relative by nature and are used literally by S3, so the
		// rule must not leak outside local storage.
		{"remote root, relative path is normal", "files", "staging/a.json", nil, false, "remote"},

		// Woodpecker writes under BOTH roots, so it stays denied on remote.
		{"remote root, woodpecker still denied", "files", "files/wp/0/1/2.log", nil, true, "remote"},
		{"exact directory with no trailing content", "files", "files/insert_log", nil, true, ""},
		{"empty root path", "", "insert_log/1/2/3/100/4", nil, true, ""},

		// An absolute storage root is what storageType=local uses
		// (localStorage.path). The candidate path and the deny list must be
		// normalized into one namespace or none of these can ever match.
		{"absolute root", "/var/lib/milvus/data", "/var/lib/milvus/data/insert_log/1/2/3/100/4", nil, true, ""},
		{"absolute root, doubled slash", "/var/lib/milvus/data", "//var/lib/milvus/data/snapshots/449/metadata/1.json", nil, true, ""},

		// path.Clean collapses repeated slashes only once the key is rooted;
		// stripping a single leading slash by hand leaves "//x" as "/x".
		{"doubled leading slash", "files", "//files/insert_log/1/2/3/100/4", nil, true, ""},
		{"tripled leading slash", "files", "///files/insert_log/1/2/3/100/4", nil, true, ""},

		// LocalChunkManager passes the key straight to os.Open, where a leading
		// ".." resolves against the process working directory.
		{"leading dot dot", "files", "../files/insert_log/1/2/3/100/4", nil, true, ""},
		{"two leading dot dots", "files", "../../files/insert_log/1/2/3/100/4", nil, true, ""},

		// Must NOT be rejected: prefix collision on a non-boundary.
		{"user directory sharing a prefix", "files", "files/insert_logs_2026/a.json", nil, false, ""},
		{"ordinary staging path", "files", "staging/a.json", nil, false, ""},
		{"user file named centroids", "files", "staging/centroids", nil, false, ""},
		{"absolute root, unrelated path", "/var/lib/milvus/data", "/home/user/data.json", nil, false, ""},
		{"absolute root, prefix collision", "/var/lib/milvus/data", "/var/lib/milvus/data/insert_logs_2026/a.json", nil, false, ""},
		{"dot dot into an unrelated directory", "files", "../staging/a.json", nil, false, ""},
		{"caller top-level dir sharing the segment name", "files", "insert_log/mine.json", nil, false, ""},

		// Must NOT be rejected: backup and L0 import legitimately read binlogs.
		{"backup import into insert_log", "files", "files/insert_log/1/2/3", backupOptions, false, ""},
		{"l0 import into delta_log", "files", "files/delta_log/1/2/3", l0Options, false, ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.storageType != "" {
				key := paramtable.Get().CommonCfg.StorageType.Key
				paramtable.Get().Save(key, tt.storageType)
				defer paramtable.Get().Reset(key)
			}
			// The legacy local namespace is <root>/<minio.rootPath>/insert_log,
			// so the cases above must not depend on the configured default.
			rootKey := paramtable.Get().MinioCfg.RootPath.Key
			paramtable.Get().Save(rootKey, "files")
			defer paramtable.Get().Reset(rootKey)

			rootPath, filePath := tt.rootPath, tt.path
			if tt.storageType == "local" {
				// Local keys are resolved on disk, so the root and the file must exist.
				rootPath, filePath = materializeLocalImportPath(t, tt.rootPath, tt.path)
			}

			cm := mocks2.NewChunkManager(t)
			cm.EXPECT().RootPath().Return(rootPath).Maybe()

			files := []*msgpb.ImportFile{{Paths: []string{filePath}}}
			err := ValidateImportFilePaths(cm, files, tt.options)

			if tt.wantReject {
				assert.Error(t, err)
				assert.ErrorIs(t, err, merr.ErrImportFailed)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestValidateImportFilePathsExternalSource(t *testing.T) {
	options := []*commonpb.KeyValuePair{
		{Key: importutilv2.StorageEndpoint, Value: "minio.example.com:9000"},
		{Key: importutilv2.StorageBucket, Value: "external-bucket"},
		{Key: importutilv2.StorageAccessKeyID, Value: "source-key"},
		{Key: importutilv2.StorageSecretAccessKey, Value: "source-secret"},
	}
	params := paramtable.Get()
	for _, storageType := range []string{"local", "remote"} {
		t.Run(storageType, func(t *testing.T) {
			previous := params.CommonCfg.StorageType.SwapTempValue(storageType)
			defer params.CommonCfg.StorageType.SwapTempValue(previous)
			// Source object keys must not be resolved against the target's
			// filesystem or root; no destination chunk manager is needed.
			for _, key := range []string{"external_folder/data.parquet", "files/insert_log/data.parquet", "v1:2026/data.parquet"} {
				require.NoError(t, ValidateImportFilePaths(nil, []*msgpb.ImportFile{{Paths: []string{key}}}, options))
			}
			for _, key := range []string{"", " ", "/data.parquet", "s3://external-bucket/data.parquet"} {
				require.Error(t, ValidateImportFilePaths(nil, []*msgpb.ImportFile{{Paths: []string{key}}}, options))
			}
		})
	}
}

// materializeLocalImportPath moves rootPath under a temp directory and creates
// filePath there when it is absolute. A relative filePath is returned as is.
func materializeLocalImportPath(t *testing.T, rootPath, filePath string) (string, string) {
	base := t.TempDir()
	localRoot := filepath.Join(base, rootPath)
	require.NoError(t, os.MkdirAll(localRoot, 0o755))
	if !filepath.IsAbs(filePath) {
		return localRoot, filePath
	}
	localFile := filepath.Join(base, filePath)
	require.NoError(t, os.MkdirAll(filepath.Dir(localFile), 0o755))
	require.NoError(t, os.WriteFile(localFile, []byte("{}"), 0o600))
	return localRoot, localFile
}

// Under storageType=local the datanode reads with os.Open, which follows
// symlinks and /proc magic links. An alias of an internal directory must be
// denied like the directory itself.
// An internal directory can itself be a symlink -- moving the cache subtree
// onto another disk is the ordinary reason. Both spellings must be denied: the
// one under the storage root, and the directory it resolves to.
func TestValidateImportFilePaths_SymlinkedInternalDir(t *testing.T) {
	key := paramtable.Get().CommonCfg.StorageType.Key
	paramtable.Get().Save(key, "local")
	defer paramtable.Get().Reset(key)

	base := t.TempDir()
	root := filepath.Join(base, "data")
	require.NoError(t, os.MkdirAll(root, 0o755))

	// <root>/cache -> <base>/nvme-cache, holding one segcore chunk file.
	elsewhere := filepath.Join(base, "nvme-cache")
	chunk := filepath.Join(elsewhere, "1", "local_chunk", "x.parquet")
	require.NoError(t, os.MkdirAll(filepath.Dir(chunk), 0o755))
	require.NoError(t, os.WriteFile(chunk, []byte("x"), 0o600))
	require.NoError(t, os.Symlink(elsewhere, filepath.Join(root, common.LocalCacheRootPath)))

	staging := filepath.Join(base, "ordinary.json")
	require.NoError(t, os.WriteFile(staging, []byte("{}"), 0o600))

	// A registered segment that is an ordinary directory, with a symlink one
	// level below it: <root>/snapshots/449 -> <base>/nvme-snapshots.
	snapshotsDir := filepath.Join(root, common.SnapshotRootPath)
	require.NoError(t, os.MkdirAll(snapshotsDir, 0o755))
	sub := filepath.Join(base, "nvme-snapshots")
	require.NoError(t, os.MkdirAll(filepath.Join(sub, "metadata"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(sub, "metadata", "12.json"), []byte("{}"), 0o600))
	require.NoError(t, os.Symlink(sub, filepath.Join(snapshotsDir, "449")))

	tests := []struct {
		name       string
		path       string
		wantReject bool
	}{
		{"through the root spelling", filepath.Join(root, common.LocalCacheRootPath, "1", "local_chunk", "x.parquet"), true},
		{"through the resolved directory", chunk, true},
		{"ordinary staging file", staging, false},
		// The link can also sit BELOW the registered segment, where the resolved
		// form leaves the root's namespace and no root-anchored entry matches it.
		{"symlink below the segment", filepath.Join(root, common.SnapshotRootPath, "449", "metadata", "12.json"), true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cm := mocks2.NewChunkManager(t)
			cm.EXPECT().RootPath().Return(root).Maybe()

			err := ValidateImportFilePaths(cm, []*msgpb.ImportFile{{Paths: []string{tt.path}}}, nil)
			if tt.wantReject {
				assert.ErrorIs(t, err, merr.ErrImportFailed)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

// An unresolvable storage root is an operator-side fault, not a bad caller
// path: it must not be bucketed as an InputError, which also stops retry.
func TestValidateImportFilePaths_UnresolvableRootIsSystemError(t *testing.T) {
	key := paramtable.Get().CommonCfg.StorageType.Key
	paramtable.Get().Save(key, "local")
	defer paramtable.Get().Reset(key)

	missing := filepath.Join(t.TempDir(), "mount-dropped")
	cm := mocks2.NewChunkManager(t)
	cm.EXPECT().RootPath().Return(missing).Maybe()

	err := ValidateImportFilePaths(cm,
		[]*msgpb.ImportFile{{Paths: []string{filepath.Join(missing, "a.json")}}}, nil)
	assert.ErrorIs(t, err, merr.ErrImportSysFailed)
	assert.NotErrorIs(t, err, merr.ErrImportFailed)
}

func TestValidateImportFilePaths_LocalAliases(t *testing.T) {
	key := paramtable.Get().CommonCfg.StorageType.Key
	paramtable.Get().Save(key, "local")
	defer paramtable.Get().Reset(key)

	base := t.TempDir()
	root := filepath.Join(base, "data")
	snapshot := filepath.Join(root, "snapshots", "449", "metadata", "12.json")
	require.NoError(t, os.MkdirAll(filepath.Dir(snapshot), 0o755))
	require.NoError(t, os.WriteFile(snapshot, []byte("{}"), 0o600))

	staging := filepath.Join(base, "staging")
	require.NoError(t, os.MkdirAll(staging, 0o755))
	link := filepath.Join(staging, "a.json")
	require.NoError(t, os.Symlink(snapshot, link))

	rootLink := filepath.Join(base, "data-link")
	require.NoError(t, os.Symlink(root, rootLink))

	tests := []struct {
		name       string
		rootPath   string
		path       string
		wantReject bool
	}{
		{"proc self root alias", root, "/proc/self/root" + snapshot, true},
		{"staging symlink into the root", root, link, true},
		{"symlinked root, resolved path", rootLink, snapshot, true},
		{"missing file", root, filepath.Join(staging, "missing.json"), true},
		{"ordinary staging file", root, filepath.Join(base, "ordinary.json"), false},
	}
	require.NoError(t, os.WriteFile(filepath.Join(base, "ordinary.json"), []byte("{}"), 0o600))

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cm := mocks2.NewChunkManager(t)
			cm.EXPECT().RootPath().Return(tt.rootPath).Maybe()

			err := ValidateImportFilePaths(cm, []*msgpb.ImportFile{{Paths: []string{tt.path}}}, nil)
			if tt.wantReject {
				assert.ErrorIs(t, err, merr.ErrImportFailed)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestValidateImportFilePaths_ChecksEveryPathOfEveryFile(t *testing.T) {
	cm := mocks2.NewChunkManager(t)
	cm.EXPECT().RootPath().Return("files").Maybe()

	// The offending path is neither the first file nor the first path.
	files := []*msgpb.ImportFile{
		{Paths: []string{"staging/a.json"}},
		{Paths: []string{"staging/b.json", "files/stats_log/1/2/3/100/4"}},
	}

	err := ValidateImportFilePaths(cm, files, nil)
	assert.ErrorIs(t, err, merr.ErrImportFailed)
}

// TestGetV3TaskProgressesFromReshardHashedRows pins the V3 per-file projection:
// one entry per source file of every reshard task, imported rows taken from the
// worker's per-source hashed rows, denominator from the count-only preimport
// stats.
func TestGetV3TaskProgressesFromReshardHashedRows(t *testing.T) {
	ctx := context.Background()
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}}
	file1 := &internalpb.ImportFile{Id: 1, Paths: []string{"a.parquet"}}
	file2 := &internalpb.ImportFile{Id: 2, Paths: []string{"b.parquet"}}
	job := &Job{ImportJob: &datapb.ImportJob{
		JobID: 1, CollectionID: 2, Version: internalpb.ImportVersion_ImportVersionV3,
		Files: []*internalpb.ImportFile{file1, file2}, Schema: schema,
	}}

	importMeta := NewMockImportMeta(t)
	preimport := newPreImportTaskV3(&datapb.PreImportTaskV3{
		JobId: 1, TaskId: 10, State: datapb.ImportTaskStateV2_Completed,
		FileStats: []*datapb.ImportV3FileStats{
			{FileId: 1, TotalRows: 100, FileSize: 1000},
			{FileId: 2, TotalRows: 200, FileSize: 2000},
		},
	}, importMeta)
	reshard1 := newReshardTask(&datapb.ReshardTask{
		JobId: 1, TaskId: 11, State: datapb.ImportTaskStateV2_InProgress, FileIds: []int64{1},
	}, importMeta, nil, nil)
	reshard1.setSourceProgress([]*datapb.ReshardSourceProgress{{FileId: 1, HashedRows: 50}})
	reshard2 := newReshardTask(&datapb.ReshardTask{
		JobId: 1, TaskId: 12, State: datapb.ImportTaskStateV2_Completed, FileIds: []int64{2},
		CompleteTime: "2026-01-02T03:04:05Z07:00",
	}, importMeta, nil, nil)
	reshard2.setSourceProgress([]*datapb.ReshardSourceProgress{{FileId: 2, HashedRows: 200}})

	reshardProbe := newReshardTask(&datapb.ReshardTask{}, importMeta, nil, nil)
	preimportProbe := newPreImportTaskV3(&datapb.PreImportTaskV3{}, importMeta)
	importMeta.EXPECT().GetTaskByJob(mock.Anything, int64(1), mock.Anything).RunAndReturn(
		func(_ context.Context, _ int64, filters ...ImportTaskFilter) []ImportTask {
			if len(filters) == 1 && filters[0](reshardProbe) {
				return []ImportTask{reshard1, reshard2}
			}
			if len(filters) == 1 && filters[0](preimportProbe) {
				return []ImportTask{preimport}
			}
			return nil
		}).Twice()

	progresses := GetTaskProgresses(ctx, job, importMeta, nil)
	require.Len(t, progresses, 2)
	byName := make(map[string]*internalpb.ImportTaskProgress)
	for _, p := range progresses {
		byName[p.GetFileName()] = p
	}
	assert.Equal(t, int64(50), byName["[a.parquet]"].GetImportedRows())
	assert.Equal(t, int64(100), byName["[a.parquet]"].GetTotalRows())
	assert.Equal(t, int64(50), byName["[a.parquet]"].GetProgress())
	assert.Equal(t, int64(200), byName["[b.parquet]"].GetImportedRows())
	assert.Equal(t, int64(200), byName["[b.parquet]"].GetTotalRows())
	assert.Equal(t, int64(100), byName["[b.parquet]"].GetProgress())
	// A completed reshard task carries its persisted complete_time into the
	// per-file detail; an in-progress one has none.
	assert.Equal(t, "2026-01-02T03:04:05Z07:00", byName["[b.parquet]"].GetCompleteTime())
	assert.Empty(t, byName["[a.parquet]"].GetCompleteTime())
}

// An import of narrow rows produces segments of about dataCoord.segment.maxRows
// rows: the byte target is lowered to maxRows rows of the job's measured row
// size, whatever the schema. Wide rows keep the byte target.
func TestImportUtil_CapSegmentMaxSizeByRows(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	require.NoError(t, params.Save(params.DataCoordCfg.SegmentMaxRows.Key, "4000000"))
	t.Cleanup(func() { params.Reset(params.DataCoordCfg.SegmentMaxRows.Key) })

	const gb = int64(1024 * 1024 * 1024)
	pk := &schemapb.FieldSchema{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}
	newJob := func(options []*commonpb.KeyValuePair, fields ...*schemapb.FieldSchema) ImportJob {
		return &Job{ImportJob: &datapb.ImportJob{
			JobID:        1,
			CollectionID: 2,
			Schema:       &schemapb.CollectionSchema{Fields: append([]*schemapb.FieldSchema{pk}, fields...)},
			Options:      options,
		}}
	}
	age := &schemapb.FieldSchema{FieldID: 101, Name: "age", DataType: schemapb.DataType_Int32}
	vec := &schemapb.FieldSchema{
		FieldID: 102, Name: "vec", DataType: schemapb.DataType_FloatVector,
		TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}},
	}

	// 44 M rows of 12 B: 4 M rows are 48 MB
	require.Equal(t, int64(48_000_000), CapSegmentMaxSizeByRows(newJob(nil, age), gb, 44_000_000*12, 44_000_000))
	// 1 M rows of 2 KB: 4 M rows would be 8 GB, the byte target stays
	require.Equal(t, gb, CapSegmentMaxSizeByRows(newJob(nil, age), gb, 1_000_000*2048, 1_000_000))
	// a vector field does not change the rule: 44 B rows are capped, 2 KB rows are not
	require.Equal(t, int64(4_000_000*44), CapSegmentMaxSizeByRows(newJob(nil, age, vec), gb, 44_000_000*44, 44_000_000))
	require.Equal(t, gb, CapSegmentMaxSizeByRows(newJob(nil, age, vec), gb, 1_000_000*2048, 1_000_000))
	// the cap does not follow the byte target
	require.Equal(t, int64(48_000_000), CapSegmentMaxSizeByRows(newJob(nil, age), 4*gb, 44_000_000*12, 44_000_000))
	// nothing measured yet
	require.Equal(t, gb, CapSegmentMaxSizeByRows(newJob(nil, age), gb, 0, 0))
	// an L0 import carries deletes, not rows
	l0 := []*commonpb.KeyValuePair{{Key: importutilv2.L0Import, Value: "true"}}
	require.Equal(t, gb, CapSegmentMaxSizeByRows(newJob(l0, age), gb, 44_000_000*12, 44_000_000))
	// maxRows 0 disables the cap
	require.NoError(t, params.Save(params.DataCoordCfg.SegmentMaxRows.Key, "0"))
	require.Equal(t, gb, CapSegmentMaxSizeByRows(newJob(nil, age), gb, 44_000_000*12, 44_000_000))
	// maxRows x row size past the int64 range keeps the byte target: the
	// product is not converted to an integer.
	for _, huge := range []string{"9223372036854775807", "9223372036854775", "4611686018427387904"} {
		require.NoError(t, params.Save(params.DataCoordCfg.SegmentMaxRows.Key, huge))
		require.Equal(t, gb, CapSegmentMaxSizeByRows(newJob(nil, age), gb, 44_000_000*12, 44_000_000), "maxRows=%s", huge)
		require.Equal(t, gb, CapSegmentMaxSizeByRows(newJob(nil, age), gb, 1_000_000*2048, 1_000_000), "maxRows=%s", huge)
		require.Equal(t, int64(math.MaxInt64), CapSegmentMaxSizeByRows(newJob(nil, age), math.MaxInt64, 1_000_000*2048, 1_000_000), "maxRows=%s", huge)
	}
	// a tiny cap and a byte target that is not positive still yield a positive target
	require.NoError(t, params.Save(params.DataCoordCfg.SegmentMaxRows.Key, "1"))
	require.Equal(t, int64(1), CapSegmentMaxSizeByRows(newJob(nil, age), gb, 10, 100))
	require.Equal(t, int64(1), CapSegmentMaxSizeByRows(newJob(nil, age), 0, 44_000_000*12, 44_000_000))
}
