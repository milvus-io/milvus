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
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/importv3pb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Channels and partitions share the task budget even for many small files.
func TestImportTaskResource_ManyFilesManyPartitions(t *testing.T) {
	paramtable.Init()
	const mib = int64(1) << 20

	partitions := make([]int64, 16)
	for i := range partitions {
		partitions[i] = int64(i + 1)
	}
	job := &Job{ImportJob: &datapb.ImportJob{JobID: 1, Vchannels: []string{"a", "b"}, PartitionIDs: partitions}}
	importMeta := NewMockImportMeta(t)
	importMeta.EXPECT().GetJob(mock.Anything, int64(1)).Return(job)

	fileStats := make([]*datapb.ImportFileStats, 0, 100)
	for i := 0; i < 100; i++ {
		fileStats = append(fileStats, &datapb.ImportFileStats{TotalMemorySize: mib})
	}
	task := &Task{ImportMeta: importMeta}
	task.Task.Store(&datapb.ImportTaskV2{JobID: 1, TaskID: 3, FileStats: fileStats})

	assert.Equal(t, 300*mib, task.GetTaskResource().Memory)
	fileStats[0].TotalMemorySize = 0
	assert.Equal(t, 3*taskresource.SegmentMaxSizeBytes(), task.GetTaskResource().Memory)
}

func TestImportUsesPersistedSegmentTarget(t *testing.T) {
	paramtable.Init()
	job := &Job{ImportJob: &datapb.ImportJob{JobID: 1}}
	im := &Meta{Jobs: map[int64]ImportJob{1: job}}
	for _, target := range []int64{128 << 20, 2 * taskresource.SegmentMaxSizeBytes()} {
		pre := &PreImportTask{ImportMeta: im}
		pre.Task.Store(&datapb.PreImportTask{JobID: 1, SegmentTargetBytes: target})
		assert.Equal(t, taskcommon.Resource{CPU: 4, Memory: 3 * target}, pre.GetTaskResource())
		for _, source := range []int64{0, 48 << 20, 3 * target} {
			v2 := &Task{ImportMeta: im}
			v2.Task.Store(&datapb.ImportTaskV2{JobID: 1, SegmentTargetBytes: target, FileStats: []*datapb.ImportFileStats{{TotalMemorySize: source}}})
			v3 := NewImportTaskV3(&datapb.ImportTaskV3{JobId: 1, SegmentTargetBytes: target, Fragments: []*importv3pb.FragmentRef{{LogicalBytes: source}}}, im, nil, nil)
			reshard := newReshardTask(&datapb.ReshardTask{JobId: 1, SegmentTargetBytes: target, InputBytes: source}, im, nil, nil)
			basis := taskresource.ClampMemory(taskresource.BoundedSegmentBasis(source, target))
			reshardMemory := 3 * max(basis, 128<<20)
			assert.Equal(t, taskcommon.Resource{CPU: 8, Memory: 3 * basis}, v2.GetTaskResource())
			assert.Equal(t, taskcommon.Resource{CPU: 1, Memory: 3 * basis}, v3.GetTaskResource())
			assert.Equal(t, taskcommon.Resource{CPU: 8, Memory: reshardMemory}, reshard.GetTaskResource())
			assert.Equal(t, taskresource.MemorySlots(3*basis), v2.GetTaskSlot())
			assert.Equal(t, taskresource.MemorySlots(3*basis), v3.GetTaskSlot())
			assert.Equal(t, taskresource.MemorySlots(reshardMemory), reshard.GetTaskSlot())
		}
	}
}

func TestImportTaskResource(t *testing.T) {
	paramtable.Init()
	const base = int64(16 << 20)
	job := &Job{ImportJob: &datapb.ImportJob{JobID: 1, Vchannels: []string{"a", "b"}, PartitionIDs: []int64{1, 2, 3}}}

	importMeta := NewMockImportMeta(t)
	importMeta.EXPECT().GetJob(mock.Anything, int64(1)).Return(job)
	importMeta.EXPECT().GetJob(mock.Anything, int64(2)).Return(nil)

	// Three files exceeding SegmentMaxSizeBytes() are bounded at 3 * SegmentMaxSizeBytes().
	imp := &Task{ImportMeta: importMeta}
	imp.Task.Store(&datapb.ImportTaskV2{JobID: 1, TaskID: 3, FileStats: []*datapb.ImportFileStats{
		{TotalMemorySize: base * 100}, {TotalMemorySize: base * 100}, {TotalMemorySize: base * 100},
	}})
	maxSeg := taskresource.SegmentMaxSizeBytes()
	assert.Equal(t, taskresource.ImportV2(maxSeg, 0), imp.GetTaskResource())
	assert.Equal(t, taskcommon.Resource{CPU: 8, Memory: 3 * maxSeg}, imp.GetTaskResource())

	// Small inputs use the working-set minimum before applying the V2 factor.
	smallFiles := &Task{ImportMeta: importMeta}
	smallFiles.Task.Store(&datapb.ImportTaskV2{JobID: 1, TaskID: 7, FileStats: []*datapb.ImportFileStats{
		{TotalMemorySize: base}, {TotalMemorySize: base / 2},
	}})
	assert.Equal(t, taskresource.ImportV2(base+base/2, 0), smallFiles.GetTaskResource())

	// Use physical sizes when all files are known; partial sizes keep the target.
	pre := &PreImportTask{ImportMeta: importMeta}
	pre.Task.Store(&datapb.PreImportTask{JobID: 1, TaskID: 4, FileStats: []*datapb.ImportFileStats{{}, {}}})
	assert.Equal(t, 3*maxSeg, pre.GetTaskResource().Memory)
	pre.Task.Store(&datapb.PreImportTask{JobID: 1, FileStats: []*datapb.ImportFileStats{{TotalMemorySize: base}, {FileSize: base}}})
	assert.Equal(t, 3*maxSeg, pre.GetTaskResource().Memory)
	pre.Task.Store(&datapb.PreImportTask{JobID: 1, FileStats: []*datapb.ImportFileStats{{TotalMemorySize: base}, {TotalMemorySize: base}}})
	assert.Equal(t, 3*maxSeg, pre.GetTaskResource().Memory)
	pre.Task.Store(&datapb.PreImportTask{JobID: 1, FileStats: []*datapb.ImportFileStats{{FileSize: base}, {FileSize: base}}})
	assert.EqualValues(t, 32<<20, pre.ioBasis())
	assert.EqualValues(t, 192<<20, pre.GetTaskResource().Memory)

	// Job dropped between enqueue and dispatch: the floor, never zero.
	orphanImport := &Task{ImportMeta: importMeta}
	orphanImport.Task.Store(&datapb.ImportTaskV2{JobID: 2, TaskID: 5})
	assert.Equal(t, taskresource.Default(), orphanImport.GetTaskResource())

	// A pre-import prices itself from its own file list, so a dropped job does
	// not change its answer.
	orphanPre := &PreImportTask{ImportMeta: importMeta}
	orphanPre.Task.Store(&datapb.PreImportTask{JobID: 2, TaskID: 6, FileStats: []*datapb.ImportFileStats{{}}})
	assert.Equal(t, taskresource.PreImportV2(taskresource.SegmentMaxSizeBytes(), 0), orphanPre.GetTaskResource())
}

// TestSnapshotImportTaskResource: a snapshot-source reader reserves its row
// buffer plus a delete budget, and a shared-L0 task one more delete batch, so
// the price must cover those bytes -- the same bytes its slot is sized on --
// not only the read buffers.
func TestSnapshotImportTaskResource(t *testing.T) {
	paramtable.Init()
	base := taskresource.SegmentMaxSizeBytes()
	deleteBudget := paramtable.Get().DataNodeCfg.ImportDeleteBufferSize.GetAsInt64()
	job := &Job{ImportJob: &datapb.ImportJob{JobID: 1, Vchannels: []string{"a", "b"}, PartitionIDs: []int64{1, 2, 3}}}
	l0Job := &Job{ImportJob: &datapb.ImportJob{
		JobID: 2, Vchannels: []string{"a", "b"}, PartitionIDs: []int64{1, 2, 3},
		Options: []*commonpb.KeyValuePair{{Key: importutilv2.L0Import, Value: "true"}},
	}}
	importMeta := NewMockImportMeta(t)
	importMeta.EXPECT().GetJob(mock.Anything, int64(1)).Return(job)
	importMeta.EXPECT().GetJob(mock.Anything, int64(2)).Return(l0Job)
	importMeta.EXPECT().GetJob(mock.Anything, int64(3)).Return(nil)

	snapshotFiles := func(version uint32) []*datapb.ImportFileStats {
		files := make([]*datapb.ImportFileStats, 0, 3)
		for i := 0; i < 3; i++ {
			files = append(files, &datapb.ImportFileStats{
				// The three sources together fit below the working-set minimum.
				TotalMemorySize: 1,
				ImportFile: &internalpb.ImportFile{SnapshotSource: &internalpb.SnapshotImportSource{
					TargetPartitionId: 2, Version: version,
				}},
			})
		}
		return files
	}

	// All three one-byte sources share the same task basis.
	const perReader = int64(1)
	private := &Task{ImportMeta: importMeta}
	private.Task.Store(&datapb.ImportTaskV2{JobID: 1, TaskID: 10, FileStats: snapshotFiles(4)})
	// The memory factor applies to the row buffers only; delete budgets are
	// fixed-size reservations and are added once.
	assert.Equal(t, taskresource.ImportV2(3*perReader, 3*deleteBudget), private.GetTaskResource())
	assert.Equal(t, 3*taskresource.ClampMemory(3*perReader)+3*deleteBudget, private.GetTaskResource().Memory)

	shared := &Task{ImportMeta: importMeta}
	shared.Task.Store(&datapb.ImportTaskV2{JobID: 1, TaskID: 11, FileStats: snapshotFiles(5)})
	assert.True(t, importutilv2.SnapshotSourceUsesSharedL0(shared.GetFileStats()[0].GetImportFile().GetSnapshotSource()))
	assert.Equal(t, taskresource.ImportV2(3*perReader, 3*deleteBudget+deleteBudget), shared.GetTaskResource())

	// The slot comes from the same bytes.
	bytes := shared.GetTaskResource().Memory
	memoryLimitPerSlot := paramtable.Get().DataCoordCfg.ImportMemoryLimitPerSlot.GetAsInt64()
	cpuBasedSlots := max(int64(1), 3/paramtable.Get().DataCoordCfg.ImportFileNumPerSlot.GetAsInt64())
	assert.Equal(t, max(cpuBasedSlots, (bytes-1)/memoryLimitPerSlot+1), shared.GetTaskSlot())

	// Pre-import of snapshot files: a scan plus one delete budget per reader.
	pre := &PreImportTask{ImportMeta: importMeta}
	pre.Task.Store(&datapb.PreImportTask{JobID: 1, TaskID: 12, FileStats: snapshotFiles(4)})
	assert.Equal(t, taskresource.PreImportV2(base, 3*deleteBudget), pre.GetTaskResource())

	// L0 import is not a snapshot reservation, whatever its files say.
	l0 := &Task{ImportMeta: importMeta}
	l0.Task.Store(&datapb.ImportTaskV2{JobID: 2, TaskID: 13, FileStats: snapshotFiles(4)})
	assert.Zero(t, snapshotDeleteBytes(l0, l0Job))
	assert.Equal(t, taskresource.ImportV2(3, 0), l0.GetTaskResource())

	// A pre-import whose job is gone uses the ordinary scan budget.
	orphanPre := &PreImportTask{ImportMeta: importMeta}
	orphanPre.Task.Store(&datapb.PreImportTask{JobID: 3, TaskID: 14, FileStats: snapshotFiles(4)})
	assert.Equal(t, taskresource.PreImportV2(taskresource.SegmentMaxSizeBytes(), 0), orphanPre.GetTaskResource())
}

// Only snapshot reservations are bounded at placement by the allocator.
func TestImportNodeMemoryShare(t *testing.T) {
	paramtable.Init()
	share := taskresource.ImportNodeMemoryShare()
	assert.Greater(t, share, 0.0)
	job := &Job{ImportJob: &datapb.ImportJob{JobID: 1, Vchannels: []string{"a"}, PartitionIDs: []int64{1}}}
	l0Job := &Job{ImportJob: &datapb.ImportJob{
		JobID: 2, Vchannels: []string{"a"}, PartitionIDs: []int64{1},
		Options: []*commonpb.KeyValuePair{{Key: importutilv2.L0Import, Value: "true"}},
	}}
	importMeta := NewMockImportMeta(t)
	importMeta.EXPECT().GetJob(mock.Anything, int64(1)).Return(job)
	importMeta.EXPECT().GetJob(mock.Anything, int64(2)).Return(l0Job).Maybe()
	importMeta.EXPECT().GetJob(mock.Anything, int64(3)).Return(nil)
	snapshotFile := []*datapb.ImportFileStats{{ImportFile: &internalpb.ImportFile{
		SnapshotSource: &internalpb.SnapshotImportSource{TargetPartitionId: 1, Version: 4},
	}}}
	plainFile := []*datapb.ImportFileStats{{ImportFile: &internalpb.ImportFile{Paths: []string{"a.parquet"}}}}

	newImport := func(jobID int64) *Task {
		task := &Task{ImportMeta: importMeta}
		task.Task.Store(&datapb.ImportTaskV2{JobID: jobID, TaskID: 20, FileStats: plainFile})
		return task
	}
	newPre := func(jobID int64, files []*datapb.ImportFileStats) *PreImportTask {
		task := &PreImportTask{ImportMeta: importMeta}
		task.Task.Store(&datapb.PreImportTask{JobID: jobID, TaskID: 21, FileStats: files})
		return task
	}

	assert.Zero(t, newImport(1).NodeMemoryShare(), "ordinary imports reserve the whole task budget")
	snapshot := newImport(1)
	snapshot.Task.Load().FileStats = snapshotFile
	assert.Equal(t, taskresource.ImportTaskNodeMemoryShare(), snapshot.NodeMemoryShare())
	assert.Zero(t, newImport(2).NodeMemoryShare(), "L0 import")
	assert.Zero(t, newImport(3).NodeMemoryShare(), "job gone")
	assert.Equal(t, share, newPre(1, snapshotFile).NodeMemoryShare())
	assert.Zero(t, newPre(1, plainFile).NodeMemoryShare(), "plain pre-import")
	assert.Zero(t, newPre(3, snapshotFile).NodeMemoryShare(), "job gone")
}

func TestReshardKeepsFragmentSize(t *testing.T) {
	paramtable.Init()
	fragment := &Params.DataCoordCfg.ImportFragmentSizeInMB
	defer fragment.SwapTempValue(fragment.SwapTempValue("128"))
	im := &Meta{Jobs: map[int64]ImportJob{1: &Job{ImportJob: &datapb.ImportJob{JobID: 1}}}}
	// A legacy task without a stored target takes the current value once.
	task := newReshardTask(&datapb.ReshardTask{JobId: 1, InputBytes: 1}, im, nil, nil)
	fragment.SwapTempValue("512")
	plan, err := reshardPlan(im.Jobs[1], task.task.Load(), getImportV3Config())
	if !assert.NoError(t, err) {
		return
	}
	assert.EqualValues(t, 128<<20, plan.GetFragmentSize())
	assert.EqualValues(t, 384<<20, task.GetTaskResource().Memory)
	assert.Equal(t, task.GetTaskResource(), task.Clone().GetTaskResource())
}

func TestPreImportV3TaskResource(t *testing.T) {
	paramtable.Init()
	const target int64 = 128 << 20
	scan := 3 * target
	footer := taskresource.PreImportV3Metadata(Params.DataCoordCfg.ImportParquetFooterMaxSize.GetAsInt64()).Memory
	for _, tc := range []struct {
		name   string
		paths  []string
		backup bool
		want   taskcommon.Resource
	}{
		{"parquet", []string{"a.parquet", "b.parquet"}, false, taskcommon.Resource{CPU: 1, Memory: footer}},
		{"numpy", []string{"a.npy"}, false, taskcommon.Resource{CPU: 1, Memory: taskresource.PreImportV3Metadata(0).Memory}},
		{"backup", []string{"prefix/"}, true, taskcommon.Resource{CPU: 1, Memory: taskresource.PreImportV3Metadata(0).Memory}},
		{"mixed", []string{"a.parquet", "b.csv"}, false, taskcommon.Resource{CPU: 2, Memory: scan}},
		{"scan", []string{"a.json"}, false, taskcommon.Resource{CPU: 2, Memory: scan}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job := &Job{ImportJob: &datapb.ImportJob{JobID: 1}}
			if tc.backup {
				job.Options = []*commonpb.KeyValuePair{{Key: importutilv2.BackupFlag, Value: "true"}}
			}
			var stats []*datapb.ImportV3FileStats
			for i, path := range tc.paths {
				job.Files = append(job.Files, &internalpb.ImportFile{Id: int64(i + 1), Paths: []string{path}})
				stats = append(stats, &datapb.ImportV3FileStats{FileId: int64(i + 1)})
			}
			im := &Meta{Jobs: map[int64]ImportJob{1: job}}
			task := newPreImportTaskV3(&datapb.PreImportTaskV3{JobId: 1, TaskId: 2, FileStats: stats, SegmentTargetBytes: target}, im)
			assert.Equal(t, tc.want, task.GetTaskResource())
			for _, file := range stats {
				file.TotalMemorySize = 100 << 20
			}
			assert.Equal(t, tc.want, task.GetTaskResource(), "retry")
			for _, file := range stats {
				file.FileSize = 8 << 20
			}
			assert.EqualValues(t, int64(len(stats))*(8<<20), task.ioBasis())
			assert.EqualValues(t, 192<<20, task.GetTaskResource().Memory)
			assert.EqualValues(t, 1, task.GetTaskSlot())
		})
	}
}

func TestPreImportV3FooterReservation(t *testing.T) {
	paramtable.Init()
	limit := &Params.DataCoordCfg.ImportParquetFooterMaxSize
	defer limit.SwapTempValue(limit.SwapTempValue("50331648"))
	job := &Job{ImportJob: &datapb.ImportJob{JobID: 1}}
	im := &Meta{Jobs: map[int64]ImportJob{1: job}}
	task := newPreImportTaskV3(&datapb.PreImportTaskV3{
		JobId: 1, SegmentTargetBytes: 128 << 20, FileStats: []*datapb.ImportV3FileStats{{FileId: 1}},
	}, im)
	assert.EqualValues(t, 384<<20, task.GetTaskResource().Memory, "unresolved input requires a scan")
	job.Files = []*internalpb.ImportFile{{Id: 1, Paths: []string{"a.parquet"}}}
	assert.EqualValues(t, 192<<20, task.GetTaskResource().Memory)
	clone := task.Clone().(*preImportV3Task)
	assert.Same(t, task.mode.Load(), clone.mode.Load())
	task.setV3FileStats([]*datapb.ImportV3FileStats{{FileId: 2}})
	assert.EqualValues(t, 384<<20, task.GetTaskResource().Memory)
	assert.EqualValues(t, 192<<20, clone.GetTaskResource().Memory)
	for _, invalid := range []string{"0", "-1"} {
		limit.SwapTempValue(invalid)
		assert.EqualValues(t, 192<<20, clone.GetTaskResource().Memory)
	}
	limit.SwapTempValue("9223372036854775807")
	assert.EqualValues(t, math.MaxInt64, clone.GetTaskResource().Memory)
}
