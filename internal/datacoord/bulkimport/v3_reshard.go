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
	"sort"
	"time"

	"github.com/samber/lo"

	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	importv3pb "github.com/milvus-io/milvus/pkg/v3/proto/importv3pb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// maxFilesPerReshardTask caps how many source files a single ReshardTask packs
// so large multi-thousand-segment snapshots keep per-task RPC payloads and
// scope bitmap pools bounded.
const maxFilesPerReshardTask = 1024

// createReshardTasks groups the not-yet-covered source files and creates one
// ReshardTask per group, then advances the job to Resharding. The create-then-
// transition order matters: the tasks are persisted before the job state write
// so a crash in between replays cleanly.
func createReshardTasks(jc *importV3JobContext) error {
	job := jc.job
	// Planning only validates that the schema yields a sort order; dispatch
	// re-derives it from the frozen job schema.
	if _, err := importutilv2.SortFieldIDs(job.GetSchema()); err != nil {
		return err
	}

	var (
		files       []*internalpb.ImportFile
		sizesByFile map[int64]sourceSizes
		rowsByFile  map[int64]int64
		isSnapshot  = importutilv2.IsSnapshotSource(job.GetOptions())
	)
	if isSnapshot {
		var cm storage.ChunkManager
		if jc.meta != nil {
			cm = jc.meta.ChunkManager
		}
		plan, err := resolveJobSnapshotPlan(jc.ctx, job, jc.importMeta, cm)
		if err != nil {
			return err
		}
		files, sizesByFile, rowsByFile = snapshotPlanSources(plan)
	} else {
		files = job.GetFiles()
	}

	covered, err := coveredSourceIDsForFiles(jc, files)
	if err != nil {
		return err
	}
	missingFiles := lo.Filter(files, func(file *internalpb.ImportFile, _ int) bool {
		_, ok := covered[file.GetId()]
		return !ok
	})
	// Nothing to plan when every source already has a task: skip the BFD
	// grouping entirely so a covered-retry only advances the job state.
	var missing [][]reshardSource
	if len(missingFiles) > 0 {
		if !isSnapshot {
			sizesByFile = preImportV3Sizes(jc.importMeta.GetTaskByJob(jc.ctx, job.GetJobID(), WithType(PreImportTaskV3Type)))
		}
		missing, err = groupSourcesWithSizes(jc, missingFiles, sizesByFile, rowsByFile)
		if err != nil {
			return err
		}
	}
	if len(missing) > 0 {
		start, _, err := jc.alloc.AllocN(int64(len(missing)))
		if err != nil {
			return err
		}
		for i, sources := range missing {
			if err := createTask(jc, start+int64(i), sources); err != nil {
				return err
			}
		}
	}
	return jc.transitionTo(internalpb.ImportJobState_Resharding)
}

func snapshotPlanSources(plan *importv3pb.SnapshotImportPlan) ([]*internalpb.ImportFile, map[int64]sourceSizes, map[int64]int64) {
	entries := plan.GetEntries()
	files := make([]*internalpb.ImportFile, len(entries))
	sizes := make(map[int64]sourceSizes, len(entries))
	rows := make(map[int64]int64, len(entries))
	for i, entry := range entries {
		f := entry.GetFile()
		files[i] = f
		sizes[f.GetId()] = sourceSizes{
			packing: entry.GetPackingBytes(),
			decoded: entry.GetDecodedBytes(),
		}
		rows[f.GetId()] = entry.GetNumRows()
	}
	return files, sizes, rows
}

func createTask(jc *importV3JobContext, taskID int64, sources []reshardSource) error {
	job := jc.job
	sourceIDs := lo.Map(sources, func(s reshardSource, _ int) int64 { return s.file.GetId() })
	if _, err := importFragmentSizeBytes(getImportV3Config()); err != nil {
		return err
	}
	target := GetSegmentMaxSize(job, jc.indexMeta)
	decoded := sumDecodedBytes(sources, func(source reshardSource) int64 { return source.decoded })
	var snapshotDeleteBytes int64
	if importutilv2.IsSnapshotSource(job.GetOptions()) {
		snapshotDeleteBytes = calcSnapshotReshardDeleteBytes(sources)
	}
	task := newReshardTask(&datapb.ReshardTask{
		SegmentTargetBytes:  target,
		DecodedBytes:        decoded,
		SnapshotDeleteBytes: snapshotDeleteBytes,
		JobId:               job.GetJobID(),
		TaskId:              taskID,
		CollectionId:        job.GetCollectionID(),
		State:               datapb.ImportTaskStateV2_Pending,
		RunId:               1,
		NodeId:              meta.NullNodeID,
		FileIds:             sourceIDs,
		CreatedTime:         time.Now().Format(time.RFC3339),
	}, jc.importMeta, jc.meta, jc.alloc)
	return jc.importMeta.AddTask(jc.ctx, task)
}

// calcSnapshotReshardDeleteBytes bounds the fixed delete/bitmap memory a
// snapshot ReshardTask needs. Because Reshard reads one file (and, with shared
// L0, one source scope) at a time, peak memory is one DeleteMerger map plus the
// largest single scope's row bitmaps and V2 input descriptors.
func calcSnapshotReshardDeleteBytes(sources []reshardSource) int64 {
	deleteBudget := Params.DataNodeCfg.ImportDeleteBufferSize.GetAsInt64()
	if deleteBudget <= 0 || len(sources) == 0 {
		return 0
	}
	if !importutilv2.SnapshotSourceUsesSharedL0(sources[0].file.GetSnapshotSource()) {
		return deleteBudget
	}
	type scopeKey struct {
		channel     string
		partitionID int64
	}
	type scopeStats struct {
		rows    int64
		v2Files int64
	}
	scopes := make(map[scopeKey]scopeStats)
	for _, s := range sources {
		src := s.file.GetSnapshotSource()
		key := scopeKey{channel: src.GetSourceChannel(), partitionID: src.GetSourcePartitionId()}
		st := scopes[key]
		st.rows = meta.SaturatingAdd(st.rows, max(s.numRows, 0))
		if src.GetV2Reference() != nil {
			st.v2Files++
		}
		scopes[key] = st
	}
	maxBitmap := deleteBudget
	for _, st := range scopes {
		// 1 bit per row * 2x safety factor = rows/4, plus 64 KiB per V2 segment metadata.
		estimated := meta.SaturatingAdd(st.rows/4, meta.SaturatingMul(st.v2Files, 64*1024))
		if estimated > maxBitmap {
			maxBitmap = estimated
		}
	}
	return meta.SaturatingAdd(deleteBudget, maxBitmap)
}

// coveredSourceIDs returns the source file IDs already owned by the job's
// ReshardTasks, validating the task set against the job's file list.
func coveredSourceIDs(jc *importV3JobContext) (map[int64]struct{}, error) {
	return coveredSourceIDsForFiles(jc, jc.job.GetFiles())
}

func coveredSourceIDsForFiles(jc *importV3JobContext, files []*internalpb.ImportFile) (map[int64]struct{}, error) {
	job := jc.job
	tasks := jc.importMeta.GetTaskByJob(jc.ctx, job.GetJobID(), WithType(ReshardTaskType))
	jobFiles := make(map[int64]struct{}, len(files))
	for _, file := range files {
		jobFiles[file.GetId()] = struct{}{}
	}
	covered := make(map[int64]struct{}, len(jobFiles))
	for _, generic := range tasks {
		task, ok := generic.(*reshardTask)
		if !ok {
			return nil, merr.WrapErrDataIntegrityMsg("import v3 reshard task set contains an unexpected task type")
		}
		if task.GetState() == datapb.ImportTaskStateV2_Failed {
			return nil, merr.WrapErrImportSysFailedMsg("import v3 reshard task %d failed: %s", task.GetTaskID(), task.GetReason())
		}
		t := task.task.Load()
		if t.GetCollectionId() != job.GetCollectionID() {
			return nil, merr.WrapErrDataIntegrityMsg("import v3 reshard task identity mismatch")
		}
		if len(t.GetFileIds()) == 0 {
			return nil, merr.WrapErrDataIntegrityMsg("import v3 reshard task has no input file")
		}
		for _, fileID := range t.GetFileIds() {
			if _, ok := jobFiles[fileID]; !ok {
				return nil, merr.WrapErrDataIntegrityMsg("import v3 reshard task contains file %d outside the job", fileID)
			}
			if _, ok := covered[fileID]; ok {
				return nil, merr.WrapErrDataIntegrityMsg("import v3 reshard task set contains duplicate file %d", fileID)
			}
			covered[fileID] = struct{}{}
		}
	}
	return covered, nil
}

type reshardSource struct {
	decoded int64
	file    *internalpb.ImportFile
	size    int64
	numRows int64
}

// groupSources implements stable one-dimensional BFD. ImportFile is the atom:
// no path/file splitting, no backtracking, and an oversized file owns one bin.
// Equal-size files keep their job ordinal; equal-fit bins keep their creation
// ordinal. Only the grouped sources are returned; bin sizes are a transient
// packing detail.
//
// Each destination gets two fragments, subject to MaxSizeInMBPerImportTask.
// PreImport sizes (including metadata estimates and physical bytes) are packing
// hints. Only fully measured decoded sizes also inform admission.
func groupSources(jc *importV3JobContext, files []*internalpb.ImportFile) ([][]reshardSource, error) {
	sizesByFile := preImportV3Sizes(jc.importMeta.GetTaskByJob(jc.ctx, jc.job.GetJobID(), WithType(PreImportTaskV3Type)))
	return groupSourcesWithSizes(jc, files, sizesByFile, nil)
}

func groupSourcesWithSizes(jc *importV3JobContext, files []*internalpb.ImportFile, sizesByFile map[int64]sourceSizes, rowsByFile map[int64]int64) ([][]reshardSource, error) {
	job := jc.job
	sources := make([]reshardSource, 0, len(files))
	for _, file := range files {
		sizes := sizesByFile[file.GetId()]
		sources = append(sources, reshardSource{
			file:    file,
			size:    sizes.packing,
			decoded: sizes.decoded,
			numRows: rowsByFile[file.GetId()],
		})
	}
	sort.SliceStable(sources, func(i, j int) bool {
		return sources[i].size > sources[j].size
	})
	cfg := getImportV3Config()
	fragmentTarget := cfg.fragmentSizeInMB * 1024 * 1024
	threshold := cfg.maxSizeInMBPerImportTask * 1024 * 1024
	target := min(fragmentTarget*int64(len(job.GetVchannels()))*int64(len(job.GetPartitionIDs())*2), threshold)
	if target <= 0 {
		return nil, merr.WrapErrImportSysFailedMsg("import v3 reshard BFD target must be positive")
	}
	type bin struct {
		sources []reshardSource
		size    int64
	}
	bins := make([]bin, 0)
	for _, source := range sources {
		best := -1
		bestRemaining := int64(math.MaxInt64)
		if source.size <= target {
			for i := range bins {
				if len(bins[i].sources) >= maxFilesPerReshardTask {
					continue
				}
				remaining := target - bins[i].size - source.size
				if remaining >= 0 && remaining < bestRemaining {
					best, bestRemaining = i, remaining
				}
			}
		}
		if best < 0 {
			bins = append(bins, bin{sources: []reshardSource{source}, size: source.size})
			continue
		}
		bins[best].sources = append(bins[best].sources, source)
		bins[best].size += source.size
	}
	return lo.Map(bins, func(b bin, _ int) []reshardSource { return b.sources }), nil
}
