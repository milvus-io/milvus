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
	"sync"
	"time"

	"github.com/samber/lo"
	"golang.org/x/time/rate"

	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	importcommon "github.com/milvus-io/milvus/internal/util/importutilv2/common"
	"github.com/milvus-io/milvus/internal/util/importutilv2/lance"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// NeedsLanceSplit reports whether the V3 checker still has to replace a Lance
// dataset directory with row ranges. Replicated ID ranges must wait for this
// step because their positions refer to the split files.
func NeedsLanceSplit(job ImportJob) bool {
	return job != nil && job.GetState() == internalpb.ImportJobState_Pending && isV3Job(job) &&
		importutilv2.IsLanceUnsplit(job.GetFiles(), job.GetOptions())
}

func isLanceJob(job ImportJob) bool {
	files := job.GetFiles()
	return len(files) > 0 && (files[0].GetLanceSource() != nil || importutilv2.IsLanceUnsplit(files, job.GetOptions()))
}

// externalRetryWindow is how long an external source that cannot be read is tried
// again before its job fails: a wrong endpoint answers like an outage, and a job
// has no timeout unless its request sets one. One attempt can take minutes when the
// source stops answering after the first check.
//
// Milvus's own storage has no such limit. If a cluster of a CDC topology gave up
// during an outage of its storage, the other clusters would import the rows and this
// one would not. Such clusters refuse external sources.
var externalRetryWindow = time.Minute

// splitLanceJob replaces the dataset directory of a Pending Lance job with the
// import files the dataset is split into, or fails the job with the reason why the
// dataset cannot be split. A job that left Pending meanwhile is left as it is. When
// DataCoord itself fails, the next checker tick splits the job again.
func splitLanceJob(ctx context.Context, cm storage.ChunkManager, alloc allocator.Allocator, importMeta ImportMeta, job ImportJob) {
	log := mlog.With(mlog.FieldJobID(job.GetJobID()))
	split, splitErr := splitLanceDataset(ctx, cm, job)
	if ctx.Err() != nil {
		return // The job ended, or this checker is closing.
	}
	var files []*internalpb.ImportFile
	if splitErr != nil {
		log.Warn(ctx, "failed to split lance dataset, failing the job", mlog.Err(splitErr))
	} else {
		id, _, err := alloc.AllocN(int64(len(split.Ranges)))
		if err != nil {
			log.Warn(ctx, "failed to allocate lance import file IDs, will split again", mlog.Err(err))
			return
		}
		files = make([]*internalpb.ImportFile, len(split.Ranges))
		for i, r := range split.Ranges {
			files[i] = &internalpb.ImportFile{
				Id:          id + int64(i),
				LanceSource: &internalpb.LanceImportSource{RowBegin: r.Begin, RowEnd: r.End},
			}
		}
	}
	if err := importMeta.UpdateJob(ctx, job.GetJobID(), func(current ImportJob) {
		if !NeedsLanceSplit(current) {
			return
		}
		if splitErr != nil {
			UpdateJobState(internalpb.ImportJobState_Failed)(current)
			UpdateJobReason(splitErr.Error())(current)
			return
		}
		// The entire job is one catalog value. Publish both paths once, in
		// the same update as the ranges that refer to this particular manifest.
		j := current.(*Job)
		j.LancePaths = &internalpb.LanceImportSourcePaths{
			DatasetPath:         split.DatasetPath,
			ExploreManifestPath: split.ExploreManifestPath,
		}
		j.Files = files
	}); err != nil {
		log.Warn(ctx, "failed to persist the split of a lance dataset, will split again", mlog.Err(err))
	}
}

func splitLanceDataset(ctx context.Context, cm storage.ChunkManager, job ImportJob) (*lance.SplitResult, error) {
	version, external, err := importutilv2.GetLanceOptions(job.GetOptions())
	if err != nil {
		return nil, err
	}
	var split *lance.SplitResult
	start := time.Now()
	err = retry.Do(ctx, func() error {
		sourceCM, err := importutilv2.NewSourceChunkManager(ctx, job.GetOptions(), cm)
		if err != nil {
			return err
		}
		split, err = lance.Split(ctx, cm, sourceCM, job.GetSchema(), job.GetFiles()[0].GetPaths()[0], version, job.GetJobID(),
			meta.CreateStorageConfig(), external)
		return err
	}, retry.AttemptAlways(), retry.MaxSleepTime(10*time.Second), retry.RetryErr(func(err error) bool {
		return !importcommon.IsTerminalImportV3Err(err) && (external == nil || time.Since(start) < externalRetryWindow)
	}))
	return split, err
}

// Only Reshard reads the source. The job and PreImport requests keep just
// the row bounds, even after dispatch and retries.
func fileForReshard(job ImportJob, file *internalpb.ImportFile) *internalpb.ImportFile {
	paths := job.GetLancePaths()
	if paths == nil || file.GetLanceSource() == nil {
		return file
	}
	out := typeutil.Clone(file)
	out.LanceSource.DatasetPath = paths.GetDatasetPath()
	out.LanceSource.ExploreManifestPath = paths.GetExploreManifestPath()
	return out
}

// removeLanceManifests removes the explore manifests of a Lance job. It runs
// at job GC, after all tasks have stopped reading the manifest. Each split
// attempt writes to a separate directory under this job's prefix.
func removeLanceManifests(ctx context.Context, cm storage.ChunkManager, job ImportJob) error {
	if !isLanceJob(job) {
		return nil
	}
	return lance.RemoveExploreDir(ctx, cm, job.GetJobID())
}

// Keep source I/O off the checker workers. Limit how many datasets can
// occupy a reader while waiting for an unavailable source.
const maxConcurrentLanceSplits = 4

type lanceSplits struct {
	mu      sync.Mutex
	running map[int64]context.CancelFunc
	wg      sync.WaitGroup
	closed  bool
}

// Split a dataset only once at a time. The checker retries jobs that had
// no slot on the next tick. Each split ends with the checker or its job.
func (p *lanceSplits) start(jc *importV3JobContext) {
	ctx, job := jc.ctx, jc.job
	p.mu.Lock()
	defer p.mu.Unlock()
	jobID := job.GetJobID()
	if p.closed || p.running[jobID] != nil {
		return
	}
	if len(p.running) >= maxConcurrentLanceSplits {
		mlog.RatedInfo(ctx, rate.Every(time.Minute), "waiting for a free Lance split slot",
			mlog.FieldJobID(jobID), mlog.Int64s("splitting", lo.Keys(p.running)))
		return
	}
	var cancel context.CancelFunc
	if job.GetTimeoutTs() != 0 {
		deadline, _ := tsoutil.ParseTS(job.GetTimeoutTs())
		ctx, cancel = context.WithDeadline(ctx, deadline)
	} else {
		ctx, cancel = context.WithCancel(ctx)
	}
	if p.running == nil {
		p.running = make(map[int64]context.CancelFunc)
	}
	p.running[jobID] = cancel
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		defer func() {
			cancel()
			p.mu.Lock()
			delete(p.running, jobID)
			p.mu.Unlock()
		}()
		splitLanceJob(ctx, jc.meta.ChunkManager, jc.alloc, jc.importMeta, job)
	}()
}

// cancelInactive is called each checker tick, including for jobs whose channels
// are not ready. A terminal job must not keep doing I/O.
func (p *lanceSplits) cancelInactive(ctx context.Context, importMeta ImportMeta) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for id, cancel := range p.running {
		if !NeedsLanceSplit(importMeta.GetJob(ctx, id)) {
			cancel()
		}
	}
}

// Wait for the active splits before releasing the checker.
func (p *lanceSplits) close() {
	p.mu.Lock()
	p.closed = true
	for _, cancel := range p.running {
		cancel()
	}
	p.mu.Unlock()
	p.wg.Wait()
}
