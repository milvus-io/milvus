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
	"time"

	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	importcommon "github.com/milvus-io/milvus/internal/util/importutilv2/common"
	"github.com/milvus-io/milvus/internal/util/importutilv2/lance"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
)

// A Lance job starts with one import file, the dataset directory. In Pending,
// DataCoord explores the pinned version once and replaces that file with one
// import file per range of rows, before any task exists. From there on the dataset
// is a set of files like any other import: they are packed into tasks, counted and
// given ID ranges one by one.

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
	sources, splitErr := splitLanceDataset(ctx, cm, job)
	if ctx.Err() != nil {
		return // The job ended, or this checker is closing.
	}
	var files []*internalpb.ImportFile
	if splitErr != nil {
		log.Warn(ctx, "failed to split lance dataset, failing the job", mlog.Err(splitErr))
	} else {
		id, _, err := alloc.AllocN(int64(len(sources)))
		if err != nil {
			log.Warn(ctx, "failed to allocate lance import file IDs, will split again", mlog.Err(err))
			return
		}
		for i, source := range sources {
			files = append(files, &internalpb.ImportFile{Id: id + int64(i), LanceSource: source})
		}
	}
	if err := importMeta.UpdateJob(ctx, job.GetJobID(), func(current ImportJob) {
		if !needsPreparation(current) {
			return
		}
		if splitErr != nil {
			UpdateJobState(internalpb.ImportJobState_Failed)(current)
			UpdateJobReason(splitErr.Error())(current)
			return
		}
		current.(*Job).Files = files
	}); err != nil {
		log.Warn(ctx, "failed to persist the split of a lance dataset, will split again", mlog.Err(err))
	}
}

func splitLanceDataset(ctx context.Context, cm storage.ChunkManager, job ImportJob) ([]*internalpb.LanceImportSource, error) {
	version, err := importutilv2.GetLanceVersion(job.GetOptions())
	if err != nil {
		return nil, err
	}
	external, err := importutilv2.LanceExternalSource(job.GetOptions())
	if err != nil {
		return nil, err
	}
	var sources []*internalpb.LanceImportSource
	start := time.Now()
	err = retry.Do(ctx, func() error {
		sourceCM, err := importutilv2.NewSourceChunkManager(ctx, job.GetOptions(), cm)
		if err != nil {
			return err
		}
		sources, err = lance.Split(ctx, cm, sourceCM, job.GetSchema(), job.GetFiles()[0].GetPaths()[0], version, job.GetJobID(),
			meta.CreateStorageConfig(), external)
		return err
	}, retry.AttemptAlways(), retry.MaxSleepTime(10*time.Second), retry.RetryErr(func(err error) bool {
		return !importcommon.IsTerminalImportV3Err(err) && (external == nil || time.Since(start) < externalRetryWindow)
	}))
	return sources, err
}

// removeLanceManifests removes the explore manifests of a Lance job. It runs
// when the job itself is removed, after its retention: by then no task reads
// them, and an attempt to split that outlived the job has ended. Every attempt
// wrote below the same directory, so an interrupted one leaves nothing behind.
func removeLanceManifests(ctx context.Context, cm storage.ChunkManager, job ImportJob) error {
	if !isLanceJob(job) {
		return nil
	}
	return lance.RemoveExploreDir(ctx, cm, job.GetJobID())
}
