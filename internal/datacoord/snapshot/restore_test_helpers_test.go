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

package snapshot

import (
	"context"
	"testing"

	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/compaction"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/copysegment"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	dctask "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

type (
	restoreHandlerTarget struct{ meta.Handler }
	restoreTestMeta      struct {
		*meta.Meta
		compactionTaskMeta *ctask.CompactionTaskMeta
		snapshotMeta       *SnapshotMeta
		indexMeta          *index.IndexMeta
	}
)

func (m *restoreTestMeta) SaveCompactionTask(ctx context.Context, task *datapb.CompactionTask) error {
	return m.compactionTaskMeta.SaveCompactionTask(ctx, task)
}

func (m *restoreTestMeta) GetCompactionTasksByTriggerIDWithContext(_ context.Context, id int64) []*datapb.CompactionTask {
	return m.compactionTaskMeta.GetCompactionTasksByTriggerID(id)
}

func newRestoreCopyTestMeta(t *testing.T, task *copysegment.Task) (copysegment.CopySegmentMeta, *restoreTestMeta) {
	copies, m := copysegment.NewCopySegmentTaskTestMeta(t, task)
	return copies, &restoreTestMeta{Meta: m}
}

type restoreCollectionPublisher interface {
	CompleteRestoreCollection(context.Context, int64) error
	IsCollectionDropped(context.Context, int64) (bool, error)
}

func newRestoreTestChecker(ctx context.Context, m *restoreTestMeta, copies copysegment.CopySegmentMeta, alloc allocator.Allocator, scheduler copysegment.RestoreCompactionScheduler, restorer restoreCollectionPublisher) *copysegment.Checker {
	c := copysegment.NewCopySegmentChecker(ctx, m.Meta, nil, alloc, copies).(*copysegment.Checker)
	c.Compactions, c.CollectionRestorer, c.CompactionTasks, c.SnapshotSource = scheduler, restorer, m, m.snapshotMeta
	return c
}

func newRestoreL0Task(task *datapb.CompactionTask, alloc allocator.Allocator, m *restoreTestMeta) *ctask.L0CompactionTask {
	if m == nil {
		return ctask.NewL0CompactionTask(task, alloc, nil, nil)
	}
	return ctask.NewL0CompactionTask(task, alloc, m.Meta, m.compactionTaskMeta)
}

func newRestoreInspector(m *restoreTestMeta, alloc allocator.Allocator, handler meta.Handler, scheduler dctask.GlobalScheduler, analyzeScheduler dctask.GlobalScheduler, ievm index.IndexEngineVersionManager) *compaction.Inspector {
	if m == nil {
		return compaction.NewCompactionInspector(nil, nil, nil, nil, nil, nil, nil, alloc, handler, scheduler, analyzeScheduler, ievm)
	}
	return compaction.NewCompactionInspector(m.Meta, m.compactionTaskMeta, m.indexMeta, nil, nil, nil, nil, alloc, handler, scheduler, analyzeScheduler, ievm)
}

func newRestoreInspectorWithJobs(m *restoreTestMeta, jobs copysegment.CopySegmentMeta) *compaction.Inspector {
	c := newRestoreInspector(m, nil, nil, nil, nil, nil)
	c.LookupRestoreJob = func(ctx context.Context, id int64) *datapb.CopySegmentJob {
		j := jobs.GetJob(ctx, id)
		if j == nil {
			return nil
		}
		return j.(*copysegment.Job).CopySegmentJob
	}
	return c
}

func (m *restoreTestMeta) GetCompactionTasksByTriggerID(id int64) []*datapb.CompactionTask {
	return m.compactionTaskMeta.GetCompactionTasksByTriggerID(id)
}
