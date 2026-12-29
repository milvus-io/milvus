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

package copysegment

import (
	"context"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const maxAbandonedIndexPrefixes = 64

// Allow both the worker's session lease and importv2.copyCleanupTimeout
// to expire before redispatching after an ambiguous Drop.
func ambiguousDropCooldownDuration() time.Duration {
	sessionTTL := time.Duration(paramtable.Get().CommonCfg.SessionTTL.GetAsInt64()) * time.Second
	return max(30*time.Second, sessionTTL) + 5*time.Second
}

func isForwardRetryRestore(job CopySegmentJob) bool {
	return job != nil && job.GetCreatesCollection()
}

// The worker publishes Failed only after all copy goroutines have exited.
// Remove that attempt before rescheduling, so its late cleanup cannot delete
// files written by the next attempt. Never redispatch an admitted result: its
// files may already be referenced by partially installed segment metadata.
func (t *Task) retryFailedCopy(cluster session.Cluster, reason string) {
	if t.GetCleanupRequired() {
		t.markTaskAndJobFailed("copy worker failed after result installation was admitted; manual intervention required: " + reason)
		return
	}
	t.dropAndReset(cluster, reason)
}

func (t *Task) dropAndReset(cluster session.Cluster, reason string) {
	err := t.dropAttempt(cluster)
	if err != nil && !isCopyTaskLostOnWorker(err) {
		mlog.Warn(t.Ctx, "retrying failed copy worker removal", mlog.FieldTaskID(t.GetTaskId()), mlog.Err(err))
		return
	}
	t.resetLostAttempt(reason, err != nil)
}

// Do not revive a task failed concurrently by the job checker.
func (t *Task) resetLostAttempt(reason string, ambiguous bool) {
	if ambiguous {
		t.retryNotBefore = time.Now().Add(ambiguousDropCooldownDuration())
	} else {
		t.retryNotBefore = time.Time{}
	}
	if err := t.CopyMeta.UpdateTask(t.Ctx, t.GetTaskId(), func(current CopySegmentTask) {
		task := current.(*Task).Task.Load()
		if task.GetState() == datapb.CopySegmentTaskState_CopySegmentTaskInProgress && !task.GetCleanupRequired() {
			task.State = datapb.CopySegmentTaskState_CopySegmentTaskPending
			task.NodeId, task.Reason = meta.NullNodeID, reason
			if !ambiguous {
				task.CleanupPrefixes = slices.DeleteFunc(task.CleanupPrefixes, func(prefix string) bool { return t.attemptIndexPrefixes[prefix] })
			}
		}
	}); err != nil {
		mlog.Warn(t.Ctx, "retrying copy task rescheduling", mlog.FieldTaskID(t.GetTaskId()), mlog.Err(err))
		return
	}
	t.prewarmJobSnapshot()
}

// dropAttempt always addresses the worker and generation of the same assignment.
func (t *Task) dropAttempt(cluster session.Cluster) error {
	attempt := t.Task.Load()
	return cluster.DropCopySegmentAttempt(attempt.GetNodeId(), &datapb.DropCopySegmentRequest{
		TaskID: attempt.GetTaskId(), TaskVersion: attempt.GetTaskVersion(),
	})
}

// Only coordinator-planned build directories are disposable between attempts.
// A segment-rooted index is a child of the deterministic insert_log prefix.
// Match relative to the configured root, which can itself contain layout names.
func (t *Task) pruneAbandonedIndexes(ctx context.Context, root string) error {
	if len(t.GetCleanupPrefixes()) <= maxAbandonedIndexPrefixes {
		return nil
	}
	abandoned := make(map[string]bool)
	root = path.Clean(root)
	for _, prefix := range t.GetCleanupPrefixes() {
		if path.Clean(prefix)+"/" != prefix {
			continue
		}
		relative := strings.TrimSuffix(prefix, "/")
		if root != "." {
			var ok bool
			relative, ok = strings.CutPrefix(relative, strings.TrimSuffix(root, "/")+"/")
			if !ok {
				continue
			}
		}
		parts := strings.Split(relative, "/")
		switch {
		case len(parts) == 5 && parts[0] == common.SegmentIndexV0Path,
			len(parts) == 6 && parts[0] == common.SegmentIndexV1Path,
			len(parts) == 7 && parts[0] == common.SegmentInsertLogPath && parts[4] == "_index":
			abandoned[prefix] = true
		}
	}
	if len(abandoned) <= maxAbandonedIndexPrefixes {
		return nil
	}
	// This runs under attemptMu on Pending, after any cooldown, before
	// persisting new build paths. Failed deletion or save retries the same set.
	for prefix := range abandoned {
		if err := t.Meta.ChunkManager.RemoveWithPrefix(ctx, prefix); err != nil && !IsAbsentLocalPrefix(t.Meta.ChunkManager, prefix, err) {
			return err
		}
	}
	return t.CopyMeta.UpdateTask(ctx, t.GetTaskId(), func(current CopySegmentTask) {
		task := current.(*Task).Task.Load()
		task.CleanupPrefixes = slices.DeleteFunc(task.CleanupPrefixes, func(prefix string) bool { return abandoned[prefix] })
	})
}
