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
	"sync"
	"time"

	"github.com/milvus-io/milvus/internal/datacoord/copysegment"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

// snapshotExportChecker advances jobs and reclaims metadata after writers drain.
// Object-store preparation and publication stay in the per-job executor.
type snapshotExportChecker struct {
	manager                *SnapshotExportManager
	legacyCleanupDeadlines sync.Map // map[int64]uint64
	nowFn                  func() time.Time
}

func (c *snapshotExportChecker) now() time.Time {
	if c.nowFn != nil {
		return c.nowFn()
	}
	return time.Now()
}

func (c *snapshotExportChecker) run() {
	m := c.manager
	defer m.wg.Done()
	ticker := time.NewTicker(snapshotExportReconcileInterval)
	defer ticker.Stop()
	c.check()
	for {
		select {
		case <-m.ctx.Done():
			return
		case <-m.wakeCh:
			c.check()
		case <-ticker.C:
			c.check()
		}
	}
}

func (c *snapshotExportChecker) check() {
	m := c.manager
	jobs := m.meta.GetJobs()
	nowTime := c.now()
	now := uint64(nowTime.UnixMilli())
	for _, job := range jobs {
		if isSnapshotExportTerminal(job.record.GetState()) {
			m.clearPublicationBackoff(job.record.GetJobId())
			_, drained := m.inspector.drained.Load(job.record.GetJobId())
			if drained || len(job.copyTasks)+len(job.retiredTasks) == 0 {
				c.recycleJob(job, uint64(c.now().UnixMilli()))
			}
			continue
		}
		if job.record.GetState() == datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing {
			if pubDeadline := snapshotExportPublicationDeadline(job); pubDeadline != 0 && now >= pubDeadline {
				m.tryFailPublishingJob(job.record.GetJobId(), "snapshot export metadata publication timed out")
			}
		} else if job.record.GetDeadlineTime() != 0 && now >= job.record.GetDeadlineTime() {
			// Persist the timeout transition before canceling the worker. If the
			// worker has already entered Publishing, tryFailJob observes that state
			// under the job lock and leaves publication running.
			m.tryFailJob(job.record.GetJobId(), "snapshot export job timed out")
		}
	}

	maxConcurrent := Params.DataCoordCfg.SnapshotExportMaxConcurrentJobs.GetAsInt()
	if maxConcurrent <= 0 {
		maxConcurrent = 1
	}
	// Prioritize already-advancing jobs (Publishing, then Executing) ahead of
	// Pending jobs so recovery or lowering exportMaxConcurrentJobs drains
	// in-flight work before admitting new jobs.
	activeJobs := m.meta.GetJobs()
	for _, state := range []datapb.ExportSnapshotJobState{
		datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing,
		datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting,
		datapb.ExportSnapshotJobState_ExportSnapshotJobPending,
	} {
		for _, job := range activeJobs {
			if job.record.GetState() != state {
				continue
			}
			if state == datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing {
				if pubDeadline := snapshotExportPublicationDeadline(job); pubDeadline != 0 && now >= pubDeadline {
					continue
				}
				if m.isPublicationBackedOff(job.record.GetJobId(), nowTime) {
					continue
				}
			} else if job.record.GetDeadlineTime() != 0 && now >= job.record.GetDeadlineTime() {
				continue
			}
			m.tryStartJob(job.record.GetJobId(), maxConcurrent)
		}
	}
}

func (c *snapshotExportChecker) legacyCleanupTime(job *snapshotExportJobView, observedExpireAt int64) uint64 {
	retention := max(0, Params.DataCoordCfg.SnapshotExportJobRetention.GetAsDuration(time.Second))
	retentionMs := uint64(retention.Milliseconds())
	base := job.record.GetEndTime()
	if job.record.GetPinId() == 0 {
		return base + retentionMs
	}
	jobID := job.record.GetJobId()
	if cached, ok := c.legacyCleanupDeadlines.Load(jobID); ok {
		return cached.(uint64)
	}
	if observedExpireAt > 0 {
		base = max(base, uint64(observedExpireAt))
	} else {
		base = max(base, uint64(c.now().UnixMilli()))
	}
	deadline := base + retentionMs
	actual, _ := c.legacyCleanupDeadlines.LoadOrStore(jobID, deadline)
	return actual.(uint64)
}

func (c *snapshotExportChecker) recycleJob(job *snapshotExportJobView, now uint64) {
	m := c.manager
	if m.isRunning(job.record.GetJobId()) {
		return
	}
	// Worker assignments are durable cleanup obligations, independent of slots.
	for _, tasks := range [][]*datapb.SnapshotExportCopyTask{job.copyTasks, job.retiredTasks} {
		for _, task := range tasks {
			if task.GetNodeId() != 0 {
				return
			}
		}
	}
	if job.record.GetExternalSpec() != "" {
		ctx, cancel := context.WithTimeout(m.ctx, snapshotPinCleanupTimeout)
		_, _, err := m.meta.UpdateJob(ctx, job.record.GetJobId(), func(latest *snapshotExportJobView) (bool, error) {
			if !isSnapshotExportTerminal(latest.record.GetState()) || latest.record.GetExternalSpec() == "" {
				return true, nil
			}
			latest.record.ExternalSpec = ""
			latest.record.CopyRequest = nil
			return false, nil
		})
		cancel()
		if err != nil {
			mlog.RatedWarn(m.ctx, 1, "failed to clear terminal snapshot export credentials",
				mlog.FieldJobID(job.record.GetJobId()),
				mlog.Err(err))
		}
		return
	}
	pinID := job.record.GetPinId()
	var observedExpireAt int64
	if pinID != 0 && job.record.GetCleanupTime() == 0 && m.snapshotManager != nil && m.snapshotManager.snapshotMeta != nil {
		var pinPresent bool
		observedExpireAt, pinPresent = m.snapshotManager.snapshotMeta.PinExpireAtMs(pinID)
		if pinPresent {
			ctx, cancel := context.WithTimeout(m.ctx, snapshotPinCleanupTimeout)
			updated, _, err := m.meta.UpdateJob(ctx, job.record.GetJobId(), func(latest *snapshotExportJobView) (bool, error) {
				if latest.record.GetCleanupTime() != 0 || latest.record.GetPinId() == 0 {
					return true, nil
				}
				if m.hasActivePin(latest.record.GetPinId()) {
					latest.record.CleanupTime = m.cleanupTime(uint64(time.Now().UnixMilli()), latest.record.GetPinId())
				} else {
					latest.record.CleanupTime = c.legacyCleanupTime(latest, observedExpireAt)
				}
				return false, nil
			})
			cancel()
			if err != nil {
				if m.hasActivePin(pinID) {
					mlog.RatedWarn(m.ctx, 1, "failed to persist legacy snapshot export cleanup deadline before unpin",
						mlog.FieldJobID(job.record.GetJobId()),
						mlog.Int64("pinID", pinID),
						mlog.Err(err))
					return
				}
				mlog.RatedWarn(m.ctx, 1, "failed to persist legacy expired snapshot export cleanup deadline, continuing GC",
					mlog.FieldJobID(job.record.GetJobId()),
					mlog.Int64("pinID", pinID),
					mlog.Err(err))
				pinID = 0
			} else {
				job = updated
				c.legacyCleanupDeadlines.Delete(job.record.GetJobId())
			}
		}
	}
	if pinID != 0 {
		ctx, cancel := context.WithTimeout(m.ctx, snapshotPinCleanupTimeout)
		collID, snapshotName, remaining, err := m.snapshotManager.snapshotMeta.UnpinSnapshot(ctx, pinID)
		cancel()
		if err != nil {
			if m.hasActivePin(pinID) {
				mlog.RatedWarn(m.ctx, 1, "failed to release terminal snapshot export pin",
					mlog.FieldJobID(job.record.GetJobId()),
					mlog.Int64("pinID", pinID),
					mlog.Err(err))
				return
			}
			mlog.RatedWarn(m.ctx, 1, "failed to release expired or missing terminal snapshot export pin, continuing GC",
				mlog.FieldJobID(job.record.GetJobId()),
				mlog.Int64("pinID", pinID),
				mlog.Err(err))
		} else {
			if snapshotName != "" {
				copysegment.SetSnapshotActivePinsGauge(collID, snapshotName, remaining)
			}
			ctx, cancel = context.WithTimeout(m.ctx, snapshotPinCleanupTimeout)
			_, _, err = m.meta.UpdateJob(ctx, job.record.GetJobId(), func(latest *snapshotExportJobView) (bool, error) {
				if latest.record.GetPinId() == 0 {
					return true, nil
				}
				latest.record.PinId = 0
				latest.record.CleanupTime = m.cleanupTime(uint64(time.Now().UnixMilli()), 0)
				return false, nil
			})
			cancel()
			if err == nil {
				c.legacyCleanupDeadlines.Delete(job.record.GetJobId())
				return
			}
			mlog.RatedWarn(m.ctx, 1, "failed to clear terminal snapshot export pin",
				mlog.FieldJobID(job.record.GetJobId()),
				mlog.Err(err))
			if snapshotName != "" {
				return
			}
		}
	}

	// An inactive pin must not require a successful PUT before DELETE under NOSPACE.
	cleanupTime := job.record.GetCleanupTime()
	if cleanupTime == 0 {
		if job.record.GetEndTime() == 0 {
			return
		}
		cleanupTime = c.legacyCleanupTime(job, observedExpireAt)
	}
	if now < cleanupTime {
		return
	}
	ctx, cancel := context.WithTimeout(m.ctx, snapshotPinCleanupTimeout)
	defer cancel()
	if err := m.meta.DropJob(ctx, job.record.GetJobId()); err != nil {
		mlog.RatedWarn(m.ctx, 1, "failed to remove expired snapshot export job",
			mlog.FieldJobID(job.record.GetJobId()),
			mlog.Err(err))
	} else {
		c.legacyCleanupDeadlines.Delete(job.record.GetJobId())
		m.inspector.drained.Delete(job.record.GetJobId())
	}
}
