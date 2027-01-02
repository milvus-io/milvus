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
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

// BatchSnapshotChecker schedules recovered jobs and recycles terminal checkpoints.
type BatchSnapshotChecker struct {
	manager *BatchSnapshotManager
}

func (c *BatchSnapshotChecker) run() {
	m := c.manager
	defer m.wg.Done()
	type finishedJob struct {
		id  int64
		err error
	}
	running := make(map[int64]bool)
	failCount := make(map[int64]int)
	nextRetry := make(map[int64]time.Time)
	finished := make(chan finishedJob)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		nowTime := time.Now()
		m.mu.RLock()
		jobs := make([]*datapb.BatchSnapshotJob, 0, len(m.jobs))
		for _, job := range m.jobs {
			jobs = append(jobs, job)
		}
		m.mu.RUnlock()
		for _, job := range jobs {
			if running[job.JobId] {
				continue
			}
			if IsPreBroadcastBatchJob(job) {
				// Pre-broadcast barrier waiting for WAL ack callback. If the
				// broadcast never completed before deadline, fail the reservation
				// under the per-job transition lock so it can never overwrite a
				// concurrent WAL ack activation.
				now := uint64(nowTime.UnixMilli())
				if job.DeadlineTime > 0 && now >= job.DeadlineTime {
					if err := m.ExpirePreBroadcastJob(m.ctx, job.JobId, now, "timed out waiting for batch snapshot WAL broadcast"); err != nil && m.ctx.Err() == nil {
						mlog.Warn(m.ctx, "failed to expire pre-broadcast batch snapshot job", mlog.FieldJobID(job.JobId), mlog.Err(err))
					}
				}
			} else if job.State == batchPending || job.State == batchExecuting {
				if retryAt, ok := nextRetry[job.JobId]; ok && nowTime.Before(retryAt) {
					continue
				}
				running[job.JobId] = true
				m.wg.Add(1)
				go func(id int64) {
					defer m.wg.Done()
					err := m.execute(m.GetJob(id))
					if err != nil && !errors.Is(err, broadcast.ErrNotPrimary) && m.ctx.Err() == nil {
						mlog.Warn(m.ctx, "batch snapshot checkpoint failed", mlog.FieldJobID(id), mlog.Err(err))
					}
					select {
					case finished <- finishedJob{id: id, err: err}:
					case <-m.ctx.Done():
					}
				}(job.JobId)
			} else if time.Since(time.UnixMilli(int64(job.EndTime))) > Params.DataCoordCfg.SnapshotBatchCreateJobRetention.GetAsDuration(time.Second) {
				delete(failCount, job.JobId)
				delete(nextRetry, job.JobId)
				if err := m.drop(m.ctx, job.JobId); err != nil {
					mlog.Warn(m.ctx, "failed to recycle batch snapshot job", mlog.FieldJobID(job.JobId), mlog.Err(err))
				}
			}
		}
		select {
		case <-m.ctx.Done():
			return
		case res := <-finished:
			delete(running, res.id)
			if res.err != nil {
				failCount[res.id]++
				shift := min(failCount[res.id]-1, 6)
				backoff := min(5*time.Second, 100*time.Millisecond<<shift)
				nextRetry[res.id] = time.Now().Add(backoff)
			} else {
				delete(failCount, res.id)
				delete(nextRetry, res.id)
			}
		case <-ticker.C:
		case <-m.wake:
		}
	}
}
