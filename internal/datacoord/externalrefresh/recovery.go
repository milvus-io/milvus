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

package externalrefresh

import (
	"context"

	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

func abortFrozenRefreshJob(ctx context.Context, mt *meta.Meta, jobs *ExternalCollectionRefreshMeta, job *datapb.ExternalCollectionRefreshJob, partial *frozenPrepareWriteError) (bool, error) {
	var baseline []int64
	var candidates []*datapb.SegmentInfo
	if job.GetIndexWaitStartedTime() == 0 && partial != nil {
		baseline, candidates = partial.baseline, partial.candidates
	}
	if err := abortFrozenRefreshSegments(ctx, mt, job.GetCollectionId(), job.GetJobId(), baseline, candidates); err != nil {
		return false, err
	}
	if err := jobs.ClearTaskResultsByJobID(job.GetJobId()); err != nil {
		return false, err
	}
	return jobs.FinishFrozenRefreshAbort(job.GetJobId())
}

// ReconcileFrozenRefreshJobs completes interrupted segment writes before the
// first DataView projection. The checker finishes publication after startup.
func ReconcileFrozenRefreshJobs(ctx context.Context, mt *meta.Meta, jobs *ExternalCollectionRefreshMeta) error {
	for _, job := range jobs.GetAllJobs() {
		if terminalRefreshJob(job) {
			continue
		}
		switch job.GetFrozenRefreshPhase() {
		case phaseCommitting:
			if err := commitFrozenRefreshSegments(ctx, mt, job.GetCollectionId(), job.GetJobId()); err != nil {
				return err
			}
		case phaseAborting:
			if _, err := abortFrozenRefreshJob(ctx, mt, jobs, job, nil); err != nil {
				return err
			}
		}
	}
	return nil
}
