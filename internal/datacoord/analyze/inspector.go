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

package analyze

import (
	"context"

	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
)

type AnalyzeInspector struct {
	ctx                context.Context
	mt                 *meta.Meta
	analyzeMeta        *AnalyzeMeta
	scheduler          task.GlobalScheduler
	onStatsTaskChanged func()
}

func NewAnalyzeInspector(ctx context.Context,
	mt *meta.Meta,
	analyzeMeta *AnalyzeMeta,
	scheduler task.GlobalScheduler,
) *AnalyzeInspector {
	return &AnalyzeInspector{
		ctx:         ctx,
		mt:          mt,
		analyzeMeta: analyzeMeta,
		scheduler:   scheduler,
	}
}

// SetOnStatsTaskComplete registers a wakeup callback invoked when a reloaded
// RefreshStats or MeasureClusterScore task reaches a terminal state.
func (ai *AnalyzeInspector) SetOnStatsTaskComplete(fn func()) {
	ai.onStatsTaskChanged = fn
}

func (ai *AnalyzeInspector) Start() {
	ai.reloadFromMeta()
}

func (ai *AnalyzeInspector) Stop() {}

func (ai *AnalyzeInspector) reloadFromMeta() {
	analyzeTasks := ai.analyzeMeta.GetAllTasks()
	for _, t := range analyzeTasks {
		if t.GetState() != indexpb.JobState_JobStateInit &&
			t.GetState() != indexpb.JobState_JobStateRetry &&
			t.GetState() != indexpb.JobState_JobStateInProgress {
			continue
		}
		at := NewAnalyzeTask(t, ai.mt, ai.analyzeMeta)
		if t.GetMode() == clusteringpb.AnalyzeMode_VectorClusterRefresh || t.GetMode() == clusteringpb.AnalyzeMode_VectorClusterScore {
			if ai.onStatsTaskChanged != nil {
				cb := ai.onStatsTaskChanged
				at.SetOnComplete(func(_ *indexpb.AnalyzeTask) { cb() })
			}
		}
		ai.scheduler.Enqueue(at)
	}
}
