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
	"sync"
	"time"

	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
)

type AnalyzeInspector struct {
	ctx         context.Context
	cancel      context.CancelFunc
	wg          sync.WaitGroup
	mt          *meta.Meta
	analyzeMeta *AnalyzeMeta
	allocator   allocator.Allocator
	scheduler   task.GlobalScheduler

	patrolMu           sync.Mutex
	lastRefreshAt      map[meta.ClusterScopeKey]time.Time
	lastScoreAt        map[meta.ClusterScopeKey]time.Time
	pendingDriftGroups map[meta.ClusterScopeKey]map[int64]struct{}
	snapshotCache      map[string]*clusterutil.Snapshot
	wakeCh             chan struct{}
}

func NewAnalyzeInspector(ctx context.Context,
	mt *meta.Meta,
	analyzeMeta *AnalyzeMeta,
	scheduler task.GlobalScheduler,
) *AnalyzeInspector {
	loopCtx, cancel := context.WithCancel(ctx)
	return &AnalyzeInspector{
		ctx:                loopCtx,
		cancel:             cancel,
		mt:                 mt,
		analyzeMeta:        analyzeMeta,
		scheduler:          scheduler,
		lastRefreshAt:      make(map[meta.ClusterScopeKey]time.Time),
		lastScoreAt:        make(map[meta.ClusterScopeKey]time.Time),
		pendingDriftGroups: make(map[meta.ClusterScopeKey]map[int64]struct{}),
		snapshotCache:      make(map[string]*clusterutil.Snapshot),
		wakeCh:             make(chan struct{}, 1),
	}
}

func (ai *AnalyzeInspector) SetAllocator(alloc allocator.Allocator) {
	ai.allocator = alloc
}

func (ai *AnalyzeInspector) Start() {
	ai.reloadFromMeta()
	if ai.allocator != nil && ai.mt != nil && ai.mt.DataViewManager != nil {
		ai.wg.Add(1)
		go ai.runClusterStatsPatrol()
	}
}

func (ai *AnalyzeInspector) Stop() {
	if ai.cancel != nil {
		ai.cancel()
	}
	ai.wg.Wait()
}

func (ai *AnalyzeInspector) signalWake() {
	select {
	case ai.wakeCh <- struct{}{}:
	default:
	}
}

func (ai *AnalyzeInspector) reloadFromMeta() {
	analyzeTasks := ai.analyzeMeta.GetAllTasks()
	for _, t := range analyzeTasks {
		if t.GetState() != indexpb.JobState_JobStateInit &&
			t.GetState() != indexpb.JobState_JobStateRetry &&
			t.GetState() != indexpb.JobState_JobStateInProgress {
			continue
		}
		at := NewAnalyzeTask(t, ai.mt, ai.analyzeMeta)
		if t.GetMode() == clusteringpb.AnalyzeMode_RefreshStats || t.GetMode() == clusteringpb.AnalyzeMode_MeasureClusterScore {
			at.SetOnComplete(func(_ *indexpb.AnalyzeTask) { ai.signalWake() })
		}
		ai.scheduler.Enqueue(at)
	}
}
