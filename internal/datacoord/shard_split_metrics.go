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

package datacoord

import (
	"sync"
	"time"

	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

const (
	shardSplitStatusStarted   = "started"
	shardSplitStatusCompleted = "completed"
	shardSplitStatusDropped   = "dropped"
	shardSplitStageTotal      = "total"
)

var activeShardSplitStates = []datapb.ShardSplitTaskState{
	datapb.ShardSplitTaskState_ShardSplitPlanning,
	datapb.ShardSplitTaskState_ShardSplitPreparing,
	datapb.ShardSplitTaskState_ShardSplitCompacting,
	datapb.ShardSplitTaskState_ShardSplitPrewarming,
	datapb.ShardSplitTaskState_ShardSplitSwitching,
	datapb.ShardSplitTaskState_ShardSplitDraining,
	datapb.ShardSplitTaskState_ShardSplitRetiringSource,
}

func shardSplitStateLabel(state datapb.ShardSplitTaskState) string {
	switch state {
	case datapb.ShardSplitTaskState_ShardSplitPlanning:
		return "planning"
	case datapb.ShardSplitTaskState_ShardSplitPreparing:
		return "preparing"
	case datapb.ShardSplitTaskState_ShardSplitCompacting:
		return "compacting"
	case datapb.ShardSplitTaskState_ShardSplitPrewarming:
		return "prewarming"
	case datapb.ShardSplitTaskState_ShardSplitSwitching:
		return "switching"
	case datapb.ShardSplitTaskState_ShardSplitDraining:
		return "draining"
	case datapb.ShardSplitTaskState_ShardSplitRetiringSource:
		return "retiring_source"
	case datapb.ShardSplitTaskState_ShardSplitDone:
		return "done"
	default:
		return "unknown"
	}
}

type splitTaskTiming struct {
	startedAt      time.Time
	stage          datapb.ShardSplitTaskState
	stageStart     time.Time
	switchRecorded bool
}

// shardSplitMetrics tracks in-memory per-task stage timestamps for Prometheus
// latency histograms without persisting timing metadata into etcd or protos.
type shardSplitMetrics struct {
	mu      sync.Mutex
	timings map[int64]*splitTaskTiming
}

func (m *shardSplitMetrics) recordTaskStarted(taskID int64, initialState datapb.ShardSplitTaskState) {
	now := time.Now()
	m.mu.Lock()
	if m.timings == nil {
		m.timings = make(map[int64]*splitTaskTiming)
	}
	m.timings[taskID] = &splitTaskTiming{
		startedAt:  now,
		stage:      initialState,
		stageStart: now,
	}
	m.mu.Unlock()
	metrics.DataCoordShardSplitTasksTotal.WithLabelValues(paramtable.GetStringNodeID(), shardSplitStatusStarted).Inc()
}

func (m *shardSplitMetrics) recordStateTransition(taskID int64, prev, next datapb.ShardSplitTaskState) {
	if prev == next {
		return
	}
	now := time.Now()
	nodeID := paramtable.GetStringNodeID()

	var stageElapsed time.Duration
	var observeStage bool
	var totalElapsed time.Duration
	var observeTotal bool

	m.mu.Lock()
	if m.timings == nil {
		m.timings = make(map[int64]*splitTaskTiming)
	}
	timing := m.timings[taskID]
	if timing != nil && timing.stage == prev && !timing.stageStart.IsZero() {
		stageElapsed = now.Sub(timing.stageStart)
		observeStage = true
	}
	if splitTerminal(next) {
		if timing != nil && !timing.startedAt.IsZero() {
			totalElapsed = now.Sub(timing.startedAt)
			observeTotal = true
		}
		delete(m.timings, taskID)
	} else {
		if timing == nil {
			timing = &splitTaskTiming{}
			m.timings[taskID] = timing
		}
		timing.stage = next
		timing.stageStart = now
	}
	m.mu.Unlock()

	if observeStage {
		metrics.DataCoordShardSplitStageLatency.WithLabelValues(nodeID, shardSplitStateLabel(prev)).Observe(durationMillis(stageElapsed))
	}
	if splitTerminal(next) {
		if observeTotal {
			metrics.DataCoordShardSplitStageLatency.WithLabelValues(nodeID, shardSplitStageTotal).Observe(durationMillis(totalElapsed))
		}
		metrics.DataCoordShardSplitTasksTotal.WithLabelValues(nodeID, shardSplitStatusCompleted).Inc()
	}
}

func (m *shardSplitMetrics) recordTaskDropped(taskID int64) {
	m.mu.Lock()
	delete(m.timings, taskID)
	m.mu.Unlock()
	metrics.DataCoordShardSplitTasksTotal.WithLabelValues(paramtable.GetStringNodeID(), shardSplitStatusDropped).Inc()
}

func (m *shardSplitMetrics) recordTaskWriteSwitchWindow(taskID int64, switchTick, genesisTick uint64) {
	if switchTick == 0 || genesisTick <= switchTick {
		return
	}
	if taskID != 0 {
		m.mu.Lock()
		if m.timings == nil {
			m.timings = make(map[int64]*splitTaskTiming)
		}
		timing := m.timings[taskID]
		if timing == nil {
			timing = &splitTaskTiming{}
			m.timings[taskID] = timing
		}
		if timing.switchRecorded {
			m.mu.Unlock()
			return
		}
		timing.switchRecorded = true
		m.mu.Unlock()
	}
	m.recordWriteSwitchWindow(switchTick, genesisTick)
}

func (m *shardSplitMetrics) recordWriteSwitchWindow(switchTick, genesisTick uint64) {
	if switchTick == 0 || genesisTick <= switchTick {
		return
	}
	d := tsoutil.PhysicalTime(genesisTick).Sub(tsoutil.PhysicalTime(switchTick))
	if d < 0 {
		d = 0
	}
	metrics.DataCoordShardSplitWriteSwitchWindow.WithLabelValues(paramtable.GetStringNodeID()).Observe(durationMillis(d))
}

func durationMillis(d time.Duration) float64 {
	if d <= 0 {
		return 0
	}
	return float64(d.Microseconds()) / 1000.0
}

func (s *Server) updateShardSplitActiveMetrics() {
	if s.meta == nil {
		return
	}
	counts := make(map[datapb.ShardSplitTaskState]int, len(activeShardSplitStates))
	for _, t := range s.meta.ActiveShardSplits() {
		if t != nil && !splitTerminal(t.GetState()) {
			counts[t.GetState()]++
		}
	}
	nodeID := paramtable.GetStringNodeID()
	for _, st := range activeShardSplitStates {
		metrics.DataCoordShardSplitActiveTasks.WithLabelValues(nodeID, shardSplitStateLabel(st)).Set(float64(counts[st]))
	}
}
