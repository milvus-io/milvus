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
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func histogramSampleCount(t *testing.T, vec *prometheus.HistogramVec, labels ...string) uint64 {
	t.Helper()
	obs, err := vec.GetMetricWithLabelValues(labels...)
	require.NoError(t, err)
	m, ok := obs.(prometheus.Metric)
	require.True(t, ok)
	var out dto.Metric
	require.NoError(t, m.Write(&out))
	return out.GetHistogram().GetSampleCount()
}

func histogramSampleSum(t *testing.T, vec *prometheus.HistogramVec, labels ...string) float64 {
	t.Helper()
	obs, err := vec.GetMetricWithLabelValues(labels...)
	require.NoError(t, err)
	m, ok := obs.(prometheus.Metric)
	require.True(t, ok)
	var out dto.Metric
	require.NoError(t, m.Write(&out))
	return out.GetHistogram().GetSampleSum()
}

func TestShardSplitMetricsLifecycleAndCleanup(t *testing.T) {
	ctx := t.Context()
	s, task, _, _ := splitFixture(t)
	nodeID := paramtable.GetStringNodeID()

	// Verify state label mapping covers all states including terminal and unknown.
	require.Equal(t, "done", shardSplitStateLabel(datapb.ShardSplitTaskState_ShardSplitDone))
	require.Equal(t, "unknown", shardSplitStateLabel(datapb.ShardSplitTaskState(999)))

	startedBefore := testutil.ToFloat64(metrics.DataCoordShardSplitTasksTotal.WithLabelValues(nodeID, shardSplitStatusStarted))
	completedBefore := testutil.ToFloat64(metrics.DataCoordShardSplitTasksTotal.WithLabelValues(nodeID, shardSplitStatusCompleted))
	droppedBefore := testutil.ToFloat64(metrics.DataCoordShardSplitTasksTotal.WithLabelValues(nodeID, shardSplitStatusDropped))
	totalCountBefore := histogramSampleCount(t, metrics.DataCoordShardSplitStageLatency, nodeID, shardSplitStageTotal)
	preparingCountBefore := histogramSampleCount(t, metrics.DataCoordShardSplitStageLatency, nodeID, "preparing")
	retiringCountBefore := histogramSampleCount(t, metrics.DataCoordShardSplitStageLatency, nodeID, "retiring_source")

	// Save task at Preparing and walk through every state to Done.
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
	s.splitMetrics.recordTaskStarted(task.GetTaskId(), task.GetState())
	s.updateShardSplitActiveMetrics()

	require.Equal(t, startedBefore+1, testutil.ToFloat64(metrics.DataCoordShardSplitTasksTotal.WithLabelValues(nodeID, shardSplitStatusStarted)))
	require.Equal(t, 1.0, testutil.ToFloat64(metrics.DataCoordShardSplitActiveTasks.WithLabelValues(nodeID, "preparing")))
	require.Equal(t, 0.0, testutil.ToFloat64(metrics.DataCoordShardSplitActiveTasks.WithLabelValues(nodeID, "compacting")))

	states := []datapb.ShardSplitTaskState{
		datapb.ShardSplitTaskState_ShardSplitCompacting,
		datapb.ShardSplitTaskState_ShardSplitPrewarming,
		datapb.ShardSplitTaskState_ShardSplitSwitching,
		datapb.ShardSplitTaskState_ShardSplitDraining,
		datapb.ShardSplitTaskState_ShardSplitRetiringSource,
		datapb.ShardSplitTaskState_ShardSplitDone,
	}
	cur := task
	for _, next := range states {
		time.Sleep(time.Millisecond)
		require.NoError(t, s.saveSplitState(ctx, cur, next))
		if next != datapb.ShardSplitTaskState_ShardSplitDone {
			require.Equal(t, 1.0, testutil.ToFloat64(metrics.DataCoordShardSplitActiveTasks.WithLabelValues(nodeID, shardSplitStateLabel(next))))
			var err error
			cur, err = s.meta.ActiveShardSplit(ctx, task.CollectionId)
			require.NoError(t, err)
			require.NotNil(t, cur)
		}
	}

	// After Done: all 6 active gauges reset to 0, completed counter incremented, stage & total histograms observed, and in-memory map cleaned up.
	for _, st := range activeShardSplitStates {
		require.Equal(t, 0.0, testutil.ToFloat64(metrics.DataCoordShardSplitActiveTasks.WithLabelValues(nodeID, shardSplitStateLabel(st))))
	}
	require.Equal(t, completedBefore+1, testutil.ToFloat64(metrics.DataCoordShardSplitTasksTotal.WithLabelValues(nodeID, shardSplitStatusCompleted)))
	require.Equal(t, preparingCountBefore+1, histogramSampleCount(t, metrics.DataCoordShardSplitStageLatency, nodeID, "preparing"))
	require.Equal(t, retiringCountBefore+1, histogramSampleCount(t, metrics.DataCoordShardSplitStageLatency, nodeID, "retiring_source"))
	require.Equal(t, totalCountBefore+1, histogramSampleCount(t, metrics.DataCoordShardSplitStageLatency, nodeID, shardSplitStageTotal))
	s.splitMetrics.mu.Lock()
	_, stillTracked := s.splitMetrics.timings[task.GetTaskId()]
	s.splitMetrics.mu.Unlock()
	require.False(t, stillTracked)

	// Write switch window histogram records physical ms delta (G_control - T_switch) and ignores invalid inputs.
	winCountBefore := histogramSampleCount(t, metrics.DataCoordShardSplitWriteSwitchWindow, nodeID)
	winSumBefore := histogramSampleSum(t, metrics.DataCoordShardSplitWriteSwitchWindow, nodeID)
	s.splitMetrics.recordWriteSwitchWindow(0, 100)
	s.splitMetrics.recordWriteSwitchWindow(100, 100)
	require.Equal(t, winCountBefore, histogramSampleCount(t, metrics.DataCoordShardSplitWriteSwitchWindow, nodeID))

	tSwitch := tsoutil.ComposeTS(1_700_000_000_000, 0)
	tGenesis := tsoutil.ComposeTS(1_700_000_000_042, 0)
	s.splitMetrics.recordWriteSwitchWindow(tSwitch, tGenesis)
	require.Equal(t, winCountBefore+1, histogramSampleCount(t, metrics.DataCoordShardSplitWriteSwitchWindow, nodeID))
	require.InDelta(t, 42.0, histogramSampleSum(t, metrics.DataCoordShardSplitWriteSwitchWindow, nodeID)-winSumBefore, 0.5)

	// Mid-split recovery (no startedAt recorded) records subsequent stage without fabricating total latency.
	totalBeforeRecovery := histogramSampleCount(t, metrics.DataCoordShardSplitStageLatency, nodeID, shardSplitStageTotal)
	drainingBeforeRecovery := histogramSampleCount(t, metrics.DataCoordShardSplitStageLatency, nodeID, "draining")
	s.splitMetrics.recordStateTransition(999, datapb.ShardSplitTaskState_ShardSplitSwitching, datapb.ShardSplitTaskState_ShardSplitDraining)
	s.splitMetrics.recordStateTransition(999, datapb.ShardSplitTaskState_ShardSplitDraining, datapb.ShardSplitTaskState_ShardSplitDone)
	require.Equal(t, drainingBeforeRecovery+1, histogramSampleCount(t, metrics.DataCoordShardSplitStageLatency, nodeID, "draining"))
	require.Equal(t, totalBeforeRecovery, histogramSampleCount(t, metrics.DataCoordShardSplitStageLatency, nodeID, shardSplitStageTotal))

	// Dropped split increments dropped counter and clears timing map.
	s.splitMetrics.recordTaskStarted(1001, datapb.ShardSplitTaskState_ShardSplitCompacting)
	s.splitMetrics.recordTaskDropped(1001)
	require.Equal(t, droppedBefore+1, testutil.ToFloat64(metrics.DataCoordShardSplitTasksTotal.WithLabelValues(nodeID, shardSplitStatusDropped)))
	s.splitMetrics.mu.Lock()
	_, droppedTracked := s.splitMetrics.timings[1001]
	s.splitMetrics.mu.Unlock()
	require.False(t, droppedTracked)
}

func TestShardSplitMetricsIdempotentCASDeduplication(t *testing.T) {
	ctx := t.Context()
	s, task, _, _ := splitFixture(t)
	nodeID := paramtable.GetStringNodeID()

	startedBefore := testutil.ToFloat64(metrics.DataCoordShardSplitTasksTotal.WithLabelValues(nodeID, shardSplitStatusStarted))
	completedBefore := testutil.ToFloat64(metrics.DataCoordShardSplitTasksTotal.WithLabelValues(nodeID, shardSplitStatusCompleted))
	droppedBefore := testutil.ToFloat64(metrics.DataCoordShardSplitTasksTotal.WithLabelValues(nodeID, shardSplitStatusDropped))
	winBefore := histogramSampleCount(t, metrics.DataCoordShardSplitWriteSwitchWindow, nodeID)
	switchingBefore := histogramSampleCount(t, metrics.DataCoordShardSplitStageLatency, nodeID, "switching")
	drainingBefore := histogramSampleCount(t, metrics.DataCoordShardSplitStageLatency, nodeID, "draining")

	// Duplicate Prepare ACK must only record "started" once.
	prep := message.MustAsBroadcastPrepareShardSplitMessageV2(
		message.NewPrepareShardSplitMessageBuilderV2().
			WithHeader(&message.PrepareShardSplitMessageHeader{
				CollectionId:    task.CollectionId,
				SplitTaskId:     task.TaskId,
				SourceVchannel:  task.SourceVchannel,
				TargetVchannels: task.TargetVchannels,
			}).
			WithBody(&message.PrepareShardSplitMessageBody{}).
			WithBroadcast(append([]string{task.SourceVchannel}, task.TargetVchannels...)).
			MustBuildBroadcast(),
	)
	require.NoError(t, s.ObserveShardSplitAck(ctx, prep, 0, 15))
	require.NoError(t, s.ObserveShardSplitAck(ctx, prep, 0, 15))
	require.Equal(t, startedBefore+1, testutil.ToFloat64(metrics.DataCoordShardSplitTasksTotal.WithLabelValues(nodeID, shardSplitStatusStarted)))

	// Duplicate saveSplitState with stale task snapshot must only record transition once.
	active, err := s.meta.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.NoError(t, s.saveSplitState(ctx, active, datapb.ShardSplitTaskState_ShardSplitSwitching))
	require.NoError(t, s.saveSplitState(ctx, active, datapb.ShardSplitTaskState_ShardSplitSwitching))

	// Duplicate Switch ACK / TrySwitchShardSplitView must record write_switch_window & stage_latency once.
	switching, err := s.meta.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	tSwitch := tsoutil.ComposeTS(1_700_000_000_100, 0)
	tGen := tsoutil.ComposeTS(1_700_000_000_130, 0)
	s.meta.StreamingNodeCatalog.(*splitTestWAL).base.Split = &streamingpb.VChannelSplitState{
		SplitTaskId:    task.TaskId,
		SwitchTimeTick: tSwitch,
	}
	sw := message.MustAsBroadcastSwitchShardSplitMessageV2(
		message.NewSwitchShardSplitMessageBuilderV2().
			WithHeader(&message.SwitchShardSplitMessageHeader{
				CollectionId:    task.CollectionId,
				SplitTaskId:     task.TaskId,
				SourceVchannel:  task.SourceVchannel,
				TargetVchannels: task.TargetVchannels,
				SwitchTimeTick:  tSwitch,
			}).
			WithBody(&message.SwitchShardSplitMessageBody{}).
			WithBroadcast(append([]string{task.SourceVchannel}, task.TargetVchannels...)).
			MustBuildBroadcast(),
	)
	require.NoError(t, s.ObserveShardSplitAck(ctx, sw, tSwitch, tGen))
	changed, err := s.meta.TrySwitchShardSplitView(ctx, switching, tSwitch, tGen)
	require.NoError(t, err)
	require.False(t, changed)
	s.splitMetrics.recordTaskWriteSwitchWindow(task.TaskId, tSwitch, tGen)
	require.Equal(t, winBefore+1, histogramSampleCount(t, metrics.DataCoordShardSplitWriteSwitchWindow, nodeID))
	require.Equal(t, switchingBefore+1, histogramSampleCount(t, metrics.DataCoordShardSplitStageLatency, nodeID, "switching"))

	// Duplicate FinishShardSplitDrain & Done transition must only record once.
	draining, err := s.meta.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	changed, err = s.meta.TryFinishShardSplitDrain(ctx, draining)
	require.NoError(t, err)
	require.True(t, changed)
	s.splitMetrics.recordStateTransition(draining.TaskId, draining.State, datapb.ShardSplitTaskState_ShardSplitRetiringSource)
	changed, err = s.meta.TryFinishShardSplitDrain(ctx, draining)
	require.NoError(t, err)
	require.False(t, changed)
	require.Equal(t, drainingBefore+1, histogramSampleCount(t, metrics.DataCoordShardSplitStageLatency, nodeID, "draining"))

	retiring, err := s.meta.ActiveShardSplit(ctx, task.CollectionId)
	require.NoError(t, err)
	require.NoError(t, s.saveSplitState(ctx, retiring, datapb.ShardSplitTaskState_ShardSplitDone))
	require.NoError(t, s.saveSplitState(ctx, retiring, datapb.ShardSplitTaskState_ShardSplitDone))
	require.Equal(t, completedBefore+1, testutil.ToFloat64(metrics.DataCoordShardSplitTasksTotal.WithLabelValues(nodeID, shardSplitStatusCompleted)))

	// Duplicate unbroadcast drop must only record "dropped" once.
	unbroadcast := proto.CloneOf(task)
	unbroadcast.TaskId = 7777
	unbroadcast.State = datapb.ShardSplitTaskState_ShardSplitPreparing
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, unbroadcast))
	require.NoError(t, s.stepShardSplit(ctx, unbroadcast, false, true))
	require.NoError(t, s.stepShardSplit(ctx, unbroadcast, false, true))
	require.Equal(t, droppedBefore+1, testutil.ToFloat64(metrics.DataCoordShardSplitTasksTotal.WithLabelValues(nodeID, shardSplitStatusDropped)))

	// CompleteDroppedShardSplit clears WAL append cooldown and records dropped metric via returned taskID.
	dropTask := proto.CloneOf(task)
	dropTask.TaskId = 8888
	dropTask.State = datapb.ShardSplitTaskState_ShardSplitRetiringSource
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, dropTask))
	s.recordSplitWALAppend(dropTask.TaskId)
	require.True(t, s.splitWALAppendCoolingDown(dropTask.TaskId))
	require.NoError(t, s.CompleteDroppedShardSplit(ctx, dropTask.CollectionId))
	require.False(t, s.splitWALAppendCoolingDown(dropTask.TaskId))
	require.Equal(t, droppedBefore+2, testutil.ToFloat64(metrics.DataCoordShardSplitTasksTotal.WithLabelValues(nodeID, shardSplitStatusDropped)))
}
