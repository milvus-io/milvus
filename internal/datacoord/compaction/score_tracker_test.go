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

package compaction

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	globalTask "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type captureScheduler struct {
	mu    sync.Mutex
	tasks []globalTask.Task
}

func (s *captureScheduler) Start()                   {}
func (s *captureScheduler) Stop()                    {}
func (s *captureScheduler) AbortAndRemoveTask(int64) {}
func (s *captureScheduler) Finalize(_ int64, fn func()) {
	if fn != nil {
		fn()
	}
}
func (s *captureScheduler) GetPendingTaskCount(taskcommon.Type) int { return 0 }
func (s *captureScheduler) Enqueue(t globalTask.Task) {
	s.mu.Lock()
	s.tasks = append(s.tasks, t)
	s.mu.Unlock()
}

func TestClusterScoreTrackerDriftToleranceStaleWhileRevalidateAndRetries(t *testing.T) {
	ctx := context.Background()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "4"}}},
		},
	}
	mt.AddCollection(&meta.CollectionInfo{ID: 10, Schema: schema})
	seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:                     500,
		CollectionID:           10,
		PartitionID:            20,
		InsertChannel:          "ch",
		State:                  commonpb.SegmentState_Flushed,
		Level:                  datapb.SegmentLevel_L2,
		NumOfRows:              100,
		ClusterFieldId:         101,
		ClusterGroupId:         7,
		ClusterSnapshotVersion: 3,
	})
	mt.Segments.SetSegment(500, seg)

	alloc := allocator.NewMockAllocator(t)
	sched := &captureScheduler{}
	tracker := NewClusterScoreTracker(alloc, mt, nil, sched)

	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch", FieldId: 101}
	// Sub-tolerance centroid drift at version 4 keeps GroupScoreVersions[7]=3, so segment 500 stays exact at 1.0!
	toleratedRef := &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 4, Path: "files/cluster_snapshot/10/20/ch/101/4"}
	toleratedMD := &clusteringpb.ClusterStatsSnapshot{
		Version:            4,
		CentroidsVersion:   4,
		GroupScoreVersions: map[int64]int64{7: 3},
		CentroidsFile:      "files/cluster_attempt/4/1/centroids.pb",
		CentroidsFileSize:  64,
	}
	score, ok := tracker.SegmentScore(ctx, seg, toleratedRef, toleratedMD, 0.1)
	require.True(t, ok)
	require.Equal(t, 1.0, score)
	require.Empty(t, sched.tasks)

	// Cumulative drift reaches tolerance at version 5 (GroupScoreVersions[7]=5), dispatching an async probe once.
	driftedRef := &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 5, Path: "files/cluster_snapshot/10/20/ch/101/5"}
	driftedMD := &clusteringpb.ClusterStatsSnapshot{
		Version:            5,
		CentroidsVersion:   5,
		GroupScoreVersions: map[int64]int64{7: 5},
		CentroidsFile:      "files/cluster_attempt/5/1/centroids.pb",
		CentroidsFileSize:  64,
	}
	alloc.EXPECT().AllocID(mock.Anything).Return(int64(9001), nil).Once()
	_, ok = tracker.SegmentScore(ctx, seg, driftedRef, driftedMD, 0.1)
	require.False(t, ok)
	require.Len(t, sched.tasks, 1)

	probe := sched.tasks[0]
	cluster := session.NewMockCluster(t)
	// Duplicate create adopts in-progress state cleanly.
	cluster.EXPECT().CreateStats(int64(77), mock.Anything, mock.Anything).Return(merr.ErrTaskDuplicate).Once()
	probe.CreateTaskOnWorker(77, cluster, probe.GetTaskResource())
	require.Equal(t, taskcommon.State(indexpb.JobState_JobStateInProgress), probe.GetTaskState())

	// Query finishes and records sample ratio 7/10 = 0.7.
	cluster.EXPECT().QueryStats(int64(77), mock.Anything).Return(&workerpb.StatsResults{
		Results: []*workerpb.StatsResult{{
			TaskID:          9001,
			State:           indexpb.JobState_JobStateFinished,
			ScoreSampleRows: 10,
			ScoreHits:       7,
		}},
	}, nil).Once()
	cluster.EXPECT().DropStats(int64(77), int64(9001)).Return(nil).Once()

	waitDone := make(chan struct{})
	go func() {
		defer close(waitDone)
		tracker.WaitPendingForSegments(ctx, map[int64]struct{}{500: {}}, 5*time.Second)
	}()
	probe.QueryTaskOnWorker(cluster)
	<-waitDone

	score, ok = tracker.SegmentScore(ctx, seg, driftedRef, driftedMD, 0.1)
	require.True(t, ok)
	require.InDelta(t, 0.7, score, 1e-9)

	// Next threshold crossing at version 6 returns prior low score 0.7 while refresh probe is in flight (no starvation!),
	// and invalid worker sample clears inflight cleanly while preserving prior score.
	driftedRef2 := &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 6, Path: "files/cluster_snapshot/10/20/ch/101/6"}
	driftedMD2 := &clusteringpb.ClusterStatsSnapshot{
		Version:            6,
		CentroidsVersion:   6,
		GroupScoreVersions: map[int64]int64{7: 6},
		CentroidsFile:      "files/cluster_attempt/6/1/centroids.pb",
		CentroidsFileSize:  64,
	}
	alloc.EXPECT().AllocID(mock.Anything).Return(int64(9002), nil).Once()
	score, ok = tracker.SegmentScore(ctx, seg, driftedRef2, driftedMD2, 0.1)
	require.True(t, ok, "prior degraded score must remain visible while refresh probe runs")
	require.InDelta(t, 0.7, score, 1e-9)
	require.Len(t, sched.tasks, 2)

	probe2 := sched.tasks[1]
	cluster.EXPECT().CreateStats(int64(77), mock.Anything, mock.Anything).Return(nil).Once()
	probe2.CreateTaskOnWorker(77, cluster, probe2.GetTaskResource())
	cluster.EXPECT().QueryStats(int64(77), mock.Anything).Return(&workerpb.StatsResults{
		Results: []*workerpb.StatsResult{{
			TaskID:          9002,
			State:           indexpb.JobState_JobStateFinished,
			ScoreSampleRows: 0,
			ScoreHits:       0,
		}},
	}, nil).Once()
	cluster.EXPECT().DropStats(int64(77), int64(9002)).Return(nil).Once()
	probe2.QueryTaskOnWorker(cluster)
	require.Equal(t, taskcommon.State(indexpb.JobState_JobStateFailed), probe2.GetTaskState())

	// B15: Handler GetCollection failure during CreateTaskOnWorker increments attempts and fails cleanly after max attempts.
	mtNoColl, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	mtNoColl.Segments.SetSegment(501, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 501, CollectionID: 99, PartitionID: 20, InsertChannel: "ch",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L2,
		NumOfRows: 50, ClusterFieldId: 101, ClusterGroupId: 7, ClusterSnapshotVersion: 1,
	}))
	handler := meta.NewNMockHandler(t)
	handler.EXPECT().GetCollection(mock.Anything, int64(99)).Return(nil, errors.New("etcd timeout")).Times(maxScoreProbeAttempts)
	sched3 := &captureScheduler{}
	tracker3 := NewClusterScoreTracker(alloc, mtNoColl, handler, sched3)
	alloc.EXPECT().AllocID(mock.Anything).Return(int64(9003), nil).Once()
	_, ok = tracker3.SegmentScore(ctx, mtNoColl.Segments.GetSegment(501), driftedRef2, driftedMD2, 0.1)
	require.False(t, ok)
	probe3 := sched3.tasks[0]
	for i := 0; i < maxScoreProbeAttempts; i++ {
		probe3.CreateTaskOnWorker(77, cluster, probe3.GetTaskResource())
	}
	require.Equal(t, taskcommon.State(indexpb.JobState_JobStateFailed), probe3.GetTaskState())
}
