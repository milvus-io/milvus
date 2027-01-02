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

package task

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	globalTask "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestL0CompactionUsesUnpublishedMembersFromMetaInterface(t *testing.T) {
	mt := NewMockCompactionMeta(t)
	mt.EXPECT().CompactionContext().Return(t.Context()).Times(4)
	mt.EXPECT().UnpublishedSegmentMembers(mock.Anything, int64(1)).Return(typeutil.NewUniqueSet(10)).Twice()
	mt.EXPECT().SelectSegments(mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, filters ...meta.SegmentFilter) []*meta.SegmentInfo {
			var selected []*meta.SegmentInfo
			for _, id := range []int64{10, 11} {
				segment := meta.NewSegmentInfo(&datapb.SegmentInfo{ID: id, CollectionID: 1, PartitionID: 2, InsertChannel: "ch", State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, Stats: &datapb.Statistics{StatsBinlogSize: 128 << 20}})
				if filters[0].Match(segment) && filters[1].Match(segment) {
					selected = append(selected, segment)
				}
			}
			return selected
		}).Twice()
	task := NewL0CompactionTask(&datapb.CompactionTask{CollectionID: 1, PartitionID: 2, Channel: "ch", Pos: &msgpb.MsgPosition{Timestamp: 100}}, nil, mt, nil)
	selected, _, err := task.SelectFlushedSegment()
	require.NoError(t, err)
	require.Len(t, selected, 1)
	require.Equal(t, int64(11), selected[0].GetID())
	resource := task.GetTaskResource()

	require.EqualValues(t, 2*(128<<20), resource.Memory, "pricing must exclude the same unpublished target as dispatch")
}

func TestL0CompactionCommitsDeltalogsToV3Manifest(t *testing.T) {
	meta.MockManifestUpdateSubmissions(t)
	basePath := "/tmp/milvus/insert_log/1/10/200"
	oldManifest := packed.MarshalManifestPath(basePath, 7)
	newManifest := packed.MarshalManifestPath(basePath, 8)
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	require.NoError(t, mt.AddSegment(context.Background(), meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:             200,
		State:          commonpb.SegmentState_Flushed,
		StorageVersion: storage.StorageV3,
		ManifestPath:   oldManifest,
	})))

	deltaPath := basePath + "/_delta/9001"
	deltalogs := []*datapb.FieldBinlog{{
		Binlogs: []*datapb.Binlog{{LogID: 9001, LogPath: deltaPath, EntriesNum: 3, LogSize: 81, MemorySize: 128}},
	}}
	commit := mockey.Mock(packed.CommitManifestUpdatesWithResultAsync).To(
		func(_ context.Context, _ *packed.ManifestIOContext, baseManifest string, _ *indexpb.StorageConfig, updates *packed.ManifestUpdates) (packed.ManifestUpdateResult, error) {
			require.Equal(t, oldManifest, baseManifest)
			require.Equal(t, []packed.DeltaLogEntry{{Path: deltaPath, NumEntries: 3, FileSize: 81, MemorySize: 128}}, updates.DeltaLogs)
			return meta.MockManifestUpdateResult(newManifest, updates), nil
		},
	).Build()
	defer commit.UnPatch()

	task := &L0CompactionTask{meta: mt, CommittedV3Manifests: make(map[int64]string)}
	require.NoError(t, task.commitL0V3DeltalogsBatch(context.Background(), map[int64][]*datapb.FieldBinlog{200: deltalogs}))

	updated := mt.GetSegment(context.Background(), 200)
	require.Equal(t, newManifest, updated.GetManifestPath())
	require.EqualValues(t, 3, updated.GetStats().GetDeleteNumRows())
	require.Empty(t, updated.GetDeltalogs()[0].GetBinlogs()[0].GetLogPath())
}

func TestL0CompactionV3ManifestCommitIsIdempotentOnRetry(t *testing.T) {
	meta.MockManifestUpdateSubmissions(t)
	basePath := "/tmp/milvus/insert_log/1/10/201"
	oldManifest := packed.MarshalManifestPath(basePath, 7)
	newManifest := packed.MarshalManifestPath(basePath, 8)
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	require.NoError(t, mt.AddSegment(context.Background(), meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:             201,
		State:          commonpb.SegmentState_Flushed,
		StorageVersion: storage.StorageV3,
		ManifestPath:   oldManifest,
	})))

	deltaPath := basePath + "/_delta/9001"
	// Each attempt receives a fresh result, as a re-query of the worker would.
	freshDeltalogs := func() []*datapb.FieldBinlog {
		return []*datapb.FieldBinlog{{
			Binlogs: []*datapb.Binlog{{LogID: 9001, LogPath: deltaPath, EntriesNum: 3, MemorySize: 128}},
		}}
	}

	var commitCount int
	commit := mockey.Mock(packed.CommitManifestUpdatesWithResultAsync).To(
		func(_ context.Context, _ *packed.ManifestIOContext, _ string, _ *indexpb.StorageConfig, _ *packed.ManifestUpdates) (packed.ManifestUpdateResult, error) {
			commitCount++
			return meta.MockManifestUpdateResult(newManifest, nil), nil
		},
	).Build()
	defer commit.UnPatch()

	task := &L0CompactionTask{meta: mt}
	// First attempt publishes the manifest and records the deltalog on the segment.
	require.NoError(t, task.commitL0V3DeltalogsBatch(context.Background(), map[int64][]*datapb.FieldBinlog{201: freshDeltalogs()}))
	// A retry (saveSegmentMeta re-run after a failed meta_saved/etcd write) with
	// the same output must not append the deltalog to the manifest a second time.
	require.NoError(t, task.commitL0V3DeltalogsBatch(context.Background(), map[int64][]*datapb.FieldBinlog{201: freshDeltalogs()}))

	require.Equal(t, 1, commitCount, "manifest must be committed exactly once across retries")
	updated := mt.GetSegment(context.Background(), 201)
	require.Equal(t, newManifest, updated.GetManifestPath())
	require.EqualValues(t, 3, updated.GetStats().GetDeleteNumRows(), "delete count must not double on retry")
	require.Len(t, updated.GetDeltalogs(), 1)
	require.Len(t, updated.GetDeltalogs()[0].GetBinlogs(), 1)
}

func addL0SaveMetaFixture(t *testing.T, mt *meta.Meta, inputIDs []int64, targets ...*datapb.SegmentInfo) {
	t.Helper()
	for _, id := range inputIDs {
		require.NoError(t, mt.AddSegment(context.Background(), meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:    id,
			State: commonpb.SegmentState_Flushed,
			Level: datapb.SegmentLevel_L0,
		})))
	}
	for _, target := range targets {
		require.NoError(t, mt.AddSegment(context.Background(), meta.NewSegmentInfo(target)))
	}
}

func l0DeltaOutput(segmentID int64, basePath string) *datapb.CompactionSegment {
	return &datapb.CompactionSegment{
		SegmentID: segmentID,
		Deltalogs: []*datapb.FieldBinlog{{
			Binlogs: []*datapb.Binlog{{LogID: 9001, LogPath: basePath + "/_delta/9001", EntriesNum: 3, MemorySize: 128}},
		}},
	}
}

func requireL0InputsRetired(t *testing.T, mt *meta.Meta, inputIDs []int64) {
	t.Helper()
	for _, id := range inputIDs {
		seg := mt.GetSegment(context.Background(), id)
		require.Equal(t, commonpb.SegmentState_Dropped, seg.GetState())
		require.True(t, seg.GetCompacted())
	}
}

// A V3 delta target retired (dropped) by a concurrent compaction while the L0
// plan was executing must not wedge the task: saveSegmentMeta skips it before
// any manifest I/O, and the input L0 segments are still retired so the task
// reaches meta_saved instead of re-polling a permanent error forever.
func TestL0CompactionSaveSegmentMetaSkipsDroppedV3Target(t *testing.T) {
	basePath := "/tmp/milvus/insert_log/1/10/240"
	manifest7 := packed.MarshalManifestPath(basePath, 7)
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	inputs := []int64{140, 141}
	addL0SaveMetaFixture(t, mt, inputs, &datapb.SegmentInfo{
		ID:             240,
		State:          commonpb.SegmentState_Dropped,
		StorageVersion: storage.StorageV3,
		ManifestPath:   manifest7,
	})

	var commitCount atomic.Int32
	mockCommit := mockey.Mock((*meta.Meta).CommitSegmentManifests).To(
		func(m *meta.Meta, ctx context.Context, commits []meta.SegmentManifestCommit, extraOps ...meta.UpdateOperator) error {
			commitCount.Add(int32(len(commits)))
			return nil
		}).Build()
	defer mockCommit.UnPatch()

	task := NewL0CompactionTask(&datapb.CompactionTask{
		PlanID:        1,
		Type:          datapb.CompactionType_Level0DeleteCompaction,
		InputSegments: inputs,
	}, nil, mt, nil)

	require.NoError(t, task.SaveSegmentMeta([]*datapb.CompactionSegment{l0DeltaOutput(240, basePath)}))

	require.Zero(t, commitCount.Load(), "dropped target must not reach CommitSegmentManifests")
	require.Equal(t, manifest7, mt.GetSegment(context.Background(), 240).GetManifestPath())
	requireL0InputsRetired(t, mt, inputs)
}

// A target that passes the saveSegmentMeta health check but drops before the
// commit lands is skipped inside CommitSegmentManifests as a benign terminal
// outcome, so the batch still returns success. saveSegmentMeta must invoke the
// batch for the healthy target and let the input segments retire on its success;
// the per-target ErrSegmentNotFound swallow now lives in the primitive
// (TestCommitSegmentManifestsSkipsDroppedSegment).
func TestL0CompactionSaveSegmentMetaSwallowsNotFoundFromManifestCommit(t *testing.T) {
	basePath := "/tmp/milvus/insert_log/1/10/241"
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	inputs := []int64{142, 143}
	addL0SaveMetaFixture(t, mt, inputs, &datapb.SegmentInfo{
		ID:             241,
		State:          commonpb.SegmentState_Flushed,
		StorageVersion: storage.StorageV3,
		ManifestPath:   packed.MarshalManifestPath(basePath, 7),
	})

	var batchCalls atomic.Int32
	mockCommit := mockey.Mock((*meta.Meta).CommitSegmentManifests).To(
		func(m *meta.Meta, ctx context.Context, commits []meta.SegmentManifestCommit, extraOps ...meta.UpdateOperator) error {
			batchCalls.Add(1)
			// The primitive skips a target that vanished during manifest I/O and
			// still returns success, but the input-segment retirement folded into
			// the same batch (extraOps) still commits — simulate both.
			return m.UpdateSegmentsInfo(ctx, extraOps...)
		}).Build()
	defer mockCommit.UnPatch()

	task := NewL0CompactionTask(&datapb.CompactionTask{
		PlanID:        1,
		Type:          datapb.CompactionType_Level0DeleteCompaction,
		InputSegments: inputs,
	}, nil, mt, nil)

	require.NoError(t, task.SaveSegmentMeta([]*datapb.CompactionSegment{l0DeltaOutput(241, basePath)}))

	require.EqualValues(t, 1, batchCalls.Load())
	requireL0InputsRetired(t, mt, inputs)
}

// Any manifest commit failure other than a vanished segment must keep failing
// the save so the scheduler retries: the input segments stay live and the task
// does not reach meta_saved on a partially published result.
func TestL0CompactionSaveSegmentMetaFailsOnManifestCommitError(t *testing.T) {
	basePath := "/tmp/milvus/insert_log/1/10/242"
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	inputs := []int64{144}
	addL0SaveMetaFixture(t, mt, inputs, &datapb.SegmentInfo{
		ID:             242,
		State:          commonpb.SegmentState_Flushed,
		StorageVersion: storage.StorageV3,
		ManifestPath:   packed.MarshalManifestPath(basePath, 7),
	})

	mockCommit := mockey.Mock((*meta.Meta).CommitSegmentManifests).To(
		func(m *meta.Meta, ctx context.Context, commits []meta.SegmentManifestCommit, extraOps ...meta.UpdateOperator) error {
			return merr.WrapErrServiceInternalMsg("manifest commit failed")
		}).Build()
	defer mockCommit.UnPatch()

	task := NewL0CompactionTask(&datapb.CompactionTask{
		PlanID:        1,
		Type:          datapb.CompactionType_Level0DeleteCompaction,
		InputSegments: inputs,
	}, nil, mt, nil)

	require.Error(t, task.SaveSegmentMeta([]*datapb.CompactionSegment{l0DeltaOutput(242, basePath)}))

	seg := mt.GetSegment(context.Background(), 144)
	require.Equal(t, commonpb.SegmentState_Flushed, seg.GetState(), "inputs must not retire on a failed save")
	require.False(t, seg.GetCompacted())
}

// The batch's manifest generation must overlap rather than run serially: each
// mocked loon transaction (CommitSegmentManifests stage 2) blocks until all
// targets have entered, so a serial implementation stalls on the first and fails
// via the timeout error instead of hanging. This drives the real primitive end to
// end — atomic multi-lock acquisition, then the parallel per-target manifest I/O.
func TestL0CompactionSaveSegmentMetaCommitsV3TargetsInParallel(t *testing.T) {
	meta.MockManifestUpdateSubmissions(t)
	const targets = 3
	paramtable.Get().Save(paramtable.Get().DataCoordCfg.ManifestCommitConcurrency.Key, "16")
	defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.ManifestCommitConcurrency.Key)

	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	inputs := []int64{145}
	basePaths := make(map[int64]string, targets)
	targetInfos := make([]*datapb.SegmentInfo, 0, targets)
	output := make([]*datapb.CompactionSegment, 0, targets)
	for i := int64(0); i < targets; i++ {
		segID := 243 + i
		basePath := fmt.Sprintf("/tmp/milvus/insert_log/1/10/%d", segID)
		basePaths[segID] = basePath
		targetInfos = append(targetInfos, &datapb.SegmentInfo{
			ID:             segID,
			State:          commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath(basePath, 7),
		})
		output = append(output, l0DeltaOutput(segID, basePath))
	}
	addL0SaveMetaFixture(t, mt, inputs, targetInfos...)

	release := make(chan struct{})
	var entered atomic.Int32
	mockCommit := mockey.Mock(packed.CommitManifestUpdatesWithResultAsync).To(
		func(_ context.Context, _ *packed.ManifestIOContext, baseManifest string, _ *indexpb.StorageConfig, _ *packed.ManifestUpdates) (packed.ManifestUpdateResult, error) {
			if entered.Add(1) == targets {
				close(release)
			}
			select {
			case <-release:
				published, err := meta.AdvanceManifest(baseManifest, 1)
				return meta.MockManifestUpdateResult(published, nil), err
			case <-time.After(30 * time.Second):
				return meta.MockManifestUpdateResult("", nil), errors.New("v3 manifest commits did not overlap; batch fan-out is serial")
			}
		}).Build()
	defer mockCommit.UnPatch()

	task := NewL0CompactionTask(&datapb.CompactionTask{
		PlanID:        1,
		Type:          datapb.CompactionType_Level0DeleteCompaction,
		InputSegments: inputs,
	}, nil, mt, nil)

	require.NoError(t, task.SaveSegmentMeta(output))

	require.EqualValues(t, targets, entered.Load())
	requireL0InputsRetired(t, mt, inputs)
}

const l0PublicationNodeID = int64(7)

// newExecutingL0Task adds one L0 input and one V3 target to meta. It returns an
// executing task for them and the worker result that completes the task.
func newExecutingL0Task(t *testing.T, mt *meta.Meta, taskMeta *CompactionTaskMeta, planID int64) (*L0CompactionTask, *datapb.CompactionPlanResult) {
	t.Helper()
	input, target := planID*10+1, planID*10+2
	basePath := fmt.Sprintf("/tmp/milvus/insert_log/%d/10/%d", planID, target)
	for _, segment := range []*datapb.SegmentInfo{
		{
			ID:           input,
			CollectionID: planID,
			State:        commonpb.SegmentState_Flushed,
			Level:        datapb.SegmentLevel_L0,
		},
		{
			ID:             target,
			CollectionID:   planID,
			State:          commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath(basePath, 7),
		},
	} {
		require.NoError(t, mt.AddSegment(context.Background(), meta.NewSegmentInfo(segment)))
	}
	task := NewL0CompactionTask(&datapb.CompactionTask{
		PlanID:        planID,
		TriggerID:     planID,
		CollectionID:  planID,
		NodeID:        l0PublicationNodeID,
		Type:          datapb.CompactionType_Level0DeleteCompaction,
		State:         datapb.CompactionTaskState_executing,
		InputSegments: []int64{input},
	}, nil, mt, taskMeta)
	return task, &datapb.CompactionPlanResult{
		PlanID:   planID,
		State:    datapb.CompactionTaskState_completed,
		Segments: []*datapb.CompactionSegment{l0DeltaOutput(target, basePath)},
	}
}

func requireL0Published(t *testing.T, mt *meta.Meta, task *L0CompactionTask, published bool) {
	t.Helper()
	plan := task.GetTaskProto()
	input := mt.GetSegment(context.Background(), plan.GetInputSegments()[0])
	target := mt.GetSegment(context.Background(), plan.GetPlanID()*10+2)
	_, version, err := packed.UnmarshalManifestPath(target.GetManifestPath())
	require.NoError(t, err)
	if published {
		require.Equal(t, datapb.CompactionTaskState_completed, plan.GetState())
		require.Equal(t, commonpb.SegmentState_Dropped, input.GetState())
		require.EqualValues(t, 8, version)
		require.Len(t, target.GetDeltalogs(), 1)
		return
	}
	require.Equal(t, commonpb.SegmentState_Flushed, input.GetState())
	require.EqualValues(t, 7, version)
	require.Empty(t, target.GetDeltalogs())
}

// mockL0ManifestCommit replaces the object-storage half of a manifest commit.
func mockL0ManifestCommit(t *testing.T, before func(baseManifest string) error) {
	t.Helper()
	meta.MockManifestUpdateSubmissions(t)
	commit := mockey.Mock(packed.CommitManifestUpdatesWithResultAsync).To(
		func(_ context.Context, _ *packed.ManifestIOContext, baseManifest string, _ *indexpb.StorageConfig, _ *packed.ManifestUpdates) (packed.ManifestUpdateResult, error) {
			if err := before(baseManifest); err != nil {
				return packed.ManifestUpdateResult{}, err
			}
			published, err := meta.AdvanceManifest(baseManifest, 1)
			return meta.MockManifestUpdateResult(published, nil), err
		}).Build()
	t.Cleanup(func() { commit.UnPatch() })
}

func l0PlanMatcher(planID int64) any {
	return mock.MatchedBy(func(req *datapb.CompactionStateRequest) bool { return req.GetPlanID() == planID })
}

// A manifest commit that hangs in object storage must not stop the scheduler
// from polling and completing an L0 task of another collection.
func TestL0CompactionSlowManifestCommitDoesNotBlockOtherTasks(t *testing.T) {
	const slowPlan, otherPlan = int64(31), int64(32)
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	taskMeta := NewTestCompactionTaskMeta(t)
	slow, slowResult := newExecutingL0Task(t, mt, taskMeta, slowPlan)
	other, otherResult := newExecutingL0Task(t, mt, taskMeta, otherPlan)

	entered, blocked := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(blocked) })
	mockL0ManifestCommit(t, func(baseManifest string) error {
		if strings.Contains(baseManifest, fmt.Sprintf("/insert_log/%d/", slowPlan)) {
			close(entered)
			<-blocked
		}
		return nil
	})

	cluster := session.NewMockCluster(t)
	cluster.EXPECT().QueryCompaction(l0PublicationNodeID, l0PlanMatcher(slowPlan)).Return(slowResult, nil).Once()
	cluster.EXPECT().QueryCompaction(l0PublicationNodeID, l0PlanMatcher(otherPlan)).Return(otherResult, nil).Once()
	cluster.EXPECT().DropCompaction(l0PublicationNodeID, slowPlan).Return(nil).Once()
	cluster.EXPECT().DropCompaction(l0PublicationNodeID, otherPlan).Return(nil).Once()

	scheduler := globalTask.NewGlobalTaskScheduler(t.Context(), cluster)
	scheduler.Start()
	defer scheduler.Stop()
	defer release()

	scheduler.Enqueue(slow)
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the slow task never reached its manifest commit")
	}

	scheduler.Enqueue(other)
	require.Eventually(t, func() bool {
		return other.GetTaskProto().GetState() == datapb.CompactionTaskState_completed
	}, 10*time.Second, 10*time.Millisecond, "a blocked manifest commit stopped polling of another collection")
	requireL0Published(t, mt, other, true)
	require.Equal(t, datapb.CompactionTaskState_executing, slow.GetTaskProto().GetState())
	requireL0Published(t, mt, slow, false)

	release()
	require.Eventually(t, func() bool {
		return slow.GetTaskProto().GetState() == datapb.CompactionTaskState_completed
	}, 10*time.Second, 10*time.Millisecond)
	requireL0Published(t, mt, slow, true)
}

// After a failed commit the task keeps executing and the worker keeps the
// result, so a later poll publishes the same result.
func TestL0CompactionFailedPublicationKeepsWorkerResult(t *testing.T) {
	const planID = int64(33)
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	task, result := newExecutingL0Task(t, mt, NewTestCompactionTaskMeta(t), planID)

	var commits, drops atomic.Int32
	retryState := make(chan datapb.CompactionTaskState, 1)
	dropsBeforeRetry := make(chan int32, 1)
	mockL0ManifestCommit(t, func(string) error {
		if commits.Add(1) == 1 {
			return merr.WrapErrServiceInternalMsg("manifest commit failed")
		}
		retryState <- task.GetTaskProto().GetState()
		dropsBeforeRetry <- drops.Load()
		return nil
	})

	cluster := session.NewMockCluster(t)
	cluster.EXPECT().QueryCompaction(l0PublicationNodeID, l0PlanMatcher(planID)).Return(result, nil).Twice()
	cluster.EXPECT().DropCompaction(l0PublicationNodeID, planID).RunAndReturn(func(int64, int64) error {
		drops.Add(1)
		return nil
	}).Once()

	scheduler := globalTask.NewGlobalTaskScheduler(t.Context(), cluster)
	scheduler.Start()
	defer scheduler.Stop()
	scheduler.Enqueue(task)

	require.Eventually(t, func() bool { return drops.Load() == 1 }, 10*time.Second, 10*time.Millisecond)
	require.EqualValues(t, 2, commits.Load())
	require.Equal(t, datapb.CompactionTaskState_executing, <-retryState)
	require.Zero(t, <-dropsBeforeRetry, "the worker result must survive a failed publication")
	requireL0Published(t, mt, task, true)
}

func TestL0CompactionQueryTaskForPublication(t *testing.T) {
	newTask := func(t *testing.T) (*L0CompactionTask, *datapb.CompactionPlanResult, *meta.Meta, *CompactionTaskMeta) {
		mt, err := meta.NewMemoryMeta(t)
		require.NoError(t, err)
		taskMeta := NewTestCompactionTaskMeta(t)
		task, result := newExecutingL0Task(t, mt, taskMeta, 34)
		return task, result, mt, taskMeta
	}

	t.Run("completed is published only by the callback", func(t *testing.T) {
		task, result, mt, taskMeta := newTask(t)
		var commits atomic.Int32
		mockL0ManifestCommit(t, func(string) error {
			commits.Add(1)
			return nil
		})
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QueryCompaction(l0PublicationNodeID, l0PlanMatcher(34)).Return(result, nil).Once()

		publish := task.QueryTaskForPublication(cluster)
		require.NotNil(t, publish)
		require.Zero(t, commits.Load())
		require.Equal(t, datapb.CompactionTaskState_executing, task.GetTaskProto().GetState())
		require.Empty(t, taskMeta.GetCompactionTasks(), "polling must not save task meta")
		requireL0Published(t, mt, task, false)

		publish()
		require.EqualValues(t, 1, commits.Load())
		requireL0Published(t, mt, task, true)
	})

	t.Run("callback rejects inputs that changed after the poll", func(t *testing.T) {
		task, result, mt, _ := newTask(t)
		mockL0ManifestCommit(t, func(string) error {
			return merr.WrapErrServiceInternalMsg("must not commit a manifest")
		})
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QueryCompaction(l0PublicationNodeID, l0PlanMatcher(34)).Return(result, nil).Once()

		publish := task.QueryTaskForPublication(cluster)
		require.NotNil(t, publish)
		require.NoError(t, mt.UpdateSegmentsInfo(t.Context(),
			meta.UpdateStatusOperator(task.GetTaskProto().GetInputSegments()[0], commonpb.SegmentState_Dropped)))
		publish()
		require.Equal(t, datapb.CompactionTaskState_failed, task.GetTaskProto().GetState())
		require.NotEmpty(t, task.GetTaskProto().GetFailReason())
	})

	for _, tc := range []struct {
		name   string
		result *datapb.CompactionPlanResult
		err    error
		state  datapb.CompactionTaskState
	}{
		{"pipelining", &datapb.CompactionPlanResult{State: datapb.CompactionTaskState_pipelining}, nil, datapb.CompactionTaskState_executing},
		{"executing", &datapb.CompactionPlanResult{State: datapb.CompactionTaskState_executing}, nil, datapb.CompactionTaskState_executing},
		{"failed", &datapb.CompactionPlanResult{State: datapb.CompactionTaskState_failed}, nil, datapb.CompactionTaskState_failed},
		{"timeout", &datapb.CompactionPlanResult{State: datapb.CompactionTaskState_timeout}, nil, datapb.CompactionTaskState_timeout},
		{"unsupported state", &datapb.CompactionPlanResult{State: datapb.CompactionTaskState_analyzing}, nil, datapb.CompactionTaskState_failed},
		{"query error", nil, merr.WrapErrNodeNotFound(l0PublicationNodeID), datapb.CompactionTaskState_pipelining},
		{"nil result", nil, nil, datapb.CompactionTaskState_pipelining},
	} {
		t.Run(tc.name+" is handled by the poll", func(t *testing.T) {
			task, _, mt, _ := newTask(t)
			cluster := session.NewMockCluster(t)
			cluster.EXPECT().QueryCompaction(l0PublicationNodeID, l0PlanMatcher(34)).Return(tc.result, tc.err).Once()

			require.Nil(t, task.QueryTaskForPublication(cluster))
			require.Equal(t, tc.state, task.GetTaskProto().GetState())
			if tc.state == datapb.CompactionTaskState_pipelining {
				require.EqualValues(t, meta.NullNodeID, task.GetTaskProto().GetNodeID())
			}
			requireL0Published(t, mt, task, false)
		})
	}
}

// TestSelectFlushedSegment_RespectsCommitTimestamp verifies that import segments
// with a commit_timestamp are excluded from L0 compaction when the trigger
// position is before the commit_timestamp.
func TestSelectFlushedSegment_RespectsCommitTimestamp(t *testing.T) {
	channel := "ch-1"

	// Import segment: start_position.ts=1000, commit_ts=5000.
	// Its effective timestamp is 5000 (controlled by segmentEffectiveTs).
	importSeg := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID:              777,
		CollectionID:    1,
		PartitionID:     10,
		InsertChannel:   channel,
		State:           commonpb.SegmentState_Flushed,
		Level:           datapb.SegmentLevel_L1,
		CommitTimestamp: 5000,
		StartPosition:   &msgpb.MsgPosition{Timestamp: 1000},
	}}

	// applyFilters applies a SegmentFilter slice to a candidate list,
	// mirroring what meta.SelectSegments does internally.
	applyFilters := func(candidates []*meta.SegmentInfo, filters ...meta.SegmentFilter) []*meta.SegmentInfo {
		var result []*meta.SegmentInfo
		for _, seg := range candidates {
			pass := true
			for _, f := range filters {
				if !f.Match(seg) {
					pass = false
					break
				}
			}
			if pass {
				result = append(result, seg)
			}
		}
		return result
	}

	makeTask := func(triggerTs uint64) *L0CompactionTask {
		mockAlloc := allocator.NewMockAllocator(t)
		mockMeta := newTestCompactionMeta(t)
		mockMeta.EXPECT().SelectSegments(mock.Anything, mock.Anything, mock.Anything).
			RunAndReturn(func(ctx context.Context, filters ...meta.SegmentFilter) []*meta.SegmentInfo {
				return applyFilters([]*meta.SegmentInfo{importSeg}, filters...)
			})
		return NewL0CompactionTask(&datapb.CompactionTask{
			PlanID:       1,
			TriggerID:    19530,
			CollectionID: 1,
			PartitionID:  10,
			Type:         datapb.CompactionType_Level0DeleteCompaction,
			Channel:      channel,
			Pos:          &msgpb.MsgPosition{Timestamp: triggerTs},
		}, mockAlloc, mockMeta, nil)
	}

	t.Run("import segment not selected when trigger pos < commit_timestamp", func(t *testing.T) {
		// triggerTs=3000 < commit_ts=5000 → segment must NOT be selected
		task := makeTask(3000)
		selected, _, err := task.SelectFlushedSegment()
		assert.NoError(t, err)
		assert.Empty(t, selected, "import segment with commit_ts=5000 must not be selected at triggerTs=3000")
	})

	t.Run("import segment selected when trigger pos > commit_timestamp", func(t *testing.T) {
		// triggerTs=6000 > commit_ts=5000 → segment must be selected
		task := makeTask(6000)
		selected, _, err := task.SelectFlushedSegment()
		assert.NoError(t, err)
		assert.Len(t, selected, 1, "import segment with commit_ts=5000 must be selected at triggerTs=6000")
		assert.Equal(t, int64(777), selected[0].GetID())
	})
}
