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
	"fmt"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// failAfterIDs models a SaveByBatch which commits only the named segment keys
// and returns an error before SegmentMeta publishes any of the update.
type frozenBatchCatalog struct {
	StubCatalog
	durable      map[int64]*datapb.SegmentInfo
	failAfterIDs map[int64]bool
	failJobSave  error
	writes       int
}

func (c *frozenBatchCatalog) Update(ctx context.Context, actions ...metastore.UpdateAction) error {
	if metastore.Writes(actions, metastore.SegmentType) {
		var saves []*datapb.SegmentInfo
		var deletes []*datapb.SegmentInfo
		for _, action := range actions {
			seg, ok := action.Entry.(*datapb.SegmentInfo)
			if !ok {
				continue
			}
			if action.Type == metastore.ActionDelete {
				deletes = append(deletes, seg)
			} else {
				saves = append(saves, seg)
			}
		}
		for _, s := range deletes {
			delete(c.durable, s.GetID())
		}
		if len(saves) > 0 {
			c.writes++
			for _, s := range saves {
				if c.failAfterIDs == nil || c.failAfterIDs[s.GetID()] {
					c.durable[s.GetID()] = proto.Clone(s).(*datapb.SegmentInfo)
				}
			}
			if c.failAfterIDs != nil {
				return merr.WrapErrServiceUnavailableMsg("partial catalog write")
			}
		}
		return nil
	}
	if len(actions) == 1 && actions[0].Type != metastore.ActionDelete {
		if job, ok := actions[0].Entry.(*datapb.ExternalCollectionRefreshJob); ok {
			if err := c.StubCatalog.SaveExternalCollectionRefreshJob(ctx, job); err != nil {
				return err
			}
			if c.failJobSave != nil {
				return c.failJobSave
			}
			return nil
		}
	}
	return c.StubCatalog.Update(ctx, actions...)
}

func (c *frozenBatchCatalog) UpdateAtomic(ctx context.Context, actions ...metastore.UpdateAction) error {
	return c.Update(ctx, actions...)
}

const frozenTestJob = int64(99)

func frozenTestSegment(id int64) *datapb.SegmentInfo {
	s := newTestExternalRefreshSegment(id, 1, id)
	s.ManifestPath = packed.MarshalManifestPath(fmt.Sprintf("segment/%d", id), 1)
	s.State = commonpb.SegmentState_Flushed
	s.PartitionID = 1
	s.InsertChannel = "v1"
	return s
}

type frozenFixture struct {
	checker      *externalCollectionRefreshChecker
	catalog      *frozenBatchCatalog
	ready        error
	reconcileErr error
}

func newFrozenFixture(t *testing.T, kept, newIDs []int64, fenced bool) *frozenFixture {
	t.Helper()
	f := &frozenFixture{
		catalog: &frozenBatchCatalog{durable: map[int64]*datapb.SegmentInfo{}},
		ready:   merr.WrapErrServiceNotReadyMsg("building"),
	}
	mt := meta.NewEmptyTestMeta()
	mt.Ctx = t.Context()
	mt.Catalog = f.catalog
	schema := ExternalRefreshIndexSchema("s3://bucket/v2", `{"format":"parquet"}`)
	schema.Properties = []*commonpb.KeyValuePair{
		{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"},
		{Key: common.ExternalCollectionNoRawDataFrozenKey, Value: "true"},
	}
	mt.AddCollection(&meta.CollectionInfo{ID: 1, VChannelNames: []string{"v1"}, Partitions: []int64{1}, Schema: schema})
	for _, id := range []int64{1, 2} {
		seg := frozenTestSegment(id)
		seg.TextStatsLogs = map[int64]*datapb.TextIndexStats{101: {Files: []string{"baseline"}}}
		f.catalog.durable[id] = proto.Clone(seg).(*datapb.SegmentInfo)
		mt.Segments.SetSegment(id, meta.NewSegmentInfo(seg))
	}
	jobs, err := NewExternalCollectionRefreshMeta(t.Context(), f.catalog)
	require.NoError(t, err)
	var incoming []*datapb.SegmentInfo
	for _, id := range newIDs {
		incoming = append(incoming, frozenTestSegment(id))
	}
	addManagerOwnershipTask(t, jobs, &datapb.ExternalCollectionRefreshTask{
		TaskId: 100, JobId: frozenTestJob, CollectionId: 1, State: indexpb.JobState_JobStateFinished, ResultReady: true, KeptSegments: kept, UpdatedSegments: incoming,
	}, 1, 2)
	job := &datapb.ExternalCollectionRefreshJob{
		JobId: frozenTestJob, CollectionId: 1, TaskIds: []int64{100}, StartTime: 1,
		ExternalSource: schema.ExternalSource, ExternalSpec: schema.ExternalSpec,
		State: indexpb.JobState_JobStateInProgress,
	}
	if fenced {
		job.TransformStartAfterTimeticks = map[string]uint64{"v1": 20}
	}
	require.NoError(t, jobs.AddJob(job))
	m := &Manager{mt: mt, refreshMeta: jobs}
	f.checker = NewRefreshChecker(t.Context(), mt, nil, jobs, make(chan struct{}), nil, m.applyFinishedJobSegments, nil, nil, nil)
	mt.ValidateNoRawDataRefreshReady = func(_ context.Context, _, id int64) error {
		require.Equal(t, frozenTestJob, id)
		return f.ready
	}
	mt.RecomputeFrozenDataView = func(context.Context, int64) error { return f.reconcileErr }
	f.checker.publishJobInfo = func(context.Context, *datapb.ExternalCollectionRefreshJob) error { return nil }
	return f
}

func (f *frozenFixture) job() *datapb.ExternalCollectionRefreshJob {
	return f.checker.refreshMeta.GetJob(frozenTestJob)
}

func (f *frozenFixture) tick() { f.checker.AggregateJobState(f.job()) }

func (f *frozenFixture) assertView(t *testing.T, ids ...int64) {
	t.Helper()
	projection, err := f.checker.mt.LoadableProjection(t.Context(), 1, nil)
	require.NoError(t, err)
	var actual []int64
	var rows int64
	for _, id := range ids {
		rows += id
	}
	for _, s := range projection {
		actual = append(actual, s.SegmentID)
	}
	require.ElementsMatch(t, ids, actual)
	require.Equal(t, rows, f.checker.mt.GetNumRowsOfCollection(t.Context(), 1))
	require.Equal(t, rows, f.checker.mt.GetNumRowsOfPartition(t.Context(), 1, 1))
}

func (f *frozenFixture) recover(t *testing.T) {
	t.Helper()
	mt := f.checker.mt
	// Rebuild the segment cache from only the keys that reached the catalog.
	fresh := meta.NewEmptyTestMeta()
	fresh.AddCollection(mt.GetCollection(1))
	mt.MetaStore, mt.Segments = fresh.MetaStore, fresh.Segments
	for id, s := range f.catalog.durable {
		mt.Segments.SetSegment(id, meta.NewSegmentInfo(proto.Clone(s).(*datapb.SegmentInfo)))
	}
	clear(f.checker.partialPrepares)
	jobs, err := NewExternalCollectionRefreshMeta(t.Context(), f.catalog, WithExternalCollectionRefreshResultStore(f.checker.refreshMeta.resultStore))
	require.NoError(t, err)
	f.checker.refreshMeta = jobs
	mgr := &Manager{mt: mt, refreshMeta: jobs}
	f.checker.applyJobInfo = mgr.applyFinishedJobSegments
	require.NoError(t, ReconcileFrozenRefreshJobs(t.Context(), mt, f.checker.refreshMeta))
}

func TestFrozenRefreshGenerationCommit(t *testing.T) {
	for _, tc := range []struct {
		name               string
		kept, newIDs, want []int64
		fenced             bool
	}{
		{"incremental", []int64{1, 2}, []int64{3}, []int64{1, 2, 3}, true},
		{"partial replacement", []int64{1}, []int64{3}, []int64{1, 3}, false},
		{"deletion", []int64{2}, nil, []int64{2}, true},
		{"source switch", nil, []int64{3, 4}, []int64{3, 4}, true},
		{"no change", []int64{1, 2}, nil, []int64{1, 2}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFrozenFixture(t, tc.kept, tc.newIDs, tc.fenced)
			f.tick()
			require.Equal(t, phaseWaiting, f.job().GetFrozenRefreshPhase())
			require.EqualValues(t, 90, f.job().GetProgress())
			f.assertView(t, 1, 2)
			f.recover(t)
			f.assertView(t, 1, 2)
			f.ready = nil
			f.tick()
			f.assertView(t, tc.want...)
			require.Equal(t, indexpb.JobState_JobStateFinished, f.job().GetState())
			require.EqualValues(t, 100, f.job().GetProgress())
			var phases []datapb.FrozenRefreshPhase
			for _, job := range f.catalog.jobs {
				phases = append(phases, job.GetFrozenRefreshPhase())
			}
			require.Equal(t, []datapb.FrozenRefreshPhase{phaseNone, phasePreparing, phaseWaiting, phaseCommitting, phaseCommitting}, phases)
			if len(tc.kept) == 2 && len(tc.newIDs) == 0 {
				require.Zero(t, f.catalog.writes)
			}
		})
	}
}

func TestFrozenRefreshPrepareReplay(t *testing.T) {
	f := newFrozenFixture(t, []int64{1}, []int64{3, 4}, true)
	f.catalog.failAfterIDs = map[int64]bool{2: true, 3: true}
	f.tick()
	require.Equal(t, phasePreparing, f.job().GetFrozenRefreshPhase())
	require.True(t, f.catalog.durable[3].GetIsInvisible())
	f.assertView(t, 1, 2)
	// A durable candidate's metadata may already be newer than the worker result.
	newer := f.catalog.durable[3]
	newer.ManifestPath = packed.MarshalManifestPath("segment/3", 2)
	newer.Binlogs = nil // V3 recovery reconstructs row counts from segment metadata.
	newer.JsonKeyStats = map[int64]*datapb.JsonKeyStats{102: {FieldID: 102}}
	newer.TextStatsLogs = map[int64]*datapb.TextIndexStats{101: {Files: []string{"newer"}}}
	f.catalog.failAfterIDs = nil
	f.recover(t)
	f.assertView(t, 1, 2)
	f.tick()
	require.Equal(t, phaseWaiting, f.job().GetFrozenRefreshPhase())
	got := f.checker.mt.GetSegment(t.Context(), 3)
	require.Equal(t, newer.ManifestPath, got.GetManifestPath())
	require.Empty(t, got.GetBinlogs())
	require.EqualValues(t, 102, got.GetJsonKeyStats()[102].GetFieldID())
	require.Equal(t, []string{"newer"}, got.GetTextStatsLogs()[101].GetFiles())
	require.True(t, meta.IsFrozenRefreshCandidateForJob(f.checker.mt.GetSegment(t.Context(), 4), frozenTestJob))
}

func TestFrozenRefreshCommitRecovery(t *testing.T) {
	f := newFrozenFixture(t, nil, []int64{3, 4}, true)
	f.tick()
	f.ready = nil
	f.catalog.failAfterIDs = map[int64]bool{1: true, 3: true}
	f.tick()
	require.Equal(t, phaseCommitting, f.job().GetFrozenRefreshPhase())
	f.checker.tryTimeoutJob(f.job())
	require.Equal(t, phaseCommitting, f.job().GetFrozenRefreshPhase())
	require.False(t, f.catalog.durable[3].GetIsInvisible())
	require.True(t, f.catalog.durable[4].GetIsInvisible())
	f.assertView(t, 1, 2)
	f.catalog.failAfterIDs = nil
	before := uint64(time.Now().UnixNano())
	f.recover(t)
	require.GreaterOrEqual(t, f.catalog.durable[2].GetDroppedAt(), before)
	firstDrop := f.catalog.durable[1].GetDroppedAt()
	f.assertView(t, 3, 4)
	f.reconcileErr = merr.WrapErrServiceNotReadyMsg("view pending")
	f.tick()
	require.Equal(t, indexpb.JobState_JobStateInProgress, f.job().GetState())
	f.reconcileErr = nil
	f.tick()
	require.Equal(t, indexpb.JobState_JobStateFinished, f.job().GetState())
	require.Equal(t, firstDrop, f.catalog.durable[1].GetDroppedAt())
}

func TestFrozenRefreshAbortRestoresBaseline(t *testing.T) {
	for _, tc := range []struct {
		name             string
		newIDs           []int64
		partial, timeout bool
		reason           string
	}{
		{"terminal build", []int64{3}, false, false, "build failed"},
		{"wait timeout", []int64{3}, false, true, "previous frozen generation"},
		{"prepare timeout", []int64{3, 4}, true, true, "previous frozen generation"},
		{"same ID patch", []int64{2}, false, false, "cannot patch baseline"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFrozenFixture(t, []int64{1}, tc.newIDs, false)
			if tc.partial {
				f.catalog.failAfterIDs = map[int64]bool{2: true, 3: true}
			}
			f.tick()
			if tc.timeout {
				f.catalog.failAfterIDs = nil
				f.checker.tryTimeoutJob(f.job())
			} else if f.job().GetFrozenRefreshPhase() == phaseWaiting {
				f.ready = merr.WrapErrIndexBuildFailedMsg("build failed")
				f.tick()
			}
			job := f.job()
			require.Equal(t, indexpb.JobState_JobStateFailed, job.GetState())
			require.Equal(t, phaseAborting, job.GetFrozenRefreshPhase())
			require.Contains(t, job.GetFailReason(), tc.reason)
			mgr := &Manager{mt: f.checker.mt, refreshMeta: f.checker.refreshMeta}
			_, pending := mgr.HasPendingSchemaPublish(1, "v1", "")
			require.False(t, pending)
			notified := false
			f.checker.onJobFinished = func(context.Context, *datapb.ExternalCollectionRefreshJob) { notified = true }
			f.checker.ensureJobFinishedNotified(job)
			require.False(t, notified)
			require.Nil(t, mgr.refreshMeta.GetActiveJobByCollectionID(1))
			f.recover(t)
			f.assertView(t, 1, 2)
			r := f.catalog.durable[2]
			require.Zero(t, r.GetPendingFrozenRefreshJobId())
			require.Equal(t, commonpb.SegmentState_Flushed, r.GetState())
			require.Equal(t, []string{"baseline"}, r.GetTextStatsLogs()[101].GetFiles())
			for _, id := range tc.newIDs {
				if id > 2 && f.catalog.durable[id] != nil {
					require.Equal(t, commonpb.SegmentState_Dropped, f.catalog.durable[id].GetState())
					require.NotZero(t, f.catalog.durable[id].GetDroppedAt())
				}
			}
		})
	}
}

func TestFrozenRefreshNudgesOnlyCandidateGeneration(t *testing.T) {
	f := newFrozenFixture(t, []int64{1}, []int64{3}, true)
	f.checker.indexMeta = &index.IndexMeta{}
	check := mockey.Mock((*index.IndexMeta).GetUnindexedSegments).To(func(_ *index.IndexMeta, _ int64, ids []int64) []int64 {
		require.ElementsMatch(t, []int64{1, 3}, ids)
		return []int64{3}
	}).Build()
	defer check.UnPatch()
	nudge := mockey.Mock((*externalCollectionRefreshChecker).nudgeIndexBuilds).To(func(_ *externalCollectionRefreshChecker, _ *datapb.ExternalCollectionRefreshJob, ids []int64) {
		require.Equal(t, []int64{3}, ids)
	}).Build()
	defer nudge.UnPatch()
	f.tick()
	require.EqualValues(t, 95, f.job().GetProgress())
}

func TestFrozenRefreshAbortRecoveryAndNextPlan(t *testing.T) {
	f := newFrozenFixture(t, []int64{1}, []int64{3}, true)
	f.tick()
	f.catalog.failAfterIDs = map[int64]bool{3: true}
	f.ready = merr.WrapErrDataIntegrityMsg("broken candidate")
	f.tick()
	require.Equal(t, phaseAborting, f.job().GetFrozenRefreshPhase())
	require.Equal(t, indexpb.JobState_JobStateInProgress, f.job().GetState())
	require.NotNil(t, f.checker.refreshMeta.GetActiveJobByCollectionID(1))
	f.catalog.failAfterIDs = nil
	f.recover(t)
	f.assertView(t, 1, 2)
	require.Equal(t, indexpb.JobState_JobStateFailed, f.job().GetState())
	require.Zero(t, f.catalog.durable[2].GetPendingFrozenRefreshJobId())

	mgr := &Manager{ctx: t.Context(), mt: f.checker.mt, checker: f.checker, refreshMeta: f.checker.refreshMeta, allocator: &stubAllocator{nextID: 1000}}
	explore := mockey.Mock((*Manager).exploreExternalFiles).Return([]packed.FileInfo{{FilePath: "next.parquet", NumRows: 20}}, "explore", nil).Build()
	defer explore.UnPatch()
	read := mockey.Mock(packed.ReadFragmentsFromManifest).To(func(manifest string, _ *indexpb.StorageConfig, _ []string) ([]packed.Fragment, error) {
		return []packed.Fragment{{FilePath: manifest + ".parquet"}}, nil
	}).Build()
	defer read.UnPatch()
	next := &datapb.ExternalCollectionRefreshJob{CollectionId: 1, JobId: 1000, State: indexpb.JobState_JobStateInit, ExternalSpec: f.job().GetExternalSpec(), ExternalSource: "s3://bucket/v3"}
	require.NoError(t, mgr.refreshMeta.AddJob(next))
	_, err := mgr.createTasksForJob(t.Context(), next)
	require.NoError(t, err)
	tasks, err := mgr.refreshMeta.GetCommittedTasksByJobID(next.GetJobId())
	require.NoError(t, err)
	var owned []int64
	for _, task := range tasks {
		owned = append(owned, task.GetOwnedSegmentIds()...)
	}
	require.ElementsMatch(t, []int64{1, 2}, owned)
}

func TestFrozenRefreshPrepareRejectsConflicts(t *testing.T) {
	for _, tc := range []struct {
		name      string
		id, owner int64
		invisible bool
		state     commonpb.SegmentState
	}{
		{"kept dropped", 1, 0, false, commonpb.SegmentState_Dropped},
		{"kept marked", 1, 42, false, commonpb.SegmentState_Flushed},
		{"superseded foreign owner", 2, 42, false, commonpb.SegmentState_Flushed},
		{"superseded invisible", 2, 0, true, commonpb.SegmentState_Flushed},
		{"visible candidate collision", 3, 0, false, commonpb.SegmentState_Flushed},
		{"foreign candidate collision", 3, 42, true, commonpb.SegmentState_Flushed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFrozenFixture(t, []int64{1}, []int64{3}, true)
			seg := frozenTestSegment(tc.id)
			seg.PendingFrozenRefreshJobId, seg.IsInvisible, seg.State = tc.owner, tc.invisible, tc.state
			f.checker.mt.Segments.SetSegment(tc.id, meta.NewSegmentInfo(seg))
			f.tick()
			require.Equal(t, indexpb.JobState_JobStateFailed, f.job().GetState())
			require.Zero(t, f.catalog.writes)
			require.Equal(t, tc.owner, f.checker.mt.GetSegment(t.Context(), tc.id).GetPendingFrozenRefreshJobId())
		})
	}
}

func TestFrozenRefreshForwardOnlyPublication(t *testing.T) {
	f := newFrozenFixture(t, []int64{1}, []int64{3}, true)
	f.ready = nil
	f.checker.publishJobInfo = func(context.Context, *datapb.ExternalCollectionRefreshJob) error {
		return merr.WrapErrServiceUnavailableMsg("refresh view")
	}
	f.tick()
	f.assertView(t, 1, 3)
	require.Equal(t, phaseCommitting, f.job().GetFrozenRefreshPhase())
	for _, fail := range []func() (bool, error){
		func() (bool, error) { return f.checker.refreshMeta.BeginFrozenRefreshAbort(frozenTestJob, "timeout") },
		func() (bool, error) {
			return f.checker.refreshMeta.UpdateJobState(frozenTestJob, indexpb.JobState_JobStateFailed, "timeout")
		},
	} {
		applied, err := fail()
		require.NoError(t, err)
		require.False(t, applied)
	}
	require.NoError(t, f.checker.refreshMeta.UpdateJobProgress(frozenTestJob, 100))
	require.EqualValues(t, 99, f.job().GetProgress())
	f.checker.publishJobInfo = func(context.Context, *datapb.ExternalCollectionRefreshJob) error { return nil }
	f.tick()
	require.Equal(t, indexpb.JobState_JobStateFinished, f.job().GetState())
}

func TestFrozenRefreshLegacyWaitResumesWithoutApply(t *testing.T) {
	for _, tc := range []struct {
		name            string
		fenced, applied bool
		started         int64
	}{
		{"control wait marker", false, false, 1},
		{"fenced apply marker", true, true, 0},
		{"control apply marker", false, true, 0},
		{"fenced wait marker", true, false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFrozenFixture(t, []int64{1}, []int64{3}, tc.fenced)
			_, err := f.checker.refreshMeta.mutateJob(frozenTestJob, "restore pre-upgrade job", func(job *datapb.ExternalCollectionRefreshJob) (bool, error) {
				job.SegmentsApplied, job.IndexWaitStartedTime = tc.applied, tc.started
				return false, nil
			})
			require.NoError(t, err)
			f.checker.applyJobInfo = func(context.Context, *datapb.ExternalCollectionRefreshJob) error {
				t.Fatal("pre-upgrade results already applied")
				return nil
			}
			f.checker.mt.ValidateNoRawDataSegmentsReady = func(context.Context, int64) error { return nil }
			f.tick()
			require.Equal(t, phaseNone, f.job().GetFrozenRefreshPhase())
			require.Equal(t, indexpb.JobState_JobStateFinished, f.job().GetState())
			require.Zero(t, f.catalog.writes)
		})
	}
}

func TestFrozenRefreshWorkerCannotSetOwner(t *testing.T) {
	seg := frozenTestSegment(3)
	seg.PendingFrozenRefreshJobId = 123
	normalized := normalizeExternalRefreshUpdatedSegment(seg, 1, 1, "v1")
	require.Zero(t, normalized.GetPendingFrozenRefreshJobId())
	require.EqualValues(t, 123, seg.GetPendingFrozenRefreshJobId())
}

func TestFrozenRefreshDefersSchemaPublishUntilCommit(t *testing.T) {
	t.Run("abort leaves schema on v1 across restart", func(t *testing.T) {
		f := newFrozenFixture(t, []int64{1}, []int64{3}, true)
		f.checker.mt.GetCollection(1).Schema.ExternalSource = "s3://bucket/v1"
		older := &datapb.ExternalCollectionRefreshJob{
			JobId:          frozenTestJob - 1,
			CollectionId:   1,
			ExternalSource: "s3://bucket/v1",
			ExternalSpec:   `{"format":"parquet"}`,
			State:          indexpb.JobState_JobStateFinished,
			StartTime:      1,
			EndTime:        2,
			Progress:       100,
		}
		require.NoError(t, f.checker.refreshMeta.AddJob(older))

		var publishedSources []string
		mgr := &Manager{
			mt:               f.checker.mt,
			refreshMeta:      f.checker.refreshMeta,
			notifiedJobs:     make(map[int64]bool),
			cleanedJobs:      make(map[int64]struct{}),
			collectionGetter: func(context.Context, int64) (*meta.CollectionInfo, error) { return f.checker.mt.GetCollection(1), nil },
			schemaUpdater: func(_ context.Context, _ int64, src, _ string) error {
				publishedSources = append(publishedSources, src)
				f.checker.mt.GetCollection(1).Schema.ExternalSource = src
				return nil
			},
		}
		f.checker.onJobFinished = mgr.handleJobFinished
		f.checker.publishSchema = mgr.publishExternalSchema

		f.tick()
		require.Equal(t, phaseWaiting, f.job().GetFrozenRefreshPhase())
		f.checker.ensureJobFinishedNotified(f.job())
		require.Empty(t, publishedSources, "Preparing/Waiting must not mutate collection schema")
		require.Equal(t, "s3://bucket/v1", f.checker.mt.GetCollection(1).Schema.GetExternalSource())

		f.ready = merr.WrapErrIndexBuildFailedMsg("build failed")
		f.tick()
		require.Equal(t, indexpb.JobState_JobStateFailed, f.job().GetState())
		require.Equal(t, phaseAborting, f.job().GetFrozenRefreshPhase())
		f.checker.ensureJobFinishedNotified(f.job())
		require.Empty(t, publishedSources, "aborted refresh must not mutate collection schema")
		require.Equal(t, "s3://bucket/v1", f.checker.mt.GetCollection(1).Schema.GetExternalSource())

		// Restart: schema stays v1, older job is a no-op, and aborted job can GC normally.
		f.recover(t)
		mgr.refreshMeta = f.checker.refreshMeta
		mgr.notifiedJobs = make(map[int64]bool)
		mgr.cleanedJobs = make(map[int64]struct{})
		mgr.handleJobFinished(t.Context(), older)
		require.Empty(t, publishedSources)
		_, pending := mgr.HasPendingSchemaPublish(1, "s3://bucket/v1", `{"format":"parquet"}`)
		require.False(t, pending)
		require.True(t, mgr.canGCJob(f.job()))
	})

	t.Run("commit publishes v2 schema before Finished and retries transient error", func(t *testing.T) {
		f := newFrozenFixture(t, []int64{1}, []int64{3}, true)
		f.checker.mt.GetCollection(1).Schema.ExternalSource = "s3://bucket/v1"
		failOnce := true
		var publishedSources []string
		mgr := &Manager{
			mt:               f.checker.mt,
			refreshMeta:      f.checker.refreshMeta,
			notifiedJobs:     make(map[int64]bool),
			cleanedJobs:      make(map[int64]struct{}),
			collectionGetter: func(context.Context, int64) (*meta.CollectionInfo, error) { return f.checker.mt.GetCollection(1), nil },
			schemaUpdater: func(_ context.Context, _ int64, src, _ string) error {
				if failOnce {
					failOnce = false
					return merr.WrapErrServiceUnavailable("wal unavailable")
				}
				publishedSources = append(publishedSources, src)
				f.checker.mt.GetCollection(1).Schema.ExternalSource = src
				return nil
			},
		}
		f.checker.onJobFinished = mgr.handleJobFinished
		f.checker.publishSchema = mgr.publishExternalSchema

		f.tick()
		require.Equal(t, phaseWaiting, f.job().GetFrozenRefreshPhase())
		require.Equal(t, "s3://bucket/v1", f.checker.mt.GetCollection(1).Schema.GetExternalSource())

		f.ready = nil
		f.tick()
		// Transient schema update failure holds the job in Committing (forward-only).
		require.Equal(t, phaseCommitting, f.job().GetFrozenRefreshPhase())
		require.Equal(t, indexpb.JobState_JobStateInProgress, f.job().GetState())
		require.Empty(t, publishedSources)

		f.tick()
		require.Equal(t, indexpb.JobState_JobStateFinished, f.job().GetState())
		require.Equal(t, []string{"s3://bucket/v2"}, publishedSources)
		require.Equal(t, "s3://bucket/v2", f.checker.mt.GetCollection(1).Schema.GetExternalSource())
	})

	t.Run("processJob does not publish schema if Committing segment write fails", func(t *testing.T) {
		f := newFrozenFixture(t, []int64{1}, []int64{3}, true)
		f.checker.mt.GetCollection(1).Schema.ExternalSource = "s3://bucket/v1"
		_, err := f.checker.refreshMeta.mutateJob(frozenTestJob, "setFreshStartTime", func(job *datapb.ExternalCollectionRefreshJob) (bool, error) {
			job.StartTime = time.Now().UnixMilli()
			return false, nil
		})
		require.NoError(t, err)
		var publishedSources []string
		mgr := &Manager{
			mt:               f.checker.mt,
			refreshMeta:      f.checker.refreshMeta,
			notifiedJobs:     make(map[int64]bool),
			cleanedJobs:      make(map[int64]struct{}),
			collectionGetter: func(context.Context, int64) (*meta.CollectionInfo, error) { return f.checker.mt.GetCollection(1), nil },
			schemaUpdater: func(_ context.Context, _ int64, src, _ string) error {
				publishedSources = append(publishedSources, src)
				f.checker.mt.GetCollection(1).Schema.ExternalSource = src
				return nil
			},
		}
		f.checker.onJobFinished = mgr.handleJobFinished
		f.checker.publishSchema = mgr.publishExternalSchema

		f.checker.processJob(f.job())
		require.Equal(t, phaseWaiting, f.job().GetFrozenRefreshPhase())

		// Fail segment flip during Committing; processJob's ensureJobFinishedNotified must NOT publish v2 yet.
		f.ready = nil
		f.catalog.failAfterIDs = map[int64]bool{}
		f.checker.processJob(f.job())
		f.catalog.failAfterIDs = nil
		require.Equal(t, phaseCommitting, f.job().GetFrozenRefreshPhase())
		require.Equal(t, indexpb.JobState_JobStateInProgress, f.job().GetState())
		require.Empty(t, publishedSources, "processJob must not publish v2 schema while segment commit failed")
		require.Equal(t, "s3://bucket/v1", f.checker.mt.GetCollection(1).Schema.GetExternalSource())
		f.assertView(t, 1, 2)

		// Next pass commits segments first, then publishes v2 schema and finishes.
		f.checker.processJob(f.job())
		require.Equal(t, indexpb.JobState_JobStateFinished, f.job().GetState())
		require.Equal(t, []string{"s3://bucket/v2"}, publishedSources)
		f.assertView(t, 1, 3)
	})
}

func TestFrozenRefreshCommitCompletesWhenCollectionDropped(t *testing.T) {
	f := newFrozenFixture(t, []int64{1}, []int64{3}, true)
	f.tick()
	f.ready = nil
	f.checker.mt.RecomputeFrozenDataView = func(context.Context, int64) error {
		return merr.WrapErrCollectionNotFound(1)
	}
	f.tick()
	require.Equal(t, indexpb.JobState_JobStateFinished, f.job().GetState())
}

func TestFrozenRefreshAmbiguousCommitBlocksTimeoutAbort(t *testing.T) {
	f := newFrozenFixture(t, []int64{1}, []int64{3}, true)
	f.tick()
	require.Equal(t, phaseWaiting, f.job().GetFrozenRefreshPhase())

	// Simulate an ambiguous etcd timeout on BeginFrozenRefreshCommit:
	// the catalog persists Committing, then returns an error so memory stays Waiting.
	f.ready = nil
	f.catalog.failJobSave = merr.WrapErrServiceUnavailable("etcd timeout")
	f.tick()
	f.catalog.failJobSave = nil
	require.Equal(t, phaseWaiting, f.job().GetFrozenRefreshPhase())

	// Timeout must not overturn the locked commit decision with Aborting.
	applied, err := f.checker.refreshMeta.BeginFrozenRefreshAbort(frozenTestJob, "timeout")
	require.NoError(t, err)
	require.False(t, applied)
	f.checker.tryTimeoutJob(f.job())
	require.Equal(t, phaseWaiting, f.job().GetFrozenRefreshPhase())

	// Next tick retries Commit and finishes cleanly.
	f.tick()
	require.Equal(t, indexpb.JobState_JobStateFinished, f.job().GetState())
	f.assertView(t, 1, 3)
}

func TestFrozenRefreshAmbiguousAbortBlocksWaiting(t *testing.T) {
	f := newFrozenFixture(t, []int64{1}, []int64{3}, true)
	applied, err := f.checker.refreshMeta.BeginFrozenRefreshPrepare(frozenTestJob)
	require.NoError(t, err)
	require.True(t, applied)

	// Simulate an ambiguous etcd timeout on Preparing -> Aborting:
	// the catalog persists Aborting, then returns an error so memory stays Preparing.
	f.catalog.failJobSave = merr.WrapErrServiceUnavailable("etcd timeout")
	applied, err = f.checker.refreshMeta.BeginFrozenRefreshAbort(frozenTestJob, "timeout")
	f.catalog.failJobSave = nil
	require.Error(t, err)
	require.False(t, applied)
	require.Equal(t, phasePreparing, f.job().GetFrozenRefreshPhase())

	// Preparing -> Waiting must NOT overturn the locked Aborting decision.
	applied, err = f.checker.refreshMeta.MarkFrozenRefreshWaiting(frozenTestJob, true)
	require.NoError(t, err)
	require.False(t, applied)
	require.Equal(t, phasePreparing, f.job().GetFrozenRefreshPhase())

	// Retrying Aborting converges cleanly to Failed while keeping baseline intact.
	applied, err = f.checker.refreshMeta.BeginFrozenRefreshAbort(frozenTestJob, "timeout")
	require.NoError(t, err)
	require.True(t, applied)
	f.tick()
	require.Equal(t, indexpb.JobState_JobStateFailed, f.job().GetState())
	f.assertView(t, 1, 2)
}

func TestFrozenRefreshAmbiguousDecisionBlocksProgressOverwrite(t *testing.T) {
	t.Run("waiting abort timeout blocks progress write", func(t *testing.T) {
		f := newFrozenFixture(t, []int64{1}, []int64{3}, true)
		f.tick()
		require.Equal(t, phaseWaiting, f.job().GetFrozenRefreshPhase())

		// Ambiguous etcd timeout on Waiting -> Aborting: catalog persists Aborting,
		// then returns timeout so in-memory phase remains Waiting.
		f.catalog.failJobSave = merr.WrapErrServiceUnavailable("etcd timeout")
		applied, err := f.checker.refreshMeta.BeginFrozenRefreshAbort(frozenTestJob, "timeout")
		f.catalog.failJobSave = nil
		require.Error(t, err)
		require.False(t, applied)
		require.Equal(t, phaseWaiting, f.job().GetFrozenRefreshPhase())
		writesBefore := len(f.catalog.jobs)
		require.Equal(t, phaseAborting, f.catalog.jobs[writesBefore-1].GetFrozenRefreshPhase())

		// Progress updates must not overwrite the durably persisted Aborting decision.
		require.NoError(t, f.checker.refreshMeta.UpdateJobProgress(frozenTestJob, 95))
		require.Len(t, f.catalog.jobs, writesBefore)
		require.Equal(t, phaseAborting, f.catalog.jobs[len(f.catalog.jobs)-1].GetFrozenRefreshPhase())

		// Even if readiness clears before abort retries, Commit is blocked and the
		// next tick self-heals directly into Aborting -> Failed with baseline intact.
		applied, err = f.checker.refreshMeta.BeginFrozenRefreshCommit(frozenTestJob)
		require.NoError(t, err)
		require.False(t, applied)
		require.Len(t, f.catalog.jobs, writesBefore)

		f.ready = nil
		f.tick()
		require.Equal(t, indexpb.JobState_JobStateFailed, f.job().GetState())
		require.Equal(t, phaseAborting, f.job().GetFrozenRefreshPhase())
		require.Equal(t, "timeout", f.job().GetFailReason())
		f.assertView(t, 1, 2)
	})

	t.Run("waiting commit timeout blocks progress write", func(t *testing.T) {
		f := newFrozenFixture(t, []int64{1}, []int64{3}, true)
		f.tick()
		require.Equal(t, phaseWaiting, f.job().GetFrozenRefreshPhase())

		f.ready = nil
		f.catalog.failJobSave = merr.WrapErrServiceUnavailable("etcd timeout")
		f.tick()
		f.catalog.failJobSave = nil
		require.Equal(t, phaseWaiting, f.job().GetFrozenRefreshPhase())
		writesBefore := len(f.catalog.jobs)
		require.Equal(t, phaseCommitting, f.catalog.jobs[writesBefore-1].GetFrozenRefreshPhase())

		require.NoError(t, f.checker.refreshMeta.UpdateJobProgress(frozenTestJob, 95))
		require.Len(t, f.catalog.jobs, writesBefore)
		require.Equal(t, phaseCommitting, f.catalog.jobs[len(f.catalog.jobs)-1].GetFrozenRefreshPhase())
	})
}

func TestFrozenRefreshAmbiguousCommitTimeoutCompletesWhenCollectionDropped(t *testing.T) {
	f := newFrozenFixture(t, []int64{1}, []int64{3}, true)
	f.tick()
	require.Equal(t, phaseWaiting, f.job().GetFrozenRefreshPhase())

	// Ambiguous etcd timeout on Waiting -> Committing: catalog persists Committing,
	// memory stays Waiting with decision locked to Committing.
	f.ready = nil
	f.catalog.failJobSave = merr.WrapErrServiceUnavailable("etcd timeout")
	f.tick()
	f.catalog.failJobSave = nil
	require.Equal(t, phaseWaiting, f.job().GetFrozenRefreshPhase())

	// Collection is dropped before the next tick; readiness & DataView & schemaUpdater
	// all see ErrCollectionNotFound. Locked Committing must advance to Finished.
	f.ready = merr.WrapErrCollectionNotFound(1)
	f.checker.mt.RecomputeFrozenDataView = func(context.Context, int64) error {
		return merr.WrapErrCollectionNotFound(1)
	}
	mgr := &Manager{
		mt:           f.checker.mt,
		refreshMeta:  f.checker.refreshMeta,
		notifiedJobs: make(map[int64]bool),
		cleanedJobs:  make(map[int64]struct{}),
		collectionGetter: func(context.Context, int64) (*meta.CollectionInfo, error) {
			return nil, merr.WrapErrCollectionNotFound(1)
		},
		schemaUpdater: func(context.Context, int64, string, string) error { return merr.WrapErrCollectionNotFound(1) },
	}
	f.checker.publishSchema = mgr.publishExternalSchema
	f.checker.publishJobInfo = func(context.Context, *datapb.ExternalCollectionRefreshJob) error {
		return merr.WrapErrCollectionNotFound(1)
	}
	f.tick()
	require.Equal(t, indexpb.JobState_JobStateFinished, f.job().GetState())
	require.Equal(t, phaseCommitting, f.job().GetFrozenRefreshPhase())
}
