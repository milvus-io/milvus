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
	"path"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	catalog "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const frozenTestJobID int64 = 43

type frozenRefreshFixture struct {
	t *testing.T
	*Manager
	catalog   *catalog.Catalog
	readiness error
}

func newFrozenRefreshFixture(t *testing.T, kept, added []int64) *frozenRefreshFixture {
	t.Helper()
	paramtable.Init()
	ctx := t.Context()
	cat := catalog.NewCatalog(meta.NewMetaMemoryKV(), "", "")
	jobs, err := NewExternalCollectionRefreshMeta(ctx, cat)
	require.NoError(t, err)
	mt := &meta.Meta{Ctx: ctx, Catalog: cat, Segments: meta.NewSegmentsInfo(), Collections: newTestCollections(100)}
	mt.GetCollection(100).Schema = &schemapb.CollectionSchema{
		ExternalSource: "new", Properties: []*commonpb.KeyValuePair{
			{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"},
			{Key: common.ExternalCollectionNoRawDataFrozenKey, Value: "true"},
		},
	}
	segment := func(id int64) *datapb.SegmentInfo {
		s := newTestExternalRefreshSegment(id, 100, id)
		s.PartitionID = 1
		s.State = commonpb.SegmentState_Flushed
		s.ManifestPath = packed.MarshalManifestPath("base/"+strconv.FormatInt(id, 10), 1)
		return s
	}
	for _, id := range []int64{10, 20} {
		s := segment(id)
		s.TextStatsLogs = map[int64]*datapb.TextIndexStats{101: {Files: []string{"old-index"}}}
		require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(s)))
	}
	task := &datapb.ExternalCollectionRefreshTask{TaskId: 44, JobId: frozenTestJobID, CollectionId: 100, ResultReady: true, KeptSegments: kept, State: indexpb.JobState_JobStateFinished}
	for _, id := range added {
		task.UpdatedSegments = append(task.UpdatedSegments, segment(id))
	}
	addManagerOwnershipTask(t, jobs, task, 10, 20)
	require.NoError(t, jobs.AddJob(&datapb.ExternalCollectionRefreshJob{
		JobId: frozenTestJobID, CollectionId: 100, TaskIds: []int64{44}, ExternalSource: "new",
		State: indexpb.JobState_JobStateInProgress, StartTime: time.Now().Add(-365 * 24 * time.Hour).UnixMilli(),
	}))
	f := &frozenRefreshFixture{t: t, Manager: &Manager{ctx: ctx, mt: mt, refreshMeta: jobs}, catalog: cat, readiness: merr.ErrServiceNotReady}
	f.initChecker()
	return f
}

func (f *frozenRefreshFixture) initChecker() {
	f.checker = NewRefreshChecker(f.ctx, f.mt, nil, f.refreshMeta, make(chan struct{}), nil, f.applyFinishedJobSegments, nil, nil, nil)
	f.mt.ValidateNoRawDataRefreshReady = func(_ context.Context, collID, jobID int64) error {
		require.EqualValues(f.t, 100, collID)
		require.Equal(f.t, frozenTestJobID, jobID)
		return f.readiness
	}
}

func (f *frozenRefreshFixture) restart() {
	f.t.Helper()
	segments, err := f.catalog.ListSegments(f.ctx, 100)
	require.NoError(f.t, err)
	f.mt.Segments = meta.NewSegmentsInfo()
	for _, s := range segments {
		f.mt.Segments.SetSegment(s.GetID(), meta.NewSegmentInfo(s))
	}
	f.refreshMeta, err = NewExternalCollectionRefreshMeta(f.ctx, f.catalog, WithExternalCollectionRefreshResultStore(f.refreshMeta.resultStore))
	require.NoError(f.t, err)
	f.initChecker()
	require.NoError(f.t, ReconcileFrozenRefreshJobs(f.ctx, f.mt, f.refreshMeta))
}

func (f *frozenRefreshFixture) job() *datapb.ExternalCollectionRefreshJob {
	return f.refreshMeta.GetJob(frozenTestJobID)
}

func (f *frozenRefreshFixture) tick() { f.checker.AggregateJobState(f.job()) }

func (f *frozenRefreshFixture) checkVisible(ids ...int64) {
	f.t.Helper()
	var actual []int64
	var rows int64
	for _, id := range ids {
		rows += id
	}
	for _, s := range f.mt.GetSegmentsOfCollection(f.ctx, 100) {
		if !s.GetIsInvisible() {
			actual = append(actual, s.GetID())
		}
	}
	require.ElementsMatch(f.t, ids, actual)
	require.Equal(f.t, rows, f.mt.GetNumRowsOfCollection(f.ctx, 100))
	require.Equal(f.t, rows, f.mt.GetNumRowsOfPartition(f.ctx, 100, 1))
}

// Persist the selected segment KVs with their real catalog encoding and fail
// the batch before the in-memory metadata update.
func (f *frozenRefreshFixture) failBatch(ids ...int64) func() {
	patch := mockey.Mock((*catalog.Catalog).SaveByBatch).To(func(cat *catalog.Catalog, ctx context.Context, kvs map[string]string) error {
		for _, id := range ids {
			segKey := "/" + strconv.FormatInt(id, 10)
			for k, v := range kvs {
				if strings.HasSuffix(k, segKey) {
					require.NoError(f.t, cat.MetaKv.Save(ctx, k, v))
				}
			}
		}
		return merr.ErrServiceUnavailable
	}).Build()
	restore := func() { patch.UnPatch() }
	f.t.Cleanup(restore)
	return restore
}

func TestFrozenRefreshLifecycle(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		kept, added, expected []int64
	}{
		{"incremental_add", []int64{10, 20}, []int64{30}, []int64{10, 20, 30}},
		{"partial_replace", []int64{10}, []int64{30}, []int64{10, 30}},
		{"partial_delete", []int64{10}, nil, []int64{10}},
		{"source_switch", nil, []int64{30, 40}, []int64{30, 40}},
		{"no_op", []int64{10, 20}, nil, []int64{10, 20}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFrozenRefreshFixture(t, tc.kept, tc.added)
			require.Equal(t, frozenNone, f.job().GetFrozenRefreshPhase())
			f.tick()
			require.Equal(t, frozenWaiting, f.job().GetFrozenRefreshPhase())
			require.Equal(t, indexWaitProgressFloor, f.job().GetProgress())
			f.checkVisible(10, 20)
			f.restart()
			f.checkVisible(10, 20)
			f.readiness = nil
			f.tick()
			require.Equal(t, frozenCommitting, f.job().GetFrozenRefreshPhase())
			require.Equal(t, indexpb.JobState_JobStateFinished, f.job().GetState())
			require.EqualValues(t, 100, f.job().GetProgress())
			f.checkVisible(tc.expected...)
		})
	}
}

func TestFrozenPrepareRejectsPatch(t *testing.T) {
	f := newFrozenRefreshFixture(t, []int64{10}, []int64{20})
	f.tick()
	require.Equal(t, indexpb.JobState_JobStateFailed, f.job().GetState())
	require.Contains(t, f.job().GetFailReason(), "cannot patch baseline")
	f.checkVisible(10, 20)
}

func TestFrozenPrepareReplayPreservesAdvancedStats(t *testing.T) {
	f := newFrozenRefreshFixture(t, []int64{10}, []int64{30, 40})
	restore := f.failBatch(20, 30)
	f.tick()
	restore()
	require.Equal(t, frozenPreparing, f.job().GetFrozenRefreshPhase())
	require.Nil(t, f.mt.GetSegment(f.ctx, 30))
	f.restart()
	f.checkVisible(10, 20)
	require.True(t, meta.IsFrozenRefreshCandidateForJob(f.mt.GetSegment(f.ctx, 30), frozenTestJobID))
	require.NoError(t, f.mt.UpdateSegmentsInfo(f.ctx, func(pack *meta.UpdateSegmentPack) bool {
		seg := pack.Get(30)
		seg.ManifestPath = packed.MarshalManifestPath("base/30", 2)
		seg.TextStatsLogs = map[int64]*datapb.TextIndexStats{101: {Files: []string{"advanced"}}}
		return true
	}))
	f.tick()
	require.Equal(t, frozenWaiting, f.job().GetFrozenRefreshPhase())
	require.True(t, meta.IsFrozenRefreshCandidateForJob(f.mt.GetSegment(f.ctx, 40), frozenTestJobID))
	seg := f.mt.GetSegment(f.ctx, 30)
	require.Equal(t, packed.MarshalManifestPath("base/30", 2), seg.GetManifestPath())
	require.Equal(t, []string{"advanced"}, seg.GetTextStatsLogs()[101].GetFiles())
	f.checkVisible(10, 20)

	// The nudge and progress denominator both see K + N only.
	f.checker.indexMeta = &index.IndexMeta{}
	patch := mockey.Mock((*index.IndexMeta).GetUnindexedSegments).To(func(_ *index.IndexMeta, _ int64, ids []int64) []int64 {
		require.ElementsMatch(t, []int64{10, 30, 40}, ids)
		return []int64{40}
	}).Build()
	defer patch.UnPatch()
	DrainBuildIndexCh()
	f.tick()
	require.Equal(t, []int64{40}, DrainBuildIndexCh())
	require.EqualValues(t, 96, f.job().GetProgress())
}

func TestFrozenCommitRecovery(t *testing.T) {
	f := newFrozenRefreshFixture(t, nil, []int64{30, 40})
	f.tick()
	f.readiness = nil
	restore := f.failBatch(10, 30)
	f.tick()
	restore()
	require.Equal(t, frozenCommitting, f.job().GetFrozenRefreshPhase())
	saved, err := f.refreshMeta.UpdateJobState(frozenTestJobID, indexpb.JobState_JobStateFailed, "stale failure")
	require.NoError(t, err)
	require.False(t, saved)
	f.checker.TryTimeoutJob(f.job())
	applied, err := f.refreshMeta.BeginFrozenRefreshAbort(frozenTestJobID, "late timeout")
	require.NoError(t, err)
	require.False(t, applied)
	require.Equal(t, indexpb.JobState_JobStateInProgress, f.job().GetState())
	before := time.Now().UnixNano()
	f.restart()
	f.checkVisible(30, 40)
	require.GreaterOrEqual(t, f.mt.GetSegment(f.ctx, 20).DroppedAt, uint64(before))
	f.restart()
	f.checkVisible(30, 40)
	f.tick()
	require.Equal(t, indexpb.JobState_JobStateFinished, f.job().GetState())
}

func TestFrozenRefreshAbort(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		timeout, partialPrepare bool
	}{
		{"build_failure", false, false}, {"waiting_timeout", true, false}, {"preparing_timeout", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFrozenRefreshFixture(t, []int64{10}, []int64{30, 40})
			if tc.partialPrepare {
				restore := f.failBatch(20, 30)
				f.tick()
				restore()
				require.Equal(t, frozenPreparing, f.job().GetFrozenRefreshPhase())
			} else {
				f.tick()
				require.Equal(t, frozenWaiting, f.job().GetFrozenRefreshPhase())
			}
			if tc.timeout {
				f.checker.TryTimeoutJob(f.job())
			} else {
				f.readiness = merr.ErrIndexBuildFailed
				// A partially persisted abort must keep the active job until startup cleanup.
				restore := f.failBatch(30)
				f.tick()
				restore()
				require.Equal(t, frozenAborting, f.job().GetFrozenRefreshPhase())
				require.Equal(t, indexpb.JobState_JobStateInProgress, f.job().GetState())
				f.checker.TryTimeoutJob(f.job())
				f.restart()
			}
			require.Equal(t, indexpb.JobState_JobStateFailed, f.job().GetState())
			_, pending := f.HasPendingSchemaPublish(100, "old", "")
			require.False(t, pending)
			notified := false
			f.checker.onJobFinished = func(context.Context, *datapb.ExternalCollectionRefreshJob) { notified = true }
			f.checker.ensureJobFinishedNotified(f.job())
			require.False(t, notified)
			f.restart()
			f.checkVisible(10, 20)
			retained := f.mt.GetSegment(f.ctx, 20)
			require.Zero(t, retained.GetPendingFrozenRefreshJobId())
			files := retained.GetTextStatsLogs()[101].GetFiles()
			require.Len(t, files, 1)
			require.Equal(t, "old-index", path.Base(files[0]))
			for _, id := range []int64{30, 40} {
				if tc.partialPrepare {
					require.Nil(t, f.mt.GetSegment(f.ctx, id))
					continue
				}
				require.Equal(t, commonpb.SegmentState_Dropped, f.mt.GetSegment(f.ctx, id).GetState())
				require.Zero(t, f.mt.GetSegment(f.ctx, id).GetPendingFrozenRefreshJobId())
			}

			f.allocator = &stubAllocator{nextID: 200}
			next := &datapb.ExternalCollectionRefreshJob{JobId: 101, CollectionId: 100, ExternalSource: "v3", State: indexpb.JobState_JobStateInit}
			require.NoError(t, f.refreshMeta.AddJob(next))
			explore := mockey.Mock((*Manager).exploreExternalFiles).Return([]*datapb.ExternalFileInfo{{FilePath: "v3", NumRows: 7}}, "explore", nil).Build()
			defer explore.UnPatch()
			fragments := mockey.Mock(packed.ReadFragmentsFromManifest).Return([]packed.Fragment{{FilePath: "old", EndRow: 10, RowCount: 10}}, nil).Build()
			defer fragments.UnPatch()
			tasks, err := f.createTasksForJob(f.ctx, next)
			require.NoError(t, err)
			var owned []int64
			for _, task := range tasks {
				owned = append(owned, task.GetOwnedSegmentIds()...)
			}
			require.ElementsMatch(t, []int64{10, 20}, owned)
		})
	}
}

func TestFrozenPrepareOwnershipAndNoop(t *testing.T) {
	ctx := t.Context()
	for _, tc := range []struct {
		name                 string
		kept, added          []int64
		conflictingID, owner int64
		invisible            bool
		state                commonpb.SegmentState
	}{
		{"kept_owned", []int64{10}, []int64{30}, 10, frozenTestJobID + 1, false, commonpb.SegmentState_Flushed},
		{"superseded_owned", []int64{10}, []int64{30}, 20, frozenTestJobID + 1, false, commonpb.SegmentState_Flushed},
		{"candidate_wrong_owner", []int64{10}, []int64{30}, 30, frozenTestJobID + 1, true, commonpb.SegmentState_Flushed},
		{"candidate_visible_collision", []int64{10}, []int64{30}, 30, 0, false, commonpb.SegmentState_Flushed},
		{"candidate_dropped", []int64{10}, []int64{30}, 30, frozenTestJobID, true, commonpb.SegmentState_Dropped},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFrozenRefreshFixture(t, tc.kept, tc.added)
			existing := newTestExternalRefreshSegment(tc.conflictingID, 100, tc.conflictingID)
			existing.PartitionID, existing.PendingFrozenRefreshJobId, existing.IsInvisible, existing.State = 1, tc.owner, tc.invisible, tc.state
			f.mt.Segments.SetSegment(tc.conflictingID, meta.NewSegmentInfo(existing))
			_, err := f.refreshMeta.BeginFrozenRefreshPrepare(frozenTestJobID)
			require.NoError(t, err)
			err = f.applyFinishedJobSegments(ctx, f.job())
			require.ErrorIs(t, err, merr.ErrServiceInternal)
			var writeErr *frozenPrepareWriteError
			require.NotErrorAs(t, err, &writeErr)
			require.Equal(t, tc.owner, f.mt.GetSegment(ctx, tc.conflictingID).GetPendingFrozenRefreshJobId())
			if tc.conflictingID != 20 {
				require.Zero(t, f.mt.GetSegment(ctx, 20).GetPendingFrozenRefreshJobId())
			}
		})
	}
	t.Run("unchanged_baseline_never_written", func(t *testing.T) {
		f := newFrozenRefreshFixture(t, []int64{10, 20}, nil)
		fail := f.failBatch()
		defer fail()
		f.tick()
		require.Equal(t, frozenWaiting, f.job().GetFrozenRefreshPhase())
		f.readiness = nil
		f.tick()
		require.Equal(t, indexpb.JobState_JobStateFinished, f.job().GetState())
	})
}

func TestFrozenLegacyDirectApplyWait(t *testing.T) {
	f := newFrozenRefreshFixture(t, []int64{10, 20}, nil)
	legacy := f.job()
	legacy.IndexWaitStartedTime = time.Now().UnixMilli()
	require.NoError(t, f.refreshMeta.AddJob(legacy))
	f.restart()
	f.mt.ValidateNoRawDataSegmentsReady = func(context.Context, int64) error { return merr.ErrServiceNotReady }
	f.tick()
	require.Equal(t, frozenNone, f.job().GetFrozenRefreshPhase())
	require.Equal(t, indexpb.JobState_JobStateInProgress, f.job().GetState())
	f.mt.ValidateNoRawDataSegmentsReady = func(context.Context, int64) error { return nil }
	f.tick()
	require.Equal(t, frozenNone, f.job().GetFrozenRefreshPhase())
	require.Equal(t, indexpb.JobState_JobStateFinished, f.job().GetState())
}

func TestFrozenRefreshDefersSchemaPublishUntilCommit(t *testing.T) {
	t.Run("abort leaves schema on v1 across restart", func(t *testing.T) {
		f := newFrozenRefreshFixture(t, []int64{10}, []int64{30})
		f.mt.GetCollection(100).Schema.ExternalSource = "old"
		older := &datapb.ExternalCollectionRefreshJob{
			JobId:          frozenTestJobID - 1,
			CollectionId:   100,
			ExternalSource: "old",
			State:          indexpb.JobState_JobStateFinished,
			StartTime:      1,
			EndTime:        2,
			Progress:       100,
		}
		require.NoError(t, f.refreshMeta.AddJob(older))

		var publishedSources []string
		f.notifiedJobs = make(map[int64]bool)
		f.cleanedJobs = make(map[int64]struct{})
		f.collectionGetter = func(context.Context, int64) (*meta.CollectionInfo, error) { return f.mt.GetCollection(100), nil }
		f.schemaUpdater = func(_ context.Context, _ int64, src, _ string) error {
			publishedSources = append(publishedSources, src)
			f.mt.GetCollection(100).Schema.ExternalSource = src
			return nil
		}
		f.checker.onJobFinished = f.handleJobFinished
		f.checker.publishSchema = f.publishExternalSchema

		f.tick()
		require.Equal(t, frozenWaiting, f.job().GetFrozenRefreshPhase())
		f.checker.ensureJobFinishedNotified(f.job())
		require.Empty(t, publishedSources, "Preparing/Waiting must not mutate collection schema")
		require.Equal(t, "old", f.mt.GetCollection(100).Schema.GetExternalSource())

		f.readiness = merr.ErrIndexBuildFailed
		f.tick()
		require.Equal(t, indexpb.JobState_JobStateFailed, f.job().GetState())
		require.Equal(t, frozenAborting, f.job().GetFrozenRefreshPhase())
		f.checker.ensureJobFinishedNotified(f.job())
		require.Empty(t, publishedSources, "aborted refresh must not mutate collection schema")
		require.Equal(t, "old", f.mt.GetCollection(100).Schema.GetExternalSource())

		f.restart()
		f.notifiedJobs = make(map[int64]bool)
		f.cleanedJobs = make(map[int64]struct{})
		f.handleJobFinished(f.ctx, older)
		require.Empty(t, publishedSources)
		_, pending := f.HasPendingSchemaPublish(100, "old", "")
		require.False(t, pending)
		require.True(t, f.canGCJob(f.job()))
	})

	t.Run("commit publishes v2 schema before Finished and retries transient error", func(t *testing.T) {
		f := newFrozenRefreshFixture(t, []int64{10}, []int64{30})
		f.mt.GetCollection(100).Schema.ExternalSource = "old"
		failOnce := true
		var publishedSources []string
		f.notifiedJobs = make(map[int64]bool)
		f.cleanedJobs = make(map[int64]struct{})
		f.collectionGetter = func(context.Context, int64) (*meta.CollectionInfo, error) { return f.mt.GetCollection(100), nil }
		f.schemaUpdater = func(_ context.Context, _ int64, src, _ string) error {
			if failOnce {
				failOnce = false
				return merr.WrapErrServiceUnavailable("wal unavailable")
			}
			publishedSources = append(publishedSources, src)
			f.mt.GetCollection(100).Schema.ExternalSource = src
			return nil
		}
		f.checker.onJobFinished = f.handleJobFinished
		f.checker.publishSchema = f.publishExternalSchema

		f.tick()
		require.Equal(t, frozenWaiting, f.job().GetFrozenRefreshPhase())
		require.Equal(t, "old", f.mt.GetCollection(100).Schema.GetExternalSource())

		f.readiness = nil
		f.tick()
		require.Equal(t, frozenCommitting, f.job().GetFrozenRefreshPhase())
		require.Equal(t, indexpb.JobState_JobStateInProgress, f.job().GetState())
		require.Empty(t, publishedSources)

		f.tick()
		require.Equal(t, indexpb.JobState_JobStateFinished, f.job().GetState())
		require.Equal(t, []string{"new"}, publishedSources)
		require.Equal(t, "new", f.mt.GetCollection(100).Schema.GetExternalSource())
	})

	t.Run("processJob does not publish schema if Committing segment write fails", func(t *testing.T) {
		f := newFrozenRefreshFixture(t, []int64{10}, []int64{30})
		f.mt.GetCollection(100).Schema.ExternalSource = "old"
		_, err := f.refreshMeta.mutateJob(frozenTestJobID, "setFreshStartTime", func(job *datapb.ExternalCollectionRefreshJob) (bool, error) {
			job.StartTime = time.Now().UnixMilli()
			return false, nil
		})
		require.NoError(t, err)
		var publishedSources []string
		f.notifiedJobs = make(map[int64]bool)
		f.cleanedJobs = make(map[int64]struct{})
		f.collectionGetter = func(context.Context, int64) (*meta.CollectionInfo, error) { return f.mt.GetCollection(100), nil }
		f.schemaUpdater = func(_ context.Context, _ int64, src, _ string) error {
			publishedSources = append(publishedSources, src)
			f.mt.GetCollection(100).Schema.ExternalSource = src
			return nil
		}
		f.checker.onJobFinished = f.handleJobFinished
		f.checker.publishSchema = f.publishExternalSchema

		f.checker.processJob(f.job())
		require.Equal(t, frozenWaiting, f.job().GetFrozenRefreshPhase())

		// Fail segment flip during Committing; processJob's ensureJobFinishedNotified must NOT publish v2 yet.
		f.readiness = nil
		failCommit := f.failBatch()
		f.checker.processJob(f.job())
		failCommit()
		require.Equal(t, frozenCommitting, f.job().GetFrozenRefreshPhase())
		require.Equal(t, indexpb.JobState_JobStateInProgress, f.job().GetState())
		require.Empty(t, publishedSources, "processJob must not publish v2 schema while segment commit failed")
		require.Equal(t, "old", f.mt.GetCollection(100).Schema.GetExternalSource())
		f.checkVisible(10, 20)

		// Next pass commits segments first, then publishes v2 schema and finishes.
		f.checker.processJob(f.job())
		require.Equal(t, indexpb.JobState_JobStateFinished, f.job().GetState())
		require.Equal(t, []string{"new"}, publishedSources)
		f.checkVisible(10, 30)
	})
}

func TestFrozenRefreshAmbiguousCommitBlocksTimeoutAbort(t *testing.T) {
	f := newFrozenRefreshFixture(t, []int64{10}, []int64{30})
	f.tick()
	require.Equal(t, frozenWaiting, f.job().GetFrozenRefreshPhase())

	// Simulate an ambiguous etcd timeout on BeginFrozenRefreshCommit.
	f.readiness = nil
	saveErr := mockey.Mock((*catalog.Catalog).SaveExternalCollectionRefreshJob).Return(merr.WrapErrServiceUnavailable("etcd timeout")).Build()
	f.tick()
	saveErr.UnPatch()
	require.Equal(t, frozenWaiting, f.job().GetFrozenRefreshPhase())

	// Timeout must not overturn the locked commit decision with Aborting.
	applied, err := f.refreshMeta.BeginFrozenRefreshAbort(frozenTestJobID, "timeout")
	require.NoError(t, err)
	require.False(t, applied)
	f.checker.TryTimeoutJob(f.job())
	require.Equal(t, frozenWaiting, f.job().GetFrozenRefreshPhase())

	// Next tick retries Commit and finishes cleanly.
	f.tick()
	require.Equal(t, indexpb.JobState_JobStateFinished, f.job().GetState())
	f.checkVisible(10, 30)
}

func TestFrozenRefreshAmbiguousAbortBlocksWaiting(t *testing.T) {
	f := newFrozenRefreshFixture(t, []int64{10}, []int64{30})
	applied, err := f.refreshMeta.BeginFrozenRefreshPrepare(frozenTestJobID)
	require.NoError(t, err)
	require.True(t, applied)

	// Simulate an ambiguous etcd timeout on Preparing -> Aborting.
	saveErr := mockey.Mock((*catalog.Catalog).SaveExternalCollectionRefreshJob).Return(merr.WrapErrServiceUnavailable("etcd timeout")).Build()
	applied, err = f.refreshMeta.BeginFrozenRefreshAbort(frozenTestJobID, "timeout")
	saveErr.UnPatch()
	require.Error(t, err)
	require.False(t, applied)
	require.Equal(t, frozenPreparing, f.job().GetFrozenRefreshPhase())

	// Preparing -> Waiting must NOT overturn the locked Aborting decision.
	applied, err = f.refreshMeta.MarkFrozenRefreshWaiting(frozenTestJobID)
	require.NoError(t, err)
	require.False(t, applied)
	require.Equal(t, frozenPreparing, f.job().GetFrozenRefreshPhase())

	// Retrying Aborting converges cleanly to Failed while keeping baseline intact.
	applied, err = f.refreshMeta.BeginFrozenRefreshAbort(frozenTestJobID, "timeout")
	require.NoError(t, err)
	require.True(t, applied)
	f.tick()
	require.Equal(t, indexpb.JobState_JobStateFailed, f.job().GetState())
	f.checkVisible(10, 20)
}

func TestFrozenRefreshAmbiguousDecisionBlocksProgressOverwrite(t *testing.T) {
	t.Run("waiting abort timeout blocks progress write and restart commits abort", func(t *testing.T) {
		f := newFrozenRefreshFixture(t, []int64{10}, []int64{30})
		f.tick()
		require.Equal(t, frozenWaiting, f.job().GetFrozenRefreshPhase())

		// Simulate an ambiguous etcd timeout on Waiting -> Aborting:
		// lock Aborting in memory via failed save, and persist Aborting in catalog.
		saveErr := mockey.Mock((*catalog.Catalog).SaveExternalCollectionRefreshJob).Return(merr.WrapErrServiceUnavailable("etcd timeout")).Build()
		applied, err := f.refreshMeta.BeginFrozenRefreshAbort(frozenTestJobID, "timeout")
		saveErr.UnPatch()
		require.Error(t, err)
		require.False(t, applied)
		require.Equal(t, frozenWaiting, f.job().GetFrozenRefreshPhase())

		durable := f.job()
		durable.FrozenRefreshPhase = frozenAborting
		durable.FailReason = "timeout"
		require.NoError(t, f.catalog.SaveExternalCollectionRefreshJob(t.Context(), durable))

		// Progress update and Commit must NOT overwrite durable Aborting.
		require.NoError(t, f.refreshMeta.UpdateJobProgress(frozenTestJobID, 95))
		applied, err = f.refreshMeta.BeginFrozenRefreshCommit(frozenTestJobID)
		require.NoError(t, err)
		require.False(t, applied)

		persisted, err := f.catalog.ListExternalCollectionRefreshJobs(t.Context())
		require.NoError(t, err)
		require.Len(t, persisted, 1)
		require.Equal(t, frozenAborting, persisted[0].GetFrozenRefreshPhase())
		require.NotEqual(t, int64(95), persisted[0].GetProgress())

		// Next tick self-heals directly into Aborting -> Failed with baseline intact.
		f.readiness = nil
		f.tick()
		require.Equal(t, indexpb.JobState_JobStateFailed, f.job().GetState())
		require.Equal(t, frozenAborting, f.job().GetFrozenRefreshPhase())
		require.Equal(t, "timeout", f.job().GetFailReason())
		f.checkVisible(10, 20)
	})

	t.Run("waiting commit timeout blocks progress write", func(t *testing.T) {
		f := newFrozenRefreshFixture(t, []int64{10}, []int64{30})
		f.tick()
		require.Equal(t, frozenWaiting, f.job().GetFrozenRefreshPhase())

		f.readiness = nil
		saveErr := mockey.Mock((*catalog.Catalog).SaveExternalCollectionRefreshJob).Return(merr.WrapErrServiceUnavailable("etcd timeout")).Build()
		f.tick()
		saveErr.UnPatch()
		require.Equal(t, frozenWaiting, f.job().GetFrozenRefreshPhase())

		durable := f.job()
		durable.FrozenRefreshPhase = frozenCommitting
		require.NoError(t, f.catalog.SaveExternalCollectionRefreshJob(t.Context(), durable))

		require.NoError(t, f.refreshMeta.UpdateJobProgress(frozenTestJobID, 95))

		persisted, err := f.catalog.ListExternalCollectionRefreshJobs(t.Context())
		require.NoError(t, err)
		require.Len(t, persisted, 1)
		require.Equal(t, frozenCommitting, persisted[0].GetFrozenRefreshPhase())
		require.NotEqual(t, int64(95), persisted[0].GetProgress())
	})
}

func TestFrozenRefreshAmbiguousCommitTimeoutCompletesWhenCollectionDropped(t *testing.T) {
	f := newFrozenRefreshFixture(t, []int64{10}, []int64{30})
	f.tick()
	require.Equal(t, frozenWaiting, f.job().GetFrozenRefreshPhase())

	// Ambiguous etcd timeout on Waiting -> Committing.
	f.readiness = nil
	saveErr := mockey.Mock((*catalog.Catalog).SaveExternalCollectionRefreshJob).Return(merr.WrapErrServiceUnavailable("etcd timeout")).Build()
	f.tick()
	saveErr.UnPatch()
	require.Equal(t, frozenWaiting, f.job().GetFrozenRefreshPhase())

	// Collection dropped before next tick: locked Committing must still finish cleanly.
	f.readiness = merr.WrapErrCollectionNotFound(100)
	f.notifiedJobs = make(map[int64]bool)
	f.cleanedJobs = make(map[int64]struct{})
	f.collectionGetter = func(context.Context, int64) (*meta.CollectionInfo, error) {
		return nil, merr.WrapErrCollectionNotFound(100)
	}
	f.schemaUpdater = func(context.Context, int64, string, string) error { return merr.WrapErrCollectionNotFound(100) }
	f.checker.publishSchema = f.publishExternalSchema
	f.tick()
	require.Equal(t, indexpb.JobState_JobStateFinished, f.job().GetState())
	require.Equal(t, frozenCommitting, f.job().GetFrozenRefreshPhase())
}
