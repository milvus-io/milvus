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

package bulkimport

import (
	"context"
	"path"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/internal/util/importutilv2/lance"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

const testLanceDataset = "data/ds.lance"

func newLanceTestJob(version internalpb.ImportVersion) *Job {
	return &Job{ImportJob: &datapb.ImportJob{
		JobID: 1, CollectionID: 2, PartitionIDs: []int64{3}, Vchannels: []string{"v0"},
		Version: version, State: internalpb.ImportJobState_Pending,
		Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		}},
		Options: []*commonpb.KeyValuePair{{Key: importutilv2.LanceVersion, Value: "3"}},
		Files:   []*internalpb.ImportFile{{Id: 9, Paths: []string{testLanceDataset}}},
	}}
}

// externalOptions name a source outside Milvus's storage. Nothing connects to it.
var externalOptions = []*commonpb.KeyValuePair{
	{Key: importutilv2.StorageEndpoint, Value: "127.0.0.1:9"},
	{Key: importutilv2.StorageBucket, Value: "bucket"},
	{Key: importutilv2.StorageAccessKeyID, Value: "ak"},
	{Key: importutilv2.StorageSecretAccessKey, Value: "sk"},
}

func testLanceSources() []*internalpb.LanceImportSource {
	return []*internalpb.LanceImportSource{
		{DatasetPath: testLanceDataset, ExploreManifestPath: "manifest", RowBegin: 0, RowEnd: 2},
		{DatasetPath: testLanceDataset, ExploreManifestPath: "manifest", RowBegin: 2, RowEnd: 3},
	}
}

// lanceSplitMock replaces lance.Split. Every call takes the next error, or
// succeeds when there is none left.
type lanceSplitMock struct {
	during   func() // runs in every call
	external bool   // the job names an external source
	errs     []error
	calls    atomic.Int32
}

func mockLanceSplit(t *testing.T) *lanceSplitMock {
	m := &lanceSplitMock{}
	split := mockey.Mock(lance.Split).To(func(_ context.Context, cm, sourceCM storage.ChunkManager, _ *schemapb.CollectionSchema,
		datasetDir string, lanceVersion uint64, jobID int64, _ *indexpb.StorageConfig, external *lance.ExternalSource,
	) ([]*internalpb.LanceImportSource, error) {
		if datasetDir != testLanceDataset || lanceVersion != 3 || jobID != 1 {
			return nil, merr.WrapErrServiceInternalMsg("unexpected split of %s at %d for job %d", datasetDir, lanceVersion, jobID)
		}
		if (external != nil) != m.external || (sourceCM != cm) != m.external {
			return nil, merr.WrapErrServiceInternalMsg("the split reads the wrong storage")
		}
		m.calls.Add(1)
		if m.during != nil {
			m.during()
		}
		if len(m.errs) > 0 {
			err := m.errs[0]
			m.errs = m.errs[1:]
			return nil, err
		}
		return testLanceSources(), nil
	}).Build()
	t.Cleanup(func() { split.UnPatch() })
	return m
}

func newLanceTestMeta(t *testing.T, version internalpb.ImportVersion) ImportMeta {
	importMeta := newTestImportMeta(t)
	require.NoError(t, importMeta.AddJob(context.Background(), newLanceTestJob(version)))
	return importMeta
}

// lanceTestChecker drives the Pending state of either import version.
type lanceTestChecker struct {
	preparer *preparer
	handle   func(job ImportJob)
	close    func()
}

func (c lanceTestChecker) tick(importMeta ImportMeta) {
	c.preparer.cancelInactive(context.Background(), importMeta)
	if job := importMeta.GetJob(context.Background(), 1); job.GetState() == internalpb.ImportJobState_Pending {
		c.handle(job)
	}
}

func newLanceTestChecker(t *testing.T, importMeta ImportMeta, version internalpb.ImportVersion) lanceTestChecker {
	ctx := context.Background()
	mt := &meta.Meta{ChunkManager: storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))}
	if version == internalpb.ImportVersion_ImportVersionV3 {
		checker := NewImportCheckerV3(ctx, mt, nil, newAtomicAllocator(t, 50), importMeta, nil, ImportCheckerHooks{}).(*importCheckerV3)
		t.Cleanup(checker.Close)
		return lanceTestChecker{&checker.preparer, func(job ImportJob) { checker.checkJob(job) }, checker.Close}
	}
	checker := &Checker{Ctx: ctx, Meta: mt, ImportMeta: importMeta, alloc: newAtomicAllocator(t, 50), closeChan: make(chan struct{})}
	t.Cleanup(checker.Close)
	return lanceTestChecker{&checker.lancePreparer, checker.CheckPendingJob, checker.Close}
}

var importVersions = []internalpb.ImportVersion{
	internalpb.ImportVersion_ImportVersionV2, internalpb.ImportVersion_ImportVersionV3,
}

// TestPendingLanceJob checks that a Lance job gets no task before its dataset is
// split, that the split does not hold up the checker, and that the tasks then read
// the split files.
func TestPendingLanceJob(t *testing.T) {
	ctx := context.Background()
	for _, version := range importVersions {
		t.Run(version.String(), func(t *testing.T) {
			importMeta, split := newLanceTestMeta(t, version), mockLanceSplit(t)
			checker := newLanceTestChecker(t, importMeta, version)
			started, release := make(chan struct{}), make(chan struct{})
			split.during = func() { close(started); <-release }
			unsplit := importMeta.GetJob(ctx, 1)

			checker.tick(importMeta)
			<-started
			// A tick while the split runs neither splits again nor creates a task.
			checker.tick(importMeta)
			require.Empty(t, importMeta.GetTaskByJob(ctx, 1))
			require.Equal(t, internalpb.ImportJobState_Pending, importMeta.GetJob(ctx, 1).GetState())
			close(release)
			checker.preparer.wg.Wait()
			require.EqualValues(t, 1, split.calls.Load())
			// A tick that still looks at the job as it was before the split splits it
			// again. Whatever comes of that, the job keeps the files it has.
			split.during = nil
			for _, errs := range [][]error{nil, {merr.WrapErrImportFailedMsg("lance version 3 not found")}} {
				split.errs = errs
				checker.handle(unsplit)
				checker.preparer.wg.Wait()
			}
			require.EqualValues(t, 3, split.calls.Load())

			job := importMeta.GetJob(ctx, 1)
			files := job.GetFiles()
			require.Len(t, files, 2)
			for i, file := range files {
				require.EqualValues(t, 50+i, file.GetId())
				require.True(t, proto.Equal(testLanceSources()[i], file.GetLanceSource()))
				// Code that reads paths must not take a range for the whole dataset.
				require.Empty(t, file.GetPaths())
				require.Equal(t, "[data/ds.lance]", importutilv2.FileName(file))
			}
			require.False(t, importutilv2.IsLanceUnsplit(files[:1], job.GetOptions()), "a small dataset is one import file")
			require.True(t, isLanceJob(job))
			require.True(t, isLanceJob(unsplit), "a split that failed may have left a manifest")

			checker.tick(importMeta)
			require.Equal(t, internalpb.ImportJobState_PreImporting, importMeta.GetJob(ctx, 1).GetState())
			var counted []int64
			for _, task := range importMeta.GetTaskByJob(ctx, 1) {
				for _, stat := range task.GetFileStats() {
					counted = append(counted, stat.GetImportFile().GetId())
				}
				if v3, ok := task.(*preImportV3Task); ok {
					for _, stat := range v3.GetV3FileStats() {
						counted = append(counted, stat.GetFileId())
					}
				}
			}
			require.ElementsMatch(t, []int64{50, 51}, counted)
		})
	}
}

// TestLanceSplitFailure checks that a dataset that cannot be split fails the job
// with the reason, that an outage of Milvus's own storage does not, and that a split
// never brings back a job that ended meanwhile.
func TestLanceSplitFailure(t *testing.T) {
	ctx := context.Background()
	defer func(window time.Duration) { externalRetryWindow = window }(externalRetryWindow)
	down := merr.WrapErrServiceUnavailable("object storage is down")
	missing := merr.WrapErrImportFailedMsg("lance version 3 not found")
	for _, version := range importVersions {
		for _, c := range []struct {
			name     string
			external bool
			abort    bool
			errs     []error
			window   time.Duration // for an external source
			calls    int
			state    internalpb.ImportJobState
			reason   string
			files    int
		}{
			{name: "an outage", errs: []error{down}, calls: 2, state: internalpb.ImportJobState_Pending, files: 2},
			{name: "external, a short outage", external: true, errs: []error{down}, window: time.Minute, calls: 2, state: internalpb.ImportJobState_Pending, files: 2},
			{name: "external, unreachable", external: true, errs: []error{down}, calls: 1, state: internalpb.ImportJobState_Failed, reason: "object storage is down", files: 1},
			{name: "missing", errs: []error{missing}, calls: 1, state: internalpb.ImportJobState_Failed, reason: "lance version 3 not found", files: 1},
			{name: "aborted, then split", abort: true, calls: 1, state: internalpb.ImportJobState_Failed, reason: "aborted", files: 1},
			{name: "aborted, then failed", abort: true, errs: []error{missing}, calls: 1, state: internalpb.ImportJobState_Failed, reason: "aborted", files: 1},
		} {
			t.Run(version.String()+"/"+c.name, func(t *testing.T) {
				importMeta, split := newTestImportMeta(t), mockLanceSplit(t)
				newJob := newLanceTestJob(version)
				if c.external {
					newJob.Options = append(newJob.Options, externalOptions...)
				}
				require.NoError(t, importMeta.AddJob(ctx, newJob))
				split.external, split.errs, externalRetryWindow = c.external, c.errs, c.window
				if c.abort {
					split.during = func() {
						_ = importMeta.UpdateJob(ctx, 1, UpdateJobState(internalpb.ImportJobState_Failed), UpdateJobReason("aborted"))
					}
				}
				checker := newLanceTestChecker(t, importMeta, version)
				checker.tick(importMeta)
				checker.preparer.wg.Wait()

				require.EqualValues(t, c.calls, split.calls.Load())
				job := importMeta.GetJob(ctx, 1)
				require.Equal(t, c.state, job.GetState())
				require.Contains(t, job.GetReason(), c.reason)
				require.Len(t, job.GetFiles(), c.files)
				require.Empty(t, importMeta.GetTaskByJob(ctx, 1))
			})
		}
	}
}

// TestLanceSplitWakesV3Job checks that a V3 job goes on as soon as its dataset is
// split, and that a job that must be split again waits for the next tick for it.
func TestLanceSplitWakesV3Job(t *testing.T) {
	ctx := context.Background()
	oldInterval := Params.DataCoordCfg.ImportCheckIntervalHigh.SwapTempValue("60")
	defer Params.DataCoordCfg.ImportCheckIntervalHigh.SwapTempValue(oldInterval)
	start := func(t *testing.T, alloc allocator.Allocator) (ImportMeta, *lanceSplitMock) {
		importMeta := newTestImportMeta(t)
		job := newLanceTestJob(internalpb.ImportVersion_ImportVersionV3)
		job.ReadyVchannels = job.GetVchannels()
		require.NoError(t, importMeta.AddJob(ctx, job))
		split := mockLanceSplit(t)
		mt := &meta.Meta{ChunkManager: storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))}
		checker := NewImportCheckerV3(ctx, mt, nil, alloc, importMeta, nil, ImportCheckerHooks{}).(*importCheckerV3)
		done := make(chan struct{})
		go func() { defer close(done); checker.Start() }()
		t.Cleanup(func() { checker.Close(); <-done; checker.wg.Wait() })
		return importMeta, split
	}

	t.Run("split", func(t *testing.T) {
		importMeta, split := start(t, newAtomicAllocator(t, 50))
		require.Eventually(t, func() bool {
			return importMeta.GetJob(ctx, 1).GetState() == internalpb.ImportJobState_PreImporting
		}, 10*time.Second, 5*time.Millisecond)
		require.EqualValues(t, 1, split.calls.Load())
	})
	t.Run("not saved", func(t *testing.T) {
		alloc := allocator.NewMockAllocator(t)
		alloc.EXPECT().AllocN(mock.Anything).Return(0, 0, merr.WrapErrServiceUnavailable("no allocator"))
		importMeta, split := start(t, alloc)
		require.Eventually(t, func() bool { return split.calls.Load() > 0 }, 10*time.Second, 5*time.Millisecond)
		require.Never(t, func() bool { return split.calls.Load() > 1 }, 200*time.Millisecond, 20*time.Millisecond)
		require.Equal(t, internalpb.ImportJobState_Pending, importMeta.GetJob(ctx, 1).GetState())
	})
}

// TestLanceSplitStops checks that neither an aborted job nor a closing checker
// waits for a source that does not answer.
func TestLanceSplitStops(t *testing.T) {
	ctx := context.Background()
	for _, version := range importVersions {
		t.Run(version.String(), func(t *testing.T) {
			importMeta := newLanceTestMeta(t, version)
			started := make(chan struct{}, 2)
			hang := mockey.Mock(lance.Split).To(func(ctx context.Context, _, _ storage.ChunkManager, _ *schemapb.CollectionSchema,
				_ string, _ uint64, _ int64, _ *indexpb.StorageConfig, _ *lance.ExternalSource,
			) ([]*internalpb.LanceImportSource, error) {
				started <- struct{}{}
				<-ctx.Done()
				return nil, ctx.Err()
			}).Build()
			defer hang.UnPatch()

			checker := newLanceTestChecker(t, importMeta, version)
			checker.tick(importMeta)
			<-started
			checker.close()
			require.Empty(t, checker.preparer.running, "closing the checker ends the split")
			require.Equal(t, internalpb.ImportJobState_Pending, importMeta.GetJob(ctx, 1).GetState(), "the next DataCoord splits the job")

			checker = newLanceTestChecker(t, importMeta, version)
			checker.tick(importMeta)
			<-started
			require.NoError(t, importMeta.UpdateJob(ctx, 1, UpdateJobState(internalpb.ImportJobState_Failed), UpdateJobReason("aborted")))
			checker.tick(importMeta)
			checker.preparer.wg.Wait()
			require.Equal(t, "aborted", importMeta.GetJob(ctx, 1).GetReason())
		})
	}
}

// TestLanceManifestsLiveUntilJobGC checks that the explore manifests, which the
// tasks read, are removed together with the job and not before.
func TestLanceManifestsLiveUntilJobGC(t *testing.T) {
	ctx := context.Background()
	for _, version := range importVersions {
		t.Run(version.String(), func(t *testing.T) {
			cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
			manifest := path.Join(cm.RootPath(), common.ExploreTempRootPath, "import_1/attempt/manifest")
			require.NoError(t, cm.Write(ctx, manifest, []byte("m")))
			importMeta := NewMockImportMeta(t)
			importMeta.EXPECT().GetTaskByJob(mock.Anything, mock.Anything).Return(nil).Maybe()
			rollbacks := 0
			hooks := ImportCheckerHooks{
				GetReplicationRole: func(context.Context) (replicateutil.Role, bool, error) { return replicateutil.RolePrimary, true, nil },
				RollbackImport:     func(context.Context, ImportJob) error { rollbacks++; return nil },
			}
			gc := (&Checker{Ctx: ctx, Meta: &meta.Meta{ChunkManager: cm}, ImportMeta: importMeta, Hooks: hooks}).CheckGC
			if version == internalpb.ImportVersion_ImportVersionV3 {
				gc = (&importCheckerV3{ctx: ctx, meta: &meta.Meta{ChunkManager: cm}, importMeta: importMeta, hooks: hooks}).CheckGC
			}

			job := newLanceTestJob(version)
			job.State = internalpb.ImportJobState_Failed
			job.Files = []*internalpb.ImportFile{{Id: 9, LanceSource: &internalpb.LanceImportSource{ExploreManifestPath: manifest, RowEnd: 1}}}
			job.CleanupTs = tsoutil.ComposeTSByTime(time.Now().Add(time.Hour))
			gc(job)
			exist, err := cm.Exist(ctx, manifest)
			require.NoError(t, err)
			require.True(t, exist, "the job is still within its retention")

			job.CleanupTs = tsoutil.ComposeTSByTime(time.Now().Add(-time.Hour))
			remove := mockey.Mock(lance.RemoveExploreDir).Return(merr.ErrIoFailed).Build()
			gc(job) // RemoveJob is not mocked: the job must stay until its manifests are gone
			remove.UnPatch()
			require.Zero(t, rollbacks, "a removal that is tried again must not broadcast each time")

			importMeta.EXPECT().RemoveJob(mock.Anything, int64(1)).Return(nil).Once()
			gc(job)
			require.Equal(t, 1, rollbacks)
			exist, err = cm.Exist(ctx, manifest)
			require.NoError(t, err)
			require.False(t, exist)
		})
	}
}
