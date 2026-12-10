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
	"bytes"
	"context"
	"path"
	"strings"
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
	"github.com/milvus-io/milvus/internal/storagev2/packed"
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

func newLanceTestJob() *Job {
	return &Job{ImportJob: &datapb.ImportJob{
		JobID: 1, CollectionID: 2, PartitionIDs: []int64{3}, Vchannels: []string{"v0"},
		Version: internalpb.ImportVersion_ImportVersionV3, State: internalpb.ImportJobState_Pending,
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
		datasetDir string, lanceVersion uint64, jobID int64, _ *indexpb.StorageConfig, external *importutilv2.SourceStorageConfig,
	) (*lance.SplitResult, error) {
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
		return &lance.SplitResult{
			DatasetPath: testLanceDataset, ExploreManifestPath: "manifest",
			Ranges: []packed.RowRange{{Begin: 0, End: 2}, {Begin: 2, End: 3}},
		}, nil
	}).Build()
	t.Cleanup(func() { split.UnPatch() })
	return m
}

func newLanceTestChecker(t *testing.T, im ImportMeta) *importCheckerV3 {
	mt := &meta.Meta{ChunkManager: storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))}
	checker := NewImportCheckerV3(context.Background(), mt, nil, newAtomicAllocator(t, 50), im, nil, ImportCheckerHooks{}).(*importCheckerV3)
	t.Cleanup(checker.Close)
	return checker
}

func TestNeedsLanceSplit(t *testing.T) {
	require.False(t, NeedsLanceSplit(nil))
	job := newLanceTestJob()
	require.True(t, NeedsLanceSplit(job))
	job.Version = internalpb.ImportVersion_ImportVersionV2
	require.False(t, NeedsLanceSplit(job))
	job.Version = internalpb.ImportVersion_ImportVersionV3
	job.State = internalpb.ImportJobState_Failed
	require.False(t, NeedsLanceSplit(job))
	require.True(t, isLanceJob(job), "GC still owns an interrupted split")
}

// TestPendingLanceJob checks that a Lance job gets no task before its dataset is
// split, that the split does not hold up the checker, and that PreImport gets
// only the row ranges needed to count the rows.
func TestPendingLanceJob(t *testing.T) {
	ctx := context.Background()
	importMeta, split := newTestImportMeta(t), mockLanceSplit(t)
	require.NoError(t, importMeta.AddJob(ctx, newLanceTestJob()))
	checker := newLanceTestChecker(t, importMeta)
	started, release := make(chan struct{}), make(chan struct{})
	split.during = func() { close(started); <-release }
	unsplit := importMeta.GetJob(ctx, 1)

	checker.checkJob(importMeta.GetJob(ctx, 1))
	<-started
	// A tick while the split runs neither splits again nor creates a task.
	checker.checkJob(importMeta.GetJob(ctx, 1))
	require.Empty(t, importMeta.GetTaskByJob(ctx, 1))
	require.Equal(t, internalpb.ImportJobState_Pending, importMeta.GetJob(ctx, 1).GetState())
	close(release)
	checker.splits.wg.Wait()
	require.EqualValues(t, 1, split.calls.Load())
	// A tick that still looks at the job as it was before the split splits it
	// again. Whatever comes of that, the job keeps the files it has.
	split.during = nil
	for _, errs := range [][]error{nil, {merr.WrapErrImportFailedMsg("lance version 3 not found")}} {
		split.errs = errs
		checker.checkJob(unsplit)
		checker.splits.wg.Wait()
	}
	require.EqualValues(t, 3, split.calls.Load())

	job := importMeta.GetJob(ctx, 1)
	files := job.GetFiles()
	require.Len(t, files, 2)
	require.Equal(t, testLanceDataset, job.GetLancePaths().GetDatasetPath())
	require.Equal(t, "manifest", job.GetLancePaths().GetExploreManifestPath())
	bounds := []int64{0, 2, 3}
	for i, file := range files {
		require.EqualValues(t, 50+i, file.GetId())
		require.True(t, proto.Equal(&internalpb.LanceImportSource{RowBegin: bounds[i], RowEnd: bounds[i+1]}, file.GetLanceSource()))
		// Code that reads paths must not take a range for the whole dataset.
		require.Empty(t, file.GetPaths())
		require.Equal(t, []string{"[data/ds.lance] rows [0, 2)", "[data/ds.lance] rows [2, 3)"}[i], progressFileName(job, file))
	}
	require.False(t, importutilv2.IsLanceUnsplit(files[:1], job.GetOptions()), "a small dataset is one import file")
	require.True(t, isLanceJob(job))
	require.True(t, isLanceJob(unsplit), "a split that failed may have left a manifest")

	checker.checkJob(importMeta.GetJob(ctx, 1))
	require.Equal(t, internalpb.ImportJobState_PreImporting, importMeta.GetJob(ctx, 1).GetState())
	var counted []int64
	for _, task := range importMeta.GetTaskByJob(ctx, 1) {
		v3 := task.(*preImportV3Task)
		metadataOnly, hasParquet := v3.metadataMode()
		require.True(t, metadataOnly)
		require.False(t, hasParquet)
		req, err := AssemblePreImportV3Request(v3, job)
		require.NoError(t, err)
		for _, file := range req.GetImportFiles() {
			counted = append(counted, file.GetId())
			require.Empty(t, file.GetPaths())
			require.NotNil(t, file.GetLanceSource())
			require.Empty(t, file.GetLanceSource().GetDatasetPath())
			require.Empty(t, file.GetLanceSource().GetExploreManifestPath())
			i := file.GetId() - 50
			require.Equal(t, bounds[i], file.GetLanceSource().GetRowBegin())
			require.Equal(t, bounds[i+1], file.GetLanceSource().GetRowEnd())
		}
	}
	require.ElementsMatch(t, []int64{50, 51}, counted)
}

// Both bounds are zero for an empty dataset. The presence of the empty
// source message must still distinguish the range from an unsplit job.
func TestLanceEmptyRangeAfterReload(t *testing.T) {
	job := newLanceTestJob()
	job.LancePaths = &internalpb.LanceImportSourcePaths{DatasetPath: testLanceDataset, ExploreManifestPath: "manifest"}
	job.Files = []*internalpb.ImportFile{{Id: 9, LanceSource: &internalpb.LanceImportSource{}}}
	data, err := proto.Marshal(job.ImportJob)
	require.NoError(t, err)
	reloaded := &datapb.ImportJob{}
	require.NoError(t, proto.Unmarshal(data, reloaded))
	restored := NewJob(reloaded)
	require.True(t, isLanceJob(restored))
	require.False(t, NeedsLanceSplit(restored))
	require.Equal(t, "[data/ds.lance] rows [0, 0)", progressFileName(restored, restored.GetFiles()[0]))
	file := fileForReshard(restored, restored.GetFiles()[0])
	require.True(t, proto.Equal(&internalpb.LanceImportSource{
		DatasetPath: testLanceDataset, ExploreManifestPath: "manifest",
	}, file.GetLanceSource()))
}

// A job is stored under one catalog key. Even with all ID ranges assigned,
// increasing either path by one byte must not add one byte per file.
func TestLanceJobStoresPathsOnce(t *testing.T) {
	ctx := context.Background()
	const fileCount, rowsPerFile = 1024, 100_000
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	dataset := path.Join(cm.RootPath(), strings.Repeat(strings.Repeat("d", 99)+"/", 7), "table.lance")
	manifest := strings.Repeat(strings.Repeat("m", 99)+"/", 7) + "_metadata/manifest-1.avro"
	require.NoError(t, cm.Write(ctx, dataset+"/_versions/1.manifest", []byte("m")))
	explore := mockey.Mock(packed.ExploreLanceDataset).Return(&packed.LanceDatasetInfo{Rows: fileCount * rowsPerFile, ManifestPath: manifest}, nil).Build()
	defer explore.UnPatch()

	im := newTestImportMeta(t)
	job := newLanceTestJob()
	job.Files[0].Paths = []string{dataset + "/"}
	require.NoError(t, im.AddJob(ctx, job))
	splitLanceJob(ctx, cm, newAtomicAllocator(t, 478060287892037634), im, job)
	require.Len(t, im.GetJob(ctx, 1).GetFiles(), fileCount)
	ranges := make([]*commonpb.IDRange, fileCount)
	for i := range ranges {
		begin := int64(478060287892138000) + int64(i)*rowsPerFile
		ranges[i] = &commonpb.IDRange{Begin: begin, End: begin + rowsPerFile}
	}
	require.NoError(t, im.UpdateJob(ctx, 1, UpdateJobIDRanges(ranges)))
	encoded, err := proto.Marshal(im.GetJob(ctx, 1).(*Job).ImportJob)
	require.NoError(t, err)
	require.Equal(t, 1, bytes.Count(encoded, []byte(dataset)))
	require.Equal(t, 1, bytes.Count(encoded, []byte(manifest)))
	require.Less(t, len(encoded), 64*1024)

	reloaded := &datapb.ImportJob{}
	require.NoError(t, proto.Unmarshal(encoded, reloaded))
	restored := NewJob(reloaded)
	last := restored.GetFiles()[fileCount-1]
	plan, err := reshardPlan(restored, &datapb.ReshardTask{FileIds: []int64{last.GetId()}}, getImportV3Config())
	require.NoError(t, err)
	require.Len(t, plan.GetFiles(), 1)
	file := plan.GetFiles()[0]
	require.True(t, proto.Equal(ranges[fileCount-1], file.GetIdRange()))
	require.Equal(t, dataset, file.GetLanceSource().GetDatasetPath())
	require.Equal(t, manifest, file.GetLanceSource().GetExploreManifestPath())
	require.EqualValues(t, (fileCount-1)*rowsPerFile, file.GetLanceSource().GetRowBegin())
	require.EqualValues(t, fileCount*rowsPerFile, file.GetLanceSource().GetRowEnd())
	require.Empty(t, last.GetLanceSource().GetDatasetPath())
	require.Empty(t, last.GetLanceSource().GetExploreManifestPath())
}

// TestLanceSplitFailure checks that a dataset that cannot be split fails the job
// with the reason, that an outage of Milvus's own storage does not, and that a split
// never brings back a job that ended meanwhile.
func TestLanceSplitFailure(t *testing.T) {
	ctx := context.Background()
	defer func(window time.Duration) { externalRetryWindow = window }(externalRetryWindow)
	down := merr.WrapErrServiceUnavailable("object storage is down")
	missing := merr.Wrap(packed.ErrLoonPermanent, "lance version 3 not found")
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
		t.Run(c.name, func(t *testing.T) {
			importMeta, split := newTestImportMeta(t), mockLanceSplit(t)
			newJob := newLanceTestJob()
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
			checker := newLanceTestChecker(t, importMeta)
			checker.checkJob(importMeta.GetJob(ctx, 1))
			checker.splits.wg.Wait()

			require.EqualValues(t, c.calls, split.calls.Load())
			job := importMeta.GetJob(ctx, 1)
			require.Equal(t, c.state, job.GetState())
			require.Contains(t, job.GetReason(), c.reason)
			require.Len(t, job.GetFiles(), c.files)
			require.Empty(t, importMeta.GetTaskByJob(ctx, 1))
		})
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
		job := newLanceTestJob()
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
	importMeta := newTestImportMeta(t)
	require.NoError(t, importMeta.AddJob(ctx, newLanceTestJob()))
	started := make(chan struct{}, 2)
	hang := mockey.Mock(lance.Split).To(func(ctx context.Context, _, _ storage.ChunkManager, _ *schemapb.CollectionSchema,
		_ string, _ uint64, _ int64, _ *indexpb.StorageConfig, _ *importutilv2.SourceStorageConfig,
	) (*lance.SplitResult, error) {
		started <- struct{}{}
		<-ctx.Done()
		return nil, ctx.Err()
	}).Build()
	defer hang.UnPatch()

	checker := newLanceTestChecker(t, importMeta)
	checker.checkJob(importMeta.GetJob(ctx, 1))
	<-started
	checker.Close()
	require.Empty(t, checker.splits.running, "closing the checker ends the split")
	require.Equal(t, internalpb.ImportJobState_Pending, importMeta.GetJob(ctx, 1).GetState(), "the next DataCoord splits the job")

	checker = newLanceTestChecker(t, importMeta)
	checker.checkJob(importMeta.GetJob(ctx, 1))
	<-started
	require.NoError(t, importMeta.UpdateJob(ctx, 1, UpdateJobState(internalpb.ImportJobState_Failed), UpdateJobReason("aborted")))
	checker.splits.cancelInactive(ctx, importMeta)
	checker.splits.wg.Wait()
	require.Equal(t, "aborted", importMeta.GetJob(ctx, 1).GetReason())
}

// TestLanceManifestsLiveUntilJobGC checks that the explore manifests, which the
// tasks read, are removed together with the job and not before.
func TestLanceManifestsLiveUntilJobGC(t *testing.T) {
	ctx := context.Background()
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
	gc := (&importCheckerV3{ctx: ctx, meta: &meta.Meta{ChunkManager: cm}, importMeta: importMeta, hooks: hooks}).CheckGC

	job := newLanceTestJob()
	job.State = internalpb.ImportJobState_Failed
	job.LancePaths = &internalpb.LanceImportSourcePaths{DatasetPath: testLanceDataset, ExploreManifestPath: manifest}
	job.Files = []*internalpb.ImportFile{{Id: 9, LanceSource: &internalpb.LanceImportSource{RowEnd: 1}}}
	job.CleanupTs = tsoutil.ComposeTSByTime(time.Now().Add(time.Hour))
	gc(job)
	exist, err := cm.Exist(ctx, manifest)
	require.NoError(t, err)
	require.True(t, exist, "the job is still within its retention")

	job.CleanupTs = tsoutil.ComposeTSByTime(time.Now().Add(-time.Hour))
	remove := mockey.Mock(lance.RemoveExploreDir).Return(merr.ErrIoFailed).Build()
	func() {
		defer remove.UnPatch()
		gc(job) // RemoveJob is not mocked: the job must stay until its manifests are gone
	}()
	require.Zero(t, rollbacks, "a removal that is tried again must not broadcast each time")

	importMeta.EXPECT().RemoveJob(mock.Anything, int64(1)).Return(nil).Once()
	gc(job)
	require.Equal(t, 1, rollbacks)
	exist, err = cm.Exist(ctx, manifest)
	require.NoError(t, err)
	require.False(t, exist)
}
