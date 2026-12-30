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

package copysegment

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	kvdatacoord "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	snapshotformat "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
)

func waitCopySnapshotLoadDone(t *testing.T, job CopySegmentJob) {
	t.Helper()
	cache := job.(*Job).SnapshotCache
	require.NotNil(t, cache)
	cache.mu.Lock()
	future := cache.inFlight
	cache.mu.Unlock()
	if future == nil {
		return
	}
	select {
	case <-future.Inner():
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for background snapshot load")
	}
}

type realExternalReadSnapshotSource struct {
	restoreSnapshotSource
	permits chan struct{}
}

func (s *realExternalReadSnapshotSource) ReadExternalSnapshotDataWithChunkManager(
	ctx context.Context,
	cm storage.ChunkManager,
	snapshotS3Location string,
	includeSegments bool,
) (*snapshotstorage.SnapshotData, error) {
	if err := snapshotstorage.ValidateSnapshotObjectPathForBucket(cm, "snapshot_s3_location", snapshotS3Location, ""); err != nil {
		return nil, err
	}
	var opts []snapshotstorage.SnapshotReaderOption
	if s.permits != nil {
		opts = append(opts, snapshotstorage.WithManifestReadPermits(s.permits))
	}
	return snapshotstorage.NewSnapshotReader(cm, opts...).ReadSnapshot(ctx, snapshotS3Location, includeSegments)
}

type stalledS3ClusterStub struct {
	session.Cluster
	slots map[int64]*session.WorkerSlots
}

func (c *stalledS3ClusterStub) QuerySlot() map[int64]*session.WorkerSlots {
	return c.slots
}

func (c *stalledS3ClusterStub) CreateCopySegment(int64, *datapb.CopySegmentRequest, int64, bool, taskcommon.Resource) error {
	return nil
}

func (c *stalledS3ClusterStub) DropCopySegmentAttempt(int64, *datapb.DropCopySegmentRequest) error {
	return nil
}

type healthyDummyTask struct {
	taskID     int64
	state      atomic.Int32
	dispatched chan struct{}
	once       sync.Once
}

func newHealthyDummyTask(taskID int64) *healthyDummyTask {
	t := &healthyDummyTask{taskID: taskID, dispatched: make(chan struct{})}
	t.state.Store(int32(taskcommon.Init))
	return t
}

func (t *healthyDummyTask) GetTaskID() int64                           { return t.taskID }
func (t *healthyDummyTask) GetTaskType() taskcommon.Type               { return taskcommon.Stats }
func (t *healthyDummyTask) GetTaskState() taskcommon.State             { return taskcommon.State(t.state.Load()) }
func (t *healthyDummyTask) GetTaskSlot() int64                         { return 1 }
func (t *healthyDummyTask) GetTaskResource() taskcommon.Resource       { return taskcommon.Resource{} }
func (t *healthyDummyTask) SetTaskTime(taskcommon.TimeType, time.Time) {}
func (t *healthyDummyTask) GetTaskTime(taskcommon.TimeType) time.Time  { return time.Time{} }
func (t *healthyDummyTask) GetTaskVersion() int64                      { return 1 }
func (t *healthyDummyTask) CreateTaskOnWorker(int64, session.Cluster, taskcommon.Resource) {
	t.state.Store(int32(taskcommon.Finished))
	t.once.Do(func() { close(t.dispatched) })
}
func (t *healthyDummyTask) QueryTaskOnWorker(session.Cluster) {}
func (t *healthyDummyTask) DropTaskOnWorker(session.Cluster)  {}

type multiFileChunkManager struct {
	storage.ChunkManager
	readFn func(ctx context.Context, filePath string) ([]byte, error)
}

func (m *multiFileChunkManager) Read(ctx context.Context, filePath string) ([]byte, error) {
	return m.readFn(ctx, filePath)
}

type inspectorSchedulerStub struct {
	task.GlobalScheduler
	enqueued []int64
}

func (s *inspectorSchedulerStub) Enqueue(t task.Task) {
	s.enqueued = append(s.enqueued, t.GetTaskID())
}

func newSchedulerPendingTask(
	t *testing.T,
	ctx context.Context,
	copyMeta CopySegmentMeta,
	mt *meta.Meta,
	source SnapshotSource,
	jobID, taskID, srcSeg, dstSeg int64,
) *Task {
	t.Helper()
	tsk := &Task{
		Ctx:          ctx,
		CopyMeta:     copyMeta,
		Meta:         mt,
		SnapshotMeta: source,
		Alloc:        &EmbeddedAllocator{},
		Tr:           timerecord.NewTimeRecorder("copy segment task"),
		Times:        taskcommon.NewTimes(),
	}
	tsk.Task.Store(&datapb.CopySegmentTask{
		TaskId:       taskID,
		JobId:        jobID,
		CollectionId: 100,
		NodeId:       meta.NullNodeID,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskPending,
		IdMappings:   []*datapb.CopySegmentIDMapping{{SourceSegmentId: srcSeg, TargetSegmentId: dstSeg, PartitionId: 10}},
	})
	require.NoError(t, copyMeta.AddTask(ctx, tsk))
	return tsk
}

func newStalledS3Env(t *testing.T) (*httptest.Server, storage.ChunkManager, *atomic.Int32, *atomic.Int32, chan struct{}, func()) {
	t.Helper()
	var reqCount, reqCanceled atomic.Int32
	firstReqStarted := make(chan struct{})
	var firstOnce sync.Once
	release := make(chan struct{})
	var releaseOnce sync.Once
	unlock := func() { releaseOnce.Do(func() { close(release) }) }

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqCount.Add(1)
		firstOnce.Do(func() { close(firstReqStarted) })
		select {
		case <-r.Context().Done():
			reqCanceled.Add(1)
		case <-release:
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	t.Cleanup(func() {
		unlock()
		srv.Close()
	})

	addr := strings.TrimPrefix(srv.URL, "http://")
	foreignCM, err := storage.NewRemoteChunkManager(
		context.Background(),
		&objectstorage.Config{
			Address:           addr,
			AccessKeyID:       "minioadmin",
			SecretAccessKeyID: "minioadmin",
			UseSSL:            false,
			BucketName:        "ext-bucket",
			RootPath:          "ext-root",
			CloudProvider:     objectstorage.CloudProviderAWS,
			SkipBucketCheck:   true,
			ReadRetryAttempts: 1,
		},
	)
	require.NoError(t, err)
	return srv, foreignCM, &reqCount, &reqCanceled, firstReqStarted, unlock
}

func TestGlobalScheduler_ColdStalledJobsDoNotStarveOrDeadlock(t *testing.T) {
	paramtable.Init()
	origScheduleInterval := Params.DataCoordCfg.TaskScheduleInterval.SwapTempValue("20")
	t.Cleanup(func() { Params.DataCoordCfg.TaskScheduleInterval.SwapTempValue(origScheduleInterval) })
	// Keep production default SnapshotRefIndexLoadTimeout (30s) to prove scheduler
	// isolation comes from 0ms non-blocking polling rather than shrinking timeouts.
	require.Equal(t, 30*time.Second, copySegmentSnapshotReadTimeout())

	_, foreignCM, reqCount, reqCanceled, firstReqStarted, _ := newStalledS3Env(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
	store := metacache.NewMetaStore(nil)
	mt := &meta.Meta{MetaStore: store, Ctx: ctx, Catalog: catalog, Segments: meta.NewSegmentsInfo(store)}
	source := &realExternalReadSnapshotSource{}
	copyMeta, err := NewCopySegmentMeta(ctx, catalog, mt, nil, source, &EmbeddedAllocator{})
	require.NoError(t, err)
	t.Cleanup(func() { copyMeta.(*Meta).CloseSnapshotCaches() })

	mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).To(
		func(context.Context, *objectstorage.Config, snapshotstorage.Direction, string, string) (*snapshotstorage.ResolvedForeignStorage, error) {
			return &snapshotstorage.ResolvedForeignStorage{
				ForeignCM:            foreignCM,
				ForeignStorageConfig: &indexpb.StorageConfig{StorageType: "remote", BucketName: "ext-bucket"},
			}, nil
		}).Build()
	t.Cleanup(func() { mockResolve.UnPatch() })

	cluster := &stalledS3ClusterStub{
		slots: map[int64]*session.WorkerSlots{
			1: {NodeID: 1, AvailableSlots: 512},
		},
	}
	scheduler := task.NewGlobalTaskScheduler(ctx, cluster)
	scheduler.Start()
	t.Cleanup(scheduler.Stop)

	// More stalled tasks than execution slots must not starve unrelated work.
	const numJobs = 3
	var tasksToAbort []*Task
	for j := 0; j < numJobs; j++ {
		jobID := int64(700 + j)
		job := NewTestCopyJob(jobID, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
		job.External = true
		job.SnapshotS3Location = fmt.Sprintf("s3://ext-bucket/snapshots/1/metadata/job_%d.json", jobID)
		job.SnapshotCache = &CopySegmentSnapshotCache{}
		require.NoError(t, copyMeta.AddJob(ctx, job))
		for k := 0; k < 47; k++ { // 3 * 47 = 141 > 128 execPool size
			taskID := jobID*1000 + int64(k)
			tsk := newSchedulerPendingTask(t, ctx, copyMeta, mt, source, jobID, taskID, int64(k+1), taskID)
			if k == 0 {
				tasksToAbort = append(tasksToAbort, tsk)
			}
			scheduler.Enqueue(tsk)
		}
	}

	// Already-registered tasks can coexist with inspector-driven preloads.
	inspector := NewCopySegmentInspector(ctx, mt, copyMeta, scheduler).(*Inspector)
	inspector.inspect()
	select {
	case <-firstReqStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("stalled external S3 read never started")
	}

	healthy := newHealthyDummyTask(999999)
	start := time.Now()
	scheduler.Enqueue(healthy)
	select {
	case <-healthy.dispatched:
	case <-time.After(2 * time.Second):
		t.Fatal("unrelated healthy task starved by cold stalled external jobs")
	}
	require.Less(t, time.Since(start), 2*time.Second)

	// Wait for all 3 independent cold stalled jobs to start their single S3 read.
	require.Eventually(t, func() bool {
		return reqCount.Load() == int32(numJobs)
	}, 3*time.Second, 20*time.Millisecond)

	// Pending tasks must stay Pending (never falsely failed) and each job starts
	// exactly 1 in-flight S3 request despite 47 sibling tasks per job.
	for _, tsk := range tasksToAbort {
		require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskPending, copyMeta.GetTask(ctx, tsk.GetTaskId()).GetState())
	}
	require.Equal(t, int32(numJobs), reqCount.Load())

	// AbortAndRemoveTask / Finalize must complete promptly without deadlocking on cache.mu.
	abortDone := make(chan struct{})
	go func() {
		defer close(abortDone)
		for _, tsk := range tasksToAbort {
			scheduler.AbortAndRemoveTask(tsk.GetTaskId())
		}
	}()
	select {
	case <-abortDone:
	case <-time.After(2 * time.Second):
		t.Fatal("AbortAndRemoveTask deadlocked while snapshot load was stalled")
	}

	// Shutting down Meta cancels all in-flight HTTP requests promptly.
	copyMeta.(*Meta).CloseSnapshotCaches()
	require.Eventually(t, func() bool {
		return reqCanceled.Load() == int32(numJobs)
	}, 3*time.Second, 20*time.Millisecond)
}

func TestExternalSnapshotLoad_PerReadTimeoutCancelsStalledHTTPAndRetriesCleanly(t *testing.T) {
	paramtable.Init()
	origTimeout := Params.DataCoordCfg.SnapshotRefIndexLoadTimeout.SwapTempValue("150ms")
	t.Cleanup(func() { Params.DataCoordCfg.SnapshotRefIndexLoadTimeout.SwapTempValue(origTimeout) })

	_, foreignCM, reqCount, reqCanceled, _, _ := newStalledS3Env(t)
	ctx := context.Background()
	source := &realExternalReadSnapshotSource{}
	job := NewTestCopyJob(710, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
	job.External = true
	job.SnapshotS3Location = "s3://ext-bucket/snapshots/1/metadata/timeout.json"
	job.SnapshotCache = &CopySegmentSnapshotCache{}
	t.Cleanup(job.SnapshotCache.Close)

	mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).To(
		func(context.Context, *objectstorage.Config, snapshotstorage.Direction, string, string) (*snapshotstorage.ResolvedForeignStorage, error) {
			return &snapshotstorage.ResolvedForeignStorage{
				ForeignCM:            foreignCM,
				ForeignStorageConfig: &indexpb.StorageConfig{StorageType: "remote", BucketName: "ext-bucket"},
			}, nil
		}).Build()
	t.Cleanup(func() { mockResolve.UnPatch() })

	// Non-blocking poll triggers background load in 0ms.
	_, err := loadCopySnapshot(ctx, pollSnapshot, job, source, nil, nil)
	require.ErrorIs(t, err, errCopySnapshotLoading)
	waitCopySnapshotLoadDone(t, job)

	// Settled timeout error is delivered once, underlying HTTP request was canceled,
	// and timeout is NOT cached so a later retry succeeds.
	_, err = loadCopySnapshot(ctx, pollSnapshot, job, source, nil, nil)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.GreaterOrEqual(t, reqCount.Load(), int32(1))
	require.Eventually(t, func() bool { return reqCanceled.Load() >= 1 }, 2*time.Second, 20*time.Millisecond)

	// Switch to a healthy reader and confirm retry succeeds without cache poisoning.
	goodMeta := &snapshotstorage.SnapshotData{SnapshotInfo: &datapb.SnapshotInfo{Id: 10, CollectionId: 1}}
	mockRead := mockey.Mock((*realExternalReadSnapshotSource).ReadExternalSnapshotDataWithChunkManager).Return(goodMeta, nil).Build()
	t.Cleanup(func() { mockRead.UnPatch() })

	_, err = loadCopySnapshot(ctx, pollSnapshot, job, source, nil, nil)
	require.ErrorIs(t, err, errCopySnapshotLoading)
	waitCopySnapshotLoadDone(t, job)
	loaded, err := loadCopySnapshot(ctx, pollSnapshot, job, source, nil, nil)
	require.NoError(t, err)
	require.EqualValues(t, 10, loaded.SnapshotInfo.GetId())
}

func TestInspector_PrewarmAvoidsSchedulerBackoffAndPropagatesPermanentError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
	store := metacache.NewMetaStore(nil)
	mt := &meta.Meta{MetaStore: store, Ctx: ctx, Catalog: catalog, Segments: meta.NewSegmentsInfo(store)}

	var coldLoads atomic.Int32
	started := make(chan struct{}, 4)
	gate := make(chan struct{})
	var loadErr atomic.Value
	source := &restoreSnapshotSource{}
	mockRead := mockey.Mock((*restoreSnapshotSource).ReadSnapshotData).To(
		func(_ *restoreSnapshotSource, loadCtx context.Context, _ int64, name string, _ bool) (*snapshotstorage.SnapshotData, error) {
			if name == "cold-snap" {
				coldLoads.Add(1)
				started <- struct{}{}
				select {
				case <-gate:
				case <-loadCtx.Done():
					return nil, loadCtx.Err()
				}
				if v := loadErr.Load(); v != nil {
					return nil, v.(error)
				}
			}
			return &snapshotstorage.SnapshotData{SnapshotInfo: &datapb.SnapshotInfo{Id: 1, CollectionId: 1}}, nil
		}).Build()
	t.Cleanup(func() { mockRead.UnPatch() })

	copyMeta, err := NewCopySegmentMeta(ctx, catalog, mt, nil, source, &EmbeddedAllocator{})
	require.NoError(t, err)
	t.Cleanup(func() { copyMeta.(*Meta).CloseSnapshotCaches() })

	coldJob := NewTestCopyJob(801, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
	coldJob.SnapshotName = "cold-snap"
	coldJob.SnapshotCache = &CopySegmentSnapshotCache{}
	require.NoError(t, copyMeta.AddJob(ctx, coldJob))
	coldTask1 := newSchedulerPendingTask(t, ctx, copyMeta, mt, source, 801, 8011, 1, 2001)
	coldTask2 := newSchedulerPendingTask(t, ctx, copyMeta, mt, source, 801, 8012, 2, 2002)

	warmJob := NewTestCopyJob(802, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
	warmJob.SnapshotName = "warm-snap"
	warmJob.SnapshotCache = NewCopySegmentSnapshotCache(&snapshotstorage.SnapshotData{SnapshotInfo: &datapb.SnapshotInfo{Id: 2}})
	require.NoError(t, copyMeta.AddJob(ctx, warmJob))
	warmTask := newSchedulerPendingTask(t, ctx, copyMeta, mt, source, 802, 8021, 3, 2003)

	schedStub := &inspectorSchedulerStub{}
	inspector := NewCopySegmentInspector(ctx, mt, copyMeta, schedStub).(*Inspector)

	// Tick 1: cold job starts prewarm (0 tasks enqueued -> 0 scheduler backoff),
	// while warm job enqueues immediately on the same tick.
	inspector.inspect()
	require.Equal(t, []int64{warmTask.GetTaskId()}, schedStub.enqueued)
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("cold prewarm loader never started")
	}
	require.EqualValues(t, 1, coldLoads.Load())

	// Tick 2 while still loading: still coalesced (1 load), still not enqueued.
	schedStub.enqueued = nil
	inspector.inspect()
	require.Equal(t, []int64{warmTask.GetTaskId()}, schedStub.enqueued)
	require.EqualValues(t, 1, coldLoads.Load())

	// Finish with a permanent error: Inspector must NOT consume/drop it; it must
	// enqueue Pending tasks so CreateTaskOnWorker fails the job with the error.
	loadErr.Store(merr.WrapErrDataIntegrityMsg("corrupt snapshot"))
	close(gate)
	waitCopySnapshotLoadDone(t, copyMeta.GetJob(ctx, 801))

	schedStub.enqueued = nil
	inspector.inspect()
	require.Contains(t, schedStub.enqueued, coldTask1.GetTaskId())
	require.Contains(t, schedStub.enqueued, coldTask2.GetTaskId())

	coldTask1.CreateTaskOnWorker(1, &stalledS3ClusterStub{}, taskcommon.Resource{})
	require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskFailed, copyMeta.GetTask(ctx, coldTask1.GetTaskId()).GetState())
	require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, copyMeta.GetJob(ctx, 801).GetState())
}

func TestMultiFileHealthySnapshot_ExceedsPerReadTimeout_ExternalAndInClusterRestart(t *testing.T) {
	paramtable.Init()
	origTimeout := Params.DataCoordCfg.SnapshotRefIndexLoadTimeout.SwapTempValue("90ms")
	t.Cleanup(func() { Params.DataCoordCfg.SnapshotRefIndexLoadTimeout.SwapTempValue(origTimeout) })

	metaPath := path.Join(snapshotstorage.SnapshotRootPath, "1", snapshotstorage.SnapshotMetadataSubPath, "large.json")
	manifestPaths := []string{
		path.Join(snapshotstorage.SnapshotRootPath, "1", snapshotstorage.SnapshotManifestsSubPath, "1.avro"),
		path.Join(snapshotstorage.SnapshotRootPath, "1", snapshotstorage.SnapshotManifestsSubPath, "2.avro"),
		path.Join(snapshotstorage.SnapshotRootPath, "1", snapshotstorage.SnapshotManifestsSubPath, "3.avro"),
		path.Join(snapshotstorage.SnapshotRootPath, "1", snapshotstorage.SnapshotManifestsSubPath, "4.avro"),
	}
	metaBytes, err := snapshotformat.MarshalSnapshotMetadata(&datapb.SnapshotMetadata{
		FormatVersion: snapshotformat.SnapshotFormatVersion,
		SnapshotInfo:  &datapb.SnapshotInfo{Id: 55, CollectionId: 1, Name: "large"},
		Collection:    &datapb.CollectionDescription{},
		ManifestList:  manifestPaths,
	})
	require.NoError(t, err)
	manifests := make(map[string][]byte, len(manifestPaths))
	for i, mp := range manifestPaths {
		b, marshalErr := snapshotformat.MarshalSegmentManifest(&datapb.SegmentDescription{
			SegmentId:   int64(i + 1),
			ChannelName: "ch1",
		})
		require.NoError(t, marshalErr)
		manifests[mp] = b
	}

	for _, external := range []bool{false, true} {
		name := "in_cluster_restart"
		if external {
			name = "external"
		}
		t.Run(name, func(t *testing.T) {
			var readCalls atomic.Int32
			var missingDeadline atomic.Bool
			cm := &multiFileChunkManager{
				readFn: func(ctx context.Context, filePath string) ([]byte, error) {
					if _, hasDeadline := ctx.Deadline(); !hasDeadline {
						missingDeadline.Store(true)
					}
					readCalls.Add(1)
					select {
					case <-time.After(35 * time.Millisecond):
					case <-ctx.Done():
						return nil, ctx.Err()
					}
					if filePath == metaPath {
						return metaBytes, nil
					}
					return manifests[filePath], nil
				},
			}
			reader := snapshotstorage.NewSnapshotReader(cm, snapshotstorage.WithManifestReadPermits(make(chan struct{}, 1)))

			ctx := context.Background()
			catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
			store := metacache.NewMetaStore(nil)
			mt := &meta.Meta{MetaStore: store, Ctx: ctx, Catalog: catalog, Segments: meta.NewSegmentsInfo(store)}
			source := &restoreSnapshotSource{}

			mockInCluster := mockey.Mock((*restoreSnapshotSource).ReadSnapshotData).To(
				func(_ *restoreSnapshotSource, loadCtx context.Context, _ int64, _ string, includeSegments bool) (*snapshotstorage.SnapshotData, error) {
					return reader.ReadSnapshot(loadCtx, metaPath, includeSegments)
				}).Build()
			t.Cleanup(func() { mockInCluster.UnPatch() })
			mockExt := mockey.Mock((*restoreSnapshotSource).ReadExternalSnapshotDataWithChunkManager).To(
				func(_ *restoreSnapshotSource, loadCtx context.Context, _ storage.ChunkManager, loc string, includeSegments bool) (*snapshotstorage.SnapshotData, error) {
					return reader.ReadSnapshot(loadCtx, loc, includeSegments)
				}).Build()
			t.Cleanup(func() { mockExt.UnPatch() })
			mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).To(
				func(context.Context, *objectstorage.Config, snapshotstorage.Direction, string, string) (*snapshotstorage.ResolvedForeignStorage, error) {
					return &snapshotstorage.ResolvedForeignStorage{
						ForeignCM:            cm,
						ForeignStorageConfig: &indexpb.StorageConfig{StorageType: "remote", BucketName: "b"},
					}, nil
				}).Build()
			t.Cleanup(func() { mockResolve.UnPatch() })

			// Simulate restart: persist job then reload CopySegmentMeta with empty cache.
			persisted := NewTestCopyJob(900, datapb.CopySegmentJobState_CopySegmentJobPending).(*Job)
			persisted.CreatesCollection = true
			persisted.External = external
			persisted.SnapshotS3Location = metaPath
			persisted.ChannelMapping = map[string]string{"ch1": "ch1"}
			persisted.IdMappings = []*datapb.CopySegmentIDMapping{{SourceSegmentId: 1, TargetSegmentId: 2001, PartitionId: 10}}
			require.NoError(t, catalog.Update(ctx, metastore.SaveCopySegmentJob(persisted.CopySegmentJob)))

			recovered, err := NewCopySegmentMeta(ctx, catalog, mt, nil, source, &EmbeddedAllocator{})
			require.NoError(t, err)
			t.Cleanup(func() { recovered.(*Meta).CloseSnapshotCaches() })

			checker := &Checker{Ctx: ctx, Meta: mt, CopyMeta: recovered, SnapshotSource: source}
			job := recovered.GetJob(ctx, 900)
			// Poll 1: starts background load and returns immediately (0ms).
			start := time.Now()
			require.ErrorIs(t, checker.registerRestoreSegments(job), errCopySnapshotLoading)
			require.Less(t, time.Since(start), 30*time.Millisecond)

			// Wait for 5 serial 35ms reads (~175ms > 90ms per-object timeout) to finish.
			waitCopySnapshotLoadDone(t, job)
			require.NoError(t, checker.registerRestoreSegments(job))
			require.False(t, missingDeadline.Load(), "every object read must carry a per-object deadline")
			require.NotNil(t, mt.GetSegment(ctx, 2001))
			// Loaded exactly once (1 metadata + 4 manifests = 5 reads), never reset.
			require.EqualValues(t, 5, readCalls.Load())
		})
	}
}

func TestCopySegmentSnapshotCache_ConcurrencyFailuresShutdownAndPermits(t *testing.T) {
	t.Run("concurrent sync callers coalesce and share single successful load", func(t *testing.T) {
		cache := &CopySegmentSnapshotCache{}
		t.Cleanup(cache.Close)
		var calls atomic.Int32
		gate := make(chan struct{})
		expected := &snapshotstorage.SnapshotData{SnapshotInfo: &datapb.SnapshotInfo{Id: 7}}

		const n = 6
		var wg sync.WaitGroup
		results := make(chan *snapshotstorage.SnapshotData, n)
		errs := make(chan error, n)
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				data, _, _, err := cache.load(context.Background(), waitForSnapshot, func(context.Context) (*snapshotstorage.SnapshotData, *indexpb.StorageConfig, error) {
					calls.Add(1)
					<-gate
					return expected, nil, nil
				})
				results <- data
				errs <- err
			}()
		}
		require.Eventually(t, func() bool { return calls.Load() == 1 }, time.Second, 5*time.Millisecond)
		close(gate)
		wg.Wait()
		for i := 0; i < n; i++ {
			require.NoError(t, <-errs)
			require.Same(t, expected, <-results)
		}
		require.EqualValues(t, 1, calls.Load())
	})

	t.Run("transient error nil data and panic are never cached", func(t *testing.T) {
		cache := &CopySegmentSnapshotCache{}
		t.Cleanup(cache.Close)

		_, _, _, err := cache.load(context.Background(), waitForSnapshot, func(context.Context) (*snapshotstorage.SnapshotData, *indexpb.StorageConfig, error) {
			return nil, nil, merr.ErrServiceUnavailable
		})
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)

		_, _, _, err = cache.load(context.Background(), waitForSnapshot, func(context.Context) (*snapshotstorage.SnapshotData, *indexpb.StorageConfig, error) {
			return nil, nil, nil
		})
		require.Error(t, err)

		_, _, _, err = cache.load(context.Background(), waitForSnapshot, func(context.Context) (*snapshotstorage.SnapshotData, *indexpb.StorageConfig, error) {
			panic("boom")
		})
		require.ErrorContains(t, err, "panic loading snapshot")

		okData := &snapshotstorage.SnapshotData{SnapshotInfo: &datapb.SnapshotInfo{Id: 9}}
		got, _, _, err := cache.load(context.Background(), waitForSnapshot, func(context.Context) (*snapshotstorage.SnapshotData, *indexpb.StorageConfig, error) {
			return okData, nil, nil
		})
		require.NoError(t, err)
		require.Same(t, okData, got)
	})

	t.Run("permanent error delivered when unobserved and does not poison explicit retry", func(t *testing.T) {
		cache := &CopySegmentSnapshotCache{}
		t.Cleanup(cache.Close)
		permErr := merr.WrapErrDataIntegrityMsg("fingerprint mismatch")

		_, _, _, err := cache.load(context.Background(), pollSnapshot, func(context.Context) (*snapshotstorage.SnapshotData, *indexpb.StorageConfig, error) {
			return nil, nil, permErr
		})
		require.ErrorIs(t, err, errCopySnapshotLoading)

		cache.mu.Lock()
		f := cache.inFlight
		cache.mu.Unlock()
		<-f.Inner()

		// Delivered reliably on the next poll even though no waiter was present.
		_, _, _, err = cache.load(context.Background(), pollSnapshot, func(context.Context) (*snapshotstorage.SnapshotData, *indexpb.StorageConfig, error) {
			t.Fatal("must deliver completed permanent error before starting a new load")
			return nil, nil, nil
		})
		require.ErrorIs(t, err, merr.ErrDataIntegrity)

		// Subsequent explicit retry is not poisoned.
		okData := &snapshotstorage.SnapshotData{SnapshotInfo: &datapb.SnapshotInfo{Id: 11}}
		got, _, _, err := cache.load(context.Background(), waitForSnapshot, func(context.Context) (*snapshotstorage.SnapshotData, *indexpb.StorageConfig, error) {
			return okData, nil, nil
		})
		require.NoError(t, err)
		require.Same(t, okData, got)
	})

	t.Run("component shutdown cancels load and rejects late result from cancel-ignoring loader", func(t *testing.T) {
		ctx := context.Background()
		catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
		store := metacache.NewMetaStore(nil)
		mt := &meta.Meta{MetaStore: store, Ctx: ctx, Catalog: catalog, Segments: meta.NewSegmentsInfo(store)}
		copyMeta, err := NewCopySegmentMeta(ctx, catalog, mt, nil, &restoreSnapshotSource{}, nil)
		require.NoError(t, err)

		job := NewTestCopyJob(950, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
		job.SnapshotCache = &CopySegmentSnapshotCache{}
		require.NoError(t, copyMeta.AddJob(ctx, job))

		started := make(chan struct{})
		release := make(chan struct{})
		var releaseOnce sync.Once
		unlock := func() { releaseOnce.Do(func() { close(release) }) }
		t.Cleanup(unlock)
		loaderDone := make(chan struct{})
		var loadCtxCanceled atomic.Bool

		_, _, _, err = job.SnapshotCache.load(ctx, pollSnapshot, func(loadCtx context.Context) (*snapshotstorage.SnapshotData, *indexpb.StorageConfig, error) {
			close(started)
			<-release
			loadCtxCanceled.Store(loadCtx.Err() != nil)
			close(loaderDone)
			// Simulate a loader that ignores cancellation and returns data late.
			return &snapshotstorage.SnapshotData{SnapshotInfo: &datapb.SnapshotInfo{Id: 99}}, nil, nil
		})
		require.ErrorIs(t, err, errCopySnapshotLoading)
		<-started

		// Checker.Close() triggers Meta.CloseSnapshotCaches() even while parent ctx is alive.
		checker := NewCopySegmentChecker(ctx, mt, nil, nil, copyMeta)
		checker.Close()
		unlock()
		<-loaderDone
		require.True(t, loadCtxCanceled.Load())

		_, _, _, err = job.SnapshotCache.load(ctx, pollSnapshot, func(context.Context) (*snapshotstorage.SnapshotData, *indexpb.StorageConfig, error) {
			t.Fatal("closed cache must not start new loads")
			return nil, nil, nil
		})
		require.ErrorIs(t, err, context.Canceled)
		job.SnapshotCache.mu.Lock()
		require.Nil(t, job.SnapshotCache.data)
		job.SnapshotCache.mu.Unlock()
	})

	t.Run("cross-job permit cap bounds concurrent background loads", func(t *testing.T) {
		origPermits := copySnapshotLoadPermits
		testPermits := syncutil.NewSemaphore(2)
		copySnapshotLoadPermits = testPermits
		t.Cleanup(func() { copySnapshotLoadPermits = origPermits })

		release := make(chan struct{})
		var active, maxActive atomic.Int32
		var loadersWG sync.WaitGroup

		caches := []*CopySegmentSnapshotCache{{}, {}, {}}
		for _, c := range caches {
			t.Cleanup(c.Close)
			_, _, _, err := c.load(context.Background(), pollSnapshot, func(context.Context) (*snapshotstorage.SnapshotData, *indexpb.StorageConfig, error) {
				loadersWG.Add(1)
				defer loadersWG.Done()
				cur := active.Add(1)
				for {
					prev := maxActive.Load()
					if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
						break
					}
				}
				<-release
				active.Add(-1)
				return &snapshotstorage.SnapshotData{SnapshotInfo: &datapb.SnapshotInfo{Id: 1}}, nil, nil
			})
			require.ErrorIs(t, err, errCopySnapshotLoading)
		}

		require.Eventually(t, func() bool { return active.Load() == 2 }, time.Second, 5*time.Millisecond)
		// 3rd job stays without inFlight until a permit is released.
		caches[2].mu.Lock()
		require.Nil(t, caches[2].inFlight)
		caches[2].mu.Unlock()
		require.LessOrEqual(t, maxActive.Load(), int32(2))

		close(release)
		loadersWG.Wait()
		require.Eventually(t, func() bool { return testPermits.Current() == 0 }, time.Second, 5*time.Millisecond)
	})
	t.Run("loading sentinel does not match unrelated ErrServiceNotReady", func(t *testing.T) {
		require.False(t, errors.Is(merr.WrapErrServiceNotReadyMsg("metakv unavailable"), errCopySnapshotLoading))
		require.False(t, IsPermanentSnapshotError(errCopySnapshotLoading))
	})

	t.Run("inspector serves queued jobs before retrying a failed job", func(t *testing.T) {
		origPermits := copySnapshotLoadPermits
		testPermits := syncutil.NewSemaphore(1)
		copySnapshotLoadPermits = testPermits

		ctx := context.Background()
		catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
		store := metacache.NewMetaStore(nil)
		mt := &meta.Meta{MetaStore: store, Ctx: ctx, Catalog: catalog, Segments: meta.NewSegmentsInfo(store)}
		source := &restoreSnapshotSource{}

		started := make(chan string, 8)
		release := make(chan struct{})
		var mu sync.Mutex
		var startOrder []string
		var gateMu sync.Mutex
		currentGate := release

		mockRead := mockey.Mock((*restoreSnapshotSource).ReadSnapshotData).To(
			func(_ *restoreSnapshotSource, loadCtx context.Context, _ int64, name string, _ bool) (*snapshotstorage.SnapshotData, error) {
				mu.Lock()
				startOrder = append(startOrder, name)
				mu.Unlock()
				started <- name
				gateMu.Lock()
				ch := currentGate
				gateMu.Unlock()
				select {
				case <-ch:
				case <-loadCtx.Done():
					return nil, loadCtx.Err()
				}
				if name == "healthy" {
					return &snapshotstorage.SnapshotData{SnapshotInfo: &datapb.SnapshotInfo{Id: 3}}, nil
				}
				return nil, merr.ErrServiceUnavailable
			}).Build()

		copyMeta, err := NewCopySegmentMeta(ctx, catalog, mt, nil, source, &EmbeddedAllocator{})
		require.NoError(t, err)
		t.Cleanup(func() {
			copyMeta.(*Meta).CloseSnapshotCaches()
			gateMu.Lock()
			select {
			case <-currentGate:
			default:
				close(currentGate)
			}
			gateMu.Unlock()
			require.Eventually(t, func() bool { return testPermits.Current() == 0 }, 2*time.Second, 5*time.Millisecond)
			mockRead.UnPatch()
			copySnapshotLoadPermits = origPermits
		})

		for idx, name := range []string{"fail-1", "fail-2", "healthy"} {
			jobID := int64(1001 + idx)
			j := NewTestCopyJob(jobID, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
			j.SnapshotName = name
			j.SnapshotCache = &CopySegmentSnapshotCache{}
			require.NoError(t, copyMeta.AddJob(ctx, j))
			newSchedulerPendingTask(t, ctx, copyMeta, mt, source, jobID, jobID*10, 1, jobID*100)
		}

		schedStub := &inspectorSchedulerStub{}
		inspector := NewCopySegmentInspector(ctx, mt, copyMeta, schedStub).(*Inspector)

		runGatedTick := func(expectedName string, expectedJobID int64) {
			gateMu.Lock()
			ch := make(chan struct{})
			currentGate = ch
			gateMu.Unlock()
			inspector.inspect()
			select {
			case got := <-started:
				require.Equal(t, expectedName, got)
			case <-time.After(2 * time.Second):
				t.Fatalf("timed out waiting for %s loader to start", expectedName)
			}
			close(ch)
			waitCopySnapshotLoadDone(t, copyMeta.GetJob(ctx, expectedJobID))
			require.Eventually(t, func() bool { return testPermits.Current() == 0 }, time.Second, 5*time.Millisecond)
		}

		// Tick 1: job 1001 acquires the single permit and fails transiently.
		runGatedTick("fail-1", 1001)
		require.Empty(t, schedStub.enqueued)

		// Tick 2: job 1002 is next in the queue.
		runGatedTick("fail-2", 1002)
		require.Empty(t, schedStub.enqueued)

		// Tick 3: the healthy job precedes any retry of the previous jobs.
		runGatedTick("healthy", 1003)

		// Tick 4: healthy job 1003 settles cache and enqueues its Pending task.
		// Keep fail-1/fail-2 gated briefly if retried, then let cleanup close and drain them.
		gateMu.Lock()
		currentGate = make(chan struct{})
		gateMu.Unlock()
		inspector.inspect()
		require.Equal(t, []int64{10030}, schedStub.enqueued)

		mu.Lock()
		require.GreaterOrEqual(t, len(startOrder), 3)
		require.Equal(t, []string{"fail-1", "fail-2", "healthy"}, startOrder[:3])
		mu.Unlock()
	})

	t.Run("recovered task loads only after worker loss returns it to Pending", func(t *testing.T) {
		ctx := context.Background()
		catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
		store := metacache.NewMetaStore(nil)
		mt := &meta.Meta{MetaStore: store, Ctx: ctx, Catalog: catalog, Segments: meta.NewSegmentsInfo(store)}
		source := &restoreSnapshotSource{}
		var loads atomic.Int32
		mockRead := mockey.Mock((*restoreSnapshotSource).ReadSnapshotData).To(
			func(_ *restoreSnapshotSource, _ context.Context, _ int64, _ string, _ bool) (*snapshotstorage.SnapshotData, error) {
				loads.Add(1)
				return &snapshotstorage.SnapshotData{
					SnapshotInfo: &datapb.SnapshotInfo{Id: 1, CollectionId: 1},
					Segments:     []*datapb.SegmentDescription{{SegmentId: 1, ChannelName: "ch1"}},
				}, nil
			}).Build()
		t.Cleanup(func() { mockRead.UnPatch() })

		persistedJob := NewTestCopyJob(1100, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
		persistedJob.SnapshotName = "snap"
		persistedJob.IdMappings = []*datapb.CopySegmentIDMapping{{SourceSegmentId: 1, TargetSegmentId: 2001, PartitionId: 10}}
		require.NoError(t, catalog.Update(ctx, metastore.SaveCopySegmentJob(persistedJob.CopySegmentJob)))
		require.NoError(t, catalog.Update(ctx, metastore.SaveCopySegmentTask(&datapb.CopySegmentTask{
			TaskId: 11001, JobId: 1100, CollectionId: 100, NodeId: 9, TaskVersion: 1,
			State:      datapb.CopySegmentTaskState_CopySegmentTaskInProgress,
			IdMappings: persistedJob.IdMappings,
		})))

		recovered, err := NewCopySegmentMeta(ctx, catalog, mt, nil, source, &EmbeddedAllocator{})
		require.NoError(t, err)
		t.Cleanup(func() { recovered.(*Meta).CloseSnapshotCaches() })

		// Worker failure resets InProgress -> Pending. Only the next
		// inspection can start the read.
		inspector := NewCopySegmentInspector(ctx, mt, recovered, &inspectorSchedulerStub{}).(*Inspector)
		inspector.ReloadFromMeta()
		waitCopySnapshotLoadDone(t, recovered.GetJob(ctx, 1100))
		require.Zero(t, loads.Load())
		tsk := recovered.GetTask(ctx, 11001).(*Task)
		tsk.resetLostAttempt("worker restarted", false)
		require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskPending, tsk.GetState())
		require.True(t, tsk.ShouldDeferDispatch())
		require.Zero(t, loads.Load())
		inspector.inspect()
		waitCopySnapshotLoadDone(t, recovered.GetJob(ctx, 1100))
		require.EqualValues(t, 1, loads.Load())
	})
}

func (s *CopySegmentTaskSuite) TestRecoveredCopyVerifiesTargetWithoutReadingSource() {
	t := s.T()
	paramtable.Init()
	ctx := t.Context()
	old := Params.DataCoordCfg.SegmentIndexManifestLoadConcurrency.SwapTempValue("1")
	defer Params.DataCoordCfg.SegmentIndexManifestLoadConcurrency.SwapTempValue(old)
	original, copies, mt, resp := s.newCopiedManifestResultFixture()
	result := resp.GetSegmentResults()[0]
	entry := copiedManifestReviewEntry()
	entry.IndexStorePathVersion = indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED
	target := mt.GetSegment(ctx, result.GetSegmentId())
	entry.Path = metautil.NewIndexPathBuilder(mt.ChunkManager.RootPath(), entry.IndexStorePathVersion,
		target.GetCollectionID(), target.GetPartitionID(), target.GetID(), entry.BuildID, entry.IndexVersion).
		WithManifestPath(result.GetManifestPath()).BuildPrefix()
	result.IndexInfos[entry.BuildID].IndexStorePathVersion = entry.IndexStorePathVersion
	job := NewTestCopyJob(original.GetJobId(), datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
	job.CreatesCollection, job.External = true, true
	job.SnapshotS3Location = "s3://ext-bucket/snapshots/1/metadata/snap.json"
	job.IdMappings = original.GetIdMappings()
	require.NoError(t, copies.AddJob(ctx, job))
	require.NoError(t, copies.UpdateTask(ctx, original.GetTaskId(), UpdateCopyTaskNodeID(9), UpdateCopyTaskIndexWriteToManifest(true)))
	recovered, err := NewCopySegmentMeta(ctx, mt.Catalog, mt, testCopyIndexMeta(mt), &restoreSnapshotSource{}, nil)
	require.NoError(t, err)
	current := recovered.GetTask(ctx, original.GetTaskId())
	require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskInProgress, current.GetState())

	defer mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(&snapshotstorage.ResolvedForeignStorage{
		ForeignStorageConfig: &indexpb.StorageConfig{StorageType: "remote", BucketName: "ext-bucket"},
	}, nil).Build().UnPatch()
	source := mockey.Mock((*restoreSnapshotSource).ReadExternalSnapshotDataWithChunkManager).Return(&snapshotstorage.SnapshotData{
		SnapshotInfo:           &datapb.SnapshotInfo{Id: 1, CollectionId: 1},
		IndexFilesFromManifest: true, BuildIDs: []int64{101},
		Indexes: []*indexpb.IndexInfo{{IndexID: 10, FieldID: 100}},
		Segments: []*datapb.SegmentDescription{{
			SegmentId: 1, PartitionId: 10, StorageVersion: storage.StorageV3,
			ManifestHasIndex: proto.Bool(true), ManifestPath: packed.MarshalManifestPath("files/insert_log/1/10/1", 3),
		}},
	}, nil).Build()
	defer source.UnPatch()
	meta.MockManifestIndexSubmissions(t)
	started := make(chan struct{})
	var targetReads atomic.Int32
	defer mockey.Mock(packed.GetManifestIndexInfosAsync).To(func(ctx context.Context, _ *packed.ManifestIOContext, manifest string, _ *indexpb.StorageConfig) ([]packed.ManifestIndexInfo, error) {
		if manifest == result.GetManifestPath() {
			targetReads.Add(1)
			return []packed.ManifestIndexInfo{entry}, nil
		}
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	}).Build().UnPatch()

	cluster := &singleSlotRecoveryClusterStub{}
	defer mockey.Mock((*singleSlotRecoveryClusterStub).QueryCopySegment).Return(resp, nil).Build().UnPatch()
	scheduler := task.NewGlobalTaskScheduler(ctx, cluster)
	inspector := NewCopySegmentInspector(ctx, mt, recovered, scheduler).(*Inspector)
	inspector.ReloadFromMeta()
	cache := recovered.GetJob(ctx, job.GetJobId()).(*Job).SnapshotCache
	defer func() {
		inspector.Close()
		scheduler.Stop()
	}()
	// If reload starts a speculative read, let it take the sole permit
	// before the scheduler polls the completed worker.
	cache.mu.Lock()
	load := cache.inFlight
	cache.mu.Unlock()
	if load != nil {
		select {
		case <-started:
		case <-time.After(3 * time.Second):
			t.Fatal("source did not reach manifest admission")
		}
	}
	scheduler.Start()
	require.Eventually(t, func() bool {
		return current.GetState() != datapb.CopySegmentTaskState_CopySegmentTaskInProgress
	}, 3*time.Second, 10*time.Millisecond, "the target read must not wait for the source manifest")
	require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskCompleted, current.GetState(), "worker result rejected: %s", current.GetReason())
	require.EqualValues(t, 1, targetReads.Load())
	require.Zero(t, source.Times())
	require.True(t, mt.GetSegment(ctx, 2001).GetManifestHasIndex())
}

func TestSyncCopySegmentTask_TargetCompletenessValidation(t *testing.T) {
	testCases := []struct {
		name            string
		createsColl     bool
		segmentChangeOn bool
	}{
		{name: "creates_collection_non_staging", createsColl: true, segmentChangeOn: false},
		{name: "creates_collection_staging_flag_on", createsColl: true, segmentChangeOn: true},
		{name: "legacy_non_staging", createsColl: false, segmentChangeOn: false},
		{name: "legacy_staging_enabled", createsColl: false, segmentChangeOn: true},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			paramtable.Init()
			origSegChange := Params.DataCoordCfg.SegmentChangeEnabled.SwapTempValue(fmt.Sprintf("%v", tc.segmentChangeOn))
			t.Cleanup(func() { Params.DataCoordCfg.SegmentChangeEnabled.SwapTempValue(origSegChange) })

			newFixture := func() (*Task, CopySegmentMeta, *meta.Meta) {
				ctx := context.Background()
				tsk := CreateTestCopyTask(100, 2001).(*Task)
				tsk.Task.Load().State = datapb.CopySegmentTaskState_CopySegmentTaskInProgress
				tsk.Task.Load().NodeId = 1
				tsk.Task.Load().IdMappings = []*datapb.CopySegmentIDMapping{
					{SourceSegmentId: 1001, TargetSegmentId: 2001, PartitionId: 10},
					{SourceSegmentId: 1002, TargetSegmentId: 2002, PartitionId: 10},
				}
				copyMeta, mt := NewCopySegmentTaskTestMeta(t, tsk)
				job := NewTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
				job.CreatesCollection = tc.createsColl
				job.IdMappings = tsk.GetIdMappings()
				require.NoError(t, copyMeta.AddJob(ctx, job))
				for _, segID := range []int64{2001, 2002} {
					require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
						ID: segID, CollectionID: 100, PartitionID: 10,
						State: commonpb.SegmentState_Importing, IsImporting: true,
					})))
				}
				return tsk, copyMeta, mt
			}

			t.Run("missing target rejected before mutating any segment", func(t *testing.T) {
				tsk, copyMeta, mt := newFixture()
				resp := &datapb.QueryCopySegmentResponse{
					State: datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
					SegmentResults: []*datapb.CopySegmentResult{
						{SegmentId: 2001, ImportedRows: 100},
					},
				}
				err := SyncCopySegmentTask(context.Background(), tsk, resp, copyMeta, mt, nil)
				require.Error(t, err)
				require.ErrorIs(t, err, merr.ErrDataIntegrity)
				require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskFailed, copyMeta.GetTask(context.Background(), tsk.GetTaskId()).GetState())
				require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, copyMeta.GetJob(context.Background(), 100).GetState())
				require.Zero(t, mt.GetSegment(context.Background(), 2001).GetNumOfRows())
			})

			t.Run("duplicate target rejected before mutating any segment", func(t *testing.T) {
				tsk, copyMeta, mt := newFixture()
				resp := &datapb.QueryCopySegmentResponse{
					State: datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
					SegmentResults: []*datapb.CopySegmentResult{
						{SegmentId: 2001, ImportedRows: 100},
						{SegmentId: 2001, ImportedRows: 100},
					},
				}
				err := SyncCopySegmentTask(context.Background(), tsk, resp, copyMeta, mt, nil)
				require.ErrorIs(t, err, merr.ErrDataIntegrity)
				require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskFailed, copyMeta.GetTask(context.Background(), tsk.GetTaskId()).GetState())
			})

			t.Run("unexpected extra target rejected before mutating unrelated segment", func(t *testing.T) {
				tsk, copyMeta, mt := newFixture()
				require.NoError(t, mt.AddSegment(context.Background(), meta.NewSegmentInfo(&datapb.SegmentInfo{
					ID: 9999, CollectionID: 100, PartitionID: 10,
					State: commonpb.SegmentState_Flushed, NumOfRows: 5,
				})))
				resp := &datapb.QueryCopySegmentResponse{
					State: datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
					SegmentResults: []*datapb.CopySegmentResult{
						{SegmentId: 2001, ImportedRows: 100},
						{SegmentId: 2002, ImportedRows: 200},
						{SegmentId: 9999, ImportedRows: 999},
					},
				}
				err := SyncCopySegmentTask(context.Background(), tsk, resp, copyMeta, mt, nil)
				require.ErrorIs(t, err, merr.ErrDataIntegrity)
				require.EqualValues(t, 5, mt.GetSegment(context.Background(), 9999).GetNumOfRows())
			})

			t.Run("complete 1:1 response succeeds and idempotent replay returns nil", func(t *testing.T) {
				ctx := t.Context()
				tsk, copyMeta, mt := newFixture()
				preCompletion := proto.CloneOf(tsk.Task.Load())
				resp := &datapb.QueryCopySegmentResponse{
					State: datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
					SegmentResults: []*datapb.CopySegmentResult{
						{SegmentId: 2001, ImportedRows: 100},
						{SegmentId: 2002, ImportedRows: 200},
					},
				}
				require.NoError(t, SyncCopySegmentTask(ctx, tsk, resp, copyMeta, mt, nil))
				require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskCompleted, tsk.GetState())
				// Replay on already-completed task is a no-op even with empty results.
				empty := &datapb.QueryCopySegmentResponse{State: datapb.CopySegmentTaskState_CopySegmentTaskCompleted}
				require.NoError(t, SyncCopySegmentTask(ctx, tsk, empty, copyMeta, mt, nil))
				if tc.segmentChangeOn && !tc.createsColl {
					// Simulate a crash after staging but before saving completion.
					require.NotNil(t, mt.ProducerChangeGroup(model.SegmentChangeSourceCopySegment, tsk.GetTaskId(), ""))
					catalog := copyMeta.(*Meta).Catalog
					preCompletion.CleanupRequired = true
					require.NoError(t, catalog.Update(ctx, metastore.SaveCopySegmentTask(preCompletion)))
					recovered, err := NewCopySegmentMeta(ctx, catalog, mt, nil, nil, nil)
					require.NoError(t, err)
					defer recovered.(*Meta).CloseSnapshotCaches()
					replay := recovered.GetTask(ctx, tsk.GetTaskId())
					require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskInProgress, replay.GetState())
					require.True(t, replay.GetCleanupRequired())
					require.NoError(t, SyncCopySegmentTask(ctx, replay, empty, recovered, mt, nil))
					require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskCompleted, replay.GetState())
					require.False(t, replay.GetCleanupRequired())
				}
			})
		})
	}
}

func TestResolveSnapshotIndexFiles_TimeoutStartsAfterManifestPermitAcquired(t *testing.T) {
	paramtable.Init()
	origConc := Params.DataCoordCfg.SegmentIndexManifestLoadConcurrency.SwapTempValue("4")
	t.Cleanup(func() { Params.DataCoordCfg.SegmentIndexManifestLoadConcurrency.SwapTempValue(origConc) })

	for _, tc := range []struct {
		name        string
		connections string
		withStats   bool
		cancel      bool
	}{
		{"index_only", "4", false, false},
		{"index_and_stats", "4", true, false},
		{"serial_datacoord", "1", false, false},
		{"cancel_queued", "1", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			orig := Params.MinioCfg.MaxConnections.SwapTempValue(tc.connections)
			t.Cleanup(func() { Params.MinioCfg.MaxConnections.SwapTempValue(orig) })
			mt := &meta.Meta{}
			cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
			snap := &snapshotstorage.SnapshotData{
				SnapshotInfo:           &datapb.SnapshotInfo{Id: 1, CollectionId: 1},
				IndexFilesFromManifest: true,
				Indexes:                []*indexpb.IndexInfo{{IndexID: 10, FieldID: 100}},
			}
			for i := int64(1); i <= 4; i++ {
				buildID := 100 + i
				base := path.Join(cfg.RootPath, fmt.Sprintf("insert_log/1/2/%d", i))
				version := indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED
				initial := packed.MarshalManifestPath(base, packed.ManifestEarliest)
				prefix := metautil.NewIndexPathBuilder(cfg.RootPath, version, 1, 2, i, buildID, 1).WithManifestPath(initial).BuildPrefix()
				relative, err := packed.ManifestIndexRelativePath(base, prefix)
				require.NoError(t, err)
				committed, err := packed.CommitManifestUpdates(initial, cfg, &packed.ManifestUpdates{Indexes: []packed.ManifestIndexInfo{{
					ColumnName: "vec", IndexName: "idx", IndexType: "HNSW", Path: relative,
					IndexID: 10, FieldID: 100, BuildID: buildID, IndexVersion: 1,
					IndexStorePathVersion: version, IndexFileKeys: []string{"index_0"},
				}}})
				require.NoError(t, err)
				snap.BuildIDs = append(snap.BuildIDs, buildID)
				snap.Segments = append(snap.Segments, &datapb.SegmentDescription{
					SegmentId: i, PartitionId: 2, ManifestPath: committed,
					StorageVersion: storage.StorageV3, ManifestHasIndex: proto.Bool(true),
				})
				if tc.withStats {
					snap.StorageManifests = append(snap.StorageManifests, &datapb.StorageV2SegmentManifest{
						SegmentId:   i,
						SegmentMeta: &datapb.SnapshotSegmentMeta{TextIndexBuildIds: map[int64]int64{100: buildID}},
					})
				}
			}

			// Hold every process slot past the object budget, even for cache hits.
			// The first serial reader also holds the only DataCoord permit.
			attempts, release := packed.BlockManifestFFIForTest(t)
			const budget = 200 * time.Millisecond
			parent, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() {
				done <- snapshotstorage.ResolveSnapshotIndexFilesWithStats(
					snapshotstorage.WithSnapshotReadTimeout(parent, budget), snap, cfg,
					mt.ReadManifestIndexesWithIO, mt.ReadManifestSnapshotMetaWithIO)
			}()
			require.Eventually(t, func() bool { return attempts() == meta.SegmentIndexManifestReadConcurrency() }, 3*time.Second, time.Millisecond)
			if tc.cancel {
				cancel()
				select {
				case err := <-done:
					require.ErrorIs(t, err, context.Canceled)
				case <-time.After(2 * time.Second):
					release()
					<-done
					t.Fatal("parent cancellation did not wake queued reads")
				}
				return
			}
			<-time.After(2 * budget)
			release()
			select {
			case err := <-done:
				require.NoError(t, err)
			case <-time.After(3 * time.Second):
				t.Fatal("manifest reads did not drain")
			}
			require.Equal(t, 4, attempts())
			for i, segment := range snap.Segments {
				require.Len(t, segment.IndexFiles, 1)
				require.Equal(t, snap.BuildIDs[i], segment.IndexFiles[0].BuildID)
			}
			if tc.withStats {
				require.Len(t, snap.ResolvedManifestStats, 4)
			} else {
				require.Empty(t, snap.ResolvedManifestStats)
			}
		})
	}
}

func TestShouldDeferDispatch_ObservesSnapshotAndCooldown(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
	source := &restoreSnapshotSource{}
	copies, err := NewCopySegmentMeta(ctx, catalog, nil, nil, source, nil)
	require.NoError(t, err)
	t.Cleanup(copies.(*Meta).CloseSnapshotCaches)
	for _, cold := range []bool{true, false} {
		jobID := int64(18)
		if cold {
			jobID = 17
		}
		job := NewTestCopyJob(jobID, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
		job.SnapshotCache = &CopySegmentSnapshotCache{}
		if !cold {
			job.SnapshotCache = NewCopySegmentSnapshotCache(&snapshotstorage.SnapshotData{})
		}
		require.NoError(t, copies.AddJob(ctx, job))
		tsk := newSchedulerPendingTask(t, ctx, copies, nil, source, jobID, jobID*10, 1, 2)
		if cold {
			t.Run("empty_cache", func(t *testing.T) {
				require.True(t, tsk.ShouldDeferDispatch())
				job.SnapshotCache.mu.Lock()
				future := job.SnapshotCache.inFlight
				job.SnapshotCache.mu.Unlock()
				waitCopySnapshotLoadDone(t, job)
				require.Nil(t, future, "a scheduler poll must not start a load")
			})
		} else {
			t.Run("warm_but_cooling", func(t *testing.T) {
				tsk.retryNotBefore = time.Now().Add(ambiguousDropCooldownDuration())
				require.True(t, tsk.ShouldDeferDispatch())
				tsk.retryNotBefore = time.Now().Add(-time.Second)
				require.False(t, tsk.ShouldDeferDispatch())
			})
		}
	}
}

func TestInspector_QueuedSnapshotLoadsSurviveSchedulerPolls(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	old := Params.DataCoordCfg.CopySegmentCheckInterval.SwapTempValue("60")
	defer Params.DataCoordCfg.CopySegmentCheckInterval.SwapTempValue(old)
	oldSchedule := Params.DataCoordCfg.TaskScheduleInterval.SwapTempValue("20")
	defer Params.DataCoordCfg.TaskScheduleInterval.SwapTempValue(oldSchedule)
	oldBackoff := Params.DataCoordCfg.TaskRetryBackoffInterval.SwapTempValue("0")
	defer Params.DataCoordCfg.TaskRetryBackoffInterval.SwapTempValue(oldBackoff)
	catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
	store := metacache.NewMetaStore(nil)
	mt := &meta.Meta{MetaStore: store, Ctx: ctx, Catalog: catalog, Segments: meta.NewSegmentsInfo(store)}
	require.NoError(t, mt.AddSegment(ctx, NewTestCopySegment(3002)))
	source := &restoreSnapshotSource{}
	copies, err := NewCopySegmentMeta(ctx, catalog, mt, nil, source, &EmbeddedAllocator{})
	require.NoError(t, err)
	defer mockey.Mock((*EmbeddedAllocator).AllocID).Return(int64(11), nil).Build().UnPatch()
	cluster := &singleSlotRecoveryClusterStub{
		slots:       map[int64]*session.WorkerSlots{1: {NodeID: 1, AvailableSlots: 512}},
		dispatchedB: make(chan struct{}), taskBID: 1001, lost: merr.ErrImportSysFailed,
	}
	scheduler := task.NewGlobalTaskScheduler(ctx, cluster)
	inspector := NewCopySegmentInspector(ctx, mt, copies, scheduler).(*Inspector)
	checker := &Checker{Ctx: ctx, Meta: mt, CopyMeta: copies, SnapshotSource: source, alloc: &restoreAllocatorTarget{}}

	const n = defaultCopySnapshotLoadConcurrency
	blocked := make(chan struct{})
	var attempts atomic.Int32
	var reads atomic.Int32
	patch := mockey.Mock((*restoreSnapshotSource).ReadSnapshotData).To(
		func(_ *restoreSnapshotSource, loadCtx context.Context, _ int64, name string, _ bool) (*snapshotstorage.SnapshotData, error) {
			if name == "retry" {
				attempts.Add(1)
				select {
				case <-blocked:
					return nil, context.DeadlineExceeded
				case <-loadCtx.Done():
					return nil, loadCtx.Err()
				}
			}
			reads.Add(1)
			return &snapshotstorage.SnapshotData{
				SnapshotInfo: &datapb.SnapshotInfo{Id: 2, CollectionId: 1},
				Segments:     []*datapb.SegmentDescription{{SegmentId: 2, PartitionId: 10, ChannelName: "ch1"}},
			}, nil
		}).Build()
	defer patch.UnPatch()
	defer func() {
		inspector.Close()
		require.Eventually(t, func() bool { return copySnapshotLoadPermits.Current() == 0 }, 3*time.Second, time.Millisecond)
	}()
	addJob := func(id int64, name string) *Job {
		j := NewTestCopyJob(id, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
		j.SnapshotName = name
		j.SnapshotCache = &CopySegmentSnapshotCache{}
		if name == "healthy" {
			j.IdMappings = []*datapb.CopySegmentIDMapping{{SourceSegmentId: 2, TargetSegmentId: 3002, PartitionId: 10}}
		}
		if name == "deletes" {
			j.IdMappings = []*datapb.CopySegmentIDMapping{{SourceSegmentId: 1, TargetSegmentId: 2}}
		}
		require.NoError(t, copies.AddJob(ctx, j))
		return j
	}

	// Only the Pending scan after worker loss may consume the permits.
	tasks := make([]*Task, n)
	for i := range tasks {
		id := int64(i + 1)
		j := addJob(id, "retry")
		tasks[i] = newSchedulerPendingTask(t, ctx, copies, mt, source, j.GetJobId(), id*10, 1, 2)
		require.NoError(t, copies.UpdateTask(ctx, id*10, UpdateCopyTaskNodeID(1), UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskInProgress)))
	}
	inspector.ReloadFromMeta()
	scheduler.Start()
	defer scheduler.Stop()
	require.Eventually(t, func() bool {
		for _, tsk := range tasks {
			if tsk.GetState() != datapb.CopySegmentTaskState_CopySegmentTaskPending {
				return false
			}
		}
		return true
	}, 5*time.Second, time.Millisecond)
	require.Zero(t, attempts.Load())
	inspector.inspect()
	require.Eventually(t, func() bool { return attempts.Load() == n }, 3*time.Second, time.Millisecond)

	healthy := addJob(n+1, "healthy")
	ready := newSchedulerPendingTask(t, ctx, copies, mt, source, n+1, cluster.taskBID, 2, 3002)
	inspector.inspect()
	// The checker may need a cold snapshot before any tasks exist or after
	// all copies finished. Both requests must survive a full permit pool.
	registration := addJob(n+2, "registration")
	deletes := addJob(n+3, "deletes")
	l0 := NewTestCopySegment(2)
	l0.Level = datapb.SegmentLevel_L0
	require.NoError(t, mt.AddSegment(ctx, l0))
	for range 2 {
		require.ErrorIs(t, checker.registerRestoreSegments(registration.Clone()), errCopySnapshotLoading)
		_, err = checker.materializeRestoreDeletes(deletes)
		require.ErrorIs(t, err, errCopySnapshotLoading)
	}
	closed := addJob(n+4, "closed")
	require.ErrorIs(t, checker.registerRestoreSegments(closed), errCopySnapshotLoading)
	require.NoError(t, copies.UpdateJobStateAndReleaseRef(ctx, closed.GetJobId(), UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobFailed)))
	require.Equal(t, 3, inspector.preloads.waiting.Len())
	require.Zero(t, reads.Load())

	// There is no periodic scan within the test deadline. The release
	// notification alone must resume the three distinct queued demands.
	done := make(chan struct{})
	go func() { defer close(done); inspector.Start() }()
	defer func() { inspector.Close(); <-done }()
	require.Eventually(t, func() bool { return len(inspector.preloads.wake) == 0 }, 3*time.Second, time.Millisecond)
	close(blocked)
	for _, tsk := range tasks {
		waitCopySnapshotLoadDone(t, copies.GetJob(ctx, tsk.GetJobId()))
		for range 20 {
			require.True(t, tsk.ShouldDeferDispatch())
		}
	}
	require.Eventually(t, func() bool {
		return healthy.SnapshotCache.readyForDispatch() && registration.SnapshotCache.readyForDispatch() && deletes.SnapshotCache.readyForDispatch()
	}, 3*time.Second, time.Millisecond)
	require.False(t, ready.ShouldDeferDispatch())
	// Advance one normal inspection to hand the ready job to the scheduler.
	inspector.inspect()
	select {
	case <-cluster.dispatchedB:
	case <-time.After(3 * time.Second):
		t.Fatal("the queued cold job never reached the worker")
	}
	require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskInProgress, ready.GetState())
	require.NoError(t, checker.registerRestoreSegments(registration))
	defer mockey.Mock((*restoreAllocatorTarget).AllocN).Return(int64(11), int64(12), nil).Build().UnPatch()
	_, err = checker.materializeRestoreDeletes(deletes)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable) // Snapshot loaded, no compaction scheduler in this fixture.
	require.NotEmpty(t, copies.GetJob(ctx, deletes.GetJobId()).(*Job).GetRestoreCompactionPlans())
	require.EqualValues(t, n, attempts.Load())
	require.EqualValues(t, 3, reads.Load())
}

type singleSlotRecoveryClusterStub struct {
	session.Cluster
	mu          sync.Mutex
	slots       map[int64]*session.WorkerSlots
	dispatched  []int64
	dispatchedB chan struct{}
	onceB       sync.Once
	taskBID     int64
	lost        error
}

func (c *singleSlotRecoveryClusterStub) QuerySlot() map[int64]*session.WorkerSlots {
	return c.slots
}

func (c *singleSlotRecoveryClusterStub) QueryCopySegment(_ int64, req *datapb.QueryCopySegmentRequest) (*datapb.QueryCopySegmentResponse, error) {
	if req.GetTaskID() != c.taskBID {
		return nil, c.lost
	}
	return &datapb.QueryCopySegmentResponse{
		TaskID:      req.GetTaskID(),
		TaskVersion: req.GetTaskVersion(),
		State:       datapb.CopySegmentTaskState_CopySegmentTaskInProgress,
	}, nil
}

func (c *singleSlotRecoveryClusterStub) DropCopySegmentAttempt(_ int64, _ *datapb.DropCopySegmentRequest) error {
	return nil
}

func (c *singleSlotRecoveryClusterStub) CreateCopySegment(_ int64, req *datapb.CopySegmentRequest, _ int64, _ bool, _ taskcommon.Resource) error {
	c.mu.Lock()
	c.dispatched = append(c.dispatched, req.GetTaskID())
	c.mu.Unlock()
	if req.GetTaskID() == c.taskBID {
		c.onceB.Do(func() { close(c.dispatchedB) })
	}
	return nil
}

func TestGlobalScheduler_RecoveredColdTaskWithZeroBackoffDoesNotStarveReadyTask(t *testing.T) {
	t.Run("cold transient failure", func(t *testing.T) {
		runRecoveredTaskWithZeroBackoff(t, false)
	})
	t.Run("warm cache during ambiguous drop cooldown", func(t *testing.T) {
		runRecoveredTaskWithZeroBackoff(t, true)
	})
}

func runRecoveredTaskWithZeroBackoff(t *testing.T, cooldown bool) {
	paramtable.Init()
	origScheduleInterval := Params.DataCoordCfg.TaskScheduleInterval.SwapTempValue("20")
	t.Cleanup(func() { Params.DataCoordCfg.TaskScheduleInterval.SwapTempValue(origScheduleInterval) })
	origBackoff := Params.DataCoordCfg.TaskRetryBackoffInterval.SwapTempValue("0")
	t.Cleanup(func() { Params.DataCoordCfg.TaskRetryBackoffInterval.SwapTempValue(origBackoff) })
	origTimeout := Params.DataCoordCfg.SnapshotRefIndexLoadTimeout.SwapTempValue("100ms")
	t.Cleanup(func() { Params.DataCoordCfg.SnapshotRefIndexLoadTimeout.SwapTempValue(origTimeout) })

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
	store := metacache.NewMetaStore(nil)
	mt := &meta.Meta{MetaStore: store, Ctx: ctx, Catalog: catalog, Segments: meta.NewSegmentsInfo(store)}
	require.NoError(t, mt.AddSegment(ctx, NewTestCopySegment(3001)))
	require.NoError(t, mt.AddSegment(ctx, NewTestCopySegment(3002)))

	var slowMetaReads atomic.Int32
	slowCM := &multiFileChunkManager{
		readFn: func(readCtx context.Context, _ string) ([]byte, error) {
			slowMetaReads.Add(1)
			// Always takes 250ms > 100ms per-object timeout so task A keeps timing out.
			select {
			case <-time.After(250 * time.Millisecond):
				return nil, merr.ErrServiceUnavailable
			case <-readCtx.Done():
				return nil, readCtx.Err()
			}
		},
	}
	reader := snapshotstorage.NewSnapshotReader(slowCM)
	source := &restoreSnapshotSource{}
	mockExt := mockey.Mock((*restoreSnapshotSource).ReadExternalSnapshotDataWithChunkManager).To(
		func(_ *restoreSnapshotSource, loadCtx context.Context, _ storage.ChunkManager, loc string, includeSegments bool) (*snapshotstorage.SnapshotData, error) {
			return reader.ReadSnapshot(loadCtx, loc, includeSegments)
		}).Build()
	t.Cleanup(func() { mockExt.UnPatch() })
	mockResolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).To(
		func(context.Context, *objectstorage.Config, snapshotstorage.Direction, string, string) (*snapshotstorage.ResolvedForeignStorage, error) {
			return &snapshotstorage.ResolvedForeignStorage{
				ForeignCM:            slowCM,
				ForeignStorageConfig: &indexpb.StorageConfig{StorageType: "remote", BucketName: "ext-bucket"},
			}, nil
		}).Build()
	t.Cleanup(func() { mockResolve.UnPatch() })
	mockStorageCfg := mockey.Mock(meta.CreateStorageConfig).Return(&indexpb.StorageConfig{RootPath: "files"}).Build()
	t.Cleanup(func() { mockStorageCfg.UnPatch() })
	var nextID atomic.Int64
	mockAlloc := mockey.Mock((*EmbeddedAllocator).AllocID).To(func(context.Context) (int64, error) {
		return nextID.Add(1), nil
	}).Build()
	t.Cleanup(func() { mockAlloc.UnPatch() })

	// Persist recovered InProgress external CreatesCollection job A (smaller task ID 1001).
	jobA := NewTestCopyJob(5001, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
	jobA.CreatesCollection = true
	jobA.External = !cooldown
	jobA.SnapshotS3Location = "s3://ext-bucket/snapshots/1/metadata/slow.json"
	jobA.IdMappings = []*datapb.CopySegmentIDMapping{{SourceSegmentId: 1, TargetSegmentId: 3001, PartitionId: 10}}
	require.NoError(t, catalog.Update(ctx, metastore.SaveCopySegmentJob(jobA.CopySegmentJob)))
	require.NoError(t, catalog.Update(ctx, metastore.SaveCopySegmentTask(&datapb.CopySegmentTask{
		TaskId: 1001, JobId: 5001, CollectionId: 100, NodeId: 1, TaskVersion: 1,
		State:      datapb.CopySegmentTaskState_CopySegmentTaskInProgress,
		IdMappings: jobA.IdMappings,
	})))

	// Simulate DataCoord restart: empty SnapshotCache for job A.
	copyMeta, err := NewCopySegmentMeta(ctx, catalog, mt, nil, source, &EmbeddedAllocator{})
	require.NoError(t, err)
	t.Cleanup(func() { copyMeta.(*Meta).CloseSnapshotCaches() })

	// Add warm, ready job B with larger task ID 2002.
	jobB := NewTestCopyJob(5002, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
	jobB.IdMappings = []*datapb.CopySegmentIDMapping{{SourceSegmentId: 2, TargetSegmentId: 3002, PartitionId: 10}}
	jobB.SnapshotCache = NewCopySegmentSnapshotCache(&snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{Id: 2, CollectionId: 1},
		Segments:     []*datapb.SegmentDescription{{SegmentId: 2, PartitionId: 10, ChannelName: "ch1"}},
	})
	require.NoError(t, copyMeta.AddJob(ctx, jobB))
	taskB := newSchedulerPendingTask(t, ctx, copyMeta, mt, source, 5002, 2002, 2, 3002)
	taskA := copyMeta.GetTask(ctx, 1001).(*Task)
	lost := merr.ErrImportSysFailed
	if cooldown {
		lost = merr.ErrNodeNotFound
		defer mockey.Mock((*restoreSnapshotSource).ReadSnapshotData).Return(&snapshotstorage.SnapshotData{
			SnapshotInfo: &datapb.SnapshotInfo{Id: 1, CollectionId: 1},
			Segments:     []*datapb.SegmentDescription{{SegmentId: 1, PartitionId: 10, ChannelName: "ch1"}},
		}, nil).Build().UnPatch()
	}

	// Single worker with exact capacity for ONLY ONE CopySegment task.
	taskSlot := taskB.GetTaskSlot()
	taskRes := taskB.GetTaskResource()
	cluster := &singleSlotRecoveryClusterStub{
		slots: map[int64]*session.WorkerSlots{
			1: {
				NodeID:          1,
				AvailableSlots:  taskSlot,
				TotalCPU:        max(int64(1), taskRes.CPU),
				AvailableCPU:    max(int64(1), taskRes.CPU),
				TotalMemory:     max(int64(1), taskRes.Memory),
				AvailableMemory: max(int64(1), taskRes.Memory),
			},
		},
		dispatchedB: make(chan struct{}),
		taskBID:     taskB.GetTaskId(),
		lost:        lost,
	}

	scheduler := task.NewGlobalTaskScheduler(ctx, cluster)
	scheduler.Start()
	t.Cleanup(scheduler.Stop)

	// A lost attempt is requeued by finishCheck before the next inspection.
	inspector := NewCopySegmentInspector(ctx, mt, copyMeta, scheduler).(*Inspector)
	inspector.ReloadFromMeta()
	recovered := copyMeta.GetJob(ctx, jobA.GetJobId()).(*Job)
	require.Eventually(t, func() bool {
		return taskA.GetState() == datapb.CopySegmentTaskState_CopySegmentTaskPending
	}, 3*time.Second, 10*time.Millisecond)
	require.True(t, inspector.prewarmSnapshotForPending(recovered))
	inspector.preloads.drain(ctx)
	waitCopySnapshotLoadDone(t, recovered)
	require.Equal(t, cooldown, recovered.SnapshotCache.readyForDispatch())
	require.True(t, taskA.ShouldDeferDispatch())

	// Now enqueue ready task B (larger ID): even with backoff=0 and single-task
	// worker capacity, task A must defer before reserving worker capacity so B dispatches.
	scheduler.Enqueue(taskB)
	select {
	case <-cluster.dispatchedB:
	case <-time.After(3 * time.Second):
		t.Fatal("ready task B was starved by smaller-ID task A with zero backoff")
	}

	cluster.mu.Lock()
	dispatched := append([]int64(nil), cluster.dispatched...)
	cluster.mu.Unlock()
	require.Equal(t, []int64{taskB.GetTaskId()}, dispatched)
	if !cooldown {
		require.EqualValues(t, 1, slowMetaReads.Load(), "scheduler polls must not retry transient reads")
	}
	require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskPending, taskA.GetState())
	require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskInProgress, taskB.GetState())
}
