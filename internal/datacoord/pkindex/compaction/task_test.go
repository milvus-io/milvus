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
	"testing"
	"testing/synctest"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/datacoord/pkindex/gc"
	"github.com/milvus-io/milvus/internal/datacoord/pkindex/manifest"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type fakeAlloc struct {
	next int64
	err  error
}

func (a *fakeAlloc) AllocN(_ context.Context, n int64) (int64, int64, error) {
	if a.err != nil {
		return 0, 0, a.err
	}
	b := a.next
	a.next += n
	return b, b + n, nil
}

type fakeCommitter struct {
	current  *pkindexpb.Manifest
	byTarget map[manifest.Target]*pkindexpb.Manifest
	commits  []manifest.Compaction
	// currentErr is returned by Current when set.
	currentErr error
	err        error
}

func (c *fakeCommitter) Current(_ context.Context, t manifest.Target, _ int64) (*pkindexpb.Manifest, error) {
	if c.currentErr != nil {
		return nil, c.currentErr
	}
	if c.byTarget != nil {
		return c.byTarget[t], nil
	}
	return c.current, nil
}

func (c *fakeCommitter) CommitCompaction(_ context.Context, _, _ int64, _ string, comp manifest.Compaction) (*pkindexpb.Manifest, error) {
	c.commits = append(c.commits, comp)
	return nil, c.err
}

func newTestTask(t *testing.T, committer Committer, onTerminal func(*Task)) *Task {
	t.Helper()
	paramtable.Init()
	p := plan{
		target: manifest.Target{CollectionID: 1, IndexID: 2, VChannel: "v"}, sstBasePath: "base", rule: ruleL0,
		inputs: []*pkindexpb.SSTRef{ref(9, 0, 100), ref(8, 0, 100)}, inputBytes: 200,
	}
	return newTask(context.Background(), p, 100, 7, testConfig(), (&fakeAlloc{next: 1000}).AllocN, committer, nil, onTerminal)
}

func TestTaskDispatchAndFinish(t *testing.T) {
	var done *Task
	committer := &fakeCommitter{}
	task := newTestTask(t, committer, func(tk *Task) { done = tk })
	cluster := session.NewMockCluster(t)

	var sent *pkindexpb.CompactionRequest
	cluster.EXPECT().CreatePKIndexCompaction(int64(5), mock.Anything, int64(4), taskcommon.Resource{CPU: 3, Memory: 99 << 20}).RunAndReturn(
		func(_ int64, req *pkindexpb.CompactionRequest, _ int64, _ taskcommon.Resource) error {
			sent = req
			return nil
		}).Once()
	task.CreateTaskOnWorker(5, cluster, taskcommon.Resource{CPU: 3, Memory: 99 << 20})
	require.Equal(t, taskcommon.InProgress, task.GetTaskState())
	require.EqualValues(t, 100, sent.GetTaskId())
	require.EqualValues(t, 1, sent.GetCollectionId())
	require.Equal(t, "v", sent.GetVchannel())
	require.Equal(t, "base", sent.GetSstBasePath())
	require.EqualValues(t, 7, sent.GetSortedRunId())
	require.EqualValues(t, 1000, sent.GetOutputIdBegin())
	require.EqualValues(t, 1000+outputIDCount(200, 128<<20), sent.GetOutputIdEnd())
	require.EqualValues(t, 128<<20, sent.GetTargetFileSize())
	require.True(t, proto.Equal(compaction.CreateStorageConfig(), sent.GetStorageConfig()))
	begin, end := task.outputRange()
	require.Equal(t, []int64{1000, sent.GetOutputIdEnd()}, []int64{begin, end})

	outputs := []*pkindexpb.SSTRef{ref(1000, 7, 150)}
	cluster.EXPECT().QueryPKIndexCompaction(int64(5), int64(100)).Return(
		&pkindexpb.CompactionResult{Outputs: outputs, EntriesProcessed: 10}, taskcommon.Finished, "", nil).Once()
	task.QueryTaskOnWorker(cluster)
	require.Equal(t, taskcommon.Finished, task.GetTaskState())
	require.Len(t, committer.commits, 1)
	require.Equal(t, []int64{9, 8}, committer.commits[0].Inputs)
	require.Equal(t, outputs, committer.commits[0].Outputs)
	require.Same(t, task, done)
}

func TestTaskCreateFailureStaysInit(t *testing.T) {
	task := newTestTask(t, &fakeCommitter{}, func(*Task) { t.Fatal("must not end") })
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().CreatePKIndexCompaction(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(errors.New("rpc")).Once()
	task.CreateTaskOnWorker(5, cluster, taskcommon.Resource{CPU: 3, Memory: 99 << 20})
	require.Equal(t, taskcommon.Init, task.GetTaskState())
	begin, end := task.outputRange()
	require.Zero(t, begin)
	require.Zero(t, end)
}

func TestTaskCommitUnavailableBacksOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		committer := &fakeCommitter{err: errors.Mark(errors.New("etcd"), pkindex.ErrUnavailable)}
		task := newTestTask(t, committer, func(*Task) { t.Fatal("must not end") })
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().CreatePKIndexCompaction(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()
		task.CreateTaskOnWorker(5, cluster, taskcommon.Resource{CPU: 3, Memory: 99 << 20})
		cluster.EXPECT().QueryPKIndexCompaction(mock.Anything, mock.Anything).Return(
			&pkindexpb.CompactionResult{Outputs: []*pkindexpb.SSTRef{ref(1000, 7, 1)}}, taskcommon.Finished, "", nil)
		task.QueryTaskOnWorker(cluster)
		require.Equal(t, taskcommon.InProgress, task.GetTaskState())
		require.Len(t, committer.commits, 1)

		time.Sleep(commitBackoffInitial / 2) // inside the backoff
		task.QueryTaskOnWorker(cluster)
		require.Equal(t, taskcommon.InProgress, task.GetTaskState())
		require.Len(t, committer.commits, 1)

		time.Sleep(commitBackoffInitial) // past it
		task.QueryTaskOnWorker(cluster)
		require.Equal(t, taskcommon.InProgress, task.GetTaskState())
		require.Len(t, committer.commits, 2)
		require.Equal(t, 2*commitBackoffInitial, task.commitBackoff) // doubled

		for i := 0; i < 10; i++ {
			time.Sleep(commitBackoffMax)
			task.QueryTaskOnWorker(cluster)
		}
		require.Equal(t, commitBackoffMax, task.commitBackoff) // capped
	})
}

func TestTaskCommitDeadlineBacksOff(t *testing.T) {
	committer := &fakeCommitter{err: context.DeadlineExceeded}
	task := newTestTask(t, committer, func(*Task) { t.Fatal("must not end") })
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().CreatePKIndexCompaction(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()
	task.CreateTaskOnWorker(5, cluster, taskcommon.Resource{CPU: 3, Memory: 99 << 20})
	cluster.EXPECT().QueryPKIndexCompaction(mock.Anything, mock.Anything).Return(
		&pkindexpb.CompactionResult{Outputs: []*pkindexpb.SSTRef{ref(1000, 7, 1)}}, taskcommon.Finished, "", nil).Once()
	task.QueryTaskOnWorker(cluster)
	require.Equal(t, taskcommon.InProgress, task.GetTaskState())
	require.Equal(t, commitBackoffInitial, task.commitBackoff)
}

func TestTaskMissingManifestBodyFails(t *testing.T) {
	ctx := context.Background()
	meta, store := manifest.NewFakeMetaStore(), manifest.NewFakeObjectStore()
	mgr := manifest.New(meta, store, "files")
	meta.AssignPChannel("p", 1)
	_, err := mgr.CommitFlush(ctx, &pkindexpb.CommitFlushRequest{
		CollectionId: 1, IndexId: 2, Vchannel: "p_1v0", PchannelTerm: 1, CheckpointTimeTick: 1,
		AddSsts: []*pkindexpb.SSTRef{ref(9, 0, 100), ref(8, 0, 100)},
	})
	require.NoError(t, err)
	var bodies []string
	require.NoError(t, store.Walk(ctx, pkindex.ManifestDir("files", 1, 2, "p_1v0")+"/", func(key string, _ time.Time) bool {
		bodies = append(bodies, key)
		return true
	}))
	require.Len(t, bodies, 1)
	require.NoError(t, store.MultiRemove(ctx, bodies))
	// A cold manager forces the commit to reload the now-missing body, as
	// happens after cache invalidation. Its error carries both category marks.
	mgr = manifest.New(meta, store, "files")
	target := manifest.Target{CollectionID: 1, IndexID: 2, VChannel: "p_1v0"}
	_, err = mgr.Current(ctx, target, 0)
	require.True(t, errors.Is(err, pkindex.ErrCorrupted))
	require.True(t, errors.Is(err, pkindex.ErrUnavailable))
	tbl := newTaskTable()
	ended := false
	task := newTestTask(t, mgr, func(tk *Task) {
		ended = true
		tbl.remove(tk.taskID)
	})
	task.target = target
	require.True(t, tbl.add(task))
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().CreatePKIndexCompaction(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()
	task.CreateTaskOnWorker(5, cluster, taskcommon.Resource{})
	finishWith(t, task, cluster, []*pkindexpb.SSTRef{ref(1000, 7, 1)})
	require.Equal(t, taskcommon.Failed, task.GetTaskState())
	require.True(t, ended)
	require.Zero(t, tbl.len())
	require.Zero(t, task.commitBackoff)
}

type blockingManifestStore struct {
	*manifest.FakeObjectStore
	beforeWrite func()
}

func (s *blockingManifestStore) Write(ctx context.Context, key string, body []byte) error {
	if s.beforeWrite != nil {
		s.beforeWrite()
	}
	return s.FakeObjectStore.Write(ctx, key, body)
}

func TestTaskBusyManifestBacksOffThenCommits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		meta := manifest.NewFakeMetaStore()
		store := &blockingManifestStore{FakeObjectStore: manifest.NewFakeObjectStore()}
		mgr := manifest.New(meta, store, "files")
		meta.AssignPChannel("p", 1)
		_, err := mgr.CommitFlush(ctx, &pkindexpb.CommitFlushRequest{
			CollectionId: 1, IndexId: 2, Vchannel: "p_1v0", PchannelTerm: 1, CheckpointTimeTick: 1,
			AddSsts: []*pkindexpb.SSTRef{ref(9, 0, 100), ref(8, 0, 100)},
		})
		require.NoError(t, err)
		ended := false
		task := newTestTask(t, mgr, func(*Task) { ended = true })
		task.target = manifest.Target{CollectionID: 1, IndexID: 2, VChannel: "p_1v0"}
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().CreatePKIndexCompaction(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()
		task.CreateTaskOnWorker(5, cluster, taskcommon.Resource{})
		outputs := []*pkindexpb.SSTRef{ref(1000, 7, 1)}
		cluster.EXPECT().QueryPKIndexCompaction(mock.Anything, mock.Anything).Return(
			&pkindexpb.CompactionResult{Outputs: outputs}, taskcommon.Finished, "", nil).Twice()

		started, release := make(chan struct{}), make(chan struct{})
		store.beforeWrite = func() { close(started); <-release }
		flushDone := make(chan error, 1)
		go func() {
			_, err := mgr.CommitFlush(ctx, &pkindexpb.CommitFlushRequest{
				CollectionId: 1, IndexId: 2, Vchannel: "p_1v0", PchannelTerm: 1, CheckpointTimeTick: 2,
				AddSsts: []*pkindexpb.SSTRef{ref(10, 0, 100)},
			})
			flushDone <- err
		}()
		// Release the blocked flush on every test exit, including an assertion
		// failure. The channel also synchronizes clearing its hook below.
		func() {
			defer func() {
				close(release)
				require.NoError(t, <-flushDone)
			}()
			<-started
			queried := make(chan struct{})
			go func() { task.QueryTaskOnWorker(cluster); close(queried) }()
			select {
			case <-queried:
			case <-time.After(time.Second):
				t.Fatal("finished worker polling blocked behind the flush")
			}
			require.Equal(t, taskcommon.InProgress, task.GetTaskState())
			require.Equal(t, commitBackoffInitial, task.commitBackoff)
			require.False(t, ended)
		}()
		store.beforeWrite = nil
		time.Sleep(commitBackoffInitial)
		task.QueryTaskOnWorker(cluster)
		require.Equal(t, taskcommon.Finished, task.GetTaskState())
		require.True(t, ended)
		current, err := mgr.Current(ctx, task.target, 0)
		require.NoError(t, err)
		require.Len(t, current.GetSsts(), 2)
		require.EqualValues(t, 10, current.GetSsts()[0].GetId(), "concurrent flush is preserved")
		require.True(t, proto.Equal(outputs[0], current.GetSsts()[1]))
	})
}

func finishWith(t *testing.T, task *Task, cluster *session.MockCluster, outputs []*pkindexpb.SSTRef) {
	t.Helper()
	cluster.EXPECT().QueryPKIndexCompaction(mock.Anything, mock.Anything).Return(
		&pkindexpb.CompactionResult{Outputs: outputs, EntriesProcessed: 11}, taskcommon.Finished, "", nil).Once()
	task.QueryTaskOnWorker(cluster)
}

func TestTaskStaleResultResets(t *testing.T) {
	for name, out := range map[string]*pkindexpb.SSTRef{
		"id below range":  ref(999, 7, 1),
		"id above range":  ref(1000+outputIDCount(200, 128<<20), 7, 1),
		"wrong run id":    ref(1000, 6, 1),
		"second is stale": nil,
	} {
		t.Run(name, func(t *testing.T) {
			committer := &fakeCommitter{}
			task := newTestTask(t, committer, func(*Task) { t.Fatal("must not end") })
			cluster := session.NewMockCluster(t)
			cluster.EXPECT().CreatePKIndexCompaction(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()
			cluster.EXPECT().DropPKIndexCompaction(mock.Anything, mock.Anything).Return(nil).Once()
			task.CreateTaskOnWorker(5, cluster, taskcommon.Resource{CPU: 3, Memory: 99 << 20})
			outputs := []*pkindexpb.SSTRef{out}
			if out == nil {
				outputs = []*pkindexpb.SSTRef{ref(1000, 7, 1), ref(5000, 7, 1)}
			}
			finishWith(t, task, cluster, outputs)
			require.Equal(t, taskcommon.Init, task.GetTaskState())
			require.Equal(t, int64(nullNodeID), task.getNodeID())
			require.Empty(t, committer.commits)
		})
	}
}

func TestTaskEmptyResult(t *testing.T) {
	t.Run("live inputs fail", func(t *testing.T) {
		var done *Task
		committer := &fakeCommitter{}
		task := newTestTask(t, committer, func(tk *Task) { done = tk })
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().CreatePKIndexCompaction(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()
		task.CreateTaskOnWorker(5, cluster, taskcommon.Resource{CPU: 3, Memory: 99 << 20})
		finishWith(t, task, cluster, nil)
		require.Equal(t, taskcommon.Failed, task.GetTaskState())
		require.Empty(t, committer.commits)
		require.Same(t, task, done)
	})
	t.Run("all tombstones commit", func(t *testing.T) {
		committer := &fakeCommitter{}
		task := newTestTask(t, committer, nil)
		task.dropTombstones = true
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().CreatePKIndexCompaction(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()
		task.CreateTaskOnWorker(5, cluster, taskcommon.Resource{CPU: 3, Memory: 99 << 20})
		finishWith(t, task, cluster, nil)
		require.Equal(t, taskcommon.Finished, task.GetTaskState())
		require.Len(t, committer.commits, 1)
		require.Empty(t, committer.commits[0].Outputs)
		require.EqualValues(t, 11, task.progress())
	})
}

type failingAlloc struct{}

func (failingAlloc) AllocN(context.Context, int64) (int64, int64, error) {
	return 0, 0, errors.New("alloc")
}

func TestTaskAllocFailureKeepsRange(t *testing.T) {
	task := newTestTask(t, &fakeCommitter{}, nil)
	task.setOutputRange(1000, 1002)
	task.alloc = failingAlloc{}.AllocN
	cluster := session.NewMockCluster(t) // no cluster call expected
	task.CreateTaskOnWorker(5, cluster, taskcommon.Resource{CPU: 3, Memory: 99 << 20})
	require.Equal(t, taskcommon.Init, task.GetTaskState())
	begin, end := task.outputRange()
	require.Equal(t, []int64{1000, 1002}, []int64{begin, end})
}

func TestTaskResetKeepsRange(t *testing.T) {
	task := newTestTask(t, &fakeCommitter{}, func(*Task) { t.Fatal("must not end") })
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().CreatePKIndexCompaction(int64(5), mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()
	task.CreateTaskOnWorker(5, cluster, taskcommon.Resource{CPU: 3, Memory: 99 << 20})
	begin, end := task.outputRange()

	// the drop RPC fails inside reset: still back to Init with no node
	cluster.EXPECT().QueryPKIndexCompaction(int64(5), int64(100)).Return(&pkindexpb.CompactionResult{}, taskcommon.None, "", nil).Once()
	cluster.EXPECT().DropPKIndexCompaction(int64(5), int64(100)).Return(errors.New("rpc")).Once()
	task.QueryTaskOnWorker(cluster)
	require.Equal(t, taskcommon.Init, task.GetTaskState())
	require.Equal(t, int64(nullNodeID), task.getNodeID())
	b, e := task.outputRange()
	require.Equal(t, []int64{begin, end}, []int64{b, e})

	// a dispatch that fails after the reset keeps the old range
	cluster.EXPECT().CreatePKIndexCompaction(int64(6), mock.Anything, mock.Anything, mock.Anything).Return(errors.New("rpc")).Once()
	task.CreateTaskOnWorker(6, cluster, taskcommon.Resource{CPU: 3, Memory: 99 << 20})
	require.Equal(t, taskcommon.Init, task.GetTaskState())
	b, e = task.outputRange()
	require.Equal(t, []int64{begin, end}, []int64{b, e})
}

func TestTaskStaleEditFails(t *testing.T) {
	var done *Task
	committer := &fakeCommitter{err: manifest.ErrStaleEdit}
	task := newTestTask(t, committer, func(tk *Task) { done = tk })
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().CreatePKIndexCompaction(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()
	task.CreateTaskOnWorker(5, cluster, taskcommon.Resource{CPU: 3, Memory: 99 << 20})
	cluster.EXPECT().QueryPKIndexCompaction(mock.Anything, mock.Anything).Return(
		&pkindexpb.CompactionResult{Outputs: []*pkindexpb.SSTRef{ref(1000, 7, 1)}}, taskcommon.Finished, "", nil).Once()
	task.QueryTaskOnWorker(cluster)
	require.Equal(t, taskcommon.Failed, task.GetTaskState())
	require.Same(t, task, done)
}

func TestTaskPermanentFailure(t *testing.T) {
	var done *Task
	task := newTestTask(t, &fakeCommitter{}, func(tk *Task) { done = tk })
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().CreatePKIndexCompaction(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()
	task.CreateTaskOnWorker(5, cluster, taskcommon.Resource{CPU: 3, Memory: 99 << 20})
	cluster.EXPECT().QueryPKIndexCompaction(int64(5), int64(100)).Return(
		&pkindexpb.CompactionResult{Retriable: false}, taskcommon.Failed, "corrupt input", nil).Once()
	task.QueryTaskOnWorker(cluster)
	require.Equal(t, taskcommon.Failed, task.GetTaskState())
	require.Same(t, task, done)
}

func TestTaskLostOrRetriableGoesBackToInit(t *testing.T) {
	committer := &fakeCommitter{}
	task := newTestTask(t, committer, func(*Task) { t.Fatal("must not end") })
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().CreatePKIndexCompaction(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Times(3)
	cluster.EXPECT().DropPKIndexCompaction(mock.Anything, mock.Anything).Return(nil).Times(3)

	// the node is gone
	task.CreateTaskOnWorker(5, cluster, taskcommon.Resource{CPU: 3, Memory: 99 << 20})
	cluster.EXPECT().QueryPKIndexCompaction(int64(5), int64(100)).Return(nil, taskcommon.None, "", merr.ErrNodeNotFound).Once()
	task.QueryTaskOnWorker(cluster)
	require.Equal(t, taskcommon.Init, task.GetTaskState())

	// the node does not know the task: a new ID range on the next dispatch
	task.CreateTaskOnWorker(6, cluster, taskcommon.Resource{CPU: 3, Memory: 99 << 20})
	begin2, _ := task.outputRange()
	require.Greater(t, begin2, int64(1000))
	cluster.EXPECT().QueryPKIndexCompaction(int64(6), int64(100)).Return(&pkindexpb.CompactionResult{}, taskcommon.None, "", nil).Once()
	task.QueryTaskOnWorker(cluster)
	require.Equal(t, taskcommon.Init, task.GetTaskState())

	// a retriable failure
	task.CreateTaskOnWorker(7, cluster, taskcommon.Resource{CPU: 3, Memory: 99 << 20})
	cluster.EXPECT().QueryPKIndexCompaction(int64(7), int64(100)).Return(
		&pkindexpb.CompactionResult{Retriable: true}, taskcommon.Failed, "disk", nil).Once()
	task.QueryTaskOnWorker(cluster)
	require.Equal(t, taskcommon.Init, task.GetTaskState())
	require.Empty(t, committer.commits)
}

func TestTaskTransientQueryErrorKeepsRunning(t *testing.T) {
	task := newTestTask(t, &fakeCommitter{}, func(*Task) { t.Fatal("must not end") })
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().CreatePKIndexCompaction(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()
	task.CreateTaskOnWorker(7, cluster, taskcommon.Resource{CPU: 3, Memory: 99 << 20})
	cluster.EXPECT().QueryPKIndexCompaction(int64(7), int64(100)).Return(nil, taskcommon.None, "", errors.New("timeout")).Once()
	task.QueryTaskOnWorker(cluster)
	require.Equal(t, taskcommon.InProgress, task.GetTaskState())
	cluster.EXPECT().QueryPKIndexCompaction(int64(7), int64(100)).Return(
		&pkindexpb.CompactionResult{EntriesProcessed: 42}, taskcommon.InProgress, "", nil).Once()
	task.QueryTaskOnWorker(cluster)
	require.Equal(t, taskcommon.InProgress, task.GetTaskState())
	require.EqualValues(t, 42, task.progress())
}

func TestTaskDropOnWorker(t *testing.T) {
	task := newTestTask(t, &fakeCommitter{}, nil)
	cluster := session.NewMockCluster(t)
	task.DropTaskOnWorker(cluster) // no node: nothing to drop
	cluster.EXPECT().CreatePKIndexCompaction(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()
	task.CreateTaskOnWorker(5, cluster, taskcommon.Resource{CPU: 3, Memory: 99 << 20})
	cluster.EXPECT().DropPKIndexCompaction(int64(5), int64(100)).Return(nil).Once()
	task.DropTaskOnWorker(cluster)
	task.DropTaskOnWorker(cluster) // already dropped: no call
}

func TestTaskTableOneTaskPerVChannel(t *testing.T) {
	tbl := newTaskTable()
	a := newTestTask(t, &fakeCommitter{}, nil)
	b := newTestTask(t, &fakeCommitter{}, nil)
	b.taskID = 101
	require.True(t, tbl.add(a))
	require.False(t, tbl.add(b))
	require.True(t, tbl.has(a.target))
	require.Equal(t, 1, tbl.len())
	require.Equal(t, gc.OutputRange{}, tbl.inFlightOutputs(a.target)) // not dispatched yet
	a.setOutputRange(1000, 1003)
	require.Equal(t, gc.OutputRange{Begin: 1000, End: 1003}, tbl.inFlightOutputs(a.target))
	// Even a huge reservation stays compact; an earlier GC snapshot is not
	// changed by replacement of the attempt's range.
	a.setOutputRange(2000, 1<<60)
	snapshot := tbl.inFlightOutputs(a.target)
	require.Equal(t, gc.OutputRange{Begin: 2000, End: 1 << 60}, snapshot)
	a.setOutputRange(1<<60, 1<<60+10)
	require.Equal(t, gc.OutputRange{Begin: 2000, End: 1 << 60}, snapshot)
	tbl.remove(a.taskID)
	require.False(t, tbl.has(a.target))
	require.Equal(t, gc.OutputRange{}, tbl.inFlightOutputs(a.target))
	require.Zero(t, tbl.len())
	tbl.remove(a.taskID) // idempotent
}

func TestTaskReclaimedOutputsGetNewIDs(t *testing.T) {
	committer := &fakeCommitter{err: manifest.ErrSSTReclaimed}
	task := newTestTask(t, committer, func(*Task) { t.Fatal("must retry without ending the task") })
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().CreatePKIndexCompaction(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Twice()
	cluster.EXPECT().DropPKIndexCompaction(mock.Anything, mock.Anything).Return(nil).Once()
	task.CreateTaskOnWorker(5, cluster, taskcommon.Resource{CPU: 3, Memory: 99 << 20})
	oldBegin, oldEnd := task.idBegin, task.idEnd
	finishWith(t, task, cluster, []*pkindexpb.SSTRef{ref(oldBegin, 7, 1)})
	require.Equal(t, taskcommon.Init, task.GetTaskState())
	require.Equal(t, int64(nullNodeID), task.getNodeID())
	task.CreateTaskOnWorker(5, cluster, taskcommon.Resource{CPU: 3, Memory: 99 << 20})
	require.GreaterOrEqual(t, task.idBegin, oldEnd)
	require.Equal(t, taskcommon.InProgress, task.GetTaskState())
	require.Len(t, committer.commits, 1)
}

func TestTaskOutputAllocationHonorsCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tk := newTestTask(t, &fakeCommitter{}, nil)
	tk.ctx = ctx
	entered := make(chan struct{})
	tk.alloc = func(ctx context.Context, _ int64) (int64, int64, error) {
		close(entered)
		<-ctx.Done()
		return 0, 0, ctx.Err()
	}
	cluster := session.NewMockCluster(t)
	done := make(chan struct{})
	go func() { tk.CreateTaskOnWorker(1, cluster, taskcommon.Resource{}); close(done) }()
	<-entered
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("output allocation ignored task cancellation")
	}
	require.Equal(t, taskcommon.Init, tk.GetTaskState())
}

func TestTaskPluginContextPropagationAndFailClosed(t *testing.T) {
	t.Run("encrypted collection populates ez_id and plugin_context via inspector", func(t *testing.T) {
		paramtable.Init()
		wantCtx := []*commonpb.KeyValuePair{{Key: "cipher.ezk", Value: "42:a2V5"}}
		var gotCollID int64
		provider := func(_ context.Context, collectionID int64) (int64, []*commonpb.KeyValuePair, error) {
			gotCollID = collectionID
			return 42, wantCtx, nil
		}
		sched := task.NewMockGlobalScheduler(t)
		var planned *Task
		sched.EXPECT().Enqueue(mock.Anything).Run(func(tk task.Task) { planned = tk.(*Task) }).Once()
		insp := New(context.Background(), testConfig, (&fakeAlloc{next: 100}).AllocN, &fakeCommitter{current: fourL0()}, sched, provider)
		insp.ManifestChanged(context.Background(), fourL0())
		insp.inspect(time.Now())
		require.NotNil(t, planned)

		cluster := session.NewMockCluster(t)
		var sent *pkindexpb.CompactionRequest
		cluster.EXPECT().CreatePKIndexCompaction(int64(5), mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
			func(_ int64, req *pkindexpb.CompactionRequest, _ int64, _ taskcommon.Resource) error {
				sent = req
				return nil
			}).Once()
		planned.CreateTaskOnWorker(5, cluster, taskcommon.Resource{})
		require.Equal(t, taskcommon.InProgress, planned.GetTaskState())
		require.EqualValues(t, 1, gotCollID)
		require.EqualValues(t, 42, sent.GetEzId())
		require.Len(t, sent.GetPluginContext(), 1)
		require.Equal(t, "cipher.ezk", sent.GetPluginContext()[0].GetKey())
		require.Equal(t, "42:a2V5", sent.GetPluginContext()[0].GetValue())
	})

	t.Run("plaintext collection leaves ez_id and plugin_context empty", func(t *testing.T) {
		tk := newTestTask(t, &fakeCommitter{}, nil)
		tk.pluginContextOf = func(context.Context, int64) (int64, []*commonpb.KeyValuePair, error) {
			return 0, nil, nil
		}
		cluster := session.NewMockCluster(t)
		var sent *pkindexpb.CompactionRequest
		cluster.EXPECT().CreatePKIndexCompaction(int64(5), mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
			func(_ int64, req *pkindexpb.CompactionRequest, _ int64, _ taskcommon.Resource) error {
				sent = req
				return nil
			}).Once()
		tk.CreateTaskOnWorker(5, cluster, taskcommon.Resource{})
		require.Equal(t, taskcommon.InProgress, tk.GetTaskState())
		require.Zero(t, sent.GetEzId())
		require.Empty(t, sent.GetPluginContext())
	})

	t.Run("provider error refuses dispatch keeps Init and does not allocate ids", func(t *testing.T) {
		tk := newTestTask(t, &fakeCommitter{}, func(*Task) { t.Fatal("must not end") })
		allocCalls := 0
		alloc := &fakeAlloc{next: 1000}
		tk.alloc = func(ctx context.Context, n int64) (int64, int64, error) {
			allocCalls++
			return alloc.AllocN(ctx, n)
		}
		unavailable := true
		wantCtx := []*commonpb.KeyValuePair{{Key: "cipher.ezk", Value: "42:a2V5"}}
		tk.pluginContextOf = func(context.Context, int64) (int64, []*commonpb.KeyValuePair, error) {
			if unavailable {
				return 0, nil, merr.WrapErrServiceUnavailableMsg("kms unavailable")
			}
			return 42, wantCtx, nil
		}
		cluster := session.NewMockCluster(t) // no RPC expected while unavailable
		tk.CreateTaskOnWorker(5, cluster, taskcommon.Resource{})
		require.Equal(t, taskcommon.Init, tk.GetTaskState())
		require.Zero(t, allocCalls, "must not burn output IDs when encryption context fails")
		begin, end := tk.outputRange()
		require.Zero(t, begin)
		require.Zero(t, end)

		// Once KMS recovers, the next scheduling attempt dispatches cleanly.
		unavailable = false
		var sent *pkindexpb.CompactionRequest
		cluster.EXPECT().CreatePKIndexCompaction(int64(5), mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
			func(_ int64, req *pkindexpb.CompactionRequest, _ int64, _ taskcommon.Resource) error {
				sent = req
				return nil
			}).Once()
		tk.CreateTaskOnWorker(5, cluster, taskcommon.Resource{})
		require.Equal(t, taskcommon.InProgress, tk.GetTaskState())
		require.Equal(t, 1, allocCalls)
		require.EqualValues(t, 42, sent.GetEzId())
		require.Equal(t, wantCtx, sent.GetPluginContext())
	})

	t.Run("missing plugin context for positive ez_id refuses dispatch and keeps Init", func(t *testing.T) {
		tk := newTestTask(t, &fakeCommitter{}, func(*Task) { t.Fatal("must not end") })
		allocCalls := 0
		tk.alloc = func(context.Context, int64) (int64, int64, error) {
			allocCalls++
			return 1000, 1002, nil
		}
		tk.pluginContextOf = func(context.Context, int64) (int64, []*commonpb.KeyValuePair, error) {
			return 42, nil, nil
		}
		cluster := session.NewMockCluster(t) // no RPC expected
		tk.CreateTaskOnWorker(5, cluster, taskcommon.Resource{})
		require.Equal(t, taskcommon.Init, tk.GetTaskState())
		require.Zero(t, allocCalls)
	})

	t.Run("non-retryable metadata errors and negative ez_id fail task and release inspector slot", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			ezID int64
			ctx  []*commonpb.KeyValuePair
			err  error
		}{
			{name: "collection not found", err: merr.WrapErrCollectionNotFound(1)},
			{name: "malformed ezID parameter", err: merr.WrapErrParameterInvalidMsg("invalid target cipher.ezID")},
			{name: "missing collection schema", err: merr.WrapErrServiceInternalMsg("collection 1 schema is missing")},
			{name: "negative ez_id", ezID: -7, ctx: []*commonpb.KeyValuePair{{Key: "cipher.ezk", Value: "x"}}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var ended *Task
				tbl := newTaskTable()
				tk := newTestTask(t, &fakeCommitter{}, func(done *Task) {
					ended = done
					tbl.remove(done.taskID)
				})
				require.True(t, tbl.add(tk))
				allocCalls := 0
				tk.alloc = func(context.Context, int64) (int64, int64, error) {
					allocCalls++
					return 1000, 1002, nil
				}
				tk.pluginContextOf = func(context.Context, int64) (int64, []*commonpb.KeyValuePair, error) {
					return tc.ezID, tc.ctx, tc.err
				}
				cluster := session.NewMockCluster(t) // no RPC expected
				tk.CreateTaskOnWorker(5, cluster, taskcommon.Resource{})
				require.Equal(t, taskcommon.Failed, tk.GetTaskState())
				require.Same(t, tk, ended)
				require.Zero(t, tbl.len(), "inspector slot must be released on non-retryable failure")
				require.Zero(t, allocCalls)
			})
		}
	})
}
