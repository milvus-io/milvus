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

package importv2

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestCopyFailurePreservesTypedStatus(t *testing.T) {
	for _, err := range []error{merr.ErrServiceUnavailable, merr.ErrDataIntegrity} {
		mockey.PatchConvey(err.Error(), t, func() {
			manager := NewTaskManager()
			task := NewCopySegmentTask(t.Context(), nil, &datapb.CopySegmentRequest{
				TaskID:  1,
				Sources: []*datapb.CopySegmentSource{{SegmentId: 10}}, Targets: []*datapb.CopySegmentTarget{{SegmentId: 20}},
			}, manager, nil, nil, nil, nil, "", "", taskcommon.Resource{}).(*CopySegmentTask)
			manager.Add(task)
			mockey.Mock((*CopySegmentTask).copySegments).Return(err).Build()
			_ = conc.BlockOnAll(task.Execute()...)
			failed := manager.Get(1).(*CopySegmentTask)
			require.Equal(t, datapb.ImportTaskStateV2_Failed, failed.GetState())
			require.ErrorIs(t, merr.Error(failed.GetFailureStatus()), err)
			clone := failed.Clone().(*CopySegmentTask)
			clone.GetFailureStatus().Reason = "changed"
			require.NotEqual(t, clone.GetFailureStatus().Reason, failed.GetFailureStatus().Reason)
		})
	}
}

func TestCopyValidationFailureCarriesDataIntegrity(t *testing.T) {
	manager := NewTaskManager()
	task := NewCopySegmentTask(t.Context(), nil, &datapb.CopySegmentRequest{TaskID: 1}, manager, nil, nil, nil, nil, "", "", taskcommon.Resource{})
	manager.Add(task)
	require.Empty(t, task.Execute())
	failed := manager.Get(1).(*CopySegmentTask)
	require.ErrorIs(t, merr.Error(failed.GetFailureStatus()), merr.ErrDataIntegrity)
}

func newCopyAttempt(t *testing.T, manager TaskManager, version int64) *CopySegmentTask {
	t.Helper()
	request := copyBatchRequestForTest()
	request.TaskVersion = version
	task := NewCopySegmentTask(t.Context(), nil, request, manager, nil, &copySegmentChunkManagerTarget{}, nil, nil, "", "", taskcommon.Resource{}).(*CopySegmentTask)
	t.Cleanup(task.Cancel)
	return task
}

func TestCopyAttemptDropJoinsAndCleansSynchronously(t *testing.T) {
	mockey.PatchConvey("cancel joins all writers and synchronous cleanup fences the next assignment", t, func() {
		manager := NewTaskManager()
		old, next := newCopyAttempt(t, manager, 4), newCopyAttempt(t, manager, 5)
		require.NoError(t, manager.AddCopySegment(old, 4))
		require.NoError(t, manager.AddCopySegment(newCopyAttempt(t, manager, 4), 4))
		require.Same(t, old, manager.Get(1))
		entered, joined := make(chan struct{}), make(chan struct{})
		releaseWriter, releaseCleanup := make(chan struct{}), make(chan struct{})
		cleanup := make(chan []string, 1)
		const dataFile = "files/insert_log/200/20/666/data"
		mockey.Mock((*CopySegmentTask).copySegments).To(func(task *CopySegmentTask) error {
			close(entered)
			<-task.ctx.Done()
			close(joined)
			<-releaseWriter
			manager.Update(1, UpdateCopiedFiles([]string{dataFile, dataFile, "files/insert_log/200/20/lobs/shared"}))
			return task.ctx.Err()
		}).Build()
		remove := mockey.Mock((*copySegmentChunkManagerTarget).Remove).To(func(_ *copySegmentChunkManagerTarget, ctx context.Context, file string) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			cleanup <- []string{file}
			<-releaseCleanup
			return nil
		}).Build()
		futures := old.Execute()
		<-entered
		require.Empty(t, old.Execute())
		require.NoError(t, manager.DropCopySegment(1, 3))
		require.NoError(t, old.ctx.Err())
		dropped := make(chan error, 2)
		go func() { dropped <- manager.DropCopySegment(1, 4) }()
		<-joined
		require.Equal(t, datapb.ImportTaskStateV2_InProgress, manager.Get(1).GetState())
		require.Empty(t, dropped)
		require.Empty(t, cleanup)
		require.ErrorIs(t, manager.AddCopySegment(next, 5), merr.ErrServiceNotReady)
		close(releaseWriter)
		select {
		case files := <-cleanup:
			require.Equal(t, []string{dataFile}, files)
		case <-time.After(10 * time.Second):
			t.Fatal("Drop did not wait for the final inventory")
		}
		require.ErrorIs(t, conc.BlockOnAll(futures...), context.Canceled)
		require.Equal(t, datapb.ImportTaskStateV2_Failed, manager.Get(1).GetState())
		require.Empty(t, dropped)
		require.ErrorIs(t, manager.AddCopySegment(next, 5), merr.ErrServiceNotReady)
		go func() { dropped <- manager.DropCopySegment(1, 4) }()
		close(releaseCleanup)
		require.NoError(t, <-dropped)
		require.NoError(t, <-dropped)
		require.Nil(t, manager.Get(1))
		require.Equal(t, 1, remove.Times())
		require.NoError(t, manager.AddCopySegment(next, 5))
		require.NoError(t, manager.DropCopySegment(1, 4))
		require.Same(t, next, manager.Get(1))
		require.NoError(t, next.ctx.Err())
		require.NoError(t, manager.DropCopySegment(1, 0))
		require.Empty(t, next.Execute(), "an old scheduler booking cannot submit a canceled attempt")
		require.Nil(t, manager.Get(1))
	})
}

func TestCopyAttemptZombieDoesNotDeleteFiles(t *testing.T) {
	mockey.PatchConvey("a disconnected worker cannot delete a replacement's deterministic keys", t, func() {
		manager := NewTaskManager()
		task := newCopyAttempt(t, manager, 4)
		require.NoError(t, manager.AddCopySegment(task, 4))
		mockey.Mock((*CopySegmentTask).copySegments).To(func(*CopySegmentTask) error {
			manager.Update(1, UpdateCopiedFiles([]string{"files/insert_log/200/20/666/data"}))
			return merr.ErrServiceUnavailable
		}).Build()
		remove := mockey.Mock((*copySegmentChunkManagerTarget).Remove).Return(merr.ErrIoFailed).Build()
		require.ErrorIs(t, conc.BlockOnAll(task.Execute()...), merr.ErrServiceUnavailable)
		require.Equal(t, datapb.ImportTaskStateV2_Failed, manager.Get(1).GetState())
		require.Zero(t, remove.Times())
		require.NoError(t, manager.DropCopySegment(1, 5))
		require.Zero(t, remove.Times())
		require.ErrorIs(t, manager.DropCopySegment(1, 4), merr.ErrIoFailed)
		require.NotNil(t, manager.Get(1))
		require.ErrorIs(t, manager.AddCopySegment(newCopyAttempt(t, manager, 5), 5), merr.ErrServiceNotReady)
		remove.Return(nil)
		require.NoError(t, manager.DropCopySegment(1, 4))
		require.Nil(t, manager.Get(1))
	})
}

func TestCopyAttemptStaleSchedulerCompletion(t *testing.T) {
	manager := NewTaskManager()
	previous, next := newCopyAttempt(t, manager, 2), newCopyAttempt(t, manager, 3)
	require.NoError(t, manager.AddCopySegment(previous, 2))
	s := NewScheduler(manager).(*scheduler)
	s.executions[1] = &taskExecution{attempt: previous.attempt}
	require.NoError(t, manager.DropCopySegment(1, 2))
	require.NoError(t, manager.AddCopySegment(next, 3))
	s.collectCompletedTasks()
	require.Equal(t, datapb.ImportTaskStateV2_Pending, manager.Get(1).GetState())
	s.executions[1] = &taskExecution{attempt: next.attempt}
	s.collectCompletedTasks()
	require.Equal(t, datapb.ImportTaskStateV2_Completed, manager.Get(1).GetState())
	manager.Update(1, UpdateCopiedFiles([]string{"files/insert_log/200/20/666/committed"}))
	require.NoError(t, manager.DropCopySegment(1, 3), "completed results must keep their referenced files")
	require.Nil(t, manager.Get(1))
}

func TestCopyAttemptDropBeforeAdd(t *testing.T) {
	manager := NewTaskManager()
	require.NoError(t, manager.DropCopySegment(1, 4))
	require.NoError(t, manager.DropCopySegment(1, 2))
	for _, version := range []int64{3, 4} {
		require.ErrorIs(t, manager.AddCopySegment(newCopyAttempt(t, manager, version), version), merr.ErrServiceNotReady)
		require.Nil(t, manager.Get(1))
	}
	next := newCopyAttempt(t, manager, 5)
	require.NoError(t, manager.AddCopySegment(next, 5))
	require.Same(t, next, manager.Get(1))
}

func TestCopyAttemptDropResumesPartialDelete(t *testing.T) {
	manager := NewTaskManager()
	task := newCopyAttempt(t, manager, 4)
	task.copiedFiles = []string{"one", "two", "absent", "local"}
	require.NoError(t, manager.AddCopySegment(task, 4))
	var calls []string
	defer mockey.Mock((*copySegmentChunkManagerTarget).Remove).To(func(_ context.Context, file string) error {
		calls = append(calls, file)
		switch file {
		case "two":
			if len(calls) == 2 {
				return merr.ErrServiceUnavailable
			}
		case "absent":
			return merr.Wrap(merr.ErrIoKeyNotFound, "azure")
		case "local":
			return os.ErrNotExist
		}
		return nil
	}).Build().UnPatch()
	require.ErrorIs(t, manager.DropCopySegment(1, 4), merr.ErrServiceUnavailable)
	require.Equal(t, []string{"two"}, manager.Get(1).(*CopySegmentTask).copiedFiles)
	require.Len(t, task.copiedFiles, 4)
	require.NoError(t, manager.DropCopySegment(1, 4))
	require.Equal(t, []string{"one", "two", "absent", "local", "two"}, calls)
	require.Nil(t, manager.Get(1))
}
