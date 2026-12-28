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
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
)

func lifecycleRequest(id, begin, size int64) *pkindexpb.CompactionRequest {
	return &pkindexpb.CompactionRequest{
		TaskId: id, SstBasePath: "b", Inputs: []*pkindexpb.SSTRef{{Id: 1, Size: size}},
		SortedRunId: 9, OutputIdBegin: begin, OutputIdEnd: begin + 10, TargetFileSize: 128,
	}
}

func TestExecutorSerializesSameTaskCreation(t *testing.T) {
	for _, sameRange := range []bool{false, true} {
		t.Run(map[bool]string{false: "new attempt", true: "same RPC"}[sameRange], func(t *testing.T) {
			e, _ := testExecutor(t, time.Hour)
			e.newStore = fixedStore(blockingStore{release: make(chan struct{})})
			entered, release := make(chan struct{}), make(chan struct{})
			var calls atomic.Int32
			// Pause the first Create after it has dropped the old attempt but
			// before it publishes the replacement in the task map.
			e.now = func() time.Time {
				if calls.Add(1) == 1 {
					close(entered)
					<-release
				}
				return time.Now()
			}
			first, second := make(chan error, 1), make(chan error, 1)
			price := taskcommon.Resource{CPU: 1, Memory: 64 << 20}
			go func() { first <- e.Create(context.Background(), "test", lifecycleRequest(7, 100, 1), 0, price) }()
			<-entered
			begin := int64(200)
			if sameRange {
				begin = 100
			}
			go func() { second <- e.Create(context.Background(), "test", lifecycleRequest(7, begin, 1), 0, price) }()
			var early bool
			select {
			case err := <-second:
				require.NoError(t, err)
				early = true
			case <-time.After(100 * time.Millisecond):
			}
			close(release)
			require.NoError(t, <-first)
			if !early {
				require.NoError(t, <-second)
			}
			e.mu.Lock()
			current := e.tasks[taskKey{"test", 7}]
			e.mu.Unlock()
			e.Drop("test", 7)
			// Also stop an untracked execution when running this test against
			// the buggy implementation, before TempDir cleanup.
			e.cancel()
			require.Eventually(t, func() bool { return len(e.sem) == 0 }, time.Second, time.Millisecond)
			require.False(t, early, "same taskID must not publish while its preceding Create is paused")
			require.Equal(t, begin, current.req.GetOutputIdBegin())
			require.True(t, e.Resource().IsZero())
			dirs, err := os.ReadDir(e.cfg.LocalRoot)
			require.NoError(t, err)
			require.Empty(t, dirs)
		})
	}
}

func TestExecutorReservesDiskForQueuedTasks(t *testing.T) {
	e, _ := testExecutor(t, time.Hour)
	e.sem = make(chan struct{}, 1)
	e.newStore = fixedStore(blockingStore{release: make(chan struct{})})
	e.freeDisk = func(string) (uint64, error) { return 1000, nil }
	// Each task reserves 400 bytes. The second is queued, but its future
	// writes must still prevent admission of a third task.
	for _, id := range []int64{1, 2} {
		require.NoError(t, e.Create(context.Background(), "test", lifecycleRequest(id, id*100, 200), 0, taskcommon.Resource{}))
	}
	err := e.Create(context.Background(), "test", lifecycleRequest(3, 300, 200), 0, taskcommon.Resource{})
	require.True(t, errors.Is(err, pkindex.ErrUnavailable), "expected reservation rejection, got %v", err)
	e.Drop("test", 2)
	require.NoError(t, e.Create(context.Background(), "test", lifecycleRequest(3, 300, 200), 0, taskcommon.Resource{}))
}

func TestExecutorDropsOldDirectoryBeforeDiskAdmission(t *testing.T) {
	e, _ := testExecutor(t, time.Hour)
	e.newStore = fixedStore(blockingStore{release: make(chan struct{})})
	var free atomic.Uint64
	free.Store(1000)
	dir := filepath.Join(e.cfg.LocalRoot, "74657374-7-100")
	e.freeDisk = func(string) (uint64, error) {
		if free.Load() == 0 {
			if _, err := os.Stat(dir); os.IsNotExist(err) {
				return 1000, nil
			}
		}
		return free.Load(), nil
	}
	req := lifecycleRequest(7, 100, 300)
	require.NoError(t, e.Create(context.Background(), "test", req, 0, taskcommon.Resource{}))
	require.Eventually(t, func() bool { _, err := os.Stat(dir); return err == nil }, time.Second, time.Millisecond)
	free.Store(0)
	require.NoError(t, e.Create(context.Background(), "test", lifecycleRequest(7, 200, 300), 0, taskcommon.Resource{}))
}

func TestExecutorConcurrentDiskReservations(t *testing.T) {
	e, _ := testExecutor(t, time.Hour)
	e.newStore = fixedStore(blockingStore{release: make(chan struct{})})
	e.freeDisk = func(string) (uint64, error) { return 1000, nil }
	start, results := make(chan struct{}), make(chan error, 16)
	for id := int64(1); id <= 16; id++ {
		go func() {
			<-start
			results <- e.Create(context.Background(), "test", lifecycleRequest(id, id*100, 100), 0, taskcommon.Resource{})
		}()
	}
	close(start)
	accepted := 0
	for range 16 {
		if err := <-results; err == nil {
			accepted++
		} else {
			require.True(t, errors.Is(err, pkindex.ErrUnavailable))
		}
	}
	require.Equal(t, 5, accepted)
	require.Equal(t, accepted, e.running())
}

func TestExecutorDropWaitsForTaskCreation(t *testing.T) {
	e, _ := testExecutor(t, time.Hour)
	e.newStore = fixedStore(blockingStore{release: make(chan struct{})})
	entered, release := make(chan struct{}), make(chan struct{})
	e.now = func() time.Time { close(entered); <-release; return time.Now() }
	created, dropped := make(chan error, 1), make(chan struct{})
	go func() {
		created <- e.Create(context.Background(), "test", lifecycleRequest(7, 100, 1), 0, taskcommon.Resource{})
	}()
	<-entered
	go func() { e.Drop("test", 7); close(dropped) }()
	var early bool
	select {
	case <-dropped:
		early = true
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	require.NoError(t, <-created)
	<-dropped
	require.False(t, early, "Drop must observe the in-progress Create")
	_, _, _, ok := e.Query("test", 7)
	require.False(t, ok)
}

func TestExecutorDiskBudgetDoesNotDoubleCountWrittenFiles(t *testing.T) {
	e, _ := testExecutor(t, time.Hour)
	e.newStore = fixedStore(blockingStore{release: make(chan struct{})})
	e.cfg.DiskMargin = 100
	var free atomic.Uint64
	free.Store(1100)
	e.freeDisk = func(string) (uint64, error) { return free.Load(), nil }
	require.NoError(t, e.Create(context.Background(), "test", lifecycleRequest(1, 100, 300), 0, taskcommon.Resource{}))
	// The first task has materialized 300 of its 600 reserved bytes. The
	// second fits the remaining 400-byte budget; charging all 600 against
	// current free disk would reject it incorrectly.
	free.Store(800)
	require.NoError(t, e.Create(context.Background(), "test", lifecycleRequest(2, 200, 200), 0, taskcommon.Resource{}))
	e.Drop("test", 1)
	e.Drop("test", 2)
	// An empty pool samples disk again rather than reusing its old budget.
	free.Store(500)
	err := e.Create(context.Background(), "test", lifecycleRequest(3, 300, 300), 0, taskcommon.Resource{})
	require.True(t, errors.Is(err, pkindex.ErrUnavailable))
	require.NoError(t, e.Create(context.Background(), "test", lifecycleRequest(3, 300, 200), 0, taskcommon.Resource{}))
	err = e.Create(context.Background(), "test", lifecycleRequest(4, 400, 1), 0, taskcommon.Resource{})
	require.True(t, errors.Is(err, pkindex.ErrUnavailable))
}

func TestExecutorDiskAdmissionChecksCurrentFreeSpace(t *testing.T) {
	e, _ := testExecutor(t, time.Hour)
	e.newStore = fixedStore(blockingStore{release: make(chan struct{})})
	var free atomic.Uint64
	free.Store(1000)
	e.freeDisk = func(string) (uint64, error) { return free.Load(), nil }
	require.NoError(t, e.Create(context.Background(), "test", lifecycleRequest(1, 100, 100), 0, taskcommon.Resource{}))
	free.Store(50) // another disk user consumed space after the pool started
	err := e.Create(context.Background(), "test", lifecycleRequest(2, 200, 100), 0, taskcommon.Resource{})
	require.True(t, errors.Is(err, pkindex.ErrUnavailable))
	free.Store(1000)
	require.NoError(t, e.Create(context.Background(), "test", lifecycleRequest(2, 200, 400), 0, taskcommon.Resource{}))
}

func TestExecutorRetainsDiskUntilCanceledExecutionExits(t *testing.T) {
	e, _ := testExecutor(t, time.Hour)
	store := delayedCancelStore{make(chan struct{}), make(chan struct{}), make(chan struct{})}
	e.newStore = fixedStore(store)
	t.Cleanup(func() { close(store.release) })
	e.freeDisk = func(string) (uint64, error) { return 1000, nil }
	require.NoError(t, e.Create(context.Background(), "test", lifecycleRequest(1, 100, 300), 0, taskcommon.Resource{}))
	<-store.entered
	dropped := make(chan struct{})
	go func() { e.Drop("test", 1); close(dropped) }()
	<-store.canceled
	err := e.Create(context.Background(), "test", lifecycleRequest(2, 200, 300), 0, taskcommon.Resource{})
	require.True(t, errors.Is(err, pkindex.ErrUnavailable))
	store.release <- struct{}{}
	<-dropped
	e.newStore = fixedStore(blockingStore{release: make(chan struct{})})
	require.NoError(t, e.Create(context.Background(), "test", lifecycleRequest(2, 200, 300), 0, taskcommon.Resource{}))
}

func TestExecutorRetainsDiskAfterCleanupFailure(t *testing.T) {
	e, _ := testExecutor(t, time.Hour)
	e.freeDisk = func(string) (uint64, error) { return 1000, nil }
	req := lifecycleRequest(1, 100, 300)
	require.NoError(t, e.Create(context.Background(), "test", req, 0, taskcommon.Resource{}))
	waitState(t, e, 1, taskcommon.Failed) // missing input
	e.mu.Lock()
	task := e.tasks[taskKey{"test", 1}]
	e.mu.Unlock()
	<-task.done
	dir := task.dir
	// Force a filesystem error without permission assumptions or patching
	// process-wide os functions. Execution has exited before changing dir.
	task.dir = dir + "\x00"
	t.Cleanup(func() { task.dir = dir })
	e.Drop("test", 1)
	_, _, _, ok := e.Query("test", 1)
	require.True(t, ok, "failed cleanup must remain tracked for retry")
	err := e.Create(context.Background(), "test", lifecycleRequest(1, 200, 300), 0, taskcommon.Resource{})
	require.True(t, errors.Is(err, pkindex.ErrIO), "replacement must not proceed after failed cleanup")
	err = e.Create(context.Background(), "test", lifecycleRequest(2, 200, 300), 0, taskcommon.Resource{})
	require.True(t, errors.Is(err, pkindex.ErrUnavailable), "failed cleanup must retain its reservation")
	task.dir = dir
	e.Drop("test", 1)
	require.NoError(t, e.Create(context.Background(), "test", lifecycleRequest(2, 200, 300), 0, taskcommon.Resource{}))
}

func TestExecutorRetainsDiskUntilTerminalTaskCleanup(t *testing.T) {
	for _, success := range []bool{false, true} {
		t.Run(map[bool]string{false: "failed then reaped", true: "finished then dropped"}[success], func(t *testing.T) {
			e, store := testExecutor(t, time.Hour)
			req := lifecycleRequest(1, 100, 300)
			want := taskcommon.Failed
			if success {
				req.Inputs = []*pkindexpb.SSTRef{uploadInput(t, store, "b", 1, "a", "value")}
				want = taskcommon.Finished
			}
			e.freeDisk = func(string) (uint64, error) { return uint64(req.GetInputs()[0].GetSize()) * 2, nil }
			require.NoError(t, e.Create(context.Background(), "test", req, 0, taskcommon.Resource{}))
			waitState(t, e, 1, want)
			next := lifecycleRequest(2, 200, req.GetInputs()[0].GetSize())
			next.Inputs = req.Inputs
			err := e.Create(context.Background(), "test", next, 0, taskcommon.Resource{})
			require.True(t, errors.Is(err, pkindex.ErrUnavailable), "terminal directory still owns its reservation")
			if success {
				e.Drop("test", 1)
			} else {
				e.mu.Lock()
				e.tasks[taskKey{"test", 1}].lastQueried.Store(time.Now().Add(-2 * time.Hour).UnixNano())
				e.mu.Unlock()
				e.reap()
			}
			require.NoError(t, e.Create(context.Background(), "test", next, 0, taskcommon.Resource{}))
		})
	}
}

func TestExecutorReaperRechecksCandidate(t *testing.T) {
	for _, replace := range []bool{false, true} {
		t.Run(map[bool]string{false: "query refresh", true: "replacement"}[replace], func(t *testing.T) {
			e, _ := testExecutor(t, time.Hour)
			require.NoError(t, e.Create(context.Background(), "test", lifecycleRequest(1, 100, 1), 0, taskcommon.Resource{}))
			waitState(t, e, 1, taskcommon.Failed)
			e.mu.Lock()
			candidate := e.tasks[taskKey{"test", 1}]
			e.mu.Unlock()
			candidate.lastQueried.Store(time.Now().Add(-2 * time.Hour).UnixNano())
			cutoff := time.Now().Add(-time.Hour).UnixNano()
			if replace {
				e.newStore = fixedStore(blockingStore{release: make(chan struct{})})
				require.NoError(t, e.Create(context.Background(), "test", lifecycleRequest(1, 200, 1), 0, taskcommon.Resource{}))
			} else {
				e.Query("test", 1)
			}
			e.reapTask(candidate, cutoff)
			_, _, _, ok := e.Query("test", 1)
			require.True(t, ok)
		})
	}
}

func TestExecutorNegativeDiskMargin(t *testing.T) {
	e, err := New(context.Background(), Config{LocalRoot: t.TempDir(), DiskMargin: -1}, fixedStore(blockingStore{release: make(chan struct{})}))
	require.NoError(t, err)
	defer e.Close()
	e.freeDisk = func(string) (uint64, error) { return 1000, nil }
	require.NoError(t, e.Create(context.Background(), "test", lifecycleRequest(1, 100, 300), 0, taskcommon.Resource{}))
}
