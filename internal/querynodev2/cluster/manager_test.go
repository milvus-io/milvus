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

package cluster

import (
	context "context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v2/util/merr"
)

func TestManager(t *testing.T) {
	ctx := context.Background()
	t.Run("normal_get", func(t *testing.T) {
		worker := &MockWorker{}
		worker.EXPECT().IsHealthy().Return(true)
		var buildErr error
		var called int
		builder := func(_ context.Context, nodeID int64) (Worker, error) {
			called++
			return worker, buildErr
		}
		manager := NewWorkerManager(builder)

		w, err := manager.GetWorker(ctx, 0)
		assert.Equal(t, worker, w)
		assert.NoError(t, err)
		assert.Equal(t, 1, called)

		w, err = manager.GetWorker(ctx, 0)
		assert.Equal(t, worker, w)
		assert.NoError(t, err)
		assert.Equal(t, 1, called)
	})

	t.Run("builder_return_error", func(t *testing.T) {
		worker := &MockWorker{}
		worker.EXPECT().IsHealthy().Return(true)
		var buildErr error
		var called int
		buildErr = errors.New("mocked error")
		builder := func(_ context.Context, nodeID int64) (Worker, error) {
			called++
			return worker, buildErr
		}
		manager := NewWorkerManager(builder)

		_, err := manager.GetWorker(ctx, 0)
		assert.Error(t, err)
		assert.Equal(t, 1, called)
	})

	t.Run("worker_not_healthy", func(t *testing.T) {
		worker := &MockWorker{}
		worker.EXPECT().IsHealthy().Return(false)
		var buildErr error
		var called int
		builder := func(_ context.Context, nodeID int64) (Worker, error) {
			called++
			return worker, buildErr
		}
		manager := NewWorkerManager(builder)

		_, err := manager.GetWorker(ctx, 0)
		assert.Error(t, err)
		assert.Equal(t, 1, called)
	})
}

func TestRemoveWorker(t *testing.T) {
	ctx := context.Background()

	t.Run("evicts_remote_and_protects_local", func(t *testing.T) {
		localW := &MockWorker{}
		localW.EXPECT().IsHealthy().Return(true)
		remoteW := &MockWorker{}
		remoteW.EXPECT().IsHealthy().Return(true)
		var stopCount atomic.Int32
		remoteW.EXPECT().Stop().Run(func() { stopCount.Add(1) }).Once()

		var remoteBuilds atomic.Int32
		manager := NewWorkerManager(func(_ context.Context, nodeID int64) (Worker, error) {
			if nodeID == 10 {
				return localW, nil
			}
			remoteBuilds.Add(1)
			return remoteW, nil
		}, WithLocalNodeID(10))

		w, err := manager.GetWorker(ctx, 10)
		require.NoError(t, err)
		assert.Equal(t, localW, w)

		w, err = manager.GetWorker(ctx, 84)
		require.NoError(t, err)
		assert.Equal(t, remoteW, w)

		notifier := manager.(WorkerOfflineNotifier)
		// Local node must not be evicted or stopped.
		notifier.RemoveWorker(10)
		assert.Len(t, manager.GetAllWorkers(), 2)

		// Remote node is evicted and stopped once; repeat removal is a no-op.
		notifier.RemoveWorker(84)
		notifier.RemoveWorker(84)
		assert.Len(t, manager.GetAllWorkers(), 1)
		require.Eventually(t, func() bool {
			return stopCount.Load() == 1
		}, time.Second, time.Millisecond)
		assert.Equal(t, int32(1), remoteBuilds.Load())
	})

	t.Run("eviction_during_inflight_build_discards_stale_worker", func(t *testing.T) {
		buildStarted := make(chan struct{})
		releaseBuild := make(chan struct{})
		staleW := &MockWorker{}
		var stopped atomic.Bool
		staleW.EXPECT().Stop().Run(func() { stopped.Store(true) }).Once()

		manager := NewWorkerManager(func(_ context.Context, nodeID int64) (Worker, error) {
			close(buildStarted)
			<-releaseBuild
			return staleW, nil
		})
		notifier := manager.(WorkerOfflineNotifier)

		errCh := make(chan error, 1)
		go func() {
			_, err := manager.GetWorker(ctx, 84)
			errCh <- err
		}()

		<-buildStarted
		notifier.RemoveWorker(84)
		close(releaseBuild)

		err := <-errCh
		require.Error(t, err)
		assert.True(t, errors.Is(err, merr.ErrNodeNotFound))
		assert.True(t, stopped.Load())
		assert.Empty(t, manager.GetAllWorkers())
	})
}

func TestProbeWorkerOffline(t *testing.T) {
	ctx := context.Background()

	t.Run("confirmed_absent_evicts_and_notifies_all_deduped_callbacks", func(t *testing.T) {
		remoteW := &MockWorker{}
		remoteW.EXPECT().IsHealthy().Return(true)
		var stopped atomic.Bool
		remoteW.EXPECT().Stop().Run(func() { stopped.Store(true) }).Once()

		probeStarted := make(chan struct{})
		releaseProbe := make(chan struct{})
		var checkCount atomic.Int32

		manager := NewWorkerManager(
			func(_ context.Context, _ int64) (Worker, error) { return remoteW, nil },
			WithLocalNodeID(75),
			WithSessionChecker(ctx, func(_ context.Context, nodeID int64) (bool, error) {
				if checkCount.Add(1) == 1 {
					close(probeStarted)
				}
				<-releaseProbe
				return false, nil
			}, time.Second, time.Second),
		)

		_, err := manager.GetWorker(ctx, 84)
		require.NoError(t, err)

		notifier := manager.(WorkerOfflineNotifier)
		var cb1Count, cb2Count atomic.Int32
		cbDone := make(chan struct{}, 2)

		// First probe starts async check; hot path must return immediately without blocking on releaseProbe.
		notifier.ProbeWorkerOffline(84, "delegator-1", func(id int64) {
			assert.Equal(t, int64(84), id)
			cb1Count.Add(1)
			cbDone <- struct{}{}
		})
		<-probeStarted

		// Concurrent failures for same delegator dedupe; second delegator also joins the in-flight probe.
		notifier.ProbeWorkerOffline(84, "delegator-1", func(id int64) {
			cb1Count.Add(1)
			cbDone <- struct{}{}
		})
		notifier.ProbeWorkerOffline(84, "delegator-2", func(id int64) {
			assert.Equal(t, int64(84), id)
			cb2Count.Add(1)
			cbDone <- struct{}{}
		})

		close(releaseProbe)
		for i := 0; i < 2; i++ {
			select {
			case <-cbDone:
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for offline callbacks")
			}
		}

		assert.Equal(t, int32(1), checkCount.Load())
		assert.Equal(t, int32(1), cb1Count.Load())
		assert.Equal(t, int32(1), cb2Count.Load())
		assert.Empty(t, manager.GetAllWorkers())
		require.Eventually(t, stopped.Load, time.Second, time.Millisecond)
	})

	t.Run("alive_session_respects_cooldown_and_keeps_worker", func(t *testing.T) {
		remoteW := &MockWorker{}
		remoteW.EXPECT().IsHealthy().Return(true)

		var nowMu sync.Mutex
		fakeNow := time.Unix(1000, 0)
		var checkCount atomic.Int32
		checkDone := make(chan struct{}, 4)

		manager := NewWorkerManager(
			func(_ context.Context, _ int64) (Worker, error) { return remoteW, nil },
			WithSessionChecker(ctx, func(_ context.Context, _ int64) (bool, error) {
				checkCount.Add(1)
				checkDone <- struct{}{}
				return true, nil
			}, 2*time.Second, time.Second),
		)
		gm := manager.(*grpcWorkerManager)
		gm.now = func() time.Time {
			nowMu.Lock()
			defer nowMu.Unlock()
			return fakeNow
		}

		_, err := manager.GetWorker(ctx, 84)
		require.NoError(t, err)

		var offlineCalled atomic.Bool
		gm.ProbeWorkerOffline(84, "d1", func(int64) { offlineCalled.Store(true) })
		<-checkDone

		// Ensure inFlight flag has cleared, then burst calls within cooldown must be suppressed.
		require.Eventually(t, func() bool {
			gm.probeMu.Lock()
			defer gm.probeMu.Unlock()
			return !gm.probes[84].inFlight
		}, time.Second, time.Millisecond)

		for i := 0; i < 10; i++ {
			gm.ProbeWorkerOffline(84, "d1", func(int64) { offlineCalled.Store(true) })
		}
		assert.Equal(t, int32(1), checkCount.Load())

		// Advance clock past cooldown -> second check runs.
		nowMu.Lock()
		fakeNow = fakeNow.Add(3 * time.Second)
		nowMu.Unlock()
		gm.ProbeWorkerOffline(84, "d1", func(int64) { offlineCalled.Store(true) })
		<-checkDone

		assert.Equal(t, int32(2), checkCount.Load())
		assert.False(t, offlineCalled.Load())
		assert.Len(t, manager.GetAllWorkers(), 1)
	})

	t.Run("transient_etcd_error_does_not_evict", func(t *testing.T) {
		remoteW := &MockWorker{}
		remoteW.EXPECT().IsHealthy().Return(true)
		done := make(chan struct{}, 1)

		manager := NewWorkerManager(
			func(_ context.Context, _ int64) (Worker, error) { return remoteW, nil },
			WithSessionChecker(ctx, func(_ context.Context, _ int64) (bool, error) {
				defer func() { done <- struct{}{} }()
				return false, errors.New("etcd timeout")
			}, time.Millisecond, time.Second),
		)
		_, err := manager.GetWorker(ctx, 84)
		require.NoError(t, err)

		gm := manager.(*grpcWorkerManager)
		var offlineCalled atomic.Bool
		gm.ProbeWorkerOffline(84, "d1", func(int64) { offlineCalled.Store(true) })
		<-done

		require.Eventually(t, func() bool {
			gm.probeMu.Lock()
			defer gm.probeMu.Unlock()
			return !gm.probes[84].inFlight
		}, time.Second, time.Millisecond)

		assert.False(t, offlineCalled.Load())
		assert.Len(t, manager.GetAllWorkers(), 1)
	})

	t.Run("confirmed_offline_notifies_later_caller_during_cooldown", func(t *testing.T) {
		remoteW := &MockWorker{}
		remoteW.EXPECT().IsHealthy().Return(true)
		var stopped atomic.Bool
		remoteW.EXPECT().Stop().Run(func() { stopped.Store(true) }).Once()

		var checkCount atomic.Int32
		manager := NewWorkerManager(
			func(_ context.Context, _ int64) (Worker, error) { return remoteW, nil },
			WithSessionChecker(ctx, func(_ context.Context, _ int64) (bool, error) {
				checkCount.Add(1)
				return false, nil
			}, 10*time.Second, time.Second),
		)
		_, err := manager.GetWorker(ctx, 84)
		require.NoError(t, err)

		gm := manager.(*grpcWorkerManager)
		d1Notified := make(chan int64, 1)
		gm.ProbeWorkerOffline(84, "d1", func(id int64) { d1Notified <- id })
		require.Equal(t, int64(84), <-d1Notified)

		var d2Notified atomic.Int64
		gm.ProbeWorkerOffline(84, "d2", func(id int64) { d2Notified.Store(id) })
		assert.Equal(t, int64(84), d2Notified.Load())
		assert.Equal(t, int32(1), checkCount.Load())
		require.Eventually(t, stopped.Load, time.Second, time.Millisecond)
	})

	t.Run("blocking_stop_does_not_block_remove_or_probe_callbacks", func(t *testing.T) {
		stopStarted := make(chan struct{})
		releaseStop := make(chan struct{})
		stopDone := make(chan struct{})
		remoteW := &MockWorker{}
		remoteW.EXPECT().IsHealthy().Return(true)
		remoteW.EXPECT().Stop().Run(func() {
			close(stopStarted)
			<-releaseStop
			close(stopDone)
		}).Once()

		manager := NewWorkerManager(
			func(_ context.Context, _ int64) (Worker, error) { return remoteW, nil },
			WithSessionChecker(ctx, func(_ context.Context, _ int64) (bool, error) {
				return false, nil
			}, time.Second, time.Second),
		)
		_, err := manager.GetWorker(ctx, 84)
		require.NoError(t, err)

		gm := manager.(*grpcWorkerManager)
		notified := make(chan int64, 1)
		gm.ProbeWorkerOffline(84, "d1", func(id int64) { notified <- id })

		// Offline callback must fire promptly even while worker.Stop() is still blocked on in-flight RPCs.
		select {
		case id := <-notified:
			assert.Equal(t, int64(84), id)
		case <-time.After(2 * time.Second):
			t.Fatal("probe callback blocked on worker.Stop()")
		}
		assert.Empty(t, manager.GetAllWorkers())
		<-stopStarted
		close(releaseStop)
		<-stopDone
	})
}
