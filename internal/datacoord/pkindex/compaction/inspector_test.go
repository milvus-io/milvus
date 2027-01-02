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
	"math"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/pkindex/gc"
	"github.com/milvus-io/milvus/internal/datacoord/pkindex/manifest"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func fourL0() *pkindexpb.Manifest {
	return &pkindexpb.Manifest{
		CollectionId: 1, IndexId: 2, Vchannel: "v", Version: 4, SstBasePath: "base",
		Ssts: []*pkindexpb.SSTRef{ref(4, 0, 1), ref(3, 0, 1), ref(2, 0, 1), ref(1, 0, 1)},
	}
}

func newTestInspector(t *testing.T, cfg Config, committer *fakeCommitter, sched *task.MockGlobalScheduler) *Inspector {
	t.Helper()
	return New(context.Background(), func() Config { return cfg }, (&fakeAlloc{next: 100}).AllocN, committer, sched, nil)
}

func TestInspectorPlansOnceAndProtectsOutputs(t *testing.T) {
	committer := &fakeCommitter{current: fourL0()}
	sched := task.NewMockGlobalScheduler(t)
	insp := newTestInspector(t, testConfig(), committer, sched)

	var enqueued *Task
	sched.EXPECT().Enqueue(mock.Anything).Run(func(tk task.Task) { enqueued = tk.(*Task) }).Once()
	now := time.Now()
	insp.ManifestChanged(context.Background(), fourL0())
	insp.inspect(now)
	require.NotNil(t, enqueued)
	require.Equal(t, ruleL0, enqueued.rule)
	require.EqualValues(t, 100, enqueued.taskID)
	require.EqualValues(t, 101, enqueued.sortedRunID)
	require.Equal(t, 1, insp.table.len())

	// the vchannel is busy: no second task, even after another change
	insp.ManifestChanged(context.Background(), fourL0())
	insp.inspect(now.Add(time.Second))

	// the outputs are protected once dispatched
	ids, err := insp.InFlightOutputs(context.Background(), 1, 2, "v")
	require.NoError(t, err)
	require.Equal(t, gc.OutputRange{}, ids)
	enqueued.setOutputRange(500, 502)
	ids, err = insp.InFlightOutputs(context.Background(), 1, 2, "v")
	require.NoError(t, err)
	require.Equal(t, gc.OutputRange{Begin: 500, End: 502}, ids)

	// after it ends, the vchannel is planned again
	enqueued.mu.Lock()
	enqueued.state = taskcommon.Finished
	enqueued.mu.Unlock()
	insp.onTerminal(enqueued)
	require.Zero(t, insp.table.len())
	ids, err = insp.InFlightOutputs(context.Background(), 1, 2, "v")
	require.NoError(t, err)
	require.Equal(t, gc.OutputRange{}, ids)
	sched.EXPECT().Enqueue(mock.Anything).Once()
	insp.inspect(now.Add(2 * time.Second))
}

func TestInspectorCooldownAfterFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		committer := &fakeCommitter{current: fourL0()}
		sched := task.NewMockGlobalScheduler(t)
		cfg := testConfig()
		insp := newTestInspector(t, cfg, committer, sched)

		var tk *Task
		sched.EXPECT().Enqueue(mock.Anything).Run(func(x task.Task) { tk = x.(*Task) }).Once()
		now := time.Now()
		insp.ManifestChanged(context.Background(), fourL0())
		insp.inspect(now)
		tk.mu.Lock()
		tk.state = taskcommon.Failed
		tk.mu.Unlock()
		insp.onTerminal(tk)

		require.Equal(t, now.Add(600*time.Second), insp.cooldown[tk.target])
		time.Sleep(failureCooldown - time.Nanosecond)
		insp.inspect(time.Now()) // still cooling down
		time.Sleep(time.Nanosecond)
		sched.EXPECT().Enqueue(mock.Anything).Once()
		insp.inspect(time.Now())
	})
}

func TestInspectorHonorsMaxConcurrentAndOrdersByScore(t *testing.T) {
	cfg := testConfig()
	cfg.MaxConcurrent = 1
	// "w" has five L0 tables (score 1.25), "v" four (score 1.0): "w" goes first
	w := fourL0()
	w.Vchannel = "w"
	w.Ssts = append([]*pkindexpb.SSTRef{ref(5, 0, 1)}, w.Ssts...)
	w.Version = 5
	committer := &fakeCommitter{}
	committer.byTarget = map[manifest.Target]*pkindexpb.Manifest{
		{CollectionID: 1, IndexID: 2, VChannel: "v"}: fourL0(),
		{CollectionID: 1, IndexID: 2, VChannel: "w"}: w,
	}
	sched := task.NewMockGlobalScheduler(t)
	insp := newTestInspector(t, cfg, committer, sched)
	var tk *Task
	sched.EXPECT().Enqueue(mock.Anything).Run(func(x task.Task) { tk = x.(*Task) }).Once()
	insp.ManifestChanged(context.Background(), fourL0())
	insp.ManifestChanged(context.Background(), w)
	insp.inspect(time.Now())
	require.Equal(t, 1, insp.table.len())
	require.Equal(t, "w", tk.target.VChannel)
	// "v" stays dirty and is launched once a slot frees up
	tk.mu.Lock()
	tk.state = taskcommon.Finished
	tk.mu.Unlock()
	insp.onTerminal(tk)
	// the commit of "w" would report its new manifest to the observer
	merged := fourL0()
	merged.Vchannel = "w"
	merged.Version = 6
	merged.Ssts = merged.Ssts[:1]
	committer.byTarget[manifest.Target{CollectionID: 1, IndexID: 2, VChannel: "w"}] = merged
	insp.ManifestChanged(context.Background(), merged)
	sched.EXPECT().Enqueue(mock.Anything).Run(func(x task.Task) { tk = x.(*Task) }).Once()
	insp.inspect(time.Now())
	require.Equal(t, "v", tk.target.VChannel)
}

func TestInspectorIgnoresStaleAndForgetsGone(t *testing.T) {
	committer := &fakeCommitter{current: fourL0()}
	sched := task.NewMockGlobalScheduler(t)
	insp := newTestInspector(t, testConfig(), committer, sched)
	target := manifest.Target{CollectionID: 1, IndexID: 2, VChannel: "v"}

	insp.ManifestChanged(context.Background(), fourL0())
	old := fourL0()
	old.Version = 3
	old.Ssts = old.Ssts[:1]
	insp.ManifestChanged(context.Background(), old)
	require.EqualValues(t, 4, insp.summaries[target].version)

	// nothing to do: the vchannel is no longer dirty
	quiet := fourL0()
	quiet.Version = 5
	quiet.Ssts = quiet.Ssts[:1]
	insp.ManifestChanged(context.Background(), quiet)
	insp.inspect(time.Now())
	_, dirty := insp.dirty[target]
	require.False(t, dirty)

	// the manifest disappeared between the change and the inspection
	again := fourL0()
	again.Version = 6 // newer than the quiet summary, so it is recorded and marked
	insp.ManifestChanged(context.Background(), again)
	committer.current = nil
	insp.inspect(time.Now())
	_, known := insp.summaries[target]
	require.False(t, known)
}

func TestInspectorStartAndClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig()
		committer := &fakeCommitter{current: fourL0()}
		sched := task.NewMockGlobalScheduler(t)
		insp := newTestInspector(t, cfg, committer, sched)
		done := make(chan struct{})
		sched.EXPECT().Enqueue(mock.Anything).Run(func(task.Task) { close(done) }).Once()
		insp.Start()
		defer insp.Close()
		insp.ManifestChanged(context.Background(), fourL0())
		synctest.Wait() // Ensure Start has installed its ticker.
		time.Sleep(inspectInterval - time.Nanosecond)
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("the inspector planned before its first tick")
		default:
		}
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Fatal("the inspector did not plan")
		}
	})
}

func TestInspectorKeepsDirtyMarkOfNewerSummary(t *testing.T) {
	// Current is behind a commit that was reported meanwhile: the mark stays.
	committer := &fakeCommitter{}
	sched := task.NewMockGlobalScheduler(t)
	insp := newTestInspector(t, testConfig(), committer, sched)
	target := manifest.Target{CollectionID: 1, IndexID: 2, VChannel: "v"}
	newer := fourL0()
	newer.Version = 5
	insp.ManifestChanged(context.Background(), newer)
	stale := fourL0()
	stale.Version = 4
	stale.Ssts = stale.Ssts[:1]
	committer.current = stale
	insp.inspect(time.Now())
	_, dirty := insp.dirty[target]
	require.True(t, dirty)
	require.EqualValues(t, 5, insp.summaries[target].version)
	committer.current = newer
	sched.EXPECT().Enqueue(mock.Anything).Once()
	insp.inspect(time.Now().Add(inspectInterval))
	require.Equal(t, 1, insp.table.len())
}

func TestInspectorRefreshesManagerBehindObservedManifest(t *testing.T) {
	ctx := context.Background()
	meta, store := manifest.NewFakeMetaStore(), manifest.NewFakeObjectStore()
	meta.AssignPChannel("p", 1)
	mgr := manifest.New(meta, store, "files")
	_, err := mgr.CommitFlush(ctx, &pkindexpb.CommitFlushRequest{
		CollectionId: 1, Vchannel: "p_1v0", PchannelTerm: 1, CheckpointTimeTick: 1,
		AddSsts: []*pkindexpb.SSTRef{ref(3, 0, 1), ref(2, 0, 1), ref(1, 0, 1)},
	})
	require.NoError(t, err)
	// Another coordinator commits after this manager has cached a version
	// below the L0 threshold. GC observes the new version independently.
	other := manifest.New(meta, store, "files")
	newer, err := other.CommitFlush(ctx, &pkindexpb.CommitFlushRequest{
		CollectionId: 1, Vchannel: "p_1v0", PchannelTerm: 1, CheckpointTimeTick: 2,
		AddSsts: []*pkindexpb.SSTRef{ref(4, 0, 1)},
	})
	require.NoError(t, err)
	sched := task.NewMockGlobalScheduler(t)
	cfg := testConfig()
	insp := New(ctx, func() Config { return cfg }, (&fakeAlloc{next: 100}).AllocN, mgr, sched, nil)
	var planned *Task
	sched.EXPECT().Enqueue(mock.Anything).Run(func(tk task.Task) { planned = tk.(*Task) }).Once()
	insp.ManifestChanged(ctx, newer)
	insp.inspect(time.Now())
	require.NotNil(t, planned, "a retained dirty mark alone does not make progress")
	require.Equal(t, newer.GetVersion(), planned.baseVersion)
	require.Len(t, planned.inputs, 4)
}

type stalledManifestStore struct {
	*manifest.FakeObjectStore
	stallRead    bool
	writeEntered chan struct{}
}

func (s *stalledManifestStore) Read(ctx context.Context, key string) ([]byte, error) {
	if s.stallRead && strings.Contains(key, "/p_1v0/") {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return s.FakeObjectStore.Read(ctx, key)
}

func (s *stalledManifestStore) Write(ctx context.Context, key string, body []byte) error {
	if s.writeEntered != nil && strings.Contains(key, "/p_1v0/") {
		close(s.writeEntered)
		<-ctx.Done()
		return ctx.Err()
	}
	return s.FakeObjectStore.Write(ctx, key, body)
}

func TestInspectorContinuesPastStalledManifest(t *testing.T) {
	for _, mode := range []string{"body read", "lock held by flush"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				meta := manifest.NewFakeMetaStore()
				meta.AssignPChannel("p", 1)
				store := &stalledManifestStore{FakeObjectStore: manifest.NewFakeObjectStore()}
				mgr := manifest.New(meta, store, "files")
				var manifests []*pkindexpb.Manifest
				for n, channel := range []string{"p_1v0", "p_2v0"} {
					id := int64(n * 4)
					m, err := mgr.CommitFlush(ctx, &pkindexpb.CommitFlushRequest{
						CollectionId: 1, IndexId: 2, Vchannel: channel, PchannelTerm: 1, CheckpointTimeTick: 1,
						AddSsts: []*pkindexpb.SSTRef{ref(id+4, 0, 1), ref(id+3, 0, 1), ref(id+2, 0, 1), ref(id+1, 0, 1)},
					})
					require.NoError(t, err)
					manifests = append(manifests, m)
				}
				if mode == "body read" {
					store.stallRead = true
					mgr = manifest.New(meta, store, "files") // cold cache
				} else {
					store.writeEntered = make(chan struct{})
					flushDone := make(chan struct{})
					go func() {
						defer close(flushDone)
						_, _ = mgr.CommitFlush(ctx, &pkindexpb.CommitFlushRequest{
							CollectionId: 1, IndexId: 2, Vchannel: "p_1v0", PchannelTerm: 1, CheckpointTimeTick: 2,
							AddSsts: []*pkindexpb.SSTRef{ref(9, 0, 1)},
						})
					}()
					defer func() { cancel(); <-flushDone }()
					<-store.writeEntered
				}
				sched := task.NewMockGlobalScheduler(t)
				cfg := testConfig()
				insp := New(ctx, func() Config { return cfg }, (&fakeAlloc{next: 100}).AllocN, mgr, sched, nil)
				now := time.Now()
				insp.observe(manifests[0], now)
				insp.observe(manifests[1], now.Add(time.Second)) // same score, first channel runs first
				var queued *Task
				sched.EXPECT().Enqueue(mock.Anything).Run(func(tk task.Task) { queued = tk.(*Task) }).Once()
				done := make(chan struct{})
				go func() { insp.inspect(now); close(done) }()
				select {
				case <-done:
				case <-time.After(2 * manifestLookupTimeout):
					cancel()
					<-done
					t.Fatal("one manifest stalled planning for the other channel")
				}
				if mode == "body read" {
					require.Equal(t, manifestLookupTimeout, time.Since(now))
				} else {
					require.Zero(t, time.Since(now), "lock contention must return immediately")
				}
				require.NotNil(t, queued)
				require.Equal(t, "p_2v0", queued.target.VChannel)
				target := manifest.Target{CollectionID: 1, IndexID: 2, VChannel: "p_1v0"}
				require.Contains(t, insp.dirty, target)
				require.Equal(t, now.Add(failureCooldown), insp.cooldown[target])
				if mode == "body read" {
					readCtx, stop := context.WithCancel(ctx)
					stop()
					_, err := mgr.Current(readCtx, target, 1)
					require.True(t, errors.Is(err, pkindex.ErrUnavailable))
					require.ErrorIs(t, err, context.Canceled)
				}
			})
		})
	}
}

func TestInspectorLaunchFailures(t *testing.T) {
	target := manifest.Target{CollectionID: 1, IndexID: 2, VChannel: "v"}
	cfg := testConfig()

	t.Run("current fails", func(t *testing.T) {
		committer := &fakeCommitter{currentErr: errors.New("store down")}
		insp := newTestInspector(t, cfg, committer, task.NewMockGlobalScheduler(t))
		now := time.Now()
		insp.ManifestChanged(context.Background(), fourL0())
		insp.inspect(now)
		_, dirty := insp.dirty[target]
		require.True(t, dirty)
		require.Equal(t, now.Add(failureCooldown), insp.cooldown[target])
	})
	t.Run("nothing to plan", func(t *testing.T) {
		quiet := fourL0()
		quiet.Ssts = quiet.Ssts[:1]
		committer := &fakeCommitter{current: quiet}
		insp := newTestInspector(t, cfg, committer, task.NewMockGlobalScheduler(t))
		// the cached summary is out of date: it scores, the manifest does not plan
		insp.ManifestChanged(context.Background(), fourL0())
		insp.inspect(time.Now())
		_, dirty := insp.dirty[target]
		require.False(t, dirty)
	})
	t.Run("alloc fails", func(t *testing.T) {
		committer := &fakeCommitter{current: fourL0()}
		insp := New(context.Background(), func() Config { return cfg }, (&fakeAlloc{err: errors.New("alloc")}).AllocN, committer, task.NewMockGlobalScheduler(t), nil)
		insp.ManifestChanged(context.Background(), fourL0())
		insp.inspect(time.Now())
		_, dirty := insp.dirty[target]
		require.True(t, dirty)
		require.Zero(t, insp.table.len())
	})
}

func TestInspectorCloseCancelsIDAllocation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig()
		sched := task.NewMockGlobalScheduler(t)
		first, second := fourL0(), fourL0()
		second.Vchannel = "other"
		committer := &fakeCommitter{byTarget: map[manifest.Target]*pkindexpb.Manifest{
			{CollectionID: 1, IndexID: 2, VChannel: "v"}:     first,
			{CollectionID: 1, IndexID: 2, VChannel: "other"}: second,
		}}
		entered := make(chan struct{})
		calls := 0
		insp := New(context.Background(), func() Config { return cfg }, func(ctx context.Context, _ int64) (int64, int64, error) {
			calls++
			close(entered)
			<-ctx.Done()
			return 0, 0, ctx.Err()
		}, committer, sched, nil)
		insp.ManifestChanged(context.Background(), first)
		insp.ManifestChanged(context.Background(), second)
		insp.Start()
		<-entered // Advances virtual time to the first inspection.
		start := time.Now()
		insp.Close()
		require.Zero(t, time.Since(start), "shutdown must cancel allocation without another timeout")
		require.Equal(t, 1, calls, "do not allocate for the remaining candidates after cancellation")
		require.Zero(t, insp.table.len())
	})
}

func TestInspectorDoesNotEnqueueAfterAllocationCancellation(t *testing.T) {
	sched := task.NewMockGlobalScheduler(t)
	cfg := testConfig()
	var insp *Inspector
	insp = New(context.Background(), func() Config { return cfg }, func(context.Context, int64) (int64, int64, error) {
		insp.cancel() // Allocation may succeed concurrently with Close.
		return 100, 102, nil
	}, &fakeCommitter{current: fourL0()}, sched, nil)
	insp.ManifestChanged(context.Background(), fourL0())
	insp.inspect(time.Now())
	require.Zero(t, insp.table.len())
}

func TestOversizedReservationReleasesCapacityAndReplans(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		paramtable.Init()
		cfg := testConfig()
		cfg.TargetFileSize = 1 // Normalized to the hardcoded minimum.
		cfg.MaxInputBytes = math.MaxInt64
		cfg.MaxConcurrent = 1
		m := fourL0()
		for _, s := range m.Ssts {
			s.Size = (1 << 29) * minTargetFileSize
		}
		sched := task.NewMockGlobalScheduler(t)
		var queued []*Task
		sched.EXPECT().Enqueue(mock.Anything).Run(func(tk task.Task) { queued = append(queued, tk.(*Task)) }).Twice()
		allocCalls := 0
		alloc := &fakeAlloc{next: 100}
		insp := New(context.Background(), func() Config { return cfg }, func(ctx context.Context, n int64) (int64, int64, error) {
			allocCalls++
			require.LessOrEqual(t, n, int64(math.MaxUint32), "oversized reservation must fail before allocation")
			return alloc.AllocN(ctx, n)
		}, &fakeCommitter{current: m}, sched, nil)
		insp.ManifestChanged(context.Background(), m)
		insp.inspect(time.Now())
		require.Len(t, queued, 1)
		require.Equal(t, minTargetFileSize, queued[0].cfg.TargetFileSize)
		cluster := session.NewMockCluster(t)
		queued[0].CreateTaskOnWorker(1, cluster, taskcommon.Resource{})
		require.Equal(t, taskcommon.Failed, queued[0].GetTaskState())
		require.Contains(t, queued[0].reason, "output ID reservation exceeds")
		require.Equal(t, 1, allocCalls)
		require.Zero(t, insp.table.len())
		require.Contains(t, insp.dirty, queued[0].target)
		cfg.TargetFileSize = 128 << 20
		time.Sleep(failureCooldown)
		insp.inspect(time.Now())
		require.Len(t, queued, 2)
		cluster.EXPECT().CreatePKIndexCompaction(int64(1), mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()
		queued[1].CreateTaskOnWorker(1, cluster, taskcommon.Resource{})
		require.Equal(t, taskcommon.InProgress, queued[1].GetTaskState())
		require.Equal(t, int64(128<<20), queued[1].cfg.TargetFileSize)
	})
}

func TestInspectorEvaluatesLockFreeAndPreservesNewerDirty(t *testing.T) {
	cfg := testConfig()
	sched := task.NewMockGlobalScheduler(t)
	insp := newTestInspector(t, cfg, &fakeCommitter{}, sched)

	// Two non-eligible vchannels: one receives a newer manifest during evaluate,
	// the other stays at the snapshotted version and should be cleared.
	mChanged := &pkindexpb.Manifest{CollectionId: 1, IndexId: 2, Vchannel: "v_changed", Version: 1, SstBasePath: "base", Ssts: []*pkindexpb.SSTRef{ref(1, 0, 1)}}
	mStable := &pkindexpb.Manifest{CollectionId: 1, IndexId: 2, Vchannel: "v_stable", Version: 1, SstBasePath: "base", Ssts: []*pkindexpb.SSTRef{ref(2, 0, 1)}}
	insp.ManifestChanged(context.Background(), mChanged)
	insp.ManifestChanged(context.Background(), mStable)

	inEval := make(chan struct{})
	releaseEval := make(chan struct{})
	paused := false
	var origEval func([]group, Config) (choice, bool)
	patch := mockey.Mock(evaluate).To(func(gs []group, c Config) (choice, bool) {
		if !paused {
			paused = true
			close(inEval)
			<-releaseEval
		}
		return origEval(gs, c)
	}).Origin(&origEval).Build()
	defer patch.UnPatch()

	done := make(chan struct{})
	go func() {
		defer close(done)
		insp.inspect(time.Now())
	}()

	<-inEval
	// ManifestChanged must not block while evaluate runs.
	changedDone := make(chan struct{})
	go func() {
		defer close(changedDone)
		insp.ManifestChanged(context.Background(), &pkindexpb.Manifest{
			CollectionId: 1, IndexId: 2, Vchannel: "v_changed", Version: 2, SstBasePath: "base",
			Ssts: []*pkindexpb.SSTRef{ref(3, 0, 1), ref(1, 0, 1)},
		})
	}()
	select {
	case <-changedDone:
	case <-time.After(time.Second):
		close(releaseEval)
		t.Fatal("ManifestChanged blocked while Inspector.inspect was evaluating")
	}

	close(releaseEval)
	<-done

	require.Contains(t, insp.dirty, manifest.Target{CollectionID: 1, IndexID: 2, VChannel: "v_changed"}, "newer manifest version must stay dirty")
	require.NotContains(t, insp.dirty, manifest.Target{CollectionID: 1, IndexID: 2, VChannel: "v_stable"}, "unchanged non-eligible vchannel must be cleared")
}

func TestInspectorShortCircuitsWhenAtMaxConcurrent(t *testing.T) {
	cfg := testConfig()
	cfg.MaxConcurrent = 1
	sched := task.NewMockGlobalScheduler(t)
	m1 := fourL0()
	m1.Vchannel = "v1"
	m2 := fourL0()
	m2.Vchannel = "v2"
	committer := &fakeCommitter{byTarget: map[manifest.Target]*pkindexpb.Manifest{
		{CollectionID: 1, IndexID: 2, VChannel: "v1"}: m1,
		{CollectionID: 1, IndexID: 2, VChannel: "v2"}: m2,
	}}
	insp := newTestInspector(t, cfg, committer, sched)
	sched.EXPECT().Enqueue(mock.Anything).Once()

	insp.ManifestChanged(context.Background(), m1)
	insp.inspect(time.Now())
	require.Equal(t, 1, insp.table.len())

	// At MaxConcurrent, inspect must short-circuit without calling evaluate.
	evalCalls := 0
	var origEval func([]group, Config) (choice, bool)
	patch := mockey.Mock(evaluate).To(func(gs []group, c Config) (choice, bool) {
		evalCalls++
		return origEval(gs, c)
	}).Origin(&origEval).Build()
	defer patch.UnPatch()

	insp.ManifestChanged(context.Background(), m2)
	insp.inspect(time.Now())
	require.Zero(t, evalCalls, "inspect must skip evaluation when free capacity is zero")
	require.Contains(t, insp.dirty, manifest.Target{CollectionID: 1, IndexID: 2, VChannel: "v2"})
}

func TestInspectorManifestDropped(t *testing.T) {
	target := manifest.Target{CollectionID: 1, IndexID: 2, VChannel: "v"}
	cfg := testConfig()
	committer := &fakeCommitter{currentErr: errors.New("store down")}
	insp := newTestInspector(t, cfg, committer, task.NewMockGlobalScheduler(t))
	now := time.Now()
	insp.ManifestChanged(context.Background(), fourL0())
	insp.inspect(now)
	require.Contains(t, insp.summaries, target)
	require.Contains(t, insp.dirty, target)
	require.Contains(t, insp.cooldown, target)

	insp.ManifestDropped(context.Background(), target)
	require.NotContains(t, insp.summaries, target)
	require.NotContains(t, insp.dirty, target)
	require.NotContains(t, insp.cooldown, target)

	// An in-flight compaction task reaching terminal state after ManifestDropped
	// must not re-populate dirty or cooldown for the dropped target.
	droppedTask := &Task{
		plan:   plan{target: target, rule: ruleL0},
		taskID: 99,
		state:  taskcommon.Failed,
	}
	insp.onTerminal(droppedTask)
	require.NotContains(t, insp.dirty, target)
	require.NotContains(t, insp.cooldown, target)
}

func TestInspectorManifestDroppedCancelsQueuedInitTask(t *testing.T) {
	paramtable.Init()
	target := manifest.Target{CollectionID: 1, IndexID: 2, VChannel: "v"}
	cfg := testConfig()
	sched := task.NewMockGlobalScheduler(t)
	var planned *Task
	sched.EXPECT().Enqueue(mock.Anything).Run(func(tk task.Task) { planned = tk.(*Task) }).Once()

	insp := newTestInspector(t, cfg, &fakeCommitter{current: fourL0()}, sched)
	insp.ManifestChanged(context.Background(), fourL0())
	insp.inspect(time.Now())
	require.NotNil(t, planned)
	require.Equal(t, 1, insp.table.len())
	require.Equal(t, taskcommon.Init, planned.GetTaskState())

	// Dropping the manifest while the task is still in Init must transition the
	// task to Failed immediately and free its MaxConcurrent table slot.
	insp.ManifestDropped(context.Background(), target)
	require.Equal(t, taskcommon.Failed, planned.GetTaskState())
	require.Zero(t, insp.table.len())
	require.NotContains(t, insp.dirty, target)
	require.NotContains(t, insp.cooldown, target)
}

func TestInspectorKeyUnavailableReleasesSlotForHealthyDB(t *testing.T) {
	paramtable.Init()
	cfg := testConfig()
	cfg.MaxConcurrent = 1
	revokedManifest := fourL0() // collection 1, vchannel "v"
	healthyManifest := &pkindexpb.Manifest{
		CollectionId: 2, IndexId: 3, Vchannel: "v-healthy", Version: 4, SstBasePath: "sst/2/3/v-healthy",
		Ssts: []*pkindexpb.SSTRef{ref(1, 0, 100), ref(2, 0, 100), ref(3, 0, 100), ref(4, 0, 100)},
	}
	committer := &fakeCommitter{
		byTarget: map[manifest.Target]*pkindexpb.Manifest{
			{CollectionID: 1, IndexID: 2, VChannel: "v"}:         revokedManifest,
			{CollectionID: 2, IndexID: 3, VChannel: "v-healthy"}: healthyManifest,
		},
	}
	sched := task.NewMockGlobalScheduler(t)
	var enqueued []*Task
	sched.EXPECT().Enqueue(mock.Anything).Run(func(tk task.Task) { enqueued = append(enqueued, tk.(*Task)) }).Times(2)

	provider := func(_ context.Context, collectionID int64) (int64, []*commonpb.KeyValuePair, error) {
		if collectionID == 1 {
			return 0, nil, errors.New("kms key revoked")
		}
		return 0, nil, nil
	}
	insp := New(context.Background(), func() Config { return cfg }, (&fakeAlloc{next: 100}).AllocN, committer, sched, provider)
	now := time.Now()
	insp.ManifestChanged(context.Background(), revokedManifest)
	insp.inspect(now)
	require.Len(t, enqueued, 1)
	require.Equal(t, 1, insp.table.len())

	// Queue healthy DB while the single MaxConcurrent slot is held by the revoked DB.
	insp.ManifestChanged(context.Background(), healthyManifest)
	insp.inspect(now.Add(time.Second))
	require.Len(t, enqueued, 1, "healthy DB waits while slot is held")

	// On the first failed dispatch attempt, the revoked task fails immediately
	// with keyUnavailableCooldown and releases the slot so healthy DB runs.
	cluster := session.NewMockCluster(t)
	enqueued[0].CreateTaskOnWorker(5, cluster, taskcommon.Resource{})
	require.Equal(t, taskcommon.Failed, enqueued[0].GetTaskState())
	require.Zero(t, insp.table.len())
	cd, ok := insp.cooldown[manifest.Target{CollectionID: 1, IndexID: 2, VChannel: "v"}]
	require.True(t, ok)
	require.Less(t, time.Until(cd), failureCooldown/2, "key-unavailable failure must use short cooldown")

	insp.inspect(now.Add(2 * time.Second))
	require.Len(t, enqueued, 2, "healthy DB must be scheduled once revoked task releases slot")
	require.EqualValues(t, 2, enqueued[1].target.CollectionID)
}
