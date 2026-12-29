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

package pkindex

import (
	"context"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/pkindex/engine"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestHandoverMetricsOnSuccessAndFailure(t *testing.T) {
	nodeID := paramtable.GetStringNodeID()

	env := newTestEnv(t, syncScheduler{})
	ch := env.channel(0)
	idx := env.add(ch, "v0")

	// 1. Trigger a retryable commit failure.
	beforeRetry := testutil.ToFloat64(metrics.StreamingNodePKIndexHandoverFailuresTotal.WithLabelValues(nodeID, "commit", "retryable"))
	beforeUploads := testutil.ToFloat64(metrics.StreamingNodePKIndexHandoverUploadedSSTsTotal.WithLabelValues(nodeID))
	beforeBytes := testutil.ToFloat64(metrics.StreamingNodePKIndexHandoverUploadedBytesTotal.WithLabelValues(nodeID))
	env.client.set(func(c *fakeCommitter) { c.commitErrs = []error{merr.WrapErrServiceUnavailable("down")} })
	insert(t, ch, idx, 10, 1, 2)
	ch.ObserveTimeTick(tsAt(time.Minute), WALTailSnapshot{CompletedTimeTick: tsAt(time.Minute)})
	ch.step(farFuture)

	assert.Equal(t, beforeRetry+1, testutil.ToFloat64(metrics.StreamingNodePKIndexHandoverFailuresTotal.WithLabelValues(nodeID, "commit", "retryable")))
	assert.Greater(t, testutil.ToFloat64(metrics.StreamingNodePKIndexHandoverUploadedSSTsTotal.WithLabelValues(nodeID)), beforeUploads)
	assert.Greater(t, testutil.ToFloat64(metrics.StreamingNodePKIndexHandoverUploadedBytesTotal.WithLabelValues(nodeID)), beforeBytes)

	// Gauges reflect dirty index, pending handover, frozen generation, and staged disk bytes.
	assert.Equal(t, float64(1), testutil.ToFloat64(metrics.StreamingNodePKIndexDirtyIndexes.WithLabelValues(nodeID, ch.info.Name)))
	assert.Equal(t, float64(1), testutil.ToFloat64(metrics.StreamingNodePKIndexPendingHandovers.WithLabelValues(nodeID, ch.info.Name)))
	assert.Equal(t, float64(1), testutil.ToFloat64(metrics.StreamingNodePKIndexFrozenGenerations.WithLabelValues(nodeID, ch.info.Name)))
	require.Positive(t, idx.eng.Stats().StagedBytes, "failed commit leaves staged SSTs on disk")
	assert.GreaterOrEqual(t, testutil.ToFloat64(metrics.StreamingNodePKIndexLocalDiskBytes.WithLabelValues(nodeID, ch.info.Name)), float64(idx.eng.Stats().StagedBytes))
	// Before the first commit (lastAcked == 0), checkpoint lag must stay 0 rather than reporting a 1970 epoch delta.
	assert.Zero(t, testutil.ToFloat64(metrics.StreamingNodePKIndexCheckpointLagSeconds.WithLabelValues(nodeID, ch.info.Name)))

	// 2. Retry succeeds via pending trigger and clears backlog gauges.
	beforePendingOK := testutil.ToFloat64(metrics.StreamingNodePKIndexHandoverTotal.WithLabelValues(nodeID, "pending"))
	ch.step(farFuture)
	assert.Equal(t, beforePendingOK+1, testutil.ToFloat64(metrics.StreamingNodePKIndexHandoverTotal.WithLabelValues(nodeID, "pending")))
	assert.Zero(t, testutil.ToFloat64(metrics.StreamingNodePKIndexDirtyIndexes.WithLabelValues(nodeID, ch.info.Name)))
	assert.Zero(t, testutil.ToFloat64(metrics.StreamingNodePKIndexPendingHandovers.WithLabelValues(nodeID, ch.info.Name)))
	assert.Zero(t, testutil.ToFloat64(metrics.StreamingNodePKIndexFrozenGenerations.WithLabelValues(nodeID, ch.info.Name)))
	assert.Zero(t, testutil.ToFloat64(metrics.StreamingNodePKIndexActiveBytes.WithLabelValues(nodeID, ch.info.Name)))

	// 3. After a committed checkpoint exists, a new uncommitted write reports checkpoint lag and stall.
	env.setParams(func(p *Params) { p.ActiveBytes = math.MaxUint64 })
	insert(t, ch, idx, 20, 3)
	ch.ObserveTimeTick(tsAt(2*time.Minute), WALTailSnapshot{CompletedTimeTick: tsAt(2 * time.Minute)})
	ch.ObserveTimeTick(tsAt(5*time.Minute), WALTailSnapshot{CompletedTimeTick: tsAt(5 * time.Minute)})
	assert.InDelta(t, (3 * time.Minute).Seconds(), testutil.ToFloat64(metrics.StreamingNodePKIndexCheckpointStallSeconds.WithLabelValues(nodeID, ch.info.Name)), 1.0)
	assert.InDelta(t, (4 * time.Minute).Seconds(), testutil.ToFloat64(metrics.StreamingNodePKIndexCheckpointLagSeconds.WithLabelValues(nodeID, ch.info.Name)), 1.0)
	assert.Greater(t, testutil.ToFloat64(metrics.StreamingNodePKIndexActiveBytes.WithLabelValues(nodeID, ch.info.Name)), float64(0))

	// 4. Fenced commit error is counted under reason="fenced" without calling OnFatal,
	// and a fatal commit error is counted under reason="fatal" and calls OnFatal.
	beforeFenced := testutil.ToFloat64(metrics.StreamingNodePKIndexHandoverFailuresTotal.WithLabelValues(nodeID, "commit", "fenced"))
	env.client.set(func(c *fakeCommitter) { c.commitErrs = []error{errors.Wrap(ErrFenced, "v0")} })
	ch.RequestFlush("v0", tsAt(5*time.Minute))
	ch.step(farFuture)
	assert.Empty(t, env.fatalList(), "fenced commit must not trigger OnFatal")
	assert.Equal(t, beforeFenced+1, testutil.ToFloat64(metrics.StreamingNodePKIndexHandoverFailuresTotal.WithLabelValues(nodeID, "commit", "fenced")))

	idx2 := env.add(ch, "v1")
	insert(t, ch, idx2, 30, 4)
	ch.ObserveTimeTick(tsAt(6*time.Minute), WALTailSnapshot{CompletedTimeTick: tsAt(6 * time.Minute)})
	beforeFatal := testutil.ToFloat64(metrics.StreamingNodePKIndexHandoverFailuresTotal.WithLabelValues(nodeID, "commit", "fatal"))
	env.client.set(func(c *fakeCommitter) { c.commitErrs = []error{errors.Wrap(ErrRejected, "v1")} })
	ch.RequestFlush("v1", tsAt(6*time.Minute))
	ch.step(farFuture)
	require.True(t, errors.Is(env.waitFatal(), ErrRejected))
	assert.Equal(t, beforeFatal+1, testutil.ToFloat64(metrics.StreamingNodePKIndexHandoverFailuresTotal.WithLabelValues(nodeID, "commit", "fatal")))

	// 5. Close removes the per-pchannel gauge label series.
	ch.Close()
	assert.False(t, metrics.StreamingNodePKIndexDirtyIndexes.DeleteLabelValues(nodeID, ch.info.Name))
	assert.False(t, metrics.StreamingNodePKIndexPendingHandovers.DeleteLabelValues(nodeID, ch.info.Name))
	assert.False(t, metrics.StreamingNodePKIndexFrozenGenerations.DeleteLabelValues(nodeID, ch.info.Name))
	assert.False(t, metrics.StreamingNodePKIndexActiveBytes.DeleteLabelValues(nodeID, ch.info.Name))
	assert.False(t, metrics.StreamingNodePKIndexActiveL0Files.DeleteLabelValues(nodeID, ch.info.Name))
	assert.False(t, metrics.StreamingNodePKIndexCommittedRuns.DeleteLabelValues(nodeID, ch.info.Name))
	assert.False(t, metrics.StreamingNodePKIndexLocalDiskBytes.DeleteLabelValues(nodeID, ch.info.Name))
	assert.False(t, metrics.StreamingNodePKIndexCheckpointStallSeconds.DeleteLabelValues(nodeID, ch.info.Name))
	assert.False(t, metrics.StreamingNodePKIndexCheckpointLagSeconds.DeleteLabelValues(nodeID, ch.info.Name))
}

func TestPKIndexStorageAndCacheMetrics(t *testing.T) {
	nodeID := paramtable.GetStringNodeID()

	env := newTestEnv(t, syncScheduler{})
	env.setParams(func(p *Params) {
		p.MemTableSize = 4 << 10
		p.ActiveBytes = math.MaxUint64
	})
	ch := env.channel(0)
	idx := env.add(ch, "v0")

	hitsBefore := testutil.ToFloat64(metrics.StreamingNodePKIndexBlockCacheHitsTotal.WithLabelValues(nodeID))
	missesBefore := testutil.ToFloat64(metrics.StreamingNodePKIndexBlockCacheMissesTotal.WithLabelValues(nodeID))

	// 1. Flush active-layer L0 SSTs and verify active_l0_files & local_disk_bytes.
	var nextPK int64 = 1
	require.Eventually(t, func() bool {
		batch := make([]int64, 400)
		for i := range batch {
			batch[i] = nextPK
			nextPK++
		}
		insert(t, ch, idx, 10, batch...)
		return idx.activeL0Files() >= 2
	}, waitTimeout, time.Millisecond)

	ch.ObserveTimeTick(tsAt(time.Minute), WALTailSnapshot{})
	assert.GreaterOrEqual(t, testutil.ToFloat64(metrics.StreamingNodePKIndexActiveL0Files.WithLabelValues(nodeID, ch.info.Name)), float64(2))
	assert.Zero(t, testutil.ToFloat64(metrics.StreamingNodePKIndexCommittedRuns.WithLabelValues(nodeID, ch.info.Name)))
	assert.Greater(t, testutil.ToFloat64(metrics.StreamingNodePKIndexLocalDiskBytes.WithLabelValues(nodeID, ch.info.Name)), float64(0))

	// 2. First handover rotates active L0s to 0 and installs 1 committed run.
	// Even though the index is now clean (dirty_indexes == 0), committed_runs
	// and local_disk_bytes remain reported.
	env.setParams(func(p *Params) { p.ActiveBytes = 1 })
	ch.step(farFuture)
	assert.Zero(t, testutil.ToFloat64(metrics.StreamingNodePKIndexDirtyIndexes.WithLabelValues(nodeID, ch.info.Name)))
	assert.Zero(t, testutil.ToFloat64(metrics.StreamingNodePKIndexActiveL0Files.WithLabelValues(nodeID, ch.info.Name)))
	assert.Equal(t, float64(1), testutil.ToFloat64(metrics.StreamingNodePKIndexCommittedRuns.WithLabelValues(nodeID, ch.info.Name)))
	diskAfterFirst := testutil.ToFloat64(metrics.StreamingNodePKIndexLocalDiskBytes.WithLabelValues(nodeID, ch.info.Name))
	assert.Greater(t, diskAfterFirst, float64(0))

	// 3. Second overlapping handover creates a second committed run.
	insert(t, ch, idx, 20, 1, 2, 3)
	ch.ObserveTimeTick(tsAt(2*time.Minute), WALTailSnapshot{})
	ch.step(farFuture)
	assert.Equal(t, float64(2), testutil.ToFloat64(metrics.StreamingNodePKIndexCommittedRuns.WithLabelValues(nodeID, ch.info.Name)))
	assert.Greater(t, testutil.ToFloat64(metrics.StreamingNodePKIndexLocalDiskBytes.WithLabelValues(nodeID, ch.info.Name)), diskAfterFirst)

	// 4. Periodic manifest refresh replacing the 2 overlapping runs with 1
	// compacted SST immediately drops committed_runs back to 1.
	curManifest := env.client.manifest("v0")
	require.Len(t, curManifest.SSTs, 2)
	compacted := &FakeManifest{
		View: ManifestView{
			Version:            curManifest.Version + 1,
			CheckpointTimeTick: curManifest.CheckpointTimeTick,
			SSTBasePath:        curManifest.SSTBasePath,
			SSTs:               []sst.Info{curManifest.SSTs[0]},
		},
	}
	env.client.SetManifest("v0", compacted)
	ch.refreshManifests(context.Background())
	assert.Equal(t, float64(1), testutil.ToFloat64(metrics.StreamingNodePKIndexCommittedRuns.WithLabelValues(nodeID, ch.info.Name)))

	// 5. Committed lookups exercise the shared block cache and advance hit/miss
	// counters without double-counting on subsequent ticks with no new activity.
	assert.EqualValues(t, 20, partitionOf(t, idx, 1))
	assert.EqualValues(t, 20, partitionOf(t, idx, 1))
	ch.ObserveTimeTick(tsAt(3*time.Minute), WALTailSnapshot{})
	hitsAfter := testutil.ToFloat64(metrics.StreamingNodePKIndexBlockCacheHitsTotal.WithLabelValues(nodeID))
	missesAfter := testutil.ToFloat64(metrics.StreamingNodePKIndexBlockCacheMissesTotal.WithLabelValues(nodeID))
	assert.Greater(t, hitsAfter, hitsBefore)
	assert.Greater(t, missesAfter, missesBefore)
	assert.Greater(t, testutil.ToFloat64(metrics.StreamingNodePKIndexBlockCacheBytes.WithLabelValues(nodeID)), float64(0))

	// A second tick with no lookups must not double-count hits/misses.
	ch.ObserveTimeTick(tsAt(4*time.Minute), WALTailSnapshot{})
	assert.Equal(t, hitsAfter, testutil.ToFloat64(metrics.StreamingNodePKIndexBlockCacheHitsTotal.WithLabelValues(nodeID)))
	assert.Equal(t, missesAfter, testutil.ToFloat64(metrics.StreamingNodePKIndexBlockCacheMissesTotal.WithLabelValues(nodeID)))

	// 6. Close removes all per-pchannel gauge label series.
	ch.Close()
	assert.False(t, metrics.StreamingNodePKIndexActiveL0Files.DeleteLabelValues(nodeID, ch.info.Name))
	assert.False(t, metrics.StreamingNodePKIndexCommittedRuns.DeleteLabelValues(nodeID, ch.info.Name))
	assert.False(t, metrics.StreamingNodePKIndexLocalDiskBytes.DeleteLabelValues(nodeID, ch.info.Name))
}

func TestPKIndexCacheMetricsConcurrentClose(t *testing.T) {
	nodeID := paramtable.GetStringNodeID()

	shared := engine.NewSharedResources(engine.SharedConfig{CacheBytes: 8 << 20})
	committer := newFakeCommitter()
	committer.assign(testTerm)
	var nextID atomic.Int64
	nextID.Store(1000)
	params := defaultTestParams()
	mgr := NewManager(ManagerConfig{
		Root:            t.TempDir(),
		Shared:          shared,
		AllocID:         func(context.Context) (int64, error) { return nextID.Add(1), nil },
		Store:           newFakeStore(),
		StorageRootPath: testStorageRoot,
		Committer:       committer,
		Sched:           syncScheduler{},
		Params:          func() Params { return params },
	})
	mgr.ownShared = true

	ch := mgr.New(PChannelConfig{PChannel: types.PChannelInfo{Name: "test-close-race_0", Term: testTerm}})
	ch.start(false)
	idx, _, err := ch.OpenIndex(context.Background(), IndexSpec{
		VChannel:     "v0",
		CollectionID: testCollectionID,
		IndexID:      testIndexID,
		PKDataType:   100, // unused by test writes below
	})
	require.NoError(t, err)
	waitReady(t, idx)
	insert(t, ch, idx, 10, 1, 2, 3)
	ch.ObserveTimeTick(tsAt(time.Minute), WALTailSnapshot{})
	ch.step(farFuture)
	assert.EqualValues(t, 10, partitionOf(t, idx, 1))
	ch.updateMetrics()
	assert.Greater(t, testutil.ToFloat64(metrics.StreamingNodePKIndexBlockCacheBytes.WithLabelValues(nodeID)), float64(0))

	// Hammer updateMetrics concurrently with Manager.Close() (which releases
	// the owned Pebble block cache) to verify there is no post-Release race.
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					ch.updateMetrics()
					mgr.updateCacheMetrics()
				}
			}
		}()
	}

	time.Sleep(5 * time.Millisecond)
	mgr.Close()
	close(stop)
	wg.Wait()

	// Post-close calls must remain safe no-ops and block cache bytes must be zeroed.
	ch.updateMetrics()
	mgr.updateCacheMetrics()
	assert.Zero(t, testutil.ToFloat64(metrics.StreamingNodePKIndexBlockCacheBytes.WithLabelValues(nodeID)))
}

func TestColdRecoveryUpdatesMetricsOnIdleChannel(t *testing.T) {
	nodeID := paramtable.GetStringNodeID()

	// Use an async scheduler so the recovery barrier returns BEFORE install finishes,
	// reproducing an idle channel whose install completes after recovery with no
	// further writes, persisted ticks, or manifest refreshes.
	env := newTestEnv(t, asyncScheduler{})
	ch := env.recoveredChannel(0, "v0")
	idx := ch.get("v0")
	require.NotNil(t, idx)

	sstInfo := buildAndUploadCompactedSST(t, env.store, idx.sstStore.sstBasePath, 501, []struct {
		pk  int64
		seg int64
	}{{1, 10}, {2, 20}})
	idx.setCommitted(ManifestView{
		Version:            1,
		SSTBasePath:        idx.sstStore.sstBasePath,
		CheckpointTimeTick: 100,
		CodecVersion:       1,
		SSTs:               []sst.Info{sstInfo},
	})

	// Before install completes, metrics are 0 (as published at recovery barrier).
	ch.updateMetrics()
	assert.Zero(t, testutil.ToFloat64(metrics.StreamingNodePKIndexCommittedRuns.WithLabelValues(nodeID, ch.info.Name)))
	assert.Zero(t, testutil.ToFloat64(metrics.StreamingNodePKIndexLocalDiskBytes.WithLabelValues(nodeID, ch.info.Name)))

	// Run async installTask without injecting any subsequent write or ObserveTimeTick.
	ch.Start()
	env.mgr.cfg.Sched.Submit(&installTask{
		idx:     idx,
		onFatal: env.onFatal,
		logger:  idx.logger,
	})
	waitReady(t, idx)

	assert.Equal(t, float64(1), testutil.ToFloat64(metrics.StreamingNodePKIndexCommittedRuns.WithLabelValues(nodeID, ch.info.Name)))
	assert.GreaterOrEqual(t, testutil.ToFloat64(metrics.StreamingNodePKIndexLocalDiskBytes.WithLabelValues(nodeID, ch.info.Name)), float64(sstInfo.Size))
}
