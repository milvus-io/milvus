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
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pkroot "github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/codec"
	"github.com/milvus-io/milvus/internal/pkindex/engine"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

// listSSTFiles returns the sorted file names inside dir (empty if dir does not exist).
func listSSTFiles(t *testing.T, dir string) []string {
	t.Helper()
	ents, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return nil
	}
	require.NoError(t, err)
	names := make([]string, 0, len(ents))
	for _, e := range ents {
		names = append(names, e.Name())
	}
	return names
}

// buildAndUploadCompactedSST writes a real SST containing the given (pk -> partitionID)
// entries directly to the fake object store under basePath and returns its sst.Info.
func buildAndUploadCompactedSST(t *testing.T, store pkroot.Store, basePath string, id sst.ID, entries []struct {
	pk  int64
	seg int64
},
) sst.Info {
	t.Helper()
	dir := t.TempDir()
	w, err := sst.NewWriter(dir, id)
	require.NoError(t, err)
	for _, e := range entries {
		require.NoError(t, w.Add(codec.EncodeInt64PK(e.pk), codec.EncodePKEntry(codec.PKEntry{PartitionID: e.seg})))
	}
	info, err := w.Close()
	require.NoError(t, err)
	require.NoError(t, store.UploadFile(context.Background(), pkroot.SSTKey(basePath, int64(id)), filepath.Join(dir, sst.FileName(id))))
	return info
}

func TestSSTStoreRemovesObsoleteLocalFilesOnCompaction(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, syncScheduler{})
	ch := env.channel(0)
	idx := env.add(ch, "v0")

	// Flush two separate L0 SSTs (version 1 and version 2).
	require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1, 2), TimeTick: 1}))
	ch.ObserveTimeTick(1, WALTailSnapshot{})
	ch.step(farFuture)
	require.EqualValues(t, 1, idx.sstStore.version())

	require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(20, 3, 4), TimeTick: 2}))
	ch.ObserveTimeTick(2, WALTailSnapshot{})
	ch.step(farFuture)
	require.EqualValues(t, 2, idx.sstStore.version())

	v2 := env.client.manifest("v0")
	require.Len(t, v2.SSTs, 2)
	oldIDs := []sst.ID{v2.SSTs[0].ID, v2.SSTs[1].ID}
	require.ElementsMatch(t, []string{
		filepath.Base(sstPath(idx.sstStore.dir, oldIDs[0])),
		filepath.Base(sstPath(idx.sstStore.dir, oldIDs[1])),
	}, listSSTFiles(t, idx.sstStore.dir))

	// Compact both L0 SSTs into a single new SST (ID 900) at version 3.
	compactedInfo := buildAndUploadCompactedSST(t, env.store, v2.SSTBasePath, 900, []struct {
		pk  int64
		seg int64
	}{
		{1, 10}, {2, 10}, {3, 20}, {4, 20},
	})
	v3 := ManifestView{
		Version:            3,
		SSTBasePath:        v2.SSTBasePath,
		CheckpointTimeTick: v2.CheckpointTimeTick,
		SSTs:               []sst.Info{compactedInfo},
	}

	removedCounter := metrics.StreamingNodePKIndexLocalSSTRemovedTotal.WithLabelValues(paramtable.GetStringNodeID())
	beforeRemoved := testutil.ToFloat64(removedCounter)

	require.NoError(t, idx.sstStore.installIfNewer(ctx, idx.eng, v3, nil, installGuard{resetTT: &idx.resetTT}))
	assert.EqualValues(t, 3, idx.sstStore.version())

	// Old L0 SSTs must be deleted immediately; only the compacted SST remains.
	assert.Equal(t, []string{"900.sst"}, listSSTFiles(t, idx.sstStore.dir))
	assert.GreaterOrEqual(t, testutil.ToFloat64(removedCounter), beforeRemoved+2)

	// All PKs remain readable from the newly installed compacted SST.
	assert.EqualValues(t, 10, partitionOf(t, idx, 1))
	assert.EqualValues(t, 10, partitionOf(t, idx, 2))
	assert.EqualValues(t, 20, partitionOf(t, idx, 3))
	assert.EqualValues(t, 20, partitionOf(t, idx, 4))
}

func TestSSTStorePreservesInFlightPendingHandoverLinks(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, syncScheduler{})
	ch := env.channel(0)
	idx := env.add(ch, "v0")

	// Commit version 1 (SST A).
	require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1), TimeTick: 1}))
	ch.ObserveTimeTick(1, WALTailSnapshot{})
	ch.step(farFuture)
	v1 := env.client.manifest("v0")
	require.Len(t, v1.SSTs, 1)

	// Prepare a second handover (links a new uncommitted SST B into sst/) without committing.
	require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(20, 2), TimeTick: 2}))
	ch.ObserveTimeTick(2, WALTailSnapshot{})
	p, err := idx.prepare(ctx)
	require.NoError(t, err)
	require.NotNil(t, p)
	require.Len(t, p.local, 1)
	var inFlightID sst.ID
	var inFlightPath string
	for id, path := range p.local {
		inFlightID, inFlightPath = id, path
	}

	// Meanwhile install a compacted version 2 replacing SST A with SST 901.
	compactedInfo := buildAndUploadCompactedSST(t, env.store, v1.SSTBasePath, 901, []struct {
		pk  int64
		seg int64
	}{{1, 10}})
	v2 := ManifestView{
		Version:            2,
		SSTBasePath:        v1.SSTBasePath,
		CheckpointTimeTick: v1.CheckpointTimeTick,
		SSTs:               []sst.Info{compactedInfo},
	}
	require.NoError(t, idx.sstStore.installIfNewer(ctx, idx.eng, v2, nil, installGuard{resetTT: &idx.resetTT}))

	// Old SST A is gone, compacted SST 901 is present, and in-flight SST B is UNTOUCHED.
	_, err = os.Stat(inFlightPath)
	assert.NoError(t, err, "in-flight uncommitted handover SST link must not be deleted")
	assert.ElementsMatch(t, []string{
		"901.sst",
		filepath.Base(sstPath(idx.sstStore.dir, inFlightID)),
	}, listSSTFiles(t, idx.sstStore.dir))
}

func TestSSTStoreRemovesCompactedLocalLinksOnLostAckRetry(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, syncScheduler{})
	ch := env.channel(0)
	idx := env.add(ch, "v0")

	// Commit version 1 first.
	require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1), TimeTick: 1}))
	ch.ObserveTimeTick(1, WALTailSnapshot{})
	ch.step(farFuture)
	v1 := env.client.manifest("v0")
	require.Len(t, v1.SSTs, 1)

	// Prepare handover 2 so its staged table is hard-linked in sst/.
	require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(20, 2), TimeTick: 2}))
	ch.ObserveTimeTick(2, WALTailSnapshot{})
	p, err := idx.prepare(ctx)
	require.NoError(t, err)
	require.Len(t, p.local, 1)

	// Simulate DataNode having already compacted both v1 and p.local into SST 902
	// by the time the retried CommitFlush response arrives (version 3, newer).
	compactedInfo := buildAndUploadCompactedSST(t, env.store, v1.SSTBasePath, 902, []struct {
		pk  int64
		seg int64
	}{{1, 10}, {2, 20}})
	v3 := ManifestView{
		Version:            3,
		SSTBasePath:        v1.SSTBasePath,
		CheckpointTimeTick: 2,
		SSTs:               []sst.Info{compactedInfo},
	}
	require.NoError(t, idx.sstStore.installIfNewer(ctx, idx.eng, v3, p.local, installGuard{checkEpoch: true, epoch: p.epoch}, p.gens...))

	// Both old v1 SST and p.local SST must be removed; only 902.sst remains.
	assert.Equal(t, []string{"902.sst"}, listSSTFiles(t, idx.sstStore.dir))
	// Clear idx.pending so the next prepare actually stages a fresh handover
	// with a brand new local SST file on disk.
	idx.pending.Store(nil)

	// Now test the !newer branch (retireCovered): prepare handover 3, verify its
	// new local SST exists on disk, then pass m.Version <= installedVersion (v3).
	require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(30, 3), TimeTick: 3}))
	ch.ObserveTimeTick(3, WALTailSnapshot{})
	p3, err := idx.prepare(ctx)
	require.NoError(t, err)
	require.Len(t, p3.local, 1)
	require.Len(t, listSSTFiles(t, idx.sstStore.dir), 2, "p3.local SST must exist on disk before exercising !newer")

	require.NoError(t, idx.sstStore.installIfNewer(ctx, idx.eng, v3, p3.local, installGuard{checkEpoch: true, epoch: p3.epoch}, p3.gens...))
	assert.Equal(t, []string{"902.sst"}, listSSTFiles(t, idx.sstStore.dir), "!newer path must also clean obsolete local links")
}

func TestSSTStoreCleansOrphanDownloadsOnFailure(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, syncScheduler{})
	ch := env.channel(0)
	idx := env.add(ch, "v0")

	require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1), TimeTick: 1}))
	ch.ObserveTimeTick(1, WALTailSnapshot{})
	ch.step(farFuture)
	v1 := env.client.manifest("v0")
	require.Len(t, v1.SSTs, 1)
	v1File := filepath.Base(sstPath(idx.sstStore.dir, v1.SSTs[0].ID))

	// Version 2 references SST 910 (present in remote store) AND SST 911 (missing from remote store).
	goodInfo := buildAndUploadCompactedSST(t, env.store, v1.SSTBasePath, 910, []struct {
		pk  int64
		seg int64
	}{{1, 10}})
	v2 := ManifestView{
		Version:            2,
		SSTBasePath:        v1.SSTBasePath,
		CheckpointTimeTick: v1.CheckpointTimeTick,
		SSTs:               []sst.Info{goodInfo, {ID: 911, Size: 128}},
	}
	err := idx.sstStore.installIfNewer(ctx, idx.eng, v2, nil, installGuard{resetTT: &idx.resetTT})
	require.Error(t, err)

	// 910.sst downloaded before 911 failed must be cleaned up, while v1 remains intact.
	assert.Equal(t, []string{v1File}, listSSTFiles(t, idx.sstStore.dir))
	assert.EqualValues(t, 1, idx.sstStore.version())
	assert.EqualValues(t, 10, partitionOf(t, idx, 1))
}

func TestSSTStoreConcurrentMultiGetAndCompactionInstall(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, syncScheduler{})
	ch := env.channel(0)
	idx := env.add(ch, "v0")

	require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1, 2, 3), TimeTick: 1}))
	ch.ObserveTimeTick(1, WALTailSnapshot{})
	ch.step(farFuture)
	v1 := env.client.manifest("v0")

	stop := make(chan struct{})
	var wg sync.WaitGroup
	var readErr atomic.Pointer[error]
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					vals, err := idx.eng.MultiGet(ctx, [][]byte{codec.EncodeInt64PK(1), codec.EncodeInt64PK(2), codec.EncodeInt64PK(3)})
					if err != nil {
						readErr.Store(&err)
						return
					}
					if len(vals) != 3 || vals[0] == nil || vals[1] == nil || vals[2] == nil {
						e := errors.New("missing key during concurrent compaction install")
						readErr.Store(&e)
						return
					}
				}
			}
		}()
	}

	// Repeatedly install compacted manifests and delete previous local SSTs while
	// readers hammer MultiGet.
	for ver := int64(2); ver <= 8; ver++ {
		newID := sst.ID(920 + ver)
		info := buildAndUploadCompactedSST(t, env.store, v1.SSTBasePath, newID, []struct {
			pk  int64
			seg int64
		}{{1, 10}, {2, 10}, {3, 10}})
		m := ManifestView{
			Version:            ver,
			SSTBasePath:        v1.SSTBasePath,
			CheckpointTimeTick: v1.CheckpointTimeTick,
			SSTs:               []sst.Info{info},
		}
		require.NoError(t, idx.sstStore.installIfNewer(ctx, idx.eng, m, nil, installGuard{resetTT: &idx.resetTT}))
		assert.Equal(t, []string{filepath.Base(sstPath(idx.sstStore.dir, newID))}, listSSTFiles(t, idx.sstStore.dir))
	}

	close(stop)
	wg.Wait()
	if errPtr := readErr.Load(); errPtr != nil {
		require.NoError(t, *errPtr)
	}
}

func TestManifestRefreshQuietVChannelInstallsCompactedAndDeletesOldSSTs(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, syncScheduler{})
	ch := env.channel(0)
	idx := env.add(ch, "v0")

	// Write two L0 SSTs and commit so the Index is clean (dirty == false).
	require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1, 2), TimeTick: 1}))
	ch.ObserveTimeTick(1, WALTailSnapshot{})
	ch.step(farFuture)
	require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(20, 3, 4), TimeTick: 2}))
	ch.ObserveTimeTick(2, WALTailSnapshot{})
	ch.step(farFuture)
	require.False(t, idx.dirty())
	require.EqualValues(t, 2, idx.sstStore.version())

	v2 := env.client.manifest("v0")
	require.Len(t, v2.SSTs, 2)

	// Simulate DataNode compaction advancing the remote manifest to version 3
	// while the vchannel receives zero new writes.
	compactedInfo := buildAndUploadCompactedSST(t, env.store, v2.SSTBasePath, 950, []struct {
		pk  int64
		seg int64
	}{{1, 10}, {2, 10}, {3, 20}, {4, 20}})
	env.client.SetManifest("v0", &FakeManifest{
		View: ManifestView{
			Version:            3,
			SSTBasePath:        v2.SSTBasePath,
			CheckpointTimeTick: v2.CheckpointTimeTick,
			SSTs:               []sst.Info{compactedInfo},
		},
		LastFlushTerm: 1,
	})

	// Trigger one periodic refresh pass.
	ch.refreshManifests(ctx)

	assert.EqualValues(t, 3, idx.sstStore.version())
	assert.Equal(t, []string{"950.sst"}, listSSTFiles(t, idx.sstStore.dir))
	assert.Equal(t, 1, idx.eng.Stats().CommittedTables)
	assert.EqualValues(t, 10, partitionOf(t, idx, 1))
	assert.EqualValues(t, 20, partitionOf(t, idx, 4))

	env.client.mu.Lock()
	cachedCalls := len(env.client.cachedLookups)
	env.client.mu.Unlock()
	assert.Equal(t, 1, cachedCalls, "periodic refresh must use GetCachedManifests")
}

func TestManifestRefreshSkipsUncommittedReset(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, syncScheduler{})
	ch := env.channel(0)
	idx := env.add(ch, "v0")

	require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1), TimeTick: 1}))
	ch.ObserveTimeTick(1, WALTailSnapshot{})
	ch.step(farFuture)
	v1 := env.client.manifest("v0")

	// Apply TruncateCollection Reset at tt=10 without handing over yet.
	require.NoError(t, ch.ResetIndex(ctx, "v0", 10))
	assert.Zero(t, partitionOf(t, idx, 1))

	// Remote compaction advances manifest to version 2, still with CheckpointTimeTick=1 < resetTT(10).
	compactedInfo := buildAndUploadCompactedSST(t, env.store, v1.SSTBasePath, 960, []struct {
		pk  int64
		seg int64
	}{{1, 10}})
	env.client.SetManifest("v0", &FakeManifest{
		View: ManifestView{
			Version:            2,
			SSTBasePath:        v1.SSTBasePath,
			CheckpointTimeTick: 1,
			SSTs:               []sst.Info{compactedInfo},
		},
		LastFlushTerm: 1,
	})

	ch.refreshManifests(ctx)

	// Truncated key must NOT be resurrected and SST dir must stay empty.
	assert.Zero(t, partitionOf(t, idx, 1))
	assert.Empty(t, listSSTFiles(t, idx.sstStore.dir))
	assert.EqualValues(t, 1, idx.sstStore.version())

	// Even if installIfNewer were invoked directly with the pre-truncate manifest
	// (racing Reset), installGuard{resetTT} must block it and leave sst/ clean.
	require.NoError(t, idx.sstStore.installIfNewer(ctx, idx.eng, ManifestView{
		Version:            2,
		SSTBasePath:        v1.SSTBasePath,
		CheckpointTimeTick: 1,
		SSTs:               []sst.Info{compactedInfo},
	}, nil, installGuard{resetTT: &idx.resetTT}))
	assert.Zero(t, partitionOf(t, idx, 1))
	assert.Empty(t, listSSTFiles(t, idx.sstStore.dir))
}

func TestManifestRefreshErrorsAreNeverFatal(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, syncScheduler{})
	ch := env.channel(0)
	idx := env.add(ch, "v0")

	require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1), TimeTick: 1}))
	ch.ObserveTimeTick(1, WALTailSnapshot{})
	ch.step(farFuture)
	v1 := env.client.manifest("v0")

	// Case 1: Lookup RPC error -> non-fatal.
	env.client.SetLookupFailures(1)
	ch.refreshManifests(ctx)
	assert.Empty(t, env.fatalList(), "refresh lookup error must never trigger OnFatal")

	// Case 2: ReadManifest returns ErrCorrupted (e.g. GC reclaimed an older body) -> non-fatal.
	compactedInfo := buildAndUploadCompactedSST(t, env.store, v1.SSTBasePath, 970, []struct {
		pk  int64
		seg int64
	}{{1, 10}})
	env.client.SetManifest("v0", &FakeManifest{
		View: ManifestView{
			Version:            2,
			SSTBasePath:        v1.SSTBasePath,
			CheckpointTimeTick: v1.CheckpointTimeTick,
			SSTs:               []sst.Info{compactedInfo},
		},
		LastFlushTerm: 1,
	})
	env.client.mu.Lock()
	env.client.readErr = errors.Wrap(pkroot.ErrCorrupted, "manifest body reclaimed by gc")
	env.client.mu.Unlock()

	ch.refreshManifests(ctx)
	assert.Empty(t, env.fatalList(), "refresh ErrCorrupted on body read must never trigger OnFatal")
	assert.EqualValues(t, 1, idx.sstStore.version())

	// Case 3: Next refresh succeeds once the latest manifest is readable.
	env.client.mu.Lock()
	env.client.readErr = nil
	env.client.mu.Unlock()

	ch.refreshManifests(ctx)
	assert.Empty(t, env.fatalList())
	assert.EqualValues(t, 2, idx.sstStore.version())
	assert.Equal(t, []string{"970.sst"}, listSSTFiles(t, idx.sstStore.dir))
}

func TestManifestRefreshSingleflightWithHandoverAndSkipRules(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, syncScheduler{})
	ch := env.channel(0)
	idx := env.add(ch, "v0")

	// Unflushed index (version == 0) is not polled.
	ch.refreshManifests(ctx)
	env.client.mu.Lock()
	assert.Empty(t, env.client.cachedLookups)
	env.client.mu.Unlock()

	// Commit version 1.
	require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1), TimeTick: 1}))
	ch.ObserveTimeTick(1, WALTailSnapshot{})
	ch.step(farFuture)
	v1 := env.client.manifest("v0")

	compactedInfo := buildAndUploadCompactedSST(t, env.store, v1.SSTBasePath, 980, []struct {
		pk  int64
		seg int64
	}{{1, 10}})
	env.client.SetManifest("v0", &FakeManifest{
		View: ManifestView{
			Version:            2,
			SSTBasePath:        v1.SSTBasePath,
			CheckpointTimeTick: v1.CheckpointTimeTick,
			SSTs:               []sst.Info{compactedInfo},
		},
		LastFlushTerm: 1,
	})

	// While handover holds idx.schedule.running, refresh must skip.
	idx.schedule.running.Store(scheduleHandover)
	ch.refreshManifests(ctx)
	assert.EqualValues(t, 1, idx.sstStore.version())
	idx.schedule.running.Store(scheduleIdle)

	// While refresh holds idx.schedule.running even with a stale completed
	// handover handle present, reapHandover must NOT clobber scheduleRefresh.
	require.NotNil(t, idx.schedule.handle)
	idx.schedule.running.Store(scheduleRefresh)
	ch.reapHandover(&idx.schedule)
	assert.Equal(t, scheduleRefresh, idx.schedule.running.Load(), "reapHandover must not clear scheduleRefresh")
	assert.True(t, idx.schedule.isRunning())
	idx.schedule.running.Store(scheduleIdle)

	// While index is stopped (fenced), refresh must skip.
	idx.schedule.stopped.Store(true)
	ch.refreshManifests(ctx)
	assert.EqualValues(t, 1, idx.sstStore.version())
	idx.schedule.stopped.Store(false)

	// Once idle and not stopped, refresh installs version 2.
	ch.refreshManifests(ctx)
	assert.EqualValues(t, 2, idx.sstStore.version())
}

func TestManifestRefreshDriverTimerAndDisabledInterval(t *testing.T) {
	ctx := context.Background()

	t.Run("disabled when ManifestRefreshInterval is zero", func(t *testing.T) {
		env := newTestEnv(t, syncScheduler{})
		env.setParams(func(p *Params) { p.ManifestRefreshInterval = 0 })
		ch := env.channel(0)
		idx := env.add(ch, "v0")

		require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1), TimeTick: 1}))
		ch.ObserveTimeTick(1, WALTailSnapshot{})
		next := ch.step(time.Now())
		assert.True(t, next.IsZero())
		assert.EqualValues(t, 1, idx.sstStore.version())
		env.client.mu.Lock()
		assert.Empty(t, env.client.cachedLookups)
		env.client.mu.Unlock()
	})

	t.Run("driver timer periodically refreshes quiet compacted vchannel", func(t *testing.T) {
		env := newTestEnv(t, asyncScheduler{})
		env.setParams(func(p *Params) { p.ManifestRefreshInterval = 30 * time.Millisecond })
		ch := env.openChannel(0)
		ch.Start()
		defer ch.Close()
		idx := env.add(ch, "v0")

		require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1), TimeTick: 1}))
		ch.ObserveTimeTick(1, WALTailSnapshot{})
		ch.RequestFlush("v0", 1)
		require.Eventually(t, func() bool {
			return idx.sstStore.version() == 1 && !idx.dirty()
		}, 5*time.Second, 10*time.Millisecond)

		v1 := env.client.manifest("v0")
		compactedInfo := buildAndUploadCompactedSST(t, env.store, v1.SSTBasePath, 990, []struct {
			pk  int64
			seg int64
		}{{1, 10}})
		env.client.SetManifest("v0", &FakeManifest{
			View: ManifestView{
				Version:            2,
				SSTBasePath:        v1.SSTBasePath,
				CheckpointTimeTick: v1.CheckpointTimeTick,
				SSTs:               []sst.Info{compactedInfo},
			},
			LastFlushTerm: 1,
		})

		// Without any further writes or handovers, the driver timer refreshes to v2
		// and deletes the old local SST.
		require.Eventually(t, func() bool {
			return idx.sstStore.version() == 2 &&
				slices.Equal(listSSTFiles(t, idx.sstStore.dir), []string{"990.sst"})
		}, 5*time.Second, 10*time.Millisecond)
		assert.EqualValues(t, 10, partitionOf(t, idx, 1))
	})
}

type optionCapturingScheduler struct {
	mu      sync.Mutex
	optLens []int
}

func (s *optionCapturingScheduler) Submit(t nodescheduler.Task, opts ...nodescheduler.Option) nodescheduler.TaskHandle {
	s.mu.Lock()
	s.optLens = append(s.optLens, len(opts))
	s.mu.Unlock()
	return syncScheduler{}.Submit(t, opts...)
}

type blockingCachedCommitter struct {
	Committer
	onLookup func(ctx context.Context) error
}

func (c *blockingCachedCommitter) GetCachedManifests(ctx context.Context, refs []VChannelRef) ([]RecoveryManifest, error) {
	if err := c.onLookup(ctx); err != nil {
		return nil, err
	}
	return c.Committer.GetCachedManifests(ctx, refs)
}

func TestManifestRefreshPriorityAndTimeout(t *testing.T) {
	ctx := context.Background()

	t.Run("submits with low priority option", func(t *testing.T) {
		sched := &optionCapturingScheduler{}
		env := newTestEnv(t, sched)
		env.setParams(func(p *Params) { p.ManifestRefreshInterval = 10 * time.Millisecond })
		ch := env.channel(0)
		_ = env.add(ch, "v0")

		now := time.Now()
		ch.nextRefreshAt = now.Add(-time.Second)
		ch.maybeScheduleRefresh(now)

		sched.mu.Lock()
		defer sched.mu.Unlock()
		require.Len(t, sched.optLens, 1)
		assert.Equal(t, 1, sched.optLens[0], "manifestRefreshTask must pass nodescheduler.WithPriority")
	})

	t.Run("timeout on stalled GetCachedManifests returns promptly and records error metric", func(t *testing.T) {
		origTimeout := manifestRefreshTimeout
		manifestRefreshTimeout = 30 * time.Millisecond
		t.Cleanup(func() { manifestRefreshTimeout = origTimeout })

		env := newTestEnv(t, syncScheduler{})
		ch := env.channel(0)
		_ = env.add(ch, "v0")

		require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1), TimeTick: 1}))
		ch.ObserveTimeTick(1, WALTailSnapshot{})
		ch.step(farFuture)

		sawDeadline := false
		env.mgr.cfg.Committer = &blockingCachedCommitter{
			Committer: env.client,
			onLookup: func(callCtx context.Context) error {
				_, sawDeadline = callCtx.Deadline()
				<-callCtx.Done()
				return callCtx.Err()
			},
		}

		nodeID := paramtable.GetStringNodeID()
		beforeErr := testutil.ToFloat64(metrics.StreamingNodePKIndexManifestRefreshTotal.WithLabelValues(nodeID, refreshResultError))

		start := time.Now()
		ch.refreshManifests(ctx)
		assert.Less(t, time.Since(start), 2*time.Second)
		assert.True(t, sawDeadline, "GetCachedManifests must receive a context with deadline")
		afterErr := testutil.ToFloat64(metrics.StreamingNodePKIndexManifestRefreshTotal.WithLabelValues(nodeID, refreshResultError))
		assert.Equal(t, beforeErr+1, afterErr, "timeout must increment refresh error metric rather than being swallowed")
		assert.Empty(t, env.fatalList())
	})

	t.Run("SST downloads are not cut off by metadata RPC timeout", func(t *testing.T) {
		origTimeout := manifestRefreshTimeout
		manifestRefreshTimeout = 30 * time.Millisecond
		t.Cleanup(func() { manifestRefreshTimeout = origTimeout })

		env := newTestEnv(t, syncScheduler{})
		ch := env.channel(0)
		idx := env.add(ch, "v0")

		require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1), TimeTick: 1}))
		ch.ObserveTimeTick(1, WALTailSnapshot{})
		ch.step(farFuture)
		v1 := env.client.manifest("v0")

		compactedInfo := buildAndUploadCompactedSST(t, env.store, v1.SSTBasePath, 955, []struct {
			pk  int64
			seg int64
		}{{1, 10}})
		env.client.SetManifest("v0", &FakeManifest{
			View: ManifestView{
				Version:            2,
				SSTBasePath:        v1.SSTBasePath,
				CheckpointTimeTick: v1.CheckpointTimeTick,
				SSTs:               []sst.Info{compactedInfo},
			},
			LastFlushTerm: 1,
		})

		// Slow SST download (60ms > 30ms manifestRefreshTimeout) must still complete.
		idx.sstStore.remote = &slowDownloadStore{Store: env.store, delay: 60 * time.Millisecond}

		ch.refreshManifests(ctx)
		assert.EqualValues(t, 2, idx.sstStore.version(), "SST download exceeding RPC timeout must still finish")
		assert.Equal(t, []string{"955.sst"}, listSSTFiles(t, idx.sstStore.dir))
	})
}

type slowDownloadStore struct {
	pkroot.Store
	delay time.Duration
}

func (s *slowDownloadStore) DownloadFile(ctx context.Context, key, path string) error {
	select {
	case <-time.After(s.delay):
	case <-ctx.Done():
		return ctx.Err()
	}
	return s.Store.DownloadFile(ctx, key, path)
}

func TestManifestRefreshRejectsMismatchedBodyVersion(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, syncScheduler{})
	ch := env.channel(0)
	idx := env.add(ch, "v0")

	require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1), TimeTick: 1}))
	ch.ObserveTimeTick(1, WALTailSnapshot{})
	ch.step(farFuture)
	require.EqualValues(t, 1, idx.sstStore.version())

	v1 := env.client.manifest("v0")
	compactedInfo := buildAndUploadCompactedSST(t, env.store, v1.SSTBasePath, 960, []struct {
		pk  int64
		seg int64
	}{{1, 10}})
	m2 := &FakeManifest{
		View: ManifestView{
			Version:            2,
			SSTBasePath:        v1.SSTBasePath,
			CheckpointTimeTick: v1.CheckpointTimeTick,
			SSTs:               []sst.Info{compactedInfo},
		},
		LastFlushTerm: 1,
	}
	env.client.SetManifest("v0", m2)
	// Pointer advertises version 2, but ReadManifest returns body version 3.
	env.mgr.cfg.Committer = &readCommitter{
		Committer: env.client,
		reads: map[string]func(context.Context) (ManifestView, error){
			FakeRecoveryManifest("v0", m2).BodyKey: func(context.Context) (ManifestView, error) {
				bad := m2.View
				bad.Version = 3
				return bad, nil
			},
		},
	}

	nodeID := paramtable.GetStringNodeID()
	beforeErr := testutil.ToFloat64(metrics.StreamingNodePKIndexManifestRefreshTotal.WithLabelValues(nodeID, refreshResultError))

	ch.refreshManifests(ctx)
	assert.EqualValues(t, 1, idx.sstStore.version(), "mismatched body version must not be installed")
	afterErr := testutil.ToFloat64(metrics.StreamingNodePKIndexManifestRefreshTotal.WithLabelValues(nodeID, refreshResultError))
	assert.Equal(t, beforeErr+1, afterErr)
	assert.Empty(t, env.fatalList())
}

type failNthDownloadStore struct {
	pkroot.Store
	mu              sync.Mutex
	failKey         string
	failOnce        bool
	writeBeforeFail bool
	downloads       map[string]int
}

func (s *failNthDownloadStore) DownloadFile(ctx context.Context, key, path string) error {
	s.mu.Lock()
	if s.downloads == nil {
		s.downloads = make(map[string]int)
	}
	s.downloads[key]++
	shouldFail := key == s.failKey && s.failOnce
	writeBeforeFail := s.writeBeforeFail
	if shouldFail {
		s.failOnce = false
	}
	s.mu.Unlock()
	if shouldFail {
		if writeBeforeFail {
			if err := os.WriteFile(path, []byte("unsynced"), 0o600); err != nil {
				return err
			}
		}
		return errors.New("transient download failure")
	}
	return s.Store.DownloadFile(ctx, key, path)
}

func TestInstallIfNewerRecoveryKeepsDownloadsAndCleansUnsyncedFile(t *testing.T) {
	ctx := context.Background()

	t.Run("recovery keeps completed downloads for retry reuse", func(t *testing.T) {
		env := newTestEnv(t, syncScheduler{})
		ch := env.channel(0)
		idx := env.add(ch, "v0")
		basePath := idx.sstStore.sstBasePath

		sst1 := buildAndUploadCompactedSST(t, env.store, basePath, 910, []struct {
			pk  int64
			seg int64
		}{{1, 10}})
		sst2 := buildAndUploadCompactedSST(t, env.store, basePath, 911, []struct {
			pk  int64
			seg int64
		}{{2, 20}})
		key1 := pkroot.SSTKey(basePath, 910)
		key2 := pkroot.SSTKey(basePath, 911)

		flaky := &failNthDownloadStore{Store: env.store, failKey: key2, failOnce: true}
		idx.sstStore.remote = flaky

		view := ManifestView{
			Version:            1,
			SSTBasePath:        basePath,
			CheckpointTimeTick: 10,
			SSTs:               []sst.Info{sst1, sst2},
		}
		err := idx.sstStore.installIfNewer(ctx, idx.eng, view, nil, installGuard{
			resetTT:              &idx.resetTT,
			keepDownloadsOnError: true,
		})
		require.Error(t, err)
		assert.Equal(t, []string{"910.sst"}, listSSTFiles(t, idx.sstStore.dir), "completed SST must remain for recovery retry")

		require.NoError(t, idx.sstStore.installIfNewer(ctx, idx.eng, view, nil, installGuard{
			resetTT:              &idx.resetTT,
			keepDownloadsOnError: true,
		}))
		assert.Equal(t, 1, flaky.downloads[key1], "first SST must be reused without re-downloading")
		assert.Equal(t, 2, flaky.downloads[key2])
		assert.Equal(t, []string{"910.sst", "911.sst"}, listSSTFiles(t, idx.sstStore.dir))
	})

	t.Run("resolveAllLocal removes target file left behind when DownloadFile fails after rename", func(t *testing.T) {
		env := newTestEnv(t, syncScheduler{})
		ch := env.channel(0)
		idx := env.add(ch, "v0")
		basePath := idx.sstStore.sstBasePath

		sst1 := buildAndUploadCompactedSST(t, env.store, basePath, 920, []struct {
			pk  int64
			seg int64
		}{{1, 10}})
		key1 := pkroot.SSTKey(basePath, 920)
		flaky := &failNthDownloadStore{Store: env.store, failKey: key1, failOnce: true, writeBeforeFail: true}
		idx.sstStore.remote = flaky

		_, _, err := idx.sstStore.resolveAllLocal(ctx, basePath, []sst.Info{sst1}, nil, nil, 0)
		require.Error(t, err)
		assert.Empty(t, listSSTFiles(t, idx.sstStore.dir), "unsynced file left by failed DownloadFile must be removed")
	})

	t.Run("handover keeps completed downloads across retries", func(t *testing.T) {
		env := newTestEnv(t, syncScheduler{})
		ch := env.channel(0)
		idx := env.add(ch, "v0")
		basePath := idx.sstStore.sstBasePath

		// Prepare a real handover first (v1).
		require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1), TimeTick: 1}))
		ch.ObserveTimeTick(1, WALTailSnapshot{})
		ch.step(farFuture)
		require.EqualValues(t, 1, idx.sstStore.version())

		// Upload two compacted remote SSTs that DataCoord returns on the next CommitFlush.
		sst1 := buildAndUploadCompactedSST(t, env.store, basePath, 930, []struct {
			pk  int64
			seg int64
		}{{1, 10}})
		sst2 := buildAndUploadCompactedSST(t, env.store, basePath, 931, []struct {
			pk  int64
			seg int64
		}{{2, 20}})
		key1 := pkroot.SSTKey(basePath, 930)
		key2 := pkroot.SSTKey(basePath, 931)

		// Inject a compacted manifest (same checkpoint 1, newer version 2) with
		// two remote SSTs that DataCoord returns alongside the new SST on CommitFlush.
		env.client.SetManifest("v0", &FakeManifest{
			View: ManifestView{
				Version:            2,
				SSTBasePath:        basePath,
				CheckpointTimeTick: 1,
				SSTs:               []sst.Info{sst1, sst2},
			},
			LastFlushTerm: 1,
		})
		flaky := &failNthDownloadStore{Store: env.store, failKey: key2, failOnce: true}
		idx.sstStore.remote = flaky

		// Trigger handover 2: CommitFlush returns v3 (including sst1, sst2, and new local SST);
		// downloading sst2 fails on the first attempt, so sst1 must stay on disk for reuse.
		require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(20, 2), TimeTick: 2}))
		ch.ObserveTimeTick(2, WALTailSnapshot{})
		committed, err := idx.Handover(ctx)
		require.Error(t, err)
		assert.False(t, committed)
		assert.Contains(t, listSSTFiles(t, idx.sstStore.dir), "930.sst", "handover must keep already-downloaded SST for retry")

		// Retry handover 2: sst1 must be reused from disk without re-downloading.
		committed, err = idx.Handover(ctx)
		require.NoError(t, err)
		assert.True(t, committed)
		assert.Equal(t, 1, flaky.downloads[key1], "handover retry must reuse already-downloaded SST")
		assert.Equal(t, 2, flaky.downloads[key2])
	})

	t.Run("handover retry cleans retained downloads superseded by compaction", func(t *testing.T) {
		env := newTestEnv(t, syncScheduler{})
		ch := env.channel(0)
		idx := env.add(ch, "v0")
		basePath := idx.sstStore.sstBasePath

		// Handover 1 (v1).
		require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1), TimeTick: 1}))
		ch.ObserveTimeTick(1, WALTailSnapshot{})
		ch.step(farFuture)
		require.EqualValues(t, 1, idx.sstStore.version())

		sst1 := buildAndUploadCompactedSST(t, env.store, basePath, 940, []struct {
			pk  int64
			seg int64
		}{{1, 10}})
		sst2 := buildAndUploadCompactedSST(t, env.store, basePath, 941, []struct {
			pk  int64
			seg int64
		}{{2, 20}})
		sst3 := buildAndUploadCompactedSST(t, env.store, basePath, 942, []struct {
			pk  int64
			seg int64
		}{{1, 10}, {2, 20}})

		env.client.SetManifest("v0", &FakeManifest{
			View: ManifestView{
				Version:            2,
				SSTBasePath:        basePath,
				CheckpointTimeTick: 1,
				SSTs:               []sst.Info{sst1, sst2},
			},
			LastFlushTerm: 1,
		})
		flaky := &failNthDownloadStore{Store: env.store, failKey: pkroot.SSTKey(basePath, 941), failOnce: true}
		idx.sstStore.remote = flaky

		// Handover 2 attempt 1 downloads 940.sst and fails on 941.sst.
		require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(20, 2), TimeTick: 2}))
		ch.ObserveTimeTick(2, WALTailSnapshot{})
		committed, err := idx.Handover(ctx)
		require.Error(t, err)
		assert.False(t, committed)
		assert.Contains(t, listSSTFiles(t, idx.sstStore.dir), "940.sst")

		// Before retry, compaction supersedes v3 with v4 containing only 942.sst.
		env.client.SetManifest("v0", &FakeManifest{
			View: ManifestView{
				Version:            4,
				SSTBasePath:        basePath,
				CheckpointTimeTick: 2,
				SSTs:               []sst.Info{sst3},
			},
			LastFlushTerm: ch.info.Term,
		})

		// Handover 2 retry installs v4 and must clean up superseded 940.sst.
		committed, err = idx.Handover(ctx)
		require.NoError(t, err)
		assert.True(t, committed)
		assert.Equal(t, []string{"942.sst"}, listSSTFiles(t, idx.sstStore.dir),
			"retained download superseded by compaction must be removed on retry")
	})

	t.Run("reset removes retained downloads from failed handover", func(t *testing.T) {
		env := newTestEnv(t, syncScheduler{})
		ch := env.channel(0)
		idx := env.add(ch, "v0")
		basePath := idx.sstStore.sstBasePath

		require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1), TimeTick: 1}))
		ch.ObserveTimeTick(1, WALTailSnapshot{})
		ch.step(farFuture)
		require.EqualValues(t, 1, idx.sstStore.version())

		sst1 := buildAndUploadCompactedSST(t, env.store, basePath, 950, []struct {
			pk  int64
			seg int64
		}{{1, 10}})
		sst2 := buildAndUploadCompactedSST(t, env.store, basePath, 951, []struct {
			pk  int64
			seg int64
		}{{2, 20}})

		env.client.SetManifest("v0", &FakeManifest{
			View: ManifestView{
				Version:            2,
				SSTBasePath:        basePath,
				CheckpointTimeTick: 1,
				SSTs:               []sst.Info{sst1, sst2},
			},
			LastFlushTerm: 1,
		})
		idx.sstStore.remote = &failNthDownloadStore{Store: env.store, failKey: pkroot.SSTKey(basePath, 951), failOnce: true}

		require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(20, 2), TimeTick: 2}))
		ch.ObserveTimeTick(2, WALTailSnapshot{})
		committed, err := idx.Handover(ctx)
		require.Error(t, err)
		assert.False(t, committed)
		assert.Contains(t, listSSTFiles(t, idx.sstStore.dir), "950.sst")

		// TruncateCollection Reset must clean up retained 950.sst along with old installed/pending SSTs.
		_, err = idx.Reset(ctx, 3)
		require.NoError(t, err)
		assert.Empty(t, listSSTFiles(t, idx.sstStore.dir), "Reset must remove retained downloads")
	})

	t.Run("concurrent reset during download error deletes partial download immediately", func(t *testing.T) {
		env := newTestEnv(t, syncScheduler{})
		ch := env.channel(0)
		idx := env.add(ch, "v0")
		basePath := idx.sstStore.sstBasePath

		require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1), TimeTick: 1}))
		ch.ObserveTimeTick(1, WALTailSnapshot{})
		ch.step(farFuture)
		require.EqualValues(t, 1, idx.sstStore.version())

		sst1 := buildAndUploadCompactedSST(t, env.store, basePath, 960, []struct {
			pk  int64
			seg int64
		}{{1, 10}})
		sst2 := buildAndUploadCompactedSST(t, env.store, basePath, 961, []struct {
			pk  int64
			seg int64
		}{{2, 20}})

		env.client.SetManifest("v0", &FakeManifest{
			View: ManifestView{
				Version:            2,
				SSTBasePath:        basePath,
				CheckpointTimeTick: 1,
				SSTs:               []sst.Info{sst1, sst2},
			},
			LastFlushTerm: 1,
		})
		idx.sstStore.remote = &hookDownloadStore{
			Store: env.store,
			onDownload: func(key string) error {
				if key == pkroot.SSTKey(basePath, 961) {
					_, err := idx.Reset(ctx, 3)
					require.NoError(t, err)
					return errors.Mark(errors.New("injected fatal download error after concurrent reset"), pkroot.ErrCorrupted)
				}
				return nil
			},
		}

		require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(20, 2), TimeTick: 2}))
		ch.ObserveTimeTick(2, WALTailSnapshot{})
		committed, err := idx.Handover(ctx)
		require.NoError(t, err, "concurrent Reset must discard download error instead of failing or triggering fatal")
		assert.False(t, committed)
		assert.Empty(t, listSSTFiles(t, idx.sstStore.dir),
			"download completed before concurrent Reset must be deleted immediately on error")
	})
}

type hookDownloadStore struct {
	pkroot.Store
	onDownload    func(key string) error
	onDownloadCtx func(ctx context.Context, key string) error
	afterDownload func(ctx context.Context, key string) error
}

func (s *hookDownloadStore) DownloadFile(ctx context.Context, key, dst string) error {
	if s.onDownloadCtx != nil {
		if err := s.onDownloadCtx(ctx, key); err != nil {
			return err
		}
	}
	if s.onDownload != nil {
		if err := s.onDownload(key); err != nil {
			return err
		}
	}
	if err := s.Store.DownloadFile(ctx, key, dst); err != nil {
		return err
	}
	if s.afterDownload != nil {
		return s.afterDownload(ctx, key)
	}
	return nil
}

func TestManifestRefreshCanceledByResetUnblocksResetHandover(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, syncScheduler{})
	ch := env.channel(0)
	idx := env.add(ch, "v0")
	basePath := idx.sstStore.sstBasePath

	// Handover 1 (v1).
	require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1), TimeTick: 1}))
	ch.ObserveTimeTick(1, WALTailSnapshot{})
	ch.step(farFuture)
	require.EqualValues(t, 1, idx.sstStore.version())

	// Compaction produces v2 with two SSTs; block on downloading the second SST until ctx is canceled.
	sst1 := buildAndUploadCompactedSST(t, env.store, basePath, 970, []struct {
		pk  int64
		seg int64
	}{{1, 10}})
	sst2 := buildAndUploadCompactedSST(t, env.store, basePath, 971, []struct {
		pk  int64
		seg int64
	}{{2, 20}})
	env.client.SetManifest("v0", &FakeManifest{
		View: ManifestView{
			Version:            2,
			SSTBasePath:        basePath,
			CheckpointTimeTick: 1,
			SSTs:               []sst.Info{sst1, sst2},
		},
		LastFlushTerm: ch.info.Term,
	})

	downloadStarted := make(chan struct{})
	idx.sstStore.remote = &hookDownloadStore{
		Store: env.store,
		onDownloadCtx: func(dlCtx context.Context, key string) error {
			if key == pkroot.SSTKey(basePath, 971) {
				close(downloadStarted)
				<-dlCtx.Done()
				return dlCtx.Err()
			}
			return nil
		},
	}

	refreshDone := make(chan struct{})
	go func() {
		defer close(refreshDone)
		ch.refreshManifests(ctx)
	}()

	select {
	case <-downloadStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for refresh download to start")
	}

	// Reset must cancel the in-flight refresh download so refresh exits promptly
	// without manually releasing the download hook.
	require.NoError(t, ch.ResetIndex(ctx, "v0", 5))
	select {
	case <-refreshDone:
	case <-time.After(5 * time.Second):
		t.Fatal("refresh was not canceled by Reset")
	}

	// Both the old v1 SST and the partially downloaded 970.sst must be cleaned up.
	assert.Empty(t, listSSTFiles(t, idx.sstStore.dir))

	// The reset handover must now commit cleanly.
	ch.ObserveTimeTick(5, WALTailSnapshot{})
	ch.RequestFlush("v0", 5)
	ch.step(farFuture)
	assert.EqualValues(t, 5, idx.LastCommittedTimeTick())
}

func TestManifestRefreshCountsNoopWhenAlreadyUpToDate(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, syncScheduler{})
	ch := env.channel(0)
	idx := env.add(ch, "v0")

	require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1), TimeTick: 1}))
	ch.ObserveTimeTick(1, WALTailSnapshot{})
	ch.step(farFuture)
	require.EqualValues(t, 1, idx.sstStore.version())

	nodeID := paramtable.GetStringNodeID()
	beforeNoop := testutil.ToFloat64(metrics.StreamingNodePKIndexManifestRefreshTotal.WithLabelValues(nodeID, refreshResultNoop))

	ch.refreshManifests(ctx)

	afterNoop := testutil.ToFloat64(metrics.StreamingNodePKIndexManifestRefreshTotal.WithLabelValues(nodeID, refreshResultNoop))
	assert.Equal(t, beforeNoop+1, afterNoop, "up-to-date refresh must increment noop metric")
}

func TestInstallCommittedErrorHonorsKeepDownloadsOnError(t *testing.T) {
	ctx := context.Background()

	t.Run("retryable error keeps downloads for reuse and prunes stale retained", func(t *testing.T) {
		env := newTestEnv(t, syncScheduler{})
		ch := env.channel(0)
		idx := env.add(ch, "v0")
		basePath := idx.sstStore.sstBasePath

		stale := buildAndUploadCompactedSST(t, env.store, basePath, 979, []struct {
			pk  int64
			seg int64
		}{{0, 5}})
		sst1 := buildAndUploadCompactedSST(t, env.store, basePath, 980, []struct {
			pk  int64
			seg int64
		}{{1, 10}})
		sst2 := buildAndUploadCompactedSST(t, env.store, basePath, 981, []struct {
			pk  int64
			seg int64
		}{{2, 20}})
		key1 := pkroot.SSTKey(basePath, 980)
		key2 := pkroot.SSTKey(basePath, 981)

		// Seed a previously retained download (979.sst) from an earlier superseded version.
		staleTables, _, err := idx.sstStore.resolveAllLocal(ctx, basePath, []sst.Info{stale}, nil, nil, 0)
		require.NoError(t, err)
		idx.sstStore.mu.Lock()
		idx.sstStore.retainedDownloads = map[sst.ID]string{stale.ID: staleTables[0].Path}
		idx.sstStore.mu.Unlock()

		counter := &failNthDownloadStore{Store: env.store}
		idx.sstStore.remote = counter

		m := ManifestView{
			Version:            2,
			SSTBasePath:        basePath,
			CheckpointTimeTick: 10,
			SSTs:               []sst.Info{sst1, sst2},
		}
		guard := installGuard{
			checkEpoch:           true,
			epoch:                idx.resetEpoch(),
			keepDownloadsOnError: true,
		}

		// Fail InstallCommitted once with a retryable local IO error (e.g. EMFILE).
		patch := mockey.Mock((*engine.Engine).InstallCommitted).Return(
			pkroot.MarkIO(errors.New("too many open files"), "open"),
		).Build()
		err = idx.sstStore.installIfNewer(ctx, idx.eng, m, nil, guard)
		patch.UnPatch()
		require.Error(t, err)
		assert.False(t, IsFatal(err))

		// Newly downloaded 980.sst and 981.sst must stay on disk; stale 979.sst must be pruned.
		assert.Equal(t, []string{"980.sst", "981.sst"}, listSSTFiles(t, idx.sstStore.dir))

		// Retry must succeed and reuse both SSTs from disk without re-downloading.
		require.NoError(t, idx.sstStore.installIfNewer(ctx, idx.eng, m, nil, guard))
		assert.EqualValues(t, 2, idx.sstStore.version())
		assert.Equal(t, 1, counter.downloads[key1], "retry must reuse 980.sst without re-downloading")
		assert.Equal(t, 1, counter.downloads[key2], "retry must reuse 981.sst without re-downloading")
	})

	t.Run("fatal error deletes downloaded SSTs even when keepDownloadsOnError is true", func(t *testing.T) {
		env := newTestEnv(t, syncScheduler{})
		ch := env.channel(0)
		idx := env.add(ch, "v0")
		basePath := idx.sstStore.sstBasePath

		sst1 := buildAndUploadCompactedSST(t, env.store, basePath, 982, []struct {
			pk  int64
			seg int64
		}{{1, 10}})
		m := ManifestView{
			Version:            2,
			SSTBasePath:        basePath,
			CheckpointTimeTick: 10,
			SSTs:               []sst.Info{sst1},
		}
		guard := installGuard{
			checkEpoch:           true,
			epoch:                idx.resetEpoch(),
			keepDownloadsOnError: true,
		}

		patch := mockey.Mock((*engine.Engine).InstallCommitted).Return(
			errors.Wrap(pkroot.ErrCorrupted, "corrupt sst"),
		).Build()
		err := idx.sstStore.installIfNewer(ctx, idx.eng, m, nil, guard)
		patch.UnPatch()
		require.Error(t, err)
		assert.True(t, IsFatal(err))
		assert.Empty(t, listSSTFiles(t, idx.sstStore.dir), "fatal InstallCommitted error must delete downloaded SSTs")
	})
}

func TestManifestRefreshStopsPassOnReadManifestTimeout(t *testing.T) {
	orig := manifestRefreshTimeout
	manifestRefreshTimeout = 30 * time.Millisecond
	t.Cleanup(func() { manifestRefreshTimeout = orig })

	ctx := context.Background()
	env := newTestEnv(t, syncScheduler{})
	ch := env.channel(0)
	idx0 := env.add(ch, "v0")
	idx1 := env.add(ch, "v1")

	require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1), TimeTick: 1}))
	require.NoError(t, ch.Apply(ctx, "v1", Write{Puts: puts(20, 1), TimeTick: 1}))
	ch.ObserveTimeTick(1, WALTailSnapshot{})
	ch.step(farFuture)
	require.EqualValues(t, 1, idx0.sstStore.version())
	require.EqualValues(t, 1, idx1.sstStore.version())

	// Publish version 2 for both vchannels.
	for _, vc := range []string{"v0", "v1"} {
		v1 := env.client.manifest(vc)
		env.client.SetManifest(vc, &FakeManifest{
			View: ManifestView{
				Version:            2,
				SSTBasePath:        v1.SSTBasePath,
				CheckpointTimeTick: v1.CheckpointTimeTick,
				SSTs:               v1.SSTs,
			},
			LastFlushTerm: ch.info.Term,
		})
	}

	var readCalls atomic.Int32
	env.mgr.cfg.Committer = &readCommitter{
		Committer: env.client,
		reads: map[string]func(context.Context) (ManifestView, error){
			FakeRecoveryManifest("v0", env.client.manifests["v0"]).BodyKey: func(rctx context.Context) (ManifestView, error) {
				readCalls.Add(1)
				<-rctx.Done()
				return ManifestView{}, rctx.Err()
			},
			FakeRecoveryManifest("v1", env.client.manifests["v1"]).BodyKey: func(rctx context.Context) (ManifestView, error) {
				readCalls.Add(1)
				<-rctx.Done()
				return ManifestView{}, rctx.Err()
			},
		},
	}

	ch.refreshManifests(ctx)

	assert.EqualValues(t, 1, readCalls.Load(), "ReadManifest timeout must abort the rest of the refresh pass")
	assert.EqualValues(t, 1, idx0.sstStore.version())
	assert.EqualValues(t, 1, idx1.sstStore.version())
}

func TestManifestRefreshPreemptedByUrgentHandover(t *testing.T) {
	for _, tc := range []struct {
		name    string
		trigger func(t *testing.T, ch *PChannelIndexManager, env *testEnv)
	}{
		{
			name: "explicit flush preempts blocked refresh download",
			trigger: func(t *testing.T, ch *PChannelIndexManager, env *testEnv) {
				ch.RequestFlush("v0", 5)
				ch.ObserveTimeTick(5, WALTailSnapshot{})
			},
		},
		{
			name: "WAL tail pressure preempts blocked refresh download on oldest dirty index",
			trigger: func(t *testing.T, ch *PChannelIndexManager, env *testEnv) {
				env.setParams(func(p *Params) {
					p.ActiveBytes = 1 << 30
					p.TailBytes = 100
				})
				ch.ObserveTimeTick(5, WALTailSnapshot{Bytes: 200, CompletedTimeTick: 100})
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			env := newTestEnv(t, syncScheduler{})
			ch := env.channel(0)
			idx := env.add(ch, "v0")
			basePath := idx.sstStore.sstBasePath

			// Handover 1 (v1).
			require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1), TimeTick: 1}))
			ch.ObserveTimeTick(1, WALTailSnapshot{})
			ch.step(farFuture)
			require.EqualValues(t, 1, idx.sstStore.version())
			v1Files := listSSTFiles(t, idx.sstStore.dir)

			// Compaction publishes v2 with two SSTs; block on the second SST until ctx is canceled.
			sst1 := buildAndUploadCompactedSST(t, env.store, basePath, 990, []struct {
				pk  int64
				seg int64
			}{{1, 10}})
			sst2 := buildAndUploadCompactedSST(t, env.store, basePath, 991, []struct {
				pk  int64
				seg int64
			}{{2, 20}})
			env.client.SetManifest("v0", &FakeManifest{
				View: ManifestView{
					Version:            2,
					SSTBasePath:        basePath,
					CheckpointTimeTick: 1,
					SSTs:               []sst.Info{sst1, sst2},
				},
				LastFlushTerm: ch.info.Term,
			})

			downloadStarted := make(chan struct{})
			var blockSecond atomic.Bool
			blockSecond.Store(true)
			idx.sstStore.remote = &hookDownloadStore{
				Store: env.store,
				onDownloadCtx: func(dlCtx context.Context, key string) error {
					if key == pkroot.SSTKey(basePath, 991) && blockSecond.Load() {
						close(downloadStarted)
						<-dlCtx.Done()
						return dlCtx.Err()
					}
					return nil
				},
			}

			refreshDone := make(chan struct{})
			go func() {
				defer close(refreshDone)
				ch.refreshManifests(ctx)
			}()

			select {
			case <-downloadStarted:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for refresh download to start")
			}

			// New write arrives and an urgent handover trigger fires while refresh is blocked.
			require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(20, 2), TimeTick: 5}))
			tc.trigger(t, ch, env)
			assert.True(t, ch.wantsHandover(), "urgent handover blocked by refresh must wake driver")

			// Driver step preempts the refresh without releasing the blocked download hook.
			ch.step(farFuture)
			select {
			case <-refreshDone:
			case <-time.After(5 * time.Second):
				t.Fatal("urgent handover did not preempt blocked refresh")
			}

			// Partial download 990.sst from the canceled refresh must be cleaned up.
			assert.Equal(t, v1Files, listSSTFiles(t, idx.sstStore.dir))

			// Unblock future downloads (so handover commit can install v2's SSTs) and step handover.
			blockSecond.Store(false)
			ch.step(farFuture)
			assert.EqualValues(t, 5, idx.LastCommittedTimeTick(), "urgent handover must commit and advance checkpoint")
		})
	}
}

func TestManifestRefreshDownloadTimeoutAbortsPass(t *testing.T) {
	orig := manifestRefreshDownloadTimeout
	manifestRefreshDownloadTimeout = 30 * time.Millisecond
	t.Cleanup(func() { manifestRefreshDownloadTimeout = orig })

	ctx := context.Background()
	env := newTestEnv(t, syncScheduler{})
	ch := env.channel(0)
	idx0 := env.add(ch, "v0")
	idx1 := env.add(ch, "v1")

	require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1), TimeTick: 1}))
	require.NoError(t, ch.Apply(ctx, "v1", Write{Puts: puts(20, 1), TimeTick: 1}))
	ch.ObserveTimeTick(1, WALTailSnapshot{})
	ch.step(farFuture)
	require.EqualValues(t, 1, idx0.sstStore.version())
	require.EqualValues(t, 1, idx1.sstStore.version())
	v0Original := listSSTFiles(t, idx0.sstStore.dir)
	v1Original := listSSTFiles(t, idx1.sstStore.dir)

	// Publish compacted v2 with two SSTs for both quiet vchannels so regardless
	// of map iteration order, the first vchannel downloads one SST and stalls on
	// the second, then aborts before the other vchannel starts.
	sst0a := buildAndUploadCompactedSST(t, env.store, idx0.sstStore.sstBasePath, 992, []struct {
		pk  int64
		seg int64
	}{{1, 10}})
	sst0b := buildAndUploadCompactedSST(t, env.store, idx0.sstStore.sstBasePath, 993, []struct {
		pk  int64
		seg int64
	}{{2, 20}})
	sst1a := buildAndUploadCompactedSST(t, env.store, idx1.sstStore.sstBasePath, 994, []struct {
		pk  int64
		seg int64
	}{{3, 30}})
	sst1b := buildAndUploadCompactedSST(t, env.store, idx1.sstStore.sstBasePath, 995, []struct {
		pk  int64
		seg int64
	}{{4, 40}})
	env.client.SetManifest("v0", &FakeManifest{
		View: ManifestView{
			Version:            2,
			SSTBasePath:        idx0.sstStore.sstBasePath,
			CheckpointTimeTick: 1,
			SSTs:               []sst.Info{sst0a, sst0b},
		},
		LastFlushTerm: ch.info.Term,
	})
	env.client.SetManifest("v1", &FakeManifest{
		View: ManifestView{
			Version:            2,
			SSTBasePath:        idx1.sstStore.sstBasePath,
			CheckpointTimeTick: 1,
			SSTs:               []sst.Info{sst1a, sst1b},
		},
		LastFlushTerm: ch.info.Term,
	})

	// Stall on each vchannel's second SST until per-SST downloadTimeout fires.
	var stalledCalls atomic.Int32
	idx0.sstStore.remote = &hookDownloadStore{
		Store: env.store,
		onDownloadCtx: func(dlCtx context.Context, key string) error {
			if key == pkroot.SSTKey(idx0.sstStore.sstBasePath, 993) {
				stalledCalls.Add(1)
				<-dlCtx.Done()
				return dlCtx.Err()
			}
			return nil
		},
	}
	idx1.sstStore.remote = &hookDownloadStore{
		Store: env.store,
		onDownloadCtx: func(dlCtx context.Context, key string) error {
			if key == pkroot.SSTKey(idx1.sstStore.sstBasePath, 995) {
				stalledCalls.Add(1)
				<-dlCtx.Done()
				return dlCtx.Err()
			}
			return nil
		},
	}

	ch.refreshRunning.Store(true)
	require.NoError(t, (&manifestRefreshTask{c: ch}).Execute(ctx))

	assert.EqualValues(t, 1, stalledCalls.Load(), "per-SST download timeout must abort the rest of the refresh pass")
	assert.Equal(t, v0Original, listSSTFiles(t, idx0.sstStore.dir), "partial download must be cleaned up on timeout")
	assert.Equal(t, v1Original, listSSTFiles(t, idx1.sstStore.dir), "partial download must be cleaned up on timeout")
	assert.EqualValues(t, 1, idx0.sstStore.version())
	assert.EqualValues(t, 1, idx1.sstStore.version())
	assert.False(t, ch.refreshRunning.Load(), "refreshRunning must be released after timeout")
}

func TestStepDoesNotClearStallSinceWhenSubmitHandoverLosesCAS(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, syncScheduler{})
	env.setParams(func(p *Params) {
		p.ActiveBytes = 1 << 30
		p.TailBytes = 1 << 30
		p.StallTimeout = 10 * time.Millisecond
		p.ManifestRefreshInterval = 0
	})
	ch := env.channel(0)
	idx := env.add(ch, "v0")

	base := time.Now().Add(-time.Second)
	t1 := tsoutil.ComposeTSByTime(base)
	t2 := tsoutil.ComposeTSByTime(base.Add(50 * time.Millisecond))
	require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1), TimeTick: t1}))
	ch.ObserveTimeTick(t1, WALTailSnapshot{CompletedTimeTick: t1})
	ch.ObserveTimeTick(t2, WALTailSnapshot{CompletedTimeTick: t2})
	require.Equal(t, t1, ch.stallSince.Load())

	// First pick the stall handover while idx is idle.
	picks, _ := ch.pickHandovers(time.Now())
	require.Len(t, picks, 1)
	require.Equal(t, flushTriggerStall, picks[0].trigger)

	// Simulate refreshIndex winning the CAS into scheduleRefresh AFTER pickHandovers
	// and BEFORE submitHandover runs.
	require.True(t, idx.schedule.running.CompareAndSwap(scheduleIdle, scheduleRefresh))
	ch.submitHandoverPicks(picks, idx)
	assert.Equal(t, t1, ch.stallSince.Load(), "stallSince must remain set when submitHandover loses CAS")

	// Once refresh finishes and releases the slot, submitting the stall pick succeeds and clears stallSince.
	idx.schedule.running.Store(scheduleIdle)
	ch.submitHandoverPicks(picks, idx)
	assert.Zero(t, ch.stallSince.Load(), "stallSince must clear once stall handover is actually submitted")
}

func TestInstallIfNewerDownloadTimeoutPreservesErrorMarks(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, syncScheduler{})
	ch := env.channel(0)
	idx := env.add(ch, "v0")
	basePath := idx.sstStore.sstBasePath

	sst1 := buildAndUploadCompactedSST(t, env.store, basePath, 970, []struct {
		pk  int64
		seg int64
	}{{1, 10}})

	idx.sstStore.remote = &hookDownloadStore{
		Store: env.store,
		onDownloadCtx: func(dlCtx context.Context, _ string) error {
			<-dlCtx.Done()
			return errors.Mark(errors.New("object corrupt right at deadline"), pkroot.ErrCorrupted)
		},
	}

	err := idx.sstStore.installIfNewer(ctx, idx.eng, ManifestView{
		Version:            2,
		SSTBasePath:        basePath,
		CheckpointTimeTick: 1,
		SSTs:               []sst.Info{sst1},
	}, nil, installGuard{
		downloadTimeout: 10 * time.Millisecond,
	})
	require.Error(t, err)
	assert.True(t, errors.Is(err, context.DeadlineExceeded), "must be marked DeadlineExceeded")
	assert.True(t, errors.Is(err, pkroot.ErrCorrupted), "must preserve original pkroot error mark")
}

func TestRecoveryInstallCleansPreRestartSSTsOnReset(t *testing.T) {
	ctx := context.Background()

	t.Run("reset before install cleans pre-restart sst dir", func(t *testing.T) {
		env := newTestEnv(t, syncScheduler{})
		ch := env.recoveredChannel(0, "v0")
		idx := ch.get("v0")
		basePath := idx.sstStore.sstBasePath

		sst1 := buildAndUploadCompactedSST(t, env.store, basePath, 971, []struct {
			pk  int64
			seg int64
		}{{1, 10}})
		require.NoError(t, os.MkdirAll(idx.sstStore.dir, 0o755))
		require.NoError(t, env.store.DownloadFile(ctx, pkroot.SSTKey(basePath, int64(sst1.ID)), sstPath(idx.sstStore.dir, sst1.ID)))
		require.NotEmpty(t, listSSTFiles(t, idx.sstStore.dir))

		idx.setCommitted(ManifestView{
			Version:            1,
			SSTBasePath:        basePath,
			CheckpointTimeTick: 5,
			SSTs:               []sst.Info{sst1},
		})
		_, err := idx.Reset(ctx, 10)
		require.NoError(t, err)

		require.NoError(t, idx.install(ctx))
		assert.True(t, idx.Ready())
		assert.Empty(t, listSSTFiles(t, idx.sstStore.dir), "pre-restart SSTs must be cleaned before MarkReady after Reset")
	})

	t.Run("reset during recovery install cleans reused pre-restart sst and discards download error", func(t *testing.T) {
		env := newTestEnv(t, syncScheduler{})
		ch := env.recoveredChannel(0, "v0")
		idx := ch.get("v0")
		basePath := idx.sstStore.sstBasePath

		sst1 := buildAndUploadCompactedSST(t, env.store, basePath, 972, []struct {
			pk  int64
			seg int64
		}{{1, 10}})
		sst2 := buildAndUploadCompactedSST(t, env.store, basePath, 973, []struct {
			pk  int64
			seg int64
		}{{2, 20}})
		// Pre-populate sst1 locally (simulating warm restart reuse with didDownload=false).
		require.NoError(t, os.MkdirAll(idx.sstStore.dir, 0o755))
		require.NoError(t, env.store.DownloadFile(ctx, pkroot.SSTKey(basePath, int64(sst1.ID)), sstPath(idx.sstStore.dir, sst1.ID)))

		idx.setCommitted(ManifestView{
			Version:            1,
			SSTBasePath:        basePath,
			CheckpointTimeTick: 5,
			SSTs:               []sst.Info{sst1, sst2},
		})
		idx.sstStore.remote = &hookDownloadStore{
			Store: env.store,
			onDownload: func(key string) error {
				if key == pkroot.SSTKey(basePath, int64(sst2.ID)) {
					_, err := idx.Reset(ctx, 10)
					require.NoError(t, err)
					return errors.Mark(errors.New("gc removed pre-reset sst"), pkroot.ErrCorrupted)
				}
				return nil
			},
		}

		require.NoError(t, idx.install(ctx), "concurrent Reset during recovery install must discard download error")
		assert.True(t, idx.Ready())
		assert.Empty(t, listSSTFiles(t, idx.sstStore.dir), "reused pre-restart SSTs must be cleaned when Reset supersedes recovery install")
	})
}

func TestUrgentSizePlusTailPreemptsRefreshOnCASLossAndPreservesRetryAt(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, syncScheduler{})
	env.setParams(func(p *Params) {
		p.ActiveBytes = 1 // tiny threshold so size trigger fires simultaneously with tail
		p.TailBytes = 100
		p.ManifestRefreshInterval = 0
	})
	ch := env.channel(0)
	idx := env.add(ch, "v0")

	require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1), TimeTick: 1}))
	ch.ObserveTimeTick(1, WALTailSnapshot{Bytes: 200, CompletedTimeTick: 1})

	// Evaluate while idle: pickFlushes selects flushTriggerSize, and walUrgent is idx.
	picks, preempt, walUrgent, _ := ch.evaluate(time.Now())
	require.Len(t, picks, 1)
	require.Equal(t, flushTriggerSize, picks[0].trigger)
	assert.Empty(t, preempt)
	require.Equal(t, idx, walUrgent)

	// Simulate refreshIndex winning CAS after evaluate and before submitHandoverPicks.
	canceled := make(chan struct{})
	idx.refreshMu.Lock()
	idx.refreshCancel = func() { close(canceled) }
	idx.refreshMu.Unlock()
	require.True(t, idx.schedule.running.CompareAndSwap(scheduleIdle, scheduleRefresh))

	ch.submitHandoverPicks(picks, walUrgent)
	select {
	case <-canceled:
	default:
		t.Fatal("expected size+tail urgent pick losing CAS to cancel concurrent refresh")
	}

	// While in scheduleRefresh with future retryAt, pickFlushes must still return retryAt
	// so the driver wakes when backoff expires to preempt the refresh.
	futureRetry := time.Now().Add(5 * time.Second)
	idx.schedule.retryAt.Store(futureRetry.UnixNano())
	_, _, _, next := ch.evaluate(time.Now())
	assert.Equal(t, futureRetry.UnixNano(), next.UnixNano(), "driver must retain retryAt timer while refreshing")
}

func TestManifestRefreshUnavailableEntriesShortCircuitPass(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, syncScheduler{})
	ch := env.channel(0)
	idx0 := env.add(ch, "v0")
	idx1 := env.add(ch, "v1")

	require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1), TimeTick: 1}))
	require.NoError(t, ch.Apply(ctx, "v1", Write{Puts: puts(20, 2), TimeTick: 2}))
	ch.ObserveTimeTick(2, WALTailSnapshot{})
	ch.step(farFuture)
	require.EqualValues(t, 1, idx0.sstStore.version())
	require.EqualValues(t, 1, idx1.sstStore.version())

	// Exercise the real DataCoord ToMerr -> merr.Status -> manifestServiceCommitter
	// decode path (where cockroachdb/errors marks do not survive protobuf Status).
	unavailStatus := merr.Status(pkroot.ToMerr(errors.Mark(errors.New("etcd unavailable"), pkroot.ErrUnavailable)))
	corruptStatus := merr.Status(pkroot.ToMerr(errors.Mark(errors.New("corrupt pointer"), pkroot.ErrCorrupted)))

	svc := &fakeManifestService{
		lookupResp: []*pkindexpb.ManifestPointerEntry{
			{Status: unavailStatus},
			{Status: unavailStatus},
		},
	}
	ch.m.cfg.Committer = NewManifestServiceCommitter(svc, &fakeObjectReader{})

	nodeID := paramtable.GetStringNodeID()
	beforeErr := testutil.ToFloat64(metrics.StreamingNodePKIndexManifestRefreshTotal.WithLabelValues(nodeID, refreshResultError))
	ch.refreshManifests(ctx)
	afterErr := testutil.ToFloat64(metrics.StreamingNodePKIndexManifestRefreshTotal.WithLabelValues(nodeID, refreshResultError))
	assert.Equal(t, beforeErr+1, afterErr, "retryable per-entry wire errors in a batch must aggregate to one error count")
	assert.True(t, svc.lookupReq.GetAllowCache())

	// Mixed fatal (corrupt pointer) + retryable (unavailable) entries: the fatal
	// entry is counted individually and the unavailable entry aggregates once.
	svc.lookupResp = []*pkindexpb.ManifestPointerEntry{
		{Status: corruptStatus},
		{Status: unavailStatus},
	}
	beforeMixed := testutil.ToFloat64(metrics.StreamingNodePKIndexManifestRefreshTotal.WithLabelValues(nodeID, refreshResultError))
	ch.refreshManifests(ctx)
	afterMixed := testutil.ToFloat64(metrics.StreamingNodePKIndexManifestRefreshTotal.WithLabelValues(nodeID, refreshResultError))
	assert.Equal(t, beforeMixed+2, afterMixed, "fatal entry must count individually while unavailable entry aggregates once")

	// Multi-batch short-circuit: with batch size 1 and 2 candidates, an
	// unavailable entry in batch 1 must skip batch 2 completely.
	origBatchSize := manifestRefreshBatchSize
	manifestRefreshBatchSize = 1
	t.Cleanup(func() { manifestRefreshBatchSize = origBatchSize })

	svc.lookupCalls = 0
	svc.lookupResp = []*pkindexpb.ManifestPointerEntry{
		{Status: unavailStatus},
	}
	beforeShortCircuit := testutil.ToFloat64(metrics.StreamingNodePKIndexManifestRefreshTotal.WithLabelValues(nodeID, refreshResultError))
	ch.refreshManifests(ctx)
	afterShortCircuit := testutil.ToFloat64(metrics.StreamingNodePKIndexManifestRefreshTotal.WithLabelValues(nodeID, refreshResultError))
	assert.Equal(t, 1, svc.lookupCalls, "unavailable batch must short-circuit subsequent batches")
	assert.Equal(t, beforeShortCircuit+1, afterShortCircuit)
}

func TestManifestRefreshPreemptionYieldsSchedulerWorker(t *testing.T) {
	ctx := context.Background()
	sched := nodescheduler.New(1)
	t.Cleanup(sched.Close)

	env := newTestEnv(t, sched)
	env.setParams(func(p *Params) {
		p.ActiveBytes = 1 << 30
		p.TailBytes = 1 << 30
		p.ManifestRefreshInterval = 0
	})
	ch := env.openChannel(0)
	ch.start(true)
	idx0 := env.add(ch, "v0")
	idx1 := env.add(ch, "v1")

	// Publish initial v1 manifests for both vchannels via explicit flush.
	require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1), TimeTick: 1}))
	require.NoError(t, ch.Apply(ctx, "v1", Write{Puts: puts(20, 1), TimeTick: 1}))
	ch.RequestFlush("v0", 1)
	ch.RequestFlush("v1", 1)
	ch.ObserveTimeTick(1, WALTailSnapshot{})
	require.Eventually(t, func() bool {
		return idx0.sstStore.version() == 1 && idx1.sstStore.version() == 1
	}, 10*time.Second, 20*time.Millisecond)

	// Stage compacted v2 manifests on both vchannels so the refresh pass has two
	// candidates to download.
	sst0 := buildAndUploadCompactedSST(t, env.store, idx0.sstStore.sstBasePath, 980, []struct {
		pk  int64
		seg int64
	}{{1, 10}})
	sst1 := buildAndUploadCompactedSST(t, env.store, idx1.sstStore.sstBasePath, 981, []struct {
		pk  int64
		seg int64
	}{{2, 20}})
	env.client.SetManifest("v0", &FakeManifest{
		View: ManifestView{
			Version:            2,
			SSTBasePath:        idx0.sstStore.sstBasePath,
			CheckpointTimeTick: 1,
			SSTs:               []sst.Info{sst0},
		},
		LastFlushTerm: ch.info.Term,
	})
	env.client.SetManifest("v1", &FakeManifest{
		View: ManifestView{
			Version:            2,
			SSTBasePath:        idx1.sstStore.sstBasePath,
			CheckpointTimeTick: 1,
			SSTs:               []sst.Info{sst1},
		},
		LastFlushTerm: ch.info.Term,
	})

	// Whichever candidate starts downloading first is preempted; if the refresh
	// pass moved on to the second candidate instead of yielding the 1-worker
	// scheduler, the second download would stall and block the urgent handover.
	firstEntered := make(chan *Index, 1)
	var firstClaimed atomic.Bool
	var secondEntered atomic.Bool
	hookFor := func(idx *Index, targetKey string) *hookDownloadStore {
		return &hookDownloadStore{
			Store: env.store,
			onDownloadCtx: func(dlCtx context.Context, key string) error {
				if key != targetKey || idx.schedule.running.Load() != scheduleRefresh {
					return nil
				}
				if firstClaimed.CompareAndSwap(false, true) {
					firstEntered <- idx
				} else {
					secondEntered.Store(true)
				}
				<-dlCtx.Done()
				return dlCtx.Err()
			},
		}
	}
	idx0.sstStore.remote = hookFor(idx0, pkroot.SSTKey(idx0.sstStore.sstBasePath, 980))
	idx1.sstStore.remote = hookFor(idx1, pkroot.SSTKey(idx1.sstStore.sstBasePath, 981))

	require.True(t, ch.refreshRunning.CompareAndSwap(false, true))
	sched.Submit(&manifestRefreshTask{c: ch}, nodescheduler.WithPriority(manifestRefreshPriority))

	var first *Index
	select {
	case first = <-firstEntered:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for refresh pass to start downloading first candidate")
	}

	// Trigger an urgent explicit flush on the first candidate. Preemption must
	// stop the entire refresh pass so the single worker immediately runs the
	// queued handover instead of downloading the second candidate.
	require.NoError(t, ch.Apply(ctx, first.vchannel, Write{Puts: puts(30, 2), TimeTick: 2}))
	ch.RequestFlush(first.vchannel, 2)
	ch.ObserveTimeTick(2, WALTailSnapshot{})

	require.Eventually(t, func() bool {
		return first.LastCommittedTimeTick() >= 2 && !ch.refreshRunning.Load()
	}, 10*time.Second, 20*time.Millisecond, "preempted refresh must yield the single scheduler worker promptly for urgent handover")
	assert.False(t, secondEntered.Load(), "refresh pass must not proceed to the second candidate after preemption")
}

type notifySubmitScheduler struct {
	nodescheduler.Scheduler
	onSubmit func(task nodescheduler.Task)
}

func (s *notifySubmitScheduler) Submit(task nodescheduler.Task, opts ...nodescheduler.Option) nodescheduler.TaskHandle {
	h := s.Scheduler.Submit(task, opts...)
	if s.onSubmit != nil {
		s.onSubmit(task)
	}
	return h
}

func TestManifestRefreshYieldsBetweenCandidatesForUrgentHandover(t *testing.T) {
	t.Run("same pchannel different vchannel urgent flush cuts in before remaining candidates", func(t *testing.T) {
		ctx := context.Background()
		baseSched := nodescheduler.New(1)
		t.Cleanup(baseSched.Close)

		handoverQueued := make(chan struct{})
		var handoverQueuedOnce sync.Once
		var requeuedSubmits atomic.Int32
		var watchingUrgent atomic.Bool
		sched := &notifySubmitScheduler{
			Scheduler: baseSched,
			onSubmit: func(task nodescheduler.Task) {
				switch tt := task.(type) {
				case *handoverTask:
					if watchingUrgent.Load() && tt.idx.vchannel == "v3" {
						handoverQueuedOnce.Do(func() { close(handoverQueued) })
					}
				case *manifestRefreshTask:
					if tt.probed {
						requeuedSubmits.Add(1)
					}
				}
			},
		}

		env := newTestEnv(t, sched)
		env.setParams(func(p *Params) {
			p.ActiveBytes = 1 << 30
			p.TailBytes = 1 << 30
			p.ManifestRefreshInterval = 0
		})
		ch := env.openChannel(0)
		ch.start(true)

		idx0 := env.add(ch, "v0")
		idx1 := env.add(ch, "v1")
		idx2 := env.add(ch, "v2")
		idxUrgent := env.add(ch, "v3")

		// Commit initial v1 manifests for all 4 vchannels.
		for i, vc := range []string{"v0", "v1", "v2", "v3"} {
			require.NoError(t, ch.Apply(ctx, vc, Write{Puts: puts(int64(10*(i+1)), int64(i+1)), TimeTick: 1}))
			ch.RequestFlush(vc, 1)
		}
		ch.ObserveTimeTick(1, WALTailSnapshot{})
		require.Eventually(t, func() bool {
			return idx0.sstStore.version() == 1 &&
				idx1.sstStore.version() == 1 &&
				idx2.sstStore.version() == 1 &&
				idxUrgent.sstStore.version() == 1
		}, 10*time.Second, 20*time.Millisecond)

		// Publish compacted v2 manifests for v0, v1, v2 (leaving v3 at v1).
		candidates := []*Index{idx0, idx1, idx2}
		targetKeys := make(map[*Index]string, len(candidates))
		for i, idx := range candidates {
			sstID := sst.ID(1010 + i)
			info := buildAndUploadCompactedSST(t, env.store, idx.sstStore.sstBasePath, sstID, []struct {
				pk  int64
				seg int64
			}{{int64(i + 1), int64(10 * (i + 1))}})
			env.client.SetManifest(idx.vchannel, &FakeManifest{
				View: ManifestView{
					Version:            2,
					SSTBasePath:        idx.sstStore.sstBasePath,
					CheckpointTimeTick: 1,
					SSTs:               []sst.Info{info},
				},
				LastFlushTerm: ch.info.Term,
			})
			targetKeys[idx] = pkroot.SSTKey(idx.sstStore.sstBasePath, int64(sstID))
		}

		firstStarted := make(chan struct{})
		releaseFirst := make(chan struct{})
		var firstClaimed atomic.Bool
		var remainingEntered atomic.Int32
		var urgentDoneBeforeRemaining atomic.Int32

		for _, idx := range candidates {
			idx := idx
			targetKey := targetKeys[idx]
			idx.sstStore.remote = &hookDownloadStore{
				Store: env.store,
				onDownloadCtx: func(dlCtx context.Context, key string) error {
					if key != targetKey || idx.schedule.running.Load() != scheduleRefresh {
						return nil
					}
					if firstClaimed.CompareAndSwap(false, true) {
						close(firstStarted)
						select {
						case <-releaseFirst:
							return nil
						case <-dlCtx.Done():
							return dlCtx.Err()
						}
					}
					remainingEntered.Add(1)
					if idxUrgent.LastCommittedTimeTick() >= 2 {
						urgentDoneBeforeRemaining.Add(1)
					}
					return nil
				},
			}
		}

		require.True(t, ch.refreshRunning.CompareAndSwap(false, true))
		sched.Submit(&manifestRefreshTask{c: ch}, nodescheduler.WithPriority(manifestRefreshPriority))

		select {
		case <-firstStarted:
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for first refresh candidate to start downloading")
		}

		// Queue an urgent explicit flush on v3 (different vchannel of the same
		// pchannel) while candidate A is downloading.
		watchingUrgent.Store(true)
		require.NoError(t, ch.Apply(ctx, "v3", Write{Puts: puts(50, 100), TimeTick: 2}))
		ch.RequestFlush("v3", 2)
		ch.ObserveTimeTick(2, WALTailSnapshot{})

		select {
		case <-handoverQueued:
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for urgent v3 handover to enqueue on scheduler")
		}

		// Release candidate A; v3's higher-priority handover must cut in before
		// requeued candidates B and C execute.
		close(releaseFirst)

		require.Eventually(t, func() bool {
			return idx0.sstStore.version() == 2 &&
				idx1.sstStore.version() == 2 &&
				idx2.sstStore.version() == 2 &&
				idxUrgent.LastCommittedTimeTick() >= 2 &&
				!ch.refreshRunning.Load()
		}, 10*time.Second, 20*time.Millisecond)

		assert.EqualValues(t, 2, requeuedSubmits.Load(), "3 candidates must requeue twice after first item")
		assert.EqualValues(t, 2, remainingEntered.Load(), "remaining candidates B and C must both refresh")
		assert.EqualValues(t, 2, urgentDoneBeforeRemaining.Load(), "urgent v3 handover must finish before candidates B and C start")

		env.client.mu.Lock()
		cachedCalls := len(env.client.cachedLookups)
		env.client.mu.Unlock()
		assert.Equal(t, 1, cachedCalls, "requeued refresh tasks must reuse probed queue without re-polling")
	})

	t.Run("different pchannel urgent flush cuts in on shared scheduler", func(t *testing.T) {
		ctx := context.Background()
		baseSched := nodescheduler.New(1)
		t.Cleanup(baseSched.Close)

		handoverQueued := make(chan struct{})
		var handoverQueuedOnce sync.Once
		var requeuedSubmits atomic.Int32
		var watchingUrgent atomic.Bool
		sched := &notifySubmitScheduler{
			Scheduler: baseSched,
			onSubmit: func(task nodescheduler.Task) {
				switch tt := task.(type) {
				case *handoverTask:
					if watchingUrgent.Load() && tt.idx.vchannel == "p1-v0" {
						handoverQueuedOnce.Do(func() { close(handoverQueued) })
					}
				case *manifestRefreshTask:
					if tt.probed {
						requeuedSubmits.Add(1)
					}
				}
			},
		}

		env := newTestEnv(t, sched)
		env.setParams(func(p *Params) {
			p.ActiveBytes = 1 << 30
			p.TailBytes = 1 << 30
			p.ManifestRefreshInterval = 0
		})
		ch0 := env.openChannel(0)
		ch0.start(true)
		ch1 := env.mgr.New(PChannelConfig{
			PChannel: types.PChannelInfo{Name: "test-dml_1", Term: testTerm},
			Seed:     0,
			OnFatal:  env.onFatal,
		})
		ch1.start(true)

		idx0 := env.add(ch0, "p0-v0")
		idx1 := env.add(ch0, "p0-v1")
		idxOther := env.add(ch1, "p1-v0")

		require.NoError(t, ch0.Apply(ctx, "p0-v0", Write{Puts: puts(10, 1), TimeTick: 1}))
		require.NoError(t, ch0.Apply(ctx, "p0-v1", Write{Puts: puts(20, 2), TimeTick: 1}))
		ch0.RequestFlush("p0-v0", 1)
		ch0.RequestFlush("p0-v1", 1)
		ch0.ObserveTimeTick(1, WALTailSnapshot{})

		require.NoError(t, ch1.Apply(ctx, "p1-v0", Write{Puts: puts(30, 3), TimeTick: 1}))
		ch1.RequestFlush("p1-v0", 1)
		ch1.ObserveTimeTick(1, WALTailSnapshot{})

		require.Eventually(t, func() bool {
			return idx0.sstStore.version() == 1 &&
				idx1.sstStore.version() == 1 &&
				idxOther.sstStore.version() == 1
		}, 10*time.Second, 20*time.Millisecond)

		candidates := []*Index{idx0, idx1}
		targetKeys := make(map[*Index]string, len(candidates))
		for i, idx := range candidates {
			sstID := sst.ID(1020 + i)
			info := buildAndUploadCompactedSST(t, env.store, idx.sstStore.sstBasePath, sstID, []struct {
				pk  int64
				seg int64
			}{{int64(i + 1), int64(10 * (i + 1))}})
			env.client.SetManifest(idx.vchannel, &FakeManifest{
				View: ManifestView{
					Version:            2,
					SSTBasePath:        idx.sstStore.sstBasePath,
					CheckpointTimeTick: 1,
					SSTs:               []sst.Info{info},
				},
				LastFlushTerm: ch0.info.Term,
			})
			targetKeys[idx] = pkroot.SSTKey(idx.sstStore.sstBasePath, int64(sstID))
		}

		firstStarted := make(chan struct{})
		releaseFirst := make(chan struct{})
		var firstClaimed atomic.Bool
		var secondEntered atomic.Int32
		var otherCommittedBeforeSecond atomic.Bool

		for _, idx := range candidates {
			idx := idx
			targetKey := targetKeys[idx]
			idx.sstStore.remote = &hookDownloadStore{
				Store: env.store,
				onDownloadCtx: func(dlCtx context.Context, key string) error {
					if key != targetKey || idx.schedule.running.Load() != scheduleRefresh {
						return nil
					}
					if firstClaimed.CompareAndSwap(false, true) {
						close(firstStarted)
						select {
						case <-releaseFirst:
							return nil
						case <-dlCtx.Done():
							return dlCtx.Err()
						}
					}
					secondEntered.Add(1)
					if idxOther.LastCommittedTimeTick() >= 2 {
						otherCommittedBeforeSecond.Store(true)
					}
					return nil
				},
			}
		}

		require.True(t, ch0.refreshRunning.CompareAndSwap(false, true))
		sched.Submit(&manifestRefreshTask{c: ch0}, nodescheduler.WithPriority(manifestRefreshPriority))

		select {
		case <-firstStarted:
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for pchannel 0 first refresh candidate to start")
		}

		// Trigger an urgent explicit flush on pchannel 1 while pchannel 0 is
		// refreshing its first candidate.
		watchingUrgent.Store(true)
		require.NoError(t, ch1.Apply(ctx, "p1-v0", Write{Puts: puts(40, 4), TimeTick: 2}))
		ch1.RequestFlush("p1-v0", 2)
		ch1.ObserveTimeTick(2, WALTailSnapshot{})

		select {
		case <-handoverQueued:
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for pchannel 1 urgent handover to enqueue on shared scheduler")
		}

		close(releaseFirst)

		require.Eventually(t, func() bool {
			return idx0.sstStore.version() == 2 &&
				idx1.sstStore.version() == 2 &&
				idxOther.LastCommittedTimeTick() >= 2 &&
				!ch0.refreshRunning.Load()
		}, 10*time.Second, 20*time.Millisecond)

		assert.EqualValues(t, 1, requeuedSubmits.Load(), "pchannel 0 must requeue its second candidate")
		assert.EqualValues(t, 1, secondEntered.Load(), "pchannel 0 second candidate must finish after yielding")
		assert.True(t, otherCommittedBeforeSecond.Load(), "pchannel 1 urgent handover must cut in before pchannel 0 second candidate")
	})

	t.Run("requeued task releases refreshRunning when pchannel closes before execution", func(t *testing.T) {
		ctx := context.Background()
		env := newTestEnv(t, syncScheduler{})
		ch := env.channel(0)
		idx := env.add(ch, "v0")

		ch.refreshRunning.Store(true)
		ch.Close()

		require.NoError(t, (&manifestRefreshTask{
			c:      ch,
			probed: true,
			queue:  []refreshWork{{idx: idx}},
		}).Execute(ctx))
		assert.False(t, ch.refreshRunning.Load(), "requeued task must release refreshRunning even when lifetime.Add fails on Close")
	})
}

func TestManifestRefreshAbortsBeforeInstallCommittedOnCancel(t *testing.T) {
	t.Run("cancelRefresh fires as last SST download completes", func(t *testing.T) {
		ctx := context.Background()
		env := newTestEnv(t, syncScheduler{})
		ch := env.channel(0)
		idx := env.add(ch, "v0")
		basePath := idx.sstStore.sstBasePath

		// Commit initial v1 manifest.
		require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1), TimeTick: 1}))
		ch.ObserveTimeTick(1, WALTailSnapshot{})
		ch.step(farFuture)
		require.EqualValues(t, 1, idx.sstStore.version())
		v1Files := listSSTFiles(t, idx.sstStore.dir)

		// Publish compacted v2 with two new remote SSTs.
		sst1 := buildAndUploadCompactedSST(t, env.store, basePath, 1050, []struct {
			pk  int64
			seg int64
		}{{1, 10}})
		sst2 := buildAndUploadCompactedSST(t, env.store, basePath, 1051, []struct {
			pk  int64
			seg int64
		}{{2, 20}})
		m2 := &FakeManifest{
			View: ManifestView{
				Version:            2,
				SSTBasePath:        basePath,
				CheckpointTimeTick: 1,
				SSTs:               []sst.Info{sst1, sst2},
			},
			LastFlushTerm: ch.info.Term,
		}
		env.client.SetManifest("v0", m2)

		var canceledOnLast atomic.Bool
		lastKey := pkroot.SSTKey(basePath, int64(sst2.ID))
		idx.sstStore.remote = &hookDownloadStore{
			Store: env.store,
			afterDownload: func(_ context.Context, key string) error {
				if key == lastKey {
					// Both SSTs are already written to disk when preemption arrives.
					canceledOnLast.Store(true)
					idx.cancelRefresh()
				}
				return nil
			},
		}

		nodeID := paramtable.GetStringNodeID()
		beforeErr := testutil.ToFloat64(metrics.StreamingNodePKIndexManifestRefreshTotal.WithLabelValues(nodeID, refreshResultError))
		beforeUpdated := testutil.ToFloat64(metrics.StreamingNodePKIndexManifestRefreshTotal.WithLabelValues(nodeID, refreshResultUpdated))

		stopPass := ch.refreshIndex(ctx, idx, FakeRecoveryManifest("v0", m2), nodeID)

		assert.True(t, canceledOnLast.Load())
		assert.True(t, stopPass, "preempted refresh right before InstallCommitted must stop the pass")
		assert.EqualValues(t, 1, idx.sstStore.version(), "InstallCommitted must not run after cancelRefresh")
		assert.Equal(t, v1Files, listSSTFiles(t, idx.sstStore.dir), "newly downloaded orphan SSTs must be removed while v1 SSTs remain intact")
		assert.EqualValues(t, 10, partitionOf(t, idx, 1))
		assert.Equal(t, beforeErr, testutil.ToFloat64(metrics.StreamingNodePKIndexManifestRefreshTotal.WithLabelValues(nodeID, refreshResultError)),
			"cancelRefresh preemption must not increment error metric")
		assert.Equal(t, beforeUpdated, testutil.ToFloat64(metrics.StreamingNodePKIndexManifestRefreshTotal.WithLabelValues(nodeID, refreshResultUpdated)))
		assert.Empty(t, env.fatalList())
	})

	t.Run("cancelRefresh fires when ReadManifest returns and all v2 SSTs exist locally", func(t *testing.T) {
		ctx := context.Background()
		env := newTestEnv(t, syncScheduler{})
		ch := env.channel(0)
		idx := env.add(ch, "v0")
		basePath := idx.sstStore.sstBasePath

		require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1), TimeTick: 1}))
		ch.ObserveTimeTick(1, WALTailSnapshot{})
		ch.step(farFuture)
		require.EqualValues(t, 1, idx.sstStore.version())
		v1Files := listSSTFiles(t, idx.sstStore.dir)

		// Pre-populate v2's SST locally so installIfNewer would reuse it without DownloadFile.
		sstLocal := buildAndUploadCompactedSST(t, env.store, basePath, 1052, []struct {
			pk  int64
			seg int64
		}{{1, 10}})
		require.NoError(t, env.store.DownloadFile(ctx, pkroot.SSTKey(basePath, int64(sstLocal.ID)), sstPath(idx.sstStore.dir, sstLocal.ID)))

		m2 := &FakeManifest{
			View: ManifestView{
				Version:            2,
				SSTBasePath:        basePath,
				CheckpointTimeTick: 1,
				CodecVersion:       codec.CurrentVersion,
				SSTs:               []sst.Info{sstLocal},
			},
			LastFlushTerm: ch.info.Term,
		}
		env.client.SetManifest("v0", m2)

		var downloadCalls atomic.Int32
		idx.sstStore.remote = &hookDownloadStore{
			Store: env.store,
			onDownload: func(string) error {
				downloadCalls.Add(1)
				return nil
			},
		}

		ans := FakeRecoveryManifest("v0", m2)
		env.mgr.cfg.Committer = &readCommitter{
			Committer: env.client,
			reads: map[string]func(context.Context) (ManifestView, error){
				ans.BodyKey: func(context.Context) (ManifestView, error) {
					idx.cancelRefresh()
					return m2.View, nil
				},
			},
		}

		nodeID := paramtable.GetStringNodeID()
		beforeErr := testutil.ToFloat64(metrics.StreamingNodePKIndexManifestRefreshTotal.WithLabelValues(nodeID, refreshResultError))
		beforeUpdated := testutil.ToFloat64(metrics.StreamingNodePKIndexManifestRefreshTotal.WithLabelValues(nodeID, refreshResultUpdated))

		stopPass := ch.refreshIndex(ctx, idx, ans, nodeID)

		assert.True(t, stopPass, "cancelRefresh firing at ReadManifest return must stop the pass")
		assert.EqualValues(t, 1, idx.sstStore.version(), "InstallCommitted must not run after cancelRefresh at ReadManifest return")
		assert.Zero(t, downloadCalls.Load(), "remote DownloadFile must not be called")
		expectedFiles := append(slices.Clone(v1Files), "1052.sst")
		assert.ElementsMatch(t, expectedFiles, listSSTFiles(t, idx.sstStore.dir), "existing local SSTs must remain untouched")
		assert.EqualValues(t, 10, partitionOf(t, idx, 1))
		assert.Equal(t, beforeErr, testutil.ToFloat64(metrics.StreamingNodePKIndexManifestRefreshTotal.WithLabelValues(nodeID, refreshResultError)))
		assert.Equal(t, beforeUpdated, testutil.ToFloat64(metrics.StreamingNodePKIndexManifestRefreshTotal.WithLabelValues(nodeID, refreshResultUpdated)))
		assert.Empty(t, env.fatalList())
	})

	t.Run("direct installIfNewer with abortOnCancel skips InstallCommitted on canceled ctx when all SSTs exist locally", func(t *testing.T) {
		ctx := context.Background()
		env := newTestEnv(t, syncScheduler{})
		ch := env.channel(0)
		idx := env.add(ch, "v0")
		basePath := idx.sstStore.sstBasePath

		require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1), TimeTick: 1}))
		ch.ObserveTimeTick(1, WALTailSnapshot{})
		ch.step(farFuture)
		require.EqualValues(t, 1, idx.sstStore.version())
		v1Files := listSSTFiles(t, idx.sstStore.dir)

		// Pre-populate v2's SST locally so resolveLocal reuses it without calling remote DownloadFile.
		sstLocal := buildAndUploadCompactedSST(t, env.store, basePath, 1053, []struct {
			pk  int64
			seg int64
		}{{1, 10}})
		require.NoError(t, env.store.DownloadFile(ctx, pkroot.SSTKey(basePath, int64(sstLocal.ID)), sstPath(idx.sstStore.dir, sstLocal.ID)))

		var downloadCalls atomic.Int32
		idx.sstStore.remote = &hookDownloadStore{
			Store: env.store,
			onDownload: func(string) error {
				downloadCalls.Add(1)
				return nil
			},
		}

		v2 := ManifestView{
			Version:            2,
			SSTBasePath:        basePath,
			CheckpointTimeTick: 1,
			SSTs:               []sst.Info{sstLocal},
		}
		canceledCtx, cancel := context.WithCancel(ctx)
		cancel()

		err := idx.sstStore.installIfNewer(canceledCtx, idx.eng, v2, nil, installGuard{
			checkEpoch:    true,
			epoch:         idx.resetEpoch(),
			resetTT:       &idx.resetTT,
			abortOnCancel: true,
		})
		require.ErrorIs(t, err, context.Canceled)
		assert.Zero(t, downloadCalls.Load(), "local SST must be reused without calling remote DownloadFile")
		assert.EqualValues(t, 1, idx.sstStore.version(), "InstallCommitted must not run when ctx is already canceled")
		expectedFiles := append(slices.Clone(v1Files), "1053.sst")
		assert.ElementsMatch(t, expectedFiles, listSSTFiles(t, idx.sstStore.dir), "existing local SSTs and installedPaths must remain untouched")
		assert.EqualValues(t, 10, partitionOf(t, idx, 1))
	})
}

func TestManifestRefreshSkipsUnsupportedCodecVersion(t *testing.T) {
	for _, tc := range []struct {
		name         string
		codecVersion uint32
	}{
		{name: "unversioned_zero", codecVersion: 0},
		{name: "future_version", codecVersion: codec.CurrentVersion + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			env := newTestEnv(t, syncScheduler{})
			ch := env.channel(0)
			idx := env.add(ch, "v0")

			require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1), TimeTick: 1}))
			ch.ObserveTimeTick(1, WALTailSnapshot{})
			ch.step(farFuture)
			require.EqualValues(t, 1, idx.sstStore.version())

			v1 := env.client.manifest("v0")
			env.client.SetRawManifest("v0", &FakeManifest{
				View: ManifestView{
					Version:            2,
					SSTBasePath:        v1.SSTBasePath,
					CheckpointTimeTick: v1.CheckpointTimeTick,
					CodecVersion:       tc.codecVersion,
					SSTs:               v1.SSTs,
				},
				LastFlushTerm: 1,
			})

			ch.refreshManifests(ctx)
			assert.EqualValues(t, 1, idx.sstStore.version(), "unsupported codec version must not be installed")
			assert.EqualValues(t, 10, partitionOf(t, idx, 1))
		})
	}
}
