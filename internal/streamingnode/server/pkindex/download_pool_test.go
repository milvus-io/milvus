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
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	pkroot "github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/engine"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestClampDownloadConcurrency(t *testing.T) {
	cases := []struct {
		procs int
		want  int
	}{
		{1, 8},
		{2, 8},
		{4, 16},
		{8, 32},
		{16, 64},
		{32, 64},
		{64, 64},
	}
	for _, tc := range cases {
		assert.Equal(t, tc.want, clampDownloadConcurrency(4*tc.procs), "procs=%d", tc.procs)
	}
	assert.Equal(t, clampDownloadConcurrency(4*runtime.GOMAXPROCS(0)), defaultDownloadConcurrency())
}

// hookStore wraps a FakeStore to observe and coordinate concurrent DownloadFile calls.
type hookStore struct {
	*FakeStore
	onDownload func(ctx context.Context, key, path string) error
}

func (h *hookStore) DownloadFile(ctx context.Context, key, path string) error {
	if h.onDownload != nil {
		if err := h.onDownload(ctx, key, path); err != nil {
			return err
		}
	}
	return h.FakeStore.DownloadFile(ctx, key, path)
}

func openDownloadTestIndex(t *testing.T, ch *PChannelIndexManager, vchannel string) *Index {
	t.Helper()
	idx, _, err := ch.OpenIndex(context.Background(), IndexSpec{
		VChannel:     vchannel,
		CollectionID: testCollectionID,
		IndexID:      testIndexID,
		PKDataType:   schemapb.DataType_Int64,
	})
	require.NoError(t, err)
	idx.MarkReady(context.Background())
	return idx
}

func newDownloadTestManager(t *testing.T, store pkroot.Store, concurrency int) *Manager {
	t.Helper()
	paramtable.Init()
	shared := engine.NewSharedResources(engine.SharedConfig{CacheBytes: 8 << 20})
	t.Cleanup(shared.Release)
	var nextID atomic.Int64
	mgr := NewManager(ManagerConfig{
		Root:                t.TempDir(),
		Shared:              shared,
		AllocID:             func(context.Context) (int64, error) { return nextID.Add(1), nil },
		Store:               store,
		StorageRootPath:     fakeStorageRoot,
		Committer:           newFakeCommitter(),
		Sched:               syncScheduler{},
		Params:              defaultTestParams,
		DownloadConcurrency: concurrency,
	})
	t.Cleanup(mgr.Close)
	return mgr
}

func TestSSTStoreConcurrentDownloadsSingleVChannel(t *testing.T) {
	ctx := context.Background()
	base := newFakeStore()
	const numTables = 8
	const targetParallel = 4

	var active, peak atomic.Int32
	allReached := make(chan struct{})
	var closeOnce sync.Once

	hs := &hookStore{
		FakeStore: base,
		onDownload: func(dlCtx context.Context, key, path string) error {
			cur := active.Add(1)
			defer active.Add(-1)
			for {
				old := peak.Load()
				if cur <= old || peak.CompareAndSwap(old, cur) {
					break
				}
			}
			if cur >= targetParallel {
				closeOnce.Do(func() { close(allReached) })
			}
			select {
			case <-allReached:
				return nil
			case <-dlCtx.Done():
				return dlCtx.Err()
			case <-time.After(5 * time.Second):
				return errors.New("timed out waiting for concurrent downloads")
			}
		},
	}

	mgr := newDownloadTestManager(t, hs, targetParallel)
	ch := mgr.New(PChannelConfig{
		PChannel: types.PChannelInfo{Name: "test-dml_0", Term: testTerm},
		OnFatal:  func(error) {},
	})
	t.Cleanup(ch.Close)
	idx := openDownloadTestIndex(t, ch, "v0")

	ssts := make([]sst.Info, 0, numTables)
	for i := 0; i < numTables; i++ {
		info := buildAndUploadCompactedSST(t, base, idx.sstStore.sstBasePath, sst.ID(100+i), []struct {
			pk  int64
			seg int64
		}{{int64(i + 1), int64(100 + i)}})
		ssts = append(ssts, info)
	}

	m := ManifestView{
		Version:            1,
		SSTBasePath:        idx.sstStore.sstBasePath,
		CheckpointTimeTick: 10,
		SSTs:               ssts,
	}
	require.NoError(t, idx.sstStore.installIfNewer(ctx, idx.eng, m, nil, installGuard{}))

	assert.Equal(t, int32(targetParallel), peak.Load(), "single vchannel must download concurrently up to pool limit")
	assert.Equal(t, int32(0), active.Load())
	for i := 0; i < numTables; i++ {
		assert.EqualValues(t, 100+i, partitionOf(t, idx, int64(i+1)))
	}
}

func TestSSTStoreNodeWideConcurrencyBound(t *testing.T) {
	ctx := context.Background()
	base := newFakeStore()
	const (
		poolLimit = 4
		numVCs    = 4
		sstsPerVC = 6
	)

	var active, peak atomic.Int32
	hs := &hookStore{
		FakeStore: base,
		onDownload: func(dlCtx context.Context, key, path string) error {
			cur := active.Add(1)
			defer active.Add(-1)
			for {
				old := peak.Load()
				if cur <= old || peak.CompareAndSwap(old, cur) {
					break
				}
			}
			select {
			case <-time.After(10 * time.Millisecond):
				return nil
			case <-dlCtx.Done():
				return dlCtx.Err()
			}
		},
	}

	mgr := newDownloadTestManager(t, hs, poolLimit)
	ch := mgr.New(PChannelConfig{
		PChannel: types.PChannelInfo{Name: "test-dml_0", Term: testTerm},
		OnFatal:  func(error) {},
	})
	t.Cleanup(ch.Close)

	indexes := make([]*Index, numVCs)
	manifests := make([]ManifestView, numVCs)
	for vc := 0; vc < numVCs; vc++ {
		name := "vc-" + string(rune('a'+vc))
		idx := openDownloadTestIndex(t, ch, name)
		indexes[vc] = idx

		ssts := make([]sst.Info, 0, sstsPerVC)
		for j := 0; j < sstsPerVC; j++ {
			id := sst.ID(1000*vc + j + 1)
			info := buildAndUploadCompactedSST(t, base, idx.sstStore.sstBasePath, id, []struct {
				pk  int64
				seg int64
			}{{int64(j + 1), int64(id)}})
			ssts = append(ssts, info)
		}
		manifests[vc] = ManifestView{
			Version:            1,
			SSTBasePath:        idx.sstStore.sstBasePath,
			CheckpointTimeTick: 10,
			SSTs:               ssts,
		}
	}

	var wg sync.WaitGroup
	errs := make([]error, numVCs)
	for vc := 0; vc < numVCs; vc++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs[i] = indexes[i].sstStore.installIfNewer(ctx, indexes[i].eng, manifests[i], nil, installGuard{})
		}(vc)
	}
	wg.Wait()

	for vc := 0; vc < numVCs; vc++ {
		require.NoError(t, errs[vc])
		for j := 0; j < sstsPerVC; j++ {
			assert.EqualValues(t, int64(1000*vc+j+1), partitionOf(t, indexes[vc], int64(j+1)))
		}
	}
	assert.Greater(t, peak.Load(), int32(1), "downloads across vchannels must run concurrently")
	assert.LessOrEqual(t, peak.Load(), int32(poolLimit), "node-wide concurrency must never exceed pool limit")
	assert.Equal(t, int32(0), active.Load())
}

func TestSSTStoreDownloadErrorCancelsSiblingsAndCleansOrphans(t *testing.T) {
	ctx := context.Background()
	base := newFakeStore()

	goodDownloaded := make(chan struct{})
	slowStarted := make(chan struct{}, 2)
	siblingCanceled := make(chan struct{}, 4)

	var goodKey, badKey string
	hs := &hookStore{
		FakeStore: base,
		onDownload: func(dlCtx context.Context, key, path string) error {
			switch key {
			case goodKey:
				if err := base.DownloadFile(dlCtx, key, path); err != nil {
					return err
				}
				close(goodDownloaded)
				return nil
			case badKey:
				<-goodDownloaded
				<-slowStarted
				return errors.Mark(errors.New("missing sst"), pkroot.ErrCorrupted)
			default:
				slowStarted <- struct{}{}
				<-dlCtx.Done()
				siblingCanceled <- struct{}{}
				return dlCtx.Err()
			}
		},
	}

	mgr := newDownloadTestManager(t, hs, 4)
	ch := mgr.New(PChannelConfig{
		PChannel: types.PChannelInfo{Name: "test-dml_0", Term: testTerm},
		OnFatal:  func(error) {},
	})
	t.Cleanup(ch.Close)
	idx := openDownloadTestIndex(t, ch, "v0")

	goodInfo := buildAndUploadCompactedSST(t, base, idx.sstStore.sstBasePath, 201, []struct {
		pk  int64
		seg int64
	}{{1, 10}})
	goodKey = pkroot.SSTKey(idx.sstStore.sstBasePath, 201)
	badKey = pkroot.SSTKey(idx.sstStore.sstBasePath, 202)
	slow1 := buildAndUploadCompactedSST(t, base, idx.sstStore.sstBasePath, 203, []struct {
		pk  int64
		seg int64
	}{{2, 20}})
	slow2 := buildAndUploadCompactedSST(t, base, idx.sstStore.sstBasePath, 204, []struct {
		pk  int64
		seg int64
	}{{3, 30}})

	// Note: goodKey already downloaded inside onDownload; avoid double-writing by
	// letting FakeStore overwrite idempotently via atomic temp+rename.
	m := ManifestView{
		Version:            1,
		SSTBasePath:        idx.sstStore.sstBasePath,
		CheckpointTimeTick: 10,
		SSTs:               []sst.Info{goodInfo, {ID: 202, Size: 128}, slow1, slow2},
	}
	err := idx.sstStore.installIfNewer(ctx, idx.eng, m, nil, installGuard{})
	require.Error(t, err)
	assert.True(t, errors.Is(err, pkroot.ErrCorrupted), "root cause error must not be masked by sibling cancel; got %v", err)

	// Sibling downloads must have observed cancellation.
	assert.GreaterOrEqual(t, len(siblingCanceled), 1)
	// Orphan file 201.sst must have been cleaned up.
	assert.Empty(t, listSSTFiles(t, idx.sstStore.dir))
}

func TestSSTStoreDownloadContextCancellation(t *testing.T) {
	base := newFakeStore()
	started := make(chan struct{}, 8)

	hs := &hookStore{
		FakeStore: base,
		onDownload: func(dlCtx context.Context, key, path string) error {
			started <- struct{}{}
			<-dlCtx.Done()
			return dlCtx.Err()
		},
	}

	mgr := newDownloadTestManager(t, hs, 2)
	ch := mgr.New(PChannelConfig{
		PChannel: types.PChannelInfo{Name: "test-dml_0", Term: testTerm},
		OnFatal:  func(error) {},
	})
	t.Cleanup(ch.Close)
	idx := openDownloadTestIndex(t, ch, "v0")

	ssts := make([]sst.Info, 0, 6)
	for i := 0; i < 6; i++ {
		info := buildAndUploadCompactedSST(t, base, idx.sstStore.sstBasePath, sst.ID(300+i), []struct {
			pk  int64
			seg int64
		}{{int64(i + 1), int64(300 + i)}})
		ssts = append(ssts, info)
	}

	dlCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- idx.sstStore.installIfNewer(dlCtx, idx.eng, ManifestView{
			Version:            1,
			SSTBasePath:        idx.sstStore.sstBasePath,
			CheckpointTimeTick: 10,
			SSTs:               ssts,
		}, nil, installGuard{})
	}()

	// Wait until both pool slots are occupied, so remaining items are blocked in acquire().
	<-started
	<-started
	cancel()

	select {
	case err := <-done:
		require.Error(t, err)
		assert.True(t, errors.Is(err, context.Canceled), "got %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("installIfNewer did not return promptly after context cancellation")
	}
	assert.Empty(t, listSSTFiles(t, idx.sstStore.dir))
}

func TestDownloadPoolCloseDrainsAndRejectsNewWork(t *testing.T) {
	p := newDownloadPool(2)

	started := make(chan struct{}, 2)
	release := make(chan struct{})
	runDone := make(chan error, 1)
	go func() {
		runDone <- p.run(context.Background(), 2, 0, func(ctx context.Context, i int) error {
			started <- struct{}{}
			<-release
			return nil
		})
	}()

	<-started
	<-started
	closeDone := make(chan struct{})
	go func() {
		p.close()
		close(closeDone)
	}()

	select {
	case <-closeDone:
		t.Fatal("close must wait for in-flight downloads to drain")
	case <-time.After(20 * time.Millisecond):
	}

	close(release)
	require.NoError(t, <-runDone)
	<-closeDone

	// Subsequent close is a safe no-op.
	p.close()

	// Subsequent run returns errDownloadPoolClosed (marked ErrUnavailable).
	err := p.run(context.Background(), 1, 0, func(ctx context.Context, i int) error { return nil })
	require.Error(t, err)
	assert.True(t, errors.Is(err, errDownloadPoolClosed))
	assert.True(t, errors.Is(err, pkroot.ErrUnavailable))
}

func TestSSTStoreDownloadTimeoutCoversPoolAcquireWait(t *testing.T) {
	ctx := context.Background()
	base := newFakeStore()

	// Saturate a 1-slot downloadPool with a stalled download on v0 (no timeout),
	// then invoke installIfNewer on v1 with a short downloadTimeout and verify
	// acquire does not block indefinitely.
	v0Started := make(chan struct{})
	releaseV0 := make(chan struct{})
	var v0Key string

	hs := &hookStore{
		FakeStore: base,
		onDownload: func(dlCtx context.Context, key, path string) error {
			if key == v0Key {
				close(v0Started)
				select {
				case <-releaseV0:
					return nil
				case <-dlCtx.Done():
					return dlCtx.Err()
				}
			}
			return nil
		},
	}

	mgr := newDownloadTestManager(t, hs, 1)
	ch := mgr.New(PChannelConfig{
		PChannel: types.PChannelInfo{Name: "test-dml_0", Term: testTerm},
		OnFatal:  func(error) {},
	})
	t.Cleanup(ch.Close)
	idx0 := openDownloadTestIndex(t, ch, "v0")
	idx1 := openDownloadTestIndex(t, ch, "v1")

	sst0 := buildAndUploadCompactedSST(t, base, idx0.sstStore.sstBasePath, 401, []struct {
		pk  int64
		seg int64
	}{{1, 10}})
	v0Key = pkroot.SSTKey(idx0.sstStore.sstBasePath, 401)
	sst1a := buildAndUploadCompactedSST(t, base, idx1.sstStore.sstBasePath, 402, []struct {
		pk  int64
		seg int64
	}{{2, 20}})
	sst1b := buildAndUploadCompactedSST(t, base, idx1.sstStore.sstBasePath, 403, []struct {
		pk  int64
		seg int64
	}{{3, 30}})

	v0Done := make(chan error, 1)
	go func() {
		v0Done <- idx0.sstStore.installIfNewer(ctx, idx0.eng, ManifestView{
			Version:            1,
			SSTBasePath:        idx0.sstStore.sstBasePath,
			CheckpointTimeTick: 10,
			SSTs:               []sst.Info{sst0},
		}, nil, installGuard{})
	}()
	<-v0Started

	// Both n==1 and n>1 paths must time out promptly while waiting for a pool slot.
	for _, ssts := range [][]sst.Info{{sst1a}, {sst1a, sst1b}} {
		start := time.Now()
		err := idx1.sstStore.installIfNewer(ctx, idx1.eng, ManifestView{
			Version:            1,
			SSTBasePath:        idx1.sstStore.sstBasePath,
			CheckpointTimeTick: 10,
			SSTs:               ssts,
		}, nil, installGuard{
			downloadTimeout: 30 * time.Millisecond,
		})
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Less(t, time.Since(start), 2*time.Second)
	}
	assert.Empty(t, listSSTFiles(t, idx1.sstStore.dir))

	// Release v0 and confirm pool slot is healthy and reusable.
	close(releaseV0)
	require.NoError(t, <-v0Done)
	require.NoError(t, idx1.sstStore.installIfNewer(ctx, idx1.eng, ManifestView{
		Version:            1,
		SSTBasePath:        idx1.sstStore.sstBasePath,
		CheckpointTimeTick: 10,
		SSTs:               []sst.Info{sst1a, sst1b},
	}, nil, installGuard{
		downloadTimeout: time.Second,
	}))
	assert.EqualValues(t, 20, partitionOf(t, idx1, 2))
	assert.EqualValues(t, 30, partitionOf(t, idx1, 3))
}
