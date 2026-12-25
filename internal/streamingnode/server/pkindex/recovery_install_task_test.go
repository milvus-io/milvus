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
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	pkroot "github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/dedup"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestApplyOfADeleteBeforeTheInstallWritesEveryTombstone(t *testing.T) {
	ctx := context.Background()
	idx := newTestIndex(t)
	// A committed table with pk 1 and 2, from a handover of another life.
	idx.insert(t, 1, 1, 2)
	idx.observed.Store(50)
	p, err := idx.prepare(ctx)
	require.NoError(t, err)
	require.NotNil(t, p)
	ref := p.request.AddSSTs[0]
	require.NoError(t, idx.store.UploadFile(ctx, pkroot.SSTKey(idx.sstStore.sstBasePath, int64(ref.ID)), p.local[ref.ID]))
	view := ManifestView{Version: 1, SSTBasePath: idx.sstStore.sstBasePath, CheckpointTimeTick: 50, SSTs: []sst.Info{ref}}

	// Restart: empty engine, not ready, the delete of pk 1 is applied before the install.
	idx.reopen(t)
	idx.setCommitted(view)
	_, err = idx.Apply(ctx, Write{Deletes: int64PKs(1), TimeTick: 60})
	require.NoError(t, err)
	require.NoError(t, idx.install(ctx))
	require.True(t, idx.Ready())

	g, err := idx.Decider().Decide(ctx, insertRequest(1, 2))
	require.NoError(t, err)
	assert.Equal(t, int64PKs(2), g.CompanionDeletePKs(), "pk 1 stays deleted after the install")
	g.NotAppended()
}

func TestInstallReconcilesTheSSTDir(t *testing.T) {
	ctx := context.Background()
	idx := openTestIndex(t)
	dir := idx.sstStore.dir
	require.NoError(t, os.MkdirAll(dir, 0o755))
	stale := filepath.Join(dir, "99.sst")
	partial := filepath.Join(dir, "5.sst.download-abc")
	require.NoError(t, os.WriteFile(stale, []byte("x"), 0o600))
	require.NoError(t, os.WriteFile(partial, []byte("x"), 0o600))
	idx.setCommitted(ManifestView{Version: 1, CheckpointTimeTick: 1})
	require.NoError(t, idx.install(ctx))
	assert.NoFileExists(t, stale)
	assert.NoFileExists(t, partial)
	assert.True(t, idx.Ready())
}

func TestInstallReusesMatchingLocalAndRedownloadsWrongSize(t *testing.T) {
	ctx := context.Background()
	idx := newTestIndex(t)
	idx.insert(t, 1, 1, 2)
	idx.observed.Store(50)
	p, err := idx.prepare(ctx)
	require.NoError(t, err)
	require.NotNil(t, p)
	ref := p.request.AddSSTs[0]
	require.NoError(t, idx.store.UploadFile(ctx, pkroot.SSTKey(idx.sstStore.sstBasePath, int64(ref.ID)), p.local[ref.ID]))
	view := ManifestView{Version: 1, SSTBasePath: idx.sstStore.sstBasePath, CheckpointTimeTick: 50, SSTs: []sst.Info{ref}}

	// Warm restart with matching local copy: zero downloads.
	idx.reopen(t)
	idx.setCommitted(view)
	beforeDownloads := idx.store.downloads.Load()
	require.NoError(t, idx.install(ctx))
	assert.Equal(t, beforeDownloads, idx.store.downloads.Load(), "matching local table is reused")
	assert.EqualValues(t, 1, idx.partitionOf(t, 1))

	// Restart with truncated local copy: wrong size triggers redownload.
	idx.reopen(t)
	idx.setCommitted(view)
	require.NoError(t, os.WriteFile(sstPath(idx.sstStore.dir, ref.ID), []byte("short"), 0o600))
	require.NoError(t, idx.install(ctx))
	assert.Equal(t, beforeDownloads+1, idx.store.downloads.Load(), "wrong-size local table is redownloaded")
	assert.EqualValues(t, 1, idx.partitionOf(t, 1))
}

func TestInstallWithoutAManifestOnlyMarksReady(t *testing.T) {
	idx := openTestIndex(t)
	dir := idx.sstStore.dir
	require.NoError(t, os.MkdirAll(dir, 0o755))
	stale := filepath.Join(dir, "99.sst")
	partial := filepath.Join(dir, "5.sst.download-abc")
	require.NoError(t, os.WriteFile(stale, []byte("x"), 0o600))
	require.NoError(t, os.WriteFile(partial, []byte("x"), 0o600))
	require.False(t, idx.Ready())
	require.NoError(t, idx.install(context.Background()))
	assert.NoFileExists(t, stale)
	assert.NoFileExists(t, partial)
	assert.True(t, idx.Ready())
	assert.Equal(t, int64(0), idx.sstStore.version())
}

func TestMarkReadySignalsHandoverDriver(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	m := env.Manager.New(PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 1}})
	t.Cleanup(m.Close)
	idx, _, err := m.OpenIndex(ctx, IndexSpec{VChannel: "v1", CollectionID: 1, IndexID: testIndexID, PKDataType: schemapb.DataType_Int64})
	require.NoError(t, err)
	require.False(t, idx.Ready())

	// Make the unready index dirty and flush-requested past lastObserved so a
	// handover becomes due the moment MarkReady makes it eligible.
	_, err = idx.Apply(ctx, Write{Puts: []Put{{PK: dedup.Int64PK(1), PartitionID: 7}}, TimeTick: 11})
	require.NoError(t, err)
	m.RequestFlush("v1", 12)
	m.ObserveTimeTick(12, WALTailSnapshot{})
	assert.False(t, m.wantsHandover(), "unready index is not yet eligible for handover")
	select {
	case <-m.wake:
	default:
	}

	idx.MarkReady(ctx)
	assert.True(t, m.wantsHandover())
	select {
	case <-m.wake:
	default:
		t.Fatal("MarkReady must signal the handover driver when a handover is due")
	}
}

func TestInstallRetriesAfterAFailedDownload(t *testing.T) {
	ctx := context.Background()
	idx := newTestIndex(t)
	var refs []sst.Info
	for i, tt := range []uint64{50, 60} {
		idx.insert(t, 1, int64(2*i+1), int64(2*i+2))
		idx.observed.Store(tt)
		p, err := idx.prepare(ctx)
		require.NoError(t, err)
		require.NotNil(t, p)
		for _, ref := range p.request.AddSSTs {
			require.NoError(t, idx.store.UploadFile(ctx, pkroot.SSTKey(idx.sstStore.sstBasePath, int64(ref.ID)), p.local[ref.ID]))
			if i == 0 || ref.ID != refs[0].ID {
				refs = append(refs, ref)
			}
		}
		if i == 0 {
			require.NoError(t, idx.sstStore.installIfNewer(ctx, idx.eng, ManifestView{Version: 1, SSTBasePath: idx.sstStore.sstBasePath, CheckpointTimeTick: tt, SSTs: refs}, p.local, installGuard{}, p.gens...))
			idx.pending.Store(nil)
		}
	}
	require.Len(t, refs, 2)
	view := ManifestView{Version: 2, SSTBasePath: idx.sstStore.sstBasePath, CheckpointTimeTick: 60, SSTs: refs}
	dir := idx.sstStore.dir

	idx.reopen(t)
	idx.setCommitted(view)
	for _, ref := range refs {
		require.NoError(t, os.RemoveAll(sstPath(dir, ref.ID)))
	}
	idx.store.FailDownloads(1)
	require.Error(t, idx.install(ctx))
	assert.False(t, idx.Ready())
	assert.Equal(t, int64(0), idx.sstStore.version())
	idx.recoveredMu.Lock()
	assert.NotNil(t, idx.recovered, "failed install must retain recovered view for retry")
	idx.recoveredMu.Unlock()

	require.NoError(t, idx.install(ctx))
	assert.True(t, idx.Ready())
	assert.Equal(t, int64(2), idx.sstStore.version())
	idx.recoveredMu.Lock()
	assert.Nil(t, idx.recovered, "successful install clears startup recovered view")
	idx.recoveredMu.Unlock()
	for _, ref := range refs {
		assert.FileExists(t, sstPath(dir, ref.ID))
	}
	require.NoError(t, idx.install(ctx))
	assert.True(t, idx.Ready())
	for _, ref := range refs {
		assert.FileExists(t, sstPath(dir, ref.ID), "idempotent second install must keep installed SSTs")
	}
}

// committedTable builds one committed table of vchannel v1 in a first life
// of the pchannel: it writes rows, prepares a handover, uploads the table
// and returns the manifest view that lists it. The local committed copy is
// removed when keepLocal is false, so an install must download the table.
func committedTable(t *testing.T, env *FakeEnv, keepLocal bool) ManifestView {
	ctx := context.Background()
	m := env.Manager.New(PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 1}})
	idx, _, err := m.OpenIndex(ctx, IndexSpec{VChannel: "v1", CollectionID: 1, IndexID: testIndexID, PKDataType: schemapb.DataType_Int64})
	require.NoError(t, err)
	idx.MarkReady(ctx)
	insert(t, m, idx, 1, 1, 2, 3)
	m.ObserveTimeTick(50, WALTailSnapshot{})
	p, err := idx.prepare(ctx)
	require.NoError(t, err)
	require.NotNil(t, p)
	ref := p.request.AddSSTs[0]
	store := env.Manager.cfg.Store.(*FakeStore)
	require.NoError(t, store.UploadFile(ctx, pkroot.SSTKey(idx.sstStore.sstBasePath, int64(ref.ID)), p.local[ref.ID]))
	view := ManifestView{Version: 1, SSTBasePath: idx.sstStore.sstBasePath, CheckpointTimeTick: 50, SSTs: []sst.Info{ref}}
	if !keepLocal {
		require.NoError(t, os.Remove(sstPath(idx.sstStore.dir, ref.ID)))
	}
	m.Close()
	require.Nil(t, env.Manager.GetForTest("p"))
	return view
}

func TestInstallTaskRetriesAndMarksReady(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	view := committedTable(t, env, false)

	env.Committer.SetManifest("v1", &FakeManifest{View: view})
	store := env.Manager.cfg.Store.(*FakeStore)
	store.FailDownloads(2)
	sched := nodescheduler.New(2)
	t.Cleanup(sched.Close)
	rec, err := Recover(ctx, env.Manager, RecoveryParam{
		PChannelConfig: PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 2}},
		Metas:          map[string]*streamingpb.VChannelMeta{"v1": testMeta("v1", 1, schemapb.DataType_Int64, false)},
		Sched:          sched,
	})
	require.NoError(t, err)
	t.Cleanup(func() { rec.Close(ctx) })
	idx := env.Manager.GetForTest("p").get("v1")
	require.NotNil(t, idx)
	assert.Equal(t, uint64(50), idx.LastCommittedTimeTick())
	assert.False(t, idx.Ready(), "not before Run")

	require.NoError(t, rec.Run(ctx))
	rec.mu.Lock()
	assert.Nil(t, rec.pending, "Run clears one-shot pending slice after submitting installs")
	rec.mu.Unlock()
	require.Eventually(t, idx.Ready, 10*time.Second, 10*time.Millisecond)
	assert.Equal(t, int64(1), idx.sstStore.version())
}

func TestInstallTaskReportsAMissingObjectAsFatal(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	view := ManifestView{Version: 1, SSTBasePath: "root/1/v1", CheckpointTimeTick: 50, SSTs: []sst.Info{{ID: 77, Size: 10}}}
	env.Committer.SetManifest("v1", &FakeManifest{View: view})
	sched := nodescheduler.New(2)
	t.Cleanup(sched.Close)
	counter := metrics.StreamingNodePKIndexFatalTotal.WithLabelValues(paramtable.GetStringNodeID(), errorClassCorrupted)
	before := testutil.ToFloat64(counter)

	var mu sync.Mutex
	var fatals []error
	rec, err := Recover(ctx, env.Manager, RecoveryParam{
		PChannelConfig: PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 2}, OnFatal: func(err error) {
			mu.Lock()
			defer mu.Unlock()
			fatals = append(fatals, err)
		}},
		Metas: map[string]*streamingpb.VChannelMeta{"v1": testMeta("v1", 1, schemapb.DataType_Int64, false)},
		Sched: sched,
	})
	require.NoError(t, err)
	t.Cleanup(func() { rec.Close(ctx) })
	require.NoError(t, rec.Run(ctx))

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(fatals) == 1
	}, 10*time.Second, 10*time.Millisecond)
	mu.Lock()
	fatal := fatals[0]
	mu.Unlock()
	assert.True(t, errors.Is(fatal, pkroot.ErrCorrupted), "got %v", fatal)
	assert.False(t, env.Manager.GetForTest("p").get("v1").Ready())
	assert.Equal(t, before+1, testutil.ToFloat64(counter), "the install fatal counts in the metric")
}

func TestInstallTaskStopsAtClose(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	view := committedTable(t, env, false)
	env.Committer.SetManifest("v1", &FakeManifest{View: view})
	store := env.Manager.cfg.Store.(*FakeStore)
	store.FailDownloads(1 << 30) // every download fails: the install retries until it is canceled
	sched := nodescheduler.New(2)
	t.Cleanup(sched.Close)
	rec, err := Recover(ctx, env.Manager, RecoveryParam{
		PChannelConfig: PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 2}},
		Metas:          map[string]*streamingpb.VChannelMeta{"v1": testMeta("v1", 1, schemapb.DataType_Int64, false)},
		Sched:          sched,
	})
	require.NoError(t, err)
	require.NoError(t, rec.Run(ctx))
	time.Sleep(50 * time.Millisecond) // let the task start its retries
	done := make(chan struct{})
	go func() {
		rec.Close(ctx)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Close did not return while an install retries")
	}
	assert.Nil(t, env.Manager.GetForTest("p"))
}

func TestInstallTaskEndsWhenTheIndexCloses(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	view := committedTable(t, env, false)
	store := env.Manager.cfg.Store.(*FakeStore)
	store.FailDownloads(1 << 30) // every download fails: the install retries until the Index closes
	m := env.Manager.New(PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 2}})
	t.Cleanup(m.Close)
	idx, _, err := m.OpenIndex(ctx, IndexSpec{VChannel: "v1", CollectionID: 1, IndexID: testIndexID, PKDataType: schemapb.DataType_Int64})
	require.NoError(t, err)
	idx.setCommitted(view)

	sched := nodescheduler.New(1)
	t.Cleanup(sched.Close)
	var mu sync.Mutex
	var fatals []error
	handle := sched.Submit(&installTask{
		idx: idx,
		onFatal: func(err error) {
			mu.Lock()
			defer mu.Unlock()
			fatals = append(fatals, err)
		},
		logger: mlog.With(),
	}, nodescheduler.WithBackoff(installBackoffConfig(env.Manager.cfg.Params())))

	time.Sleep(50 * time.Millisecond) // let the task start its retries
	m.remove(ctx, "v1")
	waitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	require.NoError(t, handle.Wait(waitCtx), "installTask must end cleanly after the Index closes")
	mu.Lock()
	defer mu.Unlock()
	assert.Empty(t, fatals)
}

// TestInstallTaskReleasesWorkerDuringBackoff verifies that a failing
// installTask returns nodescheduler.ErrDelay instead of sleeping inside
// Execute, so a single-worker shared scheduler can run independent tasks
// while install is backing off.
func TestInstallTaskReleasesWorkerDuringBackoff(t *testing.T) {
	ctx := context.Background()
	env := NewFakeEnv(t, t.TempDir())
	view := committedTable(t, env, false)
	env.Committer.SetManifest("v1", &FakeManifest{View: view})

	baseParams := env.Manager.cfg.Params()
	baseParams.BackoffBase = 500 * time.Millisecond
	baseParams.MaxBackoff = time.Second
	env.Manager.cfg.Params = func() Params { return baseParams }

	store := env.Manager.cfg.Store.(*FakeStore)
	store.FailDownloads(1 << 30)

	sched := nodescheduler.New(1)
	t.Cleanup(sched.Close)
	rec, err := Recover(ctx, env.Manager, RecoveryParam{
		PChannelConfig: PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 2}},
		Metas:          map[string]*streamingpb.VChannelMeta{"v1": testMeta("v1", 1, schemapb.DataType_Int64, false)},
		Sched:          sched,
	})
	require.NoError(t, err)
	t.Cleanup(func() { rec.Close(ctx) })

	require.NoError(t, rec.Run(ctx))

	// Wait until the first install attempt has actually failed and entered
	// backoff, then verify an independent task completes promptly on the
	// single worker (well before the 500ms backoff expires).
	require.Eventually(t, func() bool {
		store.mu.Lock()
		defer store.mu.Unlock()
		return store.downloadFails < 1<<30
	}, time.Second, 5*time.Millisecond)

	ran := make(chan struct{})
	other := sched.Submit(testTaskFunc(func(context.Context) error {
		close(ran)
		return nil
	}))
	waitCtx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	require.NoError(t, other.Wait(waitCtx), "independent task must not be starved while installTask is backing off")
	select {
	case <-ran:
	default:
		t.Fatal("independent task did not execute")
	}
}

type testTaskFunc func(context.Context) error

func (f testTaskFunc) Execute(ctx context.Context) error { return f(ctx) }

// TestMarkReadyRefreshesDirtyBeforeUnblockingHandover verifies that MarkReady
// refreshes dirty-heap membership before closing idx.ready, so a concurrent
// handover clearing dirtyFlag before RotateGeneration can never race with
// refreshDirty to evict the index from the LastAcked heap and advance LastAcked
// past uncommitted writes.
func TestMarkReadyRefreshesDirtyBeforeUnblockingHandover(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, asyncScheduler{})
	env.setParams(func(p *Params) { p.ActiveBytes = 1 })
	ch := env.mgr.New(PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: testTerm}, Seed: 50})
	t.Cleanup(ch.Close)
	env.client.assign(testTerm)

	idx, _, err := ch.OpenIndex(ctx, IndexSpec{
		VChannel:     "v1",
		CollectionID: 1,
		IndexID:      1,
		PKDataType:   schemapb.DataType_Int64,
	})
	require.NoError(t, err)
	require.False(t, idx.Ready())
	idx.setCommitted(ManifestView{Version: 1, CheckpointTimeTick: 50})

	// Apply a replayed write above the committed checkpoint (50 -> 60).
	require.NoError(t, ch.Apply(ctx, "v1", Write{Puts: []Put{{PK: dedup.Int64PK(1), PartitionID: 7}}, TimeTick: 60}))
	ch.ObserveTimeTick(60, WALTailSnapshot{})
	require.Equal(t, uint64(50), ch.LastAcked())

	commitEntered := make(chan struct{}, 1)
	commitBlock := make(chan struct{})
	env.client.set(func(c *fakeCommitter) {
		c.commitEntered = commitEntered
		c.commitBlock = commitBlock
	})
	ch.Start()

	// Continuously sample LastAcked while MarkReady unblocks the concurrent
	// handover driver, asserting LastAcked never ratchets past 50 before
	// CommitFlush finishes.
	stopSample := make(chan struct{})
	maxObservedAcked := make(chan uint64, 1)
	go func() {
		var hi uint64
		for {
			select {
			case <-stopSample:
				maxObservedAcked <- hi
				return
			default:
				if v := ch.LastAcked(); v > hi {
					hi = v
				}
			}
		}
	}()

	// Also verify directly that by the moment idx.ready closes, the index is
	// already present in the dirty heap at key 50.
	readySeen := make(chan uint64, 1)
	go func() {
		<-idx.ready
		readySeen <- ch.LastAcked()
	}()

	idx.MarkReady(ctx)
	assert.Equal(t, uint64(50), <-readySeen, "LastAcked must already be pinned at 50 when idx.ready closes")

	select {
	case <-commitEntered:
	case <-time.After(10 * time.Second):
		t.Fatal("handover did not start after MarkReady")
	}
	close(stopSample)
	assert.Equal(t, uint64(50), <-maxObservedAcked, "LastAcked must never advance past 50 while handover is uncommitted")

	close(commitBlock)
	require.Eventually(t, func() bool {
		return ch.LastAcked() == 60
	}, 10*time.Second, 10*time.Millisecond, "LastAcked advances to 60 once CommitFlush succeeds")
}

// TestInstallTaskCorruptionMarksWipeAtClose checks that a corruption error
// during install marks the vchannel so Close removes its local directory for
// a cold start on the next open.
func TestInstallTaskCorruptionMarksWipeAtClose(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	env := NewFakeEnv(t, root)
	view := ManifestView{Version: 1, SSTBasePath: "root/1/v1", CheckpointTimeTick: 50, SSTs: []sst.Info{{ID: 77, Size: 10}}}
	env.Committer.SetManifest("v1", &FakeManifest{View: view})
	sched := nodescheduler.New(2)
	t.Cleanup(sched.Close)

	var mu sync.Mutex
	var fatals []error
	rec, err := Recover(ctx, env.Manager, RecoveryParam{
		PChannelConfig: PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 2}, OnFatal: func(err error) {
			mu.Lock()
			defer mu.Unlock()
			fatals = append(fatals, err)
		}},
		Metas: map[string]*streamingpb.VChannelMeta{"v1": testMeta("v1", 1, schemapb.DataType_Int64, false)},
		Sched: sched,
	})
	require.NoError(t, err)
	dir := vchannelDir(root, "v1")
	_, err = os.Stat(dir)
	require.NoError(t, err)

	require.NoError(t, rec.Run(ctx))
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(fatals) == 1
	}, 10*time.Second, 10*time.Millisecond)

	rec.Close(ctx)
	_, err = os.Stat(dir)
	assert.True(t, os.IsNotExist(err), "the local directory of the corrupted vchannel must be wiped at Close: %v", err)
}
