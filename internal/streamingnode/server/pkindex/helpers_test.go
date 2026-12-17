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
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	pkroot "github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/codec"
	"github.com/milvus-io/milvus/internal/pkindex/dedup"
	"github.com/milvus-io/milvus/internal/pkindex/engine"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
)

const (
	testVChannel     = "v0"
	testCollectionID = int64(100)
	testIndexID      = int64(200)
	testTerm         = int64(3)
	waitTimeout      = 10 * time.Second
)

// farFuture is a step time at which every backoff is ready.
var farFuture = time.Now().Add(24 * time.Hour)

// testStorageRoot is the object storage root path of the tests.
const testStorageRoot = fakeStorageRoot

// countingStore counts uploads and downloads, and can report every object as missing.
type countingStore struct {
	*fakeStore
	downloads atomic.Int64
	uploads   atomic.Int64
	missing   atomic.Bool
}

func (s *countingStore) UploadFile(ctx context.Context, key, path string) error {
	s.uploads.Add(1)
	return s.fakeStore.UploadFile(ctx, key, path)
}

func (s *countingStore) DownloadFile(ctx context.Context, key, path string) error {
	s.downloads.Add(1)
	if s.missing.Load() {
		return errors.Mark(errors.Newf("object %s is missing", key), pkroot.ErrCorrupted)
	}
	return s.fakeStore.DownloadFile(ctx, key, path)
}

// syncScheduler runs a task inside Submit.
type syncScheduler struct{}

func (syncScheduler) Submit(t nodescheduler.Task, _ ...nodescheduler.Option) nodescheduler.TaskHandle {
	_ = t.Execute(context.Background())
	done := make(chan struct{})
	close(done)
	return chanHandle{done: done}
}

// asyncScheduler runs every task in its own goroutine.
type asyncScheduler struct{}

func (asyncScheduler) Submit(t nodescheduler.Task, _ ...nodescheduler.Option) nodescheduler.TaskHandle {
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = t.Execute(context.Background())
	}()
	return chanHandle{done: done}
}

// droppingScheduler finishes every task without running it, like a closed scheduler.
type droppingScheduler struct{}

func (droppingScheduler) Submit(t nodescheduler.Task, _ ...nodescheduler.Option) nodescheduler.TaskHandle {
	done := make(chan struct{})
	close(done)
	return chanHandle{done: done}
}

type chanHandle struct{ done chan struct{} }

func (h chanHandle) Cancel() {}

func (h chanHandle) Wait(ctx context.Context) error {
	select {
	case <-h.done:
		return nil
	default:
	}
	select {
	case <-h.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// testEnv is a Manager over a real engine, a fakeCommitter and an in-memory store.
type testEnv struct {
	t      *testing.T
	root   string
	store  *countingStore
	client *fakeCommitter
	mgr    *Manager
	params atomic.Pointer[Params]

	fatalMu sync.Mutex
	fatals  []error

	allocMu   sync.Mutex
	allocErrs []error
}

func defaultTestParams() Params {
	return Params{
		ReuploadAfter: time.Hour,
		ActiveBytes:   1,
		TailBytes:     math.MaxUint64,
		SoftWatermark: math.MaxUint64,
		BackoffBase:   time.Millisecond,
		MaxBackoff:    10 * time.Millisecond,
	}
}

func newTestEnv(t *testing.T, sched nodescheduler.Scheduler) *testEnv {
	env := &testEnv{
		t:      t,
		root:   t.TempDir(),
		store:  &countingStore{fakeStore: newFakeStore()},
		client: newFakeCommitter(),
	}
	p := defaultTestParams()
	env.params.Store(&p)
	shared := engine.NewSharedResources(engine.SharedConfig{CacheBytes: 32 << 20})
	t.Cleanup(shared.Release)
	var nextID atomic.Int64
	nextID.Store(1000)
	env.mgr = NewManager(ManagerConfig{
		Root:   env.root,
		Shared: shared,
		AllocID: func(context.Context) (int64, error) {
			env.allocMu.Lock()
			if len(env.allocErrs) > 0 {
				err := env.allocErrs[0]
				env.allocErrs = env.allocErrs[1:]
				env.allocMu.Unlock()
				if err != nil {
					return 0, err
				}
			} else {
				env.allocMu.Unlock()
			}
			return nextID.Add(1), nil
		},
		Store:           env.store,
		StorageRootPath: testStorageRoot,
		Committer:       env.client,
		Sched:           sched,
		Params:          func() Params { return *env.params.Load() },
	})
	t.Cleanup(env.mgr.Close)
	return env
}

func (env *testEnv) setParams(f func(p *Params)) {
	p := *env.params.Load()
	f(&p)
	env.params.Store(&p)
}

// channel opens a started PChannelIndexManager without the driver goroutine.
// Every Index that a test adds to it is the Index of a new collection, ready
// at once.
func (env *testEnv) channel(seed uint64) *PChannelIndexManager {
	ch := env.openChannel(seed)
	ch.start(false)
	return ch
}

// recoveredChannel opens a PChannelIndexManager that is not started yet and
// adds the indexes of vchannels as the indexes of existing collections. They
// are not ready: the recovery would mark them.
func (env *testEnv) recoveredChannel(seed uint64, vchannels ...string) *PChannelIndexManager {
	ch := env.openChannel(seed)
	for _, v := range vchannels {
		_, created, err := ch.OpenIndex(context.Background(), IndexSpec{
			VChannel:     v,
			CollectionID: testCollectionID,
			IndexID:      testIndexID,
			PKDataType:   schemapb.DataType_Int64,
		})
		require.NoError(env.t, err)
		require.True(env.t, created)
	}
	return ch
}

// openChannel opens the PChannelIndexManager of the test pchannel, whose
// term is the assigned term of the pchannel.
func (env *testEnv) openChannel(seed uint64) *PChannelIndexManager {
	info := types.PChannelInfo{Name: "test-dml_0", Term: testTerm}
	ch := env.mgr.New(PChannelConfig{PChannel: info, Seed: seed, OnFatal: env.onFatal})
	env.client.assign(testTerm)
	return ch
}

func (env *testEnv) onFatal(err error) {
	env.fatalMu.Lock()
	defer env.fatalMu.Unlock()
	env.fatals = append(env.fatals, err)
}

func (env *testEnv) fatalList() []error {
	env.fatalMu.Lock()
	defer env.fatalMu.Unlock()
	return append([]error(nil), env.fatals...)
}

func (env *testEnv) waitFatal() error {
	var err error
	require.Eventually(env.t, func() bool {
		list := env.fatalList()
		if len(list) == 0 {
			return false
		}
		err = list[0]
		return true
	}, waitTimeout, time.Millisecond)
	return err
}

// add opens the Index of vchannel and waits until it is ready.
func (env *testEnv) add(ch *PChannelIndexManager, vchannel string) *Index {
	idx, created, err := ch.OpenIndex(context.Background(), IndexSpec{
		VChannel:     vchannel,
		CollectionID: testCollectionID,
		IndexID:      testIndexID,
		PKDataType:   schemapb.DataType_Int64,
	})
	require.NoError(env.t, err)
	require.True(env.t, created)
	require.NotNil(env.t, idx)
	waitReady(env.t, idx)
	return idx
}

func waitReady(t *testing.T, idx *Index) {
	select {
	case <-idx.ready:
	case <-time.After(waitTimeout):
		t.Fatalf("manifest lookup of %s did not finish", idx.VChannel())
	}
}

// insert applies an autocommit insert the way the observe of the WAL
// recovery does, at the time tick after the last observed one: a write that
// the next TimeTick covers.
func insert(t *testing.T, ch *PChannelIndexManager, idx *Index, segmentID int64, pks ...int64) {
	require.NoError(t, ch.Apply(context.Background(), idx.VChannel(), Write{Puts: puts(segmentID, pks...), TimeTick: ch.LastObserved() + 1}))
}

// puts returns the puts of pks into segmentID.
func puts(segmentID int64, pks ...int64) []Put {
	out := make([]Put, 0, len(pks))
	for _, pk := range pks {
		out = append(out, Put{PK: dedup.Int64PK(pk), SegmentID: segmentID})
	}
	return out
}

// handover runs one handover step of idx by hand, as the driver would, and
// reports whether it committed.
func handover(t *testing.T, idx *Index) bool {
	committed, err := idx.Handover(context.Background())
	require.NoError(t, err)
	return committed
}

// segmentOf returns the segment of pk in the engine, 0 when pk is absent.
func segmentOf(t *testing.T, idx *Index, pk int64) int64 {
	vs, err := idx.eng.MultiGet(context.Background(), [][]byte{codec.EncodeInt64PK(pk)})
	require.NoError(t, err)
	if vs[0] == nil {
		return 0
	}
	e, err := codec.DecodePKEntry(vs[0])
	require.NoError(t, err)
	return e.SegmentID
}

// partitionOf returns the partition of pk in the engine, 0 when pk is absent.
func partitionOf(t *testing.T, idx *Index, pk int64) int64 {
	vs, err := idx.eng.MultiGet(context.Background(), [][]byte{codec.EncodeInt64PK(pk)})
	require.NoError(t, err)
	if vs[0] == nil {
		return 0
	}
	e, err := codec.DecodePKEntry(vs[0])
	require.NoError(t, err)
	return e.PartitionID
}

func sstIDs(m ManifestView) []int64 {
	ids := make([]int64, 0, len(m.SSTs))
	for _, s := range m.SSTs {
		ids = append(ids, int64(s.ID))
	}
	return ids
}

func int64PKs(values ...int64) []dedup.PK {
	pks := make([]dedup.PK, 0, len(values))
	for _, v := range values {
		pks = append(pks, dedup.Int64PK(v))
	}
	return pks
}

// picks returns the indexes that the driver would hand over at now.
func picks(ch *PChannelIndexManager, now time.Time) []*Index {
	picked, _ := ch.pickHandovers(now)
	if len(picked) == 0 {
		return nil
	}
	out := make([]*Index, len(picked))
	for i, p := range picked {
		out[i] = p.idx
	}
	return out
}

// inHeap reports whether idx is in the dirty heap of its PChannelIndexManager.
func inHeap(ch *PChannelIndexManager, idx *Index) bool {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	return ch.dirty.contains(idx)
}

func insertRequest(pks ...int64) dedup.DecideRequest {
	var partIDs []int64
	if len(pks) > 0 {
		partIDs = []int64{0}
	}
	return dedup.DecideRequest{PKs: int64PKs(pks...), PartitionIDs: partIDs}
}

// testIndex is a standalone Index of testVChannel over a countingStore and
// fakeCommitter, backed by a PChannelIndexManager whose driver does not run.
type testIndex struct {
	*Index
	ch        *PChannelIndexManager
	root      string
	shared    *engine.SharedResources
	store     *countingStore
	committer *fakeCommitter
	nextID    atomic.Int64
	syncFloor atomic.Int64
	syncs     atomic.Int64
	allocMu   sync.Mutex
	allocErrs []error
	observed  *atomic.Uint64
	params    atomic.Pointer[Params]
}

// newTestIndex opens a ready Index under a new local root.
func newTestIndex(t *testing.T) *testIndex {
	ti := openTestIndex(t)
	ti.MarkReady(context.Background())
	return ti
}

// openTestIndex opens an Index under a new local root. The Index is not ready:
// the recovery would mark it.
func openTestIndex(t *testing.T) *testIndex {
	ti := &testIndex{
		root:      t.TempDir(),
		shared:    engine.NewSharedResources(engine.SharedConfig{CacheBytes: 8 << 20}),
		store:     &countingStore{fakeStore: newFakeStore()},
		committer: newFakeCommitter(),
	}
	t.Cleanup(ti.shared.Release)
	ti.nextID.Store(1000)
	ti.committer.assign(testTerm)
	p := Params{ReuploadAfter: time.Hour, BackoffBase: time.Millisecond, MaxBackoff: 10 * time.Millisecond}
	ti.params.Store(&p)
	mgr := NewManager(ManagerConfig{
		Root:   ti.root,
		Shared: ti.shared,
		AllocID: func(context.Context) (int64, error) {
			ti.allocMu.Lock()
			if len(ti.allocErrs) > 0 {
				err := ti.allocErrs[0]
				ti.allocErrs = ti.allocErrs[1:]
				ti.allocMu.Unlock()
				if err != nil {
					return 0, err
				}
			} else {
				ti.allocMu.Unlock()
			}
			return ti.nextID.Add(1), nil
		},
		SyncIDAllocator: func() {
			ti.syncs.Add(1)
			if floor := ti.syncFloor.Load(); ti.nextID.Load() < floor {
				ti.nextID.Store(floor)
			}
		},
		Store:           ti.store,
		StorageRootPath: testStorageRoot,
		Committer:       ti.committer,
		Sched:           neverScheduler{},
		Params:          func() Params { return *ti.params.Load() },
	})
	t.Cleanup(mgr.Close)
	ti.ch = mgr.New(PChannelConfig{PChannel: types.PChannelInfo{Name: "test-dml_0", Term: testTerm}})
	ti.observed = &ti.ch.lastObserved
	ti.open(t)
	return ti
}

// open opens the Index over the local files under root. The Index is not ready.
func (ti *testIndex) open(t *testing.T) {
	idx, err := openIndex(context.Background(), ti.ch, IndexSpec{
		VChannel:     testVChannel,
		CollectionID: testCollectionID,
		IndexID:      testIndexID,
		PKDataType:   schemapb.DataType_Int64,
	})
	require.NoError(t, err)
	t.Cleanup(func() { idx.Close(context.Background()) })
	ti.Index = idx
}

// reopen closes the Index and opens it again over the same local files, store
// and committer, as a restart of the vchannel does. The new Index is not ready.
func (ti *testIndex) reopen(t *testing.T) {
	ti.Close(context.Background())
	ti.open(t)
}

func (ti *testIndex) insert(t *testing.T, segmentID int64, pks ...int64) {
	_, err := ti.Apply(context.Background(), Write{Puts: puts(segmentID, pks...), TimeTick: ti.observed.Load() + 1})
	require.NoError(t, err)
}

func (ti *testIndex) segmentOf(t *testing.T, pk int64) int64 {
	return segmentOf(t, ti.Index, pk)
}

func (ti *testIndex) partitionOf(t *testing.T, pk int64) int64 {
	return partitionOf(t, ti.Index, pk)
}

func (ti *testIndex) handover(t *testing.T) bool {
	return handover(t, ti.Index)
}
