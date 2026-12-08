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
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
	"github.com/milvus-io/milvus/internal/util/pathutil"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// dirStore keeps objects as files under a directory: key -> <root>/<key>.
type dirStore struct{ root string }

func (s dirStore) UploadFile(_ context.Context, key, path string) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	dst := filepath.Join(s.root, key)
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	return os.WriteFile(dst, b, 0o600) //nolint:gosec // test store under t.TempDir()
}

func (s dirStore) DownloadFile(_ context.Context, key, path string) error {
	b, err := os.ReadFile(filepath.Join(s.root, key))
	if os.IsNotExist(err) {
		// The manifest names an object that is gone: permanent, like objstore.
		return errors.Mark(err, pkindex.ErrCorrupted)
	}
	if err != nil {
		return pkindex.MarkIO(err, "read %s", key)
	}
	return os.WriteFile(path, b, 0o600) //nolint:gosec // test store under t.TempDir()
}

func testExecutor(t *testing.T, ttl time.Duration) (*Executor, dirStore) {
	t.Helper()
	store := dirStore{root: t.TempDir()}
	cfg := Config{LocalRoot: filepath.Join(t.TempDir(), "pkindex_compaction"), TerminalTaskTTL: ttl, TaskSlot: 4, Parallelism: 2, DiskMargin: 0}
	e, err := New(context.Background(), cfg, fixedStore(store))
	require.NoError(t, err)
	t.Cleanup(e.Close)
	return e, store
}

// uploadInput writes a table into the store under base and returns its ref.
func uploadInput(t *testing.T, store dirStore, base string, id int64, kv ...string) *pkindexpb.SSTRef {
	t.Helper()
	dir := t.TempDir()
	w, err := sst.NewWriter(dir, sst.ID(id))
	require.NoError(t, err)
	for i := 0; i+1 < len(kv); i += 2 {
		require.NoError(t, w.Add([]byte(kv[i]), []byte(kv[i+1])))
	}
	info, err := w.Close()
	require.NoError(t, err)
	require.NoError(t, store.UploadFile(context.Background(), pkindex.SSTKey(base, id), filepath.Join(dir, sst.FileName(sst.ID(id)))))
	return &pkindexpb.SSTRef{Id: id, Size: info.Size, MinKey: info.MinKey, MaxKey: info.MaxKey, NumEntries: info.NumEntries, TableFormat: uint32(info.TableFormat)}
}

func waitState(t *testing.T, e *Executor, taskID int64, want taskcommon.State) *pkindexpb.CompactionResult {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		state, _, result, ok := e.Query("test", taskID)
		require.True(t, ok)
		if state == want {
			return result
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("task %d did not reach %s", taskID, want)
	return nil
}

func TestExecutorRunsACompaction(t *testing.T) {
	e, store := testExecutor(t, time.Hour)
	base := "sst/1/v"
	newer := uploadInput(t, store, base, 2, "a", "new", "b", "b")
	older := uploadInput(t, store, base, 1, "a", "old", "c", "c")
	req := &pkindexpb.CompactionRequest{
		TaskId: 7, CollectionId: 1, Vchannel: "v", SstBasePath: base,
		Inputs: []*pkindexpb.SSTRef{newer, older}, SortedRunId: 9, OutputIdBegin: 100, OutputIdEnd: 110, TargetFileSize: 1 << 20,
	}
	require.NoError(t, e.Create(context.Background(), "test", req, 0, taskcommon.Resource{CPU: 1, Memory: 64 << 20}))
	require.EqualValues(t, 4, e.Slots())

	result := waitState(t, e, 7, taskcommon.Finished)
	require.Len(t, result.GetOutputs(), 1)
	out := result.GetOutputs()[0]
	require.EqualValues(t, 100, out.GetId())
	require.EqualValues(t, 9, out.GetSortedRunId())
	require.EqualValues(t, 3, out.GetNumEntries())
	require.Equal(t, "a", string(out.GetMinKey()))
	require.Equal(t, "c", string(out.GetMaxKey()))
	require.EqualValues(t, 4, result.GetEntriesProcessed())
	require.False(t, result.GetRetriable())
	require.Zero(t, e.Slots())
	st, err := os.Stat(filepath.Join(store.root, pkindex.SSTKey(base, 100)))
	require.NoError(t, err)
	require.Equal(t, out.GetSize(), st.Size())

	e.Drop("test", 7)
	_, _, _, ok := e.Query("test", 7)
	require.False(t, ok)
	_, err = os.Stat(filepath.Join(e.cfg.LocalRoot, "74657374-7-100"))
	require.True(t, os.IsNotExist(err))
}

type cancelAfterDownloadStore struct {
	dirStore
	cancel context.CancelFunc
	calls  int
}

func (s *cancelAfterDownloadStore) DownloadFile(ctx context.Context, key, path string) error {
	s.calls++
	err := s.dirStore.DownloadFile(ctx, key, path)
	s.cancel()
	return err // successful, valid SST even though the task was canceled
}

func TestTaskStopsDownloadingAfterCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store := &cancelAfterDownloadStore{dirStore: dirStore{root: t.TempDir()}, cancel: cancel}
	inputs := []*pkindexpb.SSTRef{
		uploadInput(t, store.dirStore, "b", 2, "a", "new"),
		uploadInput(t, store.dirStore, "b", 1, "b", "old"),
	}
	tk := &task{dir: t.TempDir(), req: &pkindexpb.CompactionRequest{Inputs: inputs, SstBasePath: "b"}}
	_, err := tk.run(ctx, store)
	require.True(t, errors.Is(err, context.Canceled))
	require.Equal(t, 1, store.calls, "do not start the next download after cancellation")
	require.NoDirExists(t, filepath.Join(tk.dir, "in"))
}

type stalledUploadStore struct {
	dirStore
	uploads atomic.Int64
}

func (s *stalledUploadStore) UploadFile(ctx context.Context, _, _ string) error {
	s.uploads.Add(1)
	<-ctx.Done()
	return ctx.Err()
}

func TestExecutorMergeFailureCancelsUploadsAndPreservesCause(t *testing.T) {
	store := &stalledUploadStore{dirStore: dirStore{root: t.TempDir()}}
	in := uploadInput(t, store.dirStore, "b", 1, "a", "value", "b", "value", "c", "value")
	e, err := New(context.Background(), Config{LocalRoot: t.TempDir(), Parallelism: 1, TerminalTaskTTL: time.Hour}, fixedStore(store))
	require.NoError(t, err)
	defer e.Close()
	// Two output IDs for three distinct keys, with one entry per output:
	// merge fails after handing tables to the asynchronous uploader.
	require.NoError(t, e.Create(context.Background(), "test", &pkindexpb.CompactionRequest{
		TaskId: 1, SstBasePath: "b", Inputs: []*pkindexpb.SSTRef{in},
		OutputIdBegin: 100, OutputIdEnd: 102, TargetFileSize: 1,
	}, 0, taskcommon.Resource{}))
	require.Eventually(t, func() bool {
		state, _, _, _ := e.Query("test", 1)
		return state == taskcommon.Failed
	}, time.Second, time.Millisecond, "merge failure must not wait for the transfer deadline")
	_, _, result, _ := e.Query("test", 1)
	require.False(t, result.GetRetriable(), "uploader cancellation must not relabel the merge failure")
	e.mu.Lock()
	tk := e.tasks[taskKey{"test", 1}]
	e.mu.Unlock()
	<-tk.done
	_, _, cause := tk.getState()
	require.True(t, errors.Is(cause, errOutputIDsExhausted))
	require.NoError(t, e.ctx.Err())
	require.LessOrEqual(t, store.uploads.Load(), int64(1), "skip the queued table after cancellation")
	require.Empty(t, e.sem)
	require.NoDirExists(t, filepath.Join(tk.dir, "in"))
	e.Drop("test", 1)
	require.Zero(t, e.diskReserved)
}

func TestExecutorScratchRootPreservesImportStaging(t *testing.T) {
	paramtable.Init()
	p := paramtable.Get()
	root := t.TempDir()
	oldRoot := p.LocalStorageCfg.Path.GetValue()
	require.NoError(t, p.Save(p.LocalStorageCfg.Path.Key, root))
	t.Cleanup(func() { require.NoError(t, p.Save(p.LocalStorageCfg.Path.Key, oldRoot)) })
	staging := filepath.Join(root, "pkindex_compaction", "batch.csv")
	otherCache := filepath.Join(root, "cache", "other", "keep")
	staleScratch := filepath.Join(root, "pk_index", "_compaction", "old-task", "in.sst")
	for _, path := range []string{staging, otherCache, staleScratch} {
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, []byte("keep"), 0o600))
	}
	e, err := New(context.Background(), ConfigFromParams(), fixedStore(dirStore{root: t.TempDir()}))
	require.NoError(t, err)
	defer e.Close()
	e.freeDisk = func(string) (uint64, error) { return 0, nil }
	err = e.Create(context.Background(), "test", &pkindexpb.CompactionRequest{
		TaskId: 1, Inputs: []*pkindexpb.SSTRef{{Id: 1, Size: 1}}, SstBasePath: "b",
		OutputIdBegin: 100, OutputIdEnd: 110, TargetFileSize: 1 << 20,
	}, 0, taskcommon.Resource{})
	require.True(t, errors.Is(err, pkindex.ErrUnavailable))
	for _, path := range []string{staging, otherCache} {
		got, err := os.ReadFile(path)
		require.NoError(t, err, "first Create must preserve %s even when admission fails", path)
		require.Equal(t, "keep", string(got))
	}
	require.NoFileExists(t, staleScratch, "only the reserved scratch subtree is cleared")
}

type pausedDownloadStore struct {
	dirStore
	downloaded chan struct{}
	release    chan struct{}
}

func (s pausedDownloadStore) DownloadFile(ctx context.Context, key, path string) error {
	if err := s.dirStore.DownloadFile(ctx, key, path); err != nil {
		return err
	}
	close(s.downloaded)
	select {
	case <-s.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestExecutorScratchSurvivesQueryNodeCleanup(t *testing.T) {
	paramtable.Init()
	p := paramtable.Get()
	oldRoot := p.LocalStorageCfg.Path.GetValue()
	require.NoError(t, p.Save(p.LocalStorageCfg.Path.Key, t.TempDir()))
	t.Cleanup(func() { require.NoError(t, p.Save(p.LocalStorageCfg.Path.Key, oldRoot)) })
	store := pausedDownloadStore{dirStore: dirStore{root: t.TempDir()}, downloaded: make(chan struct{}), release: make(chan struct{})}
	in := uploadInput(t, store.dirStore, "b", 1, "a", "value")
	cfg := ConfigFromParams()
	cfg.DiskMargin = 0
	e, err := New(context.Background(), cfg, fixedStore(store))
	require.NoError(t, err)
	defer e.Close()
	req := &pkindexpb.CompactionRequest{TaskId: 1, SstBasePath: "b", Inputs: []*pkindexpb.SSTRef{in}, SortedRunId: 9, OutputIdBegin: 100, OutputIdEnd: 110, TargetFileSize: 1 << 20}
	require.NoError(t, e.Create(context.Background(), "test", req, 0, taskcommon.Resource{}))
	select {
	case <-store.downloaded:
	case <-time.After(5 * time.Second):
		t.Fatal("input download did not finish")
	}
	// Use the same root that runQueryNode passes to cleanLocalDir. The
	// running task's files must survive, as must admission of later tasks.
	require.NoError(t, os.RemoveAll(pathutil.GetPath(pathutil.RootCachePath, 0)))
	require.FileExists(t, filepath.Join(cfg.LocalRoot, "74657374-1-100", "in", "1.sst"))
	close(store.release)
	waitState(t, e, 1, taskcommon.Finished)
	e.newStore = fixedStore(store.dirStore)
	req = proto.Clone(req).(*pkindexpb.CompactionRequest)
	req.TaskId, req.OutputIdBegin, req.OutputIdEnd = 2, 200, 210
	require.NoError(t, e.Create(context.Background(), "test", req, 0, taskcommon.Resource{}))
	waitState(t, e, 2, taskcommon.Finished)
}

func TestExecutorFailsOnMissingInput(t *testing.T) {
	e, _ := testExecutor(t, time.Hour)
	req := &pkindexpb.CompactionRequest{
		TaskId: 8, SstBasePath: "sst/1/v", SortedRunId: 9, OutputIdBegin: 100, OutputIdEnd: 110, TargetFileSize: 1 << 20,
		Inputs: []*pkindexpb.SSTRef{{Id: 55, Size: 10}},
	}
	require.NoError(t, e.Create(context.Background(), "test", req, 0, taskcommon.Resource{CPU: 1, Memory: 64 << 20}))
	result := waitState(t, e, 8, taskcommon.Failed)
	_, reason, _, _ := e.Query("test", 8)
	require.Contains(t, reason, "55")
	// The store reports a missing object as ErrCorrupted: the manifest names
	// an object that is gone, and another node would not find it either.
	require.False(t, result.GetRetriable())
	require.Zero(t, e.Slots())
}

// ioFailStore fails every download with an I/O error.
type ioFailStore struct{ dirStore }

func (ioFailStore) DownloadFile(_ context.Context, key, _ string) error {
	return pkindex.MarkIO(errors.New("connection reset"), "read %s", key)
}

func TestExecutorRetriesOnIOFailure(t *testing.T) {
	e, _ := testExecutor(t, time.Hour)
	e.newStore = fixedStore(ioFailStore{})
	req := &pkindexpb.CompactionRequest{TaskId: 14, SstBasePath: "b", Inputs: []*pkindexpb.SSTRef{{Id: 1, Size: 1}}, SortedRunId: 9, OutputIdBegin: 1, OutputIdEnd: 2, TargetFileSize: 1}
	require.NoError(t, e.Create(context.Background(), "test", req, 0, taskcommon.Resource{CPU: 1, Memory: 64 << 20}))
	result := waitState(t, e, 14, taskcommon.Failed)
	require.True(t, result.GetRetriable()) // another node may read it
}

// failingUploadStore fails the nth UploadFile with an I/O error.
type failingUploadStore struct {
	dirStore
	failAt int
	n      atomic.Int32
}

func (s *failingUploadStore) UploadFile(ctx context.Context, key, path string) error {
	if int(s.n.Add(1)) == s.failAt {
		return pkindex.MarkIO(errors.New("put failed"), "write %s", key)
	}
	return s.dirStore.UploadFile(ctx, key, path)
}

func TestExecutorFailsOnUploadFailureMidRun(t *testing.T) {
	e, store := testExecutor(t, time.Hour)
	base := "sst/1/v"
	in := uploadInput(t, store, base, 1, "a", "1", "b", "2", "c", "3", "d", "4")
	e.newStore = fixedStore(&failingUploadStore{dirStore: store, failAt: 2})
	// A target of one byte cuts a table after every entry.
	req := &pkindexpb.CompactionRequest{TaskId: 15, SstBasePath: base, Inputs: []*pkindexpb.SSTRef{in}, SortedRunId: 9, OutputIdBegin: 100, OutputIdEnd: 110, TargetFileSize: 1}
	require.NoError(t, e.Create(context.Background(), "test", req, 0, taskcommon.Resource{CPU: 1, Memory: 64 << 20}))
	result := waitState(t, e, 15, taskcommon.Failed)
	require.True(t, result.GetRetriable())
	require.Empty(t, result.GetOutputs())
}

// blockingUploadStore downloads from the directory and blocks every upload
// until ctx ends.
type blockingUploadStore struct {
	dirStore
	started chan struct{}
}

func (s blockingUploadStore) UploadFile(ctx context.Context, _, _ string) error {
	select {
	case s.started <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return ctx.Err()
}

func TestExecutorDropDuringUploadReturnsPromptly(t *testing.T) {
	e, store := testExecutor(t, time.Hour)
	base := "sst/1/v"
	in := uploadInput(t, store, base, 1, "a", "a")
	bs := blockingUploadStore{dirStore: store, started: make(chan struct{}, 1)}
	e.newStore = fixedStore(bs)
	req := &pkindexpb.CompactionRequest{TaskId: 16, SstBasePath: base, Inputs: []*pkindexpb.SSTRef{in}, SortedRunId: 9, OutputIdBegin: 100, OutputIdEnd: 110, TargetFileSize: 1 << 20}
	require.NoError(t, e.Create(context.Background(), "test", req, 0, taskcommon.Resource{CPU: 1, Memory: 64 << 20}))
	select {
	case <-bs.started:
	case <-time.After(5 * time.Second):
		t.Fatal("the upload did not start")
	}
	done := make(chan struct{})
	go func() { e.Drop("test", 16); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Drop did not cancel the upload")
	}
	require.Zero(t, e.Slots())
}

func TestExecutorCloseMarksARunningTaskRetriable(t *testing.T) {
	e, _ := testExecutor(t, time.Hour)
	e.newStore = fixedStore(blockingStore{release: make(chan struct{})})
	req := &pkindexpb.CompactionRequest{TaskId: 17, SstBasePath: "b", Inputs: []*pkindexpb.SSTRef{{Id: 1, Size: 1}}, SortedRunId: 9, OutputIdBegin: 1, OutputIdEnd: 2, TargetFileSize: 1}
	require.NoError(t, e.Create(context.Background(), "test", req, 0, taskcommon.Resource{CPU: 1, Memory: 64 << 20}))
	e.mu.Lock()
	tk := e.tasks[taskKey{"test", 17}]
	e.mu.Unlock()
	e.Close()
	state, _, err := tk.getState()
	require.Equal(t, taskcommon.Failed, state)
	require.Error(t, err)
	require.True(t, retriable(err)) // a cancellation is never the request's fault
}

func TestExecutorCreateAfterCloseFails(t *testing.T) {
	e, _ := testExecutor(t, time.Hour)
	e.Close()
	req := &pkindexpb.CompactionRequest{TaskId: 18, SstBasePath: "b", Inputs: []*pkindexpb.SSTRef{{Id: 1, Size: 1}}, SortedRunId: 9, OutputIdBegin: 1, OutputIdEnd: 2, TargetFileSize: 1}
	err := e.Create(context.Background(), "test", req, 0, taskcommon.Resource{CPU: 1, Memory: 64 << 20})
	require.Error(t, err)
	require.True(t, retriable(err))
	_, _, _, ok := e.Query("test", 18)
	require.False(t, ok)
}

func TestExecutorCreateDoesNotBlockWhenWorkersAreBusy(t *testing.T) {
	e, _ := testExecutor(t, time.Hour) // Parallelism: 2
	e.newStore = fixedStore(blockingStore{release: make(chan struct{})})
	for id := int64(20); id < 23; id++ {
		req := &pkindexpb.CompactionRequest{TaskId: id, SstBasePath: "b", Inputs: []*pkindexpb.SSTRef{{Id: 1, Size: 1}}, SortedRunId: 9, OutputIdBegin: 1, OutputIdEnd: 2, TargetFileSize: 1}
		start := time.Now()
		require.NoError(t, e.Create(context.Background(), "test", req, 0, taskcommon.Resource{CPU: 1, Memory: 64 << 20}))
		require.Less(t, time.Since(start), time.Second)
	}
	state, _, _, ok := e.Query("test", 22)
	require.True(t, ok)
	require.Equal(t, taskcommon.InProgress, state) // waits for a worker
	require.EqualValues(t, 12, e.Slots())          // the waiting task holds a slot
}

func TestExecutorFailsOnWrongSize(t *testing.T) {
	e, store := testExecutor(t, time.Hour)
	base := "sst/1/v"
	in := uploadInput(t, store, base, 1, "a", "a")
	in.Size++ // the manifest says the table is bigger than the object
	req := &pkindexpb.CompactionRequest{TaskId: 11, SstBasePath: base, Inputs: []*pkindexpb.SSTRef{in}, SortedRunId: 9, OutputIdBegin: 100, OutputIdEnd: 110, TargetFileSize: 1 << 20}
	require.NoError(t, e.Create(context.Background(), "test", req, 0, taskcommon.Resource{CPU: 1, Memory: 64 << 20}))
	result := waitState(t, e, 11, taskcommon.Failed)
	require.False(t, result.GetRetriable()) // ErrCorrupted: permanent
}

func TestExecutorRejectsBadRequests(t *testing.T) {
	e, _ := testExecutor(t, time.Hour)
	require.ErrorIs(t, e.Create(context.Background(), "test", &pkindexpb.CompactionRequest{TaskId: 1, SstBasePath: "b", OutputIdBegin: 1, OutputIdEnd: 2, TargetFileSize: 1}, 0, taskcommon.Resource{}), errInvalidRequest)                                       // no inputs
	require.ErrorIs(t, e.Create(context.Background(), "test", &pkindexpb.CompactionRequest{TaskId: 1, SstBasePath: "b", Inputs: []*pkindexpb.SSTRef{{Id: 1}}, OutputIdBegin: 2, OutputIdEnd: 2, TargetFileSize: 1}, 0, taskcommon.Resource{}), errInvalidRequest) // empty range
	require.ErrorIs(t, e.Create(context.Background(), "test", &pkindexpb.CompactionRequest{TaskId: 1, SstBasePath: "b", Inputs: []*pkindexpb.SSTRef{{Id: 1}}, OutputIdBegin: 1, OutputIdEnd: 2}, 0, taskcommon.Resource{}), errInvalidRequest)                    // no target size
	require.ErrorIs(t, e.Create(context.Background(), "test", &pkindexpb.CompactionRequest{TaskId: 1, Inputs: []*pkindexpb.SSTRef{{Id: 1}}, OutputIdBegin: 1, OutputIdEnd: 2, TargetFileSize: 1}, 0, taskcommon.Resource{}), errInvalidRequest)                   // no base path
	_, _, _, ok := e.Query("test", 1)
	require.False(t, ok)
}

func TestExecutorRejectsWhenDiskIsFull(t *testing.T) {
	e, _ := testExecutor(t, time.Hour)
	e.freeDisk = func(string) (uint64, error) { return 100, nil }
	req := &pkindexpb.CompactionRequest{TaskId: 12, SstBasePath: "b", Inputs: []*pkindexpb.SSTRef{{Id: 1, Size: 60}}, OutputIdBegin: 1, OutputIdEnd: 2, TargetFileSize: 1}
	err := e.Create(context.Background(), "test", req, 0, taskcommon.Resource{CPU: 1, Memory: 64 << 20})
	require.Error(t, err)
	require.True(t, retriable(err))
	e.freeDisk = func(string) (uint64, error) { return 1000, nil }
	require.NoError(t, e.Create(context.Background(), "test", req, 0, taskcommon.Resource{CPU: 1, Memory: 64 << 20}))
	waitState(t, e, 12, taskcommon.Failed) // the input does not exist; only the admission mattered here
}

func TestExecutorReapsTerminalTasks(t *testing.T) {
	e, store := testExecutor(t, 50*time.Millisecond)
	e.Start()
	base := "sst/1/v"
	in := uploadInput(t, store, base, 1, "a", "a")
	req := &pkindexpb.CompactionRequest{TaskId: 9, SstBasePath: base, Inputs: []*pkindexpb.SSTRef{in}, SortedRunId: 9, OutputIdBegin: 100, OutputIdEnd: 110, TargetFileSize: 1 << 20}
	require.NoError(t, e.Create(context.Background(), "test", req, 0, taskcommon.Resource{CPU: 1, Memory: 64 << 20}))
	waitState(t, e, 9, taskcommon.Finished)
	// Query refreshes the TTL, so look at the task table without it.
	dir := filepath.Join(e.cfg.LocalRoot, "74657374-9-100")
	require.Eventually(t, func() bool {
		e.mu.Lock()
		_, ok := e.tasks[taskKey{"test", 9}]
		e.mu.Unlock()
		// Drop removes the task after execution ends, then deletes the directory.
		_, err := os.Stat(dir)
		return !ok && os.IsNotExist(err)
	}, 2*time.Second, 10*time.Millisecond)
}

func TestExecutorReplacesARepeatedTask(t *testing.T) {
	e, store := testExecutor(t, time.Hour)
	base := "sst/1/v"
	in := uploadInput(t, store, base, 1, "a", "a")
	req := &pkindexpb.CompactionRequest{TaskId: 10, SstBasePath: base, Inputs: []*pkindexpb.SSTRef{in}, SortedRunId: 9, OutputIdBegin: 100, OutputIdEnd: 110, TargetFileSize: 1 << 20}
	require.NoError(t, e.Create(context.Background(), "test", req, 0, taskcommon.Resource{CPU: 1, Memory: 64 << 20}))
	waitState(t, e, 10, taskcommon.Finished)
	again := proto.Clone(req).(*pkindexpb.CompactionRequest)
	again.OutputIdBegin, again.OutputIdEnd = 200, 210
	require.NoError(t, e.Create(context.Background(), "test", again, 0, taskcommon.Resource{CPU: 1, Memory: 64 << 20}))
	result := waitState(t, e, 10, taskcommon.Finished)
	require.EqualValues(t, 200, result.GetOutputs()[0].GetId())
}

func TestExecutorDropCancelsARunningTask(t *testing.T) {
	e, _ := testExecutor(t, time.Hour)
	blocked := make(chan struct{})
	e.newStore = fixedStore(blockingStore{release: blocked})
	req := &pkindexpb.CompactionRequest{TaskId: 13, SstBasePath: "b", Inputs: []*pkindexpb.SSTRef{{Id: 1, Size: 1}}, SortedRunId: 9, OutputIdBegin: 1, OutputIdEnd: 2, TargetFileSize: 1}
	require.NoError(t, e.Create(context.Background(), "test", req, 0, taskcommon.Resource{CPU: 1, Memory: 64 << 20}))
	require.EqualValues(t, 4, e.Slots())
	done := make(chan struct{})
	go func() { e.Drop("test", 13); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Drop did not cancel the running task")
	}
	close(blocked)
	require.Zero(t, e.Slots())
}

// blockingStore blocks DownloadFile until ctx ends or release is closed.
type blockingStore struct{ release chan struct{} }

func (s blockingStore) UploadFile(context.Context, string, string) error { return nil }
func (s blockingStore) DownloadFile(ctx context.Context, _, _ string) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.release:
		return nil
	}
}

func TestExecutorWipesLocalRootBeforeFirstTask(t *testing.T) {
	root := filepath.Join(t.TempDir(), "pkindex_compaction")
	require.NoError(t, os.MkdirAll(filepath.Join(root, "42", "in"), 0o755))
	store := dirStore{root: t.TempDir()}
	e, err := New(context.Background(), Config{LocalRoot: root, TerminalTaskTTL: time.Hour, TaskSlot: 1, Parallelism: 1}, fixedStore(store))
	require.NoError(t, err)
	defer e.Close()
	_, err = os.Stat(filepath.Join(root, "42"))
	require.NoError(t, err) // New does not touch the disk

	in := uploadInput(t, store, "b", 1, "a", "a")
	req := &pkindexpb.CompactionRequest{TaskId: 1, SstBasePath: "b", Inputs: []*pkindexpb.SSTRef{in}, SortedRunId: 9, OutputIdBegin: 100, OutputIdEnd: 110, TargetFileSize: 1 << 20}
	require.NoError(t, e.Create(context.Background(), "test", req, 0, taskcommon.Resource{CPU: 1, Memory: 64 << 20}))
	_, err = os.Stat(filepath.Join(root, "42"))
	require.True(t, os.IsNotExist(err))
	waitState(t, e, 1, taskcommon.Finished)
}

func TestExecutorRetriesPreparingAnUnwritableRoot(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	parent := t.TempDir()
	require.NoError(t, os.Chmod(parent, 0o500))
	defer func() { _ = os.Chmod(parent, 0o755) }()
	store := dirStore{root: t.TempDir()}
	e, err := New(context.Background(), Config{LocalRoot: filepath.Join(parent, "pkindex_compaction"), TerminalTaskTTL: time.Hour, TaskSlot: 1, Parallelism: 1}, fixedStore(store))
	require.NoError(t, err)
	defer e.Close()

	in := uploadInput(t, store, "b", 1, "a", "a")
	req := &pkindexpb.CompactionRequest{TaskId: 2, SstBasePath: "b", Inputs: []*pkindexpb.SSTRef{in}, SortedRunId: 9, OutputIdBegin: 100, OutputIdEnd: 110, TargetFileSize: 1 << 20}
	require.Error(t, e.Create(context.Background(), "test", req, 0, taskcommon.Resource{CPU: 1, Memory: 64 << 20}))
	require.NoError(t, os.Chmod(parent, 0o755))
	require.NoError(t, e.Create(context.Background(), "test", req, 0, taskcommon.Resource{CPU: 1, Memory: 64 << 20}))
	waitState(t, e, 2, taskcommon.Finished)
}

// delayedCancelStore lets a download observe cancellation before releasing its
// resources, as a slow object-store request can do while unwinding.
type delayedCancelStore struct {
	entered, canceled, release chan struct{}
}

func (s delayedCancelStore) UploadFile(context.Context, string, string) error { return nil }

func (s delayedCancelStore) DownloadFile(ctx context.Context, _, _ string) error {
	close(s.entered)
	<-ctx.Done()
	close(s.canceled)
	<-s.release
	return ctx.Err()
}

func TestExecutorBooksResourceUntilCanceledExecutionExits(t *testing.T) {
	e, _ := testExecutor(t, time.Hour)
	store := delayedCancelStore{make(chan struct{}), make(chan struct{}), make(chan struct{})}
	e.newStore = fixedStore(store)
	// Release the download even when an assertion fails, before executor cleanup.
	t.Cleanup(func() { close(store.release) })
	price := taskcommon.Resource{CPU: 3, Memory: 99 << 20}
	req := &pkindexpb.CompactionRequest{
		TaskId: 30, SstBasePath: "b", Inputs: []*pkindexpb.SSTRef{{Id: 1, Size: 1}},
		SortedRunId: 31, OutputIdBegin: 100, OutputIdEnd: 110, TargetFileSize: 128 << 20,
	}
	require.NoError(t, e.Create(context.Background(), "test", req, 0, price))
	select {
	case <-store.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("download did not start")
	}
	require.Equal(t, price, e.Resource())
	dropped := make(chan struct{})
	go func() { e.Drop("test", req.GetTaskId()); close(dropped) }()
	select {
	case <-store.canceled:
	case <-time.After(5 * time.Second):
		t.Fatal("download did not observe cancellation")
	}
	require.Equal(t, price, e.Resource(), "canceled execution is still unwinding")
	// Send once rather than closing: cleanup owns the close.
	store.release <- struct{}{}
	select {
	case <-dropped:
	case <-time.After(5 * time.Second):
		t.Fatal("Drop did not finish")
	}
	require.True(t, e.Resource().IsZero())
}

func TestExecutorCreateIsIdempotentForSameAttempt(t *testing.T) {
	t.Run("in-flight", func(t *testing.T) {
		e, _ := testExecutor(t, time.Hour)
		entered := make(chan struct{})
		release := make(chan struct{})
		defer close(release)
		var starts atomic.Int32
		e.newStore = func(context.Context, *indexpb.StorageConfig) (Store, error) {
			if starts.Add(1) == 1 {
				close(entered)
			}
			return blockingStore{release: release}, nil
		}
		req := &pkindexpb.CompactionRequest{
			TaskId: 40, SstBasePath: "b", Inputs: []*pkindexpb.SSTRef{{Id: 1, Size: 10}},
			SortedRunId: 9, OutputIdBegin: 100, OutputIdEnd: 110, TargetFileSize: 1 << 20,
		}
		require.NoError(t, e.Create(context.Background(), "test", req, 3, taskcommon.Resource{CPU: 1, Memory: 64 << 20}))
		<-entered
		e.mu.Lock()
		firstTask := e.tasks[taskKey{"test", 40}]
		reservedBefore := e.diskReserved
		e.mu.Unlock()

		// Transport retry with the exact same output ID range must not cancel or restart.
		retryReq := proto.Clone(req).(*pkindexpb.CompactionRequest)
		require.NoError(t, e.Create(context.Background(), "test", retryReq, 3, taskcommon.Resource{CPU: 1, Memory: 64 << 20}))
		e.mu.Lock()
		afterTask := e.tasks[taskKey{"test", 40}]
		reservedAfter := e.diskReserved
		e.mu.Unlock()
		require.Same(t, firstTask, afterTask)
		require.Equal(t, reservedBefore, reservedAfter)
		require.EqualValues(t, 1, starts.Load())
		require.EqualValues(t, 3, e.Slots())
	})

	t.Run("finished", func(t *testing.T) {
		e, store := testExecutor(t, time.Hour)
		var runs atomic.Int32
		origFactory := e.newStore
		e.newStore = func(ctx context.Context, cfg *indexpb.StorageConfig) (Store, error) {
			runs.Add(1)
			return origFactory(ctx, cfg)
		}
		base := "sst/1/v"
		in := uploadInput(t, store, base, 1, "a", "a")
		req := &pkindexpb.CompactionRequest{
			TaskId: 41, SstBasePath: base, Inputs: []*pkindexpb.SSTRef{in},
			SortedRunId: 9, OutputIdBegin: 100, OutputIdEnd: 110, TargetFileSize: 1 << 20,
		}
		require.NoError(t, e.Create(context.Background(), "test", req, 4, taskcommon.Resource{}))
		firstRes := waitState(t, e, 41, taskcommon.Finished)
		require.Len(t, firstRes.GetOutputs(), 1)

		// Transport retry after completion keeps the cached Finished result.
		require.NoError(t, e.Create(context.Background(), "test", proto.Clone(req).(*pkindexpb.CompactionRequest), 4, taskcommon.Resource{}))
		state, _, res, ok := e.Query("test", 41)
		require.True(t, ok)
		require.Equal(t, taskcommon.Finished, state)
		require.Equal(t, firstRes.GetOutputs()[0].GetId(), res.GetOutputs()[0].GetId())
		require.EqualValues(t, 1, runs.Load())
	})
}

func TestExecutorSlotsSumsPerTaskSlot(t *testing.T) {
	e, _ := testExecutor(t, time.Hour) // cfg.TaskSlot == 4
	release := make(chan struct{})
	defer close(release)
	e.newStore = fixedStore(blockingStore{release: release})

	mkReq := func(id int64) *pkindexpb.CompactionRequest {
		return &pkindexpb.CompactionRequest{
			TaskId: id, SstBasePath: "b", Inputs: []*pkindexpb.SSTRef{{Id: 1, Size: 1}},
			SortedRunId: 9, OutputIdBegin: id * 10, OutputIdEnd: id*10 + 5, TargetFileSize: 1,
		}
	}
	require.NoError(t, e.Create(context.Background(), "cluster-a", mkReq(1), 2, taskcommon.Resource{}))
	require.NoError(t, e.Create(context.Background(), "cluster-b", mkReq(2), 7, taskcommon.Resource{}))
	require.NoError(t, e.Create(context.Background(), "cluster-c", mkReq(3), 0, taskcommon.Resource{})) // falls back to cfg.TaskSlot (4)
	require.EqualValues(t, 2+7+4, e.Slots())

	e.Drop("cluster-b", 2)
	require.EqualValues(t, 2+4, e.Slots())
}

func fixedStore(store Store) StoreFactory {
	return func(context.Context, *indexpb.StorageConfig) (Store, error) { return store, nil }
}

func shortenTransferTimeout(e *Executor, timeout time.Duration) {
	create := e.newStore
	e.newStore = func(ctx context.Context, config *indexpb.StorageConfig) (Store, error) {
		store, err := create(ctx, config)
		return &timedStore{Store: store, timeout: timeout}, err
	}
}
