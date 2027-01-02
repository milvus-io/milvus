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

package packed

import (
	"context"
	"fmt"
	"os"
	"path"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	storageffi "github.com/milvus-io/milvus/pkg/v3/storagev2/ffi"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestAsyncManifestRoundTrip(t *testing.T) {
	cfg := manifestTestStorageConfig(t)
	io := NewManifestIOContext(2)
	defer io.Close()
	ctx := context.Background()
	base := path.Join(cfg.RootPath, "async-segment")
	index := ManifestIndexInfo{ColumnName: "100", IndexName: "index", IndexType: "FLAT", Path: "artifact", FieldID: 100, IndexID: 1, BuildID: 2}
	first, err := CommitManifestUpdatesWithResultAsync(ctx, io, MarshalManifestPath(base, 0), cfg, &ManifestUpdates{Indexes: []ManifestIndexInfo{index}})
	require.NoError(t, err)
	entries, err := GetManifestIndexInfosAsync(ctx, io, first.ManifestPath, cfg)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	syncEntries, err := GetManifestIndexInfos(first.ManifestPath, cfg)
	require.NoError(t, err)
	require.Equal(t, entries, syncEntries)
	lobs, err := GetManifestLobFilesAsync(ctx, io, first.ManifestPath, cfg)
	require.NoError(t, err)
	require.Empty(t, lobs)
	require.Equal(t, int64(2), entries[0].BuildID)
	_, err = CommitManifestUpdatesWithResultAsync(ctx, io, first.ManifestPath, cfg, &ManifestUpdates{DropIndexes: []DropIndexEntry{{IndexID: 1, ExpectedBuildID: 3}}})
	require.Error(t, err)
	second, err := CommitManifestUpdatesWithResultAsync(ctx, io, first.ManifestPath, cfg, &ManifestUpdates{DropIndexes: []DropIndexEntry{{IndexID: 1, ExpectedBuildID: 2}}})
	require.NoError(t, err)
	entries, err = GetManifestIndexInfosAsync(ctx, io, second.ManifestPath, cfg)
	require.NoError(t, err)
	require.Empty(t, entries)
	unchanged, err := CommitManifestUpdatesWithResultAsync(ctx, io, second.ManifestPath, cfg, &ManifestUpdates{DropIndexes: []DropIndexEntry{{IndexID: 1, ExpectedBuildID: 2}}})
	require.NoError(t, err)
	require.Equal(t, second.ManifestPath, unchanged.ManifestPath)
	// Closing one owner never shuts down another coordinator's context.
	io.Close()
	other := NewManifestIOContext(1)
	defer other.Close()
	_, err = GetManifestIndexInfosAsync(ctx, other, first.ManifestPath, cfg)
	require.NoError(t, err)
	_, err = GetManifestIndexInfosAsync(ctx, io, first.ManifestPath, cfg)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
}

// On object storage an async commit records the size of the manifest object it
// wrote, like CommitManifestUpdates, and every async open passes the size a
// manifest path records. loon reads exactly the recorded number of bytes, so a
// wrong size fails each entry point; those reads come first because loon caches
// a revision once it has been read.
func TestAsyncManifestRecordsAndPassesManifestSize(t *testing.T) {
	paramtable.Init()
	cfg := CreateStorageConfig()
	if cfg.GetStorageType() == "local" {
		t.Skip("local storage records no manifest size")
	}
	EnsureTestBucket(t, cfg)
	io := NewManifestIOContext(2)
	defer io.Close()
	ctx := context.Background()
	base := path.Join(cfg.GetRootPath(), fmt.Sprintf("async_manifest_size/%d", time.Now().UnixNano()))
	requireRecordedSize := func(manifestPath string) ManifestJSON {
		t.Helper()
		manifest, err := ParseManifestPath(manifestPath)
		require.NoError(t, err)
		manifestFile, err := ManifestFilePath(manifestPath)
		require.NoError(t, err)
		data, err := ReadFile(cfg, manifestFile)
		require.NoError(t, err)
		require.EqualValues(t, len(data), manifest.Size, "path %s", manifestPath)
		return manifest
	}

	index := ManifestIndexInfo{ColumnName: "100", IndexName: "index", IndexType: "FLAT", Path: "artifact", FieldID: 100, IndexID: 1, BuildID: 2}
	first, err := CommitManifestUpdatesWithResultAsync(ctx, io, MarshalManifestPath(base, ManifestEarliest), cfg,
		&ManifestUpdates{Indexes: []ManifestIndexInfo{index}})
	require.NoError(t, err)
	recorded := requireRecordedSize(first.ManifestPath)

	wrongSize := recorded
	wrongSize.Size += 7
	wrong := marshalManifestPath(wrongSize)
	_, err = GetManifestIndexInfosAsync(ctx, io, wrong, cfg)
	require.Error(t, err, "GetManifestIndexInfosAsync")
	_, err = GetManifestLobFilesAsync(ctx, io, wrong, cfg)
	require.Error(t, err, "GetManifestLobFilesAsync")
	done := make(chan error, 1)
	require.NoError(t, SubmitManifestIndexInfos(ctx, io, wrong, cfg, func(_ []ManifestIndexInfo, err error) { done <- err }))
	require.Error(t, <-done, "SubmitManifestIndexInfos")
	_, err = CommitManifestUpdatesWithResultAsync(ctx, io, wrong, cfg,
		&ManifestUpdates{DropIndexes: []DropIndexEntry{{IndexID: 1, ExpectedBuildID: 2}}})
	require.Error(t, err, "CommitManifestUpdatesWithResultAsync")

	entries, err := GetManifestIndexInfosAsync(ctx, io, first.ManifestPath, cfg)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	second, err := CommitManifestUpdatesWithResultAsync(ctx, io, first.ManifestPath, cfg,
		&ManifestUpdates{DropIndexes: []DropIndexEntry{{IndexID: 1, ExpectedBuildID: 2}}})
	require.NoError(t, err)
	require.Equal(t, recorded.ManifestVersion+1, requireRecordedSize(second.ManifestPath).ManifestVersion)
	entries, err = GetManifestIndexInfosAsync(ctx, io, second.ManifestPath, cfg)
	require.NoError(t, err)
	require.Empty(t, entries)
}

// Like CommitManifestUpdates, an empty update returns the base pointer verbatim
// without I/O, so a pointer spelled differently from MarshalManifestPath keeps
// its exact text, and a base that is not a manifest path is corrupt metadata,
// rejected before admission.
func TestSubmitManifestUpdatesBasePointer(t *testing.T) {
	io := NewManifestIOContext(1)
	defer io.Close()
	respelled := `{"base_path":"files/insert_log/1/2/3","size":1024,"ver":5}`
	result, err := CommitManifestUpdatesWithResultAsync(context.Background(), io, respelled, nil, &ManifestUpdates{})
	require.NoError(t, err)
	require.Equal(t, respelled, result.ManifestPath)

	called := false
	err = SubmitManifestUpdates(context.Background(), io, "not a manifest path", nil,
		&ManifestUpdates{DeltaLogs: []DeltaLogEntry{{Path: "delta/1", NumEntries: 1}}},
		func(ManifestUpdateResult, error) { called = true })
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.False(t, called, "rejected submissions must not deliver a callback")
	require.Empty(t, io.slots, "rejected submission must not hold admission")
}

// A commit proven to change nothing against the loaded revision also hands back
// the base pointer verbatim.
func TestAsyncManifestNoopCommitKeepsBaseSpelling(t *testing.T) {
	cfg := manifestTestStorageConfig(t)
	io := NewManifestIOContext(1)
	defer io.Close()
	base := path.Join(cfg.RootPath, "async-respelled")
	published, err := CommitManifestUpdates(MarshalManifestPath(base, ManifestEarliest), cfg, &ManifestUpdates{
		Indexes: []ManifestIndexInfo{{ColumnName: "100", IndexName: "index", IndexType: "FLAT", Path: "artifact", FieldID: 100, IndexID: 1, BuildID: 2}},
	})
	require.NoError(t, err)
	_, version, err := UnmarshalManifestPath(published)
	require.NoError(t, err)
	respelled := fmt.Sprintf(`{"base_path":%q,"ver":%d}`, base, version)
	require.NotEqual(t, published, respelled)

	result, err := CommitManifestUpdatesWithResultAsync(context.Background(), io, respelled, cfg,
		&ManifestUpdates{DropIndexes: []DropIndexEntry{{IndexID: 99, ExpectedBuildID: 999}}})
	require.NoError(t, err)
	require.Equal(t, respelled, result.ManifestPath)
}

func TestAsyncManifestWorkersGrowOnDemand(t *testing.T) {
	for _, limit := range []int{3, 1024} {
		t.Run(strconv.Itoa(limit), func(t *testing.T) {
			io := NewManifestIOContext(limit)
			defer io.Close()
			workerCount := func() int {
				io.taskMu.Lock()
				defer io.taskMu.Unlock()
				return io.workerCount
			}
			idle := func() bool {
				io.taskMu.Lock()
				defer io.taskMu.Unlock()
				return io.pendingTasks == 0
			}
			// Sequential demand reuses one worker, even with a large upper bound.
			for range 2 {
				release := make(chan struct{})
				var unblock sync.Once
				defer unblock.Do(func() { close(release) })
				entered, err := testQueueManifestBlock(io, release)
				require.NoError(t, err)
				select {
				case <-entered:
				case <-time.After(5 * time.Second):
					t.Fatal("worker did not start")
				}
				require.Equal(t, 1, workerCount())
				unblock.Do(func() { close(release) })
				require.Eventually(t, idle, time.Second, time.Millisecond)
			}
			// Three blocked native tasks must all progress without exceeding demand.
			release := make(chan struct{})
			var unblock sync.Once
			defer unblock.Do(func() { close(release) })
			for i := 1; i <= 3; i++ {
				entered, err := testQueueManifestBlock(io, release)
				require.NoError(t, err)
				select {
				case <-entered:
				case <-time.After(5 * time.Second):
					t.Fatal("workers did not grow with demand")
				}
				require.Equal(t, i, workerCount())
			}
			if limit == 3 {
				entered, err := testQueueManifestBlock(io, release)
				require.NoError(t, err)
				require.Equal(t, 3, workerCount())
				select {
				case <-entered:
					t.Fatal("worker count exceeded the limit")
				default:
				}
			}
			closed := make(chan struct{})
			go func() { io.Close(); close(closed) }()
			select {
			case <-closed:
				t.Fatal("Close returned before running tasks finished")
			case <-time.After(20 * time.Millisecond):
			}
			unblock.Do(func() { close(release) })
			select {
			case <-closed:
			case <-time.After(5 * time.Second):
				t.Fatal("Close did not join workers")
			}
			require.True(t, idle())
		})
	}
}

// Expose a deadline without signaling Go cancellation, so this test can only
// pass when the caller-owned handle carries the timeout into the native queue.
type manifestDeadlineOnlyContext struct {
	context.Context
	deadline time.Time
}

func (ctx manifestDeadlineOnlyContext) Deadline() (time.Time, bool) {
	return ctx.deadline, true
}

func TestAsyncManifestNativeQueueDeadline(t *testing.T) {
	for _, operation := range []string{"open", "commit"} {
		t.Run(operation, func(t *testing.T) {
			cfg := manifestTestStorageConfig(t)
			io := NewManifestIOContext(2)
			defer io.Close()
			base := path.Join(cfg.RootPath, "native-deadline")
			invoke := func(ctx context.Context) error {
				_, err := GetManifestIndexInfosAsync(ctx, io, MarshalManifestPath(base, 0), cfg)
				return err
			}
			if operation == "commit" {
				commit, cleanup, err := testOpenManifestCommit(io, base, cfg)
				require.NoError(t, err)
				defer cleanup()
				invoke = func(ctx context.Context) error { _, err := commit(ctx); return err }
			}
			release := make(chan struct{})
			var unblock sync.Once
			defer unblock.Do(func() { close(release) })
			for i := 0; i < 2; i++ {
				entered, err := testQueueManifestBlock(io, release)
				require.NoError(t, err)
				<-entered
			}
			ctx := manifestDeadlineOnlyContext{context.Background(), time.Now().Add(200 * time.Millisecond)}
			done := make(chan error, 1)
			go func() { done <- invoke(ctx) }()
			require.Eventually(t, func() bool { return len(io.tasks) == 1 }, time.Second, time.Millisecond)
			<-time.After(time.Until(ctx.deadline) + 20*time.Millisecond)
			unblock.Do(func() { close(release) })
			err := <-done
			require.ErrorIs(t, err, ErrLoonTransient)
			require.ErrorContains(t, err, "did not start")
			if operation == "commit" {
				var commitErr *ManifestCommitError
				require.ErrorAs(t, err, &commitErr)
				require.Equal(t, ManifestNotCommitted, commitErr.Outcome)
			}
		})
	}
}

func TestAsyncManifestQueuedCancelAndCloseDrain(t *testing.T) {
	cfg := manifestTestStorageConfig(t)
	io := NewManifestIOContext(1)
	release := make(chan struct{})
	var unblock sync.Once
	defer io.Close()
	defer unblock.Do(func() { close(release) })
	entered, err := testQueueManifestBlock(io, release)
	require.NoError(t, err)
	<-entered
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := GetManifestIndexInfosAsync(ctx, io, MarshalManifestPath(path.Join(cfg.RootPath, "queued"), 0), cfg)
		done <- err
	}()
	require.Eventually(t, func() bool { return len(io.tasks) == 1 }, time.Second, time.Millisecond)
	cancel()
	closed := make(chan struct{})
	go func() { io.Close(); close(closed) }()
	select {
	case <-closed:
		t.Fatal("Close returned before the accepted operation drained")
	case <-time.After(20 * time.Millisecond):
	}
	unblock.Do(func() { close(release) })
	require.ErrorIs(t, <-done, context.Canceled)
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("Close did not drain callbacks")
	}
}

func TestAsyncManifestAdmissionRejection(t *testing.T) {
	cfg := manifestTestStorageConfig(t)
	io := NewManifestIOContext(1)
	release := make(chan struct{})
	defer io.Close()
	defer close(release)
	entered, err := testQueueManifestBlock(io, release)
	require.NoError(t, err)
	<-entered
	_, err = testQueueManifestBlock(io, release)
	require.NoError(t, err)
	_, err = testQueueManifestBlock(io, release)
	require.NoError(t, err)
	_, err = GetManifestIndexInfosAsync(context.Background(), io, MarshalManifestPath(path.Join(cfg.RootPath, "rejected"), 0), cfg)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrLoonTransient)
	called := false
	err = SubmitManifestIndexInfos(context.Background(), io, MarshalManifestPath(path.Join(cfg.RootPath, "rejected"), 0), cfg,
		func([]ManifestIndexInfo, error) { called = true })
	require.ErrorIs(t, err, ErrLoonTransient)
	require.False(t, called, "rejected submissions must not deliver a callback")
	err = SubmitManifestUpdates(context.Background(), io, MarshalManifestPath(path.Join(cfg.RootPath, "rejected"), 0), cfg,
		&ManifestUpdates{DeltaLogs: []DeltaLogEntry{{Path: "delta", NumEntries: 1}}},
		func(ManifestUpdateResult, error) { called = true })
	require.ErrorIs(t, err, ErrLoonTransient)
	require.False(t, called, "rejected commits must not deliver a callback")
	require.Empty(t, io.slots, "rejected submission must release admission")
}

func TestAsyncManifestQueuedCommitDeadline(t *testing.T) {
	cfg := manifestTestStorageConfig(t)
	io := NewManifestIOContext(2)
	defer io.Close()
	commit, cleanup, err := testOpenManifestCommit(io, path.Join(cfg.RootPath, "cancel-commit"), cfg)
	require.NoError(t, err)
	defer cleanup()
	release := make(chan struct{})
	var unblock sync.Once
	defer unblock.Do(func() { close(release) })
	for i := 0; i < 2; i++ {
		entered, err := testQueueManifestBlock(io, release)
		require.NoError(t, err)
		<-entered
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := commit(ctx); done <- err }()
	require.Eventually(t, func() bool { return len(io.tasks) == 1 }, time.Second, time.Millisecond)
	<-ctx.Done()
	// The native task checks the expired deadline before executing the commit.
	unblock.Do(func() { close(release) })
	var commitErr *ManifestCommitError
	err = <-done
	require.ErrorAs(t, err, &commitErr)
	require.Equal(t, ManifestNotCommitted, commitErr.Outcome)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestAsyncManifestCommitOutcomeSurvivesCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	version, size, err := (manifestCommitResult{outcome: ManifestCommitted, version: 42, size: 1024}).finish(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(42), version)
	require.Equal(t, int64(1024), size)
	for _, outcome := range []ManifestCommitOutcome{ManifestNotCommitted, ManifestCommitUnknown} {
		_, _, err := (manifestCommitResult{outcome: outcome, version: -1, size: -1, err: ErrLoonTransient}).finish(ctx)
		var commitErr *ManifestCommitError
		require.True(t, errors.As(merr.Wrap(err, "coordinator commit"), &commitErr))
		require.Equal(t, outcome, commitErr.Outcome)
		if outcome == ManifestNotCommitted {
			require.ErrorIs(t, err, context.Canceled)
		} else {
			require.NotErrorIs(t, err, context.Canceled)
			require.ErrorIs(t, err, ErrLoonTransient)
		}
	}
}

func TestAsyncManifestAdmissionCancellation(t *testing.T) {
	io := NewManifestIOContext(1)
	defer io.Close()
	io.slots <- struct{}{}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, io.acquire(ctx), context.Canceled)
	<-io.slots
}

// Exercise UNKNOWN from the real C callback, rather than only constructing the
// Go error: opening version zero succeeds but commit cannot create its directory.
func TestAsyncManifestNativeCommitFailureIsUnknown(t *testing.T) {
	cfg := manifestTestStorageConfig(t)
	io := NewManifestIOContext(1)
	defer io.Close()
	obstacle := path.Join(cfg.RootPath, "file")
	require.NoError(t, os.WriteFile(obstacle, []byte("not a directory"), 0o600))
	got, err := CommitManifestUpdatesWithResultAsync(context.Background(), io, MarshalManifestPath(path.Join(obstacle, "segment"), 0), cfg,
		&ManifestUpdates{Indexes: []ManifestIndexInfo{{ColumnName: "100", IndexName: "index", IndexType: "FLAT", Path: "artifact", FieldID: 100, IndexID: 1, BuildID: 2}}})
	require.Empty(t, got.ManifestPath)
	require.Nil(t, got.HasIndexes, "failed commits must not publish a projected marker")
	var commitErr *ManifestCommitError
	require.ErrorAs(t, err, &commitErr)
	require.Equal(t, ManifestCommitUnknown, commitErr.Outcome)
}

func TestAsyncManifestCloseWakesAdmissionWaiters(t *testing.T) {
	io := NewManifestIOContext(1)
	require.NoError(t, io.acquire(context.Background()))
	var release sync.Once
	defer io.Close()
	defer release.Do(io.release)
	waiting := make(chan error, 1)
	go func() { waiting <- io.acquire(context.Background()) }()
	closed := make(chan struct{})
	go func() { io.Close(); close(closed) }()
	select {
	case err := <-waiting:
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	case <-time.After(time.Second):
		t.Fatal("Close did not wake queued admission")
	}
	release.Do(io.release)
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("Close did not finish after callers drained")
	}
}

func TestAsyncManifestSingleExecutorSubmissions(t *testing.T) {
	cfg := manifestTestStorageConfig(t)
	io := NewManifestIOContext(1)
	defer io.Close()
	base := path.Join(cfg.RootPath, "single-executor")
	manifest, err := CommitManifestUpdates(MarshalManifestPath(base, 0), cfg, &ManifestUpdates{
		Indexes: []ManifestIndexInfo{{ColumnName: "100", IndexName: "index", IndexType: "FLAT", Path: "artifact", FieldID: 100, IndexID: 1, BuildID: 2}},
	})
	require.NoError(t, err)
	type result struct {
		entries []ManifestIndexInfo
		err     error
	}
	const count = 16
	completed := make(chan result, count)
	submitted := make(chan error, 1)
	go func() {
		for range count {
			if err := SubmitManifestIndexInfos(context.Background(), io, manifest, cfg, func(entries []ManifestIndexInfo, err error) {
				completed <- result{entries, err}
			}); err != nil {
				submitted <- err
				return
			}
		}
		submitted <- nil
	}()
	// Even without a result consumer, callbacks must release admission. With
	// one executor worker this also catches waiting for a callback in that pool.
	select {
	case err := <-submitted:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("single executor stalled while submitting reads")
	}
	io.Close()
	require.Len(t, completed, count, "Close must drain all callback deliveries")
	for range count {
		result := <-completed
		require.NoError(t, result.err)
		require.Len(t, result.entries, 1)
		require.Equal(t, int64(2), result.entries[0].BuildID)
	}
	called := false
	err = SubmitManifestIndexInfos(context.Background(), io, manifest, cfg, func([]ManifestIndexInfo, error) { called = true })
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.False(t, called)
}

func TestAsyncManifestSubmissionCancellationDrains(t *testing.T) {
	for _, operation := range []string{"read", "commit"} {
		t.Run(operation, func(t *testing.T) {
			cfg := manifestTestStorageConfig(t)
			io := NewManifestIOContext(1)
			defer io.Close()
			release := make(chan struct{})
			var unblock sync.Once
			defer unblock.Do(func() { close(release) })
			entered, err := testQueueManifestBlock(io, release)
			require.NoError(t, err)
			<-entered
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			completed := make(chan error, 1)
			if operation == "read" {
				require.NoError(t, SubmitManifestIndexInfos(ctx, io, MarshalManifestPath(path.Join(cfg.RootPath, "cancel"), 0), cfg,
					func(_ []ManifestIndexInfo, err error) { completed <- err }))
			} else {
				require.NoError(t, SubmitManifestUpdates(ctx, io, MarshalManifestPath(path.Join(cfg.RootPath, "cancel"), 0), cfg,
					&ManifestUpdates{DeltaLogs: []DeltaLogEntry{{Path: "delta", NumEntries: 1}}},
					func(_ ManifestUpdateResult, err error) { completed <- err }))
			}
			cancel()
			closed := make(chan struct{})
			go func() { io.Close(); close(closed) }()
			select {
			case <-closed:
				t.Fatal("Close returned before accepted operation's callback")
			case <-time.After(20 * time.Millisecond):
			}
			unblock.Do(func() { close(release) })
			select {
			case err := <-completed:
				require.ErrorIs(t, err, context.Canceled)
			case <-time.After(5 * time.Second):
				t.Fatal("canceled operation never completed")
			}
			select {
			case <-closed:
			case <-time.After(5 * time.Second):
				t.Fatal("Close did not drain the canceled operation")
			}
		})
	}
}

func TestAsyncManifestCommitSubmissionsSingleWorker(t *testing.T) {
	cfg := manifestTestStorageConfig(t)
	io := NewManifestIOContext(1)
	defer io.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	const count = 16
	type result struct {
		path string
		err  error
	}
	completed := make(chan result, count)
	for i := range count {
		require.NoError(t, SubmitManifestUpdates(ctx, io, MarshalManifestPath(path.Join(cfg.RootPath, strconv.Itoa(i)), 0), cfg,
			&ManifestUpdates{Indexes: []ManifestIndexInfo{{ColumnName: "100", IndexName: "index", IndexType: "FLAT", Path: "artifact", FieldID: 100, IndexID: 1, BuildID: 2}}},
			func(updateResult ManifestUpdateResult, err error) {
				completed <- result{updateResult.ManifestPath, err}
			}))
	}
	// Close drains the open -> commit chain and every terminal callback.
	io.Close()
	require.Len(t, completed, count)
	for range count {
		result := <-completed
		require.NoError(t, result.err)
		entries, err := GetManifestIndexInfos(result.path, cfg)
		require.NoError(t, err)
		require.Len(t, entries, 1)
		require.Equal(t, int64(2), entries[0].BuildID)
	}
	called := false
	err := SubmitManifestUpdates(ctx, io, MarshalManifestPath(path.Join(cfg.RootPath, "closed"), 0), cfg,
		&ManifestUpdates{DeltaLogs: []DeltaLogEntry{{Path: "delta", NumEntries: 1}}},
		func(ManifestUpdateResult, error) { called = true })
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.False(t, called)
}

func TestManifestIndexesAfterUpdatesUsesFieldID(t *testing.T) {
	indexes := []ManifestIndexInfo{
		{FieldID: 100, IndexID: 1, ColumnName: "vector"},
		{FieldID: 100, IndexID: 2, ColumnName: ""},
		{FieldID: 101, IndexID: 3, ColumnName: "100"},
	}
	for _, tc := range []struct {
		name    string
		columns []string
		drops   []int64
		add     bool
		want    bool
	}{
		{
			name: "unaffected field survives despite name collision", columns: []string{"100"}, want: true,
		},
		{
			name: "all affected fields invalidated regardless of names", columns: []string{"100", "101"}, want: false,
		},
		{
			name: "append invalidates both indexes on the same field", columns: []string{"100"}, drops: []int64{3}, want: false,
		},
		{
			name: "explicit drop preserves another index on the field", columns: []string{"101"}, drops: []int64{1}, want: true,
		},
		{
			name: "additions survive invalidation", columns: []string{"100", "101"}, add: true, want: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			updates := &ManifestUpdates{}
			for _, id := range tc.drops {
				updates.DropIndexes = append(updates.DropIndexes, DropIndexEntry{IndexID: id})
			}
			if tc.add {
				updates.Indexes = indexes[:1]
			}
			got := manifestIndexesAfterUpdates(indexes, updates, tc.drops, tc.columns)
			require.NotNil(t, got)
			require.Equal(t, tc.want, *got)
		})
	}
}

// Compare the in-memory marker with the actual native resolver's persisted
// output. This also guards the adapter against drift in index invalidation rules.
func TestAsyncManifestIndexMarkerResult(t *testing.T) {
	for _, scenario := range []string{"drop_one", "drop_all", "absent_drop", "drop_and_add", "stale_drop_and_add", "version_drift", "append_columns", "append_segment", "append_and_add", "append_empty_name", "append_name_collision", "append_shared_field", "add_column_group", "column_group_entry", "replace_last_indexed_column", "replace_indexed_column_with_survivor", "drop_missing_column", "delta_only", "empty_updates"} {
		t.Run(scenario, func(t *testing.T) {
			cfg := manifestTestStorageConfig(t)
			io := NewManifestIOContext(1)
			defer io.Close()
			base := path.Join(cfg.RootPath, scenario)
			indexes := []ManifestIndexInfo{
				{ColumnName: "vector", IndexName: "one", IndexType: "FLAT", Path: "one", FieldID: 100, IndexID: 1, BuildID: 11},
				{ColumnName: "chunks[embedding]", IndexName: "two", IndexType: "FLAT", Path: "two", FieldID: 101, IndexID: 2, BuildID: 22},
			}
			switch scenario {
			case "append_empty_name":
				indexes[0].ColumnName, indexes[1].ColumnName = "", ""
			case "append_name_collision":
				indexes[0].ColumnName, indexes[1].ColumnName = "101", "100"
			case "append_shared_field":
				indexes[1].FieldID = indexes[0].FieldID
				indexes[1].ColumnName = indexes[0].ColumnName
			}
			seed := &ManifestUpdates{Indexes: indexes}
			field100 := ColumnGroupEntry{Columns: []string{"100"}, Format: "parquet"}
			if scenario == "replace_last_indexed_column" || scenario == "replace_indexed_column_with_survivor" {
				seed.ColumnGroups = []ColumnGroupEntry{field100, {Columns: []string{"101"}, Format: "parquet"}}
			}
			if scenario == "replace_last_indexed_column" {
				seed.Indexes = indexes[:1]
			}
			initial, err := CommitManifestUpdates(MarshalManifestPath(base, 0), cfg, seed)
			require.NoError(t, err)
			updates := &ManifestUpdates{}
			wantCount, wantMarker := 2, true
			switch scenario {
			case "drop_one":
				updates.DropIndexes = []DropIndexEntry{{IndexID: 1, ExpectedBuildID: 11}}
				wantCount = 1
			case "drop_all", "version_drift":
				updates.DropIndexes = []DropIndexEntry{{IndexID: 1}, {IndexID: 2}}
				wantCount = 0
				if scenario == "version_drift" {
					// A later object-storage revision must not change OVERWRITE's
					// input snapshot or the marker derived from it.
					newIndex := indexes[0]
					newIndex.IndexID, newIndex.BuildID = 3, 33
					_, err := CommitManifestUpdates(initial, cfg, &ManifestUpdates{Indexes: []ManifestIndexInfo{newIndex}})
					require.NoError(t, err)
				}
			case "absent_drop":
				updates.DropIndexes = []DropIndexEntry{{IndexID: 99}}
			case "drop_and_add", "stale_drop_and_add":
				updates.DropIndexes = []DropIndexEntry{{IndexID: 1}, {IndexID: 2}}
				updates.Indexes = indexes[:1]
				wantCount = 1
				if scenario == "stale_drop_and_add" {
					updates.DropIndexes[0].ExpectedBuildID = 99
				}
			case "append_columns", "append_segment", "append_and_add", "append_empty_name", "append_name_collision", "append_shared_field", "add_column_group":
				columns := []string{"100"}
				if scenario == "append_segment" || scenario == "append_and_add" || scenario == "append_empty_name" {
					columns = append(columns, "101")
				}
				groups, err := createColumnGroups(columns, "parquet", []Fragment{{FilePath: path.Join(base, "data.parquet"), EndRow: 1}})
				require.NoError(t, err)
				if scenario == "append_segment" {
					output := &SegmentOutput{}
					output.cOutput.column_groups = groups
					updates.NewFiles = output
					wantCount = 0
				} else {
					updates.NewFiles = &ColumnGroups{cColumnGroups: groups, addNewColumnGroups: scenario == "add_column_group"}
					wantCount = 1
				}
				defer updates.NewFiles.Destroy()
				if scenario == "append_and_add" {
					updates.Indexes = indexes[:1]
				}
				if scenario == "add_column_group" {
					wantCount, wantMarker = 2, false
				}
				if scenario == "append_empty_name" || scenario == "append_shared_field" {
					wantCount = 0
				}
			case "column_group_entry":
				updates.ColumnGroups = []ColumnGroupEntry{{Columns: []string{"100"}, Format: "parquet"}}
				wantMarker = false
			case "replace_last_indexed_column", "replace_indexed_column_with_survivor":
				updates.DropColumns = []string{"100"}
				updates.ColumnGroups = []ColumnGroupEntry{field100}
				wantCount = len(seed.Indexes) - 1
			case "drop_missing_column":
				updates.DropColumns = []string{"100"}
				wantMarker = false
			case "empty_updates":
				wantMarker = false
			case "delta_only":
				updates.DeltaLogs = []DeltaLogEntry{{Path: "delta", NumEntries: 1}}
				wantMarker = false
			}
			result, err := CommitManifestUpdatesWithResultAsync(context.Background(), io, initial, cfg, updates)
			if scenario == "stale_drop_and_add" {
				require.ErrorContains(t, err, "refusing to drop build 99")
				require.Empty(t, result.ManifestPath)
				require.Nil(t, result.HasIndexes)
				return
			}
			require.NoError(t, err)
			actual, err := GetManifestIndexInfos(result.ManifestPath, cfg)
			require.NoError(t, err)
			require.Len(t, actual, wantCount)
			if scenario == "append_columns" || scenario == "append_name_collision" {
				require.Equal(t, int64(2), actual[0].IndexID)
				require.Equal(t, indexes[1].ColumnName, actual[0].ColumnName)
			}
			if wantMarker {
				require.NotNil(t, result.HasIndexes)
				require.Equal(t, len(actual) > 0, *result.HasIndexes)
			} else {
				require.Nil(t, result.HasIndexes, "an unchanged index section preserves the marker")
			}
			if scenario == "absent_drop" {
				require.Equal(t, initial, result.ManifestPath)
			}
		})
	}
}

// TestAsyncManifestDropColumns verifies the production async commit path
// (SubmitManifestUpdates -> applyAsyncManifestUpdates, the path
// meta.CommitSegmentManifests actually drives) recognizes a DropColumns-only
// update as real work. Without DropColumns in applyAsyncManifestUpdates'
// "changed" check, a drop-only update would silently return the base path and
// never produce a revision that strips the column.
func TestAsyncManifestDropColumns(t *testing.T) {
	cfg := manifestTestStorageConfig(t)
	io := NewManifestIOContext(1)
	defer io.Close()
	ctx := context.Background()
	base := path.Join(cfg.RootPath, "async_drop_columns", "seg1")

	seed, err := CommitManifestUpdates(MarshalManifestPath(base, 0), cfg, &ManifestUpdates{
		ColumnGroups: []ColumnGroupEntry{{
			Columns: []string{"100"},
			Format:  "parquet",
			Files:   []ColumnGroupFileEntry{{Path: path.Join(base, "_data", "100_a.parquet"), StartIndex: 0, EndIndex: 5}},
		}},
	})
	require.NoError(t, err)
	fields, err := GetManifestFieldIDs(seed, cfg)
	require.NoError(t, err)
	require.Contains(t, fields, int64(100))

	dropped, err := CommitManifestUpdatesWithResultAsync(ctx, io, seed, cfg, &ManifestUpdates{
		DropColumns: []string{"100"},
	})
	require.NoError(t, err)
	require.NotEqual(t, seed, dropped.ManifestPath,
		"a DropColumns-only update must produce a new revision, not return the base path unchanged")
	fields, err = GetManifestFieldIDs(dropped.ManifestPath, cfg)
	require.NoError(t, err)
	require.NotContains(t, fields, int64(100))
}

func TestSubmitManifestSnapshotMeta(t *testing.T) {
	cfg := manifestTestStorageConfig(t)
	io := NewManifestIOContext(1)
	defer io.Close()
	base := path.Join(cfg.RootPath, "snapshot")
	manifest, err := CommitManifestUpdates(MarshalManifestPath(base, 0), cfg, &ManifestUpdates{
		Indexes: []ManifestIndexInfo{{FieldID: 100, IndexID: 13, BuildID: 14, ColumnName: "100", IndexName: "vec", IndexType: "FLAT", Path: "14/1"}},
		Stats: []StatEntry{
			{Key: "text_index.101", Files: []string{path.Join(base, "_stats/text_index.101/7/1/file.v3")}, Metadata: map[string]string{"build_id": "15"}},
			{Key: "json_stats.102", Files: []string{path.Join(base, "_stats/json_stats.102/entry")}, Metadata: map[string]string{"build_id": "16"}},
		},
	})
	require.NoError(t, err)
	var result ManifestSnapshotMeta
	done := make(chan error, 1)
	require.NoError(t, SubmitManifestSnapshotMeta(t.Context(), io, manifest, cfg, func(meta ManifestSnapshotMeta, err error) {
		result = meta
		done <- err
	}))
	require.NoError(t, <-done)
	require.Len(t, result.Indexes, 1)
	require.EqualValues(t, 14, result.Indexes[0].BuildID)
	require.EqualValues(t, 15, result.TextIndexStats[101].GetBuildID())
	require.Equal(t, []string{path.Join(base, "_stats/text_index.101/7/1/file.v3")}, result.TextIndexStats[101].Files)
	require.EqualValues(t, 16, result.JSONKeyStats[102].GetBuildID())

	// Export already projects indexes with the file inventory.
	decode := mockey.Mock(storageffi.ManifestIndexInfos).Return(result.Indexes, nil).Build()
	defer decode.UnPatch()
	files, err := ReadManifestFilesWithStats(t.Context(), manifest, cfg)
	require.NoError(t, err)
	require.Equal(t, 1, decode.Times())
	require.Equal(t, result.Indexes, files.Indexes)
	require.Equal(t, result.TextIndexStats, files.TextIndexStats)
	require.Equal(t, result.JSONKeyStats, files.JSONKeyStats)
}

func TestSubmitManifestUpdates_IdempotentDeltaLogs(t *testing.T) {
	cfg := manifestTestStorageConfig(t)
	io := NewManifestIOContext(2)
	defer io.Close()
	ctx := context.Background()

	for _, tc := range []struct {
		name      string
		deltaPath func(base string) string
	}{
		{
			name:      "segment_rooted_delta",
			deltaPath: func(base string) string { return path.Join(base, "_delta", "101") },
		},
		{
			name:      "external_delta_log_path",
			deltaPath: func(_ string) string { return path.Join(cfg.RootPath, "delta_log", "1", "2", "3", "101") },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := path.Join(cfg.RootPath, "insert_log", "1", "2", tc.name)
			delta1 := tc.deltaPath(base)

			// Committing duplicates onto version 0 writes only one entry and reports no pre-existing paths.
			initialInput := []DeltaLogEntry{
				{Path: delta1, NumEntries: 10},
				{Path: delta1, NumEntries: 10},
			}
			initialUpdates := &ManifestUpdates{DeltaLogs: append([]DeltaLogEntry(nil), initialInput...)}
			first, err := CommitManifestUpdatesWithResultAsync(ctx, io, MarshalManifestPath(base, ManifestEarliest), cfg, initialUpdates)
			require.NoError(t, err)
			require.Equal(t, initialInput, initialUpdates.DeltaLogs, "caller updates must not be mutated")
			require.Empty(t, first.ExistingDeltaPaths)

			paths, err := GetDeltaLogPathsFromManifest(first.ManifestPath, cfg)
			require.NoError(t, err)
			require.Equal(t, []string{delta1}, paths)

			// Re-submitting the already-present delta log must be a no-op with no new revision.
			retryInput := []DeltaLogEntry{{Path: delta1, NumEntries: 10}}
			retryUpdates := &ManifestUpdates{DeltaLogs: append([]DeltaLogEntry(nil), retryInput...)}
			second, err := CommitManifestUpdatesWithResultAsync(ctx, io, first.ManifestPath, cfg, retryUpdates)
			require.NoError(t, err)
			require.Equal(t, first.ManifestPath, second.ManifestPath, "re-submitting existing deltalogs must not create a new manifest revision")
			require.Equal(t, map[string]struct{}{delta1: {}}, second.ExistingDeltaPaths)
			require.Equal(t, retryInput, retryUpdates.DeltaLogs, "caller updates must remain immutable")

			// A respelled pointer for the same revision keeps its exact text on a no-op.
			_, ver, err := UnmarshalManifestPath(first.ManifestPath)
			require.NoError(t, err)
			respelled := fmt.Sprintf(`{"base_path":%q,"ver":%d}`, base, ver)
			third, err := CommitManifestUpdatesWithResultAsync(ctx, io, respelled, cfg, retryUpdates)
			require.NoError(t, err)
			require.Equal(t, respelled, third.ManifestPath)
			require.Equal(t, map[string]struct{}{delta1: {}}, third.ExistingDeltaPaths)
		})
	}
}

func TestSubmitManifestUpdates_PartialDuplicateDeltaLogs(t *testing.T) {
	cfg := manifestTestStorageConfig(t)
	io := NewManifestIOContext(2)
	defer io.Close()
	ctx := context.Background()

	base := path.Join(cfg.RootPath, "insert_log", "1", "2", "partial_dup_async")
	delta1 := path.Join(base, "_delta", "201")
	delta2 := path.Join(base, "_delta", "202")

	first, err := CommitManifestUpdatesWithResultAsync(ctx, io, MarshalManifestPath(base, ManifestEarliest), cfg, &ManifestUpdates{
		DeltaLogs: []DeltaLogEntry{{Path: delta1, NumEntries: 50}},
	})
	require.NoError(t, err)
	require.Empty(t, first.ExistingDeltaPaths)

	_, v1, err := UnmarshalManifestPath(first.ManifestPath)
	require.NoError(t, err)

	// Submit [delta1, delta2, delta2]: only delta2 should be appended once, while
	// ExistingDeltaPaths reports delta1 and caller's slice remains untouched.
	mixedInput := []DeltaLogEntry{
		{Path: delta1, NumEntries: 50},
		{Path: delta2, NumEntries: 30},
		{Path: delta2, NumEntries: 30},
	}
	mixedUpdates := &ManifestUpdates{DeltaLogs: append([]DeltaLogEntry(nil), mixedInput...)}
	second, err := CommitManifestUpdatesWithResultAsync(ctx, io, first.ManifestPath, cfg, mixedUpdates)
	require.NoError(t, err)
	require.Equal(t, mixedInput, mixedUpdates.DeltaLogs, "caller updates must remain immutable")
	require.Equal(t, map[string]struct{}{delta1: {}}, second.ExistingDeltaPaths)

	_, v2, err := UnmarshalManifestPath(second.ManifestPath)
	require.NoError(t, err)
	require.Equal(t, v1+1, v2)

	paths, err := GetDeltaLogPathsFromManifest(second.ManifestPath, cfg)
	require.NoError(t, err)
	require.Equal(t, []string{delta1, delta2}, paths)

	// Combining an already-existing delta log with a non-delta update still commits
	// the other update without duplicating delta1 and reports ExistingDeltaPaths.
	statFile := path.Join(base, "_stats", "bloom_filter.100", "1")
	withStat, err := CommitManifestUpdatesWithResultAsync(ctx, io, second.ManifestPath, cfg, &ManifestUpdates{
		DeltaLogs: []DeltaLogEntry{{Path: delta1, NumEntries: 50}},
		Stats:     []StatEntry{{Key: "bloom_filter.100", Files: []string{statFile}}},
	})
	require.NoError(t, err)
	require.NotEqual(t, second.ManifestPath, withStat.ManifestPath)
	require.Equal(t, map[string]struct{}{delta1: {}}, withStat.ExistingDeltaPaths)

	paths, err = GetDeltaLogPathsFromManifest(withStat.ManifestPath, cfg)
	require.NoError(t, err)
	require.Equal(t, []string{delta1, delta2}, paths)
}
