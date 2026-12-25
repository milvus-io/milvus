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
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pkroot "github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/dedup"
	"github.com/milvus-io/milvus/internal/pkindex/engine"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestReopenedIndexStartsEmpty(t *testing.T) {
	ctx := context.Background()
	idx := newTestIndex(t)
	idx.insert(t, 10, 1, 2)
	idx.observed.Store(10)
	// A frozen generation from a failed handover is left on disk too.
	idx.committer.set(func(c *fakeCommitter) { c.commitErrs = []error{merr.WrapErrServiceUnavailable("down")} })
	_, err := idx.Handover(ctx)
	require.Error(t, err)
	require.Len(t, idx.eng.FrozenGenerations(), 1)
	idx.reopen(t)
	require.Empty(t, idx.committer.manifest(testVChannel).SSTs)

	assert.Empty(t, idx.eng.FrozenGenerations(), "the engine directory is wiped at the open")
	assert.DirExists(t, idx.sstStore.dir, "the sst directory stays for warm start")
	assert.Zero(t, idx.partitionOf(t, 1), "the old key is gone")

	idx.insert(t, 20, 3)
	assert.EqualValues(t, 20, idx.partitionOf(t, 3))
}

// TestOpenKeepsSSTDirForInstall checks that openIndex preserves the local sst
// directory (warm start); stale files are removed when Install reconciles it.
func TestOpenKeepsSSTDirForInstall(t *testing.T) {
	idx := openTestIndex(t)
	idx.Close(context.Background())
	require.NoError(t, os.RemoveAll(indexDir(idx.root, testVChannel, testIndexID)))
	sstDir := filepath.Join(indexDir(idx.root, testVChannel, testIndexID), "sst")
	require.NoError(t, os.MkdirAll(sstDir, 0o755))
	leftover := filepath.Join(sstDir, "1001.sst.download-123")
	require.NoError(t, os.WriteFile(leftover, []byte("partial"), 0o600))

	idx.open(t)
	assert.FileExists(t, leftover, "open keeps sst/ until Install reconciles it")
	assert.Empty(t, idx.eng.FrozenGenerations())
	assert.Zero(t, idx.partitionOf(t, 1))
}

// corruptedEngine stands for an engine that finds a damaged table file: every
// read fails with an error marked ErrCorrupted.
type corruptedEngine struct {
	engine.RW
}

func (corruptedEngine) MultiGet(context.Context, [][]byte) ([][]byte, error) {
	return nil, errors.Mark(errors.New("damaged table file"), pkroot.ErrCorrupted)
}

func TestDecideErrorsReachTheCaller(t *testing.T) {
	ctx := context.Background()
	idx := newTestIndex(t)
	idx.decider = dedup.New(idx.vchannel, corruptedEngine{RW: idx.eng}, dedup.Config{Ready: idx.ready})

	// Corrupted data is reported to the caller. The WAL interceptor, not the
	// Index, decides that it makes the WAL unavailable.
	_, err := idx.Decider().Decide(ctx, insertRequest(1))
	require.Error(t, err)
	assert.True(t, errors.Is(err, pkroot.ErrCorrupted))

	// The engine of another Index is closed while the Index stays open, so
	// Decide reaches the lookup and it fails with a closed error.
	other := newTestIndex(t)
	require.NoError(t, other.eng.Close())
	_, err = other.Decider().Decide(ctx, insertRequest(2))
	require.Error(t, err)
	assert.True(t, errors.Is(err, engine.ErrClosed))
	assert.False(t, errors.Is(err, pkroot.ErrCorrupted))
}

// TestNotReadyIndexWaits checks that the writes of an Index whose committed
// table set is not installed wait for the install, and that the observe
// still applies the WAL to the engine meanwhile. Once the Index is ready,
// the decision is exact.
func TestNotReadyIndexWaits(t *testing.T) {
	ctx := context.Background()
	idx := openTestIndex(t)
	require.False(t, idx.Ready())

	_, err := idx.Decider().Decide(ctx, insertRequest(1, 3))
	var wait *dedup.WaitError
	require.ErrorAs(t, err, &wait)
	assert.Zero(t, wait.TimeTick, "the write waits only for the install")
	_, err = idx.Apply(ctx, Write{Puts: puts(10, 1, 2), TimeTick: 5})
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() { done <- wait.Wait(ctx) }()
	select {
	case err := <-done:
		t.Fatalf("Wait returned before the Index was ready: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	idx.MarkReady(ctx)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Wait did not return after MarkReady")
	}

	intent, err := idx.Decider().Decide(ctx, insertRequest(1, 3))
	require.NoError(t, err)
	assert.Equal(t, int64PKs(1), intent.CompanionDeletePKs(), "ready: only the present key")
	intent.NotAppended()
}

func TestInstallDownloadsMissingTables(t *testing.T) {
	idx := newTestIndex(t)
	idx.insert(t, 10, 1, 2)
	idx.observed.Store(10)
	require.True(t, idx.handover(t))
	first := idx.committer.manifest(testVChannel)
	require.NotEmpty(t, first.SSTs)

	// The next install needs the first tables, which are not on this node.
	require.NoError(t, os.RemoveAll(idx.sstStore.dir))
	idx.sstStore.installedPaths = nil
	idx.insert(t, 20, 3)
	idx.observed.Store(20)
	require.True(t, idx.handover(t))

	assert.EqualValues(t, len(first.SSTs), idx.store.downloads.Load())
	for _, id := range sstIDs(first) {
		assert.FileExists(t, sstPath(idx.sstStore.dir, sst.ID(id)))
	}
	assert.EqualValues(t, 20, idx.LastCommittedTimeTick())
	assert.EqualValues(t, 10, idx.partitionOf(t, 1))
}

func TestInstallIfNewerIgnoresAnOlderVersion(t *testing.T) {
	idx := newTestIndex(t)
	idx.insert(t, 10, 1)
	idx.observed.Store(10)
	require.True(t, idx.handover(t))
	idx.insert(t, 20, 2)
	idx.observed.Store(20)
	require.True(t, idx.handover(t))
	require.EqualValues(t, 2, idx.sstStore.version())
	paths := idx.sstStore.installedPaths
	tables := idx.eng.Stats().CommittedTables

	older := idx.committer.version(testVChannel, 1)
	require.NotNil(t, older)
	require.NoError(t, idx.sstStore.installIfNewer(context.Background(), idx.eng, *older, nil, installGuard{}))
	assert.EqualValues(t, 2, idx.sstStore.version())
	assert.Equal(t, paths, idx.sstStore.installedPaths)
	assert.Equal(t, tables, idx.eng.Stats().CommittedTables)
	assert.EqualValues(t, 20, idx.partitionOf(t, 2))
}
