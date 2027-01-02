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

package unique

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/codec"
	"github.com/milvus-io/milvus/internal/pkindex/objstore"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestExecutorScratchIsolationAndImmediateDeleteOnTerminal(t *testing.T) {
	paramtable.Init()
	localBase := t.TempDir()
	compactionRoot := filepath.Join(localBase, "pk_index", "_compaction")
	uniqueRoot := filepath.Join(localBase, "pk_index", "_unique")
	compactionSentinel := filepath.Join(compactionRoot, "keep-me")
	staleUniqueFile := filepath.Join(uniqueRoot, "stale-old-run", "tmp.sst")

	require.NoError(t, os.MkdirAll(compactionRoot, 0o755))
	require.NoError(t, os.WriteFile(compactionSentinel, []byte("compaction"), 0o600))
	require.NoError(t, os.MkdirAll(filepath.Dir(staleUniqueFile), 0o755))
	require.NoError(t, os.WriteFile(staleUniqueFile, []byte("stale"), 0o600))

	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	store := objstore.New(cm)
	schema := makeInt64TestSchema(false)
	segManifest := writeV3Segment(t, root, cfg, schema, 10, 1, 100,
		[]testRow{{rowID: 1, ts: 100, pkInt: 42}}, nil, nil)

	exec, err := New(context.Background(), Config{
		LocalRoot:           uniqueRoot,
		ScanSortParallelism: 2,
		TerminalTaskTTL:     time.Hour,
	}, func(context.Context, *indexpb.StorageConfig) (Store, storage.ChunkManager, error) {
		return store, cm, nil
	})
	require.NoError(t, err)
	defer exec.Close()

	req := &pkindexpb.PKScanSortRequest{
		TaskId: 5, RunId: 3, JobId: 1, Mode: pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
		CollectionId: 10, Vchannel: "v0", Schema: schema, CutTimestamp: 500,
		StagingSstBasePath: filepath.Join(root, "staging"), OutputSstId: 500, StorageConfig: cfg,
		Segments: []*pkindexpb.SegmentScanInput{{SegmentId: 100, PartitionId: 1, ManifestPath: segManifest}},
	}
	require.NoError(t, exec.CreateScanSort(context.Background(), "cluster/a", req, 8, taskcommon.Resource{CPU: 2, Memory: 64 << 20}))

	// prepareRoot must have cleared stale files under _unique, while NEVER touching _compaction!
	require.FileExists(t, compactionSentinel)
	require.NoFileExists(t, staleUniqueFile)

	state, reason, res := waitScanSortTerminal(t, exec, "cluster/a", 5)
	require.Equal(t, taskcommon.Finished, state, "reason=%s", reason)
	require.NotNil(t, res.GetCoarseSst())

	// Hummer Contract #5: local scratch directory MUST be deleted immediately on
	// terminal state WITHOUT waiting for DropTask, while result stays queryable.
	require.NoDirExists(t, exec.taskDir("cluster/a", 5, 3))
	dirs, err := os.ReadDir(uniqueRoot)
	require.NoError(t, err)
	require.Empty(t, dirs, "_unique root must have no leftover scratch directories after terminal state")
	require.Zero(t, exec.DiskReserved())
	require.Zero(t, exec.Slots())
	require.True(t, exec.Resource().IsZero())

	// Result remains queryable until Drop or TerminalTaskTTL.
	state2, _, res2, ok := exec.QueryScanSort("cluster/a", 5)
	require.True(t, ok)
	require.Equal(t, taskcommon.Finished, state2)
	require.EqualValues(t, 500, res2.GetCoarseSst().GetId())
}

func TestExecutorTerminalTaskTTLEvictionWithoutDropTask(t *testing.T) {
	paramtable.Init()
	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	store := objstore.New(cm)

	var (
		clockMu sync.Mutex
		now     = time.Unix(1_700_000_000, 0)
	)
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	exec, err := New(context.Background(), Config{
		LocalRoot:            filepath.Join(t.TempDir(), "pk_index", "_unique"),
		PlanSplitParallelism: 2,
		TerminalTaskTTL:      80 * time.Millisecond,
	}, func(context.Context, *indexpb.StorageConfig) (Store, storage.ChunkManager, error) {
		return store, cm, nil
	})
	require.NoError(t, err)
	exec.now = func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	exec.Start()
	defer exec.Close()

	// Create 2 tasks: task 1 will be left unqueried; task 2 will be refreshed by Query.
	for _, id := range []int64{1, 2} {
		require.NoError(t, exec.CreatePlanSplit(context.Background(), "c1", &pkindexpb.PKPlanSplitRequest{
			TaskId: id, JobId: 1, Mode: pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
			CollectionId: 1, Vchannel: "v0", StagingSstBasePath: filepath.Join(root, "staging"),
			TargetReducers: 4, StorageConfig: cfg,
		}, 1, 1, taskcommon.Resource{}))
		state, _, _ := waitPlanSplitTerminal(t, exec, "c1", id)
		require.Equal(t, taskcommon.Finished, state)
	}

	// Advance 50ms (< 80ms TTL), refresh only task 2.
	advance(50 * time.Millisecond)
	_, _, _, ok := exec.QueryPlanSplit("c1", 2)
	require.True(t, ok)

	// Advance another 50ms (task 1 is 100ms idle > 80ms TTL; task 2 is 50ms idle < 80ms TTL).
	advance(50 * time.Millisecond)
	require.Eventually(t, func() bool {
		exec.mu.Lock()
		_, has1 := exec.tasks[taskKey{clusterID: "c1", taskID: 1, taskType: taskcommon.PKPlanSplit}]
		exec.mu.Unlock()
		return !has1
	}, 2*time.Second, 10*time.Millisecond, "unqueried terminal task must be evicted after TerminalTaskTTL")

	// Task 2 must still be present.
	state2, _, _, ok2 := exec.QueryPlanSplit("c1", 2)
	require.True(t, ok2)
	require.Equal(t, taskcommon.Finished, state2)

	// Advance past TTL without querying task 2 -> task 2 evicted too.
	advance(100 * time.Millisecond)
	require.Eventually(t, func() bool {
		exec.mu.Lock()
		_, has2 := exec.tasks[taskKey{clusterID: "c1", taskID: 2, taskType: taskcommon.PKPlanSplit}]
		exec.mu.Unlock()
		return !has2
	}, 2*time.Second, 10*time.Millisecond)
}

func TestExecutorIdempotencyReplaceRunIDAndIsolatedPools(t *testing.T) {
	paramtable.Init()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}

	gate := make(chan struct{})
	entered := make(chan struct{}, 2)
	var gateClosed sync.Once
	closeGate := func() { gateClosed.Do(func() { close(gate) }) }
	defer closeGate()

	exec, err := New(context.Background(), Config{
		LocalRoot:             filepath.Join(t.TempDir(), "pk_index", "_unique"),
		ScanSortParallelism:   1,
		PlanSplitParallelism:  1,
		RangeMergeParallelism: 1,
		TerminalTaskTTL:       time.Hour,
	}, func(ctx context.Context, _ *indexpb.StorageConfig) (Store, storage.ChunkManager, error) {
		select {
		case entered <- struct{}{}:
		default:
		}
		select {
		case <-gate:
			return objstore.New(storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))), nil, nil
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		}
	})
	require.NoError(t, err)
	defer exec.Close()

	// Fill the ScanSort pool (Parallelism=1) with a blocked RangeMerge? Actually block ScanSort!
	schema := makeInt64TestSchema(false)
	scanReq := &pkindexpb.PKScanSortRequest{
		TaskId: 1, RunId: 1, JobId: 1, Mode: pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
		CollectionId: 1, Vchannel: "v0", Schema: schema, StagingSstBasePath: "base", OutputSstId: 1,
		StorageConfig: cfg,
		Segments:      []*pkindexpb.SegmentScanInput{{SegmentId: 1, PartitionId: 1, ManifestPath: "m"}},
	}
	require.NoError(t, exec.CreateScanSort(context.Background(), "c1", scanReq, 8, taskcommon.Resource{CPU: 2, Memory: 128 << 20}))
	<-entered

	// Idempotent CreateScanSort with identical runID=1 leaves existing attempt untouched and does not double-book slots.
	require.NoError(t, exec.CreateScanSort(context.Background(), "c1", scanReq, 8, taskcommon.Resource{CPU: 2, Memory: 128 << 20}))
	require.EqualValues(t, 8, exec.Slots())
	require.Equal(t, taskcommon.Resource{CPU: 2, Memory: 128 << 20}, exec.Resource())

	// Separate pool check: PKPlanSplit runs on splitSem and finishes immediately
	// once unblocked? Actually our factory blocks on gate; test pool independence
	// with a separate executor where scan is blocked and split completes immediately.
	// First verify replacing with runID=2 cancels runID=1 cleanly.
	scanReq2 := &pkindexpb.PKScanSortRequest{
		TaskId: 1, RunId: 2, JobId: 1, Mode: pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
		CollectionId: 1, Vchannel: "v0", Schema: schema, StagingSstBasePath: "base", OutputSstId: 2,
		StorageConfig: cfg,
		Segments:      []*pkindexpb.SegmentScanInput{{SegmentId: 1, PartitionId: 1, ManifestPath: "m"}},
	}
	require.NoError(t, exec.CreateScanSort(context.Background(), "c1", scanReq2, 8, taskcommon.Resource{CPU: 2, Memory: 128 << 20}))
	exec.mu.Lock()
	cur := exec.tasks[taskKey{clusterID: "c1", taskID: 1, taskType: taskcommon.PKScanSort}]
	exec.mu.Unlock()
	require.EqualValues(t, 2, cur.runID)

	exec.Drop("c1", 1, taskcommon.PKScanSort)
	require.Zero(t, exec.Slots())
	require.True(t, exec.Resource().IsZero())
	require.Zero(t, exec.DiskReserved())
}

func TestExecutorSeparatePoolsDoNotHeadOfLineBlock(t *testing.T) {
	paramtable.Init()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
	scanGate := make(chan struct{})
	scanEntered := make(chan struct{}, 1)
	defer close(scanGate)

	var calls int
	var mu sync.Mutex
	exec, err := New(context.Background(), Config{
		LocalRoot:             filepath.Join(t.TempDir(), "pk_index", "_unique"),
		ScanSortParallelism:   1,
		PlanSplitParallelism:  1,
		RangeMergeParallelism: 1,
		TerminalTaskTTL:       time.Hour,
	}, func(ctx context.Context, _ *indexpb.StorageConfig) (Store, storage.ChunkManager, error) {
		mu.Lock()
		calls++
		callNum := calls
		mu.Unlock()
		if callNum == 1 {
			// First call is the PKScanSort task filling scanSem (cap 1).
			scanEntered <- struct{}{}
			select {
			case <-scanGate:
				return nil, nil, errors.New("unblocked")
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			}
		}
		// Second call is PKPlanSplit running concurrently on splitSem.
		return objstore.New(storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))), nil, nil
	})
	require.NoError(t, err)
	defer exec.Close()

	schema := makeInt64TestSchema(false)
	require.NoError(t, exec.CreateScanSort(context.Background(), "c1", &pkindexpb.PKScanSortRequest{
		TaskId: 1, RunId: 1, JobId: 1, Mode: pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
		CollectionId: 1, Vchannel: "v0", Schema: schema, StagingSstBasePath: "base", OutputSstId: 1,
		StorageConfig: cfg,
		Segments:      []*pkindexpb.SegmentScanInput{{SegmentId: 1, PartitionId: 1, ManifestPath: "m"}},
	}, 8, taskcommon.Resource{}))
	<-scanEntered

	// Even with scanSem 100% saturated, PKPlanSplit must finish immediately on splitSem.
	require.NoError(t, exec.CreatePlanSplit(context.Background(), "c1", &pkindexpb.PKPlanSplitRequest{
		TaskId: 2, JobId: 1, Mode: pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
		CollectionId: 1, Vchannel: "v0", StagingSstBasePath: "base", TargetReducers: 4,
		StorageConfig: cfg,
	}, 1, 1, taskcommon.Resource{}))
	state, reason, res := waitPlanSplitTerminal(t, exec, "c1", 2)
	require.Equal(t, taskcommon.Finished, state, "reason=%s", reason)
	require.EqualValues(t, 1, res.GetEffectiveReducers())
}

func TestExecutorDiskBudgetAdmission(t *testing.T) {
	paramtable.Init()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
	gate := make(chan struct{})
	defer close(gate)

	exec, err := New(context.Background(), Config{
		LocalRoot:             filepath.Join(t.TempDir(), "pk_index", "_unique"),
		RangeMergeParallelism: 2,
		DiskMargin:            100,
		TerminalTaskTTL:       time.Hour,
	}, func(ctx context.Context, _ *indexpb.StorageConfig) (Store, storage.ChunkManager, error) {
		select {
		case <-gate:
			return nil, nil, errors.New("done")
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		}
	})
	require.NoError(t, err)
	defer exec.Close()
	exec.freeDisk = func(string) (uint64, error) { return 1100, nil }

	mkMerge := func(id int64, target int64) *pkindexpb.PKRangeMergeRequest {
		return &pkindexpb.PKRangeMergeRequest{
			TaskId: id, RunId: 1, JobId: 1, Mode: pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
			CollectionId: 1, IndexId: 1, Vchannel: "v0", StagingSstBasePath: "base",
			CoarseSsts:  []*pkindexpb.SSTRef{{Id: 1, Size: 10, NumEntries: 1, MinKey: codec.EncodeInt64PK(1), MaxKey: codec.EncodeInt64PK(2)}},
			SstBasePath: "sst", SortedRunId: 1, OutputIdBegin: 10, OutputIdEnd: 20, TargetFileSize: target,
			StorageConfig: cfg,
		}
	}

	// Each merge reserves 2 * TargetFileSize = 600 bytes. First fits (budget=1000).
	require.NoError(t, exec.CreateRangeMerge(context.Background(), "c1", mkMerge(1, 300), 8, taskcommon.Resource{}))
	// Second needs 600 bytes > 400 remaining -> rejected with ErrUnavailable.
	err = exec.CreateRangeMerge(context.Background(), "c1", mkMerge(2, 300), 8, taskcommon.Resource{})
	require.True(t, errors.Is(err, pkindex.ErrUnavailable), "got %v", err)

	// PlanSplit reserves 0 local disk -> admitted even when disk budget is tight!
	require.NoError(t, exec.CreatePlanSplit(context.Background(), "c1", &pkindexpb.PKPlanSplitRequest{
		TaskId: 3, JobId: 1, Mode: pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
		CollectionId: 1, Vchannel: "v0", StagingSstBasePath: "base", TargetReducers: 4, StorageConfig: cfg,
	}, 1, 1, taskcommon.Resource{}))

	exec.Drop("c1", 1, taskcommon.PKRangeMerge)
	require.Zero(t, exec.DiskReserved())
	require.NoError(t, exec.CreateRangeMerge(context.Background(), "c1", mkMerge(2, 300), 8, taskcommon.Resource{}))
}
