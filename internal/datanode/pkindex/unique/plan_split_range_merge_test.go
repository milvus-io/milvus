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
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/objstorage"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/codec"
	"github.com/milvus-io/milvus/internal/pkindex/objstore"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func waitPlanSplitTerminal(t *testing.T, exec *Executor, clusterID string, taskID int64) (taskcommon.State, string, *pkindexpb.PKPlanSplitResult) {
	t.Helper()
	var (
		state  taskcommon.State
		reason string
		res    *pkindexpb.PKPlanSplitResult
	)
	require.Eventually(t, func() bool {
		var ok bool
		state, reason, res, ok = exec.QueryPlanSplit(clusterID, taskID)
		return ok && state != taskcommon.InProgress
	}, 15*time.Second, 10*time.Millisecond)
	return state, reason, res
}

func waitRangeMergeTerminal(t *testing.T, exec *Executor, clusterID string, taskID int64) (taskcommon.State, string, *pkindexpb.PKRangeMergeResult) {
	t.Helper()
	var (
		state  taskcommon.State
		reason string
		res    *pkindexpb.PKRangeMergeResult
	)
	require.Eventually(t, func() bool {
		var ok bool
		state, reason, res, ok = exec.QueryRangeMerge(clusterID, taskID)
		return ok && state != taskcommon.InProgress
	}, 15*time.Second, 10*time.Millisecond)
	return state, reason, res
}

func writeCoarseSST(t *testing.T, store pkindex.Store, basePath string, id int64, entries [][2][]byte, sampleBytes int64) *pkindexpb.SSTRef {
	t.Helper()
	dir := t.TempDir()
	slices.SortFunc(entries, func(a, b [2][]byte) int {
		return sst.Comparer.Compare(a[0], b[0])
	})
	w, err := sst.NewWriter(dir, sst.ID(id), sst.WithAnchorCollector(sst.AnchorConfig{
		Enabled:     true,
		Truncator:   sst.DefaultBackfillTruncator,
		SampleBytes: sampleBytes,
		MaxBytes:    64 << 10,
	}))
	require.NoError(t, err)
	for _, kv := range entries {
		require.NoError(t, w.Add(kv[0], kv[1]))
	}
	info, err := w.Close()
	require.NoError(t, err)
	require.NoError(t, store.UploadFile(context.Background(), pkindex.SSTKey(basePath, id), filepath.Join(dir, sst.FileName(sst.ID(id)))))
	return sstInfoToRef(info, 0)
}

type noDownloadStore struct {
	Store
	downloads *atomic.Int64
	opens     *atomic.Int64
}

func (s *noDownloadStore) DownloadFile(ctx context.Context, key, p string) error {
	s.downloads.Add(1)
	return s.Store.DownloadFile(ctx, key, p)
}

func (s *noDownloadStore) OpenReadable(ctx context.Context, key string, expectedPlainSize int64) (objstorage.Readable, error) {
	s.opens.Add(1)
	return s.Store.OpenReadable(ctx, key, expectedPlainSize)
}

func (s *noDownloadStore) ForScope(scope pkindex.CipherScope) pkindex.Store {
	scoped := pkindex.ScopeStore(s.Store, scope)
	if st, ok := scoped.(Store); ok {
		return &noDownloadStore{Store: st, downloads: s.downloads, opens: s.opens}
	}
	return scoped
}

func TestPlanSplitAndRangeMergePipelinePlaintextAndCMEK(t *testing.T) {
	paramtable.Init()
	for _, encrypted := range []bool{false, true} {
		t.Run(fmt.Sprintf("cmek_%t", encrypted), func(t *testing.T) {
			const (
				collID int64 = 700
				ezID   int64 = 42
			)
			var cipherCtx *pkindexpb.CipherContext
			var scope pkindex.CipherScope
			if encrypted {
				rawKey := base64.StdEncoding.EncodeToString([]byte("pipeline-cmek-key-32-bytes-00000"))
				cipher := newTestUniqueHookCipher()
				require.NoError(t, cipher.Init(map[string]string{
					hookutil.CipherConfigCreateEZ:  strconv.FormatInt(ezID, 10),
					hookutil.CipherConfigUnsafeEZK: rawKey,
				}))
				restore := hookutil.SetTestCipher(cipher)
				defer restore()
				cipherCtx = &pkindexpb.CipherContext{
					EzId: ezID,
					PluginContext: []*commonpb.KeyValuePair{{
						Key:   hookutil.CipherConfigUnsafeEZK,
						Value: fmt.Sprintf("%d:%s", ezID, rawKey),
					}},
				}
				scope = pkindex.CipherScope{EzID: ezID, CollectionID: collID}
			}

			root := t.TempDir()
			cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
			cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
			baseStore := objstore.New(cm, objstore.WithCipherProvider(func() pkindex.Cipher {
				return pkindex.AdaptHookCipher(hookutil.GetCipher())
			}))
			tracked := &noDownloadStore{Store: baseStore, downloads: &atomic.Int64{}, opens: &atomic.Int64{}}
			scopedUpload := pkindex.ScopeStore(baseStore, scope)

			stagingBase := filepath.Join(root, "pk_index", "_staging", "700", "1", "v0", "backfill")
			sstBase := filepath.Join(root, "pk_index", "700", "1", "v0", "sst")

			// Create 3 overlapping Coarse-SSTs with 300 distinct Int64 PKs spread across 3 batches.
			wantEntries := make(map[int64]int64, 300)
			var coarseRefs []*pkindexpb.SSTRef
			for b := int64(0); b < 3; b++ {
				var kvs [][2][]byte
				for i := int64(0); i < 100; i++ {
					pk := i*3 + b - 150 // includes negative and positive Int64 PKs
					partID := 10 + b
					wantEntries[pk] = partID
					kvs = append(kvs, [2][]byte{
						codec.EncodeInt64PK(pk),
						codec.EncodePKEntry(codec.PKEntry{PartitionID: partID}),
					})
				}
				coarseRefs = append(coarseRefs, writeCoarseSST(t, scopedUpload, stagingBase, 100+b, kvs, 256))
			}

			exec, err := New(context.Background(), Config{
				LocalRoot:             filepath.Join(t.TempDir(), "pk_index", "_unique"),
				PlanSplitParallelism:  4,
				RangeMergeParallelism: 4,
				TerminalTaskTTL:       time.Minute,
			}, func(context.Context, *indexpb.StorageConfig) (Store, storage.ChunkManager, error) {
				return tracked, cm, nil
			})
			require.NoError(t, err)
			defer exec.Close()

			// Stage 2: PKPlanSplit
			splitReq := &pkindexpb.PKPlanSplitRequest{
				TaskId:             10,
				JobId:              1,
				Mode:               pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
				CollectionId:       collID,
				Vchannel:           "v0",
				StagingSstBasePath: stagingBase,
				CoarseSsts:         coarseRefs,
				TargetReducers:     4,
				StorageConfig:      cfg,
				CipherContext:      cipherCtx,
			}
			require.NoError(t, exec.CreatePlanSplit(context.Background(), "c1", splitReq, 1, 1, taskcommon.Resource{CPU: 1, Memory: 64 << 20}))
			state, reason, splitRes := waitPlanSplitTerminal(t, exec, "c1", 10)
			require.Equal(t, taskcommon.Finished, state, "reason=%s", reason)
			require.True(t, merr.Ok(splitRes.GetStatus()))
			rEff := int(splitRes.GetEffectiveReducers())
			require.GreaterOrEqual(t, rEff, 2)
			require.LessOrEqual(t, rEff, 4)
			require.Len(t, splitRes.GetSplitKeys(), rEff-1)
			for i := 1; i < len(splitRes.GetSplitKeys()); i++ {
				require.Negative(t, sst.Comparer.Compare(splitRes.GetSplitKeys()[i-1], splitRes.GetSplitKeys()[i]))
			}
			require.Zero(t, tracked.downloads.Load(), "PKPlanSplit must use OpenReadable, never DownloadFile")
			require.EqualValues(t, 3, tracked.opens.Load())

			// Stage 3: PKRangeMerge across all R_eff ranges
			var allRBase []*pkindexpb.SSTRef
			var totalProcessed int64
			for r := 0; r < rEff; r++ {
				var startKey, endKey []byte
				if r > 0 {
					startKey = splitRes.GetSplitKeys()[r-1]
				}
				if r < rEff-1 {
					endKey = splitRes.GetSplitKeys()[r]
				}
				mergeReq := &pkindexpb.PKRangeMergeRequest{
					TaskId:             int64(20 + r),
					RunId:              1,
					JobId:              1,
					Mode:               pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
					CollectionId:       collID,
					IndexId:            1,
					Vchannel:           "v0",
					StagingSstBasePath: stagingBase,
					CoarseSsts:         coarseRefs,
					RangeStart:         startKey,
					RangeEnd:           endKey,
					SstBasePath:        sstBase,
					SortedRunId:        1,
					OutputIdBegin:      int64(500 + r*20),
					OutputIdEnd:        int64(500 + (r+1)*20),
					TargetFileSize:     2048, // small target to verify multi-file SplitOutput per reducer
					StorageConfig:      cfg,
					CipherContext:      cipherCtx,
				}
				require.NoError(t, exec.CreateRangeMerge(context.Background(), "c1", mergeReq, 8, taskcommon.Resource{CPU: 1, Memory: 128 << 20}))
				mState, mReason, mRes := waitRangeMergeTerminal(t, exec, "c1", int64(20+r))
				require.Equal(t, taskcommon.Finished, mState, "reducer %d failed: %s", r, mReason)
				require.True(t, merr.Ok(mRes.GetStatus()))
				totalProcessed += mRes.GetEntriesProcessed()
				allRBase = append(allRBase, mRes.GetRBaseOutputs()...)
			}
			require.Zero(t, tracked.downloads.Load(), "PKRangeMerge must use OpenReadable, never DownloadFile")
			require.EqualValues(t, 300, totalProcessed)
			require.NotEmpty(t, allRBase)

			// Verify all R_base outputs are globally strictly ascending, non-overlapping,
			// have SortedRunId == 1, NO anchor UserProperties, and contain exact 300 entries.
			gotEntries := make(map[int64]int64, 300)
			scopedReadable := pkindex.ScopeStore(baseStore, scope).(pkindex.ReadableStore)
			for i, ref := range allRBase {
				require.EqualValues(t, 1, ref.GetSortedRunId())
				if i > 0 {
					require.Negative(t, sst.Comparer.Compare(allRBase[i-1].GetMaxKey(), ref.GetMinKey()), "R_base outputs must not overlap")
				}
				key := pkindex.SSTKey(sstBase, ref.GetId())
				if encrypted {
					raw, err := cm.Read(context.Background(), key)
					require.NoError(t, err)
					require.True(t, bytes.HasPrefix(raw, []byte(pkindex.SSTEnvelopeMagic)))
				}
				entries, props := readAllSSTEntries(t, scopedReadable, key, ref.GetSize())
				_, hasAnchors := props[sst.AnchorPropertyKey]
				require.False(t, hasAnchors, "R_base SSTs must NOT carry anchor collector UserProperties")
				for k, v := range entries {
					pk, err := codec.DecodeInt64PK([]byte(k))
					require.NoError(t, err)
					gotEntries[pk] = v.PartitionID
				}
			}
			require.Equal(t, wantEntries, gotEntries)
		})
	}
}

func TestPlanSplitEmptyAndLongPrefixRefinement(t *testing.T) {
	paramtable.Init()
	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	store := objstore.New(cm)
	stagingBase := filepath.Join(root, "staging")

	exec, err := New(context.Background(), Config{
		LocalRoot:            filepath.Join(t.TempDir(), "pk_index", "_unique"),
		PlanSplitParallelism: 2,
		TerminalTaskTTL:      time.Minute,
	}, func(context.Context, *indexpb.StorageConfig) (Store, storage.ChunkManager, error) {
		return store, cm, nil
	})
	require.NoError(t, err)
	defer exec.Close()

	// Empty coarse_ssts -> R_eff == 1, SplitKeys == nil.
	require.NoError(t, exec.CreatePlanSplit(context.Background(), "c1", &pkindexpb.PKPlanSplitRequest{
		TaskId: 1, JobId: 1, Mode: pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
		CollectionId: 1, Vchannel: "v0", StagingSstBasePath: stagingBase,
		TargetReducers: 8, StorageConfig: cfg,
	}, 1, 1, taskcommon.Resource{}))
	state, _, res := waitPlanSplitTerminal(t, exec, "c1", 1)
	require.Equal(t, taskcommon.Finished, state)
	require.EqualValues(t, 1, res.GetEffectiveReducers())
	require.Empty(t, res.GetSplitKeys())

	// Extreme shared >128B prefix skew: build a Coarse-SST with >128B identical prefix
	// across many data blocks so IndexSeparatorKeys refinement splits into multiple reducers.
	sharedPrefix := strings.Repeat("p", 160)
	var kvs [][2][]byte
	val := codec.EncodePKEntry(codec.PKEntry{PartitionID: 1})
	for i := 0; i < 400; i++ {
		k := []byte(fmt.Sprintf("%s-%06d", sharedPrefix, i))
		kvs = append(kvs, [2][]byte{k, val})
	}
	// Use small SampleBytes so anchors see the heavy truncated 128B prefix.
	ref := writeCoarseSST(t, store, stagingBase, 50, kvs, 128)
	require.NoError(t, exec.CreatePlanSplit(context.Background(), "c1", &pkindexpb.PKPlanSplitRequest{
		TaskId: 2, JobId: 1, Mode: pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
		CollectionId: 1, Vchannel: "v0", StagingSstBasePath: stagingBase,
		CoarseSsts: []*pkindexpb.SSTRef{ref}, TargetReducers: 4, StorageConfig: cfg,
	}, 1, 1, taskcommon.Resource{}))
	state, reason, res := waitPlanSplitTerminal(t, exec, "c1", 2)
	require.Equal(t, taskcommon.Finished, state, "reason=%s", reason)
	require.GreaterOrEqual(t, res.GetEffectiveReducers(), int32(2), "long-prefix refinement should split skewed keys")
}

func TestRangeMergeCrossBatchDuplicatePKFailFast(t *testing.T) {
	paramtable.Init()
	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	store := objstore.New(cm)
	stagingBase := filepath.Join(root, "staging")
	sstBase := filepath.Join(root, "sst")
	val := codec.EncodePKEntry(codec.PKEntry{PartitionID: 10})

	// Two Coarse-SSTs sharing duplicate PK=50 inside the merge range.
	ref1 := writeCoarseSST(t, store, stagingBase, 1, [][2][]byte{
		{codec.EncodeInt64PK(10), val},
		{codec.EncodeInt64PK(50), val},
		{codec.EncodeInt64PK(90), val},
	}, 128)
	ref2 := writeCoarseSST(t, store, stagingBase, 2, [][2][]byte{
		{codec.EncodeInt64PK(20), val},
		{codec.EncodeInt64PK(50), val}, // duplicate!
		{codec.EncodeInt64PK(80), val},
	}, 128)

	localRoot := filepath.Join(t.TempDir(), "pk_index", "_unique")
	exec, err := New(context.Background(), Config{
		LocalRoot:             localRoot,
		RangeMergeParallelism: 1,
		TerminalTaskTTL:       time.Minute,
	}, func(context.Context, *indexpb.StorageConfig) (Store, storage.ChunkManager, error) {
		return store, cm, nil
	})
	require.NoError(t, err)
	defer exec.Close()

	require.NoError(t, exec.CreateRangeMerge(context.Background(), "c1", &pkindexpb.PKRangeMergeRequest{
		TaskId: 77, RunId: 2, JobId: 9, Mode: pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
		CollectionId: 1, IndexId: 1, Vchannel: "v0",
		StagingSstBasePath: stagingBase, CoarseSsts: []*pkindexpb.SSTRef{ref1, ref2},
		SstBasePath: sstBase, SortedRunId: 1, OutputIdBegin: 100, OutputIdEnd: 110, TargetFileSize: 1 << 20,
		StorageConfig: cfg,
	}, 8, taskcommon.Resource{CPU: 1, Memory: 64 << 20}))

	state, reason, res := waitRangeMergeTerminal(t, exec, "c1", 77)
	require.Equal(t, taskcommon.Failed, state)
	require.Contains(t, reason, "duplicate primary key")
	require.False(t, res.GetRetriable())
	require.Equal(t, int32(113), res.GetStatus().GetCode())
	require.Equal(t, "true", res.GetStatus().GetExtraInfo()["is_input_error"])
	require.ErrorIs(t, merr.Error(res.GetStatus()), merr.ErrDuplicatePrimaryKey)
	require.Empty(t, res.GetRBaseOutputs())

	// Scratch dir must be deleted immediately on Failed(113) before any DropTask.
	require.NoDirExists(t, exec.taskDir("c1", 77, 2))
	require.Zero(t, exec.DiskReserved())
	require.Zero(t, exec.Slots())
	require.True(t, exec.Resource().IsZero())
}

type faultReadableStore struct {
	Store
	openErr error
	block   chan struct{}
}

func (s *faultReadableStore) OpenReadable(ctx context.Context, key string, expectedPlainSize int64) (objstorage.Readable, error) {
	if s.block != nil {
		select {
		case <-s.block:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if s.openErr != nil {
		return nil, s.openErr
	}
	return s.Store.OpenReadable(ctx, key, expectedPlainSize)
}

func (s *faultReadableStore) ForScope(scope pkindex.CipherScope) pkindex.Store {
	return s
}

func TestPlanSplitAndRangeMergeFaultClassification(t *testing.T) {
	paramtable.Init()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
	dummyRef := &pkindexpb.SSTRef{
		Id: 1, Size: 128, NumEntries: 1,
		MinKey: codec.EncodeInt64PK(1), MaxKey: codec.EncodeInt64PK(10),
	}

	cases := []struct {
		name      string
		openErr   error
		block     bool
		retriable bool
		wantErr   error
	}{
		{
			name:      "S3 503 ErrUnavailable is retriable",
			openErr:   errors.Mark(errors.New("503 slow down"), pkindex.ErrUnavailable),
			retriable: true,
			wantErr:   merr.ErrServiceUnavailable,
		},
		{
			name:      "corrupt SST ErrCorrupted is non-retriable DataIntegrity",
			openErr:   errors.Mark(errors.New("bad crc"), pkindex.ErrCorrupted),
			retriable: false,
			wantErr:   merr.ErrDataIntegrity,
		},
		{
			name:      "stalled OpenReadable hits readTimeout and is retriable",
			block:     true,
			retriable: true,
			wantErr:   merr.ErrServiceUnavailable,
		},
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var blockCh chan struct{}
			if tc.block {
				blockCh = make(chan struct{})
				defer close(blockCh)
			}
			exec, err := New(context.Background(), Config{
				LocalRoot:             filepath.Join(t.TempDir(), "pk_index", "_unique"),
				PlanSplitParallelism:  2,
				RangeMergeParallelism: 2,
				TerminalTaskTTL:       time.Minute,
			}, func(context.Context, *indexpb.StorageConfig) (Store, storage.ChunkManager, error) {
				return &faultReadableStore{openErr: tc.openErr, block: blockCh}, nil, nil
			})
			require.NoError(t, err)
			exec.readTimeout = 80 * time.Millisecond
			defer exec.Close()

			// Test PlanSplit
			require.NoError(t, exec.CreatePlanSplit(context.Background(), "c1", &pkindexpb.PKPlanSplitRequest{
				TaskId: int64(100 + i), JobId: 1, Mode: pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
				CollectionId: 1, Vchannel: "v0", StagingSstBasePath: "base",
				CoarseSsts: []*pkindexpb.SSTRef{dummyRef}, TargetReducers: 4, StorageConfig: cfg,
			}, 1, 1, taskcommon.Resource{}))
			state, _, psRes := waitPlanSplitTerminal(t, exec, "c1", int64(100+i))
			require.Equal(t, taskcommon.Failed, state)
			require.Equal(t, tc.retriable, psRes.GetRetriable())
			require.ErrorIs(t, merr.Error(psRes.GetStatus()), tc.wantErr)

			// Test RangeMerge
			require.NoError(t, exec.CreateRangeMerge(context.Background(), "c1", &pkindexpb.PKRangeMergeRequest{
				TaskId: int64(200 + i), RunId: 1, JobId: 1, Mode: pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
				CollectionId: 1, IndexId: 1, Vchannel: "v0", StagingSstBasePath: "base",
				CoarseSsts: []*pkindexpb.SSTRef{dummyRef}, SstBasePath: "sst", SortedRunId: 1,
				OutputIdBegin: 10, OutputIdEnd: 20, TargetFileSize: 1024, StorageConfig: cfg,
			}, 8, taskcommon.Resource{}))
			state, _, rmRes := waitRangeMergeTerminal(t, exec, "c1", int64(200+i))
			require.Equal(t, taskcommon.Failed, state)
			require.Equal(t, tc.retriable, rmRes.GetRetriable())
			require.ErrorIs(t, merr.Error(rmRes.GetStatus()), tc.wantErr)
		})
	}
}

func TestRangeMergeNonOverlappingAndValidation(t *testing.T) {
	paramtable.Init()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
	exec, err := New(context.Background(), Config{
		LocalRoot:       filepath.Join(t.TempDir(), "pk_index", "_unique"),
		TerminalTaskTTL: time.Minute,
	}, func(context.Context, *indexpb.StorageConfig) (Store, storage.ChunkManager, error) {
		return &faultReadableStore{openErr: errors.New("must not open non-overlapping sst")}, nil, nil
	})
	require.NoError(t, err)
	defer exec.Close()

	// Non-overlapping Coarse-SST -> returns empty outputs without calling OpenReadable.
	nonOverlapRef := &pkindexpb.SSTRef{
		Id: 1, Size: 100, NumEntries: 5,
		MinKey: codec.EncodeInt64PK(1), MaxKey: codec.EncodeInt64PK(10),
	}
	require.NoError(t, exec.CreateRangeMerge(context.Background(), "c1", &pkindexpb.PKRangeMergeRequest{
		TaskId: 1, RunId: 1, JobId: 1, Mode: pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
		CollectionId: 1, IndexId: 1, Vchannel: "v0", StagingSstBasePath: "base",
		CoarseSsts: []*pkindexpb.SSTRef{nonOverlapRef},
		RangeStart: codec.EncodeInt64PK(100), RangeEnd: codec.EncodeInt64PK(200),
		SstBasePath: "sst", SortedRunId: 1, OutputIdBegin: 10, OutputIdEnd: 20, TargetFileSize: 1024,
		StorageConfig: cfg,
	}, 8, taskcommon.Resource{}))
	state, reason, res := waitRangeMergeTerminal(t, exec, "c1", 1)
	require.Equal(t, taskcommon.Finished, state, "reason=%s", reason)
	require.Empty(t, res.GetRBaseOutputs())
	require.Zero(t, res.GetEntriesProcessed())

	// Validation errors:
	// 1. Dedup mode -> ErrServiceUnimplemented
	err = exec.CreateRangeMerge(context.Background(), "c1", &pkindexpb.PKRangeMergeRequest{
		TaskId: 2, RunId: 1, JobId: 1, Mode: pkindexpb.PKJobMode_PK_JOB_MODE_DEDUP,
		CollectionId: 1, Vchannel: "v0", StagingSstBasePath: "base", StorageConfig: cfg,
	}, 8, taskcommon.Resource{})
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)

	// 2. Inverted range -> ErrServiceInternal
	err = exec.CreateRangeMerge(context.Background(), "c1", &pkindexpb.PKRangeMergeRequest{
		TaskId: 3, RunId: 1, JobId: 1, Mode: pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
		CollectionId: 1, Vchannel: "v0", StagingSstBasePath: "base",
		RangeStart: codec.EncodeInt64PK(200), RangeEnd: codec.EncodeInt64PK(100),
		SstBasePath: "sst", SortedRunId: 1, OutputIdBegin: 10, OutputIdEnd: 20, TargetFileSize: 1024,
		StorageConfig: cfg,
	}, 8, taskcommon.Resource{})
	require.ErrorIs(t, err, merr.ErrServiceInternal)

	// 3. SortedRunId != 1 -> ErrServiceInternal
	err = exec.CreateRangeMerge(context.Background(), "c1", &pkindexpb.PKRangeMergeRequest{
		TaskId: 4, RunId: 1, JobId: 1, Mode: pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
		CollectionId: 1, Vchannel: "v0", StagingSstBasePath: "base",
		SstBasePath: "sst", SortedRunId: 2, OutputIdBegin: 10, OutputIdEnd: 20, TargetFileSize: 1024,
		StorageConfig: cfg,
	}, 8, taskcommon.Resource{})
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}
