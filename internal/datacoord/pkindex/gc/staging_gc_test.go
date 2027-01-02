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

package gc

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/datacoord/pkindex/manifest"
	"github.com/milvus-io/milvus/internal/pkindex"
)

type batchTrackingObjectStore struct {
	*manifest.FakeObjectStore
	removeBatchSizes []int
	failFirstRemove  atomic.Bool
}

func (s *batchTrackingObjectStore) MultiRemove(ctx context.Context, keys []string) error {
	s.removeBatchSizes = append(s.removeBatchSizes, len(keys))
	if s.failFirstRemove.CompareAndSwap(true, false) {
		return errors.New("injected s3 multi-remove failure")
	}
	return s.FakeObjectStore.MultiRemove(ctx, keys)
}

func newStagingTestEnv(t *testing.T, deps StagingDeps) (*env, *batchTrackingObjectStore) {
	t.Helper()
	cfg := testConfig
	cfg.DropTolerance = dropTolerance
	cfg.MissingTolerance = missingTolerance
	e := &env{now: time.Unix(1_000_000, 0)}
	e.pointers = manifest.NewFakeMetaStore()
	baseStore := manifest.NewFakeObjectStore()
	baseStore.Now = func() time.Time { return e.now }
	trackingStore := &batchTrackingObjectStore{FakeObjectStore: baseStore}
	e.store = baseStore
	e.mgr = manifest.New(e.pointers, trackingStore, testRoot)
	g, err := New(e.pointers, trackingStore, testRoot, cfg, reclaimer{e}, nil,
		func(collectionID int64) bool { return e.paused != nil && e.paused(collectionID) })
	require.NoError(t, err)
	g.now = func() time.Time { return e.now }
	g.EnableStagingGC(deps)
	e.gc = g
	return e, trackingStore
}

func TestRunStagingGC(t *testing.T) {
	ctx := context.Background()

	t.Run("deletes expired dead job staging files independently of IndexDeps", func(t *testing.T) {
		aliveJobs := map[int64]bool{101: true, 102: false}
		e, _ := newStagingTestEnv(t, StagingDeps{
			JobAlive: func(_ context.Context, jobID int64) (bool, error) {
				return aliveJobs[jobID], nil
			},
		})
		// Deliberately leave IndexDeps nil to verify staging GC runs independently.
		require.Nil(t, e.gc.indexDeps)

		aliveSST := pkindex.SSTKey(pkindex.StagingSSTBasePath(testRoot, 10, 101, testVChannel, pkindex.StagingModeBackfill), 1)
		deadSST := pkindex.SSTKey(pkindex.StagingSSTBasePath(testRoot, 10, 102, testVChannel, pkindex.StagingModeDedup), 2)
		deadDrop := pkindex.StagingRowIDDropKey(testRoot, 10, 102, 555, 1)
		liveIndexSST := pkindex.SSTKey(pkindex.SSTBasePath(testRoot, 10, 99, testVChannel), 7)

		for _, k := range []string{aliveSST, deadSST, deadDrop, liveIndexSST} {
			require.NoError(t, e.store.Write(ctx, k, []byte("x")))
		}

		// At exact MissingTolerance boundary, nothing is deleted yet.
		e.now = e.now.Add(missingTolerance)
		require.NoError(t, e.gc.RunOnce(ctx))
		assert.True(t, e.has(aliveSST))
		assert.True(t, e.has(deadSST))
		assert.True(t, e.has(deadDrop))
		assert.True(t, e.has(liveIndexSST))

		// Past MissingTolerance: dead job objects deleted, alive job & live index objects preserved.
		e.now = e.now.Add(time.Second)
		require.NoError(t, e.gc.RunOnce(ctx))
		assert.True(t, e.has(aliveSST), "alive job staging object must be kept")
		assert.False(t, e.has(deadSST), "expired dead job SST must be removed")
		assert.False(t, e.has(deadDrop), "expired dead job rowid_drop must be removed")
		assert.True(t, e.has(liveIndexSST), "live pk_index object must never be touched by staging GC")
	})

	t.Run("uses newest object mtime per job for MissingTolerance", func(t *testing.T) {
		e, _ := newStagingTestEnv(t, StagingDeps{
			JobAlive: func(context.Context, int64) (bool, error) { return false, nil },
		})

		oldKey := pkindex.SSTKey(pkindex.StagingSSTBasePath(testRoot, 10, 201, testVChannel, pkindex.StagingModeBackfill), 1)
		require.NoError(t, e.store.Write(ctx, oldKey, []byte("old")))

		e.now = e.now.Add(missingTolerance)
		newKey := pkindex.SSTKey(pkindex.StagingSSTBasePath(testRoot, 10, 201, testVChannel, pkindex.StagingModeBackfill), 2)
		require.NoError(t, e.store.Write(ctx, newKey, []byte("new")))

		// oldKey is older than MissingTolerance, but newKey is only 10m old -> keep whole job.
		e.now = e.now.Add(10 * time.Minute)
		require.NoError(t, e.gc.RunOnce(ctx))
		assert.True(t, e.has(oldKey))
		assert.True(t, e.has(newKey))

		// Once newest object also exceeds MissingTolerance, both are removed.
		e.now = e.now.Add(missingTolerance)
		require.NoError(t, e.gc.RunOnce(ctx))
		assert.False(t, e.has(oldKey))
		assert.False(t, e.has(newKey))
	})

	t.Run("JobAlive error fails closed without blocking other dead jobs", func(t *testing.T) {
		e, _ := newStagingTestEnv(t, StagingDeps{
			JobAlive: func(_ context.Context, jobID int64) (bool, error) {
				if jobID == 301 {
					return false, errors.New("etcd unavailable")
				}
				return false, nil
			},
		})

		errJobKey := pkindex.SSTKey(pkindex.StagingSSTBasePath(testRoot, 10, 301, testVChannel, pkindex.StagingModeBackfill), 1)
		okJobKey := pkindex.SSTKey(pkindex.StagingSSTBasePath(testRoot, 10, 302, testVChannel, pkindex.StagingModeBackfill), 2)
		require.NoError(t, e.store.Write(ctx, errJobKey, []byte("x")))
		require.NoError(t, e.store.Write(ctx, okJobKey, []byte("x")))

		e.now = e.now.Add(missingTolerance + time.Second)
		require.NoError(t, e.gc.RunOnce(ctx))
		assert.True(t, e.has(errJobKey), "JobAlive error must fail closed")
		assert.False(t, e.has(okJobKey), "independent dead job must still be reclaimed")
	})

	t.Run("nil JobAlive fails closed", func(t *testing.T) {
		e, _ := newStagingTestEnv(t, StagingDeps{JobAlive: nil})
		key := pkindex.SSTKey(pkindex.StagingSSTBasePath(testRoot, 10, 303, testVChannel, pkindex.StagingModeBackfill), 1)
		require.NoError(t, e.store.Write(ctx, key, []byte("x")))

		e.now = e.now.Add(missingTolerance + time.Hour)
		require.NoError(t, e.gc.RunOnce(ctx))
		assert.True(t, e.has(key))
	})

	t.Run("skips paused collection and rechecks pause and JobAlive immediately before MultiRemove", func(t *testing.T) {
		t.Run("paused from start", func(t *testing.T) {
			e, _ := newStagingTestEnv(t, StagingDeps{
				JobAlive:         func(context.Context, int64) (bool, error) { return false, nil },
				CollectionPaused: func(collID int64) bool { return collID == 10 },
			})
			key := pkindex.SSTKey(pkindex.StagingSSTBasePath(testRoot, 10, 401, testVChannel, pkindex.StagingModeBackfill), 1)
			require.NoError(t, e.store.Write(ctx, key, []byte("x")))

			e.now = e.now.Add(missingTolerance + time.Hour)
			require.NoError(t, e.gc.RunOnce(ctx))
			assert.True(t, e.has(key))
		})

		t.Run("pause arrives mid-round before MultiRemove", func(t *testing.T) {
			var pauseCalls int
			e, store := newStagingTestEnv(t, StagingDeps{
				JobAlive: func(context.Context, int64) (bool, error) { return false, nil },
				CollectionPaused: func(int64) bool {
					pauseCalls++
					return pauseCalls > 1
				},
			})
			key := pkindex.SSTKey(pkindex.StagingSSTBasePath(testRoot, 10, 402, testVChannel, pkindex.StagingModeBackfill), 1)
			require.NoError(t, e.store.Write(ctx, key, []byte("x")))

			e.now = e.now.Add(missingTolerance + time.Hour)
			require.NoError(t, e.gc.RunOnce(ctx))
			assert.True(t, e.has(key))
			assert.Empty(t, store.removeBatchSizes)
		})

		t.Run("JobAlive recheck turns alive or errors before MultiRemove", func(t *testing.T) {
			var calls int
			e, store := newStagingTestEnv(t, StagingDeps{
				JobAlive: func(_ context.Context, jobID int64) (bool, error) {
					calls++
					if jobID == 403 {
						return calls == 2, nil // alive on recheck
					}
					if calls == 4 {
						return false, errors.New("recheck failed")
					}
					return false, nil
				},
			})
			k1 := pkindex.SSTKey(pkindex.StagingSSTBasePath(testRoot, 10, 403, testVChannel, pkindex.StagingModeBackfill), 1)
			k2 := pkindex.SSTKey(pkindex.StagingSSTBasePath(testRoot, 10, 404, testVChannel, pkindex.StagingModeBackfill), 2)
			require.NoError(t, e.store.Write(ctx, k1, []byte("x")))
			require.NoError(t, e.store.Write(ctx, k2, []byte("x")))

			e.now = e.now.Add(missingTolerance + time.Hour)
			require.NoError(t, e.gc.RunOnce(ctx))
			assert.True(t, e.has(k1))
			assert.True(t, e.has(k2))
			assert.Empty(t, store.removeBatchSizes)
		})
	})

	t.Run("skips malformed paths under _staging", func(t *testing.T) {
		e, _ := newStagingTestEnv(t, StagingDeps{
			JobAlive: func(context.Context, int64) (bool, error) { return false, nil },
		})
		malformed := []string{
			pkindex.StagingRootDir(testRoot) + "/bad/100/v0/backfill/1.sst",
			pkindex.StagingRootDir(testRoot) + "/10/bad/v0/backfill/1.sst",
			pkindex.StagingRootDir(testRoot) + "/orphan.tmp",
		}
		validKey := pkindex.SSTKey(pkindex.StagingSSTBasePath(testRoot, 10, 501, testVChannel, pkindex.StagingModeBackfill), 1)
		for _, k := range append(malformed, validKey) {
			require.NoError(t, e.store.Write(ctx, k, []byte("x")))
		}

		e.now = e.now.Add(missingTolerance + time.Hour)
		require.NoError(t, e.gc.RunOnce(ctx))
		for _, k := range malformed {
			assert.True(t, e.has(k), "malformed key must not be deleted: %s", k)
		}
		assert.False(t, e.has(validKey))
	})

	t.Run("batches MultiRemove over stagingRemoveBatchSize and continues past batch failure", func(t *testing.T) {
		e, store := newStagingTestEnv(t, StagingDeps{
			JobAlive: func(context.Context, int64) (bool, error) { return false, nil },
		})
		base1 := pkindex.StagingSSTBasePath(testRoot, 10, 601, testVChannel, pkindex.StagingModeBackfill)
		for i := int64(1); i <= 1005; i++ {
			require.NoError(t, e.store.Write(ctx, pkindex.SSTKey(base1, i), []byte("x")))
		}
		job2Key := pkindex.SSTKey(pkindex.StagingSSTBasePath(testRoot, 10, 602, testVChannel, pkindex.StagingModeDedup), 1)
		require.NoError(t, e.store.Write(ctx, job2Key, []byte("x")))

		e.now = e.now.Add(missingTolerance + time.Hour)

		// First round: fail first batch of job 601; job 602 must still be deleted.
		store.failFirstRemove.Store(true)
		require.NoError(t, e.gc.RunOnce(ctx))
		assert.False(t, e.has(job2Key), "second job should be reclaimed despite first job batch failure")
		assert.True(t, e.has(pkindex.SSTKey(base1, 1)), "first job remains for next round")

		// Second round: all 1005 objects of job 601 deleted in 2 batches (1000 + 5).
		store.removeBatchSizes = nil
		require.NoError(t, e.gc.RunOnce(ctx))
		assert.Equal(t, []int{1000, 5}, store.removeBatchSizes)
		assert.False(t, e.has(pkindex.SSTKey(base1, 1)))
		assert.False(t, e.has(pkindex.SSTKey(base1, 1005)))
	})

	t.Run("runIndexes ignores _staging objects even when IndexMissing", func(t *testing.T) {
		e := newIndexEnv(t)
		stagingKey := pkindex.SSTKey(pkindex.StagingSSTBasePath(testRoot, 1, 701, testVChannel, pkindex.StagingModeBackfill), 1)
		require.NoError(t, e.store.Write(ctx, stagingKey, []byte("x")))

		e.presence = IndexMissing
		e.now = e.now.Add(100 * time.Hour)
		require.NoError(t, e.gc.RunOnce(ctx))

		e.requireRemoved(t)
		assert.True(t, e.has(stagingKey), "whole-index GC must never touch pk_index/_staging/")
	})
}
