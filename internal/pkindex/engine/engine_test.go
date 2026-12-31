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

package engine

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/codec"
)

// A retirement interrupted after its rename must not bring the generation
// back: a frozen generation is read before the committed set, so a stale one
// would hide newer committed data. Open deletes it, even half removed, and
// the staging it leaves behind.
func TestOpenDeletesInterruptedRetirement(t *testing.T) {
	shared := NewSharedResources(SharedConfig{CacheBytes: 32 << 20})
	t.Cleanup(shared.Release)
	dir := t.TempDir()
	var nextID atomic.Int64
	nextID.Store(1000)
	cfg := Config{
		Dir: dir, VChannel: "vc", Shared: shared,
		AllocID: func(context.Context) (int64, error) { return nextID.Add(1), nil },
	}
	ctx := context.Background()

	e, err := Open(ctx, cfg)
	require.NoError(t, err)
	require.NoError(t, e.Write(ctx, []Mutation{{Key: pk(1), Value: entry(1)}}))
	gen, err := e.RotateGeneration(ctx)
	require.NoError(t, err)
	staged, err := e.StageFrozen(ctx, gen)
	require.NoError(t, err)
	require.NotEmpty(t, staged)
	require.NoError(t, e.Close())

	// the rename happened, then the deletion stopped partway
	genDir := filepath.Join(dir, fmt.Sprintf("%s%d", generationDirPrefix, gen))
	retired := filepath.Join(dir, fmt.Sprintf("%s%d", retiredDirPrefix, gen))
	require.NoError(t, os.Rename(genDir, retired))
	ssts, err := filepath.Glob(filepath.Join(retired, "*.sst"))
	require.NoError(t, err)
	require.NotEmpty(t, ssts)
	require.NoError(t, os.Remove(ssts[0]))

	e2, err := Open(ctx, cfg)
	require.NoError(t, err, "a half-removed retired generation must not stop Open")
	defer e2.Close()
	assert.Empty(t, e2.FrozenGenerations())
	assert.Nil(t, getOne(t, e2, pk(1)), "a retired generation must not serve reads again")
	for _, gone := range []string{retired, filepath.Join(dir, fmt.Sprintf("%s%d", stagedDirPrefix, gen))} {
		_, err := os.Stat(gone)
		assert.True(t, os.IsNotExist(err), "%s must be removed", gone)
	}
}

// A completed retirement leaves neither the generation nor its retired name.
func TestRetireLeavesNothingBehind(t *testing.T) {
	e := newTestEngine(t)
	ctx := context.Background()
	require.NoError(t, e.Write(ctx, []Mutation{{Key: pk(1), Value: entry(1)}}))
	gen, err := e.RotateGeneration(ctx)
	require.NoError(t, err)
	_, err = e.StageFrozen(ctx, gen)
	require.NoError(t, err)
	require.NoError(t, e.DropFrozen(ctx, gen))

	for _, prefix := range []string{generationDirPrefix, retiredDirPrefix, stagedDirPrefix} {
		_, err := os.Stat(filepath.Join(e.cfg.Dir, fmt.Sprintf("%s%d", prefix, gen)))
		assert.True(t, os.IsNotExist(err), "%s%d must be removed", prefix, gen)
	}
}

func TestWarmRestartRestoresGenerations(t *testing.T) {
	shared := NewSharedResources(SharedConfig{CacheBytes: 32 << 20})
	t.Cleanup(shared.Release)
	dir := t.TempDir()
	var nextID atomic.Int64
	nextID.Store(1000)
	cfg := Config{
		Dir: dir, VChannel: "vc", Shared: shared,
		AllocID: func(context.Context) (int64, error) { return nextID.Add(1), nil },
	}
	ctx := context.Background()

	e, err := Open(ctx, cfg)
	require.NoError(t, err)
	require.NoError(t, e.Write(ctx, []Mutation{{Key: pk(1), Value: entry(1)}}))

	// leave a cycle half-finished: frozen, flushed, but never dropped
	gen, err := e.RotateGeneration(ctx)
	require.NoError(t, err)
	_, err = e.StageFrozen(ctx, gen)
	require.NoError(t, err)
	require.NoError(t, e.Write(ctx, []Mutation{{Key: pk(2), Value: entry(2)}}))
	_, err = e.StageFrozen(ctx, gen) // flushing twice is harmless on a frozen DB
	require.NoError(t, err)
	require.NoError(t, e.Close())

	// reopening restores both DBs, so the interrupted cycle can be resumed
	// instead of leaking a directory
	e2, err := Open(ctx, cfg)
	require.NoError(t, err)
	defer e2.Close()
	assert.Equal(t, []Generation{gen}, e2.FrozenGenerations())
	requireSegment(t, e2, pk(1), 1)

	infos, err := e2.StageFrozen(ctx, gen)
	require.NoError(t, err)
	var total int64
	for _, info := range infos {
		total += info.Info.NumEntries
	}
	assert.Equal(t, int64(1), total)
}

func TestUnflushedWritesDoNotSurviveRestart(t *testing.T) {
	// the engine's own WAL is disabled on purpose: unflushed state is expected
	// to be lost and rebuilt by WAL replay, so the recovery layer must never
	// assume otherwise
	shared := NewSharedResources(SharedConfig{CacheBytes: 32 << 20})
	t.Cleanup(shared.Release)
	dir := t.TempDir()
	var nextID atomic.Int64
	nextID.Store(1000)
	cfg := Config{
		Dir: dir, VChannel: "vc", Shared: shared,
		AllocID: func(context.Context) (int64, error) { return nextID.Add(1), nil },
	}
	ctx := context.Background()

	e, err := Open(ctx, cfg)
	require.NoError(t, err)
	require.NoError(t, e.Write(ctx, []Mutation{{Key: pk(1), Value: entry(1)}}))
	require.NoError(t, e.Close())

	e2, err := Open(ctx, cfg)
	require.NoError(t, err)
	defer e2.Close()
	assert.Nil(t, getOne(t, e2, pk(1)))
}

func TestSharedConfigTableCacheSize(t *testing.T) {
	files, shards := SharedConfig{}.tableCacheSize()
	assert.Equal(t, DefaultMaxOpenFiles, files)
	assert.Equal(t, runtime.GOMAXPROCS(0), shards)

	files, shards = SharedConfig{MaxOpenFiles: 100, TableCacheShards: 4}.tableCacheSize()
	assert.Equal(t, 100, files)
	assert.Equal(t, 4, shards)

	// a shard never gets a zero quota
	files, shards = SharedConfig{MaxOpenFiles: 2, TableCacheShards: 16}.tableCacheSize()
	assert.Equal(t, 2, files)
	assert.Equal(t, 2, shards)

	// explicit sizes build a usable cache pair
	shared := NewSharedResources(SharedConfig{CacheBytes: 1 << 20, MaxOpenFiles: 64, TableCacheShards: 2})
	shared.Release()
}

// A zero SharedConfig must still give a block cache that keeps what Preload
// put in it. A zero-byte pebble cache retains nothing, and every lookup would
// then fault the index and the filter in under the engine's locks.
func TestSharedConfigDefaultCacheBytes(t *testing.T) {
	assert.Equal(t, int64(DefaultCacheBytes), SharedConfig{}.cacheBytes())
	assert.Equal(t, int64(DefaultCacheBytes), SharedConfig{CacheBytes: -1}.cacheBytes())
	assert.Equal(t, int64(1<<20), SharedConfig{CacheBytes: 1 << 20}.cacheBytes())

	shared := NewSharedResources(SharedConfig{})
	t.Cleanup(shared.Release)
	e := newTestEngine(t, func(c *Config) { c.Shared = shared })
	ctx := context.Background()
	table := buildCommitted(t, t.TempDir(), 1, map[int64][]byte{1: entry(10), 100: entry(20)})
	require.NoError(t, e.InstallCommitted(ctx, []CommittedTable{table}))

	before := shared.blockCache.Metrics().Misses
	assert.Nil(t, getOne(t, e, pk(50)), "in range, but no table holds it")
	assert.Equal(t, before, shared.blockCache.Metrics().Misses,
		"the default cache must hold the index and the filter that Preload read")
}

func TestStats(t *testing.T) {
	e := newTestEngine(t)
	ctx := context.Background()

	require.NoError(t, e.Write(ctx, []Mutation{{Key: pk(1), Value: entry(1)}}))
	assert.Zero(t, e.Stats().FrozenGenerations)

	gen, err := e.RotateGeneration(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, e.Stats().FrozenGenerations)

	infos, err := e.StageFrozen(ctx, gen)
	require.NoError(t, err)
	assert.Positive(t, e.Stats().StagedBytes)
	tables := commitTables(t, e, t.TempDir(), infos, nil, gen)
	s := e.Stats()
	assert.Zero(t, s.FrozenGenerations)
	assert.Zero(t, s.StagedBytes)
	assert.Equal(t, len(tables), s.CommittedTables)
	assert.Equal(t, 1, s.CommittedRuns)
	var wantCommittedBytes uint64
	for _, tbl := range tables {
		wantCommittedBytes += uint64(tbl.Info.Size)
	}
	assert.Equal(t, wantCommittedBytes, s.CommittedBytes)
	assert.Positive(t, s.CommittedBytes)

	// SharedResources.CacheStats reflects block cache activity on lookups.
	csBefore := e.cfg.Shared.CacheStats()
	requireSegment(t, e, pk(1), 1)
	requireSegment(t, e, pk(1), 1)
	csAfter := e.cfg.Shared.CacheStats()
	assert.Greater(t, csAfter.Hits, csBefore.Hits)
	assert.Positive(t, csAfter.Bytes)
	assert.Zero(t, (*SharedResources)(nil).CacheStats())
}

func TestStatsActiveL0Files(t *testing.T) {
	shared := NewSharedResources(SharedConfig{CacheBytes: 32 << 20})
	t.Cleanup(shared.Release)
	dir := t.TempDir()
	var nextID atomic.Int64
	cfg := Config{
		Dir:          dir,
		VChannel:     "vc",
		Shared:       shared,
		AllocID:      func(context.Context) (int64, error) { return nextID.Add(1), nil },
		MemTableSize: 4 << 10, // tiny memtable so Pebble auto-flushes L0 SSTs
	}
	ctx := context.Background()

	e, err := Open(ctx, cfg)
	require.NoError(t, err)
	assert.Zero(t, e.Stats().ActiveL0Files)
	assert.Zero(t, e.Stats().ActiveL0Bytes)

	// Explicit flushes increment ActiveL0Files and ActiveL0Bytes.
	for i := 1; i <= 3; i++ {
		require.NoError(t, e.Write(ctx, []Mutation{{Key: pk(int64(i)), Value: entry(int64(i))}}))
		require.NoError(t, e.active.db.Flush())
		assert.Equal(t, i, e.Stats().ActiveL0Files)
		assert.Positive(t, e.Stats().ActiveL0Bytes)
	}
	l0BytesBeforeClose := e.Stats().ActiveL0Bytes

	// Reopening restores the pre-existing L0 file count and byte size on the active generation.
	require.NoError(t, e.Close())
	e2, err := Open(ctx, cfg)
	require.NoError(t, err)
	defer e2.Close()
	assert.Equal(t, 3, e2.Stats().ActiveL0Files)
	assert.Equal(t, l0BytesBeforeClose, e2.Stats().ActiveL0Bytes)

	// Automatic memtable flushes under sustained writes also advance ActiveL0Files.
	batch := make([]Mutation, 500)
	for round := 0; round < 4; round++ {
		for i := range batch {
			k := int64(1000 + round*len(batch) + i)
			batch[i] = Mutation{Key: pk(k), Value: entry(k)}
		}
		require.NoError(t, e2.Write(ctx, batch))
	}
	require.NoError(t, e2.active.db.Flush())
	assert.Greater(t, e2.Stats().ActiveL0Files, 3)
	assert.Greater(t, e2.Stats().ActiveL0Bytes, l0BytesBeforeClose)

	// RotateGeneration moves L0 bytes into FrozenL0Bytes and starts a fresh active generation.
	activeBytesBeforeRotate := e2.Stats().ActiveL0Bytes
	_, err = e2.RotateGeneration(ctx)
	require.NoError(t, err)
	assert.Zero(t, e2.Stats().ActiveL0Files)
	assert.Zero(t, e2.Stats().ActiveL0Bytes)
	assert.Equal(t, activeBytesBeforeRotate, e2.Stats().FrozenL0Bytes)

	// Reset clears active, frozen, and committed stats.
	require.NoError(t, e2.Write(ctx, []Mutation{{Key: pk(9999), Value: entry(1)}}))
	require.NoError(t, e2.active.db.Flush())
	require.Equal(t, 1, e2.Stats().ActiveL0Files)
	require.NoError(t, e2.Reset(ctx))
	assert.Zero(t, e2.Stats().ActiveL0Files)
	assert.Zero(t, e2.Stats().ActiveL0Bytes)
	assert.Zero(t, e2.Stats().FrozenL0Bytes)
	assert.Zero(t, e2.Stats().CommittedRuns)
	assert.Zero(t, e2.Stats().CommittedBytes)
}

// TestFullMemTableFlushesAsSingleL0File verifies that raising MemTableSize to
// 32 MiB flushes a full memtable into a single unsplit L0 SST rather than
// shattering it at Pebble's default 2 MiB TargetFileSize / 4 MiB FlushSplitBytes.
func TestFullMemTableFlushesAsSingleL0File(t *testing.T) {
	shared := NewSharedResources(SharedConfig{CacheBytes: 32 << 20})
	t.Cleanup(shared.Release)
	var nextID atomic.Int64
	e, err := Open(context.Background(), Config{
		Dir:          t.TempDir(),
		VChannel:     "vc",
		Shared:       shared,
		AllocID:      func(context.Context) (int64, error) { return nextID.Add(1), nil },
		MemTableSize: 32 << 20,
	})
	require.NoError(t, err)
	defer e.Close()

	// Fill two 32 MiB memtables with 400k hashed keys each (~18 MiB in-memory,
	// well under 32 MiB so no async background flush races our explicit Flush,
	// yet > 5 MiB compressed SST, well above Pebble's old 2 MiB TargetFileSize
	// and 4 MiB FlushSplitBytes). Both flushes must produce exactly 1 unsplit
	// L0 SST (no TargetFileSize split and no FlushSplitBytes split on round 2).
	const (
		batchSize       = 4000
		batchesPerRound = 100
	)
	batch := make([]Mutation, batchSize)
	var seq uint64
	mixKey := func(x uint64) int64 {
		x ^= x >> 30
		x *= 0xbf58476d1ce4e5b9
		x ^= x >> 27
		x *= 0x94d049bb133111eb
		x ^= x >> 31
		return int64(x)
	}
	for round := 1; round <= 2; round++ {
		for b := 0; b < batchesPerRound; b++ {
			for i := range batch {
				seq++
				k := mixKey(seq)
				batch[i] = Mutation{Key: pk(k), Value: entry(k)}
			}
			require.NoError(t, e.Write(context.Background(), batch))
		}
		require.NoError(t, e.active.db.Flush())
		m := e.active.db.Metrics()
		s := e.Stats()
		assert.Equal(t, int(m.Levels[0].NumFiles), s.ActiveL0Files)
		assert.Equal(t, round, s.ActiveL0Files, "each 32 MiB memtable must flush as 1 unsplit L0 SST")
		assert.Greater(t, s.ActiveL0Bytes, uint64(round)*(4<<20), "flushed L0 SSTs must exceed old 4 MiB FlushSplitBytes")
	}
}

// ActiveBytes counts len(key)+len(value) per applied mutation and len(key)
// for a delete.
func TestActiveBytesCountsAppliedMutations(t *testing.T) {
	e := newTestEngine(t)
	ctx := context.Background()
	assert.Zero(t, e.Stats().ActiveBytes)

	require.NoError(t, e.Write(ctx, []Mutation{
		{Key: pk(1), Value: entry(1)},
		{Key: pk(2), Value: entry(2)},
	}))
	want := uint64(2 * (len(pk(1)) + len(entry(1))))
	assert.Equal(t, want, e.Stats().ActiveBytes)

	require.NoError(t, e.Write(ctx, []Mutation{{Key: pk(1), Delete: true}}))
	want += uint64(len(pk(1)))
	assert.Equal(t, want, e.Stats().ActiveBytes)
}

// A batch that Write rejects is not applied, so it adds nothing, not even for
// the mutations before the one that was rejected.
func TestActiveBytesIgnoresRejectedBatch(t *testing.T) {
	e := newTestEngine(t)
	ctx := context.Background()
	require.NoError(t, e.Write(ctx, []Mutation{{Key: pk(1), Value: entry(1)}}))
	before := e.Stats().ActiveBytes

	err := e.Write(ctx, []Mutation{
		{Key: pk(2), Value: entry(2)},
		{Key: pk(3), Value: codec.EncodeTombstone()},
	})
	require.Error(t, err)
	assert.Equal(t, before, e.Stats().ActiveBytes)
}

// The generation that RotateGeneration starts begins at 0; the frozen one keeps
// what it was written.
func TestActiveBytesRestartsAfterRotate(t *testing.T) {
	e := newTestEngine(t)
	ctx := context.Background()
	require.NoError(t, e.Write(ctx, []Mutation{{Key: pk(1), Value: entry(1)}}))
	written := e.Stats().ActiveBytes
	require.Positive(t, written)

	_, err := e.RotateGeneration(ctx)
	require.NoError(t, err)
	assert.Zero(t, e.Stats().ActiveBytes)
	assert.Equal(t, written, e.frozen[0].written())
}

// Writes racing with rotations are each counted once, on the generation that
// took them, so the counts summed over all generations equal what was written.
// After Open the reopened active generation starts at 0, even though it still
// holds what was written before the restart. This is a documented limit.
func TestActiveBytesStartsAtZeroAfterOpen(t *testing.T) {
	shared := NewSharedResources(SharedConfig{CacheBytes: 32 << 20})
	t.Cleanup(shared.Release)
	cfg := Config{
		Dir: t.TempDir(), VChannel: "vc", Shared: shared,
		AllocID: func(context.Context) (int64, error) { return 1, nil },
	}
	ctx := context.Background()

	e, err := Open(ctx, cfg)
	require.NoError(t, err)
	require.NoError(t, e.Write(ctx, []Mutation{{Key: pk(1), Value: entry(1)}}))
	// flush so the data survives the restart; the active DB keeps no WAL
	require.NoError(t, e.active.db.Flush())
	require.Positive(t, e.Stats().ActiveBytes)
	require.NoError(t, e.Close())

	e2, err := Open(ctx, cfg)
	require.NoError(t, err)
	defer e2.Close()
	requireSegment(t, e2, pk(1), 1)
	assert.Zero(t, e2.Stats().ActiveBytes)
}

func TestActiveBytesUnderConcurrentRotate(t *testing.T) {
	e := newTestEngine(t)
	ctx := context.Background()
	const writers, perWriter, rotations = 4, 200, 10
	perMutation := uint64(len(pk(0)) + len(entry(0)))

	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				k := int64(w*perWriter + i)
				assert.NoError(t, e.Write(ctx, []Mutation{{Key: pk(k), Value: entry(k)}}))
			}
		}(w)
	}
	for r := 0; r < rotations; r++ {
		_, err := e.RotateGeneration(ctx)
		require.NoError(t, err)
	}
	wg.Wait()

	e.mu.RLock()
	sum := e.active.written()
	for _, g := range e.frozen {
		sum += g.written()
	}
	e.mu.RUnlock()
	assert.Equal(t, uint64(writers*perWriter)*perMutation, sum)
}

func TestDestroy(t *testing.T) {
	shared := NewSharedResources(SharedConfig{CacheBytes: 32 << 20})
	t.Cleanup(shared.Release)
	dir := t.TempDir()
	ctx := context.Background()
	e, err := Open(ctx, Config{
		Dir: dir, VChannel: "vc", Shared: shared,
		AllocID: func(context.Context) (int64, error) { return 1, nil },
	})
	require.NoError(t, err)
	require.NoError(t, e.Write(ctx, []Mutation{{Key: pk(1), Value: entry(1)}}))
	_, err = e.RotateGeneration(ctx)
	require.NoError(t, err)

	require.NoError(t, e.Destroy())
	_, err = os.Stat(dir)
	assert.True(t, os.IsNotExist(err), "destroy must drop every generation")
}

// Every method rejecting work after Close must carry both the sentinel a
// caller branches on and the category the boundary translates.
func TestClosedEngineRejects(t *testing.T) {
	e := newTestEngine(t)
	ctx := context.Background()
	gen, err := e.RotateGeneration(ctx)
	require.NoError(t, err)
	require.NoError(t, e.Close())

	requireClosed := func(t *testing.T, err error) {
		t.Helper()
		require.Error(t, err)
		assert.True(t, errors.Is(err, ErrClosed), "want ErrClosed, got %v", err)
		assert.True(t, errors.Is(err, pkindex.ErrUnavailable), "want the unavailable category, got %v", err)
	}
	requireClosed(t, e.Write(ctx, []Mutation{{Key: pk(1), Value: entry(1)}}))
	_, err = e.MultiGet(ctx, [][]byte{pk(1)})
	requireClosed(t, err)
	_, err = e.RotateGeneration(ctx)
	requireClosed(t, err)
	_, err = e.StageFrozen(ctx, gen)
	requireClosed(t, err)
	requireClosed(t, e.DropFrozen(ctx, gen))
	requireClosed(t, e.InstallCommitted(ctx, nil))
	assert.NoError(t, e.Close(), "closing twice is a no-op")
}

// A missing SharedResources is a wiring bug in Milvus, so it carries no
// category: nothing downstream should retry it or treat it as bad data.
func TestOpenWithoutSharedResourcesIsCallerBug(t *testing.T) {
	_, err := Open(context.Background(), Config{Dir: t.TempDir(), VChannel: "test-vchannel-v0"})
	require.Error(t, err)
	assert.True(t, errors.Is(err, errNoSharedResources), "got %v", err)
	assert.False(t, errors.Is(err, pkindex.ErrUnavailable))
	assert.False(t, errors.Is(err, pkindex.ErrIO))
	assert.False(t, errors.Is(err, pkindex.ErrCorrupted))
}

// An ID allocator is not optional: without one a flush could not name its
// output, and that is a wiring bug rather than a condition to act on.
func TestOpenWithoutAllocIDIsCallerBug(t *testing.T) {
	shared := NewSharedResources(SharedConfig{CacheBytes: 1 << 20})
	t.Cleanup(shared.Release)
	_, err := Open(context.Background(), Config{Dir: t.TempDir(), VChannel: "vc", Shared: shared})
	require.Error(t, err)
	assert.True(t, errors.Is(err, errNoAllocID), "got %v", err)
	assert.False(t, errors.Is(err, pkindex.ErrUnavailable))
	assert.False(t, errors.Is(err, pkindex.ErrIO))
}

// TestOpenRemovesOrphanStaged1WhenNoGenerationsExist checks that a leftover
// staged-1 directory on an otherwise empty engine directory is removed during
// Open rather than being attached to the freshly created gen-1.
func TestOpenRemovesOrphanStaged1WhenNoGenerationsExist(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	orphanDir := filepath.Join(dir, "staged-1")
	require.NoError(t, os.MkdirAll(orphanDir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(orphanDir, "999.sst"), []byte("stale"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(orphanDir, stagedListName), []byte("999\n"), 0o600))

	e := newTestEngine(t, func(c *Config) { c.Dir = dir })
	assert.NoDirExists(t, orphanDir, "orphan staged-1 must be removed when gen-1 did not exist on disk")

	require.NoError(t, e.Write(ctx, []Mutation{put(pk(1), 100)}))
	gen, err := e.RotateGeneration(ctx)
	require.NoError(t, err)
	require.Equal(t, Generation(1), gen)
	staged, err := e.StageFrozen(ctx, gen)
	require.NoError(t, err)
	require.Len(t, staged, 1)
	assert.NotEqualValues(t, 999, staged[0].Info.ID)
	assert.Equal(t, int64(1), staged[0].Info.NumEntries)
}

func TestSharedBlockCacheIsolatedFromGenerationMemtableReservations(t *testing.T) {
	ctx := context.Background()
	// Use a small committed block cache (8 MiB) while opening multiple sibling
	// engines with 4 MiB memtables that grow and reserve more than 8 MiB total
	// from generation.cache. Committed SST blocks in blockCache must stay intact.
	shared := NewSharedResources(SharedConfig{CacheBytes: 8 << 20})
	t.Cleanup(shared.Release)

	var nextID atomic.Int64
	alloc := func(context.Context) (int64, error) { return nextID.Add(1), nil }

	committedEng, err := Open(ctx, Config{
		Dir:      t.TempDir(),
		VChannel: "vc-committed",
		Shared:   shared,
		AllocID:  alloc,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = committedEng.Close() })

	// Install a committed SST and warm its blocks into shared.blockCache.
	kvs := make(map[int64][]byte, 2000)
	for i := int64(1); i <= 2000; i++ {
		kvs[i] = entry(i)
	}
	tbl := buildCommitted(t, t.TempDir(), 100, kvs)
	require.NoError(t, committedEng.InstallCommitted(ctx, []CommittedTable{tbl}))
	for i := int64(1); i <= 2000; i += 20 {
		requireSegment(t, committedEng, pk(i), i)
	}
	warmMetrics := shared.blockCache.Metrics()
	require.Positive(t, warmMetrics.Size, "committed SST blocks must be cached in blockCache")

	// Verify generationCacheBytes scales with large blockCache without a 256 MiB cap
	// and keeps at least minGenerationCacheBytes on small nodes.
	assert.Equal(t, minGenerationCacheBytes, (SharedConfig{CacheBytes: 64 << 20}).generationCacheBytes())
	assert.Equal(t, int64(2<<30), (SharedConfig{CacheBytes: 2 << 30}).generationCacheBytes())

	// Open 4 sibling vchannel engines with 4 MiB memtables (16 MiB > 8 MiB blockCache)
	// and write enough data to grow their memtables well past the 8 MiB blockCache size
	// and flush active L0 SSTs into generation.cache.
	const numSiblings = 4
	siblings := make([]*Engine, 0, numSiblings)
	for s := 0; s < numSiblings; s++ {
		eng, oerr := Open(ctx, Config{
			Dir:          t.TempDir(),
			VChannel:     fmt.Sprintf("vc-writer-%d", s),
			Shared:       shared,
			AllocID:      alloc,
			MemTableSize: 4 << 20,
		})
		require.NoError(t, oerr)
		t.Cleanup(func() { _ = eng.Close() })
		siblings = append(siblings, eng)

		// Write > 3 MiB per engine so Pebble doubles memtable past initial 256 KiB up to 4 MiB.
		const batchSize = 2000
		for b := 0; b < 40; b++ {
			muts := make([]Mutation, batchSize)
			base := int64(s*1_000_000 + b*batchSize)
			for i := 0; i < batchSize; i++ {
				muts[i] = put(pk(base+int64(i)), int64(i))
			}
			require.NoError(t, eng.Write(ctx, muts))
		}
	}

	// Probe an active-L0 key on a sibling engine: generation.cache must still have
	// headroom to cache active L0 blocks alongside all sibling memtable reservations.
	requireSegment(t, siblings[0], pk(0), 0)
	assert.Positive(t, shared.generation.cache.Metrics().Size,
		"generation.cache must retain headroom for active L0 blocks alongside memtable reservations")

	// Re-probe the committed SST: blockCache must have retained all blocks with zero new misses.
	beforeReprobe := shared.blockCache.Metrics()
	assert.Equal(t, warmMetrics.Size, beforeReprobe.Size,
		"generation memtable reservations must not evict committed SST blocks from blockCache")
	for i := int64(1); i <= 2000; i += 20 {
		requireSegment(t, committedEng, pk(i), i)
	}
	afterReprobe := shared.blockCache.Metrics()
	assert.Equal(t, beforeReprobe.Misses, afterReprobe.Misses,
		"warm committed SST probes must still hit blockCache without faulting from disk")
	assert.Greater(t, afterReprobe.Hits, beforeReprobe.Hits)
}

func TestStatsStagedBytesLifecycle(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	shared := NewSharedResources(SharedConfig{CacheBytes: 16 << 20})
	t.Cleanup(shared.Release)

	var nextID atomic.Int64
	alloc := func(context.Context) (int64, error) { return nextID.Add(1), nil }
	openEng := func() *Engine {
		e, err := Open(ctx, Config{Dir: dir, VChannel: "vc-staged", Shared: shared, AllocID: alloc})
		require.NoError(t, err)
		return e
	}

	e := openEng()
	require.NoError(t, e.Write(ctx, []Mutation{put(pk(1), 10), put(pk(2), 20)}))
	gen, err := e.RotateGeneration(ctx)
	require.NoError(t, err)
	assert.Zero(t, e.Stats().StagedBytes, "unstaged frozen generation reports 0 staged bytes")

	staged, err := e.StageFrozen(ctx, gen)
	require.NoError(t, err)
	require.Len(t, staged, 1)
	wantStaged := uint64(staged[0].Info.Size)
	require.Positive(t, wantStaged)
	assert.Equal(t, wantStaged, e.Stats().StagedBytes)

	// Reopening before retirement must preserve StagedBytes on warm restart.
	require.NoError(t, e.Close())
	e = openEng()
	defer e.Close()
	assert.Equal(t, wantStaged, e.Stats().StagedBytes)

	// Retiring the frozen generation clears StagedBytes back to 0.
	commitTables(t, e, t.TempDir(), staged, nil, gen)
	assert.Zero(t, e.Stats().StagedBytes)
}
