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

package pkoracle

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func testPKStats(t *testing.T, pks []storage.PrimaryKey) *storage.PkStatistics {
	t.Helper()
	stats, err := storage.NewPrimaryKeyStats(100, int64(pks[0].Type()), int64(len(pks)))
	require.NoError(t, err)
	for _, pk := range pks {
		stats.Update(pk)
	}
	return &storage.PkStatistics{PkFilter: stats.BF, MinPK: stats.MinPk, MaxPK: stats.MaxPk}
}

func TestInt64Pk(t *testing.T) {
	paramtable.Init()
	batchSize := 100
	pks := make([]storage.PrimaryKey, 0)

	for i := 0; i < batchSize; i++ {
		pk := storage.NewInt64PrimaryKey(int64(i))
		pks = append(pks, pk)
	}

	bfs := NewBloomFilterSet(1, 1, commonpb.SegmentState_Sealed)
	bfs.currentStat = testPKStats(t, pks)

	for i := 0; i < batchSize; i++ {
		lc := storage.NewBatchLocationsCache(pks[i : i+1])
		ret := bfs.BatchPkExist(lc)[0]
		assert.True(t, ret)
	}

	assert.Equal(t, int64(1), bfs.ID())
	assert.Equal(t, int64(1), bfs.Partition())
	assert.Equal(t, commonpb.SegmentState_Sealed, bfs.Type())
}

func TestVarCharPk(t *testing.T) {
	paramtable.Init()
	batchSize := 100
	pks := make([]storage.PrimaryKey, 0)

	for i := 0; i < batchSize; i++ {
		pk := storage.NewVarCharPrimaryKey(strconv.FormatInt(int64(i), 10))
		pks = append(pks, pk)
	}

	bfs := NewBloomFilterSet(1, 1, commonpb.SegmentState_Sealed)
	bfs.currentStat = testPKStats(t, pks)

	for i := 0; i < batchSize; i++ {
		lc := storage.NewBatchLocationsCache(pks[i : i+1])
		ret := bfs.BatchPkExist(lc)[0]
		assert.True(t, ret)
	}
}

func TestHistoricalStat(t *testing.T) {
	paramtable.Init()
	batchSize := 100
	pks := make([]storage.PrimaryKey, 0)
	for i := 0; i < batchSize; i++ {
		pk := storage.NewVarCharPrimaryKey(strconv.FormatInt(int64(i), 10))
		pks = append(pks, pk)
	}

	bfs := NewBloomFilterSet(1, 1, commonpb.SegmentState_Sealed)
	bfs.currentStat = testPKStats(t, pks)

	// mock historical bf
	bfs.AddHistoricalStats(bfs.currentStat)
	bfs.AddHistoricalStats(bfs.currentStat)
	bfs.currentStat = nil

	for i := 0; i < batchSize; i++ {
		lc := storage.NewBatchLocationsCache(pks[i : i+1])
		ret := bfs.BatchPkExist(lc)[0]
		assert.True(t, ret)
	}

	lc := storage.NewBatchLocationsCache(pks)
	ret := bfs.BatchPkExist(lc)
	for i := range ret {
		assert.True(t, ret[i])
	}
}

func TestMemSize(t *testing.T) {
	paramtable.Init()

	t.Run("empty bloom filter set", func(t *testing.T) {
		bfs := NewBloomFilterSet(1, 1, commonpb.SegmentState_Sealed)
		size := bfs.MemSize()
		assert.Equal(t, int64(0), size)
	})

	t.Run("with current stat only", func(t *testing.T) {
		batchSize := 100
		pks := make([]storage.PrimaryKey, 0)
		for i := 0; i < batchSize; i++ {
			pk := storage.NewInt64PrimaryKey(int64(i))
			pks = append(pks, pk)
		}

		bfs := NewBloomFilterSet(1, 1, commonpb.SegmentState_Sealed)
		bfs.currentStat = testPKStats(t, pks)

		size := bfs.MemSize()
		assert.Greater(t, size, int64(0))
		// Bloom filter size should be related to the configured BloomFilterSize
		// Cap() returns bits, MemSize() converts to bytes
		expectedSize := int64(bfs.currentStat.PkFilter.Cap() / 8)
		assert.Equal(t, expectedSize, size)
	})

	t.Run("with historical stats", func(t *testing.T) {
		batchSize := 100
		pks := make([]storage.PrimaryKey, 0)
		for i := 0; i < batchSize; i++ {
			pk := storage.NewInt64PrimaryKey(int64(i))
			pks = append(pks, pk)
		}

		bfs := NewBloomFilterSet(1, 1, commonpb.SegmentState_Sealed)
		bfs.currentStat = testPKStats(t, pks)

		currentSize := bfs.MemSize()

		// Add historical stats (simulate compaction history)
		bfs.AddHistoricalStats(bfs.currentStat)
		bfs.AddHistoricalStats(bfs.currentStat)

		totalSize := bfs.MemSize()
		// Should be approximately 3x the single bloom filter size
		// (1 current + 2 historical, all pointing to same underlying filter for this test)
		assert.Equal(t, currentSize*3, totalSize)
	})

	t.Run("with nil current stat and historical stats", func(t *testing.T) {
		batchSize := 100
		pks := make([]storage.PrimaryKey, 0)
		for i := 0; i < batchSize; i++ {
			pk := storage.NewInt64PrimaryKey(int64(i))
			pks = append(pks, pk)
		}

		bfs := NewBloomFilterSet(1, 1, commonpb.SegmentState_Sealed)
		bfs.currentStat = testPKStats(t, pks)

		singleSize := bfs.MemSize()

		// Add historical stats and clear current
		bfs.AddHistoricalStats(bfs.currentStat)
		bfs.currentStat = nil

		historicalSize := bfs.MemSize()
		assert.Equal(t, singleSize, historicalSize)
	})

	t.Run("varchar primary key", func(t *testing.T) {
		batchSize := 100
		pks := make([]storage.PrimaryKey, 0)
		for i := 0; i < batchSize; i++ {
			pk := storage.NewVarCharPrimaryKey(strconv.FormatInt(int64(i), 10))
			pks = append(pks, pk)
		}

		bfs := NewBloomFilterSet(1, 1, commonpb.SegmentState_Sealed)
		bfs.currentStat = testPKStats(t, pks)

		size := bfs.MemSize()
		assert.Greater(t, size, int64(0))
	})
}

func TestLazyBloomFilterSetLoadsOnce(t *testing.T) {
	paramtable.Init()
	require.NoError(t, initcore.InitTieredStorage(paramtable.Get()))
	pk := storage.NewInt64PrimaryKey(42)
	other := storage.NewInt64PrimaryKey(43)
	stats := NewBloomFilterSet(1, 2, commonpb.SegmentState_Sealed)
	stats.currentStat = testPKStats(t, []storage.PrimaryKey{pk})

	prepareCtx, cancelPrep := context.WithCancel(t.Context())
	defer cancelPrep()
	var loads atomic.Int32
	readStarted, readUnblocked := make(chan struct{}, 16), make(chan struct{})
	bfs := NewLazyBloomFilterSet(prepareCtx, 1, 2, func(ctx context.Context, publish func([]*storage.PkStatistics)) error {
		assert.NoError(t, ctx.Err())
		loads.Add(1)
		readStarted <- struct{}{}
		select {
		case <-readUnblocked:
		case <-ctx.Done():
			return ctx.Err()
		}
		publish([]*storage.PkStatistics{stats.Stats()})
		return nil
	})
	defer bfs.Refund()
	cancelPrep()

	bfs.Charge()
	require.False(t, bfs.resourceCharged)
	require.Zero(t, bfs.MemSize())
	require.Zero(t, loads.Load())

	require.False(t, bfs.PkCandidateExist())
	select {
	case <-readStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("Bloom load did not start")
	}
	var readers sync.WaitGroup
	for range 16 {
		readers.Go(func() {
			assert.False(t, bfs.PkCandidateExist())
			assert.True(t, bfs.BatchPkExist(storage.NewBatchLocationsCache([]storage.PrimaryKey{other}))[0])
		})
	}
	readers.Wait()
	pks := []storage.PrimaryKey{pk, other}
	require.Equal(t, []bool{true, true}, bfs.BatchPkExist(storage.NewBatchLocationsCache(pks)))
	require.EqualValues(t, 1, loads.Load())

	close(readUnblocked)
	waitForLazyBloomLoad(t, bfs)
	require.True(t, bfs.PkCandidateExist())
	require.Equal(t, []bool{true, false}, bfs.BatchPkExist(storage.NewBatchLocationsCache(pks)))
	require.Equal(t, stats.MemSize(), bfs.MemSize())
	require.True(t, bfs.resourceCharged)
	require.EqualValues(t, 1, loads.Load())

	bfs.Refund()
	bfs.Charge()
	require.False(t, bfs.resourceCharged)
}

func TestLazyBloomFilterSetRetriesWithoutDroppingPKs(t *testing.T) {
	paramtable.Init()
	require.NoError(t, initcore.InitTieredStorage(paramtable.Get()))
	pk := storage.NewInt64PrimaryKey(42)
	other := storage.NewInt64PrimaryKey(43)
	stats := NewBloomFilterSet(1, 2, commonpb.SegmentState_Sealed)
	stats.currentStat = testPKStats(t, []storage.PrimaryKey{pk})
	var loads atomic.Int32
	bfs := NewLazyBloomFilterSet(t.Context(), 1, 2, func(_ context.Context, publish func([]*storage.PkStatistics)) error {
		if loads.Add(1) <= 2 {
			return merr.WrapErrServiceInternalMsg("injected stats read failure")
		}
		publish([]*storage.PkStatistics{stats.Stats()})
		return nil
	})
	defer bfs.Refund()

	pks := []storage.PrimaryKey{pk, other}
	for i, wantDelay := range []time.Duration{initialBloomFilterRetryDelay, 2 * initialBloomFilterRetryDelay} {
		require.False(t, bfs.PkCandidateExist())
		waitForLazyBloomLoad(t, bfs)

		bfs.lazy.mu.Lock()
		delay := bfs.lazy.retryDelay
		retryAt := bfs.lazy.retryAt
		bfs.lazy.mu.Unlock()
		require.Equal(t, wantDelay, delay)
		require.False(t, retryAt.IsZero())
		require.True(t, bfs.BatchPkExist(storage.NewBatchLocationsCache([]storage.PrimaryKey{other}))[0])
		require.Equal(t, []bool{true, true}, bfs.BatchPkExist(storage.NewBatchLocationsCache(pks)))
		require.Nil(t, bfs.GetMinPk())
		require.Zero(t, bfs.MemSize())
		require.False(t, bfs.resourceCharged)
		require.EqualValues(t, i+1, loads.Load())

		bfs.lazy.mu.Lock()
		bfs.lazy.retryAt = time.Time{}
		bfs.lazy.mu.Unlock()
	}

	require.False(t, bfs.PkCandidateExist())
	waitForLazyBloomLoad(t, bfs)
	require.Equal(t, []bool{true, false}, bfs.BatchPkExist(storage.NewBatchLocationsCache(pks)))
	require.EqualValues(t, 3, loads.Load())
	require.True(t, bfs.resourceCharged)
}

func TestLazyBloomFilterSetRefundDuringLoad(t *testing.T) {
	started := make(chan struct{})
	bfs := NewLazyBloomFilterSet(t.Context(), 1, 2, func(ctx context.Context, publish func([]*storage.PkStatistics)) error {
		close(started)
		<-ctx.Done()
		// Simulate a read that returns a result after release.
		publish([]*storage.PkStatistics{{}})
		return nil
	})
	defer bfs.Refund()
	require.False(t, bfs.PkCandidateExist())
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("Bloom load did not start")
	}
	bfs.Refund()
	waitForLazyBloomLoad(t, bfs)
	require.False(t, bfs.PkCandidateExist())
	require.False(t, bfs.resourceCharged)
	require.Empty(t, bfs.historyStats)
}

func TestLazyBloomFilterSetBacksOffWhenPoolIsFull(t *testing.T) {
	pool := lazyBloomLoadPool()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	busy := make([]*conc.Future[struct{}], pool.Cap())
	for i := range busy {
		require.Eventually(t, func() bool {
			busy[i] = pool.Submit(func() (struct{}, error) {
				<-ctx.Done()
				return struct{}{}, nil
			})
			return !busy[i].Done()
		}, 5*time.Second, time.Millisecond)
	}

	var loads atomic.Int32
	bfs := NewLazyBloomFilterSet(t.Context(), 1, 2, func(_ context.Context, _ func([]*storage.PkStatistics)) error {
		loads.Add(1)
		return nil
	})
	defer bfs.Refund()
	checkStart := time.Now()
	require.False(t, bfs.PkCandidateExist())
	checkEnd := time.Now()

	// Keep the cooldown open while the canceled jobs return their worker slots.
	cooldownUntil := time.Now().Add(time.Minute)
	bfs.lazy.mu.Lock()
	retryAt, retryDelay := bfs.lazy.retryAt, bfs.lazy.retryDelay
	bfs.lazy.retryAt = cooldownUntil
	bfs.lazy.mu.Unlock()
	require.WithinRange(t, retryAt, checkStart.Add(100*time.Millisecond), checkEnd.Add(100*time.Millisecond))
	require.Zero(t, retryDelay)

	cancel()
	for _, job := range busy {
		require.NoError(t, job.Err())
	}
	pks := []storage.PrimaryKey{storage.NewInt64PrimaryKey(42)}
	require.False(t, bfs.PkCandidateExist())
	require.Equal(t, []bool{true}, bfs.BatchPkExist(storage.NewBatchLocationsCache(pks)))

	bfs.lazy.mu.Lock()
	loading, retryAt := bfs.lazy.loading, bfs.lazy.retryAt
	bfs.lazy.retryAt = time.Time{}
	bfs.lazy.mu.Unlock()
	require.False(t, loading)
	require.Equal(t, cooldownUntil, retryAt)
	require.Zero(t, loads.Load())

	require.Eventually(t, func() bool {
		bfs.PkCandidateExist()
		return loads.Load() == 1
	}, 5*time.Second, time.Millisecond)
	waitForLazyBloomLoad(t, bfs)
	require.False(t, bfs.PkCandidateExist())
	require.Equal(t, []bool{true}, bfs.BatchPkExist(storage.NewBatchLocationsCache(pks)))
	require.EqualValues(t, 1, loads.Load())
}

func waitForLazyBloomLoad(t *testing.T, bfs *BloomFilterSet) {
	t.Helper()
	require.Eventually(t, func() bool {
		bfs.lazy.mu.Lock()
		defer bfs.lazy.mu.Unlock()
		return !bfs.lazy.loading
	}, 5*time.Second, time.Millisecond)
}

func TestBloomFilterSetPartialBounds(t *testing.T) {
	a := storage.NewVarCharPrimaryKey("a")
	b := storage.NewVarCharPrimaryKey("b")
	m := storage.NewVarCharPrimaryKey("m")
	z := storage.NewVarCharPrimaryKey("z")
	first := &storage.PkStatistics{MinPK: a, MaxPK: b}

	tests := []struct {
		name    string
		current *storage.PkStatistics
		history []*storage.PkStatistics
		wantMin storage.PrimaryKey
		wantMax storage.PrimaryKey
	}{
		{name: "no stats"},
		{name: "complete stats", current: first, history: []*storage.PkStatistics{{MinPK: m, MaxPK: z}}, wantMin: a, wantMax: z},
		{name: "missing historical max", history: []*storage.PkStatistics{first, {MinPK: m}}, wantMin: a},
		{name: "missing historical min", current: first, history: []*storage.PkStatistics{{MaxPK: z}}, wantMax: z},
		{name: "missing current max", current: &storage.PkStatistics{MinPK: m}, history: []*storage.PkStatistics{first}, wantMin: a},
		{name: "missing current min", current: &storage.PkStatistics{MaxPK: z}, history: []*storage.PkStatistics{first}, wantMax: z},
		{name: "different entries missing each side", current: &storage.PkStatistics{MinPK: a}, history: []*storage.PkStatistics{{MaxPK: z}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bfs := NewBloomFilterSet(1, 1, commonpb.SegmentState_Sealed)
			bfs.currentStat = tt.current
			for _, stats := range tt.history {
				bfs.AddHistoricalStats(stats)
			}
			if tt.wantMin == nil {
				assert.Nil(t, bfs.GetMinPk())
			} else {
				assert.Equal(t, &tt.wantMin, bfs.GetMinPk())
			}
			if tt.wantMax == nil {
				assert.Nil(t, bfs.GetMaxPk())
			} else {
				assert.Equal(t, &tt.wantMax, bfs.GetMaxPk())
			}
		})
	}
}
