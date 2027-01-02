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

package dedup

import (
	"context"
	"fmt"
	"hash/fnv"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/pkindex/codec"
	"github.com/milvus-io/milvus/internal/pkindex/engine"
	"github.com/milvus-io/milvus/pkg/v3/common"
)

// hookEngine runs beforeMultiGet before each engine probe, to place observe
// between the in-flight set read and the engine read of a decision.
type hookEngine struct {
	engine.RW
	beforeMultiGet func()
}

func (a *hookEngine) MultiGet(ctx context.Context, keys [][]byte) ([][]byte, error) {
	if a.beforeMultiGet != nil {
		a.beforeMultiGet()
	}
	return a.RW.MultiGet(ctx, keys)
}

// Enqueue races with observe. A write of p was appended (committed, tt 10)
// and a later write of p enqueues. Observe of tt 10 can run before the later
// write reads the set, or between its set read and its engine read. Rule B (set
// first) and rule A (engine first) keep p present in both cases.
func TestEnqueueRacesWithObserve(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		name          string
		observeBefore bool // observe before the decision, else between the set and the engine read
	}{
		{"observe before the set read", true},
		{"observe between the set read and the engine read", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			hook := &hookEngine{RW: NewMemoryEngine()}
			d := New("v1", hook, Config{})
			defer d.Close()

			first, _ := decideInsert(t, d, 1)
			first.Appended(10)

			observe := func() { require.NoError(t, ObservePartitionForTest(ctx, d, 10, 500, 10, int64PKs(1), nil)) }
			if c.observeBefore {
				observe()
			} else {
				// key 2 misses the set, so the decision probes the engine.
				hook.beforeMultiGet = observe
			}
			_, companion := decideInsert(t, d, 1, 2)
			require.Equal(t, int64PKs(1), companion)
		})
	}
}

// The commit of the time tick races with observe. Observe may apply a message before
// its append returns to the writer, because the append is acknowledged first.
// Observe then skips the entry (not committed yet), and the commit removes it.
func TestCommitRacesWithObserve(t *testing.T) {
	ctx := context.Background()
	d, a := newTestDecider(t)

	intent, _ := decideInsert(t, d, 1)
	// the append was acknowledged with tt 10 and observe applied it.
	require.NoError(t, ObservePartitionForTest(ctx, d, 10, 500, 10, int64PKs(1), nil))
	require.Equal(t, 1, InflightLenForTest(d), "observe skips a write that is not committed")

	intent.Appended(10)
	require.Equal(t, 0, InflightLenForTest(d), "the commit removes a write that observe passed")
	requirePartition(t, a, 1, 10)

	_, companion := decideInsert(t, d, 1)
	require.Equal(t, int64PKs(1), companion)
}

// Observe and the commit (including commitSubset) can run in either order.
func TestCommitAndObserveOrder(t *testing.T) {
	pks := int64PKs(1, 2)
	t.Run("commit after observe passed its time tick", func(t *testing.T) {
		var s inflightSet
		w, _, err := s.enqueue(KindPut, pks, []int64{10}, nil)
		require.NoError(t, err)
		s.observe(10, pks)
		require.Equal(t, 2, s.len(), "observe skips a write that is not committed")
		s.commit(w, 10)
		require.Equal(t, 0, s.len())
		require.Nil(t, s.keys)
	})
	t.Run("observe after the commit", func(t *testing.T) {
		var s inflightSet
		w, _, err := s.enqueue(KindPut, pks, []int64{10}, nil)
		require.NoError(t, err)
		s.commit(w, 10)
		require.Equal(t, 2, s.len())
		s.observe(10, pks)
		require.Equal(t, 0, s.len())
		require.Nil(t, s.keys)
	})
	t.Run("commitSubset after observe passed its time tick cleans all original keys", func(t *testing.T) {
		var s inflightSet
		w, _, err := s.enqueue(KindDelete, pks, nil, nil)
		require.NoError(t, err)
		s.observe(10, int64PKs(1))
		require.Equal(t, 2, s.len())
		s.commitSubset(w, []int{0}, 10)
		require.Equal(t, 0, s.len())
		require.Nil(t, s.keys)
	})
	t.Run("observe after commitSubset", func(t *testing.T) {
		var s inflightSet
		w, _, err := s.enqueue(KindDelete, pks, nil, nil)
		require.NoError(t, err)
		s.commitSubset(w, []int{0}, 10)
		require.Equal(t, 1, s.len())
		s.observe(10, int64PKs(1))
		require.Equal(t, 0, s.len())
		require.Nil(t, s.keys)
	})
}

func TestEnqueueRejectsDuplicatePKs(t *testing.T) {
	var s inflightSet
	_, _, err := s.enqueue(KindPut, int64PKs(3, 1, 3, 2), []int64{10}, nil)
	require.Error(t, err)
	require.True(t, errors.Is(err, errDuplicatePK))
	require.Equal(t, 0, s.len())
	require.Nil(t, s.keys)
}

// Exact PK map eliminates hash collisions: VarCharPK("a") and Int64PK(fnv1a("a"))
// do not block each other, do not emit false companion deletes, and do not
// cross-contaminate PartitionID on KindDelete.
func TestNoCollisionOnExactPKMap(t *testing.T) {
	ctx := context.Background()
	d, _ := newTestDecider(t)
	a := VarCharPK("a")
	h := fnv.New64a()
	_, _ = h.Write([]byte("a"))
	twin := Int64PK(int64(h.Sum64()))

	first, err := d.Decide(ctx, DecideRequest{PKs: []PK{twin}, PartitionIDs: []int64{10}})
	require.NoError(t, err)

	// VarCharPK("a") must NOT wait for Int64PK(fnv1a("a")) and must NOT see it!
	second, err := d.Decide(ctx, DecideRequest{PKs: []PK{a}, PartitionIDs: []int64{20}})
	require.NoError(t, err)
	require.Empty(t, second.CompanionDeletePKs())

	first.Appended(10)
	second.Appended(20)

	// Delete on P10 for VarCharPK("a") must NOT match Int64PK's P10 entry.
	delA, err := d.Decide(ctx, DecideRequest{Kind: KindDelete, PKs: []PK{a}, PartitionID: 10})
	require.NoError(t, err)
	require.Nil(t, delA.MatchedIndices())
	delA.NotAppended()
}

// A simulated WAL with an observer that applies each record as soon as it is in
// the log, often before the writer fills in the time tick. Across the run each
// key misses exactly once (its first insert), and no entry is left behind.
func TestInflightStressWithObserve(t *testing.T) {
	ctx := context.Background()
	d, _ := newTestDecider(t)

	type record struct {
		tt  uint64
		pks []PK
	}
	var (
		logMu sync.Mutex
		log   []record
		tt    uint64
	)
	appendToLog := func(pks []PK) uint64 {
		logMu.Lock()
		defer logMu.Unlock()
		tt++
		log = append(log, record{tt: tt, pks: pks})
		return tt
	}

	stop := make(chan struct{})
	observerDone := make(chan struct{})
	go func() {
		defer close(observerDone)
		next := 0
		for {
			stopped := false
			select {
			case <-stop:
				stopped = true
			default:
			}
			logMu.Lock()
			pending := log[next:]
			logMu.Unlock()
			for _, r := range pending {
				if err := ObservePartitionForTest(ctx, d, r.tt, int64(r.tt), 10, r.pks, r.pks); err != nil {
					t.Error(err)
					return
				}
				next++
			}
			if stopped && len(pending) == 0 {
				return
			}
		}
	}()

	const (
		writers = 16
		rounds  = 300
		keys    = 64
	)
	var misses atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			r := rand.New(rand.NewSource(seed))
			for i := 0; i < rounds; i++ {
				values := randomKeys(r, 1+r.Intn(4), keys)
				intent, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(values...), PartitionIDs: []int64{10}})
				if err != nil {
					t.Error(err)
					return
				}
				misses.Add(int64(len(values) - len(intent.CompanionDeletePKs())))
				tt := appendToLog(int64PKs(values...))
				if r.Intn(4) == 0 {
					time.Sleep(time.Microsecond) // let observe overtake the commit
				}
				intent.Appended(tt)
			}
		}(int64(w))
	}
	wg.Wait()
	close(stop)
	<-observerDone

	require.LessOrEqual(t, misses.Load(), int64(keys))
	distinct := map[int64]struct{}{}
	for _, r := range log {
		for _, pk := range r.pks {
			distinct[pk.Int64()] = struct{}{}
		}
	}
	require.Equal(t, int64(len(distinct)), misses.Load(), "every key misses exactly once")
	require.Equal(t, 0, InflightLenForTest(d), "no entry outlives observe")
	require.Nil(t, d.inflight.keys, "an empty map is dropped")
}

// Concurrent stress test combining multi-partition KindPut, single-partition
// and AllPartitions KindDelete (0/partial/full match), NotAppended aborts, ctx
// cancel in waitAhead, and unregistered replicated Deletes bypassing Decider,
// verifying that final engine state matches the sequential WAL log exactly with
// 0 leftover entries.
func TestMixedPutDeleteAndAllPartitionsStress(t *testing.T) {
	ctx := context.Background()
	d, eng := newTestDecider(t)

	type logEntry struct {
		tt      uint64
		puts    []PK
		partIDs []int64
		deletes []PK
	}
	var (
		logMu sync.Mutex
		log   []logEntry
		tt    uint64
	)
	appendLog := func(puts []PK, partIDs []int64, deletes []PK) uint64 {
		logMu.Lock()
		defer logMu.Unlock()
		tt++
		log = append(log, logEntry{
			tt:      tt,
			puts:    append([]PK(nil), puts...),
			partIDs: append([]int64(nil), partIDs...),
			deletes: append([]PK(nil), deletes...),
		})
		return tt
	}

	stop := make(chan struct{})
	obsDone := make(chan struct{})
	go func() {
		defer close(obsDone)
		next := 0
		for {
			stopped := false
			select {
			case <-stop:
				stopped = true
			default:
			}
			logMu.Lock()
			pending := log[next:]
			logMu.Unlock()
			for _, rec := range pending {
				muts := make([]engine.Mutation, 0, len(rec.deletes)+len(rec.puts))
				for _, pk := range rec.deletes {
					muts = append(muts, engine.Mutation{Key: pk.Encode(), Delete: true})
				}
				for i, pk := range rec.puts {
					val := codec.EncodePKEntry(codec.PKEntry{PartitionID: rec.partIDs[i]})
					muts = append(muts, engine.Mutation{Key: pk.Encode(), Value: val})
				}
				if len(muts) > 0 {
					if err := eng.Write(ctx, muts); err != nil {
						t.Error(err)
						return
					}
				}
				d.Observe(rec.tt, append(append([]PK(nil), rec.deletes...), rec.puts...))
				next++
			}
			if stopped && len(pending) == 0 {
				return
			}
		}
	}()

	const (
		writers = 12
		rounds  = 150
		keys    = 32
	)
	partitions := []int64{10, 20, 30}
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			r := rand.New(rand.NewSource(seed))
			for i := 0; i < rounds; i++ {
				vals := randomKeys(r, 1+r.Intn(4), keys)
				pks := int64PKs(vals...)
				op := r.Intn(10)
				if op == 0 {
					// Replicated Delete bypassing Decider.
					appendLog(nil, nil, pks)
					continue
				}
				wCtx, cancel := context.WithCancel(ctx)
				if r.Intn(15) == 0 {
					cancel()
				}
				if op <= 5 {
					partIDs := make([]int64, len(pks))
					for j := range partIDs {
						partIDs[j] = partitions[r.Intn(len(partitions))]
					}
					intent, err := d.Decide(wCtx, DecideRequest{Kind: KindPut, PKs: pks, PartitionIDs: partIDs})
					cancel()
					if err != nil {
						continue
					}
					if r.Intn(8) == 0 {
						intent.NotAppended()
						continue
					}
					tval := appendLog(pks, partIDs, intent.CompanionDeletePKs())
					intent.Appended(tval)
				} else {
					var partID int64
					if op <= 7 {
						partID = common.AllPartitionsID
					} else {
						partID = partitions[r.Intn(len(partitions))]
					}
					intent, err := d.Decide(wCtx, DecideRequest{Kind: KindDelete, PKs: pks, PartitionID: partID})
					cancel()
					if err != nil {
						continue
					}
					matched := intent.MatchedIndices()
					if len(matched) == 0 || r.Intn(8) == 0 {
						intent.NotAppended()
						continue
					}
					kept := make([]PK, len(matched))
					for k, idx := range matched {
						kept[k] = pks[idx]
					}
					tval := appendLog(nil, nil, kept)
					intent.Appended(tval)
				}
			}
		}(int64(w + 1))
	}
	wg.Wait()
	close(stop)
	<-obsDone

	// Compute expected final state from sequential WAL log.
	expected := make(map[int64]int64) // pk -> partitionID
	for _, rec := range log {
		for _, pk := range rec.deletes {
			delete(expected, pk.Int64())
		}
		for i, pk := range rec.puts {
			expected[pk.Int64()] = rec.partIDs[i]
		}
	}
	for k := int64(0); k < keys; k++ {
		vals, err := eng.MultiGet(ctx, [][]byte{Int64PK(k).Encode()})
		require.NoError(t, err)
		wantPart, ok := expected[k]
		if !ok {
			require.Nil(t, vals[0], "pk %d should be absent", k)
		} else {
			require.NotNil(t, vals[0], "pk %d should exist", k)
			entry, err := codec.DecodePKEntry(vals[0])
			require.NoError(t, err)
			require.Equal(t, wantPart, entry.PartitionID)
		}
	}
	require.Equal(t, 0, InflightLenForTest(d))
	require.Nil(t, d.inflight.keys)
}

// The second writer of a key waits until the first one committed its time tick,
// and then sees the key.
func TestTwoWritersOnTheSamePK(t *testing.T) {
	ctx := context.Background()
	d, _ := newTestDecider(t)

	first, _ := decideInsert(t, d, 1)
	second := make(chan []PK)
	go func() {
		intent, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1), PartitionIDs: []int64{10}})
		if err != nil {
			t.Error(err)
			close(second)
			return
		}
		second <- intent.CompanionDeletePKs()
		intent.Appended(11)
	}()
	select {
	case <-second:
		t.Fatal("the second writer did not wait for the first one")
	case <-time.After(50 * time.Millisecond):
	}
	first.Appended(10)
	require.Equal(t, int64PKs(1), <-second)
}

// Writes of other keys do not wait for each other.
func TestWritersOnOtherPKsDoNotWait(t *testing.T) {
	d, _ := newTestDecider(t)

	first, _ := decideInsert(t, d, 1, 2)
	second, companion := decideInsert(t, d, 3, 4)
	require.Empty(t, companion)
	second.Appended(11)
	first.Appended(10)
}

// A writer whose context ends while it waits keeps its place until the writes it
// waited for are done. The writer after it waits only for it, so it must not run
// while the first write is still pending.
func TestCanceledWaiterKeepsItsPlace(t *testing.T) {
	ctx := context.Background()
	d, _ := newTestDecider(t)

	first, _ := decideInsert(t, d, 1)

	canceledCtx, cancel := context.WithCancel(ctx)
	canceled := make(chan error)
	go func() {
		_, err := d.Decide(canceledCtx, DecideRequest{PKs: int64PKs(1), PartitionIDs: []int64{10}})
		canceled <- err
	}()
	require.Eventually(t, func() bool { return InflightLenForTest(d) == 2 }, 5*time.Second, time.Millisecond)

	third := make(chan []PK)
	go func() {
		intent, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1), PartitionIDs: []int64{10}})
		if err != nil {
			t.Error(err)
			close(third)
			return
		}
		third <- intent.CompanionDeletePKs()
		intent.Appended(12)
	}()
	require.Eventually(t, func() bool { return InflightLenForTest(d) == 3 }, 5*time.Second, time.Millisecond)

	cancel()
	require.ErrorIs(t, <-canceled, context.Canceled)
	select {
	case <-third:
		t.Fatal("the third writer ran while the first write was pending")
	case <-time.After(50 * time.Millisecond):
	}
	first.Appended(10)
	require.Equal(t, int64PKs(1), <-third)
	require.Equal(t, 2, InflightLenForTest(d), "the canceled write left the set")
}

// Writes of many overlapping keys, registered in random key orders, with some
// contexts canceled while waiting and some appends failing, all finish.
func TestMultiKeyWritesDoNotDeadlock(t *testing.T) {
	ctx := context.Background()
	d, _ := newTestDecider(t)

	const (
		writers = 32
		rounds  = 100
		keys    = 200
	)
	var tt atomic.Uint64
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			r := rand.New(rand.NewSource(seed))
			for i := 0; i < rounds; i++ {
				values := randomKeys(r, 1+r.Intn(40), keys)
				r.Shuffle(len(values), func(a, b int) { values[a], values[b] = values[b], values[a] })
				writeCtx, cancel := context.WithCancel(ctx)
				if r.Intn(10) == 0 {
					cancel()
				}
				intent, err := d.Decide(writeCtx, DecideRequest{PKs: int64PKs(values...), PartitionIDs: []int64{10}})
				cancel()
				if err != nil {
					continue
				}
				if r.Intn(10) == 0 {
					intent.NotAppended()
				} else {
					intent.Appended(tt.Add(1))
				}
			}
		}(int64(w))
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(60 * time.Second):
		t.Fatal("writes deadlocked")
	}
}

func randomKeys(r *rand.Rand, n int, space int) []int64 {
	seen := map[int64]struct{}{}
	for len(seen) < n {
		seen[int64(r.Intn(space))] = struct{}{}
	}
	values := make([]int64, 0, n)
	for v := range seen {
		values = append(values, v)
	}
	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
	return values
}

func BenchmarkInflightLock(b *testing.B) {
	const (
		writers   = 32
		appendRTT = 2 * time.Millisecond
	)
	for _, c := range []struct {
		name string
		keys func(r *rand.Rand, i int) []int64
	}{
		{"batch_1", func(r *rand.Rand, _ int) []int64 { return randomKeys(r, 1, 1<<30) }},
		{"batch_16", func(r *rand.Rand, _ int) []int64 { return randomKeys(r, 16, 1<<30) }},
		{"batch_100", func(r *rand.Rand, _ int) []int64 { return randomKeys(r, 100, 1<<30) }},
		{"batch_1000", func(r *rand.Rand, _ int) []int64 { return randomKeys(r, 1000, 1<<30) }},
		{"hot_pk", func(*rand.Rand, int) []int64 { return []int64{1} }},
		{"mixed_batches", func(r *rand.Rand, i int) []int64 {
			return randomKeys(r, []int{1, 16, 100, 1000}[i%4], 1<<30)
		}},
		{"mixed_batches_with_hot_pk", func(r *rand.Rand, i int) []int64 {
			return append(randomKeys(r, []int{1, 16, 100, 1000}[i%4], 1<<30), -1)
		}},
	} {
		b.Run(c.name, func(b *testing.B) {
			ctx := context.Background()
			d := New("v1", NewMemoryEngine(), Config{})
			defer d.Close()

			var next, tt atomic.Uint64
			var lockWait atomic.Int64
			var wg sync.WaitGroup
			b.ResetTimer()
			start := time.Now()
			for w := 0; w < writers; w++ {
				wg.Add(1)
				go func(seed int64) {
					defer wg.Done()
					r := rand.New(rand.NewSource(seed))
					for {
						i := next.Add(1)
						if i > uint64(b.N) {
							return
						}
						pks := int64PKs(c.keys(r, int(i))...)
						intent, err := d.Decide(ctx, DecideRequest{PKs: pks, PartitionIDs: []int64{10}})
						if err != nil {
							b.Error(err)
							return
						}
						lockWait.Add(int64(intent.LockWait()))
						time.Sleep(appendRTT)
						t := tt.Add(1)
						intent.Appended(t)
						_ = ObservePartitionForTest(ctx, d, t, int64(t), 10, pks, nil)
					}
				}(int64(w))
			}
			wg.Wait()
			elapsed := time.Since(start)
			b.ReportMetric(float64(b.N)/elapsed.Seconds(), "msgs/s")
			b.ReportMetric(float64(lockWait.Load())/float64(b.N)/1e6, "ms-lock-wait/op")
		})
	}
}

func BenchmarkInflightLockOnly(b *testing.B) {
	const (
		writers   = 32
		appendRTT = 2 * time.Millisecond
	)
	for _, n := range []int{1, 16, 100, 1000} {
		b.Run(fmt.Sprintf("batch_%d", n), func(b *testing.B) {
			var s inflightSet
			var next, tt atomic.Uint64
			var wg sync.WaitGroup
			b.ResetTimer()
			start := time.Now()
			for w := 0; w < writers; w++ {
				wg.Add(1)
				go func(seed int64) {
					defer wg.Done()
					r := rand.New(rand.NewSource(seed))
					batches := make([][]PK, 64)
					for i := range batches {
						batches[i] = int64PKs(randomKeys(r, n, 1<<30)...)
					}
					partIDs := []int64{10}
					for i := 0; next.Add(1) <= uint64(b.N); i++ {
						pks := batches[i%len(batches)]
						w, ahead, err := s.enqueue(KindPut, pks, partIDs, nil)
						if err != nil {
							b.Error(err)
							return
						}
						_ = s.waitAhead(context.Background(), w, ahead)
						time.Sleep(appendRTT)
						t := tt.Add(1)
						s.commit(w, t)
						s.observe(t, pks)
					}
				}(int64(w))
			}
			wg.Wait()
			b.ReportMetric(float64(b.N)/time.Since(start).Seconds(), "msgs/s")
		})
	}
}

func BenchmarkWritePathOf1000Keys(b *testing.B) {
	const n = 1000
	batches := make([][]PK, 256)
	for i := range batches {
		values := make([]int64, n)
		for j := range values {
			values[j] = int64(i*n + j)
		}
		batches[i] = int64PKs(values...)
	}
	partIDs := []int64{10}

	b.Run("lock", func(b *testing.B) {
		var s inflightSet
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			pks := batches[i%len(batches)]
			w, ahead, err := s.enqueue(KindPut, pks, partIDs, nil)
			if err != nil {
				b.Fatal(err)
			}
			_ = s.waitAhead(context.Background(), w, ahead)
			tt := uint64(i + 1)
			s.commit(w, tt)
			s.observe(tt, pks)
		}
	})
	b.Run("probe", func(b *testing.B) {
		d := New("v1", NewMemoryEngine(), Config{}).(*decider)
		defer d.Close()
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, _, err := d.probePut(context.Background(), batches[i%len(batches)], nil, false, 0, false); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("decision", func(b *testing.B) {
		d := New("v1", NewMemoryEngine(), Config{}).(*decider)
		defer d.Close()
		ctx := context.Background()
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			pks := batches[i%len(batches)]
			intent, err := d.Decide(ctx, DecideRequest{PKs: pks, PartitionIDs: partIDs})
			if err != nil {
				b.Fatal(err)
			}
			tt := uint64(i + 1)
			intent.Appended(tt)
			d.inflight.observe(tt, pks)
		}
	})
}

func TestInflightHotKeyPrefixPopAndCompaction(t *testing.T) {
	var s inflightSet
	pk := Int64PK(42)
	const total = 200

	for i := 1; i <= total; i++ {
		w, ahead, err := s.enqueue(KindPut, []PK{pk}, []int64{int64(i)}, nil)
		require.NoError(t, err)
		require.Empty(t, ahead)
		s.commit(w, uint64(i))
	}
	// Enqueue one pending writer at tail to verify compaction preserves pending cursor.
	pendingW, ahead, err := s.enqueue(KindPut, []PK{pk}, []int64{999}, nil)
	require.NoError(t, err)
	require.Empty(t, ahead)
	require.Equal(t, total+1, s.len())

	compacted := false
	for i := 1; i <= total; i++ {
		s.observe(uint64(i), []PK{pk})
		require.Equal(t, total-i+1, s.len())
		s.mu.Lock()
		q := s.keys[pk]
		if i >= 64 && q.head == 0 {
			compacted = true
		}
		require.Equal(t, pendingW, q.items[q.pending].w)
		s.mu.Unlock()
	}
	require.True(t, compacted, "hot-key queue must compact its discarded prefix before growing unbounded")
	// statesAhead sees no committed predecessor now; commit + observe cleans up completely.
	st, _ := s.statesAhead(pendingW, TTLModeNone, 0)
	require.Nil(t, st)
	s.commit(pendingW, total+1)
	s.observe(total+1, []PK{pk})
	s.mu.Lock()
	require.Nil(t, s.keys)
	s.mu.Unlock()
}
