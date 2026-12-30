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
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestCompactionQueue(t *testing.T) {
	t1 := &ctask.MixCompactionTask{}
	t1.SetTask(&datapb.CompactionTask{
		PlanID: 3,
		Type:   datapb.CompactionType_MixCompaction,
	})

	t2 := &ctask.L0CompactionTask{}
	t2.SetTask(&datapb.CompactionTask{
		PlanID: 1,
		Type:   datapb.CompactionType_Level0DeleteCompaction,
	})

	t3 := &ctask.ClusterShuffleTask{}
	t3.SetTask(&datapb.CompactionTask{
		PlanID: 2,
		Type:   datapb.CompactionType_ClusterShuffleCompaction,
	})

	t.Run("default prioritizer", func(t *testing.T) {
		cq := NewCompactionQueue(3, DefaultPrioritizer)
		err := cq.Enqueue(t1)
		assert.NoError(t, err)
		err = cq.Enqueue(t2)
		assert.NoError(t, err)
		err = cq.Enqueue(t3)
		assert.NoError(t, err)
		err = cq.Enqueue(&ctask.MixCompactionTask{})
		assert.Error(t, err)

		task, err := cq.Dequeue()
		assert.NoError(t, err)
		assert.Equal(t, int64(1), task.GetTaskProto().GetPlanID())
		task, err = cq.Dequeue()
		assert.NoError(t, err)
		assert.Equal(t, int64(2), task.GetTaskProto().GetPlanID())
		task, err = cq.Dequeue()
		assert.NoError(t, err)
		assert.Equal(t, int64(3), task.GetTaskProto().GetPlanID())
	})

	t.Run("level prioritizer", func(t *testing.T) {
		cq := NewCompactionQueue(3, LevelPrioritizer)
		err := cq.Enqueue(t1)
		assert.NoError(t, err)
		err = cq.Enqueue(t2)
		assert.NoError(t, err)
		err = cq.Enqueue(t3)
		assert.NoError(t, err)
		err = cq.Enqueue(&ctask.MixCompactionTask{})
		assert.Error(t, err)

		task, err := cq.Dequeue()
		assert.NoError(t, err)
		assert.Equal(t, datapb.CompactionType_Level0DeleteCompaction, task.GetTaskProto().GetType())
		task, err = cq.Dequeue()
		assert.NoError(t, err)
		assert.Equal(t, datapb.CompactionType_MixCompaction, task.GetTaskProto().GetType())
		task, err = cq.Dequeue()
		assert.NoError(t, err)
		assert.Equal(t, datapb.CompactionType_ClusterShuffleCompaction, task.GetTaskProto().GetType())
	})

	t.Run("mix first prioritizer", func(t *testing.T) {
		cq := NewCompactionQueue(3, MixFirstPrioritizer)
		err := cq.Enqueue(t1)
		assert.NoError(t, err)
		err = cq.Enqueue(t2)
		assert.NoError(t, err)
		err = cq.Enqueue(t3)
		assert.NoError(t, err)
		err = cq.Enqueue(&ctask.MixCompactionTask{})
		assert.Error(t, err)

		task, err := cq.Dequeue()
		assert.NoError(t, err)
		assert.Equal(t, datapb.CompactionType_MixCompaction, task.GetTaskProto().GetType())
		task, err = cq.Dequeue()
		assert.NoError(t, err)
		assert.Equal(t, datapb.CompactionType_Level0DeleteCompaction, task.GetTaskProto().GetType())
		task, err = cq.Dequeue()
		assert.NoError(t, err)
		assert.Equal(t, datapb.CompactionType_ClusterShuffleCompaction, task.GetTaskProto().GetType())
	})

	t.Run("update prioritizer", func(t *testing.T) {
		cq := NewCompactionQueue(3, LevelPrioritizer)
		err := cq.Enqueue(t1)
		assert.NoError(t, err)
		err = cq.Enqueue(t2)
		assert.NoError(t, err)
		err = cq.Enqueue(t3)
		assert.NoError(t, err)
		err = cq.Enqueue(&ctask.MixCompactionTask{})
		assert.Error(t, err)

		task, err := cq.Dequeue()
		assert.NoError(t, err)
		assert.Equal(t, datapb.CompactionType_Level0DeleteCompaction, task.GetTaskProto().GetType())

		cq.UpdatePrioritizer(DefaultPrioritizer)
		task, err = cq.Dequeue()
		assert.NoError(t, err)
		assert.Equal(t, int64(2), task.GetTaskProto().GetPlanID())
		task, err = cq.Dequeue()
		assert.NoError(t, err)
		assert.Equal(t, int64(3), task.GetTaskProto().GetPlanID())
	})
}

func TestBumpSchemaVersionPrioritizer(t *testing.T) {
	task := &ctask.BumpSchemaVersionTask{}
	task.SetTask(&datapb.CompactionTask{Type: datapb.CompactionType_BumpSchemaVersionCompaction})

	assert.Equal(t, 10, LevelPrioritizer(task))
	assert.Equal(t, 1, MixFirstPrioritizer(task))
}

func TestConcurrency(t *testing.T) {
	c := 10

	cq := NewCompactionQueue(c, LevelPrioritizer)

	wg := sync.WaitGroup{}
	wg.Add(c)
	for i := 0; i < c; i++ {
		t1 := &ctask.MixCompactionTask{}
		t1.SetTask(&datapb.CompactionTask{
			PlanID: int64(i),
			Type:   datapb.CompactionType_MixCompaction,
		})
		go func() {
			err := cq.Enqueue(t1)
			assert.NoError(t, err)
			wg.Done()
		}()
	}

	wg.Wait()

	wg.Add(c)
	for i := 0; i < c; i++ {
		go func() {
			_, err := cq.Dequeue()
			assert.NoError(t, err)
			wg.Done()
		}()
	}
	wg.Wait()
}

// TestCompactionQueue_SyncPrioritizer guards against re-prioritizing the whole
// queue on every scheduling tick.
//
// Prioritizer is a func value and cannot be compared with ==. The previous code
// compared &q.prioritizer (address of a struct field) against &p (address of a
// local variable); those addresses are never equal, so the guard was always
// true and the entire queue was re-prioritized and re-heapified every 500ms.
func TestCompactionQueue_SyncPrioritizer(t *testing.T) {
	t1 := &ctask.MixCompactionTask{}
	t1.SetTask(&datapb.CompactionTask{PlanID: 1, Type: datapb.CompactionType_MixCompaction})
	t2 := &ctask.MixCompactionTask{}
	t2.SetTask(&datapb.CompactionTask{PlanID: 2, Type: datapb.CompactionType_MixCompaction})

	t.Run("same name does not re-prioritize", func(t *testing.T) {
		// Observe re-prioritization through the stored priorities rather than
		// through an instrumented Prioritizer: SyncPrioritizer resolves the
		// prioritizer by name, so any injected closure is discarded on the very
		// first call and a call counter would stay at zero either way.
		//
		// DefaultPrioritizer is int(PlanID), so mutating PlanID after the queue
		// has been primed makes a recompute observable: the stored priority only
		// changes if updatePrioritizerLocked runs again.
		task := &ctask.MixCompactionTask{}
		task.SetTask(&datapb.CompactionTask{PlanID: 1, Type: datapb.CompactionType_MixCompaction})

		cq := NewCompactionQueue(10, DefaultPrioritizer)
		assert.NoError(t, cq.Enqueue(task))

		// First sync adopts the configured prioritizer and primes the priority.
		cq.SyncPrioritizer("default")
		cq.lock.RLock()
		primed := cq.pq[0].priority
		cq.lock.RUnlock()
		assert.EqualValues(t, 1, primed)

		task.SetTask(&datapb.CompactionTask{PlanID: 42, Type: datapb.CompactionType_MixCompaction})

		// Subsequent syncs with an unchanged configuration must be no-ops.
		for i := 0; i < 100; i++ {
			cq.SyncPrioritizer("default")
		}
		cq.lock.RLock()
		after := cq.pq[0].priority
		cq.lock.RUnlock()
		assert.EqualValues(t, primed, after, "queue was re-prioritized despite unchanged configuration")

		// A changed configuration must still recompute, proving the assertion
		// above is not vacuous. It has to switch to "level": MixFirstPrioritizer
		// also returns 1 for a MixCompaction task, so asserting against "mix"
		// would pass whether or not updatePrioritizerLocked ran. LevelPrioritizer
		// returns 10, which makes the three values 1 / 42 / 10 mutually distinct.
		cq.SyncPrioritizer("level")
		cq.lock.RLock()
		recomputed := cq.pq[0].priority
		cq.lock.RUnlock()
		assert.EqualValues(t, 10, LevelPrioritizer(task))
		assert.EqualValues(t, LevelPrioritizer(task), recomputed)
	})

	// The empty string is a settable configuration value, not "unset": the
	// RESTful alterConfig contract treats a present value as a set and only
	// null as a reset, and dataCoord.compaction.taskPrioritizer has no
	// Formatter, so getWithRaw returns "" verbatim. Holding the name in a
	// plain string made its zero value collide with that, and a queue that had
	// not yet adopted a name would silently no-op on SyncPrioritizer("") and
	// keep the prioritizer it was constructed with.
	t.Run("empty configuration value is adopted rather than read as unset", func(t *testing.T) {
		cq := NewCompactionQueue(10, LevelPrioritizer)
		cq.lock.RLock()
		assert.Nil(t, cq.prioritizerName, "constructor takes a func, not a configuration name")
		cq.lock.RUnlock()

		cq.SyncPrioritizer("")

		task := &ctask.MixCompactionTask{}
		task.SetTask(&datapb.CompactionTask{PlanID: 7, Type: datapb.CompactionType_MixCompaction})
		assert.NoError(t, cq.Enqueue(task))

		cq.lock.RLock()
		adopted := cq.pq[0].priority
		cq.lock.RUnlock()
		// "" resolves to DefaultPrioritizer, i.e. int(PlanID) == 7. Keeping the
		// constructor's LevelPrioritizer would give 10.
		assert.EqualValues(t, DefaultPrioritizer(task), adopted,
			"empty configuration value must resolve to the default prioritizer")
		assert.NotEqualValues(t, LevelPrioritizer(task), adopted)
	})

	// UpdatePrioritizer sets the func out of band, so the queue must forget
	// which configuration value it corresponds to; otherwise the next sync for
	// that same name would be skipped.
	t.Run("update forgets the configuration name", func(t *testing.T) {
		cq := NewCompactionQueue(10, DefaultPrioritizer)
		cq.SyncPrioritizer("level")
		cq.UpdatePrioritizer(DefaultPrioritizer)
		cq.lock.RLock()
		assert.Nil(t, cq.prioritizerName)
		cq.lock.RUnlock()

		cq.SyncPrioritizer("level")
		task := &ctask.MixCompactionTask{}
		task.SetTask(&datapb.CompactionTask{PlanID: 7, Type: datapb.CompactionType_MixCompaction})
		assert.NoError(t, cq.Enqueue(task))
		cq.lock.RLock()
		adopted := cq.pq[0].priority
		cq.lock.RUnlock()
		assert.EqualValues(t, LevelPrioritizer(task), adopted)
	})

	t.Run("changed name does re-prioritize", func(t *testing.T) {
		cq := NewCompactionQueue(10, DefaultPrioritizer)
		assert.NoError(t, cq.Enqueue(t1))

		cq.SyncPrioritizer("level")
		cq.lock.RLock()
		assert.Equal(t, "level", *cq.prioritizerName)
		cq.lock.RUnlock()

		cq.SyncPrioritizer("mix")
		cq.lock.RLock()
		assert.Equal(t, "mix", *cq.prioritizerName)
		cq.lock.RUnlock()
	})

	// UpdatePrioritizer used to assign q.prioritizer before acquiring the lock,
	// racing with concurrent Enqueue/Dequeue which read it under the lock.
	// Run with -race.
	t.Run("no data race with concurrent enqueue", func(t *testing.T) {
		cq := NewCompactionQueue(0, DefaultPrioritizer)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				cq.UpdatePrioritizer(LevelPrioritizer)
				cq.SyncPrioritizer("mix")
				cq.SyncPrioritizer("level")
			}
		}()
		go func() {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				task := &ctask.MixCompactionTask{}
				task.SetTask(&datapb.CompactionTask{PlanID: int64(i), Type: datapb.CompactionType_MixCompaction})
				_ = cq.Enqueue(task)
				_, _ = cq.Dequeue()
			}
		}()
		wg.Wait()
	})
}

func newTestQueueMixTask(planID int64, channel string) ctask.CompactionTask {
	tk := &ctask.MixCompactionTask{}
	tk.SetTask(&datapb.CompactionTask{
		PlanID:  planID,
		Type:    datapb.CompactionType_MixCompaction,
		Channel: channel,
		NodeID:  1,
	})
	return tk
}

func assertQueueInvariants(t *testing.T, cq *CompactionQueue) {
	t.Helper()
	cq.lock.RLock()
	defer cq.lock.RUnlock()

	indexedTotal := 0
	for ch, items := range cq.itemsByChannel {
		require.NotEmpty(t, items, "channel %s must not keep an empty bucket", ch)
		indexedTotal += len(items)
	}
	require.Equal(t, len(cq.pq), indexedTotal, "itemsByChannel count must match heap size")

	for i, item := range cq.pq {
		require.Equal(t, i, item.index, "heap item index mismatch at %d", i)
		ch := item.value.GetTaskProto().GetChannel()
		_, ok := cq.itemsByChannel[ch][item]
		require.True(t, ok, "item %d missing from itemsByChannel[%s]", i, ch)
		if left := 2*i + 1; left < len(cq.pq) {
			require.LessOrEqual(t, item.priority, cq.pq[left].priority)
		}
		if right := 2*i + 2; right < len(cq.pq) {
			require.LessOrEqual(t, item.priority, cq.pq[right].priority)
		}
	}
}

func TestCompactionQueue_RemoveByChannel(t *testing.T) {
	t.Run("zero-hit sparse and batch removal preserve heap and channel index", func(t *testing.T) {
		cq := NewCompactionQueue(0, DefaultPrioritizer)
		for i := 1; i <= 20; i++ {
			ch := fmt.Sprintf("ch-%d", i%5)
			require.NoError(t, cq.Enqueue(newTestQueueMixTask(int64(i), ch)))
		}
		assertQueueInvariants(t, cq)

		// Zero-hit returns nil without mutating the queue.
		require.Nil(t, cq.removeByChannel("ch-missing"))
		require.Equal(t, 20, cq.Len())
		assertQueueInvariants(t, cq)

		// Sparse removal (4 out of 20 < 25%): uses heap.Remove.
		removed := cq.removeByChannel("ch-0")
		require.Len(t, removed, 4)
		require.Equal(t, 16, cq.Len())
		assertQueueInvariants(t, cq)

		// Bulk removal (add 10 items on ch-bulk so >= 25%): uses compactLocked.
		for i := 100; i < 110; i++ {
			require.NoError(t, cq.Enqueue(newTestQueueMixTask(int64(i), "ch-bulk")))
		}
		removedBulk := cq.removeByChannel("ch-bulk")
		require.Len(t, removedBulk, 10)
		require.Equal(t, 16, cq.Len())
		assertQueueInvariants(t, cq)

		// RemoveAll keeps itemsByChannel consistent with compactLocked.
		cq.RemoveAll(func(tk ctask.CompactionTask) bool {
			return tk.GetTaskProto().GetChannel() == "ch-1"
		})
		require.Equal(t, 12, cq.Len())
		assertQueueInvariants(t, cq)

		// peekByChannels + containsItem + removeItem preserve heap and channel index.
		peeked := cq.peekByChannels(typeutil.NewSet("ch-3"), nil)
		require.Len(t, peeked, 4)
		require.Equal(t, 12, cq.Len(), "peekByChannels must not remove items")
		for _, item := range peeked {
			require.True(t, cq.containsItem(item))
			require.True(t, cq.removeItem(item))
			require.False(t, cq.containsItem(item))
			require.False(t, cq.removeItem(item))
		}
		require.Equal(t, 8, cq.Len())
		assertQueueInvariants(t, cq)

		// selectForSchedule keeps excluded tasks in place without losing channel index entries.
		var published []ctask.CompactionTask
		selected := cq.selectForSchedule(
			func(tk ctask.CompactionTask) bool {
				return tk.GetTaskProto().GetChannel() == "ch-2"
			},
			func(popped []ctask.CompactionTask) {
				published = append([]ctask.CompactionTask(nil), popped...)
			},
		)
		require.Len(t, selected, 4)
		require.Equal(t, selected, published)
		require.Equal(t, 4, cq.Len())
		assertQueueInvariants(t, cq)

		// Remaining tasks dequeue in strict priority order.
		var prev int64
		for cq.Len() > 0 {
			tk, err := cq.Dequeue()
			require.NoError(t, err)
			require.Greater(t, tk.GetTaskProto().GetPlanID(), prev)
			prev = tk.GetTaskProto().GetPlanID()
		}
		assertQueueInvariants(t, cq)
	})

	t.Run("concurrent operations remain race-free and consistent", func(t *testing.T) {
		cq := NewCompactionQueue(0, LevelPrioritizer)
		var wg sync.WaitGroup
		wg.Add(4)
		go func() {
			defer wg.Done()
			for i := 0; i < 300; i++ {
				_ = cq.Enqueue(newTestQueueMixTask(int64(i+1), fmt.Sprintf("ch-%d", i%8)))
			}
		}()
		go func() {
			defer wg.Done()
			for i := 0; i < 150; i++ {
				cq.removeByChannel(fmt.Sprintf("ch-%d", i%8))
			}
		}()
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				cq.selectForSchedule(func(tk ctask.CompactionTask) bool {
					return tk.GetTaskProto().GetPlanID()%3 == 0
				}, nil)
			}
		}()
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				cq.RemoveAll(func(tk ctask.CompactionTask) bool {
					return tk.GetTaskProto().GetPlanID()%11 == 0
				})
				_, _ = cq.Dequeue()
			}
		}()
		wg.Wait()
		assertQueueInvariants(t, cq)
	})
}

func BenchmarkCompactionQueue_RemoveByChannel(b *testing.B) {
	b.Run("ZeroHit_10k", func(b *testing.B) {
		cq := NewCompactionQueue(0, LevelPrioritizer)
		for i := 0; i < 10000; i++ {
			_ = cq.Enqueue(newTestQueueMixTask(int64(i+1), fmt.Sprintf("ch-%d", i%1000)))
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if removed := cq.removeByChannel("ch-missing"); len(removed) != 0 {
				b.Fatalf("expected 0 removed, got %d", len(removed))
			}
		}
	})

	b.Run("Sparse_10k", func(b *testing.B) {
		cq := NewCompactionQueue(0, LevelPrioritizer)
		for i := 0; i < 10000; i++ {
			_ = cq.Enqueue(newTestQueueMixTask(int64(i+1), fmt.Sprintf("ch-%d", i%1000)))
		}
		reinsert := make([]ctask.CompactionTask, 10)
		for i := range reinsert {
			reinsert[i] = newTestQueueMixTask(int64(100000+i), "ch-0")
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if removed := cq.removeByChannel("ch-0"); len(removed) != 10 {
				b.Fatalf("expected 10 removed, got %d", len(removed))
			}
			b.StopTimer()
			for _, tk := range reinsert {
				_ = cq.Enqueue(tk)
			}
			b.StartTimer()
		}
	})

	b.Run("Batch_10k", func(b *testing.B) {
		cq := NewCompactionQueue(0, LevelPrioritizer)
		batch := make([]ctask.CompactionTask, 5000)
		for i := 0; i < 5000; i++ {
			_ = cq.Enqueue(newTestQueueMixTask(int64(i+1), fmt.Sprintf("ch-other-%d", i%500)))
			batch[i] = newTestQueueMixTask(int64(10000+i), "ch-target")
			_ = cq.Enqueue(batch[i])
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if removed := cq.removeByChannel("ch-target"); len(removed) != 5000 {
				b.Fatalf("expected 5000 removed, got %d", len(removed))
			}
			b.StopTimer()
			for _, tk := range batch {
				_ = cq.Enqueue(tk)
			}
			b.StartTimer()
		}
	})
}
