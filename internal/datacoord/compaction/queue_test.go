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
	"reflect"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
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

	t3 := &ctask.ClusteringCompactionTask{}
	t3.SetTask(&datapb.CompactionTask{
		PlanID: 2,
		Type:   datapb.CompactionType_ClusteringCompaction,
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
		assert.Equal(t, datapb.CompactionType_ClusteringCompaction, task.GetTaskProto().GetType())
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
		assert.Equal(t, datapb.CompactionType_ClusteringCompaction, task.GetTaskProto().GetType())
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

func assertQueueInvariants(t *testing.T, cq *CompactionQueue) {
	t.Helper()
	cq.lock.RLock()
	defer cq.lock.RUnlock()

	for i, item := range cq.pq {
		require.NotNil(t, item, "heap slot %d must not be nil", i)
		require.Equal(t, i, item.index, "item.index mismatch at heap slot %d", i)
		if i > 0 {
			parent := (i - 1) / 2
			require.LessOrEqual(t, cq.pq[parent].priority, item.priority,
				"min-heap invariant violated between parent %d and child %d", parent, i)
		}
	}

	indexedCount := 0
	for ch, items := range cq.itemsByChannel {
		require.NotEmpty(t, items, "empty channel bucket leaked for channel %q", ch)
		for item := range items {
			require.Equal(t, ch, item.value.GetTaskProto().GetChannel())
			require.GreaterOrEqual(t, item.index, 0)
			require.Less(t, item.index, len(cq.pq))
			require.Same(t, item, cq.pq[item.index])
			indexedCount++
		}
	}
	require.Equal(t, len(cq.pq), indexedCount, "itemsByChannel count must equal heap length")
}

func newTestMixQueueTask(planID int64, ch string) ctask.CompactionTask {
	t := &ctask.MixCompactionTask{}
	t.SetTask(&datapb.CompactionTask{
		PlanID:  planID,
		Channel: ch,
		Type:    datapb.CompactionType_MixCompaction,
	})
	return t
}

func TestCompactionQueue_RemoveAll(t *testing.T) {
	t.Run("empty queue is no-op", func(t *testing.T) {
		cq := NewCompactionQueue(10, DefaultPrioritizer)
		called := 0
		cq.RemoveAll(func(ctask.CompactionTask) bool {
			called++
			return true
		})
		require.Equal(t, 0, called)
		assertQueueInvariants(t, cq)
	})

	t.Run("zero match fast path keeps heap untouched", func(t *testing.T) {
		cq := NewCompactionQueue(10, DefaultPrioritizer)
		for _, id := range []int64{30, 10, 20, 5, 25} {
			require.NoError(t, cq.Enqueue(newTestMixQueueTask(id, "ch1")))
		}
		cq.lock.RLock()
		before := append([]*Item[ctask.CompactionTask](nil), cq.pq...)
		cq.lock.RUnlock()

		cq.RemoveAll(func(task ctask.CompactionTask) bool {
			return task.GetTaskProto().GetChannel() == "ch-missing"
		})

		cq.lock.RLock()
		require.Equal(t, before, []*Item[ctask.CompactionTask](cq.pq))
		cq.lock.RUnlock()
		assertQueueInvariants(t, cq)

		var got []int64
		for cq.Len() > 0 {
			tk, err := cq.Dequeue()
			require.NoError(t, err)
			got = append(got, tk.GetTaskProto().GetPlanID())
		}
		require.Equal(t, []int64{5, 10, 20, 25, 30}, got)
		assertQueueInvariants(t, cq)
	})

	t.Run("partial and full removal maintain heap order and clean channel index", func(t *testing.T) {
		cq := NewCompactionQueue(20, DefaultPrioritizer)
		require.NoError(t, cq.Enqueue(newTestMixQueueTask(50, "ch1")))
		require.NoError(t, cq.Enqueue(newTestMixQueueTask(10, "ch2")))
		require.NoError(t, cq.Enqueue(newTestMixQueueTask(40, "ch1")))
		require.NoError(t, cq.Enqueue(newTestMixQueueTask(20, "ch3")))
		require.NoError(t, cq.Enqueue(newTestMixQueueTask(30, "ch2")))
		require.NoError(t, cq.Enqueue(newTestMixQueueTask(0, "ch1")))
		require.NoError(t, cq.Enqueue(newTestMixQueueTask(0, "ch1")))
		assertQueueInvariants(t, cq)

		cq.RemoveAll(func(task ctask.CompactionTask) bool {
			return task.GetTaskProto().GetChannel() == "ch1"
		})
		assertQueueInvariants(t, cq)
		require.Equal(t, 3, cq.Len())

		cq.lock.RLock()
		_, hasCh1 := cq.itemsByChannel["ch1"]
		cq.lock.RUnlock()
		require.False(t, hasCh1)

		var got []int64
		for cq.Len() > 0 {
			tk, err := cq.Dequeue()
			require.NoError(t, err)
			got = append(got, tk.GetTaskProto().GetPlanID())
		}
		require.Equal(t, []int64{10, 20, 30}, got)
		assertQueueInvariants(t, cq)
	})
}

func TestCompactionQueue_RemoveByChannel(t *testing.T) {
	t.Run("zero match returns nil", func(t *testing.T) {
		cq := NewCompactionQueue(10, DefaultPrioritizer)
		require.Nil(t, cq.removeByChannel("ch1"))

		require.NoError(t, cq.Enqueue(newTestMixQueueTask(1, "ch1")))
		require.Nil(t, cq.removeByChannel("ch2"))
		require.Equal(t, 1, cq.Len())
		assertQueueInvariants(t, cq)
	})

	t.Run("sparse removal uses heap.Remove and preserves priority order", func(t *testing.T) {
		cq := NewCompactionQueue(100, DefaultPrioritizer)
		// 20 items across 10 channels; removing 2 items from ch3 triggers sparse path (2*4 < 20).
		for i := int64(20); i >= 1; i-- {
			ch := fmt.Sprintf("ch%d", i%10)
			require.NoError(t, cq.Enqueue(newTestMixQueueTask(i, ch)))
		}
		assertQueueInvariants(t, cq)

		removed := cq.removeByChannel("ch3")
		require.Len(t, removed, 2)
		assertQueueInvariants(t, cq)
		require.Equal(t, 18, cq.Len())

		var got []int64
		for cq.Len() > 0 {
			tk, err := cq.Dequeue()
			require.NoError(t, err)
			require.NotEqual(t, "ch3", tk.GetTaskProto().GetChannel())
			got = append(got, tk.GetTaskProto().GetPlanID())
		}
		require.Equal(t, []int64{1, 2, 4, 5, 6, 7, 8, 9, 10, 11, 12, 14, 15, 16, 17, 18, 19, 20}, got)
		assertQueueInvariants(t, cq)
	})

	t.Run("bulk removal compacts in-place and preserves priority order", func(t *testing.T) {
		cq := NewCompactionQueue(20, DefaultPrioritizer)
		// 6 out of 10 items on ch-bulk triggers bulk path (6*4 >= 10).
		for _, spec := range []struct {
			id int64
			ch string
		}{
			{9, "ch-bulk"},
			{2, "ch-keep"},
			{7, "ch-bulk"},
			{4, "ch-keep"},
			{1, "ch-bulk"},
			{8, "ch-keep"},
			{5, "ch-bulk"},
			{3, "ch-bulk"},
			{6, "ch-keep"},
			{0, "ch-bulk"},
		} {
			require.NoError(t, cq.Enqueue(newTestMixQueueTask(spec.id, spec.ch)))
		}
		assertQueueInvariants(t, cq)

		removed := cq.removeByChannel("ch-bulk")
		require.Len(t, removed, 6)
		assertQueueInvariants(t, cq)
		require.Equal(t, 4, cq.Len())

		var got []int64
		for cq.Len() > 0 {
			tk, err := cq.Dequeue()
			require.NoError(t, err)
			got = append(got, tk.GetTaskProto().GetPlanID())
		}
		require.Equal(t, []int64{2, 4, 6, 8}, got)
		assertQueueInvariants(t, cq)
	})

	t.Run("duplicate planID zero on same channel are all removed", func(t *testing.T) {
		cq := NewCompactionQueue(10, DefaultPrioritizer)
		require.NoError(t, cq.Enqueue(newTestMixQueueTask(0, "ch-dup")))
		require.NoError(t, cq.Enqueue(newTestMixQueueTask(0, "ch-dup")))
		require.NoError(t, cq.Enqueue(newTestMixQueueTask(1, "ch-other")))

		removed := cq.removeByChannel("ch-dup")
		require.Len(t, removed, 2)
		require.Equal(t, 1, cq.Len())
		assertQueueInvariants(t, cq)
	})

	t.Run("concurrent enqueue dequeue removeByChannel removeAll race test", func(t *testing.T) {
		cq := NewCompactionQueue(0, DefaultPrioritizer)
		var wg sync.WaitGroup
		wg.Add(4)
		go func() {
			defer wg.Done()
			for i := int64(0); i < 500; i++ {
				_ = cq.Enqueue(newTestMixQueueTask(i, fmt.Sprintf("ch-%d", i%16)))
			}
		}()
		go func() {
			defer wg.Done()
			for i := 0; i < 300; i++ {
				_, _ = cq.Dequeue()
			}
		}()
		go func() {
			defer wg.Done()
			for i := 0; i < 300; i++ {
				_ = cq.removeByChannel(fmt.Sprintf("ch-%d", i%16))
			}
		}()
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				target := fmt.Sprintf("ch-%d", i%16)
				cq.RemoveAll(func(tk ctask.CompactionTask) bool {
					return tk.GetTaskProto().GetChannel() == target
				})
				cq.ForEach(func(ctask.CompactionTask) {})
				_ = cq.Len()
			}
		}()
		wg.Wait()
		assertQueueInvariants(t, cq)
	})
}

func TestCompactionQueue_SelectForSchedulePreservesBucketsAndItemRemoval(t *testing.T) {
	cq := NewCompactionQueue(32, DefaultPrioritizer)
	require.NoError(t, cq.Enqueue(newTestMixQueueTask(1, "ch-keep")))
	require.NoError(t, cq.Enqueue(newTestMixQueueTask(2, "ch-sel")))
	require.NoError(t, cq.Enqueue(newTestMixQueueTask(3, "ch-keep")))
	require.NoError(t, cq.Enqueue(newTestMixQueueTask(4, "ch-defer")))
	assertQueueInvariants(t, cq)

	cq.lock.RLock()
	keepBucketPtrBefore := reflect.ValueOf(cq.itemsByChannel["ch-keep"]).Pointer()
	deferBucketPtrBefore := reflect.ValueOf(cq.itemsByChannel["ch-defer"]).Pointer()
	cq.lock.RUnlock()

	for round := 0; round < 10; round++ {
		selected, deferred := cq.selectForSchedule(func(tk ctask.CompactionTask) scheduleDecision {
			switch tk.GetTaskProto().GetChannel() {
			case "ch-sel":
				return scheduleSelect
			case "ch-defer":
				return scheduleDeferL0
			default:
				return scheduleKeep
			}
		})
		if round == 0 {
			require.Len(t, selected, 1)
			require.Equal(t, int64(2), selected[0].GetTaskProto().GetPlanID())
		} else {
			require.Empty(t, selected)
		}
		require.Len(t, deferred, 1)
		require.Equal(t, int64(4), deferred[0].value.GetTaskProto().GetPlanID())
		assertQueueInvariants(t, cq)

		cq.lock.RLock()
		_, hasSel := cq.itemsByChannel["ch-sel"]
		keepBucketPtrAfter := reflect.ValueOf(cq.itemsByChannel["ch-keep"]).Pointer()
		deferBucketPtrAfter := reflect.ValueOf(cq.itemsByChannel["ch-defer"]).Pointer()
		cq.lock.RUnlock()

		require.False(t, hasSel, "selected channel bucket must be removed once empty")
		require.Equal(t, keepBucketPtrBefore, keepBucketPtrAfter, "excluded channel bucket must not be deleted/reallocated")
		require.Equal(t, deferBucketPtrBefore, deferBucketPtrAfter, "deferred channel bucket must not be deleted/reallocated")

		if round == 9 {
			require.Equal(t, 3, cq.Len())
			require.True(t, cq.removeItem(deferred[0]))
			require.Equal(t, 2, cq.Len())
			require.False(t, cq.removeItem(deferred[0]))
			assertQueueInvariants(t, cq)
		}
	}

	require.Equal(t, 2, cq.Len())
	tk1, err := cq.Dequeue()
	require.NoError(t, err)
	require.Equal(t, int64(1), tk1.GetTaskProto().GetPlanID())
	tk2, err := cq.Dequeue()
	require.NoError(t, err)
	require.Equal(t, int64(3), tk2.GetTaskProto().GetPlanID())
	assertQueueInvariants(t, cq)
}
