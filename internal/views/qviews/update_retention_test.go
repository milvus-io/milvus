package qviews

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestUpdateGCSharedInterval(t *testing.T) {
	var gc UpdateGCScheduler
	now := time.Now()
	var accepted atomic.Int64
	pending := make(chan func(), 100)
	offer := func() {
		if gc.trySchedule(now, func() {}, func(task func()) bool {
			pending <- task
			return true
		}) {
			accepted.Add(1)
		}
	}
	var group sync.WaitGroup
	for i := 0; i < 100; i++ {
		group.Go(offer)
	}
	group.Wait()
	require.EqualValues(t, 1, accepted.Load())
	(<-pending)()
	now = now.Add(299 * time.Second)
	offer()
	require.Empty(t, pending)
	now = now.Add(time.Second)
	offer()
	require.EqualValues(t, 2, accepted.Load())
	(<-pending)()
}

func TestUpdateGCSlowWorker(t *testing.T) {
	var gc UpdateGCScheduler
	now := time.Now()
	var pending func()
	submit := func(task func()) bool { pending = task; return true }
	run := func() {}
	require.True(t, gc.trySchedule(now, run, submit))
	now = now.Add(10 * time.Minute)
	require.False(t, gc.trySchedule(now, run, submit))
	pending()
	require.True(t, gc.trySchedule(now, run, submit))
	pending()
}

func TestUpdateGCSubmissionRejected(t *testing.T) {
	var gc UpdateGCScheduler
	now := time.Now()
	require.False(t, gc.trySchedule(now, func() {}, func(func()) bool { return false }))
	require.False(t, gc.TryScheduleGC(now, func() { t.Error("submission must back off") }))
	ran := make(chan struct{})
	require.True(t, gc.TryScheduleGC(now.Add(time.Second), func() { close(ran) }))
	select {
	case <-ran:
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not run")
	}
}
