package lock

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func newTestMetricsRWMutex(t *testing.T) *MetricsRWMutex {
	t.Helper()
	params := paramtable.Get()
	params.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true)))
	params.Save(params.CommonCfg.EnableLockMetrics.Key, "true")
	params.Save(params.CommonCfg.LockSlowLogInfoThreshold.Key, "10")
	params.Save(params.CommonCfg.LockSlowLogWarnThreshold.Key, "10")
	return (&MetricsLockManager{
		rwLocks: make(map[string]*MetricsRWMutex, 0),
	}).applyRWLock("testLock")
}

func TestMetricsLockLock(t *testing.T) {
	testRWLock := newTestMetricsRWMutex(t)
	lockDuration := 10 * time.Millisecond

	wg := sync.WaitGroup{}
	testRWLock.Lock("main_thread")
	wg.Add(1)
	go func() {
		defer wg.Done()
		before := time.Now()
		testRWLock.Lock("sub_thread")
		lkDuration := time.Since(before)
		assert.True(t, lkDuration >= lockDuration)
		testRWLock.UnLock("sub_thread")
	}()
	time.Sleep(lockDuration)
	testRWLock.UnLock("main_thread")
	wg.Wait()
}

func TestMetricsLockRLock(t *testing.T) {
	testRWLock := newTestMetricsRWMutex(t)
	lockDuration := 10 * time.Millisecond

	wg := sync.WaitGroup{}
	testRWLock.RLock("main_thread")
	wg.Add(1)
	go func() {
		defer wg.Done()
		before := time.Now()
		testRWLock.Lock("sub_thread")
		lkDuration := time.Since(before)
		assert.True(t, lkDuration >= lockDuration)
		testRWLock.UnLock("sub_thread")
	}()
	time.Sleep(lockDuration)
	testRWLock.RUnLock("main_thread")
	wg.Wait()

	// The read lock must be fully released, otherwise this writer blocks.
	testRWLock.Lock("after_readers")
	testRWLock.UnLock("after_readers")
}

func TestMetricsLockConcurrentSameSourceReaders(t *testing.T) {
	testRWLock := newTestMetricsRWMutex(t)
	const readers = 32

	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < readers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			testRWLock.RLock("same_source")
			time.Sleep(time.Millisecond)
			testRWLock.RUnLock("same_source")
		}()
	}
	close(start)

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("concurrent readers with the same source deadlocked")
	}

	// Every RLock must have been matched by an RUnlock, otherwise this blocks.
	testRWLock.Lock("writer")
	testRWLock.UnLock("writer")
}

func TestMetricsLockUnlockUnknownSourceStillReleases(t *testing.T) {
	testRWLock := newTestMetricsRWMutex(t)

	testRWLock.RLock("real_source")
	testRWLock.RUnLock("unknown_source")

	done := make(chan struct{})
	go func() {
		testRWLock.Lock("writer")
		testRWLock.UnLock("writer")
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("a mismatched source leaked the read lock")
	}
}
