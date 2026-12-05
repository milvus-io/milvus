package lock

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func initTestParams(t *testing.T) {
	base := paramtable.NewBaseTable(paramtable.SkipRemote(true))
	base.Save("localStorage.path", t.TempDir())
	paramtable.InitWithBaseTable(base)
}

func TestMetricsLockLock(t *testing.T) {
	initTestParams(t)
	params := paramtable.Get()
	lManager := &MetricsLockManager{
		rwLocks: make(map[string]*MetricsRWMutex, 0),
	}
	params.Save(params.CommonCfg.EnableLockMetrics.Key, "true")
	params.Save(params.CommonCfg.LockSlowLogInfoThreshold.Key, "10")
	lName := "testLock"
	lockDuration := 10 * time.Millisecond

	testRWLock := lManager.applyRWLock(lName)
	wg := sync.WaitGroup{}
	testRWLock.Lock("main_thread")
	wg.Add(1)
	go func() {
		defer wg.Done()
		before := time.Now()
		testRWLock.Lock("sub_thread")
		lkDuration := time.Since(before)
		assert.True(t, lkDuration >= lockDuration)
		testRWLock.UnLock("sub_threadXX")
		testRWLock.UnLock("sub_thread")
	}()
	time.Sleep(lockDuration)
	testRWLock.UnLock("main_thread")
	wg.Wait()
}

func TestMetricsLockRLock(t *testing.T) {
	initTestParams(t)
	params := paramtable.Get()
	lManager := &MetricsLockManager{
		rwLocks: make(map[string]*MetricsRWMutex, 0),
	}
	params.Save(params.CommonCfg.EnableLockMetrics.Key, "true")
	params.Save(params.CommonCfg.LockSlowLogWarnThreshold.Key, "10")
	lName := "testLock"
	lockDuration := 10 * time.Millisecond

	testRWLock := lManager.applyRWLock(lName)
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
	assert.Equal(t, 1, len(testRWLock.acquireTimeMap))
	testRWLock.RUnLock("main_threadXXX")
	assert.Equal(t, 1, len(testRWLock.acquireTimeMap))
	testRWLock.RUnLock("main_thread")
	wg.Wait()
	assert.Equal(t, 0, len(testRWLock.acquireTimeMap))
}

func TestMetricsRWMutexSameSourceDeadlock(t *testing.T) {
	initTestParams(t)
	params := paramtable.Get()
	params.Save(params.CommonCfg.EnableLockMetrics.Key, "true")

	lManager := &MetricsLockManager{
		rwLocks: make(map[string]*MetricsRWMutex, 0),
	}
	m := lManager.applyRWLock("repro_meta_lock")

	m.RLock("query_handler")
	m.RLock("query_handler")
	m.RUnLock("query_handler") // deletes acquireTimeMap["query_handler"] and calls RUnlock() once
	m.RUnLock("query_handler") // !ok -> returns early WITHOUT calling RUnlock()!

	acquired := make(chan struct{})
	go func() {
		m.Lock("writer")
		close(acquired)
		m.UnLock("writer")
	}()

	select {
	case <-acquired:
		t.Log("writer acquired lock normally")
	case <-time.After(300 * time.Millisecond):
		t.Fatal("writer deadlocked permanently due to leaked RLock")
	}
}

func TestMetricsRWMutexConcurrentRLockRace(t *testing.T) {
	initTestParams(t)
	params := paramtable.Get()
	params.Save(params.CommonCfg.EnableLockMetrics.Key, "true")

	lManager := &MetricsLockManager{
		rwLocks: make(map[string]*MetricsRWMutex, 0),
	}
	m := lManager.applyRWLock("repro_race_lock")

	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			src := "reader_a"
			if id%2 == 1 {
				src = "reader_b"
			}
			for i := 0; i < 100; i++ {
				m.RLock(src)
				m.RUnLock(src)
			}
		}(g)
	}
	wg.Wait()
}
