package lock

import (
	"context"
	"sync"
	"time"

	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type MetricsLockManager struct {
	rwLocks map[string]*MetricsRWMutex
}

type MetricsRWMutex struct {
	mutex    sync.RWMutex
	lockName string

	// acquireTimeMap is guarded by mapMu rather than mutex: readers hold mutex
	// in shared mode while recording their acquire time, so mutex cannot protect
	// the map. The value is a stack because several readers may lock the same
	// source concurrently, and each of them must be able to pop its own entry.
	mapMu          sync.Mutex
	acquireTimeMap map[string][]time.Time
}

const (
	readLock  = "READ_LOCK"
	writeLock = "WRITE_LOCK"
	hold      = "HOLD"
	acquire   = "ACQUIRE"
)

func (mRWLock *MetricsRWMutex) RLock(source string) {
	if paramtable.Get().CommonCfg.EnableLockMetrics.GetAsBool() {
		before := time.Now()
		mRWLock.mutex.RLock()
		mRWLock.recordAcquire(source)
		logLock(time.Since(before), mRWLock.lockName, source, readLock, acquire)
	} else {
		mRWLock.mutex.RLock()
	}
}

func (mRWLock *MetricsRWMutex) Lock(source string) {
	if paramtable.Get().CommonCfg.EnableLockMetrics.GetAsBool() {
		before := time.Now()
		mRWLock.mutex.Lock()
		mRWLock.recordAcquire(source)
		logLock(time.Since(before), mRWLock.lockName, source, writeLock, acquire)
	} else {
		mRWLock.mutex.Lock()
	}
}

func (mRWLock *MetricsRWMutex) UnLock(source string) {
	mRWLock.logUnlockDuration(source, writeLock)
	// Always release the lock. A missing history entry only means the metrics
	// could not be recorded; returning here would leak the lock forever.
	mRWLock.mutex.Unlock()
}

func (mRWLock *MetricsRWMutex) RUnLock(source string) {
	mRWLock.logUnlockDuration(source, readLock)
	mRWLock.mutex.RUnlock()
}

func (mRWLock *MetricsRWMutex) recordAcquire(source string) {
	mRWLock.mapMu.Lock()
	mRWLock.acquireTimeMap[source] = append(mRWLock.acquireTimeMap[source], time.Now())
	mRWLock.mapMu.Unlock()
}

func (mRWLock *MetricsRWMutex) takeAcquireTime(source string) (time.Time, bool) {
	mRWLock.mapMu.Lock()
	defer mRWLock.mapMu.Unlock()

	times := mRWLock.acquireTimeMap[source]
	if len(times) == 0 {
		return time.Time{}, false
	}
	acquireTime := times[len(times)-1]
	if len(times) == 1 {
		delete(mRWLock.acquireTimeMap, source)
	} else {
		mRWLock.acquireTimeMap[source] = times[:len(times)-1]
	}
	return acquireTime, true
}

func (mRWLock *MetricsRWMutex) logUnlockDuration(source string, lockType string) {
	if !paramtable.Get().CommonCfg.EnableLockMetrics.GetAsBool() {
		return
	}
	acquireTime, ok := mRWLock.takeAcquireTime(source)
	if !ok {
		mlog.Error(context.TODO(), "there's no lock history for the source, there may be some defects in codes",
			mlog.String("source", source))
		return
	}
	logLock(time.Since(acquireTime), mRWLock.lockName, source, lockType, hold)
}

func logLock(duration time.Duration, lockName string, source string, lockType string, opType string) {
	if duration >= paramtable.Get().CommonCfg.LockSlowLogWarnThreshold.GetAsDuration(time.Millisecond) {
		mlog.Warn(context.TODO(), "lock takes too long", mlog.String("lockName", lockName), mlog.String("lockType", lockType),
			mlog.String("source", source), mlog.String("opType", opType),
			mlog.Duration("time_cost", duration))
	} else if duration >= paramtable.Get().CommonCfg.LockSlowLogInfoThreshold.GetAsDuration(time.Millisecond) {
		mlog.Info(context.TODO(), "lock takes too long", mlog.String("lockName", lockName), mlog.String("lockType", lockType),
			mlog.String("source", source), mlog.String("opType", opType),
			mlog.Duration("time_cost", duration))
	}
	metrics.LockCosts.WithLabelValues(lockName, source, lockType, opType).Set(float64(duration.Milliseconds()))
}

// currently, we keep metricsLockManager as a communal gate for metrics lock
// we may use this manager as a centralized statistical site to provide overall cost for locks
func (mlManager *MetricsLockManager) applyRWLock(name string) *MetricsRWMutex {
	return &MetricsRWMutex{
		lockName:       name,
		acquireTimeMap: make(map[string][]time.Time),
	}
}
