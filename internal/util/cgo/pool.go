package cgo

import (
	"runtime"
	"sync"
	"time"

	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

var caller *cgoCaller

func initCaller(nodeID string) {
	caller = &cgoCaller{
		available: sync.NewCond(&sync.Mutex{}),
		limit:     paramtable.Get().QueryNodeCfg.SearchPoolSize.GetAsInt(),
		nodeID:    nodeID,
	}
}

// getCGOCaller returns the cgoCaller instance.
func getCGOCaller() *cgoCaller {
	return caller
}

// cgoCaller is a limiter to restrict the number of concurrent cgo calls.
type cgoCaller struct {
	available     *sync.Cond // guards active and limit
	active, limit int
	nodeID        string
}

func (c *cgoCaller) resize(limit int) {
	c.available.L.Lock()
	if limit > c.limit {
		c.available.Broadcast()
	}
	c.limit = limit
	c.available.L.Unlock()
}

// Existing calls finish when the limit shrinks. Cleanup calls must also be able
// to enter CGO after their request context expires.
func (c *cgoCaller) call(name string, work func()) {
	start := time.Now()
	c.available.L.Lock()
	for c.active >= c.limit {
		c.available.Wait()
	}
	c.active++
	c.available.L.Unlock()
	queueTime := time.Since(start)
	metrics.CGOQueueDuration.WithLabelValues(c.nodeID).Observe(queueTime.Seconds())

	runtime.LockOSThread()
	defer func() {
		runtime.UnlockOSThread()
		c.available.L.Lock()
		c.active--
		if c.active < c.limit {
			c.available.Signal()
		}
		c.available.L.Unlock()

		metrics.RunningCgoCallTotal.WithLabelValues(c.nodeID).Dec()
		total := time.Since(start) - queueTime
		metrics.CGODuration.WithLabelValues(c.nodeID, name).Observe(total.Seconds())
	}()
	metrics.RunningCgoCallTotal.WithLabelValues(c.nodeID).Inc()
	work()
}
