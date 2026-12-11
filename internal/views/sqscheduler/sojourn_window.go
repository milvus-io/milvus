// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package sqscheduler

import (
	"context"
	"fmt"
	"time"

	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// queueWaitAdmitShare is the share of a request's queue wait limit that
// sustained queue wait may reach before new initial stages are refused on
// admission. Refusing at half the limit leaves the caller time to fail over
// to another replica while keeping the per-handle queue timer as the 1x
// backstop for already-admitted work.
const queueWaitAdmitShare = 0.5

// queueWaitSustainWindow returns the trailing observation window (RFC 8289
// CoDel interval, queryNode.scheduler.queueWaitSustainWindow) over which queue
// wait must remain continuously above a request's admission threshold before
// new initial stages are refused on admission. A transient burst (e.g. a
// synchronized tsafe release) drains quickly so earlier dispatches inside this
// window still had short waits and admission stays open, whereas a standing
// queue keeps the minimum wait above the threshold for the entire window and
// triggers fast-fail admission refusal. Zero keeps no samples, so admission
// judges by the wait of the oldest queued initial stage alone.
func queueWaitSustainWindow() time.Duration {
	return max(paramtable.Get().QueryNodeCfg.QueueWaitSustainWindow.GetAsDurationByParse(), 0)
}

func isQueueWaitExempt(ctx context.Context) bool {
	// Stage-2 ReQuery retrieves output fields for searches that already passed
	// Stage-1 admission and consumed vector search compute; DeleteQueryLabel
	// preserves delete-by-expression wait semantics. Queue capacity
	// (MaxUnsolvedQueueSize), cancellation, and RPC deadlines still apply.
	switch contextutil.GetQueryLabel(ctx) {
	case metrics.DeleteQueryLabel, metrics.ReQueryLabel:
		return true
	default:
		return false
	}
}

func maxQueueWait(ctx context.Context, now time.Time) time.Duration {
	if isQueueWaitExempt(ctx) {
		return 0
	}
	cfg := &paramtable.Get().QueryNodeCfg
	ratio := cfg.MaxQueueWaitRatio.GetAsFloat()
	if ratio <= 0 {
		return 0
	}
	limit := cfg.MaxQueueWait.GetAsDurationByParse()
	if deadline, ok := ctx.Deadline(); ok {
		remaining := deadline.Sub(now)
		if remaining <= 0 {
			return 0
		}
		byDeadline := time.Duration(float64(remaining) * min(ratio, 1))
		if limit <= 0 || byDeadline < limit {
			return byDeadline
		}
	}
	if limit <= 0 {
		return 0
	}
	return limit
}

func refusedError(maxWait, sustained, window, headWait time.Duration) error {
	cfg := &paramtable.Get().QueryNodeCfg
	return merr.WrapErrTooManyRequests(
		int32(maxWait.Milliseconds()),
		fmt.Sprintf("read tasks have waited at least %s in the queue over the last %s (head task waited %s), more than %g of the %s queue wait limit, limit by %s, %s and %s",
			sustained,
			window,
			headWait,
			queueWaitAdmitShare,
			maxWait,
			cfg.MaxQueueWaitRatio.Key,
			cfg.MaxQueueWait.Key,
			cfg.QueueWaitSustainWindow.Key),
	)
}

type queueWaitSample struct {
	at   time.Time
	wait time.Duration
}

// queueWaitWindow tracks the minimum observed queue wait over the trailing
// interval (now - interval, now] using a monotonic deque. The interval is
// queueWaitSustainWindow, read on every call so that it can be changed at
// runtime; samples evicted under a shorter interval are not brought back. The
// zero value is ready to use. Guarded by SQScheduler.mu.
type queueWaitWindow struct {
	samples []queueWaitSample // non-decreasing wait, non-decreasing at
	head    int
}

func (w *queueWaitWindow) evict(now time.Time, window time.Duration) {
	if w.head >= len(w.samples) {
		return
	}
	cutoff := now.Add(-window)
	for w.head < len(w.samples) && !w.samples[w.head].at.After(cutoff) {
		w.head++
	}
	if w.head == len(w.samples) {
		w.samples = w.samples[:0]
		w.head = 0
		return
	}
	if w.head >= 64 && w.head*2 >= len(w.samples) {
		n := copy(w.samples, w.samples[w.head:])
		w.samples = w.samples[:n]
		w.head = 0
	}
}

func (w *queueWaitWindow) record(at time.Time, wait time.Duration) {
	if wait < 0 {
		wait = 0
	}
	w.evict(at, queueWaitSustainWindow())
	for len(w.samples) > w.head && w.samples[len(w.samples)-1].wait >= wait {
		w.samples = w.samples[:len(w.samples)-1]
	}
	w.samples = append(w.samples, queueWaitSample{at: at, wait: wait})
}

// sustainedWaitFor returns the minimum queue wait observed across
// (now - window, now] combined with headWait, the oldest pending initial
// stage's wait time. When no primary initial dispatch or empty-queue
// observation occurred within the trailing window, headWait is returned
// directly.
func (w *queueWaitWindow) sustainedWaitFor(now time.Time, headWait, window time.Duration) time.Duration {
	if headWait < 0 {
		headWait = 0
	}
	w.evict(now, window)
	if w.head >= len(w.samples) {
		return headWait
	}
	return min(w.samples[w.head].wait, headWait)
}

// initialWaitNode links a pending initial stageRequest into its resource
// class's initialWaitTracker doubly-linked list so cancellations, failures,
// and out-of-order NQ-batch dispatches behind a live head unlink in O(1)
// without retaining completed requests in memory. Guarded by SQScheduler.mu.
type initialWaitNode struct {
	waitPrev   *stageRequest
	waitNext   *stageRequest
	waitQueued bool
}

// initialWaitTracker maintains per-resource-class (CPU or GPU) sustained queue
// wait state for initial (non-continuation) stages under SQScheduler.mu.
// Keeping pending initial stages in an intrusive admission-order doubly-linked
// list lets admission inspect the oldest waiting initial stage in O(1) without
// higher-priority continuation stages masking backlog, while removing canceled
// or dispatched stages behind a live head immediately in O(1).
type initialWaitTracker struct {
	window queueWaitWindow
	first  *stageRequest
	last   *stageRequest
	length int
}

func (t *initialWaitTracker) headRequest() *stageRequest {
	return t.first
}

func (t *initialWaitTracker) push(r *stageRequest, now time.Time) {
	if r.waitQueued {
		return
	}
	if t.first == nil {
		t.window.record(now, 0)
	}
	r.waitPrev = t.last
	r.waitNext = nil
	r.waitQueued = true
	if t.last == nil {
		t.first = r
	} else {
		t.last.waitNext = r
	}
	t.last = r
	t.length++
}

func (t *initialWaitTracker) remove(r *stageRequest) bool {
	if !r.waitQueued {
		return false
	}
	if r.waitPrev == nil {
		t.first = r.waitNext
	} else {
		r.waitPrev.waitNext = r.waitNext
	}
	if r.waitNext == nil {
		t.last = r.waitPrev
	} else {
		r.waitNext.waitPrev = r.waitPrev
	}
	r.waitPrev = nil
	r.waitNext = nil
	r.waitQueued = false
	t.length--
	return true
}
