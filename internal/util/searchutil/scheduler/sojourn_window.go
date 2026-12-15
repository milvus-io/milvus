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

package scheduler

import (
	"time"

	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// queueWaitSustainWindow returns the trailing observation window (RFC 8289
// CoDel interval, queryNode.scheduler.queueWaitSustainWindow) over which queue
// wait must remain continuously above a task's admission threshold before the
// scheduler refuses incoming reads. A transient burst (e.g. a synchronized
// tsafe release) drains quickly so earlier tasks inside this window still had
// short waits and admission stays open, whereas a standing queue or stalled
// worker keeps the minimum wait above the threshold for the entire window and
// triggers fast-fail admission refusal. Zero keeps no samples, so admission
// judges by the wait of the task at the head of the queue alone.
func queueWaitSustainWindow() time.Duration {
	return max(paramtable.Get().QueryNodeCfg.QueueWaitSustainWindow.GetAsDurationByParse(), 0)
}

type queueWaitSample struct {
	at   time.Time
	wait time.Duration
}

// queueWaitWindow tracks the minimum observed queue wait over the trailing
// interval (now - interval, now] using a monotonic deque. The interval is
// queueWaitSustainWindow, read on every call so that it can be changed at
// runtime; samples evicted under a shorter interval are not brought back. The
// zero value is ready to use. Owned by the single schedule goroutine; not safe
// for concurrent use.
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
// (now - window, now] combined with headWait, the current head task's wait
// time. When no dispatch or empty-queue observation occurred within the
// trailing window, the worker has not made fast progress and headWait is
// returned directly.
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

func (w *queueWaitWindow) sustainedWait(now time.Time, headWait time.Duration) time.Duration {
	return w.sustainedWaitFor(now, headWait, queueWaitSustainWindow())
}
