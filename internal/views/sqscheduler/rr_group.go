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

package sqscheduler

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/milvus-io/milvus/internal/util/rrcontrol"
)

// Only single-segment, NQ=1 requests participate in the two-member fixture.
// Do not force compatibility, change queue deadlines or edit the member list.
type (
	rrKey    struct{}
	rrMember struct {
		trace   string
		stage   string
		group   *rrGroup
		drained chan struct{}
	}
)

type rrGroup struct {
	id        string
	traces    []string
	events    chan map[string]any
	release   chan struct{}
	remaining atomic.Int32
}

func rrWatch(r *stageRequest) {
	req := r.search.req.GetReq()
	if req.GetNq() != 1 || len(r.entries) != 1 {
		return
	}
	cfg, ok := rrcontrol.Match("t10", req.GetCollectionID())
	if !ok || (cfg.Stage != "queued" && cfg.Stage != "executing") || rrcontrol.Exists("t10.release") {
		return
	}
	trace := rrcontrol.Trace(r.ctx)
	if trace == "00000000000000000000000000000000" {
		return
	}
	r.ctx = context.WithValue(r.ctx, rrKey{}, &rrMember{trace: trace, stage: cfg.Stage})
	release := r.release
	r.release = func() {
		if m := rrLookup(r); m != nil && m.group != nil {
			close(m.drained)
		}
		release()
	}
}

func rrLookup(r *stageRequest) *rrMember {
	m, _ := r.ctx.Value(rrKey{}).(*rrMember)
	return m
}

// At most six events per two-member group. All filesystem I/O runs outside
// scheduler.mu. Only the scheduler can retire a member.
func (g *rrGroup) emit(event, trace string) {
	g.events <- map[string]any{"event": event, "group_id": g.id, "traces": g.traces, "leader_trace": g.traces[0], "trace": trace}
}

func (g *rrGroup) run() {
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case e, ok := <-g.events:
			if !ok {
				return
			}
			rrcontrol.LogEvent("t10", e)
		case <-tick.C:
			if rrcontrol.Exists("t10.release") {
				close(g.release)
				tick.Stop()
			}
		}
	}
}

// A group that already published merged must not gain a third member,
// including when Poll selects an unrelated scan as its primary.
func rrGroupOf(r *stageRequest) *rrGroup {
	if r.search != nil {
		if m := rrLookup(r); m != nil {
			return m.group
		}
	}
	return nil
}

// Called under scheduler.mu only while a fixture is paused. Keep the
// original queue intact so deadline checks and cancellation still work.
func rrOtherHead(s *SQScheduler) *stageTask {
	var next *stageTask
	for h := range s.handles {
		e := h.pendingLocked()
		if e == nil || rrGroupOf(e.request) != nil {
			continue
		}
		if next == nil || h.rank < next.request.owner.rank {
			next = e
		}
	}
	return next
}

// Called after the real canBatch decision, before dequeue.
func rrPauseSelection(s *SQScheduler, members []*stageTask) bool {
	r := members[0].request
	m := rrLookup(r)
	if m == nil || time.Since(r.enqueued) > 10*time.Second {
		return false
	}
	if m.group != nil {
		select {
		case <-m.group.release:
			return false
		default:
			return true
		}
	}
	// Queue depth only controls initial admission, never an armed pair.
	if s.queue.len() != len(members) {
		return false
	}
	if len(members) == 1 {
		return time.Since(r.enqueued) < 250*time.Millisecond
	}
	if len(members) != 2 {
		return false
	}
	n := rrLookup(members[1].request)
	if n == nil || n.group != nil || n.trace == m.trace || m.stage != n.stage {
		return false
	}
	g := &rrGroup{
		id:      fmt.Sprintf("%s-%d", m.trace, r.owner.rank),
		traces:  []string{m.trace, n.trace},
		events:  make(chan map[string]any, 8),
		release: make(chan struct{}),
	}
	g.remaining.Store(2)
	g.emit("merged", "")
	go g.run()
	for _, e := range members {
		member := rrLookup(e.request)
		member.group = g
		member.drained = make(chan struct{})
		go member.observe(e, e.request.owner.run)
	}
	return true
}

// The handle publishes its terminal result before releasing physical inputs.
// Close also cancels successful contexts, so checking ctx.Err alone would
// mislabel the survivor. The release hook follows the branch through Poll.
func (m *rrMember) observe(e *stageTask, run *handleExecution) {
	<-run.done
	canceled := run.err != nil && queueOutcome(run.err) == "canceled"
	if canceled {
		m.group.emit("cancel_arrived", m.trace)
	}
	<-m.drained
	if !e.started.IsZero() {
		m.group.emit("done", m.trace)
	} else if canceled {
		m.group.emit("pruned", m.trace)
	}
	if m.group.remaining.Add(-1) == 0 {
		close(m.group.events)
	}
}

func rrExecute(ctx context.Context, members []*stageTask) error {
	if len(members) != 2 {
		return nil
	}
	m, n := rrLookup(members[0].request), rrLookup(members[1].request)
	if m == nil || n == nil || m.group == nil || m.group != n.group || m.stage != "executing" {
		return nil
	}
	m.group.emit("executing", "")
	return rrcontrol.Wait(ctx, "t10.finish")
}
