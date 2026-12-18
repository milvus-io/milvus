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
	"time"

	"github.com/milvus-io/milvus/internal/util/rrcontrol"
)

// Only single-segment, NQ=1 requests participate in the two-member fixture.
// Do not force compatibility, change queue deadlines or edit the member list.
type (
	rrKey    struct{}
	rrMember struct {
		trace    string
		stage    string
		group    *rrGroup
		canceled bool
	}
)

type rrGroup struct {
	id        string
	traces    []string
	events    chan map[string]any
	release   chan struct{}
	remaining int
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
	r.release = func() { rrDrained(r); release() }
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
			rrcontrol.Event("t10", e)
		case <-tick.C:
			if rrcontrol.Exists("t10.release") {
				close(g.release)
				tick.Stop()
			}
		}
	}
}

// Called after the real canBatch decision, before dequeue. Yield to incoming
// work, expiry and cancellation. Never hold up unrelated pending entries.
func rrPauseSelection(s *SQScheduler, members []*stageTask) bool {
	r := members[0].request
	m := rrLookup(r)
	if m == nil || s.queue.len() != len(members) || time.Since(r.enqueued) > 10*time.Second {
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
	g := &rrGroup{id: fmt.Sprintf("%s-%d", m.trace, r.sequence), traces: []string{m.trace, n.trace}, events: make(chan map[string]any, 8), release: make(chan struct{}), remaining: 2}
	m.group, n.group = g, g
	go g.run()
	g.emit("merged", "")
	return true
}

func rrCanceled(r *stageRequest) {
	m := rrLookup(r)
	if m == nil || m.group == nil || m.canceled || r.ctx.Err() != context.Canceled {
		return
	}
	m.canceled = true
	m.group.emit("cancel_arrived", m.trace)
}

func rrDrained(r *stageRequest) {
	m := rrLookup(r)
	if m == nil || m.group == nil {
		return
	}
	defer returnGroupMember(m.group)
	event := "done"
	if r.entries[0].started.IsZero() {
		if !m.canceled {
			return
		}
		event = "pruned"
	}
	m.group.emit(event, m.trace)
}

func returnGroupMember(g *rrGroup) {
	g.remaining--
	if g.remaining == 0 {
		close(g.events)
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
