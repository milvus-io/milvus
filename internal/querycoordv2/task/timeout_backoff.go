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

package task

// Task timeout ladder.
//
// A channel watch or segment load that outlives its first-attempt timeout
// (queryCoord.channelTaskTimeout / queryCoord.segmentTaskTimeout) is canceled
// and retried from scratch. Without escalation, an operation whose legitimate
// duration exceeds that budget (e.g. a channel with many fragmented growing
// segments or an oversized sealed segment) livelocks forever.
//
// When a task ends on DeadlineExceeded, the scheduler records its key —
// (channel, nodeID) for channel watch or segmentID for segment load — and
// upgrades the next attempt's timeout to channelTaskRetryTimeout /
// segmentTaskRetryTimeout (never below the task's base timeout). A successful
// completion immediately clears the key; unvisited entries expire after
// timeoutBackoffTTL. Setting the retry timeout to 0 disables escalation.

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus/pkg/v2/log"
	"github.com/milvus-io/milvus/pkg/v2/util/merr"
	"github.com/milvus-io/milvus/pkg/v2/util/paramtable"
)

const (
	timeoutBackoffTTL         = 30 * time.Minute
	timeoutBackoffPruneCutoff = 100_000
)

// timeoutLadder remembers which keys last failed or were canceled on their
// execution deadline.
type timeoutLadder struct {
	mu  sync.Mutex
	m   map[string]time.Time // key -> time of the last deadline failure
	now func() time.Time
}

func newTimeoutLadder() *timeoutLadder {
	return &timeoutLadder{
		m:   make(map[string]time.Time),
		now: time.Now,
	}
}

func (l *timeoutLadder) currentTime() time.Time {
	if l.now != nil {
		return l.now()
	}
	return time.Now()
}

// deadlineExceeded reports whether an error came from a deadline expiration:
//   - a Go context.DeadlineExceeded (raw or wrapped)
//   - a Milvus RPC Status decoded via merr.Error with merr.TimeoutCode
//   - a gRPC status error (raw or wrapped via merr/errors) with codes.DeadlineExceeded
func deadlineExceeded(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	if merr.Code(err) == merr.TimeoutCode {
		return true
	}
	var grpcStatus interface{ GRPCStatus() *status.Status }
	return errors.As(err, &grpcStatus) && grpcStatus.GRPCStatus().Code() == codes.DeadlineExceeded
}

// taskTimedOut reports whether a finished task ended because its deadline
// expired, checking both the recorded task error and the task context error
// (the latter catches RPCs that returned context.Canceled after the local
// step deadline had already fired).
func taskTimedOut(t Task) bool {
	return deadlineExceeded(t.Err()) || errors.Is(t.Context().Err(), context.DeadlineExceeded)
}

// note records how a task for key ended: a success clears it, a deadline
// failure/cancellation marks it, and any other outcome leaves it unchanged.
func (l *timeoutLadder) note(key string, st Status, timedOut bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	switch {
	case st == TaskStatusSucceeded:
		delete(l.m, key)
	case (st == TaskStatusFailed || st == TaskStatusCanceled) && timedOut:
		now := l.currentTime()
		if l.m == nil {
			l.m = make(map[string]time.Time)
		}
		l.m[key] = now
		if len(l.m) > timeoutBackoffPruneCutoff {
			for k, at := range l.m {
				if now.Sub(at) > timeoutBackoffTTL {
					delete(l.m, k)
				}
			}
		}
	}
}

// timeout returns the timeout for the next attempt of key: base on a first
// attempt or after TTL expiry, max(base, retry) after a deadline failure.
// Non-positive base (disabled timeout) or retry (disabled escalation) returns base.
func (l *timeoutLadder) timeout(key string, base, retry time.Duration) time.Duration {
	if base <= 0 || retry <= 0 {
		return base
	}
	l.mu.Lock()
	at, ok := l.m[key]
	if ok && l.currentTime().Sub(at) > timeoutBackoffTTL {
		delete(l.m, key)
		ok = false
	}
	l.mu.Unlock()
	if !ok {
		return base
	}
	if retry > base {
		return retry
	}
	return base
}

func segmentTaskKey(segmentID int64) string {
	return fmt.Sprint(segmentID)
}

func channelTaskKey(channel string, nodeID int64) string {
	return fmt.Sprintf("%s/%d", channel, nodeID)
}

func hasNonReduceAction(actions []Action) bool {
	for _, action := range actions {
		if action.Type() != ActionTypeReduce {
			return true
		}
	}
	return false
}

func channelGrowNodes(actions []Action) []int64 {
	var nodes []int64
	for _, action := range actions {
		if action.Type() == ActionTypeGrow {
			nodes = append(nodes, action.Node())
		}
	}
	return nodes
}

// applyRetryTimeout upgrades task.timeout before the task enters the wait
// queue if a recent attempt for the same target ended on DeadlineExceeded.
func (scheduler *taskScheduler) applyRetryTimeout(t Task) {
	switch typed := t.(type) {
	case *SegmentTask:
		if !hasNonReduceAction(typed.Actions()) {
			return
		}
		base := typed.Timeout()
		retry := paramtable.Get().QueryCoordCfg.SegmentTaskRetryTimeout.GetAsDuration(time.Millisecond)
		effective := scheduler.segmentTimeouts.timeout(segmentTaskKey(typed.SegmentID()), base, retry)
		if effective != base {
			typed.SetTimeout(effective)
			log.Ctx(typed.Context()).Info("escalated segment task timeout after previous deadline exceeded",
				zap.Int64("taskID", typed.ID()),
				zap.Int64("segmentID", typed.SegmentID()),
				zap.Duration("baseTimeout", base),
				zap.Duration("retryTimeout", effective),
			)
		}

	case *ChannelTask:
		nodes := channelGrowNodes(typed.Actions())
		if len(nodes) == 0 {
			return
		}
		base := typed.Timeout()
		retry := paramtable.Get().QueryCoordCfg.ChannelTaskRetryTimeout.GetAsDuration(time.Millisecond)
		effective := base
		for _, nodeID := range nodes {
			if candidate := scheduler.channelTimeouts.timeout(channelTaskKey(typed.Channel(), nodeID), base, retry); candidate > effective {
				effective = candidate
			}
		}
		if effective != base {
			typed.SetTimeout(effective)
			log.Ctx(typed.Context()).Info("escalated channel task timeout after previous deadline exceeded",
				zap.Int64("taskID", typed.ID()),
				zap.String("channel", typed.Channel()),
				zap.Int64s("nodes", nodes),
				zap.Duration("baseTimeout", base),
				zap.Duration("retryTimeout", effective),
			)
		}
	}
}

// noteTaskDone updates the timeout ladder from a retiring task's outcome.
// For multi-step move tasks, only a timeout during a grow/load step escalates
// the ladder; a timeout during the trailing reduce step does not.
func (scheduler *taskScheduler) noteTaskDone(t Task) {
	st := t.Status()
	if st != TaskStatusSucceeded && st != TaskStatusFailed && st != TaskStatusCanceled {
		return
	}
	timedOut := st != TaskStatusSucceeded && taskTimedOut(t)
	actions := t.Actions()
	step := t.Step()

	switch typed := t.(type) {
	case *SegmentTask:
		if !hasNonReduceAction(actions) {
			return
		}
		if st == TaskStatusSucceeded {
			scheduler.segmentTimeouts.note(segmentTaskKey(typed.SegmentID()), st, false)
			return
		}
		if timedOut && step < len(actions) && actions[step].Type() != ActionTypeReduce {
			scheduler.segmentTimeouts.note(segmentTaskKey(typed.SegmentID()), st, true)
		}

	case *ChannelTask:
		if st == TaskStatusSucceeded {
			for _, nodeID := range channelGrowNodes(actions) {
				scheduler.channelTimeouts.note(channelTaskKey(typed.Channel(), nodeID), st, false)
			}
			return
		}
		if timedOut && step < len(actions) && actions[step].Type() == ActionTypeGrow {
			scheduler.channelTimeouts.note(channelTaskKey(typed.Channel(), actions[step].Node()), st, true)
		}
	}
}
