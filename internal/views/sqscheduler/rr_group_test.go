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
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestRRQueuedMemberTermination(t *testing.T) {
	for _, tc := range []struct {
		name           string
		callerCanceled bool
		wantErr        error
		wantEvents     []string
	}{
		{"queue budget exhausted", false, merr.ErrServiceTooManyRequests, nil},
		{"caller canceled", true, context.Canceled, []string{"cancel_arrived", "pruned"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(context.Background())
			defer cancel(nil)
			now := time.Now()
			run := &handleExecution{
				remaining:    1,
				waitingSince: now,
				done:         make(chan struct{}),
				stopCancel:   func() bool { return true },
			}
			h := &SQHandle{
				scheduler:    &SQScheduler{queue: newHandlePendingQueue(), metrics: metrics.QueryNodeSQScheduler},
				ctx:          ctx,
				cancel:       cancel,
				run:          run,
				queueExpires: now.Add(time.Second),
			}
			group := &rrGroup{traces: []string{"leader", "follower"}, events: make(chan map[string]any, 4)}
			group.remaining.Store(1)
			member := rrMember{group: group, trace: "follower", drained: make(chan struct{})}

			if tc.callerCanceled {
				cancel(context.Canceled)
				h.checkExpiredLocked(now)
			} else {
				h.checkExpiredLocked(h.queueExpires)
			}
			// Both paths cancel the handle context. Only the terminal cause distinguishes them.
			require.ErrorIs(t, ctx.Err(), context.Canceled)
			require.ErrorIs(t, run.err, tc.wantErr)
			close(member.drained)
			member.observe(&stageTask{}, run)

			var events []string
			for event := range group.events {
				events = append(events, event["event"].(string))
			}
			require.Equal(t, tc.wantEvents, events)
		})
	}
}
