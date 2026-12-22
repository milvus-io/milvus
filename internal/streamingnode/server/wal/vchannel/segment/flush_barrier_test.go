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

package segment

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
)

func TestFlushBarrierEnsureGrowingSegment(t *testing.T) {
	for _, tc := range []struct {
		name, channel string
		tick          uint64
		delayed       bool
	}{
		{"before", "v1", 99, false},
		{"at", "v1", 100, false},
		{"after", "v1", 101, true},
		{"other", "v2", 101, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := &moduleapi.FlushBarrier{}
			b.BlockAfter("v1", 1, 100)
			s := newObserveTestSegment(0)
			s.vchannel = tc.channel
			s.runtime.FlushBarrier = b
			s.lifecycle = &testSegmentLifecycle{}
			task := s.newEnsureGrowingSegmentTaskLocked(tc.tick)
			if tc.delayed {
				require.ErrorIs(t, task.Execute(t.Context()), nodescheduler.ErrDelay)
				require.False(t, task.Done())
				require.Len(t, s.pendingTasks, 1)
				b.Release("v1", 1)
			}
			require.NoError(t, task.Execute(t.Context()))
			require.True(t, task.Done())
			require.Empty(t, s.pendingTasks)
		})
	}
}

func TestFlushBarrierL1PackAndFinalCommit(t *testing.T) {
	b := &moduleapi.FlushBarrier{}
	b.BlockAfter("v1", 1, 100)
	for _, tc := range []struct {
		name, channel         string
		commitTick, flushTick uint64
		global, delayed       bool
	}{
		{"before", "v1", 99, 99, false, false},
		{"at", "v1", 100, 100, false, false},
		{"after", "v1", 101, 101, false, true},
		{"other", "v2", 101, 101, false, false},
		{"global first", "v1", 101, 101, true, true},
		{"global other", "v2", 101, 101, true, true},
		{"commit after", "v1", 101, 100, false, true},
		{"flush after", "v1", 100, 101, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.global {
				b.BlockPChannelAfter(2, 100)
				defer b.ReleasePChannel(2)
			}
			s := newObserveTestSegment(0)
			s.vchannel = tc.channel
			s.runtime.FlushBarrier = b
			s.lifecycle = &testSegmentLifecycle{}
			pack := &flushL1BufferTask{segmentTaskBase: segmentTaskBase{segment: s}, timetick: tc.flushTick}
			s.pendingTasks = append(s.pendingTasks, pack)
			if tc.flushTick > 100 && tc.delayed {
				require.ErrorIs(t, pack.Execute(t.Context()), nodescheduler.ErrDelay)
				require.False(t, pack.Done())
			} else {
				require.NoError(t, pack.Execute(t.Context()))
				require.True(t, pack.Done())
			}
			commit := s.newCommitL1SegmentTaskWithFlushTimeTickLocked(tc.commitTick, tc.flushTick)
			if tc.delayed {
				require.ErrorIs(t, commit.Execute(t.Context()), nodescheduler.ErrDelay)
				require.False(t, commit.Done())
			} else {
				require.NoError(t, commit.Execute(t.Context()))
				require.True(t, commit.Done())
			}
		})
	}
}
