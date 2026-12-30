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

package pkindex

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestPickFlushesPerIndexTriggers(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	pendingIdx := &Index{}
	explicitIdx := &Index{}
	sizedIdx := &Index{}
	activeL0Idx := &Index{}
	smallIdx := &Index{}
	notCoveredIdx := &Index{}

	params := Params{
		ActiveBytes:      100,
		MaxActiveL0Files: 12,
		TailBytes:        math.MaxUint64,
		SoftWatermark:    math.MaxUint64,
	}
	state := flushPolicyState{
		lastObserved: 50,
		candidates: []flushCandidate{
			{idx: pendingIdx, runnable: true, hasPending: true},
			{idx: explicitIdx, runnable: true, dirty: true, lastCommitted: 20, requestedFlushTT: 50},
			{idx: notCoveredIdx, runnable: true, dirty: true, lastCommitted: 20, requestedFlushTT: 60},
			{idx: sizedIdx, runnable: true, dirty: true, activeBytes: 100, activeL0Files: 20},
			{idx: activeL0Idx, runnable: true, dirty: true, activeBytes: 10, activeL0Files: 12},
			{idx: smallIdx, runnable: true, dirty: true, activeBytes: 99, activeL0Files: 11},
		},
	}

	out, next := pickFlushes(state, params, now)
	assert.Equal(t, []flushPick{
		{idx: pendingIdx, trigger: flushTriggerPending},
		{idx: explicitIdx, trigger: flushTriggerExplicit},
		{idx: sizedIdx, trigger: flushTriggerSize},
		{idx: activeL0Idx, trigger: flushTriggerActiveL0},
	}, out)
	assert.True(t, next.IsZero())
}

func TestPickFlushesActiveL0TriggerGuards(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	idx := &Index{}

	t.Run("non-positive MaxActiveL0Files disables trigger", func(t *testing.T) {
		for _, limit := range []int{0, -1} {
			params := Params{
				ActiveBytes:      math.MaxUint64,
				MaxActiveL0Files: limit,
				TailBytes:        math.MaxUint64,
				SoftWatermark:    math.MaxUint64,
			}
			state := flushPolicyState{
				candidates: []flushCandidate{
					{idx: idx, runnable: true, dirty: true, activeL0Files: 100},
				},
			}
			out, _ := pickFlushes(state, params, now)
			assert.Empty(t, out)
		}
	})

	t.Run("clean index does not trigger active_l0", func(t *testing.T) {
		params := Params{
			ActiveBytes:      math.MaxUint64,
			MaxActiveL0Files: 4,
			TailBytes:        math.MaxUint64,
			SoftWatermark:    math.MaxUint64,
		}
		state := flushPolicyState{
			candidates: []flushCandidate{
				{idx: idx, runnable: true, dirty: false, activeL0Files: 10},
			},
		}
		out, _ := pickFlushes(state, params, now)
		assert.Empty(t, out)
	})

	t.Run("active_l0 beats WAL-bound triggers without duplication", func(t *testing.T) {
		params := Params{
			ActiveBytes:      math.MaxUint64,
			MaxActiveL0Files: 4,
			TailBytes:        10,
			SoftWatermark:    20,
			StallTimeout:     time.Minute,
		}
		state := flushPolicyState{
			tail:                WALTailSnapshot{Bytes: 100, CompletedTimeTick: 100},
			holdsCheckpointBack: true,
			stalledFor:          10 * time.Minute,
			candidates: []flushCandidate{
				{idx: idx, runnable: true, dirty: true, lastCommitted: 10, activeL0Files: 4},
			},
		}
		out, _ := pickFlushes(state, params, now)
		assert.Equal(t, []flushPick{{idx: idx, trigger: flushTriggerActiveL0}}, out)
	})
}

func TestPickFlushesBackoffReturnsEarliestNext(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	laterIdx := &Index{}
	soonerIdx := &Index{}
	stoppedIdx := &Index{}

	params := Params{
		ActiveBytes:   1,
		TailBytes:     math.MaxUint64,
		SoftWatermark: math.MaxUint64,
	}
	state := flushPolicyState{
		candidates: []flushCandidate{
			{idx: laterIdx, runnable: true, retryAt: now.Add(10 * time.Second), dirty: true, activeBytes: 10},
			{idx: soonerIdx, runnable: true, retryAt: now.Add(3 * time.Second), dirty: true, activeBytes: 10},
			// not runnable (e.g. stopped/running/!Ready): its retryAt must not schedule a wake
			{idx: stoppedIdx, runnable: false, retryAt: now.Add(time.Second), dirty: true, activeBytes: 10},
		},
	}

	out, next := pickFlushes(state, params, now)
	assert.Empty(t, out)
	assert.Equal(t, now.Add(3*time.Second), next)
}

func TestPickFlushesWALBoundTriggers(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	oldestIdx := &Index{}
	youngerIdx := &Index{}
	params := Params{
		ActiveBytes:   math.MaxUint64,
		TailBytes:     100,
		SoftWatermark: 200,
		StallTimeout:  10 * time.Minute,
	}

	t.Run("oldest blocked prevents younger pick", func(t *testing.T) {
		state := flushPolicyState{
			tail:                WALTailSnapshot{Bytes: 150, CompletedTimeTick: 100},
			holdsCheckpointBack: true,
			stalledFor:          15 * time.Minute,
			candidates: []flushCandidate{
				{idx: oldestIdx, runnable: false, dirty: true, lastCommitted: 10},
				{idx: youngerIdx, runnable: true, dirty: true, lastCommitted: 20},
			},
		}
		out, _ := pickFlushes(state, params, now)
		assert.Empty(t, out)
	})

	t.Run("tail takes precedence over stall without marking stalled", func(t *testing.T) {
		state := flushPolicyState{
			tail:                WALTailSnapshot{Bytes: 100, CompletedTimeTick: 100},
			holdsCheckpointBack: true,
			stalledFor:          15 * time.Minute,
			candidates: []flushCandidate{
				{idx: youngerIdx, runnable: true, dirty: true, lastCommitted: 20},
				{idx: oldestIdx, runnable: true, dirty: true, lastCommitted: 10},
			},
		}
		out, _ := pickFlushes(state, params, now)
		assert.Equal(t, []flushPick{{idx: oldestIdx, trigger: flushTriggerTail}}, out)
	})

	t.Run("stall fires when tail below thresholds and holding checkpoint back", func(t *testing.T) {
		state := flushPolicyState{
			tail:                WALTailSnapshot{Bytes: 50, CompletedTimeTick: 100},
			holdsCheckpointBack: true,
			stalledFor:          10 * time.Minute,
			candidates: []flushCandidate{
				{idx: oldestIdx, runnable: true, dirty: true, lastCommitted: 10},
			},
		}
		out, _ := pickFlushes(state, params, now)
		assert.Equal(t, []flushPick{{idx: oldestIdx, trigger: flushTriggerStall}}, out)
	})

	t.Run("not holding checkpoint back suppresses tail and stall", func(t *testing.T) {
		state := flushPolicyState{
			tail:                WALTailSnapshot{Bytes: 500, CompletedTimeTick: 100},
			holdsCheckpointBack: false,
			stalledFor:          20 * time.Minute,
			candidates: []flushCandidate{
				{idx: oldestIdx, runnable: true, dirty: true, lastCommitted: 10},
			},
		}
		out, _ := pickFlushes(state, params, now)
		assert.Empty(t, out)
	})

	t.Run("oldest already picked by per-index rule is not duplicated or marked stalled", func(t *testing.T) {
		state := flushPolicyState{
			tail:                WALTailSnapshot{Bytes: 50, CompletedTimeTick: 100},
			holdsCheckpointBack: true,
			stalledFor:          20 * time.Minute,
			candidates: []flushCandidate{
				{idx: oldestIdx, runnable: true, dirty: true, lastCommitted: 10, hasPending: true},
			},
		}
		out, _ := pickFlushes(state, params, now)
		assert.Equal(t, []flushPick{{idx: oldestIdx, trigger: flushTriggerPending}}, out)
	})

	t.Run("non-positive stall timeout disables stall trigger", func(t *testing.T) {
		p := params
		p.StallTimeout = 0
		state := flushPolicyState{
			tail:                WALTailSnapshot{Bytes: 50, CompletedTimeTick: 100},
			holdsCheckpointBack: true,
			stalledFor:          time.Hour,
			candidates: []flushCandidate{
				{idx: oldestIdx, runnable: true, dirty: true, lastCommitted: 10},
			},
		}
		out, _ := pickFlushes(state, p, now)
		assert.Empty(t, out)
	})
}
