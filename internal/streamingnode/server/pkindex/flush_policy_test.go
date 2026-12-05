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

	"github.com/milvus-io/milvus/internal/streamingnode/server/pkindex/index"
)

func TestPickFlushesPerIndexTriggers(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	pendingIdx := &index.Index{}
	explicitIdx := &index.Index{}
	sizedIdx := &index.Index{}
	smallIdx := &index.Index{}
	notCoveredIdx := &index.Index{}

	params := Params{
		ActiveBytes:   100,
		TailBytes:     math.MaxUint64,
		SoftWatermark: math.MaxUint64,
	}
	state := flushPolicyState{
		lastObserved: 50,
		candidates: []flushCandidate{
			{idx: pendingIdx, runnable: true, hasPending: true},
			{idx: explicitIdx, runnable: true, dirty: true, lastCommitted: 20, flushTT: 50},
			{idx: notCoveredIdx, runnable: true, dirty: true, lastCommitted: 20, flushTT: 60},
			{idx: sizedIdx, runnable: true, dirty: true, activeBytes: 100},
			{idx: smallIdx, runnable: true, dirty: true, activeBytes: 99},
		},
	}

	out, next, stalled := pickFlushes(state, params, now)
	assert.Equal(t, []*index.Index{pendingIdx, explicitIdx, sizedIdx}, out)
	assert.True(t, next.IsZero())
	assert.False(t, stalled)
}

func TestPickFlushesBackoffReturnsEarliestNext(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	laterIdx := &index.Index{}
	soonerIdx := &index.Index{}
	stoppedIdx := &index.Index{}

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

	out, next, stalled := pickFlushes(state, params, now)
	assert.Empty(t, out)
	assert.Equal(t, now.Add(3*time.Second), next)
	assert.False(t, stalled)
}

func TestPickFlushesWALBoundTriggers(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	oldestIdx := &index.Index{}
	youngerIdx := &index.Index{}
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
		out, _, stalled := pickFlushes(state, params, now)
		assert.Empty(t, out)
		assert.False(t, stalled)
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
		out, _, stalled := pickFlushes(state, params, now)
		assert.Equal(t, []*index.Index{oldestIdx}, out)
		assert.False(t, stalled)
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
		out, _, stalled := pickFlushes(state, params, now)
		assert.Equal(t, []*index.Index{oldestIdx}, out)
		assert.True(t, stalled)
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
		out, _, stalled := pickFlushes(state, params, now)
		assert.Empty(t, out)
		assert.False(t, stalled)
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
		out, _, stalled := pickFlushes(state, params, now)
		assert.Equal(t, []*index.Index{oldestIdx}, out)
		assert.False(t, stalled)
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
		out, _, stalled := pickFlushes(state, p, now)
		assert.Empty(t, out)
		assert.False(t, stalled)
	})
}
