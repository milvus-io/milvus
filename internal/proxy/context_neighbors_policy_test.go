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

package proxy

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestContextNeighborsGroupPolicy(t *testing.T) {
	const key = 17
	var history neighborGroupHistory
	require.False(t, history.preferGroup(key, 32, 0, 0))
	require.False(t, history.preferGroup(key, 1, 7, 7))
	require.True(t, history.preferGroup(key, 2, 7, 7))
	require.False(t, history.preferGroup(key, 3, 0, 7))
	require.True(t, history.preferGroup(key, 4, 7, 0))

	history.observe(key, 4096, false)
	require.True(t, history.preferGroup(key, 2, 7, 7))
	history.observe(key, 4097, false)
	require.False(t, history.preferGroup(key, 3, 7, 7))
	require.True(t, history.preferGroup(key, 4, 7, 7))
	require.False(t, history.preferGroup(key, 7, 7, 0))
	require.True(t, history.preferGroup(key, 8, 0, 7))

	// A shard can be truncated even when few distinct rows were returned.
	history.observe(key, 3, true)
	require.False(t, history.preferGroup(key, 32, 7, 7))
	collision := uint64(key + len(history))
	require.True(t, history.preferGroup(collision, 2, 7, 7))
	history.observe(collision, 8193, true)
	require.True(t, history.preferGroup(key, 2, 7, 7))
	history[key].Store(&neighborGroupHint{key: key, overflow: true, expires: time.Now().Add(-time.Second)})
	require.True(t, history.preferGroup(key, 2, 7, 7))
}

func TestContextNeighborsGroupScope(t *testing.T) {
	p := neighborPlan{group: "topic", scope: "visible", maxScan: 8192, partitions: []string{"a", "bc"}}
	key := neighborGroupKey(1, p, 5)
	require.Equal(t, key, neighborGroupKey(1, p, 5))
	require.NotEqual(t, key, neighborGroupKey(2, p, 5))
	require.NotEqual(t, key, neighborGroupKey(1, p, 6))
	for _, change := range []func(*neighborPlan){
		func(p *neighborPlan) { p.group = "owner" },
		func(p *neighborPlan) { p.scope = "archived" },
		func(p *neighborPlan) { p.maxScan = 100 },
		func(p *neighborPlan) { p.partitions = []string{"ab", "c"} },
	} {
		copyPlan := p
		change(&copyPlan)
		require.NotEqual(t, key, neighborGroupKey(1, copyPlan, 5))
	}
}

func TestContextNeighborsGroupContention(t *testing.T) {
	var history neighborGroupHistory
	var wg sync.WaitGroup
	for worker := 0; worker < 32; worker++ {
		wg.Go(func() {
			for i := 0; i < 512; i++ {
				// Different groups compete for the same slot.
				key := uint64((worker % 4) * len(history))
				history.observe(key, i, i%3 == 0)
				if history.preferGroup(key, 1, 7, 7) {
					t.Error("one anchor cannot select a group read")
					return
				}
				_ = history.preferGroup(key, 4, 7, 7)
			}
		})
	}
	wg.Wait()
	history.observe(0, 1, true)
	require.False(t, history.preferGroup(0, 8, 7, 7))
}
