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

package moduleapi

import (
	"math"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFlushBarrierScopesAndReplay(t *testing.T) {
	var absent *FlushBarrier
	require.Equal(t, uint64(math.MaxUint64), absent.AllowedUpperBound("v1"))
	absent.BlockAfter("v1", 1, 10)
	absent.BlockPChannelAfter(1, 10)
	absent.Release("v1", 1)
	absent.ReleasePChannel(1)
	require.True(t, absent.Allows("v1", 100))
	b := &FlushBarrier{}
	b.BlockAfter("v1", 1, 10)
	b.BlockAfter("v1", 2, 20)
	b.BlockAfter("v1", 1, 10)
	require.True(t, b.Allows("v1", 10))
	require.False(t, b.Allows("v1", 11))
	require.True(t, b.Allows("v2", 100))
	require.True(t, b.Allows("", 100))
	b.BlockPChannelAfter(1, 30)
	b.BlockAfter("", 2, 40)
	require.Equal(t, uint64(10), b.AllowedUpperBound("v1"))
	require.Equal(t, uint64(30), b.AllowedUpperBound("v2"))
	require.True(t, b.Allows("v2", 30))
	require.False(t, b.Allows("v2", 31))
	b.Release("v1", 1)
	require.True(t, b.Allows("v1", 20))
	require.False(t, b.Allows("v1", 21))
	b.ReleasePChannel(1)
	require.False(t, b.Allows("", 41))
	b.Release("", 2)
	require.True(t, b.Allows("v2", 100))
	require.False(t, b.Allows("v1", 100))
	b.Release("v1", 2)
	b.Release("v1", 2)
	require.True(t, b.Allows("v1", 100))
	require.Empty(t, b.vchannelFences)
}

func TestFlushBarrierConcurrentScopes(t *testing.T) {
	var b FlushBarrier
	var wg sync.WaitGroup
	for id := range uint64(20) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			b.BlockAfter("v1", id, id)
			b.BlockPChannelAfter(id, id)
			b.Allows("v1", 100)
			b.Release("v1", id)
			b.ReleasePChannel(id)
		}()
	}
	wg.Wait()
	require.True(t, b.Allows("v1", 100))
}
