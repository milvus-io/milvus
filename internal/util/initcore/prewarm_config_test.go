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

package initcore

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
)

func TestUpdatePrewarmThreadNum(t *testing.T) {
	maxThreads := max(1, hardware.GetCPUNum())
	initCPUNum(maxThreads)

	previous := getPrewarmThreadNum()
	t.Cleanup(func() {
		UpdatePrewarmThreadNum(previous)
	})

	// Non-positive values fall back to 1.
	for _, invalid := range []int{0, -1, -16} {
		assert.Equal(t, 1, UpdatePrewarmThreadNum(invalid))
		assert.Equal(t, 1, PrewarmConcurrency())
		assert.Equal(t, 1, getPrewarmThreadNum())
	}

	// Valid positive value within [1, CPU_NUM].
	target := min(2, maxThreads)
	assert.Equal(t, target, UpdatePrewarmThreadNum(target))
	assert.Equal(t, target, PrewarmConcurrency())
	assert.Equal(t, target, getPrewarmThreadNum())

	// Values above CPU_NUM clamp to max(1, CPU_NUM).
	assert.Equal(t, maxThreads, UpdatePrewarmThreadNum(maxThreads+32))
	assert.Equal(t, maxThreads, PrewarmConcurrency())
	assert.Equal(t, maxThreads, getPrewarmThreadNum())

	// Concurrent updates must stay serialized so Go's stored value always matches C++.
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(v int) {
			defer wg.Done()
			for range 10 {
				UpdatePrewarmThreadNum((v % maxThreads) + 1)
			}
		}(i)
	}
	wg.Wait()
	assert.Equal(t, getPrewarmThreadNum(), PrewarmConcurrency())
}
