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

package segments

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestResizePools(t *testing.T) {
	paramtable.Get().Init(paramtable.NewBaseTable(paramtable.SkipRemote(true)))
	pt := paramtable.Get()

	t.Run("SQPool", func(t *testing.T) {
		item := &pt.QueryNodeCfg.SearchPoolSize
		defer pt.Reset(item.Key)
		pool := GetSQPool()
		assert.Equal(t, item.GetAsInt(), pool.Cap())
		const ratio = "queryNode.segcore.cgoPoolSizeRatio"
		defer pt.Reset(ratio)
		assert.NoError(t, pt.Save(ratio, "1"))
		assert.Equal(t, hardware.GetCPUNum(), pool.Cap())
		assert.NoError(t, pt.Save(item.Key, "0.5"))
		assert.Equal(t, (hardware.GetCPUNum()+1)/2, pool.Cap())
		assert.NoError(t, pt.Save(item.Key, "0"))
		assert.Equal(t, item.GetAsInt(), pool.Cap())
		assert.NoError(t, pt.Save(item.Key, "0.001"))
		assert.Equal(t, 1, pool.Cap())
		assert.NoError(t, pt.Remove(item.Key))
		assert.Equal(t, item.GetAsInt(), pool.Cap())
	})

	t.Run("ChainPool", func(t *testing.T) {
		defer func() {
			pt.Reset(pt.QueryNodeCfg.ChainPoolSizeFactor.Key)
			ResizeChainPool(&config.Event{HasUpdated: true})
		}()
		sqCap := GetSQPool().Cap()
		for _, factor := range []int{2, 0, -1, 1} {
			pt.Save(pt.QueryNodeCfg.ChainPoolSizeFactor.Key, strconv.Itoa(factor))
			ResizeChainPool(&config.Event{HasUpdated: true})
			assert.Equal(t, max(1, hardware.GetCPUNum()*max(1, factor)), GetChainPool().Cap())
			assert.Equal(t, sqCap, GetSQPool().Cap())
		}
		assert.NotSame(t, GetSQPool(), GetChainPool())
	})

	t.Run("LoadPool", func(t *testing.T) {
		item := &pt.QueryNodeCfg.LoadPoolSize
		defer pt.Reset(item.Key)
		middle := pt.CommonCfg.MiddlePriorityThreadCoreCoefficient.Key
		defer pt.Reset(middle)
		pool := GetLoadPool()
		initial := pool.Cap()
		assert.Equal(t, item.GetAsInt(), initial)
		assert.NoError(t, pt.Save(middle, "2"))
		assert.Equal(t, min(1024, 2*hardware.GetCPUNum()), pool.Cap())
		assert.NoError(t, pt.Save(item.Key, "0.5"))
		assert.Equal(t, (hardware.GetCPUNum()+1)/2, pool.Cap())
		assert.NoError(t, pt.Save(item.Key, "4096"))
		assert.Equal(t, initial, pool.Cap())
		assert.NoError(t, pt.Remove(item.Key))
		assert.Equal(t, min(1024, 2*hardware.GetCPUNum()), pool.Cap())
	})

	t.Run("MutatePool", func(t *testing.T) {
		defer pt.Save(pt.QueryNodeCfg.MutatePoolSizeFactor.Key, "2")

		expectedCap := hardware.GetCPUNum() * pt.QueryNodeCfg.MutatePoolSizeFactor.GetAsInt()
		ResizeMutatePool(&config.Event{
			HasUpdated: true,
		})
		assert.Equal(t, expectedCap, GetMutatePool().Cap())

		pt.Save(pt.QueryNodeCfg.MutatePoolSizeFactor.Key, "4")
		ResizeMutatePool(&config.Event{
			HasUpdated: true,
		})
		assert.Equal(t, hardware.GetCPUNum()*4, GetMutatePool().Cap())

		// factor <= 0 clamps to CPUNum so the mutate pool is never zero-sized.
		pt.Save(pt.QueryNodeCfg.MutatePoolSizeFactor.Key, "0")
		ResizeMutatePool(&config.Event{
			HasUpdated: true,
		})
		assert.Equal(t, hardware.GetCPUNum(), GetMutatePool().Cap())
	})

	t.Run("DynamicPool", func(t *testing.T) {
		defer pt.Save(pt.QueryNodeCfg.DynamicPoolSizeFactor.Key, "1")

		pt.Save(pt.QueryNodeCfg.DynamicPoolSizeFactor.Key, "3")
		ResizeDynamicPool(&config.Event{
			HasUpdated: true,
		})
		assert.Equal(t, hardware.GetCPUNum()*3, GetDynamicPool().Cap())

		// factor <= 0 clamps to CPUNum.
		pt.Save(pt.QueryNodeCfg.DynamicPoolSizeFactor.Key, "0")
		ResizeDynamicPool(&config.Event{
			HasUpdated: true,
		})
		assert.Equal(t, hardware.GetCPUNum(), GetDynamicPool().Cap())
	})

	t.Run("error_pool", func(*testing.T) {
		pool := conc.NewDefaultPool[any]()
		c := pool.Cap()

		resizePool(pool, c*2, "debug")

		assert.Equal(t, c, pool.Cap())
	})
}

func TestCollectPoolStats(t *testing.T) {
	paramtable.Init()
	var names []string
	for _, pool := range CollectPoolStats() {
		names = append(names, pool.Name)
		assert.Positive(t, pool.Cap)
	}
	assert.ElementsMatch(t, []string{"SQPool", "LoadPool", "ChainPool", "DynamicPool", "MutatePool"}, names)
}
