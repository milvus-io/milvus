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
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/util/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Read the native controller's effective capacities through the real C/Go
// metrics export, rather than checking only the values passed to its setters.
func nativeLoadAdmissionLimits(t *testing.T) (budgetBytes, slots int64) {
	t.Helper()
	families, err := metrics.NewCRegistry().Gather()
	require.NoError(t, err)
	foundBytes, foundSlots := false, false
	for _, family := range families {
		switch family.GetName() {
		case "internal_load_admission_capacity_bytes":
			require.Len(t, family.Metric, 1)
			budgetBytes = int64(family.Metric[0].GetGauge().GetValue())
			foundBytes = true
		case "internal_load_admission_capacity_slots":
			require.Len(t, family.Metric, 1)
			slots = int64(family.Metric[0].GetGauge().GetValue())
			foundSlots = true
		}
	}
	require.True(t, foundBytes)
	require.True(t, foundSlots)
	return
}

func TestQueryNodeLoadConfigPublishesNativeLimits(t *testing.T) {
	beforeBytes, beforeSlots := nativeLoadAdmissionLimits(t)
	t.Cleanup(func() { applyQueryNodeLoadConfig(false, beforeBytes, beforeSlots) })
	pt := &paramtable.ComponentParam{}
	pt.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true), paramtable.SkipEnv(true), paramtable.Files(nil)))
	enabledKey := pt.QueryNodeCfg.LoadAsyncReadEnabled.Key
	bytesKey := pt.QueryNodeCfg.LoadTransientBudgetBytes.Key
	slotsKey := pt.QueryNodeCfg.LoadAdmissionSlots.Key
	cpuSlots := int64(20 * hardware.GetCPUNum())
	expect := func(wantBytes, wantSlots int64) {
		t.Helper()
		gotBytes, gotSlots := nativeLoadAdmissionLimits(t)
		assert.Equal(t, wantBytes, gotBytes)
		assert.Equal(t, wantSlots, gotSlots)
	}

	require.NoError(t, registerQueryNodeLoadConfig(t.Context(), pt, applyQueryNodeLoadConfig))
	expect(2*1024*1024*1024, cpuSlots)
	require.NoError(t, pt.Save(enabledKey, "false"))
	expect(0, 0)
	// A value equal to ParamItem.DefaultValue is still explicit. It must take
	// effect even though the legacy-mode effective default was unlimited.
	require.NoError(t, pt.Save(bytesKey, "2147483648"))
	expect(2*1024*1024*1024, 0)
	require.NoError(t, pt.Save(slotsKey, strconv.FormatInt(cpuSlots, 10)))
	expect(2*1024*1024*1024, cpuSlots)
	require.NoError(t, pt.Remove(bytesKey))
	require.NoError(t, pt.Remove(slotsKey))
	expect(0, 0)
	require.NoError(t, pt.Save(enabledKey, "true"))
	expect(2*1024*1024*1024, cpuSlots)
	require.NoError(t, pt.Save(bytesKey, "0"))
	expect(0, cpuSlots)
	require.NoError(t, pt.Save(slotsKey, "3"))
	expect(0, 3)
	require.NoError(t, pt.Save(enabledKey, "false"))
	expect(0, 3)
	require.NoError(t, pt.Save(bytesKey, "1234"))
	expect(1234, 3)
	require.NoError(t, pt.Remove(slotsKey))
	expect(1234, 0)
	require.NoError(t, pt.Save(enabledKey, "true"))
	expect(1234, cpuSlots)
	require.NoError(t, pt.Remove(bytesKey))
	expect(2*1024*1024*1024, cpuSlots)
	require.NoError(t, pt.Save(enabledKey, "false"))
	expect(0, 0)
	require.NoError(t, pt.Reset(enabledKey))
	expect(2*1024*1024*1024, cpuSlots)
}

func TestCommonCoreCallbacksDoNotOwnLoadAdmission(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	beforeBytes, beforeSlots := nativeLoadAdmissionLimits(t)
	t.Cleanup(func() {
		pt.Reset(pt.QueryNodeCfg.LoadTransientBudgetBytes.Key)
		pt.Reset(pt.QueryNodeCfg.LoadAdmissionSlots.Key)
		applyQueryNodeLoadConfig(false, beforeBytes, beforeSlots)
	})
	SetupCoreConfigChangelCallback()
	applyQueryNodeLoadConfig(false, 1234, 7)
	// This is also the setup used by DataNode. Runtime updates must not write
	// QueryNode's process-wide capacities through these shared callbacks.
	require.NoError(t, pt.Save(pt.QueryNodeCfg.LoadTransientBudgetBytes.Key, "4096"))
	require.NoError(t, pt.Save(pt.QueryNodeCfg.LoadAdmissionSlots.Key, "32"))
	gotBytes, gotSlots := nativeLoadAdmissionLimits(t)
	assert.EqualValues(t, 1234, gotBytes)
	assert.EqualValues(t, 7, gotSlots)
}

func TestQueryNodeAsyncLoadThreadPoolConfig(t *testing.T) {
	previous := getLoadExecutorThreads()
	t.Cleanup(func() { require.NoError(t, updateLoadExecutorThreads(previous)) })
	pt := &paramtable.ComponentParam{}
	pt.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true), paramtable.SkipEnv(true), paramtable.Files(nil)))
	key := pt.QueryNodeCfg.AsyncLoadExecutorSize.Key
	cpu := hardware.GetCPUNum()
	wantDefault := pt.QueryNodeCfg.AsyncLoadExecutorSize.GetAsInt()
	// The first synchronization must pick up an override set before registration.
	require.NoError(t, pt.Save(key, "1"))
	require.NoError(t, registerQueryNodeAsyncLoadThreadPoolConfig(t.Context(), pt, updateLoadExecutorThreads))
	assert.Equal(t, pt.QueryNodeCfg.AsyncLoadExecutorSize.GetAsInt(), getLoadExecutorThreads())
	factor := strconv.FormatFloat(3.5/float64(cpu), 'g', -1, 64)
	require.NoError(t, pt.Save(key, factor))
	assert.Equal(t, 4, getLoadExecutorThreads())
	require.NoError(t, pt.Save(key, "4096"))
	assert.Equal(t, wantDefault, getLoadExecutorThreads())
	require.NoError(t, pt.Save(key, factor))
	require.NoError(t, pt.Remove(key))
	assert.Equal(t, wantDefault, getLoadExecutorThreads())
	require.NoError(t, pt.Save(key, "1"))
	require.NoError(t, pt.Save(key, "typo"))
	assert.Equal(t, wantDefault, getLoadExecutorThreads())
	// Native callers also reject zero instead of stranding queued work.
	require.Error(t, updateLoadExecutorThreads(0))
	assert.Equal(t, wantDefault, getLoadExecutorThreads())
}

func TestAsyncLoadExecutorResizeInvalidatesScratch(t *testing.T) {
	previous := getLoadExecutorThreads()
	t.Cleanup(func() { require.NoError(t, updateLoadExecutorThreads(previous)) })
	require.NoError(t, updateLoadExecutorThreads(2))
	before := LoadScratchGeneration()
	require.Positive(t, before)
	require.NoError(t, updateLoadExecutorThreads(2))
	require.Error(t, updateLoadExecutorThreads(0))
	require.Equal(t, before, LoadScratchGeneration())
	require.NoError(t, updateLoadExecutorThreads(1))
	require.Greater(t, LoadScratchGeneration(), before)
	before = LoadScratchGeneration()
	require.NoError(t, updateLoadExecutorThreads(2))
	require.Greater(t, LoadScratchGeneration(), before)
}

func TestFailedExecutorResizeChecksEffectiveWorkers(t *testing.T) {
	// Simulate a native resize whose rollback also failed, leaving more workers.
	workers := 1
	defer mockey.Mock(getLoadExecutorThreads).To(func() int {
		workers++
		return workers
	}).Build().UnPatch()
	before := LoadScratchGeneration()
	require.Error(t, updateLoadExecutorThreads(0))
	require.Greater(t, LoadScratchGeneration(), before)
}

func TestQueryNodeAsyncLoadThreadPoolConfigReportsInitialFailure(t *testing.T) {
	pt := &paramtable.ComponentParam{}
	pt.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true), paramtable.SkipEnv(true), paramtable.Files(nil)))
	err := registerQueryNodeAsyncLoadThreadPoolConfig(t.Context(), pt, func(int) error { return assert.AnError })
	require.ErrorIs(t, err, assert.AnError)
}

func TestQueryNodeAsyncLoadThreadPoolConfigSerializesUpdates(t *testing.T) {
	pt := &paramtable.ComponentParam{}
	pt.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true), paramtable.SkipEnv(true), paramtable.Files(nil)))
	item := &pt.QueryNodeCfg.AsyncLoadExecutorSize
	require.NoError(t, pt.Save(item.Key, "1"))
	firstApply := make(chan struct{})
	releaseFirst := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseFirst) }) }
	defer release()
	var calls, active, lastThreads atomic.Int32
	var overlap atomic.Bool
	var tasks sync.WaitGroup
	tasks.Add(1)
	go func() {
		defer tasks.Done()
		err := registerQueryNodeAsyncLoadThreadPoolConfig(t.Context(), pt, func(threads int) error {
			if active.Add(1) != 1 {
				overlap.Store(true)
			}
			defer active.Add(-1)
			if calls.Add(1) == 1 {
				close(firstApply)
				<-releaseFirst
			}
			lastThreads.Store(int32(threads))
			return nil
		})
		assert.NoError(t, err)
	}()
	<-firstApply
	tasks.Add(1)
	go func() {
		defer tasks.Done()
		assert.NoError(t, pt.Save(item.Key, "2"))
	}()
	updated := assert.Eventually(t, func() bool { return pt.GetWithDefault(item.Key, "") == "2" }, 2*time.Second, time.Millisecond)
	release()
	tasks.Wait()
	require.True(t, updated)
	assert.False(t, overlap.Load())
	assert.EqualValues(t, 2, calls.Load())
	assert.EqualValues(t, pt.QueryNodeCfg.AsyncLoadExecutorSize.GetAsInt(), lastThreads.Load())
}

func TestQueryNodeLoadConfigInvalidLimitsStayBounded(t *testing.T) {
	beforeBytes, beforeSlots := nativeLoadAdmissionLimits(t)
	t.Cleanup(func() { applyQueryNodeLoadConfig(false, beforeBytes, beforeSlots) })
	pt := &paramtable.ComponentParam{}
	pt.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true), paramtable.SkipEnv(true), paramtable.Files(nil)))
	registerQueryNodeLoadConfig(t.Context(), pt, applyQueryNodeLoadConfig)
	require.NoError(t, pt.Save(pt.QueryNodeCfg.LoadTransientBudgetBytes.Key, "typo"))
	require.NoError(t, pt.Save(pt.QueryNodeCfg.LoadAdmissionSlots.Key, "9223372036854775808"))
	for _, enabled := range []string{"true", "false"} {
		require.NoError(t, pt.Save(pt.QueryNodeCfg.LoadAsyncReadEnabled.Key, enabled))
		bytes, slots := nativeLoadAdmissionLimits(t)
		assert.EqualValues(t, paramtable.DefaultLoadTransientBudgetBytes, bytes)
		assert.EqualValues(t, 20*hardware.GetCPUNum(), slots)
	}
}

func TestQueryNodeLoadConfigSerializesUpdatesAcrossKeys(t *testing.T) {
	pt := &paramtable.ComponentParam{}
	pt.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true), paramtable.SkipEnv(true), paramtable.Files(nil)))
	firstApply := make(chan struct{})
	releaseFirst := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseFirst) }) }
	defer release()
	var calls, active atomic.Int32
	var overlap atomic.Bool
	var lastBytes, lastSlots atomic.Int64
	var tasks sync.WaitGroup
	tasks.Add(1)
	go func() {
		defer tasks.Done()
		registerQueryNodeLoadConfig(t.Context(), pt, func(enabled bool, budgetBytes, slots int64) error {
			if active.Add(1) != 1 {
				overlap.Store(true)
			}
			defer active.Add(-1)
			if calls.Add(1) == 1 {
				close(firstApply)
				<-releaseFirst
			}
			lastBytes.Store(budgetBytes)
			lastSlots.Store(slots)

			return nil
		})
	}()
	<-firstApply
	for key, value := range map[string]string{
		pt.QueryNodeCfg.LoadTransientBudgetBytes.Key: "1234",
		pt.QueryNodeCfg.LoadAdmissionSlots.Key:       "7",
	} {
		tasks.Add(1)
		go func() {
			defer tasks.Done()
			assert.NoError(t, pt.Save(key, value))
		}()
	}
	// Both source updates land before either callback can complete. The
	// callback must read the current configuration after acquiring its lock.
	updated := assert.Eventually(t, func() bool {
		return pt.QueryNodeCfg.LoadTransientBudgetBytes.GetValue() == "1234" &&
			pt.QueryNodeCfg.LoadAdmissionSlots.GetValue() == "7"
	}, 2*time.Second, time.Millisecond)
	release()
	tasks.Wait()
	require.True(t, updated)
	assert.False(t, overlap.Load())
	assert.EqualValues(t, 3, calls.Load())
	assert.EqualValues(t, 1234, lastBytes.Load())
	assert.EqualValues(t, 7, lastSlots.Load())
}

func TestApplyQueryNodeLoadConfigOrdersRolloutAndLimits(t *testing.T) {
	var calls []string
	enabled := mockey.Mock(updateLoadAsyncReadEnabled).To(func(value bool) error {
		assert.True(t, LoadScratchUpdating())
		calls = append(calls, "enabled="+strconv.FormatBool(value))
		return nil
	}).Build()
	defer enabled.UnPatch()
	memory := mockey.Mock(updateLoadTransientBudgetBytes).To(func(value int64) {
		assert.True(t, LoadScratchUpdating())
		calls = append(calls, "bytes="+strconv.FormatInt(value, 10))
	}).Build()
	defer memory.UnPatch()
	slots := mockey.Mock(updateLoadAdmissionSlots).To(func(value int64) {
		assert.True(t, LoadScratchUpdating())
		calls = append(calls, "slots="+strconv.FormatInt(value, 10))
	}).Build()
	defer slots.UnPatch()

	before := LoadScratchGeneration()
	require.NoError(t, applyQueryNodeLoadConfig(true, 4096, 3))
	require.False(t, LoadScratchUpdating())
	require.Equal(t, before+1, LoadScratchGeneration())
	assert.Equal(t, []string{"bytes=4096", "slots=3", "enabled=true"}, calls)
	calls = nil
	require.NoError(t, applyQueryNodeLoadConfig(false, 0, 0))
	require.False(t, LoadScratchUpdating())
	require.Equal(t, before+2, LoadScratchGeneration())
	assert.Equal(t, []string{"enabled=false", "bytes=0", "slots=0"}, calls)
}

func TestApplyQueryNodeLoadConfigModeFailure(t *testing.T) {
	failure := errors.New("mode rejected")
	enabled := mockey.Mock(updateLoadAsyncReadEnabled).To(func(bool) error { return failure }).Build()
	defer enabled.UnPatch()
	changed := false
	memory := mockey.Mock(updateLoadTransientBudgetBytes).To(func(int64) { changed = true }).Build()
	defer memory.UnPatch()
	slots := mockey.Mock(updateLoadAdmissionSlots).To(func(int64) { changed = true }).Build()
	defer slots.UnPatch()
	require.ErrorIs(t, applyQueryNodeLoadConfig(false, 0, 0), failure)
	assert.False(t, changed)
	require.False(t, LoadScratchUpdating())

	before := LoadScratchGeneration()
	require.ErrorIs(t, applyQueryNodeLoadConfig(true, 4096, 3), failure)
	require.True(t, changed)
	require.False(t, LoadScratchUpdating())
	require.Equal(t, before+1, LoadScratchGeneration())
}

func TestQueryNodeLoadConfigReportsStartupFailureAndAllowsRefresh(t *testing.T) {
	pt := &paramtable.ComponentParam{}
	pt.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true), paramtable.SkipEnv(true), paramtable.Files(nil)))
	calls := 0
	failure := errors.New("mode rejected")
	err := registerQueryNodeLoadConfig(t.Context(), pt, func(bool, int64, int64) error {
		calls++
		if calls == 1 {
			return failure
		}
		return nil
	})
	require.ErrorIs(t, err, failure)
	require.NoError(t, pt.Save(pt.QueryNodeCfg.LoadAdmissionSlots.Key, "7"))
	assert.Equal(t, 2, calls)
}

func TestQueryNodeLoadSchedulingWeightsRefresh(t *testing.T) {
	pt := &paramtable.ComponentParam{}
	pt.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true), paramtable.SkipEnv(true), paramtable.Files(nil)))
	item := &pt.QueryNodeCfg.LoadSchedulingWeights
	var got [3]int
	registerQueryNodeLoadSchedulingWeights(pt, func(urgent, high, low int) {
		got = [3]int{urgent, high, low}
	})
	require.Equal(t, [3]int{32, 8, 1}, got)
	legacy := item.FallbackKeys[0]
	for _, step := range []struct {
		key, value string
		remove     bool
		want       [3]int
	}{
		{legacy, "4,2,1", false, [3]int{4, 2, 1}},
		{item.Key, " 8, 4, 2 ", false, [3]int{8, 4, 2}},
		{legacy, "3,2,1", false, [3]int{8, 4, 2}},
		{item.Key, "0,1,1", false, [3]int{32, 8, 1}},
		{item.Key, "", true, [3]int{3, 2, 1}},
		{legacy, "", true, [3]int{32, 8, 1}},
	} {
		if step.remove {
			require.NoError(t, pt.Remove(step.key))
		} else {
			require.NoError(t, pt.Save(step.key, step.value))
		}
		require.Equal(t, step.want, got, step.key)
	}
}
