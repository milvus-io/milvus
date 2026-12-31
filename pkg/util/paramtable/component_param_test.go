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

package paramtable

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec/specutil"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
)

func TestKnowhereFetchThreadPoolSize(t *testing.T) {
	patch := mockey.Mock(hardware.GetCPUNum).Return(2).Build()
	defer patch.UnPatch()
	base := NewBaseTable(SkipRemote(true), SkipEnv(true), Files(nil))
	t.Cleanup(base.mgr.Close)
	params := &ComponentParam{}
	params.Init(base)
	size := &params.QueryNodeCfg.KnowhereFetchThreadPoolSize
	limit := &params.QueryNodeCfg.KnowhereFetchThreadPoolMaxSize
	assert.EqualValues(t, 100, limit.GetAsUint32())
	assert.EqualValues(t, 32, size.GetAsUint32())

	for _, tc := range []struct {
		ratio, limit string
		want         uint32
	}{
		{"40", "100", 80},
		{"64", "200", 128},
		{"64", "12", 12},
		{"1e100", "250", 250},
		{"1.75", "250", 3},
		{"0.1", "250", 1},
		{"0", "250", 2},
		{"NaN", "250", 2},
		{"+Inf", "250", 2},
		{"64", "0", 100},
		{"64", "-1", 100},
		{"64", "4294967296", 100},
	} {
		require.NoError(t, params.Save(size.Key, tc.ratio))
		require.NoError(t, params.Save(limit.Key, tc.limit))
		assert.Equal(t, tc.want, size.GetAsUint32(), "ratio=%s limit=%s", tc.ratio, tc.limit)
	}
}

func TestQueryNodePoolSizeFactors(t *testing.T) {
	patch := mockey.Mock(hardware.GetCPUNum).Return(50).Build()
	defer patch.UnPatch()
	base := NewBaseTable(SkipRemote(true), SkipEnv(true), Files(nil))
	t.Cleanup(base.mgr.Close)
	pt := &ComponentParam{}
	pt.Init(base)
	cfg := &pt.QueryNodeCfg
	for _, key := range []string{
		"queryNode.segcore.load.executorThreads",
		"queryNode.segcore.storageV2.asyncLoadThreadPoolSize",
		pt.CommonCfg.ThreadPoolMaxThreadsSize.Key,
	} {
		require.NoError(t, pt.Save(key, "3"))
	}

	pools := []struct {
		item    *ParamItem
		key     string
		workers int
	}{
		{&cfg.SearchPoolSize, "queryNode.search.poolSizeFactor", 100},
		{&cfg.SearchFanoutPoolSize, "queryNode.segcore.search.fanoutPoolSizeFactor", 100},
		{&cfg.SearchPrefetchPoolSize, "queryNode.segcore.search.prefetchPoolSizeFactor", 100},
		{&cfg.LoadPoolSize, "queryNode.load.poolSizeFactor", 250},
		{&cfg.AsyncLoadExecutorSize, "queryNode.segcore.load.executorPoolSizeFactor", 100},
	}
	for _, tc := range pools {
		t.Run(tc.key, func(t *testing.T) {
			require.Equal(t, tc.key, tc.item.Key)
			require.Equal(t, tc.workers, tc.item.GetAsInt())
			for _, v := range []string{"0", "-1", "0.5x", "NaN", "+Inf", "1e309", "1e100", "20.481"} {
				require.NoError(t, pt.Save(tc.key, v))
				require.Equal(t, tc.workers, tc.item.GetAsInt(), v)
			}
			for v, want := range map[string]int{"0.001": 1, "0.14": 7, "0.51": 26, "1.5": 75, "20.48": 1024} {
				require.NoError(t, pt.Save(tc.key, v))
				require.Equal(t, want, tc.item.GetAsInt(), v)
			}
			for _, other := range pools {
				if other.item != tc.item {
					require.Equal(t, other.workers, other.item.GetAsInt(), other.key)
				}
			}
			require.NoError(t, pt.Remove(tc.key))
			require.Equal(t, tc.workers, tc.item.GetAsInt())
		})
	}
}

func TestWorkerPoolLegacyYAML(t *testing.T) {
	patch := mockey.Mock(hardware.GetCPUNum).Return(16).Build()
	defer patch.UnPatch()
	dir := t.TempDir()
	t.Setenv("MILVUSCONF", dir)
	defaults, err := os.ReadFile("../../../configs/milvus.yaml")
	require.NoError(t, err)
	root, err := os.OpenRoot(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, root.Close()) })
	require.NoError(t, root.WriteFile("milvus.yaml", defaults, 0o600))
	const custom = `queryNode:
  scheduler:
    maxReadConcurrentRatio: 0.8
  segcore:
    cgoPoolSizeRatio: 1.5
    searchFanoutPoolSizeRatio: 0.51
common:
  threadCoreCoefficient:
    middlePriority: 3
`
	require.NoError(t, root.WriteFile("user.yaml", []byte(custom), 0o600))
	base := NewBaseTable(SkipRemote(true), SkipEnv(true), Files([]string{"milvus.yaml", "user.yaml"}))
	t.Cleanup(base.mgr.Close)
	pt := &ComponentParam{}
	pt.Init(base)
	cfg := &pt.QueryNodeCfg
	check := func(search, prefetch, fanout, load int) {
		t.Helper()
		require.Equal(t, search, cfg.SearchPoolSize.GetAsInt())
		require.Equal(t, prefetch, cfg.SearchPrefetchPoolSize.GetAsInt())
		require.Equal(t, fanout, cfg.SearchFanoutPoolSize.GetAsInt())
		require.Equal(t, load, cfg.LoadPoolSize.GetAsInt())
	}
	// Legacy search truncates 16 * 0.8 before multiplying by 1.5. Fanout rounds to nearest.
	check(18, 18, 8, 48)
	require.NoError(t, pt.Save(cfg.SearchPoolSize.Key, "2"))
	require.NoError(t, pt.Save(cfg.SearchFanoutPoolSize.Key, "0.51"))
	require.NoError(t, pt.Save(cfg.LoadPoolSize.Key, "5"))
	check(32, 18, 9, 80)
	require.NoError(t, pt.Save("queryNode.segcore.cgoPoolSizeRatio", "2"))
	check(32, 24, 9, 80)
	require.NoError(t, pt.Remove(cfg.SearchPoolSize.Key))
	require.NoError(t, pt.Reset(cfg.LoadPoolSize.Key))
	check(24, 24, 9, 48)
	require.NoError(t, pt.Remove("queryNode.scheduler.maxReadConcurrentRatio"))
	require.NoError(t, pt.Save(cfg.SearchFanoutPoolSize.Key, "auto"))
	check(32, 32, 8, 48)
}

func TestWorkerPoolLegacyUpdates(t *testing.T) {
	patch := mockey.Mock(hardware.GetCPUNum).Return(16).Build()
	defer patch.UnPatch()
	base := NewBaseTable(SkipRemote(true), SkipEnv(true), Files(nil))
	t.Cleanup(base.mgr.Close)
	pt := &ComponentParam{}
	pt.Init(base)
	cfg := &pt.QueryNodeCfg
	var search, prefetch, load, updates int
	stopSearch := pt.WatchPoolSize(&cfg.SearchPoolSize, "search", func(n int) { search = n })
	defer pt.WatchPoolSize(&cfg.SearchPrefetchPoolSize, "prefetch", func(n int) {
		prefetch = n
		updates++
	})()
	defer pt.WatchPoolSize(&cfg.LoadPoolSize, "load", func(n int) { load = n })()
	check := func(s, p, l int) {
		t.Helper()
		require.Equal(t, []int{s, p, l}, []int{search, prefetch, load})
	}
	check(32, 32, 80)
	require.NoError(t, pt.Save(legacyReadRatio, "0.8"))
	check(24, 24, 80)
	require.NoError(t, pt.Save(legacyCGORatio, "1.5"))
	require.NoError(t, pt.Save(middlePriorityKey, "1.5"))
	check(18, 18, 24)
	require.NoError(t, pt.Save(cfg.SearchPrefetchPoolSize.Key, "2"))
	before := updates
	require.NoError(t, pt.Save(legacyReadRatio, "0"))
	require.Equal(t, before, updates)
	check(2, 32, 24)
	require.NoError(t, pt.Remove(legacyReadRatio))
	require.NoError(t, pt.Remove(middlePriorityKey))
	check(24, 32, 80)
	stopSearch()
	require.NoError(t, pt.Remove(cfg.SearchPrefetchPoolSize.Key))
	require.NoError(t, pt.Save(legacyCGORatio, "1"))
	require.NoError(t, pt.Save(cfg.SearchPoolSize.Key, "3"))
	require.NoError(t, pt.Save(middlePriorityKey, "1e100"))
	check(24, 16, 80)
}

func TestSegmentChangeEnabledDefault(t *testing.T) {
	params := &ComponentParam{}
	params.Init(NewBaseTable(SkipRemote(true)))
	item := &params.DataCoordCfg.SegmentChangeEnabled
	require.Equal(t, "false", item.DefaultValue)
	require.False(t, item.GetAsBool())
	require.NoError(t, params.Save(item.Key, "false"))
	require.False(t, item.GetAsBool())
	require.NoError(t, params.Save(item.Key, "true"))
	require.True(t, item.GetAsBool())
}

func TestDataNodeConcurrencyAndImportMemoryFallbacks(t *testing.T) {
	params := &ComponentParam{}
	params.Init(NewBaseTable(SkipRemote(true)))
	cfg := &params.DataNodeCfg
	for _, invalid := range []string{"0", "-1"} {
		params.Save(cfg.MaxParallelSyncMgrTasksPerCPUCore.Key, invalid)
		require.Equal(t, 16, cfg.MaxParallelSyncMgrTasksPerCPUCore.GetAsInt())
	}
	for _, invalid := range []string{"0", "-1", "101"} {
		params.Save(cfg.ImportMemoryLimitPercentage.Key, invalid)
		require.Equal(t, float64(10), cfg.ImportMemoryLimitPercentage.GetAsFloat())
	}
}

func TestQueryNodeSparseInterimIndexAlgorithms(t *testing.T) {
	params := &ComponentParam{}
	base := NewBaseTable(SkipRemote(true))
	t.Cleanup(base.mgr.Close)
	params.Init(base)
	cfg := &params.QueryNodeCfg
	assert.Equal(t, "2.6.26", cfg.InterimIndexSparseIPAlgo.Version)
	assert.Equal(t, "2.6.26", cfg.InterimIndexSparseBM25Algo.Version)
	assert.False(t, cfg.InterimIndexSparseIPAlgo.Export)
	assert.False(t, cfg.InterimIndexSparseBM25Algo.Export)
	assert.Empty(t, cfg.InterimIndexSparseIPAlgo.GetValue())
	assert.Empty(t, cfg.InterimIndexSparseBM25Algo.GetValue())
	require.NoError(t, params.Save(cfg.InterimIndexSparseIPAlgo.Key, " sindi "))
	require.NoError(t, params.Save(cfg.InterimIndexSparseBM25Algo.Key, "daat_maxscore"))
	assert.Equal(t, "SINDI", cfg.InterimIndexSparseIPAlgo.GetValue())
	assert.Equal(t, "DAAT_MAXSCORE", cfg.InterimIndexSparseBM25Algo.GetValue())
	require.NoError(t, params.Reset(cfg.InterimIndexSparseIPAlgo.Key))
	assert.Empty(t, cfg.InterimIndexSparseIPAlgo.GetValue())
	assert.Equal(t, "DAAT_MAXSCORE", cfg.InterimIndexSparseBM25Algo.GetValue())
}

func TestQueryNodeStrictGroupSettings(t *testing.T) {
	params := &ComponentParam{}
	params.Init(NewBaseTable(SkipRemote(true)))
	cfg := &params.QueryNodeCfg
	assert.Equal(t, int64(0), cfg.StrictGroupPhase1CandidateWeight.GetAsInt64())
	assert.False(t, cfg.StrictGroupSkipRefine.GetAsBool())
	params.Save(cfg.StrictGroupPhase1CandidateWeight.Key, "50")
	params.Save(cfg.StrictGroupSkipRefine.Key, "true")
	assert.Equal(t, int64(50), cfg.StrictGroupPhase1CandidateWeight.GetAsInt64())
	assert.True(t, cfg.StrictGroupSkipRefine.GetAsBool())
	params.Reset(cfg.StrictGroupPhase1CandidateWeight.Key)
	params.Reset(cfg.StrictGroupSkipRefine.Key)
	assert.Equal(t, int64(0), cfg.StrictGroupPhase1CandidateWeight.GetAsInt64())
	assert.False(t, cfg.StrictGroupSkipRefine.GetAsBool())
	for _, name := range []string{"StrictGroupPhase1CandidateWeight", "StrictGroupSkipRefine"} {
		field, ok := reflect.TypeOf(cfg).Elem().FieldByName(name)
		assert.True(t, ok)
		assert.Equal(t, "true", field.Tag.Get("refreshable"))
	}
	assert.Equal(t, "per_group", cfg.StrictGroupStrategy.GetValue())
	params.Save(cfg.StrictGroupStrategy.Key, "per_group")
	assert.Equal(t, "per_group", cfg.StrictGroupStrategy.GetValue())
	params.Save(cfg.StrictGroupStrategy.Key, "original")
	assert.Equal(t, "original", cfg.StrictGroupStrategy.GetValue())
	params.Reset(cfg.StrictGroupStrategy.Key)
	assert.Equal(t, "per_group", cfg.StrictGroupStrategy.GetValue())
}

func TestComponentParamDerivedLocalStoragePathsUseCanonicalFrozenValue(t *testing.T) {
	workingDir := t.TempDir()
	t.Chdir(workingDir)
	configDir := t.TempDir()
	t.Setenv("MILVUSCONF", configDir)
	configFile := filepath.Join(configDir, "local-storage.yaml")
	root := filepath.Join(t.TempDir(), "canonical")
	require.NoError(t, os.WriteFile(configFile, []byte("localStorage:\n  path: \"  "+root+"/./  \"\n"), 0o600))

	bt := NewBaseTable(SkipRemote(true), SkipEnv(true), Files([]string{filepath.Base(configFile)}), Interval(10*time.Millisecond))
	t.Cleanup(bt.mgr.Close)
	params := &ComponentParam{}
	params.Init(bt)

	wantRoot := filepath.Clean(root)
	require.Equal(t, wantRoot, params.LocalStorageCfg.Path.GetValue())
	require.Equal(t, filepath.Join(wantRoot, "pprof"), params.ProfileCfg.PprofPath.GetValue())
	require.Equal(t, filepath.Join(wantRoot, "analyzer"), params.FunctionCfg.LocalResourcePath.GetValue())
	require.Equal(t, filepath.Join(wantRoot, "mmap"), params.QueryNodeCfg.MmapDirPath.GetValue())
	initialDiskCapacity := params.QueryNodeCfg.DiskCapacityLimit.GetValue()

	// File/config-center updates replace the raw source value before the
	// Forbidden handler rejects them. Derived paths must keep using the same
	// canonical startup root as LocalStorageCfg.Path, not that rejected raw value.
	require.NoError(t, os.WriteFile(configFile, []byte("localStorage:\n  path: relative/data\n"), 0o600))
	require.Eventually(t, func() bool {
		return bt.Get("localStorage.path") == "relative/data"
	}, time.Second, 10*time.Millisecond)
	require.Equal(t, wantRoot, params.LocalStorageCfg.Path.GetValue())
	require.Equal(t, filepath.Join(wantRoot, "pprof"), params.ProfileCfg.PprofPath.GetValue())
	require.Equal(t, filepath.Join(wantRoot, "analyzer"), params.FunctionCfg.LocalResourcePath.GetValue())
	require.Equal(t, filepath.Join(wantRoot, "mmap"), params.QueryNodeCfg.MmapDirPath.GetValue())
	require.Equal(t, initialDiskCapacity, params.QueryNodeCfg.DiskCapacityLimit.GetValue())
	require.NoDirExists(t, filepath.Join(workingDir, "relative"))
}

func shouldPanic(t *testing.T, name string, f func()) {
	defer func() { recover() }()
	f()
	t.Errorf("%s should have panicked", name)
}

func TestCommonConfigCollectionLevelMetricsMode(t *testing.T) {
	const key = "common.metrics.collectionLevelMode"

	defaultBase := NewBaseTable(SkipRemote(true))
	var defaultConfig commonConfig
	defaultConfig.init(defaultBase)
	assert.Equal(t, metrics.CollectionLevelMetricsModeFull, defaultConfig.CollectionLevelMetricsMode.GetValue())

	aggregateBase := NewBaseTable(SkipRemote(true))
	assert.NoError(t, aggregateBase.Save(key, metrics.CollectionLevelMetricsModeAggregate))
	var aggregateConfig commonConfig
	aggregateConfig.init(aggregateBase)
	assert.Equal(t, metrics.CollectionLevelMetricsModeAggregate, aggregateConfig.CollectionLevelMetricsMode.GetValue())
}

func TestCommonConfigPercentileMaxCells(t *testing.T) {
	base := NewBaseTable(SkipRemote(true), SkipEnv(true), Files(nil))
	t.Cleanup(base.mgr.Close)
	var cfg commonConfig
	cfg.init(base)
	limit := &cfg.PercentileMaxCells
	field, ok := reflect.TypeOf(&cfg).Elem().FieldByName("PercentileMaxCells")
	require.True(t, ok)
	require.Equal(t, "true", field.Tag.Get("refreshable"))
	require.Equal(t, "common.percentile.maxCells", limit.Key)
	require.EqualValues(t, 1_000_000, limit.GetAsInt64())
	for _, invalid := range []string{"0", "-1", "invalid", "9223372036854775808"} {
		require.NoError(t, base.Save(limit.Key, "42"))
		require.EqualValues(t, 42, limit.GetAsInt64())
		require.NoError(t, base.Save(limit.Key, invalid))
		require.EqualValues(t, 1_000_000, limit.GetAsInt64(), invalid)
	}
	require.EqualValues(t, 100_000, cfg.GroupByMaxGroups.GetAsInt64())
}

func TestPKUpdateStartupSetting(t *testing.T) {
	for _, initial := range []bool{false, true} {
		t.Run(strconv.FormatBool(initial), func(t *testing.T) {
			dir := t.TempDir()
			t.Setenv("MILVUSCONF", dir)
			filename := filepath.Join(dir, "pk-update.yaml")
			write := func(enabled bool, count int) {
				data := fmt.Sprintf("proxy:\n  pkUpdate:\n    enabled: %t\n    maxPkCount: %d\n", enabled, count)
				require.NoError(t, os.WriteFile(filename+".tmp", []byte(data), 0o600))
				require.NoError(t, os.Rename(filename+".tmp", filename))
			}
			start := func() (*BaseTable, *proxyConfig) {
				base := NewBaseTable(SkipRemote(true), SkipEnv(true), Files([]string{filepath.Base(filename)}), Interval(20*time.Millisecond))
				t.Cleanup(base.mgr.Close)
				cfg := &proxyConfig{}
				cfg.init(base)
				return base, cfg
			}
			write(initial, 42)
			base, cfg := start()
			gate := &cfg.PKUpdateEnabled
			require.Equal(t, initial, gate.GetAsBool())
			require.Equal(t, 42, cfg.PKUpdateMaxPKCount.GetAsInt())
			write(!initial, 43)
			require.Eventually(t, func() bool {
				return base.Get(gate.Key) == strconv.FormatBool(!initial) && cfg.PKUpdateMaxPKCount.GetAsInt() == 43
			}, 5*time.Second, 10*time.Millisecond)
			require.Equal(t, initial, gate.GetAsBool())
			base.mgr.EvictCachedValue(gate.Key)
			require.Equal(t, initial, gate.GetAsBool())
			_, restarted := start()
			require.Equal(t, !initial, restarted.PKUpdateEnabled.GetAsBool())
			require.Equal(t, 43, restarted.PKUpdateMaxPKCount.GetAsInt())
		})
	}
	t.Run("defaults", func(t *testing.T) {
		base := NewBaseTable(SkipRemote(true), SkipEnv(true), Files(nil))
		t.Cleanup(base.mgr.Close)
		cfg := &proxyConfig{}
		cfg.init(base)
		require.False(t, cfg.PKUpdateEnabled.GetAsBool())
		for _, value := range []string{"0", "-1", "invalid"} {
			require.NoError(t, base.Save(cfg.PKUpdateMaxPKCount.Key, value))
			require.Equal(t, 10000, cfg.PKUpdateMaxPKCount.GetAsInt())
		}
		require.False(t, cfg.PKUpdateEnabled.Export)
		require.True(t, cfg.PKUpdateEnabled.Forbidden)
		field, ok := reflect.TypeOf(cfg).Elem().FieldByName("PKUpdateEnabled")
		require.True(t, ok)
		require.Equal(t, "false", field.Tag.Get("refreshable"))
	})
}

func TestProxyQueryViewStreamingConfig(t *testing.T) {
	base := NewBaseTable(SkipRemote(true), SkipEnv(true))
	t.Cleanup(base.mgr.Close)
	config := proxyConfig{}
	config.init(base)
	assert.Equal(t, "true", config.EnableReduceStream.DefaultValue)
	assert.True(t, config.EnableReduceStream.GetAsBool())
	assert.Equal(t, 256*1024, config.ReduceStreamChunkBytes.GetAsInt())
	require.Equal(t, 1.0, config.ReduceStreamPreAllocFactor.GetAsFloat())
	for _, tc := range []struct {
		raw  string
		want float64
	}{{"0", 0}, {"0.125", 0.125}, {"1", 1}, {"NaN", 1}, {"-0.1", 1}, {"1.01", 1}, {"bad", 1}} {
		require.NoError(t, base.Save(config.ReduceStreamPreAllocFactor.Key, tc.raw))
		require.Equal(t, tc.want, config.ReduceStreamPreAllocFactor.GetAsFloat())
	}
	assert.NoError(t, base.Save(config.EnableReduceStream.Key, "false"))
	assert.NoError(t, base.Save(config.ReduceStreamChunkBytes.Key, "128"))
	assert.False(t, config.EnableReduceStream.GetAsBool())
	assert.Equal(t, 128, config.ReduceStreamChunkBytes.GetAsInt())

	t.Run("legacy_fallback_env", func(t *testing.T) {
		t.Setenv("PROXY_QUERYVIEW_ENABLEREDUCESTREAM", "false")
		t.Setenv("PROXY_QUERYVIEW_REDUCESTREAMCHUNKBYTES", "256")
		envBase := NewBaseTable(SkipRemote(true))
		t.Cleanup(envBase.mgr.Close)
		envConfig := proxyConfig{}
		envConfig.init(envBase)
		assert.False(t, envConfig.EnableReduceStream.GetAsBool())
		assert.Equal(t, 256, envConfig.ReduceStreamChunkBytes.GetAsInt())
	})

	t.Run("new_env_overrides_legacy", func(t *testing.T) {
		t.Setenv("PROXY_QUERYVIEW_ENABLEREDUCESTREAM", "true")
		t.Setenv("PROXY_QUERYVIEW_REDUCESTREAMCHUNKBYTES", "256")
		t.Setenv("PROXY_REDUCESTREAM_ENABLED", "false")
		t.Setenv("PROXY_REDUCESTREAM_CHUNKBYTES", "512")
		t.Setenv("PROXY_REDUCESTREAM_PREALLOCFACTOR", "0.5")
		envBase := NewBaseTable(SkipRemote(true))
		t.Cleanup(envBase.mgr.Close)
		envConfig := proxyConfig{}
		envConfig.init(envBase)
		assert.False(t, envConfig.EnableReduceStream.GetAsBool())
		assert.Equal(t, 512, envConfig.ReduceStreamChunkBytes.GetAsInt())
		assert.Equal(t, 0.5, envConfig.ReduceStreamPreAllocFactor.GetAsFloat())
	})
}

func TestProxyQueryViewStreamingConfigFileRefresh(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("MILVUSCONF", dir)
	path := filepath.Join(dir, "milvus.yaml")
	require.NoError(t, os.WriteFile(path, []byte("proxy:\n  queryView:\n    enableReduceStream: false\n    reduceStreamChunkBytes: 512\n"), 0o600))
	base := NewBaseTable(SkipRemote(true), SkipEnv(true), Files([]string{"milvus.yaml"}), Interval(10*time.Millisecond))
	t.Cleanup(base.mgr.Close)
	cfg := proxyConfig{}
	cfg.init(base)
	for _, name := range []string{"EnableReduceStream", "ReduceStreamChunkBytes", "ReduceStreamPreAllocFactor"} {
		field, ok := reflect.TypeOf(&cfg).Elem().FieldByName(name)
		require.True(t, ok)
		require.Equal(t, "true", field.Tag.Get("refreshable"))
	}
	require.False(t, cfg.EnableReduceStream.GetAsBool())
	require.Equal(t, 512, cfg.ReduceStreamChunkBytes.GetAsInt())
	for _, tc := range []struct {
		enabled   bool
		bytes     string
		wantBytes int
	}{{true, "0", 256 * 1024}, {true, "64", 64}, {true, "256KB", 256 * 1024}, {true, "128", 128}, {true, "-1", 256 * 1024}, {false, "256", 256}} {
		body := fmt.Sprintf("proxy:\n  reduceStream:\n    enabled: %t\n    chunkBytes: %s\n    preAllocFactor: 0.25\n", tc.enabled, tc.bytes)
		require.NoError(t, os.WriteFile(path+".tmp", []byte(body), 0o600))
		require.NoError(t, os.Rename(path+".tmp", path))
		require.Eventually(t, func() bool {
			return cfg.EnableReduceStream.GetAsBool() == tc.enabled && cfg.ReduceStreamChunkBytes.GetAsInt() == tc.wantBytes && cfg.ReduceStreamPreAllocFactor.GetAsFloat() == 0.25
		}, 5*time.Second, 10*time.Millisecond)
	}
}

func TestComponentParam_DataCoordBumpSchemaVersionCompactionParams(t *testing.T) {
	Init()
	params := Get()
	params.Reset(params.DataCoordCfg.BumpSchemaVersionCompactionEnabled.Key)
	params.Reset(params.DataCoordCfg.BumpSchemaVersionCompactionTriggerInterval.Key)
	params.Reset(params.DataCoordCfg.BumpSchemaVersionCompactionSlotUsage.Key)
	t.Cleanup(func() {
		params.Reset(params.DataCoordCfg.BumpSchemaVersionCompactionEnabled.Key)
		params.Reset(params.DataCoordCfg.BumpSchemaVersionCompactionTriggerInterval.Key)
		params.Reset(params.DataCoordCfg.BumpSchemaVersionCompactionSlotUsage.Key)
	})

	assert.False(t, params.DataCoordCfg.BumpSchemaVersionCompactionEnabled.GetAsBool())
	assert.Equal(t, time.Second*20, params.DataCoordCfg.BumpSchemaVersionCompactionTriggerInterval.GetAsDuration(time.Second))
	assert.EqualValues(t, 1, params.DataCoordCfg.BumpSchemaVersionCompactionSlotUsage.GetAsInt64())

	params.Save(params.DataCoordCfg.BumpSchemaVersionCompactionSlotUsage.Key, "5")
	assert.EqualValues(t, 5, params.DataCoordCfg.BumpSchemaVersionCompactionSlotUsage.GetAsInt64())
	params.Save(params.DataCoordCfg.BumpSchemaVersionCompactionSlotUsage.Key, "0")
	assert.EqualValues(t, 1, params.DataCoordCfg.BumpSchemaVersionCompactionSlotUsage.GetAsInt64())
	params.Save(params.DataCoordCfg.BumpSchemaVersionCompactionSlotUsage.Key, "-1")
	assert.EqualValues(t, 1, params.DataCoordCfg.BumpSchemaVersionCompactionSlotUsage.GetAsInt64())
}

func TestComponentParam_IndexTaskPendingLimit(t *testing.T) {
	Init()
	params := Get()
	limit := &params.DataCoordCfg.IndexTaskPendingLimit
	t.Cleanup(func() { params.Reset(limit.Key) })

	for _, tc := range []struct {
		raw  string
		want int
	}{
		{"17", 17},
		{"4096x", 4096},
		{"0", 0},
		{"", 4096},
		{"-1", -1},
		{"9223372036854775808", 4096},
		{"-42", -42},
	} {
		require.NoError(t, params.Save(limit.Key, tc.raw))
		require.Equal(t, tc.want, limit.GetAsInt(), "raw=%q", tc.raw)
	}
}

func TestComponentParam_MaxInProgressIndexTasks(t *testing.T) {
	Init()
	params := Get()
	limit := &params.DataCoordCfg.MaxInProgressIndexTasks
	require.Equal(t, "dataCoord.scheduler.maxInProgressIndexTasks", limit.Key)
	field, ok := reflect.TypeOf(&params.DataCoordCfg).Elem().FieldByName("MaxInProgressIndexTasks")
	require.True(t, ok)
	assert.Equal(t, "true", field.Tag.Get("refreshable"))
	t.Cleanup(func() { params.Reset(limit.Key) })

	assert.Zero(t, limit.GetAsInt())
	for _, value := range []int{8, 2, 0, -1} {
		require.NoError(t, params.Save(limit.Key, fmt.Sprint(value)))
		assert.Equal(t, value, limit.GetAsInt())
	}
}

func TestComponentParam_DataCoordSnapshotExportMaxConcurrentJobs(t *testing.T) {
	Init()
	params := Get()
	key := params.DataCoordCfg.SnapshotExportMaxConcurrentJobs.Key
	params.Reset(key)
	t.Cleanup(func() { params.Reset(key) })

	assert.Equal(t, 1, params.DataCoordCfg.SnapshotExportMaxConcurrentJobs.GetAsInt())

	params.Save(key, "4")
	assert.Equal(t, 4, params.DataCoordCfg.SnapshotExportMaxConcurrentJobs.GetAsInt())

	for _, invalid := range []string{"0", "-1", "invalid"} {
		params.Save(key, invalid)
		assert.Equal(t, 1, params.DataCoordCfg.SnapshotExportMaxConcurrentJobs.GetAsInt(), invalid)
	}
}

func TestComponentParam_DataCoordJSONStatsWriteBatchSize(t *testing.T) {
	Init()
	params := Get()
	item := &params.DataCoordCfg.JSONStatsWriteBatchSize
	legacyKey := item.FallbackKeys[0]
	params.Reset(item.Key)
	params.Reset(legacyKey)
	t.Cleanup(func() {
		params.Reset(item.Key)
		params.Reset(legacyKey)
	})

	assert.EqualValues(t, 81920, item.GetAsInt64())

	params.Save(item.Key, "4096")
	assert.EqualValues(t, 4096, item.GetAsInt64())

	for _, invalid := range []string{"0", "-1", "invalid", "9223372036854775808"} {
		params.Save(item.Key, invalid)
		assert.EqualValues(t, 81920, item.GetAsInt64(), invalid)
	}

	params.Reset(item.Key)
	params.Save(legacyKey, "-1")
	assert.EqualValues(t, 81920, item.GetAsInt64())
}

func TestExprCacheConfig(t *testing.T) {
	base := NewBaseTable(SkipRemote(true), SkipEnv(true))
	t.Cleanup(base.mgr.Close)
	params := proxyConfig{}
	params.init(base)
	require.True(t, params.ExprParseCacheEnabled.GetAsBool())
	require.NoError(t, base.Save(params.ExprParseCacheEnabled.Key, "false"))
	require.False(t, params.ExprParseCacheEnabled.GetAsBool())

	for _, tc := range []struct {
		item     *ParamItem
		fallback int
	}{
		{&params.ExprParseCacheMaxEntries, 1024},
		{&params.ExprParseCacheMaxBytes, 67108864},
		{&params.ExprParseCacheMaxEntryBytes, 8388608},
	} {
		t.Run(tc.item.Key, func(t *testing.T) {
			require.Equal(t, tc.fallback, tc.item.GetAsInt())
			require.NoError(t, base.Save(tc.item.Key, "2"))
			require.Equal(t, 2, tc.item.GetAsInt())
			for _, invalid := range []string{"0", "-1", "invalid", "9223372036854775808"} {
				require.NoError(t, base.Save(tc.item.Key, invalid))
				require.Equal(t, tc.fallback, tc.item.GetAsInt(), invalid)
			}
		})
	}
}

func TestExecuteDQLLimitsConfig(t *testing.T) {
	base := NewBaseTable(SkipRemote(true), SkipEnv(true))
	t.Cleanup(base.mgr.Close)
	params := proxyConfig{}
	params.init(base)

	for _, tc := range []struct {
		item     *ParamItem
		fallback int64
	}{
		{&params.ExecuteDQLMaxTaskNum, 64},
	} {
		t.Run(tc.item.Key, func(t *testing.T) {
			require.Equal(t, tc.fallback, tc.item.GetAsInt64())
			require.NoError(t, base.Save(tc.item.Key, "1"))
			require.EqualValues(t, 1, tc.item.GetAsInt64())
			for _, invalid := range []string{"0", "-1", "invalid", "1.5", "9223372036854775808"} {
				require.NoError(t, base.Save(tc.item.Key, invalid))
				require.Equal(t, tc.fallback, tc.item.GetAsInt64(), invalid)
			}
		})
	}
	require.EqualValues(t, 16, params.ExecuteDQLMaxConcurrencyPerTask.GetAsInt64())
	require.NoError(t, base.Save(params.ExecuteDQLMaxConcurrencyPerTask.Key, "3"))
	require.EqualValues(t, 3, params.ExecuteDQLMaxConcurrencyPerTask.GetAsInt64())
}

func TestMembershipFilterConfig(t *testing.T) {
	base := NewBaseTable(SkipRemote(true))
	params := proxyConfig{}
	params.init(base)

	assert.Equal(t, 64*1024*1024, params.MaxMembershipFilterSize.GetAsInt())
	base.Save(params.MaxMembershipFilterSize.Key, "1048576")
	assert.Equal(t, 1048576, params.MaxMembershipFilterSize.GetAsInt())
	base.Reset(params.MaxMembershipFilterSize.Key)

	assert.Equal(t, int64(DefaultMaxMembershipFilterPlanSize), params.MaxMembershipFilterPlanSize.GetAsInt64())
	base.Save(params.MaxMembershipFilterPlanSize.Key, "1048576")
	assert.Equal(t, int64(1048576), params.MaxMembershipFilterPlanSize.GetAsInt64())
	for _, invalid := range []string{"0", "-1", "invalid", "9223372036854775808"} {
		base.Save(params.MaxMembershipFilterPlanSize.Key, invalid)
		assert.Equal(t, int64(DefaultMaxMembershipFilterPlanSize), params.MaxMembershipFilterPlanSize.GetAsInt64(), invalid)
	}
	base.Reset(params.MaxMembershipFilterPlanSize.Key)

	t.Run("legacy bloom filter keys remain fallbacks", func(t *testing.T) {
		legacySizeKey := params.MaxMembershipFilterSize.FallbackKeys[0]
		base.Save(legacySizeKey, "2097152")
		base.Reset(params.MaxMembershipFilterSize.Key)
		assert.Equal(t, 2*1024*1024, params.MaxMembershipFilterSize.GetAsInt())
		base.Reset(legacySizeKey)
		base.Reset(params.MaxMembershipFilterSize.Key)

		legacyPlanKey := params.MaxMembershipFilterPlanSize.FallbackKeys[0]
		base.Save(legacyPlanKey, "4194304")
		base.Reset(params.MaxMembershipFilterPlanSize.Key)
		assert.Equal(t, int64(4*1024*1024), params.MaxMembershipFilterPlanSize.GetAsInt64())
		base.Reset(legacyPlanKey)
		base.Reset(params.MaxMembershipFilterPlanSize.Key)
	})
}

// TestMembershipFilterSizeFallbackKeys pins the upgrade path for deployments
// tuned under the pre-unification per-kind keys: with the new
// proxy.maxMembershipFilterSize unset, the first fallback key that is
// explicitly set (bloom-first order) supplies the value; an explicitly set new
// key always wins over any fallback.
func TestMembershipFilterSizeFallbackKeys(t *testing.T) {
	Init()
	params := Get()

	t.Run("old bloom key feeds the unified param", func(t *testing.T) {
		params.Save(params.ProxyCfg.MaxMembershipFilterSize.Key, "67108864")
		defer params.Reset(params.ProxyCfg.MaxMembershipFilterSize.Key)
		params.Save("proxy.maxBloomFilterSize", "1048576")
		defer params.Reset("proxy.maxBloomFilterSize")
		assert.Equal(t, int64(1048576), params.ProxyCfg.MaxMembershipFilterSize.GetAsInt64())
	})

	t.Run("explicit new key wins over fallbacks", func(t *testing.T) {
		params.Save(params.ProxyCfg.MaxMembershipFilterSize.Key, "2097152")
		defer params.Reset(params.ProxyCfg.MaxMembershipFilterSize.Key)
		params.Save("proxy.maxBloomFilterSize", "1048576")
		defer params.Reset("proxy.maxBloomFilterSize")
		params.Save("proxy.maxRoaringFilterSize", "3145728")
		defer params.Reset("proxy.maxRoaringFilterSize")
		assert.Equal(t, int64(2097152), params.ProxyCfg.MaxMembershipFilterSize.GetAsInt64())
	})

	t.Run("roaring key is used when bloom key is absent", func(t *testing.T) {
		params.Save(params.ProxyCfg.MaxMembershipFilterSize.Key, "67108864")
		defer params.Reset(params.ProxyCfg.MaxMembershipFilterSize.Key)
		params.Save("proxy.maxRoaringFilterSize", "4194304")
		defer params.Reset("proxy.maxRoaringFilterSize")
		assert.Equal(t, int64(4194304), params.ProxyCfg.MaxMembershipFilterSize.GetAsInt64())
	})

	t.Run("legacy plan key does not widen the per-blob limit", func(t *testing.T) {
		params.Save(params.ProxyCfg.MaxMembershipFilterSize.Key, "67108864")
		defer params.Reset(params.ProxyCfg.MaxMembershipFilterSize.Key)
		params.Save("proxy.maxBloomFilterPlanSize", "134217728")
		defer params.Reset("proxy.maxBloomFilterPlanSize")
		assert.Equal(t, int64(64*1024*1024), params.ProxyCfg.MaxMembershipFilterSize.GetAsInt64())
		assert.Equal(t, int64(128*1024*1024), params.ProxyCfg.MaxMembershipFilterPlanSize.GetAsInt64())
	})
}

func TestProxyEnableAutoLoad(t *testing.T) {
	base := NewBaseTable(SkipRemote(true), SkipEnv(true))
	params := proxyConfig{}
	params.init(base)
	item := &params.EnableAutoLoad

	assert.Equal(t, "proxy.enableAutoLoad", item.Key)
	assert.Equal(t, "false", item.DefaultValue)
	assert.True(t, item.Export)
	assert.False(t, item.GetAsBool())

	assert.NoError(t, base.Save(item.Key, "true"))
	assert.True(t, item.GetAsBool())
	assert.NoError(t, base.Save(item.Key, "false"))
	assert.False(t, item.GetAsBool())
}

func TestProxyEnableByteUsageMetrics(t *testing.T) {
	base := NewBaseTable(SkipRemote(true), SkipEnv(true))
	params := proxyConfig{}
	params.init(base)
	item := &params.EnableByteUsageMetrics

	assert.Equal(t, "proxy.enableByteUsageMetrics", item.Key)
	assert.True(t, item.Export)
	assert.Equal(t, "false", item.DefaultValue)
	assert.False(t, item.GetAsBool())
	assert.NoError(t, base.Save(item.Key, "true"))
	assert.True(t, item.GetAsBool())
	assert.NoError(t, base.Save(item.Key, "false"))
	assert.False(t, item.GetAsBool())
}

func TestQueryCoordAutoRelease(t *testing.T) {
	base := NewBaseTable(SkipRemote(true), SkipEnv(true))
	params := queryCoordConfig{}
	params.init(base)
	for _, name := range []string{"AutoReleaseEnabled", "AutoReleaseTTISeconds", "AutoReleaseCheckInterval", "AutoReleaseConcurrency", "AutoReleaseLRUHighWatermark", "AutoReleaseLRULowWatermark", "AutoReleaseLRUMaxEvictions"} {
		field, ok := reflect.TypeOf(&params).Elem().FieldByName(name)
		assert.True(t, ok)
		assert.Equal(t, "true", field.Tag.Get("refreshable"), name)
	}

	assert.Equal(t, "queryCoord.autoRelease.enabled", params.AutoReleaseEnabled.Key)
	assert.False(t, params.AutoReleaseEnabled.GetAsBool())
	assert.Equal(t, "queryCoord.autoRelease.ttiSeconds", params.AutoReleaseTTISeconds.Key)
	assert.Equal(t, time.Hour, params.AutoReleaseTTISeconds.GetAsDuration(time.Second))
	assert.Equal(t, 10*time.Second, params.AutoReleaseCheckInterval.GetAsDuration(time.Second))
	assert.Equal(t, 16, params.AutoReleaseConcurrency.GetAsInt())
	assert.Equal(t, 85.0, params.AutoReleaseLRUHighWatermark.GetAsFloat())
	assert.Equal(t, 80.0, params.AutoReleaseLRULowWatermark.GetAsFloat())
	assert.Equal(t, 64, params.AutoReleaseLRUMaxEvictions.GetAsInt())
	assert.NoError(t, base.Save(params.AutoReleaseLRUHighWatermark.Key, "95"))
	assert.Equal(t, 95.0, params.AutoReleaseLRUHighWatermark.GetAsFloat())
	assert.NoError(t, base.Save(params.AutoReleaseLRULowWatermark.Key, "85"))
	assert.Equal(t, 85.0, params.AutoReleaseLRULowWatermark.GetAsFloat())
	assert.NoError(t, base.Save(params.AutoReleaseLRUMaxEvictions.Key, "7"))
	assert.Equal(t, 7, params.AutoReleaseLRUMaxEvictions.GetAsInt())
	for _, value := range []string{"invalid", "NaN", "+Inf", "0", "101"} {
		assert.NoError(t, base.Save(params.AutoReleaseLRUHighWatermark.Key, value))
		assert.Equal(t, 85.0, params.AutoReleaseLRUHighWatermark.GetAsFloat())
		assert.NoError(t, base.Save(params.AutoReleaseLRULowWatermark.Key, value))
		assert.Equal(t, 80.0, params.AutoReleaseLRULowWatermark.GetAsFloat())
	}
	for _, value := range []string{"invalid", "0", "-1"} {
		assert.NoError(t, base.Save(params.AutoReleaseLRUMaxEvictions.Key, value))
		assert.Equal(t, 64, params.AutoReleaseLRUMaxEvictions.GetAsInt())
	}
	assert.NoError(t, base.Save(params.AutoReleaseEnabled.Key, "true"))
	assert.True(t, params.AutoReleaseEnabled.GetAsBool())
	assert.NoError(t, base.Save(params.AutoReleaseTTISeconds.Key, "120"))
	assert.Equal(t, 120*time.Second, params.AutoReleaseTTISeconds.GetAsDuration(time.Second))
	assert.NoError(t, base.Save(params.AutoReleaseCheckInterval.Key, "5"))
	assert.Equal(t, 5*time.Second, params.AutoReleaseCheckInterval.GetAsDuration(time.Second))
	assert.NoError(t, base.Save(params.AutoReleaseConcurrency.Key, "4"))
	assert.Equal(t, 4, params.AutoReleaseConcurrency.GetAsInt())

	assert.NoError(t, base.Save(params.AutoReleaseTTISeconds.Key, "0"))
	assert.Equal(t, time.Hour, params.AutoReleaseTTISeconds.GetAsDuration(time.Second))
	assert.NoError(t, base.Save(params.AutoReleaseCheckInterval.Key, "-1"))
	assert.Equal(t, 10*time.Second, params.AutoReleaseCheckInterval.GetAsDuration(time.Second))
	assert.NoError(t, base.Save(params.AutoReleaseConcurrency.Key, "0"))
	assert.Equal(t, 16, params.AutoReleaseConcurrency.GetAsInt())

	// 9,223,372,036 is the largest whole number of seconds that fits time.Duration.
	assert.NoError(t, base.Save(params.AutoReleaseTTISeconds.Key, "9223372037"))
	assert.Equal(t, time.Hour, params.AutoReleaseTTISeconds.GetAsDuration(time.Second))
	assert.NoError(t, base.Save(params.AutoReleaseCheckInterval.Key, "9223372037"))
	assert.Equal(t, 10*time.Second, params.AutoReleaseCheckInterval.GetAsDuration(time.Second))
}

func TestComponentParam_StorageIopsParams(t *testing.T) {
	params := &ComponentParam{}
	params.Init(NewBaseTable(SkipRemote(true), SkipEnv(true)))

	initialRate := &params.CommonCfg.StorageIopsInitialRate
	maxRate := &params.CommonCfg.StorageIopsMaxRate
	assert.Equal(t, "3.0.1", initialRate.Version)
	assert.Equal(t, "3.0.1", maxRate.Version)
	assert.Equal(t, DefaultStorageIopsInitialRate, initialRate.GetAsUint32())
	assert.Equal(t, DefaultStorageIopsMaxRate, maxRate.GetAsUint32())

	assert.NoError(t, params.Save(initialRate.Key, "3000"))
	assert.NoError(t, params.Save(maxRate.Key, "0"))
	assert.Equal(t, uint32(3000), initialRate.GetAsUint32())
	assert.Equal(t, uint32(0), maxRate.GetAsUint32())

	for _, invalid := range []string{"", "-1", "invalid", "4294967296"} {
		assert.NoError(t, params.Save(initialRate.Key, invalid))
		assert.Equal(t, DefaultStorageIopsInitialRate, initialRate.GetAsUint32())
		assert.NoError(t, params.Save(maxRate.Key, invalid))
		assert.Equal(t, DefaultStorageIopsMaxRate, maxRate.GetAsUint32())
	}
}

func TestComponentParam_ParquetReaderBackend(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("MILVUSCONF", dir)
	configFile := filepath.Join(dir, "parquet-backend.yaml")
	require.NoError(t, os.WriteFile(configFile, []byte("common:\n  storage:\n    parquetReaderBackend: auto\n"), 0o600))
	base := NewBaseTable(SkipRemote(true), SkipEnv(true), Files([]string{filepath.Base(configFile)}), Interval(10*time.Millisecond))
	t.Cleanup(base.mgr.Close)
	var cfg commonConfig
	cfg.init(base)
	require.Equal(t, "common.storage.parquetReaderBackend", cfg.StorageParquetReaderBackend.Key)
	require.True(t, cfg.StorageParquetReaderBackend.Forbidden)

	internal, external, err := cfg.ParquetReaderBackends()
	require.NoError(t, err)
	assert.Equal(t, "cpp", internal)
	assert.Equal(t, "rust", external)

	// Non-runtime source reloads must keep the frozen startup value.
	require.NoError(t, os.WriteFile(configFile, []byte("common:\n  storage:\n    parquetReaderBackend: invalid\n"), 0o600))
	require.Eventually(t, func() bool {
		return base.Get(cfg.StorageParquetReaderBackend.Key) == "invalid"
	}, time.Second, 10*time.Millisecond)
	value, raw, err := cfg.StorageParquetReaderBackend.getWithRaw()
	require.NoError(t, err)
	assert.Equal(t, "auto", value)
	assert.Equal(t, "invalid", raw)
	internal, external, err = cfg.ParquetReaderBackends()
	require.NoError(t, err)
	assert.Equal(t, "cpp", internal)
	assert.Equal(t, "rust", external)

	for _, tc := range []struct {
		raw      string
		internal string
		external string
		invalid  bool
	}{
		{" Auto ", "cpp", "rust", false},
		{"RUST", "rust", "rust", false},
		{"cpp", "cpp", "cpp", false},
		{"", "", "", true},
		{"arrow", "", "", true},
	} {
		require.NoError(t, base.Save(cfg.StorageParquetReaderBackend.Key, tc.raw))
		internal, external, err := cfg.ParquetReaderBackends()
		if tc.invalid {
			require.ErrorContains(t, err, cfg.StorageParquetReaderBackend.Key)
			continue
		}
		require.NoError(t, err)
		assert.Equal(t, tc.internal, internal)
		assert.Equal(t, tc.external, external)
	}
}

func TestComponentParam_StorageTalonParams(t *testing.T) {
	params := &ComponentParam{}
	params.Init(NewBaseTable(SkipRemote(true), SkipEnv(true), Files(nil)))
	assert.Empty(t, params.CommonCfg.TalonNamespace())
	require.NoError(t, params.Save("common.cloud.clusterId", "cluster-1"))
	for _, tc := range []struct{ instanceType, classType, want string }{
		{"", "", "others"},
		{"Dedicated", "Tiered", "Tiered"},
		{"VectorLake", "Standard", "VectorLake"},
		{"Tiered", "VectorLake", "others"},
		{"VectorLake", "Tiered", "VectorLake"},
	} {
		require.NoError(t, params.Save("common.cloud.instanceType", tc.instanceType))
		require.NoError(t, params.Save("common.cloud.classType", tc.classType))
		assert.Equal(t, "cluster-1-"+tc.want+"-all", params.CommonCfg.TalonNamespace(),
			"instanceType=%q, classType=%q", tc.instanceType, tc.classType)
	}
	require.NoError(t, params.Reset("common.cloud.clusterId"))
	assert.Empty(t, params.CommonCfg.TalonNamespace())
	assert.False(t, params.CommonCfg.StorageTalonEnableForExternalTable.GetAsBool())
	assert.Equal(t, uint32(524288), params.CommonCfg.StorageTalonSmallReadThreshold.GetAsUint32())
	for _, tc := range []struct {
		item    *ParamItem
		valid   string
		want    uint32
		invalid []string
	}{
		{&params.CommonCfg.StorageTalonMode, "2", 2, []string{"-1", "3", "4294967296", "invalid"}},
		{&params.CommonCfg.StorageTalonSmallReadThreshold, "65536", 65536, []string{"0", "1048577", "4294967296"}},
		{&params.CommonCfg.StorageTalonBlockSize, "8388608", 8388608, []string{"0", "-1", "4294967296"}},
		{&params.CommonCfg.StorageTalonMaxIdlePerAddr, "32", 32, []string{"0", "-1", "4294967296"}},
	} {
		t.Run(tc.item.Key, func(t *testing.T) {
			require.NoError(t, params.Save(tc.item.Key, tc.valid))
			assert.Equal(t, tc.want, tc.item.GetAsUint32())
			for _, invalid := range tc.invalid {
				require.NoError(t, params.Save(tc.item.Key, invalid))
				assert.Panics(t, func() { tc.item.GetAsUint32() }, invalid)
			}
			require.NoError(t, params.Reset(tc.item.Key))
		})
	}
}

func TestComponentParam_StorageTalonEnabledStages(t *testing.T) {
	t.Run("yaml_list", func(t *testing.T) {
		for _, tc := range []struct {
			stages string
			mask   uint32
		}{{"load_open", 1}, {"manifest", 2}, {"load_open, manifest", 3}} {
			t.Run(tc.stages, func(t *testing.T) {
				dir := t.TempDir()
				t.Setenv("MILVUSCONF", dir)
				file := filepath.Join(dir, "talon.yaml")
				require.NoError(t, os.WriteFile(file, []byte("common:\n  storage:\n    talon:\n      enabledStages: ["+tc.stages+"]\n"), 0o600))
				params := &ComponentParam{}
				params.Init(NewBaseTable(SkipRemote(true), SkipEnv(true), Files([]string{"talon.yaml"})))
				assert.Equal(t, tc.mask, params.CommonCfg.StorageTalonEnabledStages.GetAsUint32())
			})
		}
	})
	for _, tc := range []struct {
		name   string
		stages string
		mask   uint32
		suffix string
	}{
		{name: "default", mask: ^uint32(0), suffix: "all"},
		{name: "all", stages: "all", mask: ^uint32(0), suffix: "all"},
		{name: "load_open", stages: "load_open", mask: 1, suffix: "meta"},
		{name: "trimmed", stages: " load_open ", mask: 1, suffix: "meta"},
		{name: "repeated", stages: "load_open,load_open", mask: 1, suffix: "meta"},
		{name: "manifest", stages: "manifest", mask: 2, suffix: "meta"},
		{name: "combined", stages: "load_open,manifest", mask: 3, suffix: "meta"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := NewBaseTable(SkipRemote(true), SkipEnv(true), Files(nil))
			if tc.stages != "" {
				require.NoError(t, base.Save("common.storage.talon.enabledStages", tc.stages))
			}
			params := &ComponentParam{}
			params.Init(base)
			assert.Equal(t, tc.mask, params.CommonCfg.StorageTalonEnabledStages.GetAsUint32())
			require.NoError(t, params.Save("common.cloud.instanceType", "dedicated"))
			require.NoError(t, params.Save("common.cloud.classType", "standard"))
			assert.Empty(t, params.CommonCfg.TalonNamespace())
			require.NoError(t, params.Save("common.cloud.clusterId", "cluster-1"))
			assert.Equal(t, "cluster-1-others-"+tc.suffix, params.CommonCfg.TalonNamespace())
			// Parsing the stage policy must not rewrite the mode that is sent
			// alongside it in StorageConfig.
			for _, mode := range []uint32{0, 1, 2} {
				require.NoError(t, params.Save(params.CommonCfg.StorageTalonMode.Key, fmt.Sprint(mode)))
				assert.Equal(t, mode, params.CommonCfg.StorageTalonMode.GetAsUint32())
			}
		})
	}
	for _, invalid := range []string{"", " ", "unknown", "1", "all,load_open", "load_open,all", "all,all", "load_open,", ",load_open"} {
		t.Run("invalid_"+invalid, func(t *testing.T) {
			base := NewBaseTable(SkipRemote(true), SkipEnv(true), Files(nil))
			require.NoError(t, base.Save("common.storage.talon.enabledStages", invalid))
			assert.PanicsWithValue(t,
				fmt.Sprintf("invalid common.storage.talon.enabledStages: %q", invalid),
				func() { (&ComponentParam{}).Init(base) })
		})
	}
}

func TestLoadAdmissionAsyncMemoryDefault(t *testing.T) {
	pt := &ComponentParam{}
	pt.Init(NewBaseTable(SkipRemote(true), SkipEnv(true), Files(nil)))
	assert.EqualValues(t, 2*1024*1024*1024, pt.QueryNodeCfg.LoadTransientBudgetBytes.GetAsInt64())
}

func TestResolveLoadAdmissionLimits(t *testing.T) {
	pt := &ComponentParam{}
	pt.Init(NewBaseTable(SkipRemote(true), SkipEnv(true), Files(nil)))
	cpuSlots := int64(DefaultLoadAdmissionSlotsPerCPU * hardware.GetCPUNum())
	for _, enabled := range []bool{false, true} {
		for _, memory := range []string{"", "0", "67108864", "2147483648"} {
			for _, slots := range []string{"", "0", "7", fmt.Sprint(cpuSlots)} {
				t.Run(fmt.Sprintf("enabled=%v/memory=%s/slots=%s", enabled, memory, slots), func(t *testing.T) {
					expected := func(item *ParamItem, value string, asyncDefault int64) int64 {
						if value != "" {
							require.NoError(t, pt.Save(item.Key, value))
							return getAsInt64(value)
						}
						require.NoError(t, pt.Reset(item.Key))
						if enabled {
							return asyncDefault
						}
						return 0
					}
					wantMemory := expected(&pt.QueryNodeCfg.LoadTransientBudgetBytes, memory, 2*1024*1024*1024)
					wantSlots := expected(&pt.QueryNodeCfg.LoadAdmissionSlots, slots, cpuSlots)
					gotMemory, gotSlots := pt.QueryNodeCfg.ResolveLoadAdmissionLimits(enabled)
					assert.Equal(t, wantMemory, gotMemory)
					assert.Equal(t, wantSlots, gotSlots)
				})
			}
		}
	}
}

func TestResolveLoadAdmissionLimitsInvalidConfiguration(t *testing.T) {
	pt := &ComponentParam{}
	pt.Init(NewBaseTable(SkipRemote(true), SkipEnv(true), Files(nil)))
	for _, enabled := range []bool{false, true} {
		for _, invalid := range []string{"typo", "", "1.5", "9223372036854775808", "-1"} {
			t.Run(fmt.Sprintf("enabled=%v/value=%q", enabled, invalid), func(t *testing.T) {
				require.NoError(t, pt.Save(pt.QueryNodeCfg.LoadTransientBudgetBytes.Key, invalid))
				require.NoError(t, pt.Save(pt.QueryNodeCfg.LoadAdmissionSlots.Key, invalid))
				memory, slots := pt.QueryNodeCfg.ResolveLoadAdmissionLimits(enabled)
				assert.EqualValues(t, DefaultLoadTransientBudgetBytes, memory)
				assert.EqualValues(t, DefaultLoadAdmissionSlotsPerCPU*hardware.GetCPUNum(), slots)
			})
		}
	}
}

func TestResolveLoadAdmissionLimitsPreservesConfiguredSources(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("MILVUSCONF", dir)
	file := filepath.Join(dir, "load-admission.yaml")
	require.NoError(t, os.WriteFile(file, []byte("queryNode:\n  segcore:\n    load:\n      admission:\n        transientBudgetBytes: 0\n        slots: 9\n"), 0o600))
	pt := &ComponentParam{}
	pt.Init(NewBaseTable(SkipRemote(true), SkipEnv(true), Files([]string{filepath.Base(file)})))
	for _, enabled := range []bool{false, true} {
		memory, slots := pt.QueryNodeCfg.ResolveLoadAdmissionLimits(enabled)
		assert.Zero(t, memory, "file-sourced explicit zero must not select the async default")
		assert.EqualValues(t, 9, slots)
	}
	require.NoError(t, pt.Save(pt.QueryNodeCfg.LoadTransientBudgetBytes.Key, "1234"))
	memory, _ := pt.QueryNodeCfg.ResolveLoadAdmissionLimits(false)
	assert.EqualValues(t, 1234, memory)
	require.NoError(t, pt.Reset(pt.QueryNodeCfg.LoadTransientBudgetBytes.Key))
	memory, _ = pt.QueryNodeCfg.ResolveLoadAdmissionLimits(true)
	assert.Zero(t, memory, "reset must reveal the file's explicit zero")

	t.Setenv("MILVUS_CONF_QUERYNODE_SEGCORE_LOAD_ADMISSION_TRANSIENTBUDGETBYTES", "4096")
	t.Setenv("MILVUS_CONF_QUERYNODE_SEGCORE_LOAD_ADMISSION_SLOTS", "0")
	envPt := &ComponentParam{}
	envPt.Init(NewBaseTable(SkipRemote(true), Files(nil)))
	for _, enabled := range []bool{false, true} {
		memory, slots := envPt.QueryNodeCfg.ResolveLoadAdmissionLimits(enabled)
		assert.EqualValues(t, 4096, memory)
		assert.Zero(t, slots, "environment-sourced explicit zero must remain unlimited")
	}
}

func TestLocalFileIOWorkers(t *testing.T) {
	patch := mockey.Mock(hardware.GetCPUNum).Return(50).Build()
	defer patch.UnPatch()
	base := NewBaseTable(SkipRemote(true), SkipEnv(true), Files(nil))
	t.Cleanup(base.mgr.Close)
	params := &ComponentParam{}
	params.Init(base)
	cfg := &params.QueryNodeCfg
	require.False(t, cfg.LocalFileIOThreadPoolSizeFactor.Export)
	require.Equal(t, "queryNode.segcore.load.localFileIO.threadPoolSizeFactor", cfg.LocalFileIOThreadPoolSizeFactor.Key)
	require.NoError(t, params.Save("common.diskWriteNumThreads", "0"))
	require.Equal(t, 50, cfg.LocalFileIOWorkers())
	for ratio, want := range map[string]int{
		"0": 0, "0.14": 7, "0.1401": 8, "2": 100, "0.001": 1,
		"-1": 50, "invalid": 50, "NaN": 50, "Inf": 50, "1e30": 50,
	} {
		require.NoError(t, params.Save(cfg.LocalFileIOThreadPoolSizeFactor.Key, ratio))
		assert.Equal(t, want, cfg.LocalFileIOWorkers(), ratio)
	}
}

func TestLocalFileIOCustomYAML(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("MILVUSCONF", dir)
	const config = `queryNode:
  segcore:
    load:
      localFileIO:
        threadPoolSizeFactor: 0
        writeMode: direct
        writeBufferSizeKb: 128
        rateLimiter:
          refillPeriodUs: 50000
          avgKBps: 4096
          maxBurstKBps: 8192
          highPriorityRatio: 4
          middlePriorityRatio: 2
          lowPriorityRatio: 1
`
	require.NoError(t, os.WriteFile(filepath.Join(dir, "milvus.yaml"), []byte(config), 0o600))
	base := NewBaseTable(SkipRemote(true), SkipEnv(true), Files([]string{"milvus.yaml"}))
	t.Cleanup(base.mgr.Close)
	params := &ComponentParam{}
	params.Init(base)
	require.Equal(t, DiskWriterSettings{
		Workers: 0, Mode: "direct", BufferSizeKb: 128,
		RefillPeriodUs: 50000, AvgKBps: 4096, MaxBurstKBps: 8192,
		HighPriorityRatio: 4, MiddlePriorityRatio: 2, LowPriorityRatio: 1,
	}, params.QueryNodeCfg.ResolveDiskWriterSettings())
}

func TestQueryNodeDiskWriteFallback(t *testing.T) {
	base := NewBaseTable(SkipRemote(true), SkipEnv(true), Files(nil))
	t.Cleanup(base.mgr.Close)
	params := &ComponentParam{}
	params.Init(base)
	cfg := &params.QueryNodeCfg
	require.NoError(t, params.Save("common.diskWriteMode", "direct"))
	require.NoError(t, params.Save("common.diskWriteBufferSizeKb", "128"))
	require.Equal(t, "direct", cfg.DiskWriteMode.GetValue())
	require.EqualValues(t, 128, cfg.ResolveDiskWriterSettings().BufferSizeKb)

	item := &cfg.DiskWriteRateLimiterAvgKBps
	const legacy = "common.diskWriteRateLimiter.avgKBps"
	require.NoError(t, params.Save(item.Key, item.DefaultValue))
	require.NoError(t, params.Save(legacy, "128"))
	// A delayed numeric cache write must not hide a changed legacy limit.
	require.True(t, base.mgr.CASCachedValue(item.Key, item.DefaultValue, int64(512)))
	require.EqualValues(t, 128, cfg.ResolveDiskWriterSettings().AvgKBps)
	require.NoError(t, params.Save(item.Key, "256"))
	require.EqualValues(t, 256, cfg.ResolveDiskWriterSettings().AvgKBps)
}

func TestQueryNodeLoadConfigKeys(t *testing.T) {
	pt := &ComponentParam{}
	pt.Init(NewBaseTable(SkipRemote(true), SkipEnv(true), Files(nil)))
	cfg := &pt.QueryNodeCfg
	for _, tc := range []struct {
		item       *ParamItem
		key        string
		removedKey string
		value      string
	}{
		{&cfg.LoadAsyncReadEnabled, "queryNode.segcore.load.asyncReadEnabled", "queryNode.segcore.storageV2.enableAsyncLoad", "false"},

		{&cfg.LoadTransientBudgetBytes, "queryNode.segcore.load.admission.transientBudgetBytes", "common.loadTransientBudgetBytes", "1234"},
		{&cfg.LoadAdmissionSlots, "queryNode.segcore.load.admission.slots", "common.loadAdmissionSlots", "9"},
		{&cfg.LoadFieldDataCellTargetSizeBytes, "queryNode.segcore.load.fieldData.cellTargetSizeBytes", "queryNode.segcore.storageV2.cellTargetSizeBytes", "8388608"},
		{&cfg.LoadFieldDataReadWindowSizeBytes, "queryNode.segcore.load.fieldData.readWindowSizeBytes", "queryNode.segcore.storageV2.asyncLoadReadWindowSizeBytes", "33554432"},
	} {
		t.Run(tc.key, func(t *testing.T) {
			assert.Equal(t, tc.key, tc.item.Key)
			assert.False(t, tc.item.Export)
			before := tc.item.GetValue()
			require.NoError(t, pt.Save(tc.removedKey, tc.value))
			assert.Equal(t, before, tc.item.GetValue(), "removed keys must not act as aliases")
			require.NoError(t, pt.Save(tc.key, tc.value))
			assert.Equal(t, tc.value, tc.item.GetValue())
			require.NoError(t, pt.Remove(tc.key))
			assert.Equal(t, before, tc.item.GetValue())
		})
	}
}

func TestLoadWorkerLimits(t *testing.T) {
	cores := 64
	patch := mockey.Mock(hardware.GetCPUNum).To(func() int { return cores }).Build()
	defer patch.UnPatch()
	base := NewBaseTable(SkipRemote(true), SkipEnv(true), Files(nil))
	t.Cleanup(base.mgr.Close)
	pt := &ComponentParam{}
	pt.Init(base)
	cfg := &pt.QueryNodeCfg
	pool, async := cfg.LoadPoolSize.Key, cfg.AsyncLoadExecutorSize.Key
	sink := mlog.CaptureGlobalLogs(t, &mlog.Config{Level: "warn", Format: "json"})

	require.Equal(t, 320, cfg.LoadPoolSize.GetAsInt())
	require.NotContains(t, sink.String(), pool)
	require.NoError(t, pt.Save(pool, "16"))
	require.NoError(t, pt.Save(async, "16"))
	require.Equal(t, 1024, cfg.LoadPoolSize.GetAsInt())
	require.Equal(t, 1024, cfg.AsyncLoadExecutorSize.GetAsInt())

	require.NoError(t, pt.Save(pool, "64"))
	require.NoError(t, pt.Save(async, "16.001"))
	require.Equal(t, 320, cfg.LoadPoolSize.GetAsInt())
	require.Equal(t, 128, cfg.AsyncLoadExecutorSize.GetAsInt())
	require.Contains(t, sink.String(), pool)
	require.Contains(t, sink.String(), async)
	require.NoError(t, pt.Save(async, "malformed-pool-value"))
	require.Equal(t, 128, cfg.AsyncLoadExecutorSize.GetAsInt())
	require.NotContains(t, sink.String(), "malformed-pool-value")
	require.Contains(t, sink.String(), `"workers":128`)

	cores = 1024
	require.NoError(t, pt.Save(pool, "5"))
	require.NoError(t, pt.Save(async, "2"))
	require.Equal(t, 1024, cfg.LoadPoolSize.GetAsInt())
	require.Equal(t, 1024, cfg.AsyncLoadExecutorSize.GetAsInt())
}

func TestQueryNodeLoadMaxPendingPlans(t *testing.T) {
	params := &ComponentParam{}
	base := NewBaseTable(SkipRemote(true))
	t.Cleanup(base.mgr.Close)
	params.Init(base)
	item := &params.QueryNodeCfg.LoadMaxPendingPlans
	require.Equal(t, "queryNode.load.scheduler.maxPendingPlans", item.Key)
	require.Equal(t, -1, item.GetAsInt())
	for _, value := range []string{"0", "-2", "bad", "1.5", "65537", "1073741824", "999999999999999999999999"} {
		require.NoError(t, params.Save(item.Key, value))
		require.Equal(t, -1, item.GetAsInt(), value)
	}
	require.NoError(t, params.Save(item.Key, "32"))
	require.Equal(t, 32, item.GetAsInt())
	require.NoError(t, params.Save(item.Key, "-1"))
	require.Equal(t, -1, item.GetAsInt())
	field, ok := reflect.TypeOf(&params.QueryNodeCfg).Elem().FieldByName("LoadMaxPendingPlans")
	require.True(t, ok)
	require.Equal(t, "true", field.Tag.Get("refreshable"))
}

func TestQueryNodeLoadMaxInflightRatio(t *testing.T) {
	params := &ComponentParam{}
	base := NewBaseTable(SkipRemote(true), SkipEnv(true), Files([]string{}))
	t.Cleanup(base.mgr.Close)
	params.Init(base)
	item := &params.QueryNodeCfg.LoadMaxInflightRatio
	require.Equal(t, "queryNode.load.scheduler.maxInflightRatio", item.Key)
	require.Zero(t, item.GetAsFloat())
	for _, value := range []string{"-0.1", "bad", "NaN", "+Inf", "-Inf", "1e309", ""} {
		require.NoError(t, params.Save(item.Key, value))
		require.Zero(t, item.GetAsFloat(), value)
	}
	for _, value := range []string{"0", "0.25", "1", "2.0"} {
		require.NoError(t, params.Save(item.Key, value))
		require.Equal(t, value, item.GetValue())
	}
	require.NoError(t, params.Reset(item.Key))
	require.Zero(t, item.GetAsFloat())
	field, ok := reflect.TypeOf(&params.QueryNodeCfg).Elem().FieldByName("LoadMaxInflightRatio")
	require.True(t, ok)
	require.Equal(t, "true", field.Tag.Get("refreshable"))
}

func TestComponentParam_LazyColumnGroupEnabled(t *testing.T) {
	Init()
	params := Get()
	item := &params.QueryNodeCfg.TieredLazyColumnGroupEnabled
	t.Cleanup(func() { params.Reset(item.Key) })

	assert.Equal(t, "queryNode.segcore.tieredStorage.lazyColumnGroupEnabled", item.Key)
	assert.Equal(t, "false", item.DefaultValue)
	assert.True(t, item.Export)
	assert.False(t, item.GetAsBool())

	assert.NoError(t, params.Save(item.Key, "true"))
	assert.True(t, item.GetAsBool())
	assert.NoError(t, params.Save(item.Key, "false"))
	assert.False(t, item.GetAsBool())
}

func TestTieredLazyIndexSlotConfig(t *testing.T) {
	params := &ComponentParam{}
	params.Init(NewBaseTable(SkipRemote(true), SkipEnv(true), Files(nil)))
	item := &params.QueryNodeCfg.TieredLazyIndexSlotEnabled

	assert.Equal(t, "queryNode.segcore.tieredStorage.lazyIndexSlotEnabled", item.Key)
	assert.Equal(t, "false", item.DefaultValue)
	assert.True(t, item.Export)
	assert.False(t, item.GetAsBool())
	require.NoError(t, params.Save(item.Key, "true"))
	assert.True(t, item.GetAsBool())
	require.NoError(t, params.Save(item.Key, "false"))
	assert.False(t, item.GetAsBool())
}

func TestComponentParam_MaterializeEnabled(t *testing.T) {
	Init()
	params := Get()
	item := &params.ProxyCfg.MaterializeEnabled
	t.Cleanup(func() { params.Reset(item.Key) })

	assert.Equal(t, "proxy.materialize.enabled", item.Key)
	assert.Equal(t, "false", item.DefaultValue)
	assert.False(t, item.Export)
	assert.Nil(t, item.VersionGateSwitcher)
	assert.False(t, item.GetAsBool())

	assert.NoError(t, params.Save(item.Key, "true"))
	assert.True(t, item.GetAsBool())
}

func TestComponentParam_IDFLazyLoadSealedStats(t *testing.T) {
	Init()
	params := Get()
	item := &params.QueryViewCfg.IDFLazyLoadSealedStats
	t.Cleanup(func() { params.Reset(item.Key) })

	assert.Equal(t, "queryView.idfOracle.lazyLoadSealedStats", item.Key)
	assert.Equal(t, "false", item.DefaultValue)
	assert.True(t, item.Export)
	assert.False(t, item.GetAsBool())

	assert.NoError(t, params.Save(item.Key, "true"))
	assert.True(t, item.GetAsBool())
	assert.NoError(t, params.Save(item.Key, "false"))
	assert.False(t, item.GetAsBool())
}

func TestComponentParam_IDFSealedStatsLoadConcurrencyRatio(t *testing.T) {
	Init()
	params := Get()
	item := &params.QueryViewCfg.IDFSealedStatsLoadConcurrencyRatio
	t.Cleanup(func() { params.Reset(item.Key) })

	assert.Equal(t, "queryView.idfOracle.sealedStatsLoadConcurrencyRatio", item.Key)
	assert.Equal(t, "4", item.DefaultValue)
	assert.True(t, item.Export)
	assert.Equal(t, 4.0, item.GetAsFloat())

	assert.NoError(t, params.Save(item.Key, "2.5"))
	assert.Equal(t, 2.5, item.GetAsFloat())
	assert.NoError(t, params.Save(item.Key, "0"))
	assert.Equal(t, 1.0, item.GetAsFloat())
}

func TestComponentParam_QueryViewConcurrency(t *testing.T) {
	params := &ComponentParam{}
	base := NewBaseTable(SkipRemote(true))
	t.Cleanup(base.mgr.Close)
	params.Init(base)
	for _, test := range []struct {
		name string
		key  string
		item *ParamItem
	}{
		{name: "transform log drain", key: "queryNode.queryView.transformLogDrainConcurrencyRatio", item: &params.QueryNodeCfg.QueryViewTransformLogDrainConcurrency},
		{name: "transform log stream catch-up", key: "streaming.transformLog.catchupConcurrencyRatioPerPChannel", item: &params.StreamingCfg.TransformLogCatchupConcurrencyPerPChannel},
		{name: "live event dispatch", key: "streaming.queryView.liveEventDispatchConcurrencyRatioPerPChannel", item: &params.StreamingCfg.QueryViewLiveEventDispatchConcurrencyPerPChannel},
	} {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.key, test.item.Key)
			require.Equal(t, "0.25", test.item.DefaultValue)
			require.Equal(t, "3.1.0", test.item.Version)
			for _, cpuCount := range []int{1, 3, 4, 8, 10} {
				t.Run(fmt.Sprint(cpuCount), func(t *testing.T) {
					patch := mockey.Mock(hardware.GetCPUNum).Return(cpuCount).Build()
					defer patch.UnPatch()
					require.NoError(t, params.Reset(test.key))
					require.Equal(t, max(1, cpuCount/4), test.item.GetAsInt())
					for _, ratio := range []struct {
						value string
						want  int
					}{
						{value: "0.5", want: max(1, cpuCount/2)},
						{value: "2", want: cpuCount * 2},
						{value: "0", want: 1},
						{value: "-1", want: 1},
					} {
						require.NoError(t, params.Save(test.key, ratio.value))
						require.Equal(t, ratio.want, test.item.GetAsInt())
					}
				})
			}
		})
	}
}

func TestComponentParam(t *testing.T) {
	params := &ComponentParam{}
	params.Init(NewBaseTable(SkipRemote(true), SkipEnv(true)))

	t.Run("query node zero copy config key", func(t *testing.T) {
		assert.Equal(t, "queryNode.search.enableResultZeroCopy", params.QueryNodeCfg.EnableResultZeroCopy.Key)
	})

	t.Run("query node mmap writeback config", func(t *testing.T) {
		item := &params.QueryNodeCfg.MmapWriteback
		t.Cleanup(func() {
			params.Reset(item.Key)
		})

		assert.Equal(t, "queryNode.mmap.writeback", item.Key)
		assert.False(t, item.Export)
		assert.False(t, item.GetAsBool())

		params.Save(item.Key, "true")
		assert.True(t, item.GetAsBool())
	})

	t.Run("query node async read config", func(t *testing.T) {
		item := &params.QueryNodeCfg.LoadAsyncReadEnabled
		t.Cleanup(func() {
			params.Reset(item.Key)
		})

		assert.Equal(t, "queryNode.segcore.load.asyncReadEnabled", item.Key)
		assert.False(t, item.Export)
		assert.True(t, item.GetAsBool())

		require.NoError(t, params.Save(item.Key, "false"))
		assert.False(t, item.GetAsBool())
		require.NoError(t, params.Reset(item.Key))
		assert.True(t, item.GetAsBool())
	})

	t.Run("query node field data read window config", func(t *testing.T) {
		item := &params.QueryNodeCfg.LoadFieldDataReadWindowSizeBytes
		t.Cleanup(func() {
			params.Reset(item.Key)
		})

		assert.Equal(t, "queryNode.segcore.load.fieldData.readWindowSizeBytes", item.Key)
		assert.False(t, item.Export)
		assert.EqualValues(t, 16*1024*1024, item.GetAsInt64())

		params.Save(item.Key, "0")
		assert.EqualValues(t, 16*1024*1024, item.GetAsInt64())
		params.Save(item.Key, "-1")
		assert.EqualValues(t, 16*1024*1024, item.GetAsInt64())
		params.Save(item.Key, "16MiB")
		assert.EqualValues(t, 16*1024*1024, item.GetAsInt64())
		params.Save(item.Key, "9223372036854775808")
		assert.EqualValues(t, 16*1024*1024, item.GetAsInt64())
		params.Save(item.Key, "33554432")
		assert.EqualValues(t, 32*1024*1024, item.GetAsInt64())
	})

	t.Run("query node load admission config", func(t *testing.T) {
		Params := &params.QueryNodeCfg

		assert.False(t, Params.LoadTransientBudgetBytes.Export)
		defer params.Reset(Params.LoadTransientBudgetBytes.Key)
		assert.Equal(t, int64(DefaultLoadTransientBudgetBytes), Params.LoadTransientBudgetBytes.GetAsInt64())
		params.Save(Params.LoadTransientBudgetBytes.Key, "-1")
		assert.Equal(t, int64(DefaultLoadTransientBudgetBytes), Params.LoadTransientBudgetBytes.GetAsInt64())
		params.Save(Params.LoadTransientBudgetBytes.Key, "67108864")
		assert.Equal(t, int64(67108864), Params.LoadTransientBudgetBytes.GetAsInt64())

		assert.False(t, Params.LoadAdmissionSlots.Export)
		defer params.Reset(Params.LoadAdmissionSlots.Key)
		assert.Equal(t, int64(20*hardware.GetCPUNum()), Params.LoadAdmissionSlots.GetAsInt64())
		params.Save(Params.LoadAdmissionSlots.Key, "-1")
		assert.Equal(t, int64(20*hardware.GetCPUNum()), Params.LoadAdmissionSlots.GetAsInt64())
		params.Save(Params.LoadAdmissionSlots.Key, "16")
		assert.Equal(t, int64(16), Params.LoadAdmissionSlots.GetAsInt64())
		params.Save(Params.LoadAdmissionSlots.Key, "0")
		assert.Equal(t, int64(0), Params.LoadAdmissionSlots.GetAsInt64())
	})

	t.Run("test commonConfig", func(t *testing.T) {
		Params := &params.CommonCfg

		assert.NotEqual(t, Params.DefaultPartitionName.GetValue(), "")
		t.Logf("default partition name = %s", Params.DefaultPartitionName.GetValue())

		assert.NotEqual(t, Params.DefaultIndexName.GetValue(), "")
		t.Logf("default index name = %s", Params.DefaultIndexName.GetValue())

		assert.NotEqual(t, Params.SimdType.GetValue(), "")
		t.Logf("knowhere simd type = %s", Params.SimdType.GetValue())

		assert.Equal(t, Params.IndexSliceSize.GetAsInt64(), int64(DefaultIndexSliceSize))
		t.Logf("knowhere index slice size = %d", Params.IndexSliceSize.GetAsInt64())

		assert.Equal(t, int64(0), Params.ArrowReaderHoleSizeLimitBytes.GetAsInt64())
		assert.Equal(t, int64(0), Params.ArrowReaderRangeSizeLimitBytes.GetAsInt64())
		params.Save(Params.ArrowReaderHoleSizeLimitBytes.Key, "1048576")
		params.Save(Params.ArrowReaderRangeSizeLimitBytes.Key, "67108864")
		assert.Equal(t, int64(1048576), Params.ArrowReaderHoleSizeLimitBytes.GetAsInt64())
		assert.Equal(t, int64(67108864), Params.ArrowReaderRangeSizeLimitBytes.GetAsInt64())

		assert.Equal(t, int32(-1), Params.StorageReaderThreadPoolSize.GetAsInt32())
		assert.Equal(t, int64(4), Params.ReadBatchCount.GetAsInt64())
		assert.Equal(t, int64(4), Params.WriteBufferCoefficient.GetAsInt64())
		assert.Equal(t, int64(32), Params.WriterMemorySizeInMB.GetAsInt64())
		params.Save(Params.StorageReaderThreadPoolSize.Key, "16")
		assert.Equal(t, int32(16), Params.StorageReaderThreadPoolSize.GetAsInt32())

		defer params.Reset(Params.ExternalVectorPartialNullPolicy.Key)
		assert.Equal(t, "error", Params.ExternalVectorPartialNullPolicy.GetValue())
		params.Save(Params.ExternalVectorPartialNullPolicy.Key, "null")
		assert.Equal(t, "null", Params.ExternalVectorPartialNullPolicy.GetValue())

		defer params.Reset(Params.ExternalSparseConversionMemoryLimit.Key)
		assert.Equal(t, int64(256<<20), Params.ExternalSparseConversionMemoryLimit.GetAsInt64())
		params.Save(Params.ExternalSparseConversionMemoryLimit.Key, "536870912")
		assert.Equal(t, int64(512<<20), Params.ExternalSparseConversionMemoryLimit.GetAsInt64())

		assert.Equal(t, Params.GracefulTime.GetAsInt64(), int64(DefaultGracefulTime))
		t.Logf("default grafeful time = %d", Params.GracefulTime.GetAsInt64())

		assert.Equal(t, Params.GracefulStopTimeout.GetAsInt64(), int64(DefaultGracefulStopTimeout))
		assert.Equal(t, params.QueryNodeCfg.GracefulStopTimeout.GetAsInt64(), Params.GracefulStopTimeout.GetAsInt64())
		assert.Equal(t, params.DataNodeCfg.GracefulStopTimeout.GetAsInt64(), Params.GracefulStopTimeout.GetAsInt64())
		t.Logf("default grafeful stop timeout = %d", Params.GracefulStopTimeout.GetAsInt())
		params.Save(Params.GracefulStopTimeout.Key, "50")
		assert.Equal(t, Params.GracefulStopTimeout.GetAsInt64(), int64(50))

		// -- rootcoord --
		assert.Equal(t, Params.RootCoordTimeTick.GetValue(), "by-dev-rootcoord-timetick")
		t.Logf("rootcoord timetick channel = %s", Params.RootCoordTimeTick.GetValue())

		assert.Equal(t, Params.RootCoordStatistics.GetValue(), "by-dev-rootcoord-statistics")
		t.Logf("rootcoord statistics channel = %s", Params.RootCoordStatistics.GetValue())

		assert.Equal(t, Params.RootCoordDml.GetValue(), "by-dev-rootcoord-dml")
		t.Logf("rootcoord dml channel = %s", Params.RootCoordDml.GetValue())

		// -- querycoord --
		assert.Equal(t, Params.QueryCoordTimeTick.GetValue(), "by-dev-queryTimeTick")
		t.Logf("querycoord timetick channel = %s", Params.QueryCoordTimeTick.GetValue())

		// -- datacoord --
		assert.Equal(t, Params.DataCoordTimeTick.GetValue(), "by-dev-datacoord-timetick-channel")
		t.Logf("datacoord timetick channel = %s", Params.DataCoordTimeTick.GetValue())

		assert.Equal(t, Params.DataCoordSegmentInfo.GetValue(), "by-dev-segment-info-channel")
		t.Logf("datacoord segment info channel = %s", Params.DataCoordSegmentInfo.GetValue())

		assert.Equal(t, Params.DataCoordSubName.GetValue(), "by-dev-dataCoord")
		t.Logf("datacoord subname = %s", Params.DataCoordSubName.GetValue())

		assert.Equal(t, Params.DataNodeSubName.GetValue(), "by-dev-dataNode")
		t.Logf("datanode subname = %s", Params.DataNodeSubName.GetValue())

		assert.Equal(t, Params.SessionTTL.GetAsInt64(), int64(DefaultSessionTTL))
		t.Logf("default session TTL time = %d", Params.SessionTTL.GetAsInt64())
		assert.Equal(t, Params.SessionRetryTimes.GetAsInt64(), int64(DefaultSessionRetryTimes))
		t.Logf("default session retry times = %d", Params.SessionRetryTimes.GetAsInt64())

		params.Save("common.security.superUsers", "super1,super2,super3")
		assert.Equal(t, []string{"super1", "super2", "super3"}, Params.SuperUsers.GetAsStrings())

		assert.Equal(t, "Milvus", Params.DefaultRootPassword.GetValue())
		params.Save("common.security.defaultRootPassword", "defaultMilvus")
		assert.Equal(t, "defaultMilvus", Params.DefaultRootPassword.GetValue())

		assert.Equal(t, "bcrypt", Params.PasswordHashAlgorithm.GetValue())

		params.Save("common.security.superUsers", "")
		assert.Equal(t, []string{}, Params.SuperUsers.GetAsStrings())

		assert.Equal(t, false, Params.PreCreatedTopicEnabled.GetAsBool())

		params.Save("common.preCreatedTopic.names", "topic1,topic2,topic3")
		assert.Equal(t, []string{"topic1", "topic2", "topic3"}, Params.TopicNames.GetAsStrings())

		params.Save("common.preCreatedTopic.timeticker", "timeticker")
		assert.Equal(t, []string{"timeticker"}, Params.TimeTicker.GetAsStrings())

		assert.True(t, params.CommonCfg.BloomFilterEnabled.GetAsBool())
		params.Save("common.bloomFilterEnabled", "false")
		assert.False(t, params.CommonCfg.BloomFilterEnabled.GetAsBool())
		params.Reset("common.bloomFilterEnabled")
		assert.True(t, params.CommonCfg.BloomFilterEnabled.GetAsBool())

		assert.Equal(t, 1000, params.CommonCfg.BloomFilterApplyBatchSize.GetAsInt())

		params.Save("common.gcenabled", "false")
		assert.False(t, Params.GCEnabled.GetAsBool())
		params.Save("common.gchelper.enabled", "false")
		assert.False(t, Params.GCHelperEnabled.GetAsBool())
		params.Save("common.overloadedMemoryThresholdPercentage", "40")
		assert.Equal(t, 0.4, Params.OverloadedMemoryThresholdPercentage.GetAsFloat())
		params.Save("common.gchelper.maximumGoGC", "100")
		assert.Equal(t, 100, Params.MaximumGOGCConfig.GetAsInt())
		params.Save("common.gchelper.minimumGoGC", "80")
		assert.Equal(t, 80, Params.MinimumGOGCConfig.GetAsInt())

		assert.Equal(t, 0, len(Params.ReadOnlyPrivileges.GetAsStrings()))
		assert.Equal(t, 0, len(Params.ReadWritePrivileges.GetAsStrings()))
		assert.Equal(t, 0, len(Params.AdminPrivileges.GetAsStrings()))

		assert.False(t, params.CommonCfg.LocalRPCEnabled.GetAsBool())
		params.Save("common.localRPCEnabled", "true")
		assert.True(t, params.CommonCfg.LocalRPCEnabled.GetAsBool())

		assert.Equal(t, 60*time.Second, params.CommonCfg.SyncTaskPoolReleaseTimeoutSeconds.GetAsDuration(time.Second))
		params.Save("common.sync.taskPoolReleaseTimeoutSeconds", "100")
		assert.Equal(t, 100*time.Second, params.CommonCfg.SyncTaskPoolReleaseTimeoutSeconds.GetAsDuration(time.Second))

		assert.Equal(t, 2.0, Params.NodeSchedulerMaxConcurrencyRatio.GetAsFloat())
		params.Save(Params.NodeSchedulerMaxConcurrencyRatio.Key, "0.5")
		assert.Equal(t, 0.5, Params.NodeSchedulerMaxConcurrencyRatio.GetAsFloat())
		params.Reset(Params.NodeSchedulerMaxConcurrencyRatio.Key)
		assert.Equal(t, 2.0, Params.NodeSchedulerMaxConcurrencyRatio.GetAsFloat())

		assert.Equal(t, 1, params.CommonCfg.StorageZstdConcurrency.GetAsInt())
		params.Save("common.storage.zstd.concurrency", "2")
		assert.Equal(t, 2, params.CommonCfg.StorageZstdConcurrency.GetAsInt())

		assert.Equal(t, "close", params.CommonCfg.ProxyFileResourceMode.GetValue())
		params.Save("common.fileResource.mode.proxy", "sync")
		assert.Equal(t, "sync", params.CommonCfg.ProxyFileResourceMode.GetValue())
		assert.Equal(t, int64(256*1024*1024), params.CommonCfg.FileResourceMaxFileSize.GetAsSize())
		params.Save("common.fileResource.maxFileSize", "2g")
		assert.Equal(t, int64(2*1024*1024*1024), params.CommonCfg.FileResourceMaxFileSize.GetAsSize())
		params.Save("common.fileResource.maxFileSize", "-1")
		assert.Equal(t, int64(256*1024*1024), params.CommonCfg.FileResourceMaxFileSize.GetAsSize())
		assert.Equal(t, 5*time.Minute, params.CommonCfg.FileResourceDownloadTimeout.GetAsDurationByParse())
		params.Save("common.fileResource.downloadTimeout", "30s")
		assert.Equal(t, 30*time.Second, params.CommonCfg.FileResourceDownloadTimeout.GetAsDurationByParse())
		params.Save("common.fileResource.downloadTimeout", "invalid")
		assert.Equal(t, 5*time.Minute, params.CommonCfg.FileResourceDownloadTimeout.GetAsDurationByParse())

		assert.Equal(t, 15*time.Minute, params.CommonCfg.FileResourceCacheTTL.GetAsDurationByParse())
		for _, test := range []struct {
			value    string
			expected time.Duration
		}{
			{"30s", 30 * time.Second},
			{"0s", 0},
			{"-1s", 15 * time.Minute},
			{"invalid", 15 * time.Minute},
		} {
			params.Save(params.CommonCfg.FileResourceCacheTTL.Key, test.value)
			assert.Equal(t, test.expected, params.CommonCfg.FileResourceCacheTTL.GetAsDurationByParse())
		}
		params.Reset(params.CommonCfg.FileResourceCacheTTL.Key)

		assert.Equal(t, 0, params.CommonCfg.ClusterID.GetAsInt())
		params.Save("common.clusterID", "32")
		assert.Panics(t, func() {
			params.CommonCfg.ClusterID.GetAsInt()
		})
		params.Save("common.clusterID", "0")
	})

	t.Run("test logConfig", func(t *testing.T) {
		Params := &params.LogCfg
		assert.True(t, Params.AsyncWriteEnable.GetAsBool())
		assert.Equal(t, 10*time.Second, Params.AsyncWriteFlushInterval.GetAsDurationByParse())
		assert.Equal(t, 100*time.Millisecond, Params.AsyncWriteDroppedTimeout.GetAsDurationByParse())
		assert.Equal(t, "error", Params.AsyncWriteNonDroppableLevel.GetValue())
		assert.Equal(t, 1*time.Second, Params.AsyncWriteStopTimeout.GetAsDurationByParse())
		assert.Equal(t, 1024, Params.AsyncWritePendingLength.GetAsInt())
		assert.Equal(t, int64(4*1024), Params.AsyncWriteBufferSize.GetAsSize())
		assert.Equal(t, int64(1024*1024), Params.AsyncWriteMaxBytesPerLog.GetAsSize())
	})

	t.Run("test rootCoordConfig", func(t *testing.T) {
		Params := &params.RootCoordCfg

		assert.NotEqual(t, Params.MaxPartitionNum.GetAsInt64(), 0)
		t.Logf("master MaxPartitionNum = %d", Params.MaxPartitionNum.GetAsInt64())
		assert.NotEqual(t, Params.MinSegmentSizeToEnableIndex.GetAsInt64(), 0)
		t.Logf("master MinSegmentSizeToEnableIndex = %d", Params.MinSegmentSizeToEnableIndex.GetAsInt64())
		assert.Equal(t, Params.EnableActiveStandby.GetAsBool(), false)
		t.Logf("rootCoord EnableActiveStandby = %t", Params.EnableActiveStandby.GetAsBool())

		params.Save("rootCoord.gracefulStopTimeout", "100")
		assert.Equal(t, 100*time.Second, Params.GracefulStopTimeout.GetAsDuration(time.Second))

		assert.Equal(t, "{}", Params.DefaultDBProperties.GetValue())
		params.Save("rootCoord.defaultDBProperties", "{\"key\":\"value\"}")
		assert.Equal(t, "{\"key\":\"value\"}", Params.DefaultDBProperties.GetValue())

		// Client telemetry. The defaults are the contract the telemetry manager was written
		// against, so they are asserted exactly rather than for mere presence.
		assert.Equal(t, 2, Params.ClientTelemetryRetainedWindows.GetAsInt())
		assert.Equal(t, time.Minute, Params.ClientTelemetryCleanupInterval.GetAsDuration(time.Second))
		assert.Equal(t, 10*time.Minute, Params.ClientTelemetryInactiveClientThreshold.GetAsDuration(time.Second))
		assert.Equal(t, time.Minute, Params.ClientTelemetryClientStatusThreshold.GetAsDuration(time.Second))
		assert.Equal(t, 10*time.Second, Params.ClientTelemetryCommandCleanupTimeout.GetAsDuration(time.Second))
		assert.Equal(t, 1024*1024, Params.ClientTelemetryMaxMetricsPerClient.GetAsInt())
		assert.Equal(t, 100, Params.ClientTelemetryMaxOperationTypesPerClient.GetAsInt())
		assert.Equal(t, 100000, Params.ClientTelemetryMaxClientsInMemory.GetAsInt())

		params.Save("rootCoord.clientTelemetry.retainedWindows", "3")
		assert.Equal(t, 3, Params.ClientTelemetryRetainedWindows.GetAsInt())

		SetCreateTime(time.Now())
		SetUpdateTime(time.Now())
	})

	t.Run("test proxyConfig", func(t *testing.T) {
		Params := &params.ProxyCfg

		assert.Equal(t, "3.0.6", Params.SearchPlaceholderLogMaxBytes.Version)
		assert.Equal(t, 16384, Params.SearchPlaceholderLogMaxBytes.GetAsInt())
		params.Save(Params.SearchPlaceholderLogMaxBytes.Key, "32768")
		assert.Equal(t, 32768, Params.SearchPlaceholderLogMaxBytes.GetAsInt())
		for _, value := range []string{"0", "-1", "invalid", "9223372036854775808"} {
			params.Save(Params.SearchPlaceholderLogMaxBytes.Key, value)
			assert.Equal(t, 16384, Params.SearchPlaceholderLogMaxBytes.GetAsInt())
		}
		params.Reset(Params.SearchPlaceholderLogMaxBytes.Key)
		assert.Equal(t, 16384, Params.SearchPlaceholderLogMaxBytes.GetAsInt())

		assert.Equal(t, "3.0.6", Params.SearchPlaceholderLogRateLimit.Version)
		assert.Zero(t, Params.SearchPlaceholderLogRateLimit.GetAsFloat())
		params.Save(Params.SearchPlaceholderLogRateLimit.Key, "50")
		assert.Equal(t, float64(50), Params.SearchPlaceholderLogRateLimit.GetAsFloat())
		for _, value := range []string{"NaN", "inf", "+Inf", "-Inf", "Infinity", "invalid", "1e999"} {
			require.NoError(t, params.Save(Params.SearchPlaceholderLogRateLimit.Key, value))
			assert.Zero(t, Params.SearchPlaceholderLogRateLimit.GetAsFloat(), value)
			require.NoError(t, params.Save(Params.SearchPlaceholderLogRateLimit.Key, "0.5"))
			assert.Equal(t, 0.5, Params.SearchPlaceholderLogRateLimit.GetAsFloat())
		}
		params.Reset(Params.SearchPlaceholderLogRateLimit.Key)
		assert.Zero(t, Params.SearchPlaceholderLogRateLimit.GetAsFloat())

		t.Logf("TimeTickInterval: %v", &Params.TimeTickInterval)

		t.Logf("healthCheckTimeout: %v", &Params.HealthCheckTimeout)

		t.Logf("MsgStreamTimeTickBufSize: %d", Params.MsgStreamTimeTickBufSize.GetAsInt64())

		t.Logf("MaxNameLength: %d", Params.MaxNameLength.GetAsInt64())
		assert.Equal(t, 1024, Params.MaxUserDescriptionLength.GetAsInt())

		t.Logf("MaxFieldNum: %d", Params.MaxFieldNum.GetAsInt64())
		assert.Equal(t, int64(256), Params.MaxFieldNum.GetAsInt64())

		t.Logf("MaxVectorFieldNum: %d", Params.MaxVectorFieldNum.GetAsInt64())

		t.Logf("MaxShardNum: %d", Params.MaxShardNum.GetAsInt64())

		assert.Equal(t, int64(DefaultMaxMembershipFilterPlanSize), Params.MaxMembershipFilterPlanSize.GetAsInt64())
		params.Save(Params.MaxMembershipFilterPlanSize.Key, "1048576")
		assert.Equal(t, int64(1048576), Params.MaxMembershipFilterPlanSize.GetAsInt64())
		for _, invalid := range []string{"0", "-1", "invalid", "9223372036854775808"} {
			params.Save(Params.MaxMembershipFilterPlanSize.Key, invalid)
			assert.Equal(t, int64(DefaultMaxMembershipFilterPlanSize), Params.MaxMembershipFilterPlanSize.GetAsInt64(), invalid)
		}
		params.Reset(Params.MaxMembershipFilterPlanSize.Key)

		t.Logf("MaxDimension: %d", Params.MaxDimension.GetAsInt64())

		t.Logf("MaxTaskNum: %d", Params.MaxTaskNum.GetAsInt64())
		assert.Equal(t, int64(1024), Params.MaxTaskNum.GetAsInt64())

		t.Logf("AccessLog.Enable: %t", Params.AccessLog.Enable.GetAsBool())

		t.Logf("AccessLog.MaxSize: %d", Params.AccessLog.MaxSize.GetAsInt64())

		t.Logf("AccessLog.MaxBackups: %d", Params.AccessLog.MaxBackups.GetAsInt64())

		t.Logf("AccessLog.MaxDays: %d", Params.AccessLog.RotatedTime.GetAsInt64())

		t.Logf("ShardLeaderCacheInterval: %d", Params.ShardLeaderCacheInterval.GetAsInt64())

		assert.Equal(t, Params.ReplicaSelectionPolicy.GetValue(), "latency_weighted")
		params.Save(Params.ReplicaSelectionPolicy.Key, "round_robin")
		assert.Equal(t, Params.ReplicaSelectionPolicy.GetValue(), "round_robin")
		params.Save(Params.ReplicaSelectionPolicy.Key, "look_aside")
		assert.Equal(t, Params.ReplicaSelectionPolicy.GetValue(), "look_aside")
		params.Reset(Params.ReplicaSelectionPolicy.Key)
		assert.Equal(t, Params.CheckQueryNodeHealthInterval.GetAsInt(), 1000)
		assert.Equal(t, Params.CostMetricsExpireTime.GetAsInt(), 1000)
		assert.Equal(t, Params.RetryTimesOnReplica.GetAsInt(), 5)
		assert.EqualValues(t, Params.HealthCheckTimeout.GetAsInt64(), 3000)

		// Test ReplicaBlacklistDuration default value
		assert.Equal(t, 30*time.Second, Params.ReplicaBlacklistDuration.GetAsDurationByParse())
		params.Save("proxy.replicaBlacklistDuration", "60s")
		assert.Equal(t, 60*time.Second, Params.ReplicaBlacklistDuration.GetAsDurationByParse())

		// Test ReplicaBlacklistCleanupInterval default value
		assert.Equal(t, 10*time.Second, Params.ReplicaBlacklistCleanupInterval.GetAsDurationByParse())
		params.Save("proxy.replicaBlacklistCleanupInterval", "30s")
		assert.Equal(t, 30*time.Second, Params.ReplicaBlacklistCleanupInterval.GetAsDurationByParse())

		params.Save("proxy.gracefulStopTimeout", "100")
		assert.Equal(t, 100*time.Second, Params.GracefulStopTimeout.GetAsDuration(time.Second))

		assert.False(t, Params.MustUsePartitionKey.GetAsBool())
		params.Save("proxy.mustUsePartitionKey", "true")
		assert.True(t, Params.MustUsePartitionKey.GetAsBool())

		assert.False(t, Params.SkipAutoIDCheck.GetAsBool())
		params.Save("proxy.skipAutoIDCheck", "true")
		assert.True(t, Params.SkipAutoIDCheck.GetAsBool())

		assert.False(t, Params.SkipPartitionKeyCheck.GetAsBool())
		params.Save("proxy.skipPartitionKeyCheck", "true")
		assert.True(t, Params.SkipPartitionKeyCheck.GetAsBool())

		assert.Equal(t, int64(10), Params.CheckWorkloadRequestNum.GetAsInt64())
		assert.Equal(t, float64(0.1), Params.WorkloadToleranceFactor.GetAsFloat())
		assert.Equal(t, float64(0.2), Params.WorkloadMetricSmoothingFactor.GetAsFloat())
		assert.Equal(t, int64(10000), Params.MaxSearchAggregationResultEntries.GetAsInt64())
		params.Save(Params.MaxSearchAggregationResultEntries.Key, "1024")
		assert.Equal(t, int64(1024), Params.MaxSearchAggregationResultEntries.GetAsInt64())
		params.Reset(Params.MaxSearchAggregationResultEntries.Key)
		assert.Equal(t, int64(10000), Params.MaxSearchAggregationResultEntries.GetAsInt64())
		assert.Equal(t, int64(3), Params.HybridSearchGroupSizeFactor.GetAsInt64())

		assert.Equal(t, int64(16), Params.DDLConcurrency.GetAsInt64())
		assert.Equal(t, int64(16), Params.DCLConcurrency.GetAsInt64())

		assert.Equal(t, 72, Params.MaxPasswordLength.GetAsInt())
		params.Save("proxy.maxPasswordLength", "100")
		assert.Equal(t, 72, Params.MaxPasswordLength.GetAsInt())
		params.Save("proxy.maxPasswordLength", "-10")
		assert.Equal(t, 72, Params.MaxPasswordLength.GetAsInt())

		assert.Equal(t, int64(4096), Params.MaxArrayCapacity.GetAsInt64())
		params.Save("proxy.maxArrayCapacity", "5000")
		assert.Equal(t, int64(5000), Params.MaxArrayCapacity.GetAsInt64())
		params.Save("proxy.maxArrayCapacity", "0")
		assert.Equal(t, int64(4096), Params.MaxArrayCapacity.GetAsInt64())
		params.Save("proxy.maxArrayCapacity", "-1")
		assert.Equal(t, int64(4096), Params.MaxArrayCapacity.GetAsInt64())
	})

	// t.Run("test proxyConfig panic", func(t *testing.T) {
	// 	Params := params.ProxyCfg
	//
	// 	shouldPanic(t, "proxy.timeTickInterval", func() {
	// 		params.Save("proxy.timeTickInterval", "")
	// 		Params.TimeTickInterval.GetValue()
	// 	})
	//
	// 	shouldPanic(t, "proxy.msgStream.timeTick.bufSize", func() {
	// 		params.Save("proxy.msgStream.timeTick.bufSize", "abc")
	// 		Params.MsgStreamTimeTickBufSize.GetAsInt()
	// 	})
	//
	// 	shouldPanic(t, "proxy.maxNameLength", func() {
	// 		params.Save("proxy.maxNameLength", "abc")
	// 		Params.MaxNameLength.GetAsInt()
	// 	})
	//
	// 	shouldPanic(t, "proxy.maxUsernameLength", func() {
	// 		params.Save("proxy.maxUsernameLength", "abc")
	// 		Params.MaxUsernameLength.GetAsInt()
	// 	})
	//
	// 	shouldPanic(t, "proxy.minPasswordLength", func() {
	// 		params.Save("proxy.minPasswordLength", "abc")
	// 		Params.MinPasswordLength.GetAsInt()
	// 	})
	//
	// 	shouldPanic(t, "proxy.maxPasswordLength", func() {
	// 		params.Save("proxy.maxPasswordLength", "abc")
	// 		Params.MaxPasswordLength.GetAsInt()
	// 	})
	//
	// 	shouldPanic(t, "proxy.maxFieldNum", func() {
	// 		params.Save("proxy.maxFieldNum", "abc")
	// 		Params.MaxFieldNum.GetAsInt()
	// 	})
	//
	// 	shouldPanic(t, "proxy.maxShardNum", func() {
	// 		params.Save("proxy.maxShardNum", "abc")
	// 		Params.MaxShardNum.GetAsInt()
	// 	})
	//
	// 	shouldPanic(t, "proxy.maxDimension", func() {
	// 		params.Save("proxy.maxDimension", "-asdf")
	// 		Params.MaxDimension.GetAsInt()
	// 	})
	//
	// 	shouldPanic(t, "proxy.maxTaskNum", func() {
	// 		params.Save("proxy.maxTaskNum", "-asdf")
	// 		Params.MaxTaskNum.GetAsInt()
	// 	})
	//
	// 	shouldPanic(t, "proxy.maxUserNum", func() {
	// 		params.Save("proxy.maxUserNum", "abc")
	// 		Params.MaxUserNum.GetAsInt()
	// 	})
	//
	// 	shouldPanic(t, "proxy.maxRoleNum", func() {
	// 		params.Save("proxy.maxRoleNum", "abc")
	// 		Params.MaxRoleNum.GetAsInt()
	// 	})
	// })

	t.Run("test queryCoordConfig", func(t *testing.T) {
		Params := &params.QueryCoordCfg
		assert.Equal(t, Params.EnableActiveStandby.GetAsBool(), false)
		t.Logf("queryCoord EnableActiveStandby = %t", Params.EnableActiveStandby.GetAsBool())

		params.Save("queryCoord.NextTargetSurviveTime", "100")
		NextTargetSurviveTime := &Params.NextTargetSurviveTime
		assert.Equal(t, int64(100), NextTargetSurviveTime.GetAsInt64())

		params.Save("queryCoord.UpdateNextTargetInterval", "100")
		UpdateNextTargetInterval := &Params.UpdateNextTargetInterval
		assert.Equal(t, int64(100), UpdateNextTargetInterval.GetAsInt64())

		params.Save("queryCoord.checkNodeInReplicaInterval", "100")
		checkNodeInReplicaInterval := &Params.CheckNodeInReplicaInterval
		assert.Equal(t, 100, checkNodeInReplicaInterval.GetAsInt())

		params.Save("queryCoord.checkResourceGroupInterval", "10")
		checkResourceGroupInterval := &Params.CheckResourceGroupInterval
		assert.Equal(t, 10, checkResourceGroupInterval.GetAsInt())

		enableResourceGroupAutoRecover := &Params.EnableRGAutoRecover
		assert.Equal(t, true, enableResourceGroupAutoRecover.GetAsBool())
		params.Save("queryCoord.enableRGAutoRecover", "false")
		enableResourceGroupAutoRecover = &Params.EnableRGAutoRecover
		assert.Equal(t, false, enableResourceGroupAutoRecover.GetAsBool())

		checkHealthInterval := Params.CheckHealthInterval.GetAsInt()
		assert.Equal(t, 3000, checkHealthInterval)
		checkHealthRPCTimeout := Params.CheckHealthRPCTimeout.GetAsInt()
		assert.Equal(t, 2000, checkHealthRPCTimeout)

		updateInterval := Params.UpdateCollectionLoadStatusInterval.GetAsDuration(time.Minute)
		assert.Equal(t, updateInterval, time.Minute*5)

		assert.Equal(t, 0.1, Params.GlobalRowCountFactor.GetAsFloat())
		params.Save("queryCoord.globalRowCountFactor", "0.4")
		assert.Equal(t, 0.4, Params.GlobalRowCountFactor.GetAsFloat())

		assert.Equal(t, 0.05, Params.ScoreUnbalanceTolerationFactor.GetAsFloat())
		params.Save("queryCoord.scoreUnbalanceTolerationFactor", "0.4")
		assert.Equal(t, 0.4, Params.ScoreUnbalanceTolerationFactor.GetAsFloat())

		assert.Equal(t, 1.3, Params.ReverseUnbalanceTolerationFactor.GetAsFloat())
		params.Save("queryCoord.reverseUnBalanceTolerationFactor", "1.5")
		assert.Equal(t, 1.5, Params.ReverseUnbalanceTolerationFactor.GetAsFloat())

		assert.Equal(t, 1000, Params.SegmentCheckInterval.GetAsInt())
		assert.Equal(t, 1000, Params.ChannelCheckInterval.GetAsInt())
		assert.Equal(t, 300, Params.BalanceCheckInterval.GetAsInt())
		params.Save(Params.BalanceCheckInterval.Key, "3000")
		assert.Equal(t, 3000, Params.BalanceCheckInterval.GetAsInt())
		assert.Equal(t, 10000, Params.IndexCheckInterval.GetAsInt())
		assert.Equal(t, 3, Params.CollectionRecoverTimesLimit.GetAsInt())
		assert.Equal(t, true, Params.AutoBalance.GetAsBool())
		assert.Equal(t, true, Params.AutoBalanceChannel.GetAsBool())
		assert.Equal(t, 10, Params.CheckAutoBalanceConfigInterval.GetAsInt())

		params.Save("queryCoord.gracefulStopTimeout", "100")
		assert.Equal(t, 100*time.Second, Params.GracefulStopTimeout.GetAsDuration(time.Second))
		assert.Equal(t, true, Params.EnableStoppingBalance.GetAsBool())

		assert.Equal(t, "ChannelLevelScoreBalancer", Params.Balancer.GetValue())
		assert.Equal(t, 3, Params.ChannelExclusiveNodeFactor.GetAsInt())

		assert.Equal(t, 200, Params.CollectionObserverInterval.GetAsInt())
		params.Save("queryCoord.collectionObserverInterval", "100")
		assert.Equal(t, 100, Params.CollectionObserverInterval.GetAsInt())
		params.Reset("queryCoord.collectionObserverInterval")

		assert.Equal(t, 0.1, Params.DelegatorMemoryOverloadFactor.GetAsFloat())
		assert.Equal(t, 5, Params.CollectionBalanceSegmentBatchSize.GetAsInt())
		assert.Equal(t, 1, Params.CollectionBalanceChannelBatchSize.GetAsInt())

		assert.Equal(t, 0, Params.ClusterLevelLoadReplicaNumber.GetAsInt())
		assert.Len(t, Params.ClusterLevelLoadResourceGroups.GetAsStrings(), 0)
		assert.False(t, Params.ClusterLevelLoadForceOverrideUserReplicaMode.GetAsBool())

		assert.Equal(t, 10, Params.CollectionChannelCountFactor.GetAsInt())
		assert.Equal(t, 3000, Params.AutoBalanceInterval.GetAsInt())

		assert.Equal(t, 5, Params.BalanceSegmentBatchSize.GetAsInt())
		assert.Equal(t, 1, Params.BalanceChannelBatchSize.GetAsInt())
		assert.Equal(t, true, Params.EnableBalanceOnMultipleCollections.GetAsBool())

		assert.Equal(t, 20, Params.QueryNodeTaskParallelismFactor.GetAsInt())
		params.Save("queryCoord.queryNodeTaskParallelismFactor", "2")
		assert.Equal(t, 2, Params.QueryNodeTaskParallelismFactor.GetAsInt())

		assert.Equal(t, 100, Params.BalanceCheckCollectionMaxCount.GetAsInt())
		assert.Equal(t, 30, Params.ResourceExhaustionPenaltyDuration.GetAsInt())
		assert.Equal(t, 10, Params.ResourceExhaustionCleanupInterval.GetAsInt())

		assert.False(t, Params.AutoscalePrecheckEnabled.GetAsBool())
		assert.False(t, Params.AutoscaleEnabled.GetAsBool())
		assert.Equal(t, int64(0), Params.AutoscaleMaxMemoryLimit.GetAsInt64())
		assert.Equal(t, int64(0), Params.AutoscaleMaxDiskLimit.GetAsInt64())
		params.Save("queryCoord.autoscale.precheckEnabled", "true")
		params.Save("queryCoord.autoscale.enabled", "true")
		params.Save("queryCoord.autoscale.maxMemoryLimit", "1024")
		params.Save("queryCoord.autoscale.maxDiskLimit", "2048")
		assert.True(t, Params.AutoscalePrecheckEnabled.GetAsBool())
		assert.True(t, Params.AutoscaleEnabled.GetAsBool())
		assert.Equal(t, int64(1024), Params.AutoscaleMaxMemoryLimit.GetAsInt64())
		assert.Equal(t, int64(2048), Params.AutoscaleMaxDiskLimit.GetAsInt64())
	})

	t.Run("test queryNodeConfig", func(t *testing.T) {
		Params := &params.QueryNodeCfg

		interval := Params.StatsPublishInterval.GetAsInt()
		assert.Equal(t, 1000, interval)

		length := Params.FlowGraphMaxQueueLength.GetAsInt32()
		assert.Equal(t, int32(16), length)

		assert.Equal(t, 8, Params.DMLMicroBatchMaxMsgNum.GetAsInt())
		params.Save(Params.DMLMicroBatchMaxMsgNum.Key, "4")
		assert.Equal(t, 4, Params.DMLMicroBatchMaxMsgNum.GetAsInt())
		params.Reset(Params.DMLMicroBatchMaxMsgNum.Key)

		maxParallelism := Params.FlowGraphMaxParallelism.GetAsInt32()
		assert.Equal(t, int32(1024), maxParallelism)

		// test query side config
		chunkRows := Params.ChunkRows.GetAsInt64()
		assert.Equal(t, int64(128), chunkRows)
		nlist := Params.InterimIndexNlist.GetAsInt64()
		assert.Equal(t, int64(128), nlist)

		nprobe := Params.InterimIndexNProbe.GetAsInt64()
		assert.Equal(t, int64(16), nprobe)

		assert.Equal(t, 0.5, Params.InterimIndexBuildParallelRate.GetAsFloat())
		// growingBuildThreadRate defaults to 0, which keeps growing index build single threaded.
		assert.Equal(t, 0.0, Params.InterimIndexGrowingBuildThreadRate.GetAsFloat())
		params.Save(Params.InterimIndexGrowingBuildThreadRate.Key, "0.25")
		assert.Equal(t, 0.25, Params.InterimIndexGrowingBuildThreadRate.GetAsFloat())
		params.Reset(Params.InterimIndexGrowingBuildThreadRate.Key)
		assert.Equal(t, 0.0, Params.InterimIndexGrowingBuildThreadRate.GetAsFloat())

		// enableGISSplitFusion defaults to true: the GIS coarse/refine split and
		// same-column fusion rewrite is on unless explicitly disabled.
		assert.True(t, Params.EnableGISSplitFusion.GetAsBool())
		assert.Equal(t, "true", Params.EnableGISSplitFusion.DefaultValue)
		params.Save(Params.EnableGISSplitFusion.Key, "false")
		assert.False(t, Params.EnableGISSplitFusion.GetAsBool())
		params.Reset(Params.EnableGISSplitFusion.Key)
		assert.True(t, Params.EnableGISSplitFusion.GetAsBool())

		assert.Equal(t, int32(1024), Params.MaxUnsolvedQueueSize.GetAsInt32())
		assert.Equal(t, "1024", Params.MaxUnsolvedQueueSize.DefaultValue)
		assert.Equal(t, int64(64), Params.MaxGroupNQ.GetAsInt64())
		assert.Equal(t, 16.0, Params.NQMergeRatio.GetAsFloat())
		assert.Equal(t, 20.0, Params.TopKMergeRatio.GetAsFloat())
		assert.Equal(t, 50*time.Millisecond, Params.MaxDeadlineMergeGap.GetAsDurationByParse())
		defer params.Reset(Params.MaxDeadlineMergeGap.Key)
		assert.NoError(t, params.Save(Params.MaxDeadlineMergeGap.Key, "100ms"))
		assert.Equal(t, 100*time.Millisecond, Params.MaxDeadlineMergeGap.GetAsDurationByParse())
		assert.NoError(t, params.Save(Params.MaxDeadlineMergeGap.Key, "100"))
		assert.Equal(t, 100*time.Millisecond, Params.MaxDeadlineMergeGap.GetAsDurationByParse())
		assert.Equal(t, "fifo", Params.SchedulePolicyName.GetValue())
		window := &Params.QueueWaitSustainWindow
		assert.Equal(t, "queryNode.scheduler.queueWaitSustainWindow", window.Key)
		assert.Equal(t, 100*time.Millisecond, window.GetAsDurationByParse())
		defer params.Reset(window.Key)
		for raw, want := range map[string]time.Duration{"40": 40 * time.Millisecond, "500us": 500 * time.Microsecond, "0": 0} {
			assert.NoError(t, params.Save(window.Key, raw))
			assert.Equal(t, want, window.GetAsDurationByParse())
		}

		assert.Equal(t, 50*time.Millisecond, Params.SchedulePolicyTaskDeadlineAdvance.GetAsDurationByParse())
		defer params.Reset(Params.SchedulePolicyTaskDeadlineAdvance.Key)
		assert.NoError(t, params.Save(Params.SchedulePolicyTaskDeadlineAdvance.Key, "100ms"))
		assert.Equal(t, 100*time.Millisecond, Params.SchedulePolicyTaskDeadlineAdvance.GetAsDurationByParse())
		assert.NoError(t, params.Save(Params.SchedulePolicyTaskDeadlineAdvance.Key, "100"))
		assert.Equal(t, 100*time.Millisecond, Params.SchedulePolicyTaskDeadlineAdvance.GetAsDurationByParse())

		assert.Equal(t, time.Millisecond, Params.SchedulePolicyTaskCleanupInterval.GetAsDurationByParse())
		defer params.Reset(Params.SchedulePolicyTaskCleanupInterval.Key)
		assert.NoError(t, params.Save(Params.SchedulePolicyTaskCleanupInterval.Key, "500us"))
		assert.Equal(t, 500*time.Microsecond, Params.SchedulePolicyTaskCleanupInterval.GetAsDurationByParse())
		assert.NoError(t, params.Save(Params.SchedulePolicyTaskCleanupInterval.Key, "0"))
		assert.Equal(t, time.Duration(0), Params.SchedulePolicyTaskCleanupInterval.GetAsDurationByParse())
		assert.Equal(t, 10.0, Params.CPURatio.GetAsFloat())
		assert.Equal(t, uint32(hardware.GetCPUNum()), Params.KnowhereThreadPoolSize.GetAsUint32())
		assert.Equal(t, "10s", Params.MigrateDataTimeout.DefaultValue)
		assert.Equal(t, 10*time.Second, Params.MigrateDataTimeout.GetAsDurationByParse())
		// The old key still works for configs written before the rename.
		assert.NoError(t, params.Save("queryNode.standaloneMigrateDataTimeout", "3m"))
		assert.Equal(t, 3*time.Minute, Params.MigrateDataTimeout.GetAsDurationByParse())
		params.Reset("queryNode.standaloneMigrateDataTimeout")

		// chunk cache
		assert.Equal(t, "willneed", Params.ReadAheadPolicy.GetValue())

		// test small indexNlist/NProbe default
		params.Remove("queryNode.segcore.smallIndex.nlist")
		params.Remove("queryNode.segcore.smallIndex.nprobe")
		params.Save("queryNode.segcore.chunkRows", "8192")
		chunkRows = Params.ChunkRows.GetAsInt64()
		assert.Equal(t, int64(8192), chunkRows)

		enableInterimIndex := Params.EnableInterminSegmentIndex.GetAsBool()
		assert.Equal(t, true, enableInterimIndex)

		params.Save("queryNode.segcore.interimIndex.enableIndex", "true")
		enableInterimIndex = Params.EnableInterminSegmentIndex.GetAsBool()
		assert.Equal(t, true, enableInterimIndex)

		assert.Equal(t, false, Params.KnowhereScoreConsistency.GetAsBool())
		params.Save("queryNode.segcore.knowhereScoreConsistency", "true")
		assert.Equal(t, true, Params.KnowhereScoreConsistency.GetAsBool())
		params.Save("queryNode.segcore.knowhereScoreConsistency", "false")

		nlist = Params.InterimIndexNlist.GetAsInt64()
		assert.Equal(t, int64(128), nlist)

		nprobe = Params.InterimIndexNProbe.GetAsInt64()
		assert.Equal(t, int64(16), nprobe)

		assert.Equal(t, false, Params.InterimIndexAsyncBuild.GetAsBool())
		assert.Equal(t, "queryNode.segcore.interimIndex.asyncGrowingBuild", Params.InterimIndexAsyncBuild.Key)
		assert.Equal(t, int64(20), Params.InterimIndexAsyncFinalizeBudgetMs.GetAsInt64())
		assert.Equal(t, "queryNode.segcore.interimIndex.asyncGrowingFinalizeBudgetMs", Params.InterimIndexAsyncFinalizeBudgetMs.Key)
		assert.Equal(t, int64(30000), Params.InterimIndexAsyncCatchupDeadlineMs.GetAsInt64())
		assert.Equal(t, "queryNode.segcore.interimIndex.asyncGrowingCatchupDeadlineMs", Params.InterimIndexAsyncCatchupDeadlineMs.Key)

		params.Remove("queryNode.segcore.growing.nlist")
		params.Remove("queryNode.segcore.growing.nprobe")
		params.Save("queryNode.segcore.chunkRows", "64")
		chunkRows = Params.ChunkRows.GetAsInt64()
		assert.Equal(t, int64(128), chunkRows)

		params.Save("queryNode.gracefulStopTimeout", "100")
		gracefulStopTimeout := &Params.GracefulStopTimeout
		assert.Equal(t, int64(100), gracefulStopTimeout.GetAsInt64())

		assert.Equal(t, false, Params.EnableWorkerSQCostMetrics.GetAsBool())

		params.Save("querynode.gracefulStopTimeout", "100")
		assert.Equal(t, 100*time.Second, Params.GracefulStopTimeout.GetAsDuration(time.Second))

		assert.Equal(t, 2.5, Params.MemoryIndexLoadPredictMemoryUsageFactor.GetAsFloat())
		params.Save("queryNode.memoryIndexLoadPredictMemoryUsageFactor", "2.0")
		assert.Equal(t, 2.0, Params.MemoryIndexLoadPredictMemoryUsageFactor.GetAsFloat())

		assert.NotZero(t, Params.DiskCacheCapacityLimit.GetAsSize())
		params.Save("queryNode.diskCacheCapacityLimit", "70")
		assert.Equal(t, int64(70), Params.DiskCacheCapacityLimit.GetAsSize())
		params.Save("queryNode.diskCacheCapacityLimit", "70m")
		assert.Equal(t, int64(70*1024*1024), Params.DiskCacheCapacityLimit.GetAsSize())

		assert.Equal(t, 2, Params.BloomFilterApplyParallelFactor.GetAsInt())
		assert.Equal(t, hardware.GetCPUNum(), Params.DelegatorPostLoadConcurrencyFactor.GetAsInt())
		params.Save(Params.DelegatorPostLoadConcurrencyFactor.Key, "2")
		assert.Equal(t, hardware.GetCPUNum()*2, Params.DelegatorPostLoadConcurrencyFactor.GetAsInt())
		params.Save(Params.DelegatorPostLoadConcurrencyFactor.Key, "0")
		assert.Equal(t, hardware.GetCPUNum(), Params.DelegatorPostLoadConcurrencyFactor.GetAsInt())
		params.Reset(Params.DelegatorPostLoadConcurrencyFactor.Key)

		assert.Equal(t, true, Params.SkipGrowingSegmentBF.GetAsBool())
		assert.Equal(t, true, Params.EnableSegmentFilter.GetAsBool())

		assert.Equal(t, "/var/lib/milvus/data/mmap", Params.MmapDirPath.GetValue())

		assert.Equal(t, 60*time.Second, Params.DiskSizeFetchInterval.GetAsDuration(time.Second))

		assert.Equal(t, 1.0, Params.PartialResultRequiredDataRatio.GetAsFloat())
		params.Save(Params.PartialResultRequiredDataRatio.Key, "0.8")
		assert.Equal(t, 0.8, Params.PartialResultRequiredDataRatio.GetAsFloat())

		assert.False(t, Params.InternalCollectionUseTakeForOutput.GetAsBool())
		params.Save(Params.InternalCollectionUseTakeForOutput.Key, "true")
		assert.True(t, Params.InternalCollectionUseTakeForOutput.GetAsBool())
		assert.True(t, Params.ExternalCollectionUseTakeForOutput.GetAsBool())
		params.Save(Params.ExternalCollectionUseTakeForOutput.Key, "false")
		assert.False(t, Params.ExternalCollectionUseTakeForOutput.GetAsBool())
		defer params.Reset(Params.TakeForOutputResultCountLimit.Key)
		assert.Equal(t, int64(1000000), Params.TakeForOutputResultCountLimit.GetAsInt64())
		params.Save(Params.TakeForOutputResultCountLimit.Key, "0")
		assert.Equal(t, int64(0), Params.TakeForOutputResultCountLimit.GetAsInt64())
		params.Save(Params.TakeForOutputResultCountLimit.Key, "2048")
		assert.Equal(t, int64(2048), Params.TakeForOutputResultCountLimit.GetAsInt64())
		params.Save(Params.TakeForOutputResultCountLimit.Key, "-1")
		assert.Equal(t, int64(1000000), Params.TakeForOutputResultCountLimit.GetAsInt64())
		params.Save(Params.TakeForOutputResultCountLimit.Key, "invalid")
		assert.Equal(t, int64(1000000), Params.TakeForOutputResultCountLimit.GetAsInt64())

		// test CatchUpStreamingDataTsLag parameter
		assert.Equal(t, 1*time.Second, Params.CatchUpStreamingDataTsLag.GetAsDurationByParse())
		params.Save(Params.CatchUpStreamingDataTsLag.Key, "5s")
		assert.Equal(t, 5*time.Second, Params.CatchUpStreamingDataTsLag.GetAsDurationByParse())
		params.Save(Params.CatchUpStreamingDataTsLag.Key, "0s")
		assert.Equal(t, time.Duration(0), Params.CatchUpStreamingDataTsLag.GetAsDurationByParse())
	})

	t.Run("test dataCoordConfig", func(t *testing.T) {
		Params := &params.DataCoordCfg
		assert.Equal(t, 24*60*60*time.Second, Params.SegmentMaxLifetime.GetAsDuration(time.Second))
		assert.True(t, Params.EnableGarbageCollection.GetAsBool())
		assert.Equal(t, Params.EnableActiveStandby.GetAsBool(), false)
		t.Logf("dataCoord EnableActiveStandby = %t", Params.EnableActiveStandby.GetAsBool())
		assert.Equal(t, 0, Params.CompactionMaxTaskNum.GetAsInt())

		assert.Equal(t, true, Params.AutoBalance.GetAsBool())
		assert.Equal(t, 10, Params.CheckAutoBalanceConfigInterval.GetAsInt())
		assert.Equal(t, false, Params.AutoUpgradeSegmentIndex.GetAsBool())
		assert.Equal(t, 2, Params.FilesPerPreImportTask.GetAsInt())
		assert.Equal(t, 172800*time.Second, Params.ImportTaskRetention.GetAsDuration(time.Second))
		assert.Equal(t, 8192, Params.MaxSizeInMBPerImportTask.GetAsInt())
		assert.Equal(t, 2*time.Second, Params.ImportScheduleInterval.GetAsDuration(time.Second))
		assert.Equal(t, 2*time.Second, Params.ImportCheckIntervalHigh.GetAsDuration(time.Second))
		assert.Equal(t, 120*time.Second, Params.ImportCheckIntervalLow.GetAsDuration(time.Second))
		assert.Equal(t, 1024, Params.MaxFilesPerImportReq.GetAsInt())
		assert.Equal(t, 1024, Params.MaxImportJobNum.GetAsInt())
		assert.Equal(t, true, Params.WaitForIndex.GetAsBool())
		assert.Equal(t, false, Params.ImportInReplicatingCluster.GetAsBool())
		assert.Equal(t, false, Params.EnableImportV3.GetAsBool())
		assert.Equal(t, false, Params.EnableL0Import.GetAsBool())
		assert.Equal(t, 4, Params.ImportFileNumPerSlot.GetAsInt())
		assert.Equal(t, 160*1024*1024, Params.ImportMemoryLimitPerSlot.GetAsInt())

		params.Save("datacoord.gracefulStopTimeout", "100")
		assert.Equal(t, 100*time.Second, Params.GracefulStopTimeout.GetAsDuration(time.Second))

		assert.Equal(t, hardware.GetCPUNum(), Params.GCRemoveConcurrent.GetAsInt())
		params.Save("dataCoord.gc.removeConcurrent", "32")
		assert.Equal(t, 32, Params.GCRemoveConcurrent.GetAsInt())
		assert.Equal(t, 0.6, Params.GCSlowDownCPUUsageThreshold.GetAsFloat())
		params.Save("dataCoord.gc.slowDownCPUUsageThreshold", "0.5")
		assert.Equal(t, 0.5, Params.GCSlowDownCPUUsageThreshold.GetAsFloat())
		params.Save("dataCoord.compaction.gcInterval", "100")
		assert.Equal(t, float64(100), Params.CompactionGCIntervalInSeconds.GetAsDuration(time.Second).Seconds())
		params.Save("dataCoord.compaction.dropTolerance", "100")
		assert.Equal(t, float64(100), Params.CompactionDropToleranceInSeconds.GetAsDuration(time.Second).Seconds())
		assert.Equal(t, int64(10000), Params.CompactionPreAllocateIDExpansionFactor.GetAsInt64())
		assert.False(t, Params.StorageFormatCompactionEnabled.GetAsBool())

		params.Save("dataCoord.compaction.clustering.enable", "true")
		assert.Equal(t, true, Params.ClusteringCompactionEnable.GetAsBool())
		params.Save("dataCoord.compaction.clustering.newDataSizeThreshold", "10")
		assert.Equal(t, int64(10), Params.ClusteringCompactionNewDataSizeThreshold.GetAsSize())
		params.Save("dataCoord.compaction.clustering.newDataSizeThreshold", "10k")
		assert.Equal(t, int64(10*1024), Params.ClusteringCompactionNewDataSizeThreshold.GetAsSize())
		params.Save("dataCoord.compaction.clustering.newDataSizeThreshold", "10m")
		assert.Equal(t, int64(10*1024*1024), Params.ClusteringCompactionNewDataSizeThreshold.GetAsSize())
		params.Save("dataCoord.compaction.clustering.newDataSizeThreshold", "10g")
		assert.Equal(t, int64(10*1024*1024*1024), Params.ClusteringCompactionNewDataSizeThreshold.GetAsSize())
		params.Save("dataCoord.compaction.clustering.maxSegmentSizeRatio", "1.2")
		assert.Equal(t, 1.2, Params.ClusteringCompactionMaxSegmentSizeRatio.GetAsFloat())
		params.Save("dataCoord.compaction.clustering.preferSegmentSizeRatio", "0.5")
		assert.Equal(t, 0.5, Params.ClusteringCompactionPreferSegmentSizeRatio.GetAsFloat())
		params.Save("dataCoord.slot.clusteringCompactionUsage", "10")
		assert.Equal(t, 10, Params.ClusteringCompactionSlotUsage.GetAsInt())
		params.Save("dataCoord.slot.mixCompactionUsage", "5")
		assert.Equal(t, 5, Params.MixCompactionSlotUsage.GetAsInt())
		params.Save("dataCoord.slot.l0DeleteCompactionUsage", "4")
		assert.Equal(t, 4, Params.L0DeleteCompactionSlotUsage.GetAsInt())
		params.Save("dataCoord.compaction.levelzero.manifestUpdatePoolSize", "1")
		assert.Equal(t, 16, Params.ManifestCommitConcurrency.GetAsInt(), "obsolete L0 setting must not throttle all writers")
		params.Save("dataCoord.manifestCommitConcurrency", "4")
		assert.Equal(t, 4, Params.ManifestCommitConcurrency.GetAsInt())
		params.Save("dataCoord.manifestCommitConcurrency", "0")
		assert.Equal(t, 1, Params.ManifestCommitConcurrency.GetAsInt())
		params.Save("dataCoord.manifestCommitConcurrency", "10000")
		assert.Equal(t, 256, Params.ManifestCommitConcurrency.GetAsInt())
		params.Save("datacoord.scheduler.taskSlowThreshold", "1000")
		assert.Equal(t, 1000*time.Second, Params.TaskSlowThreshold.GetAsDuration(time.Second))

		params.Save("datacoord.statsTask.enable", "true")
		assert.True(t, Params.EnableSortCompaction.GetAsBool())
		params.Save("datacoord.statsTask.enable", "false")
		assert.False(t, Params.EnableSortCompaction.GetAsBool())
		params.Save("datacoord.statsTask.enable", "true")
		assert.Equal(t, "auto", Params.SegmentPKReadyPolicy.GetValue())
		params.Save("datacoord.segmentPKReadyPolicy", "either")
		assert.Equal(t, "either", Params.SegmentPKReadyPolicy.GetValue())
		params.Save("datacoord.taskCheckInterval", "500")
		assert.Equal(t, 500*time.Second, Params.TaskCheckInterval.GetAsDuration(time.Second))
		params.Save("datacoord.statsTaskTriggerCount", "3")
		assert.Equal(t, 3, Params.SortCompactionTriggerCount.GetAsInt())
		assert.Equal(t, "dataCoord.indexTaskPendingLimit", Params.IndexTaskPendingLimit.Key)
		assert.Equal(t, 4096, Params.IndexTaskPendingLimit.GetAsInt())
		for _, value := range []int{5, 1, 0, -1, 10} {
			params.Save(Params.IndexTaskPendingLimit.Key, strconv.Itoa(value))
			assert.Equal(t, value, Params.IndexTaskPendingLimit.GetAsInt())
		}
		// The stats admission limit is independent from the sort compaction trigger count.
		assert.Equal(t, 100, Params.StatsTaskPendingLimit.GetAsInt())
		params.Save("datacoord.statsTaskPendingLimit", "7")
		assert.Equal(t, 7, Params.StatsTaskPendingLimit.GetAsInt())

		assert.Equal(t, 100, Params.MaxSegmentsPerCopyTask.GetAsInt())
		params.Save("dataCoord.import.maxSegmentsPerCopyTask", "200")
		assert.Equal(t, 200, Params.MaxSegmentsPerCopyTask.GetAsInt())

		assert.Equal(t, int64(8), Params.TaskResourceVectorIndexCPU.GetAsInt64())
		assert.Equal(t, int64(4), Params.TaskResourceScalarIndexCPU.GetAsInt64())
		assert.Equal(t, int64(8), Params.TaskResourceAnalyzeCPU.GetAsInt64())
		assert.Equal(t, int64(8), Params.TaskResourceClusteringCompactionCPU.GetAsInt64())
		assert.Equal(t, int64(4), Params.TaskResourceMixCompactionCPU.GetAsInt64())
		assert.Equal(t, int64(2), Params.TaskResourceL0CompactionCPU.GetAsInt64())
		assert.Equal(t, int64(8), Params.TaskResourceStatsCPU.GetAsInt64())
		assert.Equal(t, int64(2), Params.TaskResourceTextStatsCPU.GetAsInt64())
		assert.Equal(t, int64(8), Params.TaskResourceJSONKeyStatsCPU.GetAsInt64())
		assert.Equal(t, int64(4), Params.TaskResourceSortCPU.GetAsInt64())
		assert.Equal(t, int64(4), Params.TaskResourcePreImportV2CPU.GetAsInt64())
		assert.Equal(t, int64(8), Params.TaskResourceImportV2CPU.GetAsInt64())
		assert.Equal(t, int64(2), Params.TaskResourcePreImportV3CPU.GetAsInt64())
		assert.Equal(t, int64(1), Params.TaskResourcePreImportV3MetadataCPU.GetAsInt64())
		assert.Equal(t, int64(8), Params.TaskResourceReshardCPU.GetAsInt64())
		assert.Equal(t, int64(1), Params.TaskResourceImportV3CPU.GetAsInt64())
		assert.Equal(t, int64(1), Params.TaskResourceExternalRefreshCPU.GetAsInt64())
		assert.Equal(t, int64(1), Params.TaskResourceDefaultCPU.GetAsInt64())
		assert.Equal(t, 2.0, Params.TaskResourceIndexMemoryFactor.GetAsFloat())
		assert.Equal(t, 2.0, Params.TaskResourceScalarIndexMemoryFactor.GetAsFloat())
		assert.Equal(t, 1.0, Params.TaskResourceFMIndexMemoryFactor.GetAsFloat())
		assert.Equal(t, 2.0, Params.TaskResourceStatsMemoryFactor.GetAsFloat())
		assert.Equal(t, 2.0, Params.TaskResourceTextStatsMemoryFactor.GetAsFloat())
		assert.Equal(t, 2.0, Params.TaskResourceJSONKeyStatsMemoryFactor.GetAsFloat())
		assert.Equal(t, 2.0, Params.TaskResourceSortMemoryFactor.GetAsFloat())
		assert.Equal(t, 2.0, Params.TaskResourceMergeSortMemoryFactor.GetAsFloat())
		assert.Equal(t, 2.0, Params.TaskResourceMergeSplitMemoryFactor.GetAsFloat())
		assert.Equal(t, 2.0, Params.TaskResourceBumpSchemaVersionMemoryFactor.GetAsFloat())
		assert.Equal(t, 2.0, Params.TaskResourceL0CompactionMemoryFactor.GetAsFloat())
		assert.Equal(t, 2.0, Params.TaskResourceScalarClusteringMemoryFactor.GetAsFloat())
		assert.Equal(t, 2.0, Params.TaskResourceVectorClusteringMemoryFactor.GetAsFloat())
		assert.Equal(t, 2.0, Params.TaskResourceAnalyzeMemoryFactor.GetAsFloat())
		assert.Equal(t, 2.0, Params.TaskResourcePreImportV2MemoryFactor.GetAsFloat())
		assert.Equal(t, 3.0, Params.TaskResourceImportV2MemoryFactor.GetAsFloat())
		assert.Equal(t, 2.0, Params.TaskResourcePreImportV3MemoryFactor.GetAsFloat())
		assert.Equal(t, 2.0, Params.TaskResourcePreImportV3MetadataMemoryFactor.GetAsFloat())
		assert.Equal(t, 3.0, Params.TaskResourceReshardMemoryFactor.GetAsFloat())
		assert.Equal(t, 2.0, Params.TaskResourceImportV3MemoryFactor.GetAsFloat())
		assert.Equal(t, 1.0, Params.TaskResourceCopySegmentMemoryFactor.GetAsFloat())
		assert.Equal(t, 1.0, Params.TaskResourceExternalRefreshMemoryFactor.GetAsFloat())
		assert.Equal(t, int64(64)<<20, Params.TaskResourceMinTaskMemory.GetAsSize())
		assert.Equal(t, int64(1)<<30, Params.TaskResourceExternalRefreshMemory.GetAsSize())
	})

	t.Run("test dataNodeConfig", func(t *testing.T) {
		Params := &params.DataNodeCfg

		SetNodeID(2)

		id := GetNodeID()
		t.Logf("NodeID: %d", id)

		length := Params.FlowGraphMaxQueueLength.GetAsInt()
		t.Logf("flowGraphMaxQueueLength: %d", length)

		maxParallelism := Params.FlowGraphMaxParallelism.GetAsInt()
		t.Logf("flowGraphMaxParallelism: %d", maxParallelism)

		flowGraphSkipModeEnable := Params.FlowGraphSkipModeEnable.GetAsBool()
		t.Logf("flowGraphSkipModeEnable: %t", flowGraphSkipModeEnable)

		flowGraphSkipModeSkipNum := Params.FlowGraphSkipModeSkipNum.GetAsInt()
		t.Logf("flowGraphSkipModeSkipNum: %d", flowGraphSkipModeSkipNum)

		flowGraphSkipModeColdTime := Params.FlowGraphSkipModeColdTime.GetAsInt()
		t.Logf("flowGraphSkipModeColdTime: %d", flowGraphSkipModeColdTime)

		maxParallelSyncTaskNum := Params.MaxParallelSyncTaskNum.GetAsInt()
		t.Logf("maxParallelSyncTaskNum: %d", maxParallelSyncTaskNum)

		maxParallelSyncMgrTasksPerCPUCore := Params.MaxParallelSyncMgrTasksPerCPUCore.GetAsInt()
		t.Logf("maxParallelSyncMgrTasksPerCPUCore: %d", maxParallelSyncMgrTasksPerCPUCore)
		assert.Equal(t, 16, maxParallelSyncMgrTasksPerCPUCore)

		size := Params.FlushInsertBufferSize.GetAsInt()
		t.Logf("FlushInsertBufferSize: %d", size)

		period := &Params.SyncPeriod
		t.Logf("SyncPeriod: %v", period)
		assert.Equal(t, 10*time.Minute, Params.SyncPeriod.GetAsDuration(time.Second))

		channelWorkPoolSize := Params.ChannelWorkPoolSize.GetAsInt()
		t.Logf("channelWorkPoolSize: %d", channelWorkPoolSize)
		assert.Equal(t, -1, Params.ChannelWorkPoolSize.GetAsInt())

		assert.Equal(t, 4, Params.ImportConcurrencyPerCPUCore.GetAsInt())
		assert.Equal(t, int64(16), Params.MaxImportFileSizeInGB.GetAsInt64())
		assert.Equal(t, 128*1024*1024, Params.ImportDeleteBufferSize.GetAsInt())
		params.Save(Params.ImportDeleteBufferSize.Key, "16")
		assert.Equal(t, 16*1024*1024, Params.ImportDeleteBufferSize.GetAsInt())
		params.Reset(Params.ImportDeleteBufferSize.Key)
		assert.Equal(t, 128*1024*1024, Params.ImportDeleteBufferSize.GetAsInt())
		assert.Equal(t, 10.0, Params.ImportMemoryLimitPercentage.GetAsFloat())
		assert.Equal(t, 0, Params.ImportMaxWriteRetryAttempts.GetAsInt())
		assert.Equal(t, 1, Params.ImportWriteRetryInitialInterval.GetAsInt())
		assert.Equal(t, 60, Params.ImportWriteRetryMaxInterval.GetAsInt())
		// a non-positive or unparseable interval must fall back to the default,
		// otherwise retry.Sleep(0) yields a zero-delay unbounded retry loop.
		for _, invalid := range []string{"0", "-1", "1s"} {
			params.Save(Params.ImportWriteRetryInitialInterval.Key, invalid)
			assert.Equal(t, 1, Params.ImportWriteRetryInitialInterval.GetAsInt())
			params.Save(Params.ImportWriteRetryMaxInterval.Key, invalid)
			assert.Equal(t, 60, Params.ImportWriteRetryMaxInterval.GetAsInt())
		}
		params.Save(Params.ImportWriteRetryInitialInterval.Key, "2")
		assert.Equal(t, 2, Params.ImportWriteRetryInitialInterval.GetAsInt())
		params.Save(Params.ImportWriteRetryMaxInterval.Key, "120")
		assert.Equal(t, 120, Params.ImportWriteRetryMaxInterval.GetAsInt())
		params.Reset(Params.ImportWriteRetryInitialInterval.Key)
		params.Reset(Params.ImportWriteRetryMaxInterval.Key)
		assert.Equal(t, time.Hour, Params.ImportCopyObjectTimeout.GetAsDuration(time.Second))
		params.Save(Params.ImportCopyObjectTimeout.Key, "120")
		assert.Equal(t, 2*time.Minute, Params.ImportCopyObjectTimeout.GetAsDuration(time.Second))
		params.Save(Params.ImportCopyObjectTimeout.Key, "0")
		assert.Equal(t, time.Hour, Params.ImportCopyObjectTimeout.GetAsDuration(time.Second))
		params.Reset(Params.ImportCopyObjectTimeout.Key)
		params.Save("datanode.gracefulStopTimeout", "100")
		assert.Equal(t, 100*time.Second, Params.GracefulStopTimeout.GetAsDuration(time.Second))
		assert.Equal(t, 16, Params.SlotCap.GetAsInt())

		// compaction
		assert.Equal(t, 10, Params.MaxCompactionConcurrency.GetAsInt())
		defaultSortReadConcurrency := min(hardware.GetCPUNum(), 8)
		assert.Equal(t, defaultSortReadConcurrency, Params.SortReadConcurrency.GetAsInt(),
			"sort read concurrency defaults to the number of CPU cores, capped at 8")
		params.Save(Params.SortReadConcurrency.Key, "64")
		assert.Equal(t, 64, Params.SortReadConcurrency.GetAsInt(), "an explicit value is not capped")
		params.Save(Params.SortReadConcurrency.Key, "1")
		assert.Equal(t, 1, Params.SortReadConcurrency.GetAsInt(), "1 keeps the serial reader")
		params.Save(Params.SortReadConcurrency.Key, "-2")
		assert.Equal(t, defaultSortReadConcurrency, Params.SortReadConcurrency.GetAsInt(), "non-positive falls back to the default")
		params.Save(Params.SortReadConcurrency.Key, "abc")
		assert.Equal(t, defaultSortReadConcurrency, Params.SortReadConcurrency.GetAsInt(), "garbage falls back to the default")
		params.Reset(Params.SortReadConcurrency.Key)

		assert.Equal(t, 4, Params.MaxVecIndexBuildConcurrency.GetAsInt())
		assert.Equal(t, 8, Params.JSONStatsBuildMaxWorkers.GetAsInt())
		assert.Equal(t, int64(DefaultJSONStatsBuildMaxInflightBytes),
			Params.JSONStatsBuildMaxInflightBytes.GetAsInt64())
		params.Save(Params.JSONStatsBuildMaxInflightBytes.Key, "-1")
		assert.Equal(t, int64(DefaultJSONStatsBuildMaxInflightBytes),
			Params.JSONStatsBuildMaxInflightBytes.GetAsInt64())
		params.Save(Params.JSONStatsBuildMaxInflightBytes.Key, "invalid")
		assert.Equal(t, int64(DefaultJSONStatsBuildMaxInflightBytes),
			Params.JSONStatsBuildMaxInflightBytes.GetAsInt64())
		params.Save(Params.JSONStatsBuildMaxInflightBytes.Key, "0")
		assert.Equal(t, int64(0),
			Params.JSONStatsBuildMaxInflightBytes.GetAsInt64())
		params.Save(Params.JSONStatsBuildMaxInflightBytes.Key, "67108864")
		assert.Equal(t, int64(67108864),
			Params.JSONStatsBuildMaxInflightBytes.GetAsInt64())
		params.Reset(Params.JSONStatsBuildMaxInflightBytes.Key)

		// clustering compaction
		params.Save("datanode.clusteringCompaction.workPoolSize", "2")
		assert.Equal(t, int64(2), Params.ClusteringCompactionWorkerPoolSize.GetAsInt64())

		assert.Equal(t, 2, Params.BloomFilterApplyParallelFactor.GetAsInt())
		assert.Equal(t, "dataNode.storage.format", Params.StorageFormat.Key)
		assert.Equal(t, "parquet", Params.StorageFormat.GetValue())
		params.Save(Params.StorageFormat.Key, "vortex")
		assert.Equal(t, "vortex", Params.StorageFormat.GetValue())
		params.Reset(Params.StorageFormat.Key)
		assert.Equal(t, 16, Params.WorkerSlotUnit.GetAsInt())
		assert.Equal(t, 0.25, Params.StandaloneSlotRatio.GetAsFloat())
	})

	t.Run("test streamingConfig", func(t *testing.T) {
		assert.Equal(t, false, params.StreamingCfg.WALScannerPauseConsumption.GetAsBool())
		assert.Equal(t, 1*time.Minute, params.StreamingCfg.WALBalancerTriggerInterval.GetAsDurationByParse())
		assert.Equal(t, 10*time.Millisecond, params.StreamingCfg.WALBalancerBackoffInitialInterval.GetAsDurationByParse())
		assert.Equal(t, 5*time.Second, params.StreamingCfg.WALBalancerBackoffMaxInterval.GetAsDurationByParse())
		assert.Equal(t, 2.0, params.StreamingCfg.WALBalancerBackoffMultiplier.GetAsFloat())
		assert.Equal(t, "vchannelFair", params.StreamingCfg.WALBalancerPolicyName.GetValue())
		assert.Equal(t, true, params.StreamingCfg.WALBalancerPolicyAllowRebalance.GetAsBool())
		assert.Equal(t, 5*time.Minute, params.StreamingCfg.WALBalancerPolicyMinRebalanceIntervalThreshold.GetAsDurationByParse())
		assert.Equal(t, 1*time.Second, params.StreamingCfg.WALBalancerPolicyAllowRebalanceRecoveryLagThreshold.GetAsDurationByParse())
		assert.Equal(t, 0.4, params.StreamingCfg.WALBalancerPolicyVChannelFairPChannelWeight.GetAsFloat())
		assert.Equal(t, 0.3, params.StreamingCfg.WALBalancerPolicyVChannelFairVChannelWeight.GetAsFloat())
		assert.Equal(t, 0.01, params.StreamingCfg.WALBalancerPolicyVChannelFairAntiAffinityWeight.GetAsFloat())
		assert.Equal(t, 0.01, params.StreamingCfg.WALBalancerPolicyVChannelFairRebalanceTolerance.GetAsFloat())
		assert.Equal(t, 3, params.StreamingCfg.WALBalancerPolicyVChannelFairRebalanceMaxStep.GetAsInt())
		assert.Equal(t, 30*time.Minute, params.StreamingCfg.WALBalancerOperationTimeout.GetAsDurationByParse())
		assert.Equal(t, 4.0, params.StreamingCfg.WALBroadcasterConcurrencyRatio.GetAsFloat())
		assert.Equal(t, 5*time.Minute, params.StreamingCfg.WALBroadcasterTombstoneCheckInternal.GetAsDurationByParse())
		assert.Equal(t, 8192, params.StreamingCfg.WALBroadcasterTombstoneMaxCount.GetAsInt())
		assert.Equal(t, 24*time.Hour, params.StreamingCfg.WALBroadcasterTombstoneMaxLifetime.GetAsDurationByParse())
		assert.Equal(t, 10*time.Second, params.StreamingCfg.TxnDefaultKeepaliveTimeout.GetAsDurationByParse())
		assert.Equal(t, 30*time.Second, params.StreamingCfg.WALWriteAheadBufferKeepalive.GetAsDurationByParse())
		assert.Equal(t, int64(64*1024*1024), params.StreamingCfg.WALWriteAheadBufferCapacity.GetAsSize())
		assert.Equal(t, 128, params.StreamingCfg.WALReadAheadBufferLength.GetAsInt())
		assert.Equal(t, 1*time.Second, params.StreamingCfg.LoggingAppendSlowThreshold.GetAsDurationByParse())
		assert.Equal(t, int64(640000000), params.StreamingCfg.PartialUpdateVersionIndexMaxBytes.GetAsSize())
		assert.Equal(t, 3*time.Second, params.StreamingCfg.WALRecoveryGracefulCloseTimeout.GetAsDurationByParse())
		assert.Equal(t, 24*time.Hour, params.StreamingCfg.WALRecoverySchemaExpirationTolerance.GetAsDurationByParse())
		assert.Equal(t, 100, params.StreamingCfg.WALRecoveryMaxDirtyMessage.GetAsInt())
		assert.Equal(t, 10*time.Second, params.StreamingCfg.WALRecoveryPersistInterval.GetAsDurationByParse())
		assert.Equal(t, int64(4*1024*1024*1024), params.StreamingCfg.SummaryMaxRetentionBytes.GetAsSize())
		assert.Equal(t, 24*time.Hour, params.StreamingCfg.SummaryMaxRetentionDuration.GetAsDurationByParse())
		assert.Equal(t, 10*time.Minute, params.StreamingCfg.SummaryGCIntervalDuration.GetAsDurationByParse())
		assert.Equal(t, 24*time.Hour, params.StreamingCfg.SummaryOrphanGCIntervalDuration.GetAsDurationByParse())
		assert.Equal(t, int64(64*1024*1024), params.StreamingCfg.SummaryCacheBytesPerPChannel.GetAsSize())
		assert.Equal(t, 256, params.StreamingCfg.IdempotencyMaxKeyLength.GetAsInt())
		assert.Equal(t, int64(4*1024*1024*1024), params.StreamingCfg.WALRecoveryTailLowWatermark.GetAsSize())
		assert.Equal(t, int64(8*1024*1024*1024), params.StreamingCfg.WALRecoveryTailSoftWatermark.GetAsSize())
		assert.Equal(t, int64(16*1024*1024*1024), params.StreamingCfg.WALRecoveryTailHighWatermark.GetAsSize())
		assert.Equal(t, float64(0.6), params.StreamingCfg.FlushMemoryThreshold.GetAsFloat())
		assert.Equal(t, float64(0.2), params.StreamingCfg.FlushGrowingSegmentBytesHwmThreshold.GetAsFloat())
		assert.Equal(t, float64(0.1), params.StreamingCfg.FlushGrowingSegmentBytesLwmThreshold.GetAsFloat())
		assert.Equal(t, 10*time.Minute, params.StreamingCfg.FlushL0MaxLifetime.GetAsDurationByParse())
		assert.Equal(t, 500000, params.StreamingCfg.FlushL0MaxRowNum.GetAsInt())
		assert.Equal(t, int64(32*1024*1024), params.StreamingCfg.FlushL0MaxSize.GetAsSize())
		assert.Equal(t, 30, params.StreamingCfg.OldVersionLastConfirmedWindowSize.GetAsInt())
		assert.Equal(t, 2*time.Second, params.StreamingCfg.DelegatorEmptyTimeTickMaxFilterInterval.GetAsDurationByParse())
		assert.Equal(t, 1*time.Second, params.StreamingCfg.FlushEmptyTimeTickMaxFilterInterval.GetAsDurationByParse())
		assert.Equal(t, 0, params.StreamingCfg.WALBalancerExpectedInitialStreamingNodeNum.GetAsInt())

		// wal rate limit
		assert.Equal(t, int64(20*1024*1024), params.StreamingCfg.WALRateLimitDefaultBurst.GetAsSize())
		assert.Equal(t, 0.85, params.StreamingCfg.WALRateLimitNodeMemorySlowdownThreshold.GetAsFloat())
		assert.Equal(t, 0.90, params.StreamingCfg.WALRateLimitNodeMemoryRejectThreshold.GetAsFloat())
		assert.Equal(t, 0.80, params.StreamingCfg.WALRateLimitNodeMemoryRecoverThreshold.GetAsFloat())

		// append rate limit
		assert.Equal(t, false, params.StreamingCfg.WALRateLimitAppendRateEnabled.GetAsBool())
		assert.Equal(t, int64(32*1024*1024), params.StreamingCfg.WALRateLimitAppendRateSlowdownThreshold.GetAsSize())
		assert.Equal(t, int64(28*1024*1024), params.StreamingCfg.WALRateLimitAppendRateRecoverThreshold.GetAsSize())

		// append rate adaptive rate limit
		assert.Equal(t, 0*time.Second, params.StreamingCfg.WALRateLimitAppendRateAdaptiveRateLimit.SlowdownStartupDelayInterval.GetAsDurationByParse())
		assert.Equal(t, int64(32*1024*1024), params.StreamingCfg.WALRateLimitAppendRateAdaptiveRateLimit.SlowdownHWM.GetAsSize())
		assert.Equal(t, int64(2*1024*1024), params.StreamingCfg.WALRateLimitAppendRateAdaptiveRateLimit.SlowdownLWM.GetAsSize())
		assert.Equal(t, 10*time.Second, params.StreamingCfg.WALRateLimitAppendRateAdaptiveRateLimit.SlowdownDecreaseInterval.GetAsDurationByParse())
		assert.Equal(t, 0.9, params.StreamingCfg.WALRateLimitAppendRateAdaptiveRateLimit.SlowdownDecreaseRatio.GetAsFloat())
		assert.Equal(t, 0*time.Second, params.StreamingCfg.WALRateLimitAppendRateAdaptiveRateLimit.SlowdownRejectDelayInterval.GetAsDurationByParse())
		assert.Equal(t, int64(32*1024*1024), params.StreamingCfg.WALRateLimitAppendRateAdaptiveRateLimit.RecoveryHWM.GetAsSize())
		assert.Equal(t, int64(4*1024*1024), params.StreamingCfg.WALRateLimitAppendRateAdaptiveRateLimit.RecoveryLWM.GetAsSize())
		assert.Equal(t, 10*time.Second, params.StreamingCfg.WALRateLimitAppendRateAdaptiveRateLimit.RecoveryNormalDelayInterval.GetAsDurationByParse())
		assert.Equal(t, int64(512*1024), params.StreamingCfg.WALRateLimitAppendRateAdaptiveRateLimit.RecoveryIncremental.GetAsSize())
		assert.Equal(t, 1*time.Second, params.StreamingCfg.WALRateLimitAppendRateAdaptiveRateLimit.RecoveryIncreaseInterval.GetAsDurationByParse())

		// node memory adaptive rate limit
		assert.Equal(t, 0*time.Second, params.StreamingCfg.WALRateLimitNodeMemoryAdaptiveRateLimit.SlowdownStartupDelayInterval.GetAsDurationByParse())
		assert.Equal(t, int64(4*1024*1024), params.StreamingCfg.WALRateLimitNodeMemoryAdaptiveRateLimit.SlowdownHWM.GetAsSize())
		assert.Equal(t, int64(256*1024), params.StreamingCfg.WALRateLimitNodeMemoryAdaptiveRateLimit.SlowdownLWM.GetAsSize())
		assert.Equal(t, 10*time.Second, params.StreamingCfg.WALRateLimitNodeMemoryAdaptiveRateLimit.SlowdownDecreaseInterval.GetAsDurationByParse())
		assert.Equal(t, 0.8, params.StreamingCfg.WALRateLimitNodeMemoryAdaptiveRateLimit.SlowdownDecreaseRatio.GetAsFloat())
		assert.Equal(t, 0*time.Second, params.StreamingCfg.WALRateLimitNodeMemoryAdaptiveRateLimit.SlowdownRejectDelayInterval.GetAsDurationByParse())
		assert.Equal(t, int64(16*1024*1024), params.StreamingCfg.WALRateLimitNodeMemoryAdaptiveRateLimit.RecoveryHWM.GetAsSize())
		assert.Equal(t, int64(1*1024*1024), params.StreamingCfg.WALRateLimitNodeMemoryAdaptiveRateLimit.RecoveryLWM.GetAsSize())
		assert.Equal(t, 10*time.Second, params.StreamingCfg.WALRateLimitNodeMemoryAdaptiveRateLimit.RecoveryNormalDelayInterval.GetAsDurationByParse())
		assert.Equal(t, int64(256*1024), params.StreamingCfg.WALRateLimitNodeMemoryAdaptiveRateLimit.RecoveryIncremental.GetAsSize())
		assert.Equal(t, 1*time.Second, params.StreamingCfg.WALRateLimitNodeMemoryAdaptiveRateLimit.RecoveryIncreaseInterval.GetAsDurationByParse())

		// WAB pressure is independent of legacy cache capacity and recovery-tail timing.
		assert.Equal(t, 1.5, params.StreamingCfg.WALRateLimitWABSlowdownRatio.GetAsFloat())
		assert.Equal(t, int64(32*1024*1024), params.StreamingCfg.WALRateLimitWABSlowdownRate.GetAsSize())
		assert.Equal(t, float64(2), params.StreamingCfg.WALRateLimitWABRejectRatio.GetAsFloat())

		// recovery storage adaptive rate limit
		assert.Equal(t, 30*time.Second, params.StreamingCfg.WALRateLimitRecoveryStorageAdaptiveRateLimit.SlowdownStartupDelayInterval.GetAsDurationByParse())
		assert.Equal(t, int64(32*1024*1024), params.StreamingCfg.WALRateLimitRecoveryStorageAdaptiveRateLimit.SlowdownHWM.GetAsSize())
		assert.Equal(t, int64(512*1024), params.StreamingCfg.WALRateLimitRecoveryStorageAdaptiveRateLimit.SlowdownLWM.GetAsSize())
		assert.Equal(t, 10*time.Second, params.StreamingCfg.WALRateLimitRecoveryStorageAdaptiveRateLimit.SlowdownDecreaseInterval.GetAsDurationByParse())
		assert.Equal(t, 0.8, params.StreamingCfg.WALRateLimitRecoveryStorageAdaptiveRateLimit.SlowdownDecreaseRatio.GetAsFloat())
		assert.Equal(t, 90*time.Second, params.StreamingCfg.WALRateLimitRecoveryStorageAdaptiveRateLimit.SlowdownRejectDelayInterval.GetAsDurationByParse())
		assert.Equal(t, int64(32*1024*1024), params.StreamingCfg.WALRateLimitRecoveryStorageAdaptiveRateLimit.RecoveryHWM.GetAsSize())
		assert.Equal(t, int64(1*1024*1024), params.StreamingCfg.WALRateLimitRecoveryStorageAdaptiveRateLimit.RecoveryLWM.GetAsSize())
		assert.Equal(t, 30*time.Second, params.StreamingCfg.WALRateLimitRecoveryStorageAdaptiveRateLimit.RecoveryNormalDelayInterval.GetAsDurationByParse())
		assert.Equal(t, int64(1*1024*1024), params.StreamingCfg.WALRateLimitRecoveryStorageAdaptiveRateLimit.RecoveryIncremental.GetAsSize())
		assert.Equal(t, 1*time.Second, params.StreamingCfg.WALRateLimitRecoveryStorageAdaptiveRateLimit.RecoveryIncreaseInterval.GetAsDurationByParse())

		params.Save(params.StreamingCfg.WALBalancerTriggerInterval.Key, "50s")
		params.Save(params.StreamingCfg.WALBalancerBackoffInitialInterval.Key, "50s")
		params.Save(params.StreamingCfg.WALBalancerBackoffMultiplier.Key, "3.5")
		params.Save(params.StreamingCfg.WALBroadcasterConcurrencyRatio.Key, "1.5")
		params.Save(params.StreamingCfg.TxnDefaultKeepaliveTimeout.Key, "3500ms")
		params.Save(params.StreamingCfg.WALWriteAheadBufferKeepalive.Key, "10s")
		params.Save(params.StreamingCfg.WALWriteAheadBufferCapacity.Key, "128k")
		params.Save(params.StreamingCfg.WALBalancerPolicyName.Key, "pchannelFair")
		params.Save(params.StreamingCfg.WALBalancerPolicyVChannelFairPChannelWeight.Key, "0.5")
		params.Save(params.StreamingCfg.WALBalancerPolicyVChannelFairVChannelWeight.Key, "0.4")
		params.Save(params.StreamingCfg.WALBalancerPolicyVChannelFairAntiAffinityWeight.Key, "0.02")
		params.Save(params.StreamingCfg.WALBalancerPolicyVChannelFairRebalanceTolerance.Key, "0.02")
		params.Save(params.StreamingCfg.WALBalancerPolicyVChannelFairRebalanceMaxStep.Key, "4")
		params.Save(params.StreamingCfg.WALBalancerPolicyAllowRebalance.Key, "false")
		params.Save(params.StreamingCfg.WALBalancerPolicyMinRebalanceIntervalThreshold.Key, "10s")
		params.Save(params.StreamingCfg.WALBalancerPolicyAllowRebalanceRecoveryLagThreshold.Key, "1s")
		params.Save(params.StreamingCfg.LoggingAppendSlowThreshold.Key, "3s")
		params.Save(params.StreamingCfg.WALRecoveryGracefulCloseTimeout.Key, "4s")
		params.Save(params.StreamingCfg.WALRecoveryMaxDirtyMessage.Key, "200")
		params.Save(params.StreamingCfg.WALRecoveryPersistInterval.Key, "20s")
		params.Save(params.StreamingCfg.SummaryMaxRetentionBytes.Key, "1GB")
		params.Save(params.StreamingCfg.IdempotencyMaxKeyLength.Key, "2048")
		params.Save(params.StreamingCfg.WALRecoveryTailLowWatermark.Key, "1g")
		params.Save(params.StreamingCfg.WALRecoveryTailSoftWatermark.Key, "2g")
		params.Save(params.StreamingCfg.WALRecoveryTailHighWatermark.Key, "3g")
		params.Save(params.StreamingCfg.FlushMemoryThreshold.Key, "0.7")
		params.Save(params.StreamingCfg.FlushGrowingSegmentBytesHwmThreshold.Key, "0.25")
		params.Save(params.StreamingCfg.FlushGrowingSegmentBytesLwmThreshold.Key, "0.15")
		params.Save(params.StreamingCfg.WALRateLimitDefaultBurst.Key, "10485760") // 10MB
		params.Save(params.StreamingCfg.WALRateLimitAppendRateEnabled.Key, "true")
		params.Save(params.StreamingCfg.WALRateLimitAppendRateSlowdownThreshold.Key, "128m")
		params.Save(params.StreamingCfg.WALRateLimitAppendRateRecoverThreshold.Key, "100m")
		assert.Equal(t, 50*time.Second, params.StreamingCfg.WALBalancerTriggerInterval.GetAsDurationByParse())
		assert.Equal(t, 50*time.Second, params.StreamingCfg.WALBalancerBackoffInitialInterval.GetAsDurationByParse())
		assert.Equal(t, 3.5, params.StreamingCfg.WALBalancerBackoffMultiplier.GetAsFloat())
		assert.Equal(t, 1.5, params.StreamingCfg.WALBroadcasterConcurrencyRatio.GetAsFloat())
		assert.Equal(t, "pchannelFair", params.StreamingCfg.WALBalancerPolicyName.GetValue())
		assert.Equal(t, false, params.StreamingCfg.WALBalancerPolicyAllowRebalance.GetAsBool())
		assert.Equal(t, 10*time.Second, params.StreamingCfg.WALBalancerPolicyMinRebalanceIntervalThreshold.GetAsDurationByParse())
		assert.Equal(t, 1*time.Second, params.StreamingCfg.WALBalancerPolicyAllowRebalanceRecoveryLagThreshold.GetAsDurationByParse())
		assert.Equal(t, 0.5, params.StreamingCfg.WALBalancerPolicyVChannelFairPChannelWeight.GetAsFloat())
		assert.Equal(t, 0.4, params.StreamingCfg.WALBalancerPolicyVChannelFairVChannelWeight.GetAsFloat())
		assert.Equal(t, 0.02, params.StreamingCfg.WALBalancerPolicyVChannelFairAntiAffinityWeight.GetAsFloat())
		assert.Equal(t, 0.02, params.StreamingCfg.WALBalancerPolicyVChannelFairRebalanceTolerance.GetAsFloat())
		assert.Equal(t, 4, params.StreamingCfg.WALBalancerPolicyVChannelFairRebalanceMaxStep.GetAsInt())
		assert.Equal(t, 3500*time.Millisecond, params.StreamingCfg.TxnDefaultKeepaliveTimeout.GetAsDurationByParse())
		assert.Equal(t, 10*time.Second, params.StreamingCfg.WALWriteAheadBufferKeepalive.GetAsDurationByParse())
		assert.Equal(t, int64(128*1024), params.StreamingCfg.WALWriteAheadBufferCapacity.GetAsSize())
		assert.Equal(t, 3*time.Second, params.StreamingCfg.LoggingAppendSlowThreshold.GetAsDurationByParse())
		assert.Equal(t, 4*time.Second, params.StreamingCfg.WALRecoveryGracefulCloseTimeout.GetAsDurationByParse())
		assert.Equal(t, 200, params.StreamingCfg.WALRecoveryMaxDirtyMessage.GetAsInt())
		assert.Equal(t, 20*time.Second, params.StreamingCfg.WALRecoveryPersistInterval.GetAsDurationByParse())
		assert.Equal(t, int64(1024*1024*1024), params.StreamingCfg.SummaryMaxRetentionBytes.GetAsSize())
		assert.Equal(t, 2048, params.StreamingCfg.IdempotencyMaxKeyLength.GetAsInt())
		assert.Equal(t, int64(1*1024*1024*1024), params.StreamingCfg.WALRecoveryTailLowWatermark.GetAsSize())
		assert.Equal(t, int64(2*1024*1024*1024), params.StreamingCfg.WALRecoveryTailSoftWatermark.GetAsSize())
		assert.Equal(t, int64(3*1024*1024*1024), params.StreamingCfg.WALRecoveryTailHighWatermark.GetAsSize())
		assert.Equal(t, float64(0.7), params.StreamingCfg.FlushMemoryThreshold.GetAsFloat())
		assert.Equal(t, float64(0.25), params.StreamingCfg.FlushGrowingSegmentBytesHwmThreshold.GetAsFloat())
		assert.Equal(t, float64(0.15), params.StreamingCfg.FlushGrowingSegmentBytesLwmThreshold.GetAsFloat())
		assert.Equal(t, 10*1024*1024, params.StreamingCfg.WALRateLimitDefaultBurst.GetAsInt())
		assert.Equal(t, true, params.StreamingCfg.WALRateLimitAppendRateEnabled.GetAsBool())
		assert.Equal(t, int64(128*1024*1024), params.StreamingCfg.WALRateLimitAppendRateSlowdownThreshold.GetAsSize())
		assert.Equal(t, int64(100*1024*1024), params.StreamingCfg.WALRateLimitAppendRateRecoverThreshold.GetAsSize())
	})

	t.Run("channel config priority", func(t *testing.T) {
		Params := &params.CommonCfg
		params.Save(Params.RootCoordDml.Key, "dml1")
		params.Save(Params.RootCoordDml.FallbackKeys[0], "dml2")

		assert.Equal(t, "by-dev-dml1", Params.RootCoordDml.GetValue())
	})

	t.Run("clustering compaction config", func(t *testing.T) {
		Params := &params.CommonCfg
		params.Save("common.usePartitionKeyAsClusteringKey", "true")
		assert.Equal(t, true, Params.UsePartitionKeyAsClusteringKey.GetAsBool())
		params.Save("common.useVectorAsClusteringKey", "true")
		assert.Equal(t, true, Params.UseVectorAsClusteringKey.GetAsBool())
		params.Save("common.enableVectorClusteringKey", "true")
		assert.Equal(t, true, Params.EnableVectorClusteringKey.GetAsBool())
	})
}

func TestDataCoordCompactionTargetConfig(t *testing.T) {
	base := NewBaseTable(SkipRemote(true))
	var params ComponentParam
	params.Init(base)

	cfg := &params.DataCoordCfg
	assert.Equal(t, "dataCoord.compaction.enableTargetBasedCompaction", cfg.EnableTargetBasedCompaction.Key)
	assert.Equal(t, "3.0.0", cfg.EnableTargetBasedCompaction.Version)
	assert.Equal(t, "false", cfg.EnableTargetBasedCompaction.DefaultValue)
	assert.False(t, cfg.EnableTargetBasedCompaction.GetAsBool())

	base.Save(cfg.EnableTargetBasedCompaction.Key, "true")
	assert.True(t, cfg.EnableTargetBasedCompaction.GetAsBool())

	field, ok := reflect.TypeOf(dataCoordConfig{}).FieldByName("EnableTargetBasedCompaction")
	assert.True(t, ok)
	assert.Equal(t, "false", field.Tag.Get("refreshable"))

	assert.Equal(t, "dataCoord.compaction.target.maxEventsPerReconcile", cfg.TargetCompactionMaxEvents.Key)
	assert.Equal(t, "3.0.0", cfg.TargetCompactionMaxEvents.Version)
	assert.Equal(t, "100", cfg.TargetCompactionMaxEvents.DefaultValue)
	assert.Equal(t, 100, cfg.TargetCompactionMaxEvents.GetAsInt())

	for _, value := range []string{"0", "-1", "invalid"} {
		base.Save(cfg.TargetCompactionMaxEvents.Key, value)
		assert.Equal(t, 100, cfg.TargetCompactionMaxEvents.GetAsInt())
	}
	base.Save(cfg.TargetCompactionMaxEvents.Key, "25")
	assert.Equal(t, 25, cfg.TargetCompactionMaxEvents.GetAsInt())

	field, ok = reflect.TypeOf(dataCoordConfig{}).FieldByName("TargetCompactionMaxEvents")
	assert.True(t, ok)
	assert.Equal(t, "true", field.Tag.Get("refreshable"))
}

func TestDataCoordForceMergeMemoryFactorConfig(t *testing.T) {
	base := NewBaseTable(SkipRemote(true))
	var cfg dataCoordConfig
	cfg.init(base)
	for _, value := range []string{"NaN", "+Inf", "-Inf", "invalid"} {
		base.Save(cfg.CompactionForceMergeDataNodeMemoryFactor.Key, value)
		base.Save(cfg.CompactionForceMergeQueryNodeMemoryFactor.Key, value)
		assert.Equal(t, 4.0, cfg.CompactionForceMergeDataNodeMemoryFactor.GetAsFloat(), value)
		assert.Equal(t, 4.0, cfg.CompactionForceMergeQueryNodeMemoryFactor.GetAsFloat(), value)

		_, err := metricsinfo.MarshalComponentInfos(metricsinfo.DataCoordInfos{
			SystemConfigurations: metricsinfo.DataCoordConfiguration{
				ForceMergeDataNodeMemoryFactor:  cfg.CompactionForceMergeDataNodeMemoryFactor.GetAsFloat(),
				ForceMergeQueryNodeMemoryFactor: cfg.CompactionForceMergeQueryNodeMemoryFactor.GetAsFloat(),
			},
		})
		assert.NoError(t, err, value)
	}

	for _, value := range []string{"-1", "0", "0.5", "0.9999"} {
		base.Save(cfg.CompactionForceMergeDataNodeMemoryFactor.Key, value)
		base.Save(cfg.CompactionForceMergeQueryNodeMemoryFactor.Key, value)
		assert.Equal(t, 1.0, cfg.CompactionForceMergeDataNodeMemoryFactor.GetAsFloat(), value)
		assert.Equal(t, 1.0, cfg.CompactionForceMergeQueryNodeMemoryFactor.GetAsFloat(), value)
	}

	for _, test := range []struct {
		value    string
		expected float64
	}{
		{value: "1.0", expected: 1.0},
		{value: "1.0001", expected: 1.0001},
		{value: "2.5", expected: 2.5},
		{value: "8", expected: 8.0},
	} {
		base.Save(cfg.CompactionForceMergeDataNodeMemoryFactor.Key, test.value)
		base.Save(cfg.CompactionForceMergeQueryNodeMemoryFactor.Key, test.value)
		assert.Equal(t, test.expected, cfg.CompactionForceMergeDataNodeMemoryFactor.GetAsFloat(), test.value)
		assert.Equal(t, test.expected, cfg.CompactionForceMergeQueryNodeMemoryFactor.GetAsFloat(), test.value)
	}
}

func TestForbiddenItem(t *testing.T) {
	params := &ComponentParam{}
	params.Init(NewBaseTable(SkipRemote(true), SkipEnv(true)))

	params.baseTable.mgr.OnEvent(&config.Event{
		Key:   params.CommonCfg.ClusterPrefix.Key,
		Value: "new-cluster",
	})
	assert.Equal(t, "by-dev", params.CommonCfg.ClusterPrefix.GetValue())
}

func TestFormatDurationWithMillisecondFallback(t *testing.T) {
	assert.Equal(t, "", formatDurationWithMillisecondFallback(""))
	assert.Equal(t, "", formatDurationWithMillisecondFallback("  "))
	assert.Equal(t, "100ms", formatDurationWithMillisecondFallback("100"))
	assert.Equal(t, "1.5ms", formatDurationWithMillisecondFallback("1.5"))
	assert.Equal(t, "2s", formatDurationWithMillisecondFallback("2s"))
	assert.Equal(t, "invalid", formatDurationWithMillisecondFallback("invalid"))
}

func TestCachedParam(t *testing.T) {
	Init()
	params := Get()

	assert.Equal(t, 256*1024*1024, params.QueryCoordGrpcServerCfg.ServerMaxRecvSize.GetAsInt())
	assert.Equal(t, 256*1024*1024, params.QueryCoordGrpcServerCfg.ServerMaxRecvSize.GetAsInt())

	assert.Equal(t, int32(16), params.DataNodeCfg.FlowGraphMaxQueueLength.GetAsInt32())
	assert.Equal(t, int32(16), params.DataNodeCfg.FlowGraphMaxQueueLength.GetAsInt32())
	assert.Equal(t, int64(1000000), params.DataNodeCfg.ExternalCollectionTargetRowsPerSegment.GetAsInt64())
	assert.Equal(t, int64(64), params.DataNodeCfg.ExternalCollectionPaimonMaxDataSplitsPerSegment.GetAsInt64())

	assert.Equal(t, uint(100000), params.CommonCfg.BloomFilterSize.GetAsUint())
	assert.Equal(t, uint(100000), params.CommonCfg.BloomFilterSize.GetAsUint())
	assert.True(t, params.CommonCfg.BloomFilterEnabled.GetAsBool())
	assert.Equal(t, "BlockedBloomFilter", params.CommonCfg.BloomFilterType.GetValue())

	assert.Equal(t, uint64(8388608), params.MQCfg.PursuitBufferSize.GetAsUint64())
	assert.Equal(t, uint64(8388608), params.MQCfg.PursuitBufferSize.GetAsUint64())

	assert.Equal(t, 60, params.MQCfg.PursuitBufferTime.GetAsInt())

	assert.Equal(t, int64(1024), params.DataCoordCfg.SegmentMaxSize.GetAsInt64())
	assert.Equal(t, int64(1024), params.DataCoordCfg.SegmentMaxSize.GetAsInt64())

	assert.Equal(t, 0.85, params.QuotaConfig.DataNodeMemoryLowWaterLevel.GetAsFloat())
	assert.Equal(t, 0.85, params.QuotaConfig.DataNodeMemoryLowWaterLevel.GetAsFloat())

	assert.Equal(t, 1*time.Hour, params.DataCoordCfg.GCInterval.GetAsDuration(time.Second))
	assert.Equal(t, 1*time.Hour, params.DataCoordCfg.GCInterval.GetAsDuration(time.Second))

	assert.Equal(t, 1*time.Hour, params.DataCoordCfg.PKIndexGCInterval.GetAsDuration(time.Second))
	assert.Equal(t, 24*time.Hour, params.DataCoordCfg.PKIndexGCGrace.GetAsDuration(time.Second))
	assert.Equal(t, 8, params.DataCoordCfg.PKIndexManifestRetainVersions.GetAsInt())
	assert.Equal(t, 1*time.Hour, params.DataCoordCfg.PKIndexManifestRetainDuration.GetAsDuration(time.Second))
	assert.Equal(t, 4, params.DataCoordCfg.PKIndexCompactionL0Trigger.GetAsInt())
	assert.Equal(t, 4, params.DataCoordCfg.PKIndexCompactionMinMergeRuns.GetAsInt())
	assert.Equal(t, 4.0, params.DataCoordCfg.PKIndexCompactionSizeRatio.GetAsFloat())
	assert.Equal(t, 1.0, params.DataCoordCfg.PKIndexCompactionSpaceAmpRatio.GetAsFloat())
	assert.Equal(t, int64(8589934592), params.DataCoordCfg.PKIndexCompactionMaxInputBytes.GetAsInt64())
	assert.Equal(t, 64, params.DataCoordCfg.PKIndexCompactionMaxInputTables.GetAsInt())
	assert.Equal(t, 16, params.DataCoordCfg.PKIndexCompactionMaxConcurrent.GetAsInt())
	assert.Equal(t, int64(33554432), params.DataCoordCfg.PKIndexCompactionTargetFileSize.GetAsInt64())
	assert.Equal(t, 4, params.DataCoordCfg.PKIndexCompactionSlotUsage.GetAsInt())
	assert.Equal(t, 600*time.Second, params.DataNodeCfg.PKIndexCompactionTerminalTaskTTL.GetAsDuration(time.Second))
	assert.Equal(t, 4, params.DataNodeCfg.PKIndexCompactionParallelism.GetAsInt())
	assert.Equal(t, int64(1073741824), params.DataNodeCfg.PKIndexCompactionDiskMargin.GetAsInt64())

	params.Save(params.QuotaConfig.DiskQuota.Key, "192")
	assert.Equal(t, float64(192*1024*1024), params.QuotaConfig.DiskQuota.GetAsFloat())
	assert.Equal(t, float64(192*1024*1024), params.QuotaConfig.DiskQuotaPerCollection.GetAsFloat())
	params.Save(params.QuotaConfig.DiskQuota.Key, "256")
	assert.Equal(t, float64(256*1024*1024), params.QuotaConfig.DiskQuota.GetAsFloat())
	assert.Equal(t, float64(256*1024*1024), params.QuotaConfig.DiskQuotaPerCollection.GetAsFloat())
	params.Save(params.QuotaConfig.DiskQuota.Key, "192")
}

func TestFallbackParam(t *testing.T) {
	params := &ComponentParam{}
	params.Init(NewBaseTable(SkipRemote(true), SkipEnv(true)))
	params.Save("common.chanNamePrefix.cluster", "foo")

	assert.Equal(t, "foo", params.CommonCfg.ClusterPrefix.GetValue())
}

func TestImportIdempotencyParams(t *testing.T) {
	params := ComponentParam{}
	params.Init(NewBaseTable(SkipRemote(true)))

	assert.Equal(t, 256, params.StreamingCfg.IdempotencyMaxKeyLength.GetAsInt())

	// The advertised idempotency window is the tombstone retention, so an import
	// job must outlive its tombstone. Otherwise a retry inside the window resolves
	// to a jobID GetImportProgress can no longer find.
	assert.Equal(t, 172800, params.DataCoordCfg.ImportTaskRetention.GetAsInt())

	// Headroom, not equality. A tombstone's age is measured from the last
	// StreamingCoord start, so a restart extends its remaining life by up to another
	// maxLifetime while this retention keeps counting from the job's own completion.
	// Equal defaults satisfy the >= above yet break on the first restart, which is
	// how adversarial review on milvus#52544 found this; one restart per tombstone
	// lifetime is what the 2x covers.
	assert.GreaterOrEqual(t,
		params.DataCoordCfg.ImportTaskRetention.GetAsDuration(time.Second),
		2*params.StreamingCfg.WALBroadcasterTombstoneMaxLifetime.GetAsDurationByParse())
}

func TestWriteSegmentIndexToManifest(t *testing.T) {
	params := ComponentParam{}
	params.Init(NewBaseTable(SkipRemote(true)))

	// QueryView physical preparation follows the published Manifest version.
	assert.True(t, params.DataCoordCfg.WriteSegmentIndexToManifest.GetAsBool())

	params.Save(params.DataCoordCfg.WriteSegmentIndexToManifest.Key, "false")
	assert.False(t, params.DataCoordCfg.WriteSegmentIndexToManifest.GetAsBool())

	params.Save(params.DataCoordCfg.WriteSegmentIndexToManifest.Key, "true")
	assert.True(t, params.DataCoordCfg.WriteSegmentIndexToManifest.GetAsBool())

	// Explicit invalid boolean values retain the parameter parser's behavior.
	params.Save(params.DataCoordCfg.WriteSegmentIndexToManifest.Key, "yes")
	assert.False(t, params.DataCoordCfg.WriteSegmentIndexToManifest.GetAsBool())
}

func TestManifestIndexBackfillParams(t *testing.T) {
	params := ComponentParam{}
	params.Init(NewBaseTable(SkipRemote(true), SkipEnv(true)))

	enabled := &params.DataCoordCfg.ManifestIndexBackfillEnabled
	assert.Equal(t, "false", enabled.DefaultValue)
	assert.False(t, enabled.GetAsBool())
	params.Save(enabled.Key, "true")
	assert.True(t, enabled.GetAsBool())
	field, ok := reflect.TypeFor[dataCoordConfig]().FieldByName("ManifestIndexBackfillEnabled")
	require.True(t, ok)
	assert.Equal(t, "false", field.Tag.Get("refreshable"))

	assert.Equal(t, 60*time.Second, params.DataCoordCfg.ManifestIndexBackfillInterval.GetAsDuration(time.Second))
	assert.Equal(t, 1000, params.DataCoordCfg.ManifestIndexBackfillBatchSize.GetAsInt())
	assert.Equal(t, 16, params.DataCoordCfg.ManifestIndexBackfillConcurrency.GetAsInt())

	params.Save(params.DataCoordCfg.ManifestIndexBackfillBatchSize.Key, "0")
	assert.Equal(t, 1, params.DataCoordCfg.ManifestIndexBackfillBatchSize.GetAsInt())

	params.Save(params.DataCoordCfg.ManifestIndexBackfillConcurrency.Key, "0")
	assert.Equal(t, 1, params.DataCoordCfg.ManifestIndexBackfillConcurrency.GetAsInt())
	params.Save(params.DataCoordCfg.ManifestIndexBackfillConcurrency.Key, "2147483648")
	assert.Equal(t, math.MaxInt32, params.DataCoordCfg.ManifestIndexBackfillConcurrency.GetAsInt())
}

func TestSegmentIndexManifestLoadConcurrency(t *testing.T) {
	params := ComponentParam{}
	params.Init(NewBaseTable(SkipRemote(true)))

	// On-demand reads are object storage I/O behind cgo and use a separate budget.
	assert.Equal(t, 64, params.DataCoordCfg.SegmentIndexManifestLoadConcurrency.GetAsInt())
	assert.NotEqual(t,
		params.MetaStoreCfg.ReadConcurrency.Key,
		params.DataCoordCfg.SegmentIndexManifestLoadConcurrency.Key)

	// A pool size below 1 would deadlock the scan, so it is clamped, not trusted.
	params.Save(params.DataCoordCfg.SegmentIndexManifestLoadConcurrency.Key, "0")
	assert.Equal(t, 1, params.DataCoordCfg.SegmentIndexManifestLoadConcurrency.GetAsInt())
	params.Save(params.DataCoordCfg.SegmentIndexManifestLoadConcurrency.Key, "-8")
	assert.Equal(t, 1, params.DataCoordCfg.SegmentIndexManifestLoadConcurrency.GetAsInt())

	// Excessive native concurrency is clamped independently of integer overflow.
	params.Save(params.DataCoordCfg.SegmentIndexManifestLoadConcurrency.Key, "2147483648")
	assert.Equal(t, 256, params.DataCoordCfg.SegmentIndexManifestLoadConcurrency.GetAsInt())
}

func TestManifestFFIConcurrency(t *testing.T) {
	params := ComponentParam{}
	params.Init(NewBaseTable(SkipRemote(true)))

	// Process-wide budget for blocking manifest FFI calls; a sane default that
	// still leaves headroom above the per-context datacoord pools (commits 16,
	// reads 64, GC 1) so they keep independent throughput while the process
	// wide ceiling caps cgo thread growth.
	assert.Equal(t, 128, params.CommonCfg.ManifestFFIConcurrency.GetAsInt())

	// A zero or negative budget would deadlock every manifest FFI call.
	params.Save(params.CommonCfg.ManifestFFIConcurrency.Key, "0")
	assert.Equal(t, 1, params.CommonCfg.ManifestFFIConcurrency.GetAsInt())
	params.Save(params.CommonCfg.ManifestFFIConcurrency.Key, "-3")
	assert.Equal(t, 1, params.CommonCfg.ManifestFFIConcurrency.GetAsInt())

	// Excessive concurrency defeats the thread cap and is clamped.
	params.Save(params.CommonCfg.ManifestFFIConcurrency.Key, "100000")
	assert.Equal(t, 2048, params.CommonCfg.ManifestFFIConcurrency.GetAsInt())
}

func TestStorageRuntimeThreadPoolsRequireRestart(t *testing.T) {
	params := &ComponentParam{}
	params.Init(NewBaseTable(SkipRemote(true)))
	for _, item := range []*ParamItem{
		&params.CommonCfg.ArrowCPUThreadPoolCoefficient,
		&params.CommonCfg.ArrowCPUThreadPoolMaxCapacity,
		&params.CommonCfg.ArrowIOThreadPoolCoefficient,
		&params.CommonCfg.ArrowIOThreadPoolMaxCapacity,
		&params.CommonCfg.DataNodeReaderThreadPoolCoefficient,
		&params.CommonCfg.DataNodeIOThreadPoolCoefficient,
	} {
		t.Run(item.Key, func(t *testing.T) {
			initial := item.GetValue()
			params.baseTable.mgr.OnEvent(&config.Event{
				EventType: config.UpdateType,
				Key:       item.Key,
				Value:     "7",
			})
			assert.Equal(t, initial, item.GetValue())
		})
	}
}

func TestPartialUpdateEnableCASConfig(t *testing.T) {
	params := &ComponentParam{}
	params.Init(NewBaseTable())
	item := &params.StreamingCfg.PartialUpdateEnableCAS
	assert.Equal(t, "streaming.partialUpdate.enableCAS", item.Key)
	assert.Equal(t, "3.0.4", item.Version)
	assert.False(t, item.Export)
	assert.True(t, item.GetAsBool())
	assert.NoError(t, params.Save(item.Key, "false"))
	assert.False(t, item.GetAsBool())
}

func TestPartialUpdateRecoveryDecodeTimeoutConfig(t *testing.T) {
	params := &ComponentParam{}
	params.Init(NewBaseTable())
	item := &params.StreamingCfg.PartialUpdateRecoveryDecodeTimeout
	assert.Equal(t, "streaming.partialUpdate.recoveryDecodeTimeout", item.Key)
	assert.Equal(t, "3.0.4", item.Version)
	assert.False(t, item.Export)
	assert.Equal(t, 5*time.Second, item.GetAsDurationByParse())
	assert.NoError(t, params.Save(item.Key, "30s"))
	assert.Equal(t, 30*time.Second, item.GetAsDurationByParse())
	assert.NoError(t, params.Save(item.Key, "0s"))
	assert.Equal(t, time.Duration(0), item.GetAsDurationByParse())
	assert.NoError(t, params.Reset(item.Key))
	assert.Equal(t, 5*time.Second, item.GetAsDurationByParse())
}

func TestPKIndexEnabledConfig(t *testing.T) {
	patch := mockey.Mock(hardware.GetMemoryCount).Return(uint64(32) << 30).Build()
	defer patch.UnPatch()

	params := &ComponentParam{}
	params.Init(NewBaseTable(SkipRemote(true)))
	item := &params.StreamingCfg.PKIndexEnabled
	assert.Equal(t, "streaming.pkindex.enabled", item.Key)
	assert.False(t, item.Export)
	assert.False(t, item.GetAsBool())
	// 8% of 32 GiB cgroup memory = 2748779069 bytes (~2.56 GiB).
	assert.Equal(t, int64(2748779069), params.StreamingCfg.PKIndexBlockCacheSize.GetAsSize())
	assert.Equal(t, 4096, params.StreamingCfg.PKIndexMaxOpenFiles.GetAsInt())
	assert.Equal(t, int64(32*1024*1024), params.StreamingCfg.PKIndexMemTableSize.GetAsSize())
	assert.Equal(t, int64(64*1024*1024), params.StreamingCfg.PKIndexHandoverActiveBytes.GetAsSize())
	assert.Equal(t, 12, params.StreamingCfg.PKIndexHandoverMaxActiveL0Files.GetAsInt())
	assert.Equal(t, int64(2*1024*1024*1024), params.StreamingCfg.PKIndexHandoverTailBytes.GetAsSize())
	assert.Equal(t, 60*time.Second, params.StreamingCfg.PKIndexHandoverMaxBackoff.GetAsDurationByParse())
	assert.Equal(t, 60*time.Second, params.StreamingCfg.PKIndexManifestRefreshInterval.GetAsDurationByParse())
	assert.NoError(t, params.Save(item.Key, "true"))
	assert.True(t, item.GetAsBool())
	assert.NoError(t, params.Reset(item.Key))
	assert.False(t, item.GetAsBool())
	for _, startupItem := range []*ParamItem{
		&params.StreamingCfg.PKIndexEnabled,
		&params.StreamingCfg.PKIndexBlockCacheSize,
		&params.StreamingCfg.PKIndexMaxOpenFiles,
	} {
		assert.True(t, startupItem.Forbidden, startupItem.Key)
	}
}

func TestPKIndexBlockCacheSizeAutoAndOverride(t *testing.T) {
	t.Run("auto 8% of cgroup memory", func(t *testing.T) {
		patch := mockey.Mock(hardware.GetMemoryCount).Return(uint64(16) << 30).Build()
		defer patch.UnPatch()

		params := &ComponentParam{}
		params.Init(NewBaseTable(SkipRemote(true)))
		want := int64((uint64(16)<<30)/100*8 + ((uint64(16)<<30)%100)*8/100)
		assert.Equal(t, want, params.StreamingCfg.PKIndexBlockCacheSize.GetAsSize())
	})

	t.Run("floor 64 MiB for tiny or unknown memory", func(t *testing.T) {
		for _, mem := range []uint64{0, 256 << 20, 512 << 20} {
			patch := mockey.Mock(hardware.GetMemoryCount).Return(mem).Build()
			params := &ComponentParam{}
			params.Init(NewBaseTable(SkipRemote(true)))
			assert.Equal(t, int64(64<<20), params.StreamingCfg.PKIndexBlockCacheSize.GetAsSize())
			patch.UnPatch()
		}
	})

	t.Run("explicit positive override respected and non-positive falls back to auto", func(t *testing.T) {
		patch := mockey.Mock(hardware.GetMemoryCount).Return(uint64(32) << 30).Build()
		defer patch.UnPatch()

		params := &ComponentParam{}
		params.Init(NewBaseTable(SkipRemote(true)))
		key := params.StreamingCfg.PKIndexBlockCacheSize.Key

		require.NoError(t, params.Save(key, "512m"))
		assert.Equal(t, int64(512<<20), params.StreamingCfg.PKIndexBlockCacheSize.GetAsSize())

		require.NoError(t, params.Save(key, "2g"))
		assert.Equal(t, int64(2<<30), params.StreamingCfg.PKIndexBlockCacheSize.GetAsSize())

		require.NoError(t, params.Save(key, "0"))
		assert.Equal(t, int64(2748779069), params.StreamingCfg.PKIndexBlockCacheSize.GetAsSize())

		require.NoError(t, params.Save(key, "-1"))
		assert.Equal(t, int64(2748779069), params.StreamingCfg.PKIndexBlockCacheSize.GetAsSize())
	})
}

func TestSnapshotDescriptionLengthConfig(t *testing.T) {
	params := &ComponentParam{}
	params.Init(NewBaseTable(SkipRemote(true)))
	limit := &params.ProxyCfg.MaxSnapshotDescriptionLength
	assert.Equal(t, "proxy.maxSnapshotDescriptionLength", limit.Key)
	assert.Equal(t, "3.0.5", limit.Version)
	assert.False(t, limit.Export)
	assert.Equal(t, 1024, limit.GetAsInt())
	require.NoError(t, params.Save(limit.Key, "2048"))
	assert.Equal(t, 2048, limit.GetAsInt())
	require.NoError(t, params.Reset(limit.Key))
	assert.Equal(t, 1024, limit.GetAsInt())
	field, ok := reflect.TypeOf(&params.ProxyCfg).Elem().FieldByName("MaxSnapshotDescriptionLength")
	require.True(t, ok)
	assert.Equal(t, "true", field.Tag.Get("refreshable"))
}

func TestProxyLocalCollectionVisibilityDefault(t *testing.T) {
	params := &ComponentParam{}
	params.Init(NewBaseTable(SkipRemote(true)))
	require.False(t, params.ProxyCfg.EnableLocalCollectionVisibility.GetAsBool())
	require.False(t, params.ProxyCfg.EnableLocalCollectionVisibility.Export)
	require.NoError(t, params.Save(params.ProxyCfg.EnableLocalCollectionVisibility.Key, "true"))
	require.True(t, params.ProxyCfg.EnableLocalCollectionVisibility.GetAsBool())
}

func TestProxyBlobTypeDefault(t *testing.T) {
	params := &ComponentParam{}
	params.Init(NewBaseTable(SkipRemote(true)))
	require.False(t, params.ProxyCfg.EnableBlobType.GetAsBool())
	require.False(t, params.ProxyCfg.EnableBlobType.Export)
	require.Equal(t, int64(65535), params.ProxyCfg.MaxBlobLength.GetAsInt64())
	require.False(t, params.ProxyCfg.MaxBlobLength.Export)
	require.NoError(t, params.Save(params.ProxyCfg.EnableBlobType.Key, "true"))
	require.True(t, params.ProxyCfg.EnableBlobType.GetAsBool())
}

func TestCredentialBrokerStartupPolicy(t *testing.T) {
	const key = "common.security.credentialBrokerAllowedEndpoints"
	const endpoint = "https://broker.example.com/v1/credentials/assume-role"
	bt := NewBaseTable(SkipRemote(true), SkipEnv(true), Files(nil))
	defer bt.mgr.Close()
	require.NoError(t, bt.Save(key, `["`+endpoint+`"]`))
	var params ComponentParam
	params.Init(bt)
	require.Equal(t, []string{endpoint}, params.CommonCfg.CredentialBrokerPolicy().Endpoints())
	// Runtime updates cannot expand a startup security policy.
	require.NoError(t, bt.Save(key, `["https://other"]`))
	require.Equal(t, []string{endpoint}, params.CommonCfg.CredentialBrokerPolicy().Endpoints())
	bad := NewBaseTable(SkipRemote(true), SkipEnv(true), Files(nil))
	defer bad.mgr.Close()
	require.NoError(t, bad.Save(key, `["file:///tmp/broker"]`))
	require.Panics(t, func() { var invalid ComponentParam; invalid.Init(bad) })
}

func TestExternalTableServerIdentityStartupPolicy(t *testing.T) {
	const key = "common.security.allowExternalTableServerIdentity"
	nodeIAM := map[string]string{specutil.ExtfsKeyUseIAM: "true"}
	bt := NewBaseTable(SkipRemote(true), SkipEnv(true), Files(nil))
	defer bt.mgr.Close()
	var params ComponentParam
	params.Init(bt)
	require.False(t, params.CommonCfg.AllowExternalTableServerIdentity.GetAsBool())
	require.False(t, params.CommonCfg.CredentialBrokerPolicy().AllowsServerIdentity())
	require.Error(t, params.CommonCfg.CredentialBrokerPolicy().Validate(nodeIAM))

	allowed := NewBaseTable(SkipRemote(true), SkipEnv(true), Files(nil))
	defer allowed.mgr.Close()
	require.NoError(t, allowed.Save(key, "true"))
	var allowedParams ComponentParam
	allowedParams.Init(allowed)
	require.True(t, allowedParams.CommonCfg.CredentialBrokerPolicy().AllowsServerIdentity())
	require.NoError(t, allowedParams.CommonCfg.CredentialBrokerPolicy().Validate(nodeIAM))
	// Runtime updates cannot change the startup policy.
	require.NoError(t, allowed.Save(key, "false"))
	require.True(t, allowedParams.CommonCfg.CredentialBrokerPolicy().AllowsServerIdentity())
}

func TestCredentialBrokerStartupPolicyJSON(t *testing.T) {
	const key = "common.security.credentialBrokerAllowedEndpoints"
	for _, raw := range []string{"", "  ", "[]"} {
		t.Run("empty_"+raw, func(t *testing.T) {
			bt := NewBaseTable(SkipRemote(true), SkipEnv(true), Files(nil))
			defer bt.mgr.Close()
			require.NoError(t, bt.Save(key, raw))
			var params ComponentParam
			params.Init(bt)
			require.Empty(t, params.CommonCfg.CredentialBrokerPolicy().Endpoints())
			require.Error(t, params.CommonCfg.CredentialBrokerPolicy().Validate(map[string]string{specutil.ExtfsKeyCredentialEndpoint: "https://broker/token"}))
		})
	}
	for _, raw := range []string{"null", "{}", "true", `"https://broker/token"`, "https://broker/token,https://other/token", `["https://broker/token",]`, `[42]`, `[null]`, `[""]`} {
		t.Run("invalid_"+raw, func(t *testing.T) {
			bt := NewBaseTable(SkipRemote(true), SkipEnv(true), Files(nil))
			defer bt.mgr.Close()
			require.NoError(t, bt.Save(key, raw))
			require.Panics(t, func() { var params ComponentParam; params.Init(bt) })
		})
	}
}

func TestCredentialBrokerStartupPolicyYAMLQuery(t *testing.T) {
	const endpoint = "https://broker.example/token?scope=a,b&audience=a,https://nested.example/token"
	const other = "https://other.example/token"
	dir := t.TempDir()
	t.Setenv("MILVUSCONF", dir)
	yaml := `common:
  security:
    credentialBrokerAllowedEndpoints: '["` + endpoint + `","` + other + `"]'
`
	require.NoError(t, os.WriteFile(filepath.Join(dir, "milvus.yaml"), []byte(yaml), 0o600))
	bt := NewBaseTable(SkipRemote(true), SkipEnv(true), Files([]string{"milvus.yaml"}), Interval(0))
	defer bt.mgr.Close()
	var params ComponentParam
	params.Init(bt)
	policy := params.CommonCfg.CredentialBrokerPolicy()
	require.Equal(t, []string{endpoint, other}, policy.Endpoints())
	require.NoError(t, policy.Validate(map[string]string{specutil.ExtfsKeyCredentialEndpoint: endpoint}))
	require.NoError(t, policy.Validate(map[string]string{specutil.ExtfsKeyCloudProvider: "azure", specutil.ExtfsKeyAzureCredentialEndpoint: endpoint}))
	require.NoError(t, policy.Validate(map[string]string{specutil.ExtfsKeyCredentialEndpoint: other}))
	for _, denied := range []string{"https://nested.example/token", "https://broker.example/token?scope=a", "https://broker.example/token?scope=a,b&audience=a", endpoint + "&extra=1"} {
		require.Error(t, policy.Validate(map[string]string{specutil.ExtfsKeyCredentialEndpoint: denied}), denied)
	}
}

func TestCredentialBrokerRejectsInvalidStartupQuery(t *testing.T) {
	for _, endpoint := range []string{"https://broker/token?x=%zz", "https://broker/token?q=[1]"} {
		bt := NewBaseTable(SkipRemote(true), SkipEnv(true), Files(nil))
		require.NoError(t, bt.Save("common.security.credentialBrokerAllowedEndpoints", `["`+endpoint+`"]`))
		require.Panics(t, func() { var params ComponentParam; params.Init(bt) })
		bt.mgr.Close()
	}
}

func TestSnapshotCopyConcurrency(t *testing.T) {
	params := &ComponentParam{}
	params.Init(NewBaseTable())
	for _, tc := range []struct {
		cfg      *ParamItem
		fallback int64
		overflow string
	}{
		{&params.DataCoordCfg.SnapshotTaskSlotUsage, 1, "9223372036854775808"},
		{&params.DataNodeCfg.SnapshotCopyConcurrencyPerCPUCore, 8, "2147483648"},
	} {
		t.Run(tc.cfg.Key, func(t *testing.T) {
			assert.False(t, tc.cfg.Export)
			assert.Equal(t, tc.fallback, tc.cfg.GetAsInt64())
			for _, value := range []string{"16", "0", "-1", "invalid", tc.overflow} {
				params.Save(tc.cfg.Key, value)
				want := tc.fallback
				if value == "16" {
					want = 16
				}
				assert.Equal(t, want, tc.cfg.GetAsInt64())
			}
		})
	}
}

func TestAsyncLoadSchedulingWeights(t *testing.T) {
	pt := &ComponentParam{}
	pt.Init(NewBaseTable(SkipRemote(true), SkipEnv(true), Files(nil)))
	item := &pt.QueryNodeCfg.LoadSchedulingWeights
	field, ok := reflect.TypeOf(&pt.QueryNodeCfg).Elem().FieldByName("LoadSchedulingWeights")
	require.True(t, ok)
	assert.Equal(t, "true", field.Tag.Get("refreshable"))
	assert.False(t, item.Export)
	assert.Equal(t, []string{"32", "8", "1"}, item.GetAsStrings())
	for _, v := range []string{"0,8,1", "1,-1,1", "1,1", "1,1,1,1", "x,1,1", "2147483648,1,1", "1.5,1,1", ""} {
		require.NoError(t, pt.Save(item.Key, v))
		assert.Equal(t, []string{"32", "8", "1"}, item.GetAsStrings(), v)
	}
	require.NoError(t, pt.Save(item.Key, " 1, 1, 1 "))
	assert.Equal(t, []string{"1", "1", "1"}, item.GetAsStrings())
	require.NoError(t, pt.Remove(item.Key))
	assert.Equal(t, []string{"32", "8", "1"}, item.GetAsStrings())

	legacyKey := "queryNode.segcore.storageV2.asyncLoadSchedulingWeights"
	require.NoError(t, pt.Save(legacyKey, "4,2,1"))
	assert.Equal(t, []string{"4", "2", "1"}, item.GetAsStrings())
	require.NoError(t, pt.Save(item.Key, "8,4,1"))
	assert.Equal(t, []string{"8", "4", "1"}, item.GetAsStrings())
}

func TestLoadSequenceQueueEnabled(t *testing.T) {
	pt := &ComponentParam{}
	pt.Init(NewBaseTable(SkipRemote(true), SkipEnv(true), Files(nil)))
	item := &pt.QueryNodeCfg.LoadSequenceQueueEnabled
	assert.Equal(t, "queryNode.segcore.load.useSequenceQueue", item.Key)
	assert.False(t, item.Export)
	assert.True(t, item.GetAsBool())
	require.NoError(t, pt.Save(item.Key, "false"))
	assert.False(t, item.GetAsBool())
	require.NoError(t, pt.Remove(item.Key))
	assert.True(t, item.GetAsBool())
}

func TestProxyMetaCacheParams(t *testing.T) {
	base := NewBaseTable(SkipRemote(true), SkipEnv(true), Files(nil))
	t.Cleanup(base.mgr.Close)
	var cfg proxyConfig
	cfg.init(base)

	// Verify refreshable tags on bounded MetaCache parameters.
	cfgType := reflect.TypeOf(&cfg).Elem()
	for _, fieldName := range []string{
		"MetaCacheEvictionEnabled",
		"MetaCacheMaxCollections",
	} {
		field, ok := cfgType.FieldByName(fieldName)
		require.True(t, ok, fieldName)
		assert.Equal(t, "true", field.Tag.Get("refreshable"), fieldName)
	}

	// Defaults.
	assert.Equal(t, "proxy.metaCache.evictionEnabled", cfg.MetaCacheEvictionEnabled.Key)
	assert.False(t, cfg.MetaCacheEvictionEnabled.GetAsBool())
	assert.Equal(t, "proxy.metaCache.maxCollections", cfg.MetaCacheMaxCollections.Key)
	assert.Equal(t, int64(100000), cfg.MetaCacheMaxCollections.GetAsInt64())

	// Toggle evictionEnabled dynamically.
	require.NoError(t, base.Save(cfg.MetaCacheEvictionEnabled.Key, "true"))
	assert.True(t, cfg.MetaCacheEvictionEnabled.GetAsBool())
	require.NoError(t, base.Save(cfg.MetaCacheEvictionEnabled.Key, "false"))
	assert.False(t, cfg.MetaCacheEvictionEnabled.GetAsBool())

	// maxCollections allows 0 (disabled) and rejects negatives / non-integers.
	require.NoError(t, base.Save(cfg.MetaCacheMaxCollections.Key, "0"))
	assert.Equal(t, int64(0), cfg.MetaCacheMaxCollections.GetAsInt64())
	require.NoError(t, base.Save(cfg.MetaCacheMaxCollections.Key, strconv.FormatInt(500, 10)))
	assert.Equal(t, int64(500), cfg.MetaCacheMaxCollections.GetAsInt64())
	for _, bad := range []string{"-1", "-100", "invalid"} {
		require.NoError(t, base.Save(cfg.MetaCacheMaxCollections.Key, bad))
		assert.Equal(t, int64(100000), cfg.MetaCacheMaxCollections.GetAsInt64(), "maxCollections=%s", bad)
	}
}

func TestWALReplicaReadAheadBuffer(t *testing.T) {
	base := NewBaseTable(SkipRemote(true))
	t.Cleanup(base.mgr.Close)
	params := &ComponentParam{}
	params.Init(base)
	cfg := &params.StreamingCfg
	for _, tc := range []struct {
		item *ParamItem
		name string
		mb   int64
	}{
		{&cfg.WALReplicaReadAheadBufferMemoryCapacity, "memoryCapacity", 64},
		{&cfg.WALReplicaReadAheadBufferDiskCapacity, "diskCapacity", 16 * 1024},
		{&cfg.WALReplicaReadAheadBufferDiskSegmentSize, "diskSegmentSize", 64},
	} {
		require.Equal(t, "streaming.walReplica.readAheadBuffer."+tc.name, tc.item.Key)
		require.Equal(t, tc.mb<<20, tc.item.GetAsSize())
		require.NoError(t, params.Save(tc.item.Key, "0"))
		require.Zero(t, tc.item.GetAsSize())
	}
}

func TestSnapshotInlineV3MetadataConfig(t *testing.T) {
	params := &ComponentParam{}
	params.Init(NewBaseTable(SkipRemote(true)))
	item := &params.DataCoordCfg.SnapshotInlineV3MetadataEnabled
	require.False(t, item.GetAsBool())
	require.NoError(t, params.Save("dataCoord.snapshot.inlineV3MetadataEnabled", "true"))
	require.True(t, item.GetAsBool())
}

func TestSmallSnapshotConfigRegistrationAndRefresh(t *testing.T) {
	params := &ComponentParam{}
	params.Init(NewBaseTable(SkipRemote(true)))

	cases := []struct {
		item                            *ParamItem
		key, defaultValue, updatedValue string
	}{
		{&params.DataCoordCfg.SnapshotEnableSmallSnapshotOptimize, "dataCoord.snapshot.enableSmallSnapshotOptimize", "false", "true"},
		{&params.DataCoordCfg.SnapshotSmallSnapshotMaxBytes, "dataCoord.snapshot.smallSnapshotMaxBytes", "524288", "1048576"},
		{&params.DataCoordCfg.SnapshotSmallSnapshotMaxTotalBytes, "dataCoord.snapshot.smallSnapshotMaxTotalBytes", "0", "8388608"},
		{&params.DataCoordCfg.SnapshotMaterializeOnDescribe, "dataCoord.snapshot.materializeOnDescribe", "false", "true"},
	}
	for _, test := range cases {
		require.Equal(t, test.key, test.item.Key)
		require.Equal(t, test.defaultValue, test.item.GetValue())
		require.NoError(t, params.Save(test.key, test.updatedValue))
		require.Equal(t, test.updatedValue, test.item.GetValue())
	}
}

func TestSmallSnapshotByteLimitsRejectInvalidDynamicValues(t *testing.T) {
	params := &ComponentParam{}
	params.Init(NewBaseTable(SkipRemote(true)))

	maxBytes := &params.DataCoordCfg.SnapshotSmallSnapshotMaxBytes
	maxTotalBytes := &params.DataCoordCfg.SnapshotSmallSnapshotMaxTotalBytes
	require.Equal(t, int64(524288), maxBytes.GetAsInt64())
	require.Zero(t, maxTotalBytes.GetAsInt64())

	for _, invalid := range []string{"invalid", "-1", "9223372036854775808"} {
		require.NoError(t, params.Save(maxBytes.Key, invalid))
		assert.Equal(t, int64(524288), maxBytes.GetAsInt64(), "invalid max payload size %q must use the default", invalid)
	}
	for _, invalid := range []string{"invalid", "-1", "9223372036854775808"} {
		require.NoError(t, params.Save(maxTotalBytes.Key, invalid))
		assert.Zero(t, maxTotalBytes.GetAsInt64(), "invalid logical byte budget %q must remain unlimited", invalid)
	}
	require.NoError(t, params.Save(maxBytes.Key, "0"))
	assert.Zero(t, maxBytes.GetAsInt64(), "zero payload limit disables inline eligibility")
	require.NoError(t, params.Save(maxTotalBytes.Key, "1048576"))
	assert.Equal(t, int64(1048576), maxTotalBytes.GetAsInt64())
}

func TestQueryNodeSeparateQueryLoadPools(t *testing.T) {
	base := NewBaseTable(SkipRemote(true), SkipEnv(true), Files(nil))
	t.Cleanup(base.mgr.Close)
	require.NoError(t, base.Save("LOCAL_STORAGE_SIZE", "100"))
	pt := &ComponentParam{}
	pt.Init(base)
	item := &pt.QueryNodeCfg.SeparateQueryLoadPools
	assert.True(t, item.Forbidden)
	assert.Equal(t, "queryNode.segcore.load.separateQueryLoadPools", item.Key)
	assert.False(t, item.Export)
	assert.False(t, item.GetAsBool())
	require.NoError(t, pt.Save(item.Key, "true"))
	assert.True(t, item.GetAsBool())
}

func TestQueryNodeLoadCPUCgroupPolicy(t *testing.T) {
	base := NewBaseTable(SkipRemote(true), SkipEnv(true), Files(nil))
	t.Cleanup(base.mgr.Close)
	require.NoError(t, base.Save("LOCAL_STORAGE_SIZE", "100"))
	pt := &ComponentParam{}
	pt.Init(base)
	item := &pt.QueryNodeCfg.LoadCPUCgroupPolicy
	assert.True(t, item.Forbidden)
	assert.Equal(t, "queryNode.segcore.load.cpuCgroupPolicy", item.Key)
	assert.False(t, item.Export)
	assert.Equal(t, "off", item.GetValue())
	for _, tc := range []struct{ input, want string }{
		{" IDLE ", "cpu.idle=1"},
		{"weight:10", "off"},
		{"idle=1", "off"},
		{"weight=10", "off"},
		{"weight.nice=10", "off"},
		{"idle", "cpu.idle=1"},
		{"OFF", "off"},
		{"cpu.idle=1", "cpu.idle=1"},
		{"cpu.idle=0", "off"},
		{"cpu.weight=1", "cpu.weight=1"},
		{"cpu.weight=0010", "cpu.weight=10"},
		{" CPU.WEIGHT=10000 ", "cpu.weight=10000"},
		{"cpu.weight=0", "off"},
		{"cpu.weight=10001", "off"},
		{"cpu.weight=1.5", "off"},
		{"cpu.weight.nice=-20", "cpu.weight.nice=-20"},
		{"cpu.weight.nice=19", "cpu.weight.nice=19"},
		{"cpu.weight.nice=0", "cpu.weight.nice=0"},
		{"cpu.weight.nice=-21", "off"},
		{"cpu.weight.nice=20", "off"},
		{"cpu.weight.nice=", "off"},
		{"cpu.idle=1,cpu.weight=10", "off"},
		{"cpu.weight=1,cpu.weight.nice=10", "off"},
		{";cpu.weight=10", "off"},
		{"cpu.weight=10;", "off"},
		{"cpu.weight=10; ;cpu.idle=1", "off"},
		{"off;cpu.weight=10", "off"},
		{"cpu.weight=10;off", "off"},
		{"cpu.weight=10;cpu.max=10000 100000", "off"},
		{"cpuset.cpus=0-3,6", "off"},
	} {
		require.NoError(t, pt.Save(item.Key, tc.input))
		assert.Equal(t, tc.want, item.GetValue(), "input %q", tc.input)
	}

	for _, tc := range []struct{ input, first, second string }{
		{"cpu.idle=1;cpu.weight=10", "cpu.idle", "cpu.weight"},
		{" CPU.WEIGHT.NICE=10 ; idle ", "cpu.weight.nice", "cpu.idle"},
		{"cpu.weight=1;cpu.weight.nice=10", "cpu.weight", "cpu.weight.nice"},
		{"cpu.weight.nice=10;cpu.weight=1", "cpu.weight.nice", "cpu.weight"},
		{"idle;cpu.idle=1", "cpu.idle", "cpu.idle"},
		{"cpu.weight=1;cpu.weight=10", "cpu.weight", "cpu.weight"},
		{"cpu.idle=1;cpu.weight=5;cpu.weight.nice=10", "cpu.idle", "cpu.weight"},
	} {
		t.Run(tc.input, func(t *testing.T) {
			sink := mlog.CaptureGlobalLogs(t, &mlog.Config{Level: "warn", Format: "json"})
			require.NoError(t, pt.Save(item.Key, tc.input))
			require.Equal(t, "off", item.GetValue())
			logs := sink.String()
			assert.Contains(t, logs, "mutually exclusive")
			assert.Contains(t, logs, "ignoring the entire policy and using off")
			assert.Contains(t, logs, item.Key)
			assert.Contains(t, logs, `"first":"`+tc.first+`"`)
			assert.Contains(t, logs, `"second":"`+tc.second+`"`)
		})
	}
}
