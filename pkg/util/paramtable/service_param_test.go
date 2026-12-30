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
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestMinioConfigConnectionDefaults(t *testing.T) {
	base := NewBaseTable(SkipRemote(true), SkipEnv(true), Files(nil))
	t.Cleanup(base.mgr.Close)
	var params MinioConfig
	params.Init(base)
	assert.Equal(t, 250, params.MaxConnections.GetAsInt())
	assert.EqualValues(t, 250, params.CRTQueueSizes.GetAsUint32())

	require.NoError(t, base.Save("minio.crt_queues_size", "180"))
	assert.EqualValues(t, 180, params.CRTQueueSizes.GetAsUint32())
	require.NoError(t, base.Save("minio.crt_queue_sizes", "125"))
	assert.EqualValues(t, 125, params.CRTQueueSizes.GetAsUint32())
}

func TestMinioConfig_MultipartCopyThreshold(t *testing.T) {
	base := NewBaseTable(SkipRemote(true), SkipEnv(true), Files([]string{}))
	t.Cleanup(base.mgr.Close)
	var params MinioConfig
	params.Init(base)
	assert.Equal(t, "minio.multipartCopyThreshold", params.MultipartCopyThreshold.Key)
	assert.Equal(t, "3.0.3", params.MultipartCopyThreshold.Version)
	assert.True(t, params.MultipartCopyThreshold.Export)
	assert.Equal(t, int64(1024*1024*1024), params.MultipartCopyThreshold.GetAsInt64())

	for _, tc := range []struct {
		name  string
		value string
		want  int64
	}{
		{name: "minimum", value: "1", want: 1},
		{name: "lower_threshold", value: "500000000", want: 500_000_000},
		{name: "higher_threshold", value: "2000000000", want: 2_000_000_000},
		{name: "single_copy_limit", value: "5368709120", want: 5 * 1024 * 1024 * 1024},
		{name: "above_single_copy_limit", value: "5368709121", want: 5*1024*1024*1024 + 1},
		{name: "ten_gib", value: "10737418240", want: 10 * 1024 * 1024 * 1024},
		{name: "max_int64", value: "9223372036854775807", want: 1<<63 - 1},
		{name: "zero", value: "0", want: 1024 * 1024 * 1024},
		{name: "negative", value: "-1", want: 1024 * 1024 * 1024},
		{name: "empty", value: "", want: 1024 * 1024 * 1024},
		{name: "invalid", value: "invalid", want: 1024 * 1024 * 1024},
		{name: "unit_suffix", value: "1GB", want: 1024 * 1024 * 1024},
		{name: "overflow", value: "9223372036854775808", want: 1024 * 1024 * 1024},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, base.Save(params.MultipartCopyThreshold.Key, tc.value))
			assert.Equal(t, tc.want, params.MultipartCopyThreshold.GetAsInt64())
		})
	}
	require.NoError(t, base.Reset(params.MultipartCopyThreshold.Key))
	assert.Equal(t, int64(1024*1024*1024), params.MultipartCopyThreshold.GetAsInt64())
}

func TestMinioConfig_MultipartCopyPartSize(t *testing.T) {
	base := NewBaseTable(SkipRemote(true), SkipEnv(true), Files([]string{}))
	t.Cleanup(base.mgr.Close)
	var params MinioConfig
	params.Init(base)
	item := &params.MultipartCopyPartSize
	require.Equal(t, "minio.multipartCopyPartSize", item.Key)
	require.False(t, item.Export)
	require.EqualValues(t, 10*1024*1024, item.GetAsInt64())
	for _, tc := range []struct {
		value string
		want  int64
	}{
		{"10485760", 10 * 1024 * 1024},
		{"134217728", 128 * 1024 * 1024},
		{"5368709120", 5 * 1024 * 1024 * 1024},
		{"0", 10 * 1024 * 1024},
		{"-1", 10 * 1024 * 1024},
		{"10485759", 10 * 1024 * 1024},
		{"5368709121", 10 * 1024 * 1024},
		{"", 10 * 1024 * 1024},
		{"invalid", 10 * 1024 * 1024},
		{"10MB", 10 * 1024 * 1024},
		{"9223372036854775808", 10 * 1024 * 1024},
	} {
		t.Run(tc.value, func(t *testing.T) {
			require.NoError(t, base.Save(item.Key, tc.value))
			require.Equal(t, tc.want, item.GetAsInt64())
		})
	}
	require.NoError(t, base.Reset(item.Key))
	require.EqualValues(t, 10*1024*1024, item.GetAsInt64())
}

// Every local storage key is a complete filesystem path that starts with
// localStorage.path, and the loon local filesystem is rooted at "/", so the
// configured value must never depend on the process working directory.
func TestLocalStorageConfig_PathIsAbsolute(t *testing.T) {
	for _, tc := range []struct {
		name       string
		configured string
		want       string
	}{
		{name: "default", want: filepath.Clean(defaultLocalStoragePath)},
		{name: "absolute", configured: "/var/lib/milvus/data", want: "/var/lib/milvus/data"},
		{name: "clean_absolute", configured: "  /var/lib/milvus/./old/../data/  ", want: "/var/lib/milvus/data"},
		{name: "filesystem_root", configured: "/", want: "/"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bt := NewBaseTable(SkipRemote(true), SkipEnv(true), Files([]string{}))
			t.Cleanup(bt.mgr.Close)
			if tc.configured != "" {
				require.NoError(t, bt.Save("localStorage.path", tc.configured))
			}
			var params ServiceParam
			require.NotPanics(t, func() { params.init(bt) })
			require.Equal(t, tc.want, params.LocalStorageCfg.Path.GetValue())
			require.True(t, filepath.IsAbs(params.LocalStorageCfg.Path.GetValue()))
		})
	}
}

func TestLocalStorageConfig_RejectsInvalidPathDuringInit(t *testing.T) {
	assertInvalidInit := func(t *testing.T, bt *BaseTable) {
		t.Helper()
		t.Cleanup(bt.mgr.Close)
		var panicValue any
		func() {
			defer func() { panicValue = recover() }()
			var params ServiceParam
			params.init(bt)
		}()
		require.NotNil(t, panicValue, "service initialization must reject the configured path before starting components")
		panicErr, ok := panicValue.(error)
		require.True(t, ok, "initialization must panic with a typed configuration error, got %T", panicValue)
		require.ErrorIs(t, panicErr, merr.ErrParameterInvalid)
		require.Contains(t, panicErr.Error(), "localStorage.path must be an absolute filesystem path")
	}
	for _, tc := range []struct {
		name  string
		value string
	}{
		{name: "relative", value: "relative/data"},
		{name: "current_directory_relative", value: "./data"},
		{name: "parent_directory_relative", value: "../data"},
		{name: "current_directory", value: "."},
		{name: "empty", value: ""},
		{name: "blank", value: " \t\n "},
	} {
		t.Run("saved/"+tc.name, func(t *testing.T) {
			bt := NewBaseTable(SkipRemote(true), SkipEnv(true), Files([]string{}))
			// Save before initialization exercises the startup path, rather
			// than calling the formatter through a later GetValue.
			require.NoError(t, bt.Save("localStorage.path", tc.value))
			assertInvalidInit(t, bt)
		})
		t.Run("environment/"+tc.name, func(t *testing.T) {
			t.Setenv("LOCALSTORAGE_PATH", tc.value)
			bt := NewBaseTable(SkipRemote(true), Files([]string{}))
			assertInvalidInit(t, bt)
		})
	}
}

func TestLocalStorageConfig_PathDoesNotChangeAtRuntime(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("MILVUSCONF", dir)
	configFile := filepath.Join(dir, "local-storage.yaml")
	require.NoError(t, os.WriteFile(configFile, []byte("localStorage:\n  path: /var/lib/milvus/data\n"), 0o600))
	bt := NewBaseTable(SkipRemote(true), SkipEnv(true), Files([]string{filepath.Base(configFile)}), Interval(10*time.Millisecond))
	t.Cleanup(bt.mgr.Close)

	var params ServiceParam
	require.NotPanics(t, func() { params.init(bt) })
	require.Equal(t, "/var/lib/milvus/data", params.LocalStorageCfg.Path.GetValue())

	// File and config-center sources replace their stored value before emitting
	// an update event. A forbidden path must retain its startup value even then.
	require.NoError(t, os.WriteFile(configFile, []byte("localStorage:\n  path: relative/data\n"), 0o600))
	require.Eventually(t, func() bool {
		return bt.Get("localStorage.path") == "relative/data"
	}, time.Second, 10*time.Millisecond)
	require.NotPanics(t, func() {
		require.Equal(t, "/var/lib/milvus/data", params.LocalStorageCfg.Path.GetValue())
	})
	value, raw, err := params.LocalStorageCfg.Path.getWithRaw()
	require.NoError(t, err)
	require.Equal(t, "/var/lib/milvus/data", value)
	require.Equal(t, "relative/data", raw)
}

func TestServiceParam(t *testing.T) {
	var SParams ServiceParam
	bt := NewBaseTable(SkipRemote(true), SkipEnv(true))
	require.NoError(t, bt.Save("minio.address", "localhost"))
	SParams.init(bt)

	t.Run("test MQConfig", func(t *testing.T) {
		Params := &SParams.MQCfg
		assert.Equal(t, 100*time.Millisecond, Params.CheckInterval.GetAsDuration(time.Second))
		assert.Equal(t, 16, Params.TargetBufSize.GetAsInt())
		assert.Equal(t, 3*time.Second, Params.MaxTolerantLag.GetAsDuration(time.Second))
		assert.Equal(t, 60*time.Minute, Params.MaxPositionTsGap.GetAsDuration(time.Minute))
	})

	t.Run("test etcdConfig", func(t *testing.T) {
		Params := &SParams.EtcdCfg

		assert.NotZero(t, len(Params.Endpoints.GetAsStrings()))
		t.Logf("etcd endpoints = %s", Params.Endpoints.GetAsStrings())

		assert.NotEqual(t, Params.MetaRootPath, "")
		t.Logf("meta root path = %s", Params.MetaRootPath.GetValue())

		assert.NotEqual(t, Params.KvRootPath, "")
		t.Logf("kv root path = %s", Params.KvRootPath.GetValue())

		assert.NotNil(t, Params.EtcdUseSSL.GetAsBool())
		t.Logf("use ssl = %t", Params.EtcdUseSSL.GetAsBool())

		assert.NotEmpty(t, Params.EtcdTLSKey.GetValue())
		t.Logf("tls key = %s", Params.EtcdTLSKey.GetValue())

		assert.NotEmpty(t, Params.EtcdTLSCACert.GetValue())
		t.Logf("tls CACert = %s", Params.EtcdTLSCACert.GetValue())

		assert.NotEmpty(t, Params.EtcdTLSCert.GetValue())
		t.Logf("tls cert = %s", Params.EtcdTLSCert.GetValue())

		assert.NotEmpty(t, Params.EtcdTLSMinVersion.GetValue())
		t.Logf("tls minVersion = %s", Params.EtcdTLSMinVersion.GetValue())

		// test etcd auth default values
		assert.Equal(t, "etcdadmin", Params.EtcdAuthUserName.GetValue())
		assert.Equal(t, "etcdadmin", Params.EtcdAuthPassword.GetValue())
		assert.True(t, Params.EtcdEnableAuth.GetAsBool())

		// test UseEmbedEtcd with auth enabled — should auto-disable auth, not panic
		t.Setenv("etcd.use.embed", "true")
		t.Setenv("etcd.auth.enabled", "true")
		t.Setenv(metricsinfo.DeployModeEnvKey, metricsinfo.StandaloneDeployMode)
		assert.NotPanics(t, func() {
			NewBaseTable()
		})

		// test etcd auth enabled with empty credentials should panic
		t.Setenv("etcd.use.embed", "false")
		t.Setenv("etcd.auth.enabled", "true")
		t.Setenv("etcd.auth.userName", "")
		t.Setenv("etcd.auth.password", "")
		assert.Panics(t, func() {
			NewBaseTable()
		})

		// test etcd auth enabled with valid credentials should not panic
		t.Setenv("etcd.auth.enabled", "true")
		t.Setenv("etcd.auth.userName", "milvus")
		t.Setenv("etcd.auth.password", "milvuspass")
		assert.NotPanics(t, func() {
			NewBaseTable()
		})

		t.Setenv("etcd.auth.enabled", "false")
		t.Setenv(metricsinfo.DeployModeEnvKey, metricsinfo.StandaloneDeployMode)
		SParams.init(bt)
	})

	t.Run("test tikvConfig", func(t *testing.T) {
		Params := &SParams.TiKVCfg

		assert.NotZero(t, len(Params.Endpoints.GetAsStrings()))
		t.Logf("tikv endpoints = %s", Params.Endpoints.GetAsStrings())

		assert.NotEqual(t, Params.MetaRootPath, "")
		t.Logf("meta root path = %s", Params.MetaRootPath.GetValue())

		assert.NotEqual(t, Params.KvRootPath, "")
		t.Logf("kv root path = %s", Params.KvRootPath.GetValue())

		assert.False(t, Params.GCEnabled.GetAsBool())
		assert.Equal(t, 10*time.Minute, Params.GCLifeTime.GetAsDuration(time.Second))
		assert.Equal(t, 10*time.Minute, Params.GCInterval.GetAsDuration(time.Second))

		t.Setenv(metricsinfo.DeployModeEnvKey, metricsinfo.StandaloneDeployMode)
		SParams.init(bt)
	})

	t.Run("test woodpeckerConfig", func(t *testing.T) {
		wpCfg := &SParams.WoodpeckerCfg
		assert.Equal(t, wpCfg.MetaType.GetValue(), "etcd")
		assert.Equal(t, wpCfg.MetaPrefix.GetValue(), "woodpecker")

		assert.Equal(t, wpCfg.AppendQueueSize.GetAsInt(), 10000)
		assert.Equal(t, wpCfg.AppendMaxRetries.GetAsInt(), 3)
		assert.Equal(t, wpCfg.AppendMaxBatchEntries.GetAsInt(), 1000)
		assert.Equal(t, wpCfg.AppendMaxBatchBytes.GetAsSize(), int64(2000000))
		assert.Equal(t, wpCfg.SegmentRollingMaxSize.GetAsSize(), int64(256*1024*1024))
		assert.Equal(t, wpCfg.SegmentRollingMaxTime.GetAsDurationByParse().Seconds(), float64(600))
		assert.Equal(t, wpCfg.SegmentRollingMaxBlocks.GetAsInt64(), int64(1000))
		assert.Equal(t, wpCfg.AuditorMaxInterval.GetAsDurationByParse().Seconds(), float64(10))
		assert.Equal(t, wpCfg.AuditorCompactionAttemptTimeout.GetAsDurationByParse().Seconds(), float64(330))
		assert.Equal(t, wpCfg.AuditorCompactionPassBudget.GetAsDurationByParse().Seconds(), float64(60))
		assert.True(t, wpCfg.DirectReadEnabled.GetAsBool())
		assert.Equal(t, int64(16*1024*1024), wpCfg.DirectReadMaxBatchSize.GetAsSize())
		assert.Equal(t, 4, wpCfg.DirectReadMaxFetchThreads.GetAsInt())

		// Test default quorum configuration values
		// Buffer pools (should be empty by default)
		assert.Equal(t, wpCfg.QuorumBufferPools.GetValue(), "")

		// Selection strategy
		assert.Equal(t, wpCfg.QuorumAffinityMode.GetValue(), "soft")
		assert.Equal(t, wpCfg.QuorumReplicas.GetAsInt(), 3)
		assert.Equal(t, wpCfg.QuorumStrategy.GetValue(), "random")

		// Custom placement (should be empty by default)
		assert.Equal(t, wpCfg.QuorumCustomPlacement.GetValue(), "")

		assert.Equal(t, wpCfg.SyncMaxInterval.GetAsDurationByParse().Milliseconds(), int64(200))
		assert.Equal(t, wpCfg.SyncMaxIntervalForLocalStorage.GetAsDurationByParse().Milliseconds(), int64(10))
		assert.Equal(t, wpCfg.SyncMaxIntervalForService.GetAsDurationByParse().Milliseconds(), int64(10))
		assert.Equal(t, wpCfg.SyncMaxEntries.GetAsInt(), 10000)
		assert.Equal(t, wpCfg.SyncMaxBytes.GetAsSize(), int64(256*1024*1024))
		assert.Equal(t, wpCfg.FlushMaxRetries.GetAsInt(), 5)
		assert.Equal(t, wpCfg.FlushMaxSize.GetAsSize(), int64(2*1024*1024))
		assert.Equal(t, wpCfg.FlushMaxThreads.GetAsInt(), 32)
		assert.Equal(t, wpCfg.RetryInterval.GetAsDurationByParse().Milliseconds(), int64(1000))
		assert.Equal(t, wpCfg.CompactionSize.GetAsSize(), int64(2*1024*1024))
		assert.Equal(t, wpCfg.CompactionMaxParallelUploads.GetAsInt(), 4)
		assert.Equal(t, wpCfg.CompactionMaxParallelReads.GetAsInt(), 8)
		assert.Equal(t, wpCfg.CompactionTimeout.GetAsDurationByParse().Seconds(), float64(300))
		assert.Equal(t, wpCfg.CompactionMaxInflightMemory.GetAsSize(), int64(1000000000))
		assert.Equal(t, wpCfg.CompactionMemoryHighWatermark.GetAsFloat(), 0.7)
		assert.Equal(t, wpCfg.SyncSchedulerMaxWorkers.GetAsInt(), 32)
		assert.Equal(t, wpCfg.ReaderMaxBatchSize.GetAsSize(), int64(16*1024*1024))
		assert.Equal(t, wpCfg.ReaderMaxFetchThreads.GetAsInt(), 32)
		assert.Equal(t, wpCfg.RetentionTTL.GetAsDurationByParse().Milliseconds()/1000, int64(72*60*60))
		assert.Equal(t, wpCfg.FencePolicyConditionWrite.GetValue(), "auto")

		assert.Equal(t, wpCfg.StorageType.GetValue(), "minio")
		assert.Equal(t, wpCfg.ForceLocalStorage.GetAsBool(), false)
		assert.Equal(t, wpCfg.RootPath.GetValue(), "default")
	})

	t.Run("test woodpeckerConfig RetentionTTL fallback", func(t *testing.T) {
		// Test fallback key behavior: when main key doesn't exist, use fallback key
		{
			testBt := NewBaseTable(SkipRemote(true))
			testBt.Save("streaming.walTruncate.retentionInterval", "48h")
			testBt.Remove("woodpecker.logstore.retentionPolicy.ttl")
			var testSParams ServiceParam
			testSParams.init(testBt)
			wpCfg := &testSParams.WoodpeckerCfg
			// Should use fallback key value
			assert.Equal(t, wpCfg.RetentionTTL.GetAsDurationByParse().Milliseconds()/1000, int64(48*60*60))
		}

		// Test main key priority: when main key exists, use main key instead of fallback
		{
			testBt := NewBaseTable(SkipRemote(true))
			testBt.Save("woodpecker.logstore.retentionPolicy.ttl", "24h")
			testBt.Save("streaming.walTruncate.retentionInterval", "48h")
			var testSParams ServiceParam
			testSParams.init(testBt)
			wpCfg := &testSParams.WoodpeckerCfg
			// Should use main key value, not fallback
			assert.Equal(t, wpCfg.RetentionTTL.GetAsDurationByParse().Milliseconds()/1000, int64(24*60*60))
		}
	})

	t.Run("test woodpeckerQuorumConfig", func(t *testing.T) {
		wpCfg := &SParams.WoodpeckerCfg

		// Test setting custom quorum configuration values using JSON format
		// Buffer pools as JSON array
		bufferPoolsJSON := `[{"name":"region1","seeds":["node1:8080","node2:8080","node3:8080"]},{"name":"region2","seeds":["node4:8080","node5:8080","node6:8080"]}]`
		bt.Save("woodpecker.client.quorum.quorumBufferPools", bufferPoolsJSON)

		// Selection strategy
		bt.Save("woodpecker.client.quorum.quorumSelectStrategy.affinityMode", "hard")
		bt.Save("woodpecker.client.quorum.quorumSelectStrategy.replicas", "5")
		bt.Save("woodpecker.client.quorum.quorumSelectStrategy.strategy", "custom")

		// Custom placement as JSON array
		customPlacementJSON := `[{"name":"replica-1","region":"region1","az":"az-1","resourceGroup":"rg-1"},{"name":"replica-2","region":"region2","az":"az-2","resourceGroup":"rg-2"},{"name":"replica-3","region":"region3","az":"az-3","resourceGroup":"rg-3"},{"name":"replica-4","region":"region1","az":"az-4","resourceGroup":"rg-4"},{"name":"replica-5","region":"region2","az":"az-5","resourceGroup":"rg-5"}]`
		bt.Save("woodpecker.client.quorum.quorumSelectStrategy.customPlacement", customPlacementJSON)

		// Reinitialize configuration to pick up the new values
		SParams.WoodpeckerCfg.QuorumBufferPools.Init(bt.mgr)
		SParams.WoodpeckerCfg.QuorumAffinityMode.Init(bt.mgr)
		SParams.WoodpeckerCfg.QuorumReplicas.Init(bt.mgr)
		SParams.WoodpeckerCfg.QuorumStrategy.Init(bt.mgr)
		SParams.WoodpeckerCfg.QuorumCustomPlacement.Init(bt.mgr)

		// Verify the updated configuration values
		// Buffer pools (should contain JSON string)
		bufferPools := wpCfg.QuorumBufferPools.GetValue()
		assert.NotEmpty(t, bufferPools)
		assert.Contains(t, bufferPools, "region1")
		assert.Contains(t, bufferPools, "region2")
		assert.Contains(t, bufferPools, "node1:8080")
		assert.Contains(t, bufferPools, "node4:8080")
		assert.Contains(t, bufferPools, "[")
		assert.Contains(t, bufferPools, "]")

		// Selection strategy
		assert.Equal(t, "hard", wpCfg.QuorumAffinityMode.GetValue())
		assert.Equal(t, 5, wpCfg.QuorumReplicas.GetAsInt())
		assert.Equal(t, "custom", wpCfg.QuorumStrategy.GetValue())

		// Custom placement (should contain JSON string)
		customPlacement := wpCfg.QuorumCustomPlacement.GetValue()
		assert.NotEmpty(t, customPlacement)
		assert.Contains(t, customPlacement, "replica-1")
		assert.Contains(t, customPlacement, "replica-5")
		assert.Contains(t, customPlacement, "region1")
		assert.Contains(t, customPlacement, "az-1")
		assert.Contains(t, customPlacement, "rg-1")
		assert.Contains(t, customPlacement, "[")
		assert.Contains(t, customPlacement, "]")

		// Log the configuration values for verification
		t.Logf("Buffer pools (JSON): %s", bufferPools)
		t.Logf("Selection strategy - Affinity: %s, Replicas: %d, Strategy: %s",
			wpCfg.QuorumAffinityMode.GetValue(),
			wpCfg.QuorumReplicas.GetAsInt(),
			wpCfg.QuorumStrategy.GetValue())
		t.Logf("Custom placement (JSON): %s", customPlacement)
	})

	t.Run("test pulsarConfig", func(t *testing.T) {
		// test default value
		{
			pc := &PulsarConfig{}
			base := &BaseTable{mgr: config.NewManager()}
			pc.Init(base)
			assert.Empty(t, pc.Address.GetValue())
		}
		{
			assert.NotEqual(t, SParams.PulsarCfg.Address.GetValue(), "")
			t.Logf("pulsar address = %s", SParams.PulsarCfg.Address.GetValue())
			assert.Equal(t, SParams.PulsarCfg.MaxMessageSize.GetAsInt(), 2097152)
		}

		address := "pulsar://localhost:6650"
		{
			bt.Save("pulsar.address", address)
			assert.Equal(t, SParams.PulsarCfg.Address.GetValue(), address)
		}

		{
			bt.Save("pulsar.address", "localhost")
			bt.Save("pulsar.port", "6650")
			assert.Equal(t, SParams.PulsarCfg.Address.GetValue(), address)
		}
	})

	t.Run("test pulsar web config", func(t *testing.T) {
		assert.NotEqual(t, SParams.PulsarCfg.Address.GetValue(), "")

		{
			assert.NotEqual(t, SParams.PulsarCfg.WebAddress.GetValue(), "")
		}

		{
			bt.Save(SParams.PulsarCfg.Address.Key, "u\\invalid")
			assert.Equal(t, SParams.PulsarCfg.WebAddress.GetValue(), "")
		}

		{
			bt.Save(SParams.PulsarCfg.Address.Key, "")
			assert.Equal(t, SParams.PulsarCfg.WebAddress.GetValue(), "")
		}

		{
			// derived from pulsar.address: single host is unchanged, a multi-host
			// service url uses the first host, and IPv6 hosts are bracketed
			webPort := SParams.PulsarCfg.WebPort.GetValue()
			for _, c := range []struct {
				address  string
				expected string
			}{
				{"pulsar://localhost:6650", "http://localhost:" + webPort},
				{"pulsar://10.1.2.3:6650", "http://10.1.2.3:" + webPort},
				{"pulsar+ssl://broker.example.com:6651", "http://broker.example.com:" + webPort},
				{"pulsar://broker.example.com", "http://broker.example.com:" + webPort},
				{"broker.example.com", "http://broker.example.com:" + webPort},
				{"pulsar://user:pw@broker.example.com:6650", "http://broker.example.com:" + webPort},
				{"pulsar://[::1]:6650", "http://[::1]:" + webPort},
				{"pulsar://[fd00::1]", "http://[fd00::1]:" + webPort},
				{"pulsar://broker-0.example.com:6650,broker-1.example.com:6650", "http://broker-0.example.com:" + webPort},
				{"broker-0.example.com,broker-1.example.com", "http://broker-0.example.com:" + webPort},
			} {
				bt.Save(SParams.PulsarCfg.Address.Key, c.address)
				assert.Equal(t, c.expected, SParams.PulsarCfg.WebAddress.GetValue(), c.address)
			}
		}

		{
			// an explicitly configured web address is honored as is, whatever pulsar.address is
			bt.Save(SParams.PulsarCfg.WebAddress.Key, "http://pulsar-web.example.com:8080")
			for _, address := range []string{"pulsar://localhost:6650", "pulsar://broker-0.example.com:6650,broker-1.example.com:6650", ""} {
				bt.Save(SParams.PulsarCfg.Address.Key, address)
				assert.Equal(t, "http://pulsar-web.example.com:8080", SParams.PulsarCfg.WebAddress.GetValue(), address)
			}
			bt.Remove(SParams.PulsarCfg.WebAddress.Key)
		}

		{
			// an explicit web address must be an http(s) url, otherwise it is ignored in favor of the derived one
			bt.Save(SParams.PulsarCfg.Address.Key, "pulsar://localhost:6650")
			derived := "http://localhost:" + SParams.PulsarCfg.WebPort.GetValue()
			for _, c := range []struct {
				webAddress string
				expected   string
			}{
				{"https://pulsar-admin.example.com", "https://pulsar-admin.example.com"},
				{" http://pulsar-web.example.com:8080 ", "http://pulsar-web.example.com:8080"},
				{"   ", derived},                                  // blank
				{"pulsar-web.example.com:8080", derived},          // no scheme
				{"pulsar://pulsar-web.example.com:6650", derived}, // not http(s)
				{"http://", derived},                              // no host
			} {
				bt.Save(SParams.PulsarCfg.WebAddress.Key, c.webAddress)
				assert.Equal(t, c.expected, SParams.PulsarCfg.WebAddress.GetValue(), c.webAddress)
			}
			bt.Remove(SParams.PulsarCfg.WebAddress.Key)
		}

		bt.Save(SParams.PulsarCfg.Address.Key, "")
	})

	t.Run("test pulsar auth config", func(t *testing.T) {
		Params := &SParams.PulsarCfg

		assert.Equal(t, "", Params.AuthPlugin.GetValue())
		assert.Equal(t, "{}", Params.AuthParams.GetValue())
	})

	t.Run("test pulsar auth config formatter", func(t *testing.T) {
		Params := &SParams.PulsarCfg

		assert.Equal(t, "{}", Params.AuthParams.Formatter(""))
		assert.Equal(t, "{\"a\":\"b\"}", Params.AuthParams.Formatter("a:b"))
	})

	t.Run("test pulsar tenant/namespace config", func(t *testing.T) {
		Params := &SParams.PulsarCfg

		assert.Equal(t, "public", Params.Tenant.GetValue())
		assert.Equal(t, "default", Params.Namespace.GetValue())
	})

	t.Run("pulsar_operation_timeout", func(t *testing.T) {
		Params := &SParams.PulsarCfg

		assert.Equal(t, "60", Params.RequestTimeout.GetValue())
	})

	t.Run("pulsar_backlog_auto_clear_bytes", func(t *testing.T) {
		Params := &SParams.PulsarCfg
		assert.Equal(t, int64(100*1024*1024), Params.BacklogAutoClearBytes.GetAsSize())
	})

	t.Run("pulsar_producer_access_mode", func(t *testing.T) {
		Params := &SParams.PulsarCfg
		assert.Equal(t, "exclusive", Params.ProducerAccessMode.GetValue())
	})

	t.Run("pulsar_producer_create_timeout", func(t *testing.T) {
		Params := &SParams.PulsarCfg
		assert.Equal(t, "1m", Params.ProducerCreateTimeout.GetValue())
	})

	t.Run("test rocksmqConfig", func(t *testing.T) {
		Params := &SParams.RocksmqCfg

		assert.NotEqual(t, Params.Path.GetValue(), "")
		t.Logf("rocksmq path = %s", Params.Path.GetValue())

		// The shipped default must survive getAsFloat: the accessor swallows the
		// parse error and returns 0, which silently disables the memory-proportional
		// RocksDB block cache sizing in NewRocksMQ.
		assert.Equal(t, 0.06, Params.LRUCacheRatio.GetAsFloat())
	})

	t.Run("test kafkaConfig", func(t *testing.T) {
		// test default value
		{
			kc := &KafkaConfig{}
			base := &BaseTable{mgr: config.NewManager()}
			kc.Init(base)
			assert.Equal(t, "localhost:9092", kc.Address.GetValue())
			assert.Empty(t, kc.SaslMechanisms.GetValue())
			assert.Empty(t, kc.SecurityProtocol.GetValue())
			assert.Equal(t, kc.ReadTimeout.GetAsDuration(time.Second), 10*time.Second)
			assert.Equal(t, kc.KafkaUseSSL.GetAsBool(), false)
			assert.Empty(t, kc.KafkaTLSCACert.GetValue())
			assert.Empty(t, kc.KafkaTLSCert.GetValue())
			assert.Empty(t, kc.KafkaTLSKey.GetValue())
			assert.Empty(t, kc.KafkaTLSKeyPassword.GetValue())
			assert.Equal(t, 10*1024*1024, kc.ProducerMessageMaxBytes.GetAsInt())
			assert.True(t, base.mgr.IsImmutable(kc.ProducerMessageMaxBytes.Key))
		}
	})

	t.Run("test minioConfig", func(t *testing.T) {
		Params := &SParams.MinioCfg

		addr := Params.Address.GetValue()
		equal := addr == "localhost:9000" || addr == "minio:9000"
		assert.Equal(t, equal, true)
		t.Logf("minio address = %s", Params.Address.GetValue())

		assert.Equal(t, Params.AccessKeyID.GetValue(), "minioadmin")

		assert.Equal(t, Params.SecretAccessKey.GetValue(), "minioadmin")

		assert.Equal(t, Params.UseSSL.GetAsBool(), false)

		assert.False(t, Params.DisableAWSChunkedEncoding.GetAsBool())

		assert.Empty(t, Params.SslCACert.GetValue())

		assert.Equal(t, Params.UseIAM.GetAsBool(), false)

		assert.Equal(t, Params.CloudProvider.GetValue(), "aws")

		assert.Equal(t, Params.IAMEndpoint.GetValue(), "")

		assert.Equal(t, Params.GcpCredentialJSON.GetValue(), "")

		assert.False(t, Params.AzureForceFlatNamespace.GetAsBool())

		assert.Equal(t, Params.CRTQueueSizes.DefaultValue, Params.CRTQueueSizes.GetValue())
		assert.True(t, Params.CRTQueueSizes.Forbidden)

		t.Logf("Minio BucketName = %s", Params.BucketName.GetValue())

		t.Logf("Minio rootpath = %s", Params.RootPath.GetValue())
	})

	t.Run("test metastore config", func(t *testing.T) {
		Params := &SParams.MetaStoreCfg

		assert.Equal(t, util.MetaStoreTypeEtcd, Params.MetaStoreType.GetValue())
		assert.Equal(t, 100000, Params.PaginationSize.GetAsInt())
		assert.Equal(t, 32, Params.ReadConcurrency.GetAsInt())
		assert.Equal(t, 64, Params.MaxEtcdTxnNum.GetAsInt())

		for _, value := range []string{"0", "-1", "invalid"} {
			assert.NoError(t, bt.Save(Params.MaxEtcdTxnNum.Key, value))
			assert.Equal(t, 64, Params.MaxEtcdTxnNum.GetAsInt())
		}
		assert.NoError(t, bt.Save(Params.MaxEtcdTxnNum.Key, "2"))
		assert.Equal(t, 2, Params.MaxEtcdTxnNum.GetAsInt())
		assert.NoError(t, bt.Reset(Params.MaxEtcdTxnNum.Key))

		assert.Equal(t, 8, Params.ParallelScanRanges.GetAsInt())
		for _, value := range []string{"0", "-1", "invalid"} {
			assert.NoError(t, bt.Save(Params.ParallelScanRanges.Key, value))
			assert.Equal(t, 1, Params.ParallelScanRanges.GetAsInt(), "an unusable value reads every prefix in one walk")
		}
		assert.NoError(t, bt.Save(Params.ParallelScanRanges.Key, "3"))
		assert.Equal(t, 3, Params.ParallelScanRanges.GetAsInt())
		assert.NoError(t, bt.Save(Params.ParallelScanRanges.Key, "1000"))
		assert.Equal(t, 64, Params.ParallelScanRanges.GetAsInt())
		assert.NoError(t, bt.Reset(Params.ParallelScanRanges.Key))
	})

	t.Run("test profile config", func(t *testing.T) {
		params := &SParams.ProfileCfg
		assert.Equal(t, "/var/lib/milvus/data/pprof", params.PprofPath.GetValue())
		bt.Save(params.PprofPath.Key, "/tmp/pprof")
		assert.Equal(t, "/tmp/pprof", params.PprofPath.GetValue())
	})
}

func TestRuntimConfig(t *testing.T) {
	SetRole(typeutil.StandaloneRole)
	assert.Equal(t, GetRole(), typeutil.StandaloneRole)

	SetLocalComponentEnabled(typeutil.QueryNodeRole)
	assert.True(t, IsLocalComponentEnabled(typeutil.QueryNodeRole))

	SetLocalComponentEnabled(typeutil.QueryCoordRole)
	assert.True(t, IsLocalComponentEnabled(typeutil.QueryCoordRole))
}

func TestPulsarProducerCompression(t *testing.T) {
	base := NewBaseTable(SkipRemote(true), SkipEnv(true), Files(nil))
	t.Cleanup(base.mgr.Close)
	var params PulsarConfig
	params.Init(base)

	// Older milvus.yaml files omit the new settings.
	assert.Equal(t, 2<<20, params.MaxMessageSize.GetAsInt())
	assert.Equal(t, 64<<10, params.MessageReserveSize.GetAsInt())
	assert.Equal(t, "zstd", params.ProducerCompressionType.GetValue())
	assert.Equal(t, "faster", params.ProducerCompressionLevel.GetValue())

	require.NoError(t, base.Save("pulsar.producerCompressionLevel", "default"))
	assert.Equal(t, "zstd", params.ProducerCompressionType.GetValue())
	assert.Equal(t, "default", params.ProducerCompressionLevel.GetValue())
	require.NoError(t, base.Save("pulsar.producerCompressionType", "none"))
	assert.Equal(t, "none", params.ProducerCompressionType.GetValue())
}

func TestNormalizePulsarMessageReserve(t *testing.T) {
	require.Equal(t, 8*1024, minPulsarMessageReserveSize)
	const maxMessageSize = 2 * 1024 * 1024

	t.Run("configured reserve is honored", func(t *testing.T) {
		assert.Equal(t, 128*1024, normalizePulsarMessageReserve(maxMessageSize, 128*1024))
		assert.Equal(t, minPulsarMessageReserveSize, normalizePulsarMessageReserve(maxMessageSize, minPulsarMessageReserveSize))
	})

	t.Run("reserve below the envelope minimum falls back", func(t *testing.T) {
		// A reserve this small cannot absorb one record's envelope, so a
		// full-budget chunk would still be rejected by the backend and retried
		// forever. The ParamItem formatter prevents these values in production;
		// keep the helper defensive for direct callers.
		for _, reserve := range []int{0, 1, minPulsarMessageReserveSize - 1, -1} {
			assert.Equal(t, defaultPulsarMessageReserveSize, normalizePulsarMessageReserve(maxMessageSize, reserve),
				"reserve=%d", reserve)
		}
	})

	t.Run("reserve not fitting under the active limit falls back", func(t *testing.T) {
		// The default no longer fits, but the minimum still does.
		assert.Equal(t, minPulsarMessageReserveSize, normalizePulsarMessageReserve(32*1024, 32*1024))
		// These values are below the supported WAL message-size minimum and are
		// unreachable through normalized configuration. Keep zero as a safe
		// defensive result for direct callers.
		assert.Equal(t, 0, normalizePulsarMessageReserve(512, 0))
		assert.Equal(t, 0, normalizePulsarMessageReserve(0, 1024))
	})

	t.Run("every effective reserve leaves a usable budget", func(t *testing.T) {
		for _, maxSize := range []int{512, 1024, 1025, 32 * 1024, 64 * 1024, 10 * 1024 * 1024} {
			for _, reserve := range []int{0, 1, 1024, 64 * 1024, 1 << 30} {
				effective := normalizePulsarMessageReserve(maxSize, reserve)
				if effective == 0 {
					// Defensive direct-helper outcome. Normalized bounded WAL
					// configuration cannot supply a limit this small.
					continue
				}
				assert.GreaterOrEqual(t, effective, minPulsarMessageReserveSize,
					"maxSize=%d reserve=%d", maxSize, reserve)
				assert.Less(t, effective, maxSize, "maxSize=%d reserve=%d", maxSize, reserve)
			}
		}
	})
}

func TestWALMessageSizeMinimum(t *testing.T) {
	bt := NewBaseTable(SkipRemote(true))
	params := &ServiceParam{}
	params.init(bt)

	tests := []struct {
		name        string
		walName     string
		item        *ParamItem
		defaultSize int
	}{
		{
			name:        "pulsar",
			walName:     "pulsar",
			item:        &params.PulsarCfg.MaxMessageSize,
			defaultSize: 2 * 1024 * 1024,
		},
		{
			name:        "kafka",
			walName:     "kafka",
			item:        &params.KafkaCfg.ProducerMessageMaxBytes,
			defaultSize: 10 * 1024 * 1024,
		},
		{
			name:        "woodpecker",
			walName:     "woodpecker",
			item:        &params.WoodpeckerCfg.MaxMessageSize,
			defaultSize: 10 * 1024 * 1024,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			for _, tc := range []struct {
				configured string
				expected   int
			}{
				{configured: "-1", expected: minWALMessageSize},
				{configured: "0", expected: minWALMessageSize},
				{configured: strconv.Itoa(minWALMessageSize - 1), expected: minWALMessageSize},
				{configured: strconv.Itoa(minWALMessageSize), expected: minWALMessageSize},
				{configured: strconv.Itoa(minWALMessageSize + 1), expected: minWALMessageSize + 1},
				{configured: "invalid", expected: test.defaultSize},
				{configured: "2147483648", expected: test.defaultSize},
			} {
				assert.NoError(t, bt.Save(test.item.Key, tc.configured))
				assert.Equal(t, tc.expected, test.item.GetAsInt(), "configured=%s", tc.configured)
				assert.Equal(t, tc.expected, params.WALMaxMessageSize(test.walName), "configured=%s", tc.configured)
			}
			assert.NoError(t, bt.Reset(test.item.Key))
		})
	}

	assert.Zero(t, params.WALMaxMessageSize("rocksmq"))
	assert.Zero(t, params.WALMaxMessageSize("unknown"))

	t.Run("clamped limit and invalid reserve leave a usable budget", func(t *testing.T) {
		assert.NoError(t, bt.Save(params.PulsarCfg.MessageReserveSize.Key, "0"))
		t.Cleanup(func() { assert.NoError(t, bt.Reset(params.PulsarCfg.MessageReserveSize.Key)) })

		for _, test := range tests {
			assert.NoError(t, bt.Save(test.item.Key, "1"))
			maxMessageSize := params.WALMaxMessageSize(test.walName)
			_, reserve := params.PulsarCfg.GetMessageSizeLimitsFor(maxMessageSize)
			assert.Equal(t, minWALMessageSize, maxMessageSize, test.name)
			assert.Equal(t, defaultPulsarMessageReserveSize, reserve, test.name)
			assert.Positive(t, maxMessageSize-reserve, test.name)
			assert.NoError(t, bt.Reset(test.item.Key))
		}
	})
}

func TestTLSAllowedPath(t *testing.T) {
	for _, tc := range []struct{ name, storageRoot, configured, want string }{
		{"default", "/var/lib/milvus/data", "", "/var/lib/milvus/data/tls"},
		{"custom_storage", "/srv/milvus", "", "/srv/milvus/tls"},
		{"explicit", "/srv/milvus", "/etc/milvus/certs", "/etc/milvus/certs"},
		{"relative", "/srv/milvus", "certs", ""},
		{"root", "/srv/milvus", "/", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := NewBaseTable(SkipRemote(true), SkipEnv(true), Files([]string{}))
			t.Cleanup(base.mgr.Close)
			require.NoError(t, base.Save("localStorage.path", tc.storageRoot))
			require.NoError(t, base.Save("tls.allowedPath", tc.configured))
			var params ServiceParam
			if tc.want == "" {
				require.Panics(t, func() { params.init(base) })
				return
			}
			params.init(base)
			require.Equal(t, tc.want, params.TLSAllowedPath.GetValue())
		})
	}
}

func TestReserveLeavesControlMessageBudget(t *testing.T) {
	for _, limit := range []int{minWALMessageSize, 2 * 1024 * 1024} {
		for _, remaining := range []int{1, 1024, MinWALRecordBudget - 1, MinWALRecordBudget} {
			reserve := normalizePulsarMessageReserve(limit, limit-remaining)
			assert.GreaterOrEqual(t, limit-reserve, MinWALRecordBudget)
			if remaining == MinWALRecordBudget {
				assert.Equal(t, limit-remaining, reserve)
			}
		}
	}
}
