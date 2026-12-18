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

package storagev2

import (
	"strings"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
)

func TestGetFilesystemMetricsWithConfig(t *testing.T) {
	dir := t.TempDir()
	localConfig := &indexpb.StorageConfig{
		StorageType: "local",
		RootPath:    dir,
	}
	sources, err := GetFilesystemMetricsWithConfig(localConfig)
	require.NoError(t, err)
	require.Len(t, sources, 1)
	require.Contains(t, sources, "origin")
	metrics := sources["origin"]
	assert.GreaterOrEqual(t, metrics.ReadCount, int64(0))
	assert.GreaterOrEqual(t, metrics.WriteCount, int64(0))
	assert.GreaterOrEqual(t, metrics.ReadBytes, int64(0))
	assert.GreaterOrEqual(t, metrics.WriteBytes, int64(0))
	assert.GreaterOrEqual(t, metrics.GetFileInfoCount, int64(0))
	assert.GreaterOrEqual(t, metrics.FailedCount, int64(0))
	assert.GreaterOrEqual(t, metrics.MultiPartUploadCreated, int64(0))
	assert.GreaterOrEqual(t, metrics.MultiPartUploadFinished, int64(0))

	// makePropertiesFromConfig omits fs.max_connections when the producer left
	// it at 0, so milvus-storage keeps its registered default instead of being
	// handed an explicit "0" that lowers the connection cap. Drive both sides
	// of that branch through the public entry point.
	for _, maxConns := range []uint32{0, 64} {
		cfg := &indexpb.StorageConfig{
			StorageType:    "local",
			RootPath:       dir,
			MaxConnections: maxConns,
		}
		m, err := GetFilesystemMetricsWithConfig(cfg)
		require.NoError(t, err, "MaxConnections=%d must build valid properties", maxConns)
		require.Contains(t, m, "origin")
	}
}

// Every local storage config maps to the single loon filesystem rooted at "/"
// (see LoonFSRootPath), so two local configs with different root paths share
// one metrics entry whose display key names that root.
func TestListFilesystemMetrics(t *testing.T) {
	for _, dir := range []string{t.TempDir(), t.TempDir()} {
		fsMetrics, err := GetFilesystemMetricsWithConfig(&indexpb.StorageConfig{
			StorageType: "local",
			RootPath:    dir,
		})
		require.NoError(t, err)
		require.NotNil(t, fsMetrics)
	}

	metricsList, err := ListFilesystemMetrics()
	require.NoError(t, err)

	localPrefix := "file://" + LoonLocalFSRootPath + "#fs:"
	localEntries := 0
	for _, fsMetrics := range metricsList {
		if !strings.HasPrefix(fsMetrics.DisplayKey, localPrefix) {
			continue
		}
		localEntries++
		assert.Equal(t, "origin", fsMetrics.Source)
		assert.GreaterOrEqual(t, fsMetrics.ReadCount, int64(0))
		assert.GreaterOrEqual(t, fsMetrics.WriteCount, int64(0))
		assert.GreaterOrEqual(t, fsMetrics.ReadBytes, int64(0))
		assert.GreaterOrEqual(t, fsMetrics.WriteBytes, int64(0))
		assert.GreaterOrEqual(t, fsMetrics.GetFileInfoCount, int64(0))
		assert.GreaterOrEqual(t, fsMetrics.FailedCount, int64(0))
		assert.GreaterOrEqual(t, fsMetrics.MultiPartUploadCreated, int64(0))
		assert.GreaterOrEqual(t, fsMetrics.MultiPartUploadFinished, int64(0))
	}
	require.Equal(t, 1, localEntries, "local storage shares one loon filesystem rooted at /")
}

func TestNilConfig(t *testing.T) {
	_, err := GetFilesystemMetricsWithConfig(nil)
	assert.Error(t, err)
}

func TestGetFilesystemMetricsWithConfig_RemoteCRT(t *testing.T) {
	config := &indexpb.StorageConfig{
		Address:                 "127.0.0.1:1",
		BucketName:              "metrics-sdk-config",
		AccessKeyID:             "test-key",
		SecretAccessKey:         "test-secret",
		RootPath:                "files",
		StorageType:             "remote",
		CloudProvider:           "aws",
		IAMEndpoint:             "http://127.0.0.1:1",
		Region:                  "us-east-1",
		GcpCredentialJSON:       `{}`,
		UseSSL:                  true,
		UseVirtualHost:          true,
		RequestTimeoutMs:        1000,
		MaxConnections:          64,
		SslTlsMinVersion:        "1.2",
		UseCrc32CChecksum:       true,
		TalonSmallReadThreshold: 1048576,
		TalonBlockSize:          67108864,
		TalonMaxIdlePerAddr:     10,
		TalonCoordinator:        "unused:1234",
	}
	// Filesystem construction uses explicit credentials and region, with no I/O.
	size := uint32(125)
	defer mockey.Mock(initcore.S3CRTQueueSizes).To(func() uint32 { return size }).Build().UnPatch()
	metrics, err := GetFilesystemMetricsWithConfig(config)
	require.NoError(t, err)
	require.Contains(t, metrics, "origin")

	// Changing just the CRT queue size must select a different cached filesystem.
	size = 250
	metrics, err = GetFilesystemMetricsWithConfig(config)
	require.NoError(t, err)
	require.Contains(t, metrics, "origin")

	config.TalonMode = 1
	for _, namespace := range []string{"cluster-1-dedicated-standard-all", "cluster-2-dedicated-standard-all"} {
		config.TalonNamespace = namespace
		metrics, err = GetFilesystemMetricsWithConfig(config)
		require.NoError(t, err)
		require.Contains(t, metrics, "talon")
	}
	entries, err := ListFilesystemMetrics()
	require.NoError(t, err)
	originFilesystems := 0
	talonFilesystems := 0
	for _, entry := range entries {
		if entry.Source == "origin" && strings.Contains(entry.DisplayKey, "/"+config.BucketName+"#") {
			originFilesystems++
		}
		if entry.Source == "talon" && strings.Contains(entry.DisplayKey, "/"+config.BucketName+"?talon=") {
			talonFilesystems++
		}
	}
	require.Equal(t, 2, originFilesystems)
	require.Equal(t, 2, talonFilesystems)

	config.TalonMode = 0
	config.TalonNamespace = ""
	config.TalonSmallReadThreshold = 0
	config.TalonBlockSize = 0
	config.TalonMaxIdlePerAddr = 0
	config.TalonCoordinator = ""
	metrics, err = GetFilesystemMetricsWithConfig(config)
	require.NoError(t, err)
	require.Contains(t, metrics, "origin")

	config.StorageType = "unsupported"
	_, err = GetFilesystemMetricsWithConfig(config)
	require.Error(t, err)
}

func TestGetFilesystemMetricsWithConfig_InvalidNativeProperties(t *testing.T) {
	// Simulate an SDK key-export mismatch at the final local property. The native
	// constructor must reject the duplicate and its error must reach the caller.
	// The duplicate has to be the last property: the constructor frees every entry
	// on this error, and the entries after the duplicate are not initialized yet.
	defer mockey.MockValue(&propAzureForceFlatNamespace).To(propUseSSL).UnPatch()
	_, err := GetFilesystemMetricsWithConfig(&indexpb.StorageConfig{
		StorageType: "local",
	})
	require.Error(t, err)
	require.ErrorContains(t, err, "failed to create properties")
}
