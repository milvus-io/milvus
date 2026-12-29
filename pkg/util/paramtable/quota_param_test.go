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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCollectionFlushRateDefaultAndOverrides(t *testing.T) {
	base := NewBaseTable(SkipRemote(true), SkipEnv(true), Files(nil))
	t.Cleanup(base.mgr.Close)
	qc := quotaConfig{}
	qc.init(base)

	// With no YAML, environment, or remote source, this exercises the code default.
	require.True(t, qc.FlushLimitEnabled.GetAsBool())
	require.Equal(t, float64(1), qc.MaxFlushRatePerCollection.GetAsFloat())
	require.Equal(t, defaultMax, qc.MaxFlushRate.GetAsFloat())
	require.Equal(t, defaultMax, qc.MaxFlushRatePerDB.GetAsFloat())

	require.NoError(t, base.Save(qc.MaxFlushRatePerCollection.Key, "0.25"))
	require.Equal(t, 0.25, qc.MaxFlushRatePerCollection.GetAsFloat())
	require.NoError(t, base.Save(qc.FlushLimitEnabled.Key, "false"))
	require.Equal(t, defaultMax, qc.MaxFlushRatePerCollection.GetAsFloat())
	require.NoError(t, base.Save(qc.FlushLimitEnabled.Key, "true"))
	require.Equal(t, 0.25, qc.MaxFlushRatePerCollection.GetAsFloat())

	require.NoError(t, base.Reset(qc.MaxFlushRatePerCollection.Key))
	require.Equal(t, float64(1), qc.MaxFlushRatePerCollection.GetAsFloat())
	require.NoError(t, base.Save(qc.MaxFlushRatePerCollection.Key, "-1"))
	require.Equal(t, defaultMax, qc.MaxFlushRatePerCollection.GetAsFloat())
}

func TestQuotaParam(t *testing.T) {
	qc := quotaConfig{}
	qc.init(baseParams)

	t.Run("test quota", func(t *testing.T) {
		assert.True(t, qc.QuotaAndLimitsEnabled.GetAsBool())
		assert.Equal(t, float64(3), qc.QuotaCenterCollectInterval.GetAsFloat())
		// The incremental quota stages are opt-in.
		assert.False(t, qc.CollectionStatsCacheEnabled.GetAsBool())
		assert.False(t, qc.LocalQuotaCalculationEnabled.GetAsBool())
		assert.False(t, qc.VersionedRatesEnabled.GetAsBool())
		assert.False(t, qc.IncrementalRatesEnabled.GetAsBool())
	})

	t.Run("test ddl", func(t *testing.T) {
		assert.Equal(t, false, qc.DDLLimitEnabled.GetAsBool())
		assert.Equal(t, defaultMax, qc.DDLCollectionRate.GetAsFloat())
		assert.Equal(t, defaultMax, qc.DDLPartitionRate.GetAsFloat())
	})

	t.Run("test deny all ddl", func(t *testing.T) {
		params.Init(NewBaseTable(SkipRemote(true)))
		qc := &params.QuotaConfig
		assert.Equal(t, false, qc.ForceDenyAllDDL.GetAsBool())
		params.Save(params.QuotaConfig.ForceDenyAllDDL.Key, "true")
		defer params.Reset(params.QuotaConfig.ForceDenyAllDDL.Key)
		assert.Equal(t, true, qc.ForceDenyAllDDL.GetAsBool())
		assert.EqualValues(t, 0, qc.DDLCollectionRate.GetAsFloat())
		assert.EqualValues(t, 0, qc.DDLCollectionRatePerDB.GetAsFloat())
		assert.EqualValues(t, 0, qc.DDLPartitionRate.GetAsFloat())
		assert.EqualValues(t, 0, qc.DDLPartitionRatePerDB.GetAsFloat())
		assert.EqualValues(t, 0, qc.MaxIndexRate.GetAsFloat())
		assert.EqualValues(t, 0, qc.MaxIndexRatePerDB.GetAsFloat())
		assert.EqualValues(t, 0, qc.MaxCompactionRate.GetAsFloat())
		assert.EqualValues(t, 0, qc.MaxCompactionRatePerDB.GetAsFloat())
		assert.EqualValues(t, 0, qc.MaxDBRate.GetAsFloat())
	})

	t.Run("test functional params", func(t *testing.T) {
		assert.Equal(t, false, qc.IndexLimitEnabled.GetAsBool())
		assert.Equal(t, defaultMax, qc.MaxIndexRate.GetAsFloat())
		assert.True(t, qc.FlushLimitEnabled.GetAsBool())
		assert.Equal(t, float64(1), qc.MaxFlushRatePerCollection.GetAsFloat())
		assert.Equal(t, defaultMax, qc.MaxFlushRate.GetAsFloat())
		assert.Equal(t, false, qc.CompactionLimitEnabled.GetAsBool())
		assert.Equal(t, defaultMax, qc.MaxCompactionRate.GetAsFloat())
	})

	t.Run("test dml", func(t *testing.T) {
		params.Init(NewBaseTable(SkipRemote(true)))
		params.Save(params.QuotaConfig.DMLLimitEnabled.Key, "true")
		params.Save(params.QuotaConfig.DMLMaxInsertRate.Key, "10")
		params.Save(params.QuotaConfig.DMLMinInsertRate.Key, "1")
		params.Save(params.QuotaConfig.DMLMaxDeleteRate.Key, "10")
		params.Save(params.QuotaConfig.DMLMinDeleteRate.Key, "1")
		params.Save(params.QuotaConfig.DMLMaxBulkLoadRate.Key, "10")
		params.Save(params.QuotaConfig.DMLMinBulkLoadRate.Key, "1")
		assert.Equal(t, true, params.QuotaConfig.DMLLimitEnabled.GetAsBool())
		assert.Equal(t, float64(10)*1024*1024, params.QuotaConfig.DMLMaxInsertRate.GetAsFloat())
		assert.Equal(t, float64(1)*1024*1024, params.QuotaConfig.DMLMinInsertRate.GetAsFloat())
		assert.Equal(t, float64(10)*1024*1024, params.QuotaConfig.DMLMaxDeleteRate.GetAsFloat())
		assert.Equal(t, float64(1)*1024*1024, params.QuotaConfig.DMLMinDeleteRate.GetAsFloat())
		assert.Equal(t, float64(10)*1024*1024, params.QuotaConfig.DMLMaxBulkLoadRate.GetAsFloat())
		assert.Equal(t, float64(1)*1024*1024, params.QuotaConfig.DMLMinBulkLoadRate.GetAsFloat())
	})

	t.Run("test collection dml", func(t *testing.T) {
		params.Init(NewBaseTable(SkipRemote(true)))
		params.Save(params.QuotaConfig.DMLLimitEnabled.Key, "true")
		params.Save(params.QuotaConfig.DMLMaxInsertRatePerCollection.Key, "10")
		params.Save(params.QuotaConfig.DMLMinInsertRatePerCollection.Key, "1")
		params.Save(params.QuotaConfig.DMLMaxDeleteRatePerCollection.Key, "10")
		params.Save(params.QuotaConfig.DMLMinDeleteRatePerCollection.Key, "1")
		params.Save(params.QuotaConfig.DMLMaxBulkLoadRatePerCollection.Key, "10")
		params.Save(params.QuotaConfig.DMLMinBulkLoadRatePerCollection.Key, "1")
		assert.Equal(t, true, params.QuotaConfig.DMLLimitEnabled.GetAsBool())
		assert.Equal(t, float64(10)*1024*1024, params.QuotaConfig.DMLMaxInsertRatePerCollection.GetAsFloat())
		assert.Equal(t, float64(1)*1024*1024, params.QuotaConfig.DMLMinInsertRatePerCollection.GetAsFloat())
		assert.Equal(t, float64(10)*1024*1024, params.QuotaConfig.DMLMaxDeleteRatePerCollection.GetAsFloat())
		assert.Equal(t, float64(1)*1024*1024, params.QuotaConfig.DMLMinDeleteRatePerCollection.GetAsFloat())
		assert.Equal(t, float64(10)*1024*1024, params.QuotaConfig.DMLMaxBulkLoadRatePerCollection.GetAsFloat())
		assert.Equal(t, float64(1)*1024*1024, params.QuotaConfig.DMLMinBulkLoadRatePerCollection.GetAsFloat())

		// test only set global rate limit
		params.Save(params.QuotaConfig.DMLMaxInsertRatePerCollection.Key, "-1")
		params.Save(params.QuotaConfig.DMLMinInsertRatePerCollection.Key, "-1")
		params.Save(params.QuotaConfig.DMLMaxDeleteRatePerCollection.Key, "-1")
		params.Save(params.QuotaConfig.DMLMinDeleteRatePerCollection.Key, "-1")
		params.Save(params.QuotaConfig.DMLMaxBulkLoadRatePerCollection.Key, "-1")
		params.Save(params.QuotaConfig.DMLMinBulkLoadRatePerCollection.Key, "-1")
		assert.Equal(t, params.QuotaConfig.DMLMaxInsertRate.GetAsFloat(), params.QuotaConfig.DMLMaxInsertRatePerCollection.GetAsFloat())
		assert.Equal(t, float64(0), params.QuotaConfig.DMLMinInsertRatePerCollection.GetAsFloat())
		assert.Equal(t, params.QuotaConfig.DMLMaxDeleteRate.GetAsFloat(), params.QuotaConfig.DMLMaxDeleteRatePerCollection.GetAsFloat())
		assert.Equal(t, float64(0), params.QuotaConfig.DMLMinDeleteRatePerCollection.GetAsFloat())
		assert.Equal(t, params.QuotaConfig.DMLMaxBulkLoadRate.GetAsFloat(), params.QuotaConfig.DMLMaxBulkLoadRatePerCollection.GetAsFloat())
		assert.Equal(t, float64(0), params.QuotaConfig.DMLMinBulkLoadRatePerCollection.GetAsFloat())

		// test invalid config value
		params.Save(params.QuotaConfig.DMLMaxInsertRatePerCollection.Key, "1")
		params.Save(params.QuotaConfig.DMLMinInsertRatePerCollection.Key, "5")
		params.Save(params.QuotaConfig.DMLMaxDeleteRatePerCollection.Key, "1")
		params.Save(params.QuotaConfig.DMLMinDeleteRatePerCollection.Key, "5")
		params.Save(params.QuotaConfig.DMLMaxBulkLoadRatePerCollection.Key, "1")
		params.Save(params.QuotaConfig.DMLMinBulkLoadRatePerCollection.Key, "5")
		assert.Equal(t, float64(1*1024*1024), params.QuotaConfig.DMLMaxInsertRatePerCollection.GetAsFloat())
		assert.Equal(t, float64(0), params.QuotaConfig.DMLMinInsertRatePerCollection.GetAsFloat())
		assert.Equal(t, float64(1*1024*1024), params.QuotaConfig.DMLMaxDeleteRatePerCollection.GetAsFloat())
		assert.Equal(t, float64(0), params.QuotaConfig.DMLMinDeleteRatePerCollection.GetAsFloat())
		assert.Equal(t, float64(1*1024*1024), params.QuotaConfig.DMLMaxBulkLoadRatePerCollection.GetAsFloat())
		assert.Equal(t, float64(0), params.QuotaConfig.DMLMinBulkLoadRatePerCollection.GetAsFloat())
	})

	t.Run("test dql", func(t *testing.T) {
		params.Init(NewBaseTable(SkipRemote(true)))
		params.Save(params.QuotaConfig.DQLLimitEnabled.Key, "true")
		params.Save(params.QuotaConfig.DQLMaxSearchRate.Key, "10")
		params.Save(params.QuotaConfig.DQLMinSearchRate.Key, "1")
		params.Save(params.QuotaConfig.DQLMaxQueryRate.Key, "10")
		params.Save(params.QuotaConfig.DQLMinQueryRate.Key, "1")
		assert.Equal(t, float64(10), params.QuotaConfig.DQLMaxSearchRate.GetAsFloat())
		assert.Equal(t, float64(1), params.QuotaConfig.DQLMinSearchRate.GetAsFloat())
		assert.Equal(t, float64(10), params.QuotaConfig.DQLMaxQueryRate.GetAsFloat())
		assert.Equal(t, float64(1), params.QuotaConfig.DQLMinQueryRate.GetAsFloat())
	})

	t.Run("test collection dql", func(t *testing.T) {
		params.Init(NewBaseTable(SkipRemote(true)))
		params.Save(params.QuotaConfig.DQLLimitEnabled.Key, "true")
		params.Save(params.QuotaConfig.DQLMaxSearchRatePerCollection.Key, "10")
		params.Save(params.QuotaConfig.DQLMinSearchRatePerCollection.Key, "1")
		params.Save(params.QuotaConfig.DQLMaxQueryRatePerCollection.Key, "10")
		params.Save(params.QuotaConfig.DQLMinQueryRatePerCollection.Key, "1")
		assert.Equal(t, float64(10), params.QuotaConfig.DQLMaxSearchRatePerCollection.GetAsFloat())
		assert.Equal(t, float64(1), params.QuotaConfig.DQLMinSearchRatePerCollection.GetAsFloat())
		assert.Equal(t, float64(10), params.QuotaConfig.DQLMaxQueryRatePerCollection.GetAsFloat())
		assert.Equal(t, float64(1), params.QuotaConfig.DQLMinQueryRatePerCollection.GetAsFloat())

		// test only config global value
		params.Save(params.QuotaConfig.DQLMaxSearchRatePerCollection.Key, "-1")
		params.Save(params.QuotaConfig.DQLMinSearchRatePerCollection.Key, "-1")
		params.Save(params.QuotaConfig.DQLMaxQueryRatePerCollection.Key, "-1")
		params.Save(params.QuotaConfig.DQLMinQueryRatePerCollection.Key, "-1")
		assert.Equal(t, params.QuotaConfig.DQLMaxSearchRate.GetAsFloat(), params.QuotaConfig.DQLMaxSearchRatePerCollection.GetAsFloat())
		assert.Equal(t, float64(0), params.QuotaConfig.DQLMinSearchRatePerCollection.GetAsFloat())
		assert.Equal(t, params.QuotaConfig.DQLMaxQueryRate.GetAsFloat(), params.QuotaConfig.DQLMaxQueryRatePerCollection.GetAsFloat())
		assert.Equal(t, float64(0), params.QuotaConfig.DQLMinQueryRatePerCollection.GetAsFloat())

		// test invalid config
		params.Save(params.QuotaConfig.DQLMaxSearchRatePerCollection.Key, "1")
		params.Save(params.QuotaConfig.DQLMinSearchRatePerCollection.Key, "5")
		params.Save(params.QuotaConfig.DQLMaxQueryRatePerCollection.Key, "1")
		params.Save(params.QuotaConfig.DQLMinQueryRatePerCollection.Key, "5")
		assert.Equal(t, float64(1), params.QuotaConfig.DQLMaxSearchRatePerCollection.GetAsFloat())
		assert.Equal(t, float64(0), params.QuotaConfig.DQLMinSearchRatePerCollection.GetAsFloat())
		assert.Equal(t, float64(1), params.QuotaConfig.DQLMaxQueryRatePerCollection.GetAsFloat())
		assert.Equal(t, float64(0), params.QuotaConfig.DQLMinQueryRatePerCollection.GetAsFloat())
	})

	t.Run("test limits", func(t *testing.T) {
		params.Init(NewBaseTable(SkipRemote(true)))
		assert.Equal(t, 65536, qc.MaxCollectionNum.GetAsInt())
		assert.Equal(t, 65536, qc.MaxCollectionNumPerDB.GetAsInt())
		assert.Equal(t, 1024, params.QuotaConfig.MaxResourceGroupNumOfQueryNode.GetAsInt())
		key := params.QuotaConfig.MaxResourceGroupNumOfQueryNode.Key
		require.NoError(t, params.Save(key, "512"))
		t.Cleanup(func() { require.NoError(t, params.Reset(key)) })
		assert.Equal(t, 512, params.QuotaConfig.MaxResourceGroupNumOfQueryNode.GetAsInt())

		assert.Equal(t, 64*1024*1024, qc.MaxInsertSize.GetAsInt())
		baseParams.Save(params.QuotaConfig.MaxInsertSize.Key, "1024")
		assert.Equal(t, 1024, qc.MaxInsertSize.GetAsInt())
		baseParams.Save(params.QuotaConfig.MaxInsertSize.Key, "-1")
		assert.Equal(t, -1, qc.MaxInsertSize.GetAsInt())
		baseParams.Reset(params.QuotaConfig.MaxInsertSize.Key)

		assert.Equal(t, 16*1024*1024, qc.MaxDeleteSize.GetAsInt())
		baseParams.Save(params.QuotaConfig.MaxDeleteSize.Key, "1024")
		assert.Equal(t, 1024, qc.MaxDeleteSize.GetAsInt())
		baseParams.Save(params.QuotaConfig.MaxDeleteSize.Key, "-1")
		assert.Equal(t, -1, qc.MaxDeleteSize.GetAsInt())
		baseParams.Reset(params.QuotaConfig.MaxDeleteSize.Key)
	})

	t.Run("test limit writing", func(t *testing.T) {
		assert.False(t, qc.ForceDenyWriting.GetAsBool())
		assert.Equal(t, false, qc.TtProtectionEnabled.GetAsBool())
		assert.Equal(t, 1200, qc.MaxTimeTickDelay.GetAsInt())
		assert.Equal(t, defaultLowWaterLevel, qc.DataNodeMemoryLowWaterLevel.GetAsFloat())
		assert.Equal(t, defaultHighWaterLevel, qc.DataNodeMemoryHighWaterLevel.GetAsFloat())
		assert.Equal(t, defaultLowWaterLevel, qc.QueryNodeMemoryLowWaterLevel.GetAsFloat())
		assert.Equal(t, defaultHighWaterLevel, qc.QueryNodeMemoryHighWaterLevel.GetAsFloat())
		assert.Equal(t, defaultLowWaterLevel, qc.QueryNodeMemoryAvgLowWaterLevel.GetAsFloat())
		assert.Equal(t, defaultHighWaterLevel, qc.QueryNodeMemoryAvgHighWaterLevel.GetAsFloat())
		assert.Equal(t, false, qc.GrowingSegmentsSizeProtectionEnabled.GetAsBool())
		assert.Equal(t, 0.5, qc.GrowingSegmentsSizeMinRateRatio.GetAsFloat())
		assert.Equal(t, 0.2, qc.GrowingSegmentsSizeLowWaterLevel.GetAsFloat())
		assert.Equal(t, 0.4, qc.GrowingSegmentsSizeHighWaterLevel.GetAsFloat())
		assert.Equal(t, true, qc.DiskProtectionEnabled.GetAsBool())
		assert.Equal(t, defaultMax, qc.DiskQuota.GetAsFloat())
		assert.Equal(t, defaultMax, qc.DiskQuotaPerCollection.GetAsFloat())
	})

	t.Run("test query node avg memory water level", func(t *testing.T) {
		params.Init(NewBaseTable(SkipRemote(true)))
		qc := &params.QuotaConfig
		lowKey := params.QuotaConfig.QueryNodeMemoryAvgLowWaterLevel.Key
		highKey := params.QuotaConfig.QueryNodeMemoryAvgHighWaterLevel.Key
		defer params.Reset(lowKey)
		defer params.Reset(highKey)
		tests := []struct {
			name         string
			low          string
			high         string
			expectedLow  float64
			expectedHigh float64
		}{
			{"valid", "0.6", "0.8", 0.6, 0.8},
			{"low out of range", "0", "0.9", defaultLowWaterLevel, 0.9},
			{"high out of range", "0.6", "1.1", 0.6, defaultHighWaterLevel},
			{"high below low", "0.8", "0.75", 0.8, defaultHighWaterLevel},
		}
		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				params.Save(lowKey, test.low)
				params.Save(highKey, test.high)
				assert.Equal(t, test.expectedLow, qc.QueryNodeMemoryAvgLowWaterLevel.GetAsFloat())
				assert.Equal(t, test.expectedHigh, qc.QueryNodeMemoryAvgHighWaterLevel.GetAsFloat())
			})
		}
	})

	t.Run("test limit reading", func(t *testing.T) {
		assert.False(t, qc.ForceDenyReading.GetAsBool())
	})

	t.Run("test disk quota", func(t *testing.T) {
		assert.Equal(t, defaultMax, qc.DiskQuota.GetAsFloat())
		assert.Equal(t, defaultMax, qc.DiskQuotaPerCollection.GetAsFloat())

		// test invalid config
		params.Save(params.QuotaConfig.DiskQuotaPerCollection.Key, "-1")
		assert.Equal(t, qc.DiskQuota.GetAsFloat(), qc.DiskQuotaPerCollection.GetAsFloat())
	})
}
