package paramtable

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/common"
)

func TestKnowhereConfig_GetIndexParam(t *testing.T) {
	bt := NewBaseTable(SkipRemote(true))
	cfg := &knowhereConfig{}
	cfg.init(bt)

	// Set some initial config
	indexParams := map[string]interface{}{
		"knowhere.IVF_FLAT.build.nlist":       1024,
		"knowhere.HNSW.build.efConstruction":  360,
		"knowhere.DISKANN.search.search_list": 100,
	}

	for key, val := range indexParams {
		valStr, _ := json.Marshal(val)
		bt.Save(key, string(valStr))
	}

	tests := []struct {
		name          string
		indexType     string
		stage         string
		expectedKey   string
		expectedValue string
	}{
		{
			name:          "IVF_FLAT Build",
			indexType:     "IVF_FLAT",
			stage:         BuildStage,
			expectedKey:   "nlist",
			expectedValue: "1024",
		},
		{
			name:          "HNSW Build",
			indexType:     "HNSW",
			stage:         BuildStage,
			expectedKey:   "efConstruction",
			expectedValue: "360",
		},
		{
			name:          "DISKANN Search",
			indexType:     "DISKANN",
			stage:         SearchStage,
			expectedKey:   "search_list",
			expectedValue: "100",
		},
		{
			name:          "Non-existent",
			indexType:     "NON_EXISTENT",
			stage:         BuildStage,
			expectedKey:   "",
			expectedValue: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := cfg.getIndexParam(tt.indexType, tt.stage)
			if tt.expectedKey != "" {
				assert.Contains(t, result, tt.expectedKey, "The result should contain the expected key")
				assert.Equal(t, tt.expectedValue, result[tt.expectedKey], "The value for the key should match the expected value")
			} else {
				assert.Empty(t, result, "The result should be empty for non-existent index type")
			}
		})
	}
}

func TestKnowhereConfig_GetRuntimeParameter(t *testing.T) {
	cfg := &knowhereConfig{}

	params, err := cfg.GetRuntimeParameter(BuildStage)
	assert.NoError(t, err)
	assert.Contains(t, params, BuildDramBudgetKey)

	params, err = cfg.GetRuntimeParameter(SearchStage)
	assert.NoError(t, err)
	assert.Empty(t, params)
}

func TestKnowhereConfig_UpdateParameter(t *testing.T) {
	bt := NewBaseTable(SkipRemote(true))
	cfg := &knowhereConfig{}
	cfg.init(bt)

	// Set some initial config
	indexParams := map[string]interface{}{
		"knowhere.IVF_FLAT.build.nlist":            1024,
		"knowhere.IVF_FLAT.build.num_build_thread": 12,
	}

	for key, val := range indexParams {
		valStr, _ := json.Marshal(val)
		bt.Save(key, string(valStr))
	}

	tests := []struct {
		name           string
		indexType      string
		stage          string
		inputParams    []*commonpb.KeyValuePair
		expectedParams map[string]string
	}{
		{
			name:      "IVF_FLAT Build",
			indexType: "IVF_FLAT",
			stage:     BuildStage,
			inputParams: []*commonpb.KeyValuePair{
				{Key: "nlist", Value: "128"},
				{Key: "existing_key", Value: "existing_value"},
			},
			expectedParams: map[string]string{
				"existing_key":     "existing_value",
				"nlist":            "1024",
				"num_build_thread": "12",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			originalNlist := GetKeyFromSlice(tt.inputParams, "nlist")
			result, err := cfg.UpdateIndexParams(tt.indexType, tt.stage, tt.inputParams)
			assert.NoError(t, err)
			assert.Equal(t, originalNlist, GetKeyFromSlice(tt.inputParams, "nlist"))

			for key, expectedValue := range tt.expectedParams {
				assert.Equal(t, expectedValue, GetKeyFromSlice(result, key), "The value for key %s should match the expected value", key)
			}
		})
	}
}

func TestKnowhereConfig_MergeParameter(t *testing.T) {
	bt := NewBaseTable(SkipRemote(true))
	cfg := &knowhereConfig{}
	cfg.init(bt)

	indexParams := map[string]interface{}{
		"knowhere.IVF_FLAT.build.nlist":            1024,
		"knowhere.IVF_FLAT.build.num_build_thread": 12,
	}

	for key, val := range indexParams {
		valStr, _ := json.Marshal(val)
		bt.Save(key, string(valStr))
	}

	tests := []struct {
		name           string
		indexType      string
		stage          string
		inputParams    map[string]string
		expectedParams map[string]string
	}{
		{
			name:      "IVF_FLAT Build",
			indexType: "IVF_FLAT",
			stage:     BuildStage,
			inputParams: map[string]string{
				"nlist":        "128",
				"existing_key": "existing_value",
			},
			expectedParams: map[string]string{
				"existing_key":     "existing_value",
				"nlist":            "1024",
				"num_build_thread": "12",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := cfg.MergeIndexParams(tt.indexType, tt.stage, tt.inputParams)
			assert.NoError(t, err)

			for key, expectedValue := range tt.expectedParams {
				assert.Equal(t, expectedValue, result[key], "The value for key %s should match the expected value", key)
			}
		})
	}

	t.Run("MergeIndexParams supports override_index_type and target index params", func(t *testing.T) {
		bt2 := NewBaseTable(SkipRemote(true))
		cfg2 := &knowhereConfig{}
		cfg2.init(bt2)
		bt2.Save("knowhere.IVF_FLAT.build.override_index_type", "HNSW")
		bt2.Save("knowhere.HNSW.build.M", "16")
		bt2.Save("knowhere.HNSW.build.efConstruction", "200")

		merged, err := cfg2.MergeIndexParams("IVF_FLAT", BuildStage, map[string]string{
			common.IndexTypeKey: "IVF_FLAT",
			"M":                 "32",
			"nlist":             "128",
		})
		assert.NoError(t, err)
		assert.Equal(t, "HNSW", merged[common.IndexTypeKey])
		assert.NotContains(t, merged, OverrideIndexTypeKey)
		assert.Equal(t, "16", merged["M"])
		assert.Equal(t, "200", merged["efConstruction"])
		assert.Equal(t, "128", merged["nlist"])
	})

	t.Run("MergeIndexParams supports direct index_type override and merges target stage params", func(t *testing.T) {
		bt2 := NewBaseTable(SkipRemote(true))
		cfg2 := &knowhereConfig{}
		cfg2.init(bt2)
		bt2.Save("knowhere.HNSW.build.index_type", "IVF_FLAT")
		bt2.Save("knowhere.IVF_FLAT.build.nlist", "1024")

		merged, err := cfg2.MergeIndexParams("HNSW", BuildStage, map[string]string{
			common.IndexTypeKey: "HNSW",
			"nlist":             "128",
		})
		assert.NoError(t, err)
		assert.Equal(t, "IVF_FLAT", merged[common.IndexTypeKey])
		assert.Equal(t, "1024", merged["nlist"])
	})

	t.Run("MergeIndexParams ignores empty index_type override", func(t *testing.T) {
		bt2 := NewBaseTable(SkipRemote(true))
		cfg2 := &knowhereConfig{}
		cfg2.init(bt2)
		bt2.Save("knowhere.HNSW.build.index_type", "")
		bt2.Save("knowhere.HNSW.build.M", "24")

		merged, err := cfg2.MergeIndexParams("HNSW", BuildStage, map[string]string{
			common.IndexTypeKey: "HNSW",
			"M":                 "16",
		})
		assert.NoError(t, err)
		assert.Equal(t, "HNSW", merged[common.IndexTypeKey])
		assert.Equal(t, "24", merged["M"])
	})
}

func TestKnowhereConfig_MergeIndexParamsJSON(t *testing.T) {
	bt := NewBaseTable(SkipRemote(true))
	cfg := &knowhereConfig{}
	cfg.init(bt)

	bt.Save("knowhere.TEST_INDEX.search.default_number", "0.5")
	bt.Save("knowhere.TEST_INDEX.search.default_string", "balanced")
	bt.Save("knowhere.TEST_INDEX.search.index_type", "HNSW")
	bt.Save("knowhere.TEST_INDEX.search.override_index_type", "HNSW")

	params := map[string]any{common.SearchParamKey: `{"default_number":0.8,"request_param":16}`}
	err := cfg.MergeIndexParamsJSON("TEST_INDEX", SearchStage, params)
	assert.NoError(t, err)
	assert.JSONEq(t, `{"default_number":0.5,"default_string":"balanced","request_param":16}`, params[common.SearchParamKey].(string))

	params[common.SearchParamKey] = `{"request_param":16}`
	err = cfg.MergeIndexParamsJSON("TEST_INDEX", SearchStage, params)
	assert.NoError(t, err)
	assert.JSONEq(t, `{"default_number":0.5,"default_string":"balanced","request_param":16}`, params[common.SearchParamKey].(string))

	for _, raw := range []string{"invalid", "null", "[]", "1"} {
		params[common.SearchParamKey] = raw
		err = cfg.MergeIndexParamsJSON("TEST_INDEX", SearchStage, params)
		assert.Error(t, err, raw)
	}
}

func TestKnowhereConfig_MergeWithResource(t *testing.T) {
	cfg := &knowhereConfig{}

	tests := []struct {
		name           string
		vecFieldSize   uint64
		inputParams    map[string]string
		expectedParams map[string]string
	}{
		{
			name:         "Merge with resource",
			vecFieldSize: 1024 * 1024 * 1024,
			inputParams: map[string]string{
				"existing_key": "existing_value",
			},
			expectedParams: map[string]string{
				"existing_key":     "existing_value",
				BuildDramBudgetKey: "", // We can't predict the exact value, but it should exist
				VecFieldSizeKey:    "1.000000",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := cfg.MergeResourceParams(tt.vecFieldSize, BuildStage, tt.inputParams)
			assert.NoError(t, err)

			for key, expectedValue := range tt.expectedParams {
				if expectedValue != "" {
					assert.Equal(t, expectedValue, result[key], "The value for key %s should match the expected value", key)
				} else {
					assert.Contains(t, result, key, "The result should contain the key %s", key)
					assert.NotEmpty(t, result[key], "The value for key %s should not be empty", key)
				}
			}
		})
	}
}

func TestGetKeyFromSlice(t *testing.T) {
	indexParams := []*commonpb.KeyValuePair{
		{Key: "key1", Value: "value1"},
		{Key: "key2", Value: "value2"},
	}

	assert.Equal(t, "value1", GetKeyFromSlice(indexParams, "key1"))
	assert.Equal(t, "value2", GetKeyFromSlice(indexParams, "key2"))
	assert.Equal(t, "", GetKeyFromSlice(indexParams, "non_existent_key"))
}

func TestKnowhereConfig_UpdateIndexParams_WithOverride(t *testing.T) {
	bt := NewBaseTable(SkipRemote(true))
	cfg := &knowhereConfig{}
	cfg.init(bt)

	// Set some initial config for both original and override index types
	indexParams := map[string]interface{}{
		"knowhere.IVF_FLAT.build.nlist":            1024,
		"knowhere.IVF_FLAT.build.num_build_thread": 12,
		"knowhere.HNSW.build.M":                    16,
		"knowhere.HNSW.build.efConstruction":       360,
	}

	for key, val := range indexParams {
		valStr, _ := json.Marshal(val)
		bt.Save(key, string(valStr))
	}

	tests := []struct {
		name           string
		indexType      string
		stage          string
		inputParams    []*commonpb.KeyValuePair
		expectedParams map[string]string
	}{
		{
			name:      "Override index type from IVF_FLAT to HNSW",
			indexType: "IVF_FLAT",
			stage:     BuildStage,
			inputParams: []*commonpb.KeyValuePair{
				{Key: "index_type", Value: "IVF_FLAT"},
				{Key: "override_index_type", Value: "HNSW"},
				{Key: "existing_key", Value: "existing_value"},
			},
			expectedParams: map[string]string{
				"existing_key":     "existing_value",
				"index_type":       "HNSW", // Should be overridden
				"nlist":            "1024", // From original IVF_FLAT
				"num_build_thread": "12",   // From original IVF_FLAT
				"M":                "16",   // From override HNSW
				"efConstruction":   "360",  // From override HNSW
			},
		},
		{
			name:      "No override index type",
			indexType: "IVF_FLAT",
			stage:     BuildStage,
			inputParams: []*commonpb.KeyValuePair{
				{Key: "index_type", Value: "IVF_FLAT"},
				{Key: "existing_key", Value: "existing_value"},
			},
			expectedParams: map[string]string{
				"existing_key":     "existing_value",
				"index_type":       "IVF_FLAT", // Should remain unchanged
				"nlist":            "1024",
				"num_build_thread": "12",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := cfg.UpdateIndexParams(tt.indexType, tt.stage, tt.inputParams)
			assert.NoError(t, err)

			for key, expectedValue := range tt.expectedParams {
				assert.Equal(t, expectedValue, GetKeyFromSlice(result, key), "The value for key %s should match the expected value", key)
			}
			assert.Equal(t, "", GetKeyFromSlice(result, OverrideIndexTypeKey))
		})
	}

	t.Run("Direct index_type override and empty index_type guard", func(t *testing.T) {
		bt2 := NewBaseTable(SkipRemote(true))
		cfg2 := &knowhereConfig{}
		cfg2.init(bt2)
		bt2.Save("knowhere.IVF_FLAT.build.index_type", "DISKANN")
		bt2.Save("knowhere.DISKANN.build.max_degree", "96")
		bt2.Save("knowhere.HNSW.build.index_type", "")
		bt2.Save("knowhere.HNSW.build.M", "24")

		result, err := cfg2.UpdateIndexParams("IVF_FLAT", BuildStage, []*commonpb.KeyValuePair{
			{Key: "index_type", Value: "IVF_FLAT"},
			{Key: "existing_key", Value: "keep"},
		})
		assert.NoError(t, err)
		assert.Equal(t, "DISKANN", GetKeyFromSlice(result, "index_type"))
		assert.Equal(t, "96", GetKeyFromSlice(result, "max_degree"))
		assert.Equal(t, "keep", GetKeyFromSlice(result, "existing_key"))
		assert.Equal(t, "", GetKeyFromSlice(result, OverrideIndexTypeKey))

		kept, err := cfg2.UpdateIndexParams("HNSW", BuildStage, []*commonpb.KeyValuePair{
			{Key: "index_type", Value: "HNSW"},
			{Key: "M", Value: "16"},
		})
		assert.NoError(t, err)
		assert.Equal(t, "HNSW", GetKeyFromSlice(kept, "index_type"))
		assert.Equal(t, "24", GetKeyFromSlice(kept, "M"))
	})

	t.Run("LoadStage ignores index_type and override_index_type", func(t *testing.T) {
		bt3 := NewBaseTable(SkipRemote(true))
		cfg3 := &knowhereConfig{}
		cfg3.init(bt3)
		bt3.Save("knowhere.HNSW.load.override_index_type", "DISKANN")
		bt3.Save("knowhere.HNSW.load.index_type", "IVF_FLAT")
		bt3.Save("knowhere.HNSW.load.ef", "64")
		bt3.Save("knowhere.DISKANN.load.beamwidth", "8")

		merged, err := cfg3.MergeIndexParams("HNSW", LoadStage, map[string]string{
			"index_type": "HNSW",
		})
		assert.NoError(t, err)
		assert.Equal(t, "HNSW", merged["index_type"])
		assert.Equal(t, "64", merged["ef"])
		assert.NotContains(t, merged, "beamwidth")
		assert.NotContains(t, merged, OverrideIndexTypeKey)

		updated, err := cfg3.UpdateIndexParams("HNSW", LoadStage, []*commonpb.KeyValuePair{
			{Key: "index_type", Value: "HNSW"},
		})
		assert.NoError(t, err)
		assert.Equal(t, "HNSW", GetKeyFromSlice(updated, "index_type"))
		assert.Equal(t, "64", GetKeyFromSlice(updated, "ef"))
		assert.Equal(t, "", GetKeyFromSlice(updated, "beamwidth"))
		assert.Equal(t, "", GetKeyFromSlice(updated, OverrideIndexTypeKey))
	})
}
