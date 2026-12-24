package paramtable

import (
	"encoding/json"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/common"
)

func TestKnowhereConfig_MRLRefineRatio(t *testing.T) {
	bt := NewBaseTable(SkipRemote(true))
	cfg := &knowhereConfig{}
	cfg.init(bt)
	assert.Equal(t, 1.0, cfg.MRLRefineRatio.GetAsFloat())
	assert.NoError(t, bt.Save("knowhere.MRL.search.refine_ratio", "2.9"))
	assert.Equal(t, 2.9, cfg.MRLRefineRatio.GetAsFloat())
	// The MRL setting is consumed at startup, not merged into base-index params.
	assert.Empty(t, cfg.getIndexParam("HNSW", SearchStage))
}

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
				"nlist":            "128",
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
				"nlist":            "128",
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
}

func TestKnowhereConfig_MergeIndexParamsJSON(t *testing.T) {
	bt := NewBaseTable(SkipRemote(true))
	cfg := &knowhereConfig{}
	cfg.init(bt)

	bt.Save("knowhere.TEST_INDEX.search.default_number", "0.5")
	bt.Save("knowhere.TEST_INDEX.search.default_string", "balanced")

	params := map[string]any{common.SearchParamKey: `{"default_number":0.8,"request_param":16}`}
	err := cfg.MergeIndexParamsJSON("TEST_INDEX", SearchStage, params)
	assert.NoError(t, err)
	assert.JSONEq(t, `{"default_number":0.8,"default_string":"balanced","request_param":16}`, params[common.SearchParamKey].(string))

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
		})
	}
}

func TestKnowhereConfig_UpdateIndexParams_SkipsMRLKeys(t *testing.T) {
	bt := NewBaseTable(SkipRemote(true))
	cfg := &knowhereConfig{}
	cfg.init(bt)

	assert.NoError(t, bt.Save("knowhere.HNSW.build.efConstruction", "200"))
	assert.NoError(t, bt.Save("knowhere.HNSW.build.mrl_dim", "64"))
	assert.NoError(t, bt.Save("knowhere.HNSW.build.with_mrl_refine", "true"))
	assert.NoError(t, bt.Save("knowhere.IVF_FLAT.build.override_index_type", "HNSW"))

	// Unrefined MRL index (with_mrl_refine=false stripped by proxy) must not
	// have YAML's with_mrl_refine=true injected at build dispatch.
	result, err := cfg.UpdateIndexParams("HNSW", BuildStage, []*commonpb.KeyValuePair{
		{Key: common.IndexTypeKey, Value: "HNSW"},
		{Key: common.MRLDimKey, Value: "32"},
	})
	assert.NoError(t, err)
	assert.Equal(t, "200", GetKeyFromSlice(result, "efConstruction"))
	assert.Equal(t, "32", GetKeyFromSlice(result, common.MRLDimKey))
	assert.Equal(t, "", GetKeyFromSlice(result, common.WithMRLRefineKey))

	// Non-MRL index (including explicitly disabled mrl_dim=-1 stripped by proxy)
	// must not have mrl_dim or with_mrl_refine injected via default or override params.
	overrideResult, err := cfg.UpdateIndexParams("IVF_FLAT", BuildStage, []*commonpb.KeyValuePair{
		{Key: common.IndexTypeKey, Value: "IVF_FLAT"},
	})
	assert.NoError(t, err)
	assert.Equal(t, "HNSW", GetKeyFromSlice(overrideResult, common.IndexTypeKey))
	assert.Equal(t, "200", GetKeyFromSlice(overrideResult, "efConstruction"))
	assert.Equal(t, "", GetKeyFromSlice(overrideResult, common.MRLDimKey))
	assert.Equal(t, "", GetKeyFromSlice(overrideResult, common.WithMRLRefineKey))
}

func TestKnowhereConfig_CacheInvalidationAndIsolation(t *testing.T) {
	bt := NewBaseTable(SkipRemote(true))
	cfg := &knowhereConfig{}
	cfg.init(bt)

	// Initially empty
	assert.False(t, cfg.HasIndexParams("HNSW", SearchStage))

	// Save populates cache and invalidates previous empty snapshot
	assert.NoError(t, bt.Save("knowhere.HNSW.search.ef", "64"))
	assert.True(t, cfg.HasIndexParams("HNSW", SearchStage))
	got := cfg.getIndexParam("HNSW", SearchStage)
	assert.Equal(t, map[string]string{"ef": "64"}, got)

	// Mutating returned maps from getIndexParam and ParamGroup.GetValue must not pollute cache
	got["ef"] = "999"
	got["injected"] = "1"
	groupVals := cfg.IndexParam.GetValue()
	groupVals["HNSW.search.ef"] = "888"
	assert.Equal(t, map[string]string{"ef": "64"}, cfg.getIndexParam("HNSW", SearchStage))
	assert.Equal(t, "64", cfg.IndexParam.GetValue()["HNSW.search.ef"])

	// Update via Save invalidates cache
	assert.NoError(t, bt.Save("knowhere.HNSW.search.ef", "128"))
	assert.Equal(t, map[string]string{"ef": "128"}, cfg.getIndexParam("HNSW", SearchStage))

	// Direct Manager mutations (SetMapConfig / DeleteConfig / ResetConfig) also invalidate cache
	bt.mgr.SetMapConfig("knowhere.TEST_INDEX.search.search_list", "100")
	assert.True(t, cfg.HasIndexParams("TEST_INDEX", SearchStage))
	assert.Equal(t, map[string]string{"search_list": "100"}, cfg.getIndexParam("TEST_INDEX", SearchStage))

	bt.mgr.DeleteConfig("knowhere.TEST_INDEX.search.search_list")
	assert.False(t, cfg.HasIndexParams("TEST_INDEX", SearchStage))

	// Override a file-backed key and verify direct Manager.ResetConfig restores the underlying source value
	origDiskAnn := cfg.getIndexParam("DISKANN", SearchStage)["beam_width_ratio"]
	if origDiskAnn != "" {
		bt.mgr.SetConfig("knowhere.DISKANN.search.beam_width_ratio", "16")
		assert.Equal(t, "16", cfg.getIndexParam("DISKANN", SearchStage)["beam_width_ratio"])
		bt.mgr.ResetConfig("knowhere.DISKANN.search.beam_width_ratio")
		assert.Equal(t, origDiskAnn, cfg.getIndexParam("DISKANN", SearchStage)["beam_width_ratio"])
	}

	// Remove clears HNSW search param
	assert.NoError(t, bt.Remove("knowhere.HNSW.search.ef"))
	assert.False(t, cfg.HasIndexParams("HNSW", SearchStage))

	// Uninitialized knowhereConfig (nil manager, nil GetFunc) returns false safely
	var uninit knowhereConfig
	assert.False(t, uninit.HasIndexParams("HNSW", SearchStage))
	assert.Empty(t, uninit.getIndexParam("HNSW", SearchStage))
}

func TestKnowhereConfig_ConcurrentReadWrite(t *testing.T) {
	bt := NewBaseTable(SkipRemote(true))
	cfg := &knowhereConfig{}
	cfg.init(bt)

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					_ = cfg.HasIndexParams("HNSW", SearchStage)
					_ = cfg.getIndexParam("HNSW", SearchStage)
					params := map[string]any{common.SearchParamKey: `{"nprobe":16}`}
					_ = cfg.MergeIndexParamsJSON("HNSW", SearchStage, params)
				}
			}
		}()
	}

	for i := 0; i < 50; i++ {
		assert.NoError(t, bt.Save("knowhere.HNSW.search.ef", fmt.Sprintf("%d", 32+i)))
		assert.NoError(t, bt.Reset("knowhere.HNSW.search.ef"))
	}
	close(stop)
	wg.Wait()
}

func BenchmarkKnowhereConfig_HasIndexParams(b *testing.B) {
	bt := NewBaseTable(SkipRemote(true))
	cfg := &knowhereConfig{}
	cfg.init(bt)
	// Warm cache once
	_ = cfg.HasIndexParams("AUTOINDEX", SearchStage)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = cfg.HasIndexParams("AUTOINDEX", SearchStage)
	}
}
