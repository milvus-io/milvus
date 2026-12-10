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

package indexparams

import (
	"encoding/json"
	"fmt"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestDiskIndexParameterPrecedence(t *testing.T) {
	for _, auto := range []bool{false, true} {
		t.Run(strconv.FormatBool(auto), func(t *testing.T) {
			var params paramtable.ComponentParam
			params.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true)))
			require.NoError(t, params.Save(params.AutoIndexConfig.Enable.Key, strconv.FormatBool(auto)))
			require.NoError(t, params.Save(params.AutoIndexConfig.IndexParams.Key,
				`{"index_type":"DISKANN","max_degree":56,"search_list_size":100}`))
			require.NoError(t, params.Save(params.AutoIndexConfig.ExtraParams.Key,
				`{"build_ratio":"{\"pq_code_budget_gb\":0.1875,\"num_threads\":1.25}","prepare_ratio":"{\"search_cache_budget_gb\":0.225}"}`))
			input := map[string]string{
				MaxDegreeKey: "32", SearchListSizeKey: "64", PQCodeBudgetRatioKey: "0.0625",
				NumBuildThreadRatioKey: "0.5", SearchCacheBudgetRatioKey: "0.05", "quant_type": "PQ",
			}
			// Generic deployment defaults must not replace either SDK or legacy server values.
			for _, key := range []string{MaxDegreeKey, SearchListSizeKey, PQCodeBudgetRatioKey, NumBuildThreadRatioKey, SearchCacheBudgetRatioKey} {
				require.NoError(t, params.Save("knowhere.DISKANN.build."+key, "999"))
			}
			want := map[string]string{}
			for key, value := range input {
				want[key] = value
			}
			if auto {
				want[MaxDegreeKey], want[SearchListSizeKey] = "56", "100"
				want[PQCodeBudgetRatioKey], want[NumBuildThreadRatioKey], want[SearchCacheBudgetRatioKey] = "0.187500", "1.250000", "0.225000"
			}
			require.NoError(t, FillDiskIndexParams(&params, input))
			_, err := params.KnowhereConfig.MergeIndexParams("DISKANN", paramtable.BuildStage, input)
			require.NoError(t, err)
			assert.Equal(t, want, input)
			pairs := make([]*commonpb.KeyValuePair, 0, len(input))
			for key, value := range input {
				pairs = append(pairs, &commonpb.KeyValuePair{Key: key, Value: value})
			}
			userPairs := []*commonpb.KeyValuePair{{Key: SearchCacheBudgetRatioKey, Value: "0.05"}}
			pairs, err = UpdateDiskIndexBuildParams(&params, pairs, userPairs)
			require.NoError(t, err)
			input = funcutil.KeyValuePair2Map(pairs)
			assert.Equal(t, want, input)
			require.NoError(t, SetDiskIndexBuildParams(input, 4<<30))
			cacheRatio, err := strconv.ParseFloat(want[SearchCacheBudgetRatioKey], 64)
			require.NoError(t, err)
			cacheBudget, err := strconv.ParseFloat(input[SearchCacheBudgetKey], 64)
			require.NoError(t, err)
			assert.InDelta(t, 4*cacheRatio, cacheBudget, 1e-6)
			pqRatio, err := strconv.ParseFloat(want[PQCodeBudgetRatioKey], 64)
			require.NoError(t, err)
			pqBudget, err := strconv.ParseFloat(input[PQCodeBudgetKey], 64)
			require.NoError(t, err)
			assert.InDelta(t, 4*pqRatio, pqBudget, 1e-6)
			threadRatio, err := strconv.ParseFloat(want[NumBuildThreadRatioKey], 64)
			require.NoError(t, err)
			expectedThreads := int(float64(hardware.GetCPUNum()) * threadRatio)
			if expectedThreads < 1 {
				expectedThreads = 1
			} else if expectedThreads > MaxBuildThread {
				expectedThreads = MaxBuildThread
			}
			assert.Equal(t, strconv.Itoa(expectedThreads), input[NumBuildThreadKey])
			assert.Equal(t, want[MaxDegreeKey], input[MaxDegreeKey])
			assert.Equal(t, want[SearchListSizeKey], input[SearchListSizeKey])
		})
	}
	t.Run("missing values use legacy server settings", func(t *testing.T) {
		var params paramtable.ComponentParam
		params.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true)))
		require.NoError(t, params.Save(params.CommonCfg.PQCodeBudgetGBRatio.Key, "0.25"))
		require.NoError(t, params.Save("knowhere.DISKANN.build.pq_code_budget_gb_ratio", "0.125"))
		input := map[string]string{}
		require.NoError(t, FillDiskIndexParams(&params, input))
		_, err := params.KnowhereConfig.MergeIndexParams("DISKANN", paramtable.BuildStage, input)
		require.NoError(t, err)
		assert.Equal(t, "0.25", input[PQCodeBudgetRatioKey])
		assert.Equal(t, params.CommonCfg.MaxDegree.GetValue(), input[MaxDegreeKey])
	})
	t.Run("zero and empty values are present", func(t *testing.T) {
		var params paramtable.ComponentParam
		params.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true)))
		input := map[string]string{MaxDegreeKey: "", SearchListSizeKey: "0", PQCodeBudgetRatioKey: "0", NumBuildThreadRatioKey: "0.1", SearchCacheBudgetRatioKey: "0"}
		require.NoError(t, FillDiskIndexParams(&params, input))
		assert.Equal(t, "", input[MaxDegreeKey])
		assert.Equal(t, "0", input[SearchListSizeKey])
		pairs := []*commonpb.KeyValuePair{{Key: SearchCacheBudgetRatioKey, Value: "0"}}
		pairs, err := UpdateDiskIndexBuildParams(&params, pairs, pairs)
		require.NoError(t, err)
		assert.Equal(t, "0", GetIndexParams(pairs, SearchCacheBudgetRatioKey))
	})
}

func TestDiskIndexRejectsMalformedRatios(t *testing.T) {
	for _, key := range []string{PQCodeBudgetRatioKey, NumBuildThreadRatioKey, SearchCacheBudgetRatioKey} {
		for _, value := range []string{"true", "<nil>", "abc", "", "NaN", "nan", "+Inf", "-Inf", "Inf", "-0.1", "1e305"} {
			t.Run(key+"/"+value, func(t *testing.T) {
				var params paramtable.ComponentParam
				params.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true)))
				err := FillDiskIndexParams(&params, map[string]string{key: value, "quant_type": "RABITQ"})
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
				assert.Contains(t, err.Error(), key)
			})
		}
	}
	for _, value := range []string{"0", "65"} {
		t.Run("num_build_thread_ratio/"+value, func(t *testing.T) {
			var params paramtable.ComponentParam
			params.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true)))
			err := FillDiskIndexParams(&params, map[string]string{NumBuildThreadRatioKey: value, "quant_type": "RABITQ"})
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			assert.Contains(t, err.Error(), NumBuildThreadRatioKey)
		})
	}
}

func TestSetDiskIndexBuildParamsEdgeCases(t *testing.T) {
	small := map[string]string{PQCodeBudgetRatioKey: "0.125", NumBuildThreadRatioKey: "0.0001"}
	require.NoError(t, SetDiskIndexBuildParams(small, 4<<30))
	assert.Equal(t, "1", small[NumBuildThreadKey])

	large := map[string]string{PQCodeBudgetRatioKey: "0.125", NumBuildThreadRatioKey: strconv.Itoa(MaxBuildThreadRatio)}
	require.NoError(t, SetDiskIndexBuildParams(large, 4<<30))
	threads, err := strconv.Atoi(large[NumBuildThreadKey])
	require.NoError(t, err)
	assert.True(t, threads >= 1 && threads <= MaxBuildThread)

	for _, invalid := range []string{"0", "-1", "NaN", "+Inf", "65", "1e305"} {
		require.Error(t, SetDiskIndexBuildParams(map[string]string{PQCodeBudgetRatioKey: "0.125", NumBuildThreadRatioKey: invalid}, 4<<30))
	}
	require.Error(t, SetDiskIndexBuildParams(map[string]string{PQCodeBudgetRatioKey: "1e305", NumBuildThreadRatioKey: "1"}, 4<<30))

	for _, tc := range []struct {
		ratio, explicit string
		size            int64
		want            float64
	}{
		{"0", "0.25", 4 << 30, 0.25},
		{"0.125", "0.25", 4 << 30, 0.5},
		{"0.0001", "", 6000 * 128 * 4, float64(6000*128*4) * 0.0001 / (1 << 30)},
	} {
		p := map[string]string{PQCodeBudgetRatioKey: tc.ratio, NumBuildThreadRatioKey: "1.0", SearchCacheBudgetRatioKey: tc.ratio}
		if tc.explicit != "" {
			p[PQCodeBudgetKey] = tc.explicit
		}
		require.NoError(t, SetDiskIndexBuildParams(p, tc.size))
		got, err := strconv.ParseFloat(p[PQCodeBudgetKey], 64)
		require.NoError(t, err)
		assert.InDelta(t, tc.want, got, 1e-12)
	}
}

func TestUpdateDiskIndexBuildParamsPrecedenceAndCap(t *testing.T) {
	jsonParam := &commonpb.KeyValuePair{Key: common.ParamsKey, Value: `{"search_cache_budget_gb_ratio":0.2}`}
	topParam := &commonpb.KeyValuePair{Key: SearchCacheBudgetRatioKey, Value: "0.05"}
	for _, tc := range []struct {
		name      string
		serverCap string
		stored    []*commonpb.KeyValuePair
		user      []*commonpb.KeyValuePair
		want      string
	}{
		{"missing uses server default", "0.25", []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "DISKANN"}}, nil, "0.25"},
		{"small server default keeps precision and deduplicates", "0.0001", []*commonpb.KeyValuePair{{Key: SearchCacheBudgetRatioKey, Value: ""}, {Key: SearchCacheBudgetRatioKey, Value: ""}}, nil, "0.0001"},
		{"proxy-filled default refreshes", "0.25", []*commonpb.KeyValuePair{{Key: SearchCacheBudgetRatioKey, Value: "0.10"}}, []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "DISKANN"}}, "0.25"},
		{"explicit JSON within cap preserved", "0.25", []*commonpb.KeyValuePair{{Key: SearchCacheBudgetRatioKey, Value: "0.2"}}, []*commonpb.KeyValuePair{jsonParam}, "0.2"},
		{"explicit JSON above cap clamped", "0.05", []*commonpb.KeyValuePair{{Key: SearchCacheBudgetRatioKey, Value: "0.2"}}, []*commonpb.KeyValuePair{jsonParam}, "0.05"},
		{"explicit JSON clamped to zero server cap", "0", []*commonpb.KeyValuePair{{Key: SearchCacheBudgetRatioKey, Value: "0.2"}}, []*commonpb.KeyValuePair{jsonParam}, "0"},
		{"top-level KV wins over JSON (json first)", "0.25", nil, []*commonpb.KeyValuePair{jsonParam, topParam}, "0.05"},
		{"top-level KV wins over JSON (top first)", "0.25", nil, []*commonpb.KeyValuePair{topParam, jsonParam}, "0.05"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var params paramtable.ComponentParam
			params.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true)))
			require.NoError(t, params.Save(params.CommonCfg.SearchCacheBudgetGBRatio.Key, tc.serverCap))
			updated, err := UpdateDiskIndexBuildParams(&params, tc.stored, tc.user)
			require.NoError(t, err)
			count := 0
			for _, kv := range updated {
				if kv.GetKey() == SearchCacheBudgetRatioKey {
					count++
				}
			}
			assert.Equal(t, 1, count)
			assert.Equal(t, tc.want, GetIndexParams(updated, SearchCacheBudgetRatioKey))
		})
	}
}

func TestDiskIndexParams(t *testing.T) {
	t.Run("fill index params without auto index param", func(t *testing.T) {
		var params paramtable.ComponentParam
		params.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true)))

		indexParams := make(map[string]string)
		err := FillDiskIndexParams(&params, indexParams)
		assert.NoError(t, err)

		pqCodeBudgetGBRatio, err := strconv.ParseFloat(indexParams[PQCodeBudgetRatioKey], 64)
		assert.NoError(t, err)
		assert.Equal(t, 0.125, pqCodeBudgetGBRatio)

		buildNumThreadsRatio, err := strconv.ParseFloat(indexParams[NumBuildThreadRatioKey], 64)
		assert.NoError(t, err)
		assert.Equal(t, 1.0, buildNumThreadsRatio)

		searchCacheBudgetRatio, err := strconv.ParseFloat(indexParams[SearchCacheBudgetRatioKey], 64)
		assert.NoError(t, err)
		assert.Equal(t, 0.10, searchCacheBudgetRatio)
	})

	t.Run("fill index params with auto index", func(t *testing.T) {
		var params paramtable.ComponentParam
		params.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true)))
		params.Save(params.AutoIndexConfig.Enable.Key, "true")

		mapString := make(map[string]string)
		mapString[BuildRatioKey] = "{\"pq_code_budget_gb\": 0.125, \"num_threads\": 1}"
		mapString[PrepareRatioKey] = "{\"search_cache_budget_gb\": 0.225, \"num_threads\": 4}"

		str, err := json.Marshal(mapString)
		assert.NoError(t, err)
		params.Save(params.AutoIndexConfig.ExtraParams.Key, string(str))
		indexParams := make(map[string]string)
		indexParams["max_degree"] = "56"
		indexParams["search_list_size"] = "100"
		indexParams[common.IndexTypeKey] = "DISKANN"
		str, err = json.Marshal(indexParams)
		assert.NoError(t, err)
		params.Save(params.AutoIndexConfig.IndexParams.Key, string(str))

		indexParams = make(map[string]string)
		err = FillDiskIndexParams(&params, indexParams)
		assert.NoError(t, err)

		pqCodeBudgetGBRatio, err := strconv.ParseFloat(indexParams[PQCodeBudgetRatioKey], 64)
		assert.NoError(t, err)
		assert.Equal(t, 0.125, pqCodeBudgetGBRatio)

		buildNumThreadsRatio, err := strconv.ParseFloat(indexParams[NumBuildThreadRatioKey], 64)
		assert.NoError(t, err)
		assert.Equal(t, 1.0, buildNumThreadsRatio)
	})

	t.Run("fill index params with wrong auto index param", func(t *testing.T) {
		var params paramtable.ComponentParam
		params.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true)))
		params.Save(params.AutoIndexConfig.Enable.Key, "true")
		// ExtraParams wrong
		params.Save(params.AutoIndexConfig.ExtraParams.Key, "")
		indexParams := make(map[string]string)
		indexParams["max_degree"] = "56"
		indexParams["search_list_size"] = "100"
		indexParams[common.IndexTypeKey] = "DISKANN"
		str, err := json.Marshal(indexParams)
		assert.NoError(t, err)
		params.Save(params.AutoIndexConfig.IndexParams.Key, string(str))

		indexParams = make(map[string]string)
		err = FillDiskIndexParams(&params, indexParams)
		assert.Error(t, err)

		// IndexParams wrong
		mapString := make(map[string]string)
		mapString[BuildRatioKey] = "{\"pq_code_budget_gb\": 0.125, \"num_threads\": 1}"
		mapString[PrepareRatioKey] = "{\"search_cache_budget_gb\": 0.225, \"num_threads\": 4}"

		str, err = json.Marshal(mapString)
		assert.NoError(t, err)
		params.Save(params.AutoIndexConfig.ExtraParams.Key, string(str))

		indexParams = make(map[string]string)
		indexParams["max_degree"] = "56"
		indexParams["search_list"] = "100" // should be search_list_size
		indexParams[common.IndexTypeKey] = "DISKANN"
		str, err = json.Marshal(indexParams)
		assert.NoError(t, err)
		params.Save(params.AutoIndexConfig.IndexParams.Key, string(str))

		indexParams = make(map[string]string)
		err = FillDiskIndexParams(&params, indexParams)
		assert.Error(t, err)
	})

	t.Run("patch index build params", func(t *testing.T) {
		var params paramtable.ComponentParam
		params.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true)))

		indexParams := make([]*commonpb.KeyValuePair, 0, 3)

		indexParams = append(indexParams,
			&commonpb.KeyValuePair{
				Key:   PQCodeBudgetRatioKey,
				Value: "0.125",
			})

		indexParams = append(indexParams,
			&commonpb.KeyValuePair{
				Key:   NumBuildThreadRatioKey,
				Value: "1.0",
			})

		indexParams = append(indexParams,
			&commonpb.KeyValuePair{
				Key:   BeamWidthRatioKey,
				Value: "4.0",
			})

		indexParams, err := UpdateDiskIndexBuildParams(&params, indexParams, nil)
		assert.NoError(t, err)
		assert.True(t, len(indexParams) == 4)

		val := GetIndexParams(indexParams, SearchCacheBudgetRatioKey)
		cfgVal, cfgErr := strconv.ParseFloat(params.CommonCfg.SearchCacheBudgetGBRatio.GetValue(), 64)
		assert.NoError(t, cfgErr)
		iVal, iErr := strconv.ParseFloat(val, 64)
		assert.NoError(t, iErr)
		assert.Equal(t, cfgVal, iVal)

		params.Save(params.AutoIndexConfig.Enable.Key, "true")

		jsonStr := `
				{
					"build_ratio": "{\"pq_code_budget_gb\": 0.125, \"num_threads\": 1}",
					"prepare_ratio": "{\"search_cache_budget_gb\": 0.225, \"num_threads\": 8}",
					"beamwidth_ratio": "8.0"
				}
			`
		params.Save(params.AutoIndexConfig.ExtraParams.Key, jsonStr)

		autoParams := make([]*commonpb.KeyValuePair, 0, 3)

		autoParams = append(autoParams,
			&commonpb.KeyValuePair{
				Key:   PQCodeBudgetRatioKey,
				Value: "0.125",
			})

		autoParams = append(autoParams,
			&commonpb.KeyValuePair{
				Key:   NumBuildThreadRatioKey,
				Value: "1.0",
			})

		autoParams = append(autoParams,
			&commonpb.KeyValuePair{
				Key:   BeamWidthRatioKey,
				Value: "4.0",
			})

		autoParams, err = UpdateDiskIndexBuildParams(&params, autoParams, nil)
		assert.NoError(t, err)
		assert.True(t, len(autoParams) == 4)

		val = GetIndexParams(autoParams, SearchCacheBudgetRatioKey)
		iVal, iErr = strconv.ParseFloat(val, 64)
		assert.NoError(t, iErr)
		assert.Equal(t, 0.225, iVal)

		newJSONStr := `
				{
					"build_ratio": "{\"pq_code_budget_gb\": 0.125, \"num_threads\": 1}",
					"prepare_ratio": "{\"search_cache_budget_gb\": 0.325, \"num_threads\": 8}",
					"beamwidth_ratio": "8.0"
				}
			`
		params.Save(params.AutoIndexConfig.ExtraParams.Key, newJSONStr)
		autoParams, err = UpdateDiskIndexBuildParams(&params, autoParams, nil)

		assert.NoError(t, err)
		assert.True(t, len(autoParams) == 4)

		val = GetIndexParams(autoParams, SearchCacheBudgetRatioKey)
		iVal, iErr = strconv.ParseFloat(val, 64)
		assert.NoError(t, iErr)
		assert.Equal(t, 0.325, iVal)
	})

	t.Run("set disk index build params", func(t *testing.T) {
		indexParams := make(map[string]string)
		indexParams[PQCodeBudgetRatioKey] = "0.125"
		indexParams[NumBuildThreadRatioKey] = "1.0"

		indexParams[SearchCacheBudgetRatioKey] = "0.125"
		err := SetDiskIndexBuildParams(indexParams, 100)
		assert.NoError(t, err)

		_, ok := indexParams[SearchCacheBudgetKey]
		assert.True(t, ok)

		indexParams[SearchCacheBudgetRatioKey] = "aabb"
		err = SetDiskIndexBuildParams(indexParams, 100)
		assert.Error(t, err)

		delete(indexParams, SearchCacheBudgetRatioKey)
		delete(indexParams, SearchCacheBudgetKey)
		err = SetDiskIndexBuildParams(indexParams, 100)
		assert.NoError(t, err)

		_, ok = indexParams[PQCodeBudgetKey]
		assert.True(t, ok)
		_, ok = indexParams[BuildDramBudgetKey]
		assert.True(t, ok)
		_, ok = indexParams[NumBuildThreadKey]
		assert.True(t, ok)
		_, ok = indexParams[SearchCacheBudgetKey]
		assert.False(t, ok)
	})

	t.Run("set disk index load params without auto index param", func(t *testing.T) {
		var params paramtable.ComponentParam
		params.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true)))
		indexParams := make(map[string]string)

		err := SetDiskIndexLoadParams(&params, indexParams, 100)
		assert.Error(t, err)

		indexParams[common.DimKey] = "128"
		err = SetDiskIndexLoadParams(&params, indexParams, 100)
		assert.NoError(t, err)

		searchCacheBudget, ok := indexParams[SearchCacheBudgetKey]
		assert.True(t, ok)
		searchCacheBudgetRatio, err := strconv.ParseFloat(params.CommonCfg.SearchCacheBudgetGBRatio.GetValue(), 64)
		assert.NoError(t, err)
		assert.Equal(t, fmt.Sprintf("%f", float32(getRowDataSizeOfFloatVector(100, 128))*float32(searchCacheBudgetRatio)/(1<<30)), searchCacheBudget)

		numLoadThread, ok := indexParams[NumLoadThreadKey]
		assert.True(t, ok)
		numLoadThreadRatio, err := strconv.ParseFloat(params.CommonCfg.LoadNumThreadRatio.GetValue(), 64)
		assert.NoError(t, err)
		expectedNumLoadThread := int(float32(hardware.GetCPUNum()) * float32(numLoadThreadRatio))
		if expectedNumLoadThread > MaxLoadThread {
			expectedNumLoadThread = MaxLoadThread
		}
		assert.Equal(t, strconv.Itoa(expectedNumLoadThread), numLoadThread)

		beamWidth, ok := indexParams[BeamWidthKey]
		assert.True(t, ok)
		beamWidthRatio, err := strconv.ParseFloat(params.CommonCfg.BeamWidthRatio.GetValue(), 64)
		assert.NoError(t, err)
		expectedBeamWidth := int(float32(hardware.GetCPUNum()) * float32(beamWidthRatio))
		if expectedBeamWidth > MaxBeamWidth {
			expectedBeamWidth = MaxBeamWidth
		}
		assert.Equal(t, strconv.Itoa(expectedBeamWidth), beamWidth)

		params.Save(params.CommonCfg.SearchCacheBudgetGBRatio.Key, "w1")
		err = SetDiskIndexLoadParams(&params, indexParams, 100)
		assert.Error(t, err)

		params.Save(params.CommonCfg.SearchCacheBudgetGBRatio.Key, "0.1")
		params.Save(params.CommonCfg.LoadNumThreadRatio.Key, "w1")
		err = SetDiskIndexLoadParams(&params, indexParams, 100)
		assert.Error(t, err)

		params.Save(params.CommonCfg.LoadNumThreadRatio.Key, "8.0")
		params.Save(params.CommonCfg.BeamWidthRatio.Key, "w1")
		err = SetDiskIndexLoadParams(&params, indexParams, 100)
		assert.Error(t, err)
	})

	t.Run("set disk index load params with auto index param", func(t *testing.T) {
		var params paramtable.ComponentParam
		params.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true)))
		params.Save(params.AutoIndexConfig.Enable.Key, "true")
		mapString := make(map[string]string)
		mapString[BuildRatioKey] = "{\"pq_code_budget_gb\": 0.125, \"num_threads\": 1}"
		mapString[PrepareRatioKey] = "{\"search_cache_budget_gb\": 0.225, \"num_threads\": 4}"

		str, err := json.Marshal(mapString)
		assert.NoError(t, err)
		params.Save(params.AutoIndexConfig.ExtraParams.Key, string(str))
		extraParams, err := NewBigDataExtraParamsFromJSON(params.AutoIndexConfig.ExtraParams.GetValue())
		assert.NoError(t, err)

		indexParams := make(map[string]string)
		err = SetDiskIndexLoadParams(&params, indexParams, 100)
		assert.Error(t, err)

		indexParams[common.DimKey] = "128"
		err = SetDiskIndexLoadParams(&params, indexParams, 100)
		assert.NoError(t, err)

		searchCacheBudget, ok := indexParams[SearchCacheBudgetKey]
		assert.True(t, ok)
		assert.Equal(t, fmt.Sprintf("%f", float32(getRowDataSizeOfFloatVector(100, 128))*float32(extraParams.SearchCacheBudgetGBRatio)/(1<<30)), searchCacheBudget)

		numLoadThread, ok := indexParams[NumLoadThreadKey]
		assert.True(t, ok)
		expectedNumLoadThread := int(float32(hardware.GetCPUNum()) * float32(extraParams.LoadNumThreadRatio))
		if expectedNumLoadThread > MaxLoadThread {
			expectedNumLoadThread = MaxLoadThread
		}
		assert.Equal(t, strconv.Itoa(expectedNumLoadThread), numLoadThread)

		beamWidth, ok := indexParams[BeamWidthKey]
		assert.True(t, ok)
		expectedBeamWidth := int(float32(hardware.GetCPUNum()) * float32(extraParams.BeamWidthRatio))
		if expectedBeamWidth > MaxBeamWidth {
			expectedBeamWidth = MaxBeamWidth
		}
		assert.Equal(t, strconv.Itoa(expectedBeamWidth), beamWidth)
	})

	t.Run("set disk index load params with wrong autoindex param", func(t *testing.T) {
		var params paramtable.ComponentParam
		params.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true)))
		params.Save(params.AutoIndexConfig.Enable.Key, "true")
		// ExtraParams wrong
		params.Save(params.AutoIndexConfig.ExtraParams.Key, "")
		indexParams := make(map[string]string)
		indexParams["max_degree"] = "56"
		indexParams["search_list_size"] = "100"
		indexParams[common.IndexTypeKey] = "DISKANN"
		str, err := json.Marshal(indexParams)
		assert.NoError(t, err)
		params.Save(params.AutoIndexConfig.IndexParams.Key, string(str))
		indexParams[common.DimKey] = "128"

		err = SetDiskIndexLoadParams(&params, indexParams, 100)
		assert.Error(t, err)

		indexParams = make(map[string]string)
		err = SetDiskIndexLoadParams(&params, indexParams, 100)
		assert.Error(t, err)

		// IndexParams wrong
		mapString := make(map[string]string)
		mapString[BuildRatioKey] = "{\"pq_code_budget_gb\": 0.125, \"num_threads\": 1}"
		mapString[PrepareRatioKey] = "{\"search_cache_budget_gb\": 0.225, \"num_threads\": 4}"

		str, err = json.Marshal(mapString)
		assert.NoError(t, err)
		params.Save(params.AutoIndexConfig.ExtraParams.Key, string(str))

		indexParams = make(map[string]string)
		indexParams["max_degree"] = "56"
		indexParams["search_list"] = "100" // should be search_list_size
		indexParams[common.IndexTypeKey] = "DISKANN"
		str, err = json.Marshal(indexParams)
		assert.NoError(t, err)
		params.Save(params.AutoIndexConfig.IndexParams.Key, string(str))

		indexParams = make(map[string]string)
		err = SetDiskIndexLoadParams(&params, indexParams, 100)
		assert.Error(t, err)
	})
}

func TestBigDataIndex_parse(t *testing.T) {
	t.Run("parse normal", func(t *testing.T) {
		mapString := make(map[string]string)
		mapString[BuildRatioKey] = "{\"pq_code_budget_gb\": 0.125, \"num_threads\": 1}"
		mapString[PrepareRatioKey] = "{\"search_cache_budget_gb\": 0.225, \"num_threads\": 8}"
		extraParams, err := NewBigDataExtraParamsFromMap(mapString)
		assert.NoError(t, err)
		assert.Equal(t, 1.0, extraParams.BuildNumThreadsRatio)
		assert.Equal(t, 8.0, extraParams.LoadNumThreadRatio)
		assert.Equal(t, 0.125, extraParams.PQCodeBudgetGBRatio)
		assert.Equal(t, 0.225, extraParams.SearchCacheBudgetGBRatio)

		mapString = make(map[string]string)
		mapString[BuildRatioKey] = "{\"pq_code_budget_gb\": 0.125, \"num_threads\": 1, \"search_cache_budget_gb\": 0.20}"
		mapString[PrepareRatioKey] = "{\"num_threads\": 8}"
		extraParams, err = NewBigDataExtraParamsFromMap(mapString)
		assert.NoError(t, err)
		assert.Equal(t, 1.0, extraParams.BuildNumThreadsRatio)
		assert.Equal(t, 8.0, extraParams.LoadNumThreadRatio)
		assert.Equal(t, 0.125, extraParams.PQCodeBudgetGBRatio)
		assert.Equal(t, 0.20, extraParams.SearchCacheBudgetGBRatio)
	})

	t.Run("parse with build_ratio partial or wrong", func(t *testing.T) {
		mapString := make(map[string]string)
		mapString[BuildRatioKey] = "{\"pq_code_budget_gb\": 0.15}"
		mapString[PrepareRatioKey] = "{\"search_cache_budget_gb\": 0.225, \"num_threads\": 8}"
		extraParams, err := NewBigDataExtraParamsFromMap(mapString)
		assert.NoError(t, err)
		assert.Equal(t, 1.0, extraParams.BuildNumThreadsRatio)
		assert.Equal(t, 8.0, extraParams.LoadNumThreadRatio)
		assert.Equal(t, 0.15, extraParams.PQCodeBudgetGBRatio)
		assert.Equal(t, 0.225, extraParams.SearchCacheBudgetGBRatio)

		mapString = make(map[string]string)
		mapString[BuildRatioKey] = "{\"num_threads\": 2}"
		mapString[PrepareRatioKey] = "{\"search_cache_budget_gb\": 0.225, \"num_threads\": 8}"
		extraParams, err = NewBigDataExtraParamsFromMap(mapString)
		assert.NoError(t, err)
		assert.Equal(t, 2.0, extraParams.BuildNumThreadsRatio)
		assert.Equal(t, 8.0, extraParams.LoadNumThreadRatio)
		assert.Equal(t, 0.125, extraParams.PQCodeBudgetGBRatio)
		assert.Equal(t, 0.225, extraParams.SearchCacheBudgetGBRatio)

		mapString = make(map[string]string)
		mapString[BuildRatioKey] = "{\"num_threads\": 2"
		mapString[PrepareRatioKey] = "{\"search_cache_budget_gb\": 0.225, \"num_threads\": 8}"
		_, err = NewBigDataExtraParamsFromMap(mapString)
		assert.Error(t, err)

		mapString = make(map[string]string)
		mapString[BuildRatioKey] = "{\"pq_code_budget_gb\": 0.125, \"num_threads\": 1}"
		mapString[PrepareRatioKey] = "{\"num_threads\": 8}"
		extraParams, err = NewBigDataExtraParamsFromMap(mapString)
		assert.NoError(t, err)
		assert.Equal(t, 0.10, extraParams.SearchCacheBudgetGBRatio)
	})

	t.Run("parse with prepare_ratio partial or wrong", func(t *testing.T) {
		mapString := make(map[string]string)
		mapString[BuildRatioKey] = "{\"pq_code_budget_gb\": 0.125, \"num_threads\": 1}"
		mapString[PrepareRatioKey] = "{\"search_cache_budget_gb\": 0.25}"
		extraParams, err := NewBigDataExtraParamsFromMap(mapString)
		assert.NoError(t, err)
		assert.Equal(t, 1.0, extraParams.BuildNumThreadsRatio)
		assert.Equal(t, 8.0, extraParams.LoadNumThreadRatio)
		assert.Equal(t, 0.125, extraParams.PQCodeBudgetGBRatio)
		assert.Equal(t, 0.25, extraParams.SearchCacheBudgetGBRatio)

		mapString = make(map[string]string)
		mapString[BuildRatioKey] = "{\"pq_code_budget_gb\": 0.125, \"num_threads\": 1}"
		mapString[PrepareRatioKey] = "{\"num_threads\": 4}"
		extraParams, err = NewBigDataExtraParamsFromMap(mapString)
		assert.NoError(t, err)
		assert.Equal(t, 1.0, extraParams.BuildNumThreadsRatio)
		assert.Equal(t, 4.0, extraParams.LoadNumThreadRatio)
		assert.Equal(t, 0.125, extraParams.PQCodeBudgetGBRatio)
		assert.Equal(t, 0.10, extraParams.SearchCacheBudgetGBRatio)

		mapString = make(map[string]string)
		mapString[BuildRatioKey] = "{\"pq_code_budget_gb\": 0.125, \"num_threads\": 1}"
		mapString[PrepareRatioKey] = "{\"search_cache_budget_gb\": 0.225"
		_, err = NewBigDataExtraParamsFromMap(mapString)
		assert.Error(t, err)
	})

	t.Run("parse with beamwidth wrong", func(t *testing.T) {
		mapString := make(map[string]string)
		mapString[BeamWidthRatioKey] = "aa"
		extraParams, err := NewBigDataExtraParamsFromMap(mapString)
		assert.NoError(t, err)
		assert.Equal(t, 1.0, extraParams.BuildNumThreadsRatio)
		assert.Equal(t, 8.0, extraParams.LoadNumThreadRatio)
		assert.Equal(t, 0.125, extraParams.PQCodeBudgetGBRatio)
		assert.Equal(t, 0.10, extraParams.SearchCacheBudgetGBRatio)
	})

	t.Run("parse with partial", func(t *testing.T) {
		mapString := make(map[string]string)
		mapString[PrepareRatioKey] = "{\"search_cache_budget_gb\": 0.225, \"num_threads\": 8}"
		extraParams, err := NewBigDataExtraParamsFromMap(mapString)
		assert.NoError(t, err)
		assert.Equal(t, 1.0, extraParams.BuildNumThreadsRatio)
		assert.Equal(t, 8.0, extraParams.LoadNumThreadRatio)
		assert.Equal(t, 0.125, extraParams.PQCodeBudgetGBRatio)
		assert.Equal(t, 0.225, extraParams.SearchCacheBudgetGBRatio)
	})

	t.Run("parse with empty", func(t *testing.T) {
		mapString := make(map[string]string)
		extraParams, err := NewBigDataExtraParamsFromMap(mapString)
		assert.NoError(t, err)
		assert.Equal(t, 1.0, extraParams.BuildNumThreadsRatio)
		assert.Equal(t, 8.0, extraParams.LoadNumThreadRatio)
		assert.Equal(t, 0.125, extraParams.PQCodeBudgetGBRatio)
		assert.Equal(t, 0.10, extraParams.SearchCacheBudgetGBRatio)
	})

	t.Run("parse with nil", func(t *testing.T) {
		extraParams, err := NewBigDataExtraParamsFromMap(nil)
		assert.NoError(t, err)
		assert.Equal(t, 1.0, extraParams.BuildNumThreadsRatio)
		assert.Equal(t, 8.0, extraParams.LoadNumThreadRatio)
		assert.Equal(t, 0.125, extraParams.PQCodeBudgetGBRatio)
		assert.Equal(t, 0.10, extraParams.SearchCacheBudgetGBRatio)
	})

	t.Run("new from json normal", func(t *testing.T) {
		jsonStr := `
				{
					"build_ratio": "{\"pq_code_budget_gb\": 0.125, \"num_threads\": 1}",
					"prepare_ratio": "{\"search_cache_budget_gb\": 0.225, \"num_threads\": 8}",
					"beamwidth_ratio": "8.0"
				}
			`
		extraParams, err := NewBigDataExtraParamsFromJSON(jsonStr)
		assert.NoError(t, err)
		assert.Equal(t, 1.0, extraParams.BuildNumThreadsRatio)
		assert.Equal(t, 8.0, extraParams.LoadNumThreadRatio)
		assert.Equal(t, 0.125, extraParams.PQCodeBudgetGBRatio)
		assert.Equal(t, 0.225, extraParams.SearchCacheBudgetGBRatio)
		assert.Equal(t, 8.0, extraParams.BeamWidthRatio)
	})

	t.Run("new from json partial", func(t *testing.T) {
		jsonStr := `
				{
					"build_ratio": "{\"pq_code_budget_gb\": 0.125, \"num_threads\": 1}"
				}
			`
		extraParams, err := NewBigDataExtraParamsFromJSON(jsonStr)
		assert.NoError(t, err)
		assert.Equal(t, 1.0, extraParams.BuildNumThreadsRatio)
		assert.Equal(t, 8.0, extraParams.LoadNumThreadRatio)
		assert.Equal(t, 0.125, extraParams.PQCodeBudgetGBRatio)
		assert.Equal(t, 0.10, extraParams.SearchCacheBudgetGBRatio)
		assert.Equal(t, 4.0, extraParams.BeamWidthRatio)
	})

	t.Run("new from json empty", func(t *testing.T) {
		jsonStr := `
				{
				}
			`
		extraParams, err := NewBigDataExtraParamsFromJSON(jsonStr)
		assert.NoError(t, err)
		assert.Equal(t, 1.0, extraParams.BuildNumThreadsRatio)
		assert.Equal(t, 8.0, extraParams.LoadNumThreadRatio)
		assert.Equal(t, 0.125, extraParams.PQCodeBudgetGBRatio)
		assert.Equal(t, 0.10, extraParams.SearchCacheBudgetGBRatio)
		assert.Equal(t, 4.0, extraParams.BeamWidthRatio)
	})

	t.Run("new from json invalid1", func(t *testing.T) {
		jsonStr := `
				{	x
				}
			`
		_, err := NewBigDataExtraParamsFromJSON(jsonStr)
		assert.Error(t, err)
	})

	t.Run("new from json invalid1", func(t *testing.T) {
		jsonStr := `
				""
			`
		_, err := NewBigDataExtraParamsFromJSON(jsonStr)
		assert.Error(t, err)
	})
}

func TestAppendPrepareInfo_parse(t *testing.T) {
	t.Run("parse load info", func(t *testing.T) {
		var params paramtable.ComponentParam
		params.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true)))
		params.Save(params.AutoIndexConfig.Enable.Key, "true")
		mapString := make(map[string]string)
		mapString["key1"] = "value1"
		str, err := json.Marshal(mapString)
		assert.NoError(t, err)
		params.Save(params.AutoIndexConfig.PrepareParams.Key, string(str))

		mapString2 := make(map[string]string)
		mapString2["key2"] = "value2"
		str2, err2 := json.Marshal(mapString2)
		assert.NoError(t, err2)
		params.Save(params.AutoIndexConfig.LoadAdaptParams.Key, string(str2))

		resultMapString := make(map[string]string)
		err = AppendPrepareLoadParams(&params, resultMapString)
		assert.NoError(t, err)
		assert.Equal(t, resultMapString["key1"], "value1")
		assert.Equal(t, resultMapString["key2"], "value2")

		params.Save(params.KnowhereConfig.Enable.Key, "true")
		params.Save(params.KnowhereConfig.IndexParam.KeyPrefix+"GPU_CAGRA.load.adapt_for_cpu", "true")
		indexParams := map[string]string{
			"index_type":       "GPU_CAGRA",
			"nn_descent_niter": "20",
			"build_algo":       "NN_DESCENT",
		}

		err = AppendPrepareLoadParams(&params, indexParams)
		assert.NoError(t, err)
		assert.Equal(t, indexParams["nn_descent_niter"], "20")
		assert.Equal(t, indexParams["build_algo"], "NN_DESCENT")
		assert.Equal(t, indexParams["adapt_for_cpu"], "true")
	})
}

func TestIsJSONFlatIndex(t *testing.T) {
	for _, cast := range []string{"JSON", "json", "23"} {
		assert.True(t, IsJSONFlatIndex(schemapb.DataType_JSON, []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: cast}}))
	}
	for _, cast := range []string{"", "VARCHAR", "DOUBLE", "ARRAY_JSON"} {
		assert.False(t, IsJSONFlatIndex(schemapb.DataType_JSON, []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: cast}}))
	}
	assert.False(t, IsJSONFlatIndex(schemapb.DataType_JSON, []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "FLAT"}}))
}

func TestIsJSONFlatIndexIgnoresScalarJSONExtras(t *testing.T) {
	params := []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "INVERTED"}, {Key: common.JSONCastTypeKey, Value: "JSON"}, {Key: common.JSONPathKey, Value: ""}}
	for _, dataType := range []schemapb.DataType{schemapb.DataType_Int64, schemapb.DataType_VarChar, schemapb.DataType_FloatVector, schemapb.DataType_None} {
		assert.False(t, IsJSONFlatIndex(dataType, params))
	}
	assert.True(t, IsJSONFlatIndex(schemapb.DataType_JSON, params))
}

func TestAppendPrepareLoadParamsOverride(t *testing.T) {
	for _, index := range []struct {
		name string
		key  string
	}{
		{name: "GPU_CAGRA", key: "adapt_for_cpu"},
		{name: "GPU_CUVS_CAGRA", key: "adapt_for_cpu"},
		{name: "HNSW", key: "mmap.enabled"},
	} {
		for _, test := range []struct {
			name     string
			stored   string
			load     string
			expected string
		}{
			{name: "enable at load", stored: "false", load: "true", expected: "true"},
			{name: "disable at load", stored: "true", load: "false", expected: "false"},
			{name: "keep enabled", stored: "true", load: "true", expected: "true"},
			{name: "keep disabled", stored: "false", load: "false", expected: "false"},
			{name: "add load option", load: "true", expected: "true"},
			{name: "no load override", stored: "true", expected: "true"},
			{name: "no option"},
		} {
			t.Run(index.name+"/"+test.name, func(t *testing.T) {
				var params paramtable.ComponentParam
				params.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true)))
				params.Save(params.AutoIndexConfig.Enable.Key, "false")
				loadKey := params.KnowhereConfig.IndexParam.KeyPrefix + index.name + ".load." + index.key
				params.Remove(loadKey)
				if test.load != "" {
					params.Save(loadKey, test.load)
				}
				indexParams := map[string]string{common.IndexTypeKey: index.name, "dim": "32"}
				if test.stored != "" {
					indexParams[index.key] = test.stored
				}
				assert.NoError(t, AppendPrepareLoadParams(&params, indexParams))
				assert.Equal(t, test.expected, indexParams[index.key])
				assert.Equal(t, "32", indexParams["dim"])
				// Resource estimation and actual loading may prepare the same params again.
				assert.NoError(t, AppendPrepareLoadParams(&params, indexParams))
				assert.Equal(t, test.expected, indexParams[index.key])
			})
		}
	}
}

func TestAppendPrepareLoadParamsCloudPrecedence(t *testing.T) {
	t.Run("auto index load configuration", func(t *testing.T) {
		var params paramtable.ComponentParam
		params.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true)))
		params.Save(params.AutoIndexConfig.Enable.Key, "true")
		params.Save(params.KnowhereConfig.IndexParam.KeyPrefix+"GPU_CAGRA.load.adapt_for_cpu", "true")
		for _, test := range []struct {
			name     string
			prepare  string
			load     string
			expected string
		}{
			{name: "load overrides prepare and Knowhere", prepare: `{"adapt_for_cpu":"true"}`, load: `{"adapt_for_cpu":"false"}`, expected: "false"},
			{name: "prepare overrides Knowhere", prepare: `{"adapt_for_cpu":"false"}`, load: `{}`, expected: "false"},
			{name: "cloud enables CPU load", prepare: `{}`, load: `{"adapt_for_cpu":"true"}`, expected: "true"},
			{name: "Knowhere fallback", prepare: `{}`, load: `{}`, expected: "true"},
		} {
			t.Run(test.name, func(t *testing.T) {
				params.Save(params.AutoIndexConfig.PrepareParams.Key, test.prepare)
				params.Save(params.AutoIndexConfig.LoadAdaptParams.Key, test.load)
				for _, build := range []string{"false", "true"} {
					indexParams := map[string]string{common.IndexTypeKey: "GPU_CAGRA", "adapt_for_cpu": build}
					expected := test.expected
					assert.NoError(t, AppendPrepareLoadParams(&params, indexParams))
					assert.Equal(t, expected, indexParams["adapt_for_cpu"])
					assert.NoError(t, AppendPrepareLoadParams(&params, indexParams))
					assert.Equal(t, expected, indexParams["adapt_for_cpu"])
				}
			})
		}
	})

	t.Run("load settings override stored parameters", func(t *testing.T) {
		var params paramtable.ComponentParam
		params.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true)))
		params.Save(params.AutoIndexConfig.Enable.Key, "true")
		params.Save(params.AutoIndexConfig.PrepareParams.Key, `{"cloud_key":"prepare"}`)
		params.Save(params.AutoIndexConfig.LoadAdaptParams.Key, `{"cloud_key":"load"}`)
		prefix := params.KnowhereConfig.IndexParam.KeyPrefix + "HNSW.load."
		params.Save(prefix+"cloud_key", "default")
		params.Save(prefix+"explicit_key", "default")
		params.Save(prefix+"missing_key", "default")
		indexParams := map[string]string{
			common.IndexTypeKey: "HNSW",
			"cloud_key":         "index",
			"explicit_key":      "index",
		}
		assert.NoError(t, AppendPrepareLoadParams(&params, indexParams))
		assert.Equal(t, "load", indexParams["cloud_key"])
		assert.Equal(t, "default", indexParams["explicit_key"])
		assert.Equal(t, "default", indexParams["missing_key"])
	})
}
