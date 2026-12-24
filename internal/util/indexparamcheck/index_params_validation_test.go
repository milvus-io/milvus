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

package indexparamcheck

import (
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestValidateIndexParams(t *testing.T) {
	t.Run("valid", func(t *testing.T) {
		index := &model.Index{
			IndexParams: []*commonpb.KeyValuePair{
				{
					Key:   common.IndexTypeKey,
					Value: AutoIndex,
				},
				{
					Key:   common.MmapEnabledKey,
					Value: "true",
				},
			},
		}
		err := ValidateIndexParams(index, true)
		assert.NoError(t, err)
	})

	t.Run("vector autoindex rejects visible=false", func(t *testing.T) {
		index := &model.Index{
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: AutoIndex},
				{Key: common.IndexVisibleKey, Value: "false"},
			},
		}
		err := ValidateIndexParams(index, true)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("invalid index param", func(t *testing.T) {
		index := &model.Index{
			IndexParams: []*commonpb.KeyValuePair{
				{
					Key:   common.IndexTypeKey,
					Value: AutoIndex,
				},
				{
					Key:   common.MmapEnabledKey,
					Value: "h",
				},
			},
		}
		err := ValidateIndexParams(index, true)
		assert.Error(t, err)
	})

	t.Run("invalid index user param", func(t *testing.T) {
		index := &model.Index{
			IndexParams: []*commonpb.KeyValuePair{
				{
					Key:   common.IndexTypeKey,
					Value: AutoIndex,
				},
			},
			UserIndexParams: []*commonpb.KeyValuePair{
				{
					Key:   common.MmapEnabledKey,
					Value: "h",
				},
			},
		}
		err := ValidateIndexParams(index, true)
		assert.Error(t, err)
	})

	t.Run("duplicated_index_params", func(t *testing.T) {
		index := &model.Index{
			IndexParams: []*commonpb.KeyValuePair{
				{
					Key:   common.IndexTypeKey,
					Value: AutoIndex,
				},
				{
					Key:   common.IndexTypeKey,
					Value: AutoIndex,
				},
			},
		}
		err := ValidateIndexParams(index, true)
		assert.Error(t, err)
	})

	t.Run("duplicated_user_index_params", func(t *testing.T) {
		index := &model.Index{
			UserIndexParams: []*commonpb.KeyValuePair{
				{
					Key:   common.IndexTypeKey,
					Value: AutoIndex,
				},
				{
					Key:   common.IndexTypeKey,
					Value: AutoIndex,
				},
			},
		}
		err := ValidateIndexParams(index, true)
		assert.Error(t, err)
	})

	t.Run("duplicated_type_params", func(t *testing.T) {
		index := &model.Index{
			TypeParams: []*commonpb.KeyValuePair{
				{
					Key:   common.IndexTypeKey,
					Value: AutoIndex,
				},
				{
					Key:   common.IndexTypeKey,
					Value: AutoIndex,
				},
			},
		}
		err := ValidateIndexParams(index, true)
		assert.Error(t, err)
	})

	t.Run("kv_unique_validation", func(t *testing.T) {
		// Valid KV with unique=true (flat UserIndexParams or JSON params or empty UserIndexParams).
		for _, userParams := range [][]*commonpb.KeyValuePair{
			nil,
			{{Key: common.IndexTypeKey, Value: IndexKV}, {Key: common.IndexUniqueKey, Value: "true"}},
			{{Key: common.IndexTypeKey, Value: IndexKV}, {Key: common.ParamsKey, Value: `{"unique": true}`}},
		} {
			idx := &model.Index{
				IndexParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: IndexKV},
					{Key: common.IndexUniqueKey, Value: "true"},
				},
				UserIndexParams: userParams,
			}
			assert.NoError(t, ValidateIndexParams(idx, false))
		}

		// KV missing unique in IndexParams.
		assert.ErrorIs(t, ValidateIndexParams(&model.Index{
			IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: IndexKV}},
		}, false), merr.ErrParameterInvalid)

		// KV with unique=false in IndexParams.
		assert.ErrorIs(t, ValidateIndexParams(&model.Index{
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: IndexKV},
				{Key: common.IndexUniqueKey, Value: "false"},
			},
		}, false), merr.ErrParameterInvalid)

		// KV with invalid unique in UserIndexParams (flat and JSON).
		assert.ErrorIs(t, ValidateIndexParams(&model.Index{
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: IndexKV},
				{Key: common.IndexUniqueKey, Value: "true"},
			},
			UserIndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: IndexKV},
				{Key: common.IndexUniqueKey, Value: "false"},
			},
		}, false), merr.ErrParameterInvalid)

		assert.ErrorIs(t, ValidateIndexParams(&model.Index{
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: IndexKV},
				{Key: common.IndexUniqueKey, Value: "true"},
			},
			UserIndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: IndexKV},
				{Key: common.ParamsKey, Value: `{"unique": false}`},
			},
		}, false), merr.ErrParameterInvalid)

		// Contradictory UserIndexParams with both flat unique=true and nested params unique=false.
		assert.ErrorIs(t, ValidateIndexParams(&model.Index{
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: IndexKV},
				{Key: common.IndexUniqueKey, Value: "true"},
			},
			UserIndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: IndexKV},
				{Key: common.ParamsKey, Value: `{"unique": false}`},
				{Key: common.IndexUniqueKey, Value: "true"},
			},
		}, false), merr.ErrParameterInvalid)

		// Non-KV with unique=true in IndexParams or UserIndexParams.
		assert.ErrorIs(t, ValidateIndexParams(&model.Index{
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: IndexINVERTED},
				{Key: common.IndexUniqueKey, Value: "true"},
			},
		}, false), merr.ErrParameterInvalid)

		assert.ErrorIs(t, ValidateIndexParams(&model.Index{
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: IndexINVERTED},
			},
			UserIndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: IndexINVERTED},
				{Key: common.ParamsKey, Value: `{"unique": true}`},
			},
		}, false), merr.ErrParameterInvalid)
	})
}

func TestExpandSortBlockParams(t *testing.T) {
	for _, tc := range []struct {
		input, key, expected string
		valid                bool
	}{
		{`{"sort_block_bytes":2097152}`, SortBlockBytesKey, "2097152", true},
		{`{"sort_block_bytes":"2097152"}`, SortBlockBytesKey, "2097152", true},
		{`{"sort_block_bytes":8388608}`, SortBlockBytesKey, "8388608", true},
		{`{"sort_block_rows":1000000}`, SortBlockRowsKey, "1000000", true},
		{`{"sort_block_rows":2147483647}`, SortBlockRowsKey, "2147483647", true},
		{`{"sort_block_rows":2147483648}`, SortBlockRowsKey, "2147483648", false},
		{`{"sort_block_bytes":65536.000000000001}`, SortBlockBytesKey, "65536.000000000001", false},
		{`{"sort_block_rows":1e4}`, SortBlockRowsKey, "1e4", false},
	} {
		t.Run(tc.input, func(t *testing.T) {
			params, err := ExpandIndexParams([]*commonpb.KeyValuePair{
				{Key: common.ParamsKey, Value: tc.input},
				{Key: common.BitmapCardinalityLimitKey, Value: "100"},
			})
			assert.NoError(t, err)
			assert.Equal(t, tc.expected, params[tc.key])
			for _, checker := range []IndexChecker{newSTLSORTChecker(), newHYBRIDChecker()} {
				err := checker.CheckTrain(schemapb.DataType_Int64, schemapb.DataType_None, params)
				if tc.valid {
					assert.NoError(t, err)
				} else {
					assert.Error(t, err)
				}
			}
		})
	}
}

func TestExpandIndexParams(t *testing.T) {
	t.Run("flat_and_json_params", func(t *testing.T) {
		params, err := ExpandIndexParams([]*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "SPARSE_INVERTED_INDEX"},
			{Key: common.MetricTypeKey, Value: "BM25"},
			{Key: common.ParamsKey, Value: `{"bm25_k1": "1.2", "bm25_b": "0.75"}`},
		})
		assert.NoError(t, err)
		assert.Equal(t, "SPARSE_INVERTED_INDEX", params[common.IndexTypeKey])
		assert.Equal(t, "BM25", params[common.MetricTypeKey])
		assert.Equal(t, "1.2", params["bm25_k1"])
		assert.Equal(t, "0.75", params["bm25_b"])
	})

	t.Run("duplicated_key_rejected", func(t *testing.T) {
		_, err := ExpandIndexParams([]*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "SPARSE_INVERTED_INDEX"},
			{Key: common.IndexTypeKey, Value: "SPARSE_WAND"},
		})
		assert.Error(t, err)
	})

	t.Run("invalid_json_rejected", func(t *testing.T) {
		_, err := ExpandIndexParams([]*commonpb.KeyValuePair{
			{Key: common.ParamsKey, Value: `{not-json`},
		})
		assert.Error(t, err)
	})

	t.Run("top_level_precedence_over_nested_params_regardless_of_order", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			kvs  []*commonpb.KeyValuePair
		}{
			{
				name: "params_before_top_level",
				kvs: []*commonpb.KeyValuePair{
					{Key: common.ParamsKey, Value: `{"visible": true, "mmap.enabled": true}`},
					{Key: common.IndexVisibleKey, Value: "false"},
				},
			},
			{
				name: "top_level_before_params",
				kvs: []*commonpb.KeyValuePair{
					{Key: common.IndexVisibleKey, Value: "false"},
					{Key: common.ParamsKey, Value: `{"visible": true, "mmap.enabled": true}`},
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				params, err := ExpandIndexParams(tc.kvs)
				assert.NoError(t, err)
				assert.Equal(t, "false", params[common.IndexVisibleKey])
				assert.Equal(t, "true", params[common.MmapEnabledKey])
			})
		}
	})
}

func TestValidateVisibleIndexParamsCanonicalization(t *testing.T) {
	for _, tc := range []struct {
		raw      string
		expected string
	}{
		{raw: "True", expected: "true"},
		{raw: "False", expected: "false"},
		{raw: "1", expected: "true"},
		{raw: "0", expected: "false"},
	} {
		params := map[string]string{common.IndexVisibleKey: tc.raw}
		assert.NoError(t, ValidateVisibleIndexParams(false, params))
		assert.Equal(t, tc.expected, params[common.IndexVisibleKey])
	}

	assert.Error(t, ValidateVisibleIndexParams(true, map[string]string{common.IndexVisibleKey: "False"}))
	assert.Error(t, ValidateVisibleIndexParams(false, map[string]string{common.IndexVisibleKey: "not_a_bool"}))
}

func TestValidateFieldIndexParamsMinHashBand(t *testing.T) {
	paramtable.Init()
	field := &schemapb.FieldSchema{
		DataType:         schemapb.DataType_BinaryVector,
		IsFunctionOutput: true,
		TypeParams:       []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "512"}},
	}
	for _, tc := range []struct {
		band    string
		wantErr string
	}{
		{"1", ""},
		{"6", ""},
		{"16", ""},
		{"0", "positive integer"},
		{"-1", "positive integer"},
		{"", "positive integer"},
		{"1.5", "positive integer"},
		{"bad", "positive integer"},
		{"2147483648", "positive integer"},
		{"17", "num_hashes (16)"},
		{"26", "num_hashes (16)"},
	} {
		t.Run("band="+tc.band, func(t *testing.T) {
			params := map[string]string{
				common.IndexTypeKey:  "MINHASH_LSH",
				common.MetricTypeKey: metric.MHJACCARD,
				"mh_lsh_band":        tc.band,
			}
			err := ValidateFieldIndexParams(field, params)
			if tc.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			assert.ErrorIs(t, err, merr.ErrParameterInvalid)
			assert.ErrorContains(t, err, "mh_lsh_band")
			assert.ErrorContains(t, err, tc.wantErr)
		})
	}

	t.Run("omitted band keeps the index default", func(t *testing.T) {
		params := map[string]string{common.IndexTypeKey: "MINHASH_LSH", common.MetricTypeKey: metric.MHJACCARD}
		assert.NoError(t, ValidateFieldIndexParams(field, params))
		assert.NotContains(t, params, "mh_lsh_band")
	})

	t.Run("nested JSON band is not rounded to an integer", func(t *testing.T) {
		params, err := ExpandIndexParams([]*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "MINHASH_LSH"},
			{Key: common.MetricTypeKey, Value: metric.MHJACCARD},
			{Key: common.ParamsKey, Value: `{"mh_lsh_band":1.0000000000000001}`},
		})
		assert.NoError(t, err)
		assert.ErrorContains(t, ValidateFieldIndexParams(field, params), "mh_lsh_band must be a positive integer")
	})

	t.Run("raw binary signatures may use narrower hashes", func(t *testing.T) {
		raw := &schemapb.FieldSchema{DataType: schemapb.DataType_BinaryVector, TypeParams: field.TypeParams}
		params := map[string]string{
			common.IndexTypeKey: "MINHASH_LSH", common.MetricTypeKey: metric.MHJACCARD,
			"mh_lsh_band": "32", "mh_element_bit_width": "8",
		}
		assert.NoError(t, ValidateFieldIndexParams(raw, params))
	})
}

func TestResolveAutoIndexParams(t *testing.T) {
	autoIndexConfig := map[string]string{
		common.IndexTypeKey:  "HNSW",
		common.MetricTypeKey: "IP",
		"M":                  "30",
	}

	t.Run("use defaults", func(t *testing.T) {
		resolvedAutoIndexParams, resolvedUserParams, metricSpecified, err :=
			ResolveAutoIndexParams(map[string]string{}, autoIndexConfig)
		assert.NoError(t, err)
		assert.False(t, metricSpecified)
		assert.Equal(t, autoIndexConfig, resolvedAutoIndexParams)
		assert.ElementsMatch(t, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.AutoIndexName},
			{Key: common.MetricTypeKey, Value: "IP"},
		}, resolvedUserParams)
	})

	t.Run("overlay supported user params", func(t *testing.T) {
		userParams := map[string]string{
			common.IndexTypeKey:     common.AutoIndexName,
			common.MetricTypeKey:    "L2",
			common.MRLDimKey:        "1024",
			common.WithMRLRefineKey: "true",
		}
		resolvedAutoIndexParams, resolvedUserParams, metricSpecified, err :=
			ResolveAutoIndexParams(userParams, autoIndexConfig)
		assert.NoError(t, err)
		assert.True(t, metricSpecified)
		assert.Equal(t, "HNSW", resolvedAutoIndexParams[common.IndexTypeKey])
		assert.Equal(t, "L2", resolvedAutoIndexParams[common.MetricTypeKey])
		assert.Equal(t, "1024", resolvedAutoIndexParams[common.MRLDimKey])
		assert.Equal(t, "true", resolvedAutoIndexParams[common.WithMRLRefineKey])
		assert.ElementsMatch(t, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.AutoIndexName},
			{Key: common.MetricTypeKey, Value: "L2"},
			{Key: common.MRLDimKey, Value: "1024"},
			{Key: common.WithMRLRefineKey, Value: "true"},
		}, resolvedUserParams)
	})

	t.Run("normalize disabled and default mrl params", func(t *testing.T) {
		cases := []struct {
			name   string
			params map[string]string
		}{
			{
				name: "mrl_dim=-1",
				params: map[string]string{
					common.IndexTypeKey:  common.AutoIndexName,
					common.MetricTypeKey: "L2",
					common.MRLDimKey:     "-1",
				},
			},
			{
				name: "with_mrl_refine=false",
				params: map[string]string{
					common.IndexTypeKey:     common.AutoIndexName,
					common.MetricTypeKey:    "L2",
					common.WithMRLRefineKey: "False",
				},
			},
			{
				name: "mrl_dim=-1 and with_mrl_refine=false",
				params: map[string]string{
					common.IndexTypeKey:     common.AutoIndexName,
					common.MetricTypeKey:    "L2",
					common.MRLDimKey:        "-1",
					common.WithMRLRefineKey: "false",
				},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				resolvedAutoIndexParams, resolvedUserParams, metricSpecified, err :=
					ResolveAutoIndexParams(tc.params, autoIndexConfig)
				assert.NoError(t, err)
				assert.True(t, metricSpecified)
				assert.NotContains(t, resolvedAutoIndexParams, common.MRLDimKey)
				assert.NotContains(t, resolvedAutoIndexParams, common.WithMRLRefineKey)
				assert.ElementsMatch(t, []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: common.AutoIndexName},
					{Key: common.MetricTypeKey, Value: "L2"},
				}, resolvedUserParams)
			})
		}

		// Enabled MRL with explicit default with_mrl_refine=false normalizes to
		// the same params as omitting with_mrl_refine.
		resolvedAutoIndexParams, resolvedUserParams, _, err := ResolveAutoIndexParams(map[string]string{
			common.IndexTypeKey:     common.AutoIndexName,
			common.MetricTypeKey:    "L2",
			common.MRLDimKey:        "+64",
			common.WithMRLRefineKey: "false",
		}, autoIndexConfig)
		assert.NoError(t, err)
		assert.Equal(t, "64", resolvedAutoIndexParams[common.MRLDimKey])
		assert.NotContains(t, resolvedAutoIndexParams, common.WithMRLRefineKey)
		assert.ElementsMatch(t, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.AutoIndexName},
			{Key: common.MetricTypeKey, Value: "L2"},
			{Key: common.MRLDimKey, Value: "64"},
		}, resolvedUserParams)

		// Invalid refine without valid mrl_dim is rejected.
		_, _, _, err = ResolveAutoIndexParams(map[string]string{
			common.IndexTypeKey:     common.AutoIndexName,
			common.MRLDimKey:        "-1",
			common.WithMRLRefineKey: "true",
		}, autoIndexConfig)
		assert.Error(t, err)
	})

	t.Run("autoindex default with_mrl_refine=true distinguishes inherited vs explicit false", func(t *testing.T) {
		refineDefaultCfg := map[string]string{
			common.IndexTypeKey:     "HNSW",
			common.MetricTypeKey:    "L2",
			common.WithMRLRefineKey: "true",
		}

		// Omitting with_mrl_refine inherits true into both resolved build and user params.
		inheritedBuild, inheritedUser, _, err := ResolveAutoIndexParams(map[string]string{
			common.IndexTypeKey:  common.AutoIndexName,
			common.MetricTypeKey: "L2",
			common.MRLDimKey:     "64",
		}, refineDefaultCfg)
		assert.NoError(t, err)
		assert.Equal(t, "64", inheritedBuild[common.MRLDimKey])
		assert.Equal(t, "true", inheritedBuild[common.WithMRLRefineKey])
		assert.ElementsMatch(t, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.AutoIndexName},
			{Key: common.MetricTypeKey, Value: "L2"},
			{Key: common.MRLDimKey, Value: "64"},
			{Key: common.WithMRLRefineKey, Value: "true"},
		}, inheritedUser)

		// Explicit with_mrl_refine=false overrides the default and differs from inheritedUser.
		explicitFalseBuild, explicitFalseUser, _, err := ResolveAutoIndexParams(map[string]string{
			common.IndexTypeKey:     common.AutoIndexName,
			common.MetricTypeKey:    "L2",
			common.MRLDimKey:        "64",
			common.WithMRLRefineKey: "false",
		}, refineDefaultCfg)
		assert.NoError(t, err)
		assert.Equal(t, "64", explicitFalseBuild[common.MRLDimKey])
		assert.NotContains(t, explicitFalseBuild, common.WithMRLRefineKey)
		assert.ElementsMatch(t, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.AutoIndexName},
			{Key: common.MetricTypeKey, Value: "L2"},
			{Key: common.MRLDimKey, Value: "64"},
		}, explicitFalseUser)

		// Non-MRL request strips config-only with_mrl_refine default.
		plainBuild, plainUser, _, err := ResolveAutoIndexParams(map[string]string{
			common.IndexTypeKey:  common.AutoIndexName,
			common.MetricTypeKey: "L2",
		}, refineDefaultCfg)
		assert.NoError(t, err)
		assert.NotContains(t, plainBuild, common.MRLDimKey)
		assert.NotContains(t, plainBuild, common.WithMRLRefineKey)
		assert.ElementsMatch(t, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.AutoIndexName},
			{Key: common.MetricTypeKey, Value: "L2"},
		}, plainUser)
	})

	t.Run("reject unsupported user param", func(t *testing.T) {
		_, _, _, err := ResolveAutoIndexParams(map[string]string{"nlist": "1024"}, autoIndexConfig)
		assert.ErrorContains(t, err, "only metric type can be passed when use AutoIndex")
	})
}

func TestValidateFieldIndexParams(t *testing.T) {
	paramtable.Init()

	sparseField := &schemapb.FieldSchema{
		FieldID:  101,
		Name:     "sparse",
		DataType: schemapb.DataType_SparseFloatVector,
	}
	binaryField := &schemapb.FieldSchema{
		FieldID:  102,
		Name:     "binary_mh",
		DataType: schemapb.DataType_BinaryVector,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.DimKey, Value: "512"},
		},
	}
	denseField := &schemapb.FieldSchema{
		FieldID:  103,
		Name:     "dense",
		DataType: schemapb.DataType_FloatVector,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.DimKey, Value: "128"},
		},
	}

	t.Run("happy path sparse bm25", func(t *testing.T) {
		params := map[string]string{
			common.IndexTypeKey:  "SPARSE_INVERTED_INDEX",
			common.MetricTypeKey: "BM25",
			"bm25_k1":            "1.2",
			"bm25_b":             "0.75",
			"bm25_avgdl":         "100",
		}
		assert.NoError(t, ValidateFieldIndexParams(sparseField, params))
	})

	t.Run("dimension filled from schema", func(t *testing.T) {
		params := map[string]string{
			common.IndexTypeKey:  "MINHASH_LSH",
			common.MetricTypeKey: "MHJACCARD",
		}
		assert.NoError(t, ValidateFieldIndexParams(binaryField, params))
		assert.Equal(t, "512", params[common.DimKey])
	})

	t.Run("dimension mismatch rejected", func(t *testing.T) {
		params := map[string]string{
			common.IndexTypeKey:  "MINHASH_LSH",
			common.MetricTypeKey: "MHJACCARD",
			common.DimKey:        "1024",
		}
		err := ValidateFieldIndexParams(binaryField, params)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "dimension mismatch")
	})

	t.Run("incompatible index type for field data type rejected", func(t *testing.T) {
		params := map[string]string{
			common.IndexTypeKey:  "SPARSE_INVERTED_INDEX",
			common.MetricTypeKey: "BM25",
		}
		err := ValidateFieldIndexParams(binaryField, params)
		assert.Error(t, err)
	})

	t.Run("recursive array rejected", func(t *testing.T) {
		field := &schemapb.FieldSchema{
			FieldID:     103,
			Name:        "nested_array",
			DataType:    schemapb.DataType_Array,
			ElementType: schemapb.DataType_Array,
			TypeSchema: &schemapb.TypeSchema{
				Kind: &schemapb.TypeSchema_ArrayElement{
					ArrayElement: &schemapb.TypeSchema{
						Kind: &schemapb.TypeSchema_ArrayElement{
							ArrayElement: &schemapb.TypeSchema{
								Kind: &schemapb.TypeSchema_LeafType{LeafType: schemapb.DataType_Int64},
							},
						},
					},
				},
			},
		}
		params := map[string]string{common.IndexTypeKey: IndexINVERTED}

		err := ValidateFieldIndexParams(field, params)

		assert.ErrorContains(t, err, "indexing recursive ARRAY field nested_array is not supported")
	})

	t.Run("unknown index type rejected", func(t *testing.T) {
		params := map[string]string{common.IndexTypeKey: "NOT_A_REAL_INDEX"}
		err := ValidateFieldIndexParams(sparseField, params)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "invalid index type")
	})

	t.Run("bogus warmup policy rejected", func(t *testing.T) {
		params := map[string]string{
			common.IndexTypeKey:  "SPARSE_INVERTED_INDEX",
			common.MetricTypeKey: "BM25",
			common.WarmupKey:     "bogus",
		}
		err := ValidateFieldIndexParams(sparseField, params)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "warmup")
	})

	t.Run("oversized params rejected", func(t *testing.T) {
		params := map[string]string{
			common.IndexTypeKey: "SPARSE_INVERTED_INDEX",
			"huge":              strings.Repeat("x", paramtable.Get().ProxyCfg.MaxIndexParamsSize.GetAsInt()+1),
		}
		err := ValidateFieldIndexParams(sparseField, params)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "exceeds limit")
	})

	t.Run("mrl validates base index at prefix dimension", func(t *testing.T) {
		params := map[string]string{
			common.IndexTypeKey:     "FLAT",
			common.MetricTypeKey:    metric.COSINE,
			common.MRLDimKey:        "32",
			common.WithMRLRefineKey: "true",
		}
		assert.NoError(t, ValidateFieldIndexParams(denseField, params))
		assert.Equal(t, "128", params[common.DimKey])
	})

	t.Run("mrl disabled keys are stripped during validation", func(t *testing.T) {
		params := map[string]string{
			common.IndexTypeKey:     "FLAT",
			common.MetricTypeKey:    metric.L2,
			common.MRLDimKey:        "-1",
			common.WithMRLRefineKey: "false",
		}
		assert.NoError(t, ValidateFieldIndexParams(denseField, params))
		assert.NotContains(t, params, common.MRLDimKey)
		assert.NotContains(t, params, common.WithMRLRefineKey)
	})

	t.Run("mrl refine flag is normalized", func(t *testing.T) {
		params := map[string]string{
			common.IndexTypeKey:     "FLAT",
			common.MetricTypeKey:    metric.L2,
			common.MRLDimKey:        "32",
			common.WithMRLRefineKey: "True",
		}
		assert.NoError(t, ValidateFieldIndexParams(denseField, params))
		assert.Equal(t, "true", params[common.WithMRLRefineKey])
	})

	for name, values := range map[string]map[string]string{
		"invalid prefix": {
			common.MRLDimKey: "128",
		},
		"refine without prefix": {
			common.WithMRLRefineKey: "true",
		},
		"invalid refine value": {
			common.MRLDimKey:        "32",
			common.WithMRLRefineKey: "sometimes",
		},
	} {
		t.Run(name, func(t *testing.T) {
			params := map[string]string{
				common.IndexTypeKey:  "FLAT",
				common.MetricTypeKey: metric.L2,
			}
			for key, value := range values {
				params[key] = value
			}
			assert.Error(t, ValidateFieldIndexParams(denseField, params))
		})
	}

	t.Run("mrl rejects unsupported vector field", func(t *testing.T) {
		params := map[string]string{
			common.IndexTypeKey:  "MINHASH_LSH",
			common.MetricTypeKey: "MHJACCARD",
			common.MRLDimKey:     "32",
		}
		assert.Error(t, ValidateFieldIndexParams(binaryField, params))
	})

	t.Run("preserves ngram normalization when mrl is absent", func(t *testing.T) {
		varcharField := &schemapb.FieldSchema{
			FieldID:  104,
			Name:     "text",
			DataType: schemapb.DataType_VarChar,
		}
		params := map[string]string{
			common.IndexTypeKey: IndexNGRAM,
			MinGramKey:          "+2",
			MaxGramKey:          "+4",
		}
		assert.NoError(t, ValidateFieldIndexParams(varcharField, params))
		assert.Equal(t, "2", params[MinGramKey])
		assert.Equal(t, "4", params[MaxGramKey])
	})

	t.Run("preserves fm defaults when mrl is absent", func(t *testing.T) {
		varcharField := &schemapb.FieldSchema{
			FieldID:  105,
			Name:     "text",
			DataType: schemapb.DataType_VarChar,
		}
		params := map[string]string{
			common.IndexTypeKey: IndexFMINDEX,
		}
		assert.NoError(t, ValidateFieldIndexParams(varcharField, params))
		assert.Equal(t, strconv.Itoa(FmSaSampleRateDefault), params[FmSaSampleRateKey])
		assert.Equal(t, strconv.Itoa(FmBlockBytesDefault), params[FmBlockBytesKey])
	})
}

func TestElementNullableArrayOfVectorMetrics(t *testing.T) {
	paramtable.Init()
	scalar := &schemapb.FieldSchema{
		Name: "scores", DataType: schemapb.DataType_Array,
		ElementType: schemapb.DataType_Int64, ElementNullable: true,
	}
	assert.ErrorContains(t, ValidateFieldIndexParams(scalar, map[string]string{common.IndexTypeKey: IndexINVERTED}),
		"indexing element-nullable ARRAY field scores is not supported yet")

	structScalar := &schemapb.FieldSchema{
		Name: "items[scores]", DataType: schemapb.DataType_Array,
		ElementType: schemapb.DataType_Int64, ElementNullable: true,
	}
	for _, indexType := range []string{IndexINVERTED, IndexBitmap, IndexSTLSORT, AutoIndex} {
		assert.NoError(t, ValidateFieldIndexParams(structScalar, map[string]string{common.IndexTypeKey: indexType}), indexType)
	}

	field := &schemapb.FieldSchema{
		Name: "vectors", DataType: schemapb.DataType_ArrayOfVector,
		ElementType: schemapb.DataType_FloatVector, ElementNullable: true,
	}
	for _, metricType := range EmbListMetrics {
		err := ValidateArrayOfVectorMetricType(field.GetElementType(), field.GetElementNullable(), metricType)
		assert.ErrorContains(t, err, "only support element-level metrics")
		err = ValidateFieldIndexParams(field, map[string]string{common.IndexTypeKey: "HNSW", common.MetricTypeKey: metricType})
		assert.ErrorContains(t, err, "only support element-level metrics")
	}
	for _, metricType := range []string{"COSINE", "L2", "IP"} {
		field := &schemapb.FieldSchema{
			Name: "vectors", DataType: schemapb.DataType_ArrayOfVector,
			ElementType: schemapb.DataType_FloatVector, ElementNullable: true,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}},
		}
		params := map[string]string{
			common.IndexTypeKey: "HNSW", common.MetricTypeKey: metricType,
			"M": "16", "efConstruction": "64",
		}
		assert.NoError(t, ValidateFieldIndexParams(field, params), metricType)
	}
	err := ValidateFieldIndexParams(field, map[string]string{common.IndexTypeKey: "HNSW", common.MetricTypeKey: "UNKNOWN"})
	assert.ErrorContains(t, err, "does not support metric type")
	assert.NoError(t, ValidateArrayOfVectorMetricType(field.GetElementType(), true, "COSINE"))
	assert.NoError(t, ValidateArrayOfVectorMetricType(field.GetElementType(), false, "MAX_SIM_COSINE"))
}

func TestValidateIndexName(t *testing.T) {
	paramtable.Init()
	assert.NoError(t, ValidateIndexName(""))
	assert.NoError(t, ValidateIndexName("sparse_idx_1"))
	assert.NoError(t, ValidateIndexName("_idx"))
	assert.Error(t, ValidateIndexName("1bad"))
	assert.Error(t, ValidateIndexName("bad-name"))
	assert.Error(t, ValidateIndexName(strings.Repeat("x", paramtable.Get().ProxyCfg.MaxNameLength.GetAsInt()+1)))
}

func TestPrepareFunctionOutputIndexParams(t *testing.T) {
	paramtable.Init()

	sparseField := &schemapb.FieldSchema{
		FieldID:  101,
		Name:     "sparse",
		DataType: schemapb.DataType_SparseFloatVector,
	}
	binaryField := &schemapb.FieldSchema{
		FieldID:  102,
		Name:     "binary_mh",
		DataType: schemapb.DataType_BinaryVector,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.DimKey, Value: "512"},
		},
	}
	denseField := &schemapb.FieldSchema{
		FieldID:  103,
		Name:     "dense",
		DataType: schemapb.DataType_FloatVector,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.DimKey, Value: "128"},
		},
	}

	t.Run("explicit index type passes through with function defaults", func(t *testing.T) {
		params, resolved, err := PrepareFunctionOutputIndexParams(schemapb.FunctionType_BM25, sparseField, nil, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "SPARSE_INVERTED_INDEX"},
			{Key: common.MetricTypeKey, Value: "BM25"},
		})
		assert.NoError(t, err)
		assert.False(t, resolved)
		assert.Equal(t, "SPARSE_INVERTED_INDEX", params[common.IndexTypeKey])
		assert.Equal(t, "1.2", params["bm25_k1"])
	})

	t.Run("explicit wrong metric for BM25 function rejected", func(t *testing.T) {
		_, _, err := PrepareFunctionOutputIndexParams(schemapb.FunctionType_BM25, sparseField, nil, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "SPARSE_INVERTED_INDEX"},
			{Key: common.MetricTypeKey, Value: "IP"},
		})
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "must be BM25")
	})

	t.Run("empty params resolve sparse with BM25 metric forced", func(t *testing.T) {
		params, resolved, err := PrepareFunctionOutputIndexParams(schemapb.FunctionType_BM25, sparseField, nil, nil)
		assert.NoError(t, err)
		assert.True(t, resolved)
		sparseCfg := paramtable.Get().AutoIndexConfig.SparseIndexParams.GetAsJSONMap()
		assert.Equal(t, sparseCfg[common.IndexTypeKey], params[common.IndexTypeKey])
		// the sparse config default metric (IP) is not a user choice; the BM25
		// function type forces BM25.
		assert.Equal(t, "BM25", params[common.MetricTypeKey])
		assert.Equal(t, "1.2", params["bm25_k1"])
		assert.Equal(t, "0.75", params["bm25_b"])
		assert.Equal(t, "100", params["bm25_avgdl"])
	})

	t.Run("BM25 function uses metric-specific sparse config", func(t *testing.T) {
		cfg := &paramtable.Get().AutoIndexConfig
		err := paramtable.Get().Save(cfg.SparseBM25IndexParams.Key,
			`{"index_type": "SPARSE_INVERTED_INDEX", "metric_type": "BM25", "drop_ratio_build": 0.3}`)
		assert.NoError(t, err)
		defer paramtable.Get().Reset(cfg.SparseBM25IndexParams.Key)

		params, resolved, err := PrepareFunctionOutputIndexParams(schemapb.FunctionType_BM25, sparseField, nil, nil)
		assert.NoError(t, err)
		assert.True(t, resolved)
		assert.Equal(t, "BM25", params[common.MetricTypeKey])
		assert.Equal(t, "0.3", params["drop_ratio_build"])
	})

	t.Run("AUTOINDEX with metric resolves", func(t *testing.T) {
		params, resolved, err := PrepareFunctionOutputIndexParams(schemapb.FunctionType_BM25, sparseField, nil, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.AutoIndexName},
			{Key: common.MetricTypeKey, Value: "BM25"},
		})
		assert.NoError(t, err)
		assert.True(t, resolved)
		assert.Equal(t, "BM25", params[common.MetricTypeKey])
		assert.NotEqual(t, common.AutoIndexName, params[common.IndexTypeKey])
	})

	t.Run("metric only resolves", func(t *testing.T) {
		params, resolved, err := PrepareFunctionOutputIndexParams(schemapb.FunctionType_BM25, sparseField, nil, []*commonpb.KeyValuePair{
			{Key: common.MetricTypeKey, Value: "BM25"},
		})
		assert.NoError(t, err)
		assert.True(t, resolved)
		assert.Equal(t, "BM25", params[common.MetricTypeKey])
	})

	t.Run("metric via legacy params json resolves", func(t *testing.T) {
		params, resolved, err := PrepareFunctionOutputIndexParams(schemapb.FunctionType_BM25, sparseField, nil, []*commonpb.KeyValuePair{
			{Key: common.ParamsKey, Value: `{"metric_type": "BM25"}`},
		})
		assert.NoError(t, err)
		assert.True(t, resolved)
		assert.Equal(t, "BM25", params[common.MetricTypeKey])
	})

	t.Run("AUTOINDEX with non-metric build param rejected", func(t *testing.T) {
		_, _, err := PrepareFunctionOutputIndexParams(schemapb.FunctionType_BM25, sparseField, nil, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.AutoIndexName},
			{Key: "drop_ratio_build", Value: "0.2"},
		})
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "only metric type can be passed")
	})

	t.Run("user wrong metric on BM25 function still rejected in AutoIndex path", func(t *testing.T) {
		_, _, err := PrepareFunctionOutputIndexParams(schemapb.FunctionType_BM25, sparseField, nil, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.AutoIndexName},
			{Key: common.MetricTypeKey, Value: "IP"},
		})
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "must be BM25")
	})

	t.Run("dense field resolves from dense config", func(t *testing.T) {
		params, resolved, err := PrepareFunctionOutputIndexParams(schemapb.FunctionType_TextEmbedding, denseField, nil, nil)
		assert.NoError(t, err)
		assert.True(t, resolved)
		denseCfg := GetDenseFloatAutoIndexParams(nil)
		assert.Equal(t, denseCfg[common.IndexTypeKey], params[common.IndexTypeKey])
		assert.Equal(t, denseCfg[common.MetricTypeKey], params[common.MetricTypeKey])
	})

	t.Run("binary dedup metric picks deduplicate config", func(t *testing.T) {
		params, resolved, err := PrepareFunctionOutputIndexParams(schemapb.FunctionType_MinHash, binaryField, nil, []*commonpb.KeyValuePair{
			{Key: common.MetricTypeKey, Value: "MHJACCARD"},
		})
		assert.NoError(t, err)
		assert.True(t, resolved)
		dedupCfg := paramtable.Get().AutoIndexConfig.DeduplicateIndexParams.GetAsJSONMap()
		assert.Equal(t, dedupCfg[common.IndexTypeKey], params[common.IndexTypeKey])
		assert.Equal(t, "MHJACCARD", params[common.MetricTypeKey])
	})

	t.Run("MinHash without metric picks deduplicate config", func(t *testing.T) {
		params, resolved, err := PrepareFunctionOutputIndexParams(schemapb.FunctionType_MinHash, binaryField, nil, nil)
		assert.NoError(t, err)
		assert.True(t, resolved)
		// The generic binary config (BIN_IVF_FLAT/HAMMING) cannot serve MinHash
		// searches; the function type authoritatively picks the dedup config.
		dedupCfg := paramtable.Get().AutoIndexConfig.DeduplicateIndexParams.GetAsJSONMap()
		assert.Equal(t, dedupCfg[common.IndexTypeKey], params[common.IndexTypeKey])
		assert.Equal(t, dedupCfg[common.MetricTypeKey], params[common.MetricTypeKey])
	})

	t.Run("MinHash with explicit non-dedup metric rejected", func(t *testing.T) {
		_, _, err := PrepareFunctionOutputIndexParams(schemapb.FunctionType_MinHash, binaryField, nil, []*commonpb.KeyValuePair{
			{Key: common.MetricTypeKey, Value: "HAMMING"},
		})
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "must be MHJACCARD")
	})

	t.Run("explicit empty index type stays on explicit path", func(t *testing.T) {
		// Presence-based rule, same as create_index: a present-but-empty
		// index_type is a malformed request, NOT an AutoIndex trigger, and dies
		// at the checker-existence validation the callers run.
		params, resolved, err := PrepareFunctionOutputIndexParams(schemapb.FunctionType_BM25, sparseField, nil, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: ""},
		})
		assert.NoError(t, err)
		assert.False(t, resolved)
		assert.Equal(t, "", params[common.IndexTypeKey])
		err = ValidateFieldIndexParams(sparseField, params)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "invalid index type")
	})

	t.Run("cloud dedup gate rejects MinHash AutoIndex when disabled", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().AutoIndexConfig.Enable.Key, "true")
		defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.Enable.Key)

		// autoIndex.params.deduplicate.enable defaults to false.
		_, _, err := PrepareFunctionOutputIndexParams(schemapb.FunctionType_MinHash, binaryField, nil, nil)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "Deduplicate index is not enabled")

		_, _, err = PrepareFunctionOutputIndexParams(schemapb.FunctionType_MinHash, binaryField, nil, []*commonpb.KeyValuePair{
			{Key: common.MetricTypeKey, Value: "MHJACCARD"},
		})
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "Deduplicate index is not enabled")
	})

	t.Run("cloud dedup gate enabled resolves MinHash AutoIndex", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().AutoIndexConfig.Enable.Key, "true")
		paramtable.Get().Save(paramtable.Get().AutoIndexConfig.EnableDeduplicateIndex.Key, "true")
		defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.Enable.Key)
		defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.EnableDeduplicateIndex.Key)

		params, resolved, err := PrepareFunctionOutputIndexParams(schemapb.FunctionType_MinHash, binaryField, nil, nil)
		assert.NoError(t, err)
		assert.True(t, resolved)
		dedupCfg := paramtable.Get().AutoIndexConfig.DeduplicateIndexParams.GetAsJSONMap()
		assert.Equal(t, dedupCfg[common.IndexTypeKey], params[common.IndexTypeKey])
	})

	t.Run("unsupported data type rejected", func(t *testing.T) {
		varcharField := &schemapb.FieldSchema{FieldID: 104, Name: "vc", DataType: schemapb.DataType_VarChar}
		_, _, err := PrepareFunctionOutputIndexParams(schemapb.FunctionType_BM25, varcharField, nil, nil)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "not supported on data type")
	})

	t.Run("unknown function type rejected", func(t *testing.T) {
		_, _, err := PrepareFunctionOutputIndexParams(schemapb.FunctionType_Unknown, sparseField, nil, nil)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "unknown function type")
	})

	t.Run("duplicated extra param key rejected", func(t *testing.T) {
		_, _, err := PrepareFunctionOutputIndexParams(schemapb.FunctionType_BM25, sparseField, nil, []*commonpb.KeyValuePair{
			{Key: common.MetricTypeKey, Value: "BM25"},
			{Key: common.MetricTypeKey, Value: "IP"},
		})
		assert.Error(t, err)
	})
}

func TestGetSparseAutoIndexParams(t *testing.T) {
	paramtable.Init()
	cfg := &paramtable.Get().AutoIndexConfig
	assert.NotPanics(t, CheckAutoIndexConfig)
	t.Cleanup(func() {
		paramtable.Get().Reset(cfg.SparseIndexParams.Key)
		paramtable.Get().Reset(cfg.SparseIPIndexParams.Key)
		paramtable.Get().Reset(cfg.SparseBM25IndexParams.Key)
	})

	assert.NoError(t, paramtable.Get().Save(cfg.SparseIPIndexParams.Key,
		`{"index_type": "SPARSE_INVERTED_INDEX", "metric_type": "IP", "drop_ratio_build": 0.1}`))
	assert.NoError(t, paramtable.Get().Save(cfg.SparseBM25IndexParams.Key,
		`{"index_type": "SPARSE_INVERTED_INDEX", "metric_type": "BM25", "drop_ratio_build": 0.3}`))
	assert.Equal(t, "0.1", GetSparseAutoIndexParams(metric.IP, schemapb.FunctionType_Unknown)["drop_ratio_build"])
	assert.Equal(t, "0.3", GetSparseAutoIndexParams("", schemapb.FunctionType_BM25)["drop_ratio_build"])

	assert.NoError(t, paramtable.Get().Reset(cfg.SparseIPIndexParams.Key))
	assert.NoError(t, paramtable.Get().Reset(cfg.SparseBM25IndexParams.Key))
	assert.NoError(t, paramtable.Get().Save(cfg.SparseIndexParams.Key,
		`{"index_type": "SPARSE_WAND", "drop_ratio_build": 0.2}`))
	ipParams := GetSparseAutoIndexParams(metric.IP, schemapb.FunctionType_Unknown)
	bm25Params := GetSparseAutoIndexParams("", schemapb.FunctionType_BM25)
	assert.Equal(t, "SPARSE_WAND", ipParams[common.IndexTypeKey])
	assert.Equal(t, "0.2", ipParams["drop_ratio_build"])
	assert.Equal(t, metric.IP, ipParams[common.MetricTypeKey])
	assert.Equal(t, "SPARSE_WAND", bm25Params[common.IndexTypeKey])
	assert.Equal(t, "0.2", bm25Params["drop_ratio_build"])
	assert.Equal(t, metric.BM25, bm25Params[common.MetricTypeKey])
}
