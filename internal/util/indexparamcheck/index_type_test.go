/*
 * Licensed to the LF AI & Data foundation under one
 * or more contributor license agreements. See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership. The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package indexparamcheck

import (
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/vecindexmgr"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestIsScalarIndexType_NGRAM(t *testing.T) {
	assert.True(t, IsScalarIndexType(IndexNGRAM))
}

func TestIsScalarIndexType_FMINDEX(t *testing.T) {
	assert.True(t, IsScalarIndexType(IndexFMINDEX))
}

func TestIsScalarMmapIndex(t *testing.T) {
	for _, indexType := range []IndexType{IndexSTLSORT, IndexINVERTED, IndexBitmap, IndexHybrid, IndexTrie, IndexTRIE, IndexNGRAM, IndexFMINDEX} {
		t.Run(indexType, func(t *testing.T) {
			assert.True(t, IsScalarMmapIndex(indexType))
			assert.NoError(t, ValidateMmapIndexParams(indexType, map[string]string{common.MmapEnabledKey: "true"}))
		})
	}
	assert.False(t, IsScalarMmapIndex(IndexRTREE))
	assert.False(t, IsScalarMmapIndex("unknown"))
}

func TestIsVectorMmapIndex(t *testing.T) {
	t.Run("vector index", func(t *testing.T) {
		assert.True(t, IsVectorMmapIndex("FLAT"))
		assert.False(t, IsVectorMmapIndex(IndexINVERTED))
	})
}

func TestValidateMmapTypeParams(t *testing.T) {
	t.Run("inverted mmap enable", func(t *testing.T) {
		err := ValidateMmapIndexParams(IndexINVERTED, map[string]string{
			common.MmapEnabledKey: "true",
		})
		assert.NoError(t, err)
	})

	t.Run("inverted mmap enable", func(t *testing.T) {
		err := ValidateMmapIndexParams(IndexINVERTED, map[string]string{})
		assert.NoError(t, err)
	})

	t.Run("invalid mmap enable value", func(t *testing.T) {
		err := ValidateMmapIndexParams(IndexINVERTED, map[string]string{
			common.MmapEnabledKey: "invalid",
		})
		assert.Error(t, err)
	})

	t.Run("invalid mmap enable type", func(t *testing.T) {
		err := ValidateMmapIndexParams("GPU_BRUTE_FORCE", map[string]string{
			common.MmapEnabledKey: "true",
		})
		assert.Error(t, err)
	})

	t.Run("stl_mmap mmap enable", func(t *testing.T) {
		err := ValidateMmapIndexParams(IndexNGRAM, map[string]string{
			common.MmapEnabledKey: "true",
		})
		assert.NoError(t, err)
	})
}

func TestValidateNoRawDataIndexDefinition(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	prevEnable := pt.KnowhereConfig.Enable.SwapTempValue("true")
	defer pt.KnowhereConfig.Enable.SwapTempValue(prevEnable)

	schema := &schemapb.CollectionSchema{
		Properties: []*commonpb.KeyValuePair{{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"}},
	}
	vecField := &schemapb.FieldSchema{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, ExternalField: "vec"}
	scalarField := &schemapb.FieldSchema{FieldID: 102, Name: "label", DataType: schemapb.DataType_Int64, ExternalField: "label"}

	t.Run("scalar_and_ordinary_collection_bypass", func(t *testing.T) {
		require.NoError(t, ValidateNoRawDataIndexDefinition(schema, scalarField, nil, nil))

		ordinary := &schemapb.CollectionSchema{}
		require.NoError(t, ValidateNoRawDataIndexDefinition(ordinary, vecField, []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "FLAT"}}, nil))
	})

	t.Run("explicit_visibility_is_unsupported", func(t *testing.T) {
		for _, tc := range []struct {
			field     *schemapb.FieldSchema
			indexType string
		}{
			{vecField, "HNSW"},
			{scalarField, IndexSTLSORT},
		} {
			for _, value := range []string{"false", "true"} {
				t.Run(tc.field.GetName()+"/"+value, func(t *testing.T) {
					params := []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: tc.indexType}}
					visible := &commonpb.KeyValuePair{Key: common.IndexVisibleKey, Value: value}
					err := ValidateNoRawDataIndexDefinition(schema, tc.field, append(params, visible), nil)
					require.ErrorIs(t, err, merr.ErrParameterInvalid)
					require.ErrorContains(t, err, common.IndexVisibleKey)
					err = ValidateNoRawDataIndexDefinition(schema, tc.field, params, []*commonpb.KeyValuePair{visible})
					require.ErrorIs(t, err, merr.ErrParameterInvalid)
					require.ErrorContains(t, err, common.IndexVisibleKey)
				})
			}
		}
	})

	t.Run("capability_based_vector_index_admission", func(t *testing.T) {
		for _, typ := range []string{
			"HNSW", "HNSW_SQ", "HNSW_PQ", "IVF_FLAT", "IVF_SQ8", "IVF_PQ",
			"SCANN", "DISKANN",
			"BIN_IVF_FLAT",
		} {
			assert.True(t, IsNoRawDataANNIndexType(typ), typ)
			require.NoError(t, ValidateNoRawDataIndexDefinition(schema, vecField, []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: typ},
			}, nil), typ)
		}
		for _, typ := range []string{"", AutoIndex, "FLAT", "BIN_FLAT", "GPU_BRUTE_FORCE", "GPU_CUVS_BRUTE_FORCE", "UNKNOWN_ANN", "SCANN_DVR", "IVF_FLAT_CC", "IVF_SQ_CC", IndexINVERTED, IndexSTLSORT, IndexRTREE} {
			assert.False(t, IsNoRawDataANNIndexType(typ), typ)
		}
	})

	t.Run("empty_index_type_rejected", func(t *testing.T) {
		err := ValidateNoRawDataIndexDefinition(schema, vecField, nil, nil)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("config_override_does_not_mutate_input_and_rejects_flat", func(t *testing.T) {
		const overrideKey = "knowhere.HNSW.build.override_index_type"
		require.NoError(t, pt.Save(overrideKey, "FLAT"))
		defer pt.Reset(overrideKey)

		params := []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}}
		err := ValidateNoRawDataIndexDefinition(schema, vecField, params, nil)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "FLAT")
		require.Len(t, params, 1)
		require.Equal(t, "HNSW", params[0].GetValue(), "input IndexParams slice must not be mutated in place")
	})

	t.Run("config_override_to_supported_type_returns_nil_without_mutating", func(t *testing.T) {
		const overrideKey = "knowhere.HNSW.build.override_index_type"
		require.NoError(t, pt.Save(overrideKey, "IVF_FLAT"))
		defer pt.Reset(overrideKey)

		params := []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}}
		require.NoError(t, ValidateNoRawDataIndexDefinition(schema, vecField, params, nil))
		require.Equal(t, "HNSW", params[0].GetValue())
	})

	t.Run("config_override_effective_type_checked_against_type_params", func(t *testing.T) {
		const overrideKey = "knowhere.HNSW.build.override_index_type"
		require.NoError(t, pt.Save(overrideKey, "IVF_FLAT"))
		defer pt.Reset(overrideKey)

		params := []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}}
		require.NoError(t, ValidateNoRawDataIndexDefinition(schema, vecField, params, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "IVF_FLAT"},
		}))

		err := ValidateNoRawDataIndexDefinition(schema, vecField, params, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "HNSW"},
		})
		require.ErrorIs(t, err, merr.ErrParameterInvalid)

		err = ValidateNoRawDataIndexDefinition(schema, vecField, params, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "FLAT"},
		})
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("explicit_override_and_conflicts", func(t *testing.T) {
		err := ValidateNoRawDataIndexDefinition(schema, vecField, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "HNSW"},
			{Key: paramtable.OverrideIndexTypeKey, Value: "FLAT"},
		}, nil)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)

		err = ValidateNoRawDataIndexDefinition(schema, vecField, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "HNSW"},
			{Key: common.IndexTypeKey, Value: "IVF_FLAT"},
		}, nil)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)

		err = ValidateNoRawDataIndexDefinition(schema, vecField, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "HNSW"},
		}, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "FLAT"},
		})
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("persisted_validation_ignores_build_stage_config_override", func(t *testing.T) {
		const overrideKey = "knowhere.HNSW.build.override_index_type"
		require.NoError(t, pt.Save(overrideKey, "FLAT"))
		defer pt.Reset(overrideKey)

		params := []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}}
		require.ErrorIs(t, ValidateNoRawDataIndexDefinition(schema, vecField, params, nil), merr.ErrParameterInvalid)
		require.NoError(t, ValidateNoRawDataPersistedIndexDefinition(schema, vecField, params, nil))
		require.ErrorIs(t, ValidateNoRawDataPersistedIndexDefinition(schema, vecField, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "HNSW"},
			{Key: paramtable.OverrideIndexTypeKey, Value: "FLAT"},
		}, nil), merr.ErrParameterInvalid)
	})
}

func TestResolveNoRawDataRequiredArtifacts(t *testing.T) {
	vector := &schemapb.FieldSchema{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, ExternalField: "embedding"}
	expiry := &schemapb.FieldSchema{FieldID: 102, Name: "expires", DataType: schemapb.DataType_Timestamptz, ExternalField: "expires_at"}
	text := &schemapb.FieldSchema{
		FieldID: 103, Name: "body", DataType: schemapb.DataType_VarChar, ExternalField: "body",
		TypeParams: []*commonpb.KeyValuePair{{Key: common.EnableMatchKey, Value: "true"}},
	}
	schema := &schemapb.CollectionSchema{
		Properties: []*commonpb.KeyValuePair{{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"}},
		Fields:     []*schemapb.FieldSchema{vector, expiry, text, {FieldID: 104, Name: "count", DataType: schemapb.DataType_Int64}},
	}
	require.False(t, ResolveNoRawDataRequiredArtifacts(schema).HasTTLField)

	schema.Properties = append(schema.Properties, &commonpb.KeyValuePair{Key: common.CollectionTTLFieldKey, Value: expiry.GetName()})
	required := ResolveNoRawDataRequiredArtifacts(schema)
	require.Equal(t, []int64{101}, required.ANNFieldIDs)
	require.True(t, required.HasTTLField)
	require.Equal(t, "expires", required.TTLFieldName)
	require.EqualValues(t, 102, required.TTLFieldID)
	require.Same(t, expiry, required.TTLField)
	require.Equal(t, []int64{103}, required.TextMatchFieldIDs)
	require.Equal(t, []*schemapb.FieldSchema{text}, required.TextMatchFields)

	schema.Properties[1].Value = "missing"
	required = ResolveNoRawDataRequiredArtifacts(schema)
	require.True(t, required.HasTTLField)
	require.Equal(t, "missing", required.TTLFieldName)
	require.Nil(t, required.TTLField)
	require.Zero(t, required.TTLFieldID)

	schema.Properties = schema.Properties[1:]
	require.Empty(t, ResolveNoRawDataRequiredArtifacts(schema))
}

func TestNoRawDataTTLScalarIndexHelpers(t *testing.T) {
	require.True(t, IsNoRawDataTTLScalarIndexType(IndexSTLSORT))
	require.False(t, IsNoRawDataTTLScalarIndexType(IndexINVERTED))
	require.False(t, IsNoRawDataTTLScalarIndexType(IndexBitmap))
	require.False(t, IsNoRawDataTTLScalarIndexType(""))

	require.True(t, IsEligibleNoRawDataTTLIndex(
		[]*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: IndexSTLSORT}}, nil,
	))
	require.True(t, IsEligibleNoRawDataTTLIndex(
		[]*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: IndexSTLSORT},
			{Key: common.IndexVisibleKey, Value: "true"},
		}, nil,
	))
	require.False(t, IsEligibleNoRawDataTTLIndex(
		[]*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: IndexSTLSORT},
			{Key: common.IndexVisibleKey, Value: "false"},
		}, nil,
	))
	require.False(t, IsEligibleNoRawDataTTLIndex(
		[]*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: IndexINVERTED}}, nil,
	))
	require.False(t, IsEligibleNoRawDataTTLIndex(
		[]*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: IndexSTLSORT}},
		[]*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: IndexINVERTED}},
	))
}

type pluginIndexRegistry struct {
	vecindexmgr.VecIndexMgr
	features map[string]uint64
}

func (r *pluginIndexRegistry) GetFeature(indexType string) (uint64, bool) {
	feature, ok := r.features[indexType]
	return feature, ok
}

func TestNoRawDataPluginIndexCapabilities(t *testing.T) {
	registry := &pluginIndexRegistry{features: map[string]uint64{}}
	defer mockey.Mock(vecindexmgr.GetVecIndexMgrInstance).Return(registry).Build().UnPatch()
	for _, typ := range []string{"CARDINAL_TIERED", "GPU_CAGRA"} {
		require.False(t, IsNoRawDataANNIndexType(typ))
		registry.features[typ] = vecindexmgr.NOTrainFlag
		require.False(t, IsNoRawDataANNIndexType(typ))
		registry.features[typ] = 0
		require.True(t, IsNoRawDataANNIndexType(typ))
	}
}
