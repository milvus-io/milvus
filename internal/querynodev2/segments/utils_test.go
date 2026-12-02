package segments

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestMaterializeFieldEvictableSettings(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Properties: []*commonpb.KeyValuePair{
			{Key: common.EvictableScalarFieldKey, Value: "true"},
			{Key: common.EvictableVectorFieldKey, Value: "false"},
		},
		Fields: []*schemapb.FieldSchema{
			{FieldID: 1, Name: "scalar", DataType: schemapb.DataType_Int64},
			{FieldID: 2, Name: "vector", DataType: schemapb.DataType_FloatVector},
			{
				FieldID:    3,
				Name:       "explicit_scalar",
				DataType:   schemapb.DataType_Int64,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.EvictableKey, Value: "false"}},
			},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{
			{
				FieldID:    10,
				Name:       "explicit_struct",
				TypeParams: []*commonpb.KeyValuePair{{Key: common.EvictableKey, Value: "false"}},
				Fields: []*schemapb.FieldSchema{
					{FieldID: 11, Name: "nested_scalar", DataType: schemapb.DataType_Int64},
				},
			},
			{
				FieldID: 20,
				Name:    "collection_struct",
				Fields: []*schemapb.FieldSchema{
					{FieldID: 21, Name: "nested_vector", DataType: schemapb.DataType_FloatVector},
				},
			},
		},
	}

	materialized := materializeFieldEvictableSettings(schema)
	require.NotSame(t, schema, materialized)
	require.False(t, common.FieldHasEvictableKey(schema, 1))
	require.False(t, common.FieldHasEvictableKey(schema, 2))
	require.False(t, common.FieldHasEvictableKey(schema, 11))
	require.False(t, common.FieldHasEvictableKey(schema, 21))

	assertEvictable := func(fieldID int64, expected bool) {
		helper, err := typeutil.CreateSchemaHelper(materialized)
		require.NoError(t, err)
		field, err := helper.GetFieldFromID(fieldID)
		require.NoError(t, err)
		actual, exists := common.IsEvictableEnabled(field.GetTypeParams()...)
		require.True(t, exists)
		assert.Equal(t, expected, actual)
	}
	assertEvictable(1, true)
	assertEvictable(2, false)
	assertEvictable(3, false)
	assertEvictable(11, false)
	assertEvictable(21, false)

	noOverrides := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{{FieldID: 1, DataType: schemapb.DataType_Int64}},
	}
	assert.Same(t, noOverrides, materializeFieldEvictableSettings(noOverrides))
}

func TestGetSegmentRelatedDataSize(t *testing.T) {
	t.Run("seal segment", func(t *testing.T) {
		segment := NewMockSegment(t)
		segment.EXPECT().Type().Return(SegmentTypeSealed)
		segment.EXPECT().LoadInfo().Return(&querypb.SegmentLoadInfo{
			BinlogPaths: []*datapb.FieldBinlog{
				{
					Binlogs: []*datapb.Binlog{
						{
							LogSize: 10,
						},
						{
							LogSize: 20,
						},
					},
				},
				{
					Binlogs: []*datapb.Binlog{
						{
							LogSize: 30,
						},
					},
				},
			},
			Deltalogs: []*datapb.FieldBinlog{
				{
					Binlogs: []*datapb.Binlog{
						{
							LogSize: 30,
						},
					},
				},
			},
			Statslogs: []*datapb.FieldBinlog{
				{
					Binlogs: []*datapb.Binlog{
						{
							LogSize: 10,
						},
					},
				},
			},
		})
		assert.EqualValues(t, 100, GetSegmentRelatedDataSize(segment))
	})

	t.Run("local sealed segment uses cached log size", func(t *testing.T) {
		loadInfo := &querypb.SegmentLoadInfo{
			BinlogPaths: []*datapb.FieldBinlog{
				{
					Binlogs: []*datapb.Binlog{
						{
							LogSize:    10,
							MemorySize: 1000,
						},
					},
				},
			},
		}
		segment := &LocalSegment{
			baseSegment: baseSegment{
				segmentType: SegmentTypeSealed,
				loadInfo:    atomic.NewPointer[querypb.SegmentLoadInfo](compactSegmentLoadInfoForRuntime(loadInfo, nil)),
			},
			binlogSize:      atomic.NewInt64(calculateSegmentMemorySize(loadInfo)),
			relatedDataSize: atomic.NewInt64(calculateSegmentLogSize(loadInfo)),
		}

		assert.EqualValues(t, 10, GetSegmentRelatedDataSize(segment))
	})

	t.Run("local sealed segment uses cached zero log size", func(t *testing.T) {
		loadInfo := &querypb.SegmentLoadInfo{
			Deltalogs: []*datapb.FieldBinlog{
				{
					Binlogs: []*datapb.Binlog{
						{
							LogSize: 10,
						},
					},
				},
			},
		}
		segment := &LocalSegment{
			baseSegment: baseSegment{
				segmentType: SegmentTypeSealed,
				loadInfo:    atomic.NewPointer[querypb.SegmentLoadInfo](compactSegmentLoadInfoForRuntime(loadInfo, nil)),
			},
			relatedDataSize: atomic.NewInt64(0),
		}

		assert.EqualValues(t, 0, GetSegmentRelatedDataSize(segment))
	})

	t.Run("growing segment", func(t *testing.T) {
		segment := NewMockSegment(t)
		segment.EXPECT().Type().Return(SegmentTypeGrowing)
		segment.EXPECT().MemSize().Return(int64(100))
		assert.EqualValues(t, 100, GetSegmentRelatedDataSize(segment))
	})
}

func TestGetFieldSchema(t *testing.T) {
	t.Run("no error", func(t *testing.T) {
		filedSchema, err := getFieldSchema(&schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					FieldID: 1,
				},
			},
		}, 1)
		assert.NotNil(t, filedSchema)
		assert.NoError(t, err)
	})

	t.Run("error", func(t *testing.T) {
		filedSchema, err := getFieldSchema(&schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					FieldID: 2,
				},
			},
		}, 1)
		assert.Nil(t, filedSchema)
		assert.Error(t, err)
	})
}

func TestIsDataMmmapEnable(t *testing.T) {
	paramtable.Init()

	t.Run("mmap data param exist", func(t *testing.T) {
		enable := isDataMmapEnable(&schemapb.FieldSchema{
			TypeParams: []*commonpb.KeyValuePair{
				{
					Key:   common.MmapEnabledKey,
					Value: "true",
				},
			},
		})
		assert.True(t, enable)
	})

	t.Run("mmap scalar data param not exist", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapScalarField.Key, "true")
		defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapScalarField.Key)
		enable := isDataMmapEnable(&schemapb.FieldSchema{
			DataType: schemapb.DataType_String,
		})
		assert.True(t, enable)
	})

	t.Run("mmap vector data param not exist", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapVectorField.Key, "true")
		defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapVectorField.Key)
		enable := isDataMmapEnable(&schemapb.FieldSchema{
			DataType: schemapb.DataType_FloatVector,
		})
		assert.True(t, enable)
	})
}

func TestGetFieldWarmupPolicy(t *testing.T) {
	paramtable.Init()

	t.Run("field TypeParams has warmup", func(t *testing.T) {
		policy := getFieldWarmupPolicy(&schemapb.FieldSchema{
			DataType: schemapb.DataType_String,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.WarmupKey, Value: common.WarmupSync},
			},
		})
		assert.Equal(t, common.WarmupSync, policy)
	})

	t.Run("field TypeParams warmup propagated from collection level", func(t *testing.T) {
		policy := getFieldWarmupPolicy(&schemapb.FieldSchema{
			DataType: schemapb.DataType_String,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.WarmupKey, Value: common.WarmupDisable},
			},
		})
		assert.Equal(t, common.WarmupDisable, policy)
	})

	t.Run("async policy in TypeParams is returned", func(t *testing.T) {
		policy := getFieldWarmupPolicy(&schemapb.FieldSchema{
			DataType: schemapb.DataType_String,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.WarmupKey, Value: common.WarmupAsync},
			},
		})
		assert.Equal(t, common.WarmupAsync, policy)
	})

	t.Run("vector field TypeParams warmup is returned", func(t *testing.T) {
		policy := getFieldWarmupPolicy(&schemapb.FieldSchema{
			DataType: schemapb.DataType_FloatVector,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.WarmupKey, Value: common.WarmupDisable},
			},
		})
		assert.Equal(t, common.WarmupDisable, policy)
	})

	t.Run("fallback to global config for scalar field", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().QueryNodeCfg.TieredWarmupScalarField.Key, common.WarmupSync)
		defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.TieredWarmupScalarField.Key)
		policy := getFieldWarmupPolicy(&schemapb.FieldSchema{
			DataType: schemapb.DataType_String,
		})
		assert.Equal(t, common.WarmupSync, policy)
	})

	t.Run("fallback to global config for scalar field async", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().QueryNodeCfg.TieredWarmupScalarField.Key, common.WarmupAsync)
		defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.TieredWarmupScalarField.Key)
		policy := getFieldWarmupPolicy(&schemapb.FieldSchema{
			DataType: schemapb.DataType_String,
		})
		assert.Equal(t, common.WarmupAsync, policy)
	})

	t.Run("fallback to global config for vector field", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().QueryNodeCfg.TieredWarmupVectorField.Key, common.WarmupDisable)
		defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.TieredWarmupVectorField.Key)
		policy := getFieldWarmupPolicy(&schemapb.FieldSchema{
			DataType: schemapb.DataType_FloatVector,
		})
		assert.Equal(t, common.WarmupDisable, policy)
	})

	t.Run("fallback to global config for vector field async", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().QueryNodeCfg.TieredWarmupVectorField.Key, common.WarmupAsync)
		defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.TieredWarmupVectorField.Key)
		policy := getFieldWarmupPolicy(&schemapb.FieldSchema{
			DataType: schemapb.DataType_FloatVector,
		})
		assert.Equal(t, common.WarmupAsync, policy)
	})
}

func TestIsDataEvictableEnable(t *testing.T) {
	paramtable.Init()

	t.Run("field TypeParams takes priority", func(t *testing.T) {
		paramtable.Get().QueryNodeCfg.TieredEvictableScalarField.SwapTempValue("true")
		defer paramtable.Get().QueryNodeCfg.TieredEvictableScalarField.SwapTempValue("true")
		enable := loadresource.DataEvictionEnabled(&schemapb.FieldSchema{
			DataType: schemapb.DataType_Int64,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.EvictableKey, Value: "false"},
			},
		})
		assert.False(t, enable)
	})

	t.Run("fallback to scalar config", func(t *testing.T) {
		paramtable.Get().QueryNodeCfg.TieredEvictableScalarField.SwapTempValue("false")
		defer paramtable.Get().QueryNodeCfg.TieredEvictableScalarField.SwapTempValue("true")
		enable := loadresource.DataEvictionEnabled(&schemapb.FieldSchema{DataType: schemapb.DataType_Int64})
		assert.False(t, enable)
	})

	t.Run("fallback to vector config", func(t *testing.T) {
		paramtable.Get().QueryNodeCfg.TieredEvictableVectorField.SwapTempValue("false")
		defer paramtable.Get().QueryNodeCfg.TieredEvictableVectorField.SwapTempValue("true")
		enable := loadresource.DataEvictionEnabled(&schemapb.FieldSchema{DataType: schemapb.DataType_FloatVector})
		assert.False(t, enable)
	})
}

func TestIsIndexEvictableEnable(t *testing.T) {
	paramtable.Init()

	t.Run("index params take priority", func(t *testing.T) {
		paramtable.Get().QueryNodeCfg.TieredEvictableScalarIndex.SwapTempValue("true")
		defer paramtable.Get().QueryNodeCfg.TieredEvictableScalarIndex.SwapTempValue("true")
		enable := loadresource.IndexEvictionEnabled(&schemapb.FieldSchema{DataType: schemapb.DataType_Int64}, &querypb.FieldIndexInfo{
			IndexParams: []*commonpb.KeyValuePair{{Key: common.EvictableKey, Value: "false"}},
		}, &commonpb.KeyValuePair{Key: common.EvictableScalarIndexKey, Value: "true"})
		assert.False(t, enable)
	})

	t.Run("collection property takes priority over node config", func(t *testing.T) {
		paramtable.Get().QueryNodeCfg.TieredEvictableVectorIndex.SwapTempValue("true")
		defer paramtable.Get().QueryNodeCfg.TieredEvictableVectorIndex.SwapTempValue("true")
		enable := loadresource.IndexEvictionEnabled(&schemapb.FieldSchema{DataType: schemapb.DataType_FloatVector},
			&querypb.FieldIndexInfo{}, &commonpb.KeyValuePair{Key: common.EvictableVectorIndexKey, Value: "false"})
		assert.False(t, enable)
	})

	t.Run("fallback to scalar index config", func(t *testing.T) {
		paramtable.Get().QueryNodeCfg.TieredEvictableScalarIndex.SwapTempValue("false")
		defer paramtable.Get().QueryNodeCfg.TieredEvictableScalarIndex.SwapTempValue("true")
		enable := loadresource.IndexEvictionEnabled(&schemapb.FieldSchema{DataType: schemapb.DataType_Int64}, &querypb.FieldIndexInfo{})
		assert.False(t, enable)
	})

	t.Run("fallback to vector index config", func(t *testing.T) {
		paramtable.Get().QueryNodeCfg.TieredEvictableVectorIndex.SwapTempValue("false")
		defer paramtable.Get().QueryNodeCfg.TieredEvictableVectorIndex.SwapTempValue("true")
		enable := loadresource.IndexEvictionEnabled(&schemapb.FieldSchema{DataType: schemapb.DataType_FloatVector}, &querypb.FieldIndexInfo{})
		assert.False(t, enable)
	})
}

func TestIsScalarStatsEvictableEnable(t *testing.T) {
	paramtable.Init()

	t.Run("follows field TypeParams", func(t *testing.T) {
		enable := loadresource.ScalarStatsEvictionEnabled(&schemapb.FieldSchema{
			DataType: schemapb.DataType_VarChar,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.EvictableKey, Value: "false"},
			},
		})
		assert.False(t, enable)
	})

	t.Run("fallback to scalar field config", func(t *testing.T) {
		paramtable.Get().QueryNodeCfg.TieredEvictableScalarField.SwapTempValue("false")
		defer paramtable.Get().QueryNodeCfg.TieredEvictableScalarField.SwapTempValue("true")
		enable := loadresource.ScalarStatsEvictionEnabled(&schemapb.FieldSchema{DataType: schemapb.DataType_VarChar})
		assert.False(t, enable)
	})
}

func TestGetScalarDataWarmupPolicy(t *testing.T) {
	paramtable.Init()

	t.Run("TypeParams warmup key takes priority over global config", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().QueryNodeCfg.TieredWarmupScalarField.Key, common.WarmupSync)
		defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.TieredWarmupScalarField.Key)
		policy := getScalarDataWarmupPolicy(&schemapb.FieldSchema{
			DataType: schemapb.DataType_String,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.WarmupKey, Value: common.WarmupDisable},
			},
		})
		assert.Equal(t, common.WarmupDisable, policy)
	})

	t.Run("async in TypeParams is returned", func(t *testing.T) {
		policy := getScalarDataWarmupPolicy(&schemapb.FieldSchema{
			DataType: schemapb.DataType_String,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.WarmupKey, Value: common.WarmupAsync},
			},
		})
		assert.Equal(t, common.WarmupAsync, policy)
	})

	t.Run("fallback to global scalar field config async", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().QueryNodeCfg.TieredWarmupScalarField.Key, common.WarmupAsync)
		defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.TieredWarmupScalarField.Key)
		policy := getScalarDataWarmupPolicy(&schemapb.FieldSchema{
			DataType: schemapb.DataType_String,
		})
		assert.Equal(t, common.WarmupAsync, policy)
	})

	t.Run("fallback to global scalar field config disable", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().QueryNodeCfg.TieredWarmupScalarField.Key, common.WarmupDisable)
		defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.TieredWarmupScalarField.Key)
		policy := getScalarDataWarmupPolicy(&schemapb.FieldSchema{
			DataType: schemapb.DataType_String,
		})
		assert.Equal(t, common.WarmupDisable, policy)
	})

	t.Run("field TypeParams has warmup sync", func(t *testing.T) {
		policy := getScalarDataWarmupPolicy(&schemapb.FieldSchema{
			DataType: schemapb.DataType_String,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.WarmupKey, Value: common.WarmupSync},
			},
		})
		assert.Equal(t, common.WarmupSync, policy)
	})

	t.Run("fallback to global config sync", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().QueryNodeCfg.TieredWarmupScalarField.Key, common.WarmupSync)
		defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.TieredWarmupScalarField.Key)
		policy := getScalarDataWarmupPolicy(&schemapb.FieldSchema{
			DataType: schemapb.DataType_String,
		})
		assert.Equal(t, common.WarmupSync, policy)
	})
}

// Tests for external collection utilities

func TestIsExternalField(t *testing.T) {
	t.Run("ExternalField", func(t *testing.T) {
		field := &schemapb.FieldSchema{
			FieldID:       100,
			Name:          "vector",
			ExternalField: "external_vector_col",
		}
		assert.True(t, IsExternalField(field))
	})

	t.Run("RegularField", func(t *testing.T) {
		field := &schemapb.FieldSchema{
			FieldID:       100,
			Name:          "vector",
			ExternalField: "",
		}
		assert.False(t, IsExternalField(field))
	})

	t.Run("NilExternalField", func(t *testing.T) {
		field := &schemapb.FieldSchema{
			FieldID: 100,
			Name:    "vector",
		}
		assert.False(t, IsExternalField(field))
	})
}

func TestHasExternalPrimaryKey(t *testing.T) {
	assert.False(t, HasExternalPrimaryKey(nil))

	assert.True(t, HasExternalPrimaryKey(&schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{Name: "id", IsPrimaryKey: true, ExternalField: "source_id"},
		},
	}))

	assert.False(t, HasExternalPrimaryKey(&schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{Name: common.VirtualPKFieldName, IsPrimaryKey: true},
			{Name: "id", ExternalField: "source_id"},
		},
	}))

	assert.False(t, HasExternalPrimaryKey(&schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{Name: "id", ExternalField: "source_id"},
		},
	}))
}

func TestIsExternalCollectionLazyLoad(t *testing.T) {
	paramtable.Init()

	t.Run("all_external_fields_disable", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					Name:          "ext_field",
					ExternalField: "source_col",
					TypeParams:    []*commonpb.KeyValuePair{{Key: common.WarmupKey, Value: common.WarmupDisable}},
				},
			},
		}
		assert.True(t, isExternalCollectionLazyLoad(schema))
	})

	t.Run("non_external_fields_ignored", func(t *testing.T) {
		// Fields without ExternalField are skipped
		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{Name: "normal_field"},
			},
		}
		assert.True(t, isExternalCollectionLazyLoad(schema))
	})

	t.Run("external_field_not_disable", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					Name:          "ext_field",
					ExternalField: "source_col",
					TypeParams:    []*commonpb.KeyValuePair{{Key: common.WarmupKey, Value: common.WarmupSync}},
				},
			},
		}
		assert.False(t, isExternalCollectionLazyLoad(schema))
	})

	t.Run("milvus_table_fields_without_external_field", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			ExternalSpec: `{"format":"milvus-table"}`,
			Fields: []*schemapb.FieldSchema{
				{Name: common.VirtualPKFieldName},
				{
					Name:       "vec",
					TypeParams: []*commonpb.KeyValuePair{{Key: common.WarmupKey, Value: common.WarmupDisable}},
				},
			},
		}
		assert.True(t, isExternalCollectionLazyLoad(schema))
	})

	t.Run("external_vector_without_raw_warmup_follows_vector_field", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().QueryNodeCfg.TieredWarmupVectorField.Key, common.WarmupDisable)
		defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.TieredWarmupVectorField.Key)
		paramtable.Get().Save(paramtable.Get().QueryNodeCfg.TieredWarmupVectorIndex.Key, common.WarmupSync)
		defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.TieredWarmupVectorIndex.Key)

		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					Name:          "ext_vector",
					DataType:      schemapb.DataType_FloatVector,
					ExternalField: "source_vector",
				},
			},
		}
		assert.True(t, isExternalCollectionLazyLoad(schema))
	})

	t.Run("milvus_table_real_pk_forces_eager_load", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			ExternalSpec: `{"format":"milvus-table"}`,
			Fields: []*schemapb.FieldSchema{
				{
					Name:         "pk",
					IsPrimaryKey: true,
					TypeParams:   []*commonpb.KeyValuePair{{Key: common.WarmupKey, Value: common.WarmupDisable}},
				},
				{
					Name:       "vec",
					TypeParams: []*commonpb.KeyValuePair{{Key: common.WarmupKey, Value: common.WarmupDisable}},
				},
			},
		}
		assert.False(t, isExternalCollectionLazyLoad(schema))
	})

	t.Run("external_vector_follows_raw_field_warmup", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().QueryNodeCfg.TieredWarmupVectorIndex.Key, common.WarmupSync)
		defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.TieredWarmupVectorIndex.Key)

		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					Name:          "ext_vector",
					DataType:      schemapb.DataType_FloatVector,
					ExternalField: "source_vector",
					TypeParams:    []*commonpb.KeyValuePair{{Key: common.WarmupKey, Value: common.WarmupDisable}},
				},
			},
		}
		assert.True(t, isExternalCollectionLazyLoad(schema))
	})
}
