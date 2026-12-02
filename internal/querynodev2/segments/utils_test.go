package segments

import (
	"math"
	"path/filepath"
	"strconv"
	"sync"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments/state"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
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

func commitV3TestManifest(t *testing.T, dir string, groups []packed.ColumnGroupEntry) (*packed.LoadManifest, string) {
	t.Helper()
	config := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	pointer, err := packed.CommitManifestUpdates(
		packed.MarshalManifestPath(dir, packed.ManifestEarliest),
		config,
		&packed.ManifestUpdates{ColumnGroups: groups},
	)
	require.NoError(t, err)
	manifest, err := packed.OpenLoadManifest(t.Context(), pointer, config)
	require.NoError(t, err)
	t.Cleanup(manifest.Close)
	return manifest, pointer
}

func TestRecordLoadedSegmentSizeV3ManifestAndStats(t *testing.T) {
	t.Run("V3 empty binlogs uses manifest physical file_size for relatedDataSize and Stats for binlogSize", func(t *testing.T) {
		dir := t.TempDir()
		sharedFile := filepath.Join(dir, "_data", "shared.vx")
		colFile := filepath.Join(dir, "_data", "col101.parquet")
		manifest, pointer := commitV3TestManifest(t, dir, []packed.ColumnGroupEntry{
			{
				Columns: []string{"100"},
				Format:  "vortex",
				Files: []packed.ColumnGroupFileEntry{
					{Path: sharedFile, StartIndex: 0, EndIndex: 5, Properties: map[string]string{"file_size": "4800"}},
					{Path: sharedFile, StartIndex: 5, EndIndex: 10, Properties: map[string]string{"file_size": "4800"}},
				},
			},
			{
				Columns: []string{"101"},
				Format:  "parquet",
				Files: []packed.ColumnGroupFileEntry{
					{Path: colFile, StartIndex: 0, EndIndex: 10, Properties: map[string]string{"file_size": "3200"}},
				},
			},
		})

		loadInfo := &querypb.SegmentLoadInfo{
			SegmentID:      42,
			CollectionID:   1,
			PartitionID:    2,
			StorageVersion: storage.StorageV3,
			ManifestPath:   pointer,
			Deltalogs: []*datapb.FieldBinlog{{
				Binlogs: []*datapb.Binlog{{LogSize: 300, MemorySize: 900}},
			}},
			Stats: &datapb.Statistics{
				// Uncompressed insert size deliberately differs from compressed file_size (8000).
				InsertBinlogSize: 500000,
				StatsBinlogSize:  2000,
			},
		}

		mgr := NewSegmentManager()
		local := &LocalSegment{
			baseSegment: baseSegment{
				segmentType: SegmentTypeSealed,
				loadInfo:    atomic.NewPointer(loadInfo),
			},
			manager:         mgr,
			ptrLock:         state.NewLoadStateLock(state.LoadStateDataLoaded),
			binlogSize:      atomic.NewInt64(0),
			relatedDataSize: atomic.NewInt64(-1),
			insertCount:     atomic.NewInt64(0),
		}

		ctx := packed.WithLoadManifest(t.Context(), manifest)
		attempts := packed.HoldManifestFFIForTest(t)
		recordLoadedSegmentSize(ctx, local)
		require.Zero(t, attempts(), "must reuse already-open LoadManifest without extra FFI/object-storage reads")

		wantRelated := int64(4800 + 3200 + 300)
		wantBinlog := int64(500000 + 2000 + 900)
		require.Equal(t, wantRelated, GetSegmentRelatedDataSize(local))
		require.NotEqual(t, loadInfo.GetStats().GetInsertBinlogSize(), GetSegmentRelatedDataSize(local))
		require.Equal(t, wantBinlog, local.binlogSize.Load())
		require.Equal(t, wantBinlog, mgr.GetLoadedBinlogSize())

		// Calling recordLoadedSegmentSize again must remain symmetric without double-counting.
		recordLoadedSegmentSize(ctx, local)
		require.Equal(t, wantBinlog, mgr.GetLoadedBinlogSize())

		// ReadState wrapping LocalSegment and post-FinalizeLoad compacted LoadInfo must keep relatedDataSize.
		readState := &sealedReadState{Segment: local, parent: local}
		local.loadInfo.Store(compactSegmentLoadInfoForRuntime(loadInfo, nil))
		require.Equal(t, wantRelated, GetSegmentRelatedDataSize(local))
		require.Equal(t, wantRelated, GetSegmentRelatedDataSize(readState))

		// Releasing the segment must subtract the exact recorded binlogSize back to zero.
		local.Release(t.Context())
		require.Zero(t, local.binlogSize.Load())
		require.Zero(t, mgr.GetLoadedBinlogSize())
	})

	t.Run("V3 post-restart empty or partial deltalogs falls back to Stats DeltaBinlogSize for binlogSize", func(t *testing.T) {
		infoEmptyDelta := &querypb.SegmentLoadInfo{
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath("/tmp/seg", 1),
			Stats: &datapb.Statistics{
				InsertBinlogSize: 10000,
				StatsBinlogSize:  500,
				DeltaBinlogSize:  1200,
			},
		}
		require.EqualValues(t, 11700, calculateSegmentMemorySize(infoEmptyDelta))

		infoPartialDelta := &querypb.SegmentLoadInfo{
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath("/tmp/seg", 1),
			Deltalogs: []*datapb.FieldBinlog{{
				Binlogs: []*datapb.Binlog{{MemorySize: 400}},
			}},
			Stats: &datapb.Statistics{
				InsertBinlogSize: 10000,
				StatsBinlogSize:  500,
				DeltaBinlogSize:  1200,
			},
		}
		require.EqualValues(t, 11700, calculateSegmentMemorySize(infoPartialDelta))
	})

	t.Run("non-empty BinlogPaths keeps legacy binlog calculation over Stats and manifest", func(t *testing.T) {
		dir := t.TempDir()
		manifest, pointer := commitV3TestManifest(t, dir, []packed.ColumnGroupEntry{{
			Columns: []string{"100"},
			Format:  "parquet",
			Files: []packed.ColumnGroupFileEntry{
				{Path: filepath.Join(dir, "_data", "f.parquet"), StartIndex: 0, EndIndex: 5, Properties: map[string]string{"file_size": "99999"}},
			},
		}})
		loadInfo := &querypb.SegmentLoadInfo{
			StorageVersion: storage.StorageV3,
			ManifestPath:   pointer,
			BinlogPaths: []*datapb.FieldBinlog{{
				Binlogs: []*datapb.Binlog{{LogSize: 111, MemorySize: 222}},
			}},
			Statslogs: []*datapb.FieldBinlog{{
				Binlogs: []*datapb.Binlog{{LogSize: 33, MemorySize: 44}},
			}},
			Deltalogs: []*datapb.FieldBinlog{{
				Binlogs: []*datapb.Binlog{{LogSize: 5, MemorySize: 6}},
			}},
			Stats: &datapb.Statistics{
				InsertBinlogSize: 88888,
				StatsBinlogSize:  77777,
			},
		}
		require.EqualValues(t, 111+33+5, calculateSegmentLogSizeWithManifest(loadInfo, manifest))
		require.EqualValues(t, 222+44+6, calculateSegmentMemorySize(loadInfo))
	})

	t.Run("missing or mismatched LoadManifest in ctx degrades safely without panic", func(t *testing.T) {
		dir := t.TempDir()
		otherManifest, _ := commitV3TestManifest(t, dir, []packed.ColumnGroupEntry{{
			Columns: []string{"100"},
			Format:  "parquet",
			Files: []packed.ColumnGroupFileEntry{
				{Path: filepath.Join(dir, "_data", "other.parquet"), StartIndex: 0, EndIndex: 5, Properties: map[string]string{"file_size": "7777"}},
			},
		}})
		loadInfo := &querypb.SegmentLoadInfo{
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath(filepath.Join(dir, "different"), 1),
			Deltalogs: []*datapb.FieldBinlog{{
				Binlogs: []*datapb.Binlog{{LogSize: 150, MemorySize: 450}},
			}},
			Stats: &datapb.Statistics{
				InsertBinlogSize: 4000,
				StatsBinlogSize:  500,
			},
		}
		mgr := NewSegmentManager()
		local := &LocalSegment{
			baseSegment: baseSegment{
				segmentType: SegmentTypeSealed,
				loadInfo:    atomic.NewPointer(loadInfo),
			},
			manager:         mgr,
			binlogSize:      atomic.NewInt64(0),
			relatedDataSize: atomic.NewInt64(-1),
		}

		// No manifest in ctx
		recordLoadedSegmentSize(t.Context(), local)
		require.EqualValues(t, 150, GetSegmentRelatedDataSize(local))
		require.EqualValues(t, 4950, mgr.GetLoadedBinlogSize())

		// Mismatched manifest in ctx must be ignored
		recordLoadedSegmentSize(packed.WithLoadManifest(t.Context(), otherManifest), local)
		require.EqualValues(t, 150, GetSegmentRelatedDataSize(local))
		require.EqualValues(t, 4950, mgr.GetLoadedBinlogSize())
	})

	t.Run("sealedReadState validateLoad caches manifest relatedDataSize for reopened revision", func(t *testing.T) {
		dir := t.TempDir()
		manifest, pointer := commitV3TestManifest(t, dir, []packed.ColumnGroupEntry{{
			Columns: []string{"100"},
			Format:  "vortex",
			Files: []packed.ColumnGroupFileEntry{
				{Path: filepath.Join(dir, "_data", "reopen.vx"), StartIndex: 0, EndIndex: 10, Properties: map[string]string{"file_size": "6400"}},
			},
		}})
		schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "val", DataType: schemapb.DataType_Int64},
		}}
		collection := NewCollectionWithoutSegcoreForTest(1, schema).WithLoadScope(nil, []int64{101})
		info := &querypb.SegmentLoadInfo{
			SegmentID:      99,
			CollectionID:   1,
			StorageVersion: storage.StorageV3,
			ManifestPath:   pointer,
			NumOfRows:      10,
			Deltalogs: []*datapb.FieldBinlog{{
				Binlogs: []*datapb.Binlog{{LogSize: 200}},
			}},
		}
		parent := &LocalSegment{
			baseSegment: baseSegment{
				segmentType: SegmentTypeSealed,
				loadInfo:    atomic.NewPointer(compactSegmentLoadInfoForRuntime(info, schema)),
			},
			relatedDataSize: atomic.NewInt64(1000),
		}
		read := &sealedReadState{
			Segment: parent,
			parent:  parent,
			native:  &readinessNativeSegment{hasFieldData: true},
		}
		require.NoError(t, read.validateLoad(packed.WithLoadManifest(t.Context(), manifest), info, collection))
		require.EqualValues(t, 6400+200, GetSegmentRelatedDataSize(read))
	})

	t.Run("relatedDataSize saturates on int64 overflow instead of wrapping negative", func(t *testing.T) {
		dir := t.TempDir()
		manifest, pointer := commitV3TestManifest(t, dir, []packed.ColumnGroupEntry{{
			Columns: []string{"100"},
			Format:  "vortex",
			Files: []packed.ColumnGroupFileEntry{
				{Path: filepath.Join(dir, "_data", "huge.vx"), StartIndex: 0, EndIndex: 1, Properties: map[string]string{"file_size": strconv.FormatInt(math.MaxInt64, 10)}},
			},
		}})
		info := &querypb.SegmentLoadInfo{
			StorageVersion: storage.StorageV3,
			ManifestPath:   pointer,
			Deltalogs: []*datapb.FieldBinlog{{
				Binlogs: []*datapb.Binlog{{LogSize: 100}},
			}},
		}
		require.EqualValues(t, math.MaxInt64, calculateSegmentLogSizeWithManifest(info, manifest))
	})
}

func TestAdoptReadStateUpdatesLoadedBinlogSize(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "val", DataType: schemapb.DataType_Int64, IsFunctionOutput: true},
	}}
	makeV3Info := func(t *testing.T, segID int64, fileSize, insertMemSize, statsMemSize, deltaLogSize, deltaMemSize int64) (*packed.LoadManifest, *querypb.SegmentLoadInfo) {
		t.Helper()
		dir := t.TempDir()
		manifest, pointer := commitV3TestManifest(t, dir, []packed.ColumnGroupEntry{{
			Columns: []string{"100", "101"},
			Format:  "vortex",
			Files: []packed.ColumnGroupFileEntry{
				{
					Path:       filepath.Join(dir, "_data", "cg.vx"),
					StartIndex: 0,
					EndIndex:   10,
					Properties: map[string]string{"file_size": strconv.FormatInt(fileSize, 10)},
				},
			},
		}})
		info := &querypb.SegmentLoadInfo{
			SegmentID:      segID,
			CollectionID:   1,
			PartitionID:    2,
			StorageVersion: storage.StorageV3,
			ManifestPath:   pointer,
			NumOfRows:      10,
			Deltalogs: []*datapb.FieldBinlog{{
				Binlogs: []*datapb.Binlog{{LogSize: deltaLogSize, MemorySize: deltaMemSize}},
			}},
			Stats: &datapb.Statistics{
				InsertBinlogSize: insertMemSize,
				StatsBinlogSize:  statsMemSize,
			},
		}
		return manifest, info
	}

	t.Run("shrink and grow reopen match cold load and stay symmetric with coexisting reads", func(t *testing.T) {
		defer mockey.Mock(segcore.AdoptSealedReadState).Return(nil).Build().UnPatch()
		collection := NewCollectionWithoutSegcoreForTest(1, schema).WithLoadScope(nil, []int64{101})

		cases := []struct {
			name                                   string
			oldFile, oldInsert, newFile, newInsert int64
		}{
			{name: "shrink columns 55.3MB to 5.3MB", oldFile: 12000000, oldInsert: 55300000, newFile: 1200000, newInsert: 5300000},
			{name: "grow columns 1MiB to 2MiB", oldFile: 400000, oldInsert: 1 << 20, newFile: 900000, newInsert: 2 << 20},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				oldManifest, oldInfo := makeV3Info(t, 50, tc.oldFile, tc.oldInsert, 1000, 200, 500)
				newManifest, newInfo := makeV3Info(t, 50, tc.newFile, tc.newInsert, 1000, 200, 500)

				mgr := NewSegmentManager()
				base := &LocalSegment{
					baseSegment: baseSegment{
						segmentType: SegmentTypeSealed,
						loadInfo:    atomic.NewPointer(oldInfo),
					},
					manager:         mgr,
					ptrLock:         state.NewLoadStateLock(state.LoadStateDataLoaded),
					csegment:        &readinessNativeSegment{hasFieldData: true},
					binlogSize:      atomic.NewInt64(0),
					relatedDataSize: atomic.NewInt64(-1),
					insertCount:     atomic.NewInt64(0),
				}

				oldCtx := packed.WithLoadManifest(t.Context(), oldManifest)
				recordLoadedSegmentSize(oldCtx, base)
				wantOldBinlog := calculateSegmentMemorySize(oldInfo)
				wantOldRelated := tc.oldFile + 200
				require.Equal(t, wantOldBinlog, mgr.GetLoadedBinlogSize())
				require.Equal(t, wantOldRelated, GetSegmentRelatedDataSize(base))

				// Pin initial old read and simulate FinalizeLoad compacting base.loadInfo.
				require.NoError(t, base.PinIfNotReleased())
				oldRead := &sealedReadState{Segment: base, parent: base, native: &readinessNativeSegment{hasFieldData: true}}
				oldRead.refs.Store(1)
				require.NoError(t, oldRead.validateLoad(oldCtx, oldInfo, collection))
				base.loadInfo.Store(compactSegmentLoadInfoForRuntime(oldInfo, schema))

				// Reopen onto a private fork for the new manifest; before AdoptReadState, base ledger stays unchanged.
				require.NoError(t, base.PinIfNotReleased())
				newRead := &sealedReadState{Segment: base, parent: base, native: &readinessNativeSegment{hasFieldData: true}}
				newRead.refs.Store(1)
				newCtx := packed.WithLoadManifest(t.Context(), newManifest)
				require.NoError(t, newRead.validateLoad(newCtx, newInfo, collection))
				require.Equal(t, wantOldBinlog, mgr.GetLoadedBinlogSize(), "unadopted private fork must not mutate LoadedBinlogSize")

				// Adopt new read while old read is still pinned.
				require.NoError(t, base.AdoptReadState(newRead))
				wantNewBinlog := calculateSegmentMemorySize(newInfo)
				wantNewRelated := tc.newFile + 200
				require.Equal(t, wantNewBinlog, mgr.GetLoadedBinlogSize(), "adopted reopen must match cold-load LoadedBinlogSize")
				require.Equal(t, wantNewBinlog, base.binlogSize.Load())
				require.Equal(t, wantNewRelated, GetSegmentRelatedDataSize(newRead))
				require.Equal(t, wantNewRelated, GetSegmentRelatedDataSize(base))
				require.Equal(t, wantOldRelated, GetSegmentRelatedDataSize(oldRead), "pinned old read must keep its own relatedDataSize")

				// Releasing the old read and then the new read must not prematurely clear base accounting.
				oldRead.ReleaseReadState()
				require.Equal(t, wantNewBinlog, mgr.GetLoadedBinlogSize())
				newRead.ReleaseReadState()
				require.Equal(t, wantNewBinlog, mgr.GetLoadedBinlogSize())

				// Releasing base must drop LoadedBinlogSize strictly to zero.
				base.Release(t.Context())
				require.Zero(t, base.binlogSize.Load())
				require.Zero(t, mgr.GetLoadedBinlogSize())
			})
		}
	})

	t.Run("failed validateLoad, unadopted fork, and failed AdoptSealedReadState do not mutate base ledger", func(t *testing.T) {
		collection := NewCollectionWithoutSegcoreForTest(1, schema).WithLoadScope(nil, []int64{101})
		oldManifest, oldInfo := makeV3Info(t, 60, 5000, 100000, 1000, 100, 300)
		newManifest, newInfo := makeV3Info(t, 60, 1000, 20000, 1000, 100, 300)

		mgr := NewSegmentManager()
		base := &LocalSegment{
			baseSegment: baseSegment{
				segmentType: SegmentTypeSealed,
				loadInfo:    atomic.NewPointer(oldInfo),
			},
			manager:         mgr,
			ptrLock:         state.NewLoadStateLock(state.LoadStateDataLoaded),
			csegment:        &readinessNativeSegment{hasFieldData: true},
			binlogSize:      atomic.NewInt64(0),
			relatedDataSize: atomic.NewInt64(-1),
			insertCount:     atomic.NewInt64(0),
		}
		oldCtx := packed.WithLoadManifest(t.Context(), oldManifest)
		recordLoadedSegmentSize(oldCtx, base)
		wantOldBinlog := calculateSegmentMemorySize(oldInfo)
		wantOldRelated := int64(5100)

		oldRead := &sealedReadState{Segment: base, parent: base, native: &readinessNativeSegment{hasFieldData: true}}
		require.NoError(t, oldRead.validateLoad(oldCtx, oldInfo, collection))
		base.loadInfo.Store(compactSegmentLoadInfoForRuntime(oldInfo, schema))

		// 1. Failed validateLoad (missing required field 101).
		newCtx := packed.WithLoadManifest(t.Context(), newManifest)
		failedRead := &sealedReadState{Segment: base, parent: base, native: &readinessNativeSegment{hasFieldData: false}}
		require.Error(t, failedRead.validateLoad(newCtx, newInfo, collection))
		require.False(t, failedRead.hasBinlogSize)
		require.Equal(t, wantOldBinlog, mgr.GetLoadedBinlogSize())
		require.Equal(t, wantOldRelated, GetSegmentRelatedDataSize(oldRead))

		// 2. Validated but unadopted fork released directly.
		require.NoError(t, base.PinIfNotReleased())
		unadopted := &sealedReadState{Segment: base, parent: base, native: &readinessNativeSegment{hasFieldData: true}}
		unadopted.refs.Store(1)
		require.NoError(t, unadopted.validateLoad(newCtx, newInfo, collection))
		unadopted.ReleaseReadState()
		require.Equal(t, wantOldBinlog, mgr.GetLoadedBinlogSize())
		require.Equal(t, wantOldRelated, GetSegmentRelatedDataSize(oldRead))

		// 3. AdoptReadState fails at segcore boundary.
		injected := merr.WrapErrServiceUnavailableMsg("adopt rejected")
		adoptPatch := mockey.Mock(segcore.AdoptSealedReadState).Return(injected).Build()
		defer adoptPatch.UnPatch()
		candidate := &sealedReadState{Segment: base, parent: base, native: &readinessNativeSegment{hasFieldData: true}}
		require.NoError(t, candidate.validateLoad(newCtx, newInfo, collection))
		require.ErrorIs(t, base.AdoptReadState(candidate), injected)
		require.Equal(t, wantOldBinlog, mgr.GetLoadedBinlogSize())
		require.Equal(t, wantOldBinlog, base.binlogSize.Load())
		require.Equal(t, wantOldRelated, GetSegmentRelatedDataSize(base))
		require.Equal(t, wantOldRelated, GetSegmentRelatedDataSize(oldRead))

		base.Release(t.Context())
		require.Zero(t, mgr.GetLoadedBinlogSize())
	})

	t.Run("concurrent AdoptReadState and Release never race, leak, or underflow", func(t *testing.T) {
		defer mockey.Mock(segcore.AdoptSealedReadState).Return(nil).Build().UnPatch()
		for iter := 0; iter < 50; iter++ {
			mgr := NewSegmentManager()
			initInfo := &querypb.SegmentLoadInfo{
				SegmentID:      int64(1000 + iter),
				StorageVersion: storage.StorageV3,
				ManifestPath:   packed.MarshalManifestPath("/tmp/race", 1),
				Stats:          &datapb.Statistics{InsertBinlogSize: 55300000},
			}
			base := &LocalSegment{
				baseSegment: baseSegment{
					segmentType: SegmentTypeSealed,
					loadInfo:    atomic.NewPointer(initInfo),
				},
				manager:         mgr,
				ptrLock:         state.NewLoadStateLock(state.LoadStateDataLoaded),
				csegment:        &readinessNativeSegment{hasFieldData: true},
				binlogSize:      atomic.NewInt64(0),
				relatedDataSize: atomic.NewInt64(-1),
				insertCount:     atomic.NewInt64(0),
			}
			recordLoadedSegmentSize(t.Context(), base)
			require.EqualValues(t, 55300000, mgr.GetLoadedBinlogSize())

			shrinkRead := &sealedReadState{
				Segment:            base,
				parent:             base,
				native:             &readinessNativeSegment{hasFieldData: true},
				binlogSize:         5300000,
				hasBinlogSize:      true,
				relatedDataSize:    1200000,
				hasRelatedDataSize: true,
			}
			growRead := &sealedReadState{
				Segment:            base,
				parent:             base,
				native:             &readinessNativeSegment{hasFieldData: true},
				binlogSize:         80000000,
				hasBinlogSize:      true,
				relatedDataSize:    20000000,
				hasRelatedDataSize: true,
			}

			start := make(chan struct{})
			var wg sync.WaitGroup
			wg.Add(3)
			go func() {
				defer wg.Done()
				<-start
				_ = base.AdoptReadState(shrinkRead)
			}()
			go func() {
				defer wg.Done()
				<-start
				_ = base.AdoptReadState(growRead)
			}()
			go func() {
				defer wg.Done()
				<-start
				base.Release(t.Context())
			}()
			close(start)
			wg.Wait()

			require.Zero(t, base.binlogSize.Load())
			require.Zero(t, mgr.GetLoadedBinlogSize())
		}
	})
}
