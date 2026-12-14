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

package loadresource

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestEstimateIndexLoadResourceDoesNotReadIndexFiles(t *testing.T) {
	field := &schemapb.FieldSchema{
		FieldID:  100,
		Name:     "vec",
		DataType: schemapb.DataType_FloatVector,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.DimKey, Value: "128"},
		},
	}
	index := &querypb.FieldIndexInfo{
		FieldID:   100,
		IndexID:   10,
		BuildID:   11,
		IndexSize: 1024 * 1024,
		NumRows:   1000,
		IndexParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "HNSW"},
			{Key: common.MetricTypeKey, Value: "L2"},
		},
		IndexFilePaths: []string{"/path/that/must/not/exist/index_file"},
	}

	usage, err := EstimateIndexLoadResource(context.Background(), field, index)

	require.NoError(t, err)
	require.NotZero(t, usage.FinalMemoryBytes)
	require.True(t, usage.HasRawData)

	index.IndexParams = append(index.IndexParams, &commonpb.KeyValuePair{Key: common.EvictableKey, Value: "false"})
	segment.IndexInfos = []*querypb.FieldIndexInfo{index}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{field}}
	loading, err := EstimateSegmentLoadingResource(t.Context(), schema, segment, SegmentLoadingEstimateOptions{}, nil)
	require.NoError(t, err)
	require.Equal(t, usage.MaxMemoryBytes, loading.MemoryBytes)

	tiered, err := EstimateSegmentLoadingResource(t.Context(), schema, segment, SegmentLoadingEstimateOptions{TieredEvictionEnabled: true}, nil)
	require.NoError(t, err)
	require.Zero(t, tiered.MemoryBytes)
	require.Zero(t, tiered.DiskBytes)
}

func TestEstimateIndexLoadResourceWithRunner(t *testing.T) {
	field := &schemapb.FieldSchema{
		FieldID:  100,
		Name:     "vec",
		DataType: schemapb.DataType_FloatVector,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.DimKey, Value: "128"},
		},
	}
	index := &querypb.FieldIndexInfo{
		FieldID:   100,
		IndexID:   10,
		BuildID:   11,
		IndexSize: 1024 * 1024,
		NumRows:   1000,
		IndexParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "HNSW"},
			{Key: common.MetricTypeKey, Value: "L2"},
		},
	}
	calls := 0
	runner := func(fn func() error) error {
		calls++
		return fn()
	}

	usage, err := EstimateIndexLoadResourceWithRunner(context.Background(), field, index, runner)

	require.NoError(t, err)
	require.NotZero(t, usage.FinalMemoryBytes)
	require.Equal(t, 1, calls)
}

func TestBuildCLoadIndexInfoPreservesIndexNumRows(t *testing.T) {
	field := &schemapb.FieldSchema{
		FieldID:  100,
		Name:     "vec",
		DataType: schemapb.DataType_FloatVector,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.DimKey, Value: "128"},
		},
	}
	index := &querypb.FieldIndexInfo{
		FieldID:   100,
		IndexID:   10,
		BuildID:   11,
		IndexSize: 1024 * 1024,
		IndexParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "HNSW"},
			{Key: common.MetricTypeKey, Value: "L2"},
		},
	}

	info, err := buildCLoadIndexInfo(field, index)

	require.NoError(t, err)
	require.Zero(t, info.GetNumRows())
}

func TestBuildCLoadIndexInfoOmitsArtifactLocation(t *testing.T) {
	field := &schemapb.FieldSchema{
		FieldID:  100,
		Name:     "vec",
		DataType: schemapb.DataType_FloatVector,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.DimKey, Value: "128"},
		},
	}
	index := &querypb.FieldIndexInfo{
		FieldID:               100,
		IndexID:               10,
		BuildID:               11,
		IndexSize:             1024 * 1024,
		IndexFilePaths:        []string{"a", "b"},
		IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED,
		IndexParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "HNSW"},
			{Key: common.MetricTypeKey, Value: "L2"},
		},
	}

	info, err := buildCLoadIndexInfo(field, index)

	require.NoError(t, err)
	require.Empty(t, info.GetIndexFiles())
	require.Zero(t, info.GetIndexID())
	require.Zero(t, info.GetIndexBuildID())
	require.Zero(t, info.GetIndexStorePathVersion())
	require.EqualValues(t, index.GetIndexSize(), info.GetIndexFileSize())
}

func TestBuildCLoadIndexInfoResolvesMmap(t *testing.T) {
	paramtable.Init()

	t.Run("explicit disable takes precedence", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapVectorIndex.Key, "true")
		defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapVectorIndex.Key)

		info, err := buildCLoadIndexInfo(
			&schemapb.FieldSchema{DataType: schemapb.DataType_FloatVector},
			&querypb.FieldIndexInfo{IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "IVF_FLAT"},
				{Key: common.MmapEnabledKey, Value: "false"},
			}},
		)

		require.NoError(t, err)
		require.False(t, info.GetEnableMmap())
	})

	t.Run("global defaults apply to supported indexes", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapScalarIndex.Key, "true")
		defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapScalarIndex.Key)

		info, err := buildCLoadIndexInfo(
			&schemapb.FieldSchema{DataType: schemapb.DataType_String},
			&querypb.FieldIndexInfo{IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "INVERTED"},
			}},
		)

		require.NoError(t, err)
		require.True(t, info.GetEnableMmap())
	})
}

func TestBuildCLoadIndexInfoResolvesWarmup(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.TieredWarmupScalarIndex.Key, common.WarmupAsync)
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.TieredWarmupScalarIndex.Key)

	t.Run("index setting takes precedence", func(t *testing.T) {
		info, err := buildCLoadIndexInfo(
			&schemapb.FieldSchema{DataType: schemapb.DataType_String},
			&querypb.FieldIndexInfo{IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "INVERTED"},
				{Key: common.WarmupKey, Value: common.WarmupDisable},
			}},
		)

		require.NoError(t, err)
		require.Equal(t, common.WarmupDisable, info.GetIndexParams()[common.WarmupKey])
	})

	t.Run("global setting is the fallback", func(t *testing.T) {
		info, err := buildCLoadIndexInfo(
			&schemapb.FieldSchema{DataType: schemapb.DataType_String},
			&querypb.FieldIndexInfo{IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "INVERTED"},
			}},
		)

		require.NoError(t, err)
		require.Equal(t, common.WarmupAsync, info.GetIndexParams()[common.WarmupKey])
	})
}

func TestEstimateIndexLoadResourceReturnsErrorWithoutIndexType(t *testing.T) {
	field := &schemapb.FieldSchema{
		FieldID:  100,
		Name:     "vec",
		DataType: schemapb.DataType_FloatVector,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.DimKey, Value: "128"},
		},
	}
	index := &querypb.FieldIndexInfo{
		FieldID:   100,
		IndexID:   10,
		BuildID:   11,
		IndexSize: 1024 * 1024,
		NumRows:   1000,
	}

	usage, err := EstimateIndexLoadResource(context.Background(), field, index)

	require.Error(t, err)
	require.Zero(t, usage)
}

func TestSTLSortMmapAdmission(t *testing.T) {
	paramtable.Init()
	key := paramtable.Get().QueryNodeCfg.MmapScalarIndex.Key
	original := paramtable.Get().QueryNodeCfg.MmapScalarIndex.GetValue()
	t.Cleanup(func() { paramtable.Get().Save(key, original) })
	for _, global := range []string{"false", "true"} {
		for _, explicit := range []string{"", "false", "true"} {
			t.Run("global="+global+"/explicit="+explicit, func(t *testing.T) {
				paramtable.Get().Save(key, global)
				index := &querypb.FieldIndexInfo{
					IndexSize: 1024 * 1024, NumRows: 1024, CurrentScalarIndexVersion: 3,
					IndexParams:    []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "STL_SORT"}},
					IndexFilePaths: []string{"/must/not/read/index.v3"},
				}
				if explicit != "" {
					index.IndexParams = append(index.IndexParams, &commonpb.KeyValuePair{Key: common.MmapEnabledKey, Value: explicit})
				}
				want := global == "true"
				if explicit != "" {
					want = explicit == "true"
				}
				field := &schemapb.FieldSchema{FieldID: 100, Name: "value", DataType: schemapb.DataType_Int64}
				info, err := buildCLoadIndexInfo(field, index)
				require.NoError(t, err)
				require.Equal(t, want, info.GetEnableMmap())
				usage, err := EstimateIndexLoadResource(context.Background(), field, index)
				require.NoError(t, err)
				if want {
					require.EqualValues(t, index.IndexSize, usage.FinalDiskBytes)
					require.Less(t, usage.FinalMemoryBytes, uint64(index.IndexSize))
				} else {
					require.Zero(t, usage.FinalDiskBytes)
					require.GreaterOrEqual(t, usage.FinalMemoryBytes, uint64(index.IndexSize))
				}
			})
		}
	}
}

func TestBuildCLoadIndexInfoPreservesEncryptionState(t *testing.T) {
	paramtable.Init()
	for _, state := range []indexpb.IndexEncryptionState{indexpb.IndexEncryptionState_INDEX_ENCRYPTION_UNKNOWN, indexpb.IndexEncryptionState_INDEX_ENCRYPTION_PLAIN, indexpb.IndexEncryptionState_INDEX_ENCRYPTION_ENCRYPTED} {
		info, err := buildCLoadIndexInfo(&schemapb.FieldSchema{FieldID: 100, DataType: schemapb.DataType_Int64}, &querypb.FieldIndexInfo{EncryptionState: state, IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "STL_SORT"}}})
		require.NoError(t, err)
		require.Equal(t, state, info.GetEncryptionState())
	}
}
