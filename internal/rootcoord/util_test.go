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

package rootcoord

import (
	"context"
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestCheckTimeTickLagExceededUsesConnectedDataNodeMetrics(t *testing.T) {
	mixCoord := mocks.NewMixCoord(t)
	mixCoord.EXPECT().GetQueryCoordTopology(mock.Anything, mock.Anything).
		Return(&metricsinfo.QueryCoordTopology{}, nil).Once()
	mixCoord.EXPECT().GetConnectedDataNodeMetrics(mock.Anything, mock.Anything).
		Return([]metricsinfo.DataNodeInfos{}, nil).Once()

	require.NoError(t, CheckTimeTickLagExceeded(context.Background(), mixCoord, time.Second))
}

func Test_getTravelTs(t *testing.T) {
	type args struct {
		req TimeTravelRequest
	}
	tests := []struct {
		name string
		args args
		want Timestamp
	}{
		{args: args{req: &milvuspb.HasCollectionRequest{}}, want: typeutil.MaxTimestamp},
		{args: args{req: &milvuspb.DescribeCollectionRequest{TimeStamp: 100}}, want: 100},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equalf(t, tt.want, getTravelTs(tt.args.req), "getTravelTs(%v)", tt.args.req)
		})
	}
}

func Test_isMaxTs(t *testing.T) {
	type args struct {
		ts Timestamp
	}
	tests := []struct {
		name string
		args args
		want bool
	}{
		{args: args{ts: typeutil.MaxTimestamp}, want: true},
		{args: args{ts: typeutil.ZeroTimestamp}, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equalf(t, tt.want, isMaxTs(tt.args.ts), "isMaxTs(%v)", tt.args.ts)
		})
	}
}

func Test_getCollectionRateLimitConfig(t *testing.T) {
	type args struct {
		properties map[string]string
		configKey  string
	}

	configMap := map[string]string{
		common.CollectionInsertRateMaxKey:   "5",
		common.CollectionInsertRateMinKey:   "5",
		common.CollectionDeleteRateMaxKey:   "5",
		common.CollectionDeleteRateMinKey:   "5",
		common.CollectionBulkLoadRateMaxKey: "5",
		common.CollectionBulkLoadRateMinKey: "5",
		common.CollectionQueryRateMaxKey:    "5",
		common.CollectionQueryRateMinKey:    "5",
		common.CollectionSearchRateMaxKey:   "5",
		common.CollectionSearchRateMinKey:   "5",
		common.CollectionDiskQuotaKey:       "5",
	}

	tests := []struct {
		name string
		args args
		want float64
	}{
		{
			name: "test CollectionInsertRateMaxKey",
			args: args{
				properties: configMap,
				configKey:  common.CollectionInsertRateMaxKey,
			},
			want: float64(5 * 1024 * 1024),
		},
		{
			name: "test CollectionInsertRateMinKey",
			args: args{
				properties: configMap,
				configKey:  common.CollectionInsertRateMinKey,
			},
			want: float64(5 * 1024 * 1024),
		},
		{
			name: "test CollectionDeleteRateMaxKey",
			args: args{
				properties: configMap,
				configKey:  common.CollectionDeleteRateMaxKey,
			},
			want: float64(5 * 1024 * 1024),
		},

		{
			name: "test CollectionDeleteRateMinKey",
			args: args{
				properties: configMap,
				configKey:  common.CollectionDeleteRateMinKey,
			},
			want: float64(5 * 1024 * 1024),
		},
		{
			name: "test CollectionBulkLoadRateMaxKey",
			args: args{
				properties: configMap,
				configKey:  common.CollectionBulkLoadRateMaxKey,
			},
			want: float64(5 * 1024 * 1024),
		},

		{
			name: "test CollectionBulkLoadRateMinKey",
			args: args{
				properties: configMap,
				configKey:  common.CollectionBulkLoadRateMinKey,
			},
			want: float64(5 * 1024 * 1024),
		},

		{
			name: "test CollectionQueryRateMaxKey",
			args: args{
				properties: configMap,
				configKey:  common.CollectionQueryRateMaxKey,
			},
			want: float64(5),
		},

		{
			name: "test CollectionQueryRateMinKey",
			args: args{
				properties: configMap,
				configKey:  common.CollectionQueryRateMinKey,
			},
			want: float64(5),
		},

		{
			name: "test CollectionSearchRateMaxKey",
			args: args{
				properties: configMap,
				configKey:  common.CollectionSearchRateMaxKey,
			},
			want: float64(5),
		},

		{
			name: "test CollectionSearchRateMinKey",
			args: args{
				properties: configMap,
				configKey:  common.CollectionSearchRateMinKey,
			},
			want: float64(5),
		},

		{
			name: "test CollectionDiskQuotaKey",
			args: args{
				properties: configMap,
				configKey:  common.CollectionDiskQuotaKey,
			},
			want: float64(5 * 1024 * 1024),
		},

		{
			name: "test invalid config value",
			args: args{
				properties: map[string]string{common.CollectionDiskQuotaKey: "invalid value"},
				configKey:  common.CollectionDiskQuotaKey,
			},
			want: Params.QuotaConfig.DiskQuotaPerCollection.GetAsFloat(),
		},
		{
			name: "test empty config item",
			args: args{
				properties: map[string]string{},
				configKey:  common.CollectionDiskQuotaKey,
			},
			want: Params.QuotaConfig.DiskQuotaPerCollection.GetAsFloat(),
		},

		{
			name: "test unknown config item",
			args: args{
				properties: configMap,
				configKey:  "",
			},
			want: 0,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := getCollectionRateLimitConfig(tt.args.properties, tt.args.configKey)

			if got != tt.want {
				t.Errorf("getCollectionRateLimitConfig() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestGetRateLimitConfigErr(t *testing.T) {
	key := common.CollectionQueryRateMaxKey
	t.Run("negative value", func(t *testing.T) {
		v := getRateLimitConfig(map[string]string{
			key: "-1",
		}, key, 1)
		assert.EqualValues(t, 1, v)
	})

	t.Run("valid value", func(t *testing.T) {
		v := getRateLimitConfig(map[string]string{
			key: "1",
		}, key, 100)
		assert.EqualValues(t, 1, v)
	})

	t.Run("not exist value", func(t *testing.T) {
		v := getRateLimitConfig(map[string]string{
			key: "1",
		}, "b", 100)
		assert.EqualValues(t, 100, v)
	})
}

func TestGetRateLimitConfigNumericBounds(t *testing.T) {
	const fallback = 17.0
	for _, tc := range []struct {
		name, key, value string
		want             float64
	}{
		{"nan", common.CollectionSearchRateMaxKey, "NaN", fallback},
		{"positive infinity", common.CollectionInsertRateMaxKey, "+Inf", fallback},
		{"negative infinity", common.CollectionInsertRateMaxKey, "-Inf", fallback},
		{"conversion overflow", common.CollectionInsertRateMaxKey, "1e307", fallback},
		{"zero", common.CollectionInsertRateMaxKey, "0", 0},
		{"unlimited", common.CollectionQueryRateMaxKey, strconv.FormatFloat(math.MaxFloat64, 'g', -1, 64), math.MaxFloat64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, getRateLimitConfig(map[string]string{tc.key: tc.value}, tc.key, fallback))
		})
	}
}

func TestIsSubsetOfProperties(t *testing.T) {
	type args struct {
		src    []*commonpb.KeyValuePair
		target []*commonpb.KeyValuePair
	}
	tests := []struct {
		name string
		args args
		want bool
	}{
		{
			name: "empty src and empty target",
			args: args{
				src:    []*commonpb.KeyValuePair{},
				target: []*commonpb.KeyValuePair{},
			},
			want: true,
		},
		{
			name: "empty src with non-empty target",
			args: args{
				src: []*commonpb.KeyValuePair{},
				target: []*commonpb.KeyValuePair{
					{Key: "key1", Value: "value1"},
				},
			},
			want: true,
		},
		{
			name: "non-empty src with empty target",
			args: args{
				src: []*commonpb.KeyValuePair{
					{Key: "key1", Value: "value1"},
				},
				target: []*commonpb.KeyValuePair{},
			},
			want: false,
		},
		{
			name: "src is subset of target - single pair",
			args: args{
				src: []*commonpb.KeyValuePair{
					{Key: "key1", Value: "value1"},
				},
				target: []*commonpb.KeyValuePair{
					{Key: "key1", Value: "value1"},
					{Key: "key2", Value: "value2"},
				},
			},
			want: true,
		},
		{
			name: "src is subset of target - multiple pairs",
			args: args{
				src: []*commonpb.KeyValuePair{
					{Key: "key1", Value: "value1"},
					{Key: "key3", Value: "value3"},
				},
				target: []*commonpb.KeyValuePair{
					{Key: "key1", Value: "value1"},
					{Key: "key2", Value: "value2"},
					{Key: "key3", Value: "value3"},
				},
			},
			want: true,
		},
		{
			name: "src equals target",
			args: args{
				src: []*commonpb.KeyValuePair{
					{Key: "key1", Value: "value1"},
					{Key: "key2", Value: "value2"},
				},
				target: []*commonpb.KeyValuePair{
					{Key: "key1", Value: "value1"},
					{Key: "key2", Value: "value2"},
				},
			},
			want: true,
		},
		{
			name: "src key not in target",
			args: args{
				src: []*commonpb.KeyValuePair{
					{Key: "key1", Value: "value1"},
					{Key: "key_missing", Value: "value_missing"},
				},
				target: []*commonpb.KeyValuePair{
					{Key: "key1", Value: "value1"},
					{Key: "key2", Value: "value2"},
				},
			},
			want: false,
		},
		{
			name: "src key exists but value differs",
			args: args{
				src: []*commonpb.KeyValuePair{
					{Key: "key1", Value: "value1"},
					{Key: "key2", Value: "different_value"},
				},
				target: []*commonpb.KeyValuePair{
					{Key: "key1", Value: "value1"},
					{Key: "key2", Value: "value2"},
				},
			},
			want: false,
		},
		{
			name: "duplicate keys in src - all match target",
			args: args{
				src: []*commonpb.KeyValuePair{
					{Key: "key1", Value: "value1"},
					{Key: "key1", Value: "value1"},
				},
				target: []*commonpb.KeyValuePair{
					{Key: "key1", Value: "value1"},
					{Key: "key2", Value: "value2"},
				},
			},
			want: true,
		},
		{
			name: "duplicate keys in target - src subset",
			args: args{
				src: []*commonpb.KeyValuePair{
					{Key: "key1", Value: "value1"},
				},
				target: []*commonpb.KeyValuePair{
					{Key: "key1", Value: "value1"},
					{Key: "key1", Value: "value1"},
					{Key: "key2", Value: "value2"},
				},
			},
			want: true,
		},
		{
			name: "empty string values",
			args: args{
				src: []*commonpb.KeyValuePair{
					{Key: "key1", Value: ""},
				},
				target: []*commonpb.KeyValuePair{
					{Key: "key1", Value: ""},
					{Key: "key2", Value: "value2"},
				},
			},
			want: true,
		},
		{
			name: "empty string value mismatch",
			args: args{
				src: []*commonpb.KeyValuePair{
					{Key: "key1", Value: ""},
				},
				target: []*commonpb.KeyValuePair{
					{Key: "key1", Value: "value1"},
				},
			},
			want: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := IsSubsetOfProperties(tt.args.src, tt.args.target)
			assert.Equal(t, tt.want, got)
		})
	}
}

func Test_maxAssignedFieldIDFromSchema(t *testing.T) {
	type args struct {
		schema *schemapb.CollectionSchema
	}
	tests := []struct {
		name string
		args args
		want int64
	}{
		{
			name: "collection with max field ID in struct array sub-field",
			args: args{
				schema: &schemapb.CollectionSchema{
					Fields: []*schemapb.FieldSchema{
						{FieldID: common.StartOfUserFieldID},
					},
					StructArrayFields: []*schemapb.StructArrayFieldSchema{
						{
							FieldID: common.StartOfUserFieldID + 1,
							Fields: []*schemapb.FieldSchema{
								{FieldID: common.StartOfUserFieldID + 2},
								{FieldID: common.StartOfUserFieldID + 10},
							},
						},
					},
				},
			},
			want: common.StartOfUserFieldID + 10,
		},
		{
			name: "collection with multiple struct array fields",
			args: args{
				schema: &schemapb.CollectionSchema{
					Fields: []*schemapb.FieldSchema{
						{FieldID: common.StartOfUserFieldID},
					},
					StructArrayFields: []*schemapb.StructArrayFieldSchema{
						{
							FieldID: common.StartOfUserFieldID + 1,
							Fields: []*schemapb.FieldSchema{
								{FieldID: common.StartOfUserFieldID + 2},
							},
						},
						{
							FieldID: common.StartOfUserFieldID + 5,
							Fields: []*schemapb.FieldSchema{
								{FieldID: common.StartOfUserFieldID + 6},
								{FieldID: common.StartOfUserFieldID + 7},
							},
						},
					},
				},
			},
			want: common.StartOfUserFieldID + 7,
		},
		{
			name: "collection with max_field_id property after field drop",
			args: args{
				schema: &schemapb.CollectionSchema{
					Fields: []*schemapb.FieldSchema{
						{FieldID: common.StartOfUserFieldID},     // 100
						{FieldID: common.StartOfUserFieldID + 1}, // 101
					},
					Properties: []*commonpb.KeyValuePair{
						{Key: common.MaxFieldIDKey, Value: "102"},
					},
				},
			},
			want: common.StartOfUserFieldID + 2, // 102, not 101
		},
		{
			name: "max_field_id property smaller than current fields",
			args: args{
				schema: &schemapb.CollectionSchema{
					Fields: []*schemapb.FieldSchema{
						{FieldID: common.StartOfUserFieldID},     // 100
						{FieldID: common.StartOfUserFieldID + 5}, // 105
					},
					Properties: []*commonpb.KeyValuePair{
						{Key: common.MaxFieldIDKey, Value: "102"},
					},
				},
			},
			want: common.StartOfUserFieldID + 5, // 105, current fields dominate
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := maxAssignedFieldIDFromSchema(tt.args.schema)
			assert.Equal(t, tt.want, got)
		})
	}
}

func Test_nextFunctionID(t *testing.T) {
	type args struct {
		coll *model.Collection
	}
	tests := []struct {
		name string
		args args
		want int64
	}{
		{
			name: "empty functions list returns StartOfUserFunctionID+1",
			args: args{
				coll: &model.Collection{
					Functions: nil,
				},
			},
			want: common.StartOfUserFunctionID + 1,
		},
		{
			name: "single function returns its ID+1",
			args: args{
				coll: &model.Collection{
					Functions: []*model.Function{
						{ID: common.StartOfUserFunctionID + 5},
					},
				},
			},
			want: common.StartOfUserFunctionID + 6,
		},
		{
			name: "multiple functions returns max ID+1",
			args: args{
				coll: &model.Collection{
					Functions: []*model.Function{
						{ID: common.StartOfUserFunctionID + 3},
						{ID: common.StartOfUserFunctionID + 10},
						{ID: common.StartOfUserFunctionID + 7},
					},
				},
			},
			want: common.StartOfUserFunctionID + 11,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := nextFunctionID(tt.args.coll)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestCheckStructArrayFieldSchema_NullableValidation(t *testing.T) {
	t.Run("nullable struct with nullable sub-field passes", func(t *testing.T) {
		schemas := []*schemapb.StructArrayFieldSchema{
			{
				Name:     "my_struct",
				Nullable: true,
				Fields: []*schemapb.FieldSchema{
					{
						Name:        "sub_a",
						DataType:    schemapb.DataType_Array,
						ElementType: schemapb.DataType_Int32,
						Nullable:    true,
						TypeParams:  []*commonpb.KeyValuePair{{Key: "max_capacity", Value: "100"}},
					},
				},
			},
		}
		err := checkStructArrayFieldSchema(schemas)
		assert.NoError(t, err)
	})

	t.Run("non-nullable struct rejects nullable sub-field", func(t *testing.T) {
		schemas := []*schemapb.StructArrayFieldSchema{
			{
				Name:     "my_struct",
				Nullable: false,
				Fields: []*schemapb.FieldSchema{
					{
						Name:        "sub_a",
						DataType:    schemapb.DataType_Array,
						ElementType: schemapb.DataType_Int32,
						Nullable:    true,
						TypeParams:  []*commonpb.KeyValuePair{{Key: "max_capacity", Value: "100"}},
					},
				},
			},
		}
		err := checkStructArrayFieldSchema(schemas)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "cannot be nullable individually")
		assert.Contains(t, err.Error(), "my_struct")
		assert.Contains(t, err.Error(), "sub_a")
	})

	t.Run("non-nullable struct with non-nullable sub-field passes", func(t *testing.T) {
		schemas := []*schemapb.StructArrayFieldSchema{
			{
				Name:     "my_struct",
				Nullable: false,
				Fields: []*schemapb.FieldSchema{
					{
						Name:        "sub_a",
						DataType:    schemapb.DataType_Array,
						ElementType: schemapb.DataType_Int32,
						TypeParams:  []*commonpb.KeyValuePair{{Key: "max_capacity", Value: "100"}},
					},
				},
			},
		}
		err := checkStructArrayFieldSchema(schemas)
		assert.NoError(t, err)
	})
}

// checkStructArrayFieldSchema also runs on stored structs, whose sub-fields may
// carry enable_match or enable_analyzer from an earlier version; the callers
// check only user input with schemautil.ValidateStructSubFieldTextMatch.
func TestCheckStructArrayFieldSchemaAcceptsStoredTextMatch(t *testing.T) {
	for _, key := range []string{common.EnableMatchKey, common.EnableAnalyzerKey} {
		require.NoError(t, checkStructArrayFieldSchema([]*schemapb.StructArrayFieldSchema{{
			Name: "s", Fields: []*schemapb.FieldSchema{{
				Name: "s[tag]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.MaxCapacityKey, Value: "4"},
					{Key: common.MaxLengthKey, Value: "16"},
					{Key: key, Value: "true"},
				},
			}},
		}}))
	}
}

func TestCheckStructArrayFieldSchemaMaxCapacityFollowsProxyConfig(t *testing.T) {
	field := &schemapb.FieldSchema{
		Name: "s[a]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64,
		TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "5000"}},
	}
	schemas := []*schemapb.StructArrayFieldSchema{{Name: "s", Fields: []*schemapb.FieldSchema{field}}}

	paramtable.Get().Save(Params.ProxyCfg.MaxArrayCapacity.Key, "8192")
	defer paramtable.Get().Reset(Params.ProxyCfg.MaxArrayCapacity.Key)
	require.NoError(t, checkStructArrayFieldSchema(schemas))

	paramtable.Get().Save(Params.ProxyCfg.MaxArrayCapacity.Key, "4096")
	require.ErrorContains(t, checkStructArrayFieldSchema(schemas), "should be in (0, 4096]")
}

func TestCheckStructArrayFieldSchema_MaxCapacityValidation(t *testing.T) {
	t.Run("missing max_capacity is rejected", func(t *testing.T) {
		schemas := []*schemapb.StructArrayFieldSchema{
			{
				Name: "my_struct",
				Fields: []*schemapb.FieldSchema{
					{
						Name:        "sub_a",
						DataType:    schemapb.DataType_Array,
						ElementType: schemapb.DataType_Int32,
					},
				},
			},
		}

		err := checkStructArrayFieldSchema(schemas)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "type param(max_capacity) should be specified")
		assert.Contains(t, err.Error(), "my_struct")
		assert.Contains(t, err.Error(), "sub_a")
	})

	t.Run("different max_capacity values in same struct are rejected", func(t *testing.T) {
		schemas := []*schemapb.StructArrayFieldSchema{
			{
				Name: "my_struct",
				Fields: []*schemapb.FieldSchema{
					{
						Name:        "sub_a",
						DataType:    schemapb.DataType_Array,
						ElementType: schemapb.DataType_Int32,
						TypeParams:  []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "100"}},
					},
					{
						Name:        "sub_b",
						DataType:    schemapb.DataType_ArrayOfVector,
						ElementType: schemapb.DataType_FloatVector,
						TypeParams: []*commonpb.KeyValuePair{
							{Key: common.DimKey, Value: "128"},
							{Key: common.MaxCapacityKey, Value: "200"},
						},
					},
				},
			},
		}

		err := checkStructArrayFieldSchema(schemas)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "same max_capacity")
		assert.Contains(t, err.Error(), "my_struct")
		assert.Contains(t, err.Error(), "sub_b")
	})

	t.Run("nested array is supported", func(t *testing.T) {
		schemas := []*schemapb.StructArrayFieldSchema{
			{
				Name: "my_struct",
				Fields: []*schemapb.FieldSchema{
					{
						Name:        "nested",
						DataType:    schemapb.DataType_Array,
						ElementType: schemapb.DataType_Array,
						TypeSchema: &schemapb.TypeSchema{
							TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "100"}},
							Kind: &schemapb.TypeSchema_ArrayElement{ArrayElement: &schemapb.TypeSchema{
								TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "10"}},
								Kind: &schemapb.TypeSchema_ArrayElement{ArrayElement: &schemapb.TypeSchema{
									Kind: &schemapb.TypeSchema_LeafType{LeafType: schemapb.DataType_Int32},
								}},
							}},
						},
					},
					{
						Name:        "legacy",
						DataType:    schemapb.DataType_Array,
						ElementType: schemapb.DataType_Int32,
						TypeParams:  []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "100"}},
					},
				},
			},
		}

		require.NoError(t, checkStructArrayFieldSchema(schemas))
	})
}

func Test_updateMaxFieldIDProperty(t *testing.T) {
	t.Run("add to empty properties", func(t *testing.T) {
		props := updateMaxFieldIDProperty(nil, 105)
		assert.Len(t, props, 1)
		assert.Equal(t, common.MaxFieldIDKey, props[0].Key)
		assert.Equal(t, "105", props[0].Value)
	})

	t.Run("update existing property", func(t *testing.T) {
		props := []*commonpb.KeyValuePair{
			{Key: "other_key", Value: "other_value"},
			{Key: common.MaxFieldIDKey, Value: "100"},
		}
		result := updateMaxFieldIDProperty(props, 105)
		assert.Len(t, result, 2)
		assert.Equal(t, "105", result[1].Value)
	})

	t.Run("update existing property does not mutate original", func(t *testing.T) {
		original := &commonpb.KeyValuePair{Key: common.MaxFieldIDKey, Value: "100"}
		props := []*commonpb.KeyValuePair{
			{Key: "other_key", Value: "other_value"},
			original,
		}
		result := updateMaxFieldIDProperty(props, 105)
		assert.Len(t, result, 2)
		assert.Equal(t, "105", result[1].Value)
		// verify original is NOT modified
		assert.Equal(t, "100", original.Value)
	})

	t.Run("append to non-empty properties", func(t *testing.T) {
		props := []*commonpb.KeyValuePair{
			{Key: "other_key", Value: "other_value"},
		}
		result := updateMaxFieldIDProperty(props, 103)
		assert.Len(t, result, 2)
		assert.Equal(t, common.MaxFieldIDKey, result[1].Key)
		assert.Equal(t, "103", result[1].Value)
	})
}

func TestCheckFieldSchemaNestedArrayTypeRepresentation(t *testing.T) {
	nestedField := func(rootCapacity, elementCapacity string) *schemapb.FieldSchema {
		return &schemapb.FieldSchema{
			Name:        "nested_array",
			DataType:    schemapb.DataType_Array,
			ElementType: schemapb.DataType_Array,
			TypeSchema: &schemapb.TypeSchema{
				TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: rootCapacity}},
				Kind: &schemapb.TypeSchema_ArrayElement{
					ArrayElement: &schemapb.TypeSchema{
						TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: elementCapacity}},
						Kind: &schemapb.TypeSchema_ArrayElement{
							ArrayElement: &schemapb.TypeSchema{
								Kind: &schemapb.TypeSchema_LeafType{LeafType: schemapb.DataType_Int64},
							},
						},
					},
				},
			},
		}
	}

	require.ErrorContains(t, checkFieldSchema([]*schemapb.FieldSchema{nestedField("32", "16")}), "nested array can only be in a struct array field")
	checkNested := func(field *schemapb.FieldSchema) error {
		return checkStructArrayFieldSchema([]*schemapb.StructArrayFieldSchema{{
			Name: "items", Fields: []*schemapb.FieldSchema{field},
		}})
	}
	require.NoError(t, checkNested(nestedField("32", "16")))

	matchingMirror := nestedField("32", "16")
	matchingMirror.TypeParams = []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "32"}}
	require.NoError(t, checkNested(matchingMirror))

	conflictingMirror := nestedField("32", "16")
	conflictingMirror.TypeParams = []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "64"}}
	err := checkNested(conflictingMirror)
	require.ErrorContains(t, err, "must match type_schema root capacity")

	invalidRepresentation := nestedField("32", "16")
	invalidRepresentation.DataType = schemapb.DataType_None
	invalidRepresentation.ElementType = schemapb.DataType_None
	err = checkNested(invalidRepresentation)
	require.ErrorContains(t, err, "must specify data_type Array and element_type Array")

	tooLarge := strconv.FormatInt(Params.ProxyCfg.MaxArrayCapacity.GetAsInt64()+1, 10)
	err = checkNested(nestedField(tooLarge, "16"))
	require.ErrorContains(t, err, "maximum capacity")

	err = checkNested(nestedField("32", tooLarge))
	require.ErrorContains(t, err, "maximum capacity")
}

func TestCheckStructArrayFieldSchemaNestedNullable(t *testing.T) {
	newField := func(row, element, leaf bool) *schemapb.FieldSchema {
		return &schemapb.FieldSchema{
			Name: "nested", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Array,
			Nullable: row, ElementNullable: element,
			TypeSchema: &schemapb.TypeSchema{
				Nullable: row, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "32"}},
				Kind: &schemapb.TypeSchema_ArrayElement{ArrayElement: &schemapb.TypeSchema{
					Nullable: element, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}},
					Kind: &schemapb.TypeSchema_ArrayElement{ArrayElement: &schemapb.TypeSchema{
						Nullable: leaf, Kind: &schemapb.TypeSchema_LeafType{LeafType: schemapb.DataType_Int64},
					}},
				}},
			},
		}
	}
	check := func(row bool, field *schemapb.FieldSchema) error {
		return checkStructArrayFieldSchema([]*schemapb.StructArrayFieldSchema{{
			Name: "items", Nullable: row, Fields: []*schemapb.FieldSchema{field},
		}})
	}
	for _, row := range []bool{false, true} {
		for _, element := range []bool{false, true} {
			for _, leaf := range []bool{false, true} {
				require.NoError(t, check(row, newField(row, element, leaf)))
			}
		}
	}
	field := newField(true, true, true)
	field.TypeSchema.Nullable = false
	require.ErrorContains(t, check(true, field), "root nullable=false must match field nullable=true")
	field = newField(true, true, true)
	field.TypeSchema.GetArrayElement().Nullable = false
	require.ErrorContains(t, check(true, field), "inner nullable=false must match element_nullable=true")
	field = newField(true, true, true)
	field.TypeSchema.GetArrayElement().GetArrayElement().Kind = &schemapb.TypeSchema_ArrayElement{ArrayElement: &schemapb.TypeSchema{Kind: &schemapb.TypeSchema_LeafType{LeafType: schemapb.DataType_Int64}}}
	require.ErrorContains(t, check(true, field), "supports exactly one nested array level")
	field = newField(true, true, true)
	field.Nullable = false
	require.ErrorContains(t, check(true, field), "root nullable=true must match field nullable=false")

	require.NoError(t, checkFieldSchema([]*schemapb.FieldSchema{{Name: "top", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, ElementNullable: true}}))
	require.ErrorContains(t, checkFieldSchema([]*schemapb.FieldSchema{{Name: "top", DataType: schemapb.DataType_ArrayOfVector}}), "ArrayOfVector is only supported")
	require.NoError(t, checkStructArrayFieldSchema([]*schemapb.StructArrayFieldSchema{{
		Name: "items", Fields: []*schemapb.FieldSchema{{
			Name: "vectors", DataType: schemapb.DataType_ArrayOfVector,
			ElementType: schemapb.DataType_FloatVector, ElementNullable: true,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "32"}, {Key: common.DimKey, Value: "4"}},
		}},
	}}))
}

func TestValidateLocalFormat(t *testing.T) {
	tests := []struct {
		name      string
		field     *schemapb.FieldSchema
		errorText string
	}{
		{
			name: "raw scalar",
			field: &schemapb.FieldSchema{
				Name:       "raw_scalar",
				DataType:   schemapb.DataType_Int64,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.LocalFormatKey, Value: common.LocalFormatRaw}},
			},
		},
		{
			name: "vortex scalar",
			field: &schemapb.FieldSchema{
				Name:       "vortex_scalar",
				DataType:   schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.LocalFormatKey, Value: common.LocalFormatVortex}},
			},
		},
		{
			name: "invalid value",
			field: &schemapb.FieldSchema{
				Name:       "invalid",
				DataType:   schemapb.DataType_Int64,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.LocalFormatKey, Value: "unknown"}},
			},
			errorText: "invalid local_format",
		},
		{
			name: "primary key",
			field: &schemapb.FieldSchema{
				Name:         "pk",
				DataType:     schemapb.DataType_Int64,
				IsPrimaryKey: true,
				TypeParams:   []*commonpb.KeyValuePair{{Key: common.LocalFormatKey, Value: common.LocalFormatVortex}},
			},
			errorText: "not supported for primary key",
		},
		{
			name: "vector field",
			field: &schemapb.FieldSchema{
				Name:       "vector",
				DataType:   schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.LocalFormatKey, Value: common.LocalFormatVortex}},
			},
			errorText: "not supported for vector field",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := validateLocalFormat(test.field)
			if test.errorText == "" {
				assert.NoError(t, err)
				return
			}
			assert.ErrorContains(t, err, test.errorText)
		})
	}
}

func TestCheckFieldSchemaValidatesEveryGeometryDefault(t *testing.T) {
	field := func(name, wkt string) *schemapb.FieldSchema {
		return &schemapb.FieldSchema{
			Name: name, DataType: schemapb.DataType_Geometry, Nullable: true,
			DefaultValue: &schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: wkt}},
		}
	}
	first := field("first", "POINT (1 1)")
	require.NoError(t, checkFieldSchema([]*schemapb.FieldSchema{first, field("second", "MULTIPOINT Z EMPTY")}))
	err := checkFieldSchema([]*schemapb.FieldSchema{first, field("second", "invalid WKT")})
	require.ErrorContains(t, err, "invalid default value for geometry field")

	emptyDefault := &schemapb.FieldSchema{
		Name: "trailing_scalar", DataType: schemapb.DataType_Int32, Nullable: true,
		DefaultValue: &schemapb.ValueField{},
	}
	err = checkFieldSchema([]*schemapb.FieldSchema{first, emptyDefault})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "unsupported or empty default value for field trailing_scalar")
}

func TestCheckFieldSchemaRejectsNonFiniteFloatDefaults(t *testing.T) {
	for _, badFloat := range []float32{float32(math.NaN()), float32(math.Inf(1)), float32(math.Inf(-1))} {
		err := checkFieldSchema([]*schemapb.FieldSchema{{
			Name:     "f",
			DataType: schemapb.DataType_Float,
			DefaultValue: &schemapb.ValueField{
				Data: &schemapb.ValueField_FloatData{FloatData: badFloat},
			},
		}})
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
	}
	for _, badDouble := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		err := checkFieldSchema([]*schemapb.FieldSchema{{
			Name:     "d",
			DataType: schemapb.DataType_Double,
			DefaultValue: &schemapb.ValueField{
				Data: &schemapb.ValueField_DoubleData{DoubleData: badDouble},
			},
		}})
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
	}
	require.NoError(t, checkFieldSchema([]*schemapb.FieldSchema{
		{
			Name:     "f",
			DataType: schemapb.DataType_Float,
			DefaultValue: &schemapb.ValueField{
				Data: &schemapb.ValueField_FloatData{FloatData: 1.5},
			},
		},
		{
			Name:     "d",
			DataType: schemapb.DataType_Double,
			DefaultValue: &schemapb.ValueField{
				Data: &schemapb.ValueField_DoubleData{DoubleData: 2.5},
			},
		},
	}))
}
