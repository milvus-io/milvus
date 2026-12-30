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

package queryresource

import (
	"context"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestClusterSampleFilterGrowingIDRange(t *testing.T) {
	paramtable.Init()
	initcore.InitExecExpressionFunctionFactory()
	require.NoError(t, initcore.InitLocalChunkManager(t.TempDir()))
	require.NoError(t, initcore.InitMmapManager(paramtable.Get(), 1))
	initcore.InitTieredStorage(paramtable.Get())
	ctx := context.Background()
	cm := newCountingLocalChunkManager(t)
	ids := make([]int64, 100)
	for i := range ids {
		ids[i] = int64(i)*1_000_000 + 17
	}
	record := &segcorepb.InsertRecord{NumRows: 100, FieldsData: []*schemapb.FieldData{{
		FieldId: 100, Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
			Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: ids}},
		}},
	}}}
	raw, err := proto.Marshal(record)
	require.NoError(t, err)
	enc, err := zstd.NewWriter(nil)
	require.NoError(t, err)
	data := enc.EncodeAll(raw, nil)
	enc.Close()
	vec := &clusteringpb.VectorClusterSpec{ScalarSampleRows: 100, ScalarSampleFile: cm.RootPath() + "/scalar_sample.binpb.zst", ScalarSampleFileSize: int64(len(data))}
	require.Empty(t, readScalarSample(ctx, cm, vec))
	require.NoError(t, cm.Write(ctx, vec.ScalarSampleFile, data))
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "vector", DataType: schemapb.DataType_FloatVector},
	}}
	snap := &clusteringpb.ClusterStatsSnapshot{
		Scope: &clusteringpb.ClusterScope{CollectionId: 10, FieldId: 101},
		Spec:  &clusteringpb.ClusterStatsSnapshot_Vector{Vector: vec},
	}
	sample := &sampleFilter{compressed: readScalarSample(ctx, cm, vec), schema: schema, snapshot: snap}
	defer sample.close()
	value := func(n int64) *planpb.GenericValue {
		return &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: n}}
	}
	predicate := func(fid, low, high int64) string {
		expr := &planpb.Expr{Expr: &planpb.Expr_BinaryRangeExpr{BinaryRangeExpr: &planpb.BinaryRangeExpr{
			ColumnInfo: &planpb.ColumnInfo{FieldId: fid, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			LowerValue: value(low), UpperValue: value(high), LowerInclusive: true,
		}}}
		b, err := proto.Marshal(expr)
		require.NoError(t, err)
		return string(b)
	}
	for _, tc := range []struct {
		lo, hi int64
		ratio  float64
	}{{0, 100_000_000, 1}, {5_000_000, 15_000_000, 0.1}, {4_000_000, 5_000_000, 0.01}, {1, 9, 0.01}} {
		pred := predicate(100, tc.lo, tc.hi)
		ratio, ok := sample.estimate(ctx, pred)
		require.True(t, ok)
		require.Equal(t, tc.ratio, ratio)
		t.Logf("%d <= id < %d: pass_ratio=%.3f", tc.lo, tc.hi, ratio)
		cached, ok := sample.estimate(ctx, pred)
		require.True(t, ok)
		require.Equal(t, ratio, cached)
	}
	require.Equal(t, 4, sample.ratios.Len())
	_, ok := sample.estimate(ctx, predicate(888, 0, 1))
	require.False(t, ok)
	bad := &sampleFilter{schema: schema, snapshot: snap, compressed: data[:4]}
	_, ok = bad.estimate(ctx, predicate(100, 0, 1))
	require.False(t, ok)
	sample.close()
	_, ok = sample.estimate(ctx, predicate(100, 0, 100_000_000))
	require.False(t, ok)
}

func TestClusterSampleFilterDynamicFieldAndSampleVectorNameCollision(t *testing.T) {
	paramtable.Init()
	initcore.InitExecExpressionFunctionFactory()
	require.NoError(t, initcore.InitLocalChunkManager(t.TempDir()))
	require.NoError(t, initcore.InitMmapManager(paramtable.Get(), 1))
	initcore.InitTieredStorage(paramtable.Get())
	ctx := context.Background()

	const n = 40
	ids := make([]int64, n)
	labels := make([]string, n)
	dyn := make([][]byte, n)
	for i := range n {
		ids[i] = int64(i + 1)
		labels[i] = "tag"
		if i < 10 {
			dyn[i] = []byte(`{"color":"red"}`)
		} else {
			dyn[i] = []byte(`{"color":"blue"}`)
		}
	}
	record := &segcorepb.InsertRecord{
		NumRows: n,
		FieldsData: []*schemapb.FieldData{
			{
				FieldId: 100, Type: schemapb.DataType_Int64,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: ids}},
				}},
			},
			{
				FieldId: 101, Type: schemapb.DataType_VarChar,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: labels}},
				}},
			},
			{
				FieldId: 102, Type: schemapb.DataType_JSON, IsDynamic: true,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_JsonData{JsonData: &schemapb.JSONArray{Data: dyn}},
				}},
			},
		},
	}
	raw, err := proto.Marshal(record)
	require.NoError(t, err)
	enc, err := zstd.NewWriter(nil)
	require.NoError(t, err)
	compressed := enc.EncodeAll(raw, nil)
	enc.Close()

	schema := &schemapb.CollectionSchema{
		EnableDynamicField: true,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID:    101,
				Name:       "sample_vector",
				DataType:   schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "64"}},
			},
			{FieldID: 102, Name: "$meta", DataType: schemapb.DataType_JSON, IsDynamic: true},
			{FieldID: 103, Name: "vec", DataType: schemapb.DataType_FloatVector},
		},
	}
	snap := &clusteringpb.ClusterStatsSnapshot{
		Scope: &clusteringpb.ClusterScope{CollectionId: 20, FieldId: 103},
		Spec:  &clusteringpb.ClusterStatsSnapshot_Vector{Vector: &clusteringpb.VectorClusterSpec{ScalarSampleRows: n}},
	}
	sample := &sampleFilter{compressed: compressed, schema: schema, snapshot: snap}
	defer sample.close()

	exprBytes, err := proto.Marshal(&planpb.Expr{
		Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
			ColumnInfo: &planpb.ColumnInfo{
				FieldId:    102,
				DataType:   schemapb.DataType_JSON,
				NestedPath: []string{"color"},
			},
			Op:    planpb.OpType_Equal,
			Value: &planpb.GenericValue{Val: &planpb.GenericValue_StringVal{StringVal: "red"}},
		}},
	})
	require.NoError(t, err)

	ratio, ok := sample.estimate(ctx, string(exprBytes))
	require.True(t, ok, "dynamic $meta field and scalar column named sample_vector must build and evaluate cleanly")
	require.InDelta(t, 0.25, ratio, 1e-6)
}
