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

package dql

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
)

func kv(key, value string) *commonpb.KeyValuePair {
	return &commonpb.KeyValuePair{Key: key, Value: value}
}

func TestParseCalcDistance(t *testing.T) {
	t.Run("absent key", func(t *testing.T) {
		spec, err := parseCalcDistance([]*commonpb.KeyValuePair{kv(LimitKey, "10")})
		require.NoError(t, err)
		assert.Nil(t, spec)
	})

	t.Run("invalid json", func(t *testing.T) {
		_, err := parseCalcDistance([]*commonpb.KeyValuePair{kv(CalcDistanceKey, "not-json")})
		require.Error(t, err)
	})

	t.Run("missing fields", func(t *testing.T) {
		for _, body := range []string{
			`{"field":"vec","vector":[1,2],"output_name":"distance"}`,
			`{"metric_type":"L2","vector":[1,2],"output_name":"distance"}`,
			`{"metric_type":"L2","field":"vec","output_name":"distance"}`,
			`{"metric_type":"L2","field":"vec","vector":[1,2]}`,
		} {
			_, err := parseCalcDistance([]*commonpb.KeyValuePair{kv(CalcDistanceKey, body)})
			require.Error(t, err)
		}
	})

	t.Run("array form", func(t *testing.T) {
		spec, err := parseCalcDistance([]*commonpb.KeyValuePair{kv(CalcDistanceKey, `{"metric_type":"cosine","field":"vec","vector":[1,2,3],"output_name":"distance"}`)})
		require.NoError(t, err)
		assert.Equal(t, metric.COSINE, spec.MetricType)
		assert.Equal(t, "vec", spec.FieldName)
		assert.Equal(t, "distance", spec.OutputName)
		assert.JSONEq(t, `[1,2,3]`, string(spec.Vector))
		assert.Empty(t, spec.Expression)
	})

	t.Run("object form", func(t *testing.T) {
		spec, err := parseCalcDistance([]*commonpb.KeyValuePair{kv(CalcDistanceKey, `{"metric_type":"IP","field":"sparse","vector":{"1":0.5},"output_name":"score"}`)})
		require.NoError(t, err)
		assert.Equal(t, "score", spec.OutputName)
		assert.JSONEq(t, `{"1":0.5}`, string(spec.Vector))
	})

	t.Run("expression form", func(t *testing.T) {
		spec, err := parseCalcDistance([]*commonpb.KeyValuePair{kv(CalcDistanceKey, `{"metric_type":"L2","field":"vec","vector":"id == 2","output_name":"distance"}`)})
		require.NoError(t, err)
		assert.Equal(t, "id == 2", spec.Expression)
		assert.Empty(t, spec.Vector)
	})

	t.Run("empty expression", func(t *testing.T) {
		_, err := parseCalcDistance([]*commonpb.KeyValuePair{kv(CalcDistanceKey, `{"metric_type":"L2","field":"vec","vector":"","output_name":"distance"}`)})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "empty")
	})

	t.Run("unsupported first byte", func(t *testing.T) {
		_, err := parseCalcDistance([]*commonpb.KeyValuePair{kv(CalcDistanceKey, `{"metric_type":"L2","field":"vec","vector":null,"output_name":"distance"}`)})
		require.Error(t, err)
	})
}

func makeTestFloatField(fieldID int64, name string, vals []float32) *schemapb.FieldData {
	return &schemapb.FieldData{
		Type:      schemapb.DataType_Float,
		FieldId:   fieldID,
		FieldName: name,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_FloatData{FloatData: &schemapb.FloatArray{Data: vals}},
			},
		},
	}
}

// TestCalcDistanceColumn_SurvivesProxyReduce verifies the synthetic distance
// column (common.CalcDistanceFieldID) survives the proxy's cross-QN reduce:
// the plain pipeline merges rows by PK keeping every column, and the ORDER BY
// pipeline's FieldIDRemapOperator keeps it because the proxy appends the
// reserved id to the remap target list. Losing or misaligning the column would
// break SDK reconstruction (the class of bug the ORDER BY thread described).
func TestCalcDistanceColumn_SurvivesProxyReduce(t *testing.T) {
	schema := testSchema()
	newResult := func(ids []int64, dis []float32) *internalpb.RetrieveResults {
		return &internalpb.RetrieveResults{
			Ids: makeTestIntIDs(ids),
			FieldsData: []*schemapb.FieldData{
				makeTestInt64Field(100, "pk", ids),
				makeTestInt64Field(common.TimeStampField, "timestamp", make([]int64, len(ids))),
				makeTestFloatField(common.CalcDistanceFieldID, "distance", dis),
			},
		}
	}
	r1 := newResult([]int64{1, 3}, []float32{1.5, 3.5})
	r2 := newResult([]int64{2, 4}, []float32{2.5, 4.5})

	getDistance := func(t *testing.T, result *milvuspb.QueryResults) []float32 {
		t.Helper()
		for _, fd := range result.GetFieldsData() {
			if fd.GetFieldId() == common.CalcDistanceFieldID {
				return fd.GetScalars().GetFloatData().GetData()
			}
		}
		return nil
	}

	t.Run("plain", func(t *testing.T) {
		pipeline, err := NewQueryPipeline(schema, 10, 0, reduce.IReduceNoOrder,
			nil, nil, nil, nil, []int64{100, common.CalcDistanceFieldID}, nil, nil)
		require.NoError(t, err)
		result, err := pipeline.Execute(context.Background(), []*internalpb.RetrieveResults{r1, r2})
		require.NoError(t, err)
		dis := getDistance(t, result)
		require.NotNil(t, dis, "synthetic column must survive the plain reduce")
		assert.Equal(t, []float32{1.5, 2.5, 3.5, 4.5}, dis)
	})

	t.Run("order by", func(t *testing.T) {
		pipeline, err := NewQueryPipeline(schema, 10, 0, reduce.IReduceNoOrder,
			[]*orderby.OrderByField{{FieldID: 100, Ascending: true}}, nil, nil, nil,
			[]int64{100, common.CalcDistanceFieldID}, nil, nil)
		require.NoError(t, err)
		result, err := pipeline.Execute(context.Background(), []*internalpb.RetrieveResults{r1, r2})
		require.NoError(t, err)
		dis := getDistance(t, result)
		require.NotNil(t, dis, "ORDER BY remap must keep the synthetic column")
		assert.Equal(t, []float32{1.5, 2.5, 3.5, 4.5}, dis)
	})

	t.Run("nullable valid data", func(t *testing.T) {
		// a nullable target field mirrors ValidData onto the distance column;
		// the merge must preserve nullness (the column is not in the schema, so
		// this exercises the template-ValidData path of buildMergedFieldDataRange)
		nr1 := newResult([]int64{1, 3}, []float32{1.5, 0})
		nr1.FieldsData[2].ValidData = []bool{true, false}
		nr2 := newResult([]int64{2, 4}, []float32{2.5, 4.5})
		nr2.FieldsData[2].ValidData = []bool{true, true}

		pipeline, err := NewQueryPipeline(schema, 10, 0, reduce.IReduceNoOrder,
			nil, nil, nil, nil, []int64{100, common.CalcDistanceFieldID}, nil, nil)
		require.NoError(t, err)
		result, err := pipeline.Execute(context.Background(), []*internalpb.RetrieveResults{nr1, nr2})
		require.NoError(t, err)
		var dis []float32
		var vd []bool
		for _, fd := range result.GetFieldsData() {
			if fd.GetFieldId() == common.CalcDistanceFieldID {
				dis = fd.GetScalars().GetFloatData().GetData()
				vd = fd.GetValidData()
			}
		}
		require.NotNil(t, dis)
		require.Equal(t, []bool{true, true, false, true}, vd, "nullness must survive the cross-shard merge")
		assert.Equal(t, []float32{1.5, 2.5, 0, 4.5}, dis)
	})
}

// TestRewriteCalcDistanceColumn pins the zero-row rewrite in PostExecute: a
// zero-row calc_distance result goes through FillRetrieveResultIfEmpty, which
// classifies the reserved FieldId (a negative id) as a system field and
// fabricates a nameless Int64 column; nodes.RewriteCalcDistanceColumn must turn it
// into a Float32 column named output_name. On a non-empty result the QueryNode
// already emitted the correct Float32 column, so the rewrite must be an
// idempotent no-op that keeps the name, data and ValidData. With no reserved
// column (mixed-version cluster, old QueryNode) it must report absence so the
// caller does not advertise a name in output_fields.
func TestRewriteCalcDistanceColumn(t *testing.T) {
	t.Run("zero-row fabricated Int64 column", func(t *testing.T) {
		// FillRetrieveResultIfEmpty output for a 0-row calc_distance query:
		// a nameless Int64 column on the reserved FieldId.
		result := &milvuspb.QueryResults{
			FieldsData: []*schemapb.FieldData{
				makeTestInt64Field(common.CalcDistanceFieldID, "", []int64{}),
			},
		}
		require.True(t, nodes.RewriteCalcDistanceColumn(result, "distance"))
		require.Len(t, result.GetFieldsData(), 1)
		fd := result.GetFieldsData()[0]
		assert.Equal(t, schemapb.DataType_Float, fd.GetType())
		assert.Equal(t, common.CalcDistanceFieldID, fd.GetFieldId())
		assert.Equal(t, "distance", fd.GetFieldName())
		assert.NotNil(t, fd.GetScalars().GetFloatData())
		assert.Empty(t, fd.GetScalars().GetFloatData().GetData())
		assert.Nil(t, fd.GetValidData())
	})

	t.Run("QueryNode column is an idempotent no-op", func(t *testing.T) {
		result := &milvuspb.QueryResults{
			FieldsData: []*schemapb.FieldData{
				makeTestInt64Field(100, "pk", []int64{1, 2}),
				{
					Type:      schemapb.DataType_Float,
					FieldId:   common.CalcDistanceFieldID,
					FieldName: "score",
					ValidData: []bool{true, false},
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_FloatData{FloatData: &schemapb.FloatArray{Data: []float32{1.5, 0}}},
						},
					},
				},
			},
		}
		require.True(t, nodes.RewriteCalcDistanceColumn(result, "score"))
		require.Len(t, result.GetFieldsData(), 2)
		fd := result.GetFieldsData()[1]
		assert.Equal(t, schemapb.DataType_Float, fd.GetType())
		assert.Equal(t, "score", fd.GetFieldName())
		assert.Equal(t, []float32{1.5, 0}, fd.GetScalars().GetFloatData().GetData())
		assert.Equal(t, []bool{true, false}, fd.GetValidData(), "nullness must survive the rewrite")
	})

	t.Run("missing reserved column", func(t *testing.T) {
		result := &milvuspb.QueryResults{
			FieldsData: []*schemapb.FieldData{
				makeTestInt64Field(100, "pk", []int64{1}),
			},
		}
		require.False(t, nodes.RewriteCalcDistanceColumn(result, "distance"))
		assert.Len(t, result.GetFieldsData(), 1)
	})
}
