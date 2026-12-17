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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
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
