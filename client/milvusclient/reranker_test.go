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

package milvusclient

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
)

func TestReranker(t *testing.T) {
	checkParam := func(params []*commonpb.KeyValuePair, key string, value string) bool {
		for _, kv := range params {
			if kv.Key == key && kv.Value == value {
				return true
			}
		}
		return false
	}

	t.Run("rffReranker", func(t *testing.T) {
		rr := NewRRFReranker()
		params, err := rr.GetParams()
		assert.NoError(t, err)
		assert.True(t, checkParam(params, rerankType, rrfRerankType))
		assert.True(t, checkParam(params, rerankParams, `{"k":60}`), "default k shall be 60")

		rr.WithK(50)
		params, err = rr.GetParams()
		assert.NoError(t, err)
		assert.True(t, checkParam(params, rerankType, rrfRerankType))
		assert.True(t, checkParam(params, rerankParams, `{"k":50}`))

		rr.WithWeights([]float64{0.8, 0.2})
		params, err = rr.GetParams()
		assert.NoError(t, err)
		assert.True(t, checkParam(params, rerankParams, `{"k":50,"weights":[0.8,0.2]}`))

		emptyWeights := NewRRFReranker().WithWeights([]float64{})
		params, err = emptyWeights.GetParams()
		assert.NoError(t, err)
		assert.True(t, checkParam(params, rerankParams, `{"k":60,"weights":[]}`))

		nullWeights := NewRRFReranker().WithWeights(nil)
		params, err = nullWeights.GetParams()
		assert.NoError(t, err)
		assert.True(t, checkParam(params, rerankParams, `{"k":60,"weights":null}`))
	})

	t.Run("weightedReranker", func(t *testing.T) {
		rr := NewWeightedReranker([]float64{1, 2, 1})
		params, err := rr.GetParams()
		assert.NoError(t, err)
		assert.True(t, checkParam(params, rerankType, weightedRerankType))
		assert.True(t, checkParam(params, rerankParams, `{"weights":[1,2,1]}`))
	})

	t.Run("unserializable_value_returns_error", func(t *testing.T) {
		// A value json.Marshal rejects (NaN, Inf, channel, func, ...)
		// must surface as an error instead of silently producing an
		// empty params string that drops the whole rerank strategy.
		rr := NewRRFReranker().WithK(math.NaN())
		_, err := rr.GetParams()
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "JSON-serializable")

		wr := NewWeightedReranker([]float64{math.Inf(1)})
		_, err = wr.GetParams()
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "JSON-serializable")
	})
}
