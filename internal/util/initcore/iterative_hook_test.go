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

package initcore

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/util/searchutil/optimizers"
	"github.com/milvus-io/milvus/pkg/v3/extension"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type stubIterativeHook struct {
	fn func(in extension.SegmentIterativeInput) (bool, float64)
}

func (s stubIterativeHook) ShouldUseAutoIterative(extension.FilterStrategyInput) (bool, int32) {
	return false, 0
}

func (s stubIterativeHook) DecideSegmentIterative(in extension.SegmentIterativeInput) (bool, float64) {
	return s.fn(in)
}

func TestMilvusDecideSegmentIterativeSafety(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	oldEnable := pt.AutoIndexConfig.Enable.GetValue()
	t.Cleanup(func() {
		_ = pt.Save(pt.AutoIndexConfig.Enable.Key, oldEnable)
		optimizers.SetActiveIterativeFilterHookForTest(nil)
	})
	require.NoError(t, pt.Save(pt.AutoIndexConfig.Enable.Key, "false"))

	var got extension.SegmentIterativeInput
	optimizers.SetActiveIterativeFilterHookForTest(stubIterativeHook{
		fn: func(in extension.SegmentIterativeInput) (bool, float64) {
			got = in
			return true, 1.0 / (1.0 - in.SampledFilterRatio)
		},
	})
	assert.InDelta(t, 2.0, float64(milvusDecideSegmentIterative(0.5, 2000000, 100, true)), 1e-9)
	assert.InDelta(t, 0.5, got.SampledFilterRatio, 1e-9)
	assert.Equal(t, int64(2000000), got.SegmentRows)
	assert.Equal(t, int64(100), got.TopK)
	assert.True(t, got.IsDiskIndex)

	optimizers.SetActiveIterativeFilterHookForTest(stubIterativeHook{
		fn: func(extension.SegmentIterativeInput) (bool, float64) { panic("boom") },
	})
	assert.Equal(t, 0.0, float64(milvusDecideSegmentIterative(0.5, 2000000, 100, false)))

	for _, bad := range []float64{math.NaN(), math.Inf(1), math.Inf(-1), 0, -1.5} {
		optimizers.SetActiveIterativeFilterHookForTest(stubIterativeHook{
			fn: func(extension.SegmentIterativeInput) (bool, float64) { return true, bad },
		})
		assert.Equal(t, 0.0, float64(milvusDecideSegmentIterative(0.5, 2000000, 100, false)))
	}
}
