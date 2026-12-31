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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/util/searchutil/optimizers"
	"github.com/milvus-io/milvus/pkg/v3/extension"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type stubInFilterHook struct {
	fn func(in extension.SegmentInFilterInput) bool
}

func (s stubInFilterHook) ShouldUseInFilter(extension.FilterStrategyInput) (bool, int32) {
	return false, 0
}

func (s stubInFilterHook) DecideSegmentInFilter(in extension.SegmentInFilterInput) bool {
	return s.fn(in)
}

func TestMilvusDecideSegmentInFilterSafety(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	oldEnable := pt.AutoIndexConfig.Enable.GetValue()
	t.Cleanup(func() {
		_ = pt.Save(pt.AutoIndexConfig.Enable.Key, oldEnable)
		optimizers.SetActiveInFilterHookForTest(nil)
	})
	require.NoError(t, pt.Save(pt.AutoIndexConfig.Enable.Key, "false"))

	var got extension.SegmentInFilterInput
	optimizers.SetActiveInFilterHookForTest(stubInFilterHook{
		fn: func(in extension.SegmentInFilterInput) bool {
			got = in
			return in.SampledFilterRatio <= 0.80
		},
	})
	assert.True(t, bool(milvusDecideSegmentInFilter(0.5, 2000000, 100, true)))
	assert.InDelta(t, 0.5, got.SampledFilterRatio, 1e-9)
	assert.Equal(t, int64(2000000), got.SegmentRows)
	assert.Equal(t, int64(100), got.TopK)
	assert.True(t, got.IsDiskIndex)
	assert.False(t, bool(milvusDecideSegmentInFilter(0.85, 2000000, 100, true)))

	optimizers.SetActiveInFilterHookForTest(stubInFilterHook{
		fn: func(extension.SegmentInFilterInput) bool { panic("boom") },
	})
	assert.False(t, bool(milvusDecideSegmentInFilter(0.5, 2000000, 100, false)))

	// When no external hook is registered (open-source default), built-in segment guardrails apply.
	oldBuiltin := pt.QueryNodeCfg.BuiltinInFilterEnable.GetValue()
	oldRatio := pt.QueryNodeCfg.BuiltinInFilterMaxRatio.GetValue()
	t.Cleanup(func() {
		_ = pt.Save(pt.QueryNodeCfg.BuiltinInFilterEnable.Key, oldBuiltin)
		_ = pt.Save(pt.QueryNodeCfg.BuiltinInFilterMaxRatio.Key, oldRatio)
	})
	require.NoError(t, pt.Save(pt.QueryNodeCfg.BuiltinInFilterEnable.Key, "true"))
	require.NoError(t, pt.Save(pt.QueryNodeCfg.BuiltinInFilterMaxRatio.Key, "0.70"))
	optimizers.SetActiveInFilterHookForTest(nil)

	assert.True(t, bool(milvusDecideSegmentInFilter(0.65, 1000000, 10, false)))
	assert.False(t, bool(milvusDecideSegmentInFilter(0.75, 1000000, 10, false)))
	// Small segment (< 20,000 rows) falls back to pre-filter
	assert.False(t, bool(milvusDecideSegmentInFilter(0.20, 10000, 10, false)))
	// Very large topK relative to eligible rows falls back to pre-filter / BF
	assert.False(t, bool(milvusDecideSegmentInFilter(0.65, 50000, 1000, false)))
}
