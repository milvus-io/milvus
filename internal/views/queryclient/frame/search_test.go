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

package frame

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestSearchScoreDirection(t *testing.T) {
	for _, metric := range []string{"L2", "IP"} {
		for _, rewritten := range []bool{false, true} {
			score := ScoreInfo{MetricType: metric, ScoreRewritten: rewritten}
			require.Equal(t, rewritten || metric == "IP", score.LargerIsBetter())
		}
	}
	// Eligibility uses the original metric, independent of score rewrites.
	for _, strategy := range []string{ElementCollapseSum, ElementCollapseTopKSum} {
		spec := ElementCollapseSpec{Strategy: strategy}
		require.True(t, IsElementCollapseSumFamily(strategy))
		require.ErrorIs(t, ValidateElementCollapseMetricType(spec, "L2"), merr.ErrParameterInvalid)
		require.NoError(t, ValidateElementCollapseMetricType(spec, "IP"))
		require.NoError(t, ValidateElementCollapseMetricType(spec, ""))
	}
	require.NoError(t, ValidateElementCollapseMetricType(ElementCollapseSpec{}, "L2"))
	require.NoError(t, ValidateElementCollapseMetricType(ElementCollapseSpec{Strategy: ElementCollapseAvg}, "L2"))
}

func TestElementLevelHybridIdentity(t *testing.T) {
	item := HybridSubSearchInfo{Kind: HybridSubSearchStructElement, ParentStructFieldName: "items"}
	other := item
	other.ParentStructFieldName = "photos"
	require.False(t, InferElementLevelHybrid(nil))
	require.True(t, InferElementLevelHybrid([]HybridSubSearchInfo{item}))
	require.True(t, InferElementLevelHybrid([]HybridSubSearchInfo{item, item}))
	require.False(t, InferElementLevelHybrid([]HybridSubSearchInfo{item, other}))
	require.False(t, InferElementLevelHybrid([]HybridSubSearchInfo{item, {Kind: HybridSubSearchStructEmbList}}))
}

func TestInsufficientSearchHits(t *testing.T) {
	require.False(t, InsufficientSearchHits(nil, 2))
	require.False(t, InsufficientSearchHits([]int64{3, 2}, 2))
	require.True(t, InsufficientSearchHits([]int64{2, 1}, 2))
	require.True(t, InsufficientSearchHits([]int64{0, 1}, 1))
}

func TestCopySearchData(t *testing.T) {
	d := &schemapb.SearchResultData{NumQueries: 1, Topks: []int64{1}, Scores: []float32{.8}, AllSearchCount: 17}
	d.ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 1})
	copy := CopySearchData(d)
	require.True(t, proto.Equal(d, copy))
	require.NotSame(t, d, copy)
	require.Same(t, &d.Scores[0], &copy.Scores[0])
}
