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

package execution

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/explain"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/explainpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
)

func TestQueryNodeExplainDetail(t *testing.T) {
	sealedBlob, err := proto.Marshal(&explainpb.ExecutionExplain{
		Group: &explainpb.ExplainSegmentGroup{
			Segments:       1,
			SealedSegments: 1,
			RowsTotal:      500,
			Operators: []*explainpb.ExplainOpStats{{
				Kind:     explainpb.ExplainOp_EXPLAIN_OP_FILTER,
				Segments: 1,
				RowsIn:   500,
				RowsOut:  25,
			}},
		},
	})
	require.NoError(t, err)

	growingBlob, err := proto.Marshal(&explainpb.ExecutionExplain{
		Group: &explainpb.ExplainSegmentGroup{
			Segments:        1,
			GrowingSegments: 1,
			RowsTotal:       120,
			Operators: []*explainpb.ExplainOpStats{{
				Kind:     explainpb.ExplainOp_EXPLAIN_OP_FILTER,
				Segments: 1,
				RowsIn:   120,
				RowsOut:  10,
			}},
		},
	})
	require.NoError(t, err)

	mockSealed := segments.NewMockSegment(t)
	mockSealed.EXPECT().ID().Return(int64(8801)).Maybe()

	mockGrowing := segments.NewMockSegment(t)
	mockGrowing.EXPECT().ID().Return(int64(8802)).Maybe()

	inputs := []segments.RetrieveSegmentResult{
		{Segment: mockGrowing, Result: &segcorepb.RetrieveResults{Explain: growingBlob}},
		{Segment: mockSealed, Result: &segcorepb.RetrieveResults{Explain: sealedBlob}},
	}

	mergedSummary := queryNodeExplain(context.Background(), inputs, planpb.ExplainLevel_ExplainLevelSummary)
	require.NotNil(t, mergedSummary)
	assert.Equal(t, int64(2), mergedSummary.GetGroup().GetSegments())
	assert.Empty(t, mergedSummary.GetGroup().GetSegmentStats())

	mergedDetail := queryNodeExplain(context.Background(), inputs, planpb.ExplainLevel_ExplainLevelDetail)
	require.NotNil(t, mergedDetail)
	require.Len(t, mergedDetail.GetGroup().GetSegmentStats(), 2)
	assert.Equal(t, int64(8801), mergedDetail.GetGroup().GetSegmentStats()[0].GetSegmentId())
	assert.False(t, mergedDetail.GetGroup().GetSegmentStats()[0].GetIsGrowing())
	assert.Equal(t, int64(500), mergedDetail.GetGroup().GetSegmentStats()[0].GetRowsTotal())
	assert.Len(t, mergedDetail.GetGroup().GetSegmentStats()[0].GetOperators(), 1)
	assert.Equal(t, int64(8802), mergedDetail.GetGroup().GetSegmentStats()[1].GetSegmentId())
	assert.True(t, mergedDetail.GetGroup().GetSegmentStats()[1].GetIsGrowing())
	assert.Equal(t, int64(120), mergedDetail.GetGroup().GetSegmentStats()[1].GetRowsTotal())
	assert.Len(t, mergedDetail.GetGroup().GetSegmentStats()[1].GetOperators(), 1)
}

func TestBuildSearchExplainDetailAndTwoStage(t *testing.T) {
	mockey.PatchConvey("buildSearchExplain summary, detail, and two-stage pairing", t, func() {
		resSealed := &segcore.SearchResult{}
		resGrowing := &segcore.SearchResult{}
		resStage1 := &segcore.SearchResult{}

		payloads := map[*segcore.SearchResult]func() *explainpb.ExecutionExplain{
			resSealed: func() *explainpb.ExecutionExplain {
				return &explainpb.ExecutionExplain{
					Group: &explainpb.ExplainSegmentGroup{
						Segments:       1,
						SealedSegments: 1,
						RowsTotal:      1000,
						Hints: []*explainpb.ExplainHintStats{{
							IndexId: 501,
							Unused:  []*explainpb.ExplainHintReasonStats{{Reason: "cached", Segments: 1}},
						}},
						Operators: []*explainpb.ExplainOpStats{
							{Kind: explainpb.ExplainOp_EXPLAIN_OP_FILTER, Segments: 1, CachedSegments: 1, RowsIn: 1000, RowsOut: 40},
							{Kind: explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH, Segments: 1, RowsIn: 40, RowsOut: 10},
						},
					},
				}
			},
			resGrowing: func() *explainpb.ExecutionExplain {
				return &explainpb.ExecutionExplain{
					Group: &explainpb.ExplainSegmentGroup{
						Segments:        1,
						GrowingSegments: 1,
						RowsTotal:       200,
						Hints: []*explainpb.ExplainHintStats{{
							IndexId: 501,
							Unused:  []*explainpb.ExplainHintReasonStats{{Reason: "growing", Segments: 1}},
						}},
						Operators: []*explainpb.ExplainOpStats{
							{Kind: explainpb.ExplainOp_EXPLAIN_OP_FILTER, Segments: 1, RowsIn: 200, RowsOut: 8},
							{Kind: explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH, Segments: 1, RowsIn: 8, RowsOut: 5},
						},
					},
				}
			},
			resStage1: func() *explainpb.ExecutionExplain {
				return &explainpb.ExecutionExplain{
					Group: &explainpb.ExplainSegmentGroup{
						Segments:       1,
						SealedSegments: 1,
						RowsTotal:      1000,
						Hints: []*explainpb.ExplainHintStats{{
							IndexId:      501,
							UsedSegments: 1,
						}},
						Operators: []*explainpb.ExplainOpStats{
							{Kind: explainpb.ExplainOp_EXPLAIN_OP_FILTER, Segments: 1, RowsIn: 1000, RowsOut: 40},
							{Kind: explainpb.ExplainOp_EXPLAIN_OP_ELEMENT_FILTER, Segments: 1, RowsIn: 40, RowsOut: 20},
							{Kind: explainpb.ExplainOp_EXPLAIN_OP_MVCC, Segments: 1, RowsIn: 1000, RowsOut: 1000},
						},
					},
				}
			},
		}
		mockey.Mock((*segcore.SearchResult).GetExplain).To(func(r *segcore.SearchResult) (*explainpb.ExecutionExplain, error) {
			return payloads[r](), nil
		}).Build()

		segSealed := segments.NewMockSegment(t)
		segSealed.EXPECT().ID().Return(int64(9101)).Maybe()
		segGrowing := segments.NewMockSegment(t)
		segGrowing.EXPECT().ID().Return(int64(9102)).Maybe()

		// Summary mode populates SegmentStats without Operators.
		summary := buildSearchExplain(context.Background(), []*segments.SearchResult{resGrowing, resSealed}, []segments.Segment{segGrowing, segSealed}, false, false, planpb.ExplainLevel_ExplainLevelSummary)
		require.NotNil(t, summary)
		assert.Equal(t, int64(2), summary.GetGroup().GetSegments())
		require.Len(t, summary.GetGroup().GetSegmentStats(), 2)
		assert.Empty(t, summary.GetGroup().GetSegmentStats()[0].GetOperators())
		assert.Empty(t, summary.GetGroup().GetSegmentStats()[1].GetOperators())

		// Detail mode on Stage 2 (enableExprCache=true) strips duplicate sealed Hints
		// while preserving Growing Hints and populating per-segment Operators.
		stage2 := buildSearchExplain(context.Background(), []*segments.SearchResult{resGrowing, resSealed}, []segments.Segment{segGrowing, segSealed}, false, true, planpb.ExplainLevel_ExplainLevelDetail)
		require.NotNil(t, stage2)
		require.Len(t, stage2.GetGroup().GetSegmentStats(), 2)
		assert.Equal(t, int64(9101), stage2.GetGroup().GetSegmentStats()[0].GetSegmentId())
		assert.False(t, stage2.GetGroup().GetSegmentStats()[0].GetIsGrowing())
		assert.Equal(t, int64(1000), stage2.GetGroup().GetSegmentStats()[0].GetRowsTotal())
		assert.Len(t, stage2.GetGroup().GetSegmentStats()[0].GetOperators(), 2)
		assert.Empty(t, stage2.GetGroup().GetSegmentStats()[0].GetHints())
		assert.Equal(t, int64(9102), stage2.GetGroup().GetSegmentStats()[1].GetSegmentId())
		assert.True(t, stage2.GetGroup().GetSegmentStats()[1].GetIsGrowing())
		assert.Equal(t, int64(200), stage2.GetGroup().GetSegmentStats()[1].GetRowsTotal())
		assert.Len(t, stage2.GetGroup().GetSegmentStats()[1].GetOperators(), 2)
		require.Len(t, stage2.GetGroup().GetSegmentStats()[1].GetHints(), 1)

		// Stage 1 filterOnly renames filter ops, zeroes segment totals, and pairs cleanly with Stage 2 per segment_id.
		stage1 := buildSearchExplain(context.Background(), []*segments.SearchResult{resStage1}, []segments.Segment{segSealed}, true, true, planpb.ExplainLevel_ExplainLevelDetail)
		require.NotNil(t, stage1)
		assert.Zero(t, stage1.GetGroup().GetSegments())
		assert.Zero(t, stage1.GetGroup().GetRowsTotal())
		require.Len(t, stage1.GetGroup().GetSegmentStats(), 1)
		s1d := stage1.GetGroup().GetSegmentStats()[0]
		assert.Equal(t, int64(9101), s1d.GetSegmentId())
		assert.Zero(t, s1d.GetRowsTotal())
		require.Len(t, s1d.GetOperators(), 2)
		assert.Equal(t, explainpb.ExplainOp_EXPLAIN_OP_STAGE1_FILTER, s1d.GetOperators()[0].GetKind())
		assert.Equal(t, explainpb.ExplainOp_EXPLAIN_OP_STAGE1_ELEMENT_FILTER, s1d.GetOperators()[1].GetKind())

		paired := explain.Merge(stage1, stage2)
		require.Len(t, paired.GetGroup().GetHints(), 1)
		assert.Equal(t, int64(1), paired.GetGroup().GetHints()[0].GetUsedSegments())
		require.Len(t, paired.GetGroup().GetHints()[0].GetUnused(), 1)
		assert.Equal(t, "growing", paired.GetGroup().GetHints()[0].GetUnused()[0].GetReason())
		assert.Equal(t, int64(1), paired.GetGroup().GetHints()[0].GetUnused()[0].GetSegments())
		require.Len(t, paired.GetGroup().GetSegmentStats(), 2)
		d9101 := paired.GetGroup().GetSegmentStats()[0]
		assert.Equal(t, int64(1000), d9101.GetRowsTotal())
		require.Len(t, d9101.GetHints(), 1)
		assert.Equal(t, int64(1), d9101.GetHints()[0].GetUsedSegments())
		assert.Empty(t, d9101.GetHints()[0].GetUnused())
		require.Len(t, d9101.GetOperators(), 4)
		assert.Equal(t, explainpb.ExplainOp_EXPLAIN_OP_STAGE1_FILTER, d9101.GetOperators()[0].GetKind())
		assert.Equal(t, explainpb.ExplainOp_EXPLAIN_OP_FILTER, d9101.GetOperators()[1].GetKind())
		assert.Equal(t, explainpb.ExplainOp_EXPLAIN_OP_STAGE1_ELEMENT_FILTER, d9101.GetOperators()[2].GetKind())
		assert.Equal(t, explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH, d9101.GetOperators()[3].GetKind())
		assert.Len(t, paired.GetGroup().GetSegmentStats()[1].GetOperators(), 2)
	})
}
