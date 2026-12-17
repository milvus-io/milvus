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

package nodes

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestComputeRecall(t *testing.T) {
	ints, strings := testSearchResultIDs, testSearchResultStringIDs
	for _, tc := range []struct {
		name       string
		ids, truth *schemapb.IDs
		want       []float32
		err        error
	}{
		{"int", ints(7, 7, 8, 2), ints(7, 8, 1, 3), []float32{1, 0, .5}, nil},
		{"varchar", strings("a", "b", "d", "c"), strings("b", "c", "d", "f"), []float32{.5, 0, 1}, nil},
		{"no hits", nil, ints(), []float32{0, 0, 0}, nil},
		{"no truth", ints(), &schemapb.IDs{}, []float32{0, 0, 0}, nil},
		{"wrong truth", ints(), strings(), nil, merr.ErrParameterInvalid},
		{"wrong primary", strings(), ints(), nil, merr.ErrParameterInvalid},
		{"short IDs", ints(1), ints(1), nil, merr.ErrServiceInternal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := &schemapb.SearchResultData{NumQueries: 3, Topks: []int64{2, 0, 2}, Ids: tc.ids}
			gt := &schemapb.SearchResultData{NumQueries: 3, Topks: []int64{1, 0, 3}, Ids: tc.truth}
			require.ErrorIs(t, ComputeRecall(data, gt), tc.err)
			require.Equal(t, tc.want, data.Recalls)
		})
	}
	missing := &schemapb.SearchResultData{NumQueries: 1, Ids: ints(1)}
	require.ErrorIs(t, ComputeRecall(missing, missing), merr.ErrServiceInternal)
}

func TestRecallAfterPKRefresh(t *testing.T) {
	primary := &schemapb.SearchResultData{NumQueries: 2, Topks: []int64{1, 1}, Ids: testSearchResultIDs(1, 2)}
	truth := &schemapb.SearchResultData{NumQueries: 1, Topks: []int64{1}, Ids: testSearchResultIDs(2)}
	n := RecallComputeNode{TruthValid: []bool{false, true}}
	require.NoError(t, n.compute(primary, truth))
	require.Equal(t, []float32{0, 1}, primary.Recalls)
	require.Empty(t, truth.Recalls)
	n.PrimaryValid = []bool{true}
	require.ErrorIs(t, n.compute(primary, truth), merr.ErrServiceInternal)
	n.PrimaryValid, n.TruthValid = nil, []bool{true, true}
	require.ErrorIs(t, n.compute(primary, truth), merr.ErrServiceInternal)
	n.TruthValid = []bool{false, false, true}
	require.ErrorIs(t, n.compute(primary, truth), merr.ErrParameterInvalid)
}

func TestRecallComputeNode(t *testing.T) {
	var b, other dag.Builder
	primary := dag.AddInput[*frame.SearchFrame](&b, "primary")
	gt := dag.AddInput[*frame.SearchFrame](&b, "gt")
	foreign := dag.AddInput[*frame.SearchFrame](&other, "other")
	f := &frame.SearchFrame{ExecutionMeta: frame.ExecutionMeta{
		Binding: &frame.ReadBinding{CollectionID: 42}, ScanCost: segcore.StorageCost{ScannedRemoteBytes: 3, ScannedTotalBytes: 19},
		ChannelSnapshots: map[string]uint64{"vc": 13}, Plans: []frame.ShardPlan{{}}, FeatureBits: 7, ResultSizeInsufficient: true, IsRecallEvaluation: true,
	}, Results: []*schemapb.SearchResultData{{NumQueries: 1, Topks: []int64{2}, Ids: testSearchResultIDs(1, 2), Recalls: []float32{1}}, {TopK: 7}}}
	truth := &frame.SearchFrame{Results: []*schemapb.SearchResultData{{NumQueries: 1, Topks: []int64{2}, Ids: testSearchResultIDs(2, 3)}}}
	before, gtBefore := proto.CloneOf(f.Results[0]), proto.CloneOf(truth.Results[0])
	n := RecallComputeNode{ID: "recall", Primary: primary, GroundTruth: gt}
	require.Equal(t, frame.KindCompute, n.Spec().Kind)
	require.Equal(t, []dag.NodeID{"primary", "gt"}, n.Spec().Deps)
	ref := dag.Add(&b, n)
	g := graph(t, &b, ref.NodeID())
	exec := dag.NewExecutor(dag.ExecConfig{})
	result, err := exec.Run(t.Context(), g, primary.Bind(f), gt.Bind(truth))
	require.NoError(t, err)
	out := result.Outputs[0].(*frame.SearchFrame)
	require.Equal(t, []float32{.5}, out.Results[0].Recalls)
	require.Same(t, f.Results[1], out.Results[1])
	require.NotSame(t, f.Results[0], out.Results[0])
	require.Equal(t, f.ExecutionMeta, out.ExecutionMeta)
	require.Same(t, f.Binding, out.Binding)
	require.True(t, proto.Equal(before, f.Results[0]))
	require.True(t, proto.Equal(gtBefore, truth.Results[0]))
	for _, bad := range []RecallComputeNode{{Primary: foreign, GroundTruth: gt}, {Primary: ref, GroundTruth: foreign}} {
		_, err := bad.Run(t.Context(), nil, result)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
	}
	_, err = exec.Run(t.Context(), g, primary.Bind(&frame.SearchFrame{}), gt.Bind(truth))
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	_, err = exec.Run(t.Context(), g, primary.Bind(f), gt.Bind(&frame.SearchFrame{}))
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	_, err = exec.Run(t.Context(), g, primary.Bind(f), gt.Bind(&frame.SearchFrame{Results: []*schemapb.SearchResultData{{NumQueries: 2}}}))
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
}
