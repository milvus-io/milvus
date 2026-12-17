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

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestSearchFallbackCheck(t *testing.T) {
	var b, other dag.Builder
	input := dag.AddInput[*frame.SearchFrame](&b, "primary")
	foreign := dag.AddInput[*frame.SearchFrame](&other, "primary")
	g := graph(t, &b, input.NodeID())
	exec := dag.NewExecutor(dag.ExecConfig{})
	for _, tc := range []struct {
		name             string
		topks            []int64
		limit            int64
		optimized, short bool
		target           dag.NodeID
	}{
		{"single topk minus offset", []int64{3, 3}, 3, true, false, "merge"},
		{"short second query", []int64{3, 2}, 3, true, true, "fallback"},
		{"unoptimized", []int64{1}, 3, false, true, "merge"},
		{"hybrid rank limit", []int64{3}, 4, true, true, "fallback"},
		{"empty", nil, 4, true, false, "merge"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &frame.SearchFrame{SearchLayout: frame.SearchLayout{TopK: 5, Offset: 2}}
			f.IsTopkReduce = tc.optimized
			f.ResultSizeInsufficient = !tc.short
			if tc.topks != nil {
				f.Results = []*schemapb.SearchResultData{{Topks: tc.topks}}
			}
			in, err := exec.Run(t.Context(), g, input.Bind(f))
			require.NoError(t, err)
			n := SearchFallbackCheckNode{ID: "check", Input: input, ExpectedLimit: tc.limit, MergeTarget: "merge", FallbackTarget: "fallback"}
			require.Equal(t, frame.KindControl, n.Spec().Kind)
			require.Equal(t, []dag.NodeID{"primary"}, n.Spec().Deps)
			require.Equal(t, []dag.NodeID{"merge", "fallback"}, n.Spec().JumpTargets)
			result, err := n.Run(t.Context(), nil, in)
			require.NoError(t, err)
			require.Equal(t, dag.ActionJump, result.Action)
			require.Equal(t, []dag.NodeID{tc.target}, result.JumpTo)
			require.NotSame(t, f, result.Output)
			require.Equal(t, tc.short, result.Output.ResultSizeInsufficient)
			require.Equal(t, !tc.short, f.ResultSizeInsufficient)
			n.Input = foreign
			_, err = n.Run(t.Context(), nil, in)
			require.ErrorIs(t, err, merr.ErrServiceInternal)
		})
	}
}
