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
	"context"

	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
)

// SearchFallbackCheckNode routes the final hit window before any highlighting
// or wire conversion. Hybrid searches use the rank limit, not a path's top-k.
type SearchFallbackCheckNode struct {
	ID             dag.NodeID
	Input          dag.Ref[*frame.SearchFrame]
	ExpectedLimit  int64
	MergeTarget    dag.NodeID
	FallbackTarget dag.NodeID
}

func (n SearchFallbackCheckNode) Spec() dag.NodeSpec {
	return dag.NodeSpec{ID: n.ID, Kind: frame.KindControl, JumpTargets: []dag.NodeID{n.MergeTarget, n.FallbackTarget}}.WithDeps(n.Input)
}

func (n SearchFallbackCheckNode) Run(_ context.Context, _ *dag.ExecContext, in dag.Inputs) (dag.Result[*frame.SearchFrame], error) {
	f, err := dag.MustRead(in, n.Input)
	if err != nil {
		return dag.Result[*frame.SearchFrame]{}, err
	}
	out := *f
	out.ResultSizeInsufficient = len(f.Results) > 0 && frame.InsufficientSearchHits(f.Results[0].GetTopks(), n.ExpectedLimit)
	if out.ResultSizeInsufficient && f.IsTopkReduce {
		return dag.Jump(&out, n.FallbackTarget), nil
	}
	return dag.Jump(&out, n.MergeTarget), nil
}
