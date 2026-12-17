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
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// RequireCompleteBatchNode gates consumers that cannot accept a prefix.
// Check also supports hosts that account for each complete shard in order.
type RequireCompleteBatchNode struct {
	ID              dag.NodeID
	Input           dag.Ref[*frame.QueryBatch]
	Purpose         string
	OnCompleteShard func(count, remote, total int64)
}

func (n RequireCompleteBatchNode) Spec() dag.NodeSpec {
	return dag.NodeSpec{ID: n.ID, Kind: frame.KindCompute}.WithDeps(n.Input)
}

func (n RequireCompleteBatchNode) Check(r *internalpb.RetrieveResults) error {
	if r.GetHasMoreResult() {
		if n.Purpose != "" {
			return merr.WrapErrServiceInternalMsg("incomplete QueryView batch for %s", n.Purpose)
		}
		return merr.WrapErrServiceInternalMsg("incomplete QueryView batch")
	}
	if status := r.GetStatus(); status != nil {
		return merr.Error(status)
	}
	return nil
}

func (n RequireCompleteBatchNode) Run(_ context.Context, _ *dag.ExecContext, in dag.Inputs) (dag.Result[*frame.QueryBatch], error) {
	b, err := dag.MustRead(in, n.Input)
	if err != nil {
		return dag.Result[*frame.QueryBatch]{}, err
	}
	for _, r := range b.Results {
		if err := n.Check(r); err != nil {
			return dag.Result[*frame.QueryBatch]{}, err
		}
		if n.OnCompleteShard != nil {
			n.OnCompleteShard(r.GetAllRetrieveCount(), r.GetScannedRemoteBytes(), r.GetScannedTotalBytes())
		}
	}
	return dag.Continue(b), nil
}
