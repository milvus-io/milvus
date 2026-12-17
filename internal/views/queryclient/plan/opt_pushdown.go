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

package plan

import (
	"context"
	"slices"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type PartitionRouteAndPushdownPass struct{}

// A shared logical prefix must retain enough rows and columns for any
// ordered consumer. When lowering separate output paths, a plain sibling
// still owns its offset and aggregate finalization. Detach only the two
// annotations that can differ, leaving the shared graph unchanged.
func (p *path) localizePushdown() {
	if p.order != nil {
		return
	}
	if p.vector != nil && p.vector.ReduceOffset != p.vector.Offset {
		p.vector = copyValue(p.vector)
		p.vector.ReduceOffset = p.vector.Offset
	}
	if p.group != nil && p.group.EmitRawGroupLayout {
		p.group = copyValue(p.group)
		p.group.EmitRawGroupLayout = false
	}
}

func (PartitionRouteAndPushdownPass) apply(g *LogicalGraph, ctx OptimizeContext) error {
	// Propagate downstream constraints only along the corresponding edges.
	// Unrelated outputs must not affect each other's windows or layouts.
	ordered := make(map[LogicalID]bool)
	post := make(map[LogicalID]bool)
	for i := len(g.Nodes) - 1; i >= 0; i-- {
		node := g.Nodes[i]
		id := node.ID()
		if post[id] {
			switch node.(type) {
			case *LogicalSort, *LogicalGroupAgg:
				return merr.WrapErrServiceInternalMsg("PostProcess requires a plain Query pipeline")
			}
		}
		switch n := node.(type) {
		case *LogicalPostProcess:
			post[id] = true
		case *LogicalSort:
			ordered[id] = true
		case *LogicalGroupAgg:
			n.EmitRawGroupLayout = ordered[id] && !n.HasPercentile
		case *LogicalVectorScan:
			n.ReduceOffset = n.Offset
			if ordered[id] {
				if n.IsAdvanced {
					return merr.WrapErrParameterInvalidMsg("order_by is not supported for hybrid search")
				}
				n.ReduceOffset = 0
			}
		}
		for _, dep := range node.Inputs() {
			ordered[dep] = ordered[dep] || ordered[id]
			post[dep] = post[dep] || post[id]
		}
	}
	if ctx.Context == nil {
		ctx.Context = context.TODO()
	}
	for _, node := range g.Nodes {
		switch n := node.(type) {
		case *LogicalVectorScan:
			if ctx.PartitionRouter != nil {
				parts, paths, err := ctx.PartitionRouter.Route(ctx.Context, n)
				if err != nil {
					return err
				}
				n.PartitionIDs = slices.Clone(parts)
				n.SubPartitionIDs = cloneSlices(paths)
			}
			if ctx.SingleShardChecker != nil {
				n.SingleShardComplete = ctx.SingleShardChecker(n)
			}
		case *LogicalScalarScan:
			if ctx.PartitionRouter != nil {
				parts, _, err := ctx.PartitionRouter.Route(ctx.Context, n)
				if err != nil {
					return err
				}
				n.PartitionIDs = slices.Clone(parts)
			}
			if ctx.SingleShardChecker != nil {
				n.SingleShardComplete = ctx.SingleShardChecker(n)
			}
		}
	}
	return nil
}
