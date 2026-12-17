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

import "context"

// PartitionRouter sees the original parsed predicates. The second return value
// contains per-path routes for hybrid search, in sub-request order.
type PartitionRouter interface {
	Route(context.Context, LogicalNode) ([]int64, [][]int64, error)
}

type OptimizeContext struct {
	Context            context.Context
	PartitionRouter    PartitionRouter
	SingleShardChecker func(LogicalNode) bool
}

// Optimize owns a single private copy for the three ordered passes.
func Optimize(g *LogicalGraph, ctx OptimizeContext) (*LogicalGraph, error) {
	if err := g.Validate(); err != nil {
		return nil, err
	}
	out := g.Clone()
	DeadNodeAndCSEPass{}.apply(out)
	if err := (PartitionRouteAndPushdownPass{}).apply(out, ctx); err != nil {
		return nil, err
	}
	if err := (ColumnPruningAndLateMaterializationPass{}).apply(out); err != nil {
		return nil, err
	}
	return out.finish()
}

// rewriteInputs follows the same edge set as Inputs, including optional
// references to a pre-rank frame and to the field batch shared across rerank.
func rewriteInputs(node LogicalNode, aliases map[LogicalID]LogicalID) {
	resolve := func(id LogicalID) LogicalID {
		if to, ok := aliases[id]; ok {
			return to
		}
		return id
	}
	switch n := node.(type) {
	case *LogicalEmbed:
		n.Input = resolve(n.Input)
	case *LogicalVectorScan:
		n.Input = resolve(n.Input)
	case *LogicalScalarScan:
		n.Input = resolve(n.Input)
	case *LogicalCollapse:
		n.Input = resolve(n.Input)
	case *LogicalRerank:
		n.Input = resolve(n.Input)
		n.ScanInput = resolve(n.ScanInput)
		n.FetchInput = resolve(n.FetchInput)
	case *LogicalSearchAgg:
		n.Input = resolve(n.Input)
	case *LogicalGroupAgg:
		n.Input = resolve(n.Input)
	case *LogicalSort:
		n.Input = resolve(n.Input)
	case *LogicalSlice:
		n.Input = resolve(n.Input)
	case *LogicalPostProcess:
		n.Input = resolve(n.Input)
	case *LogicalFetchFields:
		n.Input = resolve(n.Input)
		n.SourceScan = resolve(n.SourceScan)
	case *LogicalHighlight:
		n.Input = resolve(n.Input)
	case *LogicalProject:
		n.Input = resolve(n.Input)
	}
}
