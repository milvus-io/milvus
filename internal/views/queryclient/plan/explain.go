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
	"fmt"
	"maps"
	"slices"
	"strings"
)

// Explain is stable in topological order and excludes payloads, credentials,
// runtime addresses and map iteration order.
func (g *LogicalGraph) Explain() string {
	var b strings.Builder
	for _, n := range g.Nodes {
		fmt.Fprintf(&b, "%d %s inputs=%v %s\n", n.ID(), n.Kind(), n.Inputs(), n.Explain())
	}
	for _, name := range slices.Sorted(maps.Keys(g.Named)) {
		fmt.Fprintf(&b, "define %q=%d\n", name, g.Named[name])
	}
	fmt.Fprintf(&b, "outputs=%v", g.Outputs)
	return b.String()
}

func (n LogicalLookup) Explain() string {
	return fmt.Sprintf("purpose=%d collection=%q fields=%q", n.Purpose, n.CollectionName, n.OutputFields)
}

func (n LogicalEmbed) Explain() string {
	return fmt.Sprintf("collection=%d version=%d fields=%v", n.CollectionID, n.SchemaVersion, n.QueryFieldIDs)
}

func (n LogicalVectorScan) Explain() string {
	p := n.ExecutionPolicy()
	return fmt.Sprintf("collection=%d hybrid=%t topk=%d offset=%d reduceOffset=%d partitions=%v subPartitions=%v fields=%v singleShard=%t fallback=%t recall=%t requested=%t",
		n.CollectionID, n.IsAdvanced, n.TopK, n.Offset, n.ReduceOffset, n.PartitionIDs, n.SubPartitionIDs, n.ScanOutputCols, n.SingleShardComplete, p.Fallback.Enabled, p.Recall.Allowed, p.Recall.Requested)
}

func (n LogicalScalarScan) Explain() string {
	return fmt.Sprintf("collection=%d limit=%d offset=%d partitions=%v fields=%v singleShard=%t complete=%t", n.CollectionID, n.Limit, n.Offset, n.PartitionIDs, n.OutputFieldIDs, n.SingleShardComplete, n.RequireComplete)
}
func (n LogicalCollapse) Explain() string { return fmt.Sprintf("paths=%d", len(n.SubSearches)) }
func (n LogicalRerank) Explain() string {
	return fmt.Sprintf("hybrid=%t chain=%t limit=%d offset=%d fields=%v", n.IsHybrid, n.Spec.Chain != nil, n.Spec.Limit, n.Spec.Offset, n.InputFieldIDs)
}
func (n LogicalSearchAgg) Explain() string { return fmt.Sprintf("round=%d", n.RoundDecimal) }
func (n LogicalGroupAgg) Explain() string {
	return fmt.Sprintf("groups=%v percentile=%t raw=%t", n.Spec.GroupByFieldIDs, n.HasPercentile, n.EmitRawGroupLayout)
}

func (n LogicalSort) Explain() string {
	if n.IsSearch {
		return fmt.Sprintf("fields=%v limit=%d offset=%d", n.SearchOrder.Fields, n.SearchOrder.Limit, n.SearchOrder.Offset)
	}
	return fmt.Sprintf("fields=%v topk=%d", n.QueryOrder.Fields, n.TopK)
}
func (n LogicalSlice) Explain() string       { return fmt.Sprintf("limit=%d offset=%d", n.Limit, n.Offset) }
func (n LogicalPostProcess) Explain() string { return fmt.Sprintf("columns=%v", n.OutputSchema().Cols) }
func (n LogicalFetchFields) Explain() string {
	return fmt.Sprintf("mode=%s fields=%q reuse=%t", n.Mode, n.Fields, n.ReuseAfterRerank)
}

func (n LogicalHighlight) Explain() string {
	return fmt.Sprintf("tasks=%d fields=%v", len(n.Spec.Tasks), n.RequiredFieldIDs)
}

func (n LogicalProject) Explain() string {
	return fmt.Sprintf("search=%t delete=%t keep=%v prune=%v output=%v", n.IsSearch, n.IsDelete, n.KeepCols, n.PruneCols, n.OutputFieldIDs)
}
