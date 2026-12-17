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

// Each output currently has one main row/hit input. Additional edges name
// the original candidates and shared fields across rerank. Carry the path
// forward by value so a sibling output cannot modify its predecessor.
type path struct {
	lookup    *LogicalLookup
	embed     *LogicalEmbed
	vector    *LogicalVectorScan
	scalar    *LogicalScalarScan
	collapse  *LogicalCollapse
	rank      *LogicalRerank
	agg       *LogicalSearchAgg
	group     *LogicalGroupAgg
	order     *LogicalSort
	page      *LogicalSlice
	post      *LogicalPostProcess
	fetch     *LogicalFetchFields
	highlight *LogicalHighlight
	project   *LogicalProject
}

func (g *LogicalGraph) paths() map[LogicalID]path {
	paths := make(map[LogicalID]path, len(g.Nodes))
	for _, node := range g.Nodes {
		var p path
		if inputs := node.Inputs(); len(inputs) > 0 {
			p = paths[inputs[0]]
		}
		switch n := node.(type) {
		case *LogicalLookup:
			p.lookup = n
		case *LogicalEmbed:
			p.embed = n
		case *LogicalVectorScan:
			p.vector = n
		case *LogicalScalarScan:
			p.scalar = n
		case *LogicalCollapse:
			p.collapse = n
		case *LogicalRerank:
			p.rank = n
			if n.FetchInput != 0 {
				p.fetch = paths[n.FetchInput].fetch
			}
		case *LogicalSearchAgg:
			p.agg = n
		case *LogicalGroupAgg:
			p.group = n
		case *LogicalSort:
			p.order = n
		case *LogicalSlice:
			p.page = n
		case *LogicalPostProcess:
			p.post = n
		case *LogicalFetchFields:
			p.fetch = n
		case *LogicalHighlight:
			p.highlight = n
		case *LogicalProject:
			p.project = n
		}
		paths[node.ID()] = p
	}
	return paths
}
