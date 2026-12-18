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

import "fmt"

type DeadNodeAndCSEPass struct{}

// Only live nodes are candidates: an unused definition must not determine
// which of two equivalent subplans survives. Inputs are canonical by the
// time we visit their consumer, so one forward sweep suffices for CSE.
func (DeadNodeAndCSEPass) apply(g *LogicalGraph) {
	live := make(map[LogicalID]bool, len(g.Nodes))
	for _, id := range g.Outputs {
		live[id] = true
	}
	for i := len(g.Nodes) - 1; i >= 0; i-- {
		n := g.Nodes[i]
		if live[n.ID()] {
			for _, id := range n.Inputs() {
				live[id] = true
			}
		}
	}
	canonical := make(map[string]LogicalID)
	aliases := make(map[LogicalID]LogicalID, len(live))
	kept := g.Nodes[:0]
	for _, n := range g.Nodes {
		if !live[n.ID()] {
			continue
		}
		rewriteInputs(n, aliases)
		if key := cseKey(n); key != "" {
			if first, ok := canonical[key]; ok {
				aliases[n.ID()] = first
				continue
			}
			canonical[key] = n.ID()
		}
		aliases[n.ID()] = n.ID()
		kept = append(kept, n)
	}
	clear(g.Nodes[len(kept):])
	g.Nodes = kept
	for i, id := range g.Outputs {
		g.Outputs[i] = aliases[id]
	}
	for name, id := range g.Named {
		if !live[id] {
			delete(g.Named, name)
		} else {
			g.Named[name] = aliases[id]
		}
	}
}

func cseKey(node LogicalNode) string {
	switch n := node.(type) {
	case *LogicalEmbed:
		if n.Input != 0 || n.Signature != "" {
			return fmt.Sprintf("embed %d %d %d %v %q", n.Input, n.CollectionID, n.SchemaVersion, n.QueryFieldIDs, n.Signature)
		}
	case *LogicalLookup:
		// Quote every string, including individual VarChar IDs, so whitespace
		// and delimiters inside user expressions cannot alias another key.
		return fmt.Sprintf("lookup %d %q %q %q %T %v %q %q %q %t %t %q %t",
			n.Purpose, n.DBName, n.CollectionName, n.Expr, n.IDs.GetIdField(), n.IDs.GetIntId().GetData(),
			n.IDs.GetStrId().GetData(), n.OutputFields, n.TargetField, n.BM25, n.CollectReadUsage, n.Username, n.IgnoreGrowing)
	}
	return ""
}
