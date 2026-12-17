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

package dag

import (
	"fmt"
	"strings"
)

// Graph is immutable after Build and can be run concurrently.
type Graph struct {
	id      uint64
	nodes   []*vertex
	outputs []*vertex
	inputs  map[NodeID]*vertex
}

type vertex struct {
	registration
	slot    int
	index   int
	output  bool
	deps    []*vertex
	out     []*vertex
	targets map[NodeID]bool
}

func (v *vertex) consumers() int {
	if v.output {
		return len(v.out) + 1
	}
	return len(v.out)
}

func (g *Graph) Explain() string {
	var b strings.Builder
	joins := [...]string{"JoinAll", "JoinAny", "JoinExactlyOne"}
	modes := [...]string{"OutputMaterialized", "OutputStream"}
	for _, v := range g.nodes {
		fmt.Fprintf(&b, "%s (%s) %s %v %s deps=%v jumps=%v consumers=%d\n",
			v.spec.ID, v.spec.Kind, modes[v.mode], v.typ, joins[v.spec.Join], v.spec.Deps, v.spec.JumpTargets, v.consumers())
	}
	b.WriteString("outputs:")
	for _, v := range g.outputs {
		fmt.Fprintf(&b, " %s", v.spec.ID)
	}
	return b.String()
}
