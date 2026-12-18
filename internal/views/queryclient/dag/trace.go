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

import "context"

type NodeStatus string

const (
	Done           NodeStatus = "Done"
	BypassSkipped  NodeStatus = "BypassSkipped"
	CascadeSkipped NodeStatus = "CascadeSkipped"
	Jumped         NodeStatus = "Jumped"
	Failed         NodeStatus = "Failed"
)

// NodeProfile contains optional, node-reported counters. A nil profile means
// the node did not measure its work. The executor never inspects row data.
type NodeProfile struct {
	InputRows   int64
	OutputRows  int64
	OutputBytes int64
}

type NodeTraceEvent struct {
	NodeID   NodeID
	Kind     NodeKind
	Status   NodeStatus
	JumpTo   []NodeID
	Cost     any
	Profile  *NodeProfile
	Err      error
	SubTrace *ExecutionTrace
}

// ExecutionTrace contains terminal events in the order the scheduler
// processed them. Nested traces are attached to their calling node only.
type ExecutionTrace struct {
	Events []NodeTraceEvent
}

func (s *scheduler) record(ctx context.Context, v *vertex, event NodeTraceEvent) {
	event.NodeID, event.Kind = v.spec.ID, v.spec.Kind
	if s.trace != nil {
		s.trace.Events = append(s.trace.Events, event)
	}
	if observe := s.executor.ec.Observer; observe != nil {
		observe(ctx, event)
	}
}
