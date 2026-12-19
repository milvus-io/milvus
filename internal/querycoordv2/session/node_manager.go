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

package session

import (
	"maps"
	"sync"

	"github.com/blang/semver/v4"

	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
)

type NodeManager struct {
	mu    sync.RWMutex
	nodes map[int64]*NodeInfo
}

// NodeChanges describes one discovery event or a complete relist.
type NodeChanges struct {
	Removed  []int64
	Added    []*NodeInfo
	Stopping []int64
}

// ApplyChanges publishes all changes together so readers cannot see a vacancy
// between the removal of a stale session and the arrival of its replacement.
func (m *NodeManager) ApplyChanges(changes NodeChanges) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, id := range changes.Removed {
		delete(m.nodes, id)
	}
	for _, node := range changes.Added {
		m.nodes[node.ID()] = node
	}
	for _, id := range changes.Stopping {
		if node := m.nodes[id]; node != nil {
			node.SetState(NodeStateStopping)
		}
	}
	if len(changes.Removed) > 0 || len(changes.Added) > 0 {
		metrics.QueryCoordNumQueryNodes.WithLabelValues().Set(float64(len(m.nodes)))
	}
}

func (m *NodeManager) Add(node *NodeInfo) {
	m.ApplyChanges(NodeChanges{Added: []*NodeInfo{node}})
}

func (m *NodeManager) Remove(nodeID int64) {
	m.ApplyChanges(NodeChanges{Removed: []int64{nodeID}})
}

func (m *NodeManager) Stopping(nodeID int64) {
	m.ApplyChanges(NodeChanges{Stopping: []int64{nodeID}})
}

// Snapshot captures session membership while preserving each session's identity.
func (m *NodeManager) Snapshot() map[int64]*NodeInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return maps.Clone(m.nodes)
}

func (m *NodeManager) Get(nodeID int64) *NodeInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.nodes[nodeID]
}

func (m *NodeManager) GetAll() []*NodeInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()
	ret := make([]*NodeInfo, 0, len(m.nodes))
	for _, n := range m.nodes {
		ret = append(ret, n)
	}
	return ret
}

func NewNodeManager() *NodeManager {
	return &NodeManager{
		nodes: make(map[int64]*NodeInfo),
	}
}

type State int

const (
	NormalStateName   = "active"
	StoppingStateName = "stopping"
	SuspendStateName  = "suspended"
)

type ImmutableNodeInfo struct {
	NodeID   int64
	Address  string
	Hostname string
	Version  semver.Version
	Labels   map[string]string
}

const (
	NodeStateNormal State = iota
	NodeStateStopping
)

var stateNameMap = map[State]string{
	NodeStateNormal:   NormalStateName,
	NodeStateStopping: StoppingStateName,
}

func (s State) String() string {
	return stateNameMap[s]
}

type NodeInfo struct {
	stats
	mu            sync.RWMutex
	immutableInfo ImmutableNodeInfo
	state         State
}

func (n *NodeInfo) ID() int64 {
	return n.immutableInfo.NodeID
}

func (n *NodeInfo) Addr() string {
	return n.immutableInfo.Address
}

func (n *NodeInfo) Hostname() string {
	return n.immutableInfo.Hostname
}

func (n *NodeInfo) Labels() map[string]string {
	return n.immutableInfo.Labels
}

func (n *NodeInfo) IsEmbeddedQueryNodeInStreamingNode() bool {
	// Since 2.6.8, we introduce a new label rule for session,
	// the LegacyLabelStreamingNodeEmbeddedQueryNode is used before 2.6.8, so we need to check both key to keep compatibility.
	return n.immutableInfo.Labels[sessionutil.LabelStreamingNodeEmbeddedQueryNode] == "1" ||
		n.immutableInfo.Labels[sessionutil.LegacyLabelStreamingNodeEmbeddedQueryNode] == "1"
}

// ResourceGroupName returns the resource group name of the current node.
func (n *NodeInfo) ResourceGroupName() string {
	return n.immutableInfo.Labels[sessionutil.LabelResourceGroup]
}

// return node's memory capacity in mb
func (n *NodeInfo) MemCapacity() float64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.getMemCapacity()
}

func (n *NodeInfo) IsStoppingState() bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.state == NodeStateStopping
}

func (n *NodeInfo) SetState(s State) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.state = s
}

func (n *NodeInfo) GetState() State {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.state
}

func (n *NodeInfo) UpdateStats(opts ...StatsOption) {
	n.mu.Lock()
	for _, opt := range opts {
		opt(n)
	}
	n.mu.Unlock()
}

func NewNodeInfo(info ImmutableNodeInfo) *NodeInfo {
	return &NodeInfo{
		stats:         newStats(),
		immutableInfo: info,
	}
}

type StatsOption func(*NodeInfo)

func WithMemCapacity(capacity float64) StatsOption {
	return func(n *NodeInfo) {
		n.setMemCapacity(capacity)
	}
}
