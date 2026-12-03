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

package dataview

// ReferencedClusterSnapshots includes every acquirable version, in-flight
// catalog deletes and leases kept by resident QueryViews across collection drop.
func (m *dataViewManager) ReferencedClusterSnapshots() map[string]bool {
	m.mu.RLock()
	states := make([]*collectionState, 0, len(m.states)+len(m.detached))
	for _, state := range m.states {
		states = append(states, state)
	}
	for state := range m.detached {
		states = append(states, state)
	}
	m.mu.RUnlock()

	refs := make(map[string]bool)
	for _, state := range states {
		state.mu.Lock()
		for _, entry := range state.versions {
			if state.dropped && entry.refs.count == 0 {
				continue
			}
			for _, shard := range entry.view.GetShards() {
				for _, part := range shard.GetPartitions() {
					for _, ref := range part.GetClusterStats() {
						refs[ref.GetPath()] = true
					}
				}
			}
		}
		state.mu.Unlock()
	}
	return refs
}

// ReferencedClusterDeltas returns every MCDP delta path currently referenced by
// any live or detached-with-lease DataView snapshot.
func (m *dataViewManager) ReferencedClusterDeltas() map[string]bool {
	m.mu.RLock()
	states := make([]*collectionState, 0, len(m.states)+len(m.detached))
	for _, state := range m.states {
		states = append(states, state)
	}
	for state := range m.detached {
		states = append(states, state)
	}
	m.mu.RUnlock()

	refs := make(map[string]bool)
	for _, state := range states {
		state.mu.Lock()
		for _, entry := range state.versions {
			if state.dropped && entry.refs.count == 0 {
				continue
			}
			for _, shard := range entry.view.GetShards() {
				for _, part := range shard.GetPartitions() {
					for _, delta := range part.GetClusterDeltas() {
						refs[delta.GetPath()] = true
					}
				}
			}
		}
		state.mu.Unlock()
	}
	return refs
}

// releaseDrained is called under state.mu. Once detached, acquisition through
// stale state pointers is fenced and lease counts can only decrease.
func (state *collectionState) releaseDrained() {
	if state.onDrain == nil {
		return
	}
	for _, entry := range state.versions {
		if entry.refs.count > 0 {
			return
		}
	}
	state.onDrain()
	state.onDrain = nil
}
