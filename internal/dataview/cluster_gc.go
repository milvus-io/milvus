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
// Refresh DataViewRef leases, and leases kept by resident QueryViews across collection drop.
func (m *dataViewManager) ReferencedClusterSnapshots(root string) map[string]bool {
	states := m.allRetainedStates()

	refs := make(map[string]bool)
	for _, state := range states {
		state.mu.Lock()
		for _, entry := range state.versions {
			if entry.isTombstone || (state.dropped && entry.refs.count == 0) {
				continue
			}
			collID := entry.view.GetCollectionId()
			for _, shard := range entry.view.GetShards() {
				ch := shard.GetVchannel()
				for _, part := range shard.GetPartitions() {
					partID := part.GetPartitionId()
					for _, cs := range part.GetClusterStats() {
						if cs == nil || len(cs.ProtoReflect().GetUnknown()) > 0 {
							refs["<invalid-partition-cluster-stats>"] = true
							continue
						}
						ref := PartitionStatsToSnapshotRef(root, collID, partID, ch, cs)
						if ref == nil {
							refs["<invalid-partition-cluster-stats>"] = true
							continue
						}
						refs[ref.GetPath()] = true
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
