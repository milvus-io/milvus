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

import (
	"sync"

	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// PrepareShardSplit serializes source membership capture with Flush, compaction,
// and reconciliation. The caller publishes the catalog roots and SegmentMeta
// while this lock is held, then installs that exact view before releasing it.
func (m *dataViewManager) PrepareShardSplit(collectionID int64) (base, next *viewpb.DataViewOfCollection, commit func() error, abort func(), err error) {
	state, unlock := m.lockStateForMutation(collectionID)
	if state == nil {
		return nil, nil, nil, nil, merr.WrapErrServiceNotReadyMsg("collection %d DataView was dropped", collectionID)
	}
	base = latestView(state)
	if base == nil {
		unlock()
		return nil, nil, nil, nil, merr.WrapErrServiceNotReadyMsg("collection %d has no published DataView", collectionID)
	}
	next = canonicalDataViewClone(base)
	next.DataVersion = nextDataVersion(base, dataViewAdvanceCompact)
	var once sync.Once
	var result error
	commit = func() error {
		once.Do(func() {
			defer unlock()
			result = m.persistMemoryLockedWithStats(state, next, state.latest.stats)
			state.changed.NotifyAll()
		})
		return result
	}
	return base, next, commit, func() { once.Do(unlock) }, nil
}
