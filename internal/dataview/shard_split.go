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
	"context"
	"sync"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// ShardSplitAdoptionTx holds the per-collection DataView mutation lock across a
// split adoption attempt or reconciliation of an ambiguous prior commit.
type ShardSplitAdoptionTx struct {
	Base          *viewpb.DataViewOfCollection
	Next          *viewpb.DataViewOfCollection
	Pending       bool
	Commit        func() error
	ReconcileView func(ctx context.Context, version *viewpb.DataVersion, beforeUnlock func()) error
	MarkPending   func()
	ClearPending  func()
	Abort         func()
}

// PrepareShardSplit serializes source membership capture with Flush, compaction,
// and reconciliation. The caller publishes the catalog roots and SegmentMeta
// while this lock is held, then installs that exact view before releasing it.
func (m *dataViewManager) PrepareShardSplit(collectionID int64) (base, next *viewpb.DataViewOfCollection, commit func() error, abort func(), err error) {
	state, unlock := m.lockStateForMutation(collectionID)
	if state == nil {
		return nil, nil, nil, nil, merr.WrapErrServiceNotReadyMsg("collection %d DataView was dropped", collectionID)
	}
	if state.adoptionPending {
		unlock()
		return nil, nil, nil, nil, merr.WrapErrServiceNotReadyMsg("collection %d split adoption outcome is pending reconciliation", collectionID)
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

// PrepareShardSplitAdoption acquires the collection DataView lock for split
// adoption even while a previous ambiguous adoption outcome is quarantined.
// If an adoption catalog write returns an uncertain error, calling MarkPending
// before Abort prevents concurrent flushes/compactions from publishing a
// diverging lineage until a retry reconciles memory with etcd.
func (m *dataViewManager) PrepareShardSplitAdoption(collectionID int64) (*ShardSplitAdoptionTx, error) {
	state, unlock := m.lockStateForMutation(collectionID)
	if state == nil {
		return nil, merr.WrapErrServiceNotReadyMsg("collection %d DataView was dropped", collectionID)
	}
	base := latestView(state)
	if base == nil {
		unlock()
		return nil, merr.WrapErrServiceNotReadyMsg("collection %d has no published DataView", collectionID)
	}
	next := canonicalDataViewClone(base)
	next.DataVersion = nextDataVersion(base, dataViewAdvanceCompact)
	var once sync.Once
	install := func(view *viewpb.DataViewOfCollection) error {
		var result error
		once.Do(func() {
			defer unlock()
			result = m.persistMemoryLockedWithStats(state, view, state.latest.stats)
			if result == nil {
				state.adoptionPending = false
			}
			state.changed.NotifyAll()
		})
		return result
	}
	return &ShardSplitAdoptionTx{
		Base:    base,
		Next:    next,
		Pending: state.adoptionPending,
		Commit: func() error {
			return install(next)
		},
		ReconcileView: func(ctx context.Context, version *viewpb.DataVersion, beforeUnlock func()) error {
			var views []*viewpb.DataViewOfCollection
			var err error
			if scoped, ok := m.catalog.(interface {
				ListDataViews(context.Context, int64) ([]*viewpb.DataViewOfCollection, error)
			}); ok {
				views, err = scoped.ListDataViews(ctx, collectionID)
			} else {
				views, err = m.catalog.ListAllDataViews(ctx)
			}
			if err != nil {
				return err
			}
			for _, v := range views {
				if v.GetCollectionId() == collectionID && proto.Equal(v.GetDataVersion(), version) {
					if beforeUnlock != nil {
						beforeUnlock()
					}
					return install(v)
				}
			}
			return merr.WrapErrDataIntegrityMsg("committed adoption DataView %v missing for collection %d", version, collectionID)
		},
		MarkPending: func() {
			state.adoptionPending = true
		},
		ClearPending: func() {
			state.adoptionPending = false
		},
		Abort: func() {
			once.Do(unlock)
		},
	}, nil
}
