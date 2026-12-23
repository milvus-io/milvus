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

package adaptor

import (
	"context"
	"slices"
	"sync"

	snpkindex "github.com/milvus-io/milvus/internal/streamingnode/server/pkindex"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
)

type pendingPKIndexCreate struct {
	indexID int64
	tt      uint64
}

type droppedPKIndex struct {
	all      bool
	indexIDs []int64
	dropTT   uint64
}

// pendingEnableWaitError signals that a KV primary key CreateIndex on vchannel (or
// a pchannel-wide SwitchOver promotion barrier when vchannel == "") is waiting
// for the WAL observe loop. The write-path Acquire turns it into
// *redo.WaitRequiredError so the write waits outside the WAL lock.
type pendingEnableWaitError struct {
	ch       *snpkindex.PChannelIndexManager
	vchannel string
	tt       uint64
}

func (e *pendingEnableWaitError) Error() string {
	if e.vchannel == "" {
		return "primary key index promotion is pending observe"
	}
	return "primary key index enable is pending observe on vchannel " + e.vchannel
}

func (e *pendingEnableWaitError) Wait(ctx context.Context) error {
	return e.ch.WaitObserved(ctx, e.vchannel, e.tt)
}

// pkIndexWALAdapter bridges RecoverySnapshot.PKIndex (owned by RecoveryStorage)
// to the write-path interceptors without exposing the full Recovery or
// PChannelIndexManager to the interceptors package.
type pkIndexWALAdapter struct {
	rec *snpkindex.Recovery

	mu        sync.Mutex
	promoteTT uint64                          // pchannel-wide observe barrier set on SwitchOver promotion
	pending   map[string]pendingPKIndexCreate // vchannel -> CreateIndex awaiting observe
	dropped   map[string]droppedPKIndex       // vchannel -> drop barrier awaiting lastObserved > dropTT
}

func newPKIndexWALAdapter(rec *snpkindex.Recovery) *pkIndexWALAdapter {
	return &pkIndexWALAdapter{
		rec:     rec,
		pending: make(map[string]pendingPKIndexCreate),
		dropped: make(map[string]droppedPKIndex),
	}
}

// OnPromote arms a pchannel-wide observe barrier at tt on CDC SwitchOver
// (SECONDARY -> PRIMARY) so native writes wait until observe has processed
// every replicated CreateIndex/DropIndex/DML up to promotion.
func (a *pkIndexWALAdapter) OnPromote(tt uint64) {
	a.mu.Lock()
	if tt > a.promoteTT {
		a.promoteTT = tt
	}
	a.mu.Unlock()
}

// Lookup implements interceptors.PKIndexLookup.
func (a *pkIndexWALAdapter) Lookup(vchannel string) (interceptors.PKIndexTarget, bool, error) {
	ch := a.rec.Manager()

	a.mu.Lock()
	defer a.mu.Unlock()
	// Hold a.mu across LastObserved/IndexOf and barrier checks so two concurrent
	// writers cannot interleave: a writer holding a stale nil idx or stale
	// lastObserved would otherwise see pending/promoteTT/dropped already retired
	// by another writer and bypass deduplication or use a dropped index.
	// Lock order is strictly a.mu -> ch.mu (PChannelIndexManager never calls back).
	// Memory-order invariant: read LastObserved BEFORE IndexOf so an observe
	// position strictly past T always accompanies every Index opened/detached at <= T.
	lastObserved := ch.LastObserved()
	idx, err := ch.IndexOf(vchannel)
	if err != nil {
		return interceptors.PKIndexTarget{}, false, err
	}

	// 0. Post-SwitchOver promotion barrier: wait until observe has processed
	//    every replicated message up to promoteTT.
	if a.promoteTT > 0 {
		if lastObserved > a.promoteTT {
			a.promoteTT = 0
		} else {
			return interceptors.PKIndexTarget{}, false, &pendingEnableWaitError{
				ch:       ch,
				vchannel: "",
				tt:       a.promoteTT,
			}
		}
	}

	// 1. Apply and lazily retire drop barrier ONLY after lastObserved > dropTT.
	if drop, hasDrop := a.dropped[vchannel]; hasDrop {
		if lastObserved > drop.dropTT {
			delete(a.dropped, vchannel)
		} else if idx != nil && idx.EnableTimeTick() < drop.dropTT &&
			(drop.all || slices.Contains(drop.indexIDs, idx.IndexID())) {
			idx = nil
		}
	}

	// 2. Apply pending CreateIndex barrier.
	if pending, hasPending := a.pending[vchannel]; hasPending {
		if idx != nil && (idx.IndexID() == pending.indexID || idx.EnableTimeTick() >= pending.tt) {
			delete(a.pending, vchannel)
			return interceptors.PKIndexTarget{Decider: idx.Decider(), PKDataType: idx.PKDataType()}, true, nil
		}
		if lastObserved > pending.tt {
			delete(a.pending, vchannel)
			if idx != nil {
				return interceptors.PKIndexTarget{Decider: idx.Decider(), PKDataType: idx.PKDataType()}, true, nil
			}
			return interceptors.PKIndexTarget{}, false, nil
		}
		return interceptors.PKIndexTarget{}, false, &pendingEnableWaitError{
			ch:       ch,
			vchannel: vchannel,
			tt:       pending.tt,
		}
	}

	if idx != nil {
		return interceptors.PKIndexTarget{Decider: idx.Decider(), PKDataType: idx.PKDataType()}, true, nil
	}
	return interceptors.PKIndexTarget{}, false, nil
}

// OnCreateIndexPending marks vchannel as waiting for observe to decide indexID at tt.
func (a *pkIndexWALAdapter) OnCreateIndexPending(vchannel string, indexID int64, tt uint64) {
	a.mu.Lock()
	if tt > a.pending[vchannel].tt {
		a.pending[vchannel] = pendingPKIndexCreate{indexID: indexID, tt: tt}
	}
	a.mu.Unlock()
}

// OnDropIndexAppended stops writes on vchannel from using the dropped index
// until observe passes dropTT. An empty indexIDs slice matches any index
// (drop-all or DropCollection).
func (a *pkIndexWALAdapter) OnDropIndexAppended(vchannel string, indexIDs []int64, dropTT uint64) {
	ch := a.rec.Manager()

	a.mu.Lock()
	defer a.mu.Unlock()
	lastObserved := ch.LastObserved()
	idx, _ := ch.IndexOf(vchannel)
	// Lazily prune expired drop barriers from any vchannel (e.g. previously
	// dropped collections whose vchannel will never receive another Lookup).
	for vch, d := range a.dropped {
		if lastObserved > d.dropTT {
			delete(a.dropped, vch)
		}
	}
	p, hasPending := a.pending[vchannel]
	if hasPending && (len(indexIDs) == 0 || slices.Contains(indexIDs, p.indexID)) {
		delete(a.pending, vchannel)
	}
	cur, hasDrop := a.dropped[vchannel]
	if idx == nil && !hasPending && !hasDrop {
		// No open, pending, or previously dropped PK index exists on this
		// vchannel. Skip inserting a barrier so DropCollection on non-pkindex
		// collections (or CDC secondaries) never leaks a.dropped entries.
		return
	}
	if dropTT > cur.dropTT {
		cur.dropTT = dropTT
	}
	if len(indexIDs) == 0 || cur.all {
		cur.all = true
		cur.indexIDs = nil
	} else {
		for _, id := range indexIDs {
			if !slices.Contains(cur.indexIDs, id) {
				cur.indexIDs = append(cur.indexIDs, id)
			}
		}
	}
	a.dropped[vchannel] = cur
}

// ReportCorrupted marks vchannel for local directory wipe at Close and marks
// the WAL unavailable so the next open downloads clean SSTs from the manifest.
func (a *pkIndexWALAdapter) ReportCorrupted(vchannel string, err error) {
	a.rec.ReportCorrupted(vchannel, err)
}
