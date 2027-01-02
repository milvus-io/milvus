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

// observeBarrierWaitError signals that a per-vchannel observe barrier (e.g.
// TruncateCollection) is waiting for observe to advance strictly past tt before
// writes may probe the index. It passes vchannel == "" to WaitObserved so it
// never wakes early on an already-open Index.
type observeBarrierWaitError struct {
	ch       *snpkindex.PChannelIndexManager
	vchannel string
	tt       uint64
}

func (e *observeBarrierWaitError) Error() string {
	return "primary key index observe barrier is pending on vchannel " + e.vchannel
}

func (e *observeBarrierWaitError) Wait(ctx context.Context) error {
	return e.ch.WaitObserved(ctx, "", e.tt)
}

// deferredActivationWaitError signals that a CDC secondary promoted to primary
// while a replicated ActivatePKIndex on vchannel is still waiting for local
// backfill prewarm to catch up and promote.
type deferredActivationWaitError struct {
	ch       *snpkindex.PChannelIndexManager
	vchannel string
	tt       uint64
}

func (e *deferredActivationWaitError) Error() string {
	return "primary key index deferred backfill activation is pending on vchannel " + e.vchannel
}

func (e *deferredActivationWaitError) Wait(ctx context.Context) error {
	return e.ch.WaitBackfillActivation(ctx, e.vchannel, e.tt)
}

// pkIndexWALAdapter bridges RecoverySnapshot.PKIndex (owned by RecoveryStorage)
// to the write-path interceptors without exposing the full Recovery or
// PChannelIndexManager to the interceptors package.
type pkIndexWALAdapter struct {
	rec *snpkindex.Recovery

	mu          sync.Mutex
	promoteTT   uint64                          // pchannel-wide observe barrier set on SwitchOver promotion
	pending     map[string]pendingPKIndexCreate // vchannel -> CreateIndex / ActivatePKIndex awaiting observe
	backfilling map[string]pendingPKIndexCreate // vchannel -> PreparePKIndexBackfill appended before observe
	dropped     map[string]droppedPKIndex       // vchannel -> drop barrier awaiting observedTT > dropTT
	barriers    map[string]uint64               // vchannel -> observe barrier awaiting observedTT > barrierTT (e.g. TruncateCollection)
}

func newPKIndexWALAdapter(rec *snpkindex.Recovery) *pkIndexWALAdapter {
	return &pkIndexWALAdapter{
		rec:         rec,
		pending:     make(map[string]pendingPKIndexCreate),
		backfilling: make(map[string]pendingPKIndexCreate),
		dropped:     make(map[string]droppedPKIndex),
		barriers:    make(map[string]uint64),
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
	// Hold a.mu across ObservedTimeTick/IndexOf and barrier checks so two
	// concurrent writers cannot interleave: a writer holding a stale nil idx or
	// stale observedTT would otherwise see pending/promoteTT/dropped already
	// retired by another writer and bypass deduplication or use a dropped index.
	// Lock order is strictly a.mu -> ch.mu (PChannelIndexManager never calls back).
	// Memory-order invariant: read ObservedTimeTick BEFORE LookupState so an observe
	// position strictly past T always accompanies every Index/Pin change at <= T.
	// LookupState reads Index and BackfillPin under a single ch.mu lock so
	// PromoteBackfillIndex cannot interleave between separate IndexOf / BackfillPinOf calls.
	observedTT := ch.ObservedTimeTick()
	state, err := ch.LookupState(vchannel)
	if err != nil {
		return interceptors.PKIndexTarget{}, false, err
	}
	idx := state.Index

	// 0. Post-SwitchOver promotion barrier: wait until observe has processed
	//    every replicated message up to promoteTT.
	if a.promoteTT > 0 {
		if observedTT > a.promoteTT {
			a.promoteTT = 0
		} else {
			return interceptors.PKIndexTarget{}, false, &pendingEnableWaitError{
				ch:       ch,
				vchannel: "",
				tt:       a.promoteTT,
			}
		}
	}

	// 1. Apply and lazily retire drop barrier ONLY after observedTT > dropTT.
	if drop, hasDrop := a.dropped[vchannel]; hasDrop {
		if observedTT > drop.dropTT {
			delete(a.dropped, vchannel)
		} else if idx != nil && idx.EnableTimeTick() < drop.dropTT &&
			(drop.all || slices.Contains(drop.indexIDs, idx.IndexID())) {
			idx = nil
		}
	}

	// 2. Apply pending CreateIndex / ActivatePKIndex barrier. Do NOT early-return
	//    here so Step 3 per-vchannel observe barriers (e.g. TruncateCollection
	//    appended after CreateIndex) still gate writes until observedTT > barrierTT.
	if pending, hasPending := a.pending[vchannel]; hasPending {
		if idx != nil && (idx.IndexID() == pending.indexID || idx.EnableTimeTick() >= pending.tt || idx.ActivateTimeTick() >= pending.tt) {
			delete(a.pending, vchannel)
			delete(a.backfilling, vchannel)
		} else if observedTT > pending.tt {
			delete(a.pending, vchannel)
		} else {
			return interceptors.PKIndexTarget{}, false, &pendingEnableWaitError{
				ch:       ch,
				vchannel: vchannel,
				tt:       pending.tt,
			}
		}
	}

	// 3. Apply per-vchannel observe barrier (e.g. TruncateCollection).
	//    observeBarrierWaitError passes vchannel == "" to WaitObserved so it
	//    waits strictly for observedTT > barrierTT rather than waking on an
	//    already-open Index.
	if barrierTT, hasBarrier := a.barriers[vchannel]; hasBarrier {
		if observedTT > barrierTT {
			delete(a.barriers, vchannel)
		} else {
			return interceptors.PKIndexTarget{}, false, &observeBarrierWaitError{
				ch:       ch,
				vchannel: vchannel,
				tt:       barrierTT,
			}
		}
	}

	// 4. Return active index target if present.
	if idx != nil {
		delete(a.backfilling, vchannel)
		return interceptors.PKIndexTarget{Decider: idx.Decider(), PKDataType: idx.PKDataType()}, true, nil
	}

	// 5. Deferred CDC secondary activation on a newly promoted primary: block
	//    writes outside the WAL lock until local prewarm promotes and marks ready.
	if state.HasPin && state.Pin.ActivateTimeTick > 0 {
		return interceptors.PKIndexTarget{}, false, &deferredActivationWaitError{
			ch:       ch,
			vchannel: vchannel,
			tt:       state.Pin.ActivateTimeTick,
		}
	}

	// 6. BACKFILLING restriction: reject SerializedExprPlan Delete, txn DML, and legacy Insert V1.
	if state.HasPin {
		suppressedByDrop := false
		if drop, hasDrop := a.dropped[vchannel]; hasDrop && observedTT <= drop.dropTT &&
			state.Pin.CutTimeTick < drop.dropTT && (drop.all || slices.Contains(drop.indexIDs, state.Pin.IndexID)) {
			suppressedByDrop = true
		}
		if !suppressedByDrop {
			return interceptors.PKIndexTarget{Backfilling: true}, true, nil
		}
	}
	if b, hasBF := a.backfilling[vchannel]; hasBF {
		if observedTT <= b.tt {
			return interceptors.PKIndexTarget{Backfilling: true}, true, nil
		}
		delete(a.backfilling, vchannel)
	}
	return interceptors.PKIndexTarget{}, false, nil
}

// OnObserveBarrier arms a per-vchannel observe barrier at tt (e.g. after
// TruncateCollection is appended under the vchannel exclusive lock) so
// subsequent writes wait until observe passes tt before probing.
func (a *pkIndexWALAdapter) OnObserveBarrier(vchannel string, tt uint64) {
	ch := a.rec.Manager()

	a.mu.Lock()
	defer a.mu.Unlock()
	observedTT := ch.ObservedTimeTick()
	idx, _ := ch.IndexOf(vchannel)
	for vch, bTT := range a.barriers {
		if observedTT > bTT {
			delete(a.barriers, vch)
		}
	}
	_, hasPending := a.pending[vchannel]
	if idx == nil && !hasPending {
		return
	}
	if observedTT > tt {
		return
	}
	if tt > a.barriers[vchannel] {
		a.barriers[vchannel] = tt
	}
}

// OnCreateIndexPending marks vchannel as waiting for observe to decide indexID at tt.
func (a *pkIndexWALAdapter) OnCreateIndexPending(vchannel string, indexID int64, tt uint64) {
	a.mu.Lock()
	if tt > a.pending[vchannel].tt {
		a.pending[vchannel] = pendingPKIndexCreate{indexID: indexID, tt: tt}
	}
	a.mu.Unlock()
}

// OnBackfillPrepared marks vchannel as BACKFILLING on the write path as soon as
// PreparePKIndexBackfill is appended under the exclusive vchannel WAL lock.
func (a *pkIndexWALAdapter) OnBackfillPrepared(vchannel string, indexID int64, tt uint64) {
	a.mu.Lock()
	if tt > a.backfilling[vchannel].tt {
		a.backfilling[vchannel] = pendingPKIndexCreate{indexID: indexID, tt: tt}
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
	observedTT := ch.ObservedTimeTick()
	state, _ := ch.LookupState(vchannel)
	idx, hasPin := state.Index, state.HasPin
	// Lazily prune expired drop and observe barriers from any vchannel (e.g.
	// previously dropped collections whose vchannel will never receive another Lookup).
	for vch, d := range a.dropped {
		if observedTT > d.dropTT {
			delete(a.dropped, vch)
		}
	}
	for vch, bTT := range a.barriers {
		if observedTT > bTT {
			delete(a.barriers, vch)
		}
	}
	if len(indexIDs) == 0 {
		if bTT, ok := a.barriers[vchannel]; ok && bTT <= dropTT {
			delete(a.barriers, vchannel)
		}
	}
	p, hasPending := a.pending[vchannel]
	if hasPending && (len(indexIDs) == 0 || slices.Contains(indexIDs, p.indexID)) {
		delete(a.pending, vchannel)
	}
	b, hasBF := a.backfilling[vchannel]
	if hasBF && (len(indexIDs) == 0 || slices.Contains(indexIDs, b.indexID)) {
		delete(a.backfilling, vchannel)
	}
	cur, hasDrop := a.dropped[vchannel]
	if idx == nil && !hasPending && !hasBF && !hasPin && !hasDrop {
		// No open, pending, backfilling, or previously dropped PK index exists on this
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
