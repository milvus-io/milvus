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

package dedup

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"

	pkroot "github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/codec"
	"github.com/milvus-io/milvus/internal/pkindex/engine"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

var (
	errValueCountMismatch      = errors.New("primary key index engine returned a wrong number of values")
	errInvalidWriteKind        = errors.New("invalid primary key index write kind")
	errPartitionCountMismatch  = errors.New("primary key index partition count does not match key count")
	errExpirationCountMismatch = errors.New("primary key index expiration count does not match key count")
	errDuplicatePK             = errors.New("duplicate primary key in decide request")
)

// decider makes the write path decisions of one vchannel on top of its engine.
//
// The decider never writes the engine. A decided write is kept in an in-flight
// set from before its append until the observe of the WAL recovery applied it
// to the engine and reported that with Observe. The observe is the single
// writer of the engine, for the replay at WAL open and for the live messages
// alike.
type decider struct {
	vchannel   string
	eng        engine.RW
	ttlMode    TTLMode
	ttlSeconds int64
	// ready is Config.Ready: closed when the committed table set is installed.
	ready    <-chan struct{}
	closed   atomic.Bool
	inflight inflightSet
	// dropped holds an immutable snapshot of dropped partition IDs, nil when
	// empty (restoring the zero-decode fast path when TTL is disabled).
	dropped atomic.Pointer[map[int64]struct{}]
	// waitUntil is the time tick before which the writes of this vchannel wait:
	// while observe has not reached it, Decide returns a *WaitError. See WaitUntil.
	waitUntil atomic.Uint64
	// stop is closed by Close. It ends the waits of WaitError.Wait.
	stop     chan struct{}
	stopOnce sync.Once
}

// New creates the Decider of a vchannel over its engine. It does not own
// the engine: the caller closes it, after Close.
func New(vchannel string, eng engine.RW, cfg Config) Decider {
	return &decider{
		vchannel:   vchannel,
		eng:        eng,
		ttlMode:    cfg.TTLMode,
		ttlSeconds: cfg.TTLSeconds,
		ready:      cfg.Ready,
		inflight:   inflightSet{observed: cfg.InitialObservedTT},
		stop:       make(chan struct{}),
	}
}

func (d *decider) SetDroppedPartitions(dropped map[int64]struct{}) {
	if len(dropped) == 0 {
		d.dropped.Store(nil)
		return
	}
	cp := make(map[int64]struct{}, len(dropped))
	for pid := range dropped {
		cp[pid] = struct{}{}
	}
	d.dropped.Store(&cp)
}

// WaitUntil makes the writes of the vchannel wait until observe reaches tt.
// While observe has not reached it, Decide returns a *WaitError before it
// registers or probes anything. The caller waits for it outside the WAL lock
// and decides again.
//
// It covers events that the in-flight set cannot cover, because writes that
// took effect before them did not pass through this decider (e.g., secondary
// promotion or engine recovery).
func (d *decider) WaitUntil(tt uint64) {
	for {
		cur := d.waitUntil.Load()
		if tt <= cur || d.waitUntil.CompareAndSwap(cur, tt) {
			return
		}
	}
}

// isReady reports whether the committed table set is installed (Config.Ready).
func (d *decider) isReady() bool {
	if d.ready == nil {
		return true
	}
	select {
	case <-d.ready:
		return true
	default:
		return false
	}
}

// waitError returns a *WaitError when a write must wait for the index to be
// ready or for observe, nil otherwise.
func (d *decider) waitError() error {
	ready := d.isReady()
	target := d.waitUntil.Load()
	if d.inflight.observedTimeTick() >= target {
		if ready {
			return nil
		}
		target = 0
	}
	return &WaitError{TimeTick: target, d: d}
}

func (d *decider) Observe(tt uint64, pks []PK) {
	d.inflight.observe(tt, pks)
}

func (d *decider) Decide(ctx context.Context, req DecideRequest) (*WriteIntent, error) {
	if d.closed.Load() {
		return nil, errClosed(d.vchannel)
	}
	switch req.Kind {
	case KindPut:
		if len(req.PKs) == 0 {
			if len(req.PartitionIDs) != 0 {
				return nil, errors.Wrapf(errPartitionCountMismatch, "%d partition ids for 0 keys", len(req.PartitionIDs))
			}
		} else if len(req.PartitionIDs) != 1 && len(req.PartitionIDs) != len(req.PKs) {
			return nil, errors.Wrapf(errPartitionCountMismatch, "%d partition ids for %d keys", len(req.PartitionIDs), len(req.PKs))
		}
		if len(req.Expirations) != 0 && len(req.Expirations) != len(req.PKs) {
			return nil, errors.Wrapf(errExpirationCountMismatch, "%d expirations for %d keys", len(req.Expirations), len(req.PKs))
		}
	case KindDelete:
	default:
		return nil, errors.Wrapf(errInvalidWriteKind, "%d", req.Kind)
	}

	intent := &WriteIntent{d: d, kind: req.Kind}
	if len(req.PKs) == 0 {
		return intent, nil
	}
	if err := d.waitError(); err != nil {
		return nil, err
	}
	if err := intent.acquire(ctx, req.Kind, req.PKs, req.PartitionIDs, req.Expirations); err != nil {
		return nil, err
	}

	// Re-check ctx, closed, and WaitUntil after waitAhead: ctx cancellation
	// (e.g. WAL markUnavailable canceling availableCtx concurrently with
	// e.done closing), Close, or WaitUntil may have fired while this write
	// was queued behind earlier writes.
	if err := ctx.Err(); err != nil {
		intent.abort()
		return nil, err
	}
	if d.closed.Load() {
		intent.abort()
		return nil, errClosed(d.vchannel)
	}
	if err := d.waitError(); err != nil {
		intent.abort()
		return nil, err
	}

	switch req.Kind {
	case KindPut:
		conflicts, companions, err := d.decidePut(ctx, intent.write, req.PKs, req.RejectOnConflict, req.NowTimeTick)
		if err != nil {
			intent.abort()
			return nil, err
		}
		if req.RejectOnConflict && len(conflicts) > 0 {
			// Live conflict rejection: release all PK locks immediately inside
			// Decide so queued writers wake without waiting for downstream teardown.
			intent.abort()
			intent.conflictIndices = conflicts
			intent.rejectedConflict = true
			return intent, nil
		}
		if len(companions) > 0 {
			companion := make([]PK, len(companions))
			for k, idx := range companions {
				companion[k] = req.PKs[idx]
			}
			intent.companionDeletePKs = companion
		}
		return intent, nil

	case KindDelete:
		matched, err := d.decideDelete(ctx, intent.write, req.PKs, req.PartitionID)
		if err != nil {
			intent.abort()
			return nil, err
		}
		if len(matched) == 0 {
			// Linearized 0-match no-op: release all PK locks immediately so
			// downstream RowLock/TimeTick/shard runs without holding any
			// in-flight locks.
			intent.abort()
			intent.zeroMatch = true
			return intent, nil
		}
		intent.matchedIndices = matched
		return intent, nil
	}
	panic("unreachable")
}

// errClosed reports a Decide after Close.
func errClosed(vchannel string) error {
	return errors.Mark(errors.Wrapf(engine.ErrClosed, "primary key index of vchannel %s is closed", vchannel), pkroot.ErrUnavailable)
}

func safeNowUsFromObservedTT(observedTT uint64) (int64, bool) {
	if observedTT == 0 {
		return 0, false
	}
	physMs, _ := tsoutil.ParseHybridTs(observedTT)
	return physMs * 1000, true
}

func isExpiredAt(hasExpireAt bool, expireAtUs int64, safeNowUs int64, hasClock bool) bool {
	return hasClock && hasExpireAt && safeNowUs >= expireAtUs
}

func isDroppedPartition(dropped *map[int64]struct{}, partID int64) bool {
	if dropped == nil {
		return false
	}
	_, ok := (*dropped)[partID]
	return ok
}

// decidePut classifies each key in pks against inflightSet first, then engine
// (Rule B), ignoring keys in dropped partitions:
//   - When rejectOnConflict is false (Upsert): presence is TTL-agnostic so
//     Upsert preserves AllPartitions delete effects on expired-but-uncompacted
//     rows. All non-dropped existing keys are returned in companions.
//   - When rejectOnConflict is true (Insert): unexpired non-dropped hits are
//     returned in conflicts (rejecting the batch), while expired non-dropped
//     hits are returned in companions (allowing Insert to proceed as an
//     upgraded Upsert V2 with AllPartitions companion deletes to prevent
//     Bounded/Eventually torn reads and CDC replication-lag duplicates).
func (d *decider) decidePut(ctx context.Context, w *inflightWrite, pks []PK, rejectOnConflict bool, nowTimeTick uint64) (conflicts []int, companions []int, err error) {
	checkTTL := rejectOnConflict && d.ttlMode != TTLModeNone
	ttlMode := TTLModeNone
	var ttlSeconds int64
	if checkTTL {
		ttlMode = d.ttlMode
		ttlSeconds = d.ttlSeconds
	}
	states, observedTT := d.inflight.statesAhead(w, ttlMode, ttlSeconds)
	dropped := d.dropped.Load()
	var safeNowUs int64
	var hasClock bool
	if checkTTL {
		safeNowUs, hasClock = safeNowUsFromObservedTT(max(observedTT, nowTimeTick))
	}
	if len(states) == 0 {
		// Common hot path: no key has a predecessor in inflightSet; engine
		// answers alone (zero value decoding when dropped==nil && !checkTTL).
		live, expired, err := d.probePut(ctx, pks, dropped, checkTTL, safeNowUs, hasClock)
		if err != nil {
			return nil, nil, err
		}
		if rejectOnConflict {
			return live, expired, nil
		}
		return nil, live, nil
	}
	var toProbe []PK
	var toProbeIdx []int
	for i, pk := range pks {
		if _, ok := states[pk]; !ok {
			toProbe = append(toProbe, pk)
			toProbeIdx = append(toProbeIdx, i)
		}
	}
	engLive, engExpired, err := d.probePut(ctx, toProbe, dropped, checkTTL, safeNowUs, hasClock)
	if err != nil {
		return nil, nil, err
	}
	li, ei := 0, 0
	for i, pk := range pks {
		if st, ok := states[pk]; ok {
			if st.kind == KindPut && !isDroppedPartition(dropped, st.partID) {
				if rejectOnConflict {
					if checkTTL && isExpiredAt(st.hasExpireAt, st.expireAtUs, safeNowUs, hasClock) {
						companions = append(companions, i)
					} else {
						conflicts = append(conflicts, i)
					}
				} else {
					companions = append(companions, i)
				}
			}
			continue
		}
		if li < len(engLive) && toProbeIdx[engLive[li]] == i {
			if rejectOnConflict {
				conflicts = append(conflicts, i)
			} else {
				companions = append(companions, i)
			}
			li++
			continue
		}
		if ei < len(engExpired) && toProbeIdx[engExpired[ei]] == i {
			companions = append(companions, i)
			ei++
		}
	}
	return conflicts, companions, nil
}

// decideDelete returns the strictly ascending indices into pks whose current
// non-dropped row matches targetPartID (or exists in any non-dropped partition
// when targetPartID == common.AllPartitionsID). Delete verification is
// TTL-agnostic so explicit Deletes on expired-but-uncompacted rows are never
// dropped as no-ops. Rule B: inflightSet first, then engine.
func (d *decider) decideDelete(ctx context.Context, w *inflightWrite, pks []PK, targetPartID int64) ([]int, error) {
	allPartitions := targetPartID == common.AllPartitionsID
	states, _ := d.inflight.statesAhead(w, TTLModeNone, 0)
	dropped := d.dropped.Load()
	var toProbe []PK
	var toProbeIdx []int
	if len(states) == 0 {
		toProbe = pks
	} else {
		for i, pk := range pks {
			if _, ok := states[pk]; !ok {
				toProbe = append(toProbe, pk)
				toProbeIdx = append(toProbeIdx, i)
			}
		}
	}

	engineMatched, err := d.probeDeleteMatch(ctx, toProbe, targetPartID, dropped)
	if err != nil {
		return nil, err
	}
	if len(states) == 0 {
		return engineMatched, nil
	}

	var matched []int
	ej := 0
	for i, pk := range pks {
		if st, ok := states[pk]; ok {
			if st.kind == KindPut &&
				(allPartitions || st.partID == targetPartID) &&
				!isDroppedPartition(dropped, st.partID) {
				matched = append(matched, i)
			}
			continue
		}
		if ej < len(engineMatched) && toProbeIdx[engineMatched[ej]] == i {
			matched = append(matched, i)
			ej++
		}
	}
	return matched, nil
}

// probePut probes the engine for pks, ignoring keys in dropped partitions.
// When checkTTL is false, all non-dropped present keys are returned in live
// (with zero value decoding when dropped == nil). When checkTTL is true,
// non-dropped present keys are partitioned into live (unexpired) and expired.
func (d *decider) probePut(ctx context.Context, pks []PK, dropped *map[int64]struct{}, checkTTL bool, safeNowUs int64, hasClock bool) (live []int, expired []int, err error) {
	if len(pks) == 0 {
		return nil, nil, nil
	}
	keys := make([][]byte, len(pks))
	for i, pk := range pks {
		keys[i] = pk.Encode()
	}
	values, err := d.eng.MultiGet(ctx, keys)
	if err != nil {
		return nil, nil, err
	}
	if len(values) != len(keys) {
		return nil, nil, errors.Wrapf(errValueCountMismatch, "%d values for %d keys", len(values), len(keys))
	}
	needDecode := dropped != nil || checkTTL
	for i, val := range values {
		if val == nil {
			continue
		}
		if !needDecode {
			live = append(live, i)
			continue
		}
		entry, err := codec.DecodePKEntry(val)
		if err != nil {
			return nil, nil, errors.Wrapf(err, "decode pk entry for vchannel %s", d.vchannel)
		}
		if isDroppedPartition(dropped, entry.PartitionID) {
			continue
		}
		if checkTTL && isExpiredAt(entry.HasExpireAt, entry.ExpireAtUs, safeNowUs, hasClock) {
			expired = append(expired, i)
			continue
		}
		live = append(live, i)
	}
	return live, expired, nil
}

// probeDeleteMatch returns the strictly ascending indices into pks whose
// stored PKEntry in engine is non-dropped and matches targetPartID (or any
// partition when targetPartID == common.AllPartitionsID). TTL-agnostic.
func (d *decider) probeDeleteMatch(ctx context.Context, pks []PK, targetPartID int64, dropped *map[int64]struct{}) ([]int, error) {
	if len(pks) == 0 {
		return nil, nil
	}
	keys := make([][]byte, len(pks))
	for i, pk := range pks {
		keys[i] = pk.Encode()
	}
	values, err := d.eng.MultiGet(ctx, keys)
	if err != nil {
		return nil, err
	}
	if len(values) != len(keys) {
		return nil, errors.Wrapf(errValueCountMismatch, "%d values for %d keys", len(values), len(keys))
	}
	allPartitions := targetPartID == common.AllPartitionsID
	needDecode := dropped != nil || !allPartitions
	var matched []int
	for i, val := range values {
		if val == nil {
			continue
		}
		if !needDecode {
			matched = append(matched, i)
			continue
		}
		entry, err := codec.DecodePKEntry(val)
		if err != nil {
			return nil, errors.Wrapf(err, "decode pk entry for vchannel %s", d.vchannel)
		}
		if !allPartitions && entry.PartitionID != targetPartID {
			continue
		}
		if isDroppedPartition(dropped, entry.PartitionID) {
			continue
		}
		matched = append(matched, i)
	}
	return matched, nil
}

func (d *decider) Close() {
	d.closed.Store(true)
	d.stopOnce.Do(func() { close(d.stop) })
}

func (i *WriteIntent) CompanionDeletePKs() []PK {
	return i.companionDeletePKs
}

func (i *WriteIntent) ConflictIndices() []int {
	return i.conflictIndices
}

func (i *WriteIntent) MatchedIndices() []int {
	return i.matchedIndices
}

func (i *WriteIntent) LockWait() time.Duration {
	return i.lockWait
}

func (i *WriteIntent) Appended(tt uint64) {
	i.resolve()
	if i.write == nil {
		if i.zeroMatch {
			panic("primary key index zero-match delete intent cannot be marked appended")
		}
		if i.rejectedConflict {
			panic("primary key index rejected-conflict intent cannot be marked appended")
		}
		return
	}
	if tt == 0 {
		panic("primary key index write intent marked appended without a time tick")
	}
	if i.kind == KindDelete {
		i.d.inflight.commitSubset(i.write, i.matchedIndices, tt)
		return
	}
	i.d.inflight.commit(i.write, tt)
}

func (i *WriteIntent) NotAppended() {
	i.resolve()
	if i.write != nil {
		i.d.inflight.abort(i.write)
	}
}

// resolve ends the intent: it may be resolved once.
func (i *WriteIntent) resolve() {
	if i.resolved {
		panic("primary key index write intent is resolved more than once")
	}
	i.resolved = true
}

// acquire enqueues the keys of this write in the in-flight set and waits for the
// writes ahead of it, which makes it the lock of those keys. It must run before
// the downstream append: observe may apply a write as soon as its append is
// acknowledged, which can be before the append returns, so an entry enqueued
// after the append could be left in the set forever.
func (i *WriteIntent) acquire(ctx context.Context, kind WriteKind, pks []PK, partIDs []int64, expirations []Expiration) error {
	start := time.Now()
	w, ahead, err := i.d.inflight.enqueue(kind, pks, partIDs, expirations)
	if err != nil {
		return err
	}
	if err := i.d.inflight.waitAhead(ctx, w, ahead); err != nil {
		return err
	}
	i.write = w
	i.lockWait = time.Since(start)
	return nil
}

// abort removes the in-flight entry of a decision that failed before anything
// was appended (or of a zero-match KindDelete).
func (i *WriteIntent) abort() {
	i.d.inflight.abort(i.write)
	i.write = nil
}
