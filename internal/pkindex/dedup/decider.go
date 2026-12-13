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
	"github.com/milvus-io/milvus/internal/pkindex/engine"
)

// decider makes the write path decisions of one vchannel on top of its engine.
//
// The decider never writes the engine. A decided write is kept in an in-flight
// set from before its append until the observe of the WAL recovery applied it
// to the engine and reported that with Observe. The observe is the single
// writer of the engine, for the replay at WAL open and for the live messages
// alike.
type decider struct {
	vchannel string
	eng      engine.RW
	// ready is Config.Ready: closed when the committed table set is installed.
	ready    <-chan struct{}
	closed   atomic.Bool
	inflight inflightSet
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
		vchannel: vchannel,
		eng:      eng,
		ready:    cfg.Ready,
		stop:     make(chan struct{}),
	}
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
	intent := &WriteIntent{d: d}
	if len(req.PKs) == 0 {
		return intent, nil
	}
	if err := d.waitError(); err != nil {
		return nil, err
	}
	if err := intent.acquire(ctx, req.PKs); err != nil {
		return nil, err
	}
	present, err := d.existing(ctx, intent.write, req.PKs)
	if err != nil {
		intent.abort()
		return nil, err
	}
	intent.companionDeletePKs = present
	return intent, nil
}

// errClosed reports a Decide after Close.
func errClosed(vchannel string) error {
	return errors.Mark(errors.Wrapf(engine.ErrClosed, "primary key index of vchannel %s is closed", vchannel), pkroot.ErrUnavailable)
}

// existing returns the keys of pks that exist, in the order of pks. w is the
// caller's own write in the in-flight set, which has already waited for the
// writes ahead of it.
//
// Rule B: the in-flight set is read before the engine. Observe writes the engine
// before it removes an entry (rule A), so a key that left the set between the two
// reads is found in the engine.
func (d *decider) existing(ctx context.Context, w *inflightWrite, pks []PK) ([]PK, error) {
	if len(pks) == 0 {
		return nil, nil
	}
	// A WaitUntil after the check before the registration raises the time
	// tick that the writes wait for. The engine may then miss keys, so this
	// write waits too: the caller removes its registration.
	if err := d.waitError(); err != nil {
		return nil, err
	}
	inSet := d.inflight.keysAhead(w)
	var probe []PK
	for _, pk := range pks {
		if _, ok := inSet[pk.lockKey()]; !ok {
			probe = append(probe, pk)
		}
	}
	if len(probe) == len(pks) && len(probe) > 0 {
		// The common case: no key is in the set, the engine answers alone.
		return d.probe(ctx, probe)
	}
	inEngine, err := d.probe(ctx, probe)
	if err != nil {
		return nil, err
	}
	var present []PK
	j := 0
	for _, pk := range pks {
		if _, ok := inSet[pk.lockKey()]; ok {
			present = append(present, pk)
			continue
		}
		if j < len(inEngine) && pk == inEngine[j] {
			present = append(present, pk)
			j++
		}
	}
	return present, nil
}

// errValueCountMismatch reports an engine whose MultiGet result does not align with the keys.
var errValueCountMismatch = errors.New("primary key index engine returned a wrong number of values")

// probe returns the keys of pks that the engine holds, in the order of pks.
// Only the presence of a key matters, so the values are not decoded.
func (d *decider) probe(ctx context.Context, pks []PK) ([]PK, error) {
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
	var present []PK
	for i, pk := range pks {
		if values[i] != nil {
			present = append(present, pk)
		}
	}
	return present, nil
}

func (d *decider) Close() {
	d.closed.Store(true)
	d.stopOnce.Do(func() { close(d.stop) })
}

func (i *WriteIntent) CompanionDeletePKs() []PK {
	return i.companionDeletePKs
}

func (i *WriteIntent) LockWait() time.Duration {
	return i.lockWait
}

func (i *WriteIntent) Appended(tt uint64) {
	i.resolve()
	if i.write != nil {
		i.d.inflight.commit(i.write, tt)
	}
}

func (i *WriteIntent) NotAppended() {
	i.resolve()
	if i.write != nil {
		i.d.inflight.abort(i.write)
	}
}

func (i *WriteIntent) InDoubt(tt uint64) {
	i.resolve()
	if tt == 0 {
		panic("primary key index intent marked in doubt without a time tick")
	}
	if i.write != nil {
		i.d.inflight.markInDoubt(i.write, tt)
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
func (i *WriteIntent) acquire(ctx context.Context, pks []PK) error {
	start := time.Now()
	w, ahead := i.d.inflight.enqueue(pks)
	if err := i.d.inflight.waitAhead(ctx, w, ahead); err != nil {
		return err
	}
	i.write = w
	i.lockWait = time.Since(start)
	return nil
}

// abort removes the in-flight entry of a decision that failed before anything
// was appended.
func (i *WriteIntent) abort() {
	i.d.inflight.abort(i.write)
	i.write = nil
}
