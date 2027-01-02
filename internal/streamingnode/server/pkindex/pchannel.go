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

package pkindex

import (
	"context"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	pkroot "github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/dedup"
	"github.com/milvus-io/milvus/internal/pkindex/engine"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// BackfillPin holds the lightweight, 0-RAM physical WAL truncation pin and
// scanner-restart anchor for a vchannel in PK_INDEX_VCHANNEL_STATE_BACKFILLING.
type BackfillPin struct {
	CollectionID     int64
	IndexID          int64
	CutTimeTick      uint64
	CutMessageID     message.MessageID
	ActivateTimeTick uint64 // Non-zero only for deferred CDC secondary activation.
}

// postActivateTruncateFloor keeps physical WAL records from T_cut onward
// intact after PromoteBackfillIndex promotes a backfilled Index into
// c.indexes, until its first post-activation handover commits a manifest
// covering flushTargetTT (>= WALCheckpoint).
type postActivateTruncateFloor struct {
	indexID       int64
	cutTimeTick   uint64
	cutMsgID      message.MessageID
	activateTT    uint64
	flushTargetTT uint64
}

// VChannelLookupState is an atomic snapshot of a vchannel's active Index and
// backfill pin read under a single PChannelIndexManager.mu critical section.
type VChannelLookupState struct {
	Index  *Index
	Pin    BackfillPin
	HasPin bool
}

// PChannelIndexManager is the primary key index of one pchannel. It owns the
// Index of every vchannel of the pchannel, the lastObserved that all of them
// share, and the driver that starts their handovers.
type PChannelIndexManager struct {
	m             *Manager
	info          types.PChannelInfo
	onFatal       func(error)
	vchannelState func(vchannel string) (VChannelState, bool)
	logger        *mlog.Logger
	ctx           context.Context
	cancel        context.CancelFunc
	lifetime      *typeutil.Lifetime

	// driverDone is closed when the driver goroutine exits. It is nil when
	// the driver does not run. Guarded by mu.
	driverDone chan struct{}

	// lastObserved is the time tick through which the observe of the WAL
	// recovery wrote every change into the engines. Only ObserveTimeTick
	// moves it, at a persisted TimeTick or the recovery barrier, after the
	// writes up to it are applied. The handovers read it as covered, and
	// LastAcked follows it for a clean Index.
	lastObserved atomic.Uint64
	// observedTT is the latest TimeTick (persisted or volatile) observed in
	// WAL order. Unlike lastObserved, volatile TimeTicks also advance it and
	// wake obsNotify so write-path barriers (WaitObserved / pkIndexWALAdapter)
	// do not stall on an idle channel when the last persisted TimeTick equals
	// the barrier timetick. Handover, LastAcked, and stall/lag continue to use
	// lastObserved.
	observedTT atomic.Uint64
	// obsMu guards obsNotify, which is closed and replaced whenever
	// observedTT advances, an Index opens, or the manager closes.
	// Lock order: obsMu -> mu.
	obsMu     sync.Mutex
	obsNotify chan struct{}
	// tail is the WAL tail that the last ObserveTimeTick saw. The driver
	// reads it instead of calling the recovery storage.
	tail atomic.Pointer[WALTailSnapshot]
	// stallSince is the lastObserved at which the index started to hold the
	// WAL checkpoint back, 0 while it does not. ObserveTimeTick keeps it.
	stallSince atomic.Uint64
	// wake wakes the driver: ObserveTimeTick sends when a trigger is met. It
	// has room for one signal. A second signal while the driver is busy is
	// not needed: the driver looks at every dirty Index when it wakes.
	wake chan struct{}
	// steps counts the driver steps, for the tests.
	steps atomic.Int64
	// refreshRunning ensures at most one periodic manifest refresh task is
	// in flight on this pchannel at a time.
	refreshRunning atomic.Bool
	// nextRefreshAt is the next instant the driver should submit a periodic
	// manifest refresh pass. Owned exclusively by the driver goroutine.
	nextRefreshAt time.Time
	// metricsMu serializes updateMetrics sampling and gauge publication so
	// concurrent callers (e.g. parallel recovery installTask completions) cannot
	// overwrite a newer snapshot with an older one. Lock order: metricsMu -> mu.
	metricsMu sync.Mutex

	// opMu serializes OpenIndex, DropIndex and Close, so that the engine IO
	// of an open happens outside mu.
	opMu sync.Mutex

	// mu guards indexes, backfilling, backfillPins, postActivateTruncateFloors,
	// detached, the dirty heap, lastAckedMax, hadIndex, closing, closed,
	// started and driverDone.
	mu                         sync.Mutex
	indexes                    map[string]*Index
	backfilling                map[string]*Index                    // vchannel -> prewarming Index (invisible to Lookup/Handover/Refresh)
	backfillPins               map[string]BackfillPin               // vchannel -> lightweight 0-RAM physical WAL truncation pin
	postActivateTruncateFloors map[string]postActivateTruncateFloor // vchannel -> physical WAL truncation floor until first post-activation handover
	onActivationDurable        func(vchannel string, indexID int64, activateTT uint64)
	// detached are the indexes that DetachIndex removed from indexes and no
	// DropIndex closed yet. Close closes them.
	detached     map[*Index]struct{}
	dirty        dirtyTracker
	lastAckedMax uint64
	// hadIndex is set by the first OpenIndex. Before it, LastAcked
	// has no index to report on.
	hadIndex bool
	// closing is set by Close before waiting for driverDone, preventing a
	// concurrent Start from launching the driver goroutine during shutdown.
	closing bool
	// closed is set by Close, when the indexes are detached. LastAcked then
	// keeps the value of the close: the heap is empty, but the writes of the
	// closed indexes are not committed.
	closed bool
	// started is set by Start: the recovery of the pchannel is done. An Index
	// created after that is ready at once; one created before waits for the
	// recovery to mark it.
	started bool
}

func newPChannelIndexManager(m *Manager, cfg PChannelConfig) *PChannelIndexManager {
	ctx, cancel := context.WithCancel(context.Background())
	info := cfg.PChannel
	c := &PChannelIndexManager{
		m:                          m,
		info:                       info,
		onFatal:                    cfg.OnFatal,
		vchannelState:              cfg.VChannelState,
		logger:                     mlog.With(mlog.FieldModule("pkindex"), mlog.FieldPChannel(info.Name), mlog.Int64("term", info.Term)),
		ctx:                        ctx,
		cancel:                     cancel,
		lifetime:                   typeutil.NewLifetime(),
		obsNotify:                  make(chan struct{}),
		indexes:                    make(map[string]*Index),
		backfilling:                make(map[string]*Index),
		backfillPins:               make(map[string]BackfillPin),
		postActivateTruncateFloors: make(map[string]postActivateTruncateFloor),
		detached:                   make(map[*Index]struct{}),
		wake:                       make(chan struct{}, 1),
	}
	c.lastObserved.Store(cfg.Seed)
	c.observedTT.Store(cfg.Seed)
	c.tail.Store(&WALTailSnapshot{})
	return c
}

// VChannelState returns the primary key index state of vchannel as the
// vchannel module of the WAL recovery sees it now.
func (c *PChannelIndexManager) VChannelState(vch string) (VChannelState, bool) {
	if c.vchannelState == nil {
		return VChannelState{}, false
	}
	return c.vchannelState(vch)
}

// errClosed reports a call on a closed PChannelIndexManager or Index. what names it, such
// as "pchannel <name>". It wraps engine.ErrClosed, so the caller handles it
// like a closed engine.
func errClosed(what string) error {
	return errors.Mark(errors.Wrapf(engine.ErrClosed, "primary key index of %s is closed", what), pkroot.ErrUnavailable)
}

// Start ends the recovery of the pchannel: it starts the handover driver,
// and every Index that CreateCollection opens from now on is ready at once.
// The recovery calls it once, after it installed and replayed the indexes of
// the existing collections. No handover runs before it.
func (c *PChannelIndexManager) Start() {
	c.start(true)
}

// start is Start with the choice to run the driver goroutine. The tests do
// not run it and call step by hand.
func (c *PChannelIndexManager) start(driver bool) {
	c.mu.Lock()
	if c.started || c.closing || c.closed {
		c.mu.Unlock()
		return
	}
	c.started = true
	var done chan struct{}
	if driver {
		done = make(chan struct{})
		c.driverDone = done
	}
	c.mu.Unlock()
	if done != nil {
		c.startDriver(done)
	}
}

// OpenIndex opens the Index described by spec and returns it, with whether
// this call opened it. It returns the existing Index and false when an Index
// with the same index ID is already open on spec.VChannel, and an error when
// an Index of another index ID is open on spec.VChannel.
//
// Before Start, the Index is not ready: the recovery of the pchannel marks
// it after the install of its committed table set. After Start, the Index is
// ready at once: an index enabled after the recovery has a new index ID, so
// no manifest can exist for it.
func (c *PChannelIndexManager) OpenIndex(ctx context.Context, spec IndexSpec) (*Index, bool, error) {
	if !c.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil, false, errClosed("pchannel " + c.info.Name)
	}
	defer c.lifetime.Done()
	c.opMu.Lock()
	defer c.opMu.Unlock()

	if idx := c.get(spec.VChannel); idx != nil {
		if idx.indexID == spec.IndexID {
			return idx, false, nil
		}
		return nil, false, merr.WrapErrServiceInternalMsg("vchannel %s already has primary key index %d open, cannot open %d",
			spec.VChannel, idx.indexID, spec.IndexID)
	}
	idx, err := openIndex(ctx, c, spec)
	if err != nil {
		return nil, false, err
	}
	c.mu.Lock()
	c.indexes[spec.VChannel] = idx
	c.hadIndex = true
	ready := c.started
	c.mu.Unlock()
	if ready {
		idx.MarkReady(ctx)
	}
	c.broadcastObserved()
	return idx, true, nil
}

// remove closes the Index of a vchannel. It waits for a running handover.
// It keeps the local files, like Close does for every vchannel. Only the
// tests call it, to replay the restart of one vchannel.
func (c *PChannelIndexManager) remove(ctx context.Context, vchannel string) {
	if !c.lifetime.Add(typeutil.LifetimeStateWorking) {
		return
	}
	defer c.lifetime.Done()
	c.opMu.Lock()
	defer c.opMu.Unlock()
	c.closeIndex(ctx, vchannel)
}

// DetachIndex removes the open Index of vchannel matching indexID from the
// open set and dirty heap at once, without blocking on closing its engine,
// and remembers it in detached so DropIndex or Close closes it. indexID 0
// matches any open Index on vchannel (the drop of a collection). It reports
// whether a matching Index was detached.
func (c *PChannelIndexManager) DetachIndex(vchannel string, indexID int64) bool {
	detached, _, _ := c.detachIndexWithAbort(vchannel, indexID)
	return detached
}

// detachIndexWithAbort detaches a matching open Index and clears any pending
// post-activation truncation floor for (vchannel, indexID), returning the
// aborted floor's indexID so the caller can invoke onActivationAborted strictly
// outside recovery and manager locks.
func (c *PChannelIndexManager) detachIndexWithAbort(vchannel string, indexID int64) (detached bool, abortedIndexID int64, aborted bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if floor, ok := c.postActivateTruncateFloors[vchannel]; ok && (indexID == 0 || floor.indexID == indexID) {
		delete(c.postActivateTruncateFloors, vchannel)
		abortedIndexID = floor.indexID
		aborted = true
	}
	idx := c.indexes[vchannel]
	if idx == nil || (indexID != 0 && idx.indexID != indexID) {
		return false, abortedIndexID, aborted
	}
	c.detachLocked(idx)
	c.detached[idx] = struct{}{}
	return true, abortedIndexID, aborted
}

// DropIndex closes any attached or detached Index of vchannel matching indexID
// and removes its local directory. indexID 0 matches any Index of vchannel and
// removes the whole vchannel directory (the drop of a collection).
func (c *PChannelIndexManager) DropIndex(ctx context.Context, vchannel string, indexID int64) error {
	if !c.lifetime.Add(typeutil.LifetimeStateWorking) {
		return errClosed("pchannel " + c.info.Name)
	}
	defer c.lifetime.Done()
	c.opMu.Lock()
	defer c.opMu.Unlock()

	var toClose []*Index
	c.mu.Lock()
	if floor, ok := c.postActivateTruncateFloors[vchannel]; ok && (indexID == 0 || floor.indexID == indexID) {
		delete(c.postActivateTruncateFloors, vchannel)
	}
	if idx := c.indexes[vchannel]; idx != nil && (indexID == 0 || idx.indexID == indexID) {
		c.detachLocked(idx)
		toClose = append(toClose, idx)
	}
	for idx := range c.detached {
		if idx.vchannel == vchannel && (indexID == 0 || idx.indexID == indexID) {
			delete(c.detached, idx)
			toClose = append(toClose, idx)
		}
	}
	c.mu.Unlock()
	for _, idx := range toClose {
		idx.Close(ctx)
	}

	dir := vchannelDir(c.m.cfg.Root, vchannel)
	if indexID != 0 {
		dir = indexDir(c.m.cfg.Root, vchannel, indexID)
	}
	if err := os.RemoveAll(dir); err != nil {
		return pkroot.MarkIO(err, "remove dir %s", dir)
	}
	return nil
}

// SetBackfillPin installs or updates the lightweight WAL truncation pin for a
// vchannel in BACKFILLING state. If a pin for the same index already carries a
// higher ActivateTimeTick (e.g., replay of PreparePKIndexBackfill after a
// persisted deferred CDC secondary activation), ActivateTimeTick is preserved.
func (c *PChannelIndexManager) SetBackfillPin(vchannel string, pin BackfillPin) {
	c.mu.Lock()
	if cur, ok := c.backfillPins[vchannel]; ok && cur.IndexID == pin.IndexID {
		if cur.ActivateTimeTick > pin.ActivateTimeTick {
			pin.ActivateTimeTick = cur.ActivateTimeTick
		}
		if pin.CutMessageID == nil && cur.CutMessageID != nil {
			pin.CutMessageID = cur.CutMessageID
		}
	}
	c.backfillPins[vchannel] = pin
	c.mu.Unlock()
}

// SetBackfillPinActivateTimeTick records a deferred CDC secondary activation
// timetick on an existing pin matching indexID.
func (c *PChannelIndexManager) SetBackfillPinActivateTimeTick(vchannel string, indexID int64, activateTT uint64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	pin, ok := c.backfillPins[vchannel]
	if !ok || pin.IndexID != indexID {
		return false
	}
	if activateTT > pin.ActivateTimeTick {
		pin.ActivateTimeTick = activateTT
		c.backfillPins[vchannel] = pin
	}
	return true
}

// ClearBackfillPin removes the backfill pin of vchannel matching indexID
// (indexID == 0 matches any pin) and wakes WaitBackfillActivation waiters.
func (c *PChannelIndexManager) ClearBackfillPin(vchannel string, indexID int64) bool {
	c.mu.Lock()
	pin, ok := c.backfillPins[vchannel]
	if !ok || (indexID != 0 && pin.IndexID != indexID) {
		c.mu.Unlock()
		return false
	}
	delete(c.backfillPins, vchannel)
	c.mu.Unlock()
	c.broadcastObserved()
	return true
}

// BackfillPinOf returns the active backfill pin of vchannel, if any.
func (c *PChannelIndexManager) BackfillPinOf(vchannel string) (BackfillPin, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	pin, ok := c.backfillPins[vchannel]
	return pin, ok
}

// HasBackfillPin reports whether vchannel currently has a backfill pin.
func (c *PChannelIndexManager) HasBackfillPin(vchannel string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.backfillPins[vchannel]
	return ok
}

// HasDeferredBackfillActivation reports whether vchannel has a deferred CDC
// secondary activation awaiting local prewarm promotion, and its activateTT.
func (c *PChannelIndexManager) HasDeferredBackfillActivation(vchannel string) (uint64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	pin, ok := c.backfillPins[vchannel]
	if !ok || pin.ActivateTimeTick == 0 {
		return 0, false
	}
	return pin.ActivateTimeTick, true
}

// LookupState atomically snapshots c.indexes[vchannel] and c.backfillPins[vchannel]
// under a single c.mu acquisition so PromoteBackfillIndex cannot interleave
// between separate IndexOf / BackfillPinOf reads on the write path.
func (c *PChannelIndexManager) LookupState(vchannel string) (VChannelLookupState, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return VChannelLookupState{}, errClosed("pchannel " + c.info.Name)
	}
	pin, hasPin := c.backfillPins[vchannel]
	return VChannelLookupState{
		Index:  c.indexes[vchannel],
		Pin:    pin,
		HasPin: hasPin,
	}, nil
}

// BlocksTruncate reports whether physically truncating the underlying WAL at
// (cpTimeTick, cpMsgID) would discard records still required by an active
// backfill scanner or a promoted backfilled Index awaiting its first
// post-activation handover. Both cpTimeTick >= cutTT and (within the same WAL
// backend) cpMsgID >= cutMsgID block truncation because CutMessageID can carry
// a physical timestamp earlier than T_cut.
func (c *PChannelIndexManager) BlocksTruncate(cpTimeTick uint64, cpMsgID message.MessageID) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	blocks := func(cutTT uint64, cutMsgID message.MessageID) bool {
		if cutTT == 0 || cpTimeTick >= cutTT {
			return true
		}
		return cutMsgID != nil && cpMsgID != nil &&
			cutMsgID.WALName() == cpMsgID.WALName() &&
			!cpMsgID.LT(cutMsgID)
	}
	for _, pin := range c.backfillPins {
		if blocks(pin.CutTimeTick, pin.CutMessageID) {
			return true
		}
	}
	for _, floor := range c.postActivateTruncateFloors {
		if blocks(floor.cutTimeTick, floor.cutMsgID) {
			return true
		}
	}
	return false
}

// OpenBackfillIndex opens a prewarming Index for spec and stores it in
// c.backfilling (invisible to Lookup, handover_driver, and manifest_refresh).
// It never touches c.indexes, c.dirty, c.hadIndex, or MarkReady.
func (c *PChannelIndexManager) OpenBackfillIndex(ctx context.Context, spec IndexSpec) (*Index, error) {
	if !c.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil, errClosed("pchannel " + c.info.Name)
	}
	defer c.lifetime.Done()
	c.opMu.Lock()
	defer c.opMu.Unlock()

	var stale []*Index
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, errClosed("pchannel " + c.info.Name)
	}
	if active := c.indexes[spec.VChannel]; active != nil {
		c.mu.Unlock()
		return nil, merr.WrapErrServiceInternalMsg("vchannel %s already has active primary key index %d, cannot open backfill index %d",
			spec.VChannel, active.indexID, spec.IndexID)
	}
	if prev := c.backfilling[spec.VChannel]; prev != nil {
		delete(c.backfilling, spec.VChannel)
		stale = append(stale, prev)
	}
	for det := range c.detached {
		if det.vchannel == spec.VChannel && det.indexID == spec.IndexID {
			delete(c.detached, det)
			stale = append(stale, det)
		}
	}
	c.mu.Unlock()
	for _, s := range stale {
		s.Close(ctx)
		dir := indexDir(c.m.cfg.Root, s.vchannel, s.indexID)
		if err := os.RemoveAll(dir); err != nil {
			return nil, pkroot.MarkIO(err, "remove stale backfill dir %s", dir)
		}
	}

	idx, err := openIndex(ctx, c, spec)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		idx.Close(ctx)
		return nil, errClosed("pchannel " + c.info.Name)
	}
	c.backfilling[spec.VChannel] = idx
	c.mu.Unlock()
	return idx, nil
}

// PromoteBackfillIndex atomically moves a prewarmed backfilling Index into
// c.indexes, clears its backfill pin, tracks it dirty at LastCommittedTimeTick
// (= T_cut) until its first post-activation handover, marks it ready, and
// wakes WaitObserved / WaitBackfillActivation waiters.
func (c *PChannelIndexManager) PromoteBackfillIndex(ctx context.Context, vchannel string, indexID int64, activateTT uint64) (*Index, error) {
	idx, alreadyDurable, err := c.installPromotedBackfillIndex(vchannel, indexID, activateTT, activateTT)
	if err != nil {
		return nil, err
	}
	c.finishPromotedBackfillIndex(ctx, idx, activateTT, alreadyDurable)
	return idx, nil
}

// installPromotedBackfillIndex atomically moves the backfilling Index into
// c.indexes, replaces its BackfillPin with a postActivateTruncateFloor (unless
// already committed through flushTargetTT), and tracks it dirty — WITHOUT
// marking it ready yet so callers can register any activation-hold state before
// the handover driver becomes eligible to run.
func (c *PChannelIndexManager) installPromotedBackfillIndex(
	vchannel string,
	indexID int64,
	activateTT uint64,
	flushTargetTT uint64,
) (*Index, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, false, errClosed("pchannel " + c.info.Name)
	}
	idx := c.backfilling[vchannel]
	if idx == nil || idx.indexID != indexID {
		return nil, false, merr.WrapErrServiceInternalMsg("vchannel %s has no backfilling primary key index %d to promote", vchannel, indexID)
	}
	pin, hasPin := c.backfillPins[vchannel]
	delete(c.backfilling, vchannel)
	idx.setActivateTimeTick(activateTT)
	c.indexes[vchannel] = idx
	c.hadIndex = true
	delete(c.backfillPins, vchannel)
	idx.markDirty()
	c.dirty.update(idx, idx.LastCommittedTimeTick())
	if flushTargetTT < activateTT {
		flushTargetTT = activateTT
	}
	alreadyDurable := idx.LastCommittedTimeTick() >= flushTargetTT
	if !alreadyDurable {
		cutTT := idx.EnableTimeTick()
		var cutMsgID message.MessageID
		if hasPin {
			if pin.CutTimeTick > 0 {
				cutTT = pin.CutTimeTick
			}
			cutMsgID = pin.CutMessageID
		}
		c.postActivateTruncateFloors[vchannel] = postActivateTruncateFloor{
			indexID:       indexID,
			cutTimeTick:   cutTT,
			cutMsgID:      cutMsgID,
			activateTT:    activateTT,
			flushTargetTT: flushTargetTT,
		}
	}
	return idx, alreadyDurable, nil
}

// finishPromotedBackfillIndex arms the explicit flush request (before MarkReady
// so MarkReady immediately signals the handover driver when lastObserved is
// already >= flushTargetTT), marks idx ready, and wakes write-path waiters.
func (c *PChannelIndexManager) finishPromotedBackfillIndex(ctx context.Context, idx *Index, flushTargetTT uint64, alreadyDurable bool) {
	if !alreadyDurable {
		c.requestFlush(idx, flushTargetTT)
	}
	idx.MarkReady(ctx)
	c.broadcastObserved()
}

// completePostActivateFloor clears the physical WAL truncation floor and fires
// onActivationDurable outside c.mu once idx's committed manifest covers
// flushTargetTT. It returns true when a matching floor is still pending (for
// example, when an intermediate size/L0 handover committed below flushTargetTT),
// so runHandover can re-signal the driver once running clears.
func (c *PChannelIndexManager) completePostActivateFloor(idx *Index) bool {
	c.mu.Lock()
	floor, ok := c.postActivateTruncateFloors[idx.vchannel]
	if !ok || floor.indexID != idx.indexID {
		c.mu.Unlock()
		return false
	}
	if idx.LastCommittedTimeTick() < floor.flushTargetTT {
		c.mu.Unlock()
		return true
	}
	delete(c.postActivateTruncateFloors, idx.vchannel)
	cb := c.onActivationDurable
	c.mu.Unlock()
	if cb != nil {
		cb(idx.vchannel, floor.indexID, floor.activateTT)
	}
	return false
}

// DetachBackfillIndex removes a matching prewarming Index from c.backfilling
// immediately (without closing its engine) and moves it into c.detached so
// CloseBackfillIndex / DropBackfillIndex / Close closes it outside observe locks.
func (c *PChannelIndexManager) DetachBackfillIndex(vchannel string, indexID int64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	idx := c.backfilling[vchannel]
	if idx == nil || (indexID != 0 && idx.indexID != indexID) {
		return false
	}
	delete(c.backfilling, vchannel)
	c.detached[idx] = struct{}{}
	return true
}

// DetachBackfillIndexInstance removes target from c.backfilling if and only if
// c.backfilling[vchannel] == target, moving it into c.detached so a delayed
// CloseDetachedBackfillIndex can close only that exact instance without
// affecting a concurrently opened replacement prewarm index.
func (c *PChannelIndexManager) DetachBackfillIndexInstance(vchannel string, target *Index) bool {
	if target == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.backfilling[vchannel] != target {
		return false
	}
	delete(c.backfilling, vchannel)
	c.detached[target] = struct{}{}
	return true
}

// CloseDetachedBackfillIndex closes target (if still present in c.detached or
// c.backfilling) and removes its local directory only when no active,
// backfilling, or other detached Index currently holds (vchannel, indexID).
func (c *PChannelIndexManager) CloseDetachedBackfillIndex(ctx context.Context, target *Index) error {
	if target == nil {
		return nil
	}
	if !c.lifetime.Add(typeutil.LifetimeStateWorking) {
		return errClosed("pchannel " + c.info.Name)
	}
	defer c.lifetime.Done()
	c.opMu.Lock()
	defer c.opMu.Unlock()

	vchannel, indexID := target.vchannel, target.indexID
	var needClose bool
	var stillInUse bool
	c.mu.Lock()
	if c.backfilling[vchannel] == target {
		delete(c.backfilling, vchannel)
		needClose = true
	}
	if _, ok := c.detached[target]; ok {
		delete(c.detached, target)
		needClose = true
	}
	if active := c.indexes[vchannel]; active != nil && active.indexID == indexID {
		stillInUse = true
	}
	if cur := c.backfilling[vchannel]; cur != nil && cur.indexID == indexID {
		stillInUse = true
	}
	for other := range c.detached {
		if other.vchannel == vchannel && other.indexID == indexID {
			stillInUse = true
			break
		}
	}
	c.mu.Unlock()

	if needClose {
		target.Close(ctx)
	}
	if stillInUse {
		return nil
	}
	dir := indexDir(c.m.cfg.Root, vchannel, indexID)
	if err := os.RemoveAll(dir); err != nil {
		return pkroot.MarkIO(err, "remove dir %s", dir)
	}
	return nil
}

// DropBackfillIndex clears the backfill pin, closes any matching prewarming or
// detached backfill Index, and removes its local directory.
func (c *PChannelIndexManager) DropBackfillIndex(ctx context.Context, vchannel string, indexID int64) error {
	return c.cleanupBackfillIndex(ctx, vchannel, indexID, true)
}

func (c *PChannelIndexManager) cleanupBackfillIndex(ctx context.Context, vchannel string, indexID int64, clearPin bool) error {
	if clearPin {
		c.ClearBackfillPin(vchannel, indexID)
	}
	if !c.lifetime.Add(typeutil.LifetimeStateWorking) {
		return errClosed("pchannel " + c.info.Name)
	}
	defer c.lifetime.Done()
	c.opMu.Lock()
	defer c.opMu.Unlock()

	var toClose []*Index
	var activeMatches bool
	c.mu.Lock()
	if active := c.indexes[vchannel]; active != nil && (indexID == 0 || active.indexID == indexID) {
		activeMatches = true
	}
	if idx := c.backfilling[vchannel]; idx != nil && (indexID == 0 || idx.indexID == indexID) {
		delete(c.backfilling, vchannel)
		toClose = append(toClose, idx)
	}
	for idx := range c.detached {
		if idx.vchannel == vchannel && (indexID == 0 || idx.indexID == indexID) {
			delete(c.detached, idx)
			toClose = append(toClose, idx)
		}
	}
	c.mu.Unlock()
	for _, idx := range toClose {
		idx.Close(ctx)
	}
	if activeMatches {
		// Never delete the directory of an active live Index.
		return nil
	}
	dir := vchannelDir(c.m.cfg.Root, vchannel)
	if indexID != 0 {
		dir = indexDir(c.m.cfg.Root, vchannel, indexID)
	}
	if err := os.RemoveAll(dir); err != nil {
		return pkroot.MarkIO(err, "remove dir %s", dir)
	}
	return nil
}

// closeIndex detaches and closes the Index of a vchannel, if it is open. The
// caller holds opMu.
func (c *PChannelIndexManager) closeIndex(ctx context.Context, vchannel string) {
	c.mu.Lock()
	idx, ok := c.indexes[vchannel]
	if ok {
		c.detachLocked(idx)
	}
	c.mu.Unlock()
	if ok {
		idx.Close(ctx)
	}
}

// IndexOf returns the open Index of vchannel, nil when none is open, and an
// error wrapping engine.ErrClosed when the PChannelIndexManager is closed.
func (c *PChannelIndexManager) IndexOf(vchannel string) (*Index, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, errClosed("pchannel " + c.info.Name)
	}
	return c.indexes[vchannel], nil
}

// attached reports whether idx is the open Index of its vchannel.
func (c *PChannelIndexManager) attached(idx *Index) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.attachedLocked(idx)
}

// attachedLocked is attached for a caller that holds mu.
func (c *PChannelIndexManager) attachedLocked(idx *Index) bool {
	return c.indexes[idx.VChannel()] == idx
}

// detachLocked removes idx from the map and from the dirty heap. The
// caller holds mu.
func (c *PChannelIndexManager) detachLocked(idx *Index) {
	delete(c.indexes, idx.VChannel())
	c.dirty.remove(idx)
}

// Lookup returns the write-path decider and primary key data type of vchannel.
// It returns an error wrapping engine.ErrClosed when the PChannelIndexManager
// has been closed, and (nil, 0, nil) when vchannel has no primary key index.
func (c *PChannelIndexManager) Lookup(vchannel string) (dedup.Decider, schemapb.DataType, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, 0, errClosed("pchannel " + c.info.Name)
	}
	idx := c.indexes[vchannel]
	if idx == nil {
		return nil, 0, nil
	}
	return idx.Decider(), idx.pkDataType, nil
}

// get returns the Index of a vchannel, nil when it does not exist.
func (c *PChannelIndexManager) get(vchannel string) *Index {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.indexes[vchannel]
}

// LastObserved returns lastObserved, see the field.
func (c *PChannelIndexManager) LastObserved() uint64 { return c.lastObserved.Load() }

// ObservedTimeTick returns observedTT, the latest TimeTick (persisted or
// volatile) observed in WAL order.
func (c *PChannelIndexManager) ObservedTimeTick() uint64 { return c.observedTT.Load() }

// Apply writes w, the change of one WAL message, into the Index of vchannel
// and adds the Index to the LastAcked heap when the write made it dirty.
// The observe of the WAL recovery is the only caller: it calls Apply in
// time tick order, one message at a time, and ObserveTimeTick after the
// writes up to a persisted TimeTick. A vchannel without an Index is
// ignored: the collection has no index or was dropped. So is a write that
// finds the Index closed because a DropCollection detached it meanwhile.
// Every other error of the engine write is returned as it is.
func (c *PChannelIndexManager) Apply(ctx context.Context, vchannel string, w Write) error {
	if c.ctx.Err() != nil {
		return errClosed("pchannel " + c.info.Name)
	}
	idx := c.get(vchannel)
	if idx == nil {
		return nil
	}
	return c.apply(ctx, idx, w)
}

// apply is Apply on a looked-up Index.
func (c *PChannelIndexManager) apply(ctx context.Context, idx *Index, w Write) error {
	dirtied, err := idx.Apply(ctx, w)
	if err != nil {
		if errors.Is(err, engine.ErrClosed) && !c.attached(idx) && c.ctx.Err() == nil {
			// the collection was dropped after the lookup: the write is
			// moot, and lastObserved must keep moving
			return nil
		}
		return err
	}
	if dirtied {
		c.trackDirty(idx)
	}
	return nil
}

// ResetIndex empties the Index of a vchannel at tt, the time tick of a
// TruncateCollection, see Index.Reset. It adds the Index to the LastAcked heap
// when the reset made it dirty, and asks for a handover that covers tt, so the
// reset commits soon. A vchannel without an Index is ignored, and so is an
// Index that a drop detached meanwhile. The observe of the WAL recovery is the
// only caller.
func (c *PChannelIndexManager) ResetIndex(ctx context.Context, vchannel string, tt uint64) error {
	idx := c.get(vchannel)
	if idx == nil {
		return nil
	}
	dirtied, err := idx.Reset(ctx, tt)
	if err != nil {
		if errors.Is(err, engine.ErrClosed) && !c.attached(idx) {
			return nil
		}
		return err
	}
	if dirtied {
		c.trackDirty(idx)
	}
	c.requestFlush(idx, tt)
	return nil
}

// WaitObserved waits until the observe advances observedTT (persisted or
// volatile) strictly past tt, or (when vchannel != "") an Index with
// EnableTimeTick >= tt is open on vchannel, or the manager closes, or ctx is
// canceled. Passing vchannel == "" waits strictly for observedTT > tt (used
// for pchannel-wide barriers such as post-SwitchOver promotion).
func (c *PChannelIndexManager) WaitObserved(ctx context.Context, vchannel string, tt uint64) error {
	for {
		c.obsMu.Lock()
		ch := c.obsNotify
		// Read observedTT before IndexOf so a position past tt always comes
		// with any Index that observe opened at tt.
		obs := c.observedTT.Load()
		idx, err := c.IndexOf(vchannel)
		if err != nil {
			c.obsMu.Unlock()
			return err
		}
		if obs > tt || (vchannel != "" && idx != nil &&
			(idx.EnableTimeTick() >= tt || (idx.Ready() && idx.ActivateTimeTick() >= tt))) {
			c.obsMu.Unlock()
			return nil
		}
		c.obsMu.Unlock()
		select {
		case <-ch:
		case <-c.ctx.Done():
			return errClosed("pchannel " + c.info.Name)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// WaitBackfillActivation waits until a deferred CDC secondary backfill
// activation on vchannel promotes to a ready Index with ActivateTimeTick >= activateTT,
// or its deferred pin is cleared (e.g. DropIndex/DropCollection), or the manager
// closes, or ctx is canceled.
func (c *PChannelIndexManager) WaitBackfillActivation(ctx context.Context, vchannel string, activateTT uint64) error {
	for {
		c.obsMu.Lock()
		ch := c.obsNotify
		state, err := c.LookupState(vchannel)
		if err != nil {
			c.obsMu.Unlock()
			return err
		}
		if state.Index != nil && state.Index.Ready() && state.Index.ActivateTimeTick() >= activateTT {
			c.obsMu.Unlock()
			return nil
		}
		if !state.HasPin || state.Pin.ActivateTimeTick == 0 {
			c.obsMu.Unlock()
			return nil
		}
		c.obsMu.Unlock()
		select {
		case <-ch:
		case <-c.ctx.Done():
			return errClosed("pchannel " + c.info.Name)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (c *PChannelIndexManager) broadcastObserved() {
	c.obsMu.Lock()
	close(c.obsNotify)
	c.obsNotify = make(chan struct{})
	c.obsMu.Unlock()
}

func (c *PChannelIndexManager) advanceObservedTT(tt uint64) {
	for {
		cur := c.observedTT.Load()
		if cur >= tt {
			return
		}
		if c.observedTT.CompareAndSwap(cur, tt) {
			c.broadcastObserved()
			return
		}
	}
}

// ObserveTimeTick records that the observe of the WAL recovery applied every
// write up to tt, with the WAL tail as the recovery storage sees it now. It
// never moves lastObserved back. It passes tt to the Decider of every index,
// also an idle one, which removes the in-doubt in-flight entries up to tt.
// Then it evaluates the handover triggers and wakes the driver when one is
// met. The observe calls it under its own
// lock, so the evaluation only reads: the dirty set, the stats of the
// engines, and atomics.
func (c *PChannelIndexManager) ObserveTimeTick(tt uint64, tail WALTailSnapshot) {
	for {
		cur := c.lastObserved.Load()
		if cur >= tt {
			break
		}
		if c.lastObserved.CompareAndSwap(cur, tt) {
			break
		}
	}
	c.advanceObservedTT(tt)
	for _, idx := range c.list() {
		idx.Decider().Observe(tt, nil)
	}
	c.tail.Store(&tail)
	c.trackStall(tt, tail)
	c.updateMetrics()
	if c.wantsHandover() {
		c.signal()
	}
}

// checkpointLag returns the physical time gap between lastObserved and
// LastAcked, or 0 when no index holds the checkpoint back or no checkpoint
// has been committed yet (lastAcked == 0).
func (c *PChannelIndexManager) checkpointLag() time.Duration {
	lastAcked := c.lastAckedReadOnly()
	lastObs := c.lastObserved.Load()
	if lastAcked == 0 || lastAcked >= lastObs {
		return 0
	}
	lag := tsoutil.PhysicalTime(lastObs).Sub(tsoutil.PhysicalTime(lastAcked))
	if lag < 0 {
		return 0
	}
	return lag
}

// updateMetrics publishes the per-pchannel handover backlog, storage shape,
// checkpoint stall/lag gauges, and node-level shared block cache metrics. It
// is read-only and checks c.closed under c.mu when writing per-pchannel gauges
// so it never recreates label series deleted by Close.
func (c *PChannelIndexManager) updateMetrics() {
	c.metricsMu.Lock()
	defer c.metricsMu.Unlock()

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	dirty := c.dirty.members()
	indexes := make([]*Index, 0, len(c.indexes))
	for _, idx := range c.indexes {
		indexes = append(indexes, idx)
	}
	c.mu.Unlock()

	var pending int
	for _, idx := range dirty {
		if idx.hasPending() {
			pending++
		}
	}
	var frozen, activeL0Files, committedRuns int
	var activeBytes, localDiskBytes uint64
	for _, idx := range indexes {
		stats := idx.eng.Stats()
		frozen += stats.FrozenGenerations
		activeBytes += stats.ActiveBytes
		activeL0Files += stats.ActiveL0Files
		committedRuns += stats.CommittedRuns
		localDiskBytes += stats.ActiveL0Bytes + stats.FrozenL0Bytes + stats.StagedBytes + stats.CommittedBytes
	}
	stallSec := c.stalledFor().Seconds()
	lagSec := c.checkpointLag().Seconds()

	c.mu.Lock()
	closed := c.closed
	if !closed {
		nodeID := paramtable.GetStringNodeID()
		ch := c.info.Name
		metrics.StreamingNodePKIndexDirtyIndexes.WithLabelValues(nodeID, ch).Set(float64(len(dirty)))
		metrics.StreamingNodePKIndexPendingHandovers.WithLabelValues(nodeID, ch).Set(float64(pending))
		metrics.StreamingNodePKIndexFrozenGenerations.WithLabelValues(nodeID, ch).Set(float64(frozen))
		metrics.StreamingNodePKIndexActiveBytes.WithLabelValues(nodeID, ch).Set(float64(activeBytes))
		metrics.StreamingNodePKIndexActiveL0Files.WithLabelValues(nodeID, ch).Set(float64(activeL0Files))
		metrics.StreamingNodePKIndexCommittedRuns.WithLabelValues(nodeID, ch).Set(float64(committedRuns))
		metrics.StreamingNodePKIndexLocalDiskBytes.WithLabelValues(nodeID, ch).Set(float64(localDiskBytes))
		metrics.StreamingNodePKIndexCheckpointStallSeconds.WithLabelValues(nodeID, ch).Set(stallSec)
		metrics.StreamingNodePKIndexCheckpointLagSeconds.WithLabelValues(nodeID, ch).Set(lagSec)
	}
	c.mu.Unlock()
	if !closed {
		c.m.updateCacheMetrics()
	}
}

// deleteMetrics removes the per-pchannel gauge label series on Close.
func (c *PChannelIndexManager) deleteMetrics() {
	nodeID := paramtable.GetStringNodeID()
	ch := c.info.Name
	metrics.StreamingNodePKIndexDirtyIndexes.DeleteLabelValues(nodeID, ch)
	metrics.StreamingNodePKIndexPendingHandovers.DeleteLabelValues(nodeID, ch)
	metrics.StreamingNodePKIndexFrozenGenerations.DeleteLabelValues(nodeID, ch)
	metrics.StreamingNodePKIndexActiveBytes.DeleteLabelValues(nodeID, ch)
	metrics.StreamingNodePKIndexActiveL0Files.DeleteLabelValues(nodeID, ch)
	metrics.StreamingNodePKIndexCommittedRuns.DeleteLabelValues(nodeID, ch)
	metrics.StreamingNodePKIndexLocalDiskBytes.DeleteLabelValues(nodeID, ch)
	metrics.StreamingNodePKIndexCheckpointStallSeconds.DeleteLabelValues(nodeID, ch)
	metrics.StreamingNodePKIndexCheckpointLagSeconds.DeleteLabelValues(nodeID, ch)
}

// observeVolatileTimeTick advances observedTT (waking WaitObserved) and passes
// a non-persisted TimeTick to the Decider of every vchannel so writes waiting
// on WaitUntil(T) or write-path barriers can wake up, without moving
// lastObserved, updating tail or waking the handover driver.
func (c *PChannelIndexManager) observeVolatileTimeTick(tt uint64) {
	c.advanceObservedTT(tt)
	for _, idx := range c.list() {
		idx.Decider().Observe(tt, nil)
	}
}

// trackStall starts the stall clock at tt when the index holds the WAL
// checkpoint back, and clears it when it does not.
func (c *PChannelIndexManager) trackStall(tt uint64, tail WALTailSnapshot) {
	if !c.holdsCheckpointBack(tail) {
		c.stallSince.Store(0)
		return
	}
	c.stallSince.CompareAndSwap(0, tt)
}

// holdsCheckpointBack reports whether a dirty active Index keeps the WAL
// checkpoint below the completed point of the ack tracker. Backfill pins are
// excluded so a long-running backfill does not trigger spurious stall handovers
// on unrelated dirty indexes.
func (c *PChannelIndexManager) holdsCheckpointBack(tail WALTailSnapshot) bool {
	dirtyMin, ok := c.dirtyMinUnclamped()
	return ok && dirtyMin < tail.CompletedTimeTick
}

// signal wakes the driver, unless a signal waits already.
func (c *PChannelIndexManager) signal() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// RequestFlush asks the Index of vchannel to commit a checkpoint at or above
// tt soon, once lastObserved reaches tt, regardless of size and tail. The
// observe of the WAL recovery calls it when it sees a ManualFlush, with the
// time tick of the flush. The request stays until a handover commits a
// checkpoint at or above tt. A vchannel without an Index is ignored.
func (c *PChannelIndexManager) RequestFlush(vchannel string, tt uint64) {
	if idx := c.get(vchannel); idx != nil {
		c.requestFlush(idx, tt)
	}
}

// RequestFlushAll is RequestFlush for every vchannel: a FlushAll.
func (c *PChannelIndexManager) RequestFlushAll(tt uint64) {
	for _, idx := range c.list() {
		c.requestFlush(idx, tt)
	}
}

// requestFlush raises the requested flush time tick of idx to tt.
func (c *PChannelIndexManager) requestFlush(idx *Index, tt uint64) {
	s := &idx.schedule
	for {
		cur := s.requestedFlushTT.Load()
		if cur >= tt || s.requestedFlushTT.CompareAndSwap(cur, tt) {
			return
		}
	}
}

// Close stops the driver and closes every Index. It keeps the local files.
func (c *PChannelIndexManager) Close() {
	c.lifetime.SetState(typeutil.LifetimeStateStopped)
	c.cancel()
	c.mu.Lock()
	c.closing = true
	driverDone := c.driverDone
	c.mu.Unlock()
	if driverDone != nil {
		<-driverDone
	}
	c.lifetime.Wait()

	c.opMu.Lock()
	defer c.opMu.Unlock()
	c.mu.Lock()
	// LastAcked keeps the value of this moment, also when nothing asked for
	// it before: the heap is about to go
	c.lastAckedMax = max(c.lastAckedMax, c.lastAckedLocked())
	indexes := make([]*Index, 0, len(c.indexes)+len(c.backfilling)+len(c.detached))
	for _, idx := range c.indexes {
		indexes = append(indexes, idx)
	}
	for _, idx := range indexes {
		c.detachLocked(idx)
	}
	for vch, idx := range c.backfilling {
		indexes = append(indexes, idx)
		delete(c.backfilling, vch)
	}
	for idx := range c.detached {
		indexes = append(indexes, idx)
		delete(c.detached, idx)
	}
	clear(c.postActivateTruncateFloors)
	c.closed = true
	c.deleteMetrics()
	c.mu.Unlock()
	c.broadcastObserved()
	for _, idx := range indexes {
		idx.Close(c.ctx)
	}
	c.m.forget(c)
	c.logger.Info(c.ctx, "primary key index channel closed", mlog.Int("vchannels", len(indexes)))
}

// fatal reports an error that the WAL instance cannot recover from.
func (c *PChannelIndexManager) fatal(err error) {
	if c.onFatal != nil {
		c.onFatal(err)
	}
}

// list returns the open indexes.
func (c *PChannelIndexManager) list() []*Index {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]*Index, 0, len(c.indexes))
	for _, idx := range c.indexes {
		out = append(out, idx)
	}
	return out
}
