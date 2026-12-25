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
	"math/rand/v2"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/pkindex/codec"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	refreshResultUpdated = "updated"
	refreshResultNoop    = "noop"
	refreshResultError   = "error"

	// manifestRefreshPriority places best-effort periodic manifest refreshes in
	// nodescheduler band 0 (capped at 50% of workers) so an unreachable MixCoord
	// cannot starve WAL recovery, queryresource, walsummary, or handover tasks.
	manifestRefreshPriority int32 = -10
)

// manifestRefreshTimeout bounds each metadata RPC (GetCachedManifests batch
// and ReadManifest) in a periodic manifest refresh pass so an unreachable
// MixCoord cannot hold a shared nodescheduler worker indefinitely without
// cutting off large multi-SST downloads. Var so tests can override it.
var manifestRefreshTimeout = 30 * time.Second

// manifestRefreshDownloadTimeout bounds each individual SST download during a
// periodic manifest refresh pass so a stalled object-store body read cannot
// hold refreshRunning or a shared nodescheduler worker indefinitely even on a
// quiet vchannel with no waiting handover. Var so tests can override it.
var manifestRefreshDownloadTimeout = 5 * time.Minute

// manifestRefreshBatchSize caps the number of vchannels queried in one
// GetCachedManifests RPC. Var so tests can exercise multi-batch short-circuiting.
var manifestRefreshBatchSize = MaxRecoveryManifests

// jitterRefreshInterval spreads periodic manifest refresh timers across
// pchannels in [0.75 * interval, 1.25 * interval] to avoid thundering herds.
func jitterRefreshInterval(interval time.Duration) time.Duration {
	if interval <= 0 {
		return 0
	}
	// factor in [0.75, 1.25)
	factor := 0.75 + rand.Float64()*0.5
	d := time.Duration(float64(interval) * factor)
	if d <= 0 {
		return interval
	}
	return d
}

func earliestTime(a, b time.Time) time.Time {
	switch {
	case a.IsZero():
		return b
	case b.IsZero():
		return a
	case a.Before(b):
		return a
	default:
		return b
	}
}

// initRefreshSchedule computes the initial manifest refresh wakeup time when
// the driver goroutine starts.
func (c *PChannelIndexManager) initRefreshSchedule(now time.Time) time.Time {
	interval := c.m.cfg.Params().ManifestRefreshInterval
	if interval <= 0 {
		c.nextRefreshAt = time.Time{}
		return time.Time{}
	}
	c.nextRefreshAt = now.Add(jitterRefreshInterval(interval))
	return c.nextRefreshAt
}

// maybeScheduleRefresh evaluates whether a periodic manifest refresh pass is
// due, submits one manifestRefreshTask on the shared scheduler when due, and
// returns the next scheduled refresh instant (zero when disabled).
func (c *PChannelIndexManager) maybeScheduleRefresh(now time.Time) time.Time {
	interval := c.m.cfg.Params().ManifestRefreshInterval
	if interval <= 0 {
		c.nextRefreshAt = time.Time{}
		return time.Time{}
	}
	maxDelay := interval + interval/4
	if c.nextRefreshAt.IsZero() || c.nextRefreshAt.After(now.Add(maxDelay)) {
		c.nextRefreshAt = now.Add(jitterRefreshInterval(interval))
		return c.nextRefreshAt
	}
	if now.Before(c.nextRefreshAt) {
		return c.nextRefreshAt
	}
	c.nextRefreshAt = now.Add(jitterRefreshInterval(interval))
	if c.refreshRunning.CompareAndSwap(false, true) {
		c.m.cfg.Sched.Submit(&manifestRefreshTask{c: c}, nodescheduler.WithPriority(manifestRefreshPriority))
	}
	return c.nextRefreshAt
}

type refreshWork struct {
	idx *Index
	ans RecoveryManifest
}

// manifestRefreshTask runs one bounded step of a best-effort periodic manifest
// refresh pass on the node scheduler for a pchannel. Each Execute refreshes at
// most one candidate vchannel, then yields the scheduler worker and requeues
// any remaining candidates at manifestRefreshPriority so higher-priority work
// (such as handovers on other vchannels or pchannels) is never blocked behind
// a multi-vchannel refresh loop.
type manifestRefreshTask struct {
	c       *PChannelIndexManager
	probed  bool
	queue   []refreshWork
	elapsed time.Duration
}

// Execute runs one step of the refresh pass. Errors are best-effort (never
// fatal to WAL) and are retried on the next scheduled refresh interval.
func (t *manifestRefreshTask) Execute(ctx context.Context) error {
	c := t.c
	nodeID := paramtable.GetStringNodeID()
	handoff := false
	didWork := t.probed
	defer func() {
		if !handoff {
			if didWork {
				metrics.StreamingNodePKIndexManifestRefreshDurationSeconds.
					WithLabelValues(nodeID).
					Observe(t.elapsed.Seconds())
			}
			c.refreshRunning.Store(false)
		}
	}()

	if !c.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil
	}
	defer c.lifetime.Done()
	parentCtx, parentCancel := context.WithCancel(c.ctx)
	defer parentCancel()
	stop := context.AfterFunc(ctx, parentCancel)
	defer stop()

	stepStart := time.Now()
	queue := t.queue
	if !t.probed {
		var hadCandidates bool
		queue, hadCandidates = c.probeRefreshQueue(parentCtx, nodeID)
		if !hadCandidates {
			return nil
		}
		didWork = true
		if len(queue) == 0 || parentCtx.Err() != nil {
			t.elapsed += time.Since(stepStart)
			return nil
		}
	}
	if len(queue) == 0 || parentCtx.Err() != nil {
		return nil
	}

	item := queue[0]
	rest := queue[1:]
	stopPass := c.refreshIndex(parentCtx, item.idx, item.ans, nodeID)
	t.elapsed += time.Since(stepStart)

	if !stopPass && len(rest) > 0 && parentCtx.Err() == nil {
		handoff = true
		c.m.cfg.Sched.Submit(&manifestRefreshTask{
			c:       c,
			probed:  true,
			queue:   rest,
			elapsed: t.elapsed,
		}, nodescheduler.WithPriority(manifestRefreshPriority))
	}
	return nil
}

type refreshCandidate struct {
	idx              *Index
	ref              VChannelRef
	installedVersion int64
}

// snapshotRefreshCandidates collects ready, idle, non-stopped Indexes on this
// pchannel that already have a committed manifest installed (version > 0).
// It snapshots the Index slice with c.list() before reading sstStore.version()
// so c.mu is never held while waiting on per-Index sstStore.mu (e.g. during Reset).
func (c *PChannelIndexManager) snapshotRefreshCandidates() []refreshCandidate {
	indexes := c.list()
	candidates := make([]refreshCandidate, 0, len(indexes))
	for _, idx := range indexes {
		if !idx.Ready() || idx.schedule.stopped.Load() || idx.schedule.isRunning() || idx.hasPending() {
			continue
		}
		// Skip Indexes with an uncommitted truncate reset: their next handover
		// will replace the manifest anyway.
		if idx.resetTT.Load() > idx.LastCommittedTimeTick() {
			continue
		}
		ver := idx.sstStore.version()
		if ver <= 0 {
			continue
		}
		candidates = append(candidates, refreshCandidate{
			idx: idx,
			ref: VChannelRef{
				CollectionID: idx.collectionID,
				IndexID:      idx.indexID,
				VChannel:     idx.vchannel,
			},
			installedVersion: ver,
		})
	}
	return candidates
}

// refreshManifests runs a periodic manifest refresh pass via manifestRefreshTask.
// Used by tests that drive a refresh pass directly.
func (c *PChannelIndexManager) refreshManifests(taskCtx context.Context) {
	_ = (&manifestRefreshTask{c: c}).Execute(taskCtx)
}

// probeRefreshQueue polls the manifest service (via its pointer cache) in
// batches of manifestRefreshBatchSize for all eligible Indexes on this pchannel
// and returns the candidates whose remote manifest version is newer than their
// installed version. All failures are best-effort and never mark the WAL
// unavailable.
func (c *PChannelIndexManager) probeRefreshQueue(parentCtx context.Context, nodeID string) (queue []refreshWork, hadCandidates bool) {
	committer := c.m.cfg.Committer
	if committer == nil {
		return nil, false
	}
	candidates := c.snapshotRefreshCandidates()
	if len(candidates) == 0 {
		return nil, false
	}

	batchSize := manifestRefreshBatchSize
	for offset := 0; offset < len(candidates); offset += batchSize {
		if parentCtx.Err() != nil {
			return nil, true
		}
		end := min(offset+batchSize, len(candidates))
		batch := candidates[offset:end]
		refs := make([]VChannelRef, len(batch))
		for i, cand := range batch {
			refs[i] = cand.ref
		}
		rpcCtx, rpcCancel := context.WithTimeout(parentCtx, manifestRefreshTimeout)
		answers, err := committer.GetCachedManifests(rpcCtx, refs)
		rpcCancel()
		if err != nil {
			if parentCtx.Err() != nil {
				return nil, true
			}
			metrics.StreamingNodePKIndexManifestRefreshTotal.WithLabelValues(nodeID, refreshResultError).Inc()
			c.logger.Warn(parentCtx, "periodic primary key index manifest lookup failed, will retry next interval", mlog.Err(err))
			return queue, true
		}
		if len(answers) != len(batch) {
			metrics.StreamingNodePKIndexManifestRefreshTotal.WithLabelValues(nodeID, refreshResultError).Inc()
			c.logger.Warn(parentCtx, "periodic primary key index manifest lookup returned mismatched count",
				mlog.Int("want", len(batch)), mlog.Int("got", len(answers)))
			return queue, true
		}
		var batchUnavailableErr error
		var batchUnavailableCount int
		for i, ans := range answers {
			if parentCtx.Err() != nil {
				return nil, true
			}
			cand := batch[i]
			if ans.Err != nil {
				if !IsFatal(ans.Err) {
					if batchUnavailableErr == nil {
						batchUnavailableErr = ans.Err
					}
					batchUnavailableCount++
					continue
				}
				metrics.StreamingNodePKIndexManifestRefreshTotal.WithLabelValues(nodeID, refreshResultError).Inc()
				cand.idx.logger.Warn(parentCtx, "periodic primary key index manifest lookup entry failed", mlog.Err(ans.Err))
				continue
			}
			if !ans.Found || ans.Version <= cand.installedVersion {
				metrics.StreamingNodePKIndexManifestRefreshTotal.WithLabelValues(nodeID, refreshResultNoop).Inc()
				continue
			}
			queue = append(queue, refreshWork{idx: cand.idx, ans: ans})
		}
		if batchUnavailableCount > 0 {
			metrics.StreamingNodePKIndexManifestRefreshTotal.WithLabelValues(nodeID, refreshResultError).Inc()
			c.logger.Warn(parentCtx, "periodic primary key index manifest lookup entries unavailable, will retry next interval",
				mlog.Int("failedCount", batchUnavailableCount), mlog.Err(batchUnavailableErr))
			return queue, true
		}
	}
	return queue, true
}

// refreshIndex installs a newer manifest version on idx under the per-Index
// singleflight guard (shared with handover). Any failure is logged and never
// triggers OnFatal. It returns true when the rest of the refresh pass should
// stop (e.g., object storage timed out reading a manifest body).
func (c *PChannelIndexManager) refreshIndex(parentCtx context.Context, idx *Index, ans RecoveryManifest, nodeID string) (stopPass bool) {
	if !idx.schedule.running.CompareAndSwap(scheduleIdle, scheduleRefresh) {
		return false
	}
	defer func() {
		idx.refreshMu.Lock()
		idx.refreshCancel = nil
		idx.refreshCanceled = false
		idx.schedule.running.Store(scheduleIdle)
		idx.refreshMu.Unlock()
		// If writes or an urgent handover arrived while the refresh was running,
		// wake the driver immediately so handover does not wait for the next TimeTick.
		if idx.ctx.Err() == nil && idx.dirty() {
			c.signal()
		}
	}()

	if !idx.lifetime.Add(typeutil.LifetimeStateWorking) {
		return false
	}
	defer idx.lifetime.Done()
	idxCtx, cancel := context.WithCancel(idx.ctx)
	defer cancel()
	stop := context.AfterFunc(parentCtx, cancel)
	defer stop()

	if idx.schedule.stopped.Load() || idx.hasPending() {
		return false
	}
	epoch := idx.resetEpoch()
	if idx.resetTT.Load() > idx.LastCommittedTimeTick() {
		return false
	}
	idx.refreshMu.Lock()
	canceled := idx.refreshCanceled
	idx.refreshCanceled = false
	if canceled {
		idx.refreshMu.Unlock()
		return true
	}
	idx.refreshCancel = cancel
	idx.refreshMu.Unlock()
	if idx.resetTT.Load() > idx.LastCommittedTimeTick() {
		return false
	}
	before := idx.sstStore.version()
	if ans.Version <= before {
		metrics.StreamingNodePKIndexManifestRefreshTotal.WithLabelValues(nodeID, refreshResultNoop).Inc()
		return false
	}

	readCtx, readCancel := context.WithTimeout(idxCtx, manifestRefreshTimeout)
	m, err := c.m.cfg.Committer.ReadManifest(readCtx, ans.BodyKey)
	readTimedOut := errors.Is(err, context.DeadlineExceeded) || errors.Is(readCtx.Err(), context.DeadlineExceeded)
	readCancel()
	if err != nil {
		if idxCtx.Err() != nil {
			// If cancelRefresh preempted this index (as opposed to DropIndex
			// closing idx.ctx), abort the rest of the pass so the shared
			// scheduler worker is freed promptly for the waiting handover.
			return idx.ctx.Err() == nil
		}
		// A missing body (ErrCorrupted) can happen when rapid compactions + GC
		// reclaim an older manifest between pointer lookup and body read. Never
		// treat a best-effort refresh read error as fatal to the WAL.
		metrics.StreamingNodePKIndexManifestRefreshTotal.WithLabelValues(nodeID, refreshResultError).Inc()
		idx.logger.Warn(parentCtx, "periodic primary key index manifest body read failed, will retry next interval",
			mlog.Int64("targetVersion", ans.Version), mlog.String("bodyKey", ans.BodyKey), mlog.Err(err))
		return readTimedOut
	}
	if m.Version != ans.Version {
		metrics.StreamingNodePKIndexManifestRefreshTotal.WithLabelValues(nodeID, refreshResultError).Inc()
		idx.logger.Warn(parentCtx, "periodic primary key index manifest version mismatch, skipping refresh",
			mlog.Int64("pointerVersion", ans.Version), mlog.Int64("bodyVersion", m.Version),
			mlog.String("bodyKey", ans.BodyKey))
		return false
	}
	if m.SSTBasePath != idx.sstStore.sstBasePath {
		metrics.StreamingNodePKIndexManifestRefreshTotal.WithLabelValues(nodeID, refreshResultError).Inc()
		idx.logger.Warn(parentCtx, "periodic primary key index manifest sst base path mismatch, skipping refresh",
			mlog.String("got", m.SSTBasePath), mlog.String("want", idx.sstStore.sstBasePath))
		return false
	}
	if !codec.IsSupportedVersion(m.CodecVersion) {
		metrics.StreamingNodePKIndexManifestRefreshTotal.WithLabelValues(nodeID, refreshResultError).Inc()
		idx.logger.Warn(parentCtx, "periodic primary key index manifest has unsupported codec version, skipping refresh",
			mlog.Uint32("codecVersion", m.CodecVersion), mlog.Uint32("maxSupported", codec.CurrentVersion))
		return false
	}

	if idxCtx.Err() != nil {
		return idx.ctx.Err() == nil
	}

	if err := idx.sstStore.installIfNewer(idxCtx, idx.eng, m, nil, installGuard{
		checkEpoch:      true,
		epoch:           epoch,
		resetTT:         &idx.resetTT,
		downloadTimeout: manifestRefreshDownloadTimeout,
		abortOnCancel:   true,
	}); err != nil {
		if idxCtx.Err() != nil {
			return idx.ctx.Err() == nil
		}
		if errors.Is(err, errResetDuringCommit) {
			return false
		}
		metrics.StreamingNodePKIndexManifestRefreshTotal.WithLabelValues(nodeID, refreshResultError).Inc()
		idx.logger.Warn(parentCtx, "periodic primary key index manifest install failed, will retry next interval",
			mlog.Int64("targetVersion", m.Version), mlog.Err(err))
		return errors.Is(err, context.DeadlineExceeded)
	}

	if after := idx.sstStore.version(); after > before {
		metrics.StreamingNodePKIndexManifestRefreshTotal.WithLabelValues(nodeID, refreshResultUpdated).Inc()
		c.updateMetrics()
		idx.logger.Info(idxCtx, "installed newer primary key index manifest via periodic refresh",
			mlog.Int64("fromVersion", before), mlog.Int64("toVersion", after),
			mlog.Int("ssts", len(m.SSTs)))
	} else {
		metrics.StreamingNodePKIndexManifestRefreshTotal.WithLabelValues(nodeID, refreshResultNoop).Inc()
	}
	return idxCtx.Err() != nil && idx.ctx.Err() == nil
}
