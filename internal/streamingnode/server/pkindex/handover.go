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
	"time"

	"github.com/cockroachdb/errors"

	pkroot "github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/codec"
	"github.com/milvus-io/milvus/internal/pkindex/engine"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type handoverStage string

const (
	stagePrepare    handoverStage = "prepare"
	stageUpload     handoverStage = "upload"
	stageCommit     handoverStage = "commit"
	stageInstall    handoverStage = "install"
	stageReallocate handoverStage = "reallocate"
	stageTotal      handoverStage = "total"
)

type handoverStageError struct {
	stage handoverStage
	err   error
}

func (e *handoverStageError) Error() string { return e.err.Error() }
func (e *handoverStageError) Unwrap() error { return e.err }

func wrapStageErr(stage handoverStage, err error) error {
	if err == nil {
		return nil
	}
	return &handoverStageError{stage: stage, err: err}
}

func stageOf(err error) handoverStage {
	var se *handoverStageError
	if errors.As(err, &se) {
		return se.stage
	}
	return stageTotal
}

func observeHandoverDuration(stage handoverStage, start time.Time) {
	metrics.StreamingNodePKIndexHandoverDurationSeconds.
		WithLabelValues(paramtable.GetStringNodeID(), string(stage)).
		Observe(time.Since(start).Seconds())
}

// pendingHandover is an immutable snapshot of a prepared handover. Every retry
// sends the same request, so the manifest service sees an exact retry
// (checkpoint not advanced, every SST present) and returns the committed
// manifest after a lost response. Any state transition (recording uploadedAt or
// reallocating SST IDs after ErrSSTReclaimed) publishes a new copy into idx.pending.
type pendingHandover struct {
	// gens are the frozen generations that the handover retires.
	gens []engine.Generation
	// staged is true once StageFrozen and linkStaged finished for gens and
	// local/request are populated. When staged is false, a retry resumes
	// staging gens without rotating another generation.
	staged bool
	// local maps the tables of request to their local SST files.
	local map[sst.ID]string
	// request is nil when staged is true and there is nothing to publish, or
	// while staged is false.
	request *FlushArgs
	// covered is the checkpoint that the handover commits.
	covered uint64
	// uploadedAt is when the last complete upload of the tables started. It
	// is zero until the tables are uploaded once.
	uploadedAt time.Time
	// epoch is the reset epoch of the Index at the prepare. A Reset after it
	// makes the commit drop its result.
	epoch uint64
	// drops is the sorted snapshot of local DropPartition markers with
	// drop_time_tick <= covered captured before RotateGeneration. Preserved
	// across StageFrozen retries, staged publication, and reallocateSSTIDs.
	drops []DroppedPartition
}

// Handover runs one handover step under the lifetime of the Index: it prepares
// a handover when none is pending, else it uploads and commits the pending
// one. It reports whether a commit succeeded. It returns context.Canceled when
// the Index or taskCtx ends during the step, and the error of the step
// otherwise; the caller classifies it with IsFatal. The handover driver is the
// only caller, and it runs at most one step of an Index at a time.
func (idx *Index) Handover(taskCtx context.Context) (committed bool, err error) {
	if !idx.lifetime.Add(typeutil.LifetimeStateWorking) {
		return false, context.Canceled
	}
	defer idx.lifetime.Done()
	ctx, cancel := context.WithCancel(idx.ctx)
	defer cancel()
	stop := context.AfterFunc(taskCtx, cancel)
	defer stop()

	start := time.Now()
	committed, err = idx.handover(ctx)
	idx.ch.refreshDirty(idx)
	if err != nil && ctx.Err() != nil {
		// The Index or the scheduler is closing, this is not a failure.
		return false, context.Canceled
	}
	if committed || err != nil {
		observeHandoverDuration(stageTotal, start)
	}
	return committed, err
}

// handover prepares a handover when none is pending (or resumes staging a
// rotated pending handover), then uploads and commits it. It reports whether a
// commit succeeded. A staged pending request without SSTs only retires its
// generations.
func (idx *Index) handover(ctx context.Context) (bool, error) {
	p := idx.pending.Load()
	if p == nil || !p.staged {
		if p == nil {
			// Clear the flag before the rotate. A write between the clear and
			// the rotate lands in the frozen generation and sets the flag again,
			// which only causes one extra handover.
			idx.dirtyFlag.Store(false)
		}
		var err error
		p, err = idx.prepare(ctx)
		if err != nil || p == nil {
			if idx.pending.Load() == nil {
				// The writes may still be only in the active generation; the
				// refreshDirty after this step puts the Index back into the heap.
				idx.markDirty()
			}
			return false, err
		}
	}
	if p != nil && idx.resetSince(p.epoch) {
		idx.pending.CompareAndSwap(p, nil)
		idx.sstStore.removeLinks(ctx, p.local)
		return false, nil
	}
	if p.request == nil {
		// Nothing to publish: the generations hold no write, so covered is
		// committed as soon as they retire. One call for all generations,
		// the engine retires only the oldest ones as a whole. A failed drop
		// must not be retried, the next engine open cleans up.
		dropErr := idx.eng.DropFrozen(ctx, p.gens...)
		if idx.resetSince(p.epoch) {
			idx.pending.CompareAndSwap(p, nil)
			idx.sstStore.removeLinks(ctx, p.local)
			return false, nil
		}
		if dropErr == nil {
			idx.sstStore.advanceRetiredTT(p.covered)
		}
		idx.lastCommitted.Store(p.covered)
		idx.pending.CompareAndSwap(p, nil)
		if dropErr != nil {
			idx.logger.Warn(ctx, "failed to drop empty frozen generations", mlog.Err(dropErr))
		}
		return true, nil
	}
	// Keep the pending request on every failure below: a retry must send
	// the same request, except after ErrSSTReclaimed or a concurrent Reset.
	for reallocated := false; ; reallocated = true {
		if idx.resetSince(p.epoch) {
			idx.pending.CompareAndSwap(p, nil)
			idx.sstStore.removeLinks(ctx, p.local)
			return false, nil
		}
		next, err := idx.upload(ctx, p)
		if err != nil {
			if idx.resetSince(p.epoch) {
				idx.pending.CompareAndSwap(p, nil)
				idx.sstStore.removeLinks(ctx, p.local)
				return false, nil
			}
			return false, err
		}
		if next != p {
			if idx.pending.CompareAndSwap(p, next) {
				p = next
			} else if idx.resetSince(p.epoch) {
				idx.sstStore.removeLinks(ctx, next.local)
				return false, nil
			}
		}
		err = idx.commit(ctx, p)
		if err == nil {
			break
		}
		if errors.Is(err, errResetDuringCommit) {
			idx.pending.CompareAndSwap(p, nil)
			idx.sstStore.removeLinks(ctx, p.local)
			return false, nil
		}
		if !errors.Is(err, ErrSSTReclaimed) {
			return false, err
		}
		// The flush did not take effect: send the SSTs under new IDs, at once
		// the first time; after that the step fails and backs off.
		if !reallocated {
			metrics.StreamingNodePKIndexHandoverFailuresTotal.
				WithLabelValues(paramtable.GetStringNodeID(), string(stageCommit), "reclaimed").Inc()
		}
		next, rerr := idx.reallocateSSTIDs(ctx, p)
		if rerr != nil {
			return false, rerr
		}
		oldLocal := p.local
		if !idx.pending.CompareAndSwap(p, next) && idx.resetSince(p.epoch) {
			idx.sstStore.removeLinks(ctx, next.local)
			idx.sstStore.removeLinks(ctx, oldLocal)
			return false, nil
		}
		p = next
		idx.sstStore.removeLinks(ctx, oldLocal)
		if reallocated {
			return false, err
		}
	}
	idx.pending.CompareAndSwap(p, nil)
	idx.logger.Debug(ctx, "primary key index handover committed",
		mlog.Uint64("checkpointTimeTick", p.covered), mlog.Int("ssts", len(p.request.AddSSTs)))
	return true, nil
}

// prepare rotates the active generation when no handover is pending, records
// the rotated generations as an unstaged pending handover right away, then
// stages all frozen generations, links the SSTs into sst/, and publishes the
// staged pending handover.
//
// Recording pending right after RotateGeneration ensures that a failed
// StageFrozen (for example, an AllocID RPC failure) or linkStaged is retried
// via shouldFlushPending without rotating another generation even when the
// active generation is now empty.
//
// It returns nil when no handover is pending and lastObserved did not move
// past the last commit.
func (idx *Index) prepare(ctx context.Context) (*pendingHandover, error) {
	p := idx.pending.Load()
	if p != nil && idx.resetSince(p.epoch) {
		idx.pending.CompareAndSwap(p, nil)
		p = nil
	}
	var start time.Time
	var epoch uint64
	var resetTT uint64
	var reset bool
	if p == nil {
		// Read lastObserved before the rotate: the frozen generations then hold
		// every change with tt <= covered. The changes above covered that the
		// observe writes between the read and the swap land in the frozen
		// generation too; a restart replays them again with the same result.
		covered := idx.ch.LastObserved()
		// The manifest service treats a flush of the same term whose checkpoint
		// does not move forward as an applied retry, and does not add its tables.
		// So wait: the writes stay in the engine, and a later handover covers them.
		if covered <= idx.LastCommittedTimeTick() {
			return nil, nil
		}
		// A reset commits with a checkpoint at or above its time tick, so wait
		// until the observe passes it.
		epoch = idx.resetEpoch()
		resetTT = idx.resetTT.Load()
		reset = resetTT > idx.LastCommittedTimeTick()
		if reset && covered < resetTT {
			return nil, nil
		}
		start = time.Now()
		defer func() { observeHandoverDuration(stagePrepare, start) }()
		drops := idx.sstStore.snapshotDropsUpTo(covered)
		if _, err := idx.eng.RotateGeneration(ctx); err != nil {
			return nil, wrapStageErr(stagePrepare, err)
		}
		if idx.resetSince(epoch) {
			return nil, nil
		}
		// Newest first, with any generations left from earlier handovers.
		p = &pendingHandover{
			gens:    idx.eng.FrozenGenerations(),
			covered: covered,
			epoch:   epoch,
			drops:   drops,
		}
		idx.pending.Store(p)
	} else {
		if p.staged {
			return p, nil
		}
		epoch = p.epoch
		resetTT = idx.resetTT.Load()
		reset = resetTT > idx.LastCommittedTimeTick()
		start = time.Now()
		defer func() { observeHandoverDuration(stagePrepare, start) }()
	}

	local := make(map[sst.ID]string)
	published := false
	defer func() {
		if !published {
			idx.sstStore.removeLinks(ctx, local)
		}
	}()
	var refs []sst.Info
	for _, g := range p.gens {
		staged, err := idx.eng.StageFrozen(ctx, g)
		if err != nil {
			if errors.Is(err, engine.ErrNotFrozen) && idx.resetSince(epoch) {
				idx.pending.CompareAndSwap(p, nil)
				return nil, nil
			}
			return nil, wrapStageErr(stagePrepare, err)
		}
		for _, s := range staged {
			path, err := idx.sstStore.linkStaged(s)
			if err != nil {
				if idx.resetSince(epoch) {
					idx.pending.CompareAndSwap(p, nil)
					return nil, nil
				}
				return nil, wrapStageErr(stagePrepare, err)
			}
			local[s.Info.ID] = path
			refs = append(refs, s.Info)
		}
	}

	next := &pendingHandover{
		gens:    p.gens,
		staged:  true,
		local:   local,
		covered: p.covered,
		epoch:   epoch,
		drops:   p.drops,
	}
	// A reset or pending DropPartition markers that are not committed need a
	// request even without tables, so the manifest updates promptly.
	if len(refs) > 0 || reset || len(p.drops) > 0 {
		next.request = &FlushArgs{
			CollectionID:         idx.collectionID,
			IndexID:              idx.indexID,
			VChannel:             idx.vchannel,
			PChannelTerm:         idx.ch.info.Term,
			AddSSTs:              refs,
			CheckpointTimeTick:   p.covered,
			AddDroppedPartitions: p.drops,
		}
		if reset {
			next.request.ResetTimeTick = resetTT
		}
	}
	idx.sstStore.mu.Lock()
	stale := idx.sstStore.resetEpoch != epoch
	if !stale {
		published = idx.pending.CompareAndSwap(p, next)
	}
	idx.sstStore.mu.Unlock()
	if stale {
		idx.pending.CompareAndSwap(p, nil)
		return nil, nil
	}
	return next, nil
}

// upload uploads the tables of the pending request p when needed: when no
// upload finished yet, or when the last upload is older than
// Params.ReuploadAfter. The second case keeps the tables safe from the
// garbage collection of the manifest service (grace window) before the
// commit. The keys and files do not change, so the request does not change
// either. When an upload runs, upload returns a new pendingHandover with
// uploadedAt recorded so p itself is never mutated in place.
func (idx *Index) upload(ctx context.Context, p *pendingHandover) (*pendingHandover, error) {
	if p.request == nil {
		return p, nil
	}
	cfg := idx.ch.m.cfg
	if !p.uploadedAt.IsZero() && time.Since(p.uploadedAt) <= cfg.Params().ReuploadAfter {
		return p, nil
	}
	start := time.Now()
	defer func() { observeHandoverDuration(stageUpload, start) }()
	nodeID := paramtable.GetStringNodeID()
	for _, ref := range p.request.AddSSTs {
		if err := cfg.Store.UploadFile(ctx, pkroot.SSTKey(idx.sstStore.sstBasePath, int64(ref.ID)), p.local[ref.ID]); err != nil {
			return nil, wrapStageErr(stageUpload, err)
		}
		metrics.StreamingNodePKIndexHandoverUploadedSSTsTotal.WithLabelValues(nodeID).Inc()
		metrics.StreamingNodePKIndexHandoverUploadedBytesTotal.WithLabelValues(nodeID).Add(float64(ref.Size))
	}
	next := *p
	next.uploadedAt = start
	return &next, nil
}

// reallocateSSTIDs builds a new pendingHandover that assigns every SST of p a
// new ID after the manifest service returned ErrSSTReclaimed: garbage
// collection may have deleted the uploaded objects, and the manifest service
// rejects the old IDs for good. The frozen generations and covered stay the
// same, so the Index does not rotate again. It first syncs the ID allocator so
// that the new IDs are above every ID allocated before, links each local file
// under its new ID, and clears uploadedAt so that the next step uploads the
// SSTs under the new keys. On error p is untouched.
func (idx *Index) reallocateSSTIDs(ctx context.Context, p *pendingHandover) (*pendingHandover, error) {
	cfg := idx.ch.m.cfg
	if cfg.SyncIDAllocator != nil {
		cfg.SyncIDAllocator()
	}
	ssts := make([]sst.Info, 0, len(p.request.AddSSTs))
	local := make(map[sst.ID]string, len(p.request.AddSSTs))
	ok := false
	defer func() {
		if !ok {
			idx.sstStore.removeLinks(ctx, local)
		}
	}()
	for _, t := range p.request.AddSSTs {
		raw, err := cfg.AllocID(ctx)
		if err != nil {
			return nil, wrapStageErr(stageReallocate, errors.Wrapf(err, "allocate a new id for sst %d", int64(t.ID)))
		}
		id := sst.ID(raw)
		path, err := idx.sstStore.linkAlias(p.local[t.ID], id)
		if err != nil {
			return nil, wrapStageErr(stageReallocate, err)
		}
		t.ID = id
		ssts = append(ssts, t)
		local[id] = path
	}
	request := *p.request
	request.AddSSTs = ssts
	next := &pendingHandover{
		gens:    p.gens,
		staged:  true,
		local:   local,
		request: &request,
		covered: p.covered,
		epoch:   p.epoch,
		drops:   p.drops,
	}
	ok = true
	idx.logger.Info(ctx, "primary key index handover reallocated SST IDs after ErrSSTReclaimed",
		mlog.Int("ssts", len(ssts)), mlog.Uint64("checkpointTimeTick", p.covered))
	return next, nil
}

// commit sends the pending request p, whose tables upload uploaded, and
// installs the result. The caller keeps p and calls upload and commit again
// with the same p after a retryable error.
//
// commit installs the returned manifest and retires the generations only when
// the manifest has the request in effect: its version is not below the
// version installed before the flush, and its checkpoint is not below
// p.covered. Else it returns ErrRejected and keeps the generations. It also
// returns ErrRejected when the manifest records another SST base path than
// the one the tables are uploaded under. A manifest service that takes the
// request as an applied retry by mistake cannot make the generations retire
// while their tables are not committed.
//
// commit does not read lastObserved again and does not rotate. Only one
// prepare, upload or commit of one Index runs at a time.
func (idx *Index) commit(ctx context.Context, p *pendingHandover) error {
	if idx.resetSince(p.epoch) {
		return errResetDuringCommit
	}
	before := idx.sstStore.version()
	commitStart := time.Now()
	m, err := idx.ch.m.cfg.Committer.CommitFlush(ctx, *p.request)
	observeHandoverDuration(stageCommit, commitStart)
	if err != nil {
		return wrapStageErr(stageCommit, err)
	}
	if idx.resetSince(p.epoch) {
		return errResetDuringCommit
	}
	if m.Version <= 0 || m.Version < before || m.CheckpointTimeTick < p.covered {
		return wrapStageErr(stageCommit, errors.Wrapf(ErrRejected, "vchannel %s: the manifest after the flush has version %d and checkpoint %d, want at least version %d and checkpoint %d",
			idx.vchannel, m.Version, m.CheckpointTimeTick, max(int64(1), before), p.covered))
	}
	if m.SSTBasePath != idx.sstStore.sstBasePath {
		return wrapStageErr(stageCommit, errors.Wrapf(ErrRejected, "vchannel %s: the manifest has the SST base path %s, the tables are uploaded under %s",
			idx.vchannel, m.SSTBasePath, idx.sstStore.sstBasePath))
	}
	if !codec.IsSupportedVersion(m.CodecVersion) {
		return wrapStageErr(stageCommit, errors.Wrapf(ErrRejected, "vchannel %s: the manifest has unsupported codec version %d (max supported %d)",
			idx.vchannel, m.CodecVersion, codec.CurrentVersion))
	}
	installStart := time.Now()
	err = idx.sstStore.installIfNewer(ctx, idx.eng, m, p.local, installGuard{
		checkEpoch:           true,
		epoch:                p.epoch,
		keepDownloadsOnError: true,
		retireCoveredTT:      p.covered,
	}, p.gens...)
	observeHandoverDuration(stageInstall, installStart)
	if err != nil {
		if errors.Is(err, errResetDuringCommit) {
			return errResetDuringCommit
		}
		return wrapStageErr(stageInstall, err)
	}
	idx.lastCommitted.Store(p.covered)
	return nil
}
