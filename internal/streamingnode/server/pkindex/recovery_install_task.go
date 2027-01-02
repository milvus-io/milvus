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

	"github.com/cockroachdb/errors"

	pkroot "github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/engine"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// setCommitted records the manifest of the vchannel at the open. The writes
// up to its checkpoint are in its tables, so Apply skips them, and install
// installs the tables. The Index keeps the checkpoint as its
// LastCommittedTimeTick until the next handover. It runs once, at the open,
// before any Apply and before any write of the Index. The manifest version is
// at least 1.
func (idx *Index) setCommitted(v ManifestView) {
	idx.sstStore.mu.Lock()
	view := v
	idx.recovered = &view
	idx.sstStore.mu.Unlock()
	idx.lastCommitted.Store(v.CheckpointTimeTick)
	idx.ch.refreshDirty(idx)
}

// install brings the committed table set of the recovered manifest into the
// engine and marks the Index ready. It removes the files of the sst dir that
// the manifest does not list, reuses the listed files that have the right size
// and downloads the rest. An Index without a recovered manifest only becomes
// ready. The recovery runs it once after the replay; a failure returns and the
// caller retries, so every step is idempotent. It ends with the error of ctx
// when ctx ends, and with an error that wraps engine.ErrClosed when the Index
// closes.
func (idx *Index) install(ctx context.Context) error {
	if !idx.lifetime.Add(typeutil.LifetimeStateWorking) {
		return errClosed("vchannel " + idx.vchannel)
	}
	defer idx.lifetime.Done()
	ctx, cancel := contextutil.MergeContext(ctx, idx.ctx)
	defer cancel()
	if err := idx.closedOr(nil); err != nil {
		return err
	}
	if idx.Ready() {
		return nil
	}
	idx.recoveredMu.Lock()
	view := idx.recovered
	idx.recoveredMu.Unlock()
	resetTT := idx.resetTT.Load()
	if view == nil || view.CheckpointTimeTick < resetTT {
		// Clean any pre-restart SST files left in sst/ before marking ready.
		// No handover or refresh can run while !idx.Ready().
		if err := idx.sstStore.reconcileDir(ctx, &ManifestView{}); err != nil {
			return idx.closedOr(err)
		}
		idx.MarkReady(ctx)
		return nil
	}
	if err := idx.sstStore.reconcileDir(ctx, view); err != nil {
		return idx.closedOr(err)
	}
	if err := idx.sstStore.installIfNewer(ctx, idx.eng, *view, nil, installGuard{
		resetTT:              &idx.resetTT,
		keepDownloadsOnError: true,
	}); err != nil {
		return idx.closedOr(err)
	}
	if view.CheckpointTimeTick < idx.resetTT.Load() {
		// A concurrent Reset superseded view while installIfNewer was running;
		// wipe any pre-restart files that reconcileDir(ctx, view) had kept.
		if err := idx.sstStore.reconcileDir(ctx, &ManifestView{}); err != nil {
			return idx.closedOr(err)
		}
	}
	idx.recoveredMu.Lock()
	idx.recovered = nil
	idx.recoveredMu.Unlock()
	idx.ch.updateMetrics()
	idx.MarkReady(ctx)
	return nil
}

// installBaseForBackfill downloads and installs the R_base manifest tables into
// a prewarming Index without calling MarkReady (so the Index remains invisible
// to Lookup, Handover, and periodic manifest refresh until ActivatePKIndex
// atomically promotes it).
func (idx *Index) installBaseForBackfill(ctx context.Context, view ManifestView) error {
	if !idx.lifetime.Add(typeutil.LifetimeStateWorking) {
		return errClosed("vchannel " + idx.vchannel)
	}
	defer idx.lifetime.Done()
	ctx, cancel := contextutil.MergeContext(ctx, idx.ctx)
	defer cancel()
	if err := idx.closedOr(nil); err != nil {
		return err
	}
	if err := idx.sstStore.reconcileDir(ctx, &view); err != nil {
		return idx.closedOr(err)
	}
	if err := idx.sstStore.installIfNewer(ctx, idx.eng, view, nil, installGuard{
		resetTT:              &idx.resetTT,
		keepDownloadsOnError: true,
	}); err != nil {
		return idx.closedOr(err)
	}
	idx.lastCommitted.Store(view.CheckpointTimeTick)
	return nil
}

// closedOr returns the closed error of the Index when the Index closed, else
// err. The closed error wraps engine.ErrClosed and is marked
// pkroot.ErrUnavailable.
func (idx *Index) closedOr(err error) error {
	if idx.ctx.Err() != nil {
		return errClosed("vchannel " + idx.vchannel)
	}
	return err
}

// installBackoffConfig builds the nodeScheduler backoff configuration for
// installTask retries from params, clamping invalid durations so WithBackoff
// never panics.
func installBackoffConfig(p Params) typeutil.BackoffConfig {
	initial := p.BackoffBase
	if initial <= 0 {
		initial = defaultBackoffBase
	}
	maxInterval := p.MaxBackoff
	if maxInterval < initial {
		maxInterval = initial
	}
	return typeutil.BackoffConfig{
		InitialInterval: initial,
		Multiplier:      2,
		MaxInterval:     maxInterval,
	}
}

// installTask installs the committed table set of one Index and marks it
// ready. A transient error returns nodescheduler.ErrDelay so the shared
// scheduler worker is released during backoff until the task is canceled or
// the Index closes; a fatal one (a missing or corrupted object) goes to
// OnFatal, and a corruption error marks the vchannel for cold start at Close.
type installTask struct {
	idx      *Index
	markWipe func(string)
	onFatal  func(error)
	logger   *mlog.Logger
	attempts int
}

// Execute implements nodescheduler.Task. Each call performs a single install
// attempt and returns nodescheduler.ErrDelay on a retryable error. The
// scheduler cancels ctx when the handle of the task is canceled. It returns
// nil after success, cancellation, Index close, or a fatal error (which
// OnFatal and the log line here report).
func (t *installTask) Execute(ctx context.Context) error {
	err := t.idx.install(ctx)
	if errors.Is(err, pkroot.ErrCorrupted) && t.markWipe != nil {
		t.markWipe(t.idx.VChannel())
	}
	if err == nil || ctx.Err() != nil || errors.Is(err, engine.ErrClosed) {
		return nil
	}
	if IsFatal(err) {
		class := errorClass(err)
		t.logger.Error(ctx, "primary key index install failed, the WAL becomes unavailable", mlog.FieldVChannel(t.idx.VChannel()), mlog.String("class", class), mlog.Err(err))
		metrics.StreamingNodePKIndexFatalTotal.WithLabelValues(paramtable.GetStringNodeID(), class).Inc()
		t.onFatal(err)
		return nil
	}
	t.attempts++
	t.logger.Warn(ctx, "primary key index install failed, retrying",
		mlog.FieldVChannel(t.idx.VChannel()), mlog.Int("attempts", t.attempts), mlog.Err(err))
	return nodescheduler.ErrDelay
}
