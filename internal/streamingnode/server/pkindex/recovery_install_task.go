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
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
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
	idx.sstStore.mu.Lock()
	view := idx.recovered
	resetTT := idx.resetTT.Load()
	idx.sstStore.mu.Unlock()
	if view == nil || view.CheckpointTimeTick < resetTT {
		// Clean any orphan SST links left in sst/ before marking ready, unless
		// a truncate reset has already occurred on this Index.
		if resetTT == 0 {
			if err := idx.sstStore.reconcileDir(ctx, &ManifestView{}); err != nil {
				return idx.closedOr(err)
			}
		}
		idx.MarkReady(ctx)
		return nil
	}
	if err := idx.sstStore.reconcileDir(ctx, view); err != nil {
		return idx.closedOr(err)
	}
	if err := idx.sstStore.installIfNewer(ctx, idx.eng, *view, nil, installGuard{resetTT: &idx.resetTT}); err != nil {
		return idx.closedOr(err)
	}
	idx.MarkReady(ctx)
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

// installTask installs the committed table set of one Index and marks it
// ready. A transient error retries with backoff until the task is canceled
// or the Index closes; a fatal one (a missing or corrupted object) goes to
// OnFatal, and a corruption error marks the vchannel for cold start at Close.
type installTask struct {
	idx      *Index
	params   func() Params
	markWipe func(string)
	onFatal  func(error)
	logger   *mlog.Logger
}

// Execute implements nodescheduler.Task. The scheduler cancels ctx when the
// handle of the task is canceled. It returns nil after a fatal error, which
// OnFatal and the log line here report, and after the Index closed.
func (t *installTask) Execute(ctx context.Context) error {
	p := t.params()
	attempts := 0
	err := retry.Do(ctx, func() error {
		err := t.idx.install(ctx)
		if err != nil && (IsFatal(err) || errors.Is(err, engine.ErrClosed)) {
			return retry.Unrecoverable(err)
		}
		if err != nil {
			attempts++
			fields := []mlog.Field{mlog.FieldVChannel(t.idx.VChannel()), mlog.Int("attempts", attempts), mlog.Err(err)}
			if attempts == 1 {
				t.logger.Warn(ctx, "primary key index install failed, retrying", fields...)
			} else {
				t.logger.Debug(ctx, "primary key index install failed, retrying", fields...)
			}
		}
		return err
	}, retry.AttemptAlways(), retry.Sleep(p.BackoffBase), retry.MaxSleepTime(p.MaxBackoff))
	if errors.Is(err, pkroot.ErrCorrupted) && t.markWipe != nil {
		t.markWipe(t.idx.VChannel())
	}
	if err == nil || ctx.Err() != nil || errors.Is(err, engine.ErrClosed) {
		return nil
	}
	class := errorClass(err)
	t.logger.Error(ctx, "primary key index install failed, the WAL becomes unavailable", mlog.FieldVChannel(t.idx.VChannel()), mlog.String("class", class), mlog.Err(err))
	metrics.StreamingNodePKIndexFatalTotal.WithLabelValues(paramtable.GetStringNodeID(), class).Inc()
	t.onFatal(err)
	return nil
}
