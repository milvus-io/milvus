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

	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
)

// SetCommitted records the manifest of the vchannel at the open. The writes
// up to its checkpoint are in its tables, so Apply skips them, and Install
// installs the tables. The Index keeps the checkpoint as its
// LastCommittedTimeTick until the next handover. It runs once, at the open,
// before any Apply and before any write of the Index. The manifest version is
// at least 1.
func (idx *Index) SetCommitted(v ManifestView) {
	idx.recoveredMu.Lock()
	view := v
	idx.recovered = &view
	idx.recoveredMu.Unlock()
	idx.lastCommitted.Store(v.CheckpointTimeTick)
	idx.ch.refreshDirty(idx)
}

// Install brings the committed table set of the recovered manifest into the
// engine and marks the Index ready. It removes the files of the sst dir that
// the manifest does not list, reuses the listed files that have the right size
// and downloads the rest. An Index without a recovered manifest only becomes
// ready. The recovery runs it once after the replay; a failure returns and the
// caller retries, so every step is idempotent. It ends with the error of ctx
// when ctx ends, and with an error that wraps engine.ErrClosed when the Index
// closes.
func (idx *Index) Install(ctx context.Context) error {
	ctx, cancel := contextutil.MergeContext(ctx, idx.ctx)
	defer cancel()
	if err := idx.closedOr(nil); err != nil {
		return err
	}
	idx.recoveredMu.Lock()
	view := idx.recovered
	idx.recoveredMu.Unlock()
	if view == nil {
		// Nothing to install, see MarkReady.
		idx.MarkReady(ctx)
		return nil
	}
	if err := idx.sstStore.reconcileDir(ctx, view); err != nil {
		return idx.closedOr(err)
	}
	if err := idx.sstStore.installIfNewer(ctx, idx.eng, *view, nil); err != nil {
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
