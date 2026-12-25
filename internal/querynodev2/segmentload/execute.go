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

package segmentload

import (
	"context"
	"sync"
	"time"

	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
)

var physicalPKStage = stage.New("queryNode", "physical_load", "pk")

func (p *Plan) executeNative(ctx context.Context) error {
	return p.native.Execute(ctx, p.loader.cm, func(ctx context.Context, segment *segments.LocalSegment) error {
		if p.base == nil {
			// Reopen shares the base's deletes and its live transform registration.
			return nil
		}
		var watermark uint64
		if p.info.GetLevel() == datapb.SegmentLevel_L0 && len(p.info.GetDeltalogs()) > 0 {
			watermark = segment.LastDeltaTimestamp()
		}
		return p.loader.loadDeltalogs(ctx, segment, p.info, watermark)
	})
}

// Execute runs the prepared work once and joins all PK work before returning.
func (p *Plan) Execute(ctx context.Context) error {
	if p == nil || !p.native.Prepared() {
		return merr.WrapErrServiceInternalMsg("physical load has already executed or closed")
	}
	if p.base == nil || ctx.Err() != nil {
		return p.executeNative(ctx)
	}
	l0 := p.info.GetLevel() == datapb.SegmentLevel_L0
	parallelPK := !l0 && p.pk.readsStats()
	if !parallelPK && p.pk != skipPK {
		if err := p.executePK(ctx); err != nil {
			// Native execution did not start, so consume the failed plan here.
			p.native.Close()
			return err
		}
		if l0 {
			return p.executeNative(ctx)
		}
	}

	loadCtx := ctx
	var pk sync.WaitGroup
	var cancel context.CancelCauseFunc
	if parallelPK {
		loadCtx, cancel = context.WithCancelCause(ctx)
		defer cancel(nil)
		pk.Go(func() {
			if err := p.executePK(loadCtx); err != nil {
				cancel(err)
			}
		})
	}
	// Native execution (including direct delta CGo) stays on the LoadPool's
	// locked OS thread. Only PK stats reads need a companion goroutine.
	nativeErr := func() (err error) {
		defer recoverPhysicalCompanion(loadCtx, "segment", &err)
		return p.executeNative(loadCtx)
	}()
	if nativeErr != nil && cancel != nil {
		cancel(nativeErr)
	}
	// Cancellation carries the first failure, rather than whichever sibling
	// happens to return first after seeing context.Canceled.
	pk.Wait()
	if err := context.Cause(loadCtx); err != nil {
		// A successful native read must not escape after cancellation.
		p.native.Close()
		return err
	}
	return nativeErr
}

func (p *Plan) executePK(ctx context.Context) (err error) {
	started := time.Now()
	defer func() { physicalPKStage.Observe(time.Since(started), stage.Outcome(err)) }()
	defer recoverPhysicalCompanion(ctx, "PK", &err)
	return p.loadPKCandidate(ctx)
}

// The scheduler cannot recover a panic in the PK goroutine.
// Convert their panics to errors so the sibling is canceled and joined before
// the scheduler closes the prepared plan and releases its reservation.
func recoverPhysicalCompanion(ctx context.Context, phase string, err *error) {
	if value := recover(); value != nil {
		*err = merr.WrapErrServiceInternalMsg("query view %s preparation panicked: %v", phase, value)
		mlog.Error(ctx, "query view physical load companion panicked", mlog.String("phase", phase), mlog.Err(*err))
	}
}
