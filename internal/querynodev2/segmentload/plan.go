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

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/querynodev2/segmentload/scheduler"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Plan owns the native plan and its pin or private read. Do not copy a Plan.
// Use it serially. Keep the base segment, collection, manifest and any read
// returned by TakeReadState alive through Close.
type Plan struct {
	loader  *Loader
	info    *querypb.SegmentLoadInfo
	native  *segments.NativeLoad
	base    *segments.LocalSegment // Only new bases need PK preparation.
	usage   *loadEstimate
	gpuWait *inflightLoadError
	pk      pkLoadMode
}

// Admit uses the immutable estimate and returns an independently owned handle.
// A failed admission does not consume the plan. The caller releases every
// successful handle before retrying admission or after finishing all load work.
// The bool permits retrying the same plan after a capacity refusal.
func (p *Plan) Admit(ctx context.Context) (scheduler.Admission, bool, error) {
	if p == nil || !p.native.Prepared() {
		return nil, false, merr.WrapErrServiceInternalMsg("cannot admit a closed or consumed physical load")
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if p.usage == nil {
		return nil, false, nil
	}
	estimate := p.native.Estimate()
	// Private buffers are sized at preparation. The shared cap is sampled per admission.
	var sharedGeneration uint64
	if !p.usage.SharedOverhead.IsZero() {
		sharedGeneration = initcore.LoadScratchGeneration()
	}
	privateStale := estimate.ScratchEstimateStale()
	var released scheduler.InflightHint
	if !privateStale && !initcore.LoadScratchChangedSince(sharedGeneration) {
		// Preserve the first attempt's capacity checks. Only skip sampling on GPU retries.
		if p.gpuWait != nil {
			if p.gpuWait.ratio == inflightRatio() && p.loader.pacer.gpuBusy() {
				return nil, true, p.gpuWait
			}
			p.gpuWait = nil
		}
		admission, retry, err := p.loader.admitUsage(ctx, p.info, p.usage)
		if retry && len(p.usage.FieldGpuMemorySize) != 0 {
			var refused *inflightLoadError
			// Cache slot contention alone. Oversized plans must recheck placement.
			if errors.As(err, &refused) && refused.error == errGPULoadBusy {
				p.gpuWait = refused
			}
		}
		privateStale = estimate.ScratchEstimateStale()
		if !privateStale && !initcore.LoadScratchChangedSince(sharedGeneration) {
			return admission, retry, err
		}
		// A change to scratch limits can also invalidate a capacity refusal.
		if err == nil {
			released = admission.Release()
		} else {
			if !errors.IsAny(err, merr.ErrSegmentRequestResourceFailed, merr.ErrServiceMemoryLimitExceeded, merr.ErrServiceDiskLimitExceeded) {
				return nil, retry, err
			}
			var rollback *admissionRollback
			if errors.As(err, &rollback) {
				released = rollback.InflightAfterRollback()
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, false, withRollback(err, released)
	}
	err := merr.Wrap(&scheduler.StaleEstimateError{}, "load scratch limits changed after planning")
	// A shared-only change needs a fresh cap, which the same plan can obtain.
	return nil, !privateStale || initcore.LoadScratchUpdating(), withRollback(err, released)
}

func (p *Plan) TakeReadState(ctx context.Context) (segments.ReadState, error) {
	if p == nil {
		return nil, merr.WrapErrServiceInternalMsg("physical load has no read state available")
	}
	return p.native.TakeReadState(ctx)
}

func (p *Plan) Close() {
	if p != nil {
		p.native.Close()
	}
}
