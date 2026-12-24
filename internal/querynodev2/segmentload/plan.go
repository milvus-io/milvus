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
	// Preserve the first attempt's capacity checks. Only skip sampling on GPU retries.
	// An enforced window can turn a GPU waiter into an oversized plan at the same ratio.
	cacheGPU := len(p.usage.FieldGpuMemorySize) != 0 && (inflightRatio() == 0 || dynamicInflightMode() != "enforce")
	if p.gpuWait != nil {
		if cacheGPU && p.gpuWait.ratio == inflightRatio() && p.loader.pacer.gpuBusy() {
			return nil, true, p.gpuWait
		}
		p.gpuWait = nil
	}
	admission, retry, err := p.loader.admitUsage(ctx, p.info, p.usage)
	if retry && cacheGPU {
		var refused *inflightLoadError
		// Cache slot contention alone. Oversized plans must recheck placement.
		if errors.As(err, &refused) && refused.error == errGPULoadBusy {
			p.gpuWait = refused
		}
	}
	return admission, retry, err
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
