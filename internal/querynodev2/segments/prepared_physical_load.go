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

package segments

import (
	"context"
	"time"

	"github.com/milvus-io/milvus/internal/querynodev2/segments/state"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
)

// LoadResources owns one native plan and its pin or private read. Copies
// share ownership and must be used serially. Keep the collection, manifest,
// reuse references and any returned read alive through Close.
type LoadResources struct {
	state *loadState
}

type physicalLoadPhase uint8

const (
	loadPrepared physicalLoadPhase = iota
	loadConsumed                   // Load has started, failed, or its read has already been taken.
	loadReadReady
	loadClosed
)

type loadState struct {
	loader     *segmentLoader
	collection *Collection
	info       *querypb.SegmentLoadInfo
	plan       *segcore.SegmentLoadPlan
	usage      *ResourceUsage
	pk         pkLoadMode
	watermark  uint64
	phase      physicalLoadPhase

	// A sealed load owns a direct pin. A private read owns its own parent pin.
	pinned *LocalSegment
	guard  state.LoadStateLockGuard
	read   *sealedReadState
}

// PreparePhysicalLoad captures the initial plan without reserving resources or
// loading payloads. The caller keeps the prepared metadata used to create
// segment immutable through Close, including during companion PK work.
// Only the production loader supports this asynchronous preparation entry point.
func PreparePhysicalLoad(ctx context.Context, loader Loader, segment Segment, info *querypb.SegmentLoadInfo) (LoadResources, error) {
	nativeLoader, ok := loader.(*segmentLoader)
	if !ok || nativeLoader == nil || info == nil {
		return LoadResources{}, merr.WrapErrServiceInternalMsg("physical load preparation requires a native loader and load info")
	}
	local, ok := segment.(*LocalSegment)
	if !ok || local == nil || local.GetCollection() == nil || local.Type() != SegmentTypeSealed || local.Level() == datapb.SegmentLevel_L0 {
		return LoadResources{}, merr.WrapErrServiceInternalMsg("initial load requires a sealed local data segment")
	}
	collection := local.GetCollection()
	if err := segment.PinIfNotReleased(); err != nil {
		return LoadResources{}, err
	}
	p := &loadState{loader: nativeLoader, info: info, collection: collection, pinned: local}
	resources := LoadResources{state: p}
	var err error
	transferred := false
	defer func() {
		if !transferred {
			resources.Close()
		}
	}()
	p.guard, err = local.StartLoadData()
	if err != nil {
		return LoadResources{}, err
	}
	if p.guard == nil {
		return LoadResources{}, merr.WrapErrServiceInternalMsg("new physical segment is already loaded")
	}
	p.plan, err = segcore.PrepareSegmentLoadPlan(ctx, local.csegment)
	if err != nil {
		return LoadResources{}, err
	}
	schema := collection.Schema()
	p.pk = newBasePKMode(schema)
	p.usage, err = estimatePhysicalLoad(ctx, schema, p.info, p.plan, p.pk, 0)
	if err != nil {
		return LoadResources{}, err
	}
	transferred = true
	return resources, nil
}

// PreparePhysicalRead forks the loaded state before planning its incremental
// work. The caller supplies metadata normalized by PrepareSegmentLoadInfo.
// Only the first L0 read also pays for PK preparation.
func PreparePhysicalRead(ctx context.Context, loader Loader, segment *LocalSegment, reuse ReadState, info *querypb.SegmentLoadInfo, collection *Collection, initialL0 bool) (LoadResources, error) {
	nativeLoader, ok := loader.(*segmentLoader)
	if !ok || nativeLoader == nil || segment == nil || info == nil || collection == nil || segment.Type() != SegmentTypeSealed {
		return LoadResources{}, merr.WrapErrServiceInternalMsg("physical read preparation requires a sealed local segment, collection and native loader")
	}
	read, err := segment.pinReadState(reuse)
	if err != nil {
		return LoadResources{}, err
	}
	p := &loadState{loader: nativeLoader, info: info, collection: collection, read: read}
	resources := LoadResources{state: p}
	transferred := false
	defer func() {
		if !transferred {
			resources.Close()
		}
	}()
	p.plan, err = segcore.PrepareReadStateLoadPlan(ctx, read.native, &segcore.ReopenRequest{
		LoadInfo: info, Collection: collection.GetCCollection(),
		LoadFields: collection.loadFields.Collect(), FieldHints: collection.fieldHints,
	})
	if err != nil {
		return LoadResources{}, err
	}
	p.watermark = deltaWatermark(segment, info)
	if initialL0 {
		p.pk = newBasePKMode(collection.Schema())
	}
	p.usage, err = estimatePhysicalLoad(ctx, collection.Schema(), info, p.plan, p.pk, explicitDeltaWatermark(segment, info, p.watermark))
	if err != nil {
		return LoadResources{}, err
	}
	transferred = true
	return resources, nil
}

// LazyPK reports the PK strategy used in the load estimate.
func (r LoadResources) LazyPK() bool { return r.state != nil && r.state.pk == lazyPK }

// TryReserve uses the immutable estimate and returns an independently owned handle.
// A failed admission does not consume the plan. The caller releases every
// successful handle before retrying admission or after finishing all load work.
// The bool permits retrying the same plan after a capacity refusal.
func (r LoadResources) TryReserve(ctx context.Context) (LoadResourceReservation, bool, error) {
	p := r.state
	if p == nil || p.phase != loadPrepared {
		return nil, false, merr.WrapErrServiceInternalMsg("cannot admit a closed or consumed physical load")
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if p.usage == nil {
		return nil, false, nil
	}
	return p.loader.admitUsage(ctx, p.info, p.usage)
}

// Load runs once on the caller's LoadPool worker. The caller joins companion
// PK work and finalizes a new segment before taking the read.
func (r LoadResources) Load(ctx context.Context) error {
	p := r.state
	if p == nil || p.phase != loadPrepared {
		return merr.WrapErrServiceInternalMsg("physical load has already executed or closed")
	}
	p.phase = loadConsumed
	if err := ctx.Err(); err != nil {
		return err
	}
	var err error
	if p.pinned != nil {
		err = p.loadSegment(ctx)
	} else {
		err = p.loadRead(ctx)
	}
	if err == nil {
		p.phase = loadReadReady
	}
	return err
}

func (p *loadState) loadSegment(ctx context.Context) error {
	timing := PhysicalLoadTimingFromContext(ctx)
	started := time.Now()
	err := p.loader.loadSealedSegmentWithExecutor(ctx, p.info, p.pinned, p.plan, executeLoadTask)
	if err != nil {
		p.pinned.ReleaseSegmentData()
	} else {
		recordLoadedSegmentSize(p.pinned)
	}
	p.guard.Done(err)
	p.guard = nil
	if err == nil {
		err = p.pinned.ValidateQueryViewFields(p.collection)
	}
	duration := time.Since(started)
	preparedPhysicalSegmentStage.Observe(duration, stage.Outcome(err))
	if timing != nil {
		timing.LoadSegment = duration
	}
	if err != nil {
		return err
	}
	started = time.Now()
	err = p.loadDeltas(ctx, p.pinned)
	duration = time.Since(started)
	preparedPhysicalDeltaStage.Observe(duration, stage.Outcome(err))
	if timing != nil {
		timing.DeltaLogs = duration
	}
	return err
}

func (p *loadState) loadRead(ctx context.Context) error {
	if err := p.loadDeltas(ctx, p.read.parent); err != nil {
		return err
	}
	if err := p.plan.Execute(ctx); err != nil {
		return err
	}
	return p.read.validateLoad(ctx, p.info, p.collection)
}

// TakeReadState transfers the validated private read or pins the first read
// of a finalized sealed segment. Only one attempt is allowed after Load succeeds.
func (r LoadResources) TakeReadState(ctx context.Context) (ReadState, error) {
	p := r.state
	if p == nil || p.phase != loadReadReady {
		return nil, merr.WrapErrServiceInternalMsg("physical load has no read state available")
	}
	p.phase = loadConsumed
	if p.pinned != nil {
		return p.pinned.PinInitialReadState(ctx, p.info, p.collection)
	}
	read := p.read
	p.read = nil
	return read, nil
}

func (p *loadState) loadDeltas(ctx context.Context, segment *LocalSegment) error {
	return p.loader.loadDeltalogsWithApply(ctx, segment, p.info, p.watermark, func(ctx context.Context, data *storage.DeltaData) error {
		return segment.loadDeltaData(ctx, data, executeLoadTask)
	})
}

// Close releases the native plan before the direct pin or untaken read.
// The caller owns the segment and releases the reservation after cleanup.
func (r LoadResources) Close() {
	p := r.state
	if p == nil || p.phase == loadClosed {
		return
	}
	p.phase = loadClosed
	if p.plan != nil {
		p.plan.Close()
	}
	if p.guard != nil {
		p.guard.Done(context.Canceled)
		p.guard = nil
	}
	if p.pinned != nil {
		p.pinned.Unpin()
	}
	if p.read != nil {
		p.read.ReleaseReadState()
		p.read = nil
	}
}

var (
	preparedPhysicalSegmentStage = stage.New("queryNode", "physical_load", "execute_segment")
	preparedPhysicalDeltaStage   = stage.New("queryNode", "physical_load", "delta")
)
