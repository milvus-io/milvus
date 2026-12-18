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

// PreparedPhysicalLoad owns the plan and a pin for an unpublished sealed segment.
// The caller keeps the collection and manifest alive, joins companion PK work,
// and finalizes or destroys the segment. Close must precede segment destruction;
// admission is released only after execution and failure cleanup have finished.
// Its methods must not run concurrently, and Execute is single-use.
type PreparedPhysicalLoad struct {
	preparedLoad
	segment    *LocalSegment
	collection *Collection
}

// PreparedPhysicalRead owns a private successor until TakeReadState transfers the
// successful ReadState to its caller. Collection, manifest and reuse references
// remain owned by the caller through Close. A returned ReadState must also stay
// alive through Close. Methods are not concurrent-safe.
type PreparedPhysicalRead struct {
	preparedLoad
	segment    *LocalSegment
	collection *Collection
}

type preparedLoad struct{ *physicalLoadState }

type physicalLoadPhase uint8

const (
	loadPrepared physicalLoadPhase = iota
	loadConsumed                   // Execution started. Only a successful load makes a read available.
	loadReadReady
	loadClosed
)

type physicalLoadState struct {
	guard     state.LoadStateLockGuard
	read      *sealedReadState
	loader    *segmentLoader
	info      *querypb.SegmentLoadInfo
	plan      *segcore.SegmentLoadPlan
	usage     *ResourceUsage
	pk        pkLoadMode
	watermark uint64
	phase     physicalLoadPhase
}

// PreparePhysicalLoad captures the initial plan without reserving resources or
// loading payloads. The caller keeps the prepared metadata used to create
// segment immutable through Close, including during companion PK work.
// Only the production loader supports this asynchronous preparation entry point.
func PreparePhysicalLoad(ctx context.Context, loader Loader, segment Segment, info *querypb.SegmentLoadInfo) (_ *PreparedPhysicalLoad, err error) {
	nativeLoader, ok := loader.(*segmentLoader)
	if !ok || nativeLoader == nil || info == nil {
		return nil, merr.WrapErrServiceInternalMsg("physical load preparation requires a native loader and load info")
	}
	local, ok := segment.(*LocalSegment)
	if !ok || local == nil || local.GetCollection() == nil || local.Type() != SegmentTypeSealed || local.Level() == datapb.SegmentLevel_L0 {
		return nil, merr.WrapErrServiceInternalMsg("initial load requires a sealed local data segment")
	}
	collection := local.GetCollection()
	if err := segment.PinIfNotReleased(); err != nil {
		return nil, err
	}
	p := &PreparedPhysicalLoad{
		preparedLoad: preparedLoad{&physicalLoadState{loader: nativeLoader}},
		segment:      local, collection: collection,
	}
	transferred := false
	defer func() {
		if !transferred {
			p.Close()
		}
	}()
	p.info = info
	p.guard, err = local.StartLoadData()
	if err != nil {
		return nil, err
	}
	if p.guard == nil {
		return nil, merr.WrapErrServiceInternalMsg("new physical segment is already loaded")
	}
	p.plan, err = segcore.PrepareSegmentLoadPlan(ctx, local.csegment)
	if err != nil {
		return nil, err
	}
	schema := collection.Schema()
	p.pk = newBasePKMode(schema)
	p.usage, err = estimatePhysicalLoad(ctx, schema, p.info, p.plan, p.pk, 0)
	if err != nil {
		return nil, err
	}
	transferred = true
	return p, nil
}

// PreparePhysicalRead forks the loaded state before planning its incremental
// work. The caller supplies metadata normalized by PrepareSegmentLoadInfo.
// Only the first L0 read also pays for PK preparation.
func PreparePhysicalRead(ctx context.Context, loader Loader, segment *LocalSegment, reuse ReadState, info *querypb.SegmentLoadInfo, collection *Collection, initialL0 bool) (_ *PreparedPhysicalRead, err error) {
	nativeLoader, ok := loader.(*segmentLoader)
	if !ok || nativeLoader == nil || segment == nil || info == nil || collection == nil || segment.Type() != SegmentTypeSealed {
		return nil, merr.WrapErrServiceInternalMsg("physical read preparation requires a sealed local segment, collection and native loader")
	}
	read, err := segment.pinReadState(reuse)
	if err != nil {
		return nil, err
	}
	p := &PreparedPhysicalRead{
		preparedLoad: preparedLoad{&physicalLoadState{loader: nativeLoader, info: info, read: read}},
		segment:      segment, collection: collection,
	}
	transferred := false
	defer func() {
		if !transferred {
			p.Close()
		}
	}()
	p.plan, err = segcore.PrepareReadStateLoadPlan(ctx, read.native, &segcore.ReopenRequest{
		LoadInfo: info, Collection: collection.GetCCollection(),
		LoadFields: collection.loadFields.Collect(), FieldHints: collection.fieldHints,
	})
	if err != nil {
		return nil, err
	}
	p.watermark = deltaWatermark(segment, info)
	if initialL0 {
		p.pk = newBasePKMode(collection.Schema())
	}
	p.usage, err = estimatePhysicalLoad(ctx, collection.Schema(), info, p.plan, p.pk, explicitDeltaWatermark(segment, info, p.watermark))
	if err != nil {
		return nil, err
	}
	transferred = true
	return p, nil
}

func (p *preparedLoad) LazyPK() bool { return p.physicalLoadState != nil && p.pk == lazyPK }

// Admit uses the immutable estimate and returns an independently owned handle.
// A failed admission does not consume the plan. The caller releases every
// successful handle before retrying admission or after finishing all load work.
// The bool permits retrying the same plan after a capacity refusal.
func (p *preparedLoad) Admit(ctx context.Context) (LoadResourceReservation, bool, error) {
	if p.physicalLoadState == nil || p.phase != loadPrepared {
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

func (p *preparedLoad) beginExecute(ctx context.Context) error {
	if p.physicalLoadState == nil || p.phase != loadPrepared {
		return merr.WrapErrServiceInternalMsg("physical load has already executed or closed")
	}
	p.phase = loadConsumed
	return ctx.Err()
}

// Execute runs inside the caller's LoadPool slot, including validation and delta
// replay. The caller still joins PK work before FinalizeLoad/DetachPreparingCollection.
func (p *PreparedPhysicalLoad) Execute(ctx context.Context) error {
	if err := p.beginExecute(ctx); err != nil {
		return err
	}
	timing := PhysicalLoadTimingFromContext(ctx)
	started := time.Now()
	err := p.loader.loadSealedSegmentWithExecutor(ctx, p.info, p.segment, p.plan, executeLoadTask)
	if err != nil {
		p.segment.ReleaseSegmentData()
	} else {
		recordLoadedSegmentSize(p.segment)
	}
	p.guard.Done(err)
	p.guard = nil
	if err == nil {
		err = p.segment.ValidateQueryViewFields(p.collection)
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
	err = p.loadDeltas(ctx, p.segment)
	duration = time.Since(started)
	preparedPhysicalDeltaStage.Observe(duration, stage.Outcome(err))
	if timing != nil {
		timing.DeltaLogs = duration
	}
	if err == nil {
		p.phase = loadReadReady
	}
	return err
}

// Execute retains the validated read until the caller finishes finalization.
func (p *PreparedPhysicalRead) Execute(ctx context.Context) error {
	if err := p.beginExecute(ctx); err != nil {
		return err
	}
	if err := p.loadDeltas(ctx, p.segment); err != nil {
		return err
	}
	if err := p.plan.Execute(ctx); err != nil {
		return err
	}
	if err := p.read.validateLoad(ctx, p.info, p.collection); err != nil {
		return err
	}
	p.phase = loadReadReady
	return nil
}

func (p *preparedLoad) beginTakeRead() error {
	if p.physicalLoadState == nil || p.phase != loadReadReady {
		return merr.WrapErrServiceInternalMsg("physical load has no read state available")
	}
	p.phase = loadConsumed
	return nil
}

// TakeReadState pins the first read after the caller finalizes the new segment.
func (p *PreparedPhysicalLoad) TakeReadState(ctx context.Context) (ReadState, error) {
	if err := p.beginTakeRead(); err != nil {
		return nil, err
	}
	return p.segment.PinInitialReadState(ctx, p.info, p.collection)
}

// TakeReadState transfers the private read once. Close releases untaken reads.
func (p *PreparedPhysicalRead) TakeReadState(context.Context) (ReadState, error) {
	if err := p.beginTakeRead(); err != nil {
		return nil, err
	}
	read := p.read
	p.read = nil
	return read, nil
}

func (p *preparedLoad) loadDeltas(ctx context.Context, segment *LocalSegment) error {
	return p.loader.loadDeltalogsWithApply(ctx, segment, p.info, p.watermark, func(ctx context.Context, data *storage.DeltaData) error {
		return segment.loadDeltaData(ctx, data, executeLoadTask)
	})
}

func (p *preparedLoad) close() bool {
	if p.physicalLoadState == nil || p.phase == loadClosed {
		return false
	}
	p.phase = loadClosed
	if p.plan != nil {
		p.plan.Close()
	}
	return true
}

// Close releases the plan and its pin, not the caller-owned physical segment.
func (p *PreparedPhysicalLoad) Close() {
	if p.close() {
		if p.guard != nil {
			p.guard.Done(context.Canceled)
			p.guard = nil
		}
		p.segment.Unpin()
	}
}

// Close destroys an untransferred private state before the caller releases admission.
func (p *PreparedPhysicalRead) Close() {
	if p.close() && p.read != nil {
		p.read.ReleaseReadState()
		p.read = nil
	}
}

var (
	preparedPhysicalSegmentStage = stage.New("queryNode", "physical_load", "execute_segment")
	preparedPhysicalDeltaStage   = stage.New("queryNode", "physical_load", "delta")
)
