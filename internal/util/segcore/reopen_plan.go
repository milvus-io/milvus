package segcore

/*
#cgo pkg-config: milvus_core

#include "segcore/segment_c.h"
*/
import "C"

import (
	"context"
	"encoding/json"
	"runtime"
	"unsafe"

	"github.com/milvus-io/milvus/internal/util/cgo"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// ReopenPlanner is available on local native segments. The source blob size
// survives compaction of the Go load info and a live switch from full.
type ReopenPlanner interface {
	ReopenSourceBytes() uint64
	PlanReopen(context.Context, *ReopenRequest) (*ReopenPlan, error)
}

func (s *cSegmentImpl) ReopenSourceBytes() uint64 {
	return s.loadInfoBytes.Load()
}

// ReopenPlan owns the native diff, but borrows the pinned sealed segment.
// The batch owner calls Release after Execute or if admission fails.
type ReopenPlan struct {
	segment     *cSegmentImpl
	targetBytes uint64
	handle      C.CReopenPlan
	Actions     loadresource.ReopenActions
}

// PlanReopen freezes the exact target for admission without publishing it.
func (s *cSegmentImpl) PlanReopen(ctx context.Context, req *ReopenRequest) (*ReopenPlan, error) {
	load, schema, err := marshalReopen(req)
	if err != nil {
		return nil, err
	}
	trace := ParseCTraceContext(ctx)
	defer runtime.KeepAlive(trace)
	future := cgo.Async(ctx, func() cgo.CFuturePtr {
		return (cgo.CFuturePtr)(C.AsyncPlanSealedSegmentReopen(
			trace.ctx, s.ptr,
			(*C.uint8_t)(unsafe.Pointer(&load[0])), C.int64_t(len(load)),
			unsafe.Pointer(&schema[0]), C.int64_t(len(schema)), C.uint64_t(req.SchemaVersion), C.uint64_t(req.InitialSchemaVersion)))
	}, cgo.WithName("segment-plan-reopen"))
	defer future.Release()
	raw, err := future.BlockAndLeakyGet()
	if err != nil {
		return nil, err
	}
	plan := &ReopenPlan{segment: s, targetBytes: uint64(len(load)), handle: C.CReopenPlan(raw)}
	if err := json.Unmarshal([]byte(C.GoString(C.ReopenPlanActions(plan.handle))), &plan.Actions); err != nil {
		plan.Release()
		return nil, merr.Wrap(err, "decode native reopen actions")
	}
	return plan, nil
}

// Execute consumes the diff once. A concurrent publish invalidates the budget.
func (plan *ReopenPlan) Execute(ctx context.Context) error {
	future := cgo.Async(ctx, func() cgo.CFuturePtr {
		return (cgo.CFuturePtr)(C.AsyncExecuteReopenPlan(plan.segment.ptr, plan.handle))
	}, cgo.WithName("segment-execute-reopen"))
	defer future.Release()
	if _, err := future.BlockAndLeakyGet(); err != nil {
		return err
	}
	if !bool(C.ReopenPlanExecuted(plan.handle)) {
		return merr.WrapErrServiceNotReadyMsg("segment %d reopen baseline changed", plan.segment.ID())
	}
	plan.segment.loadInfoBytes.Store(plan.targetBytes)
	return nil
}

func (plan *ReopenPlan) Release() {
	C.DeleteReopenPlan(plan.handle)
}
