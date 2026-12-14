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
	"time"
	"unsafe"

	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/cgo"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Both futures are joined before returning, including on cancellation. A
// rejected plan never reaches native execution. No mutex crosses the callback.
func (s *cSegmentImpl) reopenWithPlan(ctx context.Context, req *ReopenRequest, blob []byte, manifest *packed.LoadManifest) error {
	trace := ParseCTraceContext(ctx)
	defer runtime.KeepAlive(trace)
	planCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	planning := cgo.Async(planCtx, func() cgo.CFuturePtr {
		return (cgo.CFuturePtr)(C.AsyncPlanSealedSegmentReopen(
			trace.ctx, s.ptr, req.Collection.rawPointer(), (*C.uint8_t)(unsafe.Pointer(&blob[0])), C.int64_t(len(blob)),
			(*C.int64_t)(unsafe.Pointer(unsafe.SliceData(req.LoadFields))), C.int64_t(len(req.LoadFields)), manifest.Native()))
	}, cgo.WithName("segment-plan-reopen"))
	defer planning.Release()
	raw, err := planning.BlockAndLeakyGet()
	if err != nil {
		return err
	}
	plan := C.CReopenPlan(raw)
	defer C.DeleteReopenPlan(plan)
	if err := planCtx.Err(); err != nil {
		return err
	}
	var actions loadresource.ReopenActions
	if err := json.Unmarshal([]byte(C.GoString(C.ReopenPlanActions(plan))), &actions); err != nil {
		return merr.Wrap(err, "decode native reopen actions")
	}
	if err := req.Admit(actions); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	execution := cgo.Async(ctx, func() cgo.CFuturePtr {
		return (cgo.CFuturePtr)(C.AsyncExecuteReopenPlan(s.ptr, plan))
	}, cgo.WithName("segment-execute-reopen"))
	defer execution.Release()
	if _, err := execution.BlockAndLeakyGet(); err != nil {
		return err
	}
	if !bool(C.ReopenPlanExecuted(plan)) {
		return merr.WrapErrServiceNotReadyMsg("segment %d reopen baseline changed", s.id)
	}
	return nil
}
