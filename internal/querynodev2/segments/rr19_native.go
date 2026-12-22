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
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/cockroachdb/errors"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	"github.com/milvus-io/milvus/internal/util/rrcontrol"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Update the generation and active count together. Never hold the lock
// across native execution, cancellation handling or evidence I/O.
var rr19Execution struct {
	mu     sync.Mutex
	active int
	starts uint64
}

// instrumentNative brackets the real native call; the finish callback must run
// immediately on return, before error translation, reduction, or serialization.
func instrumentNative(ctx context.Context, col, seg, nq int64, state string, filterOnly bool) (context.Context, func(error), error) {
	c, ok := rrcontrol.Match("t14", col)
	if !ok || c.NQ != nq {
		return ctx, func(error) {}, nil
	}
	tid := rrcontrol.Trace(ctx)
	if tid == "00000000000000000000000000000000" {
		return ctx, nil, merr.WrapErrServiceInternalMsg("T14 checkpoint requires a valid trace")
	}
	var nativeArm string
	var child trace.Span
	task := fmt.Sprintf("%s-%d", tid, seg)
	if c.Stage == "compute_log" || c.Stage == "computing" {
		if os.Getenv("RR_NATIVE_COMPUTE_CHECKPOINT") != "1" {
			return ctx, nil, merr.WrapErrServiceInternalMsg("T14 native batch checkpoint not enabled in image")
		}
		parent := trace.SpanContextFromContext(ctx)
		ctx, child = otel.Tracer("milvus/rrcontrol").Start(ctx, "T14 native search")
		armed := false
		defer func() {
			if !armed {
				child.End()
			}
		}()
		span := child.SpanContext().SpanID()
		if !span.IsValid() || span == parent.SpanID() {
			return ctx, nil, merr.WrapErrServiceInternalMsg("T14 checkpoint requires a valid branch span")
		}
		task = fmt.Sprintf("%s-%s-%d", tid, span.String(), seg)
		nativeArm = "/tmp/milvus-rr19/native-" + task + ".armed"
		f, err := os.CreateTemp(filepath.Dir(nativeArm), "native-arm-*.tmp")
		if err != nil {
			return ctx, nil, merr.WrapErrServiceInternalErr(err, "T14 native checkpoint arm file")
		}
		tmp := f.Name()
		defer os.Remove(tmp)
		if _, err = fmt.Fprintf(f, "%d %d hybrid\n", nq, c.Expires); err != nil {
			f.Close()
			return ctx, nil, merr.WrapErrServiceInternalErr(err, "T14 native checkpoint arm file")
		}
		if err = f.Close(); err == nil {
			err = os.Link(tmp, nativeArm)
		}
		if err != nil {
			return ctx, nil, merr.WrapErrServiceInternalErr(err, "T14 native checkpoint arm file")
		}
		armed = true
	}

	event := map[string]any{"collection_id": col, "segment_id": seg, "segment_type": state, "filter_only": filterOnly, "trace_id": tid, "task_id": task, "stage": c.Stage, "node_id": paramtable.GetNodeID(), "clock_id": rrcontrol.Clock(), "started_at": rrcontrol.Stamp(), "business_wait": false, "wait_kind": "injected_checkpoint", "exclusive_execution": false}
	if c.Stage == "observe" {
		event["span_id"] = trace.SpanFromContext(ctx).SpanContext().SpanID().String()
		event["wait_kind"] = "none"
		rrcontrol.Event("t14-start", event)
		return ctx, func(error) {}, nil
	}
	if c.Stage == "waiting" {
		rrcontrol.Event("t14-start", event)
		waitErr := rrcontrol.Wait(ctx, "t14.release")
		var releasedAt, canceledAt any
		waitCanceled := isCallerCancellation(waitErr)
		if waitErr == nil {
			releasedAt = rrcontrol.Stamp()
		} else if waitCanceled {
			canceledAt = rrcontrol.Stamp()
		}
		finish := func(err error) {
			canceled := waitCanceled || (waitErr == nil && nativeCanceled(ctx, err))
			if canceled && canceledAt == nil {
				canceledAt = rrcontrol.Stamp()
			}
			rrcontrol.Event("t14-exit", map[string]any{
				"trace_id": tid, "task_id": task, "node_id": paramtable.GetNodeID(), "clock_id": rrcontrol.Clock(),
				"cancel_arrived_at": canceledAt, "exited_at": rrcontrol.Stamp(), "canceled": canceled,
				"wait_ended_by_cancel": waitCanceled, "manual_release_at": releasedAt, "completed_normally": err == nil,
				"started_followup": false, "exclusive_execution": false,
			})
		}
		if waitErr != nil {
			finish(waitErr)
			return ctx, nil, waitErr
		}
		return ctx, finish, nil
	}
	rr19Execution.mu.Lock()
	rr19Execution.starts++
	rr19Execution.active++
	generation := rr19Execution.starts
	aloneAtStart := rr19Execution.active == 1
	rr19Execution.mu.Unlock()
	event["exclusive_execution"] = aloneAtStart
	rrcontrol.Event("t14-start", event)
	stopped := make(chan struct{})
	joined := make(chan struct{})
	var canceledAt any
	go func() {
		defer close(joined)
		select {
		case <-ctx.Done():
		case <-stopped:
		}
		if isCallerCancellation(context.Cause(ctx)) {
			canceledAt = rrcontrol.Stamp()
		}
	}()
	return ctx, func(err error) {
		if nativeArm != "" {
			defer child.End()
			defer os.Remove(nativeArm)
		}

		rr19Execution.mu.Lock()
		rr19Execution.active--
		exclusive := aloneAtStart && rr19Execution.starts == generation
		rr19Execution.mu.Unlock()
		close(stopped)
		<-joined
		exit := rrcontrol.Stamp()
		rrcontrol.Event("t14-exit", map[string]any{"trace_id": tid, "task_id": task, "node_id": paramtable.GetNodeID(), "clock_id": rrcontrol.Clock(), "cancel_arrived_at": canceledAt, "exited_at": exit, "canceled": nativeCanceled(ctx, err), "wait_ended_by_cancel": false, "manual_release_at": nil, "completed_normally": err == nil, "started_followup": false, "exclusive_execution": exclusive})
	}, nil
}

// A scheduler shutdown also sets ctx.Err() to context.Canceled.
func isCallerCancellation(cause error) bool {
	return errors.Is(cause, context.Canceled)
}

func nativeCanceled(ctx context.Context, err error) bool {
	return isCallerCancellation(context.Cause(ctx)) && errors.Is(err, merr.ErrSegcoreFollyCancel)
}
