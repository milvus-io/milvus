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
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Update the generation and active count together. Never hold the lock
// across native execution, cancellation handling or evidence I/O.
var rr19Execution struct {
	mu        sync.Mutex
	active    int
	starts    uint64
	lastTrace string
}

// Count every instrumented native call, even when it starts before the gate
// is armed. NQ selects evidence, not which calls can invalidate exclusivity.
func beginNative(ctx context.Context) func() (bool, string) {
	tid := rrcontrol.Trace(ctx)
	rr19Execution.mu.Lock()
	rr19Execution.starts++
	rr19Execution.lastTrace = tid
	rr19Execution.active++
	generation := rr19Execution.starts
	alone := rr19Execution.active == 1
	rr19Execution.mu.Unlock()
	return func() (bool, string) {
		rr19Execution.mu.Lock()
		defer rr19Execution.mu.Unlock()
		rr19Execution.active--
		// Attribute a single overlapping start only when no call was already
		// active. Multiple starts must never be attributed to one control.
		if alone && rr19Execution.starts == generation+1 {
			return false, rr19Execution.lastTrace
		}
		return alone && rr19Execution.starts == generation, ""
	}
}

func trackNative(ctx context.Context) func(error) {
	end := beginNative(ctx)
	return func(error) { end() }
}

// Finish all arm-file I/O before starting the native accounting window.
func publishNativeArm(path string, nq, expires int64) error {
	f, err := os.CreateTemp(filepath.Dir(path), "native-arm-*.tmp")
	if err != nil {
		return err
	}
	defer func() {
		if err := os.Remove(f.Name()); err != nil && !os.IsNotExist(err) {
			mlog.Warn(context.TODO(), "failed to remove native arm temporary file", mlog.String("checkpoint", path), mlog.Err(err))
		}
	}()
	_, writeErr := fmt.Fprintf(f, "%d %d hybrid\n", nq, expires)
	closeErr := f.Close()
	if writeErr != nil {
		return writeErr
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Link(f.Name(), path)
}

type hybridNativeKey struct{}

type hybridNativeCheckpoint struct {
	unary  bool
	source string
}

// WithHybridNativeCheckpoint snapshots admission before scheduling. A marker
// installed later must not turn an already merged scan into a checkpoint.
func WithHybridNativeCheckpoint(ctx context.Context, unary bool) context.Context {
	gate := hybridNativeCheckpoint{unary: unary}
	sc := trace.SpanContextFromContext(ctx)
	if sc.IsValid() && os.Getenv("RR_NATIVE_COMPUTE_CHECKPOINT") == "1" {
		path := "/tmp/milvus-rr19/hybrid/native-" + sc.TraceID().String() + ".armed"
		// Keep inspection failures isolated too. Link reports them at execution.
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			gate.source = path
		}
	}
	return context.WithValue(ctx, hybridNativeKey{}, gate)
}

// HybridNativeCheckpointArmed identifies scans that require their own context.
func HybridNativeCheckpointArmed(ctx context.Context) bool {
	gate, _ := ctx.Value(hybridNativeKey{}).(hybridNativeCheckpoint)
	return gate.source != ""
}

func trackHybridNative(ctx context.Context, seg int64, gate hybridNativeCheckpoint) (context.Context, func(error), error) {
	sc := trace.SpanContextFromContext(ctx)
	if gate.source == "" || !sc.IsValid() {
		return ctx, trackNative(ctx), nil
	}
	nativeCtx := ctx
	var child trace.Span
	// Unary sub-searches share the RPC span, even on the same segment.
	// Streams already have distinct RPC spans used by the trace audit.
	if gate.unary {
		parent := sc
		nativeCtx, child = otel.Tracer("milvus/rrcontrol").Start(ctx, "Unary HybridSearch native search")
		sc = child.SpanContext()
		if !sc.IsValid() || sc.TraceID() != parent.TraceID() || sc.SpanID() == parent.SpanID() {
			child.End()
			return ctx, nil, merr.WrapErrServiceInternalMsg("unary hybrid checkpoint requires a distinct child span")
		}
	}
	path := fmt.Sprintf("/tmp/milvus-rr19/native-%s-%s-%d.armed", sc.TraceID(), sc.SpanID(), seg)
	if err := os.Link(gate.source, path); err != nil {
		if child != nil {
			child.End()
		}
		if os.IsNotExist(err) {
			return ctx, trackNative(ctx), nil
		}
		return ctx, nil, merr.WrapErrServiceInternalErr(err, "arm hybrid native checkpoint")
	}
	finish := trackNative(nativeCtx)
	return nativeCtx, func(err error) {
		finish(err)
		if child != nil {
			child.End()
		}
		if e := os.Remove(path); e != nil && !os.IsNotExist(e) {
			mlog.Warn(ctx, "failed to remove hybrid checkpoint", mlog.Err(e))
		}
	}, nil
}

// instrumentNative brackets the real native call; the finish callback must run
// immediately on return, before error translation, reduction, or serialization.
func instrumentNative(ctx context.Context, col, seg, nq int64, state string, filterOnly bool) (context.Context, func(error), error) {
	if gate, hybrid := ctx.Value(hybridNativeKey{}).(hybridNativeCheckpoint); hybrid {
		return trackHybridNative(ctx, seg, gate)
	}
	c, ok := rrcontrol.Match("t14", col)
	if !ok || c.NQ != nq {
		return ctx, trackNative(ctx), nil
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
		if err := publishNativeArm(nativeArm, nq, c.Expires); err != nil {
			return ctx, nil, merr.WrapErrServiceInternalErr(err, "T14 native checkpoint arm file")
		}
		armed = true
	}

	event := map[string]any{"collection_id": col, "segment_id": seg, "segment_type": state, "filter_only": filterOnly, "trace_id": tid, "task_id": task, "stage": c.Stage, "node_id": paramtable.GetNodeID(), "clock_id": rrcontrol.Clock(), "started_at": rrcontrol.Stamp(), "business_wait": false, "wait_kind": "injected_checkpoint", "exclusive_execution": false}
	if c.Stage == "observe" {
		event["span_id"] = trace.SpanFromContext(ctx).SpanContext().SpanID().String()
		event["wait_kind"] = "none"
		if err := rrcontrol.Event("t14-start", event); err != nil {
			return ctx, nil, err
		}
		return ctx, trackNative(ctx), nil
	}
	if c.Stage == "waiting" {
		if err := rrcontrol.Event("t14-start", event); err != nil {
			return ctx, nil, err
		}
		waitErr := rrcontrol.Wait(ctx, "t14.release")
		var releasedAt, canceledAt any
		waitCanceled := isCallerCancellation(waitErr)
		if waitErr == nil {
			releasedAt = rrcontrol.Stamp()
		} else if waitCanceled {
			canceledAt = rrcontrol.Stamp()
		}
		var end func() (bool, string)
		finish := func(err error) {
			exit := rrcontrol.Stamp()
			canceled := waitCanceled || (waitErr == nil && nativeCanceled(ctx, err))
			if canceled && canceledAt == nil {
				canceledAt = exit
			}
			if end != nil {
				end()
			}
			rrcontrol.LogEvent("t14-exit", map[string]any{
				"trace_id": tid, "task_id": task, "node_id": paramtable.GetNodeID(), "clock_id": rrcontrol.Clock(),
				"cancel_arrived_at": canceledAt, "exited_at": exit, "canceled": canceled,
				"wait_ended_by_cancel": waitCanceled, "manual_release_at": releasedAt, "completed_normally": err == nil,
				"started_followup": false, "exclusive_execution": false,
			})
		}
		if waitErr != nil {
			finish(waitErr)
			return ctx, nil, waitErr
		}
		end = beginNative(ctx)
		return ctx, finish, nil
	}
	cleanup := func() {
		if nativeArm != "" {
			defer child.End()
			if err := os.Remove(nativeArm); err != nil && !os.IsNotExist(err) {
				mlog.Warn(ctx, "failed to remove T14 native checkpoint", mlog.String("task_id", task), mlog.Err(err))
			}
		}
	}
	// The start record is a snapshot. A failed publication must not count
	// as a native call or invalidate another request's exclusivity.
	rr19Execution.mu.Lock()
	event["exclusive_execution"] = rr19Execution.active == 0
	rr19Execution.mu.Unlock()
	if err := rrcontrol.Event("t14-start", event); err != nil {
		cleanup()
		return ctx, nil, err
	}
	stopped := make(chan struct{})
	joined := make(chan struct{})
	var observedAt float64
	go func() {
		defer close(joined)
		select {
		case <-ctx.Done():
		case <-stopped:
			return
		}
		if isCallerCancellation(context.Cause(ctx)) {
			observedAt = rrcontrol.Stamp()
		}
	}()
	end := beginNative(ctx)
	return ctx, func(err error) {
		// Freeze the result before accounting, watcher join or filesystem I/O.
		exit := rrcontrol.Stamp()
		canceled := nativeCanceled(ctx, err)
		exclusive, overlap := end()
		close(stopped)
		<-joined
		cleanup()
		var canceledAt any
		// Equal clock readings cannot order a late watcher against return.
		// Only a confirmed native cancellation may use exit as its bound.
		if observedAt > 0 && observedAt < exit {
			canceledAt = observedAt
		} else if canceled {
			// A native cancellation proves arrival by return even if the
			// watcher has not run yet. Use return as its upper bound.
			canceledAt = exit
		}
		rrcontrol.LogEvent("t14-exit", map[string]any{
			"trace_id": tid, "task_id": task, "node_id": paramtable.GetNodeID(), "clock_id": rrcontrol.Clock(),
			"cancel_arrived_at": canceledAt, "exited_at": exit, "canceled": canceled,
			"wait_ended_by_cancel": false, "manual_release_at": nil, "completed_normally": err == nil,
			"started_followup": false, "exclusive_execution": exclusive, "overlap_trace": overlap,
		})
	}, nil
}

// A scheduler shutdown also sets ctx.Err() to context.Canceled.
func isCallerCancellation(cause error) bool {
	return errors.Is(cause, context.Canceled)
}

func nativeCanceled(ctx context.Context, err error) bool {
	return isCallerCancellation(context.Cause(ctx)) && errors.Is(err, merr.ErrSegcoreFollyCancel)
}
