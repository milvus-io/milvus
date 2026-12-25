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

package viewquery

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/metadata"

	"github.com/milvus-io/milvus/internal/util/rrcontrol"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	hybridBranchKey = "milvus-rr-hybrid-branch"
	hybridTraceKey  = "milvus-rr-hybrid-trace"
)

var hybridInvocation atomic.Uint64

// WithHybridCheckpointBranch preserves the logical sub-request across retries.
func WithHybridCheckpointBranch(ctx context.Context, index int) context.Context {
	if !rrcontrol.Enabled() {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, hybridTraceKey, rrcontrol.Trace(ctx), hybridBranchKey, strconv.Itoa(index))
}

// Hybrid streams are already split into plain ANN requests at the worker.
func isHybridCheckpointBranch(ctx context.Context) bool {
	traces := metadata.ValueFromIncomingContext(ctx, hybridTraceKey)
	branches := metadata.ValueFromIncomingContext(ctx, hybridBranchKey)
	return len(traces) == 1 && traces[0] == rrcontrol.Trace(ctx) &&
		len(branches) == 1 && branches[0] != ""
}

// Used by the instrumented List/Cancel test build.
func holdRunningRequestHybridStream(ctx context.Context, collectionID int64, plan []byte, shard string) error {
	// Plain ANN streams can share a collection and even a caller-supplied
	// trace with a hybrid request. They must never inspect the hybrid gate.
	traces := metadata.ValueFromIncomingContext(ctx, hybridTraceKey)
	if len(traces) == 0 {
		return nil
	}
	gate := fmt.Sprintf("/tmp/milvus-go-rr-hybrid-%d", collectionID)
	marker, err := os.ReadFile(gate + "/armed")
	if os.IsNotExist(err) {
		return nil
	} else if err != nil {
		return merr.WrapErrServiceInternalErr(err, "inspect hybrid stream checkpoint")
	}

	span := trace.SpanFromContext(ctx).SpanContext()
	if target, scoped := strings.CutPrefix(strings.TrimSpace(string(marker)), "trace_id="); scoped && target != span.TraceID().String() {
		return nil
	}
	if len(traces) != 1 || traces[0] != span.TraceID().String() || !span.IsValid() {
		return merr.WrapErrServiceInternalMsg("invalid HybridSearch checkpoint trace")
	}
	branches := metadata.ValueFromIncomingContext(ctx, hybridBranchKey)
	if len(branches) != 1 || branches[0] == "" {
		return merr.WrapErrServiceInternalMsg("expected one HybridSearch checkpoint branch")
	}
	taskID := fmt.Sprintf("%x-%s-%d", sha256.Sum256(plan), span.SpanID(), hybridInvocation.Add(1))
	write := func(event string, canceled bool) error {
		data, err := json.Marshal(map[string]any{
			"branch_id": branches[0], "shard": shard, "span_id": span.SpanID().String(), "event": event, "trace": span.TraceID().String(), "task_id": taskID, "canceled": canceled,
		})
		if err != nil {
			return merr.WrapErrServiceInternalErr(err, "encode hybrid stream evidence")
		}
		f, err := os.OpenFile(gate+"/events", os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
		if err != nil {
			return merr.WrapErrServiceInternalErr(err, "open hybrid stream evidence")
		}
		_, writeErr := f.Write(append(data, '\n'))
		closeErr := f.Close()
		if writeErr != nil {
			return merr.WrapErrServiceInternalErr(writeErr, "write hybrid stream evidence")
		}
		if closeErr != nil {
			return merr.WrapErrServiceInternalErr(closeErr, "close hybrid stream evidence")
		}
		return nil
	}
	if err := write("start", false); err != nil {
		return err
	}
	timer := time.NewTimer(40 * time.Second)
	defer timer.Stop()
	var cause error
	select {
	case <-ctx.Done():
		cause = context.Cause(ctx)
	case <-timer.C:
		cause = context.DeadlineExceeded
	}
	if err := write("exit", cause == context.Canceled); err != nil {
		mlog.Warn(ctx, "failed to publish hybrid stream exit", mlog.String("event", "exit"),
			mlog.String("task_id", taskID), mlog.String("trace", span.TraceID().String()), mlog.Err(err))
	}
	return cause
}
