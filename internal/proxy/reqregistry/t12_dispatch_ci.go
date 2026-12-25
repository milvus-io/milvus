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

package reqregistry

import (
	"context"
	"encoding/json"
	"os"
	"time"

	"go.opentelemetry.io/otel/trace"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// RecordT12Dispatch is installed only by the isolated test-image overlay.
// A recording failure aborts the instrumented test RPC rather than letting
// missing evidence be interpreted as absence of a dispatch.
func RecordT12Dispatch(ctx context.Context, method string) error {
	if os.Getenv("RR_CHECKPOINTS") != "1" {
		return nil
	}
	entry := FromContext(ctx)
	if entry == nil {
		return nil
	}
	info := entry.Snapshot(time.Now())
	if info.Type != TypeSearch || !t12Collection.MatchString(info.CollectionName) {
		return nil
	}
	id := trace.SpanFromContext(ctx).SpanContext().TraceID()
	if !id.IsValid() {
		return merr.WrapErrServiceInternalMsg("T12 dispatch evidence requires a valid trace ID")
	}
	data, err := json.Marshal(map[string]any{"trace_id": id.String(), "request_id": info.RequestID, "method": method, "task_ids": info.TaskIDs})
	if err != nil {
		return merr.WrapErrServiceInternalErr(err, "encode dispatch evidence")
	}
	file, err := os.OpenFile("/tmp/milvus-rr-t12-dispatch-"+id.String()+".jsonl", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return merr.WrapErrServiceInternalErr(err, "open dispatch evidence")
	}
	_, writeErr := file.Write(append(data, '\n'))
	closeErr := file.Close()
	if writeErr != nil {
		return merr.WrapErrServiceInternalErr(writeErr, "write dispatch evidence")
	}
	if closeErr != nil {
		return merr.WrapErrServiceInternalErr(closeErr, "close dispatch evidence")
	}
	return nil
}
