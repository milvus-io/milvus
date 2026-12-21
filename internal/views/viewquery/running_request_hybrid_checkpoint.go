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
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/trace"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

var hybridInvocation atomic.Uint64

// Used by the instrumented List/Cancel test build.
func holdRunningRequestHybridStream(ctx context.Context, collectionID int64, plan []byte, shard string) error {
	gate := fmt.Sprintf("/tmp/milvus-go-rr-hybrid-%d", collectionID)
	if _, err := os.Stat(gate + "/armed"); os.IsNotExist(err) {
		return nil
	} else if err != nil {
		return merr.WrapErrServiceInternalErr(err, "inspect hybrid stream checkpoint")
	}

	span := trace.SpanFromContext(ctx).SpanContext()
	taskID := fmt.Sprintf("%x-%s-%d", sha256.Sum256(plan), span.SpanID(), hybridInvocation.Add(1))
	write := func(event string, canceled bool) error {
		data, err := json.Marshal(map[string]any{
			"shard": shard, "span_id": span.SpanID().String(), "event": event, "trace": span.TraceID().String(), "task_id": taskID, "canceled": canceled,
		})
		if err != nil {
			return merr.WrapErrServiceInternalErr(err, "encode hybrid stream evidence")
		}
		f, err := os.OpenFile(gate+"/events", os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
		if err != nil {
			return merr.WrapErrServiceInternalErr(err, "open hybrid stream evidence")
		}
		defer f.Close()
		_, err = f.Write(append(data, '\n'))
		if err != nil {
			return merr.WrapErrServiceInternalErr(err, "write hybrid stream evidence")
		}
		return nil
	}
	if err := write("start", false); err != nil {
		return err
	}
	timer := time.NewTimer(40 * time.Second)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		if err := write("exit", ctx.Err() == context.Canceled); err != nil {
			return err
		}
		return context.Cause(ctx)
	case <-timer.C:
		_ = write("exit", false)
		return context.DeadlineExceeded
	}
}
