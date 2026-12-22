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
	"os"
	"time"

	"go.opentelemetry.io/otel/trace"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
)

func holdT14SegmentWait(ctx context.Context, logger *mlog.Logger) error {
	if os.Getenv("RR_T14_WAIT_TEST") != "1" {
		return nil
	}
	id := trace.SpanFromContext(ctx).SpanContext().TraceID()
	if !id.IsValid() {
		return nil
	}
	if _, err := os.Stat("/tmp/milvus-rr-t14-" + id.String() + ".armed"); err != nil {
		return nil
	}
	logger.Info(ctx, "T14 segment wait entered")
	timer := time.NewTimer(20 * time.Second)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		cause := context.Cause(ctx)
		switch {
		case isCallerCancellation(cause):
			logger.Info(ctx, "T14 segment wait exited on cancellation", mlog.Err(cause))
		case cause == context.DeadlineExceeded:
			logger.Info(ctx, "T14 segment wait exited on caller deadline", mlog.Err(cause))
		default:
			logger.Info(ctx, "T14 segment wait interrupted", mlog.Err(cause))
		}
		return cause
	case <-timer.C:
		logger.Warn(ctx, "T14 segment wait expired")
		return context.DeadlineExceeded
	}
}
