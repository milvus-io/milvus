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

package faultevidence

import (
	"context"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

type (
	counterKey struct{}
	counters   struct {
		attempts  atomic.Int64
		effective atomic.Int64
	}
)

// TrackCancel timestamps operator cancellation without growing reqregistry.Entry.
// Unregister also calls cancel, but always with context.Canceled.
func TrackCancel(ctx context.Context, cancel context.CancelCauseFunc) context.CancelCauseFunc {
	c, _ := ctx.Value(counterKey{}).(*counters)
	if c == nil {
		return cancel
	}
	return func(cause error) {
		cancel(cause)
		// The parent RPC may already have won the cancellation race.
		if cause != nil && cause != context.Canceled && context.Cause(ctx) == cause {
			c.effective.CompareAndSwap(0, time.Now().UnixNano())
		}
	}
}

func CancelEffectiveUnixNano(ctx context.Context) int64 {
	if c, ok := ctx.Value(counterKey{}).(*counters); ok {
		return c.effective.Load()
	}
	return 0
}

func WithCounter(ctx context.Context) context.Context {
	if !trace.SpanFromContext(ctx).IsRecording() {
		return ctx
	}
	return context.WithValue(ctx, counterKey{}, new(counters))
}

func Next(ctx context.Context) int64 {
	if counter, ok := ctx.Value(counterKey{}).(*counters); ok {
		return counter.attempts.Add(1)
	}
	return 0
}

func Count(ctx context.Context) int64 {
	if counter, ok := ctx.Value(counterKey{}).(*counters); ok {
		return counter.attempts.Load()
	}
	return 0
}

// SearchStarted records server-side acceptance immediately before execution.
func SearchStarted(ctx context.Context, nodeID int64, route string) {
	if !trace.SpanFromContext(ctx).IsRecording() {
		return
	}
	_, evidence := otel.Tracer("milvus.request-evidence").Start(ctx, "QueryNode Search execution start")
	evidence.AddEvent("milvus.querynode.search.started", trace.WithAttributes(
		attribute.Int64("node_id", nodeID),
		attribute.Int64("start_ns", time.Now().UnixNano()),
		attribute.String("route", route),
	))
	evidence.End()
}

// Attempt records dispatch in the Proxy clock domain used by the registry.
func Attempt(ctx context.Context, nodeID int64) {
	if !trace.SpanFromContext(ctx).IsRecording() {
		return
	}
	sequence := Next(ctx)
	if sequence == 0 {
		return
	}
	started := time.Now().UnixNano()
	_, evidence := otel.Tracer("milvus.request-evidence").Start(ctx, "QueryNode attempt")
	evidence.AddEvent("milvus.querynode.attempt", trace.WithAttributes(
		attribute.Int64("node_id", nodeID), attribute.Int64("start_ns", started),
		attribute.Int64("attempt_sequence", sequence),
	))
	evidence.End()
}
