// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package shardclient

import (
	"context"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/util/grpcclient"
	"github.com/milvus-io/milvus/pkg/v2/util/merr"
)

type attemptOutcome int

const (
	// attemptIgnored says nothing about the replica.
	attemptIgnored attemptOutcome = iota
	attemptSucceeded
	// attemptFailed counts against the replica, within the attempt's request
	// class, once several attempts in a row failed (see replicaStats.fail).
	attemptFailed
)

const (
	// timeoutWithoutDeadline is the timeout assumed for a request without
	// deadline. The gRPC entry of the proxy sets none by default (the REST
	// entry does, proxy.http.requestTimeoutMs).
	timeoutWithoutDeadline = time.Minute
	// maxAttemptPenalty bounds the penalty of one attempt.
	maxAttemptPenalty = time.Hour
)

// errAttemptNotDispatched stays inside local replica feedback accounting.
var errAttemptNotDispatched = errors.New("attempt not dispatched")

// classifyAttempt tells what the outcome of one attempt says about the replica
// that served it, and the latency or penalty to record:
//
//   - success, or ErrAttemptSuperseded (it succeeded after another attempt of
//     the channel had already published): succeeded, with its elapsed time.
//   - an input error: ignored, the request itself is at fault.
//   - overload refusal (ErrServiceTooManyRequests): ignored, the replica has
//     more work than it gets done, not that it is failing.
//   - the attempt's context was canceled: ignored. The caller stopped
//     waiting, or the request returned with another attempt's result.
//   - any other error, a timeout of the request included: failed, with a
//     penalty of the attempt's timeout (the request deadline minus the attempt
//     start, or timeoutWithoutDeadline): a failed attempt counts as if it had
//     taken as long as the request was willing to wait, so that a replica that
//     fails fast does not look fast.
//
// Errors are not told apart further: ErrChannelTSafeStalled, for example, can
// reflect either shared WAL lag or one replica's stalled consumer. The code
// alone cannot distinguish those cases. Shared failures can penalize multiple
// replicas; this policy cannot resolve the underlying shared bottleneck.
func classifyAttempt(ctx context.Context, start, now time.Time, err error) (attemptOutcome, time.Duration) {
	elapsed := now.Sub(start)
	if err == nil || errors.Is(err, ErrAttemptSuperseded) {
		return attemptSucceeded, elapsed
	}
	if merr.GetErrorType(err) == merr.InputError || isOverloadErr(err) {
		return attemptIgnored, 0
	}
	if errors.Is(ctx.Err(), context.Canceled) || errors.Is(err, errAttemptNotDispatched) || grpcclient.IsRequestNotDispatched(err) {
		return attemptIgnored, 0
	}
	return attemptFailed, attemptTimeout(ctx, start, elapsed)
}

// isOverloadErr tells whether err is a replica refusing a request because its
// read queue is too long. It says the replica has more work than it gets
// done, not that it is failing: the request moves to another replica, and the
// refusal does not count against this one.
func isOverloadErr(err error) bool {
	return errors.Is(err, merr.ErrServiceTooManyRequests)
}

// attemptTimeout returns how long the request was willing to wait for an
// attempt that started at start and has run for elapsed: until the request
// deadline, or timeoutWithoutDeadline without one.
func attemptTimeout(ctx context.Context, start time.Time, elapsed time.Duration) time.Duration {
	timeout := timeoutWithoutDeadline
	if deadline, ok := ctx.Deadline(); ok {
		timeout = deadline.Sub(start)
	}
	if timeout < elapsed {
		timeout = elapsed
	}
	if timeout <= 0 {
		timeout = timeoutWithoutDeadline
	}
	if timeout > maxAttemptPenalty {
		timeout = maxAttemptPenalty
	}
	return timeout
}

// callerCanceledError returns the error for an attempt that failed with err
// after the caller canceled ctx. An RPC in flight reports the cancellation as a
// gRPC status (codes.Canceled), which is not context.Canceled: merr.Code maps
// it to the unexpected-error code, and the request would count as a system
// failure. Combine err with the caller's own context error: the last error is
// the cause, which decides the code, and err stays in the chain. err is
// returned as it came while the caller is still waiting.
func callerCanceledError(ctx context.Context, err error) error {
	if err == nil || !errors.Is(ctx.Err(), context.Canceled) || errors.Is(err, context.Canceled) {
		return err
	}
	return merr.Combine(err, ctx.Err())
}
