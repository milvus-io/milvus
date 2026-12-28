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

package taskmodel

import "context"

// ReadRetry retries only a read, including collection readiness checks and
// backoff. The callback must not perform any mutation.
type ReadRetry func(context.Context, func(context.Context) error) error

// DMLExecutionSlot belongs to a single task. Its callbacks are synchronous;
// a child query or a nested wait must not release the same slot again.
type DMLExecutionSlot interface {
	RetryRead(context.Context, ReadRetry, func(context.Context) error) error
	WaitForWriter(context.Context, func(context.Context) error) error
}

type dmlExecutionSlotKey struct{}

func WithDMLExecutionSlot(ctx context.Context, slot DMLExecutionSlot) context.Context {
	return context.WithValue(ctx, dmlExecutionSlotKey{}, slot)
}

func RunDMLReadRetry(ctx context.Context, retry ReadRetry, read func(context.Context) error) error {
	if slot, ok := ctx.Value(dmlExecutionSlotKey{}).(DMLExecutionSlot); ok {
		return slot.RetryRead(WithDMLExecutionSlot(ctx, nil), retry, read)
	}
	return retry(ctx, read)
}

// WaitForDMLWriter suspends a scheduled DML task only while it waits for
// writer discovery. The callback must not perform a read or mutation.
func WaitForDMLWriter(ctx context.Context, wait func(context.Context) error) error {
	if slot, ok := ctx.Value(dmlExecutionSlotKey{}).(DMLExecutionSlot); ok {
		return slot.WaitForWriter(WithDMLExecutionSlot(ctx, nil), wait)
	}
	return wait(ctx)
}
