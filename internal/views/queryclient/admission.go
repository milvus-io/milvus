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

package queryclient

import "context"

// Admission controls the host slot for one logical read. Both callbacks
// run synchronously. Readiness and backoff run inside the loop, outside
// attempts. Each admitted attempt includes its entire DAG and decoding.
type Admission interface {
	AcquireLoop(ctx context.Context, loop func(context.Context) error) error
	AcquireAttempt(ctx context.Context, run func(context.Context) error) error
}

// AdmissionFunc schedules each attempt independently.
type AdmissionFunc func(ctx context.Context, run func(context.Context) error) error

func (AdmissionFunc) AcquireLoop(ctx context.Context, loop func(context.Context) error) error {
	return loop(ctx)
}

func (f AdmissionFunc) AcquireAttempt(ctx context.Context, run func(context.Context) error) error {
	if f == nil {
		return run(ctx)
	}
	return f(ctx, run)
}

type noopAdmission struct{ AdmissionFunc }
