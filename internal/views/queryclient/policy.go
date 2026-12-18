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

import (
	"context"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Match the host's retry.Handle allowance and backoff. The executor shares
// this allowance with nested reads and never sleeps after the last attempt.
const (
	maxReadAttempts  = 10
	maxViewRefreshes = 3
)

type readPolicy struct {
	readSpec
	build func(context.Context, int, *boundRead) (dag.Attempt, error)
}

// All mutable state is confined to one synchronous RunWithRetry call.
type readRunner struct {
	*viewQueryClient
	readPolicy
	admission   Admission
	bound       *boundRead
	meta        *CollectionMetadata
	autoLoad    bool
	forceLoad   bool
	loadFailed  bool
	readStarted bool
	refreshes   int
	backoff     time.Duration
}

func (c *viewQueryClient) runWithPolicy(ctx context.Context, policy readPolicy) (*dag.RunResult, error) {
	admission := policy.Admission
	if admission == nil {
		admission = c.cfg.Admission
	}
	if admission == nil {
		admission = noopAdmission{}
	}
	r := &readRunner{viewQueryClient: c, readPolicy: policy, admission: admission, backoff: 200 * time.Millisecond}
	attempts := maxReadAttempts
	if policy.Time.hasRetainedPlans() {
		// A rescan cannot reselect a view. Propagate failure to the parent.
		attempts = 1
	} else if !policy.kind.isDML() {
		r.autoLoad = c.cfg.AutoLoader != nil && c.cfg.AutoLoader.Enabled()
	}
	return c.executor.RunWithRetry(ctx, dag.RetryConfig{
		MaxAttempts:   attempts,
		WrapRetryLoop: admission.AcquireLoop,
		WrapAttempt:   r.attempt,
		Build:         r.buildAttempt,
		OnError:       r.onError,
	})
}

// DQL snapshots the switch at admission. DML checks the live switch both
// before waiting for readiness and before retrying a failed load.
func (r *readRunner) autoLoadEnabled() bool {
	if r.kind.isDML() {
		return r.cfg.AutoLoader != nil && r.cfg.AutoLoader.Enabled()
	}
	return r.autoLoad
}

// Readiness waits happen inside AcquireLoop but outside the execution slot.
func (r *readRunner) attempt(ctx context.Context, run func(context.Context) error) error {
	if r.Time.hasRetainedPlans() {
		// Nested reads share the winning admission and its timing.
		return run(ctx)
	}
	r.loadFailed, r.readStarted = false, false
	// An iterator keeps its pinned binding across a restart.
	if r.bound == nil || r.forceLoad {
		observer := r.cfg.Observer
		if observer.OnReadiness != nil {
			observer.OnReadiness(ctx)
		}
		if r.autoLoadEnabled() {
			if err := r.ensureReady(ctx); err != nil {
				return err
			}
		}
		if observer.OnReady != nil {
			observer.OnReady(ctx)
		}
	}
	return r.admission.AcquireAttempt(ctx, run)
}

func (r *readRunner) ensureReady(ctx context.Context) error {
	// A confirmed release takes precedence over a stale positive watch.
	if !r.forceLoad {
		if r.meta == nil {
			meta, err := r.lookupCollection(ctx, r.ReadRequest)
			if err != nil {
				return err
			}
			r.meta = meta
		}
		available, err := r.HasAvailableReplicas(ctx, r.meta.VChannels)
		if err == nil && available && r.cfg.Observer.OnAvailable != nil {
			r.cfg.Observer.OnAvailable(ctx)
		}
		if err != nil || available {
			return err
		}
	}
	if onLoad := r.cfg.Observer.OnLoad; onLoad != nil {
		onLoad(ctx)
	}
	if err := r.cfg.AutoLoader.EnsureCollectionReady(ctx, r.DBName, r.CollectionName); err != nil {
		r.loadFailed = true
		return err
	}
	// Readiness may have waited through a schema change. Only a pinned
	// iterator can keep using its original binding.
	if r.bound == nil {
		r.meta = nil
	}
	r.forceLoad = false
	return nil
}

func (r *readRunner) buildAttempt(ctx context.Context, attempt int) (dag.Attempt, error) {
	r.readStarted = true
	if r.bound == nil {
		bound, err := r.resolveReadBinding(ctx, r.readSpec, r.meta)
		if err != nil {
			return dag.Attempt{}, err
		}
		r.bound = bound
		r.meta = bound.collection
		if r.kind.isDML() && r.CollectionID == 0 {
			// A later rebind may change the schema, never the write target.
			req := *r.ReadRequest
			req.CollectionID = bound.CollectionID
			r.ReadRequest = &req
		}
	}
	return r.build(ctx, attempt, r.bound)
}

func (r *readRunner) onError(ctx context.Context, err error) (bool, error) {
	transient := !merr.IsCanceledOrTimeout(err) && merr.GetErrorType(err) != merr.InputError
	switch {
	case r.loadFailed:
		// Only DML retries a transient EnsureCollectionReady failure.
		if !r.kind.isDML() || !r.autoLoadEnabled() || !transient || !errors.IsAny(err, merr.ErrCollectionNotLoaded, merr.ErrQueryViewNotReady) {
			return false, nil
		}
	case !r.readStarted:
		return false, nil
	case errors.Is(err, merr.ErrCollectionNotLoaded) && r.autoLoadEnabled() && (!r.kind.isDML() || transient):
		r.forceLoad = true
	case transient && r.Iterator == nil && r.refreshes < maxViewRefreshes && errors.Is(err, merr.ErrQueryViewNotReady):
		r.refreshes++
		r.cfg.MetadataProvider.InvalidateCollection(ctx, r.DBName, r.CollectionName)
	case !r.kind.isDML() && errors.Is(err, merr.ErrInconsistentRequery):
		// Restart the whole read, including the primary search.
	default:
		return false, nil
	}
	if r.Iterator == nil {
		r.bound, r.meta = nil, nil
	}
	if retry := r.cfg.Observer.OnRetry; retry != nil {
		retry(ctx, err)
	}
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) < r.backoff {
		return false, nil
	}
	select {
	case <-ctx.Done():
		return false, nil // The executor gives the parent cause precedence.
	case <-time.After(r.backoff):
		r.backoff = min(2*r.backoff, 3*time.Second)
		return true, nil
	}
}
