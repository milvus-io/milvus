// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package proxy

import (
	"context"
	"strconv"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/proxy/accesslog"
	"github.com/milvus-io/milvus/internal/proxy/dql"
	"github.com/milvus-io/milvus/internal/proxy/taskmodel"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
)

// retryDQL owns task rebuilds. Shard execution and stream restarts charge
// the same request budget before returning here.
func (node *Proxy) retryDQL(ctx context.Context, dbName, collectionName string, params []*commonpb.KeyValuePair, execute func(context.Context) error) error {
	iteratorValue, _ := funcutil.TryGetAttrByKeyFromRepeatedKV(IteratorField, params)
	isIterator, _ := strconv.ParseBool(iteratorValue)
	ctx = queryclient.EnsureQueryRetryContext(ctx)
	if isIterator {
		ctx = dql.WithIteratorSnapshot(ctx)
	}
	autoLoad := Params.ProxyCfg.EnableAutoLoad.GetAsBool()
	timing := getDQLTiming(ctx)
	defer timing.Stop()
	if !autoLoad {
		setDQLPath(ctx, stage.PathDisabled)
	}
	accesslog.SetColdSearch(ctx, false)
	var attemptErr error
	err := retry.Handle(ctx, func() (again bool, err error) {
		defer func() { attemptErr = err }()
		timing.Readiness()
		if err := ctx.Err(); err != nil {
			return false, context.Cause(ctx)
		}

		if autoLoad {
			if node.shouldLoadCollection(attemptErr) {
				accesslog.SetColdSearch(ctx, true)
				if err := node.ensureCollectionReady(ctx, dbName, collectionName); err != nil {
					return false, err
				}
			} else if node.viewQueryClient != nil {
				setDQLPath(ctx, stage.PathReady)
			}
		}

		timing.Ready()
		err = execute(ctx)
		again = node.retryReadFailure(ctx, dbName, collectionName, err, isIterator, autoLoad)
		if again {
			timing.RetryWait()
		}
		return again, err
	})
	// retry.Handle may return its previous error when canceled during backoff.
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	// retry.Handle also returns its previous error when a later attempt stops on
	// a child-context cancellation or timeout. Preserve that attempt's terminal
	// error while the parent request context is still valid.
	if attemptErr != nil {
		return attemptErr
	}
	return err
}

func (node *Proxy) shouldLoadCollection(lastReadErr error) bool {
	return errors.Is(lastReadErr, merr.ErrCollectionNotLoaded)
}

// The task owns collection resolution. Check all attempted shards here,
// including when a schema eviction has already removed the cached mapping.
func beginDQLRetry(ctx context.Context) bool {
	return ctx.Err() == nil && queryclient.QueryRetryContextFromContext(ctx).TryBeginWholeRetry(0, nil)
}

func (node *Proxy) retryReadFailure(ctx context.Context, dbName, collectionName string, err error, iterator, autoLoad bool) bool {
	if err == nil || ctx.Err() != nil || merr.IsCanceledOrTimeout(err) || merr.GetErrorType(err) == merr.InputError {
		return false
	}
	switch {
	case errors.Is(err, merr.ErrQueryViewSchemaMismatch):
		node.GetMetaCache().RemoveCollection(ctx, dbName, collectionName)
		return !iterator && beginDQLRetry(ctx)
	case errors.Is(err, merr.ErrCollectionNotLoaded):
		return autoLoad && retry.IsRecoverable(err) && beginDQLRetry(ctx)
	case errors.Is(err, merr.ErrInconsistentRequery):
		return beginDQLRetry(ctx)
	case errors.IsAny(err, merr.ErrQueryViewNotReady, merr.ErrServiceUnavailable):
		// Ordinary batch failures already exhausted shard-local recovery.
		// Iterators retain their original snapshot binding and cannot re-plan.
		r := queryclient.QueryRetryContextFromContext(ctx)
		return !iterator && r.RetainedFailure() && r.WorkerAttributedFailure() && !queryclient.IsAllCandidatesExcluded(err) && beginDQLRetry(ctx)
	default:
		return false
	}
}

// RetryRead implements taskmodel.QueryRunner. A CAS conflict starts a new
// read stage with its own budget. Only the read callback may be repeated.
func (node *Proxy) RetryRead(ctx context.Context, dbName, collectionName string, read func(context.Context) error) error {
	ctx = queryclient.WithQueryRetryContext(ctx, queryclient.NewQueryRetryContext())
	return taskmodel.RunDMLReadRetry(ctx, func(ctx context.Context, read func(context.Context) error) error {
		return node.retryDMLRead(ctx, dbName, collectionName, read)
	}, read)
}

func (node *Proxy) retryDMLRead(ctx context.Context, dbName, collectionName string, read func(context.Context) error) error {
	accesslog.SetColdSearch(ctx, false)
	var lastReadErr error
	var terminalErr error
	err := retry.Handle(ctx, func() (bool, error) {
		terminalErr = nil
		if err := ctx.Err(); err != nil {
			return false, context.Cause(ctx)
		}
		if Params.ProxyCfg.EnableAutoLoad.GetAsBool() {
			if node.shouldLoadCollection(lastReadErr) {
				accesslog.SetColdSearch(ctx, true)
				if err := node.ensureCollectionReady(ctx, dbName, collectionName); err != nil {
					if node.shouldRetryDMLLoad(err) && beginDQLRetry(ctx) {
						return true, err
					}
					terminalErr = err
					return false, err
				}
			}
		} else if err := merr.CheckHealthy(node.GetStateCode()); err != nil {
			terminalErr = err
			return false, err
		}
		err := read(ctx)
		lastReadErr = err
		if node.retryReadFailure(ctx, dbName, collectionName, err, false, Params.ProxyCfg.EnableAutoLoad.GetAsBool()) {
			return true, err
		}
		terminalErr = err
		return false, err
	})
	// retry.Handle may return its previous error when canceled during backoff.
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	// retry.Handle also returns its previous error when a later attempt stops on
	// a child-context cancellation or timeout. Preserve that attempt's terminal
	// error while the parent request context is still valid.
	if terminalErr != nil {
		return terminalErr
	}
	return err
}

func (node *Proxy) shouldRetryDMLLoad(err error) bool {
	if err == nil || !Params.ProxyCfg.EnableAutoLoad.GetAsBool() || merr.IsCanceledOrTimeout(err) {
		return false
	}
	// With automatic loading this Proxy loads a collection that is not loaded,
	// whoever is at fault. QueryCoord marks CollectionNotLoaded as an input
	// error when its own copy of proxy.enableAutoLoad is off, and the two
	// processes do not pick up a change of that setting at the same moment:
	// this Proxy's value decides, so the mark must not stop the load.
	if errors.Is(err, merr.ErrCollectionNotLoaded) {
		return true
	}
	if merr.GetErrorType(err) == merr.InputError {
		return false
	}
	return errors.Is(err, merr.ErrQueryViewNotReady)
}

// ensureCollectionReady sends the load-and-wait RPC before executing a cold read.
// QueryCoord owns load state, concurrent load submission and readiness waiting.
func (node *Proxy) ensureCollectionReady(ctx context.Context, dbName, collectionName string) error {
	if err := merr.CheckHealthy(node.GetStateCode()); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, Params.QueryCoordCfg.LoadTimeoutSeconds.GetAsDuration(time.Second))
	defer cancel()

	cache := node.GetMetaCache()
	collection, err := cache.GetCollectionInfo(ctx, dbName, collectionName, 0)
	if err != nil {
		return err
	}

	status, err := node.mixCoord.EnsureCollectionReady(ctx, &querypb.EnsureCollectionReadyRequest{
		CollectionID:      collection.CollID,
		ExpectedVchannels: collection.VChannels,
	})
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	setDQLPath(ctx, status.GetExtraInfo()[stage.ReadinessPathKey])
	return merr.CheckRPCCall(status, err)
}
