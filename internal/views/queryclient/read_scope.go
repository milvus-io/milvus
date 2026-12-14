package queryclient

import (
	"context"
	"slices"
	"strconv"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frontend"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
)

func (c *viewQueryClientImpl) observer(opts RequestOptions) QueryObserver {
	if opts.Observer != nil {
		return opts.Observer
	}
	return c.deps.Observer
}

// readScope binds metadata, readiness and observation to one logical operation.
// A refresh discards the whole operation, including any retained requery.
// If expectedID is set, recheck the caller's name on every bind before loading or reading.
func readScope[T any](ctx context.Context, c *viewQueryClientImpl, db, name string, expectedID int64, params []*commonpb.KeyValuePair, opts RequestOptions, topLevel bool, run func(context.Context, *CollectionMeta, bool) (T, error)) (T, bool, error) {
	var zero T
	if err := frontend.ValidateCollectionName(name); err != nil {
		return zero, false, err
	}
	it, _ := funcutil.TryGetAttrByKeyFromRepeatedKV(frontend.IteratorField, params)
	iterator, _ := strconv.ParseBool(it)
	obs := c.observer(opts)
	cold := false
	notify := func(ctx context.Context, phase QueryPhase, path string) {
		if obs != nil {
			obs.OnPhase(ctx, PhaseEvent{Phase: phase, ReadinessPath: path, ColdSearch: cold})
		}
	}
	var bound *CollectionMeta
	bind := func(ctx context.Context) error {
		if bound != nil {
			return nil
		}
		meta, err := c.deps.Metadata.GetCollectionMeta(ctx, db, name, 0)
		if err != nil {
			return err
		}
		if expectedID != 0 && meta.CollectionID != expectedID {
			return merr.WrapErrCollectionNotFound(expectedID)
		}
		bound = meta
		return nil
	}
	policy := dag.RetryScope{
		Iterator: iterator, MaxViewRefreshes: c.cfg.MaxViewRefreshes, WrapReadRetry: opts.WrapReadRetry, WrapRetry: opts.WrapRetry,
		Invalidate: func(ctx context.Context) { c.deps.Metadata.InvalidateCollection(ctx, db, name); bound = nil },
		OnRetry:    func(ctx context.Context) { notify(ctx, PhaseRetryWait, "") },
	}
	auto := c.deps.AutoLoad != nil && c.deps.AutoLoad.Enabled()
	if auto {
		policy.Readiness = func(ctx context.Context, prior error) error {
			notify(ctx, PhaseReadinessStart, "")
			if err := bind(ctx); err != nil {
				return err
			}
			ready := false
			if !errors.Is(prior, merr.ErrCollectionNotLoaded) {
				var err error
				ready, err = c.hasAvailableReplicas(ctx, bound.VChannels)
				if err != nil {
					return err
				}
			}
			path := stage.PathReady
			var ensureErr error
			if !ready {
				cold = true
				path, ensureErr = c.deps.AutoLoad.EnsureCollectionReady(ctx, bound)
			}
			notify(ctx, PhaseReadinessDone, path)
			return ensureErr
		}
		if opts.WrapReadRetry != nil || opts.WrapRetry != nil {
			policy.RetryReadiness = func(err error) bool {
				return !merr.IsCanceledOrTimeout(err) && merr.GetErrorType(err) != merr.InputError && (errors.Is(err, merr.ErrCollectionNotLoaded) || errors.Is(err, merr.ErrQueryViewNotReady))
			}
		}
	}
	result, err := dag.RunScope(ctx, policy, func(ctx context.Context, first bool) (T, error) {
		if !auto {
			notify(ctx, PhaseReadinessStart, stage.PathDisabled)
			notify(ctx, PhaseReadinessDone, stage.PathDisabled)
		}
		if topLevel && obs != nil {
			var done func()
			ctx, done = obs.BeginAttempt(ctx)
			defer done()
		}
		if err := bind(ctx); err != nil {
			return zero, err
		}
		return run(ctx, bound, first)
	})
	return result, cold, err
}

func (c *viewQueryClientImpl) loadError(ctx context.Context, id int64, partitions []int64, err error) error {
	err = ToMilvusError(err)
	if !errors.Is(err, merr.ErrQueryViewNotReady) && !errors.Is(err, merr.ErrServiceUnavailable) {
		return err
	}
	info, rpcErr := c.deps.LoadInfoClient.GetQueryViewLoadInfo(ctx, &querypb.GetQueryViewLoadInfoRequest{CollectionID: id})
	if rpcErr = merr.CheckRPCCall(info, rpcErr); rpcErr != nil {
		if errors.Is(rpcErr, merr.ErrCollectionNotLoaded) || errors.Is(rpcErr, merr.ErrCollectionNotFound) {
			return rpcErr
		}
		return err
	}
	for _, pid := range partitions {
		if !slices.Contains(info.GetPartitionIDs(), pid) {
			return merr.WrapErrPartitionNotLoaded(pid)
		}
	}
	return err
}

func (c *viewQueryClientImpl) hasAvailableReplicas(ctx context.Context, vchannels []string) (bool, error) {
	for _, channel := range vchannels {
		route, err := c.shardClient.replicas.route(channel)
		if err != nil {
			return false, ToMilvusError(err)
		}
		available, err := route.hasAvailableReplica(ctx)
		if err != nil || !available {
			return false, err
		}
	}
	return true, nil
}
