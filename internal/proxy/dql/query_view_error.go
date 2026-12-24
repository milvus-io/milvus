package dql

import (
	"context"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/proxy/taskmodel"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// QueryViewLoadError preserves the public load-state errors for all query consumers.
// A missing view can mean release or temporary handoff/recovery. Consult the
// current configuration only on failure; never turn a loaded collection's
// transient view error into a terminal not-loaded error.
func QueryViewLoadError(ctx context.Context, node taskmodel.TaskNode, collectionID int64, partitions []int64, queryErr error) error {
	if queryclient.IsAllCandidatesExcluded(queryErr) || merr.GetErrorType(queryErr) == merr.InputError ||
		!errors.IsAny(queryErr, merr.ErrQueryViewNotReady, merr.ErrServiceUnavailable) {
		return queryErr
	}
	info, err := node.MixCoord().GetQueryViewLoadInfo(ctx, &querypb.GetQueryViewLoadInfoRequest{CollectionID: collectionID})
	if err := merr.CheckRPCCall(info, err); err != nil {
		if errors.IsAny(err, merr.ErrCollectionNotLoaded, merr.ErrCollectionNotFound) {
			return err
		}
		return queryErr
	}
	for _, partitionID := range partitions {
		if !slices.Contains(info.GetPartitionIDs(), partitionID) {
			return merr.WrapErrPartitionNotLoaded(partitionID)
		}
	}
	return queryErr
}

// retryStreamReceive runs after all streams have closed and before Proxy
// publishes any results. The task has no resolver output, so check every
// tracked shard of this collection, including shards that already succeeded.
func retryStreamReceive(ctx context.Context, collectionID int64, err error) bool {
	r := queryclient.QueryRetryContextFromContext(ctx)
	if ctx.Err() != nil || !errors.IsAny(err, merr.ErrServiceUnavailable, merr.ErrQueryViewNotReady) ||
		merr.GetErrorType(err) == merr.InputError || merr.IsCanceledOrTimeout(err) ||
		queryclient.IsAllCandidatesExcluded(err) || !r.WorkerAttributedFailure() ||
		!r.TryBeginWholeRetry(collectionID, nil) {
		return false
	}
	delay := time.Duration(50+rand.IntN(101)) * time.Millisecond
	select {
	case <-ctx.Done():
		return false
	case <-time.After(delay):
		return ctx.Err() == nil
	}
}
