package dql

import (
	"context"
	"slices"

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
	// Recv errors bypass the client's return-time conversion. Retry decisions must
	// use the original error; only this terminal boundary maps it to public codes.
	queryErr = queryclient.ToMilvusError(queryErr)
	// A streaming node answers PartitionNotLoaded from the partition set of the
	// view it leased, so it returns the same error for a partition that nobody
	// loaded and for one whose load has not reached the view yet. Only the first
	// is a mistake in the request, and only the Coordinator can tell.
	if !errors.IsAny(queryErr, merr.ErrQueryViewNotReady, merr.ErrServiceUnavailable, merr.ErrPartitionNotLoaded) {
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
			// A partition whose load is in progress is already in the load
			// configuration, so this one was never loaded or was released.
			// Keep the streaming node's own PartitionNotLoaded: it names the
			// node and the partition that the node missed.
			if errors.Is(queryErr, merr.ErrPartitionNotLoaded) {
				return merr.WrapErrAsInputError(queryErr)
			}
			return merr.WrapErrAsInputError(merr.WrapErrPartitionNotLoaded(partitionID))
		}
	}
	return queryErr
}
