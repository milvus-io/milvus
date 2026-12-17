package queryclient

import (
	"context"
	"slices"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// ToMilvusError converts a terminal failure after transport recovery.
func ToMilvusError(err error) error {
	return frame.ToMilvusError(err)
}

// QueryViewLoadError runs only at the terminal scan boundary, including
// receive errors that bypassed the initial RPC. A missing view alone cannot
// distinguish a release from a transient handoff. Ask for the current load
// configuration and preserve the scan error if the probe is inconclusive.
func QueryViewLoadError(ctx context.Context, client LoadInfoClient, collectionID int64, partitions []int64, queryErr error) error {
	queryErr = ToMilvusError(queryErr)
	if !errors.IsAny(queryErr, merr.ErrQueryViewNotReady, merr.ErrServiceUnavailable) || client == nil {
		return queryErr
	}
	info, err := client.GetQueryViewLoadInfo(ctx, &querypb.GetQueryViewLoadInfoRequest{CollectionID: collectionID})
	if err := merr.CheckRPCCall(info, err); err != nil {
		if errors.IsAny(err, merr.ErrCollectionNotLoaded, merr.ErrCollectionNotFound) {
			return err
		}
		return queryErr
	}
	for _, id := range partitions {
		if !slices.Contains(info.GetPartitionIDs(), id) {
			return merr.WrapErrPartitionNotLoaded(id)
		}
	}
	return queryErr
}

func (c *shardScanner) classifyLoadError(ctx context.Context, binding *frame.ReadBinding, err error) error {
	return QueryViewLoadError(ctx, c.loadInfo, binding.CollectionID, binding.PartitionIDs, err)
}
