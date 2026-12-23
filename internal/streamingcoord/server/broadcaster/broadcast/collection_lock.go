package broadcast

import (
	"context"

	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

// StartCollectionBroadcast serializes operations on a collection or one of its
// inherited materialized views. Resolve by ID again after locking because the
// source may have been renamed while admission waited.
func StartCollectionBroadcast(
	ctx context.Context,
	coll *metacache.CollectionInfo,
	lookup func(int64) (*metacache.CollectionInfo, error),
	collectionKey func(string, string) message.ResourceKey,
	start func(context.Context, ...message.ResourceKey) (broadcaster.BroadcastAPI, error),
	extra ...message.ResourceKey,
) (broadcaster.BroadcastAPI, error) {
	owner := coll
	if coll.SourceCollectionID != 0 {
		var err error
		owner, err = lookup(coll.SourceCollectionID)
		if err != nil {
			return nil, err
		}
	}
	for {
		keys := []message.ResourceKey{message.NewSharedDBNameResourceKey(owner.DatabaseName), collectionKey(owner.DatabaseName, owner.Schema.GetName())}
		b, err := start(ctx, append(keys, extra...)...)
		if err != nil {
			return nil, err
		}
		current, err := lookup(owner.ID)
		if err != nil {
			b.Close()
			return nil, err
		}
		if owner.DatabaseName != current.DatabaseName || owner.Schema.GetName() != current.Schema.GetName() {
			b.Close()
			owner = current
			continue
		}
		if coll.SourceCollectionID != 0 {
			if _, err := lookup(coll.ID); err != nil {
				b.Close()
				return nil, err
			}
		}
		return b, nil
	}
}
