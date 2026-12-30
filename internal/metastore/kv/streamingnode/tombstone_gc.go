package streamingnode

import (
	"context"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	"github.com/milvus-io/milvus/internal/metastore/kv/txn"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// The writer term guards ownership. The revision guards the membership
// whose replay floors authorized this scan. Neither key is changed by GC.
func (c *catalog) gcReplicaTombstones(ctx context.Context, channel string, s *metastore.WALRecoverySnapshot) error {
	guarded, err := c.writable(channel)
	if err != nil {
		return err
	}
	revisionKey := streamingcoord.TopologyRevisionKey(channel)
	revision := streamingcoord.TopologyRevisionValue(s.CleanupRevision)
	guarded.guards = []predicates.Predicate{predicates.ValueEqual(revisionKey, revision)}
	if err := commitTombstones(ctx, guarded, channel, s); err != nil {
		if errors.Is(err, predicates.ErrNotMet) {
			return metastore.ErrStaleCleanupRevision
		}
		return err
	}
	return nil
}

func commitTombstones(ctx context.Context, guarded kv.TxnKV, channel string, s *metastore.WALRecoverySnapshot) error {
	batch := txn.New()
	for _, id := range s.RemovedSegmentIDs {
		batch.Remove(buildSegmentAssignmentKey(channel, id))
	}
	for vc, schemas := range s.MarkedSchemas {
		for _, schema := range schemas {
			data, err := proto.Marshal(schema)
			if err != nil {
				return merr.WrapErrSerializationFailed(err, "marshal schema tombstone of %s", vc)
			}
			batch.Save(buildVChannelSchemaKey(channel, vc, schema.CheckpointTimeTick), string(data))
		}
	}
	for vc, info := range s.VChannelBaseMetas {
		data, err := marshalVChannelBaseMeta(channel, info)
		if err != nil {
			return err
		}
		batch.Save(buildVChannelKey(channel, vc), data)
	}
	// Remove retired schemas after saving VChannelBaseMetas so a chunked-fallback
	// interruption never leaves an uncompacted base record with zero schemas.
	for vc, ticks := range s.RemovedVChannelSchemas {
		for _, tick := range ticks {
			batch.Remove(buildVChannelSchemaKey(channel, vc, tick))
		}
	}
	if err := txn.Commit(ctx, guarded, batch); err != nil {
		return err
	}
	for vc, info := range s.RemovedVChannels {
		// Keep a recoverable base with at least one schema until the final
		// transaction. A successor can rediscover any partially pruned channel.
		removal := txn.New()
		schemas := info.GetCollectionInfo().GetSchemas()
		for i, schema := range schemas {
			key := buildVChannelSchemaKey(channel, vc, schema.CheckpointTimeTick)
			if i == len(schemas)-1 {
				removal.CommitRemove(key)
			} else {
				removal.Remove(key)
			}
		}
		removal.CommitRemove(buildVChannelKey(channel, vc))
		if err := txn.Commit(ctx, guarded, removal); err != nil {
			return err
		}
	}
	return nil
}
