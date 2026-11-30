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
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// The writer checkpoint guards ownership. The revision guards the membership
// whose replay floors authorized this scan. Neither key is changed by GC.
func (c *catalog) gcReplicaTombstones(ctx context.Context, channel string, s *metastore.WALRecoverySnapshot) error {
	key := buildConsumeCheckpointKey(channel)
	raw, err := c.metaKV.Load(ctx, key)
	if err != nil {
		return err
	}
	cp := &streamingpb.WALCheckpoint{}
	if err := proto.Unmarshal([]byte(raw), cp); err != nil {
		return merr.WrapErrSerializationFailed(err, "decode consume checkpoint for %s", channel)
	}
	if s.ConsumeCheckpoint == nil || cp.Term != s.ConsumeCheckpoint.Term {
		return merr.WrapErrServiceInternalMsg("tombstone GC of %s lost writer ownership", channel)
	}
	revisionKey := streamingcoord.TopologyRevisionKey(channel)
	revision := streamingcoord.TopologyRevisionValue(s.CleanupRevision)
	guarded := &recoverySnapshotKV{TxnKV: c.metaKV, guards: []predicates.Predicate{
		predicates.ValueEqual(key, raw), predicates.ValueEqual(revisionKey, revision),
	}}
	if err := commitTombstones(ctx, guarded, channel, s); err != nil {
		// An I/O error or a lost checkpoint CAS can also reject a batch.
		// Suspend this revision only if the topology comparison is stale.
		value, readErr := c.metaKV.Load(ctx, revisionKey)
		if errors.Is(readErr, merr.ErrIoKeyNotFound) || (readErr == nil && value != revision) {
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
	for vc, ticks := range s.RemovedVChannelSchemas {
		for _, tick := range ticks {
			batch.Remove(buildVChannelSchemaKey(channel, vc, tick))
		}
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
