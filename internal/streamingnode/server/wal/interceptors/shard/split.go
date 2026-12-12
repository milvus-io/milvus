package shard

import (
	"context"
	"slices"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/splitstate"
	"github.com/milvus-io/milvus/internal/util/function"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

// The outer VChannel lock covers validation, sealing, append and installing the
// new write state. After an ambiguous backend append the WAL owner is canceled
// and recovery replays the durable prefix before accepting new writes.
func (impl *shardInterceptor) handleSplit(ctx context.Context, msg message.MutableMessage, appendOp interceptors.Append) (message.MessageID, error) {
	control := splitstate.Mutable(msg)
	current := impl.shardManager.SplitState(msg.VChannel())
	next, err := control.Next(msg.MessageType(), msg.VChannel(), msg.TimeTick(), current)
	if err != nil {
		return nil, err
	}
	if next == current {
		return appendOp(ctx, msg)
	}
	isSource := msg.VChannel() == control.GetSourceVchannel()
	if isSource && msg.MessageType() == message.MessageTypeFenceSplit && msg.ReplicateHeader() == nil {
		if err := checkOriginalSplitFence(ctx, resource.Resource().MetaKV(), control.GetCollectionId(), control.GetSplitTaskId(), msg.VChannel(), control.Targets); err != nil {
			return nil, err
		}
	}
	creating := msg.MessageType() == message.MessageTypePrepareSplit && !isSource
	if creating {
		body := message.MustAsMutablePrepareSplitMessageV2(msg).MustBody()
		if body.GetSchema() == nil {
			return nil, status.NewInvalidArgument("PrepareSplit target requires a collection schema")
		}
		if err := impl.shardManager.CheckIfCollectionCanBeCreated(control.GetCollectionId()); err != nil {
			return nil, status.NewUnrecoverableError("target shard already exists: %s", msg.VChannel())
		}
	} else if err := impl.shardManager.CheckIfCollectionExists(control.GetCollectionId()); err != nil {
		return nil, status.NewUnrecoverableError("split shard %s does not exist", msg.VChannel())
	}
	if isSource && (msg.MessageType() == message.MessageTypePrepareSplit || msg.MessageType() == message.MessageTypeAbortSplit || msg.MessageType() == message.MessageTypeFenceSplit) {
		ids, err := impl.shardManager.FlushAndFenceSegmentAllocUntil(control.GetCollectionId(), msg.TimeTick())
		if err != nil {
			return nil, err
		}
		// Regenerate local segment IDs even for CDC. IDs in the source copy
		// refer only to the originating cluster.
		slices.Sort(ids)
		switch msg.MessageType() {
		case message.MessageTypePrepareSplit:
			m := message.MustAsMutablePrepareSplitMessageV2(msg)
			h := m.Header()
			h.SealedSegmentIds = ids
			m.OverwriteHeader(h)
		case message.MessageTypeAbortSplit:
			m := message.MustAsMutableAbortSplitMessageV2(msg)
			h := m.Header()
			h.SealedSegmentIds = ids
			m.OverwriteHeader(h)
		case message.MessageTypeFenceSplit:
			m := message.MustAsMutableFenceSplitMessageV2(msg)
			h := m.Header()
			h.SealedSegmentIds = ids
			m.OverwriteHeader(h)
		}
	}
	id, err := appendOp(ctx, msg)
	if err != nil {
		return id, err
	}
	if creating {
		created := splitstate.TargetGenesis(msg.IntoImmutableMessage(id))
		impl.shardManager.CreateCollection(created)
		impl.allocFunctionRunners(control.GetCollectionId(), msg.VChannel(), impl.shardManager.GetCollectionSchemaSnapshot(control.GetCollectionId()))
	}
	if msg.MessageType() == message.MessageTypeActivateSplit && !isSource {
		next.FenceTimeTick = message.MustAsMutableActivateSplitMessageV2(msg).Header().FenceTimeTick
	}
	impl.shardManager.SetSplitState(control.GetCollectionId(), next)
	if next.GetState() == etcdpb.ShardState_ShardRetired {
		function.GetManager().Release(control.GetCollectionId(), WALFunctionRunnerKey(msg.VChannel()))
	}
	return id, nil
}

// checkOriginalSplitFence validates a live FenceSplit append under the WAL's
// exclusive VChannel lock by reading DataCoord's etcd task key
// (datacoord-meta/shard-split-task/). This cross-component etcd dependency runs
// only on live append admission and never during WAL recovery/replay (committed
// WAL records are authoritative). A transient etcd read error returns a
// retriable error and immediately releases the exclusive VChannel lock. Once
// DataCoord disarms the attempt, an exclusive flush ordered after it drains any
// append that passed this check, and later original Fence requests cannot enter
// the source WAL.
func checkOriginalSplitFence(ctx context.Context, store kv.MetaKv, collection, taskID int64, source string, targets []string) error {
	raw, err := store.Load(ctx, metautil.ShardSplitTaskKey(collection, taskID))
	if errors.Is(err, merr.ErrIoKeyNotFound) {
		return status.NewUnrecoverableError("shard split %d does not own the source fence", taskID)
	}
	if err != nil {
		return err
	}
	var task datapb.ShardSplitTaskInfo
	if err := proto.Unmarshal([]byte(raw), &task); err != nil {
		return err
	}
	if task.GetTaskId() != taskID || task.GetCollectionId() != collection || task.GetSourceVchannel() != source || !slices.Equal(targets, task.GetTargetVchannels()) || task.GetState() != datapb.ShardSplitTaskState_ShardSplitFencing || task.GetCollectionDropping() || task.GetFenceAttempt() != datapb.ShardSplitFenceAttempt_ShardSplitFenceIssued {
		return status.NewUnrecoverableError("source fence for shard split %d is not armed", taskID)
	}
	// Verify the current persisted replication topology revision matches the
	// version that armed this task. A delayed FenceSplit from before a double
	// role change (c1 -> c2 -> c1) sees a higher LocalRevision and is rejected
	// even if the task record in etcd has not yet moved out of Fencing/Issued.
	currentVersion, err := loadLocalSplitTopologyVersion(ctx, store)
	if err != nil {
		return err
	}
	if currentVersion != task.GetReplicateTopologyVersion() {
		return status.NewUnrecoverableError("source fence for shard split %d rejected: replication topology changed", taskID)
	}
	return nil
}

func loadLocalSplitTopologyVersion(ctx context.Context, store kv.MetaKv) (uint64, error) {
	raw, err := store.Load(ctx, streamingcoord.ReplicateConfigurationKey)
	if errors.Is(err, merr.ErrIoKeyNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	var cfgMeta streamingpb.ReplicateConfigurationMeta
	if err := proto.Unmarshal([]byte(raw), &cfgMeta); err != nil {
		return 0, err
	}
	return metautil.ShardSplitTopologyVersion(cfgMeta.GetReplicateConfiguration(), cfgMeta.GetLocalRevision())
}
