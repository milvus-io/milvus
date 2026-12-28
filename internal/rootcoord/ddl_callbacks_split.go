package rootcoord

import (
	"context"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/channel"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	shardSplitRoutingPrepare = datapb.ShardSplitTaskState_ShardSplitPreparing
	shardSplitRoutingSwitch  = datapb.ShardSplitTaskState_ShardSplitDraining
	shardSplitRoutingRetire  = datapb.ShardSplitTaskState_ShardSplitRetiringSource
)

type SplitCoordinator interface {
	ObserveShardSplitAck(context.Context, message.BasicMessage, uint64) error
	ResolveShardSplitSwitchTimeTick(ctx context.Context, taskID int64, sourceVChannel string) (uint64, error)
	CheckShardSplitOperation(context.Context, int64, string) error
	BeginDroppedShardSplit(context.Context, int64) error
	CompleteDroppedShardSplit(context.Context, int64) error
}

func (c *Core) SetSplitCoordinator(coord SplitCoordinator) { c.splitCoordinator = coord }

type splitAdmissionBroadcast struct {
	broadcaster.BroadcastAPI
	coord SplitCoordinator
}

func (b *splitAdmissionBroadcast) Broadcast(ctx context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
	var collectionID int64
	var operation string
	switch msg.MessageType() {
	case message.MessageTypeAlterCollection:
		h := message.MustAsBroadcastAlterCollectionMessageV2(msg).Header()
		collectionID, operation = h.GetCollectionId(), "AlterCollection"
	case message.MessageTypeDropPartition:
		collectionID, operation = message.MustAsBroadcastDropPartitionMessageV1(msg).Header().GetCollectionId(), "DropPartition"
	case message.MessageTypeTruncateCollection:
		collectionID, operation = message.MustAsBroadcastTruncateCollectionMessageV2(msg).Header().GetCollectionId(), "TruncateCollection"
	case message.MessageTypeCreatePartition:
		collectionID, operation = message.MustAsBroadcastCreatePartitionMessageV1(msg).Header().GetCollectionId(), "CreatePartition"
	}
	if operation != "" {
		if err := b.coord.CheckShardSplitOperation(ctx, collectionID, operation); err != nil {
			return nil, errors.Mark(err, broadcaster.ErrBroadcastTaskNotCreated)
		}
	}
	return b.BroadcastAPI.Broadcast(ctx, msg)
}

// ApplySplitRouting deterministically transitions only the routing projection of
// a collection from (op, source, targets). DDL broadcast locks serialize
// overlapping splits; concurrent schema/property fields on the collection are
// preserved without carrying a full routing post-image in WAL message bodies.
func (mt *MetaTable) ApplySplitRouting(
	ctx context.Context,
	collectionID int64,
	op datapb.ShardSplitTaskState,
	source string,
	targets []string,
	ts uint64,
) (*metacache.CollectionInfo, error) {
	var oldView, newView *metacache.CollectionInfo
	defer func() {
		if newView.IsCreated() {
			mt.collHooks.NotifyAltered(oldView, newView)
		}
	}()
	mt.ddLock.Lock()
	defer mt.ddLock.Unlock()
	coll := mt.collID2Meta[collectionID]
	if coll == nil || !coll.Available() {
		return nil, nil
	}
	previous, _ := mt.collViews.Get(collectionID)
	next := coll.Clone()

	switch op {
	case shardSplitRoutingPrepare:
		if len(targets) != 2 {
			return nil, merr.WrapErrDataIntegrityMsg("PrepareShardSplit requires 2 target channels, got %d", len(targets))
		}
		nextChannels, nextPChannels, nextInfos, nextModulus, changed, err := routing.ApplyPrepare(
			coll.VirtualChannelNames,
			coll.PhysicalChannelNames,
			coll.MarshalShardInfos(),
			coll.ShardModulus,
			source,
			[2]string{targets[0], targets[1]},
		)
		if err != nil {
			return nil, err
		}
		if !changed {
			return previous, nil
		}
		next.VirtualChannelNames = nextChannels
		next.PhysicalChannelNames = nextPChannels
		next.ShardModulus = nextModulus
		next.ShardInfos = model.UnmarshalShardInfos(nextChannels, nextPChannels, nextInfos)
		next.ShardsNum = int32(len(routing.PublishedReadVChannels(nextChannels, nextInfos)))
	case shardSplitRoutingSwitch:
		if len(targets) != 2 {
			return nil, merr.WrapErrDataIntegrityMsg("SwitchShardSplit requires 2 target channels, got %d", len(targets))
		}
		nextInfos, changed, err := routing.ApplySwitch(
			coll.VirtualChannelNames,
			coll.MarshalShardInfos(),
			coll.ShardModulus,
			source,
			[2]string{targets[0], targets[1]},
		)
		if err != nil {
			return nil, err
		}
		if !changed {
			return previous, nil
		}
		next.ShardInfos = model.UnmarshalShardInfos(coll.VirtualChannelNames, coll.PhysicalChannelNames, nextInfos)
		next.ShardsNum = int32(len(routing.PublishedReadVChannels(coll.VirtualChannelNames, nextInfos)))
	case shardSplitRoutingRetire:
		shard := next.ShardInfos[source]
		if shard == nil {
			return nil, merr.WrapErrDataIntegrityMsg("retiring unknown shard %s", source)
		}
		if shard.State == etcdpb.ShardState_ShardRetired {
			return previous, nil
		}
		if shard.State != etcdpb.ShardState_ShardFenced {
			return nil, merr.WrapErrDataIntegrityMsg("retiring shard %s in state %s", source, shard.State)
		}
		shard.State = etcdpb.ShardState_ShardRetired
	default:
		return nil, merr.WrapErrDataIntegrityMsg("unknown split routing operation %d", op)
	}

	next.UpdateTimestamp = max(ts, coll.UpdateTimestamp)
	ctx = contextutil.WithTenantID(ctx, Params.CommonCfg.ClusterName.GetValue())
	if err := mt.catalog.AlterCollection(ctx, coll, next, metastore.MODIFY, next.UpdateTimestamp, false); err != nil {
		return nil, err
	}
	if delta := int(next.ShardsNum) - int(coll.ShardsNum); delta != 0 && coll.Available() {
		mt.generalCnt += coll.GetPartitionNum(true) * delta
	}
	stats := channel.StaticPChannelStatsManager.MustGet()
	if op == shardSplitRoutingRetire {
		stats.RemoveVChannel(source)
	} else {
		beforeChannels := typeutil.NewSet(coll.VirtualChannelNames...)
		afterChannels := typeutil.NewSet(next.VirtualChannelNames...)
		for name := range beforeChannels {
			if !afterChannels.Contain(name) {
				stats.RemoveVChannel(name)
			}
		}
		for name := range afterChannels {
			if !beforeChannels.Contain(name) {
				stats.AddVChannel(name)
			}
		}
	}
	oldView, _ = mt.collViews.Get(collectionID)
	mt.setCollectionLocked(next)
	newView, _ = mt.collViews.Get(collectionID)
	return newView, nil
}

// applySplitAck commits the collection routing transition and invalidates proxy
// caches BEFORE forwarding the ACK to DataCoord. On SwitchShardSplit, once
// ObserveShardSplitAck advances the split task into Draining, DataCoord may
// immediately release S's QueryViews and retire S once residual segments drain.
// Publishing (T1, T2) in RootCoord first ensures readers observing S's read
// fence immediately discover (T1, T2), while any read routed to T1/T2 before
// ObserveShardSplitAck promotes their standby QueryViews waits on
// replicaRoute.nextReplica without burning shard retry budgets.
func (c *DDLCallback) applySplitAck(
	ctx context.Context,
	msg message.BasicMessage,
	id int64,
	op datapb.ShardSplitTaskState,
	source string,
	targets []string,
	ts, ackTick uint64,
) error {
	coll, err := c.meta.ApplySplitRouting(ctx, id, op, source, targets, ts)
	if err != nil || coll == nil {
		return err
	}
	expirations, err := c.getCacheExpireForCollection(ctx, coll.DatabaseName, coll.Schema.GetName())
	if err != nil {
		return err
	}
	if err = c.expireCaches(ctx, expirations, ts); err != nil {
		return err
	}
	return c.splitCoordinator.ObserveShardSplitAck(ctx, msg, ackTick)
}

func (c *DDLCallback) prepareShardSplitV2AckCallback(ctx context.Context, r message.BroadcastResultPrepareShardSplitMessageV2) error {
	h := r.Message.Header()
	if len(h.TargetVchannels) != 2 || r.Results[h.SourceVchannel] == nil {
		return merr.WrapErrDataIntegrityMsg("incomplete PrepareShardSplit ACK for collection %d", h.CollectionId)
	}
	if c.meta != nil {
		if skip, err := c.checkRestoreDDL(ctx, h.CollectionId, r.Message.MessageType()); skip || err != nil {
			return err
		}
	}
	tick := r.Results[h.SourceVchannel].TimeTick
	return c.applySplitAck(ctx, r.Message, h.CollectionId, shardSplitRoutingPrepare, h.SourceVchannel, h.TargetVchannels, r.GetMaxTimeTick(), tick)
}

func (c *DDLCallback) switchShardSplitV2AckCallback(ctx context.Context, r message.BroadcastResultSwitchShardSplitMessageV2) error {
	h := r.Message.Header()
	// The broadcaster waits for all its recipients. Also verify the broadcast
	// covered every participant required to switch this collection.
	if len(h.TargetVchannels) != 2 || h.TargetVchannels[0] == h.TargetVchannels[1] || r.GetControlChannelResult() == nil || r.Results[h.SourceVchannel] == nil {
		return merr.WrapErrDataIntegrityMsg("incomplete SwitchShardSplit ACK for collection %d", h.CollectionId)
	}
	if c.meta != nil {
		if skip, err := c.checkRestoreDDL(ctx, h.CollectionId, r.Message.MessageType()); skip || err != nil {
			return err
		}
		if _, err := c.meta.GetCollectionByIDWithMaxTs(ctx, h.CollectionId); err != nil {
			if errors.Is(err, merr.ErrCollectionNotFound) {
				return nil
			}
			return err
		}
	}
	// Consume-side AckedCheckpoints never carry produce-side AppendResult.Extra,
	// so after a source Stage 1 redelivery r.Results[h.SourceVchannel].TimeTick
	// holds the later redelivery tick while targets only exceed the durable
	// T_switch persisted in source VChannelBase. Resolve the persisted switch
	// tick first (matching pending_broadcast_task.go and DataCoord).
	var switchTick uint64
	if c.splitCoordinator != nil {
		var err error
		switchTick, err = c.splitCoordinator.ResolveShardSplitSwitchTimeTick(ctx, h.GetSplitTaskId(), h.SourceVchannel)
		if err != nil {
			return err
		}
	}
	if switchTick == 0 {
		if r.Message.ReplicateHeader() == nil {
			switchTick = h.GetSwitchTimeTick()
			if switchTick == 0 {
				switchTick = r.Results[h.SourceVchannel].TimeTick
			}
		} else if c.splitCoordinator != nil {
			return merr.WrapErrServiceNotReadyMsg("local switch timetick unavailable for replicated split %d on collection %d", h.GetSplitTaskId(), h.CollectionId)
		}
	}
	tick := r.GetMaxTimeTick()
	for _, ch := range h.TargetVchannels {
		ack := r.Results[ch]
		if ch == h.SourceVchannel || ack == nil {
			return merr.WrapErrDataIntegrityMsg("missing SwitchShardSplit target ACK for %s", ch)
		}
		tick = min(tick, ack.TimeTick)
	}
	if switchTick == 0 || tick <= switchTick {
		return merr.WrapErrDataIntegrityMsg("SwitchShardSplit target tick %d does not follow source switch tick %d", tick, switchTick)
	}
	return c.applySplitAck(ctx, r.Message, h.CollectionId, shardSplitRoutingSwitch, h.SourceVchannel, h.TargetVchannels, r.GetMaxTimeTick(), tick)
}

// DataCoord calls this only after the local source WAL persists its terminal
// tombstone. The published read epoch was already switched by SwitchShardSplit.
func (c *Core) PublishRetiredSplitShard(ctx context.Context, t *datapb.ShardSplitTaskInfo) error {
	ts, err := c.tsoAllocator.GenerateTSO(1)
	if err != nil {
		return err
	}
	coll, err := c.meta.ApplySplitRouting(ctx, t.CollectionId, shardSplitRoutingRetire, t.SourceVchannel, nil, ts)
	if err != nil || coll == nil {
		return err
	}
	expirations, err := c.getCacheExpireForCollection(ctx, coll.DatabaseName, coll.Schema.GetName())
	if err != nil {
		return err
	}
	return (&DDLCallback{Core: c}).expireCaches(ctx, expirations, coll.UpdateTimestamp)
}
