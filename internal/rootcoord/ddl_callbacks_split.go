package rootcoord

import (
	"context"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/channel"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type SplitCoordinator interface {
	ObserveShardSplitAck(context.Context, message.BasicMessage, uint64) error
	CheckShardSplitOperation(context.Context, int64, string) error
	CheckSplitActivation(context.Context, int64, int64) error
	CompleteDroppedShardSplit(context.Context, int64, map[string]uint64) error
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
		if messageutil.IsSchemaChange(h) {
			collectionID, operation = h.GetCollectionId(), "AlterCollection"
		}
	case message.MessageTypeDropPartition:
		collectionID, operation = message.MustAsBroadcastDropPartitionMessageV1(msg).Header().GetCollectionId(), "DropPartition"
	case message.MessageTypeTruncateCollection:
		collectionID, operation = message.MustAsBroadcastTruncateCollectionMessageV2(msg).Header().GetCollectionId(), "TruncateCollection"
	case message.MessageTypeCreatePartition:
		collectionID, operation = message.MustAsBroadcastCreatePartitionMessageV1(msg).Header().GetCollectionId(), "CreatePartition"
	case message.MessageTypeDropCollection:
		collectionID, operation = message.MustAsBroadcastDropCollectionMessageV1(msg).Header().GetCollectionId(), "DropCollection"
	}
	if operation != "" {
		if err := b.coord.CheckShardSplitOperation(ctx, collectionID, operation); err != nil {
			return nil, err
		}
	}
	return b.BroadcastAPI.Broadcast(ctx, msg)
}

// ApplySplitRouting commits only the routing projection of a collection. DDL
// broadcast locks serialize overlapping splits; other collection fields may
// have changed since DataCoord constructed the image.
func (mt *MetaTable) ApplySplitRouting(ctx context.Context, collectionID int64, source string, image *messagespb.SplitRoutingImage, ts uint64) (*metacache.CollectionInfo, error) {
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
	if image == nil {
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
	} else {
		if len(image.VirtualChannelNames) != len(image.PhysicalChannelNames) {
			return nil, merr.WrapErrDataIntegrityMsg("split routing channel counts differ")
		}
		if _, err := routing.Compile(image.VirtualChannelNames, image.ShardInfos, image.ShardModulus); err != nil {
			return nil, err
		}
		// The allocator and read generation never regress, including after Abort.
		if image.NextVchannelIndex < coll.NextVChannelIndex || image.PublishedShardTopology.GetReadShardEpoch() < coll.PublishedShardTopology.GetReadShardEpoch() {
			return previous, nil
		}
		next.ShardInfos = model.UnmarshalShardInfos(image.VirtualChannelNames, image.PhysicalChannelNames, image.ShardInfos)
		before, after := coll.ShardInfos[source], next.ShardInfos[source]
		if before != nil && after != nil && (before.State == etcdpb.ShardState_ShardRetired && after.State != before.State || before.State == etcdpb.ShardState_ShardNormal && after.State == etcdpb.ShardState_ShardPreparingSplit && coll.NextVChannelIndex == image.NextVchannelIndex) {
			return previous, nil
		}
		next.VirtualChannelNames = slices.Clone(image.VirtualChannelNames)
		next.PhysicalChannelNames = slices.Clone(image.PhysicalChannelNames)
		next.ShardModulus = image.ShardModulus
		next.NextVChannelIndex = image.NextVchannelIndex
		next.PublishedShardTopology = proto.CloneOf(image.PublishedShardTopology)
		if next.PublishedShardTopology != nil {
			next.ShardsNum = int32(len(next.PublishedShardTopology.ReadVchannels))
		}
	}
	next.UpdateTimestamp = max(ts, coll.UpdateTimestamp)
	ctx = contextutil.WithTenantID(ctx, Params.CommonCfg.ClusterName.GetValue())
	if err := mt.catalog.AlterCollection(ctx, coll, next, metastore.MODIFY, next.UpdateTimestamp, false); err != nil {
		return nil, err
	}
	beforeChannels := typeutil.NewSet(coll.VirtualChannelNames...)
	afterChannels := typeutil.NewSet(next.VirtualChannelNames...)
	stats := channel.StaticPChannelStatsManager.MustGet()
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
	oldView, _ = mt.collViews.Get(collectionID)
	mt.setCollectionLocked(next)
	newView, _ = mt.collViews.Get(collectionID)
	return newView, nil
}

func (c *DDLCallback) applySplitAck(ctx context.Context, msg message.BasicMessage, id int64, source string, image *messagespb.SplitRoutingImage, ts, ackTick uint64) error {
	coll, err := c.meta.ApplySplitRouting(ctx, id, source, image, ts)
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

func (c *DDLCallback) prepareSplitV2AckCallback(ctx context.Context, r message.BroadcastResultPrepareSplitMessageV2) error {
	h := r.Message.Header()
	tick := r.Results[h.SourceVchannel].TimeTick
	image := r.Message.MustBody().GetRoutingPostImage()
	if image == nil {
		return merr.WrapErrDataIntegrityMsg("missing PrepareSplit routing image")
	}
	return c.applySplitAck(ctx, r.Message, h.CollectionId, h.SourceVchannel, image, r.GetMaxTimeTick(), tick)
}

func (c *DDLCallback) abortSplitV2AckCallback(ctx context.Context, r message.BroadcastResultAbortSplitMessageV2) error {
	h := r.Message.Header()
	tick := r.Results[h.SourceVchannel].TimeTick
	image := r.Message.MustBody().GetRoutingRollbackImage()
	if image == nil {
		return merr.WrapErrDataIntegrityMsg("missing AbortSplit routing image")
	}
	return c.applySplitAck(ctx, r.Message, h.CollectionId, h.SourceVchannel, image, r.GetMaxTimeTick(), tick)
}

func (c *DDLCallback) activateSplitV2AckCallback(ctx context.Context, r message.BroadcastResultActivateSplitMessageV2) error {
	h := r.Message.Header()
	// The broadcaster waits for all its recipients. Also verify the broadcast
	// covered every participant required to switch this collection.
	if len(h.TargetVchannels) != 2 || h.TargetVchannels[0] == h.TargetVchannels[1] || r.GetControlChannelResult() == nil || r.Results[h.SourceVchannel] == nil {
		return merr.WrapErrDataIntegrityMsg("incomplete ActivateSplit ACK for collection %d", h.CollectionId)
	}
	tick := r.GetMaxTimeTick()
	for _, channel := range h.TargetVchannels {
		ack := r.Results[channel]
		if channel == h.SourceVchannel || ack == nil {
			return merr.WrapErrDataIntegrityMsg("missing ActivateSplit target ACK for %s", channel)
		}
		tick = min(tick, ack.TimeTick)
	}
	image := r.Message.MustBody().GetRoutingPostImage()
	if image == nil {
		return merr.WrapErrDataIntegrityMsg("missing ActivateSplit routing image")
	}
	if err := c.splitCoordinator.CheckSplitActivation(ctx, h.CollectionId, h.SplitTaskId); err != nil {
		return err
	}
	return c.applySplitAck(ctx, r.Message, h.CollectionId, h.SourceVchannel, image, r.GetMaxTimeTick(), tick)
}

// DataCoord calls this only after the local source WAL persists its terminal
// tombstone. The published read epoch was already switched by ActivateSplit.
func (c *Core) PublishRetiredSplitShard(ctx context.Context, t *datapb.ShardSplitTaskInfo) error {
	ts, err := c.tsoAllocator.GenerateTSO(1)
	if err != nil {
		return err
	}
	coll, err := c.meta.ApplySplitRouting(ctx, t.CollectionId, t.SourceVchannel, nil, ts)
	if err != nil || coll == nil {
		return err
	}
	expirations, err := c.getCacheExpireForCollection(ctx, coll.DatabaseName, coll.Schema.GetName())
	if err != nil {
		return err
	}
	return (&DDLCallback{Core: c}).expireCaches(ctx, expirations, coll.UpdateTimestamp)
}
