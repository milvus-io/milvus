// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const shardSplitRoutingPrepare = datapb.ShardSplitTaskState_ShardSplitPreparing

type SplitCoordinator interface {
	ObserveShardSplitAck(ctx context.Context, msg message.BasicMessage, tick uint64) error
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
	for _, name := range targets {
		stats.AddVChannel(name)
	}
	oldView, _ = mt.collViews.Get(collectionID)
	mt.setCollectionLocked(next)
	newView, _ = mt.collViews.Get(collectionID)
	return newView, nil
}

func (c *DDLCallback) applySplitRoutingAndExpire(
	ctx context.Context,
	id int64,
	op datapb.ShardSplitTaskState,
	source string,
	targets []string,
	ts uint64,
) (*metacache.CollectionInfo, error) {
	coll, err := c.meta.ApplySplitRouting(ctx, id, op, source, targets, ts)
	if err != nil || coll == nil {
		return nil, err
	}
	expirations, err := c.getCacheExpireForCollection(ctx, coll.DatabaseName, coll.Schema.GetName())
	if err != nil {
		return nil, err
	}
	if err = c.expireCaches(ctx, expirations, max(ts, coll.UpdateTimestamp)); err != nil {
		return nil, err
	}
	return coll, nil
}

func (c *DDLCallback) prepareShardSplitV2AckCallback(ctx context.Context, r message.BroadcastResultPrepareShardSplitMessageV2) error {
	h := r.Message.Header()
	if len(h.TargetVchannels) != 2 || r.Results[h.SourceVchannel] == nil {
		return merr.WrapErrDataIntegrityMsg("incomplete PrepareShardSplit ACK for collection %d", h.CollectionId)
	}
	if skip, err := c.checkRestoreDDL(ctx, h.CollectionId, r.Message.MessageType()); skip || err != nil {
		return err
	}
	coll, err := c.applySplitRoutingAndExpire(ctx, h.CollectionId, shardSplitRoutingPrepare, h.SourceVchannel, h.TargetVchannels, r.GetMaxTimeTick())
	if err != nil || coll == nil {
		return err
	}
	tick := r.Results[h.SourceVchannel].TimeTick
	return c.splitCoordinator.ObserveShardSplitAck(ctx, r.Message, tick)
}
