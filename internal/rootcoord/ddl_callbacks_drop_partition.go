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
	"fmt"
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/materializedviewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/ce"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func (c *Core) broadcastDropPartition(ctx context.Context, in *milvuspb.DropPartitionRequest) error {
	if in.GetPartitionName() == Params.CommonCfg.DefaultPartitionName.GetValue() {
		return merr.WrapErrParameterInvalidMsg("default partition cannot be deleted")
	}

	broadcaster, err := c.startBroadcastWithAliasOrCollectionLock(ctx, in.GetDbName(), in.GetCollectionName())
	if err != nil {
		return err
	}
	defer broadcaster.Close()

	collMeta, err := c.meta.GetCollectionByName(ctx, in.GetDbName(), in.GetCollectionName(), typeutil.MaxTimestamp, false)
	if err != nil {
		// Is this idempotent?
		return err
	}

	if collMeta.MaterializedView != nil {
		return merr.WrapErrParameterInvalidMsg("materialized view partitions are inherited")
	}
	partID := common.InvalidPartitionID
	for _, partition := range collMeta.Partitions {
		if partition.PartitionName == in.GetPartitionName() {
			partID = partition.PartitionID
			break
		}
	}
	if partID == common.InvalidPartitionID {
		return errIgnoredDropPartition
	}

	if err := c.checkPartitionDrop(collMeta, partID, in.GetPartitionName()); err != nil {
		return err
	}

	channels := make([]string, 0, collMeta.ShardsNum)
	for i := 0; i < int(collMeta.ShardsNum); i++ {
		channels = append(channels, collMeta.VirtualChannelNames[i])
	}

	msg := message.NewDropPartitionMessageBuilderV1().
		WithHeader(&message.DropPartitionMessageHeader{
			CollectionId: collMeta.CollectionID,
			PartitionId:  partID,
		}).
		WithBody(&message.DropPartitionRequest{
			Base: &commonpb.MsgBase{
				MsgType: commonpb.MsgType_DropPartition,
			},
			DbName:         in.GetDbName(),
			CollectionName: in.GetCollectionName(),
			PartitionName:  in.GetPartitionName(),
			DbID:           collMeta.DBID,
			CollectionID:   collMeta.CollectionID,
			PartitionID:    partID,
		}).
		WithBroadcast(channels, message.OptBuildBroadcastAckSyncUp()).
		MustBuildBroadcast()
	_, err = broadcaster.Broadcast(ctx, msg)
	return err
}

// The source lock stabilizes both the inherited mapping and load admissions.
func (c *Core) checkPartitionDrop(source *model.Collection, partID int64, name string) error {
	check := func(coll *model.Collection, partitionID int64) error {
		inUse, err := c.partitionInUse(coll.CollectionID, partitionID)
		if err != nil {
			return err
		}
		if inUse {
			return merr.WrapErrParameterInvalidMsg("partition cannot be dropped, partition is loaded, please release it first: %s.%s", coll.Name, name)
		}
		return nil
	}
	if err := check(source, partID); err != nil {
		return err
	}
	for _, target := range c.meta.ListMaterializedViewsBySource(source.CollectionID, false) {
		inherited := target.MaterializedView.Meta.Partitioning.GetInheritSource()
		if inherited == nil {
			continue
		}
		i := slices.IndexFunc(inherited.Pairs, func(p *materializedviewpb.InheritedPartitionPair) bool { return p.SourcePartitionId == partID })
		if i < 0 {
			return merr.WrapErrServiceInternalMsg("missing inherited partition for %s.%s (source partition %d)", target.Name, name, partID)
		}
		if err := check(target, inherited.Pairs[i].TargetPartitionId); err != nil {
			return err
		}
	}
	return nil
}

func (c *DDLCallback) dropPartitionV1AckCallback(ctx context.Context, result message.BroadcastResultDropPartitionMessageV1) error {
	header := result.Message.Header()
	if err := c.checkCollectionNotRestoring(ctx, header.CollectionId); err != nil {
		return err
	}
	body := result.Message.MustBody()

	// Retire each business shard after earlier CommitImport callbacks publish.
	for vchannel := range result.Results {
		if funcutil.IsControlChannel(vchannel) {
			continue
		}
		if err := c.mixCoord.NotifyDropPartition(ctx, vchannel, header.CollectionId, []int64{header.PartitionId}); err != nil {
			return err
		}
	}
	for _, target := range c.meta.ListMaterializedViewsBySource(header.CollectionId, false) {
		for _, pair := range target.MaterializedView.Meta.Partitioning.GetInheritSource().Pairs {
			if pair.SourcePartitionId != header.PartitionId {
				continue
			}
			for _, channel := range target.VirtualChannelNames {
				if err := c.mixCoord.NotifyDropPartition(ctx, channel, target.CollectionID, []int64{pair.TargetPartitionId}); err != nil {
					return err
				}
			}
			if err := c.meta.UpdateInheritedPartition(ctx, target.CollectionID, header.PartitionId, pair.TargetPartitionId, body.PartitionName, false, result.GetControlChannelResult().TimeTick, result.Results); err != nil {
				return err
			}
		}
		if err := c.ExpireCaches(ctx, ce.NewBuilder().WithLegacyProxyCollectionMetaCache(ce.OptLPCMDBName(body.DbName), ce.OptLPCMPartitionName(body.PartitionName), ce.OptLPCMCollectionID(target.CollectionID), ce.OptLPCMMsgType(commonpb.MsgType_DropPartition))); err != nil {
			return err
		}
	}
	if err := c.meta.DropPartition(ctx, header.CollectionId, header.PartitionId, result.GetControlChannelResult().TimeTick); err != nil {
		return err
	}
	// add the partition tombstone to the sweeper.
	c.tombstoneSweeper.AddTombstone(newPartitionTombstone(c.meta, c.broker, header.CollectionId, header.PartitionId))
	// expire the partition meta cache on proxy.
	return c.ExpireCaches(ctx, ce.NewBuilder().
		WithLegacyProxyCollectionMetaCache(
			ce.OptLPCMDBName(body.DbName),
			ce.OptLPCMCollectionName(body.CollectionName),
			ce.OptLPCMCollectionID(header.CollectionId),
			ce.OptLPCMPartitionName(body.PartitionName),
			ce.OptLPCMMsgType(commonpb.MsgType_DropPartition),
		))
}

// newPartitionTombstone creates a new partition tombstone.
func newPartitionTombstone(meta IMetaTable, broker Broker, collectionID int64, partitionID int64) *partitionTombstone {
	return &partitionTombstone{
		meta:         meta,
		broker:       broker,
		collectionID: collectionID,
		partitionID:  partitionID,
	}
}

type partitionTombstone struct {
	meta         IMetaTable
	broker       Broker
	collectionID int64
	partitionID  int64
}

func (t *partitionTombstone) ID() string {
	return fmt.Sprintf("p:%d:%d", t.collectionID, t.partitionID)
}

func (t *partitionTombstone) ConfirmCanBeRemoved(ctx context.Context) (bool, error) {
	return t.broker.GcConfirm(ctx, t.collectionID, t.partitionID), nil
}

func (t *partitionTombstone) Remove(ctx context.Context) error {
	return t.meta.RemovePartition(ctx, t.collectionID, t.partitionID, 0)
}
