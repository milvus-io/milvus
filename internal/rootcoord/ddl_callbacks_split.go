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

	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/channel"
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func checkCollectionSplitOperation(coll *model.Collection, op string) error {
	if coll != nil && coll.HasActiveShardSplit() {
		return merr.WrapErrServiceNotReadyMsg("collection %d is splitting: retry %s", coll.CollectionID, op)
	}
	return nil
}

// ApplyPrepareShardSplit deterministically transitions only the routing
// projection of a collection for PrepareShardSplit. DDL broadcast locks
// serialize overlapping splits; concurrent schema/property fields on the
// collection are preserved without carrying a full routing post-image in WAL
// message bodies.
func (mt *MetaTable) ApplyPrepareShardSplit(
	ctx context.Context,
	collectionID int64,
	source string,
	targets [2]string,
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
	nextChannels, nextPChannels, nextInfos, nextModulus, changed, err := routing.ApplyPrepare(
		coll.VirtualChannelNames,
		coll.PhysicalChannelNames,
		coll.MarshalShardInfos(),
		coll.ShardModulus,
		source,
		targets,
	)
	if err != nil {
		return nil, err
	}
	if !changed {
		return previous, nil
	}

	next := coll.Clone()
	next.VirtualChannelNames = nextChannels
	next.PhysicalChannelNames = nextPChannels
	next.ShardModulus = nextModulus
	next.ShardInfos = model.UnmarshalShardInfos(nextChannels, nextPChannels, nextInfos)
	next.ShardsNum = int32(len(routing.PublishedReadVChannels(nextChannels, nextInfos)))
	next.UpdateTimestamp = max(ts, coll.UpdateTimestamp)
	ctx = contextutil.WithTenantID(ctx, Params.CommonCfg.ClusterName.GetValue())
	if err := mt.catalog.AlterCollection(ctx, coll, next, metastore.MODIFY, next.UpdateTimestamp, false); err != nil {
		return nil, err
	}
	if delta := int(next.ShardsNum) - int(coll.ShardsNum); delta != 0 {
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

// PrepareShardSplitV2AckCallback applies the PrepareShardSplit routing update
// in RootCoord and expires Proxy metadata caches.
func (c *Core) PrepareShardSplitV2AckCallback(ctx context.Context, r message.BroadcastResultPrepareShardSplitMessageV2) error {
	return (&DDLCallback{Core: c}).prepareShardSplitV2AckCallback(ctx, r)
}

func (c *DDLCallback) prepareShardSplitV2AckCallback(ctx context.Context, r message.BroadcastResultPrepareShardSplitMessageV2) error {
	h := r.Message.Header()
	if len(h.TargetVchannels) != 2 || r.Results[h.SourceVchannel] == nil {
		return merr.WrapErrDataIntegrityMsg("incomplete PrepareShardSplit ACK for collection %d", h.CollectionId)
	}
	if skip, err := c.checkRestoreDDL(ctx, h.CollectionId, r.Message.MessageType()); skip || err != nil {
		return err
	}
	ts := r.GetMaxTimeTick()
	coll, err := c.meta.ApplyPrepareShardSplit(ctx, h.CollectionId, h.SourceVchannel, [2]string{h.TargetVchannels[0], h.TargetVchannels[1]}, ts)
	if err != nil || coll == nil {
		return err
	}
	expirations, err := c.getCacheExpireForCollection(ctx, coll.DatabaseName, coll.Schema.GetName())
	if err != nil {
		return err
	}
	return c.expireCaches(ctx, expirations, max(ts, coll.UpdateTimestamp))
}
