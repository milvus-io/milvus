// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//http://www.apache.org/licenses/LICENSE-2.0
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

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	qvresource "github.com/milvus-io/milvus/internal/views/coord/resource"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	pb "github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func (c *Core) broadcastTruncateCollection(ctx context.Context, req *milvuspb.TruncateCollectionRequest) error {
	broadcaster, err := c.startBroadcastWithCollectionLock(ctx, req.GetDbName(), req.GetCollectionName())
	if err != nil {
		return err
	}
	defer broadcaster.Close()

	// get collection info
	coll, err := c.meta.GetCollectionByName(ctx, req.GetDbName(), req.GetCollectionName(), typeutil.MaxTimestamp, false)
	if err != nil {
		return err
	}

	header := &messagespb.TruncateCollectionMessageHeader{
		DbId:         coll.DBID,
		CollectionId: coll.CollectionID,
	}
	body := &messagespb.TruncateCollectionMessageBody{}

	// Keep suffix Flush behind shard retirement; otherwise compaction could
	// merge pre-cut and post-cut data before this shard’s AckOnce drops it.
	msg := message.NewTruncateCollectionMessageBuilderV2().
		WithHeader(header).
		WithBody(body).
		WithBroadcast(coll.VirtualChannelNames, message.OptBuildBroadcastAckBarrier()).
		MustBuildBroadcast()
	if _, err := broadcaster.Broadcast(ctx, msg); err != nil {
		return err
	}
	return nil
}

// truncateCollectionV2AckCallback is called when the truncate collection message is acknowledged
func (c *DDLCallback) truncateCollectionV2AckCallback(ctx context.Context, result message.BroadcastResultTruncateCollectionMessageV2) error {
	msg := result.Message
	header := msg.Header()

	coll, err := c.meta.GetCollectionByID(ctx, "", header.CollectionId, typeutil.MaxTimestamp, true)
	if err != nil && !errors.Is(err, merr.ErrCollectionNotFound) {
		return err
	}
	if err == nil && coll.State == pb.CollectionState_CollectionRestoring {
		return merr.WrapErrServiceNotReadyMsg("collection %d is restoring", header.CollectionId)
	}

	flushTsList := make(map[string]uint64)
	for vchannel, result := range result.Results {
		if funcutil.IsControlChannel(vchannel) {
			continue
		}
		flushTs := result.TimeTick
		flushTsList[vchannel] = flushTs
	}

	// Reconcile legacy tasks whose shard ACK was persisted before shard-local
	// truncation was introduced. Reapplying the same per-channel cut is idempotent.
	if err := c.mixCoord.DropSegmentsByTime(ctx, header.CollectionId, flushTsList); err != nil {
		return merr.Wrap(err, "when dropping segments by time")
	}

	// Publish the post-truncate DataView and wait for serving QueryView handoff.
	if err := qvresource.Resource().Refresh(ctx, header.CollectionId); err != nil {
		return merr.Wrap(err, "when waiting for QueryView handoff")
	}

	if err := c.meta.TruncateCollection(ctx, result); err != nil {
		if errors.Is(err, errAlterCollectionNotFound) {
			mlog.Warn(ctx, "truncate a non-existent collection, ignore it", mlog.FieldMessage(result.Message))
			return nil
		}
		return merr.Wrap(err, "when truncating collection")
	}
	return nil
}

// truncateCollectionV2AckOnceCallback is called when the truncate collection message is acknowledged once
func (c *DDLCallback) truncateCollectionV2AckOnceCallback(ctx context.Context, result message.AckResultTruncateCollectionMessageV2) error {
	msg := result.Message
	if funcutil.IsControlChannel(msg.VChannel()) {
		return nil
	}
	// When the ack callback of truncate collection operation is executing,
	// the compaction and flush operation may be executed in parallel.
	// So if some vchannel flush a new segment which order after the truncate collection operation,
	// the segment should not be dropped, but the compaction may compact it with the segment which order before the truncate collection operation.
	// the new compacted segment can not be dropped as whole, break the design of truncate collection operation.
	// we need to forbid the compaction of current collection here.
	collectionID := msg.Header().CollectionId
	if err := c.meta.BeginTruncateCollection(ctx, collectionID); err != nil {
		if errors.Is(err, errAlterCollectionNotFound) {
			mlog.Warn(ctx, "begin to truncate a non-existent collection, ignore it", mlog.FieldMessage(result.Message))
			return nil
		}
		return merr.Wrap(err, "when beginning truncate collection")
	}
	return c.mixCoord.DropSegmentsByTime(ctx, collectionID, map[string]uint64{msg.VChannel(): msg.TimeTick()})
}
