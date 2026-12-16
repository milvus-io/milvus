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

	msg := message.NewTruncateCollectionMessageBuilderV2().
		WithHeader(header).
		WithBody(body).
		WithBroadcast(coll.VirtualChannelNames, message.OptBuildBroadcastAckSyncUp()).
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
	if err := c.checkCollectionNotRestoring(ctx, header.CollectionId); err != nil {
		return err
	}

	// Apply the persisted local cuts in CChannel order after earlier imports publish.
	flushTsList := make(map[string]uint64, len(result.Results))
	for channel, ack := range result.Results {
		if !funcutil.IsControlChannel(channel) {
			flushTsList[channel] = ack.TimeTick
		}
	}
	if len(flushTsList) > 0 {
		if err := c.mixCoord.DropSegmentsByTime(ctx, header.CollectionId, flushTsList); err != nil {
			return merr.Wrap(err, "when dropping segments by time")
		}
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

// Guard against compaction across the cut until AckAll records the shard boundaries.
func (c *DDLCallback) truncateCollectionV2AckOnceCallback(ctx context.Context, result message.AckResultTruncateCollectionMessageV2) error {
	msg := result.Message
	if funcutil.IsControlChannel(msg.VChannel()) {
		return nil
	}
	collectionID := msg.Header().CollectionId
	if err := c.meta.BeginTruncateCollection(ctx, collectionID); err != nil {
		if errors.Is(err, errAlterCollectionNotFound) {
			if msg.ReplicateHeader() != nil {
				return merr.WrapErrServiceNotReadyMsg("waiting for collection %d publication before truncate", collectionID)
			}
			return nil
		}
		return merr.Wrap(err, "when beginning truncate collection")
	}
	return nil
}
