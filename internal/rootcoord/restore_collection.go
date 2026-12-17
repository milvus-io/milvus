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
	"slices"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/proxypb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// PrepareRestoreCollection allocates the complete creation recipe while the
// caller owns the target collection-name broadcast lock. It publishes nothing.
func (c *Core) PrepareRestoreCollection(ctx context.Context, req *milvuspb.CreateCollectionRequest, partitions []string, external bool) (*messagespb.RestoreSnapshotMessageBody, func(), error) {
	schema := &schemapb.CollectionSchema{}
	if err := proto.Unmarshal(req.GetSchema(), schema); err != nil {
		return nil, nil, err
	}
	if req.GetShardsNum() <= 0 {
		req.ShardsNum = common.DefaultShardsNum
	}
	if _, err := typeutil.GetPartitionKeyFieldSchema(schema); err == nil {
		if req.GetNumPartitions() <= 0 {
			req.NumPartitions = common.DefaultPartitionsWithPartitionKey
		}
	} else {
		req.NumPartitions = 1
	}
	// Restored collections reuse the source segments. Keep their stored
	// GEOMETRY defaults and the origin markers of added struct sub-fields.
	task := &createCollectionTask{
		Core: c, Req: req, preserveFieldID: true, fromSnapshot: true,
		restoreAnalyzerDefinitions: !external,
		header:                     &message.CreateCollectionMessageHeader{},
		body:                       &message.CreateCollectionRequest{DbName: req.GetDbName(), CollectionName: req.GetCollectionName(), CollectionSchema: schema},
	}
	if err := task.Prepare(ctx); err != nil {
		task.releaseFileResources()
		return nil, nil, err
	}
	cleanup := task.releaseFileResources
	// Preparation already creates default/partition-key partitions. Include all
	// other snapshot partitions in the same message, with deterministic ordering.
	slices.Sort(partitions)
	for _, name := range partitions {
		if slices.Contains(task.body.PartitionNames, name) {
			continue
		}
		id, err := c.idAllocator.AllocOne()
		if err != nil {
			cleanup()
			return nil, nil, err
		}
		task.body.PartitionNames = append(task.body.PartitionNames, name)
		task.body.PartitionIDs = append(task.body.PartitionIDs, id)
		task.header.PartitionIds = append(task.header.PartitionIds, id)
	}
	if len(task.body.PartitionIDs) > Params.RootCoordCfg.MaxPartitionNum.GetAsInt() {
		cleanup()
		return nil, nil, merr.WrapErrParameterInvalidMsg("snapshot partition count exceeds collection limit")
	}
	// Prepare checks only the default/partition-key partitions. Recheck the
	// complete snapshot recipe before the caller can publish it.
	if err := checkGeneralCapacity(ctx, 1, int64(len(task.body.PartitionIDs)), req.GetShardsNum(), c); err != nil {
		cleanup()
		return nil, nil, err
	}
	return &messagespb.RestoreSnapshotMessageBody{CollectionHeader: task.header, Collection: task.body}, cleanup, nil
}

// ApplyRestoreCollection reuses creation persistence without another broadcast.
func (c *Core) ApplyRestoreCollection(ctx context.Context, result message.BroadcastResultRestoreSnapshotMessageV2) error {
	body := result.Message.MustBody()
	creation := message.NewCreateCollectionMessageBuilderV1().WithHeader(body.GetCollectionHeader()).
		WithBody(body.GetCollection()).WithBroadcast(body.GetCollection().GetVirtualChannelNames()).MustBuildBroadcast()
	callback := &DDLCallback{Core: c}
	return callback.applyCollectionCreation(ctx, message.BroadcastResultCreateCollectionMessageV1{
		Message: message.MustAsBroadcastCreateCollectionMessageV1(creation), Results: result.Results,
	}, etcdpb.CollectionState_CollectionRestoring)
}

func (c *Core) CompleteRestoreCollection(ctx context.Context, collectionID int64) error {
	return c.meta.CompleteRestoreCollection(ctx, collectionID)
}

// AbortRestoreCollection resumes cleanup by ID after a permanent restore
// failure. A retry must not touch a published target or a replacement by name.
func (c *Core) AbortRestoreCollection(ctx context.Context, collectionID int64) error {
	coll, err := c.meta.GetCollectionByID(ctx, "", collectionID, typeutil.MaxTimestamp, true)
	if err == nil && coll.State == etcdpb.CollectionState_CollectionRestoring {
		if err := c.meta.AbortRestoreCollection(ctx, collectionID, coll.CreateTime); err != nil {
			return err
		}
		// Completion may have won the lock after the initial lookup.
		coll, err = c.meta.GetCollectionByID(ctx, "", collectionID, typeutil.MaxTimestamp, true)
	}
	if errors.Is(err, merr.ErrCollectionNotFound) {
		return nil
	}
	if err != nil || coll.State != etcdpb.CollectionState_CollectionDropping {
		return err
	}
	if dropper, ok := c.mixCoord.(collectionDataViewDropper); ok {
		if err := dropper.DropCollectionDataView(ctx, collectionID); err != nil {
			return err
		}
	}
	if c.mixCoord != nil {
		for _, channel := range coll.VirtualChannelNames {
			if err := c.dropVirtualChannel(ctx, channel); err != nil {
				return err
			}
		}
	}
	if c.proxyClientManager != nil {
		if err := c.proxyClientManager.RefreshPolicyInfoCache(ctx, &proxypb.RefreshPolicyInfoCacheRequest{
			OpType: int32(typeutil.CacheRefresh),
		}); err != nil {
			return err
		}
		if err := (&DDLCallback{Core: c}).expireDroppedCollection(ctx, coll.DBName, coll.Name, collectionID); err != nil {
			return err
		}
	}
	// Keep the channel names available for retries until cleanup succeeds.
	if c.tombstoneSweeper != nil {
		c.tombstoneSweeper.AddTombstone(newCollectionTombstone(c.meta, c.broker, collectionID))
	}
	return nil
}

// Restore admission includes unavailable names, which remain reserved on retry.
func (c *Core) CheckRestoreTargetAbsent(ctx context.Context, db, name string) error {
	_, err := c.meta.GetCollectionByName(ctx, db, name, typeutil.MaxTimestamp, true)
	if err == nil {
		return merr.WrapErrParameterInvalidMsg("target collection %s already exists in database %s", name, db)
	}
	return err
}
