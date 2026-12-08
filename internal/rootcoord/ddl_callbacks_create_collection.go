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
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/balance"
	streamingbroadcaster "github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/adaptor"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/ce"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type collectionDataViewCreator interface {
	CreateCollectionDataView(ctx context.Context, collectionID int64, vchannels []string) error
}

type collectionDataViewTransformCreator interface {
	CreateCollectionDataViewWithTransformStarts(ctx context.Context, result message.BroadcastResultCreateCollectionMessageV1) error
}

func (c *Core) broadcastCreateCollectionV1(ctx context.Context, req *milvuspb.CreateCollectionRequest) error {
	schema := &schemapb.CollectionSchema{}
	if err := proto.Unmarshal(req.GetSchema(), schema); err != nil {
		return err
	}
	if req.GetShardsNum() <= 0 {
		req.ShardsNum = common.DefaultShardsNum
	}
	preserveFieldID, exist := funcutil.TryGetAttrByKeyFromRepeatedKV(util.PreserveFieldIdsKey, req.GetProperties())
	if !exist {
		preserveFieldID = "false"
	}
	preserveFieldIDs := preserveFieldID == "true"
	if hasCreateCollectionPartitionKey(schema, req.GetProperties(), preserveFieldIDs) {
		if req.GetNumPartitions() <= 0 {
			req.NumPartitions = common.DefaultPartitionsWithPartitionKey
		}
	} else {
		// we only support to create one partition when partition key is not enabled.
		req.NumPartitions = int64(1)
	}

	mode, err := common.GetExternalCollectionNoRawDataMode(req.GetProperties())
	if err != nil {
		return err
	}

	const topologyConflict = "no-raw-data mode is not supported on a cluster with a replication topology"
	broadcaster, err := c.startBroadcastWithCollectionLock(ctx, req.GetDbName(), req.GetCollectionName())
	if err != nil {
		if mode == "true" && errors.Is(err, streamingbroadcaster.ErrNotPrimary) {
			return merr.WrapErrParameterInvalidMsg(topologyConflict)
		}
		return err
	}
	defer broadcaster.Close()

	if mode == "true" {
		hasTopology, err := hasCrossClusterTopology(ctx)
		if err != nil {
			return err
		}
		if hasTopology {
			return merr.WrapErrParameterInvalidMsg(topologyConflict)
		}
	}

	// prepare and validate the creation collection message.
	createCollectionTask := createCollectionTask{
		Core:   c,
		Req:    req,
		header: &message.CreateCollectionMessageHeader{},
		body: &message.CreateCollectionRequest{
			DbName:           req.GetDbName(),
			CollectionName:   req.GetCollectionName(),
			CollectionSchema: schema,
		},
		preserveFieldID: preserveFieldIDs,
	}
	if err := createCollectionTask.Prepare(ctx); err != nil {
		createCollectionTask.releaseFileResources()
		return err
	}

	// set up the broadcast virtual channels, then make a broadcast message.
	broadcastChannel := make([]string, 0, createCollectionTask.Req.ShardsNum)
	for i := 0; i < int(createCollectionTask.Req.ShardsNum); i++ {
		broadcastChannel = append(broadcastChannel, createCollectionTask.body.VirtualChannelNames[i])
	}
	msg := message.NewCreateCollectionMessageBuilderV1().
		WithHeader(createCollectionTask.header).
		WithBody(createCollectionTask.body).
		WithBroadcast(broadcastChannel).
		MustBuildBroadcast()
	if _, err := broadcaster.Broadcast(ctx, msg); err != nil {
		// Once the broadcast task is created, it will retry until success and owns
		// the reserved refs. If the task was not created, release the reservation.
		if streamingbroadcaster.IsBroadcastTaskNotCreated(err) {
			createCollectionTask.releaseFileResources()
		}
		return err
	}
	return nil
}

func (c *DDLCallback) createCollectionV1AckCallback(ctx context.Context, result message.BroadcastResultCreateCollectionMessageV1) error {
	return c.applyCollectionCreation(ctx, result, etcdpb.CollectionState_CollectionCreated)
}

func (c *DDLCallback) applyCollectionCreation(ctx context.Context, result message.BroadcastResultCreateCollectionMessageV1, state etcdpb.CollectionState) error {
	msg := result.Message
	header := msg.Header()
	body := msg.MustBody()
	mode, err := common.GetExternalCollectionNoRawDataMode(body.GetCollectionSchema().GetProperties())
	if err != nil {
		return merr.WrapErrDataIntegrityMsg("invalid %s in CreateCollection WAL for collection %d", common.ExternalCollectionNoRawDataModeKey, header.GetCollectionId())
	}
	if mode == "true" {
		if msg.ReplicateHeader() != nil {
			return merr.WrapErrDataIntegrityMsg("replicated CreateCollection cannot enable no-raw-data mode")
		}
		hasTopology, err := hasCrossClusterTopology(ctx)
		if err != nil {
			return err
		}
		if hasTopology {
			return merr.WrapErrDataIntegrityMsg("cannot apply no-raw-data collection creation with a replication topology")
		}
	}
	for vchannel, result := range result.Results {
		if !funcutil.IsControlChannel(vchannel) {
			// create shard info when virtual channel is created.
			if err := c.createCollectionShard(ctx, header, body, vchannel, result); err != nil {
				return merr.Wrap(err, "failed to create collection shard")
			}
		}
	}
	creator, ok := c.mixCoord.(collectionDataViewCreator)
	if transformCreator, supportsTransform := c.mixCoord.(collectionDataViewTransformCreator); supportsTransform {
		if err := transformCreator.CreateCollectionDataViewWithTransformStarts(ctx, result); err != nil {
			return merr.Wrap(err, "failed to create collection data view")
		}
	} else if !ok {
		mlog.Warn(ctx, "MixCoord does not support DataView collection creation",
			mlog.FieldCollectionID(header.CollectionId))
	} else if err := creator.CreateCollectionDataView(ctx, header.CollectionId, body.VirtualChannelNames); err != nil {
		return merr.Wrap(err, "failed to create collection data view")
	}
	newCollInfo := newCollectionModelWithMessage(header, body, result)
	newCollInfo.State = state
	if err := c.meta.AddCollection(ctx, newCollInfo); err != nil {
		return merr.Wrap(err, "failed to add collection to meta table")
	}

	return c.ExpireCaches(ctx, ce.NewBuilder().WithLegacyProxyCollectionMetaCache(
		ce.OptLPCMDBName(body.DbName),
		ce.OptLPCMCollectionName(body.CollectionName),
		ce.OptLPCMCollectionID(header.CollectionId),
		ce.OptLPCMMsgType(commonpb.MsgType_CreateCollection)))
}

func hasCrossClusterTopology(ctx context.Context) (bool, error) {
	b, err := balance.GetWithContext(ctx)
	if err != nil {
		return false, err
	}
	assignment, err := b.GetLatestChannelAssignment()
	if err != nil {
		return false, err
	}
	if assignment == nil {
		return false, merr.WrapErrServiceNotReadyMsg("latest channel assignment is unavailable")
	}
	return len(assignment.ReplicateConfiguration.GetCrossClusterTopology()) != 0, nil
}

// HasNoRawDataCollections scans retained metadata after RootCoord initialization.
// Collection models and their schema views share the same properties.
func (c *Core) HasNoRawDataCollections(ctx context.Context) (bool, error) {
	dbs, err := c.meta.ListDatabases(ctx, typeutil.MaxTimestamp)
	if err != nil {
		return false, err
	}
	for _, db := range dbs {
		collections, err := c.meta.ListCollections(ctx, db.Name, typeutil.MaxTimestamp, false)
		if err != nil {
			return false, err
		}
		for _, collection := range collections {
			switch collection.State {
			case etcdpb.CollectionState_CollectionDropping, etcdpb.CollectionState_CollectionDropped:
				continue
			case etcdpb.CollectionState_CollectionCreating, etcdpb.CollectionState_CollectionCreated, etcdpb.CollectionState_CollectionRestoring:
			default:
				return false, merr.WrapErrDataIntegrityMsg("unknown state %d for collection %d", collection.State, collection.CollectionID)
			}
			mode, err := common.GetExternalCollectionNoRawDataMode(collection.Properties)
			if err != nil {
				return false, merr.WrapErrDataIntegrityMsg("invalid %s in collection %d", common.ExternalCollectionNoRawDataModeKey, collection.CollectionID)
			}
			if mode == "true" {
				return true, nil
			}
		}
	}
	return false, nil
}

// ValidateRecoveredNoRawDataReplication runs after metadata is recovered and
// before the coordinator serves requests or applies recovered topology changes.
func (c *Core) ValidateRecoveredNoRawDataReplication(ctx context.Context) error {
	hasTopology, err := hasCrossClusterTopology(ctx)
	if err != nil || !hasTopology {
		return err
	}
	hasMode, err := c.HasNoRawDataCollections(ctx)
	if err != nil {
		return err
	}
	if hasMode {
		return merr.WrapErrDataIntegrityMsg("recovered replication topology conflicts with an existing no-raw-data collection")
	}
	return nil
}

func (c *DDLCallback) createCollectionShard(ctx context.Context, header *message.CreateCollectionMessageHeader, body *message.CreateCollectionRequest, vchannel string, appendResult *message.AppendResult) error {
	// TODO: redundant channel watch by now, remove it in future.
	startPosition, walName := adaptor.MustGetMQWrapperIDAndWALNameFromMessage(appendResult.MessageID)
	// semantically, we should use the last confirmed message id to setup the start position.
	// same as following `newCollectionModelWithMessage`.
	resp, err := c.mixCoord.WatchChannels(ctx, &datapb.WatchChannelsRequest{
		CollectionID:    header.CollectionId,
		ChannelNames:    []string{vchannel},
		StartPositions:  []*commonpb.KeyDataPair{{Key: funcutil.ToPhysicalChannel(vchannel), Data: startPosition.Serialize()}},
		Schema:          body.CollectionSchema,
		CreateTimestamp: appendResult.TimeTick,
		ChannelWalNames: map[string]commonpb.WALName{funcutil.ToPhysicalChannel(vchannel): walName},
	})
	return merr.CheckRPCCall(resp.GetStatus(), err)
}

// newCollectionModelWithMessage creates a collection model with the given message.
func newCollectionModelWithMessage(header *message.CreateCollectionMessageHeader, body *message.CreateCollectionRequest, result message.BroadcastResultCreateCollectionMessageV1) *model.Collection {
	timetick := result.GetControlChannelResult().TimeTick

	// Setup the start position for the vchannels
	newCollInfo := newCollectionModel(header, body, timetick)
	startPosition := make(map[string][]byte, len(body.PhysicalChannelNames))
	for vchannel, appendResult := range result.Results {
		if funcutil.IsControlChannel(vchannel) {
			// use control channel timetick to setup the create time and update timestamp
			newCollInfo.CreateTime = appendResult.TimeTick
			newCollInfo.UpdateTimestamp = appendResult.TimeTick
			for _, partition := range newCollInfo.Partitions {
				partition.PartitionCreatedTimestamp = appendResult.TimeTick
			}
			continue
		}
		startPosition[funcutil.ToPhysicalChannel(vchannel)] = adaptor.MustGetMQWrapperIDFromMessage(appendResult.MessageID).Serialize()
		// semantically, we should use the last confirmed message id to setup the start position, like following:
		//   startPosition := adaptor.MustGetMQWrapperIDFromMessage(appendResult.LastConfirmedMessageID).Serialize()
		// but currently, the zero message id will be serialized to nil if using woodpecker,
		// some code assertions will panic if the start position is nil.
		// so we use the message id here, because the vchannel is created by CreateCollectionMessage,
		// so the message id will promise to consume all message in the vchannel like LastConfirmedMessageID.
	}
	newCollInfo.StartPositions = toKeyDataPairs(startPosition)
	return newCollInfo
}

// newCollectionModel creates a collection model with the given header, body and timestamp.
func newCollectionModel(header *message.CreateCollectionMessageHeader, body *message.CreateCollectionRequest, ts uint64) *model.Collection {
	partitions := make([]*model.Partition, 0, len(body.PartitionIDs))
	for idx, partition := range body.PartitionIDs {
		partitions = append(partitions, &model.Partition{
			PartitionID:               partition,
			PartitionName:             body.PartitionNames[idx],
			PartitionCreatedTimestamp: ts,
			CollectionID:              header.CollectionId,
			State:                     etcdpb.PartitionState_PartitionCreated,
		})
	}
	consistencyLevel, properties := mustConsumeConsistencyLevel(body.CollectionSchema.Properties)
	shardInfos := make(map[string]*model.ShardInfo, len(body.VirtualChannelNames))
	for idx, vchannel := range body.VirtualChannelNames {
		shardInfos[vchannel] = &model.ShardInfo{
			VChannelName:         vchannel,
			PChannelName:         body.PhysicalChannelNames[idx],
			LastTruncateTimeTick: 0,
		}
	}
	return &model.Collection{
		CollectionID:         header.CollectionId,
		DBID:                 header.DbId,
		Name:                 body.CollectionSchema.Name,
		DBName:               body.DbName,
		Description:          body.CollectionSchema.Description,
		AutoID:               body.CollectionSchema.AutoID,
		Fields:               model.CloneFields(body.CollectionSchema.Fields),
		StructArrayFields:    model.UnmarshalStructArrayFieldModels(body.CollectionSchema.StructArrayFields),
		Functions:            model.UnmarshalFunctionModels(body.CollectionSchema.Functions),
		VirtualChannelNames:  body.VirtualChannelNames,
		PhysicalChannelNames: body.PhysicalChannelNames,
		ShardsNum:            int32(len(body.VirtualChannelNames)),
		ConsistencyLevel:     consistencyLevel,
		CreateTime:           ts,
		State:                etcdpb.CollectionState_CollectionCreated,
		Partitions:           partitions,
		Properties:           properties,
		EnableDynamicField:   body.CollectionSchema.EnableDynamicField,
		UpdateTimestamp:      ts,
		SchemaVersion:        body.CollectionSchema.GetVersion(),
		ShardInfos:           shardInfos,
		FileResourceIds:      body.CollectionSchema.GetFileResourceIds(),
		ExternalSource:       body.CollectionSchema.ExternalSource,
		ExternalSpec:         body.CollectionSchema.ExternalSpec,
	}
}

// mustConsumeConsistencyLevel consumes the consistency level from the properties and returns the new properties.
// it panics if the consistency level is not found in the properties, because the consistency level is required.
func mustConsumeConsistencyLevel(properties []*commonpb.KeyValuePair) (commonpb.ConsistencyLevel, []*commonpb.KeyValuePair) {
	ok, consistencyLevel := getConsistencyLevel(properties...)
	if !ok {
		panic(merr.WrapErrServiceInternalMsg("consistency level not found in properties"))
	}
	newProperties := make([]*commonpb.KeyValuePair, 0, len(properties)-1)
	for _, property := range properties {
		if property.Key == common.ConsistencyLevel {
			continue
		}
		newProperties = append(newProperties, property)
	}
	return consistencyLevel, newProperties
}
