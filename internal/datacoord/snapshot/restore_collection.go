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

package snapshot

import (
	"context"
	"maps"
	"slices"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/copysegment"
	dcindex "github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/metastore/model"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// RestoreCollectionManager is wired directly to RootCoord inside Coordinator.
// These operations prepare/apply the one RestoreSnapshot broadcast; none issues
// another creation broadcast or invokes a public DDL RPC.
type RestoreCollectionManager interface {
	PrepareRestoreCollection(context.Context, *milvuspb.CreateCollectionRequest, []string, bool) (*messagespb.RestoreSnapshotMessageBody, func(), error)
	ApplyRestoreCollection(context.Context, message.BroadcastResultRestoreSnapshotMessageV2) error
	CompleteRestoreCollection(context.Context, int64) error
	AbortRestoreCollection(context.Context, int64) error
	IsCollectionDropped(context.Context, int64) (bool, error)
	CheckRestoreTargetAbsent(context.Context, string, string) error
}

type restorePublication struct {
	starts            map[string]uint64
	createsCollection bool
	replicated        bool
	snapshotID        int64
}

func (sm *Manager) broadcastRestoreCollection(ctx context.Context, snapshot *snapshotstorage.SnapshotData, name string, sourceID int64, target, db string, pinID int64, external bool, location, spec string) (int64, error) {
	if err := validateRestoreSnapshotRecipe(snapshot); err != nil {
		return 0, err
	}
	if external {
		if _, err := copysegment.DeriveSnapshotSourceRootURI(location, snapshot.Layout); err != nil {
			return 0, err
		}
	}

	keys := []message.ResourceKey{
		message.NewSharedDBNameResourceKey(db), message.NewExclusiveCollectionNameResourceKey(db, target),
	}
	if !external {
		// Order source acquisition after CreateSnapshot and before DropSnapshot.
		keys = append(keys, message.NewSharedSnapshotNameResourceKey(sourceID, name))
	}
	b, err := broadcast.StartBroadcastWithResourceKeys(ctx, keys...)
	if err != nil {
		return 0, err
	}
	defer b.Close()
	if !external && sm.IsReplicatingCluster != nil {
		if err := sm.checkRestoreReplication(ctx, sourceID, name, snapshot.SnapshotInfo); err != nil {
			return 0, err
		}
	}
	if err := sm.CollectionRestorer.CheckRestoreTargetAbsent(ctx, db, target); !errors.Is(err, merr.ErrCollectionNotFound) {
		return 0, err
	}
	schema := proto.Clone(snapshot.Collection.GetSchema()).(*schemapb.CollectionSchema)
	schema.Name, schema.DbName = target, db
	if err := dcindex.ValidateRestoredIndexes(schema, snapshot.Indexes); err != nil {
		return 0, err
	}
	encoded, err := proto.Marshal(schema)
	if err != nil {
		return 0, err
	}
	properties := snapshot.Collection.GetProperties()
	if len(properties) == 0 {
		properties = schema.GetProperties()
	}
	body, cleanup, err := sm.CollectionRestorer.PrepareRestoreCollection(ctx, &milvuspb.CreateCollectionRequest{
		DbName: db, CollectionName: target, Schema: encoded,
		ShardsNum: int32(snapshot.Collection.GetNumShards()), NumPartitions: snapshot.Collection.GetNumPartitions(),
		ConsistencyLevel: snapshot.Collection.GetConsistencyLevel(), Properties: common.CloneKeyValuePairs(properties),
	}, slices.Collect(maps.Keys(snapshot.Collection.GetPartitions())), external)
	if err != nil {
		return 0, err
	}
	owned := true
	defer func() {
		if owned {
			cleanup()
		}
	}()
	collectionID := body.GetCollectionHeader().GetCollectionId()
	for _, source := range snapshot.Indexes {
		index, err := sm.prepareRestoredIndex(ctx, schema, collectionID, source)
		if err != nil {
			return 0, err
		}
		body.Indexes = append(body.Indexes, model.MarshalIndexModel(index))
	}
	jobID, err := sm.Allocator.AllocID(ctx)
	if err != nil {
		return 0, err
	}
	header := &message.RestoreSnapshotMessageHeader{
		SnapshotName: name, CollectionId: collectionID, JobId: jobID,
		SourceCollectionId: sourceID, PinId: pinID, External: external, SnapshotS3Location: location, ExternalSpec: spec,
		SnapshotId: snapshot.SnapshotInfo.GetId(),
	}
	if external {
		header.SnapshotFingerprint, err = snapshotstorage.SnapshotFingerprint(snapshot)
		if err != nil {
			return 0, err
		}
	}
	msg := message.NewRestoreSnapshotMessageBuilderV2().WithHeader(header).WithBody(body).
		WithBroadcast(body.GetCollection().GetVirtualChannelNames(), message.OptBuildBroadcastAckSyncUp()).MustBuildBroadcast()
	_, err = b.Broadcast(ctx, msg)
	if err != nil && broadcaster.IsBroadcastTaskNotCreated(err) {
		return 0, err
	}
	// The durable broadcast owns the recipe and resource reservations even if
	// the caller stopped waiting. Its callback creates the asynchronous job.
	owned = false
	return jobID, nil
}

// The shared cluster and snapshot-name locks keep the topology and generation
// stable between this check and broadcast. Historical local snapshots lack the flag.
func (sm *Manager) checkRestoreReplication(ctx context.Context, sourceID int64, name string, info *datapb.SnapshotInfo) error {
	replicating, err := sm.IsReplicatingCluster(ctx)
	if err != nil || !replicating {
		return err
	}
	current := info
	if sm.snapshotMeta != nil {
		current, err = sm.snapshotMeta.GetSnapshot(ctx, sourceID, name)
		if err != nil {
			return err
		}
	}
	if current.GetId() != info.GetId() || !current.GetReplicable() {
		return merr.WrapErrAsInputError(merr.WrapErrOperationNotSupportedMsg(
			"restoring local-only snapshot %s is not supported on a replicating cluster", name))
	}
	return nil
}

func (sm *Manager) failedRestoreJob(ctx context.Context, jobID int64) copysegment.CopySegmentJob {
	if sm.copySegmentMeta != nil {
		if job := sm.copySegmentMeta.GetJob(ctx, jobID); job != nil && job.GetState() == datapb.CopySegmentJobState_CopySegmentJobFailed {
			return job
		}
	}
	return nil
}

func (sm *Manager) abortFailedRestoreCollection(ctx context.Context, collectionID int64) error {
	if sm.IndexMeta != nil {
		if err := sm.IndexMeta.MarkIndexAsDeleted(ctx, collectionID, nil); err != nil {
			return err
		}
	}
	return sm.CollectionRestorer.AbortRestoreCollection(ctx, collectionID)
}

func (sm *Manager) ApplyRestoreCollection(ctx context.Context, result message.BroadcastResultRestoreSnapshotMessageV2) error {
	h := result.Message.Header()
	// A crash after persisting Failed can replay this callback even after the
	// target has been swept. Never recreate the collection or its indexes.
	if failed := sm.failedRestoreJob(ctx, h.GetJobId()); failed != nil {
		if failed.GetPinId() > 0 {
			if err := sm.UnpinSnapshotData(ctx, failed.GetPinId()); err != nil {
				return err
			}
		}
		return sm.abortFailedRestoreCollection(ctx, h.GetCollectionId())
	}
	if err := sm.CollectionRestorer.ApplyRestoreCollection(ctx, result); err != nil {
		return err
	}
	for _, index := range result.Message.MustBody().GetIndexes() {
		if err := sm.IndexMeta.CreateIndex(ctx, model.UnmarshalIndexModel(index)); err != nil {
			return err
		}
	}
	starts := make(map[string]uint64)
	for channel, position := range result.Results {
		if !funcutil.IsControlChannel(channel) {
			starts[channel] = position.TimeTick
		}
	}
	_, err := sm.restoreData(ctx, h.GetSourceCollectionId(), h.GetSnapshotName(), h.GetSnapshotS3Location(), h.GetCollectionId(),
		h.GetJobId(), h.GetPinId(), h.GetExternal(), h.GetExternalSpec(), h.GetSnapshotFingerprint(),
		&restorePublication{starts: starts, createsCollection: true, replicated: result.Message.ReplicateHeader() != nil, snapshotID: h.GetSnapshotId()})
	if err == nil && sm.failedRestoreJob(ctx, h.GetJobId()) != nil {
		return sm.abortFailedRestoreCollection(ctx, h.GetCollectionId())
	}
	return err
}

// Check the already loaded recipe before reserving IDs or broadcasting DDL.
// This uses only snapshot metadata; file copying and manifest I/O stay async.
func validateRestoreSnapshotRecipe(snapshot *snapshotstorage.SnapshotData) error {
	partitions := make(map[int64]struct{}, len(snapshot.Collection.GetPartitions()))
	for _, id := range snapshot.Collection.GetPartitions() {
		if _, exists := partitions[id]; exists {
			return merr.WrapErrDataIntegrityMsg("snapshot has duplicate partition ID %d", id)
		}
		partitions[id] = struct{}{}
	}
	if len(snapshot.Segments) == 0 {
		return nil
	}
	channels := make(map[string]struct{}, len(snapshot.Collection.GetVirtualChannelNames()))
	for _, channel := range snapshot.Collection.GetVirtualChannelNames() {
		if _, exists := channels[channel]; exists || channel == "" {
			return merr.WrapErrDataIntegrityMsg("snapshot has invalid or duplicate channel %q", channel)
		}
		channels[channel] = struct{}{}
	}
	if snapshot.Collection.GetNumShards() > 0 && int64(len(channels)) != snapshot.Collection.GetNumShards() {
		return merr.WrapErrDataIntegrityMsg("snapshot shard count %d does not match its %d channels", snapshot.Collection.GetNumShards(), len(channels))
	}
	for _, segment := range snapshot.Segments {
		if _, exists := partitions[segment.GetPartitionId()]; !exists && segment.GetSegmentLevel() != datapb.SegmentLevel_L0 {
			return merr.WrapErrDataIntegrityMsg("snapshot segment %d has unknown partition %d", segment.GetSegmentId(), segment.GetPartitionId())
		}
		if _, exists := channels[segment.GetChannelName()]; !exists {
			return merr.WrapErrDataIntegrityMsg("snapshot segment %d has unknown channel %q", segment.GetSegmentId(), segment.GetChannelName())
		}
		hasManifest := segment.GetStorageVersion() >= storage.StorageV3 && segment.GetManifestPath() != ""
		if len(segment.GetBinlogs()) == 0 && len(segment.GetDeltalogs()) == 0 && !hasManifest {
			return merr.WrapErrDataIntegrityMsg("snapshot segment %d has no insert/delete data", segment.GetSegmentId())
		}
	}
	return nil
}
