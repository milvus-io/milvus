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

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/copysegment"
	dcindex "github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore/model"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/channel"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

// RestoreCollectionManager is wired directly to RootCoord inside Coordinator.
// These operations prepare/apply the one RestoreSnapshot broadcast; none issues
// another creation broadcast or invokes a public DDL RPC.
type RestoreCollectionManager interface {
	PrepareRestoreCollection(context.Context, *milvuspb.CreateCollectionRequest, []string, bool) (*messagespb.RestoreSnapshotMessageBody, func(), error)
	ApplyRestoreCollection(context.Context, message.BroadcastResultRestoreSnapshotMessageV2) error
	CompleteRestoreCollection(context.Context, int64) error
	FailRestoreCollection(context.Context, int64) error
	IsCollectionDropped(context.Context, int64) (bool, error)
	CheckRestoreTargetAbsent(context.Context, string, string) error
}

type restorePublication struct {
	starts            map[string]uint64
	createsCollection bool
	snapshotID        int64
}

// StartRestoreSnapshotLock resolves by ID, then rechecks the immutable collection view.
// The same resource keys order source DDL on both clusters through AckAll.
func StartRestoreSnapshotLock(ctx context.Context, m *meta.Meta, sourceID int64, name, db, target string) (broadcaster.BroadcastAPI, error) {
	source := m.GetCollection(sourceID)
	if !source.IsCreated() {
		return nil, merr.WrapErrCollectionNotFound(sourceID)
	}
	sourceDB, sourceName := source.DatabaseName, source.Schema.GetName()
	b, err := broadcast.StartBroadcastWithResourceKeys(ctx,
		message.NewSharedDBNameResourceKey(db), message.NewExclusiveCollectionNameResourceKey(db, target),
		message.NewSharedDBNameResourceKey(sourceDB), message.NewSharedCollectionNameResourceKey(sourceDB, sourceName),
		message.NewSharedSnapshotNameResourceKey(sourceID, name))
	if err != nil {
		return nil, err
	}
	current := m.GetCollection(sourceID)
	if !current.IsCreated() || current.DatabaseName != sourceDB || current.Schema.GetName() != sourceName {
		b.Close()
		return nil, merr.WrapErrServiceNotReadyMsg("source collection %d changed during restore admission", sourceID)
	}
	return b, nil
}

// RestoreSnapshot uses the admission broadcaster for the entire operation.
// Only the durable callback creates local resources and pins snapshot data.
func (sm *Manager) RestoreSnapshot(ctx context.Context, sourceID int64, name, target, db string,
	startRestoreLock StartRestoreLockFunc, _ StartBroadcasterFunc, _ RollbackFunc, _ ValidateResourcesFunc,
) (int64, error) {
	b, err := startRestoreLock(ctx, sourceID, name, db, target)
	if err != nil {
		return 0, err
	}
	defer b.Close()
	if err := sm.CollectionRestorer.CheckRestoreTargetAbsent(ctx, db, target); err != nil {
		return 0, err
	}
	info, err := sm.snapshotMeta.GetSnapshot(ctx, sourceID, name)
	if err != nil {
		return 0, err
	}
	replicating, err := sm.IsReplicatingCluster(ctx)
	if err != nil {
		return 0, err
	}
	if replicating && !info.GetReplicable() {
		return 0, merr.WrapErrAsInputError(merr.WrapErrOperationNotSupportedMsg(
			"restoring local-only snapshot %s is not supported on a replicating cluster", name))
	}
	data, err := sm.snapshotMeta.ReadSnapshotDataByID(ctx, sourceID, name, true, info.GetId())
	if err != nil {
		return 0, merr.Wrap(err, "failed to read snapshot data")
	}
	if data.SnapshotInfo.GetId() != info.GetId() {
		if replicating {
			return 0, merr.WrapErrAsInputError(merr.WrapErrOperationNotSupportedMsg(
				"restoring local-only snapshot %s is not supported on a replicating cluster", name))
		}
		return 0, merr.WrapErrDataIntegrityMsg("snapshot %s generation differs from its catalog", name)
	}
	if err := sm.validateCMEKCompatibility(data, db); err != nil {
		return 0, err
	}
	return sm.broadcastRestoreCollection(ctx, b, data, name, sourceID, target, db, false, "", "")
}

// The caller retains the admission locks until Broadcast takes ownership.
func (sm *Manager) broadcastRestoreCollection(ctx context.Context, b broadcaster.BroadcastAPI, snapshot *snapshotstorage.SnapshotData, name string, sourceID int64, target, db string, external bool, location, spec string) (int64, error) {
	// The restore copies the rows without the writes of the WAL, so the
	// primary key index of the snapshot would miss their keys.
	for _, idx := range snapshot.Indexes {
		if common.GetIndexType(idx.GetIndexParams()) == common.KVIndexType {
			return 0, dcindex.ErrPKIndexRejects("snapshot restore", sourceID)
		}
	}
	if err := validateRestoreSnapshotRecipe(snapshot); err != nil {
		return 0, err
	}
	if external {
		if _, err := copysegment.DeriveSnapshotSourceRootURI(location, snapshot.Layout); err != nil {
			return 0, err
		}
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
		ShardsNum: int32(len(snapshot.Collection.GetVirtualChannelNames())), NumPartitions: snapshot.Collection.GetNumPartitions(),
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
	if src := snapshot.Collection.GetShardRouting(); src != nil {
		mapping, err := snapshotChannelMapping(snapshot.Collection.GetVirtualChannelNames(), body.GetCollection().GetVirtualChannelNames())
		if err != nil {
			return 0, err
		}
		restored, err := remapSnapshotRouting(src, mapping, body.GetCollection().GetVirtualChannelNames())
		if err != nil {
			return 0, err
		}
		body.ShardRouting = restored
	}
	collectionID := body.GetCollectionHeader().GetCollectionId()
	if err := validateRestoreTargetChannels(snapshot.Collection.GetVirtualChannelNames(), body.GetCollection().GetVirtualChannelNames(), collectionID); err != nil {
		return 0, err
	}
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
		SourceCollectionId: sourceID, External: external, SnapshotS3Location: location, ExternalSpec: spec,
	}
	builder := message.NewRestoreSnapshotMessageBuilderV2()
	if external {
		builder.WithUnreplicable()
		header.SnapshotFingerprint, err = snapshotstorage.SnapshotFingerprint(snapshot)
		if err != nil {
			return 0, err
		}
	} else {
		header.SnapshotId = snapshot.SnapshotInfo.GetId()
	}
	msg := builder.WithHeader(header).WithBody(body).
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

func (sm *Manager) ApplyRestoreCollection(ctx context.Context, result message.BroadcastResultRestoreSnapshotMessageV2) error {
	h := result.Message.Header()
	if job := sm.copySegmentMeta.GetJob(ctx, h.GetJobId()); job != nil {
		// A crash can separate a durable failure from its local unpin.
		if job.GetState() == datapb.CopySegmentJobState_CopySegmentJobFailed && job.GetPinId() > 0 {
			return sm.UnpinSnapshotData(ctx, job.GetPinId())
		}
		return nil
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
	publication := &restorePublication{starts: starts, createsCollection: true, snapshotID: h.GetSnapshotId()}
	pinID := h.GetPinId() // Only legacy messages carry a pin acquired before broadcast.
	if !h.GetExternal() && h.GetSnapshotId() > 0 {
		// The durable job owns its pin across unlimited forward retries.
		// Replaying the same WAL recipe between pinning and AddJob reuses it.
		id, active, err := sm.snapshotMeta.PinSnapshotWithID(ctx, h.GetSourceCollectionId(), h.GetSnapshotId(), h.GetSnapshotName(), 0, h.GetJobId())
		if err != nil {
			_, err = sm.handleRestoreSourceError(ctx, h.GetSourceCollectionId(), h.GetSnapshotName(), "", "", h.GetCollectionId(),
				h.GetJobId(), "failed to pin restore snapshot", err, false, 0, publication)
			return err
		}
		pinID = id
		copysegment.SetSnapshotActivePinsGauge(h.GetSourceCollectionId(), h.GetSnapshotName(), active)
	}
	_, err := sm.restoreData(ctx, h.GetSourceCollectionId(), h.GetSnapshotName(), h.GetSnapshotS3Location(), h.GetCollectionId(),
		h.GetJobId(), pinID, h.GetExternal(), h.GetExternalSpec(), h.GetSnapshotFingerprint(),
		publication)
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
	if len(snapshot.Collection.GetVirtualChannelNames()) == 0 {
		return merr.WrapErrDataIntegrityMsg("snapshot has no virtual channels")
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

// GetClusterChannels excludes PChannels that are unavailable in replication.
func validateRestoreTargetChannels(source, target []string, collectionID int64) error {
	if len(target) != len(source) {
		return merr.WrapErrDataIntegrityMsg("restore channel count mismatch: snapshot=%d, target=%d", len(source), len(target))
	}
	available := channel.GetClusterChannels().Channels
	seen := make(map[int]bool, len(target))
	for _, ch := range target {
		pchannel, id, shard, err := funcutil.ParseVChannel(ch)
		if err != nil {
			return err
		}
		if id != collectionID || seen[shard] {
			return merr.WrapErrDataIntegrityMsg("invalid restore target shard %q for collection %d", ch, collectionID)
		}
		seen[shard] = true
		if !slices.Contains(available, pchannel) {
			return merr.WrapErrServiceNotReadyMsg("restore target PChannel %s is not available in replication", pchannel)
		}
	}
	return nil
}

func remapSnapshotRouting(src *datapb.SnapshotShardRouting, mapping map[string]string, targets []string) (*datapb.SnapshotShardRouting, error) {
	byChannel, ok := metautil.IndexShardResidues(src.GetShards())
	if !ok || src.GetShardModulus() == 0 || len(byChannel) != len(mapping) {
		return nil, merr.WrapErrDataIntegrityMsg("snapshot shard routing does not cover the restored channel set")
	}
	byTarget := make(map[string][]uint32, len(mapping))
	for from, to := range mapping {
		residues := byChannel[from]
		if len(residues) == 0 {
			return nil, merr.WrapErrDataIntegrityMsg("snapshot channel %s has no residues", from)
		}
		byTarget[to] = slices.Clone(residues)
	}
	restored := &datapb.SnapshotShardRouting{
		ShardModulus: src.GetShardModulus(),
		Shards:       make([]*datapb.ShardResidues, len(targets)),
	}
	infos := make([]*etcdpb.CollectionShardInfo, len(targets))
	for i, target := range targets {
		residues := byTarget[target]
		restored.Shards[i] = &datapb.ShardResidues{Vchannel: target, Residues: residues}
		infos[i] = &etcdpb.CollectionShardInfo{Residues: residues}
	}
	if _, err := routing.Compile(targets, infos, restored.ShardModulus); err != nil {
		return nil, err
	}
	return restored, nil
}
