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

package ddl

import (
	"context"
	"sort"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/adaptor"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// createSnapshotV2AckCallback handles the callback for CreateSnapshot DDL message.
// New messages carry the primary's snapshot ID. Old local messages retain
// allocation in SnapshotManager.CreateSnapshot.
func (c *Callbacks) CreateSnapshotV2AckCallback(ctx context.Context, result message.BroadcastResultCreateSnapshotMessageV2) error {
	header := result.Message.Header()
	log := mlog.With(
		mlog.FieldCollectionID(header.CollectionId),
		mlog.String("snapshotName", header.Name),
	)
	log.Info(ctx, "createSnapshotV2AckCallback received")

	versions := make(map[string]*viewpb.DataVersion)
	captures := make(map[string]*datapb.SnapshotShardCapture)
	positions := make([]*msgpb.MsgPosition, 0, len(result.Results))
	for channel, fence := range result.Results {
		if funcutil.IsControlChannel(channel) {
			continue
		}
		if metadata := fence.AckOnceMeta; metadata != nil {
			capture := &datapb.SnapshotShardCapture{}
			if !metadata.MessageIs(capture) {
				return merr.Wrapf(merr.ErrServiceUnimplemented, "unsupported Snapshot AckOnce metadata %s", metadata.GetTypeUrl())
			}
			if err := metadata.UnmarshalTo(capture); err != nil {
				return merr.WrapErrServiceInternalErr(err, "invalid Snapshot AckOnce metadata")
			}
			captures[channel] = capture
		}
		if fence.AckDataVersion != nil {
			versions[channel] = fence.AckDataVersion
		} else if result.Message.BroadcastHeader().DataViewCollectionID > 0 && captures[channel].GetMetadataPath() == "" {
			return merr.WrapErrDataIntegrityMsg("snapshot shard %s has no anchored version or legacy capture", channel)
		}
		positions = append(positions, &msgpb.MsgPosition{
			ChannelName: channel,
			Timestamp:   fence.TimeTick,
			MsgID:       adaptor.MustGetMQWrapperIDFromMessage(fence.LastConfirmedMessageID).Serialize(),
			WALName:     commonpb.WALName(fence.LastConfirmedMessageID.WALName()),
		})
	}
	sort.Slice(positions, func(i, j int) bool { return positions[i].GetChannelName() < positions[j].GetChannelName() })
	var snapshotID int64
	var err error
	if message.IsAckBarrier(result.Message) {
		snapshotID, err = c.SnapshotManager.(*snapshot.Manager).CreateSnapshotFromCaptures(ctx, header.CollectionId,
			header.Name, header.Description, header.CompactionProtectionSeconds, positions, header.GetSnapshotId(), captures, versions)
	} else if header.GetSnapshotId() != 0 {
		snapshotID, err = c.SnapshotManager.(*snapshot.Manager).CreateSnapshotWithID(ctx, header.CollectionId,
			header.Name, header.Description, header.CompactionProtectionSeconds, positions, header.GetSnapshotId())
	} else {
		snapshotID, err = c.SnapshotManager.CreateSnapshot(ctx, header.CollectionId, header.Name, header.Description, header.CompactionProtectionSeconds, positions)
	}
	if err != nil {
		log.Error(ctx, "failed to create snapshot via DDL callback", mlog.Err(err))
		return err
	}

	log.Info(ctx, "snapshot created successfully via DDL callback", mlog.Int64("snapshotID", snapshotID))
	return nil
}

// Each business ACK freezes its local shard before SN can resume suffix Flush.
// CChannel only establishes callback order and has no data to register.
func (c *Callbacks) CreateSnapshotV2AckOnceCallback(ctx context.Context, result message.AckResultCreateSnapshotMessageV2) (proto.Message, error) {
	msg := result.Message
	header := msg.Header()
	if !message.IsAckBarrier(result.Message) || funcutil.IsControlChannel(msg.VChannel()) {
		return nil, nil
	}
	if header.GetSnapshotId() == 0 {
		return nil, merr.WrapErrDataIntegrityMsg("captured snapshot has no ID")
	}
	position := &msgpb.MsgPosition{
		ChannelName: msg.VChannel(), Timestamp: msg.TimeTick(),
		MsgID:   adaptor.MustGetMQWrapperIDFromMessage(msg.LastConfirmedMessageID()).Serialize(),
		WALName: commonpb.WALName(msg.LastConfirmedMessageID().WALName()),
	}
	capture := &datapb.SnapshotShardCapture{
		SnapshotId: header.GetSnapshotId(), CollectionId: header.GetCollectionId(),
		Vchannel: msg.VChannel(), LocalCut: position, SourceTimeTick: msg.TimeTick(),
	}
	if origin := msg.ReplicateHeader(); origin != nil {
		capture.SourceClusterId = origin.ClusterID
		capture.SourceTimeTick = origin.TimeTick
	}
	finished, err := c.SnapshotManager.(*snapshot.Manager).CaptureSnapshotShard(ctx, capture, result.AckDataVersion)
	if err != nil {
		return nil, err
	}
	return finished, nil
}

// dropSnapshotV2AckCallback handles the callback for DropSnapshot DDL message.
//
// Precondition: the service-layer DropSnapshot acquires the (collectionID, snapshotName)
// exclusive resource key lock and does a pin check under that lock before broadcasting.
// PinSnapshotData also takes the same key (shared mode), so no concurrent Pin can add
// pins while this callback runs. Therefore snapshotManager.DropSnapshot is guaranteed
// never to return ErrSnapshotPinned on the originating cluster. On a replica,
// an earlier Restore may still be copying and holding its local source pin.
// Its asynchronous checker releases the pin independently of these resource
// keys, after which the ack scheduler can retry this drop successfully.
func (c *Callbacks) DropSnapshotV2AckCallback(ctx context.Context, result message.BroadcastResultDropSnapshotMessageV2) error {
	header := result.Message.Header()
	log := mlog.With(
		mlog.String("snapshotName", header.Name),
		mlog.FieldCollectionID(header.CollectionId),
		mlog.Int64("snapshotID", header.GetSnapshotId()),
	)
	log.Info(ctx, "dropSnapshotV2AckCallback received")

	var err error
	if header.GetSnapshotId() != 0 {
		err = c.SnapshotManager.(*snapshot.Manager).DropSnapshotWithID(ctx, header.CollectionId, header.Name, header.GetSnapshotId())
	} else {
		// Persisted messages without an ID retain their legacy name lookup.
		err = c.SnapshotManager.DropSnapshot(ctx, header.CollectionId, header.Name)
	}
	if err != nil {
		log.Error(ctx, "failed to drop snapshot via DDL callback", mlog.Err(err))
		if errors.Is(err, merr.ErrSnapshotNotFound) {
			// A missing generation must not delete a newer namesake or block DDL.
			return nil
		}
		return err
	}

	log.Info(ctx, "snapshot dropped successfully via DDL callback")
	return nil
}

// dropSnapshotsByCollectionV2AckCallback handles the callback for DropSnapshotsByCollection DDL message.
// Called during drop collection cascade to clean up all snapshots of the collection.
func (c *Callbacks) DropSnapshotsByCollectionV2AckCallback(ctx context.Context, result message.BroadcastResultDropSnapshotsByCollectionMessageV2) error {
	msg := result.Message
	collectionID := msg.Header().GetCollectionId()

	log := mlog.With(mlog.FieldCollectionID(collectionID))
	log.Info(ctx, "dropSnapshotsByCollectionV2AckCallback received")

	if err := c.SnapshotManager.DropSnapshotsByCollection(ctx, collectionID); err != nil {
		log.Error(ctx, "failed to drop snapshots by collection in callback", mlog.Err(err))
		return err
	}

	log.Info(ctx, "dropSnapshotsByCollectionV2AckCallback completed")
	return nil
}

// restoreSnapshotV2AckCallback handles the callback for RestoreSnapshot DDL message.
// New messages create collection/index metadata and the asynchronous copy job.
// Legacy messages restore data into an already-created collection.
// NOTE: jobID is pre-allocated in RestoreSnapshot and passed via WAL message for idempotency.
func (c *Callbacks) RestoreSnapshotV2AckCallback(ctx context.Context, result message.BroadcastResultRestoreSnapshotMessageV2) error {
	if result.Message.MustBody().GetCollection() != nil {
		if err := c.SnapshotManager.(*snapshot.Manager).ApplyRestoreCollection(ctx, result); err != nil {
			return err
		}
		select {
		case c.NotifyIndexChan <- result.Message.Header().GetCollectionId():
		default:
		}
		return nil
	}
	header := result.Message.Header()
	log := mlog.With(
		mlog.String("snapshotName", header.SnapshotName),
		mlog.FieldCollectionID(header.CollectionId),
		mlog.FieldJobID(header.JobId),
		mlog.Bool("external", header.External),
		mlog.String("snapshotS3Location", snapshotstorage.RedactSnapshotObjectPath(header.SnapshotS3Location)),
		mlog.Bool("externalSpecSet", header.GetExternalSpec() != ""),
	)
	log.Info(ctx, "restoreSnapshotV2AckCallback received")

	// Restore data (create copy segment job)
	// Use the pre-allocated jobID from the WAL message for idempotency
	var (
		jobID int64
		err   error
	)
	if header.GetSnapshotId() != 0 {
		jobID, err = c.SnapshotManager.(*snapshot.Manager).RestoreDataWithID(ctx, header)
	} else if header.GetExternal() {
		// External restores do not have a local snapshot catalog entry or pin.
		// The WAL header carries the metadata URI and external_spec needed to
		// recreate the source storage in the async copy job.
		jobID, err = c.SnapshotManager.RestoreExternalData(
			ctx,
			header.SourceCollectionId,
			header.SnapshotName,
			header.SnapshotS3Location,
			header.CollectionId,
			header.JobId,
			header.GetExternalSpec(),
			header.GetSnapshotFingerprint(),
		)
	} else {
		jobID, err = c.SnapshotManager.RestoreData(
			ctx,
			header.SourceCollectionId,
			header.SnapshotName,
			header.CollectionId,
			header.JobId,
			header.PinId,
		)
	}
	if err != nil {
		log.Error(ctx, "failed to restore data", mlog.Err(err))
		if errors.Is(err, merr.ErrSnapshotNotFound) {
			return nil
		}
		return err
	}

	log.Info(ctx, "restore snapshot callback completed, job created for async execution", mlog.FieldJobID(jobID))
	return nil
}
