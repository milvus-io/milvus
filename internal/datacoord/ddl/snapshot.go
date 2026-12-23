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

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/adaptor"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// CreateSnapshotV2AckCallback uses the primary ID or allocates locally for legacy messages.
func (c *Callbacks) CreateSnapshotV2AckCallback(ctx context.Context, result message.BroadcastResultCreateSnapshotMessageV2) error {
	if skip, err := c.checkRestoreDDL(ctx, result.Message.Header().GetCollectionId(), result.Message.MessageType()); skip || err != nil {
		return err
	}
	header := result.Message.Header()
	log := mlog.With(
		mlog.FieldCollectionID(header.CollectionId),
		mlog.String("snapshotName", header.Name),
	)
	log.Info(ctx, "createSnapshotV2AckCallback received")

	var acks map[string]*message.AppendResult
	if header.GetSnapshotId() != 0 && message.IsAckBarrier(result.Message) {
		acks = result.Results
	}
	positions := make([]*msgpb.MsgPosition, 0, len(result.Results))
	for channel, fence := range result.Results {
		if funcutil.IsControlChannel(channel) {
			continue
		}
		if fence == nil || fence.LastConfirmedMessageID == nil || (acks != nil && fence.AckDataVersion == nil) {
			return merr.WrapErrDataIntegrityMsg("incomplete snapshot checkpoint for shard %s", channel)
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
	// Pre-CDC writers allocated IDs for local SYNC_UP messages. Replicable
	// SYNC_UP still needs its generation identity even without pinned views.
	if header.GetSnapshotId() == 0 || (result.Message.IsUnreplicable() && !message.IsAckBarrier(result.Message)) {
		snapshotID, err = c.SnapshotManager.CreateSnapshotWithID(ctx, header.GetSnapshotId(), header.CollectionId, header.Name, header.Description, header.CompactionProtectionSeconds, positions)
	} else {
		snapshotID, err = c.SnapshotManager.CreateSnapshotFromAck(ctx, header, positions, acks, !result.Message.IsUnreplicable())
		// Retrying the same pinned revision cannot upgrade its storage format.
		if errors.Is(err, merr.ErrOperationNotSupported) {
			log.Error(ctx, "skipping snapshot with unsupported base", mlog.Int64("snapshotID", header.GetSnapshotId()), mlog.Err(err))
			return nil
		}
	}
	if err != nil {
		log.Error(ctx, "failed to create snapshot via DDL callback", mlog.Err(err))
		return err
	}

	log.Info(ctx, "snapshot created successfully via DDL callback", mlog.Int64("snapshotID", snapshotID))
	return nil
}

// DropSnapshotV2AckCallback retires the exact generation. A replica can have
// local readers even though the primary checked its pins before broadcasting.
func (c *Callbacks) DropSnapshotV2AckCallback(ctx context.Context, result message.BroadcastResultDropSnapshotMessageV2) error {
	if skip, err := c.checkRestoreDDL(ctx, result.Message.Header().GetCollectionId(), result.Message.MessageType()); skip || err != nil {
		return err
	}
	header := result.Message.Header()
	log := mlog.With(
		mlog.String("snapshotName", header.Name),
		mlog.FieldCollectionID(header.CollectionId),
	)
	log.Info(ctx, "dropSnapshotV2AckCallback received")

	// Delete snapshot using SnapshotManager interface (idempotent)
	if err := c.SnapshotManager.DropSnapshotWithID(ctx, header.CollectionId, header.Name, header.GetSnapshotId()); err != nil {
		log.Error(ctx, "failed to drop snapshot via DDL callback", mlog.Err(err))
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
	if skip, err := c.checkRestoreDDL(ctx, header.GetCollectionId(), result.Message.MessageType()); skip || err != nil {
		return err
	}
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
	if header.GetExternal() {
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
		return err
	}

	log.Info(ctx, "restore snapshot callback completed, job created for async execution", mlog.FieldJobID(jobID))
	return nil
}
