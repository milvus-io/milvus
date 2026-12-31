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
	"fmt"

	"github.com/milvus-io/milvus/internal/datacoord/broker"
	"github.com/milvus-io/milvus/internal/datacoord/bulkimport"
	"github.com/milvus-io/milvus/internal/datacoord/externalrefresh"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore/model"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Deps holds what the DDL ack callbacks read.
type Deps struct {
	RefreshImportDataView            func(context.Context, int64) (dataview.DataViewRef, error)
	Meta                             *meta.Meta
	ImportMeta                       bulkimport.ImportMeta
	IndexMeta                        *index.IndexMeta
	SnapshotMeta                     *snapshot.SnapshotMeta
	SnapshotManager                  snapshot.SnapshotManager
	ExternalCollectionRefreshManager externalrefresh.ExternalCollectionRefreshManager
	Broker                           broker.Broker
	NotifyIndexChan                  chan UniqueID
	NotifyPKIndexFailed              func(ctx context.Context, collectionID, indexID int64)
	// CreateImportJobFromAck creates the import job of an acked ImportMessageV1.
	CreateImportJobFromAck      func(ctx context.Context, result message.BroadcastResultImportMessageV1) (*internalpb.ImportResponse, error)
	StageImportChange           func(context.Context, bulkimport.ImportJob, string, []int64, uint64, model.SegmentChangeSource) (bool, error)
	GetImportLoadDemandRecorder func(context.Context, int64) func([]int64)
}

// Callbacks holds the DDL ack callbacks and the helpers they share with the RPC handlers.
type Callbacks struct {
	Deps
}

func (c *Callbacks) checkRestoreDDL(ctx context.Context, collectionID int64, msgType message.MessageType) (bool, error) {
	return c.Meta.GetCollection(collectionID).CheckRestoreDDL(ctx, msgType)
}

func (c *Callbacks) RegisterIndexCallbacks() {
	registry.RegisterCreateIndexV2AckCallback(c.createIndexV2AckCallback)
	registry.RegisterAlterIndexV2AckCallback(c.alterIndexV2AckCallback)
	registry.RegisterDropIndexV2AckCallback(c.dropIndexV2Callback)
}

func (c *Callbacks) RegisterSnapshotCallbacks() {
	registry.RegisterCreateSnapshotV2AckCallback(c.CreateSnapshotV2AckCallback)
	registry.RegisterDropSnapshotV2AckCallback(c.DropSnapshotV2AckCallback)
	registry.RegisterRestoreSnapshotV2AckCallback(c.RestoreSnapshotV2AckCallback)
	registry.RegisterDropSnapshotsByCollectionV2AckCallback(c.DropSnapshotsByCollectionV2AckCallback)
}

func (c *Callbacks) RegisterExternalCollectionCallbacks() {
	registry.RegisterRefreshExternalCollectionV2AckCallback(c.RefreshExternalCollectionV2AckCallback)
}

func (c *Callbacks) RegisterBatchUpdateManifestCallbacks() {
	registry.RegisterBatchUpdateManifestV2AckCallback(c.batchUpdateManifestV2AckCallback)
}

// StartBroadcastWithCollectionID starts a broadcast with collection name.
func (c *Callbacks) StartBroadcastWithCollectionID(ctx context.Context, collectionID int64) (broadcaster.BroadcastAPI, error) {
	coll, err := c.Meta.GetCollectionOrNotFound(collectionID)
	if err != nil {
		return nil, err
	}
	dbName := coll.DatabaseName
	collectionName := coll.Schema.GetName()
	b, err := broadcast.StartBroadcastWithResourceKeys(ctx, message.NewSharedDBNameResourceKey(dbName), message.NewExclusiveCollectionNameResourceKey(dbName, collectionName))
	if err != nil {
		return nil, err
	}
	coll, err = c.Meta.GetCollectionOrNotFound(collectionID)
	if err != nil {
		b.Close()
		return nil, err
	}
	if coll.DatabaseName != dbName || coll.Schema.GetName() != collectionName {
		b.Close()
		return nil, merr.WrapErrServiceNotReadyMsg("collection %d renamed or moved during broadcast admission", collectionID)
	}
	return b, nil
}

// TryStartBroadcastWithCollectionID attempts to acquire the collection broadcast
// lock without blocking. When another broadcast holds a conflicting lock, it
// returns (nil, false, nil) immediately.
func (c *Callbacks) TryStartBroadcastWithCollectionID(ctx context.Context, collectionID int64) (broadcaster.BroadcastAPI, bool, error) {
	coll, err := c.Meta.GetCollectionOrNotFound(collectionID)
	if err != nil {
		return nil, false, err
	}
	dbName := coll.DatabaseName
	collectionName := coll.Schema.GetName()
	b, acquired, err := broadcast.TryStartBroadcastWithResourceKeys(ctx, message.NewSharedDBNameResourceKey(dbName), message.NewExclusiveCollectionNameResourceKey(dbName, collectionName))
	if err != nil || !acquired {
		return nil, false, err
	}
	coll, err = c.Meta.GetCollectionOrNotFound(collectionID)
	if err != nil {
		b.Close()
		return nil, false, err
	}
	if coll.DatabaseName != dbName || coll.Schema.GetName() != collectionName {
		b.Close()
		return nil, false, merr.WrapErrServiceNotReadyMsg("collection %d renamed or moved during broadcast admission", collectionID)
	}
	return b, true, nil
}

// StartLocalFlushBroadcast serializes local collection operations on either role.
// Replicated Drop bypasses these locks; the WAL accepts the admitted local flush
// as an empty flush if Drop removes its shard before it appends.
func (c *Callbacks) StartLocalFlushBroadcast(ctx context.Context, collectionID int64) (broadcaster.BroadcastAPI, error) {
	coll, err := c.Meta.GetCollectionOrNotFound(collectionID)
	if err != nil {
		return nil, err
	}
	dbName := coll.DatabaseName
	collectionName := coll.Schema.GetName()
	b, err := broadcast.StartUnreplicableBroadcastWithResourceKeys(ctx,
		message.NewSharedDBNameResourceKey(dbName),
		message.NewExclusiveCollectionNameResourceKey(dbName, collectionName))
	if err != nil {
		return nil, err
	}
	coll, err = c.Meta.GetCollectionOrNotFound(collectionID)
	if err != nil {
		b.Close()
		return nil, err
	}
	if coll.DatabaseName != dbName || coll.Schema.GetName() != collectionName {
		b.Close()
		return nil, merr.WrapErrServiceNotReadyMsg("collection %d renamed or moved during local flush admission", collectionID)
	}
	return b, nil
}

// StartBroadcastForRestoreSnapshot starts a broadcast for restore snapshot operations.
// It only creates the broadcaster with appropriate resource keys (DB, collection, snapshot)
// without performing resource validation.
// Use this when you need a broadcaster before all resources are created (e.g., for index restoration).
func (c *Callbacks) StartBroadcastForRestoreSnapshot(ctx context.Context, collectionID int64, snapshotName string) (broadcaster.BroadcastAPI, error) {
	coll, err := c.Meta.GetCollectionOrNotFound(collectionID)
	if err != nil {
		return nil, merr.Wrapf(err, "collection %d does not exist", collectionID)
	}
	dbName := coll.DatabaseName
	collectionName := coll.Schema.GetName()

	b, err := broadcast.StartBroadcastWithResourceKeys(
		ctx,
		message.NewSharedDBNameResourceKey(dbName),
		message.NewExclusiveCollectionNameResourceKey(dbName, collectionName),
		message.NewExclusiveSnapshotNameResourceKey(collectionID, snapshotName),
	)
	if err != nil {
		return nil, err
	}

	mlog.Info(ctx, "broadcast started for restore snapshot",
		mlog.FieldCollectionID(collectionID),
		mlog.String("snapshotName", snapshotName))
	return b, nil
}

// StartRestoreSnapshotLock acquires the broadcaster used for the restore itself.
func (c *Callbacks) StartRestoreSnapshotLock(ctx context.Context, sourceID int64, name, db, target string) (broadcaster.BroadcastAPI, error) {
	return snapshot.StartRestoreSnapshotLock(ctx, c.Meta, sourceID, name, db, target)
}

func (c *Callbacks) StartExternalRestoreSnapshotLock(
	ctx context.Context,
	targetDbName, targetCollectionName string,
) (broadcaster.BroadcastAPI, error) {
	// External restore has no source snapshot name to lock in this cluster. The
	// local-only broadcaster holds SharedCluster so both replica roles reach
	// the same topology check before opening foreign storage.
	b, err := broadcast.StartUnreplicableBroadcastWithResourceKeys(
		ctx,
		message.NewSharedDBNameResourceKey(targetDbName),
		message.NewExclusiveCollectionNameResourceKey(targetDbName, targetCollectionName),
	)
	if err != nil {
		return nil, err
	}

	mlog.Info(ctx, "external restore lock acquired",
		mlog.String("targetDbName", targetDbName),
		mlog.String("targetCollectionName", targetCollectionName))
	return b, nil
}

// ValidateRestoreSnapshotResources validates that all required resources exist for restore.
// This includes snapshot, collection, partitions, and indexes.
func (c *Callbacks) ValidateRestoreSnapshotResources(ctx context.Context, collectionID int64, snapshotData *snapshotstorage.SnapshotData) error {
	log := mlog.With(mlog.FieldCollectionID(collectionID))

	// ========== Validate Snapshot Exists ==========
	// Use source collection ID from snapshot data (not the target collectionID parameter)
	// because snapshots are stored under the source collection's namespace.
	sourceCollectionID := snapshotData.SnapshotInfo.GetCollectionId()
	snap, err := c.SnapshotMeta.GetSnapshot(ctx, sourceCollectionID, snapshotData.SnapshotInfo.GetName())
	if err != nil {
		return merr.Wrapf(err, "snapshot %s does not exist for collection %d",
			snapshotData.SnapshotInfo.GetName(), sourceCollectionID)
	}
	log.Info(ctx, "snapshot validated", mlog.String("snapshotName", snap.GetName()))

	return c.ValidateRestoredCollectionResources(ctx, collectionID, snapshotData)
}

// ValidateRestoredCollectionResources validates that the collection, partitions, and indexes of snapshotData exist in collectionID.
func (c *Callbacks) ValidateRestoredCollectionResources(ctx context.Context, collectionID int64, snapshotData *snapshotstorage.SnapshotData) error {
	logger := mlog.With(mlog.Int64("collectionID", collectionID))

	// ========== Validate Collection Exists ==========
	coll, err := c.Meta.GetCollectionOrNotFound(collectionID)
	if err != nil {
		return merr.Wrapf(err, "collection %d does not exist", collectionID)
	}
	dbName := coll.DatabaseName
	collectionName := coll.Schema.GetName()
	logger.Info(ctx, "collection validated",
		mlog.FieldDbName(dbName),
		mlog.FieldCollectionName(collectionName))

	// ========== Validate Partitions Exist ==========
	// Check all snapshot partitions exist
	for partName := range snapshotData.Collection.GetPartitions() {
		if _, ok := coll.LivePartitionID(partName); !ok {
			return merr.WrapErrPartitionNotFound(partName, fmt.Sprintf("partition does not exist in collection %d", collectionID))
		}
	}
	logger.Info(ctx, "partitions validated", mlog.Int("count", len(coll.Partitions)))

	// ========== Validate Indexes Exist ==========
	for _, indexInfo := range snapshotData.Indexes {
		// Check if index exists for this field
		indexes := c.IndexMeta.GetIndexesForCollection(collectionID, "")

		indexFound := false
		for _, idx := range indexes {
			if idx.FieldID == indexInfo.GetFieldID() && idx.IndexName == indexInfo.GetIndexName() {
				indexFound = true
				break
			}
		}
		if !indexFound {
			return merr.WrapErrIndexNotFound(indexInfo.GetIndexName(), fmt.Sprintf("index for field %d does not exist in collection %d", indexInfo.GetFieldID(), collectionID))
		}
	}
	logger.Info(ctx, "indexes validated", mlog.Int("count", len(snapshotData.Indexes)))

	return nil
}
