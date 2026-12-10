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
	"path"
	"slices"
	"strconv"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type shardSnapshotGenerator interface {
	GenSnapshotShard(context.Context, int64, *msgpb.MsgPosition) (*snapshotstorage.SnapshotData, error)
	PopulateSnapshotMetadata(context.Context, *snapshotstorage.SnapshotData) error
}

// CaptureSnapshotShard runs inside the broadcaster's task-owned GC assertion
// and the SN's Flush barrier. The result is persisted by the broadcaster in the
// same task KV write as the shard ACK; no independent capture catalog exists.
func (m *Manager) CaptureSnapshotShard(ctx context.Context, capture *datapb.SnapshotShardCapture) (*datapb.SnapshotShardCapture, error) {
	sm := m.snapshotMeta
	if info, ok := sm.SnapshotID2Info.Get(capture.GetSnapshotId()); ok && info.GetState() == datapb.SnapshotState_SnapshotStateCommitted {
		if info.GetCollectionId() != capture.GetCollectionId() {
			return nil, merr.WrapErrDataIntegrityMsg("captured snapshot collection changed")
		}
		for _, cut := range info.GetChannelSeekPositions() {
			if proto.Equal(cut, capture.GetLocalCut()) {
				return capture, nil
			}
		}
		return nil, merr.WrapErrDataIntegrityMsg("published snapshot does not contain this shard boundary")
	}
	// Restore publishes its asynchronous copy job independently of this Snapshot.
	// Its historical bases must be installed before this shard can be captured.
	if !m.meta.GetCollection(capture.GetCollectionId()).IsCreated() {
		return nil, merr.WrapErrServiceNotReadyMsg("snapshot is waiting for preceding Restore publication")
	}
	generator := m.handler.(shardSnapshotGenerator)
	data, err := generator.GenSnapshotShard(ctx, capture.GetCollectionId(), capture.GetLocalCut())
	if err != nil {
		return nil, err
	}
	data.SnapshotInfo.Id = capture.GetSnapshotId()
	root := path.Join(sm.captureRoot(capture.GetSnapshotId()), capture.GetVchannel(), uuid.NewString())
	metadataPath, _, err := sm.writer.SaveToRootWithSize(ctx, data, root, datapb.SnapshotLayout_SnapshotLayoutReferenced)
	if err != nil {
		return nil, err
	}
	finished := proto.Clone(capture).(*datapb.SnapshotShardCapture)
	finished.MetadataPath = metadataPath
	return finished, nil
}

func (sm *SnapshotMeta) assembleCaptures(ctx context.Context, collectionID, snapshotID int64, positions []*msgpb.MsgPosition, captures map[string]*datapb.SnapshotShardCapture) (*snapshotstorage.SnapshotData, error) {
	result := &snapshotstorage.SnapshotData{}
	manifests := make(map[int64]string)
	seen := make(map[string]bool, len(positions))
	for _, position := range positions {
		channel := position.GetChannelName()
		if seen[channel] {
			return nil, merr.WrapErrDataIntegrityMsg("duplicate snapshot shard capture")
		}
		seen[channel] = true
		capture := captures[channel]
		if capture == nil {
			return nil, merr.WrapErrDataIntegrityMsg("snapshot shard %s has no persisted capture", channel)
		}
		if capture.GetSnapshotId() != snapshotID || capture.GetCollectionId() != collectionID || capture.GetVchannel() != channel || !proto.Equal(capture.GetLocalCut(), position) {
			return nil, merr.WrapErrDataIntegrityMsg("snapshot capture does not match broadcast boundary")
		}
		if capture.GetMetadataPath() == "" {
			return nil, merr.WrapErrDataIntegrityMsg("snapshot shard capture is incomplete")
		}
		data, err := sm.reader.ReadSnapshot(ctx, capture.GetMetadataPath(), true)
		if err != nil {
			return nil, err
		}
		if result.SnapshotInfo == nil {
			result.SnapshotInfo = data.SnapshotInfo
			result.Collection = data.Collection
			result.Layout = data.Layout
		}
		result.Segments = append(result.Segments, data.Segments...)
		result.SegmentIDs = append(result.SegmentIDs, data.SegmentIDs...)
		result.BuildIDs = append(result.BuildIDs, data.BuildIDs...)
		result.IndexFilesFromManifest = result.IndexFilesFromManifest || data.IndexFilesFromManifest
		for _, entry := range data.StorageManifests {
			id, file := entry.GetSegmentId(), entry.GetManifest()
			if previous, exists := manifests[id]; exists {
				if previous != file {
					return nil, merr.WrapErrDataIntegrityMsg("snapshot segment %d has conflicting storage manifests", id)
				}
				continue
			}
			manifests[id] = file
			result.StorageManifests = append(result.StorageManifests, entry)
		}
	}
	if result.SnapshotInfo == nil {
		return nil, merr.WrapErrDataIntegrityMsg("snapshot has no captured shards")
	}
	slices.Sort(result.BuildIDs)
	result.BuildIDs = slices.Compact(result.BuildIDs)
	slices.Sort(result.SegmentIDs)
	result.SegmentIDs = slices.Compact(result.SegmentIDs)
	result.SnapshotInfo.ChannelSeekPositions = positions
	for _, p := range positions {
		result.SnapshotInfo.CreateTs = min(result.SnapshotInfo.CreateTs, int64(p.GetTimestamp()))
	}
	return result, nil
}

func (sm *SnapshotMeta) captureRoot(snapshotID int64) string {
	return path.Join(sm.chunkManager.RootPath(), "snapshot-captures", strconv.FormatInt(snapshotID, 10))
}

// Final Snapshot references must already own the source files. The broadcaster
// still holds the temporary assertion until the task's tombstone is durable.
func (sm *SnapshotMeta) releaseCaptures(ctx context.Context, snapshotID int64) error {
	return sm.chunkManager.RemoveWithPrefix(ctx, sm.captureRoot(snapshotID)+"/")
}
