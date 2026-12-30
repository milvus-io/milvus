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

package datacoord

import (
	"cmp"
	"context"
	"maps"
	"reflect"
	"slices"
	"strconv"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/metastore/model"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Reject incompatible live inputs before writing a durable barrier. Check the
// projection too: an unindexed replacement can still serve its retired parents.
func (s *Server) validateSnapshotBases(ctx context.Context, collectionID int64) error {
	if !paramtable.Get().CommonCfg.UseLoonFFI.GetAsBool() {
		return merr.WrapErrOperationNotSupportedMsg("new snapshots require StorageV3 (common.storage.useLoonFFI=true)")
	}
	hasBases := false
	for _, seg := range s.meta.MetaStore.GetSegments(collectionID) {
		if seg.GetLevel() == datapb.SegmentLevel_L0 || seg.GetIsImporting() || seg.GetIsFake() ||
			seg.GetState() == commonpb.SegmentState_Importing || seg.GetState() == commonpb.SegmentState_Dropped {
			continue
		}
		if seg.GetStorageVersion() != storage.StorageV3 {
			return merr.WrapErrOperationNotSupportedMsg("new snapshots require StorageV3, segment %d uses storage version %d", seg.ID, seg.StorageVersion)
		}
		if meta.IsFlushState(seg.State) && (seg.GetNumOfRows() > 0 || len(seg.Binlogs) > 0 || seg.ManifestPath != "") {
			base, version, err := packed.UnmarshalManifestPath(seg.ManifestPath)
			if err != nil || base == "" || version <= 0 {
				return merr.WrapErrServiceNotReadyMsg("snapshot segment %d has no committed StorageV3 manifest", seg.ID)
			}
			hasBases = true
		}
	}
	if !hasBases {
		return nil
	}
	ref, err := s.refreshBroadcastDataView(ctx, collectionID)
	if err != nil {
		return err
	}
	defer ref.Deref()
	for _, shard := range ref.DataView().GetShards() {
		for _, part := range shard.Partitions {
			for i, id := range part.SegmentIds {
				seg, ok := s.meta.MetaStore.GetSegment(id)
				if !ok {
					return merr.WrapErrServiceNotReadyMsg("snapshot base %d changed during validation", id)
				}
				if seg.GetStorageVersion() != storage.StorageV3 || i >= len(part.SegmentManifestVersions) || part.SegmentManifestVersions[i] <= 0 {
					return merr.WrapErrOperationNotSupportedMsg("new snapshots require a versioned StorageV3 base, segment %d has no revision", id)
				}
			}
		}
	}
	return nil
}

// pinBatchSnapshotView pins only the current page. The cluster barrier
// already split L1 and L0. The job prevents replacement of the unvisited
// suffix, so the refreshed view can be read at each original shard cut.
func (s *Server) pinBatchSnapshotView(ctx context.Context, id int64, positions []*msgpb.MsgPosition) (map[string]*message.AppendResult, func(), error) {
	ref, err := s.refreshBroadcastDataView(ctx, id)
	if err != nil {
		return nil, nil, err
	}
	acks := make(map[string]*message.AppendResult, len(positions))
	for _, pos := range positions {
		acks[pos.ChannelName] = &message.AppendResult{TimeTick: pos.Timestamp, DataView: ref.DataView}
	}
	return acks, ref.Deref, nil
}

// GenSnapshotFromDataViews runs in AckAll order. Each shard uses its own
// persisted local version and cut, even if other shards have since advanced.
func (h *ServerHandler) GenSnapshotFromDataViews(ctx context.Context, collectionID int64, positions []*msgpb.MsgPosition, acks map[string]*message.AppendResult) (*snapshotstorage.SnapshotData, error) {
	coll, err := h.s.meta.GetCollectionOrNotFound(collectionID)
	if err != nil {
		return nil, err
	}
	if len(positions) == 0 || len(positions) != len(coll.VChannelNames) {
		return nil, merr.WrapErrDataIntegrityMsg("incomplete snapshot boundaries for collection %d", collectionID)
	}
	info := &datapb.SnapshotInfo{
		CollectionId:         collectionID,
		PartitionIds:         slices.Clone(coll.Partitions),
		ChannelSeekPositions: positions,
		CreateTs:             int64(positions[0].GetTimestamp()),
	}
	data := &snapshotstorage.SnapshotData{SnapshotInfo: info}
	populateSnapshotMetadata(data, coll, h.s.indexMeta.GetIndexesForCollection(collectionID, ""))
	remaining := make(map[string]bool, len(coll.VChannelNames))
	for _, channel := range coll.VChannelNames {
		remaining[channel] = true
	}
	for _, pos := range positions {
		if !remaining[pos.GetChannelName()] || pos.GetTimestamp() == 0 {
			return nil, merr.WrapErrDataIntegrityMsg("invalid snapshot boundary for shard %s", pos.GetChannelName())
		}
		delete(remaining, pos.ChannelName)
		info.CreateTs = min(info.CreateTs, int64(pos.Timestamp))
		if err := h.readSnapshotShard(ctx, data, pos, acks[pos.ChannelName], coll); err != nil {
			return nil, err
		}
	}
	slices.Sort(data.BuildIDs)
	data.BuildIDs = slices.Compact(data.BuildIDs)
	return data, nil
}

func (h *ServerHandler) readSnapshotShard(ctx context.Context, data *snapshotstorage.SnapshotData, cut *msgpb.MsgPosition, ack *message.AppendResult, coll *meta.CollectionInfo) error {
	if ack == nil || ack.DataView == nil {
		return merr.WrapErrDataIntegrityMsg("missing DataView for snapshot shard %s", cut.ChannelName)
	}
	for _, shard := range ack.DataView().GetShards() {
		if shard.GetVchannel() != cut.ChannelName {
			continue
		}
		// Single-collection BARRIERs borrow the exact version saved at ACK.
		// A batch only has a later local view and the original shard cut.
		if err := h.appendSnapshotBases(ctx, data, shard, coll, cut.Timestamp, ack.AckDataVersion == nil); err != nil {
			return err
		}
		// Growing and compacted coverage can each lag independently.
		covered := min(shard.GetGrowingTransformStartAfterTimetick(), shard.GetCompactedTransformStartAfterTimetick())
		return h.appendSnapshotL0(ctx, data, cut, covered, coll.LastTruncateTimeTicks[cut.ChannelName])
	}
	return merr.WrapErrDataIntegrityMsg("pinned DataView has no shard %s", cut.ChannelName)
}

func (h *ServerHandler) appendSnapshotBases(ctx context.Context, data *snapshotstorage.SnapshotData, shard *viewpb.DataViewOfShard, coll *meta.CollectionInfo, cut uint64, lateView bool) error {
	collectionID := data.SnapshotInfo.CollectionId
	truncated := coll.LastTruncateTimeTicks[shard.Vchannel]
	seen := make(map[int64]bool)
	for _, part := range shard.Partitions {
		// A preceding DropPartition can complete after this shard's pin.
		if slices.Contains(coll.DroppingPartitions, part.PartitionId) || len(part.SegmentIds) == 0 {
			continue
		}
		if !slices.Contains(data.SnapshotInfo.PartitionIds, part.PartitionId) {
			return merr.WrapErrDataIntegrityMsg("snapshot shard %s references missing partition %d", shard.Vchannel, part.PartitionId)
		}
		if len(part.SegmentManifestVersions) != len(part.SegmentIds) {
			return merr.WrapErrDataIntegrityMsg("missing manifest revisions for snapshot shard %s partition %d", shard.Vchannel, part.PartitionId)
		}
		infos, definitions, tasks := h.snapshotBaseMetadata(ctx, collectionID, part.SegmentIds)
		for i, id := range part.SegmentIds {
			info := infos[id]
			if info == nil || info.CollectionID != collectionID || info.InsertChannel != shard.Vchannel || info.PartitionID != part.PartitionId || info.Level == datapb.SegmentLevel_L0 {
				return merr.WrapErrDataIntegrityMsg("missing snapshot base %d in shard %s partition %d", id, shard.Vchannel, part.PartitionId)
			}
			if (lateView && meta.SegmentEffectiveTs(info) >= cut) || retiredByTruncate(info, truncated) {
				continue
			}
			seen[id] = true
			if err := h.appendSnapshotBase(ctx, data, info, part.SegmentManifestVersions[i], definitions, tasks[id]); err != nil {
				return err
			}
		}
	}

	// A replica can pin this shard before an earlier CommitImport publishes
	// its bases in AckAll. The pending snapshot prevents new compactions from
	// replacing those imports before this ordered read, even on an empty shard.
	// A private Sort retains CompactionFrom and gets its commit timestamp in
	// AckAll. Compactions after commit normalize row timestamps and clear it.
	eligible := func(seg *datapb.SegmentInfo) bool {
		return seg.GetState() == commonpb.SegmentState_Flushed && !seg.GetIsImporting() && !seg.GetIsFake() && !seg.GetIsInvisible() &&
			seg.GetLevel() != datapb.SegmentLevel_L0 && !seg.GetCreatedByCompaction() &&
			seg.GetCommitTimestamp() != 0 && seg.GetCommitTimestamp() < cut &&
			(len(seg.GetBinlogs()) > 0 || seg.GetManifestPath() != "") &&
			slices.Contains(data.SnapshotInfo.PartitionIds, seg.GetPartitionID()) && !retiredByTruncate(seg, truncated)
	}
	var ids []int64
	h.s.meta.Segments.RangeReused(func(seg *meta.SegmentInfo) bool {
		if !seen[seg.ID] && eligible(seg.SegmentInfo) {
			ids = append(ids, seg.ID)
		}
		return true
	}, meta.WithCollection(collectionID), meta.WithChannel(shard.Vchannel))
	if len(ids) == 0 {
		return nil
	}
	slices.Sort(ids)
	infos, definitions, tasks := h.snapshotBaseMetadata(ctx, collectionID, ids)
	for _, id := range ids {
		info := infos[id]
		if !eligible(info) || info.CollectionID != collectionID || info.InsertChannel != shard.Vchannel {
			return merr.WrapErrDataIntegrityMsg("imported snapshot base %d changed in shard %s", id, shard.Vchannel)
		}
		if h.hasPinnedSnapshotAncestor(info.GetCompactionFrom(), seen) {
			continue
		}
		if info.GetStorageVersion() != storage.StorageV3 || info.GetManifestPath() == "" {
			return merr.WrapErrOperationNotSupportedMsg("snapshot segment %d requires a committed StorageV3 revision", id)
		}
		_, version, err := packed.UnmarshalManifestPath(info.ManifestPath)
		if err != nil {
			return merr.WrapErrDataIntegrityMsg("invalid manifest for imported snapshot base %d", id)
		}
		if err := h.appendSnapshotBase(ctx, data, info, version, definitions, tasks[id]); err != nil {
			return err
		}
	}
	return nil
}

// A pinned fallback parent already supplies the rows of its sorted replacement.
func (h *ServerHandler) hasPinnedSnapshotAncestor(parents []int64, seen map[int64]bool) bool {
	if len(parents) == 0 || len(seen) == 0 {
		return false
	}
	visited := make(map[int64]bool)
	queue := slices.Clone(parents)
	for i := 0; i < len(queue); i++ {
		id := queue[i]
		if seen[id] {
			return true
		}
		if visited[id] {
			continue
		}
		visited[id] = true
		if parent, ok := h.s.meta.MetaStore.GetSegment(id); ok {
			queue = append(queue, parent.GetCompactionFrom()...)
		}
	}
	return false
}

func (h *ServerHandler) snapshotBaseMetadata(ctx context.Context, collectionID int64, ids []int64) (map[int64]*datapb.SegmentInfo, map[int64]*indexpb.IndexInfo, map[int64]map[int64]*model.SegmentIndex) {
	infos := make(map[int64]*datapb.SegmentInfo, len(ids))
	indexes, tasks := h.s.indexMeta.GetQueryViewIndexSnapshot(collectionID, ids, func(id int64, readTasks func()) {
		defer h.s.meta.LockSegments(id)()
		if seg := h.s.meta.GetSegment(ctx, id); seg != nil {
			infos[id] = seg.SegmentInfo
			readTasks()
		}
	})
	return infos, snapshotIndexDefinitions(indexes), tasks
}

// Truncate retires its prefix in AckAll. By Snapshot AckAll the ordered
// collection metadata includes the completed cut,
// even for an older pinned projection or a compacted L0 without a DDL marker.
func retiredByTruncate(seg *datapb.SegmentInfo, tick uint64) bool {
	return tick != 0 && seg.GetState() == commonpb.SegmentState_Dropped &&
		meta.SegmentEffectiveDmlTs(seg) <= tick && meta.SegmentEffectiveTs(seg) <= tick
}

// The barrier splits L0 batches at the cut. A batch may overlap the pinned
// manifest's coverage. If compaction retires it after the ACK, the oldest
// retained Transform frontier still protects its metadata and delta files.
func (h *ServerHandler) appendSnapshotL0(ctx context.Context, data *snapshotstorage.SnapshotData, cut *msgpb.MsgPosition, covered, truncated uint64) error {
	segments := h.s.meta.SelectSegments(ctx, meta.WithCollection(data.SnapshotInfo.CollectionId), meta.WithChannel(cut.ChannelName), meta.SegmentFilterFunc(func(seg *meta.SegmentInfo) bool {
		if seg.GetLevel() != datapb.SegmentLevel_L0 || len(seg.GetDeltalogs()) == 0 || seg.GetIsImporting() || seg.GetState() == commonpb.SegmentState_Importing {
			return false
		}
		if retiredByTruncate(seg.SegmentInfo, truncated) {
			return false
		}
		flushedOrCompacted := seg.GetState() == commonpb.SegmentState_Flushed ||
			(seg.GetState() == commonpb.SegmentState_Dropped && seg.GetCompacted())
		if !flushedOrCompacted {
			return false
		}
		if seg.PartitionID != common.AllPartitionsID && !slices.Contains(data.SnapshotInfo.PartitionIds, seg.PartitionID) {
			return false
		}
		end := meta.SegmentEffectiveDmlTs(seg.SegmentInfo)
		return meta.SegmentEffectiveTs(seg.SegmentInfo) < cut.Timestamp && (end == 0 || end > covered)
	}))
	slices.SortFunc(segments, func(a, b *meta.SegmentInfo) int { return cmp.Compare(a.ID, b.ID) })
	for _, seg := range segments {
		info := seg.Clone().SegmentInfo
		if meta.SegmentEffectiveDmlTs(info) > cut.Timestamp {
			return merr.WrapErrDataIntegrityMsg("L0 segment %d spans snapshot cut %d", info.ID, cut.Timestamp)
		}
		if err := binlog.DecompressBinLogs(info); err != nil {
			return err
		}
		data.Segments = append(data.Segments, h.snapshotDescription(info, nil))
		data.SegmentIDs = append(data.SegmentIDs, info.ID)
	}
	return nil
}

func snapshotIndexDefinitions(indexes []*model.Index) map[int64]*indexpb.IndexInfo {
	definitions := make(map[int64]*indexpb.IndexInfo, len(indexes))
	for _, idx := range indexes {
		// Query views include the implicit PK lookup (-fieldID). It has no
		// user definition in the snapshot and is built locally on restore.
		if idx.IndexID < 0 {
			continue
		}
		definitions[idx.IndexID] = snapshotIndexInfo(idx)
	}
	return definitions
}

func (h *ServerHandler) appendSnapshotBase(ctx context.Context, data *snapshotstorage.SnapshotData, segment *datapb.SegmentInfo, version int64, definitions map[int64]*indexpb.IndexInfo, tasks map[int64]*model.SegmentIndex) error {
	info := proto.CloneOf(segment)
	id := info.GetID()
	var historical []int64
	if version <= 0 || info.StorageVersion != storage.StorageV3 {
		return merr.WrapErrOperationNotSupportedMsg("snapshot segment %d requires a committed StorageV3 revision", id)
	}
	base, current, err := packed.UnmarshalManifestPath(info.GetManifestPath())
	if err != nil || current < version || base == "" {
		return merr.WrapErrDataIntegrityMsg("invalid manifest for snapshot segment %d at revision %d", id, version)
	}
	if current > version {
		historical, err = h.rewindSnapshotBase(ctx, info, packed.MarshalManifestPath(base, version), definitions, tasks)
		if err != nil {
			return err
		}
		data.IndexFilesFromManifest = true
	}
	files, builds, err := collectSnapshotIndexSummaries(info, definitions, tasks, h.s.meta.ChunkManager.RootPath())
	if err != nil {
		return err
	}
	data.IndexFilesFromManifest = data.IndexFilesFromManifest || len(builds) > 0 || h.s.indexMeta.UsesSegmentSummaries()
	if err = binlog.DecompressBinLogs(info); err != nil {
		return err
	}
	data.Segments = append(data.Segments, h.snapshotDescription(info, files))
	data.BuildIDs = append(data.BuildIDs, historical...)
	data.BuildIDs = append(data.BuildIDs, builds...)
	data.SegmentIDs = append(data.SegmentIDs, id)
	return nil
}

// Rewind only detached SegmentMeta and task slots. The pinned manifest owns
// every build it lists, even if a newer catalog build exists for the same ID.
func (h *ServerHandler) rewindSnapshotBase(ctx context.Context, info *datapb.SegmentInfo, pinned string, definitions map[int64]*indexpb.IndexInfo, tasks map[int64]*model.SegmentIndex) ([]int64, error) {
	current := info.ManifestPath
	info.ManifestPath = pinned
	info.IndexSummaries = nil
	cfg := meta.CreateStorageConfig()
	entries, err := h.s.meta.ReadManifestIndexesWithIO(ctx, nil, info.ManifestPath, cfg)
	if err != nil {
		return nil, err
	}
	info.ManifestHasIndex = len(entries) > 0
	var builds []int64
	for _, entry := range entries {
		if definitions[entry.IndexID] == nil {
			continue
		}
		if _, ok := meta.ManifestIndexFilePathInfoForSegment(h.s.meta.ChunkManager.RootPath(), info, entry); !ok {
			return nil, merr.WrapErrDataIntegrityMsg("invalid index in historical manifest of segment %d", info.ID)
		}
		builds = append(builds, entry.BuildID)
		delete(tasks, entry.IndexID)
	}
	maps.DeleteFunc(tasks, func(_ int64, task *model.SegmentIndex) bool {
		return task.ManifestPublished || task.IndexState != commonpb.IndexState_Finished
	})
	stats := info.GetStats()
	if len(tasks) > 0 || stats != nil {
		before, err := packed.ReadManifestColumnGroups(pinned, cfg)
		if err != nil {
			return nil, err
		}
		after, err := packed.ReadManifestColumnGroups(current, cfg)
		if err != nil {
			return nil, err
		}
		if !reflect.DeepEqual(before, after) {
			old, latest := snapshotManifestColumns(before), snapshotManifestColumns(after)
			changed := func(fieldID int64) bool {
				key := strconv.FormatInt(fieldID, 10)
				return old[key] == nil || !reflect.DeepEqual(old[key], latest[key])
			}
			maps.DeleteFunc(tasks, func(id int64, _ *model.SegmentIndex) bool { return changed(definitions[id].GetFieldID()) })
			if stats != nil {
				// Backfill changes file totals. Recover them from the copied
				// revision, retaining row statistics only for unchanged fields.
				stats.InsertBinlogSize, stats.InsertBinlogCount, stats.StatsBinlogSize = 0, 0, 0
				stats.Formats, stats.LoadResource = nil, nil
				remove := func(id, _ int64) bool { return changed(id) }
				maps.DeleteFunc(stats.NullCounts, remove)
				maps.DeleteFunc(stats.ValidElementCounts, remove)
			}
		}
	}
	info.TextStatsLogs, info.JsonKeyStats, err = packed.ReadManifestStatsPlaceholders(ctx, info.ManifestPath, cfg)
	// V3 readers resolve the old revision's columns and deltas from its manifest.
	// Copy restores delta counts and bytes from the files it actually copied.
	if stats != nil {
		stats.DeleteNumRows, stats.UpdateNumRows = 0, 0
		stats.DeltaBinlogCount, stats.DeltaBinlogSize = 0, 0
		stats.DeltaTimestampFrom, stats.DeltaTimestampTo = 0, 0
	}
	info.Binlogs = nil
	info.Deltalogs = nil
	info.Statslogs = nil
	info.Bm25Statslogs = nil
	return builds, err
}

// A backfill can replace a single column in place. Compare its file descriptors
// independently of other columns sharing the same files.
func snapshotManifestColumns(groups []packed.ColumnGroupEntry) map[string][]packed.ColumnGroupEntry {
	columns := make(map[string][]packed.ColumnGroupEntry)
	for _, group := range groups {
		names := group.Columns
		group.Columns = nil
		for _, name := range names {
			columns[name] = append(columns[name], group)
		}
	}
	return columns
}
