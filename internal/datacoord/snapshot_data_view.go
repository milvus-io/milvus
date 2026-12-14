package datacoord

import (
	"context"
	"maps"
	"reflect"
	"slices"
	"strconv"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/metastore/model"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type snapshotBase struct {
	partition, manifest int64
	cursor              uint64
}

func snapshotShardBases(view *viewpb.DataViewOfCollection, channel string) (map[int64]snapshotBase, uint64, error) {
	for _, shard := range view.GetShards() {
		if shard.GetVchannel() != channel {
			continue
		}
		bases := make(map[int64]snapshotBase)
		for _, part := range shard.GetPartitions() {
			for i, id := range part.GetSegmentIds() {
				bases[id] = snapshotBase{part.PartitionId, part.SegmentManifestVersions[i], part.SegmentTransformStartAfterTimeticks[i]}
			}
		}
		return bases, shard.GetCompactedTransformStartAfterTimetick(), nil
	}
	return nil, 0, merr.WrapErrDataIntegrityMsg("anchored DataView has no shard %s", channel)
}

func (h *ServerHandler) snapshotView(ctx context.Context, id int64, version *viewpb.DataVersion) (dataview.DataViewRef, error) {
	ref, err := h.s.dataViewManager.Get(ctx, id, version)
	if err == nil && ref == nil {
		return nil, merr.WrapErrDataIntegrityMsg("missing DataView %v for snapshot collection %d", version, id)
	}
	return ref, err
}

// CaptureDataViewShard runs under the shard Flush barrier. The same SegmentMeta
// snapshot supplies both base triples and active L0s, including L0 retirement.
func (h *ServerHandler) CaptureDataViewShard(ctx context.Context, c *datapb.SnapshotShardCapture, version *viewpb.DataVersion) (*snapshotstorage.SnapshotData, error) {
	ref, err := h.snapshotView(ctx, c.CollectionId, version)
	if err != nil {
		return nil, err
	}
	defer ref.Deref()
	view := ref.DataView()
	expected, a, err := snapshotShardBases(view, c.Vchannel)
	if err != nil {
		return nil, err
	}
	var legacyIDs []int64
	for id, base := range expected {
		if base.manifest == 0 {
			legacyIDs = append(legacyIDs, id)
		}
	}
	var segments []*meta.SegmentInfo
	var indexes []*model.Index
	var tasks map[int64]map[int64]*model.SegmentIndex
	readSegments := func() { segments = h.s.meta.SnapshotProjectionSegments(c.CollectionId) }
	if len(legacyIDs) == 0 {
		readSegments()
	} else {
		slices.Sort(legacyIDs)
		indexes, tasks = h.s.indexMeta.CaptureSnapshotIndexes(c.CollectionId, legacyIDs, readSegments)
	}
	projected, err := h.s.meta.LoadableProjectionFromSegments(c.CollectionId, view, segments)
	if err != nil {
		return nil, err
	}
	current := make(map[int64]snapshotBase)
	for _, base := range projected {
		if base.VChannel == c.Vchannel {
			current[base.SegmentID] = snapshotBase{base.PartitionID, base.ManifestVersion, base.TransformStartAfterTimetick}
		}
	}
	if !maps.Equal(current, expected) {
		return nil, merr.WrapErrServiceNotReadyMsg("snapshot shard %s changed after DataView reconciliation", c.Vchannel)
	}
	// Known limitation (#56601, Summary L0 Materializer): Mix may publish a fallback
	// parent after an L0 was merged into its unindexed replacement and dropped.
	// The captured parent can then omit those deletes.
	unversioned := make(map[int64]*datapb.SegmentInfo)
	for _, seg := range segments {
		if seg.GetInsertChannel() != c.Vchannel {
			continue
		}
		if base, ok := expected[seg.GetID()]; ok && base.manifest == 0 {
			unversioned[seg.GetID()] = seg.SegmentInfo
		}
		if seg.GetLevel() != datapb.SegmentLevel_L0 || seg.GetState() == commonpb.SegmentState_Dropped ||
			seg.GetState() == commonpb.SegmentState_Importing || seg.GetIsImporting() ||
			len(seg.GetDeltalogs()) == 0 || meta.SegmentEffectiveTs(seg.SegmentInfo) >= c.LocalCut.Timestamp {
			continue
		}
		if a > 0 && seg.GetDmlPosition() != nil && meta.SegmentEffectiveDmlTs(seg.SegmentInfo) <= a {
			continue
		}
		c.L0SegmentIds = append(c.L0SegmentIds, seg.GetID())
	}
	slices.Sort(c.L0SegmentIds)
	c.L0SegmentIds = slices.Compact(c.L0SegmentIds)
	if len(unversioned) == 0 {
		return nil, nil
	}
	data := &snapshotstorage.SnapshotData{SnapshotInfo: &datapb.SnapshotInfo{CollectionId: c.CollectionId, CreateTs: int64(c.LocalCut.Timestamp)}, Collection: &datapb.CollectionDescription{}}
	definitions := snapshotIndexDefinitions(indexes)
	for _, id := range legacyIDs {
		if err := h.appendSnapshotBase(ctx, data, unversioned[id], 0, definitions, tasks[id]); err != nil {
			return nil, err
		}
	}
	return data, nil
}

// ReadDataViewShard completes the captured file inventory from the exact local DataView.
func (h *ServerHandler) ReadDataViewShard(ctx context.Context, c *datapb.SnapshotShardCapture, version *viewpb.DataVersion, data *snapshotstorage.SnapshotData) error {
	ref, err := h.snapshotView(ctx, c.CollectionId, version)
	if err != nil {
		return err
	}
	defer ref.Deref()
	bases, _, err := snapshotShardBases(ref.DataView(), c.Vchannel)
	if err != nil {
		return err
	}
	for _, desc := range data.Segments {
		base, ok := bases[desc.GetSegmentId()]
		if !ok || base.manifest != 0 || desc.GetChannelName() != c.Vchannel || desc.GetPartitionId() != base.partition {
			return merr.WrapErrDataIntegrityMsg("unexpected unversioned snapshot segment %d", desc.GetSegmentId())
		}
		delete(bases, desc.GetSegmentId())
	}
	if len(bases) > 0 {
		ids := slices.Sorted(maps.Keys(bases))
		infos := make(map[int64]*datapb.SegmentInfo, len(ids))
		indexes, tasks := h.s.indexMeta.GetQueryViewIndexSnapshot(c.CollectionId, ids, func(id int64, readTasks func()) {
			defer h.s.meta.LockSegments(id)()
			if seg := h.s.meta.GetSegment(ctx, id); seg != nil {
				infos[id] = seg.SegmentInfo
				readTasks()
			}
		})
		definitions := snapshotIndexDefinitions(indexes)
		for _, id := range ids {
			if bases[id].manifest == 0 {
				return merr.WrapErrDataIntegrityMsg("missing frozen description for segment %d", id)
			}
			info := infos[id]
			if info == nil || info.GetCollectionID() != c.CollectionId || info.GetInsertChannel() != c.Vchannel {
				return merr.WrapErrDataIntegrityMsg("missing snapshot base %d in shard %s", id, c.Vchannel)
			}
			if err := h.appendSnapshotBase(ctx, data, info, bases[id].manifest, definitions, tasks[id]); err != nil {
				return err
			}
		}
	}
	for _, id := range c.L0SegmentIds {
		seg := h.s.meta.GetSegment(ctx, id)
		if seg == nil || seg.GetLevel() != datapb.SegmentLevel_L0 || seg.GetCollectionID() != c.CollectionId || seg.GetInsertChannel() != c.Vchannel {
			return merr.WrapErrDataIntegrityMsg("missing frozen L0 segment %d in shard %s", id, c.Vchannel)
		}
		info := seg.Clone().SegmentInfo
		if err := binlog.DecompressBinLogs(info); err != nil {
			return err
		}
		data.Segments = append(data.Segments, h.snapshotDescription(info, nil, false))
		data.SegmentIDs = append(data.SegmentIDs, id)
	}
	return nil
}

func snapshotIndexDefinitions(indexes []*model.Index) map[int64]*indexpb.IndexInfo {
	definitions := make(map[int64]*indexpb.IndexInfo, len(indexes))
	for _, idx := range indexes {
		definitions[idx.IndexID] = snapshotIndexInfo(idx)
	}
	return definitions
}

func (h *ServerHandler) appendSnapshotBase(ctx context.Context, data *snapshotstorage.SnapshotData, segment *datapb.SegmentInfo, version int64, definitions map[int64]*indexpb.IndexInfo, tasks map[int64]*model.SegmentIndex) error {
	info := proto.CloneOf(segment)
	id := info.GetID()
	var historical []int64
	if version > 0 {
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
	}
	files, builds, err := collectSnapshotIndexSummaries(info, definitions, tasks, h.s.meta.ChunkManager.RootPath())
	if err != nil {
		return err
	}
	data.IndexFilesFromManifest = data.IndexFilesFromManifest || len(builds) > 0 || h.s.indexMeta.UsesSegmentSummaries()
	if err = binlog.DecompressBinLogs(info); err != nil {
		return err
	}
	data.Segments = append(data.Segments, h.snapshotDescription(info, files, h.s.meta.GetCollection(info.GetCollectionID()).IsExternal()))
	data.BuildIDs = append(data.BuildIDs, historical...)
	data.BuildIDs = append(data.BuildIDs, builds...)
	data.SegmentIDs = append(data.SegmentIDs, id)
	if info.ManifestPath != "" {
		data.StorageManifests = append(data.StorageManifests, &datapb.StorageV2SegmentManifest{SegmentId: id, Manifest: info.ManifestPath})
	}
	return nil
}

// Rewind only detached SegmentMeta and task slots. The pinned manifest owns
// every build it lists, even if a newer catalog build exists for the same ID.
func (h *ServerHandler) rewindSnapshotBase(ctx context.Context, info *datapb.SegmentInfo, pinned string, definitions map[int64]*indexpb.IndexInfo, tasks map[int64]*model.SegmentIndex) ([]int64, error) {
	current, sizes := info.ManifestPath, meta.SegmentFieldLogicalSizes(info)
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
			maps.DeleteFunc(sizes.GetFields(), func(id int64, _ *datapb.FieldLogicalSize) bool { return changed(id) })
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
		if len(sizes.GetFields()) > 0 {
			info.FieldLogicalSizesManifest = pinned
		}
	}
	info.TextStatsLogs, info.JsonKeyStats, err = packed.ReadManifestStatsPlaceholders(ctx, info.ManifestPath, cfg)
	// V3 readers resolve the old revision's columns and deltas from its manifest.
	// Copy restores delete counts and bytes from the files it actually copied.
	if stats != nil {
		stats.DeleteNumRows, stats.DeltaBinlogCount, stats.DeltaBinlogSize = 0, 0, 0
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
