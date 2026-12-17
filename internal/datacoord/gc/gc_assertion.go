package gc

import (
	"context"
	"path"
	"strconv"
	"strings"

	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Keep precise ownership for snapshot checks even after index records retire.
func (gc *GarbageCollector) resourceFileIdentity(file string) (collectionID, segmentID, buildID int64) {
	collectionID, segmentID, buildID = -1, -1, -1
	// path.Join omits both spellings of the bucket root from object keys.
	prefix := ""
	if root := gc.Option.Cli.RootPath(); root != "" && root != "." {
		prefix = strings.TrimSuffix(root, "/") + "/"
	}
	rel, rooted := strings.CutPrefix(file, prefix)
	if !rooted || path.IsAbs(rel) || strings.HasPrefix(rel, "../") {
		return
	}
	parts := strings.Split(rel, "/")
	if len(parts) < 2 {
		return
	}
	collectionPos, segmentPos, buildPos := -1, -1, -1
	switch parts[0] {
	case common.SegmentInsertLogPath, common.SegmentDeltaLogPath, common.SegmentStatslogPath, common.SegmentBm25LogPath:
		collectionPos, segmentPos = 1, 3
		if len(parts) > 5 && parts[4] == "_index" {
			buildPos = 5
		}
	case common.SegmentIndexV1Path:
		collectionPos, segmentPos, buildPos = 1, 3, 4
	case common.TextIndexPath, common.JSONIndexPath:
		collectionPos, segmentPos, buildPos = 3, 5, 1
	case common.JSONStatsPath:
		collectionPos, segmentPos, buildPos = 4, 6, 2
	case common.SegmentIndexV0Path:
		buildPos = 1
	}
	parse := func(pos int) int64 {
		if pos < 0 || pos >= len(parts) {
			return -1
		}
		id, err := strconv.ParseInt(parts[pos], 10, 64)
		if err != nil || id < 0 {
			return -1
		}
		return id
	}
	collectionID, segmentID, buildID = parse(collectionPos), parse(segmentPos), parse(buildPos)
	if collectionID >= 0 {
		return
	}
	if parts[0] == common.SegmentIndexV0Path && buildID > 0 && gc.Option.IndexMeta != nil {
		_, idx := gc.Option.IndexMeta.CheckCleanSegmentIndex(buildID)
		if idx != nil {
			return idx.CollectionID, idx.SegmentID, buildID
		}
	}
	// A manifest can outlive IndexMeta. Only narrow the owner when the
	// remaining segment row verifies the identity of a complete object key.
	if path.Clean(file) != file {
		return
	}
	n := len(parts)
	if parts[0] == common.SegmentIndexV0Path && buildID > 0 && n == 6 && parse(2) >= 0 && parse(3) >= 0 && parse(4) > 0 {
		if seg, ok := gc.Meta.MetaStore.GetSegment(parse(4)); ok && seg.GetPartitionID() == parse(3) {
			return seg.GetCollectionID(), seg.GetID(), buildID
		}
	}
	// Legacy V2 index keys have a namespace before insert_log. Match the
	// exact base recorded in this segment's manifest, including that namespace.
	if n > 8 && parts[n-8] == common.SegmentInsertLogPath && parts[n-4] == "_index" && parse(n-3) > 0 && parse(n-2) >= 0 {
		seg, ok := gc.Meta.MetaStore.GetSegment(parse(n - 5))
		if ok && seg.GetCollectionID() == parse(n-7) && seg.GetPartitionID() == parse(n-6) {
			base, _, err := packed.UnmarshalManifestPath(seg.GetManifestPath())
			if err == nil && strings.TrimRight(base, "/") == file[:strings.LastIndex(file, "/_index/")] {
				return seg.GetCollectionID(), seg.GetID(), parse(n - 3)
			}
		}
	}
	return
}

func (gc *GarbageCollector) resourceFileProtected(collectionID, segmentID, buildID int64) bool {
	sm := gc.Option.SnapshotMeta
	if sm == nil {
		return false
	}
	if buildID > 0 {
		return sm.IsBuildIDGCBlocked(collectionID, buildID)
	}
	if sm.IsSegmentGCBlocked(collectionID, segmentID) {
		return true
	}
	// With no identity we cannot prove that a committed Snapshot does not own
	// this file. Known paths use the precise segment/build reference sets above.
	return collectionID < 0 && segmentID < 0 && buildID < 0 && sm.SnapshotID2Info != nil && sm.SnapshotID2Info.Len() > 0
}

// Standalone orphan workers admit at execution. A segment/index group
// already holds admission through its catalog update and only rechecks pins.
func (gc *GarbageCollector) removeResourceFile(ctx context.Context, file string) (bool, error) {
	collectionID, segmentID, buildID := gc.resourceFileIdentity(file)
	release, ok := gc.guardIndexGC(collectionID)
	if !ok {
		return false, nil
	}
	defer release()
	return gc.removeAdmittedFile(ctx, file, collectionID, segmentID, buildID)
}

func (gc *GarbageCollector) removeAdmittedFile(ctx context.Context, file string, collectionID, segmentID, buildID int64) (bool, error) {
	if gc.resourceFileProtected(collectionID, segmentID, buildID) {
		return false, nil
	}
	err := gc.Option.Cli.Remove(ctx, file)
	return err == nil, err
}

// v3SegmentGCPrefix has already verified the root and exact segment identity,
// including legacy namespaces. Do not infer a different owner from the path.
func (gc *GarbageCollector) removeResourcePrefix(ctx context.Context, prefix string, collectionID, segmentID int64) error {
	if gc.resourceFileProtected(collectionID, segmentID, -1) {
		return merr.WrapErrServiceNotReadyMsg("snapshot protects segment %d", segmentID)
	}
	return gc.Option.Cli.RemoveWithPrefix(ctx, prefix)
}
