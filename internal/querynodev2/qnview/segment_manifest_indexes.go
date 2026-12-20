package qnview

import (
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/segmentutil"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/indexparams"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// resolveQueryViewManifestIndexes selects the View's exact index definitions
// and joins them to the artifacts named by the accepted segment snapshot.
func resolveQueryViewManifestIndexes(info *querypb.SegmentLoadInfo, metadata *querypb.QueryViewManifestIndexes, selected map[int64]*indexpb.IndexInfo, manifest *packed.LoadManifest, rootPath string) ([]*querypb.FieldIndexInfo, error) {
	artifacts := make(map[int64]*indexpb.IndexFilePathInfo)
	for _, task := range metadata.GetFinishedTasks() {
		id := task.GetIndexID()
		definition := selected[id]
		if definition == nil {
			continue
		}
		if task.GetSegmentID() != info.GetSegmentID() || task.GetBuildID() <= 0 ||
			task.GetFieldID() != definition.GetFieldID() || artifacts[id] != nil {
			return nil, merr.WrapErrDataIntegrityMsg("invalid finished task for segment %d index %d", info.GetSegmentID(), id)
		}
		artifacts[id] = task
	}

	if len(selected) != 0 {
		entries, err := manifest.Indexes()
		if err != nil {
			return nil, merr.Wrapf(err, "read index artifacts for segment %d", info.GetSegmentID())
		}
		seen := make(map[int64]struct{}, len(entries))
		for _, entry := range entries {
			id := entry.IndexID
			definition := selected[id]
			if definition == nil {
				continue
			}
			if _, duplicate := seen[id]; duplicate || entry.BuildID <= 0 ||
				(id < 0 && !indexparams.IsPKLookupArtifact(id, entry.FieldID, entry.IndexType)) || entry.FieldID != definition.GetFieldID() {
				return nil, merr.WrapErrDataIntegrityMsg("invalid manifest index identity for segment %d index %d", info.GetSegmentID(), id)
			}
			seen[id] = struct{}{}
			artifact, valid := packed.ManifestIndexFilePathInfoForSegment(rootPath, info.GetManifestPath(),
				info.GetCollectionID(), info.GetPartitionID(), info.GetSegmentID(), entry)
			if !valid {
				return nil, merr.WrapErrDataIntegrityMsg("invalid manifest index files for segment %d index %d", info.GetSegmentID(), id)
			}
			if artifacts[id].GetBuildID() < entry.BuildID {
				artifacts[id] = artifact
			}
		}
	}

	indexes := make([]*querypb.FieldIndexInfo, 0, len(artifacts))
	for id, artifact := range artifacts {
		indexes = append(indexes, segmentutil.PackQueryViewFieldIndexInfo(selected[id], artifact))
	}
	return indexes, nil
}
