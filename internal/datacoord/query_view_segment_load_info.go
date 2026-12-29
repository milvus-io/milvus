package datacoord

import (
	"context"
	"fmt"

	"github.com/samber/lo"
	"golang.org/x/sync/errgroup"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/segmentutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// captureLoadIndexSnapshot takes the field-index read lock before each segment
// writer lock, matching column replacement and manifest publication.
func (s *Server) captureLoadIndexSnapshot(ctx context.Context, collectionID int64, segmentIDs []int64) (
	[]*model.Index, map[int64]map[int64]*model.SegmentIndex, map[int64]*meta.SegmentInfo,
) {
	segments := make(map[int64]*meta.SegmentInfo, len(segmentIDs))
	indexes, tasks := s.indexMeta.GetQueryViewIndexSnapshot(collectionID, segmentIDs, func(id int64, readTasks func()) {
		defer s.meta.LockSegments(id)()
		segments[id] = s.meta.GetSegment(ctx, id)
		readTasks()
	})
	return indexes, tasks, segments
}

func (s *Server) GetQueryViewSegmentLoadInfos(ctx context.Context, collectionID int64, segmentIDs []int64, indexMode types.QueryViewIndexMode) ([]*querypb.QueryViewSegmentLoadInfoResult, []*indexpb.IndexInfo, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return nil, nil, err
	}
	if collectionID == 0 {
		return nil, nil, merr.WrapErrParameterInvalidMsg("collection id is zero")
	}
	if len(segmentIDs) == 0 {
		return nil, nil, nil
	}

	if indexMode == types.QueryViewIndexResolveLocally {
		collection := s.meta.GetCollection(collectionID)
		if collection == nil || collection.Schema == nil || typeutil.IsExternalCollection(collection.Schema) {
			indexMode = types.QueryViewIndexFull
		}
	}

	segmentIDs = lo.Uniq(segmentIDs)
	indexes, segmentIndexes, segments := s.captureLoadIndexSnapshot(ctx, collectionID, segmentIDs)
	indexInfos := packQueryViewCollectionIndexInfos(indexes)
	results := make([]*querypb.QueryViewSegmentLoadInfoResult, len(segmentIDs))
	liveIndexes := lo.SliceToMap(indexInfos, func(index *indexpb.IndexInfo) (int64, *indexpb.IndexInfo) {
		return index.GetIndexID(), index
	})
	load := func(i int, segmentID int64) {
		info, indexes, err := s.getQueryViewSegmentLoadInfo(ctx, collectionID, segmentID, segments[segmentID], liveIndexes, segmentIndexes[segmentID], indexMode)
		results[i] = &querypb.QueryViewSegmentLoadInfoResult{
			SegmentID: segmentID, Status: merr.Status(err), LoadInfo: info, ManifestIndexes: indexes,
		}
	}
	if indexMode != types.QueryViewIndexMetadataOnly && len(segmentIDs) > 1 {
		// Full load metadata may require I/O even when local resolution was requested.
		// A failed segment keeps its own status and does not cancel its siblings.
		var group errgroup.Group
		group.SetLimit(meta.SegmentIndexManifestReadConcurrency())
		for i, segmentID := range segmentIDs {
			group.Go(func() error {
				load(i, segmentID)
				return nil
			})
		}
		_ = group.Wait()
	} else {
		for i, segmentID := range segmentIDs {
			load(i, segmentID)
		}
	}
	return results, indexInfos, nil
}

func (s *Server) getQueryViewSegmentLoadInfo(ctx context.Context, collectionID, segmentID int64, segment *meta.SegmentInfo, indexInfos map[int64]*indexpb.IndexInfo, segmentIndexes map[int64]*model.SegmentIndex, indexMode types.QueryViewIndexMode) (*querypb.SegmentLoadInfo, *querypb.QueryViewManifestIndexes, error) {
	if segment == nil {
		return nil, nil, merr.WrapErrSegmentNotFound(segmentID, "missing segment info for query view")
	}
	if segment.GetCollectionID() != collectionID {
		return nil, nil, merr.WrapErrSegmentNotFound(segmentID, fmt.Sprintf("segment does not belong to collection %d", collectionID))
	}
	if segment.GetTransformStartAfterTimetick() == 0 {
		return nil, nil, merr.WrapErrServiceNotReadyMsg("segment %d has no certified transform replay cursor", segmentID)
	}
	if unmaterialized, err := s.hasUnmaterializedStandaloneL0(ctx, segment); err != nil {
		return nil, nil, err
	} else if unmaterialized {
		return nil, nil, merr.WrapErrServiceNotReadyMsg("segment %d has unmaterialized standalone L0 deletes", segmentID)
	}
	var manifestIndexes *querypb.QueryViewManifestIndexes
	includeIndexFiles := indexMode != types.QueryViewIndexMetadataOnly
	var err error
	switch {
	case indexMode == types.QueryViewIndexMetadataOnly:
		live := func(indexID int64) bool { return indexInfos[indexID] != nil }
		segmentIndexes, _, err = meta.MergeSegmentIndexSummaries(segment.SegmentInfo, segmentIndexes, live)
	case indexMode == types.QueryViewIndexResolveLocally && segment.GetStorageVersion() == storage.StorageV3 &&
		segment.GetLevel() != datapb.SegmentLevel_L0 && segment.GetManifestPath() != "":
		manifestIndexes, err = s.packQueryViewManifestIndexes(segment.SegmentInfo, indexInfos, segmentIndexes)
		segmentIndexes = nil
	default:
		segmentIndexes, err = s.meta.ResolveSegmentIndexes(ctx, segment.SegmentInfo, segmentIndexes, indexInfos)
	}
	if err != nil {
		return nil, nil, err
	}
	cloned := segment.Clone()
	segmentutil.ReCalcRowCount(segment.SegmentInfo, cloned.SegmentInfo)
	meta.ClearFieldLogicalSizes(cloned.SegmentInfo)
	// Expand compressed log IDs on the snapshot, preserving the compact
	// representation in the metadata cache.
	if err := binlog.DecompressBinLogs(cloned.SegmentInfo); err != nil {
		return nil, nil, merr.Wrapf(err, "expand query view binlogs for segment %d", segmentID)
	}
	info, err := s.packQueryViewSegmentLoadInfo(cloned.SegmentInfo, indexInfos, segmentIndexes, includeIndexFiles)
	return info, manifestIndexes, err
}

// hasUnmaterializedStandaloneL0 reports whether any live visible standalone L0
// segment on the same collection and channel (matching partition or
// AllPartitionsID) still carries unmaterialized deletes for segment.
// QueryView intentionally excludes standalone L0 segments, so loading must
// wait until L0 deletes are materialized into the target data segment.
func (s *Server) hasUnmaterializedStandaloneL0(ctx context.Context, segment *meta.SegmentInfo) (bool, error) {
	if s.meta == nil || s.meta.Segments == nil || segment == nil || segment.GetLevel() == datapb.SegmentLevel_L0 {
		return false, nil
	}
	for _, candidate := range s.meta.SelectSegments(ctx,
		meta.WithCollection(segment.GetCollectionID()),
		meta.WithChannel(segment.GetInsertChannel())) {
		if candidate == nil || candidate.GetLevel() != datapb.SegmentLevel_L0 ||
			!meta.IsFlushState(candidate.GetState()) || candidate.GetIsImporting() || candidate.GetIsInvisible() {
			continue
		}
		if candidate.GetPartitionID() != common.AllPartitionsID && candidate.GetPartitionID() != segment.GetPartitionID() {
			continue
		}
		if len(candidate.GetDeltalogs()) > 0 {
			return true, nil
		}
		if candidate.GetManifestPath() != "" {
			committed, err := meta.HasCommittedManifest(candidate)
			if err != nil {
				return false, err
			}
			if committed {
				return true, nil
			}
		}
	}
	return false, nil
}

// packQueryViewManifestIndexes sends the catalog side of local resolution.
// QueryNode gets the manifest side from the accepted revision.
func (s *Server) packQueryViewManifestIndexes(segment *datapb.SegmentInfo, definitions map[int64]*indexpb.IndexInfo, tasks map[int64]*model.SegmentIndex) (*querypb.QueryViewManifestIndexes, error) {
	result := &querypb.QueryViewManifestIndexes{}
	for id, task := range tasks {
		definition := definitions[id]
		if definition == nil || task == nil || task.IsDeleted || task.IndexState != commonpb.IndexState_Finished {
			continue
		}
		artifact := indexFilePathInfo(segment.GetID(), task, definition, nil)
		filePaths, err := meta.SegmentIndexFilePaths(s.meta.ChunkManager.RootPath(), task, segment)
		if err != nil {
			return nil, merr.Wrap(err, "resolve query view index files")
		}
		artifact.IndexFilePaths = filePaths
		result.FinishedTasks = append(result.FinishedTasks, artifact)
	}
	return result, nil
}

func (s *Server) packQueryViewSegmentLoadInfo(segment *datapb.SegmentInfo, indexInfos map[int64]*indexpb.IndexInfo, segmentIndexes map[int64]*model.SegmentIndex, includeIndexFiles bool) (*querypb.SegmentLoadInfo, error) {
	fieldIndexes, err := s.packQueryViewFieldIndexInfos(segment, segmentIndexes, indexInfos, includeIndexFiles)
	if err != nil {
		return nil, err
	}
	loadInfo := &querypb.SegmentLoadInfo{
		SegmentID:                   segment.GetID(),
		PartitionID:                 segment.GetPartitionID(),
		CollectionID:                segment.GetCollectionID(),
		BinlogPaths:                 segment.GetBinlogs(),
		NumOfRows:                   segment.GetNumOfRows(),
		Deltalogs:                   segment.GetDeltalogs(),
		CompactionFrom:              segment.GetCompactionFrom(),
		IndexInfos:                  fieldIndexes,
		InsertChannel:               segment.GetInsertChannel(),
		StartPosition:               segment.GetStartPosition(),
		DeltaPosition:               segment.GetDmlPosition(),
		Level:                       segment.GetLevel(),
		StorageVersion:              segment.GetStorageVersion(),
		IsSorted:                    segment.GetIsSorted(),
		Priority:                    commonpb.LoadPriority_HIGH,
		ManifestPath:                segment.GetManifestPath(),
		Stats:                       segment.GetStats(),
		DataVersion:                 segment.GetDataVersion(),
		CommitTimestamp:             segment.GetCommitTimestamp(),
		TransformStartAfterTimetick: segment.GetTransformStartAfterTimetick(),
	}
	if segment.GetManifestPath() == "" {
		loadInfo.Statslogs = segment.GetStatslogs()
		loadInfo.TextStatsLogs = segment.GetTextStatsLogs()
		loadInfo.Bm25Logs = segment.GetBm25Statslogs()
		loadInfo.JsonKeyStatsLogs = segment.GetJsonKeyStats()
	} else {
		loadInfo.JsonKeyStatsLogs = segment.GetJsonKeyStats()
	}
	return loadInfo, nil
}

func (s *Server) packQueryViewFieldIndexInfos(segment *datapb.SegmentInfo, segmentIndexes map[int64]*model.SegmentIndex, collectionIndexByID map[int64]*indexpb.IndexInfo, includeIndexFiles bool) ([]*querypb.FieldIndexInfo, error) {
	if len(segmentIndexes) == 0 {
		return nil, nil
	}
	infos := make([]*querypb.FieldIndexInfo, 0, len(segmentIndexes))
	for _, segmentIndex := range segmentIndexes {
		if segmentIndex.IndexState != commonpb.IndexState_Finished {
			continue
		}
		collectionIndex, ok := collectionIndexByID[segmentIndex.IndexID]
		if !ok {
			continue
		}
		artifact := indexFilePathInfo(segment.GetID(), segmentIndex, collectionIndex, nil)
		if includeIndexFiles {
			filePaths, err := meta.SegmentIndexFilePaths(s.meta.ChunkManager.RootPath(), segmentIndex, segment)
			if err != nil {
				return nil, merr.Wrap(err, "resolve query view index files")
			}
			artifact.IndexFilePaths = filePaths
		}
		infos = append(infos, segmentutil.PackQueryViewFieldIndexInfo(collectionIndex, artifact))
	}
	return infos, nil
}
