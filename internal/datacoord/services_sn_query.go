package datacoord

import (
	"cmp"
	"context"
	"slices"

	"github.com/samber/lo"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func (s *Server) GetStreamingNodeQueryViewResources(ctx context.Context, req *datapb.GetStreamingNodeQueryViewResourcesRequest) (*datapb.GetStreamingNodeQueryViewResourcesResponse, error) {
	resp := &datapb.GetStreamingNodeQueryViewResourcesResponse{
		Status:       merr.Success(),
		CollectionId: req.GetCollectionId(),
		Vchannel:     req.GetVchannel(),
		DataVersion:  req.GetDataVersion(),
	}
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		resp.Status = merr.Status(err)
		return resp, nil
	}
	if req.GetCollectionId() == 0 {
		resp.Status = merr.Status(merr.WrapErrParameterInvalidMsg("collection id is zero"))
		return resp, nil
	}
	if req.GetVchannel() == "" {
		resp.Status = merr.Status(merr.WrapErrParameterInvalidMsg("vchannel is empty"))
		return resp, nil
	}
	if req.GetDataVersion() == nil {
		resp.Status = merr.Status(merr.WrapErrParameterInvalidMsg("data version is nil"))
		return resp, nil
	}
	if s.dataViewManager == nil {
		resp.Status = merr.Status(merr.WrapErrServiceInternalMsg("data view manager is nil"))
		return resp, nil
	}
	ref, err := s.dataViewManager.Get(ctx, req.GetCollectionId(), req.GetDataVersion())
	if err != nil {
		resp.Status = merr.Status(err)
		return resp, nil
	}
	if ref == nil {
		resp.Status = merr.Status(merr.WrapErrServiceNotReadyMsg("requested data view is unavailable"))
		return resp, nil
	}
	defer ref.Deref()
	shard := dataViewShard(ref.DataView(), req.GetVchannel())
	if shard == nil {
		resp.Status = merr.Status(merr.WrapErrServiceInternalMsg(
			"data view shard not found, collectionID=%d, vchannel=%s, dataVersion=(%d,%d)",
			req.GetCollectionId(),
			req.GetVchannel(),
			req.GetDataVersion().GetStreamingVersion(),
			req.GetDataVersion().GetCompactVersion(),
		))
		return resp, nil
	}

	resp.ClusterStats = dataViewShardClusterStats(func() string {
		if s.meta == nil {
			return ""
		}
		return s.meta.CompactionStorageRoot()
	}, req.GetCollectionId(), shard, req.GetPartitionIds())
	partitionClusterFields := make(map[int64]int64, len(resp.ClusterStats))
	activeFieldIndexTypes := make(map[int64]string, 1)
	for _, ref := range resp.ClusterStats {
		if scope := ref.GetScope(); scope != nil && scope.GetPartitionId() > 0 && scope.GetFieldId() > 0 {
			partitionClusterFields[scope.GetPartitionId()] = scope.GetFieldId()
			if _, ok := activeFieldIndexTypes[scope.GetFieldId()]; !ok {
				activeFieldIndexTypes[scope.GetFieldId()] = s.indexMeta.GetActiveFieldIndexType(req.GetCollectionId(), scope.GetFieldId())
			}
		}
	}

	segmentIDs := dataViewShardSegmentIDs(shard, req.GetPartitionIds())
	manifestVersions := make(map[int64]int64)
	for _, partition := range shard.GetPartitions() {
		for i, version := range partition.GetSegmentManifestVersions() {
			manifestVersions[partition.GetSegmentIds()[i]] = version
		}
	}
	if len(segmentIDs) == 0 {
		return resp, nil
	}
	segments := make([]*meta.SegmentInfo, 0, len(segmentIDs))
	clusteredCount := 0
	for _, segmentID := range segmentIDs {
		segment := s.meta.GetSegment(ctx, segmentID)
		if segment == nil {
			resp.Status = merr.Status(merr.WrapErrSegmentNotFound(segmentID, "missing segment info for data view"))
			return resp, nil
		}
		if segment.GetInsertChannel() != "" && segment.GetInsertChannel() != req.GetVchannel() {
			resp.Status = merr.Status(merr.WrapErrServiceInternalMsg(
				"segment channel mismatch, segmentID=%d, expected=%s, actual=%s",
				segment.GetID(),
				req.GetVchannel(),
				segment.GetInsertChannel(),
			))
			return resp, nil
		}
		segments = append(segments, segment)
		if segment.GetClusterGroupId() > 0 {
			clusteredCount++
		}
	}

	// Always include persisted BM25 stats from the requested DataView so retained
	// historical QueryViews continue serving valid IDF after BM25 function DDL drops.
	includeBM25 := true
	var byID map[int64]*datapb.StreamingNodeBM25Resource
	if includeBM25 {
		byID = make(map[int64]*datapb.StreamingNodeBM25Resource, len(segmentIDs))
	}
	clusterByID := make(map[int64]*datapb.StreamingNodeClusterResource, clusteredCount)
	for _, segment := range segments {
		segmentID := segment.GetID()
		manifestPath := segment.GetManifestPath()
		if (includeBM25 || segment.GetClusterGroupId() > 0) && manifestPath != "" {
			if version, ok := manifestVersions[segmentID]; ok && version > 0 {
				base, current, err := packed.UnmarshalManifestPath(manifestPath)
				if err != nil {
					resp.Status = merr.Status(merr.Wrap(err, "decode query view segment manifest"))
					return resp, nil
				}
				// Keep the current revision's path as is: its recorded size lets
				// readers skip the HEAD and match the Talon prewarm key.
				if version != current {
					manifestPath = packed.MarshalManifestPath(base, version)
				}
			}
		}
		if includeBM25 {
			var bm25Logs []*datapb.FieldBinlog
			if segment.GetStorageVersion() < storage.StorageV3 && len(segment.GetBm25Statslogs()) > 0 {
				bm25Logs = lo.Map(segment.GetBm25Statslogs(), func(log *datapb.FieldBinlog, _ int) *datapb.FieldBinlog {
					return proto.Clone(log).(*datapb.FieldBinlog)
				})
				if err := binlog.DecompressBinLog(storage.BM25Binlog, segment.GetCollectionID(), segment.GetPartitionID(), segment.GetID(), bm25Logs); err != nil {
					resp.Status = merr.Status(merr.Wrap(err, "decode query view BM25 log paths"))
					return resp, nil
				}
			}
			byID[segment.GetID()] = &datapb.StreamingNodeBM25Resource{
				SegmentId:      segment.GetID(),
				PartitionId:    segment.GetPartitionID(),
				Bm25Binlogs:    bm25Logs,
				StorageVersion: segment.GetStorageVersion(),
				ManifestPath:   manifestPath,
			}
		}
		if segment.GetClusterGroupId() > 0 {
			targetFieldID := partitionClusterFields[segment.GetPartitionID()]
			mclvLogID, mclvFileSize, err := extractSegmentMCLVLog(segment.SegmentInfo, manifestPath, targetFieldID)
			if err != nil {
				// Fault-isolate malformed per-segment MCLV metadata so the shared QueryView resource RPC
				// never blocks BM25 readiness or healthy cluster groups; StreamingNode isolates only this
				// group into FallbackGroups when mclv_log_id == 0 on a normal Vector L2 segment.
				mlog.Warn(ctx, "malformed segment cluster MCLV log in query view resources; emitting zero MCLV descriptor for single-group fallback isolation",
					mlog.FieldCollectionID(segment.GetCollectionID()),
					mlog.FieldVChannel(req.GetVchannel()),
					mlog.Int64("partitionID", segment.GetPartitionID()),
					mlog.FieldSegmentID(segment.GetID()),
					mlog.Int64("clusterGroupID", segment.GetClusterGroupId()),
					mlog.Err(err),
				)
				mclvLogID = 0
				mclvFileSize = 0
			}
			clusterManifestPath := ""
			if segment.GetStorageVersion() >= storage.StorageV3 || manifestPath != "" {
				clusterManifestPath = manifestPath
			}
			clusterByID[segment.GetID()] = &datapb.StreamingNodeClusterResource{
				SegmentId:              segment.GetID(),
				PartitionId:            segment.GetPartitionID(),
				ClusterGroupId:         segment.GetClusterGroupId(),
				ClusterSnapshotVersion: segment.GetClusterSnapshotVersion(),
				NumRows:                segment.GetNumOfRows(),
				MclvLogId:              mclvLogID,
				MclvFileSize:           mclvFileSize,
				ManifestPath:           clusterManifestPath,
				IndexType:              activeFieldIndexTypes[targetFieldID],
			}
		}
	}
	for _, segmentID := range segmentIDs {
		if includeBM25 {
			resource, ok := byID[segmentID]
			if !ok {
				resp.Status = merr.Status(merr.WrapErrSegmentNotFound(segmentID, "missing segment info for data view"))
				return resp, nil
			}
			resp.Bm25Resources = append(resp.Bm25Resources, resource)
		}
		if clusterRes, ok := clusterByID[segmentID]; ok {
			resp.ClusterResources = append(resp.ClusterResources, clusterRes)
		}
	}
	return resp, nil
}

func dataViewShard(dataView *viewpb.DataViewOfCollection, vchannel string) *viewpb.DataViewOfShard {
	if dataView == nil {
		return nil
	}
	for _, shard := range dataView.GetShards() {
		if shard.GetVchannel() == vchannel {
			return shard
		}
	}
	return nil
}

func dataViewShardClusterStats(rootFn func() string, collectionID int64, shard *viewpb.DataViewOfShard, partitionIDs []int64) []*clusteringpb.ClusterSnapshotRef {
	if shard == nil {
		return nil
	}
	requiredPartitions := typeutil.NewSet(partitionIDs...)
	loadsAllPartitions := len(requiredPartitions) == 0
	var (
		stats       []*clusteringpb.ClusterSnapshotRef
		root        string
		rootFetched bool
	)
	for _, partition := range shard.GetPartitions() {
		if !loadsAllPartitions && !requiredPartitions.Contain(partition.GetPartitionId()) {
			continue
		}
		if len(partition.GetClusterStats()) == 0 {
			continue
		}
		if !rootFetched {
			if rootFn != nil {
				root = rootFn()
			}
			rootFetched = true
		}
		for _, cs := range partition.GetClusterStats() {
			if ref := dataview.PartitionStatsToSnapshotRef(root, collectionID, partition.GetPartitionId(), shard.GetVchannel(), cs); ref != nil {
				stats = append(stats, ref)
			}
		}
	}
	return stats
}

func extractSegmentMCLVLog(segment *datapb.SegmentInfo, manifestPath string, expectedFieldID int64) (int64, int64, error) {
	if segment == nil || manifestPath != "" || segment.GetStorageVersion() >= storage.StorageV3 {
		return 0, 0, nil
	}
	logs := segment.GetVectorClusterLogs()
	if len(logs) == 0 {
		return 0, 0, nil
	}
	var chosen *datapb.FieldBinlog
	if expectedFieldID > 0 {
		for _, fb := range logs {
			if fb.GetFieldID() == expectedFieldID {
				chosen = fb
				break
			}
		}
	} else if len(logs) == 1 {
		chosen = logs[0]
	}
	if chosen == nil || len(chosen.GetBinlogs()) == 0 {
		return 0, 0, nil
	}
	if len(chosen.GetBinlogs()) != 1 {
		return 0, 0, merr.WrapErrDataIntegrityMsg(
			"segment %d field %d has %d vector cluster logs, expected single MCLV file",
			segment.GetID(), chosen.GetFieldID(), len(chosen.GetBinlogs()),
		)
	}
	b := chosen.GetBinlogs()[0]
	logID := b.GetLogID()
	if logID <= 0 && b.GetLogPath() != "" {
		var err error
		logID, err = binlog.GetLogIDFromBingLogPath(b.GetLogPath())
		if err != nil {
			return 0, 0, err
		}
	}
	return logID, b.GetLogSize(), nil
}

func dataViewShardSegmentIDs(shard *viewpb.DataViewOfShard, partitionIDs []int64) []int64 {
	if shard == nil {
		return nil
	}
	requiredPartitions := typeutil.NewSet(partitionIDs...)
	loadsAllPartitions := len(requiredPartitions) == 0
	segmentIDs := make([]int64, 0)
	for _, partition := range shard.GetPartitions() {
		if !loadsAllPartitions && !requiredPartitions.Contain(partition.GetPartitionId()) {
			continue
		}
		segmentIDs = append(segmentIDs, partition.GetSegmentIds()...)
	}
	return segmentIDs
}

// GetQueryViewCollectionIndexInfos resolves the exact references of a LoadInfo.
// With no IDs it lists current selections for publication. Explicit IDs also
// resolve retained, logically deleted definitions for an older live View.
func (s *Server) GetQueryViewCollectionIndexInfos(collectionID int64, indexIDs ...int64) []*indexpb.IndexInfo {
	if len(indexIDs) == 0 {
		return s.queryViewCollectionIndexInfos(collectionID)
	}
	// Historical load configurations retain exact index IDs, including retired
	// flat definitions. Resolving those references is independent of selecting
	// loadable artifacts. Current configurations still use the physical view.
	return packQueryViewCollectionIndexInfos(s.indexMeta.GetIndexesByID(collectionID, indexIDs))
}

func (s *Server) queryViewCollectionIndexInfos(collectionID int64) []*indexpb.IndexInfo {
	indexes := s.indexMeta.GetPhysicalIndexesForCollection(collectionID)
	return packQueryViewCollectionIndexInfos(indexes)
}

func packQueryViewCollectionIndexInfos(indexes []*model.Index) []*indexpb.IndexInfo {
	infos := lo.Map(indexes, func(index *model.Index, _ int) *indexpb.IndexInfo {
		return &indexpb.IndexInfo{
			CollectionID:    index.CollectionID,
			FieldID:         index.FieldID,
			IndexName:       index.IndexName,
			IndexID:         index.IndexID,
			TypeParams:      index.TypeParams,
			IndexParams:     index.IndexParams,
			IsAutoIndex:     index.IsAutoIndex,
			UserIndexParams: index.UserIndexParams,
		}
	})
	slices.SortFunc(infos, func(left, right *indexpb.IndexInfo) int {
		return cmp.Compare(left.GetIndexID(), right.GetIndexID())
	})
	return infos
}
