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
	"context"
	"maps"
	"math"
	"slices"
	"strconv"
	"time"

	"github.com/samber/lo"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/metastore/model"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// ServerHandler is a helper of Server
type ServerHandler struct {
	s *Server
}

// newServerHandler creates a new ServerHandler
func newServerHandler(s *Server) *ServerHandler {
	return &ServerHandler{s: s}
}

// GetDataVChanPositions gets vchannel latest positions with provided dml channel names for DataNode.
// unflushend segmentIDs ---> L1, growing segments
// flushend segmentIDs   ---> L1&L2, flushed segments
// dropped segmentIDs    ---> dropped segments
// level zero segmentIDs ---> L0 segments
func (h *ServerHandler) GetDataVChanPositions(channel meta.RWChannel, partitionID UniqueID) *datapb.VchannelInfo {
	segments := h.s.meta.GetRealSegmentsForChannel(channel.GetName())
	mlog.Info(context.TODO(), "GetDataVChanPositions",
		mlog.FieldCollectionID(channel.GetCollectionID()),
		mlog.String("channel", channel.GetName()),
		mlog.Int("numOfSegments", len(segments)),
	)
	var (
		levelZeroIDs = make(typeutil.UniqueSet)
		flushedIDs   = make(typeutil.UniqueSet)
		unflushedIDs = make(typeutil.UniqueSet)
		droppedIDs   = make(typeutil.UniqueSet)
	)
	for _, s := range segments {
		if (partitionID > allPartitionID && s.PartitionID != partitionID) ||
			((s.GetState() != commonpb.SegmentState_Growing && s.GetState() != commonpb.SegmentState_Sealed) && s.GetStartPosition() == nil && s.GetDmlPosition() == nil) {
			// empty growing and sealed segment don't have dml position and start position
			// and it should be recovered for streamingnode, so we add the state-filter here.
			continue
		}
		if s.GetIsImporting() {
			// Skip bulk insert segments.
			continue
		}

		switch {
		case s.GetState() == commonpb.SegmentState_Dropped:
			droppedIDs.Insert(s.GetID())
		case s.GetLevel() == datapb.SegmentLevel_L0:
			levelZeroIDs.Insert(s.GetID())
		case meta.IsFlushState(s.GetState()):
			flushedIDs.Insert(s.GetID())
		default:
			unflushedIDs.Insert(s.GetID())
		}
	}

	return &datapb.VchannelInfo{
		CollectionID:        channel.GetCollectionID(),
		ChannelName:         channel.GetName(),
		SeekPosition:        h.GetChannelSeekPosition(channel, partitionID),
		FlushedSegmentIds:   flushedIDs.Collect(),
		UnflushedSegmentIds: unflushedIDs.Collect(),
		DroppedSegmentIds:   droppedIDs.Collect(),
		LevelZeroSegmentIds: levelZeroIDs.Collect(),
	}
}

// GetQueryVChanPositions gets vchannel latest positions with provided dml channel names for QueryCoord.
// unflushend segmentIDs ---> L1, growing segments
// flushend segmentIDs   ---> L1&L2, flushed segments, including indexed or unindexed
// dropped segmentIDs    ---> dropped segments
// level zero segmentIDs ---> L0 segments
func (h *ServerHandler) GetQueryVChanPositions(channel meta.RWChannel, partitionIDs ...UniqueID) *datapb.VchannelInfo {
	validPartitions := lo.Filter(partitionIDs, func(partitionID int64, _ int) bool { return partitionID > allPartitionID })
	filterWithPartition := len(validPartitions) > 0
	validPartitionsMap := make(map[int64]bool)
	partStatsVersions := h.s.partitionStatsMeta.GetChannelPartitionsStatsVersion(channel.GetCollectionID(), channel.GetName())
	partStatsVersionsMap := make(map[int64]int64)
	if filterWithPartition {
		for _, partitionID := range validPartitions {
			partStatsVersionsMap[partitionID] = partStatsVersions[partitionID]
			validPartitionsMap[partitionID] = true
		}
		validPartitionsMap[common.AllPartitionsID] = true
	} else {
		partStatsVersionsMap = partStatsVersions
	}

	var (
		flushedIDs       = make(typeutil.UniqueSet)
		droppedIDs       = make(typeutil.UniqueSet)
		growingIDs       = make(typeutil.UniqueSet)
		levelZeroIDs     = make(typeutil.UniqueSet)
		deleteCheckPoint *msgpb.MsgPosition
	)

	// cannot use GetSegmentsByChannel since dropped segments are needed here
	segments := h.s.meta.GetRealSegmentsForChannel(channel.GetName())

	// R10: staged (invisible) members of uncommitted groups are excluded from the
	// query view by construction. They must not fall into growingIDs — a staged
	// import/copy segment has CreatedByCompaction=false, so the
	// `IsInvisible && CreatedByCompaction` skip below would miss it.
	unpublished := h.s.meta.UnpublishedSegmentMembers(h.s.ctx, channel.GetCollectionID())

	validSegmentInfos := make(map[int64]*meta.SegmentInfo)
	indexedSegments := index.FilterInIndexedSegments(context.Background(), h, h.s.indexMeta, false, segments...)
	indexed := typeutil.NewUniqueSet(lo.Map(indexedSegments, func(segment *meta.SegmentInfo, _ int) int64 { return segment.GetID() })...)
	for _, s := range segments {
		if filterWithPartition && !validPartitionsMap[s.GetPartitionID()] {
			continue
		}
		if unpublished.Contain(s.GetID()) {
			continue
		}
		recoverable, err := isQueryRecoverableSegment(s)
		if err != nil {
			mlog.Warn(h.s.ctx, "skip segment with invalid manifest during query recovery",
				mlog.FieldSegmentID(s.GetID()), mlog.Err(err))
			continue
		}
		if !recoverable {
			continue
		}
		validSegmentInfos[s.GetID()] = s

		if s.GetIsInvisible() && s.GetCreatedByCompaction() {
			// skip invisible compaction segments
			continue
		}

		switch {
		case s.GetState() == commonpb.SegmentState_Dropped:
			droppedIDs.Insert(s.GetID())
		case !meta.IsFlushState(s.GetState()) || s.GetIsInvisible():
			growingIDs.Insert(s.GetID())
		case s.GetLevel() == datapb.SegmentLevel_L0:
			levelZeroIDs.Insert(s.GetID())
			// use smallest start position of l0 segments as deleteCheckPoint, so query coord will only maintain stream delete record  after this ts
			if deleteCheckPoint == nil || s.GetStartPosition().GetTimestamp() < deleteCheckPoint.GetTimestamp() {
				deleteCheckPoint = s.GetStartPosition()
			}
		default:
			flushedIDs.Insert(s.GetID())
		}
	}

	// ================================================
	// Segments blood relationship:
	//          a   b
	//           \ /
	//            c   d
	//             \ /
	//             / \
	//            e   f
	//
	// GC:        a, b
	// Indexed:   c, d, e, f
	//              ||
	//              || (Index dropped and creating new index and not finished)
	//              \/
	// UnIndexed: c, d, e
	//
	// Retrieve unIndexed expected result:
	// unIndexed: c, d
	// ================================================

	flushedIDs, droppedIDs = retrieveQuerySegments(validSegmentInfos, flushedIDs, droppedIDs, indexed)

	seekPosition := h.GetChannelSeekPosition(channel, partitionIDs...)
	// if no l0 segment exist, use checkpoint as delete checkpoint
	if len(levelZeroIDs) == 0 {
		deleteCheckPoint = seekPosition
	}

	return &datapb.VchannelInfo{
		CollectionID:           channel.GetCollectionID(),
		ChannelName:            channel.GetName(),
		SeekPosition:           seekPosition,
		FlushedSegmentIds:      flushedIDs.Collect(),
		UnflushedSegmentIds:    growingIDs.Collect(),
		DroppedSegmentIds:      droppedIDs.Collect(),
		LevelZeroSegmentIds:    levelZeroIDs.Collect(),
		PartitionStatsVersions: partStatsVersionsMap,
		DeleteCheckpoint:       deleteCheckPoint,
	}
}

// isQueryRecoverableSegment is the metadata admission shared by query recovery
// and index readiness. Fake segments and unfinished imports cannot be loaded.
func isQueryRecoverableSegment(info *meta.SegmentInfo) (bool, error) {
	if info == nil || info.GetIsFake() {
		return false, nil
	}
	committed, err := meta.HasCommittedManifest(info)
	if err != nil {
		return false, err
	}
	if !committed && info.GetStartPosition() == nil && info.GetDmlPosition() == nil && len(info.GetBinlogs()) == 0 {
		return false, nil
	}
	return !info.GetIsImporting(), nil
}

// retrieveQuerySegments applies the query-side index readiness policy to the
// shared frontier selector. Small sorted leaves may be loaded without indexes,
// but a compaction fallback still requires every parent to be indexed.
func retrieveQuerySegments(validSegmentInfos map[int64]*meta.SegmentInfo,
	flushedIDs, droppedIDs, indexed typeutil.UniqueSet,
) (typeutil.UniqueSet, typeutil.UniqueSet) {
	segmentIndexed := func(segID UniqueID) bool {
		segment := validSegmentInfos[segID]
		return indexed.Contain(segID) || (segment != nil && segment.GetIsSorted() && segment.GetNumOfRows() < Params.DataCoordCfg.MinSegmentNumRowsToEnableIndex.GetAsInt64())
	}
	fallbackParentReady := func(segID UniqueID) bool { return indexed.Contain(segID) }
	return meta.RetrieveSegment(validSegmentInfos, flushedIDs, droppedIDs, segmentIndexed, fallbackParentReady)
}

func (h *ServerHandler) GetCurrentSegmentsView(ctx context.Context, channel meta.RWChannel, partitionIDs ...UniqueID) *meta.SegmentsView {
	validPartitions := lo.Filter(partitionIDs, func(partitionID int64, _ int) bool { return partitionID > allPartitionID })
	filterWithPartition := len(validPartitions) > 0
	validPartitionsMap := make(map[int64]bool)
	validPartitionsMap[common.AllPartitionsID] = true
	for _, partitionID := range validPartitions {
		validPartitionsMap[partitionID] = true
	}

	var (
		flushedIDs   = make(typeutil.UniqueSet)
		droppedIDs   = make(typeutil.UniqueSet)
		growingIDs   = make(typeutil.UniqueSet)
		importingIDs = make(typeutil.UniqueSet)
		levelZeroIDs = make(typeutil.UniqueSet)
	)

	// cannot use GetSegmentsByChannel since dropped segments are needed here
	segments := h.s.meta.GetRealSegmentsForChannel(channel.GetName())

	// R10: staged (invisible) members of uncommitted groups are excluded from the
	// segments view — they are unpublished by construction and must not leak
	// into growingIDs.
	unpublished := h.s.meta.UnpublishedSegmentMembers(ctx, channel.GetCollectionID())

	validSegmentInfos := make(map[int64]*meta.SegmentInfo)
	for _, s := range segments {
		if filterWithPartition && !validPartitionsMap[s.GetPartitionID()] {
			continue
		}
		// External collection segments carry neither start nor dml position: they
		// are produced by refresh instead of the WAL. Admit them by the same rule
		// query recovery uses - a committed manifest or fake binlogs - otherwise
		// GetPersistentSegmentInfo would drop every external segment. Fake binlogs
		// are stripped on persistence, so the manifest is what survives a restart.
		committed, err := meta.HasCommittedManifest(s)
		if err != nil {
			mlog.Warn(ctx, "skip segment with invalid manifest in segments view",
				mlog.FieldSegmentID(s.GetID()), mlog.Err(err))
			continue
		}
		if !committed && s.GetStartPosition() == nil && s.GetDmlPosition() == nil && len(s.GetBinlogs()) == 0 {
			continue
		}
		if unpublished.Contain(s.GetID()) {
			continue
		}

		validSegmentInfos[s.GetID()] = s
		switch {
		case s.GetState() == commonpb.SegmentState_Dropped:
			droppedIDs.Insert(s.GetID())
		case s.GetState() == commonpb.SegmentState_Importing:
			importingIDs.Insert(s.GetID())
		case s.GetLevel() == datapb.SegmentLevel_L0:
			levelZeroIDs.Insert(s.GetID())
		case s.GetState() == commonpb.SegmentState_Growing:
			growingIDs.Insert(s.GetID())
		default:
			flushedIDs.Insert(s.GetID())
		}
	}

	alwaysReady := func(UniqueID) bool { return true }
	flushedIDs, droppedIDs = meta.RetrieveSegment(validSegmentInfos, flushedIDs, droppedIDs, alwaysReady, alwaysReady)

	mlog.Info(ctx, "GetCurrentSegmentsView",
		mlog.FieldCollectionID(channel.GetCollectionID()),
		mlog.String("channel", channel.GetName()),
		mlog.Int("numOfSegments", len(segments)),
		mlog.Int("result flushed", len(flushedIDs)),
		mlog.Int("result growing", len(growingIDs)),
		mlog.Int("result importing", len(importingIDs)),
		mlog.Int("result L0", len(levelZeroIDs)),
	)

	return &meta.SegmentsView{
		FlushedSegmentIDs:   flushedIDs.Collect(),
		GrowingSegmentIDs:   growingIDs.Collect(),
		DroppedSegmentIDs:   droppedIDs.Collect(),
		L0SegmentIDs:        levelZeroIDs.Collect(),
		ImportingSegmentIDs: importingIDs.Collect(),
	}
}

// firstCollectionIDOfSegments returns the first non-zero CollectionID among the
// segments, or 0 when there are none. A channel is single-collection by
// construction, so this scopes staged-member lookups correctly.
func firstCollectionIDOfSegments(segments []*meta.SegmentInfo) int64 {
	for _, s := range segments {
		if s != nil && s.GetCollectionID() > 0 {
			return s.GetCollectionID()
		}
	}
	return 0
}

// getEarliestSegmentDMLPos returns the earliest dml position of segments,
// this is mainly for COMPATIBILITY with old version <=2.1.x
func (h *ServerHandler) getEarliestSegmentDMLPos(channel string, partitionIDs ...UniqueID) *msgpb.MsgPosition {
	var minPos *msgpb.MsgPosition
	var minPosSegID int64
	var minPosTs uint64
	segments := h.s.meta.SelectSegments(context.TODO(), meta.WithChannel(channel))

	// R10: a staged (invisible) segment's DML position must not pollute the
	// channel-seek fallback — the seek would otherwise start before data the
	// queries never see. Filter unpublished group members, not all IsInvisible
	// segments: sort-enabled flush segments use IsInvisible=true as the
	// awaiting-sort marker and legitimately contribute their DML position.
	unpublished := h.s.meta.UnpublishedSegmentMembers(context.TODO(), firstCollectionIDOfSegments(segments))

	validPartitions := lo.Filter(partitionIDs, func(partitionID int64, _ int) bool { return partitionID > allPartitionID })
	partitionSet := typeutil.NewUniqueSet(validPartitions...)
	for _, s := range segments {
		if (partitionSet.Len() > 0 && !partitionSet.Contain(s.PartitionID)) ||
			(s.GetStartPosition() == nil && s.GetDmlPosition() == nil) {
			continue
		}
		if s.GetIsImporting() {
			// Skip bulk insert segments.
			continue
		}
		if unpublished.Contain(s.GetID()) {
			continue
		}
		if s.GetState() == commonpb.SegmentState_Dropped {
			continue
		}

		var segmentPosition *msgpb.MsgPosition
		if s.GetDmlPosition() != nil {
			segmentPosition = s.GetDmlPosition()
		} else {
			segmentPosition = s.GetStartPosition()
		}
		if minPos == nil || segmentPosition.Timestamp < minPos.Timestamp {
			minPosSegID = s.GetID()
			minPosTs = segmentPosition.GetTimestamp()
			minPos = segmentPosition
		}
	}
	if minPos != nil {
		mlog.Info(context.TODO(), "getEarliestSegmentDMLPos done",
			mlog.FieldSegmentID(minPosSegID),
			mlog.Uint64("posTs", minPosTs),
			mlog.Time("posTime", tsoutil.PhysicalTime(minPosTs)))
	}
	return minPos
}

// getCollectionStartPos returns collection start position.
func (h *ServerHandler) getCollectionStartPos(channel meta.RWChannel) *msgpb.MsgPosition {
	log := mlog.With(mlog.String("channel", channel.GetName()))
	if channel.GetStartPosition() != nil {
		return channel.GetStartPosition()
	}
	// use collection start position when segment position is not found
	collection, err := h.GetCollection(h.s.ctx, channel.GetCollectionID())
	if collection != nil && err == nil {
		startPosition := meta.ToMsgPosition(channel.GetName(), collection.StartPositions)
		// We should not set the timestamp to meta.CollectionInfo.CreatedAt
		// because after enabling streaming arch, every shard has its own timetick, no comparison can be applied cross shards timetick.
		// because when using the collection start position, we don't perform any sync operation of data,
		// so we can just use 0 here without introducing any repeated data to avoid filtering some DML whose timetick is less than meta.CollectionInfo.CreatedAt.
		// And after enabling new DDL framework, the collection start position will have its own timestamp, so we can use it directly.
		log.Info(context.TODO(), "NEITHER segment position or channel start position are found, setting channel seek position to collection start position",
			mlog.Uint64("posTs", startPosition.GetTimestamp()),
			mlog.Time("posTime", tsoutil.PhysicalTime(startPosition.GetTimestamp())),
		)
		return startPosition
	}
	return nil
}

// GetChannelSeekPosition gets channel seek position from:
//  1. Channel checkpoint meta;
//  2. Segments earliest dml position;
//  3. Collection start position;
//     And would return if any position is valid.
func (h *ServerHandler) GetChannelSeekPosition(channel meta.RWChannel, partitionIDs ...UniqueID) *msgpb.MsgPosition {
	log := mlog.With(mlog.String("channel", channel.GetName()))
	var seekPosition *msgpb.MsgPosition
	seekPosition = h.s.meta.GetChannelCheckpoint(channel.GetName())
	if seekPosition != nil {
		return seekPosition
	}

	seekPosition = h.getEarliestSegmentDMLPos(channel.GetName(), partitionIDs...)
	if seekPosition != nil {
		log.Info(context.TODO(), "channel seek position set from earliest segment dml position",
			mlog.Uint64("posTs", seekPosition.Timestamp),
			mlog.Time("posTime", tsoutil.PhysicalTime(seekPosition.GetTimestamp())))
		return seekPosition
	}

	seekPosition = h.getCollectionStartPos(channel)
	if seekPosition != nil {
		log.Info(context.TODO(), "channel seek position set from collection start position",
			mlog.Uint64("posTs", seekPosition.Timestamp),
			mlog.Time("posTime", tsoutil.PhysicalTime(seekPosition.GetTimestamp())))
		return seekPosition
	}

	log.Warn(context.TODO(), "get channel checkpoint failed, channelCPMeta and earliestSegDMLPos and collStartPos are all invalid")
	return nil
}

// trimSegmentInfo returns a shallow copy of datapb.SegmentInfo and sets ALL binlog info to nil
func trimSegmentInfo(info *datapb.SegmentInfo) *datapb.SegmentInfo {
	return &datapb.SegmentInfo{
		ID:             info.ID,
		CollectionID:   info.CollectionID,
		PartitionID:    info.PartitionID,
		InsertChannel:  info.InsertChannel,
		NumOfRows:      info.NumOfRows,
		State:          info.State,
		MaxRowNum:      info.MaxRowNum,
		LastExpireTime: info.LastExpireTime,
		StartPosition:  info.StartPosition,
		DmlPosition:    info.DmlPosition,
	}
}

// GetCollection returns collection info with specified collection id. A
// Dropping collection is returned with its State. A collection whose
// CreateCollection is already in the WAL becomes visible only once
// RootCoord's ack callback applies it, so a miss is retried briefly, as the
// RootCoord lookup this replaced was.
func (h *ServerHandler) GetCollection(ctx context.Context, collectionID UniqueID) (*meta.CollectionInfo, error) {
	if coll := h.s.meta.GetCollection(collectionID); coll != nil {
		return h.s.meta.CollectionForPreparation(ctx, coll)
	}
	ctx2, cancel := context.WithTimeout(ctx, time.Second*10)
	defer cancel()
	var coll *meta.CollectionInfo
	if err := retry.Do(ctx2, func() error {
		if coll = h.s.meta.GetCollection(collectionID); coll == nil {
			return merr.WrapErrCollectionNotFound(collectionID)
		}
		return nil
	}, retry.Attempts(5)); err != nil {
		return nil, err
	}
	return h.s.meta.CollectionForPreparation(ctx, coll)
}

func (h *ServerHandler) ListLoadedSegments(ctx context.Context) ([]int64, error) {
	return h.s.listLoadedSegments(ctx)
}

// GenSnapshot generates a point-in-time snapshot of a collection's data and metadata.
//
// This function captures a consistent view of a collection at a specific timestamp, including:
// - Collection schema and configuration
// - Partition metadata (excluding auto-created partitions)
// - Segment data (binlogs, deltalogs, statslogs)
// - All index types (vector/scalar, text, JSON key)
// - Compaction history deltalogs
//
// Process flow:
//  1. Retrieve collection schema and partition information
//  2. Filter user-created partitions (exclude default and auto-created partitions)
//  3. Use acknowledged CreateSnapshot positions as per-channel boundaries
//  4. Collect current index metadata for the collection
//  5. Select segments with data that started before each channel seek timestamp
//  6. Decompress binlog paths for segment data
//  7. Gather delta logs from compacted segments
//  8. Build segment descriptions with all binlog and index file paths
//  9. Assemble complete snapshot data structure
//
// Parameters:
//   - ctx: Context for cancellation and timeout
//   - collectionID: ID of collection to snapshot
//   - channelSeekPositions: Business-channel cuts from the acknowledged CreateSnapshot broadcast
//
// Returns:
//   - snapshotstorage.SnapshotData: Complete snapshot with collection metadata and segment descriptions
//   - error: If collection not found, timestamp generation fails, or binlog operations fail
//
// Partition filtering logic:
//   - Collections without partition key: Include only explicitly user-created partitions
//     (exclude "_default" and "_default_*" auto-sharded partitions)
//   - Collections with partition key: Include all partitions (filtering handled elsewhere)
//
// Segment selection criteria:
// - Must have data (binlogs, deltalogs, or a committed V3 manifest present)
// - StartPosition timestamp < channel seek timestamp (data started before snapshot)
// - State != Dropped (still valid)
// - Not importing (stable segments only)
//
// Index handling:
// - Includes collection index definitions
// - Captures finished segment index files with full paths
// - Includes text indexes and JSON key indexes
// - Preserves index parameters and versions
//
// Why decompress binlogs:
// - Binlogs are stored compressed in metadata for space efficiency
// - Snapshot needs full paths for file copying during restore
// - Decompression expands compressed paths to complete S3/MinIO paths
//
// Use case:
// - Creating backup snapshots for disaster recovery
// - Point-in-time restore for data rollback
// - Collection cloning to different database/cluster
func (h *ServerHandler) GenSnapshot(ctx context.Context, collectionID UniqueID, channelSeekPositions []*msgpb.MsgPosition) (*snapshotstorage.SnapshotData, error) {
	return h.genSnapshot(ctx, collectionID, channelSeekPositions, "")
}

// GenSnapshotShard captures one acknowledged shard while its WAL Flush barrier
// still excludes the suffix. SelectSegments clones a coherent metadata frontier;
// the returned descriptors, rather than the mutable latest DataView, are retained.
func (h *ServerHandler) GenSnapshotShard(ctx context.Context, collectionID UniqueID, position *msgpb.MsgPosition) (*snapshotstorage.SnapshotData, error) {
	return h.genSnapshot(ctx, collectionID, []*msgpb.MsgPosition{position}, position.GetChannelName())
}

func (h *ServerHandler) genSnapshot(ctx context.Context, collectionID UniqueID, channelSeekPositions []*msgpb.MsgPosition, shard string) (*snapshotstorage.SnapshotData, error) {
	collInfo, err := h.s.meta.GetCollectionOrNotFound(collectionID)
	if err != nil {
		return nil, err
	}
	// These positions come from the consuming-acked CreateSnapshot broadcast.
	// Recovery checkpoints may lag behind this collection's durable data.
	if len(channelSeekPositions) == 0 {
		return nil, merr.WrapErrServiceInternalMsg("snapshot has no business-channel boundaries")
	}
	snapshotTs := uint64(math.MaxUint64)
	channelSeekTs := make(map[string]uint64, len(channelSeekPositions))
	for _, position := range channelSeekPositions {
		if position.GetChannelName() == "" {
			return nil, merr.WrapErrServiceInternal("empty snapshot channel seek position")
		}
		channelSeekTs[position.GetChannelName()] = position.GetTimestamp()
		snapshotTs = min(snapshotTs, position.GetTimestamp())
	}

	candidateSegments := h.s.meta.SnapshotCandidateSegments(collectionID)
	indexes := h.s.indexMeta.GetIndexesForCollection(collectionID, "")
	physical := h.s.indexMeta.PhysicalIndexFilter(collectionID)
	indexDefinitions := make(map[int64]*indexpb.IndexInfo, len(indexes))

	for _, idx := range indexes {
		if physical(idx) {
			indexDefinitions[idx.IndexID] = snapshotIndexInfo(idx)
		}
	}

	segmentInfos := make([]*datapb.SegmentInfo, 0, len(candidateSegments))
	tasks := make(map[int64]map[int64]*model.SegmentIndex, len(candidateSegments))
	for _, candidate := range candidateSegments {
		if shard != "" && candidate.GetInsertChannel() != shard {
			continue
		}
		info, records := h.captureSnapshotSegment(ctx, collectionID, candidate.GetID(), physical)
		if info == nil {
			return nil, merr.WrapErrServiceNotReadyMsg("snapshot segment %d changed during capture", candidate.GetID())
		}
		segmentHasData := len(info.GetBinlogs()) > 0 || len(info.GetDeltalogs()) > 0
		if !segmentHasData {
			segmentHasData, err = meta.HasCommittedManifest(info)
			if err != nil {
				return nil, err
			}
		}
		if !segmentHasData {
			continue
		}

		seekTs, ok := channelSeekTs[info.GetInsertChannel()]
		if !ok {
			return nil, merr.WrapErrServiceInternalMsg(
				"missing snapshot channel seek position for segment channel %s",
				info.GetInsertChannel())
		}
		if meta.SegmentEffectiveTs(info.SegmentInfo) < seekTs {
			if info.Stats == nil && info.GetStorageVersion() >= storage.StorageV3 {
				info.Stats, _ = snapshotstorage.DeriveSegmentStatsFromBinlogs(
					info.GetBinlogs(),
					info.GetStatslogs(),
					info.GetBm25Statslogs(),
					info.GetDeltalogs(),
					collInfo.Schema,
					info.GetNumOfRows(),
				)
			}
			segmentInfos = append(segmentInfos, info.SegmentInfo)
			tasks[info.GetID()] = records
		}
	}

	if len(segmentInfos) == 0 {
		mlog.Info(ctx, "no segments found for collection when generating snapshot",
			mlog.FieldCollectionID(collectionID),
			mlog.Uint64("snapshotTs", snapshotTs))
	}

	err = binlog.DecompressMultiBinLogs(segmentInfos)
	if err != nil {
		mlog.Error(ctx, "decompress segment binlogs failed when generating snapshot",
			mlog.FieldCollectionID(collectionID),
			mlog.Uint64("snapshotTs", snapshotTs),
			mlog.Err(err))
		return nil, err
	}

	// get delta logs from compactTo segments
	for _, segInfo := range segmentInfos {
		deltalogs, err := h.GetDeltaLogFromCompactTo(ctx, segInfo.GetID())
		if err != nil {
			if shard != "" {
				return nil, err
			}
			mlog.Error(ctx, "get delta logs from compactTo failed when generating snapshot",
				mlog.FieldCollectionID(collectionID),
				mlog.Uint64("snapshotTs", snapshotTs),
				mlog.FieldSegmentID(segInfo.GetID()),
				mlog.Err(err))
			continue
		}
		if len(deltalogs) > 0 {
			segInfo.Deltalogs = append(segInfo.GetDeltalogs(), deltalogs...)
			if segInfo.GetStorageVersion() >= storage.StorageV3 {
				mergeSnapshotDeltaStats(segInfo.Stats, deltalogs)
			}
		}
	}

	var rootPath string
	if h.s.meta.ChunkManager != nil {
		rootPath = h.s.meta.ChunkManager.RootPath()
	}
	segmentIDs := make([]int64, 0, len(segmentInfos))
	var manifestBuildIDs []int64
	segDescList := make([]*datapb.SegmentDescription, 0, len(segmentInfos))
	for _, segInfo := range segmentInfos {
		indexFiles, buildIDs, err := collectSnapshotIndexSummaries(segInfo, indexDefinitions, tasks[segInfo.GetID()], rootPath)
		if err != nil {
			return nil, err
		}
		segmentIDs = append(segmentIDs, segInfo.GetID())
		manifestBuildIDs = append(manifestBuildIDs, buildIDs...)
		segDescList = append(segDescList, h.snapshotDescription(segInfo, indexFiles, collInfo.IsExternal()))
	}

	data := &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{CollectionId: collectionID, CreateTs: int64(snapshotTs), ChannelSeekPositions: channelSeekPositions},
		// The private shard descriptor deliberately contains no collection recipe.
		Collection: &datapb.CollectionDescription{}, Segments: segDescList,
		SegmentIDs: segmentIDs, BuildIDs: manifestBuildIDs, IndexFilesFromManifest: h.s.indexMeta.UsesSegmentSummaries(),
	}
	if shard == "" {
		populateSnapshotMetadata(data, collInfo, indexes)
	}
	return data, nil
}

// PopulateSnapshotMetadata is called under the final CChannel-ordered callback.
// It does not read or replace the shard data frozen by AckOnce.
func (h *ServerHandler) PopulateSnapshotMetadata(ctx context.Context, data *snapshotstorage.SnapshotData) error {
	collectionID := data.SnapshotInfo.GetCollectionId()
	// get coll info
	collInfo, err := h.s.meta.GetCollectionOrNotFound(collectionID)
	if err != nil {
		return err
	}
	populateSnapshotMetadata(data, collInfo, h.s.indexMeta.GetIndexesForCollection(collectionID, ""))
	return nil
}

func snapshotIndexInfo(idx *model.Index) *indexpb.IndexInfo {
	return &indexpb.IndexInfo{
		IndexID:         idx.IndexID,
		CollectionID:    idx.CollectionID,
		FieldID:         idx.FieldID,
		IndexName:       idx.IndexName,
		TypeParams:      idx.TypeParams,
		IndexParams:     idx.IndexParams,
		IsAutoIndex:     idx.IsAutoIndex,
		UserIndexParams: idx.UserIndexParams,
	}
}

func populateSnapshotMetadata(data *snapshotstorage.SnapshotData, collInfo *meta.CollectionInfo, indexes []*model.Index) {
	partitionIDs := slices.Clone(collInfo.Partitions)
	partitionMapping := maps.Clone(collInfo.PartitionIDsByName)
	for name, id := range partitionMapping {
		if !slices.Contains(partitionIDs, id) {
			delete(partitionMapping, name)
		}
	}

	indexInfos := make([]*indexpb.IndexInfo, 0, len(indexes))
	for _, idx := range indexes {
		indexInfos = append(indexInfos, snapshotIndexInfo(idx))
	}

	// Clone schema and add consistency level to properties
	// This is needed because mustConsumeConsistencyLevel in restore expects consistency level in schema.Properties
	schema := proto.Clone(collInfo.Schema).(*schemapb.CollectionSchema)
	isTruncatingFlag := func(property *commonpb.KeyValuePair) bool {
		return property.GetKey() == common.CollectionOnTruncatingKey
	}
	schema.Properties = slices.DeleteFunc(schema.Properties, isTruncatingFlag)
	schema.Properties = append(schema.Properties, &commonpb.KeyValuePair{
		Key:   common.ConsistencyLevel,
		Value: strconv.Itoa(int(collInfo.ConsistencyLevel)),
	})

	data.Collection = &datapb.CollectionDescription{
		Schema:              schema,
		NumShards:           int64(collInfo.ShardsNum),
		NumPartitions:       int64(len(partitionIDs)),
		ConsistencyLevel:    collInfo.ConsistencyLevel,
		Properties:          slices.DeleteFunc(common.CloneKeyValuePairs(collInfo.Properties), isTruncatingFlag),
		Partitions:          partitionMapping,
		VirtualChannelNames: slices.Clone(collInfo.VChannelNames),
	}
	data.SnapshotInfo.PartitionIds = partitionIDs
	data.Indexes = indexInfos
}

func (h *ServerHandler) captureSnapshotSegment(ctx context.Context, collectionID, segmentID int64, physical func(*model.Index) bool) (*meta.SegmentInfo, map[int64]*model.SegmentIndex) {
	// Column replacement publishes the manifest and retires index rows under
	// the writer lock, with the field-index lock acquired first.
	h.s.indexMeta.RLockFieldIndexes()
	defer h.s.indexMeta.RUnlockFieldIndexes()
	defer h.s.meta.LockSegments(segmentID)()

	info := h.s.meta.GetSegment(ctx, segmentID)
	if info == nil || info.GetState() == commonpb.SegmentState_Dropped || info.GetIsImporting() ||
		info.GetState() == commonpb.SegmentState_Importing {
		return nil, nil
	}
	return info.Clone(), h.s.indexMeta.GetSegmentIndexTasksLocked(collectionID, segmentID, physical)
}

func collectSnapshotIndexSummaries(segment *datapb.SegmentInfo, definitions map[int64]*indexpb.IndexInfo, tasks map[int64]*model.SegmentIndex, rootPath string) ([]*indexpb.IndexFilePathInfo, []int64, error) {
	records, artifacts, err := meta.MergeSegmentIndexSummaries(segment, tasks, func(id int64) bool { return definitions[id] != nil })
	if err != nil {
		return nil, nil, err
	}
	var explicit []*indexpb.IndexFilePathInfo
	buildIDs := make([]int64, 0, len(artifacts))
	for id, record := range records {
		if record.IndexState != commonpb.IndexState_Finished || definitions[id] == nil {
			continue
		}
		if _, hasArtifact := artifacts[id]; hasArtifact {
			buildIDs = append(buildIDs, record.BuildID)
			continue
		}
		definition := definitions[id]
		params := segmentIndexParams(definition.GetIndexParams(), definition.GetTypeParams(), record.IndexType)
		info := indexFilePathInfo(segment.GetID(), record, definition, params)
		info.IndexName = definition.GetIndexName()
		info.IndexFilePaths, err = meta.SegmentIndexFilePaths(rootPath, record, segment)
		if err != nil {
			return nil, nil, err
		}
		explicit = append(explicit, info)
	}
	return explicit, buildIDs, nil
}

func uncompressJSONStats(h *ServerHandler, segInfo *datapb.SegmentInfo, jsonStats *datapb.JsonKeyStats) *datapb.JsonKeyStats {
	uncompressedJSONStats := proto.Clone(jsonStats).(*datapb.JsonKeyStats)
	statsMap := map[int64]*datapb.JsonKeyStats{jsonStats.GetFieldID(): uncompressedJSONStats}
	metautil.BuildJSONKeyStatsPaths(h.s.meta.ChunkManager.RootPath(), segInfo, statsMap)
	return uncompressedJSONStats
}

func (h *ServerHandler) GetDeltaLogFromCompactTo(ctx context.Context, segmentID UniqueID) ([]*datapb.FieldBinlog, error) {
	var getChildrenDelta func(id UniqueID) ([]*datapb.FieldBinlog, error)
	getChildrenDelta = func(id UniqueID) ([]*datapb.FieldBinlog, error) {
		children, ok := h.s.meta.GetCompactionTo(id)
		// double-check the segment, maybe the segment is being dropped concurrently.
		if !ok {
			mlog.Warn(ctx, "failed to get segment, this may have been cleaned", mlog.FieldSegmentID(id))
			err := merr.WrapErrSegmentNotFound(id)
			return nil, err
		}
		allDeltaLogs := make([]*datapb.FieldBinlog, 0)
		for _, child := range children {
			clonedChild := child.Clone()
			// child segment should decompress binlog path
			if err := binlog.DecompressBinLog(storage.DeleteBinlog, clonedChild.GetCollectionID(), clonedChild.GetPartitionID(), clonedChild.GetID(), clonedChild.GetDeltalogs()); err != nil {
				mlog.Warn(ctx, "failed to decompress delta binlog", mlog.FieldSegmentID(clonedChild.GetID()), mlog.Err(err))
				return nil, err
			}
			allDeltaLogs = append(allDeltaLogs, clonedChild.GetDeltalogs()...)
			allChildrenDeltas, err := getChildrenDelta(child.GetID())
			if err != nil {
				return nil, err
			}
			allDeltaLogs = append(allDeltaLogs, allChildrenDeltas...)
		}

		return allDeltaLogs, nil
	}

	return getChildrenDelta(segmentID)
}

// mergeSnapshotDeltaStats incrementally folds compactTo deltalogs into stats
// without resetting previously accumulated manifest-owned delta counters.
func mergeSnapshotDeltaStats(stats *datapb.Statistics, addedDeltalogs []*datapb.FieldBinlog) {
	if stats == nil || len(addedDeltalogs) == 0 {
		return
	}
	deltaInc := storage.BuildStatsFromFieldBinlogs(nil, nil, nil, addedDeltalogs)
	if inc := deltaInc.GetDeltaBinlogSize(); inc > 0 {
		headroom := snapshotstorage.CapSegmentStatsSize(stats.GetInsertBinlogSize(), stats.GetStatsBinlogSize(), math.MaxInt64)
		if stats.DeltaBinlogSize >= headroom {
			stats.DeltaBinlogSize = headroom
		} else if inc > headroom-stats.DeltaBinlogSize {
			stats.DeltaBinlogSize = headroom
		} else {
			stats.DeltaBinlogSize += inc
		}
	}
	stats.DeltaBinlogCount += deltaInc.GetDeltaBinlogCount()
	stats.DeleteNumRows += deltaInc.GetDeleteNumRows()
	if tsFrom := deltaInc.GetDeltaTimestampFrom(); tsFrom != 0 && (stats.DeltaTimestampFrom == 0 || tsFrom < stats.DeltaTimestampFrom) {
		stats.DeltaTimestampFrom = tsFrom
	}
	if tsTo := deltaInc.GetDeltaTimestampTo(); tsTo > stats.DeltaTimestampTo {
		stats.DeltaTimestampTo = tsTo
	}
}

func (h *ServerHandler) snapshotDescription(segInfo *datapb.SegmentInfo, indexFiles []*indexpb.IndexFilePathInfo, external bool) *datapb.SegmentDescription {
	uncompressedJSONStats := make(map[int64]*datapb.JsonKeyStats)
	for id, jsonStats := range segInfo.GetJsonKeyStats() {
		uncompressedJSONStats[id] = uncompressJSONStats(h, segInfo, jsonStats)
	}
	var fieldSizes *datapb.FieldLogicalSizes
	if !external {
		fieldSizes = meta.SegmentFieldLogicalSizes(segInfo)
	}
	var stats *datapb.Statistics
	if segInfo.GetStorageVersion() >= storage.StorageV3 {
		stats = segInfo.GetStats()
		if stats != nil {
			stats.FieldLogicalSizes = nil
		}
		if !snapshotstorage.HasNonEmptySegmentStats(stats) {
			stats = nil
		}
	}
	return &datapb.SegmentDescription{
		SegmentId:         segInfo.GetID(),
		SegmentLevel:      segInfo.GetLevel(),
		PartitionId:       segInfo.GetPartitionID(),
		ChannelName:       segInfo.GetInsertChannel(),
		NumOfRows:         segInfo.GetNumOfRows(),
		StartPosition:     segInfo.GetStartPosition(),
		DmlPosition:       segInfo.GetDmlPosition(),
		CommitTimestamp:   segInfo.GetCommitTimestamp(),
		StorageVersion:    segInfo.GetStorageVersion(),
		IsSorted:          segInfo.GetIsSorted(),
		Binlogs:           segInfo.GetBinlogs(),
		Deltalogs:         segInfo.GetDeltalogs(),
		Statslogs:         segInfo.GetStatslogs(),
		Bm25Statslogs:     segInfo.GetBm25Statslogs(),
		IndexFiles:        indexFiles,
		JsonKeyIndexFiles: uncompressedJSONStats,
		TextIndexFiles:    segInfo.GetTextStatsLogs(),
		ManifestPath:      segInfo.GetManifestPath(),
		ManifestHasIndex:  proto.Bool(segInfo.GetManifestHasIndex()),
		FieldLogicalSizes: fieldSizes,
		Stats:             stats,
	}
}
