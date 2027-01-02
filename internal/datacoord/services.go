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
	"fmt"
	"math"
	"slices"
	"sort"
	"strconv"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"
	"golang.org/x/time/rate"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/coordinator/snmanager"
	"github.com/milvus-io/milvus/internal/datacoord/bulkimport"
	"github.com/milvus-io/milvus/internal/datacoord/compaction"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/segment"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/metastore/model"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/channel"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/util/componentutil"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/internal/util/importutilv2/importid"
	"github.com/milvus-io/milvus/internal/util/segmentutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/interceptor"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// GetTimeTickChannel legacy API, returns time tick channel name
func (s *Server) GetTimeTickChannel(ctx context.Context, req *internalpb.GetTimeTickChannelRequest) (*milvuspb.StringResponse, error) {
	return &milvuspb.StringResponse{
		Status: merr.Success(),
		Value:  Params.CommonCfg.DataCoordTimeTick.GetValue(),
	}, nil
}

// GetStatisticsChannel legacy API, returns statistics channel name
func (s *Server) GetStatisticsChannel(ctx context.Context, req *internalpb.GetStatisticsChannelRequest) (*milvuspb.StringResponse, error) {
	return &milvuspb.StringResponse{
		Status: merr.Status(merr.WrapErrChannelNotFound("no statistics channel")),
	}, nil
}

// Flush waits for collection-wide L1 and L0 completion when streaming is enabled.
// The legacy path seals segments and leaves persistence to the flush policy.
func (s *Server) Flush(ctx context.Context, req *datapb.FlushRequest) (*datapb.FlushResponse, error) {
	mlog.Info(ctx, "receive flush request")
	ctx, sp := otel.Tracer(typeutil.DataCoordRole).Start(ctx, "DataCoord-Flush")
	defer sp.End()

	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &datapb.FlushResponse{
			Status: merr.Status(err),
		}, nil
	}

	bc, err := s.ddl.StartLocalFlushBroadcast(ctx, req.GetCollectionID())
	if err != nil {
		return &datapb.FlushResponse{
			Status: merr.Status(err),
		}, nil
	}
	defer bc.Close()

	flushResult, err := s.flushCollection(ctx, req, bc)
	if err != nil {
		return &datapb.FlushResponse{Status: merr.Status(err)}, nil
	}

	return &datapb.FlushResponse{
		Status:          merr.Success(),
		DbID:            req.GetDbID(),
		CollectionID:    req.GetCollectionID(),
		SegmentIDs:      flushResult.GetSegmentIDs(),
		TimeOfSeal:      flushResult.GetTimeOfSeal(),
		FlushSegmentIDs: flushResult.GetFlushSegmentIDs(),
		FlushTs:         flushResult.GetFlushTs(),
		ChannelCps:      flushResult.GetChannelCps(),
	}, nil
}

// broadcastManualFlush waits for L1 and L0 completion on every collection VChannel.
func (s *Server) broadcastManualFlush(ctx context.Context, bc broadcaster.BroadcastAPI, coll *meta.CollectionInfo, msgID int64) error {
	// Proxy assigns one ID per Flush task. Direct calls without an ID must
	// remain independent even when they target the same collection.
	var key message.IdempotencyKey
	if msgID != 0 {
		key = message.NewCollectionScopedIdempotencyKey(coll.ID, strconv.FormatInt(msgID, 10))
	}
	msg := message.NewManualFlushMessageBuilderV2().
		WithUnreplicable().
		WithIdempotencyKey(key).
		WithHeader(&message.ManualFlushMessageHeader{CollectionId: coll.ID}).
		WithBody(&message.ManualFlushMessageBody{}).
		WithBroadcast(coll.VChannelNames, message.OptBuildBroadcastAckSyncUp()).
		MustBuildBroadcast()
	_, err := bc.Broadcast(ctx, msg)
	// Without a key, retry only if the broadcaster never registered the task.
	// Skip re-wrapping if Broadcast already classified a pre-registration shutdown.
	if err != nil && !errors.Is(err, merr.ErrServiceUnavailable) && status.AsStreamingError(err).IsOnShutdown() && (key != "" || broadcaster.IsBroadcastTaskNotCreated(err)) {
		return merr.WrapErrServiceUnavailableErr(err, "manual flush interrupted by broadcaster shutdown")
	}
	return err
}

func (s *Server) flushCollection(ctx context.Context, req *datapb.FlushRequest, bc broadcaster.BroadcastAPI) (*datapb.FlushResult, error) {
	collectionID := req.GetCollectionID()
	channelCPs := make(map[string]*msgpb.MsgPosition, 0)
	coll, err := s.handler.GetCollection(ctx, collectionID)
	if err != nil {
		mlog.Warn(ctx, "fail to get collection", mlog.Err(err))
		return nil, err
	}
	if coll == nil {
		return nil, merr.WrapErrCollectionNotFound(collectionID)
	}
	// channel checkpoints must be gotten before sealSegment, make sure checkpoints is earlier than segment's endts
	for _, vchannel := range coll.VChannelNames {
		cp := s.meta.GetChannelCheckpoint(vchannel)
		channelCPs[vchannel] = cp
	}

	timeOfSeal := time.Now()

	// AckSyncUp proves completion directly. The response therefore carries no
	// flush timestamp: zero tells GetFlushState that no independently reported
	// channel checkpoint needs to be checked.
	if err := s.broadcastManualFlush(ctx, bc, coll, req.GetBase().GetMsgID()); err != nil {
		return nil, err
	}

	segments := s.meta.GetSegmentsOfCollection(ctx, collectionID)
	flushSegmentIDs := make([]UniqueID, 0, len(segments))
	for _, seg := range segments {
		if seg != nil &&
			meta.IsFlushState(seg.GetState()) &&
			seg.GetLevel() != datapb.SegmentLevel_L0 { // SegmentLevel_Legacy, SegmentLevel_L1, SegmentLevel_L2
			flushSegmentIDs = append(flushSegmentIDs, seg.GetID())
		}
	}

	mlog.Info(ctx, "flush response with segments",
		mlog.Int64("collectionID", collectionID),
		mlog.Int("flushedSegmentsCount", len(flushSegmentIDs)),
		mlog.Time("timeOfSeal", timeOfSeal))

	return &datapb.FlushResult{
		CollectionID:    collectionID,
		TimeOfSeal:      timeOfSeal.Unix(),
		FlushSegmentIDs: flushSegmentIDs,
		ChannelCps:      channelCPs,
		DbName:          coll.DatabaseName,
		CollectionName:  coll.Schema.GetName(),
	}, nil
}

func (s *Server) FlushAll(ctx context.Context, req *datapb.FlushAllRequest) (*datapb.FlushAllResponse, error) {
	mlog.Info(ctx, "receive FlushAll request")

	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &datapb.FlushAllResponse{
			Status: merr.Status(err),
		}, nil
	}

	// Create a new broadcaster with exclusive cluster resource key.
	broadcaster, err := broadcast.StartUnreplicableBroadcastWithResourceKeys(ctx, message.NewExclusiveClusterResourceKey())
	if err != nil {
		return &datapb.FlushAllResponse{
			Status: merr.Status(err),
		}, nil
	}
	defer broadcaster.Close()

	cc := channel.GetClusterChannels()
	broadcastFlushAllMsg := message.NewFlushAllMessageBuilderV2().
		WithUnreplicable().
		WithHeader(&message.FlushAllMessageHeader{}).
		WithBody(&message.FlushAllMessageBody{}).
		WithClusterLevelBroadcast(cc, message.OptBuildBroadcastAckSyncUp()).
		MustBuildBroadcast()
	res, err := broadcaster.Broadcast(ctx, broadcastFlushAllMsg)
	if err != nil {
		mlog.Warn(ctx, "broadcast FlushAllMessage fail", mlog.Err(err))
		return &datapb.FlushAllResponse{
			Status: merr.Status(err),
		}, nil
	}

	flushAllMsgs := make(map[string]*commonpb.ImmutableMessage, len(res.AppendResults))
	msgs := broadcastFlushAllMsg.SplitIntoMutableMessage()
	for _, msg := range msgs {
		appendResult := res.GetAppendResult(msg.VChannel())
		// if is control channel, convert it to physical channel.
		pchannel := msg.PChannel()
		flushAllMsgs[pchannel] = msg.WithTimeTick(appendResult.TimeTick).
			WithLastConfirmed(appendResult.LastConfirmedMessageID).
			IntoImmutableMessage(appendResult.MessageID).
			IntoImmutableMessageProto()
		// Backup can explicitly replicate this response copy to align secondary
		// positions. The broadcast persisted in the local WAL remains unreplicable.
		message.RemoveUnreplicable(flushAllMsgs[pchannel])
	}
	mlog.Info(ctx, "FlushAll successfully", mlog.FieldMessages(msgs))
	return &datapb.FlushAllResponse{
		Status:       merr.Success(),
		FlushAllMsgs: flushAllMsgs,
		ClusterInfo: &milvuspb.ClusterInfo{
			ClusterId: Params.CommonCfg.ClusterID.GetValue(),
			Cchannel:  cc.ControlChannel,
			Pchannels: cc.Channels,
		},
	}, nil
}

// AssignSegmentID was the row-quota allocation of the pre-streaming write
// path. Growing segments are allocated by the streaming node through
// AllocSegment now; the RPC is kept in the service definition only.
func (s *Server) AssignSegmentID(ctx context.Context, req *datapb.AssignSegmentIDRequest) (*datapb.AssignSegmentIDResponse, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &datapb.AssignSegmentIDResponse{
			Status: merr.Status(err),
		}, nil
	}
	return &datapb.AssignSegmentIDResponse{
		Status: merr.Status(merr.Wrap(merr.ErrServiceUnimplemented, "AssignSegmentID is removed, growing segments are allocated by the streaming node")),
	}, nil
}

// AllocSegment alloc a new growing segment, add it into segment meta.
// Only used by Streamingnode, should be deprecated in the future after growing segment fully managed by streaming node.
func (s *Server) AllocSegment(ctx context.Context, req *datapb.AllocSegmentRequest) (*datapb.AllocSegmentResponse, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &datapb.AllocSegmentResponse{Status: merr.Status(err)}, nil
	}
	// !!! SegmentId must be allocated from rootCoord id allocation.
	if req.GetCollectionId() == 0 || req.GetPartitionId() == 0 || req.GetVchannel() == "" || req.GetSegmentId() == 0 {
		return &datapb.AllocSegmentResponse{Status: merr.Status(merr.ErrParameterInvalid)}, nil
	}
	// Alloc new growing segment and return the segment info.
	segmentInfo, err := s.segmentManager.AllocNewGrowingSegment(
		ctx,
		segment.AllocNewGrowingSegmentRequest{
			CollectionID:         req.GetCollectionId(),
			PartitionID:          req.GetPartitionId(),
			SegmentID:            req.GetSegmentId(),
			ChannelName:          req.GetVchannel(),
			StorageVersion:       req.GetStorageVersion(),
			IsCreatedByStreaming: req.GetIsCreatedByStreaming(),
			SchemaVersion:        req.GetSchemaVersion(),
		},
	)
	if err != nil {
		return &datapb.AllocSegmentResponse{Status: merr.Status(err)}, nil
	}
	clonedSegmentInfo := segmentInfo.Clone()
	return &datapb.AllocSegmentResponse{
		SegmentInfo: clonedSegmentInfo.SegmentInfo,
		Status:      merr.Success(),
	}, nil
}

// GetSegmentStates returns segments state
func (s *Server) GetSegmentStates(ctx context.Context, req *datapb.GetSegmentStatesRequest) (*datapb.GetSegmentStatesResponse, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &datapb.GetSegmentStatesResponse{
			Status: merr.Status(err),
		}, nil
	}

	resp := &datapb.GetSegmentStatesResponse{
		Status: merr.Success(),
	}
	for _, segmentID := range req.SegmentIDs {
		state := &datapb.SegmentStateInfo{
			SegmentID: segmentID,
		}
		segmentInfo := s.meta.GetHealthySegment(ctx, segmentID)
		if segmentInfo == nil {
			state.State = commonpb.SegmentState_NotExist
		} else {
			state.State = segmentInfo.GetState()
			state.StartPosition = segmentInfo.GetStartPosition()
		}
		resp.States = append(resp.States, state)
	}

	return resp, nil
}

// GetInsertBinlogPaths returns binlog paths info for requested segments
func (s *Server) GetInsertBinlogPaths(ctx context.Context, req *datapb.GetInsertBinlogPathsRequest) (*datapb.GetInsertBinlogPathsResponse, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &datapb.GetInsertBinlogPathsResponse{
			Status: merr.Status(err),
		}, nil
	}

	seg := s.meta.GetHealthySegment(ctx, req.GetSegmentID())
	if seg == nil {
		return &datapb.GetInsertBinlogPathsResponse{
			Status: merr.Status(merr.WrapErrSegmentNotFound(req.GetSegmentID())),
		}, nil
	}

	seg = seg.Clone()

	err := binlog.DecompressBinLog(storage.InsertBinlog, seg.GetCollectionID(), seg.GetPartitionID(), seg.GetID(), seg.GetBinlogs())
	if err != nil {
		return &datapb.GetInsertBinlogPathsResponse{
			Status: merr.Status(err),
		}, nil
	}
	resp := &datapb.GetInsertBinlogPathsResponse{
		Status: merr.Success(),
	}
	binlogs := seg.GetBinlogs()
	fids := make([]UniqueID, 0, len(binlogs))
	paths := make([]*internalpb.StringList, 0, len(binlogs))
	for _, field := range binlogs {
		fids = append(fids, field.GetFieldID())
		binlogs := field.GetBinlogs()
		p := make([]string, 0, len(binlogs))
		for _, log := range binlogs {
			p = append(p, log.GetLogPath())
		}
		paths = append(paths, &internalpb.StringList{Values: p})
	}
	resp.FieldIDs = fids
	resp.Paths = paths
	return resp, nil
}

// GetCollectionStatistics returns statistics for collection
// for now only row count is returned
func (s *Server) GetCollectionStatistics(ctx context.Context, req *datapb.GetCollectionStatisticsRequest) (*datapb.GetCollectionStatisticsResponse, error) {
	mlog.Info(context.TODO(), "received request to get collection statistics")
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &datapb.GetCollectionStatisticsResponse{
			Status: merr.Status(err),
		}, nil
	}

	resp := &datapb.GetCollectionStatisticsResponse{
		Status: merr.Success(),
	}
	nums := s.meta.GetNumRowsOfCollection(ctx, req.CollectionID)
	resp.Stats = append(resp.Stats, &commonpb.KeyValuePair{Key: "row_count", Value: strconv.FormatInt(nums, 10)})

	// Calculate schema version consistency proportion
	// Only report when schema version > 0 (i.e., AlterCollectionSchema has been called)
	collection := s.meta.GetCollection(req.CollectionID)
	if collection != nil && collection.Schema != nil && collection.Schema.GetVersion() > 0 {
		collectionSchemaVersion := collection.Schema.GetVersion()
		// Growing segments are excluded from the consistency gate as a workaround until
		// companion PR #48865 lands. Streaming-created growing segments currently carry
		// SchemaVersion=0 because the propagation chain in segment_alloc_worker.go and
		// msg_handler_impl.go does not yet pass SchemaVersion through. Including them
		// would cause the gate to never reach 100% under any write traffic, permanently
		// blocking subsequent schema-change DDLs.
		//
		// This is safe: growing segments will eventually be sealed/flushed, at which
		// point the backfill policy picks them up and updates their SchemaVersion. The
		// consistency gate only needs to prove that all data eligible for backfill has
		// been backfilled — growing segments are not yet eligible.
		//
		// L0 segments are also excluded: they only contain delete logs, so there is no
		// user data to backfill and no schema version consistency to track.
		//
		// TODO: remove the Growing exclusion once #48865 lands and streaming-created
		// segments carry the correct SchemaVersion from creation.
		segments := s.meta.SelectSegments(ctx, meta.WithCollection(req.CollectionID), meta.SegmentFilterFunc(func(si *meta.SegmentInfo) bool {
			return meta.IsSegmentHealthy(si) &&
				!si.GetIsImporting() &&
				!si.GetIsInvisible() &&
				si.GetLevel() != datapb.SegmentLevel_L0 &&
				si.GetState() != commonpb.SegmentState_Growing
		}))

		// When there are no segments the collection is trivially consistent; emit nothing so the
		// proxy treats the absent keys as "no backfill in progress" and allows the DDL through.
		if len(segments) > 0 {
			consistentCount := 0
			for _, seg := range segments {
				if seg.GetSchemaVersion() == collectionSchemaVersion {
					consistentCount++
				}
			}
			// Backfilled compaction outputs stay behind their retired parents in
			// DataView until required indexes finish building and the new view is
			// published. Keep the gate below total while DataView still serves any
			// pre-backfill segment so loaders and snapshots observe the new schema.
			if consistentCount == len(segments) && s.meta.DataViewManager != nil {
				ref, dvErr := s.meta.DataViewManager.Latest(ctx, req.CollectionID)
				if dvErr != nil {
					consistentCount = 0
				} else if ref != nil {
					// Pre-seed with segments already verified consistent so steady state
					// avoids per-segment Meta lookups and serves as the dedup set.
					checked := make(map[int64]struct{}, len(segments))
					for _, seg := range segments {
						checked[seg.GetID()] = struct{}{}
					}
					outdated := 0
					for _, shard := range ref.DataView().GetShards() {
						for _, part := range shard.GetPartitions() {
							if slices.Contains(collection.DroppingPartitions, part.GetPartitionId()) {
								continue
							}
							for _, segID := range part.GetSegmentIds() {
								if _, ok := checked[segID]; ok {
									continue
								}
								checked[segID] = struct{}{}
								if seg := s.meta.GetSegment(ctx, segID); seg != nil && seg.GetSchemaVersion() != collectionSchemaVersion {
									outdated++
								}
							}
						}
					}
					ref.Deref()
					consistentCount = max(0, consistentCount-outdated)
				}
			}
			mlog.Info(ctx, "calculated schema version consistency",
				mlog.Int32("collectionSchemaVersion", collectionSchemaVersion),
				mlog.Int("totalSegments", len(segments)),
				mlog.Int("consistentSegments", consistentCount))
			// Emit raw integer counts instead of a floating-point proportion to avoid the rounding
			// hazard where e.g. 99999/100000 = 99.999% formats as "100.00" with "%.2f" and would
			// falsely satisfy a 100% gate check.  Proxy compares these as exact integers.
			resp.Stats = append(resp.Stats,
				&commonpb.KeyValuePair{
					Key:   common.SchemaVersionConsistentSegmentsKey,
					Value: strconv.Itoa(consistentCount),
				},
				&commonpb.KeyValuePair{
					Key:   common.SchemaVersionTotalSegmentsKey,
					Value: strconv.Itoa(len(segments)),
				},
			)
		}
	}

	mlog.Info(context.TODO(), "success to get collection statistics", mlog.Any("response", resp))
	return resp, nil
}

// GetPartitionStatistics returns statistics for partition
// if partID is empty, return statistics for all partitions of the collection
// for now only row count is returned
func (s *Server) GetPartitionStatistics(ctx context.Context, req *datapb.GetPartitionStatisticsRequest) (*datapb.GetPartitionStatisticsResponse, error) {
	resp := &datapb.GetPartitionStatisticsResponse{
		Status: merr.Success(),
	}
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &datapb.GetPartitionStatisticsResponse{
			Status: merr.Status(err),
		}, nil
	}
	nums := int64(0)
	if len(req.GetPartitionIDs()) == 0 {
		nums = s.meta.GetNumRowsOfCollection(ctx, req.CollectionID)
	}
	for _, partID := range req.GetPartitionIDs() {
		num := s.meta.GetNumRowsOfPartition(ctx, req.CollectionID, partID)
		nums += num
	}
	resp.Stats = append(resp.Stats, &commonpb.KeyValuePair{Key: "row_count", Value: strconv.FormatInt(nums, 10)})
	mlog.Info(context.TODO(), "success to get partition statistics", mlog.Any("response", resp))
	return resp, nil
}

// GetSegmentInfoChannel legacy API, returns segment info statistics channel
func (s *Server) GetSegmentInfoChannel(ctx context.Context, req *datapb.GetSegmentInfoChannelRequest) (*milvuspb.StringResponse, error) {
	return &milvuspb.StringResponse{
		Status: merr.Success(),
		Value:  Params.CommonCfg.DataCoordSegmentInfo.GetValue(),
	}, nil
}

// GetSegmentInfo returns segment info requested, status, row count, etc included
// Called by: QueryCoord, DataNode, IndexCoord, Proxy.
func (s *Server) GetSegmentInfo(ctx context.Context, req *datapb.GetSegmentInfoRequest) (*datapb.GetSegmentInfoResponse, error) {
	resp := &datapb.GetSegmentInfoResponse{
		Status: merr.Success(),
	}
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &datapb.GetSegmentInfoResponse{
			Status: merr.Status(err),
		}, nil
	}
	collectionID := req.GetIndexResourceCollectionId()
	projectIndexes := collectionID != 0 && s.indexMeta.UsesSegmentSummaries()
	var indexes []*model.Index
	var tasks map[int64]map[int64]*model.SegmentIndex
	if projectIndexes {
		// A build can publish a summary and retire its task while the response
		// is assembled. Read tasks first so the later segment snapshot sees
		// the summary whenever the task has already retired.
		indexes, tasks = s.indexMeta.GetQueryViewIndexSnapshot(collectionID, req.GetSegmentIDs(), nil)
	}
	infos := make([]*datapb.SegmentInfo, 0, len(req.GetSegmentIDs()))
	channelCPs := make(map[string]*msgpb.MsgPosition)

	for _, id := range req.SegmentIDs {
		var info *meta.SegmentInfo
		if req.IncludeUnHealthy {
			info = s.meta.GetSegment(ctx, id)
			// info may be not-nil, but ok is false when the segment is being dropped concurrently.
			if info == nil {
				mlog.Warn(context.TODO(), "failed to get segment, this may have been cleaned", mlog.Int64("segmentID", id))
				err := merr.WrapErrSegmentNotFound(id)
				resp.Status = merr.Status(err)
				return resp, nil
			}

			// Fallback loading keeps the parent segment identity, but the delete
			// sources produced by compact-to descendants must be overlaid on the
			// cloned response so QueryNode can filter rows deleted after compaction.
			clonedInfo := info.Clone()
			if err := s.appendCompactToDeleteSources(ctx, clonedInfo, id); err != nil {
				resp.Status = merr.Status(err)
				return resp, nil
			}
			segmentutil.ReCalcRowCount(info.SegmentInfo, clonedInfo.SegmentInfo)
			infos = append(infos, clonedInfo.SegmentInfo)
		} else {
			info = s.meta.GetHealthySegment(ctx, id)
			if info == nil {
				err := merr.WrapErrSegmentNotFound(id)
				resp.Status = merr.Status(err)
				return resp, nil
			}
			clonedInfo := info.Clone()
			segmentutil.ReCalcRowCount(info.SegmentInfo, clonedInfo.SegmentInfo)
			infos = append(infos, clonedInfo.SegmentInfo)
		}
		vchannel := info.InsertChannel
		if _, ok := channelCPs[vchannel]; vchannel != "" && !ok {
			channelCPs[vchannel] = s.meta.GetChannelCheckpoint(vchannel)
		}
	}
	resp.Infos = infos
	resp.ChannelCheckpoint = channelCPs
	if projectIndexes {
		var err error
		resp.IndexResourceInfo, err = projectIndexResourceInfo(collectionID, infos, indexes, tasks)
		if err != nil {
			resp.Status = merr.Status(err)
		}
	}
	return resp, nil
}

// appendCompactToDeleteSources mutates clonedInfo with delete sources from all
// compact-to descendants of segmentID. Manifest-backed descendants stay as
// manifest paths; legacy descendants contribute decompressed deltalog entries.
func (s *Server) appendCompactToDeleteSources(ctx context.Context, clonedInfo *meta.SegmentInfo, segmentID UniqueID) error {
	children, ok := s.meta.GetCompactionTo(segmentID)
	if !ok {
		mlog.Warn(ctx, "failed to get segment, this may have been cleaned",
			mlog.Int64("segmentID", segmentID))
		return merr.WrapErrSegmentNotFound(segmentID)
	}

	for _, child := range children {
		// Keep each child delete source in its native representation. QueryNode
		// merges both manifest-backed and legacy delete data during segment load.
		if child.GetManifestPath() != "" {
			clonedInfo.ChildManifestPaths = append(clonedInfo.ChildManifestPaths, child.GetManifestPath())
		} else {
			clonedChild := child.Clone()
			if err := binlog.DecompressBinLog(storage.DeleteBinlog, clonedChild.GetCollectionID(), clonedChild.GetPartitionID(), clonedChild.GetID(), clonedChild.GetDeltalogs()); err != nil {
				mlog.Warn(ctx, "failed to decompress delta binlog",
					mlog.Int64("segmentID", clonedChild.GetID()), mlog.Err(err))
				return err
			}
			clonedInfo.Deltalogs = append(clonedInfo.Deltalogs, clonedChild.GetDeltalogs()...)
		}

		if err := s.appendCompactToDeleteSources(ctx, clonedInfo, child.GetID()); err != nil {
			return err
		}
	}
	return nil
}

// SaveBinlogPaths updates segment related binlog path
// works for Checkpoints and Flush
func (s *Server) SaveBinlogPaths(ctx context.Context, req *datapb.SaveBinlogPathsRequest) (*commonpb.Status, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return merr.Status(err), nil
	}

	var (
		nodeID      = req.GetBase().GetSourceID()
		channelName = req.GetChannel()
	)

	mlog.Info(context.TODO(), "receive SaveBinlogPaths request",
		mlog.Bool("isFlush", req.GetFlushed()),
		mlog.Bool("isDropped", req.GetDropped()),
		mlog.Any("checkpoints", req.GetCheckPoints()))

	// for compatibility issue , if len(channelName) not exist, skip the check
	// Also avoid to handle segment not found error if not the owner of shard
	if len(channelName) != 0 {
		// TODO: Current checker implementation is node id based, it cannot strictly promise when ABA channel assignment happens.
		// Meanwhile the match operation is not protected with the global segment meta with the same lock,
		// So the new recovery can happen with the old match operation concurrently, so it not safe enough to avoid double flush.
		// Moreover, the Match operation may be called if the flusher is ready to work, but the channel manager on coord don't see the assignment success.
		// So the match operation may be rejected and wait for retry.
		// TODO: We need to make an idempotent operation to avoid the double flush strictly.
		// Only a durable lifecycle tombstone allows a consumer to finish without
		// registration. An unavailable assignment must remain retryable.
		if funcutil.IsDroppedChannelCheckpoint(s.meta.GetChannelCheckpoint(channelName)) {
			return merr.Status(merr.WrapErrChannelNotFound(channelName)), nil
		}
		targetID, err := snmanager.StaticStreamingNodeManager.GetLatestWALLocated(ctx, channelName)
		if err != nil {
			return merr.Status(err), nil
		}
		if targetID != nodeID {
			err := merr.WrapErrChannelMisrouted(channelName, fmt.Sprintf("WAL owner is node %d, publisher is node %d", targetID, nodeID))
			mlog.Warn(ctx, "reject WAL publication from previous owner", mlog.Int64("nodeID", nodeID), mlog.Int64("channel nodeID", targetID), mlog.Err(err))
			return merr.Status(err), nil
		}
	}
	// for compatibility issue, before 2.3.4, SaveBinlogPaths has only logpath
	// try to parse path and fill logid
	err := binlog.CompressSaveBinlogPaths(req)
	if err != nil {
		mlog.Warn(context.TODO(), "fail to CompressSaveBinlogPaths", mlog.String("channel", channelName), mlog.Err(err))
		return merr.Status(err), nil
	}

	operators := []meta.UpdateOperator{}
	var flushedVersion *viewpb.DataVersion

	if req.GetSegLevel() == datapb.SegmentLevel_L0 {
		operators = append(operators, meta.CreateL0Operator(req.GetCollectionID(), req.GetPartitionID(), req.GetSegmentID(), req.GetChannel()))
	} else {
		seg := s.meta.GetSegment(ctx, req.GetSegmentID())
		// validate level one segment
		if seg == nil {
			err := merr.WrapErrSegmentNotFound(req.GetSegmentID())
			mlog.Warn(context.TODO(), "failed to get segment", mlog.Err(err))
			return merr.Status(err), nil
		}

		if req.GetFlushed() && seg.GetSealedAtDataVersion() != nil {
			return dataview.FlushResultStatus(seg.GetSealedAtDataVersion()), nil
		}
		if seg.State == commonpb.SegmentState_Dropped {
			mlog.Info(ctx, "save to dropped segment, ignore this request")
			if req.GetFlushed() {
				return dataview.FlushResultStatus(nil), nil
			}
			return merr.Success(), nil
		}

		if !meta.IsSegmentHealthy(seg) {
			err := merr.WrapErrSegmentNotFound(req.GetSegmentID())
			mlog.Warn(context.TODO(), "failed to get segment, the segment not healthy", mlog.Err(err))
			return merr.Status(err), nil
		}
		incomingStorageVersion := req.GetStorageVersion()
		if err := s.validateTextSegmentStorage(req, incomingStorageVersion); err != nil {
			mlog.Warn(context.TODO(), "invalid TEXT segment storage format", mlog.Err(err))
			return merr.Status(err), nil
		}

		operators = append(operators, meta.ValidateSaveBinlogStorageVersion(req.GetSegmentID(), incomingStorageVersion))

		// Set segment state
		if req.GetDropped() {
			operators = append(operators, meta.UpdateStatusOperator(req.GetSegmentID(), commonpb.SegmentState_Dropped))
		} else if req.GetFlushed() {
			// An indexed flush keeps its original row order and segment ID.
			// Only the physical sort path waits for a replacement segment.
			if meta.NeedsFlushSort(s.meta.GetCollection(req.GetCollectionID()), req.GetSegLevel()) {
				operators = append(operators, meta.SetSegmentIsInvisible(req.GetSegmentID(), true))
			}
			// set segment to SegmentState_Flushed
			operators = append(operators, meta.UpdateStatusOperator(req.GetSegmentID(), commonpb.SegmentState_Flushed))
		}
	}

	if req.GetWithFullBinlogs() {
		// check checkpoint will be executed at updateSegmentPack validation to ignore the illegal checkpoint update.
		operators = append(operators, meta.UpdateBinlogsFromSaveBinlogPathsOperator(
			req.GetSegmentID(),
			req.GetField2BinlogPaths(),
			req.GetField2StatslogPaths(),
			req.GetDeltalogs(),
			req.GetField2Bm25LogPaths(),
		), meta.UpdateCheckPointOperator(req.GetSegmentID(), req.GetCheckPoints(), true))
	} else {
		operators = append(operators, meta.AddBinlogsOperator(req.GetSegmentID(), req.GetField2BinlogPaths(), req.GetField2StatslogPaths(), req.GetDeltalogs(), req.GetField2Bm25LogPaths()),
			meta.UpdateCheckPointOperator(req.GetSegmentID(), req.GetCheckPoints()))
	}

	// save manifest, start positions and checkpoints
	operators = append(operators,
		meta.UpdateManifest(req.GetSegmentID(), req.GetManifestPath()),
		meta.UpdateStartPosition(req.GetStartPositions()),
		meta.UpdateAsDroppedIfEmptyWhenFlushing(req.GetSegmentID()),
		// Install cumulative statistics against the checkpoint row count and
		// manifest from this same mutation, not the pre-lock segment view.
		meta.UpdateSaveBinlogStats(req),
	)

	// Update segment info in memory and meta. Stale updates (segment already
	// flushed / outdated time tick) are swallowed inside UpdateSegmentsInfo as
	// benign no-ops, so any error here is a real failure.
	//
	// For a flushed non-L0 segment the DataView snapshot commits atomically
	// with SegmentMeta in one catalog txn (flush atomicity): the snapshot is
	// prepared under the DataView Collection lock, composed into the same
	// Update, and loaded into the manager memory only after the txn commits.
	// Lock order is DataView Collection lock -> segment writer lock (inside
	// UpdateSegmentsInfoAndDataView); the queue worker's Recompute takes only
	// the DataView lock (loadableProjection reads without a segment lock), so
	// no deadlock. On failure the lock is aborted and the StreamingNode retries
	// the whole SaveBinlogPaths until the DataView version is durably
	// published (the syncmgr meta writer retries indefinitely).
	//
	// The flush always synchronously advances streaming_version, even when
	// sort compaction marks the segment invisible in the same txn: the
	// segment's data is complete and loadable, invisible only means its
	// sorted output will replace it later (SortCompaction behaves exactly
	// like a regular compaction: output segment replaces the input). The
	// current invisible-while-published window is an acknowledged
	// contradiction that StreamingNode-side sorting of flushed segments will
	// eliminate in the future.
	if s.dataViewManager != nil && req.GetFlushed() && !req.GetDropped() && req.GetSegLevel() != datapb.SegmentLevel_L0 {
		seg := s.meta.GetSegment(ctx, req.GetSegmentID())
		// Skip zero-row segments: the same txn marks them Dropped via
		// UpdateAsDroppedIfEmptyWhenFlushing, so publishing them here would
		// serve a DataView listing a Dropped segment with no binlog or
		// manifest - exactly what loadableProjection excludes.
		//
		// The row count is committed inside the same txn by
		// UpdateCheckPointOperator, so a growing segment flushed before any
		// periodic checkpoint sync still reads 0 rows from meta here; gate on
		// the row count the request itself carries (the checkpoint rows that
		// the txn will commit, falling back to the current meta value) so the
		// flush is not left out of the DataView.
		hasRows := seg != nil && seg.GetNumOfRows() > 0
		if !hasRows {
			for _, cp := range req.GetCheckPoints() {
				if cp.GetSegmentID() == req.GetSegmentID() && cp.GetNumOfRows() > 0 {
					hasRows = true
					break
				}
			}
		}
		if hasRows {
			// Parse the Manifest version from the request (falling back to the
			// segment's persisted path) so the snapshot records the true
			// StorageV3 version instead of the "unknown, use SegmentMeta watch"
			// 0 marker - otherwise the next recompute rewrites the membership
			// and burns another snapshot version.
			manifestPath := req.GetManifestPath()
			if manifestPath == "" && seg != nil {
				manifestPath = seg.GetManifestPath()
			}
			manifestVersion := int64(0)
			if manifestPath != "" {
				if _, manifestVersion, err = packed.UnmarshalManifestPath(manifestPath); err != nil {
					mlog.Warn(ctx, "failed to parse Manifest path for DataView flush publish",
						mlog.Int64("segmentID", seg.GetID()), mlog.Err(err))
					return merr.Status(err), nil
				}
			}
			// The stats RowNum must match the SegmentInfo row count that this
			// txn commits. The checkpoint rows carried by the request are the
			// authoritative cumulative count UpdateCheckPointOperator stores
			// into SegmentInfo, so prefer them over the (possibly stale/zero)
			// pre-txn meta value - aligning the DataView with SegmentInfo.
			rowNum := seg.GetNumOfRows()
			for _, cp := range req.GetCheckPoints() {
				if cp.GetSegmentID() == req.GetSegmentID() && cp.GetNumOfRows() > 0 {
					rowNum = cp.GetNumOfRows()
					break
				}
			}
			flushView, commitView, abortView, err := s.dataViewManager.PrepareFlush(ctx, FlushDataViewEvent{
				CollectionID:           seg.GetCollectionID(),
				GrowingTransformStarts: map[string]uint64{seg.GetInsertChannel(): req.GetGrowingTransformStartAfterTimetick()},
				Segments: []dataview.LoadableSegment{{
					SegmentID:                   seg.GetID(),
					VChannel:                    seg.GetInsertChannel(),
					PartitionID:                 seg.GetPartitionID(),
					ManifestVersion:             manifestVersion,
					TransformStartAfterTimetick: meta.SegmentTransformStart(seg),
					RowNum:                      rowNum,
					Size:                        req.GetStats().GetInsertBinlogSize(),
				}},
			})
			if err != nil {
				mlog.Warn(ctx, "failed to prepare DataView flush snapshot", mlog.Err(err))
				return merr.Status(err), nil
			}
			// PrepareFlush holds the collection lock. Recheck after acquiring it:
			// another flush may have committed while this RPC was waiting.
			current := s.meta.GetSegment(ctx, req.GetSegmentID())
			if current == nil {
				abortView()
				return dataview.FlushResultStatus(nil), nil
			}
			if current.GetState() == commonpb.SegmentState_Dropped || current.GetSealedAtDataVersion() != nil {
				abortView()
				return dataview.FlushResultStatus(current.GetSealedAtDataVersion()), nil
			}
			flushedVersion = flushView.GetDataVersion()
			if flushedVersion != nil {
				operators = append(operators, meta.SetSealedAtDataVersion(req.GetSegmentID(), flushedVersion))
			}
			committed, err := s.meta.UpdateSegmentsInfoAndDataView(ctx, flushView, operators...)
			if err != nil {
				// Catalog failures were already retried in-function until
				// durably published; reaching here means the error is not
				// recoverable (e.g. context canceled). Release the prepared
				// snapshot and surface the error.
				abortView()
				mlog.Error(ctx, "save binlog, checkpoints and DataView failed", mlog.Err(err))
				return merr.Status(err), nil
			}
			if !committed {
				abortView()
				current = s.meta.GetSegment(ctx, req.GetSegmentID())
				if flushView == nil || current == nil || current.GetState() == commonpb.SegmentState_Dropped {
					return dataview.FlushResultStatus(nil), nil
				}
				if version := current.GetSealedAtDataVersion(); version != nil {
					return dataview.FlushResultStatus(version), nil
				}
				// The WAL interprets an empty version as retirement. A stale
				// seal of a live segment has no durable publication to acknowledge.
				return merr.Status(merr.WrapErrServiceUnavailableMsg("stale flush checkpoint or manifest for segment %d", req.GetSegmentID())), nil
			}
			commitView()
		} else {
			if err := s.meta.UpdateSegmentsInfo(ctx, operators...); err != nil {
				mlog.Error(ctx, "save binlog and checkpoints failed", mlog.Err(err))
				return merr.Status(err), nil
			}
		}
	} else {
		if err := s.meta.UpdateSegmentsInfo(ctx, operators...); err != nil {
			mlog.Error(ctx, "save binlog and checkpoints failed", mlog.Err(err))
			return merr.Status(err), nil
		}
	}

	s.meta.SetLastWrittenTime(req.GetSegmentID())
	mlog.Info(context.TODO(), "SaveBinlogPaths sync segment with meta",
		mlog.Any("checkpoints", req.GetCheckPoints()),
		mlog.Strings("binlogs", meta.StringifyBinlogs(req.GetField2BinlogPaths())),
		mlog.Strings("deltalogs", meta.StringifyBinlogs(req.GetDeltalogs())),
		mlog.Strings("statslogs", meta.StringifyBinlogs(req.GetField2StatslogPaths())),
		mlog.Strings("bm25logs", meta.StringifyBinlogs(req.GetField2Bm25LogPaths())),
	)

	// Validate manifest segment after update
	if seg := s.meta.GetSegment(ctx, req.GetSegmentID()); seg != nil {
		if msg := meta.ValidateManifestSegment(seg); msg != "" {
			mlog.Warn(context.TODO(), "manifest segment validation warning", mlog.String("detail", msg))
		}
	}

	if req.GetSegLevel() == datapb.SegmentLevel_L0 {
		metrics.DataCoordSizeStoredL0Segment.WithLabelValues(fmt.Sprint(req.GetCollectionID())).Observe(compaction.CalculateL0SegmentSize(req.GetField2StatslogPaths()))

		s.compactionTriggerManager.OnCollectionUpdate(req.GetCollectionID())
		return merr.Success(), nil
	}

	// notify building index and compaction for "flushing/flushed" level one segment
	if req.GetFlushed() && !req.GetDropped() {
		// notify building index
		s.flushCh <- req.SegmentID

		// notify compaction
		_, err := s.compactionTrigger.TriggerCompaction(ctx,
			compaction.NewCompactionSignal().
				WithWaitResult(false).
				WithCollectionID(req.GetCollectionID()).
				WithPartitionID(req.GetPartitionID()).
				WithChannel(req.GetChannel()))
		if err != nil {
			mlog.Warn(context.TODO(), "failed to trigger single compaction")
		}
	}

	if req.GetFlushed() && s.dataViewManager != nil {
		return dataview.FlushResultStatus(flushedVersion), nil
	}
	return merr.Success(), nil
}

func (s *Server) validateTextSegmentStorage(req *datapb.SaveBinlogPathsRequest, storageVersion int64) error {
	if req.GetSegLevel() == datapb.SegmentLevel_L0 || req.GetDropped() {
		return nil
	}
	textFieldIDs := s.meta.CollectionTextFieldIDs(req.GetCollectionID())
	if len(textFieldIDs) == 0 {
		return nil
	}
	if storageVersion < storage.StorageV3 {
		// A legacy V2 segment whose data was written before the collection gained
		// TEXT fields carries no TEXT column in its binlogs and can be flushed
		// safely without a StorageV3 manifest (the query path fills the missing
		// TEXT column with empty values). A V2 segment that DOES carry a TEXT
		// column is still rejected: TEXT cannot be persisted without a StorageV3
		// manifest (LOB spillover / query path requires it).
		for _, fieldBinlog := range req.GetField2BinlogPaths() {
			if lo.Contains(textFieldIDs, fieldBinlog.GetFieldID()) {
				return merr.WrapErrParameterInvalidMsg(
					"TEXT segment %d must be saved with StorageV3 manifest, got storage version %d",
					req.GetSegmentID(),
					storageVersion)
			}
		}
		return nil
	}
	if req.GetManifestPath() == "" {
		return merr.WrapErrParameterInvalidMsg(
			"TEXT segment %d requires non-empty StorageV3 manifest path",
			req.GetSegmentID())
	}
	return nil
}

// DropVirtualChannel notifies vchannel dropped
// And contains the remaining data log & checkpoint to update
func (s *Server) DropVirtualChannel(ctx context.Context, req *datapb.DropVirtualChannelRequest) (*datapb.DropVirtualChannelResponse, error) {
	resp := &datapb.DropVirtualChannelResponse{
		Status: merr.Success(),
	}
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &datapb.DropVirtualChannelResponse{
			Status: merr.Status(err),
		}, nil
	}

	channel := req.GetChannelName()
	mlog.Info(context.TODO(), "receive DropVirtualChannel request",
		mlog.String("channelName", channel))

	segments := make([]*meta.SegmentInfo, 0, len(req.GetSegments()))
	for _, seg2Drop := range req.GetSegments() {
		info := &datapb.SegmentInfo{
			ID:            seg2Drop.GetSegmentID(),
			CollectionID:  seg2Drop.GetCollectionID(),
			InsertChannel: channel,
			Binlogs:       seg2Drop.GetField2BinlogPaths(),
			Statslogs:     seg2Drop.GetField2StatslogPaths(),
			Deltalogs:     seg2Drop.GetDeltalogs(),
			StartPosition: seg2Drop.GetStartPosition(),
			DmlPosition:   seg2Drop.GetCheckPoint(),
			NumOfRows:     seg2Drop.GetNumOfRows(),
		}
		seg := meta.NewSegmentInfo(info)
		segments = append(segments, seg)
	}

	// DropCollection can acknowledge a data channel before its catalog tombstone.
	if err := s.invalidateBatchSnapshotCollection(ctx, funcutil.GetCollectionIDFromVChannel(channel), snapshot.DropCollectionOperation); err != nil {
		resp.Status = merr.Status(err)
		return resp, nil
	}
	err := s.meta.UpdateDropChannelSegmentInfo(ctx, channel, segments)
	if err != nil {
		mlog.Error(context.TODO(), "Update Drop Channel segment info failed", mlog.String("channel", channel), mlog.Err(err))
		resp.Status = merr.Status(err)
		return resp, nil
	}
	s.compactionInspector.RemoveTasksByChannel(channel)
	metrics.DataCoordCheckpointUnixSeconds.DeleteLabelValues(paramtable.GetStringNodeID(), channel)
	s.meta.MarkChannelCheckpointDropped(ctx, channel)

	// no compaction triggered in Drop procedure
	return resp, nil
}

// SetSegmentState reset the state of the given segment.
func (s *Server) SetSegmentState(ctx context.Context, req *datapb.SetSegmentStateRequest) (*datapb.SetSegmentStateResponse, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &datapb.SetSegmentStateResponse{
			Status: merr.Status(err),
		}, nil
	}
	err := s.meta.SetState(ctx, req.GetSegmentId(), req.GetNewState())
	if err != nil {
		mlog.Error(context.TODO(), "failed to updated segment state in dataCoord meta",
			mlog.Int64("segmentID", req.SegmentId),
			mlog.String("newState", req.GetNewState().String()))
		return &datapb.SetSegmentStateResponse{
			Status: merr.Status(err),
		}, nil
	}
	return &datapb.SetSegmentStateResponse{
		Status: merr.Success(),
	}, nil
}

func (s *Server) GetStateCode() commonpb.StateCode {
	code := s.stateCode.Load()
	if code == nil {
		return commonpb.StateCode_Abnormal
	}
	return code.(commonpb.StateCode)
}

// UpdateStateCode update state code
func (s *Server) UpdateStateCode(code commonpb.StateCode) {
	s.stateCode.Store(code)
	mlog.Info(s.ctx, "update datacoord state", mlog.String("state", code.String()))
}

// GetComponentStates returns DataCoord's current state
func (s *Server) GetComponentStates(ctx context.Context, req *milvuspb.GetComponentStatesRequest) (*milvuspb.ComponentStates, error) {
	code := s.GetStateCode()
	mlog.Debug(ctx, "DataCoord current state", mlog.String("StateCode", code.String()))
	nodeID := common.NotRegisteredID
	if s.session != nil && s.session.Registered() {
		nodeID = s.session.GetServerID() // or Params.NodeID
	}
	resp := &milvuspb.ComponentStates{
		State: &milvuspb.ComponentInfo{
			// NodeID:    Params.NodeID, // will race with Server.Register()
			NodeID:    nodeID,
			Role:      "datacoord",
			StateCode: code,
		},
		Status: merr.Success(),
	}
	return resp, nil
}

// GetRecoveryInfo is the retired v1 recovery RPC.
func (s *Server) GetRecoveryInfo(ctx context.Context, req *datapb.GetRecoveryInfoRequest) (*datapb.GetRecoveryInfoResponse, error) {
	return &datapb.GetRecoveryInfoResponse{Status: merr.Status(merr.ErrServiceUnimplemented)}, nil
}

// GetRecoveryInfoV2 get recovery info for segment
// Called by: QueryCoord.
func (s *Server) GetRecoveryInfoV2(ctx context.Context, req *datapb.GetRecoveryInfoRequestV2) (*datapb.GetRecoveryInfoResponseV2, error) {
	collectionID := req.GetCollectionID()
	partitionIDs := req.GetPartitionIDs()
	resp := &datapb.GetRecoveryInfoResponseV2{
		Status: merr.Success(),
	}
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &datapb.GetRecoveryInfoResponseV2{
			Status: merr.Status(err),
		}, nil
	}
	channels, err := s.getChannelsByCollectionID(ctx, collectionID)
	if err != nil {
		return &datapb.GetRecoveryInfoResponseV2{
			Status: merr.Status(err),
		}, nil
	}
	channelInfos := make([]*datapb.VchannelInfo, 0, len(channels))
	flushedIDs := make(typeutil.UniqueSet)
	for _, ch := range channels {
		channelInfo := s.handler.GetQueryVChanPositions(ch, partitionIDs...)
		channelInfos = append(channelInfos, channelInfo)
		mlog.Info(context.TODO(), "datacoord append channelInfo in GetRecoveryInfo",
			mlog.String("channel", channelInfo.GetChannelName()),
			mlog.Any("seekPos", channelInfo.GetSeekPosition()),
			mlog.Int("# of unflushed segments", len(channelInfo.GetUnflushedSegmentIds())),
			mlog.Int("# of flushed segments", len(channelInfo.GetFlushedSegmentIds())),
			mlog.Int("# of dropped segments", len(channelInfo.GetDroppedSegmentIds())),
			mlog.Int("# of indexed segments", len(channelInfo.GetIndexedSegmentIds())),
			mlog.Int("# of l0 segments", len(channelInfo.GetLevelZeroSegmentIds())),
			mlog.Time("# of check point", tsoutil.PhysicalTime(channelInfo.GetSeekPosition().GetTimestamp())),
			mlog.Time("# of delete check point", tsoutil.PhysicalTime(channelInfo.GetDeleteCheckpoint().GetTimestamp())),
		)
		flushedIDs.Insert(channelInfo.GetFlushedSegmentIds()...)
	}

	segmentInfos := make([]*datapb.SegmentInfo, 0)
	for id := range flushedIDs {
		seg := s.meta.GetSegment(ctx, id)
		if seg == nil {
			err := merr.WrapErrSegmentNotFound(id)
			mlog.Warn(context.TODO(), "failed to get segment", mlog.Int64("segmentID", id))
			resp.Status = merr.Status(err)
			return resp, nil
		}
		// Skip non-flushing, non-flushed and dropped segments.
		if seg.State != commonpb.SegmentState_Flushed && seg.State != commonpb.SegmentState_Flushing && seg.State != commonpb.SegmentState_Dropped {
			continue
		}
		// Also skip bulk insert segments.
		if seg.GetIsImporting() {
			continue
		}

		binlogs := seg.GetBinlogs()
		if len(binlogs) == 0 && seg.GetLevel() != datapb.SegmentLevel_L0 && seg.GetManifestPath() == "" {
			continue
		}
		rowCount := seg.NumOfRows
		if seg.GetStorageVersion() != storage.StorageV3 {
			if binlogCount := segmentutil.CalcRowCountFromBinLog(seg.SegmentInfo); binlogCount != seg.NumOfRows && binlogCount > 0 {
				mlog.Warn(context.TODO(), "segment row number meta inconsistent with bin log row count and will be corrected",
					mlog.Int64("segmentID", seg.GetID()),
					mlog.Int64("segment meta row count (wrong)", seg.GetNumOfRows()),
					mlog.Int64("segment bin log row count (correct)", binlogCount))
				rowCount = binlogCount
			}
		}

		segmentInfos = append(segmentInfos, &datapb.SegmentInfo{
			ID:            seg.ID,
			PartitionID:   seg.PartitionID,
			CollectionID:  seg.CollectionID,
			InsertChannel: seg.InsertChannel,
			NumOfRows:     rowCount,
			Level:         seg.GetLevel(),
			IsSorted:      seg.GetIsSorted(),
			ManifestPath:  seg.GetManifestPath(),
			DataVersion:   seg.GetDataVersion(),
		})
	}

	resp.Channels = channelInfos
	resp.Segments = segmentInfos
	return resp, nil
}

// GetChannelRecoveryInfo get recovery channel info.
// Called by: StreamingNode.
func (s *Server) GetChannelRecoveryInfo(ctx context.Context, req *datapb.GetChannelRecoveryInfoRequest) (*datapb.GetChannelRecoveryInfoResponse, error) {
	mlog.Info(context.TODO(), "get channel recovery info request received")
	resp := &datapb.GetChannelRecoveryInfoResponse{
		Status: merr.Success(),
	}
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		resp.Status = merr.Status(err)
		return resp, nil
	}
	collectionID := funcutil.GetCollectionIDFromVChannel(req.GetVchannel())

	channelInfo := s.handler.GetDataVChanPositions(&meta.ChannelMeta{
		Name:         req.GetVchannel(),
		CollectionID: collectionID,
	}, allPartitionID)
	if channelInfo.SeekPosition == nil {
		mlog.Warn(context.TODO(), "channel recovery start position is not found, may collection is on creating")
		resp.Status = merr.Status(merr.WrapErrChannelNotAvailable(req.GetVchannel(), "start position is nil"))
		return resp, nil
	}
	segmentsNotCreatedByStreaming := make([]*datapb.SegmentNotCreatedByStreaming, 0)
	for _, segmentID := range channelInfo.GetUnflushedSegmentIds() {
		seg := s.meta.GetSegment(ctx, segmentID)
		if seg != nil && !seg.IsCreatedByStreaming {
			segmentsNotCreatedByStreaming = append(segmentsNotCreatedByStreaming, &datapb.SegmentNotCreatedByStreaming{
				CollectionId: seg.CollectionID,
				PartitionId:  seg.PartitionID,
				SegmentId:    segmentID,
			})
		}
	}

	mlog.Info(context.TODO(), "datacoord get channel recovery info",
		mlog.String("channel", channelInfo.GetChannelName()),
		mlog.Int("# of unflushed segments", len(channelInfo.GetUnflushedSegmentIds())),
		mlog.Int("# of flushed segments", len(channelInfo.GetFlushedSegmentIds())),
		mlog.Int("# of dropped segments", len(channelInfo.GetDroppedSegmentIds())),
		mlog.Int("# of indexed segments", len(channelInfo.GetIndexedSegmentIds())),
		mlog.Int("# of l0 segments", len(channelInfo.GetLevelZeroSegmentIds())),
		mlog.Int("# of segments not created by streaming", len(segmentsNotCreatedByStreaming)),
	)

	resp.Info = channelInfo
	resp.Schema = nil // schema is managed by streaming node itself now.
	resp.SegmentsNotCreatedByStreaming = segmentsNotCreatedByStreaming
	return resp, nil
}

// GetFlushedSegments returns all segment matches provided criterion and in state Flushed or Dropped (compacted but not GCed yet)
// If requested partition id < 0, ignores the partition id filter
func (s *Server) GetFlushedSegments(ctx context.Context, req *datapb.GetFlushedSegmentsRequest) (*datapb.GetFlushedSegmentsResponse, error) {
	resp := &datapb.GetFlushedSegmentsResponse{
		Status: merr.Success(),
	}
	collectionID := req.GetCollectionID()
	partitionID := req.GetPartitionID()
	mlog.Info(context.TODO(), "received get flushed segments request",
		mlog.Int64("collectionID", collectionID),
		mlog.Int64("partitionID", partitionID),
	)
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &datapb.GetFlushedSegmentsResponse{
			Status: merr.Status(err),
		}, nil
	}
	var segmentIDs []UniqueID
	if partitionID < 0 {
		segmentIDs = s.meta.GetSegmentsIDOfCollectionWithDropped(ctx, collectionID)
	} else {
		segmentIDs = s.meta.GetSegmentsIDOfPartitionWithDropped(ctx, collectionID, partitionID)
	}
	ret := make([]UniqueID, 0, len(segmentIDs))
	for _, id := range segmentIDs {
		seg := s.meta.GetSegment(ctx, id)
		// if this segment == nil, we assume this segment has been gc
		if seg == nil ||
			(seg.GetState() != commonpb.SegmentState_Dropped &&
				seg.GetState() != commonpb.SegmentState_Flushed &&
				seg.GetState() != commonpb.SegmentState_Flushing) {
			continue
		}
		if !req.GetIncludeUnhealthy() && seg.GetState() == commonpb.SegmentState_Dropped {
			continue
		}
		ret = append(ret, id)
	}

	resp.Segments = ret
	return resp, nil
}

// GetSegmentsByStates returns all segment matches provided criterion and States
// If requested partition id < 0, ignores the partition id filter
func (s *Server) GetSegmentsByStates(ctx context.Context, req *datapb.GetSegmentsByStatesRequest) (*datapb.GetSegmentsByStatesResponse, error) {
	resp := &datapb.GetSegmentsByStatesResponse{
		Status: merr.Success(),
	}
	collectionID := req.GetCollectionID()
	partitionID := req.GetPartitionID()
	states := req.GetStates()
	mlog.Info(context.TODO(), "received get segments by states request",
		mlog.Int64("collectionID", collectionID),
		mlog.Int64("partitionID", partitionID),
		mlog.Any("states", states))
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &datapb.GetSegmentsByStatesResponse{
			Status: merr.Status(err),
		}, nil
	}
	statesDict := make(map[commonpb.SegmentState]bool)
	for _, state := range states {
		statesDict[state] = true
	}

	channels, err := s.getChannelsByCollectionID(ctx, collectionID)
	if err != nil {
		return &datapb.GetSegmentsByStatesResponse{
			Status: merr.Status(err),
		}, nil
	}
	var ret []UniqueID
	var infos []*milvuspb.PersistentSegmentInfo
	for _, channel := range channels {
		view := s.handler.GetCurrentSegmentsView(ctx, channel, partitionID)
		if view == nil {
			continue
		}
		for _, ids := range [][]UniqueID{view.FlushedSegmentIDs, view.GrowingSegmentIDs, view.L0SegmentIDs, view.ImportingSegmentIDs} {
			for _, id := range ids {
				// Read from the view, not from meta: a compaction committed after
				// the view was taken would hide this segment and its output.
				seg := view.Segments[id]
				if seg != nil && meta.IsSegmentHealthy(seg) && statesDict[seg.GetState()] {
					ret = append(ret, id)
					infos = append(infos, segmentutil.ToPersistentSegmentInfo(seg.SegmentInfo))
				}
			}
		}
	}

	if statesDict[commonpb.SegmentState_Dropped] {
		droppedSegments := s.meta.SelectSegments(ctx,
			meta.WithCollection(collectionID),
			meta.SegmentFilterFunc(func(seg *meta.SegmentInfo) bool {
				return seg != nil &&
					seg.GetState() == commonpb.SegmentState_Dropped &&
					(partitionID < 0 || seg.GetPartitionID() == partitionID)
			}),
		)
		selected := typeutil.NewUniqueSet(ret...)
		for _, seg := range droppedSegments {
			// A segment dropped after the view was taken is already listed.
			if selected.Contain(seg.GetID()) {
				continue
			}
			ret = append(ret, seg.GetID())
			infos = append(infos, segmentutil.ToPersistentSegmentInfo(seg.SegmentInfo))
		}
	}

	resp.Segments = ret
	resp.Infos = infos
	return resp, nil
}

// ShowConfigurations returns the configurations of DataCoord matching req.Pattern
func (s *Server) ShowConfigurations(ctx context.Context, req *internalpb.ShowConfigurationsRequest) (*internalpb.ShowConfigurationsResponse, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &internalpb.ShowConfigurationsResponse{
			Status: merr.Status(err),
		}, nil
	}

	configList := make([]*commonpb.KeyValuePair, 0)
	for key, value := range Params.GetComponentConfigurations("datacoord", req.Pattern) {
		configList = append(configList,
			&commonpb.KeyValuePair{
				Key:   key,
				Value: value,
			})
	}

	return &internalpb.ShowConfigurationsResponse{
		Status:        merr.Success(),
		Configuations: configList,
	}, nil
}

// GetMetrics returns DataCoord metrics info
// it may include SystemMetrics, Topology metrics, etc.
func (s *Server) GetMetrics(ctx context.Context, req *milvuspb.GetMetricsRequest) (*milvuspb.GetMetricsResponse, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		msg := "failed to get metrics"
		mlog.Warn(ctx, msg, mlog.Err(err))
		return &milvuspb.GetMetricsResponse{
			Status: merr.Status(merr.Wrap(err, msg)),
		}, nil
	}

	resp := &milvuspb.GetMetricsResponse{
		Status: merr.Success(),
		ComponentName: metricsinfo.ConstructComponentName(typeutil.DataCoordRole,
			paramtable.GetNodeID()),
	}

	ret, err := s.metricsRequest.ExecuteMetricsRequest(ctx, req)
	if err != nil {
		resp.Status = merr.Status(err)
		return resp, nil
	}

	resp.Response = ret
	return resp, nil
}

// ManualCompaction triggers a compaction for a collection
func (s *Server) ManualCompaction(ctx context.Context, req *milvuspb.ManualCompactionRequest) (*milvuspb.ManualCompactionResponse, error) {
	mlog.Info(context.TODO(), "received manual compaction", mlog.Any("request", req))

	resp := &milvuspb.ManualCompactionResponse{
		Status: merr.Success(),
	}

	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &milvuspb.ManualCompactionResponse{
			Status: merr.Status(err),
		}, nil
	}

	if !Params.DataCoordCfg.EnableCompaction.GetAsBool() {
		resp.Status = merr.Status(merr.WrapErrServiceUnavailable("compaction disabled"))
		return resp, nil
	}

	var id int64
	var err error
	if req.GetMajorCompaction() || req.GetL0Compaction() || req.GetTargetSize() != 0 ||
		compaction.IsTargetBasedManualRewriteCompactionRequest(req) {
		id, err = s.compactionTriggerManager.ManualTrigger(ctx, req)
	} else {
		id, err = s.compactionTrigger.TriggerCompaction(ctx, compaction.NewCompactionSignal().
			WithIsForce(true).
			WithCollectionID(req.GetCollectionID()).
			WithPartitionID(req.GetPartitionId()).
			WithChannel(req.GetChannel()).
			WithSegmentIDs(req.GetSegmentIds()...),
		)
	}
	if err != nil {
		mlog.Error(ctx, "failed to trigger manual compaction", mlog.Err(err))
		resp.Status = merr.Status(err)
		return resp, nil
	}

	if compaction.IsTargetBasedManualRewriteCompactionRequest(req) {
		targetID := id
		// Manual rewrite records a durable target first. The reconciler later
		// uses the same target ID as the trigger ID for generated compaction tasks,
		// so the legacy compactionID response remains the polling handle.
		resp.CompactionID = targetID
		resp.CompactionPlanCount = 0
		mlog.Info(ctx, "success to record manual rewrite compaction target", mlog.Int64("targetID", targetID))
		return resp, nil
	}

	taskCnt := s.compactionInspector.GetCompactionTasksNumBySignalID(id)
	if taskCnt == 0 {
		resp.CompactionID = -1
		resp.CompactionPlanCount = 0
	} else {
		resp.CompactionID = id
		resp.CompactionPlanCount = int32(taskCnt)
	}

	mlog.Info(ctx, "success to trigger manual compaction", mlog.Bool("isL0Compaction", req.GetL0Compaction()),
		mlog.Bool("isMajorCompaction", req.GetMajorCompaction()), mlog.Int64("targetSize", req.GetTargetSize()), mlog.Int64("compactionID", id), mlog.Int("taskNum", taskCnt))
	return resp, nil
}

// GetCompactionState gets the state of a compaction
func (s *Server) GetCompactionState(ctx context.Context, req *milvuspb.GetCompactionStateRequest) (*milvuspb.GetCompactionStateResponse, error) {
	mlog.Info(context.TODO(), "received get compaction state request")
	resp := &milvuspb.GetCompactionStateResponse{
		Status: merr.Success(),
	}

	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &milvuspb.GetCompactionStateResponse{
			Status: merr.Status(err),
		}, nil
	}

	if !Params.DataCoordCfg.EnableCompaction.GetAsBool() {
		resp.Status = merr.Status(merr.WrapErrServiceUnavailable("compaction disabled"))
		return resp, nil
	}

	info := s.compactionInspector.GetCompactionInfo(ctx, req.GetCompactionID())

	resp.State = info.State
	resp.ExecutingPlanNo = int64(info.ExecutingCnt)
	resp.CompletedPlanNo = int64(info.CompletedCnt)
	resp.TimeoutPlanNo = int64(info.TimeoutCnt)
	resp.FailedPlanNo = int64(info.FailedCnt)
	mlog.Info(context.TODO(), "success to get compaction state", mlog.Any("state", info.State), mlog.Int("executing", info.ExecutingCnt),
		mlog.Int("completed", info.CompletedCnt), mlog.Int("failed", info.FailedCnt), mlog.Int("timeout", info.TimeoutCnt))

	return resp, nil
}

// GetCompactionStateWithPlans returns the compaction state of given plan
func (s *Server) GetCompactionStateWithPlans(ctx context.Context, req *milvuspb.GetCompactionPlansRequest) (*milvuspb.GetCompactionPlansResponse, error) {
	mlog.Info(context.TODO(), "received the request to get compaction state with plans")

	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &milvuspb.GetCompactionPlansResponse{
			Status: merr.Status(err),
		}, nil
	}

	resp := &milvuspb.GetCompactionPlansResponse{
		Status: merr.Success(),
	}
	if !Params.DataCoordCfg.EnableCompaction.GetAsBool() {
		resp.Status = merr.Status(merr.WrapErrServiceUnavailable("compaction disabled"))
		return resp, nil
	}

	var info *policy.CompactionInfo
	if req.GetCollectionId() != 0 {
		tasksByTrigger := s.compactionTaskMeta.GetCompactionTasksByCollection(req.GetCollectionId())
		tasks := lo.Flatten(lo.Values(tasksByTrigger))
		info = policy.SummaryCompactionState(0, tasks)
	} else {
		info = s.compactionInspector.GetCompactionInfo(ctx, req.GetCompactionID())
	}
	resp.State = info.State
	planIDs := lo.Keys(info.MergeInfos)
	sort.Slice(planIDs, func(i, j int) bool { return planIDs[i] < planIDs[j] })
	for _, planID := range planIDs {
		resp.MergeInfos = append(resp.MergeInfos, info.MergeInfos[planID])
	}
	mlog.Info(ctx, "success to get state with plans", mlog.Any("state", info.State), mlog.Any("merge infos", resp.MergeInfos),
		mlog.Int64s("plans", planIDs))
	return resp, nil
}

// WatchChannels notifies DataCoord to watch vchannels of a collection.
// Deprecated: Redundant design by now, remove it in future.
func (s *Server) WatchChannels(ctx context.Context, req *datapb.WatchChannelsRequest) (*datapb.WatchChannelsResponse, error) {
	mlog.Info(context.TODO(), "receive watch channels request")
	resp := &datapb.WatchChannelsResponse{
		Status: merr.Success(),
	}

	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &datapb.WatchChannelsResponse{
			Status: merr.Status(err),
		}, nil
	}
	for _, channelName := range req.GetChannelNames() {
		// TODO: redundant channel mark by now, remove it in future.
		if err := s.meta.MetaStore.MarkChannelAdded(ctx, channelName); err != nil {
			// TODO: add background task to periodically cleanup the orphaned channel add marks.
			mlog.Error(context.TODO(), "failed to mark channel added", mlog.Err(err))
			resp.Status = merr.Status(err)
			return resp, nil
		}

		// try to init channel checkpoint, if failed, we will log it and continue
		startPos := meta.ToMsgPositionWithWALNames(channelName, req.GetStartPositions(), req.ChannelWalNames)
		if startPos != nil {
			startPos.Timestamp = req.GetCreateTimestamp()
			if err := s.meta.UpdateChannelCheckpoint(ctx, channelName, startPos); err != nil {
				mlog.Warn(context.TODO(), "failed to init channel checkpoint, meta update error", mlog.String("channel", channelName), mlog.Err(err))
			}
		} else {
			mlog.Info(context.TODO(), "skip to init channel checkpoint for nil startPosition", mlog.String("channel", channelName))
		}
	}
	return resp, nil
}

// GetFlushState gets the flush state of the collection based on the provided flush ts and segment IDs.
// A zero flush timestamp requires only segment-state checks. Streaming Flush
// returns zero after its AckSyncUp broadcast has completed all L1 and L0 work.
func (s *Server) GetFlushState(ctx context.Context, req *datapb.GetFlushStateRequest) (*milvuspb.GetFlushStateResponse, error) {
	log := mlog.With(mlog.Int64("collection", req.GetCollectionID()),
		mlog.Uint64("flushTs", req.GetFlushTs()),
		mlog.Time("flushTs in time", tsoutil.PhysicalTime(req.GetFlushTs())))
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &milvuspb.GetFlushStateResponse{
			Status: merr.Status(err),
		}, nil
	}

	resp := &milvuspb.GetFlushStateResponse{Status: merr.Success()}
	if len(req.GetSegmentIDs()) > 0 {
		var unflushed []UniqueID
		for _, sid := range req.GetSegmentIDs() {
			seg := s.meta.GetHealthySegment(ctx, sid)
			// segment is nil if it was compacted, or it's an empty segment and is set to dropped
			if seg == nil || meta.IsFlushState(seg.GetState()) {
				continue
			}
			unflushed = append(unflushed, sid)
		}
		if len(unflushed) != 0 {
			log.RatedInfo(ctx, rate.Limit(10), "DataCoord receive GetFlushState request, Flushed is false", mlog.Int64s("unflushed", unflushed), mlog.Int("len", len(unflushed)))
			resp.Flushed = false

			return resp, nil
		}
	}

	if req.GetFlushTs() == 0 {
		resp.Flushed = true
		return resp, nil
	}

	channels, err := s.getChannelsByCollectionID(ctx, req.GetCollectionID())
	if err != nil {
		return &milvuspb.GetFlushStateResponse{
			Status: merr.Status(err),
		}, nil
	}
	if len(channels) == 0 { // For compatibility with old client
		resp.Flushed = true

		mlog.Info(context.TODO(), "GetFlushState all flushed without checking flush ts")
		return resp, nil
	}

	for _, channel := range channels {
		cp := s.meta.GetChannelCheckpoint(channel.GetName())
		cpTs := uint64(0)
		if cp != nil {
			cpTs = cp.GetTimestamp()
		}
		if cp == nil || cpTs < req.GetFlushTs() {
			resp.Flushed = false

			log.RatedInfo(ctx, rate.Limit(10), "GetFlushState failed, channel unflushed", mlog.String("channel", channel.GetName()),
				mlog.Time("CP", tsoutil.PhysicalTime(cpTs)),
				mlog.Duration("lag", tsoutil.PhysicalTime(req.GetFlushTs()).Sub(tsoutil.PhysicalTime(cpTs))))
			return resp, nil
		}
	}

	resp.Flushed = true
	mlog.Info(context.TODO(), "GetFlushState all flushed")

	return resp, nil
}

// getChannelsByCollectionID gets the channels of the collection.
func (s *Server) getChannelsByCollectionID(ctx context.Context, collectionID int64) ([]meta.RWChannel, error) {
	coll, err := s.meta.GetCollectionOrNotFound(collectionID)
	if err != nil {
		return nil, err
	}
	channels := make([]meta.RWChannel, 0, len(coll.VChannelNames))
	for _, channel := range coll.VChannelNames {
		startPos := meta.ToMsgPosition(channel, coll.StartPositions)
		channels = append(channels, &meta.ChannelMeta{
			Name:          channel,
			CollectionID:  collectionID,
			StartPosition: startPos,
		})
	}
	return channels, nil
}

// GetFlushAllState serves follow-up checks for a successfully returned FlushAll.
// FlushAll waits for consuming-side Ack from every PChannel, so its L1 and L0
// work is already complete. Channel checkpoint reporting may lag and must not
// turn that completed operation back into an unfinished one.
func (s *Server) GetFlushAllState(ctx context.Context, req *milvuspb.GetFlushAllStateRequest) (*milvuspb.GetFlushAllStateResponse, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &milvuspb.GetFlushAllStateResponse{Status: merr.Status(err)}, nil
	}
	return &milvuspb.GetFlushAllStateResponse{Status: merr.Success(), Flushed: true}, nil
}

// Deprecated
// UpdateSegmentStatistics updates a segment's stats.
func (s *Server) UpdateSegmentStatistics(ctx context.Context, req *datapb.UpdateSegmentStatisticsRequest) (*commonpb.Status, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return merr.Status(err), nil
	}
	return merr.Success(), nil
}

// UpdateChannelCheckpoint updates channel checkpoint in dataCoord.
func (s *Server) UpdateChannelCheckpoint(ctx context.Context, req *datapb.UpdateChannelCheckpointRequest) (*commonpb.Status, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return merr.Status(err), nil
	}

	nodeID := req.GetBase().GetSourceID()
	// For compatibility with old client
	if req.GetVChannel() != "" && req.GetPosition() != nil {
		channel := req.GetVChannel()
		targetID, err := snmanager.StaticStreamingNodeManager.GetLatestWALLocated(ctx, channel)
		if err != nil || targetID != nodeID {
			err := merr.WrapErrChannelNotFound(channel, fmt.Sprintf("for node %d", nodeID))
			mlog.Warn(context.TODO(), "failed to get latest wal allocated", mlog.Err(err))
			return merr.Status(err), nil
		}
		if err := s.meta.UpdateChannelCheckpoint(ctx, req.GetVChannel(), req.GetPosition()); err != nil {
			mlog.Warn(context.TODO(), "failed to UpdateChannelCheckpoint", mlog.String("vChannel", req.GetVChannel()), mlog.Err(err))
			return merr.Status(err), nil
		}
		return merr.Success(), nil
	}

	checkpoints := lo.Filter(req.GetChannelCheckpoints(), func(cp *msgpb.MsgPosition, _ int) bool {
		channel := cp.GetChannelName()
		targetID, err := snmanager.StaticStreamingNodeManager.GetLatestWALLocated(ctx, channel)
		if err != nil || targetID != nodeID {
			err := merr.WrapErrChannelNotFound(channel, fmt.Sprintf("for node %d", nodeID))
			mlog.Warn(context.TODO(), "failed to get latest wal allocated", mlog.Err(err))
			return false
		}
		return true
	})

	err := s.meta.UpdateChannelCheckpoints(ctx, checkpoints)
	if err != nil {
		mlog.Warn(context.TODO(), "failed to update channel checkpoint", mlog.Err(err))
		return merr.Status(err), nil
	}

	return merr.Success(), nil
}

// ReportDataNodeTtMsgs gets timetick messages from datanode.
func (s *Server) ReportDataNodeTtMsgs(ctx context.Context, req *datapb.ReportDataNodeTtMsgsRequest) (*commonpb.Status, error) {
	return merr.Success(), nil
}

// MarkSegmentsDropped marks the given segments as `Dropped`.
// An error status will be returned and error will be logged, if we failed to mark *all* segments.
// Deprecated, do not use it
func (s *Server) MarkSegmentsDropped(ctx context.Context, req *datapb.MarkSegmentsDroppedRequest) (*commonpb.Status, error) {
	mlog.Info(ctx, "marking segments dropped", mlog.Int64s("segments", req.GetSegmentIds()))
	var err error
	for _, segID := range req.GetSegmentIds() {
		if err = s.meta.SetState(ctx, segID, commonpb.SegmentState_Dropped); err != nil {
			// Fail-open.
			mlog.Error(ctx, "failed to set segment state as dropped", mlog.Int64("segmentID", segID))
			break
		}
	}
	return merr.Status(err), nil
}

func (s *Server) BroadcastAlteredCollection(ctx context.Context, req *datapb.AlterCollectionRequest) (*commonpb.Status, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return merr.Status(err), nil
	}

	// DataCoord reads collections straight from RootCoord's meta through the
	// shared CollectionSource, so there is no copy to refresh. RootCoord no
	// longer calls this; it stays until the RPC is removed.
	return merr.Success(), nil
}

func (s *Server) CheckHealth(ctx context.Context, req *milvuspb.CheckHealthRequest) (*milvuspb.CheckHealthResponse, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &milvuspb.CheckHealthResponse{
			Status:  merr.Status(err),
			Reasons: []string{err.Error()},
		}, nil
	}

	return componentutil.CheckHealthRespWithErr(nil), nil
}

func (s *Server) GcConfirm(ctx context.Context, request *datapb.GcConfirmRequest) (*datapb.GcConfirmResponse, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &datapb.GcConfirmResponse{
			Status: merr.Status(err),
		}, nil
	}

	resp := &datapb.GcConfirmResponse{
		Status: merr.Success(),
	}
	resp.GcFinished = s.meta.GcConfirm(ctx, request.GetCollectionId(), request.GetPartitionId())
	return resp, nil
}

func (s *Server) GcControl(ctx context.Context, request *datapb.GcControlRequest) (*commonpb.Status, error) {
	status := &commonpb.Status{}
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return merr.Status(err), nil
	}

	switch request.GetCommand() {
	case datapb.GcCommand_Pause:
		kv := lo.FindOrElse(request.GetParams(), nil, func(kv *commonpb.KeyValuePair) bool {
			return kv.GetKey() == "duration"
		})
		if kv == nil {
			status.ErrorCode = commonpb.ErrorCode_UnexpectedError
			status.Reason = "pause duration param not found"
			return status, nil
		}
		pauseSeconds, err := strconv.ParseInt(kv.GetValue(), 10, 64)
		if err != nil {
			status.ErrorCode = commonpb.ErrorCode_UnexpectedError
			status.Reason = fmt.Sprintf("pause duration not valid, %s", err.Error())
			return status, nil
		}

		collectionID, err, _ := common.GetInt64Value(request.GetParams(), "collection_id")
		if err != nil {
			return merr.Status(err), nil
		}
		ticket, _ := common.GetStringValue(request.GetParams(), "ticket")

		if err := s.garbageCollector.Pause(ctx, collectionID, ticket, time.Duration(pauseSeconds)*time.Second); err != nil {
			// merr.Status keeps Code/Retriable, so callers can tell a timeout or a
			// transient "collector is closing" apart from a genuine failure.
			return merr.Status(err), nil
		}
	case datapb.GcCommand_Resume:
		collectionID, err, _ := common.GetInt64Value(request.GetParams(), "collection_id")
		if err != nil {
			return merr.Status(err), nil
		}
		ticket, _ := common.GetStringValue(request.GetParams(), "ticket")
		if err := s.garbageCollector.Resume(ctx, collectionID, ticket); err != nil {
			return merr.Status(err), nil
		}
	default:
		status.ErrorCode = commonpb.ErrorCode_UnexpectedError
		status.Reason = fmt.Sprintf("unknown gc command: %d", request.GetCommand())
		return status, nil
	}

	return status, nil
}

func (s *Server) GetGcStatus(ctx context.Context) (*datapb.GetGcStatusResponse, error) {
	status := s.garbageCollector.GetStatus()
	var remainingSeconds int32
	if status.IsPaused {
		// Convert time.Duration to seconds, rounding to the nearest second.
		// Using Round() ensures accuracy when converting to an integer.
		remainingSeconds = int32(status.TimeRemaining.Round(time.Second).Seconds())
	}

	return &datapb.GetGcStatusResponse{
		IsPaused:             status.IsPaused,
		TimeRemainingSeconds: remainingSeconds,
	}, nil
}

// ImportV2 handles import requests from proxy by broadcasting import messages.
// This is the entry point for all user-initiated imports.
// ImportV3 is still use ImportV2 as the entry point, but with a different version number in the request.
func (s *Server) ImportV2(ctx context.Context, in *internalpb.ImportRequestInternal) (*internalpb.ImportResponse, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &internalpb.ImportResponse{
			Status: merr.Status(err),
		}, nil
	}

	resp := &internalpb.ImportResponse{
		Status: merr.Success(),
	}

	mlog.Info(ctx, "receive import request from proxy",
		mlog.Int("fileNum", len(in.GetFiles())),
		mlog.Any("files", in.GetFiles()),
		mlog.Any("options", importutilv2.RedactOptions(in.GetOptions())))

	// Validate timeout before allocating resources
	// Full validation will happen during broadcast
	_, err := importutilv2.GetTimeoutTs(in.GetOptions())
	if err != nil {
		resp.Status = merr.Status(merr.WrapErrImportFailed(err.Error()))
		return resp, nil
	}

	// Reject L0 import when disabled (default). Restoring L0 (delete-only) segments
	// is incompatible with commit_timestamp (2PC / replication imports), where it
	// silently breaks delete semantics. Backups should have their L0 deletes folded
	// into per-segment deltalogs beforehand; set dataCoord.import.enableL0Import=true
	// to re-enable the legacy behavior.
	if importutilv2.IsL0Import(in.GetOptions()) && !Params.DataCoordCfg.EnableL0Import.GetAsBool() {
		resp.Status = merr.Status(merr.WrapErrImportFailed("l0 import is disabled " +
			"(dataCoord.import.enableL0Import=false); fold L0 deletes into data segment deltalogs " +
			"before restore, or set the config to true to re-enable the legacy L0 import"))
		return resp, nil
	}

	// The message version is authoritative: old Proxy/StreamingCoord forwarded or
	// CDC-replicated requests carry the version chosen by the originating
	// coordinator, and it must be honored even if the local gate differs. The
	// gate only selects the execution version for NEW unversioned requests: L0
	// and snapshot-sourced imports are always V2, ordinary/backup follow the
	// one-way rollout gate. Unknown explicit versions are rejected here so no
	// garbage version is broadcast.
	version := in.GetVersion()
	if version == internalpb.ImportVersion_ImportVersionUnspecified {
		version = internalpb.ImportVersion_ImportVersionV2
		if Params.DataCoordCfg.EnableImportV3.GetAsBool() &&
			!importutilv2.IsL0Import(in.GetOptions()) &&
			!importutilv2.IsSnapshotSource(in.GetOptions()) {
			version = internalpb.ImportVersion_ImportVersionV3
		}
	} else if version != internalpb.ImportVersion_ImportVersionV2 && version != internalpb.ImportVersion_ImportVersionV3 {
		resp.Status = merr.Status(merr.WrapErrServiceInternalMsg(
			"unsupported import task version %d", version))
		return resp, nil
	}

	// Use the incoming JobID if provided (backward compat: old proxy allocates jobID
	// before sending broadcast RPC, which is forwarded here with the original jobID).
	// Otherwise allocate a new one.
	jobID := in.GetJobID()
	if jobID == 0 {
		if s.allocator == nil {
			resp.Status = merr.Status(merr.WrapErrServiceUnavailable("allocator not initialized"))
			return resp, nil
		}
		jobID, _, err = s.allocator.AllocN(1)
		if err != nil {
			resp.Status = merr.Status(merr.Wrap(err, "failed to allocate job ID"))
			return resp, nil
		}
	}

	// Broadcast the import message
	// dbName is read inside BroadcastImport from the collection view
	duplicatedJobID, duplicated, err := s.ddl.BroadcastImport(
		ctx,
		in.GetCollectionID(),
		in.GetPartitionIDs(),
		in.GetFiles(),
		in.GetOptions(),
		jobID,
		in.GetChannelNames(),
		interceptor.IdempotencyKeyFromContext(ctx),
		version,
	)
	if err != nil {
		mlog.Warn(context.TODO(), "failed to broadcast import message", mlog.Err(err))
		resp.Status = merr.Status(merr.Wrap(err, "failed to broadcast import"))
		return resp, nil
	}
	if duplicated {
		// The idempotency window still holds this key, so the original job is the
		// answer. Whether that job is still queryable is not checked here: the client
		// takes the jobID to GetImportProgress, which reports a missing job on its own.
		resp.JobID = fmt.Sprint(duplicatedJobID)
		// Log the original job's state, not just its ID. A key whose original ended
		// Failed resolves to that same job for the rest of the window, so a client
		// retrying it never makes progress; without the state here that looks
		// indistinguishable from a key stuck on a healthy job.
		originalState := "gone"
		if job := s.importMeta.GetJob(ctx, duplicatedJobID); job != nil {
			originalState = job.GetState().String()
		}
		mlog.Info(ctx, "import request resolved to an existing job",
			mlog.String("jobID", resp.JobID),
			mlog.String("originalState", originalState))
		return resp, nil
	}
	recordImportFileTypes(in.GetFiles(), in.GetOptions())

	resp.JobID = fmt.Sprint(jobID)
	mlog.Info(context.TODO(), "import request broadcasted successfully", mlog.String("jobID", resp.JobID))
	return resp, nil
}

// createImportJobFromAck creates an import job from ack callback.
// This is called internally when broadcast ack is received.
// Note: pre-broadcast feature gates cover only locally originated imports.
// Replicated or old-Proxy messages land here directly, so the gates must be
// re-checked. A disabled gate must create a Failed job instead of returning a
// retryable error: ack callbacks retry forever while holding the collection
// resource guard. The terminal job also keeps the failure visible through
// GetImportProgress. The same applies to an unsupported task version: with a
// valid job ID it is persisted as a minimal terminal V2 failure envelope so an
// old coordinator stops retrying the broadcaster callback, while no legacy task
// executes. Without a job ID the message is corrupt and stays unacknowledged
// for operator investigation.
func (s *Server) createImportJobFromAck(ctx context.Context, result message.BroadcastResultImportMessageV1) (*internalpb.ImportResponse, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &internalpb.ImportResponse{
			Status: merr.Status(err),
		}, nil
	}

	resp := &internalpb.ImportResponse{
		Status: merr.Success(),
	}

	body := result.Message.MustBody()
	options := funcutil.Map2KeyValuePair(body.GetOptions())
	files := ddl.ImportFilesFromMessage(body.GetFiles(), options)
	if body.Schema != nil {
		body.Schema.DbName = body.DbName
	}
	// The control channel orders the broadcast but is not a data vchannel.
	// DataTs still uses the maximum tick across all broadcast results.
	vchannels := make([]string, 0, len(result.Results))
	for vchannel := range result.Results {
		if !funcutil.IsControlChannel(vchannel) {
			vchannels = append(vchannels, vchannel)
		}
	}

	mlog.Info(ctx, "creating import job from ack callback", append(importFilesLogFields(files),
		mlog.FieldJobID(body.GetJobID()),
		mlog.FieldCollectionID(body.GetCollectionID()),
		mlog.Any("options", importutilv2.RedactOptions(options)))...)

	// The message version is authoritative: it was chosen by the broadcasting
	// coordinator and survives replication, so an unrecognized value means this
	// coordinator is older than the sender. Persisting a terminal envelope keeps
	// the failure queryable and stops the indefinitely retried ACK callback
	// before any ID allocation, source read or collection metadata lookup.
	var jobVersion internalpb.ImportVersion
	switch msgVersion := internalpb.ImportVersion(body.GetVersion()); msgVersion {
	case internalpb.ImportVersion_ImportVersionV3:
		jobVersion = internalpb.ImportVersion_ImportVersionV3
	case internalpb.ImportVersion_ImportVersionUnspecified, internalpb.ImportVersion_ImportVersionV2:
		jobVersion = internalpb.ImportVersion_ImportVersionV2
	default:
		if body.GetJobID() == 0 {
			resp.Status = merr.Status(merr.WrapErrDataIntegrityMsg(
				"unsupported import task version %d has no job ID", msgVersion))
			return resp, nil
		}

		// The envelope keeps only fields needed for querying, GC, and a possible
		// CDC rollback. It does not allocate file IDs or read collection metadata.
		// ReadyVchannels is set so the V2 checker's channel gate lets the Failed
		// branch run instead of logging "waiting for channels" every 2s tick; the
		// channels have by definition all just signaled. UpdateJobState(Failed)
		// below sets the real cleanup ts (now + retention).
		job := bulkimport.NewJob(&datapb.ImportJob{
			JobID:          body.GetJobID(),
			CollectionID:   body.GetCollectionID(),
			CollectionName: body.GetCollectionName(),
			Vchannels:      vchannels,
			ReadyVchannels: vchannels,
			TimeoutTs:      math.MaxUint64,
			State:          internalpb.ImportJobState_Pending,
			CreateTime:     time.Now().Format(time.RFC3339),
			AutoCommit:     importutilv2.IsAutoCommit(options),
			Version:        internalpb.ImportVersion_ImportVersionV2,
		})
		bulkimport.UpdateJobState(internalpb.ImportJobState_Failed)(job)
		bulkimport.UpdateJobReason(merr.WrapErrServiceInternalMsg("unsupported import task version %d", msgVersion).Error())(job)
		if err := s.importMeta.AddJob(ctx, job); err != nil {
			resp.Status = merr.Status(merr.Wrap(err, "add import job failed"))
			return resp, nil
		}

		resp.JobID = fmt.Sprint(job.GetJobID())
		mlog.Warn(ctx, "unsupported import task version, created a minimal Failed job",
			mlog.Int64("jobID", job.GetJobID()), mlog.Int64("collectionID", body.GetCollectionID()),
			mlog.Int32("taskVersion", int32(body.GetVersion())))
		return resp, nil
	}

	// Snapshot-sourced imports exist only on the V2 pipeline. A replicated or
	// forwarded message claiming V3 is downgraded instead of being handed to a V3
	// job, which would drop the snapshot's L0 deletes and import deleted rows.
	if jobVersion == internalpb.ImportVersion_ImportVersionV3 && importutilv2.IsSnapshotSource(options) {
		mlog.Warn(ctx, "snapshot import forced onto the V2 pipeline",
			mlog.Int64("jobID", body.GetJobID()), mlog.Int64("collectionID", body.GetCollectionID()))
		jobVersion = internalpb.ImportVersion_ImportVersionV2
	}

	// Persist malformed durable input as a Failed job rather than retrying the
	// same ACK forever. This validation is pure: source reads belong to Pending.
	sourceErr := importutilv2.ValidateImportPlan(files, options, nil)
	timeoutTs, err := importutilv2.GetTimeoutTs(options)
	if err != nil {
		if sourceErr == nil && !importutilv2.IsSnapshotSource(options) {
			resp.Status = merr.Status(merr.WrapErrImportFailed(err.Error()))
			return resp, nil
		}
		// A corrupt snapshot ACK is already durable. Even malformed options
		// must reach the terminal-job path rather than retry forever.
		if sourceErr == nil {
			sourceErr = err
		}
		timeoutTs = math.MaxUint64
	}

	// See the function comment: an L0 import reaching this callback while the
	// gate is disabled (replicated from a cluster where it is enabled, or a
	// config flip between broadcast and ack) is terminally failed below instead
	// of running ungated or returning an error (which would retry forever).
	l0ImportDisabled := importutilv2.IsL0Import(options) && !Params.DataCoordCfg.EnableL0Import.GetAsBool()

	isBackup := importutilv2.IsBackup(options)
	if isBackup && !importutilv2.IsSnapshotSource(options) && !l0ImportDisabled && sourceErr == nil {
		files, err = bulkimport.ListBinlogImportRequestFiles(ctx, s.meta.ChunkManager, files, options)
		if err != nil {
			resp.Status = merr.Status(err)
			return resp, nil
		}
	}

	// Allocate file ids.
	idStart, _, err := s.allocator.AllocN(int64(len(files)) + 1)
	if err != nil {
		resp.Status = merr.Status(merr.Wrap(err, "alloc id failed"))
		return resp, nil
	}
	files = lo.Map(files, func(importFile *internalpb.ImportFile, i int) *internalpb.ImportFile {
		importFile.Id = idStart + int64(i) + 1
		return importFile
	})
	importCollectionInfo, err := s.handler.GetCollection(ctx, body.GetCollectionID())
	if errors.Is(err, merr.ErrCollectionNotFound) {
		resp.Status = merr.Status(merr.WrapErrCollectionNotFound(body.GetCollectionID()))
		return resp, nil
	}
	if err != nil {
		resp.Status = merr.Status(merr.Wrap(err, "get collection failed"))
		return resp, nil
	}
	// A Dropping collection stays visible until RootCoord removes it; an
	// import ack replayed for it must not start a job.
	if !importCollectionInfo.IsCreated() {
		resp.Status = merr.Status(merr.WrapErrCollectionNotFound(body.GetCollectionID()))
		return resp, nil
	}

	jobID := body.GetJobID()
	if jobID == 0 {
		jobID = idStart
	}
	createTime := time.Now()
	job := bulkimport.NewJob(&datapb.ImportJob{
		JobID:               jobID,
		CollectionID:        body.GetCollectionID(),
		CollectionName:      body.GetCollectionName(),
		PartitionIDs:        body.GetPartitionIDs(),
		Vchannels:           importCollectionInfo.VChannelNames,
		Schema:              body.GetSchema(),
		TimeoutTs:           timeoutTs,
		CleanupTs:           math.MaxUint64,
		State:               internalpb.ImportJobState_Pending,
		Files:               files,
		Options:             options,
		CreateTime:          createTime.Format(time.RFC3339),
		ReadyVchannels:      vchannels,
		DataTs:              result.GetMaxTimeTick(), // TODO: use per-vchannel TimeTick in future, must be supported for CDC.
		AutoCommit:          importutilv2.IsAutoCommit(options),
		CommitByCoordinator: result.Message.Header().GetCommitByCoordinator(),
		Version:             jobVersion,
	})
	if l0ImportDisabled {
		mlog.Warn(ctx, "l0 import is disabled, creating the job in Failed state",
			mlog.Int64("jobID", jobID), mlog.Int64("collectionID", body.GetCollectionID()))
		bulkimport.UpdateJobState(internalpb.ImportJobState_Failed)(job)
		bulkimport.UpdateJobReason("l0 import is disabled (dataCoord.import.enableL0Import=false); fold L0 deletes " +
			"into data segment deltalogs before restore, or set the config to true on this cluster " +
			"to re-enable the legacy L0 import")(job)
	}
	if sourceErr != nil {
		// ACK callbacks retry indefinitely. Persist malformed/lost source
		// context as a terminal job instead of retrying or omitting deletes.
		bulkimport.UpdateJobState(internalpb.ImportJobState_Failed)(job)
		bulkimport.UpdateJobReason(sourceErr.Error())(job)
	}
	err = s.importMeta.AddJob(ctx, job)
	if err != nil {
		resp.Status = merr.Status(merr.Wrap(err, "add import job failed"))
		return resp, nil
	}

	resp.JobID = fmt.Sprint(job.GetJobID())
	mlog.Info(ctx, "add import job done", append(importFilesLogFields(files),
		mlog.FieldJobID(job.GetJobID()),
		mlog.FieldCollectionID(job.GetCollectionID()),
		mlog.Strings("readyChannels", vchannels),
	)...)
	return resp, nil
}

func importFilesLogFields(files []*internalpb.ImportFile) []mlog.Field {
	fields := []mlog.Field{mlog.Int("fileNum", len(files))}
	var versions []uint32
	for _, file := range files {
		if source := file.GetSnapshotSource(); source != nil {
			versions = append(versions, source.GetVersion())
		}
	}
	if len(versions) != 0 {
		// ACK logs run before source validation. Keep snapshot diagnostics
		// bounded rather than serializing source descriptors.
		return append(fields, mlog.Uint32s("snapshotSourceVersions", versions))
	}
	return append(fields, mlog.Any("files", files))
}

func (s *Server) GetImportProgress(ctx context.Context, in *internalpb.GetImportProgressRequest) (*internalpb.GetImportProgressResponse, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &internalpb.GetImportProgressResponse{
			Status: merr.Status(err),
		}, nil
	}

	resp := &internalpb.GetImportProgressResponse{
		Status: merr.Success(),
	}
	jobID, err := strconv.ParseInt(in.GetJobID(), 10, 64)
	if err != nil {
		resp.Status = merr.Status(merr.WrapErrParameterInvalidMsg("parse job id failed: %v", err))
		return resp, nil
	}

	job := s.importMeta.GetJob(ctx, jobID)
	if job == nil {
		resp.Status = merr.Status(merr.WrapErrImportSysFailedMsg("import job does not exist, jobID=%d", jobID))
		return resp, nil
	}
	progress, state, importedRows, totalRows, reason := bulkimport.GetJobProgress(ctx, job, s.importMeta, s.meta, s.indexMeta)
	resp.State = state
	resp.Reason = reason
	resp.Progress = progress
	resp.CollectionName = job.GetCollectionName()
	resp.CollectionId = job.GetCollectionID()
	resp.CreateTime = job.GetCreateTime()
	resp.CompleteTime = job.GetCompleteTime()
	resp.ImportedRows = importedRows
	resp.TotalRows = totalRows
	if job.GetState() == internalpb.ImportJobState_Completed {
		resp.LogicalWriteBytes = job.GetLogicalWriteBytes()
	}
	resp.TaskProgresses = bulkimport.GetTaskProgresses(ctx, job, s.importMeta, s.meta)
	mlog.Info(context.TODO(), "GetImportProgress done", mlog.String("jobState", job.GetState().String()), mlog.Any("resp", resp))
	return resp, nil
}

func (s *Server) ListImports(ctx context.Context, req *internalpb.ListImportsRequestInternal) (*internalpb.ListImportsResponse, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &internalpb.ListImportsResponse{
			Status: merr.Status(err),
		}, nil
	}

	resp := &internalpb.ListImportsResponse{
		Status:     merr.Success(),
		JobIDs:     make([]string, 0),
		States:     make([]internalpb.ImportJobState, 0),
		Reasons:    make([]string, 0),
		Progresses: make([]int64, 0),
	}

	var jobs []bulkimport.ImportJob
	if req.GetCollectionID() != 0 {
		jobs = s.importMeta.GetJobBy(ctx, bulkimport.WithCollectionID(req.GetCollectionID()))
	} else {
		jobs = s.importMeta.GetJobBy(ctx)
	}

	for _, job := range jobs {
		progress, state, _, _, reason := bulkimport.GetJobProgress(ctx, job, s.importMeta, s.meta, s.indexMeta)
		resp.JobIDs = append(resp.JobIDs, fmt.Sprintf("%d", job.GetJobID()))
		resp.States = append(resp.States, state)
		resp.Reasons = append(resp.Reasons, reason)
		resp.Progresses = append(resp.Progresses, progress)
		resp.CollectionNames = append(resp.CollectionNames, job.GetCollectionName())
		resp.CollectionIds = append(resp.CollectionIds, job.GetCollectionID())
	}
	return resp, nil
}

func (s *Server) invalidateBatchSnapshotCollection(ctx context.Context, collectionID int64, operation string) error {
	if s.batchSnapshotManager == nil || s.batchSnapshotManager.ActiveCount() == 0 {
		return nil
	}
	var createdAt uint64
	if s.snapshotMeta != nil && s.snapshotMeta.BatchCollectionCreatedAt != nil {
		createdAt = s.snapshotMeta.BatchCreatedAt(collectionID)
	} else {
		createdAt = batchCollectionCreatedAt(s.meta.GetCollection(collectionID))
	}
	return s.batchSnapshotManager.InvalidateCollection(ctx, collectionID, createdAt, operation)
}

// NotifyDropPartition notifies DataCoord to drop segments of specified partition
func (s *Server) NotifyDropPartition(ctx context.Context, channel string, collectionID int64, partitionIDs []int64) error {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return err
	}
	mlog.Info(ctx, "receive NotifyDropPartition request",
		mlog.String("channelname", channel),
		mlog.FieldCollectionID(collectionID),
		mlog.Any("partitionID", partitionIDs))
	if err := s.invalidateBatchSnapshotCollection(ctx, collectionID, "DropPartition"); err != nil {
		return err
	}
	if err := s.meta.DropPartitionSegmentsInChannel(ctx, channel, partitionIDs); err != nil {
		return err
	}
	// The SegmentMeta mutation is committed (segments Dropped); reconcile the
	// DataView snapshot asynchronously - the recompute reads the dropped state.
	s.meta.RecomputeDataView(ctx, collectionID)
	return nil
}

// DropSegmentsByTime drop segments that were updated before the flush timestamp for TruncateCollection
func (s *Server) DropSegmentsByTime(ctx context.Context, collectionID int64, flushTsList map[string]uint64) error {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return err
	}

	mlog.Info(ctx, "receive DropSegmentsByTime request",
		mlog.Int64("collectionID", collectionID))

	if err := s.invalidateBatchSnapshotCollection(ctx, collectionID, "TruncateCollection"); err != nil {
		return err
	}
	for channelName, flushTs := range flushTsList {
		// Truncate's consuming-side Acks already guarantee L1/L0 persistence and
		// registration. Recovery checkpoint publication is independent of completion.
		if err := s.meta.TruncateChannelByTime(ctx, channelName, flushTs); err != nil {
			mlog.Warn(ctx, "TruncateChannelByTime failed", mlog.Err(err))
			return err
		}
	}
	// The SegmentMeta mutation is committed (segments Dropped); reconcile the
	// DataView snapshot asynchronously - the recompute reads the dropped state.
	s.meta.RecomputeDataView(ctx, collectionID)

	return nil
}

func (s *Server) CreateSnapshot(ctx context.Context, req *datapb.CreateSnapshotRequest) (*commonpb.Status, error) {
	started := time.Now()
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return merr.Status(err), nil
	}

	mlog.Info(ctx, "receive CreateSnapshot request", mlog.String("name", req.GetName()),
		mlog.String("description", req.GetDescription()),
		mlog.Int64("compactionProtectionSeconds", req.GetCompactionProtectionSeconds()))

	// Defense-in-depth: re-validate compaction_protection_seconds on the DataCoord side.
	// Proxy also validates this, but a buggy or malicious client could bypass Proxy by
	// calling this RPC directly. Range validation must be enforced by the owner of the feature.
	if req.GetCompactionProtectionSeconds() < 0 {
		return merr.Status(merr.WrapErrParameterInvalidMsg("compaction_protection_seconds must be non-negative")), nil
	}
	maxCompactionProtectionSeconds := paramtable.Get().DataCoordCfg.SnapshotMaxCompactionProtectionSeconds.GetAsInt64()
	if req.GetCompactionProtectionSeconds() > maxCompactionProtectionSeconds {
		return merr.Status(merr.WrapErrParameterInvalidMsg(
			fmt.Sprintf("compaction_protection_seconds must not exceed %d", maxCompactionProtectionSeconds))), nil
	}

	// Check if snapshot name already exists within this collection.
	// Distinguish ErrSnapshotNotFound (the only good case to proceed) from any
	// other error (etcd timeout, decode failure, ctx cancel) — those must surface
	// rather than be silently swallowed by falling through to the broadcast path.
	if _, err := s.snapshotManager.GetSnapshot(ctx, req.GetCollectionId(), req.GetName()); err == nil {
		mlog.Warn(ctx, "CreateSnapshot failed: snapshot name already exists in collection")
		return merr.Status(merr.WrapErrParameterInvalidMsg("snapshot name %s already exists in collection %d", req.GetName(), req.GetCollectionId())), nil
	} else if !errors.Is(err, merr.ErrSnapshotNotFound) {
		mlog.Warn(ctx, "CreateSnapshot: failed to check snapshot existence", mlog.Err(err))
		return merr.Status(err), nil
	}

	// Resolve collection identity for the broadcast lock set (also validates
	// collection existence). Read from RootCoord's collection view via
	// handler.GetCollection, which retries a miss for a bounded time.
	coll, err := s.handler.GetCollection(ctx, req.GetCollectionId())
	if err != nil {
		mlog.Warn(ctx, "CreateSnapshot failed to resolve collection", mlog.Err(err))
		return merr.Status(err), nil
	}
	if coll == nil {
		mlog.Warn(ctx, "CreateSnapshot: collection not found")
		return merr.Status(merr.WrapErrCollectionNotFound(req.GetCollectionId())), nil
	}
	dbName := coll.DatabaseName
	collectionName := coll.Schema.GetName()
	collectionID := strconv.FormatInt(req.GetCollectionId(), 10)
	status := metrics.FailLabel
	recordDuration := true
	collectionCreated := func() bool {
		return s.meta != nil && s.meta.GetCollection(req.GetCollectionId()).IsCreated()
	}
	defer func() {
		if !recordDuration {
			return
		}
		// Observe lazily so only the actual outcome series is created.
		// Re-check collection state after Observe so a concurrent DropCollection
		// cleanup cannot leave behind a recreated per-collection series.
		aggregate := metrics.IsCollectionLevelMetricsAggregateMode()
		if !aggregate && !collectionCreated() {
			return
		}
		metrics.DataCoordSnapshotCreateDuration.WithLabelValues(collectionID, status).Observe(time.Since(started).Seconds())
		if !aggregate && !collectionCreated() {
			metrics.DataCoordSnapshotCreateDuration.DeleteLabelValues(collectionID, status)
		}
	}()

	broadcaster, err := broadcast.StartBroadcastWithResourceKeys(ctx,
		message.NewSharedDBNameResourceKey(dbName),
		message.NewExclusiveCollectionNameResourceKey(dbName, collectionName),
		message.NewExclusiveSnapshotNameResourceKey(req.GetCollectionId(), req.GetName()),
	)
	if err != nil {
		if !collectionCreated() {
			recordDuration = false
		}
		mlog.Warn(ctx, "CreateSnapshot failed to start broadcast", mlog.Err(err))
		return merr.Status(err), nil
	}
	defer broadcaster.Close()

	// Re-check collection availability while holding the collection resource
	// lock. DropCollection may win the race between the pre-lock collection
	// resolution above and lock acquisition; in that case this request must
	// terminate before broadcasting a CreateSnapshot message whose ack callback
	// can no longer generate a valid snapshot.
	current := s.meta.GetCollection(req.GetCollectionId())
	if !current.IsCreated() {
		recordDuration = false
		mlog.Warn(ctx, "CreateSnapshot: collection not found after lock")
		return merr.Status(merr.WrapErrCollectionNotFound(req.GetCollectionId())), nil
	}
	// A restore of the snapshot would copy the rows without the writes of the
	// WAL, so a collection with a primary key index has no snapshot.
	if index.HasLivePKIndex(s.indexMeta, req.GetCollectionId()) {
		recordDuration = false
		return merr.Status(index.ErrPKIndexRejects("snapshot", req.GetCollectionId())), nil
	}

	if current.DatabaseName != dbName || current.Schema.GetName() != collectionName {
		recordDuration = false
		return merr.Status(merr.WrapErrServiceNotReadyMsg("collection %d renamed or moved during snapshot admission", req.GetCollectionId())), nil
	}

	if s.batchSnapshotManager != nil && s.batchSnapshotManager.NameReserved(req.GetName()) {
		recordDuration = false
		return merr.Status(merr.WrapErrParameterInvalidMsg("snapshot name %s is reserved by an active batch job", req.GetName())), nil
	}
	// Double-check after acquiring lock — another goroutine may have created it.
	// Same error-handling discipline as the pre-lock check above: only treat
	// ErrSnapshotNotFound as "good to proceed"; surface every other error.
	if _, err := s.snapshotManager.GetSnapshot(ctx, req.GetCollectionId(), req.GetName()); err == nil {
		recordDuration = false
		mlog.Warn(ctx, "CreateSnapshot failed: snapshot name already exists in collection")
		return merr.Status(merr.WrapErrParameterInvalidMsg("snapshot name %s already exists in collection %d", req.GetName(), req.GetCollectionId())), nil
	} else if !errors.Is(err, merr.ErrSnapshotNotFound) {
		mlog.Warn(ctx, "CreateSnapshot: failed to re-check snapshot existence after lock", mlog.Err(err))
		return merr.Status(err), nil
	}

	if err := s.validateSnapshotBases(ctx, req.GetCollectionId()); err != nil {
		return merr.Status(err), nil
	}
	snapshotID, err := s.allocator.AllocID(ctx)
	if err != nil {
		return merr.Status(err), nil
	}

	// Replicas use the primary's generation ID and their own shard-local cuts.
	if _, err := broadcaster.Broadcast(ctx, message.NewCreateSnapshotMessageBuilderV2().
		WithHeader(&message.CreateSnapshotMessageHeader{
			CollectionId:                req.GetCollectionId(),
			Name:                        req.GetName(),
			Description:                 req.GetDescription(),
			CompactionProtectionSeconds: req.GetCompactionProtectionSeconds(),
			SnapshotId:                  snapshotID,
		}).
		WithBody(&message.CreateSnapshotMessageBody{}).
		WithBroadcast(coll.VChannelNames, message.OptBuildBroadcastAckBarrier()).
		MustBuildBroadcast(),
	); err != nil {
		mlog.Error(ctx, "CreateSnapshot broadcast failed", mlog.Err(err))
		return merr.Status(err), nil
	}

	mlog.Info(ctx, "CreateSnapshot completed successfully")
	status = metrics.SuccessLabel
	return merr.Success(), nil
}

func (s *Server) BatchUpdateManifest(ctx context.Context, req *datapb.BatchUpdateManifestRequest) (*commonpb.Status, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return merr.Status(err), nil
	}

	mlog.Info(context.TODO(), "receive BatchUpdateManifest request", mlog.Int("itemCount", len(req.GetItems())))

	coll, err := s.meta.GetCollectionOrNotFound(req.GetCollectionId())
	if err != nil {
		mlog.Warn(ctx, "BatchUpdateManifest failed to get collection", mlog.Err(err))
		return merr.Status(err), nil
	}
	dbName := coll.DatabaseName
	collectionName := coll.Schema.GetName()
	broadcaster, err := broadcast.StartBroadcastWithResourceKeys(ctx,
		message.NewSharedDBNameResourceKey(dbName),
		message.NewSharedCollectionNameResourceKey(dbName, collectionName),
	)
	if err != nil {
		mlog.Warn(context.TODO(), "BatchUpdateManifest failed to start broadcast", mlog.Err(err))
		return merr.Status(err), nil
	}
	defer broadcaster.Close()

	// Every item must name a segment of req.CollectionId, the collection the
	// proxy resolved and authorized this request for. DataCoord cannot check
	// which database or collection name the caller was authorized against; it
	// only checks that each segment belongs to this collection ID. Reject the
	// whole batch otherwise; the error is the same whether the segment is missing
	// or belongs to another collection. The check runs under the shared
	// collection lock taken above.
	if err := checkBatchUpdateManifestSegments(ctx, s.meta, req); err != nil {
		mlog.Warn(ctx, "BatchUpdateManifest rejected", mlog.FieldCollectionID(req.GetCollectionId()), mlog.Err(err))
		return merr.Status(err), nil
	}

	items := make([]*messagespb.BatchUpdateManifestItem, 0, len(req.GetItems()))
	for _, item := range req.GetItems() {
		items = append(items, &messagespb.BatchUpdateManifestItem{
			SegmentId:       item.GetSegmentId(),
			ManifestVersion: item.GetManifestVersion(),
		})
	}

	if _, err := broadcaster.Broadcast(ctx, message.NewBatchUpdateManifestMessageBuilderV2().
		WithHeader(&message.BatchUpdateManifestMessageHeader{
			CollectionId: req.GetCollectionId(),
		}).
		WithBody(&message.BatchUpdateManifestMessageBody{
			Items: items,
		}).
		WithUnreplicable().
		WithControlChannelBroadcast().
		MustBuildBroadcast(),
	); err != nil {
		mlog.Error(context.TODO(), "BatchUpdateManifest broadcast failed", mlog.Err(err))
		return merr.Status(err), nil
	}

	mlog.Info(context.TODO(), "BatchUpdateManifest completed successfully")
	return merr.Success(), nil
}

// checkBatchUpdateManifestSegments returns an input error for the first item
// whose segment is not a segment of req.CollectionId in DataCoord meta.
// A segment missing from meta is an input error too: the request itself names
// it. Even if it was compacted and garbage collected after the caller read its
// ID, segment IDs are not reused, so retrying the same request cannot succeed.
func checkBatchUpdateManifestSegments(ctx context.Context, m *meta.Meta, req *datapb.BatchUpdateManifestRequest) error {
	for _, item := range req.GetItems() {
		segment := m.GetSegment(ctx, item.GetSegmentId())
		if segment == nil || segment.GetCollectionID() != req.GetCollectionId() {
			return merr.WrapErrAsInputError(merr.WrapErrSegmentNotFound(item.GetSegmentId(),
				fmt.Sprintf("segment is not in collection %d", req.GetCollectionId())))
		}
	}
	return nil
}

func (s *Server) DropSnapshot(ctx context.Context, req *datapb.DropSnapshotRequest) (*commonpb.Status, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return merr.Status(err), nil
	}
	mlog.Info(ctx, "receive DropSnapshot request")

	// Check if snapshot exists - if not, return success (idempotent).
	// Only treat ErrSnapshotNotFound as idempotent success; other errors (etcd timeout,
	// decode failure, ctx cancel) must surface so they can be retried or reported.
	if _, err := s.snapshotManager.GetSnapshot(ctx, req.GetCollectionId(), req.GetName()); err != nil {
		if errors.Is(err, merr.ErrSnapshotNotFound) {
			mlog.Info(ctx, "DropSnapshot: snapshot not found, returning success (idempotent)")
			return merr.Success(), nil
		}
		mlog.Warn(ctx, "DropSnapshot: failed to check snapshot existence", mlog.Err(err))
		return merr.Status(err), nil
	}

	// Resolve collection identity so the broadcast can acquire proper DB/collection locks.
	// Dropping a snapshot must serialize against concurrent DropCollection / AlterCollection
	// on the owning collection, otherwise DropSnapshot can race with a cascade drop path.
	//
	// Read from the collection view RootCoord publishes. This avoids a
	// cross-component RPC to MixCoord on every DropSnapshot; handler.GetCollection
	// retries a miss briefly in case RootCoord has not applied the collection.
	coll, err := s.handler.GetCollection(ctx, req.GetCollectionId())
	if err != nil {
		mlog.Warn(ctx, "DropSnapshot failed to resolve collection", mlog.Err(err))
		return merr.Status(err), nil
	}
	if coll == nil {
		mlog.Warn(ctx, "DropSnapshot: collection not found")
		return merr.Status(merr.WrapErrCollectionNotFound(req.GetCollectionId())), nil
	}
	dbName := coll.DatabaseName
	collectionName := coll.Schema.GetName()

	// Start broadcast with DB + collection + per-collection snapshot locks.
	// The snapshot resource key is namespaced by collectionID so DropSnapshot on
	// (collA, "backup") does not falsely block DropSnapshot on (collB, "backup").
	broadcaster, err := broadcast.StartBroadcastWithResourceKeys(ctx,
		message.NewSharedDBNameResourceKey(dbName),
		message.NewExclusiveCollectionNameResourceKey(dbName, collectionName),
		message.NewExclusiveSnapshotNameResourceKey(req.GetCollectionId(), req.GetName()),
	)
	if err != nil {
		mlog.Error(ctx, "DropSnapshot failed to start broadcast", mlog.Err(err))
		return merr.Status(err), nil
	}
	defer broadcaster.Close()
	if s.batchSnapshotManager != nil && s.batchSnapshotManager.NameReserved(req.GetName()) {
		return merr.Status(merr.WrapErrParameterInvalidMsg("snapshot name %s is reserved by an active batch job", req.GetName())), nil
	}

	// Double-check after acquiring lock - another goroutine may have dropped it.
	info, err := s.snapshotManager.GetSnapshot(ctx, req.GetCollectionId(), req.GetName())
	if err != nil {
		if errors.Is(err, merr.ErrSnapshotNotFound) {
			mlog.Info(ctx, "DropSnapshot: snapshot not found after lock, returning success (idempotent)")
			return merr.Success(), nil
		}
		mlog.Warn(ctx, "DropSnapshot: failed to re-check snapshot existence after lock", mlog.Err(err))
		return merr.Status(err), nil
	}

	// Primary admission holds the same name key as PinSnapshotData.
	// Replicas can still have their own active readers when the drop arrives.
	pinned, err := s.snapshotManager.HasActivePins(ctx, req.GetCollectionId(), req.GetName())
	if err != nil {
		mlog.Warn(ctx, "DropSnapshot: failed to check active pins", mlog.Err(err))
		return merr.Status(err), nil
	}
	if pinned {
		mlog.Warn(ctx, "DropSnapshot rejected: snapshot has active pins")
		return merr.Status(merr.WrapErrSnapshotPinned(req.GetName(), "active pins exist, unpin before dropping")), nil
	}

	// Broadcast DropSnapshot message via DDL framework
	if _, err := broadcaster.Broadcast(ctx, message.NewDropSnapshotMessageBuilderV2().
		WithHeader(&message.DropSnapshotMessageHeader{
			Name:         req.GetName(),
			SnapshotId:   info.GetId(),
			CollectionId: req.GetCollectionId(),
		}).
		WithBody(&message.DropSnapshotMessageBody{}).
		WithControlChannelBroadcast().
		MustBuildBroadcast(),
	); err != nil {
		mlog.Error(ctx, "DropSnapshot broadcast failed", mlog.Err(err))
		return merr.Status(err), nil
	}

	mlog.Info(ctx, "DropSnapshot completed successfully")
	return merr.Success(), nil
}

func (s *Server) DescribeSnapshot(ctx context.Context, req *datapb.DescribeSnapshotRequest) (*datapb.DescribeSnapshotResponse, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &datapb.DescribeSnapshotResponse{
			Status: merr.Status(err),
		}, nil
	}
	mlog.Info(ctx, "receive DescribeSnapshot request",
		mlog.Int64("collectionID", req.GetCollectionId()),
		mlog.String("snapshotName", req.GetName()))

	info, err := s.snapshotManager.GetSnapshot(ctx, req.GetCollectionId(), req.GetName())
	if err != nil {
		return &datapb.DescribeSnapshotResponse{Status: merr.Status(err)}, nil
	}
	if info == nil {
		return &datapb.DescribeSnapshotResponse{Status: merr.Status(merr.WrapErrDataIntegrityMsg("snapshot info cannot be nil"))}, nil
	}
	// Public routing comes from catalog metadata, never from the frozen JSON's
	// future object path. Clone it before projecting a provider-specific URI.
	snapshotInfo := proto.Clone(info).(*datapb.SnapshotInfo)
	var snapshotData *snapshotstorage.SnapshotData
	if req.GetIncludeCollectionInfo() {
		snapshotData, err = s.snapshotManager.DescribeSnapshot(ctx, req.GetCollectionId(), req.GetName())
		if err != nil {
			return &datapb.DescribeSnapshotResponse{Status: merr.Status(err)}, nil
		}
		if snapshotData == nil || snapshotData.SnapshotInfo == nil {
			return &datapb.DescribeSnapshotResponse{Status: merr.Status(merr.WrapErrDataIntegrityMsg("snapshot content has no identity"))}, nil
		}
		if snapshotData.SnapshotInfo.GetId() != info.GetId() {
			return &datapb.DescribeSnapshotResponse{Status: merr.Status(merr.WrapErrServiceUnavailableMsg("snapshot changed while describing it"))}, nil
		}
	}
	if snapshotInfo.GetStorageMode() == datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV {
		snapshotInfo.S3Location = ""
		if Params.DataCoordCfg.SnapshotMaterializeOnDescribe.GetAsBool() {
			snapshotInfo.S3Location, err = s.snapshotManager.MaterializeSnapshot(ctx, info)
			if err != nil {
				return &datapb.DescribeSnapshotResponse{Status: merr.Status(err)}, nil
			}
			snapshotInfo.S3Materialized = true
		}
	}
	if snapshotInfo.GetS3Location() != "" {
		snapshotInfo.S3Location, err = snapshotstorage.BuildInstanceSnapshotURI(snapshotstorage.InstanceConfigFromParamtable(Params), snapshotInfo.GetS3Location())
		if err != nil {
			return &datapb.DescribeSnapshotResponse{Status: merr.Status(err)}, nil
		}
	}

	resp := &datapb.DescribeSnapshotResponse{
		Status:       merr.Success(),
		SnapshotInfo: snapshotInfo,
	}
	if req.GetIncludeCollectionInfo() {
		resp.CollectionInfo = snapshotData.Collection
		resp.IndexInfos = snapshotData.Indexes
	}
	return resp, nil
}

// RestoreSnapshot restores snapshot data to a new collection.
// This method validates parameters and delegates to snapshotManager for the actual restore.
func (s *Server) RestoreSnapshot(ctx context.Context, req *datapb.RestoreSnapshotRequest) (*datapb.RestoreSnapshotResponse, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &datapb.RestoreSnapshotResponse{
			Status: merr.Status(err),
		}, nil
	}
	mlog.Info(ctx, "receive RestoreSnapshot request",
		mlog.String("snapshot", req.GetName()),
		mlog.Int64("sourceCollectionID", req.GetSourceCollectionId()),
		mlog.String("targetDbName", req.GetTargetDbName()),
		mlog.String("targetCollectionName", req.GetTargetCollectionName()),
		mlog.Bool("external", req.GetExternal()),
		mlog.String("snapshotS3Location", snapshotstorage.RedactSnapshotObjectPath(req.GetSnapshotS3Location())),
		mlog.Bool("externalSpecSet", req.GetExternalSpec() != ""))

	// Validate parameters
	if !req.GetExternal() && req.GetName() == "" {
		err := merr.WrapErrParameterMissingMsg("snapshot name is required")
		mlog.Warn(ctx, "invalid request", mlog.Err(err))
		return &datapb.RestoreSnapshotResponse{
			Status: merr.Status(err),
		}, nil
	}
	if req.GetExternal() && req.GetSnapshotS3Location() == "" {
		err := merr.WrapErrParameterInvalidMsg("snapshot_s3_location is required")
		mlog.Warn(ctx, "invalid request", mlog.Err(err))
		return &datapb.RestoreSnapshotResponse{
			Status: merr.Status(err),
		}, nil
	}
	if req.GetTargetCollectionName() == "" {
		err := merr.WrapErrParameterMissingMsg("target collection name is required")
		mlog.Warn(context.TODO(), "invalid request", mlog.Err(err))
		return &datapb.RestoreSnapshotResponse{
			Status: merr.Status(err),
		}, nil
	}

	if req.GetExternal() {
		jobID, err := s.snapshotManager.RestoreExternalSnapshot(
			ctx,
			req.GetSnapshotS3Location(),
			req.GetTargetCollectionName(),
			req.GetTargetDbName(),
			req.GetExternalSpec(),
			s.ddl.StartExternalRestoreSnapshotLock,
			s.ddl.StartBroadcastForRestoreSnapshot,
			s.rollbackRestoreSnapshot,
			s.ddl.ValidateRestoredCollectionResources,
		)
		if err != nil {
			mlog.Error(ctx, "restore external snapshot failed", mlog.Err(err))
			return &datapb.RestoreSnapshotResponse{
				Status: merr.Status(err),
			}, nil
		}

		mlog.Info(ctx, "restore external snapshot completed", mlog.Int64("jobID", jobID))
		return &datapb.RestoreSnapshotResponse{
			Status: merr.Success(),
			JobId:  jobID,
		}, nil
	}

	// Delegate to snapshot manager
	jobID, err := s.snapshotManager.RestoreSnapshot(
		ctx,
		req.GetSourceCollectionId(),
		req.GetName(),
		req.GetTargetCollectionName(),
		req.GetTargetDbName(),
		s.ddl.StartRestoreSnapshotLock,
		s.ddl.StartBroadcastForRestoreSnapshot,
		s.rollbackRestoreSnapshot,
		s.ddl.ValidateRestoreSnapshotResources,
	)
	if err != nil {
		mlog.Error(context.TODO(), "restore snapshot failed", mlog.Err(err))
		return &datapb.RestoreSnapshotResponse{
			Status: merr.Status(err),
		}, nil
	}

	mlog.Info(context.TODO(), "restore snapshot completed", mlog.Int64("jobID", jobID))
	return &datapb.RestoreSnapshotResponse{
		Status: merr.Success(),
		JobId:  jobID,
	}, nil
}

func (s *Server) ExportSnapshot(ctx context.Context, req *datapb.ExportSnapshotRequest) (*datapb.ExportSnapshotResponse, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &datapb.ExportSnapshotResponse{Status: merr.Status(err)}, nil
	}
	if req == nil {
		err := merr.WrapErrParameterInvalidMsg("export snapshot request is nil")
		return &datapb.ExportSnapshotResponse{Status: merr.Status(err)}, nil
	}
	mlog.Info(ctx, "receive ExportSnapshot request",
		mlog.String("snapshot", req.GetName()),
		mlog.Int64("collectionID", req.GetCollectionId()),
		mlog.String("targetS3Path", snapshotstorage.RedactSnapshotObjectPath(req.GetTargetS3Path())),
		mlog.Bool("externalSpecSet", req.GetExternalSpec() != ""))

	if req.GetName() == "" {
		err := merr.WrapErrParameterInvalidMsg("snapshot name is required")
		return &datapb.ExportSnapshotResponse{Status: merr.Status(err)}, nil
	}
	if req.GetCollectionId() == 0 {
		err := merr.WrapErrParameterInvalidMsg("collection_id is required")
		return &datapb.ExportSnapshotResponse{Status: merr.Status(err)}, nil
	}
	if req.GetTargetS3Path() == "" {
		err := merr.WrapErrParameterInvalidMsg("target_s3_path is required")
		return &datapb.ExportSnapshotResponse{Status: merr.Status(err)}, nil
	}

	coll, err := s.handler.GetCollection(ctx, req.GetCollectionId())
	if err != nil {
		mlog.Warn(ctx, "ExportSnapshot failed to resolve collection", mlog.Err(err))
		return &datapb.ExportSnapshotResponse{Status: merr.Status(err)}, nil
	}
	if coll == nil {
		mlog.Warn(ctx, "ExportSnapshot: collection not found")
		return &datapb.ExportSnapshotResponse{
			Status: merr.Status(merr.WrapErrCollectionNotFound(req.GetCollectionId())),
		}, nil
	}
	dbName := coll.DatabaseName
	collectionName := coll.Schema.GetName()
	locker, err := broadcast.StartBroadcastWithResourceKeys(ctx,
		message.NewSharedDBNameResourceKey(dbName),
		message.NewSharedCollectionNameResourceKey(dbName, collectionName),
		message.NewSharedSnapshotNameResourceKey(req.GetCollectionId(), req.GetName()),
	)
	if err != nil {
		mlog.Warn(ctx, "ExportSnapshot failed to acquire resource key lock", mlog.Err(err))
		return &datapb.ExportSnapshotResponse{Status: merr.Status(err)}, nil
	}
	defer locker.Close()

	jobID, err := s.snapshotManager.ExportSnapshot(
		ctx,
		req.GetCollectionId(),
		req.GetName(),
		dbName,
		collectionName,
		req.GetTargetS3Path(),
		req.GetExternalSpec(),
	)
	if err != nil {
		mlog.Warn(ctx, "export snapshot failed", mlog.Err(err))
		return &datapb.ExportSnapshotResponse{Status: merr.Status(err)}, nil
	}
	return &datapb.ExportSnapshotResponse{
		Status: merr.Success(),
		JobId:  jobID,
	}, nil
}

func (s *Server) GetExportSnapshotState(
	ctx context.Context,
	req *datapb.GetExportSnapshotStateRequest,
) (*datapb.GetExportSnapshotStateResponse, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &datapb.GetExportSnapshotStateResponse{Status: merr.Status(err)}, nil
	}
	if req == nil || req.GetJobId() <= 0 {
		err := merr.WrapErrParameterInvalidMsg("valid snapshot export job_id is required")
		return &datapb.GetExportSnapshotStateResponse{Status: merr.Status(err)}, nil
	}
	info, err := s.snapshotManager.GetExportSnapshotState(req.GetJobId())
	if err != nil {
		return &datapb.GetExportSnapshotStateResponse{Status: merr.Status(err)}, nil
	}
	return &datapb.GetExportSnapshotStateResponse{
		Status: merr.Success(),
		Info:   info,
	}, nil
}

// rollbackRestoreSnapshot drops the newly created collection when restore fails.
func (s *Server) rollbackRestoreSnapshot(ctx context.Context, dbName, collectionName string) error {
	mlog.Info(context.TODO(), "rolling back restore snapshot, dropping collection")

	if err := s.broker.DropCollection(ctx, dbName, collectionName); err != nil {
		if errors.Is(err, merr.ErrCollectionNotFound) {
			mlog.Debug(context.TODO(), "collection not found, skipping rollback")
			return nil
		}
		mlog.Error(context.TODO(), "failed to drop collection during rollback", mlog.Err(err))
		return err
	}

	mlog.Info(context.TODO(), "rollback completed, collection dropped")
	return nil
}

func (s *Server) GetRestoreSnapshotState(ctx context.Context, req *datapb.GetRestoreSnapshotStateRequest) (*datapb.GetRestoreSnapshotStateResponse, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &datapb.GetRestoreSnapshotStateResponse{
			Status: merr.Status(err),
		}, nil
	}

	// Delegate to SnapshotManager
	restoreInfo, err := s.snapshotManager.GetRestoreState(ctx, req.GetJobId())
	if err != nil {
		mlog.Warn(context.TODO(), "failed to get restore state", mlog.Err(err))
		return &datapb.GetRestoreSnapshotStateResponse{
			Status: merr.Status(err),
		}, nil
	}

	mlog.Info(context.TODO(), "get restore state completed",
		mlog.String("state", restoreInfo.GetState().String()),
		mlog.Int32("progress", restoreInfo.GetProgress()))

	return &datapb.GetRestoreSnapshotStateResponse{
		Status: merr.Success(),
		Info:   restoreInfo,
	}, nil
}

func (s *Server) ListRestoreSnapshotJobs(ctx context.Context, req *datapb.ListRestoreSnapshotJobsRequest) (*datapb.ListRestoreSnapshotJobsResponse, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &datapb.ListRestoreSnapshotJobsResponse{
			Status: merr.Status(err),
		}, nil
	}

	// Delegate to SnapshotManager
	restoreInfos, err := s.snapshotManager.ListRestoreJobs(ctx, req.GetCollectionId(), req.GetDbId())
	if err != nil {
		mlog.Error(ctx, "failed to list restore jobs", mlog.Err(err))
		return &datapb.ListRestoreSnapshotJobsResponse{
			Status: merr.Status(err),
		}, nil
	}

	mlog.Info(ctx, "list restore jobs completed",
		mlog.Int("totalJobs", len(restoreInfos)),
		mlog.Int64("filterCollectionId", req.GetCollectionId()))

	return &datapb.ListRestoreSnapshotJobsResponse{
		Status: merr.Success(),
		Jobs:   restoreInfos,
	}, nil
}

func (s *Server) ListSnapshots(ctx context.Context, req *datapb.ListSnapshotsRequest) (*datapb.ListSnapshotsResponse, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &datapb.ListSnapshotsResponse{
			Status: merr.Status(err),
		}, nil
	}
	mlog.Info(context.TODO(), "receive ListSnapshots request")

	// Delegate to SnapshotManager
	snapshots, err := s.snapshotManager.ListSnapshots(ctx, req.GetCollectionId(), req.GetPartitionId(), req.GetDbId())
	if err != nil {
		mlog.Error(context.TODO(), "failed to list snapshots", mlog.Err(err))
		return &datapb.ListSnapshotsResponse{
			Status: merr.Status(err),
		}, nil
	}

	names := make([]string, len(snapshots))
	for i, snapshot := range snapshots {
		names[i] = snapshot.GetName()
	}
	return &datapb.ListSnapshotsResponse{
		Status:            merr.Success(),
		Snapshots:         names,
		SnapshotSummaries: snapshots,
	}, nil
}

func (s *Server) PinSnapshotData(ctx context.Context, req *datapb.PinSnapshotDataRequest) (*datapb.PinSnapshotDataResponse, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &datapb.PinSnapshotDataResponse{
			Status: merr.Status(err),
		}, nil
	}
	mlog.Info(context.TODO(), "receive PinSnapshotData request")

	// Resolve collection identity for the resource key lock. We need the
	// collection to exist before we can acquire the locks that serialize Pin
	// against DropSnapshot / DropCollection.
	//
	// Read from the collection view RootCoord publishes. This avoids a
	// cross-component RPC to MixCoord on every PinSnapshotData; handler.GetCollection
	// retries a miss briefly in case RootCoord has not applied the collection.
	coll, err := s.handler.GetCollection(ctx, req.GetCollectionId())
	if err != nil {
		mlog.Warn(context.TODO(), "PinSnapshotData failed to resolve collection", mlog.Err(err))
		return &datapb.PinSnapshotDataResponse{
			Status: merr.Status(err),
		}, nil
	}
	if coll == nil {
		mlog.Warn(context.TODO(), "PinSnapshotData: collection not found")
		return &datapb.PinSnapshotDataResponse{
			Status: merr.Status(merr.WrapErrCollectionNotFound(req.GetCollectionId())),
		}, nil
	}
	dbName := coll.DatabaseName
	collectionName := coll.Schema.GetName()

	// Acquire a SHARED snapshot-name lock so that:
	//   - multiple concurrent Pins on the same snapshot can proceed in parallel
	//     (shared vs shared),
	//   - concurrent DropSnapshot (which takes EXCLUSIVE) blocks until all
	//     in-flight Pins release their shared hold, and vice versa.
	//
	// This closes the race where a Pin slips in between DropSnapshot's
	// pre-flight pin check and the ack callback actually deleting the data —
	// without this lock, a racing Pin could make the ack callback observe an
	// active pin and either (a) leave an orphan pin on a deleted snapshot, or
	// (b) trigger ErrSnapshotPinned inside the retry-forever loop.
	//
	// Lock-only mode: no Broadcast() is called, Close() just releases the keys.
	locker, err := broadcast.StartBroadcastWithResourceKeys(ctx,
		message.NewSharedDBNameResourceKey(dbName),
		message.NewSharedCollectionNameResourceKey(dbName, collectionName),
		message.NewSharedSnapshotNameResourceKey(req.GetCollectionId(), req.GetName()),
	)
	if err != nil {
		mlog.Warn(context.TODO(), "PinSnapshotData failed to acquire resource key lock", mlog.Err(err))
		return &datapb.PinSnapshotDataResponse{
			Status: merr.Status(err),
		}, nil
	}
	defer locker.Close()

	pinID, err := s.snapshotManager.PinSnapshotData(ctx, req.GetCollectionId(), req.GetName(), req.GetTtlSeconds())
	if err != nil {
		mlog.Error(context.TODO(), "failed to pin snapshot data", mlog.Err(err))
		return &datapb.PinSnapshotDataResponse{
			Status: merr.Status(err),
		}, nil
	}

	mlog.Info(context.TODO(), "PinSnapshotData completed successfully", mlog.Int64("pinID", pinID))
	return &datapb.PinSnapshotDataResponse{
		Status: merr.Success(),
		PinId:  pinID,
	}, nil
}

func (s *Server) UnpinSnapshotData(ctx context.Context, req *datapb.UnpinSnapshotDataRequest) (*commonpb.Status, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return merr.Status(err), nil
	}
	mlog.Info(context.TODO(), "receive UnpinSnapshotData request")

	if err := s.snapshotManager.UnpinSnapshotData(ctx, req.GetPinId()); err != nil {
		mlog.Error(context.TODO(), "failed to unpin snapshot data", mlog.Err(err))
		return merr.Status(err), nil
	}

	mlog.Info(context.TODO(), "UnpinSnapshotData completed successfully")
	return merr.Success(), nil
}

// RefreshExternalCollection manually triggers a refresh job for an external collection
// This uses WAL Broadcast mechanism for idempotency and distributed consistency.
func (s *Server) RefreshExternalCollection(ctx context.Context, req *datapb.RefreshExternalCollectionRequest) (*datapb.RefreshExternalCollectionResponse, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &datapb.RefreshExternalCollectionResponse{
			Status: merr.Status(err),
		}, nil
	}

	mlog.Info(context.TODO(), "receive RefreshExternalCollection request")

	if s.externalCollectionRefreshManager == nil {
		mlog.Warn(context.TODO(), "external collection refresh manager not initialized")
		return &datapb.RefreshExternalCollectionResponse{
			Status: merr.Status(merr.WrapErrServiceUnavailable("external collection refresh manager not initialized")),
		}, nil
	}

	// Start broadcaster with resource lock (shared DB + exclusive collection)
	b, err := s.ddl.StartBroadcastWithCollectionID(ctx, req.GetCollectionId())
	if err != nil {
		mlog.Warn(context.TODO(), "failed to start broadcaster", mlog.Err(err))
		return &datapb.RefreshExternalCollectionResponse{
			Status: merr.Status(err),
		}, nil
	}
	defer b.Close()

	// Synchronous duplicate detection at the RPC edge. The WAL ack callback
	// already rejects duplicates, but it does so AFTER the RPC has already
	// returned a fresh jobID to the client; that jobID then dies silently and
	// the client polls it forever. Surfacing the in-progress jobID here
	// (along with merr.ErrTaskDuplicate) lets the caller switch to polling
	// the real job. The remaining TOCTOU window between this read and the
	// ack-side AddJob falls back to the existing ack-side rejection, i.e.
	// today's behavior — never worse.
	if active := s.externalCollectionRefreshManager.GetActiveJobByCollectionID(req.GetCollectionId()); active != nil {
		mlog.Info(context.TODO(), "refresh job already in progress, rejecting at RPC edge",
			mlog.Int64("existingJobID", active.GetJobId()),
			mlog.String("existingState", active.GetState().String()))
		return &datapb.RefreshExternalCollectionResponse{
			Status: merr.Status(merr.WrapErrTaskDuplicate(
				"refresh_external_collection",
				fmt.Sprintf("refresh job %d is already in progress for collection %s; poll that jobID or wait for it to complete",
					active.GetJobId(), req.GetCollectionName()))),
			JobId: active.GetJobId(),
		}, nil
	}

	// Pre-allocate JobID for idempotency (ensures same JobID even if retry after failure)
	allocatedJobID, err := s.allocator.AllocID(ctx)
	if err != nil {
		mlog.Warn(context.TODO(), "failed to allocate job ID", mlog.Err(err))
		return &datapb.RefreshExternalCollectionResponse{
			Status: merr.Status(err),
		}, nil
	}
	mlog.Info(context.TODO(), "pre-allocated job ID for refresh", mlog.Int64("jobID", allocatedJobID))

	collection, err := s.handler.GetCollection(ctx, req.GetCollectionId())
	if err != nil {
		return &datapb.RefreshExternalCollectionResponse{Status: merr.Status(err)}, nil
	}

	// Advance the target shards' Transform MVCC before publishing refreshed data.
	msg := message.NewRefreshExternalCollectionMessageBuilderV2().
		WithHeader(&message.RefreshExternalCollectionMessageHeader{
			CollectionId:   req.GetCollectionId(),
			CollectionName: req.GetCollectionName(),
			JobId:          allocatedJobID,
			ExternalSource: req.GetExternalSource(),
			ExternalSpec:   req.GetExternalSpec(),
		}).
		WithBody(&message.RefreshExternalCollectionMessageBody{}).
		WithUnreplicable().
		WithBroadcast(collection.VChannelNames, message.OptBuildBroadcastAckSyncUp()).
		MustBuildBroadcast()

	if _, err := b.Broadcast(ctx, msg); err != nil {
		mlog.Warn(context.TODO(), "failed to broadcast refresh message", mlog.Err(err))
		return &datapb.RefreshExternalCollectionResponse{
			Status: merr.Status(err),
		}, nil
	}

	mlog.Info(context.TODO(), "refresh external collection job submitted via WAL broadcast", mlog.Int64("jobID", allocatedJobID))

	return &datapb.RefreshExternalCollectionResponse{
		Status: merr.Success(),
		JobId:  allocatedJobID,
	}, nil
}

// GetRefreshExternalCollectionProgress returns the progress of a refresh job
func (s *Server) GetRefreshExternalCollectionProgress(ctx context.Context, req *datapb.GetRefreshExternalCollectionProgressRequest) (*datapb.GetRefreshExternalCollectionProgressResponse, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &datapb.GetRefreshExternalCollectionProgressResponse{
			Status: merr.Status(err),
		}, nil
	}

	mlog.Info(context.TODO(), "receive GetRefreshExternalCollectionProgress request")

	if s.externalCollectionRefreshManager == nil {
		mlog.Warn(context.TODO(), "external collection refresh manager not initialized")
		return &datapb.GetRefreshExternalCollectionProgressResponse{
			Status: merr.Status(merr.WrapErrServiceUnavailable("external collection refresh manager not initialized")),
		}, nil
	}

	jobInfo, err := s.externalCollectionRefreshManager.GetJobProgress(ctx, req.GetJobId())
	if err != nil {
		mlog.Warn(context.TODO(), "failed to get job progress", mlog.Err(err))
		return &datapb.GetRefreshExternalCollectionProgressResponse{
			Status: merr.Status(err),
		}, nil
	}

	mlog.Info(context.TODO(), "get refresh external collection progress completed",
		mlog.String("state", jobInfo.GetState().String()),
		mlog.Int64("progress", jobInfo.GetProgress()))

	return &datapb.GetRefreshExternalCollectionProgressResponse{
		Status:  merr.Success(),
		JobInfo: jobInfo,
	}, nil
}

// ListRefreshExternalCollectionJobs lists refresh jobs for a collection.
// A zero collectionID lists jobs for all external collections.
func (s *Server) ListRefreshExternalCollectionJobs(ctx context.Context, req *datapb.ListRefreshExternalCollectionJobsRequest) (*datapb.ListRefreshExternalCollectionJobsResponse, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &datapb.ListRefreshExternalCollectionJobsResponse{
			Status: merr.Status(err),
		}, nil
	}

	mlog.Info(context.TODO(), "receive ListRefreshExternalCollectionJobs request")

	if s.externalCollectionRefreshManager == nil {
		mlog.Warn(context.TODO(), "external collection refresh manager not initialized")
		return &datapb.ListRefreshExternalCollectionJobsResponse{
			Status: merr.Status(merr.WrapErrServiceUnavailable("external collection refresh manager not initialized")),
		}, nil
	}

	jobs, err := s.externalCollectionRefreshManager.ListJobs(ctx, req.GetCollectionId())
	if err != nil {
		mlog.Warn(context.TODO(), "failed to list jobs", mlog.Err(err))
		return &datapb.ListRefreshExternalCollectionJobsResponse{
			Status: merr.Status(err),
		}, nil
	}

	mlog.Info(context.TODO(), "list refresh external collection jobs completed", mlog.Int("jobCount", len(jobs)))

	return &datapb.ListRefreshExternalCollectionJobsResponse{
		Status: merr.Success(),
		Jobs:   jobs,
	}, nil
}

// broadcastCommitImportMessage broadcasts a CommitImport WAL message for the given import job.
// Business vchannels supply their own commit timestamps; CChannel supplies the
// common ordering point for replicated broadcast callbacks. The callback makes
// the imported segments visible and completes the job.
func (s *Server) broadcastCommitImportMessage(ctx context.Context, job bulkimport.ImportJob) error {
	vchannels := job.GetVchannels()
	if len(vchannels) == 0 {
		return merr.WrapErrImportSysFailedMsg("job %d has no vchannels", job.GetJobID())
	}
	isNotCreated := broadcaster.IsBroadcastTaskNotCreated
	broadcaster, err := s.ddl.StartBroadcastWithCollectionID(ctx, job.GetCollectionID())
	if err != nil {
		return err
	}
	defer broadcaster.Close()
	// DropCollection holds the collection-name lock until its ack callback
	// marks the collection Dropping, so a drop that finished before this lock
	// was taken is visible here. Once the collection is gone, only a commit
	// that may already be durable goes on: a job with the commit fence, or one
	// already Committing or Completed. Any other job is rejected, and the
	// import checker fails it.
	mayBeDurable := func() bool {
		if s.importMeta == nil {
			return false
		}
		current := s.importMeta.GetJob(ctx, job.GetJobID())
		return current != nil &&
			(current.GetCommitBroadcastStarted() || bulkimport.UnfailableJobStates.Contain(current.GetState()))
	}
	if !s.meta.GetCollection(job.GetCollectionID()).IsCreated() {
		if !mayBeDurable() {
			return merr.WrapErrCollectionNotFound(job.GetCollectionID(), "collection dropped before import commit")
		}
	}
	// Reject committing an import into a collection that now has a live
	// KV primary key index (for example after a TruncateCollection raced with an
	// already-created Pending/PreImporting import job), unless the commit
	// broadcast may already be durable.
	if index.HasLivePKIndex(s.indexMeta, job.GetCollectionID()) && !mayBeDurable() {
		return index.ErrPKIndexRejects("import commit", job.GetCollectionID())
	}
	if err := s.prepareImportPublication(ctx, job); err != nil {
		return err
	}
	markedByAttempt := false
	if Params.DataCoordCfg.SegmentChangeEnabled.GetAsBool() ||
		(s.meta != nil && len(s.meta.ProducerChangeGroups(model.SegmentChangeSourceImportJob, job.GetJobID(), "")) > 0) {
		// Preparation may have registered groups long before they became READY.
		// Persist the point of no return immediately before starting the WAL
		// broadcast. Timeout and other failure updates share importMeta's lock
		// with this action and cannot reclaim a possibly durable commit.
		if err := s.importMeta.UpdateJob(ctx, job.GetJobID(), func(current bulkimport.ImportJob) {
			markedByAttempt = current.GetState() == internalpb.ImportJobState_Uncommitted && !current.GetCommitBroadcastStarted()
			bulkimport.UpdateJobCommitBroadcastStarted(current)
		}); err != nil {
			return err
		}
		current := s.importMeta.GetJob(ctx, job.GetJobID())
		if current == nil {
			return merr.WrapErrServiceUnavailableMsg("import job %d disappeared before commit broadcast", job.GetJobID())
		}
		if current.GetState() == internalpb.ImportJobState_Committing || current.GetState() == internalpb.ImportJobState_Completed {
			return nil
		}
		if current.GetState() != internalpb.ImportJobState_Uncommitted || !current.GetCommitBroadcastStarted() {
			return merr.WrapErrServiceUnavailableMsg("import job %d became %s before commit broadcast", job.GetJobID(), current.GetState())
		}
	}

	var opts []message.OptBuildBroadcast
	if job.GetCommitByCoordinator() {
		// Consumer ACK follows query MVCC publication, so the callback cannot
		// expose imported segments before their commit timestamp is queryable.
		opts = append(opts, message.OptBuildBroadcastAckSyncUp())
	}

	msg := message.NewCommitImportMessageBuilderV2().
		WithHeader(&message.CommitImportMessageHeader{
			CollectionId:        job.GetCollectionID(),
			JobId:               job.GetJobID(),
			CommitByCoordinator: job.GetCommitByCoordinator(),
		}).
		WithBody(&messagespb.CommitImportMessageBody{}).
		WithBroadcast(vchannels, opts...).
		MustBuildBroadcast()

	_, err = broadcaster.Broadcast(ctx, msg)
	if err != nil && markedByAttempt && isNotCreated(err) {
		// Only the broadcaster's explicit pre-registration result proves that
		// this attempt cannot have reached the WAL. A prior attempt or an
		// ambiguous error must keep the fence for recovery.
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if clearErr := s.importMeta.UpdateJob(cleanupCtx, job.GetJobID(), func(current bulkimport.ImportJob) {
			if current.GetState() == internalpb.ImportJobState_Uncommitted {
				current.(*bulkimport.Job).CommitBroadcastStarted = false
			}
		}); clearErr != nil {
			mlog.Warn(ctx, "failed to clear import broadcast marker after rejected task", mlog.FieldJobID(job.GetJobID()), mlog.Err(clearErr))
		}
	}
	return err
}

// broadcastRollbackImportMessage broadcasts a RollbackImport WAL message for the given import job.
// Targets the job's data vchannels and CChannel, matching CommitImport routing.
func (s *Server) broadcastRollbackImportMessage(ctx context.Context, job bulkimport.ImportJob) error {
	vchannels := job.GetVchannels()
	if len(vchannels) == 0 {
		return errors.Mark(merr.WrapErrImportSysFailedMsg("job %d has no vchannels", job.GetJobID()), bulkimport.ErrRollbackImportNoVchannels)
	}
	broadcaster, err := s.ddl.StartBroadcastWithCollectionID(ctx, job.GetCollectionID())
	if err != nil {
		return err
	}
	defer broadcaster.Close()

	msg := message.NewRollbackImportMessageBuilderV2().
		WithHeader(&message.RollbackImportMessageHeader{
			CollectionId: job.GetCollectionID(),
			JobId:        job.GetJobID(),
		}).
		WithBody(&messagespb.RollbackImportMessageBody{}).
		WithBroadcast(vchannels).
		MustBuildBroadcast()

	_, err = broadcaster.Broadcast(ctx, msg)
	return err
}

// broadcastUpdateImportMessage allocates the per-file ID ranges for an import job
// and broadcasts them as an UpdateImport WAL message to the job's data vchannels.
// It runs on the cluster acting as primary, inside the import checker's PreImporting
// gate, once the post-preimport row counts are known. Each cluster's
// updateImportAckCallback then applies the ranges to its local job meta so both derive
// identical autoID primary keys. fileRows is aligned with job.GetFiles() order.
//
// An allocation failure (rootcoord unavailable) is transient — the checker retries on the
// next tick, and every retry allocates a fresh range. Ids allocated but not (yet) carried
// by any persisted message leak harmlessly (the id space is TSO-derived): the persisted
// WAL message, not local memory, decides which range is applied, and if a retry races a
// persisted-but-errored broadcast, the control-channel order makes the first range win on
// every cluster (a duplicate is ignored, never applied on one cluster only).
func (s *Server) broadcastUpdateImportMessage(ctx context.Context, job bulkimport.ImportJob, fileRows []int64) error {
	ranges, err := importid.ReserveFileIDRanges(fileRows, s.allocator.AllocN, Params.CommonCfg.ClusterID.GetAsUint64())
	if err != nil {
		return err
	}

	vchannels := job.GetVchannels()
	if len(vchannels) == 0 {
		return merr.WrapErrImportSysFailedMsg("job %d has no vchannels", job.GetJobID())
	}
	broadcaster, err := s.ddl.StartBroadcastWithCollectionID(ctx, job.GetCollectionID())
	if err != nil {
		return err
	}
	defer broadcaster.Close()

	idRanges := make(map[int64]*commonpb.IDRange, len(ranges))
	for i, r := range ranges {
		idRanges[int64(i)] = r
	}

	// No idempotency key. A checker retry that races a persisted-but-errored broadcast may
	// mint a second UpdateImport, but the control-channel copy orders it after the first
	// on every cluster and first-wins ignores it, so a duplicate can no longer diverge.
	// Its freshly allocated ids leak harmlessly (the id space is TSO-derived).
	msg := message.NewUpdateImportMessageBuilderV2().
		WithHeader(&message.UpdateImportMessageHeader{
			CollectionId: job.GetCollectionID(),
			JobId:        job.GetJobID(),
		}).
		WithBody(&messagespb.UpdateImportMessageBody{
			IdRanges: idRanges,
		}).
		WithBroadcast(vchannels).
		MustBuildBroadcast()

	_, err = broadcaster.Broadcast(ctx, msg)
	return err
}

// validateAndExecuteImportAction handles the boilerplate for commit/abort import operations:
// health check, get job, auto-commit guard, per-job keylock with TOCTOU re-validation, and action execution.
func (s *Server) validateAndExecuteImportAction(
	ctx context.Context,
	jobID int64,
	validateState func(job bulkimport.ImportJob) *commonpb.Status,
	action func(ctx context.Context, job bulkimport.ImportJob) error,
) (*commonpb.Status, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return merr.Status(err), nil
	}
	job := s.importMeta.GetJob(ctx, jobID)
	if job == nil {
		return merr.Status(merr.WrapErrImportSysFailedMsg("job %d not found", jobID)), nil
	}
	if st := validateState(job); st != nil {
		return st, nil
	}
	if job.GetAutoCommit() {
		return merr.Status(merr.WrapErrImportFailed(
			fmt.Sprintf("job %d is auto-commit, manual commit/abort not allowed", jobID))), nil
	}

	s.importJobLock.Lock(jobID)
	defer s.importJobLock.Unlock(jobID)

	job = s.importMeta.GetJob(ctx, jobID)
	if job == nil {
		return merr.Status(merr.WrapErrImportFailed("job not found after lock")), nil
	}
	if st := validateState(job); st != nil {
		return st, nil
	}

	if err := action(ctx, job); err != nil {
		return merr.Status(err), nil
	}
	return merr.Success(), nil
}

// CommitImport commits a 2PC import job so that the imported data becomes visible.
// It transitions the job from Uncommitted → Committing by broadcasting a CommitImport WAL message.
// The call is idempotent: if the job is already Committing or Completed it returns success.
func (s *Server) CommitImport(ctx context.Context, req *datapb.CommitImportRequest) (*commonpb.Status, error) {
	return s.validateAndExecuteImportAction(ctx, req.GetJobId(),
		func(job bulkimport.ImportJob) *commonpb.Status {
			switch job.GetState() {
			case internalpb.ImportJobState_Committing, internalpb.ImportJobState_Completed:
				return merr.Success()
			case internalpb.ImportJobState_Uncommitted:
				return nil // proceed
			default:
				return merr.Status(merr.WrapErrImportFailed(
					fmt.Sprintf("job %d is in state %s, expected Uncommitted", req.GetJobId(), job.GetState())))
			}
		},
		func(ctx context.Context, job bulkimport.ImportJob) error {
			mlog.Info(context.TODO(), "committing import job via WAL broadcast")
			return s.broadcastCommitImportMessage(ctx, job)
		},
	)
}

// AbortImport rolls back a 2PC import job that has not been committed by
// broadcasting a RollbackImport WAL message. A job that has already Failed (for
// example because its own import failed) is still abortable, so the control plane
// can proactively release the peer cluster's replicated Uncommitted job instead of
// waiting for the failed source's GC self-heal (see importChecker.checkGC).
// Committing/Completed jobs are terminal and rejected.
//
// Behavior change for non-CDC clusters: aborting an already-Failed 2PC job used to
// return an error; it now succeeds and (re)broadcasts a RollbackImport, which the
// flusher no-ops. Repeated aborts on a real-failure source therefore re-broadcast
// each time — harmless, but not deduplicated (there is no persisted "rolled back"
// flag in this change; that idempotency is a follow-up).
func (s *Server) AbortImport(ctx context.Context, req *datapb.AbortImportRequest) (*commonpb.Status, error) {
	return s.validateAndExecuteImportAction(ctx, req.GetJobId(),
		func(job bulkimport.ImportJob) *commonpb.Status {
			state := job.GetState()
			// Idempotent only for a job that was previously Uncommitted and then
			// user-aborted (its reason is rewritten to importJobReasonAbortedByUser). A
			// source that failed on its own keeps its real failure reason, so this does
			// NOT fire for it and each abort re-broadcasts (see the note above).
			if state == internalpb.ImportJobState_Failed && job.GetReason() == bulkimport.ImportJobReasonAbortedByUser {
				return merr.Success()
			}
			if job.GetCommitBroadcastStarted() {
				return merr.Status(merr.WrapErrImportFailed(
					fmt.Sprintf("job %d commit broadcast may have started, abort not allowed", req.GetJobId())))
			}
			// Committed states are truly terminal and cannot be rolled back.
			if bulkimport.UnfailableJobStates.Contain(state) {
				return merr.Status(merr.WrapErrImportFailed(
					fmt.Sprintf("job %d is in terminal/committed state %s, abort not allowed", req.GetJobId(), state)))
			}
			// Uncommitted, or a Failed source (its own import failed) → broadcast the
			// rollback so the peer cluster's replicated Uncommitted job is released.
			return nil
		},
		func(ctx context.Context, job bulkimport.ImportJob) error {
			mlog.Info(context.TODO(), "aborting import job via WAL broadcast")
			return s.broadcastRollbackImportMessage(ctx, job)
		},
	)
}

// HandleCommitVchannel completes legacy Import commits. New jobs are committed
// by the WAL callback; old StreamingNodes may still send this RPC for them.
func (s *Server) HandleCommitVchannel(ctx context.Context, req *datapb.HandleCommitVchannelRequest) (*commonpb.Status, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return merr.Status(err), nil
	}
	job := s.importMeta.GetJob(ctx, req.GetJobId())
	if job == nil {
		forgotten, err := ddl.ImportJobForgotten(ctx, req.GetJobId())
		if err != nil {
			return merr.Status(err), nil
		}
		if forgotten {
			return merr.Success(), nil
		}
	}
	if job != nil && job.GetCommitByCoordinator() {
		return merr.Success(), nil
	}
	// Fetch IDs before importMeta takes its write lock. The callback must not
	// reenter importMeta while updating segment visibility.
	ids := bulkimport.GetImportSegmentIDsByVchannel(ctx, s.importMeta, s.meta, req.GetJobId(), req.GetVchannel())
	err := s.importMeta.HandleCommitVchannel(ctx, req.GetJobId(), req.GetVchannel(), func() error {
		if job != nil {
			if staged, err := s.stageImportChange(ctx, job, req.GetVchannel(), ids, req.GetCommitTimestamp()); staged {
				return err
			}
		}
		ops := make([]meta.UpdateOperator, 0, len(ids)*2)
		for _, id := range ids {
			ops = append(ops, meta.UpdateCommitTimestamp(id, req.GetCommitTimestamp()), meta.UpdateIsImporting(id, false))
		}
		if len(ops) == 0 {
			return nil
		}
		return s.meta.UpdateSegmentsInfo(ctx, ops...)
	})
	if err != nil {
		return merr.Status(err), nil
	}
	if job != nil && s.meta != nil {
		s.meta.RecomputeDataView(ctx, job.GetCollectionID())
	}
	return merr.Success(), nil
}

// Limit the packed exception list to 288 KiB for positive int64 IDs,
// leaving room for channel checkpoints in both MetaKV records.
const maxBatchRestoreExclusions = 32768

func (s *Server) CreateAllSnapshots(ctx context.Context, req *datapb.CreateAllSnapshotsRequest) (*datapb.CreateAllSnapshotsResponse, error) {
	log := mlog.With(
		mlog.String("snapshotName", req.GetName()),
		mlog.Int64("compactionProtectionSeconds", req.GetCompactionProtectionSeconds()),
	)
	log.Info(ctx, "receive create all snapshots request")
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &datapb.CreateAllSnapshotsResponse{Status: merr.Status(err)}, nil
	}
	if !paramtable.Get().DataCoordCfg.SnapshotBatchCreateEnabled.GetAsBool() {
		return &datapb.CreateAllSnapshotsResponse{
			Status: merr.Status(merr.WrapErrOperationNotSupportedMsg("CreateAllSnapshots is disabled; enable dataCoord.snapshot.batchCreateEnabled after upgrading all nodes")),
		}, nil
	}
	if req.GetName() == "" {
		return &datapb.CreateAllSnapshotsResponse{Status: merr.Status(merr.WrapErrParameterInvalidMsg("snapshot name must not be empty"))}, nil
	}
	maxProtection := paramtable.Get().DataCoordCfg.SnapshotMaxCompactionProtectionSeconds.GetAsInt64()
	if req.GetCompactionProtectionSeconds() < 0 || req.GetCompactionProtectionSeconds() > maxProtection {
		return &datapb.CreateAllSnapshotsResponse{Status: merr.Status(merr.WrapErrParameterInvalidMsg("compaction_protection_seconds must be between 0 and %d", maxProtection))}, nil
	}
	if s.batchSnapshotManager == nil || s.snapshotMeta == nil {
		return &datapb.CreateAllSnapshotsResponse{Status: merr.Status(merr.WrapErrServiceNotReady(paramtable.GetRole(), paramtable.GetNodeID(), "batch snapshot manager is not initialized"))}, nil
	}
	bc, err := broadcast.StartBroadcastWithResourceKeys(ctx, message.NewExclusiveClusterResourceKey())
	if err != nil {
		log.Warn(ctx, "failed to start broadcast for create all snapshots", mlog.Err(err))
		return &datapb.CreateAllSnapshotsResponse{Status: merr.Status(err)}, nil
	}
	defer bc.Close()
	role, replicating, repErr := ddl.GetReplicationRole(ctx)
	if repErr != nil {
		log.Warn(ctx, "failed to determine replication role for create all snapshots", mlog.Err(repErr))
		return &datapb.CreateAllSnapshotsResponse{Status: merr.Status(repErr)}, nil
	}
	if role == replicateutil.RoleSecondary {
		return &datapb.CreateAllSnapshotsResponse{Status: merr.Status(broadcast.ErrNotPrimary)}, nil
	}
	if replicating && !paramtable.Get().CommonCfg.UseLoonFFI.GetAsBool() {
		return &datapb.CreateAllSnapshotsResponse{Status: merr.Status(merr.WrapErrOperationNotSupportedMsg("replicated snapshots require StorageV3"))}, nil
	}
	name := req.GetName()
	if existing := s.batchSnapshotManager.GetActiveJobByName(name); existing != nil {
		return &datapb.CreateAllSnapshotsResponse{
			Status: merr.Status(merr.WrapErrParameterInvalidMsg("batch snapshot job %d for snapshot name %s already exists", existing.GetJobId(), name)),
			JobId:  existing.GetJobId(),
		}, nil
	}
	if s.snapshotMeta.HasSnapshotName(name) {
		return &datapb.CreateAllSnapshotsResponse{
			Status: merr.Status(merr.WrapErrParameterInvalidMsg("snapshot name %s already exists", name)),
		}, nil
	}
	if s.batchSnapshotManager.ActiveCount() > 0 {
		return &datapb.CreateAllSnapshotsResponse{Status: merr.Status(merr.Wrap(merr.ErrServiceResourceInsufficient, "batch snapshot job limit reached"))}, nil
	}
	id, err := s.allocator.AllocID(ctx)
	if err != nil {
		return &datapb.CreateAllSnapshotsResponse{Status: merr.Status(err)}, nil
	}
	source := s.meta.MetaStore.CollectionSource()
	unlockRestores := source.FreezeRestorePublications()
	if replicating {
		// Creation and destruction are ordered by the cluster key. Only
		// asynchronous restore publication differs between the two clusters.
		total, excluded := source.CreatedCollectionCount(), source.UnpublishedRestoreIDs()
		unlockRestores()
		if len(excluded) > maxBatchRestoreExclusions {
			return &datapb.CreateAllSnapshotsResponse{Status: merr.Status(merr.Wrap(merr.ErrServiceResourceInsufficient, "too many unpublished restore targets for a batch snapshot"))}, nil
		}
		slices.Sort(excluded)
		barrierTs, err := s.allocator.AllocTimestamp(ctx)
		if err != nil {
			return &datapb.CreateAllSnapshotsResponse{Status: merr.Status(err)}, nil
		}
		deadline := time.Now().Add(paramtable.Get().DataCoordCfg.SnapshotBatchCreateJobTimeout.GetAsDuration(time.Second))
		msg := message.NewCreateAllSnapshotsMessageBuilderV2().WithBarrierTimeTick(barrierTs).
			WithHeader(&message.CreateAllSnapshotsMessageHeader{JobId: id}).
			WithBody(&message.CreateAllSnapshotsMessageBody{
				Name: name, Description: req.GetDescription(), CompactionProtectionSeconds: req.GetCompactionProtectionSeconds(),
				TotalCollections: int64(total), ExcludedRestoreIds: excluded, DeadlineTime: uint64(deadline.UnixMilli()),
			}).WithClusterLevelBroadcast(channel.GetClusterChannels(), message.OptBuildBroadcastAckBarrier()).MustBuildBroadcast()
		_, err = bc.Broadcast(ctx, msg)
		if broadcaster.IsBroadcastTaskNotCreated(err) {
			id = 0
		}
		return &datapb.CreateAllSnapshotsResponse{Status: merr.Status(err), JobId: id}, nil
	}
	defer unlockRestores()
	if source.CreatedCollectionCount() == 0 {
		now := uint64(time.Now().UnixMilli())
		err = s.batchSnapshotManager.SubmitJob(ctx, &datapb.BatchSnapshotJob{
			JobId:                       id,
			SnapshotName:                name,
			Description:                 req.GetDescription(),
			CompactionProtectionSeconds: req.GetCompactionProtectionSeconds(),
			State:                       datapb.BatchSnapshotJobState_BatchSnapshotJobCompleted,
			Progress:                    100,
			StartTime:                   now,
			EndTime:                     now,
		})
	} else {
		barrierTs, tsErr := s.allocator.AllocTimestamp(ctx)
		if tsErr != nil {
			return &datapb.CreateAllSnapshotsResponse{Status: merr.Status(tsErr)}, nil
		}
		now := time.Now()
		preLease := min(snapshot.PreBroadcastLeaseTimeout, paramtable.Get().DataCoordCfg.SnapshotBatchCreateJobTimeout.GetAsDuration(time.Second))
		preJob := &datapb.BatchSnapshotJob{
			JobId:                       id,
			SnapshotName:                name,
			Description:                 req.GetDescription(),
			CompactionProtectionSeconds: req.GetCompactionProtectionSeconds(),
			State:                       datapb.BatchSnapshotJobState_BatchSnapshotJobPending,
			StartTime:                   uint64(now.UnixMilli()),
			DeadlineTime:                uint64(now.Add(preLease).UnixMilli()),
		}
		// Install a durable pre-broadcast Pending barrier before any PChannel writes
		// its fence so a fast PChannel cannot compact post-fence data into a pre-fence
		// segment while a slower PChannel is still acknowledging the broadcast.
		unlock := s.meta.LockBatchSnapshotHandoff()
		reserveErr := s.batchSnapshotManager.ReservePreBroadcastJob(ctx, preJob)
		unlock()
		if reserveErr != nil {
			return &datapb.CreateAllSnapshotsResponse{Status: merr.Status(reserveErr)}, nil
		}
		// FastAck lets the callback persist the fences before releasing
		// ExclusiveCluster. The worker waits for WAL checkpoints asynchronously.
		msg := message.NewCreateAllSnapshotsMessageBuilderV2().WithUnreplicable().WithBarrierTimeTick(barrierTs).WithHeader(&message.CreateAllSnapshotsMessageHeader{
			JobId: id,
		}).WithBody(&message.CreateAllSnapshotsMessageBody{}).WithClusterLevelBroadcast(channel.GetClusterChannels(), message.OptBuildBroadcastAckMode(message.BroadcastAckModeNone)).MustBuildBroadcast()
		_, err = bc.Broadcast(ctx, msg)
		if err != nil {
			if broadcaster.IsBroadcastTaskNotCreated(err) {
				failCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				failErr := s.batchSnapshotManager.FailPreBroadcastJob(failCtx, id, uint64(time.Now().UnixMilli()), "batch snapshot WAL broadcast task not created")
				cancel()
				if failErr != nil {
					log.Warn(ctx, "failed to release pre-broadcast batch snapshot job after non-created broadcast",
						mlog.FieldJobID(id), mlog.Err(failErr))
				}
				return &datapb.CreateAllSnapshotsResponse{
					Status: merr.Status(merr.Wrapf(err, "broadcast create all snapshots job %d", id)),
				}, nil
			}
			return &datapb.CreateAllSnapshotsResponse{
				Status: merr.Status(merr.Wrapf(err, "broadcast create all snapshots job %d", id)),
				JobId:  id,
			}, nil
		}
	}
	if err != nil {
		return &datapb.CreateAllSnapshotsResponse{Status: merr.Status(err)}, nil
	}
	return &datapb.CreateAllSnapshotsResponse{Status: merr.Success(), JobId: id}, nil
}

func (s *Server) GetCreateAllSnapshotsState(ctx context.Context, req *datapb.GetCreateAllSnapshotsStateRequest) (*datapb.GetCreateAllSnapshotsStateResponse, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return &datapb.GetCreateAllSnapshotsStateResponse{Status: merr.Status(err)}, nil
	}
	if s.batchSnapshotManager == nil {
		return &datapb.GetCreateAllSnapshotsStateResponse{Status: merr.Status(merr.WrapErrServiceNotReady(paramtable.GetRole(), paramtable.GetNodeID(), "batch snapshot manager is not initialized"))}, nil
	}
	job := s.batchSnapshotManager.GetJob(req.GetJobId())
	if job == nil {
		return &datapb.GetCreateAllSnapshotsStateResponse{Status: merr.Status(merr.WrapErrParameterInvalidMsg("batch snapshot job %d not found", req.GetJobId()))}, nil
	}
	end := job.EndTime
	if end == 0 {
		end = uint64(time.Now().UnixMilli())
	}
	return &datapb.GetCreateAllSnapshotsStateResponse{Status: merr.Success(), Info: &datapb.BatchSnapshotJobInfo{
		JobId:                job.JobId,
		SnapshotName:         job.SnapshotName,
		State:                job.State,
		Progress:             job.Progress,
		Reason:               job.Reason,
		StartTime:            job.StartTime,
		TimeCost:             max(end, job.StartTime) - job.StartTime,
		TotalCollections:     job.TotalCollections,
		SucceededCollections: job.SucceededCollections,
		SkippedCollections:   job.SkippedCollections,
		FailedCollections:    job.FailedCollections,
	}}, nil
}
