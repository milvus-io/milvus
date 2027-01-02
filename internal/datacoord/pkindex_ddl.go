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

	"github.com/blang/semver/v4"
	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/bulkimport"
	"github.com/milvus-io/milvus/internal/datacoord/copysegment"
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/pkindex/uniquejob"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/util/indexparamcheck"
	qvresource "github.com/milvus-io/milvus/internal/views/coord/resource"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// pkIndexStreamingNodeVersions is the session version range of the streaming
// nodes that support primary key index backfill and activation messages. It is
// a variable so that tests can change it.
//
// The range rejects 2.x streaming nodes. When a release version boundary is
// finalized for backfill-capable streaming nodes, raise this lower bound.
var pkIndexStreamingNodeVersions = semver.MustParseRange(">=3.0.0-beta")

// checkPKIndexCreateRequest validates the static schema and param properties of a
// KV create request before planning so invalid requests cannot
// match an existing index.
func (s *Server) checkPKIndexCreateRequest(coll *meta.CollectionInfo, req *indexpb.CreateIndexRequest) error {
	schema := coll.Schema
	field := typeutil.GetField(schema, req.GetFieldID())
	checker, err := indexparamcheck.GetIndexCheckerMgrInstance().GetChecker(common.KVIndexType)
	if err != nil {
		return err
	}
	if err := checker.CheckValidDataType(indexparamcheck.IndexKV, field); err != nil {
		return err
	}
	if err := checker.CheckTrain(field.GetDataType(), field.GetElementType(), funcutil.KeyValuePair2Map(req.GetIndexParams())); err != nil {
		return err
	}
	// An external collection gets its rows from a refresh job, not from the
	// writes of the WAL, so its index would miss them.
	if typeutil.IsExternalCollection(schema) {
		return merr.WrapErrParameterInvalidMsg("%s index is not supported on the external collection %d",
			common.KVIndexType, req.GetCollectionID())
	}
	return nil
}

// checkPKIndexCreatePreconditions checks the dynamic preconditions for creating
// a new KV index via online backfill: feature switch, TTL mutual exclusion,
// streaming node versions, active PKUniqueJob / DDL mutex guards (Import,
// CopySegment, CreateSnapshot, ShardSplit), and StorageV3-only segment admission.
// It runs AFTER PlanCreateIndex under the collection broadcast lock so
// idempotent retries for an already existing KV index succeed immediately.
func (s *Server) checkPKIndexCreatePreconditions(ctx context.Context, coll *meta.CollectionInfo, req *indexpb.CreateIndexRequest) error {
	if !paramtable.Get().StreamingCfg.PKIndexEnabled.GetAsBool() {
		return merr.WrapErrParameterInvalidMsg("%s index is disabled, set %s to true to enable it",
			common.KVIndexType, paramtable.Get().StreamingCfg.PKIndexEnabled.Key)
	}
	if coll != nil {
		props := coll.Properties
		if len(props) == 0 && coll.Schema != nil {
			props = coll.Schema.GetProperties()
		}
		if common.IsCollectionTTLEnabled(props) {
			return merr.WrapErrParameterInvalidMsg("%s index is not supported on a collection with TTL enabled",
				common.KVIndexType)
		}
	}
	if err := s.checkPKIndexStreamingNodeVersions(ctx); err != nil {
		return err
	}
	collID := req.GetCollectionID()
	if jobID, active := s.HasActivePKUniqueJob(collID); active {
		return merr.WrapErrServiceNotReadyMsg("collection %d already has an active primary key unique job %d", collID, jobID)
	}
	if err := s.checkPKIndexBackfillDDLMutex(ctx, collID); err != nil {
		return err
	}
	return s.checkPKIndexStorageV3Only(ctx, collID)
}

// checkPKIndexPendingPreconditions re-verifies DDL mutex and StorageV3-only
// preconditions while a backfill job is PENDING (before broadcasting
// PreparePKIndexBackfill).
func (s *Server) checkPKIndexPendingPreconditions(ctx context.Context, collectionID int64) error {
	if err := s.checkPKIndexBackfillDDLMutex(ctx, collectionID); err != nil {
		return err
	}
	return s.checkPKIndexStorageV3Only(ctx, collectionID)
}

func (s *Server) checkPKIndexBackfillDDLMutex(ctx context.Context, collectionID int64) error {
	if s.copySegmentMeta != nil {
		running := s.copySegmentMeta.CountJobBy(ctx, copysegment.WithCopyJobCollectionID(collectionID),
			copysegment.WithoutCopyJobStates(datapb.CopySegmentJobState_CopySegmentJobCompleted, datapb.CopySegmentJobState_CopySegmentJobFailed))
		if running > 0 {
			return merr.WrapErrServiceNotReadyMsg("%s index backfill cannot run while snapshot restore into collection %d is running",
				common.KVIndexType, collectionID)
		}
	}
	if s.importMeta != nil {
		unfinished := s.importMeta.CountJobBy(ctx, bulkimport.WithCollectionID(collectionID),
			bulkimport.WithoutJobStates(internalpb.ImportJobState_Completed, internalpb.ImportJobState_Failed))
		if unfinished > 0 {
			return merr.WrapErrServiceNotReadyMsg("%s index backfill cannot run while collection %d has %d unfinished import jobs",
				common.KVIndexType, collectionID, unfinished)
		}
	}
	if broadcast.HasPendingBroadcast(collectionID, message.MessageTypeCreateSnapshot) {
		return merr.WrapErrServiceNotReadyMsg("%s index backfill cannot run while collection %d has a pending snapshot creation",
			common.KVIndexType, collectionID)
	}
	return s.checkNoActiveShardSplit(ctx, collectionID)
}

// checkNoActiveShardSplit queries RootCoord's DescribeCollectionInternal (since
// metacache.CollectionInfo does not carry ShardInfos) and rejects backfill
// admission while any shard is ShardSplitting or ShardCreating.
func (s *Server) checkNoActiveShardSplit(ctx context.Context, collectionID int64) error {
	if s.mixCoord == nil {
		return nil
	}
	resp, err := s.mixCoord.DescribeCollectionInternal(ctx, &milvuspb.DescribeCollectionRequest{
		Base: commonpbutil.NewMsgBase(
			commonpbutil.WithMsgType(commonpb.MsgType_DescribeCollection),
			commonpbutil.WithSourceID(paramtable.GetNodeID()),
		),
		CollectionID: collectionID,
	})
	if err := merr.CheckRPCCall(resp, err); err != nil {
		if errors.Is(err, merr.ErrCollectionNotFound) {
			return err
		}
		return merr.WrapErrServiceUnavailableErr(err, "describe collection %d for shard split check", collectionID)
	}
	for _, shard := range resp.GetShardInfos() {
		switch shard.GetState() {
		case schemapb.ShardState_ShardSplitting, schemapb.ShardState_ShardCreating:
			return merr.WrapErrServiceNotReadyMsg("collection %d has an active shard split on vchannel %s (state=%s)",
				collectionID, shard.GetVchannelName(), shard.GetState().String())
		}
	}
	return nil
}

// checkPKIndexStorageV3Only enforces Milvus 3.1 StorageV3-only backfill
// admission, rejecting legacy V1/V2 segments with ErrOperationNotSupported.
func (s *Server) checkPKIndexStorageV3Only(ctx context.Context, collectionID int64) error {
	if !paramtable.Get().CommonCfg.UseLoonFFI.GetAsBool() {
		return merr.WrapErrOperationNotSupportedMsg("primary key index backfill requires StorageV3 (common.storage.useLoonFFI=true)")
	}
	if s.meta == nil {
		return nil
	}
	segments := s.meta.SelectSegments(ctx, meta.WithCollection(collectionID), meta.SegmentFilterFunc(func(segment *meta.SegmentInfo) bool {
		return segment.GetState() != commonpb.SegmentState_Dropped &&
			segment.GetLevel() != datapb.SegmentLevel_L0 &&
			!segment.GetIsFake()
	}))
	for _, seg := range segments {
		if seg.GetStorageVersion() != storage.StorageV3 {
			return merr.WrapErrOperationNotSupportedMsg(
				"primary key index backfill requires StorageV3 segments; segment %d uses storage version %d",
				seg.GetID(), seg.GetStorageVersion())
		}
		if meta.IsFlushState(seg.GetState()) && seg.GetManifestPath() == "" {
			return merr.WrapErrOperationNotSupportedMsg(
				"primary key index backfill requires StorageV3 manifest_path on flushed segment %d",
				seg.GetID())
		}
	}
	return nil
}

// checkPKIndexStreamingNodeVersions rejects the create while a streaming node
// is older than pkIndexStreamingNodeVersions, for example in a rolling
// upgrade. An old node would ack without backfill support.
func (s *Server) checkPKIndexStreamingNodeVersions(ctx context.Context) error {
	if s.session == nil {
		return merr.WrapErrServiceNotReadyMsg("the session of datacoord is not ready")
	}
	all, _, err := s.session.GetSessions(ctx, typeutil.StreamingNodeRole)
	if err != nil {
		return merr.WrapErrServiceUnavailableErr(err, "list the streaming node sessions")
	}
	supported, _, err := s.session.GetSessionsWithVersionRange(typeutil.StreamingNodeRole, pkIndexStreamingNodeVersions)
	if err != nil {
		return merr.WrapErrServiceUnavailableErr(err, "list the streaming node sessions")
	}
	for key, session := range all {
		if _, ok := supported[key]; !ok {
			return merr.WrapErrServiceNotReadyMsg("%s index needs every streaming node to support it, streaming node %d has version %s (a rolling upgrade may still be in progress)",
				common.KVIndexType, session.ServerID, session.Version.String())
		}
	}
	return nil
}

// notifyPKIndexFailed asks the compensation of the index inspector to drop
// the failed primary key indexes of a collection. It does not block.
func (s *Server) notifyPKIndexFailed(ctx context.Context, collectionID, indexID int64) {
	mlog.Warn(ctx, "primary key index creation failed, it is dropped soon",
		mlog.FieldCollectionID(collectionID), mlog.FieldIndexID(indexID))
	select {
	case s.pkIndexCompensateCh <- collectionID:
	default:
	}
}

// markPKIndexFailed marks a still-InProgress primary key index Failed before
// IndexInspector triggers dropFailedPKIndex compensation. If ActivatePKIndex's
// callback already updated the state or the index is already deleted, this is a
// no-op.
func (s *Server) markPKIndexFailed(ctx context.Context, collectionID, indexID int64, reason string) error {
	if s.indexMeta == nil {
		return nil
	}
	idxs := s.indexMeta.GetIndexesByID(collectionID, []int64{indexID})
	if len(idxs) == 0 || idxs[0].IsDeleted || idxs[0].State != commonpb.IndexState_InProgress {
		return nil
	}
	updated := *idxs[0]
	updated.State = commonpb.IndexState_Failed
	updated.FailReason = reason
	if err := s.indexMeta.AlterIndex(ctx, &updated); err != nil {
		return err
	}
	return qvresource.PublishIndexes(ctx, collectionID)
}

type serverBackfillBroadcaster struct {
	s *Server
}

var _ uniquejob.BackfillBroadcaster = serverBackfillBroadcaster{}

func (b serverBackfillBroadcaster) BroadcastPreparePKIndexBackfill(ctx context.Context, collectionID, fieldID, indexID, jobID int64) error {
	broadcaster, err := b.s.ddl.StartBroadcastWithCollectionID(ctx, collectionID)
	if err != nil {
		return err
	}
	defer broadcaster.Close()

	coll, err := b.s.meta.GetCollectionOrNotFound(collectionID)
	if err != nil {
		return err
	}
	msg := message.NewPreparePKIndexBackfillMessageBuilderV2().
		WithHeader(&message.PreparePKIndexBackfillMessageHeader{
			DbId:         coll.DatabaseID,
			CollectionId: collectionID,
			FieldId:      fieldID,
			IndexId:      indexID,
			JobId:        jobID,
		}).
		WithBody(&message.PreparePKIndexBackfillMessageBody{}).
		WithBroadcast(coll.VChannelNames, message.OptBuildBroadcastAckBarrier()).
		MustBuildBroadcast()
	_, err = broadcaster.Broadcast(ctx, msg)
	return err
}

func (b serverBackfillBroadcaster) BroadcastActivatePKIndex(ctx context.Context, collectionID, fieldID, indexID, jobID int64) error {
	broadcaster, err := b.s.ddl.StartBroadcastWithCollectionID(ctx, collectionID)
	if err != nil {
		return err
	}
	defer broadcaster.Close()

	coll, err := b.s.meta.GetCollectionOrNotFound(collectionID)
	if err != nil {
		return err
	}
	msg := message.NewActivatePKIndexMessageBuilderV2().
		WithHeader(&message.ActivatePKIndexMessageHeader{
			DbId:         coll.DatabaseID,
			CollectionId: collectionID,
			FieldId:      fieldID,
			IndexId:      indexID,
			JobId:        jobID,
		}).
		WithBody(&message.ActivatePKIndexMessageBody{}).
		WithBroadcast(coll.VChannelNames, message.OptBuildBroadcastAckSyncUp()).
		MustBuildBroadcast()
	_, err = broadcaster.Broadcast(ctx, msg)
	return err
}

// buildDropIndexMessage builds the DropIndex of indexIDs of a collection.
// When indexIDs hold the primary key index, the header carries its type and
// the message goes to every vchannel, so that each streaming node closes
// its Index at the position of the drop. Otherwise it goes to the control
// channel only.
func (s *Server) buildDropIndexMessage(ctx context.Context, collectionID int64, indexIDs []int64, hasPKIndex bool) (message.BroadcastMutableMessage, error) {
	header := &message.DropIndexMessageHeader{CollectionId: collectionID, IndexIds: indexIDs}
	builder := message.NewDropIndexMessageBuilderV2().WithBody(&message.DropIndexMessageBody{})
	if !hasPKIndex {
		return builder.WithHeader(header).WithControlChannelBroadcast().MustBuildBroadcast(), nil
	}
	coll, err := s.meta.GetCollectionOrNotFound(collectionID)
	if err != nil {
		return nil, err
	}
	header.IndexType = common.KVIndexType
	return builder.WithHeader(header).WithBroadcast(coll.VChannelNames).MustBuildBroadcast(), nil
}

// dropFailedPKIndex broadcasts the DropIndex of a primary key index whose
// CreateIndex/backfill failed. It re-reads the index under the collection lock
// and does nothing when the index is deleted or not Failed, so a repeated call
// is safe. A collection that is gone needs no drop: the drop of the collection
// marks its indexes deleted. It returns index.ErrNotPrimaryCluster on a secondary.
func (s *Server) dropFailedPKIndex(ctx context.Context, idx *model.Index) error {
	role, _, err := ddl.GetReplicationRole(ctx)
	if err != nil {
		return err
	}
	if role != replicateutil.RolePrimary {
		return index.ErrNotPrimaryCluster
	}
	broadcaster, err := s.ddl.StartBroadcastWithCollectionID(ctx, idx.CollectionID)
	if err != nil {
		if errors.Is(err, merr.ErrCollectionNotFound) {
			return nil
		}
		return err
	}
	defer broadcaster.Close()

	var cur *model.Index
	for _, existing := range s.indexMeta.GetIndexesForCollection(idx.CollectionID, "") {
		if existing.IndexID == idx.IndexID {
			cur = existing
		}
	}
	if cur == nil || cur.State != commonpb.IndexState_Failed {
		return nil
	}
	msg, err := s.buildDropIndexMessage(ctx, idx.CollectionID, []int64{idx.IndexID}, true)
	if err != nil {
		if errors.Is(err, merr.ErrCollectionNotFound) {
			return nil
		}
		return err
	}
	if _, err := broadcaster.Broadcast(ctx, msg); err != nil {
		return err
	}
	mlog.Info(ctx, "failed primary key index dropped",
		mlog.FieldCollectionID(idx.CollectionID), mlog.FieldIndexID(idx.IndexID), mlog.String("failReason", cur.FailReason))
	return nil
}
