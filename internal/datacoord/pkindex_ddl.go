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
	"github.com/milvus-io/milvus/internal/datacoord/bulkimport"
	"github.com/milvus-io/milvus/internal/datacoord/copysegment"
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/util/indexparamcheck"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// pkIndexStreamingNodeVersions is the session version range of the streaming
// nodes that handle a primary key index CreateIndex on a data vchannel. It is
// a variable so that tests can change it.
//
// The range rejects 2.x streaming nodes only. When the first release that
// includes the primary key index gets a version, the lower bound must go up to
// that version. Until then, a 3.0 streaming node without the feature is in the
// range: if it holds one of the collection's vchannels at CreateIndex time, it
// acks without a result, index.PKIndexStateOf marks the index Failed, and the
// index inspector drops it; it does not prevent a Finished index from later
// migrating onto such an older 3.0 node.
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
	if coll.ShardModulus > 0 {
		return merr.WrapErrParameterInvalidMsg("%s index is not supported on collection %d after shard split",
			common.KVIndexType, req.GetCollectionID())
	}
	return nil
}

// checkPKIndexCreatePreconditions checks the dynamic preconditions for creating
// a new KV index: the switch, TTL mutual exclusion, the streaming node versions,
// and the precheck that the collection is empty. It runs AFTER PlanCreateIndex
// under the collection lock of the broadcast, so an idempotent retry for an
// already existing KV index succeeds even on a populated collection. Writes
// still can race: each streaming node decides again at the position of the
// CreateIndex.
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
	activeSplit, err := s.meta.ActiveShardSplit(ctx, req.GetCollectionID())
	if err != nil {
		return err
	}
	if activeSplit != nil {
		return merr.WrapErrParameterInvalidMsg("%s index is not supported on collection %d while shard split is active",
			common.KVIndexType, req.GetCollectionID())
	}
	if err := s.checkPKIndexStreamingNodeVersions(ctx); err != nil {
		return err
	}
	return s.checkPKIndexCollectionEmpty(ctx, req.GetCollectionID())
}

// checkPKIndexStreamingNodeVersions rejects the create while a streaming node
// is older than pkIndexStreamingNodeVersions, for example in a rolling
// upgrade. An old node would ack the CreateIndex without a decision.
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

// checkPKIndexCollectionEmpty is the precheck that the collection is empty.
// It counts every segment that is not dropped, also a growing or an
// importing segment, and does not look at row counts: a collection whose rows
// were all deleted is not empty, as for the write history of a vchannel. A
// truncate drops the segments, so the collection is empty again after it.
// It also rejects the create while a snapshot restore copies segments into
// the collection: the copy adds rows without a write of the WAL.
func (s *Server) checkPKIndexCollectionEmpty(ctx context.Context, collectionID int64) error {
	segments := s.meta.SelectSegments(ctx, meta.WithCollection(collectionID), meta.SegmentFilterFunc(func(segment *meta.SegmentInfo) bool {
		return segment.GetState() != commonpb.SegmentState_Dropped
	}))
	if len(segments) > 0 {
		return merr.WrapErrParameterInvalidMsg("%s index can only be created on an empty collection, collection %d is not empty (%d segments)",
			common.KVIndexType, collectionID, len(segments))
	}
	if s.copySegmentMeta != nil {
		running := s.copySegmentMeta.CountJobBy(ctx, copysegment.WithCopyJobCollectionID(collectionID),
			copysegment.WithoutCopyJobStates(datapb.CopySegmentJobState_CopySegmentJobCompleted, datapb.CopySegmentJobState_CopySegmentJobFailed))
		if running > 0 {
			return merr.WrapErrParameterInvalidMsg("%s index can only be created on an empty collection, a snapshot restore into collection %d is running",
				common.KVIndexType, collectionID)
		}
	}
	if s.importMeta != nil {
		unfinished := s.importMeta.CountJobBy(ctx, bulkimport.WithCollectionID(collectionID),
			bulkimport.WithoutJobStates(internalpb.ImportJobState_Completed, internalpb.ImportJobState_Failed))
		if unfinished > 0 {
			return merr.WrapErrParameterInvalidMsg("%s index can only be created on an empty collection, collection %d has %d unfinished import jobs",
				common.KVIndexType, collectionID, unfinished)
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

// pkIndexCreateResult returns the error of the create RPC of the primary key
// index indexID, after the broadcast returns. It evaluates the broadcast ack
// results directly using the same PKIndexStateOf rule as the callback so a fast
// compensating DropIndex + physical index GC removal cannot hide a Failed state.
// When AppendResults are absent (e.g. legacy test stubs), it falls back to meta
// lookup and treats a missing index as an error rather than success.
func (s *Server) pkIndexCreateResult(collectionID, indexID int64, broadcastRes *types.BroadcastAppendResult) error {
	if broadcastRes != nil && len(broadcastRes.AppendResults) > 0 {
		results := make(map[string]*message.AppendResult, len(broadcastRes.AppendResults))
		for vchannel, res := range broadcastRes.AppendResults {
			if res == nil {
				results[vchannel] = nil
				continue
			}
			results[vchannel] = &message.AppendResult{
				MessageID:              res.MessageID,
				LastConfirmedMessageID: res.LastConfirmedMessageID,
				TimeTick:               res.TimeTick,
				Extra:                  res.Extra,
			}
		}
		if state, reason := index.PKIndexStateOf(results); state == commonpb.IndexState_Failed {
			return merr.WrapErrParameterInvalidMsg("%s", reason)
		}
		return nil
	}
	indexes := s.indexMeta.GetIndexesByID(collectionID, []int64{indexID})
	for _, idx := range indexes {
		if idx.IndexID == indexID {
			if idx.State == commonpb.IndexState_Failed {
				return merr.WrapErrParameterInvalidMsg("%s", idx.FailReason)
			}
			return nil
		}
	}
	return merr.WrapErrParameterInvalidMsg("primary key index %d of collection %d was not created", indexID, collectionID)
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
// CreateIndex failed. It re-reads the index under the collection lock and
// does nothing when the index is deleted or not Failed, so a repeated call is
// safe. A collection that is gone needs no drop: the drop of the collection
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
