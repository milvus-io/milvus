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

package ddl

import (
	"context"
	"fmt"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/bulkimport"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/balance"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	streamingutil "github.com/milvus-io/milvus/internal/util/streamingutil/util"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// importV1AckCallback handles the ack callback for import messages.
func (c *Callbacks) ImportV1AckCallback(ctx context.Context, result message.BroadcastResultImportMessageV1) error {
	// Call createImportJobFromAck directly instead of ImportV2
	// ImportV2 is only for proxy broadcast, not for ack callback
	importResp, err := c.CreateImportJobFromAck(ctx, result)

	err = merr.CheckRPCCall(importResp, err)
	if errors.Is(err, merr.ErrCollectionNotFound) {
		mlog.Warn(ctx, "import job creation failed because of collection not found, skip it",
			mlog.Strings("channels", lo.Keys(result.Results)),
			mlog.String("job_id", importResp.GetJobID()), mlog.Err(err))
		return nil
	}
	return err
}

// Snapshot WAL bodies contain one empty file and coordinator-owned reference
// options. Reconstruct only the Pending marker, without source I/O or a second
// positional array. ACK validates the complete reference before persisting it.
func ImportFilesFromMessage(msgFiles []*msgpb.ImportFile, options importutilv2.Options) []*internalpb.ImportFile {
	files := lo.Map(msgFiles, func(file *msgpb.ImportFile, _ int) *internalpb.ImportFile {
		// ID ranges arrive separately via UpdateImport after preimport. Ignore
		// the legacy range on ImportMsg, as required by secondary-first upgrades.
		return &internalpb.ImportFile{Id: file.GetId(), Paths: file.GetPaths()}
	})
	if importutilv2.IsSnapshotSource(options) && len(files) == 1 && len(files[0].GetPaths()) == 0 {
		files[0].SnapshotSource = &internalpb.SnapshotImportSource{Version: importutilv2.SnapshotPreparationVersion}
	}
	return files
}

// ValidateImportRequest validates the import request before broadcasting.
// This includes all validation logic previously done in CheckCallback and Proxy.
//
// All of this runs before the broadcaster's idempotency lookup, which cannot happen
// until the resource keys are held inside Broadcast. A retry therefore has to pass
// these checks again before it can resolve to its original jobID, and not all of them
// are a pure function of the request: ValidateMaxImportJobExceed counts in-flight jobs,
// ValidateBinlogImportRequest lists the backup files in object storage, and
// ValidateImportReplication reads the replication topology. A retry sent while the job
// limit is saturated -- by the original request among others -- or after the backup
// files or the replication topology changed is rejected here rather than returning the
// original jobID. Retrying the same key once the limit frees up resolves normally;
// minting a fresh key instead is what would import the data twice.
func (c *Callbacks) ValidateImportRequest(ctx context.Context, files []*msgpb.ImportFile, options []*commonpb.KeyValuePair) error {
	// Must run before any option is read: checks read options as a repeated KV
	// (first match wins) while the broadcast body folds them into a map (last
	// value wins), so a duplicate key would validate under one value and
	// execute under another.
	if err := importutilv2.ValidateNoDuplicateKeys(options); err != nil {
		return err
	}

	if err := importutilv2.ValidateImportSourceOptions(options); err != nil {
		return err
	}
	// Validate timeout
	_, err := importutilv2.GetTimeoutTs(options)
	if err != nil {
		return err
	}

	// Keep ordinary imports out of Milvus's own storage directories.
	//
	// Deliberately NOT re-checked in createImportJobFromAck, unlike the L0 gate
	// there, because this check is root-relative. It denies paths under THIS
	// cluster's ChunkManager.RootPath(), and nothing ties a CDC pair's storage
	// roots together (ReplicateConfiguration carries connection params and
	// pchannels only). With the same root on both sides -- the default, and the
	// normal deployment -- the primary's check covers the secondary exactly;
	// only under differing roots does the same key mean something different on
	// each side. Recorded in the PR's Known limitations rather than guarded
	// here, since reaching it also requires enableInReplicatingCluster=true,
	// which defaults to false and refuses every import on a replicating cluster.
	if err := bulkimport.ValidateImportFilePaths(c.Meta.ChunkManager, files, options); err != nil {
		return err
	}

	// Validate binlog import files if it's a backup
	if importutilv2.IsBackup(options) && !importutilv2.IsSnapshotSource(options) {
		err = bulkimport.ValidateBinlogImportRequest(ctx, c.Meta.ChunkManager, files, options)
		if err != nil {
			return err
		}
	}

	// Validate max import job count
	err = bulkimport.ValidateMaxImportJobExceed(ctx, c.ImportMeta)
	if err != nil {
		return err
	}

	if err := c.ValidateImportReplication(ctx, options); err != nil {
		return err
	}

	return nil
}

func (c *Callbacks) ValidateImportReplication(ctx context.Context, options []*commonpb.KeyValuePair) error {
	balancer, err := balance.GetWithContext(ctx)
	if err != nil {
		return err
	}
	assignment, err := balancer.GetLatestChannelAssignment()
	if err != nil {
		return err
	}
	if assignment == nil {
		return nil
	}
	if !isReplicatingCluster(assignment.ReplicateConfiguration) {
		return nil
	}
	// External credentials and source lifetime have no supported CDC contract
	// yet. This is rechecked under the shared-cluster broadcast lock below.
	if importutilv2.HasSourceStorageOptions(options) {
		return merr.WrapErrOperationNotSupportedMsg("external source storage import is not supported on a replicating cluster")
	}

	if !paramtable.Get().DataCoordCfg.ImportInReplicatingCluster.GetAsBool() {
		return merr.WrapErrOperationNotSupportedMsg("import in replicating cluster is not supported yet")
	}
	if importutilv2.IsAutoCommit(options) {
		return merr.WrapErrOperationNotSupportedMsg("auto_commit=true import in replicating cluster is not supported")
	}
	return nil
}

// importJobForgotten reports whether a CommitImport for a job that importMeta
// does not hold can be acknowledged as already applied.
//
// A job is created before any CommitImport for it exists: by ImportV2 on the
// primary, or by the Import ack callback. So on a cluster that is not a CDC
// secondary, a missing job at commit time is a job that reached a terminal
// state and that importChecker.checkGC removed after the retention period. A
// WAL replay of that CommitImport (StreamingNode restart with an old channel
// checkpoint) has nothing left to commit, and waiting for the job to appear
// would block forever.
//
// A secondary can receive the replicated CommitImport before its own Import
// ack callback creates the job, so there the caller must keep waiting. An
// unknown role (balancer not ready) is reported as an error, so the caller
// retries instead of guessing.
func ImportJobForgotten(ctx context.Context, jobID int64) (bool, error) {
	role, _, err := GetReplicationRole(ctx)
	if err != nil {
		return false, merr.Wrap(err, "cannot tell whether the import job can still be created")
	}
	if role == replicateutil.RoleSecondary {
		return false, nil
	}
	mlog.Info(ctx, "CommitImport refers to a job that was completed and garbage collected, nothing to commit",
		mlog.FieldJobID(jobID))
	return true, nil
}

// jobIDFromDuplicatedBroadcast recovers the original import jobID from the broadcast
// message the broadcaster returned on an idempotency hit. The broadcaster does not
// know about import-specific structures, so the decode happens here.
//
// The request payload is deliberately NOT compared against the original: keeping the
// key unique per logical request is the client's contract, and enforcing it
// server-side would mean inventing an equality predicate over file lists whose false
// mismatches would reject legitimate retries -- pushing the caller to mint a new key
// and import the data twice, the very outcome this feature exists to prevent.
//
// The collectionID comparison is not such a predicate and is not a semantic guard: the
// idempotency key is scoped to this collection's ID, so a hit already means both
// broadcasts targeted it. It is checked as an invariant, to fail loudly on an encoding
// or scoping bug rather than hand back a jobID for another collection's import.
func jobIDFromDuplicatedBroadcast(ctx context.Context, msg message.BroadcastMutableMessage, collectionID int64) (int64, error) {
	importMsg, err := message.AsBroadcastImportMessageV1(msg)
	if err != nil {
		return 0, merr.Wrap(err, "malformed duplicated import broadcast message")
	}
	body, err := importMsg.Body(ctx)
	if err != nil {
		return 0, merr.Wrap(err, "malformed duplicated import broadcast message body")
	}
	if body.GetCollectionID() != collectionID {
		return 0, merr.WrapErrServiceInternalMsg(
			"idempotency scope resolved to an import into collection %d, not %d",
			body.GetCollectionID(), collectionID)
	}
	return body.GetJobID(), nil
}

// BroadcastImport broadcasts the import message to all vchannels.
// This method is called from the new ImportV2 flow where proxy calls DataCoord directly.
func (c *Callbacks) BroadcastImport(ctx context.Context,
	collectionID int64,
	partitionIDs []int64,
	files []*internalpb.ImportFile,
	options []*commonpb.KeyValuePair,
	jobID int64,
	vchannels []string,
	idempotencyKey string,
	version internalpb.ImportVersion,
) (duplicatedJobID int64, duplicated bool, err error) {
	if err := importutilv2.ValidateImportSourceRequest(options); err != nil {
		return 0, false, err
	}
	// Convert files to msgpb format for validation
	msgFiles := lo.Map(files, func(file *internalpb.ImportFile, _ int) *msgpb.ImportFile {
		return &msgpb.ImportFile{
			Id:    file.GetId(),
			Paths: file.GetPaths(),
		}
	})

	// Validate the request before broadcasting
	if err := c.ValidateImportRequest(ctx, msgFiles, options); err != nil {
		return 0, false, merr.Wrap(err, "failed to validate import request")
	}

	// No per-file ID range is frozen here: the two-phase flow allocates exact ranges
	// after preimport (Import V2 via PreImportTask, Import V3 via PreImportV3) and
	// ships them in the UpdateImport WAL message.
	// The lock keys use the database name from the collection view, which is
	// safer than extracting it from a schema that may be stale.
	broadcaster, err := c.StartBroadcastWithCollectionID(ctx, collectionID)
	if err != nil {
		return 0, false, merr.Wrap(err, "failed to start broadcast with collection id")
	}
	defer broadcaster.Close()

	// Re-check the replication state now that the broadcast holds the shared-cluster
	// resource key. AlterReplicateConfig takes the exclusive-cluster key, so it cannot
	// change the replication topology while this lock is held. The pre-lock check in
	// ValidateImportRequest can go stale before the lock is acquired: if CDC was
	// enabled in that window, an auto_commit / non-enableInReplicatingCluster import
	// would otherwise be broadcast into a replicating topology and diverge.
	if err := c.ValidateImportReplication(ctx, options); err != nil {
		return 0, false, merr.Wrap(err, "failed to re-validate import replication under broadcast lock")
	}
	if err := c.ValidateSnapshotPartitionTargets(ctx, collectionID, partitionIDs, options); err != nil {
		return 0, false, err
	}

	coll, err := c.Meta.GetCollectionOrNotFound(collectionID)
	if err != nil {
		return 0, false, err
	}
	if coll.Schema.GetName() == "" {
		return 0, false, merr.WrapErrServiceInternalMsg("collection %d has no canonical schema", collectionID)
	}
	// The schema is shared with the collection view; filter a copy.
	schema := proto.Clone(coll.Schema).(*schemapb.CollectionSchema)
	schema.Fields = lo.Filter(schema.GetFields(), func(field *schemapb.FieldSchema, _ int) bool {
		return !common.IsSystemField(field.GetFieldID())
	})
	var chunkManager storage.ChunkManager
	if c.Meta != nil {
		chunkManager = c.Meta.ChunkManager
	}
	files, options, err = bulkimport.PrepareSnapshotImportFiles(ctx, partitionIDs, chunkManager, schema, files, options)
	if err != nil {
		return 0, false, merr.Wrap(err, "failed to capture snapshot import source")
	}
	if err := importutilv2.ValidateImportPlan(files, options, nil); err != nil {
		return 0, false, err
	}
	if ezk, _ := importutilv2.GetEZK(options); ezk != "" && !hookutil.IsClusterEncryptionEnabled() {
		return 0, false, merr.WrapErrOperationNotSupportedMsg("encrypted backup import requires cipher plugin to be enabled")
	}
	// Snapshot preparation is pinned by body options. Empty legacy paths make
	// old coordinators reject it instead of treating metadata as row data.
	msgFiles = lo.Map(files, func(file *internalpb.ImportFile, _ int) *msgpb.ImportFile {
		return &msgpb.ImportFile{
			Id:    file.GetId(),
			Paths: file.GetPaths(),
		}
	})
	msgOptions := funcutil.KeyValuePair2Map(options)
	// Build import message without deprecated MsgBase
	msg := message.NewImportMessageBuilderV1().
		WithHeader(&message.ImportMessageHeader{CommitByCoordinator: true}).
		WithBody(&msgpb.ImportMsg{
			Base: &commonpb.MsgBase{
				MsgType:   commonpb.MsgType_Import,
				Timestamp: 0,
			},
			DbName:         coll.DatabaseName,
			CollectionName: schema.GetName(),
			CollectionID:   collectionID,
			PartitionIDs:   partitionIDs,
			Options:        msgOptions,
			Files:          msgFiles,
			Schema:         schema,
			JobID:          jobID,
			Version:        int64(version),
		}).
		// Scoped to the collection by ID, so the same client key stays a distinct
		// operation against another collection, and a rename does not move the key off
		// the collection it was bound to: a retry naming the renamed collection still
		// resolves to its original job. A retry still naming the OLD collection never
		// reaches here -- the proxy resolves the name first -- so it fails rather than
		// importing twice. The broadcaster adds the message type; everything else about
		// the dedup identity is this scope.
		WithIdempotencyKey(message.NewCollectionScopedIdempotencyKey(collectionID, idempotencyKey)).
		WithBroadcast(vchannels).
		MustBuildBroadcast()
	if importutilv2.IsSnapshotSource(options) {
		if err := ValidateSnapshotImportMessageSize(msg); err != nil {
			return 0, false, err
		}
	}

	// Broadcast the message
	result, err := broadcaster.Broadcast(ctx, msg)
	if err != nil {
		return 0, false, err
	}
	if result.Duplicated == nil {
		return 0, false, nil
	}
	// The broadcaster resolved this idempotency key to an earlier broadcast, so no
	// new job was created; recover what that broadcast carried.
	originalJobID, err := jobIDFromDuplicatedBroadcast(ctx, result.Duplicated, collectionID)
	if err != nil {
		return 0, false, err
	}
	// Never log the raw key: it is client-controlled and may carry sensitive data.
	keyFingerprint := mlog.String("idempotencyKeyFingerprint", message.IdempotencyKeyFingerprint(idempotencyKey))

	mlog.Info(ctx, "import broadcast deduplicated by idempotency key",
		mlog.FieldCollectionID(collectionID),
		mlog.FieldJobID(originalJobID),
		keyFingerprint)
	return originalJobID, true, nil
}

// ValidateSnapshotPartitionTargets rechecks Proxy's name-to-ID resolution while holding the collection broadcast
// lock. A drop/recreate during snapshot I/O must not redirect already-bound
// files to another partition with the same name.
func (c *Callbacks) ValidateSnapshotPartitionTargets(ctx context.Context, collectionID int64,
	partitionIDs []int64, options importutilv2.Options,
) error {
	mapping, err := importutilv2.GetPartitionMapping(options)
	if err != nil || mapping == nil {
		return err
	}
	coll, err := c.Meta.GetCollectionOrNotFound(collectionID)
	if err != nil {
		return err
	}
	names := importutilv2.PartitionMappingTargets(mapping)
	if len(names) != len(partitionIDs) {
		return merr.WrapErrServiceInternalMsg("partition_mapping destination count changed")
	}
	for i, name := range names {
		if id, ok := coll.LivePartitionID(name); !ok || id != partitionIDs[i] {
			return merr.WrapErrServiceUnavailableMsg("target partition %s changed while preparing snapshot import; retry the request", name)
		}
	}
	return nil
}

func ValidateSnapshotImportMessageSize(msg message.BroadcastMutableMessage) error {
	// Count the complete encoded reference message, including schema/options
	// and header properties. The portable ceiling leaves headroom in the default
	// catalog/RPC envelopes. Also respect smaller configured WAL limits, using
	// the shared selector so mq.type=default is resolved exactly as at startup.
	limit := 512 * 1024
	switch streamingutil.MustSelectWALName() {
	case message.WALNamePulsar:
		limit = min(limit, Params.PulsarCfg.MaxMessageSize.GetAsInt()/2)
	case message.WALNameKafka:
		limit = min(limit, Params.KafkaCfg.ProducerMessageMaxBytes.GetAsInt()/2)
	}
	if msg.EstimateSize() > limit {
		return merr.WrapErrImportFailedMsg("encoded snapshot Import message exceeds admission limit %d bytes", limit)
	}
	return nil
}

func (c *Callbacks) RegisterImportCallbacks() {
	registry.RegisterImportV1AckCallback(c.ImportV1AckCallback)
	registry.RegisterCommitImportV2AckCallback(c.CommitImportV2AckCallback)
	registry.RegisterCommitImportV2AckOnceCallback(c.CommitImportV2AckOnceCallback)
	registry.RegisterRollbackImportV2AckCallback(c.RollbackImportV2AckCallback)
	registry.RegisterUpdateImportV2AckCallback(c.UpdateImportAckCallback)
}

// commitImportV2AckCallback handles the ack callback for the CommitImport WAL message.
// For coordinator-owned jobs it makes all segments visible (commit timestamp and is_importing=false)
// synchronously publishes their DataView before transitioning to Completed.
// QueryView readiness belongs to Load/Refresh. Committing durably protects
// retries from timeout/cleanup between these writes.
// Concurrency safety is guaranteed by the broadcaster framework's resource key lock
// (exclusive collection-level lock), so no CAS is needed here.
func (c *Callbacks) CommitImportV2AckCallback(ctx context.Context, result message.BroadcastResultCommitImportMessageV2) error {
	header := result.Message.Header()
	jobID := header.GetJobId()
	mlog.Info(ctx, "CommitImport broadcast ack received", mlog.FieldJobID(jobID))

	job := c.ImportMeta.GetJob(ctx, jobID)
	if job == nil {
		forgotten, err := ImportJobForgotten(ctx, jobID)
		if err != nil {
			return err
		}
		if forgotten {
			return nil
		}
		mlog.Info(ctx, "CommitImport: job not found, retry later", mlog.FieldJobID(jobID))
		return merr.WrapErrImportSysFailedMsg("job %d not found, waiting for import job creation", jobID)
	}
	switch job.GetState() {
	case internalpb.ImportJobState_Uncommitted:
		// Protect visibility updates from timeout/cleanup, including a crash
		// after segment persistence but before the final Completed write.
		if err := c.ImportMeta.UpdateJob(ctx, jobID, bulkimport.UpdateJobState(internalpb.ImportJobState_Committing)); err != nil {
			return err
		}
		if c.ImportMeta.GetJob(ctx, jobID).GetState() == internalpb.ImportJobState_Failed {
			// A concurrent timeout won before the commit phase was persisted.
			return nil
		}
	case internalpb.ImportJobState_Committing:
		// Retry the same callback after an interrupted commit.
	case internalpb.ImportJobState_Completed:
		if header.GetCommitByCoordinator() {
			// Also repair a replay of a job completed by the asynchronous producer.
			ref, err := c.publishImportDataView(ctx, job.GetCollectionID())
			if ref != nil {
				ref.Deref()
			}
			return err
		}
		if c.Meta != nil {
			c.Meta.RecomputeDataView(ctx, job.GetCollectionID())
		}
		mlog.Info(ctx, "CommitImport: job already completed, no-op",
			mlog.FieldJobID(jobID), mlog.String("state", job.GetState().String()))
		return nil
	case internalpb.ImportJobState_Failed:
		// Divergence signal: the source committed but this replica already failed, so
		// this replica will NOT make the data visible. Left as a no-op here; surfaced
		// at WARN for alerting.
		mlog.Warn(ctx, "CommitImport ack landed on a Failed import job; this replica will NOT commit while the source commits - potential primary/standby divergence",
			mlog.FieldJobID(jobID), mlog.String("reason", job.GetReason()))
		return nil
	default:
		// CommitImport may be replicated before the local import task reaches
		// Uncommitted. Returning an error keeps the broadcast task alive so the
		// callback can retry after the import task finishes writing local meta.
		mlog.Info(ctx, "CommitImport: job is not ready, retry later",
			mlog.FieldJobID(jobID), mlog.String("state", job.GetState().String()))
		return merr.WrapErrImportSysFailedMsg("job %d is in state %s, waiting for Uncommitted", jobID, job.GetState())
	}

	// Without staging, legacy callbacks only enter Committing and consumers
	// own channel visibility. Opted-in jobs finish here so the collection
	// resource key remains held through group publication; old SN RPCs safely
	// join the same groups.
	stagedCommit := Params.DataCoordCfg.SegmentChangeEnabled.GetAsBool()
	if c.Meta != nil && !stagedCommit {
		stagedCommit = len(c.Meta.ProducerChangeGroups(model.SegmentChangeSourceImportJob, jobID, ""))+len(c.Meta.ProducerChangeGroups(model.SegmentChangeSourceCDCReplicated, jobID, "")) > 0
	}
	if !result.Message.Header().GetCommitByCoordinator() && !stagedCommit {
		return nil
	}
	if stagedCommit && c.StageImportChange == nil {
		return merr.WrapErrServiceUnavailableMsg("import segment change publisher is unavailable")
	}

	source := model.SegmentChangeSourceImportJob
	if result.Message.ReplicateHeader() != nil && header.GetCommitByCoordinator() {
		source = model.SegmentChangeSourceCDCReplicated
	}
	// Older persisted tasks may already have shard ACKs from the fence-only
	// protocol. Reconcile their missing shard commits before reporting Completed.
	for channel, appendResult := range result.Results {
		if funcutil.IsControlChannel(channel) {
			continue
		}
		if committed, err := c.commitImportShard(ctx, jobID, channel, appendResult.TimeTick, result.Message.ReplicateHeader() != nil && header.GetCommitByCoordinator()); err != nil || !committed {
			return err
		}
	}

	// Keep the collection broadcast lock until the committed membership is
	// durable. A subsequent Load/Refresh must not observe a pre-import DataView
	// after GetImportProgress reports Completed. Do not wait for QueryView Up:
	// query-node availability is a Load/Refresh obligation, not import commit.
	collectionID := job.GetCollectionID()
	ref, err := c.publishImportDataView(ctx, collectionID)
	if err != nil {
		return err
	}
	if ref != nil {
		defer ref.Deref()
	}

	var loadDemandIDs []int64
	var recordLoadDemand func([]int64)
	if ref != nil && c.GetImportLoadDemandRecorder != nil && Params.QueryCoordCfg.AutoscalePrecheckEnabled.GetAsBool() {
		recordLoadDemand = c.GetImportLoadDemandRecorder(ctx, collectionID)
		if recordLoadDemand != nil {
			loadDemandIDs = c.publishedImportSegmentIDs(ctx, jobID, ref, stagedCommit, source)
		}
	}

	completeTime := time.Now().Format(time.RFC3339)
	if err := c.ImportMeta.UpdateJob(ctx, jobID,
		bulkimport.UpdateJobState(internalpb.ImportJobState_Completed),
		bulkimport.UpdateJobCompleteTime(completeTime),
	); err != nil {
		return err
	}
	totalDuration := job.GetTR().ElapseSpan()
	metrics.ImportJobLatency.WithLabelValues(metrics.TotalLabel, job.GetVersion().String()).Observe(float64(totalDuration.Milliseconds()))
	mlog.Info(ctx, "import job committed to Completed",
		mlog.FieldJobID(jobID),
		mlog.Duration("jobTimeCost/total", totalDuration))
	if len(loadDemandIDs) > 0 {
		recordLoadDemand(loadDemandIDs)
	}
	return nil
}

// publishedImportSegmentIDs intersects the import outputs with the confirmed
// DataView. Task outputs cover segments made visible before staging was
// enabled on retry. Committed groups also cover replacements made during staging.
func (c *Callbacks) publishedImportSegmentIDs(ctx context.Context, jobID int64, ref dataview.DataViewRef, staged bool, source model.SegmentChangeSource) []int64 {
	candidates := typeutil.NewUniqueSet()
	for _, task := range c.ImportMeta.GetTaskByJob(ctx, jobID) {
		candidates.Insert(bulkimport.ImportTaskSegmentIDs(task)...)
	}
	if staged {
		for _, group := range c.Meta.ProducerChangeGroups(source, jobID, "") {
			if group.State == model.SegmentChangeStateCommitted {
				candidates.Insert(group.NewSegmentIDs...)
			}
		}
	}
	if candidates.Len() == 0 {
		return nil
	}

	var matches []int64
	for _, shard := range ref.DataView().GetShards() {
		for _, partition := range shard.GetPartitions() {
			for _, id := range partition.GetSegmentIds() {
				if candidates.Contain(id) {
					matches = append(matches, id)
				}
			}
		}
	}
	return matches
}

func (c *Callbacks) publishImportDataView(ctx context.Context, collectionID int64) (dataview.DataViewRef, error) {
	ref, err := c.RefreshImportDataView(ctx, collectionID)
	if errors.Is(err, merr.ErrCollectionNotFound) {
		// RootCoord confirmed the collection is gone. Finish the durable commit
		// without resurrecting its DataView or rolling back committed segments.
		// Returning a retryable error here would block the broadcaster forever.
		mlog.Info(ctx, "skip import DataView publication for deleted collection", mlog.FieldCollectionID(collectionID))
		return nil, nil
	}
	return ref, err
}

// rollbackImportV2AckCallback handles the ack callback for RollbackImport WAL message.
// It transitions the import job to Failed state and records that the failure
// was user-initiated so AbortImport retries can be idempotent.
// Concurrency safety is guaranteed by the broadcaster framework's resource key lock
// (exclusive collection-level lock), so no CAS is needed here.
// Segment cleanup is handled by the import inspector (processFailed), not here.
func (c *Callbacks) RollbackImportV2AckCallback(ctx context.Context, result message.BroadcastResultRollbackImportMessageV2) error {
	header := result.Message.Header()
	jobID := header.GetJobId()
	mlog.Info(ctx, "RollbackImport broadcast ack received", mlog.FieldJobID(jobID))

	job := c.ImportMeta.GetJob(ctx, jobID)
	if job == nil {
		mlog.Warn(ctx, "RollbackImport: job not found, skipping", mlog.FieldJobID(jobID))
		return nil
	}
	state := job.GetState()
	if job.GetCommitBroadcastStarted() ||
		state == internalpb.ImportJobState_Committing ||
		state == internalpb.ImportJobState_Completed ||
		state == internalpb.ImportJobState_Failed {
		mlog.Info(ctx, "RollbackImport: commit may have started or job is terminal, no-op",
			mlog.FieldJobID(jobID), mlog.String("state", state.String()))
		return nil
	}

	return c.ImportMeta.UpdateJob(ctx, jobID,
		bulkimport.UpdateJobState(internalpb.ImportJobState_Failed),
		bulkimport.UpdateJobReason(bulkimport.ImportJobReasonAbortedByUser),
	)
}

// updateImportAckCallback handles the ack callback for the UpdateImport WAL message.
// It runs on BOTH clusters (primary: from its own broadcast; secondary: from the
// REPLICATED broadcast task rebuilt by the secondary's broadcast manager) and applies
// the primary-allocated per-file ID ranges to the local import job meta, so every
// cluster derives identical autoID primary keys (and RowIDs). Concurrency safety is
// guaranteed by the broadcaster framework's resource-key lock (exclusive collection-level
// lock), so no CAS is needed here.
func (c *Callbacks) UpdateImportAckCallback(ctx context.Context, result message.BroadcastResultUpdateImportMessageV2) error {
	header := result.Message.Header()
	jobID := header.GetJobId()
	body := result.Message.MustBody()

	job := c.ImportMeta.GetJob(ctx, jobID)
	if job == nil {
		// No local job, and none will appear: the ImportMsg broadcast precedes UpdateImport
		// on every channel (on the primary ImportV2 does not even return until the
		// job-creating callback finishes), so a missing job is unrecoverable. It means this
		// cluster never created the job:
		//   - a secondary that joined the topology mid-import never received the ImportMsg;
		//   - the ImportMsg callback skipped job creation because the collection was dropped
		//     (itself a replicated DDL, so the peer fails its job independently).
		// A retry cannot create the job, so give up immediately (no-op success) rather than
		// pin the collection's exclusive resource-key lock; the import is simply invisible on
		// this cluster.
		mlog.Warn(ctx, "UpdateImport ack found no local job; the import is not visible on this cluster",
			mlog.FieldJobID(jobID))
		return nil
	}

	// The gate holds a ranged import in PreImporting/AssigningIDRange until the ranges
	// are applied, so an in-flight job can only be Pending, PreImporting or
	// AssigningIDRange when this lands. A job further along already advanced, failed or
	// committed: no-op success, except for Uncommitted below, which still holds no Import
	// task and where a ranged job without ranges is a divergence rather than a race.
	switch job.GetState() {
	case internalpb.ImportJobState_Failed, internalpb.ImportJobState_Completed,
		internalpb.ImportJobState_Committing:
		mlog.Info(ctx, "UpdateImport: job already past the range gate, no-op",
			mlog.FieldJobID(jobID), mlog.String("state", job.GetState().String()))
		return nil
	case internalpb.ImportJobState_Uncommitted:
		// Uncommitted is the zero-rows exit for a 2PC import: it holds no Import task yet,
		// so failing it still prevents the commit. A ranged job that reached it without
		// ranges counted zero rows locally while the peer ranged rows for the same files,
		// i.e. the two clusters disagree about the file content. Fail loudly instead of
		// no-op'ing and letting the commit land an empty import against the peer's rows.
		if bulkimport.NeedsIDRanges(job) && !bulkimport.JobIDRangesSet(job) {
			var peerRows int64
			for _, r := range body.GetIdRanges() {
				peerRows += r.GetEnd() - r.GetBegin()
			}
			reason := fmt.Sprintf("UpdateImport carries %d rows but no ID range was assigned locally (cross-cluster file divergence)", peerRows)
			mlog.Warn(ctx, "UpdateImport arrived for a job without ID ranges; failing import",
				mlog.FieldJobID(jobID), mlog.Int64("peerRows", peerRows))
			return c.ImportMeta.UpdateJob(ctx, jobID,
				bulkimport.UpdateJobState(internalpb.ImportJobState_Failed), bulkimport.UpdateJobReason(reason))
		}
		mlog.Info(ctx, "UpdateImport: job already past the range gate, no-op",
			mlog.FieldJobID(jobID), mlog.String("state", job.GetState().String()))
		return nil
	}

	// Protocol invariant: exactly one range per job file, keyed by the file's zero-based
	// position. A violation means the two clusters disagree on the job's shape — fail loudly
	// rather than apply a partial or misaligned range. The range sizes are not re-checked
	// here: each cluster settles its own local row count against them at the range gate.
	//
	// A map cannot carry a duplicate key, and a decoded map value is never nil (an absent
	// key is what a missing range looks like after the WAL round-trip), so len(idRanges) ==
	// len(files) plus every key in range means the keys are exactly 0..len-1: every file gets
	// a range, and a value that is empty is a legal zero-width range the gate rejects if the
	// file has rows.
	idRanges := body.GetIdRanges()
	files := job.GetFiles()
	if len(idRanges) != len(files) {
		reason := fmt.Sprintf("UpdateImport carries %d file ranges but the job has %d files", len(idRanges), len(files))
		mlog.Warn(ctx, "UpdateImport file count does not match the job; failing import",
			mlog.FieldJobID(jobID), mlog.Int("fileRanges", len(idRanges)), mlog.Int("jobFiles", len(files)))
		return c.ImportMeta.UpdateJob(ctx, jobID,
			bulkimport.UpdateJobState(internalpb.ImportJobState_Failed), bulkimport.UpdateJobReason(reason))
	}
	for idx := range idRanges {
		if idx < 0 || idx >= int64(len(files)) {
			reason := fmt.Sprintf("UpdateImport file index %d out of range [0,%d)", idx, len(files))
			mlog.Warn(ctx, "UpdateImport file index out of range; failing import",
				mlog.FieldJobID(jobID), mlog.Int64("index", idx), mlog.Int("jobFiles", len(files)))
			return c.ImportMeta.UpdateJob(ctx, jobID,
				bulkimport.UpdateJobState(internalpb.ImportJobState_Failed), bulkimport.UpdateJobReason(reason))
		}
	}

	// Idempotency / first-range-wins. If every file already carries a range,
	// compare per file. An equal range is an at-least-once redelivery — a clean
	// no-op. A different range is possible by design: a checker retry whose previous
	// broadcast's ctx deadline expired (while that task ultimately succeeded)
	// allocates a fresh range and broadcasts a second message. Authority comes from
	// the persisted WAL message and the first applied range wins on every cluster
	// (control-channel order, BroadcastID tie-break), so keep the existing range and
	// ignore the later one. This is a benign retry, not cluster divergence.
	if bulkimport.JobIDRangesSet(job) {
		for idx, applied := range idRanges {
			existing := files[idx].GetIdRange()
			if existing.GetBegin() != applied.GetBegin() || existing.GetEnd() != applied.GetEnd() {
				mlog.Warn(ctx, "UpdateImport conflicts with an already-applied range; ignoring it, first applied range wins",
					mlog.FieldJobID(jobID), mlog.Int64("index", idx),
					mlog.Int64("existingBegin", existing.GetBegin()), mlog.Int64("existingEnd", existing.GetEnd()),
					mlog.Int64("incomingBegin", applied.GetBegin()), mlog.Int64("incomingEnd", applied.GetEnd()))
				return nil
			}
		}
		mlog.Info(ctx, "UpdateImport already applied, no-op (at-least-once redelivery)", mlog.FieldJobID(jobID))
		return nil
	}

	// Apply: index each range by file position.
	ranges := make([]*commonpb.IDRange, len(files))
	var totalReserved int64
	for idx, r := range idRanges {
		ranges[idx] = r
		totalReserved += r.GetEnd() - r.GetBegin()
	}
	if err := c.ImportMeta.UpdateJob(ctx, jobID, bulkimport.UpdateJobIDRanges(ranges)); err != nil {
		// Transient persistence failure → return the error so the scheduler retries.
		return err
	}
	mlog.Info(ctx, "UpdateImport applied to import job",
		mlog.FieldJobID(jobID), mlog.Int("fileCount", len(ranges)), mlog.Int64("totalReservedIDs", totalReserved))
	return nil
}

// CommitImportV2AckOnceCallback completes the shard's import publication before
// a later shard ACK (including Snapshot capture) can observe its data.
func (c *Callbacks) CommitImportV2AckOnceCallback(ctx context.Context, result message.AckResultCommitImportMessageV2) error {
	msg := result.Message
	if funcutil.IsControlChannel(msg.VChannel()) {
		return nil
	}
	jobID := msg.Header().GetJobId()
	job := c.ImportMeta.GetJob(ctx, jobID)
	if job == nil {
		forgotten, err := ImportJobForgotten(ctx, jobID)
		if err != nil {
			return err
		}
		if forgotten {
			return nil
		}
		return merr.WrapErrServiceNotReadyMsg("import job %d is not registered", jobID)
	}
	// Keep the Transform constraint durable even while local import files are
	// still being prepared. Publication transfers it to the committed bases.
	if err := c.ImportMeta.UpdateJob(ctx, jobID, func(job bulkimport.ImportJob) {
		stored := job.(*bulkimport.Job)
		if msg.Header().GetCommitByCoordinator() && stored.GetState() == internalpb.ImportJobState_Uncommitted {
			bulkimport.UpdateJobState(internalpb.ImportJobState_Committing)(job)
		}
		if stored.TransformCommitTimeticks == nil {
			stored.TransformCommitTimeticks = make(map[string]uint64)
		}
		old := stored.TransformCommitTimeticks[msg.VChannel()]
		if old == 0 || msg.TimeTick() < old {
			stored.TransformCommitTimeticks[msg.VChannel()] = msg.TimeTick()
		}
	}); err != nil {
		return err
	}
	if !msg.Header().GetCommitByCoordinator() {
		return nil
	}
	if committed, err := c.commitImportShard(ctx, jobID, msg.VChannel(), msg.TimeTick(), msg.ReplicateHeader() != nil); err != nil || !committed {
		return err
	}
	// Retry publication even when a previous attempt already saved the channel marker.
	ref, err := c.publishImportDataView(ctx, job.GetCollectionID())
	if ref != nil {
		ref.Deref()
	}
	return err
}

// commitImportShard reports whether the shard has committed data to publish.
// A terminally failed local job acknowledges the WAL message without publication.
func (c *Callbacks) commitImportShard(ctx context.Context, jobID int64, channel string, tick uint64, replicated bool) (bool, error) {
	job := c.ImportMeta.GetJob(ctx, jobID)
	if job == nil {
		return false, merr.WrapErrServiceNotReadyMsg("import job %d is not registered", jobID)
	}
	switch job.GetState() {
	case internalpb.ImportJobState_Completed:
		return true, nil
	case internalpb.ImportJobState_Failed:
		mlog.Warn(ctx, "skipping shard commit for failed import job", mlog.FieldJobID(jobID),
			mlog.FieldVChannel(channel), mlog.String("reason", job.GetReason()))
		return false, nil
	case internalpb.ImportJobState_Committing:
		// The persisted commit phase protects staged publication from cleanup.
	default:
		return false, merr.WrapErrServiceNotReadyMsg("import job %d is waiting for the commit phase", jobID)
	}
	ids := bulkimport.GetImportSegmentIDsByVchannel(ctx, c.ImportMeta, c.Meta, jobID, channel)
	// Group publication takes the DataView lock and reads pending imports.
	// Run it outside ImportMeta's write lock, after entering Committing.
	staged := false
	if c.StageImportChange != nil {
		source := model.SegmentChangeSourceImportJob
		if replicated {
			source = model.SegmentChangeSourceCDCReplicated
		}
		var err error
		staged, err = c.StageImportChange(ctx, job, channel, ids, tick, source)
		if err != nil {
			return false, err
		}
	}
	err := c.ImportMeta.HandleCommitVchannel(ctx, jobID, channel, func() error {
		if staged {
			return nil
		}
		ops := make([]meta.UpdateOperator, 0, len(ids)*2)
		for _, id := range ids {
			ops = append(ops, meta.UpdateCommitTimestamp(id, tick), meta.UpdateIsImporting(id, false))
		}
		if len(ops) == 0 {
			return nil
		}
		return c.Meta.UpdateSegmentsInfo(ctx, ops...)
	})
	return err == nil, err
}
