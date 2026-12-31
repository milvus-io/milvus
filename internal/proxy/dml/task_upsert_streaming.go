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

package dml

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	partialUpdateCASMaxRetryAttempts = 5
	partialUpdateCASRetryBackoff     = 10 * time.Millisecond
)

func (ut *UpsertTask) Execute(ctx context.Context) (err error) {
	defer func() {
		if ut.result != nil {
			if err != nil {
				ut.result.Status = merr.Status(err)
			} else {
				ut.result.Status = merr.Success()
			}
		}
	}()
	ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "Proxy-Upsert-Execute")
	defer sp.End()

	var ez *message.CipherConfig
	if hookutil.IsClusterEncryptionEnabled() {
		ez = hookutil.GetEzByCollProperties(ut.schema.GetProperties(), ut.collectionID).AsMessageConfig()
	}

	if ut.req.GetPartialUpdate() {
		return ut.executePartialUpdateWithCASRetry(ctx, ez)
	}
	return ut.appendUpsertAttempt(ctx, ez, false)
}

func (ut *UpsertTask) executePartialUpdateWithCASRetry(ctx context.Context, ez *message.CipherConfig) error {
	if ut.partialUpdateOriginalFields == nil {
		return merr.WrapErrServiceInternalMsg("partial update original fields are unavailable")
	}
	if ut.partialState == nil {
		return merr.WrapErrServiceInternalMsg("partial update row state is unavailable")
	}
	ut.requestSize = proto.Size(ut.req)
	ut.mutationSize = ut.upsertMsg.InsertMsg.Size() + ut.upsertMsg.DeleteMsg.Size()
	r := newSplitRouteRetry(ut.routeUpdateTS)
	ut.routeRetry = &r
	for attempt := 0; ; attempt++ {
		if attempt > 0 {
			delay := partialUpdateCASRetryBackoff * (1 << min(attempt-1, 2))
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				err := merr.Wrap(ctx.Err(), "partial update canceled while waiting to retry CAS conflict")
				if ut.req.GetWriteCondition() != nil {
					return conditionalExecutionError(err)
				}
				return err
			case <-timer.C:
			}
			if err := ut.retainRejectedRows(ctx); err != nil {
				if ut.req.GetWriteCondition() != nil {
					return conditionalExecutionError(err)
				}
				if len(ut.partialState.written) > 0 && triggersAutomaticClientReplay(err) {
					mlog.Warn(ctx, "partial upsert retry preparation failed after earlier shards committed",
						mlog.FieldCollectionID(ut.collectionID), mlog.Err(err))
					return merr.Wrap(merr.ErrServiceWriteOutcomeUnknown, "partial upsert retry preparation failed after partial shard commit")
				}
				return err
			}
		}
		if len(ut.partialState.writeRows) == 0 {
			return nil
		}
		allowCASRetry := ut.canRetryPartialUpdateCASConflict() && attempt < partialUpdateCASMaxRetryAttempts-1
		err := ut.appendUpsertAttempt(ctx, ez, allowCASRetry)
		if err == nil {
			return nil
		}
		if !isPartialUpdateCASRetry(err) {
			if ut.req.GetWriteCondition() != nil && ut.partialState.appendAttempted {
				return conditionalExecutionError(err)
			}
			if len(ut.partialState.written) > 0 && triggersAutomaticClientReplay(err) {
				mlog.Warn(ctx, "partial upsert failed after earlier shards committed",
					mlog.FieldCollectionID(ut.collectionID), mlog.Err(err))
				return merr.Wrap(merr.ErrServiceWriteOutcomeUnknown, "partial upsert failed after partial shard commit")
			}
			return err
		}
		if !ut.canRetryPartialUpdateCASConflict() || (ut.req.GetWriteCondition() != nil && attempt == partialUpdateCASMaxRetryAttempts-1) {
			return merr.WrapErrCollectionPartialUpdateConflictErr(err, "partial update conflict; request may have partially committed; automatic replay is unsafe")
		}
		if attempt == partialUpdateCASMaxRetryAttempts-1 {
			if len(ut.partialState.written) > 0 {
				mlog.Warn(ctx, "partial upsert CAS retries exhausted after earlier shards committed",
					mlog.FieldCollectionID(ut.collectionID), mlog.Err(err))
				return merr.Wrap(merr.ErrServiceWriteOutcomeUnknown, "partial upsert CAS retries exhausted after partial shard commit")
			}
			return projectPartialUpdateCASError(err, true)
		}
	}
}

// Only streaming admission failures are rebuild signals. A public merr projection
// owns the final decision, even when its diagnostic cause contains a CAS error.
func isPartialUpdateCASRetry(err error) bool {
	return err != nil && !status.IsAppendOutcomeUnknown(err) && !merr.IsMilvusError(err) && status.AsStreamingError(err).IsPartialUpdateRetryableCAS()
}

func projectPartialUpdateCASError(err error, allowConflictRetry bool) error {
	if err == nil || !isPartialUpdateCASRetry(err) {
		return err
	}
	if !allowConflictRetry {
		return merr.WrapErrCollectionPartialUpdateConflictErr(
			err,
			"relative partial update conflicted with a concurrent write; automatic retry is unsafe",
		)
	}
	return merr.WrapErrServiceUnavailableErr(err, "partial update conflicted with a concurrent write")
}

// preparePartialUpdateRetryAttempt restores the original payload and rebuilds
// terms, Strong query snapshots, and DML state for one retry.
func (ut *UpsertTask) preparePartialUpdateRetryAttempt(ctx context.Context) error {
	if err := ut.prepareUpsert(ctx); err != nil {
		return err
	}
	if ut.partialState != nil && len(ut.partialState.writeRows) == 0 {
		return nil
	}
	if err := ut.insertPreExecute(ctx); err != nil {
		return err
	}
	if err := ut.deletePreExecute(ctx); err != nil {
		return err
	}
	ut.refreshMutationResultCounts()
	return nil
}

func cloneFieldDataList(fields []*schemapb.FieldData) []*schemapb.FieldData {
	if fields == nil {
		return nil
	}
	cloned := make([]*schemapb.FieldData, len(fields))
	for i, field := range fields {
		if field == nil {
			continue
		}
		cloned[i] = proto.Clone(field).(*schemapb.FieldData)
	}
	return cloned
}

func (ut *UpsertTask) appendUpsertAttempt(ctx context.Context, ez *message.CipherConfig, allowCASRetry bool) error {
	logger := mlog.With(mlog.FieldCollectionName(ut.req.CollectionName))

	if ut.partialState == nil {
		ut.splitRows = &splitWriteRows{}
	}
	committedAny := false
	var maxTimeTick uint64
	projectFullUpsertPartialCommitErr := func(err error, sameRoundCommitted bool, msg string) error {
		if ut.partialState == nil && (committedAny || sameRoundCommitted) && triggersAutomaticClientReplay(err) {
			logger.Warn(ctx, msg, mlog.FieldCollectionID(ut.collectionID), mlog.Err(err))
			return merr.Wrap(merr.ErrServiceWriteOutcomeUnknown, msg)
		}
		return err
	}
	routeRetry := ut.routeRetry
	if routeRetry == nil {
		r := newSplitRouteRetry(ut.routeUpdateTS)
		routeRetry = &r
	}
	for {
		messages, err := ut.packUpsertMessages(ctx, ez)
		if err != nil {
			logger.Warn(ctx, "failed to prepare Upsert WAL messages", mlog.Err(err))
			return projectFullUpsertPartialCommitErr(err, false, "upsert repack failed after partial shard commit")
		}

		if ut.req.GetPartialUpdate() {
			if err := ut.validatePartialUpdateCASCoverage(messages); err != nil {
				logger.Warn(ctx, "attach partial update CAS metadata failed", mlog.Err(err))
				return err
			}
		}
		if ut.req.GetWriteCondition() != nil {
			if err := ctx.Err(); err != nil {
				return ut.conditionalWriteState().Cancel(merr.Wrap(err, "conditional upsert canceled before WAL submission"))
			}
			if !ut.conditionalWriteState().TryAppend() {
				return merr.Wrap(context.Canceled, "conditional upsert canceled before WAL submission")
			}
		}
		if ut.partialState != nil {
			// This marks an attempted call, not a successful commit, and persists
			// across retries even if a later attempt fails before reaching WAL.
			ut.partialState.appendAttempted = true
		}
		resp := streaming.WAL().AppendMessages(ctx, messages...)
		invalidateMismatchedWriteSchema(ctx, ut.GetMetaCache(), ut.collectionID, resp)
		if ut.partialState != nil {
			if err := ut.recordPartialAppend(messages, resp); err != nil {
				return err
			}
		}
		outcome := evaluateSplitAppend(messages, resp, false)
		refused, appendErr := outcome.refused, outcome.err
		if len(refused) > 0 {
			for i, msg := range messages {
				if !refused[msg.VChannel()] && resp.Responses[i].Error == nil {
					committedAny = true
					if resp.Responses[i].AppendResult != nil {
						maxTimeTick = max(maxTimeTick, resp.Responses[i].AppendResult.TimeTick)
					}
				}
			}
			if appendErr != nil {
				// Mixed split refusal + PartialUpdateRetryableCAS: fail immediately if
				// no further CAS rebuild attempt will run (unsafe relative mutation or
				// terminal CAS attempt), otherwise refresh the split route before
				// delegating rebuild to the CAS loop so we neither submit refused shards
				// to stale channels nor burn CAS retries waiting for RootCoord's
				// SwitchShardSplit callback.
				if !allowCASRetry {
					return appendErr
				}
				prevTS := ut.routeUpdateTS
				prevRoute := ut.writeRoute
				for {
					info, refreshErr := routeRetry.refreshRefused(ctx, ut.GetMetaCache(), ut.collectionID, ut.vChannels, prevRoute, outcome.refusalErrs)
					if refreshErr != nil {
						return refreshErr
					}
					ut.useCollectionRoute(info)
					if info.WriteRoute != prevRoute || prevTS == 0 || info.UpdateTimestamp > prevTS {
						break
					}
				}
				return appendErr
			}
			info, err := routeRetry.refreshRefused(ctx, ut.GetMetaCache(), ut.collectionID, ut.vChannels, ut.writeRoute, outcome.refusalErrs)
			if err != nil {
				return projectFullUpsertPartialCommitErr(err, false, "upsert split route refresh failed after partial shard commit")
			}
			ut.useCollectionRoute(info)
			if ut.partialState != nil {
				// Only explicitly rejected rows are re-read, including relative updates.
				if err = ut.retainRejectedRows(ctx); err != nil {
					return err
				}
				if len(ut.partialState.writeRows) == 0 {
					return nil
				}
			} else {
				ut.splitRows.retry(refused)
			}
			continue
		}
		if appendErr != nil {
			logger.Warn(ctx, "append messages to wal failed", mlog.Err(appendErr))
			if status.AsStreamingError(appendErr).IsSchemaVersionMismatch() {
				appendErr = merr.ErrCollectionSchemaMismatch
			}
			return projectFullUpsertPartialCommitErr(appendErr, outcome.hasCommitted, "upsert failed after partial shard commit")
		}
		// Update result.Timestamp for session consistency across all committed rounds.
		ut.result.Timestamp = max(maxTimeTick, resp.MaxTimeTick())
		return nil
	}
}

func (ut *UpsertTask) writeChannels() ([]string, error) {
	if len(ut.vChannels) > 0 {
		return ut.writeRoute.ChannelNames(ut.vChannels), nil
	}
	names, err := ut.chMgr.GetVChannels(ut.collectionID)
	return ut.writeRoute.ChannelNames(names), err
}

func (ut *UpsertTask) packUpsertMessages(ctx context.Context, ez *message.CipherConfig) ([]message.MutableMessage, error) {
	tr := timerecord.NewTimeRecorder(fmt.Sprintf("proxy insertExecute upsert %d", ut.ID()))
	defer tr.Elapse("insert execute done when insertExecute")

	collID := ut.collectionID
	ut.upsertMsg.InsertMsg.CollectionID = collID
	log := mlog.With(
		mlog.FieldCollectionID(collID))

	getMsgStreamDur := tr.RecordSpan()
	channelNames, err := ut.writeChannels()
	if err != nil {
		log.Warn(ctx, "get vChannels failed when insertExecute",
			mlog.Err(err))
		return nil, err
	}

	log.Debug(ctx, "send insert request to virtual channels when insertExecute",
		mlog.String("collection", ut.req.GetCollectionName()),
		mlog.String("partition", ut.req.GetPartitionName()),
		mlog.FieldCollectionID(collID),
		mlog.Strings("virtual_channels", channelNames),
		mlog.FieldTaskID(ut.ID()),
		mlog.Duration("get msgStream duration", getMsgStreamDur))

	msgs, err := packInsertOrUpsertMessages(ctx, ut.GetMetaCache(), channelNames, ut.upsertMsg.InsertMsg, ut.result.GetIDs(), ut.partitionKeys, ut.schema.CollectionSchema, ut.schemaVersion, ez, ut.partialUpdateCASGroups, "", ut.upsertMsg.DeleteMsg.DeleteRequest, ut.BeginTs(), message.MessageTypeUpsert, ut.writeRoute, ut.splitRows)
	if err != nil {
		log.Warn(ctx, "assign segmentID and repack insert data failed", mlog.Err(err))
		return nil, err
	}
	if s := ut.partialState; s != nil {
		if len(ut.upsertMsg.InsertMsg.HashValues) != len(s.writeRows) || typeutil.GetSizeOfIDs(ut.result.GetIDs()) != len(s.writeRows) {
			return nil, merr.WrapErrServiceInternalMsg("partial update packed rows are not aligned")
		}
		// Preserve the actual packing route; result accounting must not resolve metadata after append.
		channels := make([]string, len(s.writeRows))
		for row, index := range ut.upsertMsg.InsertMsg.HashValues {
			if int(index) >= len(channelNames) {
				return nil, merr.WrapErrServiceInternalMsg("partial update packed channel index %d is out of range", index)
			}
			channels[row] = ut.writeRoute.Target(channelNames[index]).PhysicalWriteVChannel
		}
		s.writeChannels = channels
	}
	return msgs, nil
}

func (ut *UpsertTask) validatePartialUpdateCASCoverage(messages []message.MutableMessage) error {
	groups := ut.partialUpdateCASGroups
	if len(groups) == 0 {
		return merr.WrapErrServiceInternalMsg("partial update CAS metadata snapshot is empty")
	}

	attached := make(map[string]struct{}, len(groups))
	for _, msg := range messages {
		vchannel := msg.VChannel()
		_, ok := groups[vchannel]
		if !ok {
			return merr.WrapErrServiceInternalMsg("partial update insert has no CAS metadata for vchannel %s", vchannel)
		}
		if !message.HasPartialUpdateCAS(msg) {
			return merr.WrapErrServiceInternalMsg("partial update insert is missing CAS metadata for vchannel %s", vchannel)
		}

		attached[vchannel] = struct{}{}
	}
	for vchannel := range groups {
		if _, ok := attached[vchannel]; !ok {
			return merr.WrapErrServiceInternalMsg("partial update CAS has no insert message for vchannel %s", vchannel)
		}
	}
	return nil
}

// preparePartialUpdateCASGroups resolves all possible write PChannel terms before
// reading. Strong reads bind their actual snapshots after the query succeeds.
func (ut *UpsertTask) preparePartialUpdateCASGroups(ctx context.Context) error {
	ut.partialUpdateCASGroups = nil
	groups, err := ut.buildPartialUpdateCASGroups()
	if err != nil {
		return err
	}
	pkSchema, err := typeutil.GetPrimaryFieldSchema(ut.schema.CollectionSchema)
	if err != nil {
		return err
	}
	if pkSchema.GetAutoID() {
		// Newly allocated PKs may target any shard. Capture terms before the
		// single Strong read.
		vchannels, err := ut.writeChannels()
		if err != nil {
			return err
		}
		for _, logical := range ut.writeRoute.ChannelNames(vchannels) {
			channel := ut.writeRoute.Target(logical).PhysicalWriteVChannel
			if groups[channel] == nil {
				groups[channel] = &messagespb.PartialUpdateCAS{}
			}
		}
	}

	terms := make(map[string]int64, len(groups))
	for vchannel, meta := range groups {
		pchannel := funcutil.ToPhysicalChannel(vchannel)
		term, ok := terms[pchannel]
		if !ok {
			info, err := streaming.ResolvePChannelInfo(ctx, vchannel)
			if err != nil {
				return err
			}
			if info.Term <= 0 {
				return merr.WrapErrServiceInternalMsg("partial update CAS resolved invalid term %d for vchannel %s", info.Term, vchannel)
			}
			term = info.Term
			terms[pchannel] = term
		}
		meta.ObservedPchannelTerm = term
	}
	ut.partialUpdateCASGroups = groups
	return nil
}

func (ut *UpsertTask) useCollectionRoute(info *collectionInfo) {
	ut.writeRoute = info.WriteRoute
	ut.vChannels = info.VChannels
	ut.readShardEpoch = info.ReadShardEpoch
	ut.routeUpdateTS = info.UpdateTimestamp
}

// A Strong read can replan onto the published children after the write task
// captures S. Discard that read and capture fresh WAL terms before rereading.
// Missing or zero MVCC on a channel in the same generation is a broken proof.
func (ut *UpsertTask) reconcilePartialReadTopology(ctx context.Context, readTs *typeutil.ConcurrentMap[string, uint64], proofErr error) error {
	if readTs.Len() == 0 {
		return proofErr
	}
	for channel := range ut.partialUpdateCASGroups {
		if readTs.Contain(channel) {
			continue
		}
		fresh, err := refreshSplitRoute(ctx, ut.GetMetaCache(), ut.collectionID, 0, ut.routeUpdateTS)
		if err != nil {
			return err
		}
		if fresh.ReadShardEpoch <= ut.readShardEpoch {
			return proofErr
		}
		ut.useCollectionRoute(fresh)
		if err := ut.preparePartialUpdateCASGroups(ctx); err != nil {
			return err
		}
		return merr.Wrap(merr.ErrQueryViewNotReady, "partial update must reread its published write channels")
	}
	return proofErr
}

// bindPartialUpdateReadTimestamps publishes proofs only after every candidate write
// channel has a snapshot from this successful read attempt.
func (ut *UpsertTask) bindPartialUpdateReadTimestamps(channelReadTs *typeutil.ConcurrentMap[string, uint64]) error {
	if len(ut.partialUpdateCASGroups) == 0 {
		return merr.WrapErrServiceInternalMsg("partial update: query succeeded but CAS candidate write channel groups are empty")
	}
	for channel := range ut.partialUpdateCASGroups {
		ts, ok := channelReadTs.Get(channel)
		if !ok {
			return merr.WrapErrServiceInternalMsg("partial update: query succeeded but read timestamp is missing for candidate write channel %q", channel)
		}
		if ts == 0 {
			return merr.WrapErrServiceInternalMsg("partial update: query succeeded but read timestamp is zero for candidate write channel %q", channel)
		}
	}
	for channel, meta := range ut.partialUpdateCASGroups {
		meta.ReadTs, _ = channelReadTs.Get(channel)
		if ut.partialState != nil && meta.ReadTs > ut.partialState.timestamp {
			ut.partialState.timestamp = meta.ReadTs
		}
	}
	return nil
}

func (ut *UpsertTask) buildPartialUpdateCASGroups() (map[string]*messagespb.PartialUpdateCAS, error) {
	primaryFieldSchema, err := typeutil.GetPrimaryFieldSchema(ut.schema.CollectionSchema)
	if err != nil {
		return nil, err
	}
	primaryFieldData, err := typeutil.GetPrimaryFieldData(ut.req.GetFieldsData(), primaryFieldSchema)
	if err != nil {
		return nil, merr.WrapErrParameterInvalidMsg(err.Error())
	}
	originalIDs, err := parsePrimaryFieldData2IDs(primaryFieldData)
	if err != nil {
		return nil, err
	}

	originalIDs = ut.selectedPartialIDs(originalIDs)
	size := typeutil.GetSizeOfIDs(originalIDs)
	if size == 0 {
		if ut.partialState != nil && ut.partialState.writeRows != nil {
			return map[string]*messagespb.PartialUpdateCAS{}, nil
		}
		return nil, merr.WrapErrParameterInvalidMsg("partial update primary keys are empty")
	}
	if ut.chMgr == nil {
		return nil, merr.WrapErrServiceInternalMsg("partial update channel manager is unavailable")
	}
	vchannels, err := ut.writeChannels()
	if err != nil {
		return nil, err
	}
	vchannels = ut.writeRoute.ChannelNames(vchannels)
	channelIndexes, err := ut.partialUpdateCASChannelIndexes(originalIDs, vchannels)
	if err != nil {
		return nil, err
	}
	groups := make(map[string]*messagespb.PartialUpdateCAS, len(vchannels))
	for _, channelIndex := range channelIndexes {
		vchannel := ut.writeRoute.Target(vchannels[channelIndex]).PhysicalWriteVChannel
		group := groups[vchannel]
		if group == nil {
			group = &messagespb.PartialUpdateCAS{}
			groups[vchannel] = group
		}
	}
	return groups, nil
}

// partialUpdateCASChannelIndexes mirrors normal upsert routing so CAS proof
// and the corresponding DML transaction target the same vchannel.
func (ut *UpsertTask) partialUpdateCASChannelIndexes(ids *schemapb.IDs, vchannels []string) ([]uint32, error) {
	return ut.writeRoute.HashIndexes(ids, vchannels)
}

// canRetryPartialUpdateCASConflict reports whether rebuilding the whole request
// after a deterministic CAS conflict preserves the requested operation semantics.
func (ut *UpsertTask) canRetryPartialUpdateCASConflict() bool {
	for _, op := range ut.req.GetFieldOps() {
		if op.GetOp() != schemapb.FieldPartialUpdateOp_REPLACE {
			return false
		}
	}
	return true
}
