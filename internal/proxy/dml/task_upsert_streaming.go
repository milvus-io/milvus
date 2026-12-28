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

	"github.com/cockroachdb/errors"
	"go.opentelemetry.io/otel"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/proxy/taskmodel"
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
	partialUpdateAssignmentFallbackTimeout = 30 * time.Second
	partialUpdateCASMaxRetryAttempts       = 5
	partialUpdateCASRetryBackoff           = 10 * time.Millisecond
)

func (ut *UpsertTask) Execute(ctx context.Context) error {
	ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "Proxy-Upsert-Execute")
	defer sp.End()

	var ez *message.CipherConfig
	if hookutil.IsClusterEncryptionEnabled() {
		ez = hookutil.GetEzByCollProperties(ut.schema.GetProperties(), ut.collectionID).AsMessageConfig()
	}

	if ut.req.GetPartialUpdate() {
		return ut.executePartialUpdateWithCASRetry(ctx, ez)
	}
	return ut.appendUpsertAttempt(ctx, ez)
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
				// Other channels may already have committed. Neither writer
				// nor read wait saturation should invite a whole-request replay.
				if ut.partialState.appendAttempted && merr.Code(err) == merr.Code(merr.ErrServiceTooManyRequests) {
					return merr.WrapErrCollectionPartialUpdateConflictErr(err, "partial update may have partially committed; automatic replay is unsafe")
				}
				return err
			}
		}
		if len(ut.partialState.writeRows) == 0 {
			return nil
		}
		err := ut.appendUpsertAttempt(ctx, ez)
		if err == nil {
			return nil
		}
		if !isPartialUpdateCASRetry(err) {
			if ut.req.GetWriteCondition() != nil && ut.partialState.appendAttempted {
				return conditionalExecutionError(err)
			}
			return err
		}
		if !ut.canRetryPartialUpdateCASConflict() || (ut.req.GetWriteCondition() != nil && attempt == partialUpdateCASMaxRetryAttempts-1) {
			return merr.WrapErrCollectionPartialUpdateConflictErr(err, "partial update conflict; request may have partially committed; automatic replay is unsafe")
		}
		if attempt == partialUpdateCASMaxRetryAttempts-1 {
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

func (ut *UpsertTask) appendUpsertAttempt(ctx context.Context, ez *message.CipherConfig) error {
	logger := mlog.With(mlog.FieldCollectionName(ut.req.CollectionName))

	messages, err := ut.packUpsertMessages(ctx, ez)
	if err != nil {
		logger.Warn(ctx, "failed to prepare Upsert WAL messages", mlog.Err(err))
		return err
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
	defer invalidateMismatchedWriteSchema(ctx, ut.GetMetaCache(), ut.collectionID, resp)
	if ut.partialState != nil {
		if err := ut.recordPartialAppend(messages, resp); err != nil {
			return err
		}
	}
	appendErr := unwrapStreamingMutationError(resp, messages)
	if appendErr != nil {
		if errors.Is(appendErr, merr.ErrServiceWriteOutcomeUnknown) {
			for i, r := range resp.Responses {
				if r.Error != nil && (status.IsAppendOutcomeUnknown(r.Error) || status.AsStreamingError(r.Error).IsTxnNotFound()) {
					logger.Warn(ctx, "append messages to wal outcome unknown", mlog.FieldVChannel(messages[i].VChannel()), mlog.Err(r.Error))
				}
			}
		}
		logger.Warn(ctx, "append messages to wal failed", mlog.Err(appendErr))
		if status.AsStreamingError(appendErr).IsSchemaVersionMismatch() {
			return merr.ErrCollectionSchemaMismatch
		}
		return appendErr
	}
	// Update result.Timestamp for session consistency.
	ut.result.Timestamp = resp.MaxTimeTick()
	return nil
}

func (ut *UpsertTask) packUpsertMessages(ctx context.Context, ez *message.CipherConfig) ([]message.MutableMessage, error) {
	tr := timerecord.NewTimeRecorder(fmt.Sprintf("proxy insertExecute upsert %d", ut.ID()))
	defer tr.Elapse("insert execute done when insertExecute")

	collID := ut.collectionID
	ut.upsertMsg.InsertMsg.CollectionID = collID
	log := mlog.With(
		mlog.FieldCollectionID(collID))

	getMsgStreamDur := tr.RecordSpan()
	channelNames, err := ut.chMgr.GetVChannels(collID)
	if err != nil {
		log.Warn(ctx, "get vChannels failed when insertExecute",
			mlog.Err(err))
		ut.result.Status = merr.Status(err)
		return nil, err
	}

	log.Debug(ctx, "send insert request to virtual channels when insertExecute",
		mlog.String("collection", ut.req.GetCollectionName()),
		mlog.String("partition", ut.req.GetPartitionName()),
		mlog.FieldCollectionID(collID),
		mlog.Strings("virtual_channels", channelNames),
		mlog.FieldTaskID(ut.ID()),
		mlog.Duration("get msgStream duration", getMsgStreamDur))

	msgs, err := repackUpsertMessages(ctx, ut.GetMetaCache(), channelNames, ut.upsertMsg.InsertMsg, ut.result.GetIDs(), ut.partitionKeys, ut.schema.CollectionSchema, ut.schemaVersion, ez, ut.partialUpdateCASGroups, "", ut.upsertMsg.DeleteMsg.DeleteRequest, ut.BeginTs())
	if err != nil {
		log.Warn(ctx, "assign segmentID and repack insert data failed", mlog.Err(err))
		ut.result.Status = merr.Status(err)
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
			channels[row] = channelNames[index]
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
		vchannels, err := ut.chMgr.GetVChannels(ut.collectionID)
		if err != nil {
			return err
		}
		for _, channel := range vchannels {
			if groups[channel] == nil {
				groups[channel] = &messagespb.PartialUpdateCAS{}
			}
		}
	}

	// A writer handoff can briefly leave a channel without an owner. Wait
	// before the Strong read, with one budget for all candidate channels.
	pchannels := typeutil.NewSet[string]()
	for vchannel := range groups {
		pchannels.Insert(funcutil.ToPhysicalChannel(vchannel))
	}
	// Preserve the caller's deadline across CAS attempts. Only bound waits
	// for callers that supplied no deadline at all.
	waitCtx := ctx
	_, hasDeadline := ctx.Deadline()
	if !hasDeadline {
		var cancel context.CancelFunc
		waitCtx, cancel = context.WithTimeout(ctx, partialUpdateAssignmentFallbackTimeout)
		defer cancel()
	}
	targets := pchannels.Collect()
	infos, err := streaming.WaitForPChannelInfo(waitCtx, targets, taskmodel.WaitForDMLWriter)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			// Only our fallback expiring before any append is safe to retry.
			// An earlier CAS attempt may already have committed other rows.
			if !hasDeadline && waitCtx.Err() == context.DeadlineExceeded &&
				(ut.partialState == nil || !ut.partialState.appendAttempted) {
				return merr.WrapErrServiceUnavailableErr(err, "timed out waiting for partial update WAL writers for channels %v", targets)
			}
			return merr.Wrapf(err, "waiting for partial update WAL writers for channels %v", targets)
		}
		return err
	}
	for vchannel, meta := range groups {
		term := infos[funcutil.ToPhysicalChannel(vchannel)].Term
		if term <= 0 {
			return merr.WrapErrServiceInternalMsg("partial update CAS resolved invalid term %d for vchannel %s", term, vchannel)
		}
		meta.ObservedPchannelTerm = term
	}
	ut.partialUpdateCASGroups = groups
	return nil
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
	vchannels, err := ut.chMgr.GetVChannels(ut.collectionID)
	if err != nil {
		return nil, err
	}
	channelIndexes, err := ut.partialUpdateCASChannelIndexes(originalIDs, vchannels)
	if err != nil {
		return nil, err
	}
	groups := make(map[string]*messagespb.PartialUpdateCAS, len(vchannels))
	for _, channelIndex := range channelIndexes {
		vchannel := vchannels[channelIndex]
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
	return typeutil.HashPK2Channels(ids, vchannels)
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
