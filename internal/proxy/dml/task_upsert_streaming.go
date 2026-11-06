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
	"github.com/milvus-io/milvus/internal/proxy/dql"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	partialUpdateCASMaxRetryAttempts = 5
	partialUpdateCASRetryBackoff     = 10 * time.Millisecond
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
	return err != nil && !merr.IsMilvusError(err) && status.AsStreamingError(err).IsPartialUpdateRetryableCAS()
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

	insertMsgs, err := ut.packInsertMessage(ctx, ez)
	if err != nil {
		logger.Warn(ctx, "pack insert message failed", mlog.Err(err))
		return err
	}
	messages := insertMsgs

	if ut.req.GetPartialUpdate() {
		if err := ut.attachPartialUpdateCAS(messages); err != nil {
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

func (ut *UpsertTask) packInsertMessage(ctx context.Context, ez *message.CipherConfig) ([]message.MutableMessage, error) {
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

	// Select the complete write format before packing either effect.
	if !paramtable.Get().StreamingCfg.EnableUpsertMessage.GetAsBool() {
		var inserts []message.MutableMessage
		if ut.partitionKeys == nil {
			inserts, err = repackInsertDataForStreamingService(ctx, ut.GetMetaCache(), channelNames, ut.upsertMsg.InsertMsg, ut.result, ez, ut.schemaVersion, ut.partialUpdateCASGroups, nil)
		} else {
			inserts, err = repackInsertDataWithPartitionKeyForStreamingService(ctx, ut.GetMetaCache(), channelNames, ut.upsertMsg.InsertMsg, ut.result, ut.partitionKeys, ez, ut.schema.CollectionSchema, ut.schemaVersion, ut.partialUpdateCASGroups, nil)
		}
		if err != nil {
			return nil, err
		}
		deletes, err := ut.packDeleteMessage(ctx, ez)
		if err != nil {
			return nil, err
		}
		return append(inserts, deletes...), nil
	}

	deleteKeys := ut.upsertMsg.DeleteMsg.PrimaryKeys
	if deleteKeys == nil {
		deleteKeys = ut.oldIDs
	}
	msgs, err := repackUpsertMessages(ctx, ut.GetMetaCache(), channelNames, ut.upsertMsg.InsertMsg, ut.result.GetIDs(), ut.partitionKeys, ut.schema.CollectionSchema, ut.schemaVersion, ez, ut.partialUpdateCASGroups, nil, deleteKeys, ut.upsertMsg.DeleteMsg.PartitionID)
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

func (ut *UpsertTask) packDeleteMessage(ctx context.Context, ez *message.CipherConfig) ([]message.MutableMessage, error) {
	if ut.upsertMsg.DeleteMsg.PrimaryKeys == nil {
		// Fall back only when no delete subset was prepared; an empty subset
		// means no lookup IDs should be deleted.
		ut.upsertMsg.DeleteMsg.PrimaryKeys = ut.oldIDs
	}
	if typeutil.GetSizeOfIDs(ut.upsertMsg.DeleteMsg.PrimaryKeys) == 0 {
		return nil, nil
	}
	tr := timerecord.NewTimeRecorder(fmt.Sprintf("proxy deleteExecute upsert %d", ut.ID()))
	collID := ut.upsertMsg.DeleteMsg.CollectionID
	log := mlog.With(
		mlog.FieldCollectionID(collID))
	// hash primary keys to channels
	vChannels, err := ut.chMgr.GetVChannels(collID)
	if err != nil {
		log.Warn(ctx, "get vChannels failed when deleteExecute", mlog.Err(err))
		ut.result.Status = merr.Status(err)
		return nil, err
	}
	result, numRows, err := repackDeleteMsgByHash(
		ctx,
		ut.upsertMsg.DeleteMsg.PrimaryKeys,
		vChannels, ut.idAllocator,
		ut.BeginTs(),
		ut.upsertMsg.DeleteMsg.CollectionID, ut.upsertMsg.DeleteMsg.CollectionName,
		ut.upsertMsg.DeleteMsg.PartitionID, ut.upsertMsg.DeleteMsg.PartitionName,
		ut.upsertMsg.DeleteMsg.GetDbName(),
		ut.req.Namespace,
		ut.schema.CollectionSchema,
	)
	if err != nil {
		return nil, err
	}

	var msgs []message.MutableMessage
	for hashKey, deleteMsgs := range result {
		vchannel := vChannels[hashKey]
		for _, deleteMsg := range deleteMsgs {
			msg, err := message.NewDeleteMessageBuilderV1().
				WithHeader(&message.DeleteMessageHeader{
					CollectionId: ut.upsertMsg.DeleteMsg.CollectionID,
					Rows:         uint64(deleteMsg.NumRows),
				}).
				WithBody(deleteMsg.DeleteRequest).
				WithVChannel(vchannel).
				WithCipher(ez).
				BuildMutable()
			if err != nil {
				return nil, err
			}
			msgs = append(msgs, msg)
		}
	}

	log.Debug(ctx, "Proxy Upsert deleteExecute done",
		mlog.FieldCollectionID(collID),
		mlog.Strings("virtual_channels", vChannels),
		mlog.FieldTaskID(ut.ID()),
		mlog.Int64("numRows", numRows),
		mlog.Duration("prepare duration", tr.ElapseSpan()))

	return msgs, nil
}

func (ut *UpsertTask) attachPartialUpdateCAS(messages []message.MutableMessage) error {
	groups := ut.partialUpdateCASGroups
	if len(groups) == 0 {
		return merr.WrapErrServiceInternalMsg("partial update CAS metadata snapshot is empty")
	}

	attached := make(map[string]struct{}, len(groups))
	for _, msg := range messages {
		if msg.MessageType() != message.MessageTypeUpsert && msg.MessageType() != message.MessageTypeInsert {
			continue
		}
		vchannel := msg.VChannel()
		_, ok := groups[vchannel]
		if !ok {
			return merr.WrapErrServiceInternalMsg("partial update insert has no CAS metadata for vchannel %s", vchannel)
		}
		if !message.HasPartialUpdateCAS(msg) {
			return merr.WrapErrServiceInternalMsg("partial update insert is missing CAS metadata for vchannel %s", vchannel)
		}
		if paramtable.Get().ProxyCfg.SplitChunkProxy.GetAsBool() {
			maxMessageSize := paramtable.Get().PulsarCfg.MaxMessageSize.GetAsInt()
			messageSize := msg.EstimateSize()
			if messageSize > maxMessageSize {
				return merr.WrapErrServiceInternalMsg(
					"partial update insert packer emitted oversized message for vchannel %s: size=%d, max=%d",
					vchannel,
					messageSize,
					maxMessageSize,
				)
			}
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
		// single Strong read; namespace routing still fixes one destination.
		vchannels, err := ut.chMgr.GetVChannels(ut.collectionID)
		if err != nil {
			return err
		}
		_, fixedChannel, err := dql.NamespaceShardingChannelID(ut.schema.CollectionSchema, ut.req.Namespace, vchannels)
		if err != nil {
			return err
		}
		if !fixedChannel {
			for _, channel := range vchannels {
				if groups[channel] == nil {
					groups[channel] = &messagespb.PartialUpdateCAS{}
				}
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
	channelID, ok, err := dql.NamespaceShardingChannelID(ut.schema.CollectionSchema, ut.req.Namespace, vchannels)
	if err != nil {
		return nil, err
	}
	if !ok {
		return typeutil.HashPK2Channels(ids, vchannels)
	}
	size := typeutil.GetSizeOfIDs(ids)
	channelIndexes := make([]uint32, size)
	for offset := range channelIndexes {
		channelIndexes[offset] = channelID
	}
	return channelIndexes, nil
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
