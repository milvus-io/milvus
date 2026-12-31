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

	"github.com/samber/lo"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/proxy/taskmodel"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var _ taskmodel.DMLTask = (*UpdateTask)(nil)

type UpdateTask struct {
	baseTask
	Condition
	request *milvuspb.UpdateRequest
	info    *collectionInfo
	msgs    []message.MutableMessage
	result  *milvuspb.MutationResult
	id      UniqueID
	ts      Timestamp

	meterWriteUsage bool
	writeBytes      int64
}

func NewUpdateTask(ctx context.Context, cache Cache, request *milvuspb.UpdateRequest) *UpdateTask {
	return &UpdateTask{
		baseTask:  baseTask{MetaCache: cache},
		Condition: NewTaskCondition(ctx),
		request:   request,
	}
}

func (t *UpdateTask) TraceCtx() context.Context         { return t.Ctx() }
func (t *UpdateTask) ID() UniqueID                      { return t.id }
func (t *UpdateTask) SetID(id UniqueID)                 { t.id = id }
func (t *UpdateTask) BeginTs() Timestamp                { return t.ts }
func (t *UpdateTask) EndTs() Timestamp                  { return t.ts }
func (t *UpdateTask) SetTs(ts Timestamp)                { t.ts = ts }
func (t *UpdateTask) Name() string                      { return "UpdateTask" }
func (t *UpdateTask) OnEnqueue() error                  { return nil }
func (t *UpdateTask) PostExecute(context.Context) error { return nil }
func (t *UpdateTask) Result() *milvuspb.MutationResult  { return t.result }

func (t *UpdateTask) Type() commonpb.MsgType { return commonpb.MsgType_Update }

func (t *UpdateTask) EnableWriteUsage() {
	t.meterWriteUsage = true
}

func (t *UpdateTask) WriteBytes() int64 {
	return t.writeBytes
}

// Prepare every shard before the first WAL append.
func (t *UpdateTask) PreExecute(ctx context.Context) error {
	request := t.request
	if request == nil {
		return merr.WrapErrParameterInvalidMsg("missing update request")
	}
	info, err := t.GetMetaCache().GetCollectionInfo(ctx, request.GetDbName(), request.GetCollectionName(), 0)
	if err != nil {
		return err
	}
	t.info = info
	if info.WriteRoute != nil {
		return merr.WrapErrParameterInvalidMsg("PK-update does not support split collections")
	}
	schema, err := info.GetWriteSchema(ctx)
	if err != nil {
		if isSplitRefusal(err) {
			t.GetMetaCache().RemoveCollectionsByID(ctx, info.CollID)
			return merr.WrapErrParameterInvalidMsg("PK-update does not support split collections")
		}
		return err
	}
	if typeutil.IsExternalCollection(schema.CollectionSchema) {
		return merr.WrapErrParameterInvalidMsg("update operation is not supported for external collection %s", request.GetCollectionName())
	}
	// Namespace collections may route inserts by namespace instead of PK. They
	// need a namespace-aware mutation contract before this PK-only API can serve them.
	if schema.GetEnableNamespace() {
		return merr.WrapErrParameterInvalidMsg("PK-update does not support namespace collections")
	}
	if err := validateUpdatePKs(request.GetPrimaryKeys(), schema); err != nil {
		return err
	}
	if t.meterWriteUsage {
		t.writeBytes = primaryKeyBytes(request.GetPrimaryKeys())
	}
	assignments, err := t.validateUpdateAssignments(schema)
	if err != nil {
		return err
	}
	partitionID := common.AllPartitionsID
	if request.GetPartitionName() != "" {
		if schema.IsPartitionKeyCollection() {
			return merr.WrapErrParameterInvalidMsg("cannot specify a partition in partition-key mode")
		}
		partitionID, err = t.GetMetaCache().GetPartitionID(ctx, request.GetDbName(), request.GetCollectionName(), request.GetPartitionName())
		if err != nil {
			return err
		}
	}
	var cipher *message.CipherConfig
	if hookutil.IsClusterEncryptionEnabled() {
		cipher = hookutil.GetEzByCollProperties(schema.GetProperties(), info.CollID).AsMessageConfig()
	}
	keys := deduplicateUpdatePKs(request.GetPrimaryKeys())
	t.msgs, err = buildUpdateMessages(info.CollID, schema.Version, partitionID, info.VChannels, keys, assignments, cipher)
	return err
}

// All PKs share one assignment set. Keep the original request for UpdateCnt.
func deduplicateUpdatePKs(ids *schemapb.IDs) *schemapb.IDs {
	if keys := ids.GetIntId(); keys != nil {
		return &schemapb.IDs{IdField: &schemapb.IDs_IntId{
			IntId: &schemapb.LongArray{Data: lo.Uniq(keys.GetData())},
		}}
	}
	return &schemapb.IDs{IdField: &schemapb.IDs_StrId{
		StrId: &schemapb.StringArray{Data: lo.Uniq(ids.GetStrId().GetData())},
	}}
}

func (t *UpdateTask) Execute(ctx context.Context) error {
	resp := streaming.WAL().AppendMessages(ctx, t.msgs...)
	invalidateMismatchedWriteSchema(ctx, t.GetMetaCache(), t.info.CollID, resp)
	if len(resp.Responses) != len(t.msgs) {
		return merr.WrapErrServiceInternalMsg("append response count does not match the submitted messages")
	}
	var hasCommitted, hasSplitRefusal, hasFenced bool
	var staleVChannels []string
	var unknownErr, otherErr error
	for i, r := range resp.Responses {
		if r.Error == nil {
			hasCommitted = true
			continue
		}
		if isSplitRefusal(r.Error) {
			hasSplitRefusal = true
			if status.AsStreamingError(r.Error).IsRoutingStale() {
				staleVChannels = append(staleVChannels, t.msgs[i].VChannel())
			} else {
				hasFenced = true
			}
			continue
		}
		if status.IsAppendOutcomeUnknown(r.Error) || status.AsStreamingError(r.Error).IsTxnNotFound() {
			if unknownErr == nil {
				unknownErr = merr.Wrapf(merr.ErrServiceWriteOutcomeUnknown, "vchannel=%s", t.msgs[i].VChannel())
			}
			continue
		}
		if otherErr == nil {
			otherErr = r.Error
		}
	}
	if hasSplitRefusal {
		refreshUnsupportedSplitRefusal(ctx, t.GetMetaCache(), t.info.CollID, t.info, staleVChannels, hasFenced)
		if unknownErr != nil {
			return unknownErr
		}
		if hasCommitted {
			return merr.Wrap(merr.ErrServiceWriteOutcomeUnknown, "PK-update hit split shard after partial shard commit")
		}
		if otherErr != nil {
			if status.AsStreamingError(otherErr).IsSchemaVersionMismatch() {
				return merr.ErrCollectionSchemaMismatch
			}
			return otherErr
		}
		return merr.WrapErrParameterInvalidMsg("PK-update does not support split collections")
	}
	if err := unwrapStreamingMutationError(resp, t.msgs); err != nil {
		if status.AsStreamingError(err).IsSchemaVersionMismatch() {
			return merr.ErrCollectionSchemaMismatch
		}
		return err
	}
	// UpdateCnt includes duplicate PKs as submitted. Proxy does not check which rows exist.
	t.result = &milvuspb.MutationResult{
		Status:       merr.Success(),
		Acknowledged: true,
		Timestamp:    resp.MaxTimeTick(),
		UpdateCnt:    int64(typeutil.GetSizeOfIDs(t.request.GetPrimaryKeys())),
	}
	return nil
}

func buildUpdateMessages(collectionID int64, schemaVersion int32, partitionID int64, channels []string, ids *schemapb.IDs, assignments []*messagespb.UpdateAssignment, cipher *message.CipherConfig) ([]message.MutableMessage, error) {
	params := paramtable.Get()
	groups := make([]*schemapb.IDs, len(channels))
	if len(channels) == 1 && typeutil.GetSizeOfIDs(ids) > 0 {
		groups[0] = ids
	} else {
		hashes, err := typeutil.HashPK2Channels(ids, channels)
		if err != nil {
			return nil, err
		}
		for i, hash := range hashes {
			if groups[hash] == nil {
				groups[hash] = &schemapb.IDs{}
			}
			typeutil.AppendIDs(groups[hash], ids, i)
		}
	}
	var result []message.MutableMessage
	maxInsertSize := params.QuotaConfig.MaxInsertSize.GetAsInt()
	remaining := maxInsertSize
	header := &messagespb.UpdateMessageHeader{CollectionId: collectionID, SchemaVersion: proto.Int32(schemaVersion), PartitionId: partitionID}
	body := &messagespb.UpdateMessageBody{Assignments: assignments}
	// Match Insert/Upsert: one logical message per nonempty VChannel;
	// the WAL adaptor owns backend-specific physical chunking.
	for channelIndex, channel := range channels {
		keys := groups[channelIndex]
		if keys == nil {
			continue
		}
		body.PrimaryKeys = keys
		msg, err := message.NewUpdateMessageBuilderV2().WithVChannel(channel).WithHeader(header).
			WithBody(body).WithCipher(cipher).BuildMutable()
		if err != nil {
			return nil, err
		}
		if maxInsertSize != -1 {
			size := proto.Size(msg.IntoMessageProto())
			if size > remaining {
				return nil, merr.Wrapf(merr.ErrParameterTooLarge, "packed update messages exceed quotaAndLimits.limits.maxInsertSize (%d bytes)", maxInsertSize)
			}
			remaining -= size
		}
		result = append(result, msg)
	}
	return result, nil
}
