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
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/pkindex/uniquejob"
	qvresource "github.com/milvus-io/milvus/internal/views/coord/resource"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// PreparePKIndexBackfillV2AckCallback runs at AckBarrier on both Primary and
// Secondary. It consumes each data vchannel's AckBarrier-pinned AckDataVersion,
// cut_timestamp (TimeTick), and cut_message_id (LastConfirmedMessageID) and
// hands them to uniquejob.Controller so DataViewRefs are pinned before the
// broadcaster releases its own barrier refs.
func (c *Callbacks) PreparePKIndexBackfillV2AckCallback(
	ctx context.Context,
	result message.BroadcastResultPreparePKIndexBackfillMessageV2,
) error {
	header := result.Message.Header()
	if skip, err := c.checkRestoreDDL(ctx, header.GetCollectionId(), result.Message.MessageType()); skip || err != nil {
		return err
	}

	channels := make([]string, 0, len(result.Results))
	for ch := range result.Results {
		if !funcutil.IsControlChannel(ch) {
			channels = append(channels, ch)
		}
	}
	slices.Sort(channels)

	var (
		acks          = make([]uniquejob.VChannelPrepareAck, 0, len(channels))
		disabled      []string
		alreadyExists []string
		unknown       []string
	)
	for _, ch := range channels {
		fence := result.Results[ch]
		ack := &pkindexpb.PreparePKIndexBackfillAckResult{}
		if fence == nil || fence.Extra == nil || fence.Extra.UnmarshalTo(ack) != nil {
			unknown = append(unknown, ch)
			continue
		}
		switch ack.GetOutcome() {
		case pkindexpb.PreparePKIndexBackfillAckResult_PREPARED:
			if fence.TimeTick == 0 || fence.AckDataVersion == nil {
				return merr.WrapErrDataIntegrityMsg("incomplete PreparePKIndexBackfill checkpoint for shard %s", ch)
			}
			var cutMsgBytes []byte
			if fence.LastConfirmedMessageID != nil {
				rawMsgID := message.MustMarshalMessageID(fence.LastConfirmedMessageID)
				b, err := proto.Marshal(rawMsgID)
				if err != nil {
					return merr.WrapErrServiceInternalErr(err, "marshal cut message id for shard %s", ch)
				}
				cutMsgBytes = b
			}
			acks = append(acks, uniquejob.VChannelPrepareAck{
				VChannel:       ch,
				CutTimestamp:   fence.TimeTick,
				CutMessageID:   cutMsgBytes,
				AckDataVersion: fence.AckDataVersion,
			})
		case pkindexpb.PreparePKIndexBackfillAckResult_DISABLED:
			disabled = append(disabled, ch)
		case pkindexpb.PreparePKIndexBackfillAckResult_ALREADY_EXISTS:
			alreadyExists = append(alreadyExists, ch)
		default:
			unknown = append(unknown, ch)
		}
	}

	var (
		failCode   int32
		failReason string
	)
	if len(channels) == 0 {
		failCode = merr.Code(merr.ErrServiceInternal)
		failReason = "PreparePKIndexBackfill received no data vchannel acks"
	} else if len(disabled)+len(alreadyExists)+len(unknown) > 0 {
		failReason = formatVChannelReasons(
			reasonGroup{channels: disabled, label: "primary key index is disabled on the streaming node"},
			reasonGroup{channels: alreadyExists, label: "primary key index already exists on vchannels"},
			reasonGroup{channels: unknown, label: "streaming node gave no PreparePKIndexBackfill result"},
		)
		if len(disabled) > 0 && len(alreadyExists) == 0 && len(unknown) == 0 {
			failCode = merr.Code(merr.ErrServiceNotReady)
		} else {
			failCode = merr.Code(merr.ErrServiceInternal)
		}
	}

	if c.OnPKIndexBackfillPrepared != nil {
		if err := c.OnPKIndexBackfillPrepared(
			ctx,
			header.GetCollectionId(),
			header.GetFieldId(),
			header.GetIndexId(),
			header.GetJobId(),
			acks,
			failCode,
			failReason,
		); err != nil {
			return err
		}
	}

	mlog.Info(ctx, "PreparePKIndexBackfillV2AckCallback applied",
		mlog.FieldCollectionID(header.GetCollectionId()),
		mlog.FieldIndexID(header.GetIndexId()),
		mlog.FieldJobID(header.GetJobId()),
		mlog.Int("preparedVChannels", len(acks)),
		mlog.Int32("failCode", failCode),
		mlog.String("failReason", failReason))
	return nil
}

// ActivatePKIndexV2AckCallback is the SINGLE, EXCLUSIVE mutator of
// model.Index.State during activation on both Primary and Secondary for strict
// CDC symmetry.
func (c *Callbacks) ActivatePKIndexV2AckCallback(
	ctx context.Context,
	result message.BroadcastResultActivatePKIndexMessageV2,
) error {
	header := result.Message.Header()
	collID := header.GetCollectionId()
	indexID := header.GetIndexId()
	jobID := header.GetJobId()
	if skip, err := c.checkRestoreDDL(ctx, collID, result.Message.MessageType()); skip || err != nil {
		return err
	}

	channels := make([]string, 0, len(result.Results))
	for ch := range result.Results {
		if !funcutil.IsControlChannel(ch) {
			channels = append(channels, ch)
		}
	}
	slices.Sort(channels)

	var (
		activated     = make([]string, 0, len(channels))
		dupPK         []string
		unsupportedOp []string
		notPrewarmed  []string
		disabled      []string
		unknown       []string
		detailReasons []string
	)
	for _, ch := range channels {
		fence := result.Results[ch]
		ack := &pkindexpb.ActivatePKIndexAckResult{}
		if fence == nil || fence.Extra == nil || fence.Extra.UnmarshalTo(ack) != nil {
			unknown = append(unknown, ch)
			continue
		}
		switch ack.GetOutcome() {
		case pkindexpb.ActivatePKIndexAckResult_ACTIVATED:
			activated = append(activated, ch)
		case pkindexpb.ActivatePKIndexAckResult_DUPLICATE_PK:
			dupPK = append(dupPK, ch)
			if r := ack.GetFailReason(); r != "" {
				detailReasons = append(detailReasons, fmt.Sprintf("%s: %s", ch, r))
			}
		case pkindexpb.ActivatePKIndexAckResult_UNSUPPORTED_OP:
			unsupportedOp = append(unsupportedOp, ch)
			if r := ack.GetFailReason(); r != "" {
				detailReasons = append(detailReasons, fmt.Sprintf("%s: %s", ch, r))
			}
		case pkindexpb.ActivatePKIndexAckResult_NOT_PREWARMED:
			notPrewarmed = append(notPrewarmed, ch)
			if r := ack.GetFailReason(); r != "" {
				detailReasons = append(detailReasons, fmt.Sprintf("%s: %s", ch, r))
			}
		case pkindexpb.ActivatePKIndexAckResult_DISABLED:
			disabled = append(disabled, ch)
		default:
			unknown = append(unknown, ch)
		}
	}

	targetState := commonpb.IndexState_Finished
	var (
		failCode   int32
		failReason string
	)
	if len(channels) == 0 {
		targetState = commonpb.IndexState_Failed
		failCode = merr.Code(merr.ErrServiceInternal)
		failReason = "ActivatePKIndex received no data vchannel acks"
	} else if len(dupPK)+len(unsupportedOp)+len(notPrewarmed)+len(disabled)+len(unknown) > 0 {
		targetState = commonpb.IndexState_Failed
		switch {
		case len(dupPK) > 0:
			failCode = merr.Code(merr.ErrDuplicatePrimaryKey)
		case len(unsupportedOp) > 0:
			failCode = merr.Code(merr.ErrOperationNotSupported)
		case len(notPrewarmed) > 0 || len(disabled) > 0:
			failCode = merr.Code(merr.ErrServiceNotReady)
		default:
			failCode = merr.Code(merr.ErrServiceInternal)
		}
		failReason = formatVChannelReasons(
			reasonGroup{channels: dupPK, label: "duplicate primary key detected during activation"},
			reasonGroup{channels: unsupportedOp, label: "unsupported operation detected during activation"},
			reasonGroup{channels: notPrewarmed, label: "vchannel was not prewarmed before activation"},
			reasonGroup{channels: disabled, label: "primary key index is disabled on the streaming node"},
			reasonGroup{channels: unknown, label: "streaming node gave no ActivatePKIndex result"},
		)
		if len(detailReasons) > 0 {
			failReason += fmt.Sprintf(" (%v)", detailReasons)
		}
	}

	if c.IndexMeta != nil {
		idxs := c.IndexMeta.GetIndexesByID(collID, []int64{indexID})
		if len(idxs) > 0 && !idxs[0].IsDeleted {
			if idxs[0].State != targetState || idxs[0].FailReason != failReason {
				updated := *idxs[0]
				updated.State = targetState
				updated.FailReason = failReason
				if err := c.IndexMeta.AlterIndex(ctx, &updated); err != nil {
					return err
				}
			}
			if err := qvresource.PublishIndexes(ctx, collID); err != nil {
				return err
			}
		}
	}

	if c.OnPKIndexBackfillActivated != nil {
		if err := c.OnPKIndexBackfillActivated(
			ctx,
			collID,
			indexID,
			jobID,
			targetState,
			failCode,
			failReason,
			activated,
		); err != nil {
			return err
		}
	}

	if targetState == commonpb.IndexState_Failed && c.NotifyPKIndexFailed != nil {
		c.NotifyPKIndexFailed(ctx, collID, indexID)
	}

	mlog.Info(ctx, "ActivatePKIndexV2AckCallback applied",
		mlog.FieldCollectionID(collID),
		mlog.FieldIndexID(indexID),
		mlog.FieldJobID(jobID),
		mlog.String("state", targetState.String()),
		mlog.Int32("failCode", failCode),
		mlog.String("failReason", failReason))
	return nil
}

type reasonGroup struct {
	channels []string
	label    string
}

func formatVChannelReasons(groups ...reasonGroup) string {
	reason := ""
	for _, g := range groups {
		if len(g.channels) == 0 {
			continue
		}
		chs := slices.Clone(g.channels)
		slices.Sort(chs)
		if reason != "" {
			reason += "; "
		}
		reason += fmt.Sprintf("%s on vchannels %v", g.label, chs)
	}
	return reason
}
