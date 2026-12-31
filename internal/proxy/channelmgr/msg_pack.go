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

package channelmgr

import (
	"context"
	"fmt"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	streamingutil "github.com/milvus-io/milvus/internal/util/streamingutil/util"
	"github.com/milvus-io/milvus/pkg/v3/mq/msgstream"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// GetActiveWALName returns the name of the currently active WAL implementation.
func GetActiveWALName() message.WALName {
	return streamingutil.MustSelectWALName()
}

// DMLPackingLimits is captured once per packing attempt, including all partitions
// and both the insert and delete parts of an upsert.
type DMLPackingLimits struct {
	MaxMessageSize int
	Reserved       bool
	singleRowLimit int // Raw backend limit before reservation. Zero means no limit.
}

// GetDMLMessageSizeLimit resolves the shared packing threshold and the WAL-specific row limit.
func GetDMLMessageSizeLimit(walName message.WALName) DMLPackingLimits {
	const (
		minPayload = 16 << 10
		minReserve = 8 << 10
	)
	cfg := &paramtable.Get().PulsarCfg
	limit := cfg.MaxMessageSize.GetAsInt()
	limits := DMLPackingLimits{MaxMessageSize: limit}
	switch walName {
	case message.WALNamePulsar:
		limits.singleRowLimit = limit
	case message.WALNameKafka:
		limits.singleRowLimit = paramtable.Get().KafkaCfg.ProducerMessageMaxBytes.GetAsInt()
		return limits
	default:
		return limits
	}
	codec := cfg.ProducerCompressionType.GetValue()
	if limit <= minPayload || codec == "none" {
		return limits
	}
	reserve := cfg.MessageReserveSize.GetAsInt()
	if reserve < minReserve || reserve > limit-minPayload {
		reserve = paramtable.DefaultPulsarMessageReserveSize
	}
	// Use the expansion from ZSTD_COMPRESSBOUND or LZ4 CompressBlockBound.
	// Unknown codecs fall back to ZSTD in the Pulsar producer.
	expansion := limit/256 + max(0, (128<<10)-limit)/2048
	if codec == "lz4" {
		expansion = limit/255 + 16
	}
	reserve = max(reserve, minReserve+expansion)
	limits.MaxMessageSize = max(minPayload, limit-reserve)
	limits.Reserved = true
	return limits
}

// GenInsertMsgsByPartition splits the insert payload of a partition into
// per-segment messages, honoring the cross-WAL packing threshold.
func GenInsertMsgsByPartition(ctx context.Context,
	segmentID typeutil.UniqueID,
	partitionID typeutil.UniqueID,
	partitionName string,
	rowOffsets []int,
	channelName string,
	insertMsg *msgstream.InsertMsg,
	limits DMLPackingLimits,
) ([]msgstream.TsMsg, error) {
	// create empty insert message
	createInsertMsg := func(segmentID typeutil.UniqueID, channelName string) *msgstream.InsertMsg {
		insertReq := &msgpb.InsertRequest{
			Base: commonpbutil.NewMsgBase(
				commonpbutil.WithMsgType(commonpb.MsgType_Insert),
				commonpbutil.WithTimeStamp(insertMsg.BeginTimestamp), // entity's timestamp was set to equal it.BeginTimestamp in preExecute()
				commonpbutil.WithSourceID(insertMsg.Base.SourceID),
			),
			CollectionID:   insertMsg.CollectionID,
			PartitionID:    partitionID,
			DbName:         insertMsg.DbName,
			CollectionName: insertMsg.CollectionName,
			PartitionName:  partitionName,
			SegmentID:      segmentID,
			ShardName:      channelName,
			Version:        msgpb.InsertDataVersion_ColumnBased,
			FieldsData:     make([]*schemapb.FieldData, len(insertMsg.GetFieldsData())),
		}
		msg := &msgstream.InsertMsg{
			BaseMsg: msgstream.BaseMsg{
				Ctx: ctx,
			},
			InsertRequest: insertReq,
		}

		return msg
	}

	fieldsData := insertMsg.GetFieldsData()
	idxComputer := typeutil.NewFieldDataIdxComputer(fieldsData)

	repackedMsgs := make([]msgstream.TsMsg, 0)
	requestSize := 0
	msg := createInsertMsg(segmentID, channelName)
	for _, offset := range rowOffsets {
		fieldIdxs := idxComputer.Compute(int64(offset))
		curRowMessageSize, err := typeutil.EstimateEntitySize(fieldsData, offset, fieldIdxs...)
		if err != nil {
			return nil, err
		}
		// A field estimate may exceed the encoded size. Only the packed
		// message is checked against the reduced Pulsar limit.
		if limits.singleRowLimit > 0 && curRowMessageSize >= limits.singleRowLimit {
			return nil, merr.WrapErrParameterTooLarge(fmt.Sprintf(
				"single row at offset %d is too large to fit in one WAL message: estimated size=%d bytes, limit=%d bytes",
				offset, curRowMessageSize, limits.singleRowLimit,
			))
		}

		// If the insert message size exceeds the threshold, flush the current
		// message first.
		if msg.NumRows > 0 && requestSize+curRowMessageSize >= limits.MaxMessageSize {
			repackedMsgs = append(repackedMsgs, msg)
			msg = createInsertMsg(segmentID, channelName)
			requestSize = 0
		}

		typeutil.AppendFieldData(msg.FieldsData, fieldsData, int64(offset), fieldIdxs...)
		msg.HashValues = append(msg.HashValues, insertMsg.HashValues[offset])
		msg.Timestamps = append(msg.Timestamps, insertMsg.Timestamps[offset])
		msg.RowIDs = append(msg.RowIDs, insertMsg.RowIDs[offset])
		msg.NumRows++
		requestSize += curRowMessageSize
	}
	if msg.NumRows > 0 {
		repackedMsgs = append(repackedMsgs, msg)
	}

	return repackedMsgs, nil
}
