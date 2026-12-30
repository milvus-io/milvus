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

	"github.com/pierrec/lz4/v4"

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

// GetDMLMessageSizeLimit returns the packing threshold and whether it includes
// Pulsar compression headroom. Other WALs share the legacy packing threshold.
func GetDMLMessageSizeLimit(walName message.WALName) (int, bool) {
	const (
		minPayload  = 16 << 10
		minMetadata = 8 << 10
	)
	cfg := &paramtable.Get().PulsarCfg
	limit := cfg.MaxMessageSize.GetAsInt()
	if walName != message.WALNamePulsar || limit <= minPayload {
		return limit, false
	}

	// Match the producer's fallback to ZSTD for an unknown codec. Bound the
	// whole record because Pulsar compresses per-message metadata too.
	var expansion int
	switch cfg.ProducerCompressionType.GetValue() {
	case "none":
		return limit, false
	case "lz4":
		expansion = lz4.CompressBlockBound(limit) - limit
	default:
		// ZSTD_compressBound includes a small margin below 128 KiB.
		expansion = limit/256 + max(0, (128<<10)-limit)/2048
	}

	reserve := cfg.MessageReserveSize.GetAsInt()
	if reserve < minMetadata || reserve > limit-minPayload {
		reserve = paramtable.DefaultPulsarMessageReserveSize
	}
	// StreamingNode adds the term, TimeTick, last-confirmed ID, segment
	// assignment and optional transaction context. Pulsar also copies the
	// first record's properties into the outer batch metadata.
	reserve = max(reserve, minMetadata+expansion)
	return max(minPayload, limit-reserve), true
}

func getMaxSingleRowSize(walName message.WALName) (int, bool) {
	switch walName {
	case message.WALNamePulsar:
		limit := paramtable.Get().PulsarCfg.MaxMessageSize.GetAsInt()
		return limit, limit > 0
	case message.WALNameKafka:
		limit := paramtable.Get().KafkaCfg.ProducerMessageMaxBytes.GetAsInt()
		return limit, limit > 0
	case message.WALNameRocksmq, message.WALNameWoodpecker:
		// RocksMQ page size and Woodpecker batch size are not hard limits
		// on an individual WAL entry.
		return 0, false
	default:
		return 0, false
	}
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
	walName message.WALName,
) ([]msgstream.TsMsg, error) {
	// Preserve the backend-specific single-row limit. Field estimates can
	// exceed the encoded size, so enforce the smaller Pulsar budget on
	// the serialized message after packing.
	splitThreshold, _ := GetDMLMessageSizeLimit(walName)
	singleRowLimit, hasSingleRowLimit := getMaxSingleRowSize(walName)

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
		if hasSingleRowLimit && curRowMessageSize >= singleRowLimit {
			return nil, merr.WrapErrParameterTooLarge(fmt.Sprintf(
				"single row at offset %d is too large to fit in one WAL message: estimated size=%d bytes, limit=%d bytes",
				offset, curRowMessageSize, singleRowLimit,
			))
		}

		// If the insert message size exceeds the threshold, flush the current
		// message first.
		if msg.NumRows > 0 && requestSize+curRowMessageSize >= splitThreshold {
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
