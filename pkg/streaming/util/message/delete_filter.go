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

package message

import (
	"context"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// WithFilteredDeleteBody returns a new Delete V1 MutableMessage derived from
// msg with PrimaryKeys, Timestamps (when per-row), deprecated Int64PrimaryKeys
// (when populated), NumRows, and DeleteMessageHeader.Rows trimmed to
// keepOffsets, leaving msg completely untouched.
//
// All message properties (_v, _t, _vc, _tt, _lc, _wt, _tc, etc.) are cloned.
// If msg is encrypted (_ch present), the trimmed body is re-encrypted and _ch
// is updated with the new SafeKey and PayloadBytes.
// If body is non-nil, it is used directly to avoid redundant decryption and
// protobuf unmarshaling; otherwise msg's body is decoded with ctx.
func WithFilteredDeleteBody(
	ctx context.Context,
	msg MutableMessage,
	body *msgpb.DeleteRequest,
	keepOffsets []int,
) (MutableMessage, error) {
	if msg == nil || msg.MessageType() != MessageTypeDelete {
		return nil, merr.WrapErrServiceInternalMsg("expected a Delete message")
	}
	if len(keepOffsets) == 0 {
		return nil, merr.WrapErrServiceInternalMsg("keepOffsets must not be empty")
	}
	src, err := AsMutableDeleteMessageV1(msg)
	if err != nil {
		return nil, err
	}
	if body == nil {
		body, err = src.Body(ctx)
		if err != nil {
			return nil, err
		}
	}

	origPKs := body.GetPrimaryKeys()
	var origPKLen int
	var filteredPKs *schemapb.IDs
	switch idField := origPKs.GetIdField().(type) {
	case *schemapb.IDs_IntId:
		data := idField.IntId.GetData()
		origPKLen = len(data)
		out := make([]int64, len(keepOffsets))
		for i, off := range keepOffsets {
			if off < 0 || off >= origPKLen {
				return nil, merr.WrapErrServiceInternalMsg("keepOffset %d out of range for %d primary keys", off, origPKLen)
			}
			out[i] = data[off]
		}
		filteredPKs = &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: out}}}
	case *schemapb.IDs_StrId:
		data := idField.StrId.GetData()
		origPKLen = len(data)
		out := make([]string, len(keepOffsets))
		for i, off := range keepOffsets {
			if off < 0 || off >= origPKLen {
				return nil, merr.WrapErrServiceInternalMsg("keepOffset %d out of range for %d primary keys", off, origPKLen)
			}
			out[i] = data[off]
		}
		filteredPKs = &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: out}}}
	default:
		return nil, merr.WrapErrServiceInternalMsg("delete body has unsupported or missing primary keys")
	}

	var filteredTimestamps []uint64
	switch len(body.GetTimestamps()) {
	case 0:
	case origPKLen:
		ts := body.GetTimestamps()
		filteredTimestamps = make([]uint64, len(keepOffsets))
		for i, off := range keepOffsets {
			filteredTimestamps[i] = ts[off]
		}
	case 1:
		filteredTimestamps = []uint64{body.GetTimestamps()[0]}
	default:
		return nil, merr.WrapErrServiceInternalMsg("delete timestamps length %d does not match primary keys length %d", len(body.GetTimestamps()), origPKLen)
	}

	var filteredLegacyInt64 []int64
	if legacy := body.GetInt64PrimaryKeys(); len(legacy) > 0 {
		if len(legacy) != origPKLen {
			return nil, merr.WrapErrServiceInternalMsg("delete legacy int64 primary keys length %d does not match primary keys length %d", len(legacy), origPKLen)
		}
		filteredLegacyInt64 = make([]int64, len(keepOffsets))
		for i, off := range keepOffsets {
			filteredLegacyInt64[i] = legacy[off]
		}
	}

	filtered := &msgpb.DeleteRequest{
		Base:             body.GetBase(),
		ShardName:        body.GetShardName(),
		DbName:           body.GetDbName(),
		CollectionName:   body.GetCollectionName(),
		PartitionName:    body.GetPartitionName(),
		DbID:             body.GetDbID(),
		CollectionID:     body.GetCollectionID(),
		PartitionID:      body.GetPartitionID(),
		Int64PrimaryKeys: filteredLegacyInt64,
		Timestamps:       filteredTimestamps,
		NumRows:          int64(len(keepOffsets)),
		PrimaryKeys:      filteredPKs,
		SegmentId:        body.GetSegmentId(),
	}
	payload, err := proto.Marshal(filtered)
	if err != nil {
		return nil, err
	}

	impl := msg.(interface{ rawMessageImpl() *messageImpl }).rawMessageImpl()
	derived := &messageImpl{properties: impl.properties.Clone()}
	if err := derived.replaceBodyPayload(payload); err != nil {
		return nil, err
	}
	header := proto.Clone(src.Header()).(*DeleteMessageHeader)
	header.Rows = uint64(len(keepOffsets))
	derived.overwriteHeader(header)
	return derived, nil
}
