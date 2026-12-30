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

package messageutil

import (
	"context"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// TransformLogKind describes how a WAL message affects TransformLog.
type TransformLogKind int

const (
	TransformLogKindNone TransformLogKind = iota
	TransformLogKindBarrier
	TransformLogKindMutation
)

// IsMutation reports whether the kind represents deletes or updates in TransformLog.
func (k TransformLogKind) IsMutation() bool {
	return k == TransformLogKindMutation
}

// ClassifyTransformLogMessage classifies a WAL message for TransformLog processing.
func ClassifyTransformLogMessage(msg message.ImmutableMessage) TransformLogKind {
	if msg == nil {
		return TransformLogKindNone
	}
	switch msg.MessageType() {
	case message.MessageTypeDelete, message.MessageTypeUpdate:
		return TransformLogKindMutation
	case message.MessageTypeUpsert:
		if AdvancesQueryTransformMVCC(msg) {
			return TransformLogKindMutation
		}
		return TransformLogKindNone
	case message.MessageTypeInsert:
		return TransformLogKindNone
	case message.MessageTypeTxn:
		return classifyTransformTxn(message.AsImmutableTxnMessage(msg))
	default:
		return TransformLogKindBarrier
	}
}

// A transaction is classified as a whole: mutations take precedence.
// Empty transactions and pure row writes are None; other transactions are barriers.
func classifyTransformTxn(txn message.ImmutableTxnMessage) TransformLogKind {
	if txn == nil || txn.Size() == 0 {
		return TransformLogKindNone
	}
	kind := TransformLogKindNone
	_ = txn.RangeOver(func(inner message.ImmutableMessage) error {
		switch inner.MessageType() {
		case message.MessageTypeDelete, message.MessageTypeUpdate:
			kind = TransformLogKindMutation
		case message.MessageTypeUpsert:
			if ClassifyTransformLogMessage(inner).IsMutation() {
				kind = TransformLogKindMutation
			}
		case message.MessageTypeInsert:
		default:
			if !kind.IsMutation() {
				kind = TransformLogKindBarrier
			}
		}
		return nil
	})
	return kind
}

// TransformEntryOption carries the per-append options for building a transform
// log entry from a WAL message.
type TransformEntryOption struct {
	// DeleteFilter decides whether a delete block is accepted into the entry.
	// A nil filter accepts every delete.
	DeleteFilter func(partitionID int64, timeTick uint64) bool
}

func (o TransformEntryOption) acceptDelete(partitionID int64, timeTick uint64) bool {
	if o.DeleteFilter == nil {
		return true
	}
	return o.DeleteFilter(partitionID, timeTick)
}

// BuildTransformLogEntry converts a WAL message into its transform log entry.
// Inserts produce no entry; other payload-free messages produce a barrier
// containing only their TimeTick. A filtered-out Delete still produces no entry.
//
// A committed Txn produces one entry at its outer TimeTick with all applicable mutation blocks.
func BuildTransformLogEntry(msg message.ImmutableMessage, opt TransformEntryOption) *streamingpb.TransformLogEntry {
	entry, err := ReadTransformLogEntry(context.Background(), msg, opt)
	if err != nil {
		panic(err)
	}
	return entry
}

// RangeMutationEffects visits borrowed DELETE (including Upsert) and UPDATE
// payloads in WAL order. A nil visitor skips that operation. Callers must
// copy any data they retain.
func RangeMutationEffects(ctx context.Context, msg message.ImmutableMessage,
	visitDelete func(int64, *schemapb.IDs),
	visitUpdate func(*messagespb.UpdateMessageHeader, *messagespb.UpdateMessageBody),
) error {
	if msg == nil {
		return nil
	}
	visit := func(inner message.ImmutableMessage) error {
		if inner.MessageType() != message.MessageTypeUpdate {
			if visitDelete == nil {
				return nil
			}
			return RangeDeleteEffects(ctx, inner, visitDelete)
		}
		if visitUpdate == nil {
			return nil
		}
		update, err := message.AsImmutableUpdateMessageV2(inner)
		if err != nil {
			return err
		}
		body, err := update.Body(ctx)
		if err != nil {
			return err
		}
		visitUpdate(update.Header(), body)
		return nil
	}
	if msg.MessageType() == message.MessageTypeTxn {
		txn := message.AsImmutableTxnMessage(msg)
		if txn == nil {
			return merr.WrapErrDataIntegrityMsg("invalid transaction in mutation effects")
		}
		return txn.RangeOver(visit)
	}
	return visit(msg)
}

// ReadTransformLogEntry builds independently owned blocks at the commit TimeTick.
// A failure returns no partial entry.
func ReadTransformLogEntry(ctx context.Context, msg message.ImmutableMessage, opt TransformEntryOption) (*streamingpb.TransformLogEntry, error) {
	switch ClassifyTransformLogMessage(msg) {
	case TransformLogKindNone:
		return nil, nil
	case TransformLogKindBarrier:
		return &streamingpb.TransformLogEntry{TimeTick: msg.TimeTick()}, nil
	}
	var hasDelete bool
	var blocks []*streamingpb.TransformDeleteBlock
	var updates []*streamingpb.TransformUpdateBlock
	err := RangeMutationEffects(ctx, msg, func(partition int64, keys *schemapb.IDs) {
		hasDelete = true
		if opt.acceptDelete(partition, msg.TimeTick()) {
			blocks = append(blocks, &streamingpb.TransformDeleteBlock{
				PartitionId: partition,
				PrimaryKeys: proto.Clone(keys).(*schemapb.IDs),
			})
		}
	}, func(header *messagespb.UpdateMessageHeader, body *messagespb.UpdateMessageBody) {
		payload := proto.Clone(body).(*messagespb.UpdateMessageBody)
		block := &streamingpb.TransformUpdateBlock{
			PartitionId: header.GetPartitionId(),
			PrimaryKeys: payload.GetPrimaryKeys(),
			Assignments: payload.GetAssignments(),
		}
		if header.SchemaVersion != nil {
			block.SchemaVersion = proto.Int32(header.GetSchemaVersion())
		}
		updates = append(updates, block)
	})
	if err != nil {
		return nil, err
	}
	if len(updates) > 0 {
		if hasDelete {
			return nil, merr.WrapErrDataIntegrityMsg("mixed DELETE and UPDATE effects at TimeTick %d", msg.TimeTick())
		}
		return &streamingpb.TransformLogEntry{
			TimeTick: msg.TimeTick(),
			Entry: &streamingpb.TransformLogEntry_Update{
				Update: &streamingpb.TransformUpdateEntry{Blocks: updates},
			},
		}, nil
	}
	if len(blocks) == 0 {
		return nil, nil
	}
	return &streamingpb.TransformLogEntry{
		TimeTick: msg.TimeTick(),
		Entry: &streamingpb.TransformLogEntry_Delete{
			Delete: &streamingpb.TransformDeleteEntry{Blocks: blocks},
		},
	}, nil
}

// PrimaryKeyCount counts the primary keys in an IDs list.
func PrimaryKeyCount(ids *schemapb.IDs) int {
	if ids == nil {
		return 0
	}
	switch ids.IdField.(type) {
	case *schemapb.IDs_IntId:
		return len(ids.GetIntId().GetData())
	case *schemapb.IDs_StrId:
		return len(ids.GetStrId().GetData())
	default:
		return 0
	}
}
