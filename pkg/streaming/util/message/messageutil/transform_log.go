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
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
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
	case message.MessageTypeInsert:
		return TransformLogKindNone
	case message.MessageTypeTxn:
		return classifyTransformTxn(message.AsImmutableTxnMessage(msg))
	default:
		return TransformLogKindBarrier
	}
}

func classifyTransformTxn(txn message.ImmutableTxnMessage) TransformLogKind {
	if txn == nil || txn.Size() == 0 {
		return TransformLogKindNone
	}
	kind := TransformLogKindNone
	_ = txn.RangeOver(func(inner message.ImmutableMessage) error {
		switch inner.MessageType() {
		case message.MessageTypeDelete, message.MessageTypeUpdate:
			kind = TransformLogKindMutation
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

// BuildTransformLogEntry copies a committed request's DELETE or UPDATE blocks.
// Split messages share the outer transaction's TimeTick. Partial upsert contributes
// its DELETE blocks; INSERT bodies are handled by the insert consumer.
func BuildTransformLogEntry(msg message.ImmutableMessage, opt TransformEntryOption) *streamingpb.TransformLogEntry {
	kind := ClassifyTransformLogMessage(msg)
	if kind == TransformLogKindNone {
		return nil
	}
	entry := &streamingpb.TransformLogEntry{TimeTick: msg.TimeTick()}
	if !kind.IsMutation() {
		return entry
	}
	appendBody := func(body message.ImmutableMessage) error {
		switch body.MessageType() {
		case message.MessageTypeDelete:
			request := message.MustAsImmutableDeleteMessageV1(body).MustBody()
			if !opt.acceptDelete(request.GetPartitionID(), entry.TimeTick) {
				return nil
			}
			if entry.Entry == nil {
				entry.Entry = &streamingpb.TransformLogEntry_Delete{Delete: &streamingpb.TransformDeleteEntry{}}
			}
			deleted := entry.Entry.(*streamingpb.TransformLogEntry_Delete).Delete
			deleted.Blocks = append(deleted.Blocks, &streamingpb.TransformDeleteBlock{
				PartitionId: request.GetPartitionID(), PrimaryKeys: proto.Clone(request.GetPrimaryKeys()).(*schemapb.IDs),
			})
		case message.MessageTypeUpdate:
			update := message.MustAsImmutableUpdateMessageV2(body)
			if entry.Entry == nil {
				entry.Entry = &streamingpb.TransformLogEntry_Update{Update: &streamingpb.TransformUpdateEntry{}}
			}
			updated := entry.Entry.(*streamingpb.TransformLogEntry_Update).Update
			block := &streamingpb.TransformUpdateBlock{
				PartitionId: update.Header().GetPartitionId(),
				Update:      proto.Clone(update.MustBody()).(*messagespb.UpdateMessageBody),
			}
			if version := update.Header().SchemaVersion; version != nil {
				block.SchemaVersion = proto.Int32(*version)
			}
			updated.Blocks = append(updated.Blocks, block)
		}
		return nil
	}
	if msg.MessageType() == message.MessageTypeTxn {
		_ = message.AsImmutableTxnMessage(msg).RangeOver(appendBody)
	} else {
		_ = appendBody(msg)
	}
	if entry.Entry == nil {
		return nil
	}
	return entry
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
