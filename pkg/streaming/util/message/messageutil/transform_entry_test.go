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
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func transformEffectsMessage(body *message.UpsertMessageBody, count uint64) message.ImmutableMessage {
	return message.NewUpsertMessageBuilderV2().WithVChannel("v1").WithHeader(&message.UpsertMessageHeader{CollectionId: 1, DeleteRows: count}).WithBody(body).MustBuildMutable().WithTimeTick(20).WithLastConfirmed(walimplstest.NewTestMessageID(1)).IntoImmutableMessage(walimplstest.NewTestMessageID(2))
}

func TestReadTransformLogEntryOwnsKeysAtCommitTime(t *testing.T) {
	for _, stringKeys := range []bool{false, true} {
		keys := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{7, 9, 7}}}}
		if stringKeys {
			keys = &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"a", "b", "a"}}}}
		}
		body := &message.UpsertMessageBody{Rows: &message.InsertRows{PrimaryKeys: keys}, DeleteEffects: []*messagespb.UpsertDeleteEffect{
			{Scope: &messagespb.UpsertDeleteEffect_AllPartitions{AllPartitions: &messagespb.UpsertAllPartitions{}}, KeySource: &messagespb.UpsertDeleteEffect_AllInsertedKeys{AllInsertedKeys: &messagespb.UpsertAllInsertedKeys{}}},
			{Scope: &messagespb.UpsertDeleteEffect_PartitionId{PartitionId: 12}, KeySource: &messagespb.UpsertDeleteEffect_PrimaryKeys{PrimaryKeys: keys}},
		}}
		raw := transformEffectsMessage(body, 6)
		txn := newTestTxnMessage(t, 100, newTestDeleteMessage(t, 10, 4, 1, 1), raw)
		projection, err := message.ReadInsertOrUpsertProjection(t.Context(), raw)
		require.NoError(t, err)
		entry, err := ReadTransformLogEntry(t.Context(), txn, TransformEntryOption{DeleteFilter: func(_ int64, tt uint64) bool { require.EqualValues(t, 100, tt); return true }})
		require.NoError(t, err)
		require.EqualValues(t, 100, entry.TimeTick)
		blocks := entry.GetDelete().GetBlocks()
		require.Len(t, blocks, 3)
		require.EqualValues(t, 4, blocks[0].PartitionId)
		require.EqualValues(t, -1, blocks[1].PartitionId)
		require.EqualValues(t, 12, blocks[2].PartitionId)
		require.True(t, proto.Equal(keys, blocks[1].PrimaryKeys))
		require.True(t, proto.Equal(keys, blocks[2].PrimaryKeys))
		require.NotSame(t, projection.DeleteEffects[0].GetPrimaryKeys(), blocks[1].PrimaryKeys)
		if stringKeys {
			blocks[1].PrimaryKeys.GetStrId().Data[0] = "changed"
		} else {
			blocks[1].PrimaryKeys.GetIntId().Data[0] = 999
		}
		require.True(t, proto.Equal(keys, projection.DeleteEffects[0].GetPrimaryKeys()))
		require.True(t, proto.Equal(keys, blocks[2].PrimaryKeys))
	}
}

func TestReadTransformLogEntryRejectsPartialEffects(t *testing.T) {
	keys := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{7}}}}
	valid := &messagespb.UpsertDeleteEffect{Scope: &messagespb.UpsertDeleteEffect_PartitionId{PartitionId: 1}, KeySource: &messagespb.UpsertDeleteEffect_PrimaryKeys{PrimaryKeys: keys}}
	for _, name := range []string{"missing-scope", "invalid-partition", "empty-keys", "count-mismatch"} {
		t.Run(name, func(t *testing.T) {
			second := proto.Clone(valid).(*messagespb.UpsertDeleteEffect)
			count := uint64(2)
			switch name {
			case "missing-scope":
				second.Scope = nil
			case "invalid-partition":
				second.Scope = &messagespb.UpsertDeleteEffect_PartitionId{PartitionId: 0}
			case "empty-keys":
				second.KeySource = &messagespb.UpsertDeleteEffect_PrimaryKeys{PrimaryKeys: &schemapb.IDs{}}
			case "count-mismatch":
				count = 3
			}
			raw := transformEffectsMessage(&message.UpsertMessageBody{Rows: &message.InsertRows{PrimaryKeys: keys}, DeleteEffects: []*messagespb.UpsertDeleteEffect{valid, second}}, count)
			for _, filtered := range []bool{false, true} {
				entry, err := ReadTransformLogEntry(t.Context(), raw, TransformEntryOption{DeleteFilter: func(int64, uint64) bool { return !filtered }})
				require.Error(t, err)
				require.Nil(t, entry, "no prefix may escape even if it passed validation")
			}
		})
	}
}

func TestReadTransformLogEntryPreservesReadError(t *testing.T) {
	injected := merr.Wrap(merr.ErrIoPermissionDenied, "projection denied")
	patch := mockey.Mock(message.ReadInsertOrUpsertProjection).To(func(context.Context, message.BasicMessage) (*message.InsertOrUpsertProjection, error) {
		return nil, injected
	}).Build()
	defer patch.UnPatch()
	entry, err := ReadTransformLogEntry(t.Context(), transformEffectsMessage(&message.UpsertMessageBody{}, 1), TransformEntryOption{})
	require.ErrorIs(t, err, injected)
	require.Nil(t, entry)
}

func TestReadTransformLogEntryLegacyDeleteValidation(t *testing.T) {
	for _, count := range []int64{0, -1} {
		msg := message.NewDeleteMessageBuilderV1().WithVChannel("v1").WithHeader(&message.DeleteMessageHeader{}).WithBody(&msgpb.DeleteRequest{PartitionID: 2, NumRows: count}).MustBuildMutable().WithTimeTick(10).IntoImmutableMessage(walimplstest.NewTestMessageID(1))
		entry, err := ReadTransformLogEntry(t.Context(), msg, TransformEntryOption{})
		if count < 0 {
			require.Error(t, err)
			require.Nil(t, entry)
		} else {
			require.NoError(t, err)
			require.Nil(t, entry.GetDelete().GetBlocks()[0].PrimaryKeys)
		}
	}
}
