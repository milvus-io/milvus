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
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestUpdateEntrySplitRequestOwnsPayloadAtCommit(t *testing.T) {
	for _, scope := range []int64{-1, 10} {
		for _, varchar := range []bool{false, true} {
			for _, version := range []*int32{nil, proto.Int32(0), proto.Int32(7)} {
				var bodies []*messagespb.UpdateMessageBody
				var messages []message.ImmutableMessage
				for i := 0; i < 2; i++ {
					ids := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{int64(i + 1)}}}}
					if varchar {
						ids = &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{[]string{"alice", "bob"}[i]}}}}
					}
					body := &messagespb.UpdateMessageBody{PrimaryKeys: ids, Assignments: []*messagespb.UpdateAssignment{
						{FieldId: 105, Literal: &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 18}}}}},
						{FieldId: 106, Literal: &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_SetNull{SetNull: true}}},
					}}
					msg := message.NewUpdateMessageBuilderV2().WithVChannel("v1").WithHeader(&messagespb.UpdateMessageHeader{CollectionId: 1, PartitionId: scope, SchemaVersion: version}).WithBody(body).MustBuildMutable().WithTimeTick(uint64(90 + i)).WithLastConfirmed(walimplstest.NewTestMessageID(89)).IntoImmutableMessage(walimplstest.NewTestMessageID(int64(90 + i)))
					bodies = append(bodies, proto.Clone(body).(*messagespb.UpdateMessageBody))
					messages = append(messages, msg)
				}
				entry := BuildTransformLogEntry(newTestTxnMessage(t, 100, messages...), TransformEntryOption{})
				require.Equal(t, uint64(100), entry.GetTimeTick())
				require.Nil(t, entry.GetDelete())
				require.Len(t, entry.GetUpdate().GetBlocks(), 2)
				for i, b := range entry.GetUpdate().GetBlocks() {
					require.Equal(t, scope, b.GetPartitionId())
					require.Equal(t, version, b.SchemaVersion)
					require.True(t, proto.Equal(bodies[i], &messagespb.UpdateMessageBody{PrimaryKeys: b.PrimaryKeys, Assignments: b.Assignments}))
					source := message.MustAsImmutableUpdateMessageV2(messages[i])
					source.MustBody().Assignments[0].FieldId = 999
					require.EqualValues(t, 105, b.Assignments[0].FieldId)
					if source.Header().SchemaVersion != nil {
						*source.Header().SchemaVersion = 123
						require.Equal(t, *version, b.GetSchemaVersion())
					}
				}
				wire, err := proto.Marshal(entry)
				require.NoError(t, err)
				decoded := &streamingpb.TransformLogEntry{}
				require.NoError(t, proto.Unmarshal(wire, decoded))
				require.True(t, proto.Equal(entry, decoded))
			}
		}
	}
}

func TestDeleteEntryEncodingUnchanged(t *testing.T) {
	entry := BuildTransformLogEntry(newTestDeleteMessage(t, 100, 10, 1, 2), TransformEntryOption{})
	expected := &streamingpb.TransformLogEntry{TimeTick: 100, Entry: &streamingpb.TransformLogEntry_Delete{Delete: &streamingpb.TransformDeleteEntry{Blocks: []*streamingpb.TransformDeleteBlock{{PartitionId: 10, PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2}}}}}}}}}
	actual, err := proto.Marshal(entry)
	require.NoError(t, err)
	want, err := proto.Marshal(expected)
	require.NoError(t, err)
	require.Equal(t, want, actual)
	require.Nil(t, entry.GetUpdate())
}

func TestDurabilityMixedTxnNoPartialResult(t *testing.T) {
	d := newTestDeleteMessage(t, 22, 10, 1)
	u := message.NewUpdateMessageBuilderV2().WithVChannel("v1").WithHeader(&messagespb.UpdateMessageHeader{
		CollectionId: 1, PartitionId: 10, SchemaVersion: proto.Int32(7),
	}).WithBody(&messagespb.UpdateMessageBody{
		PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{2}}}},
		Assignments: []*messagespb.UpdateAssignment{{FieldId: 105, Literal: &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_SetNull{SetNull: true}}}},
	}).MustBuildMutable().WithTimeTick(23).WithLastConfirmed(walimplstest.NewTestMessageID(21)).IntoImmutableMessage(walimplstest.NewTestMessageID(23))
	for _, bodies := range [][]message.ImmutableMessage{{d, u}, {u, d}} {
		txn := newTestTxnMessage(t, 100, bodies...)
		for _, opt := range []TransformEntryOption{{}, {DeleteFilter: func(int64, uint64) bool { return false }}} {
			e, err := ReadTransformLogEntry(t.Context(), txn, opt)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			require.ErrorContains(t, err, "mixed DELETE and UPDATE")
			require.Nil(t, e)
		}
	}
}

func TestRangeMutationEffectsOptionalVisitors(t *testing.T) {
	ctx := t.Context()
	require.NoError(t, RangeMutationEffects(ctx, nil, nil, nil))
	del := newTestDeleteMessage(t, 22, 10, 1)
	update := message.NewUpdateMessageBuilderV2().WithVChannel("v1").
		WithHeader(&messagespb.UpdateMessageHeader{CollectionId: 1, PartitionId: 10}).
		WithBody(&messagespb.UpdateMessageBody{}).MustBuildMutable().WithTimeTick(23).
		WithLastConfirmed(walimplstest.NewTestMessageID(21)).IntoImmutableMessage(walimplstest.NewTestMessageID(23))
	txn := newTestTxnMessage(t, 100, del, update)
	var deletes, updates int
	require.NoError(t, RangeMutationEffects(ctx, txn, func(int64, *schemapb.IDs) { deletes++ }, nil))
	require.NoError(t, RangeMutationEffects(ctx, txn, nil, func(*messagespb.UpdateMessageHeader, *messagespb.UpdateMessageBody) { updates++ }))
	require.Equal(t, 1, deletes)
	require.Equal(t, 1, updates)
	malformed := struct{ message.ImmutableMessage }{txn}
	require.ErrorIs(t, RangeMutationEffects(ctx, malformed, nil, nil), merr.ErrDataIntegrity)
}
