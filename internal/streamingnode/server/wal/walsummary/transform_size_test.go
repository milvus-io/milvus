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

package walsummary

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
)

func schemaLookupUpdate(tt uint64, version int32) message.ImmutableMessage {
	return message.NewUpdateMessageBuilderV2().WithVChannel("p_1v0").
		WithHeader(&messagespb.UpdateMessageHeader{CollectionId: 1, PartitionId: 10, SchemaVersion: proto.Int32(version)}).
		WithBody(&messagespb.UpdateMessageBody{
			PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}},
			Assignments: []*messagespb.UpdateAssignment{{FieldId: 105, Literal: &schemapb.UpdateLiteral{
				Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 18}}},
			}}},
		}).MustBuildMutable().WithTimeTick(tt).WithLastConfirmed(rmq.NewRmqID(int64(tt - 1))).IntoImmutableMessage(rmq.NewRmqID(int64(tt)))
}

func requireSchemaLookupUpdate(t *testing.T, e *streamingpb.TransformLogEntry, tt uint64) {
	t.Helper()
	require.Equal(t, tt, e.GetTimeTick())
	require.Len(t, e.GetUpdate().GetBlocks(), 1, "mutation body missing")
	b := e.GetUpdate().Blocks[0]
	require.EqualValues(t, 10, b.GetPartitionId())
	require.EqualValues(t, 7, b.GetSchemaVersion())
	require.Equal(t, []int64{1}, b.GetPrimaryKeys().GetIntId().GetData())
	require.Len(t, b.Assignments, 1)
	require.EqualValues(t, 105, b.Assignments[0].GetFieldId())
	require.EqualValues(t, 18, b.Assignments[0].GetLiteral().GetScalarValue().GetLongData())
}

func TestUpdateSummaryAndLiveBytes(t *testing.T) {
	for _, stage := range []bool{true, false} {
		for _, live := range []bool{true, false} {
			m := NewManager(ManagerConfig{})
			if !stage {
				m.durableFrontiers["p_1v0"] = 100
			}
			stream := &DispatchStream{changed: make(chan struct{})}
			sub := &dispatchSubscription{stream: stream, ctx: t.Context(), live: live}
			m.transformSubscribers = map[string]map[*dispatchSubscription]struct{}{"p_1v0": {sub: {}}}
			m.ObserveMessage(t.Context(), schemaLookupUpdate(100, 7))
			q := sub.pending
			bytes := stream.pendingBytes
			if live {
				q = stream.outgoing
				bytes = stream.outgoingBytes
			}
			require.Len(t, q, 1)
			entry := q[0].event.Entry
			requireSchemaLookupUpdate(t, entry, 100)
			wire, err := proto.Marshal(entry)
			require.NoError(t, err)
			require.Equal(t, len(wire)+32, bytes)
			require.Equal(t, len(wire)+32, q[0].size)
			rows, size := transformEntrySize(entry)
			require.EqualValues(t, 1, rows)
			require.EqualValues(t, len(wire), size)
			if stage {
				points := m.pendingTransformPrefix["p_1v0"]
				require.Len(t, points, 1)
				require.EqualValues(t, len(wire), points[0].cumBytes)
				require.EqualValues(t, 1, points[0].cumRows)
				require.Same(t, m.pending[0].entry, entry)
			} else {
				require.Empty(t, m.pendingTransformPrefix)
				require.Empty(t, m.pending)
			}
			m.ObserveQueryBarrier("p_1v0", 110)
			if live {
				require.Equal(t, len(wire)+64, stream.outgoingBytes)
			} else {
				require.Equal(t, len(wire)+32, stream.pendingBytes)
				require.EqualValues(t, 110, sub.through)
			}
		}
	}
}

func TestTransformFooterBytes(t *testing.T) {
	ctx := t.Context()
	m, store := newTransformTestManagerWithStore(t)
	m.ObserveMessage(ctx, schemaLookupUpdate(100, 7))
	m.ObserveMessage(ctx, newTestDeleteMessage(t, "other", 105, 10, 1))
	m.ObserveMessage(ctx, newTestDeleteMessage(t, "p_1v0", 110, 10, 2, 3))
	sealed := m.seal()
	require.NoError(t, m.writeChunk(ctx, sealed))
	sections, footer, err := store.ReadChunk(ctx, sealed.Generation, store.Term())
	require.NoError(t, err)
	require.Len(t, footer.GetChunks(), 2)

	// ReadChunk sorts decoded records. Verify ordering and payload on disk before that sort.
	raw, err := store.chunkManager.Read(ctx, buildChunkKey(store.chunkManager, store.PChannel(), sealed.Generation, store.Term()))
	require.NoError(t, err)
	index := vchannelChunkIndex(chunkIndexEntryFromFooter(footer, 0), "p_1v0")
	ref := index.GetTransform().GetRef()
	require.NotNil(t, ref)
	require.LessOrEqual(t, ref.GetOffset(), uint64(len(raw)))
	require.LessOrEqual(t, ref.GetLength(), uint64(len(raw))-ref.GetOffset())
	var section streamingpb.VChannelSummaryTransformSection
	require.NoError(t, proto.Unmarshal(raw[ref.GetOffset():ref.GetOffset()+ref.GetLength()], &section))
	require.Len(t, section.Records, 2)
	requireSchemaLookupUpdate(t, section.Records[0], 100)
	deleted := section.Records[1]
	require.EqualValues(t, 110, deleted.GetTimeTick())
	require.Len(t, deleted.GetDelete().GetBlocks(), 1)
	block := deleted.GetDelete().Blocks[0]
	require.EqualValues(t, 10, block.GetPartitionId())
	require.Equal(t, []int64{2, 3}, block.GetPrimaryKeys().GetIntId().GetData())

	for _, index := range footer.GetChunks() {
		var expected uint64
		for _, entry := range sections[index.GetVchannel()].Transform {
			wire, err := proto.Marshal(entry)
			require.NoError(t, err)
			expected += uint64(len(wire))
		}
		require.Equal(t, expected, index.GetTransform().GetTotalSize(), "wrong per-channel transform bytes")
	}
	// Re-encode without the sealed totals, before the store can reuse the original footer.
	_, retry, err := marshalChunk(store.PChannel(), sealed.Generation, store.Term(), sections, sealed.Coverage)
	require.NoError(t, err)
	require.True(t, proto.Equal(footer, retry), "fallback footer differs from sealed footer")
}
