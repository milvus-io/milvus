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
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestOperationEncodingSummaryPaginationAndRestore(t *testing.T) {
	paramtable.Init()
	key := paramtable.Get().ProxyCfg.PKUpdateEnabled.Key
	defer paramtable.Get().Reset(key)
	for _, enabled := range []bool{false, true} {
		t.Run(strconv.FormatBool(enabled), func(t *testing.T) {
			require.NoError(t, paramtable.Get().Save(key, strconv.FormatBool(enabled)))
			m, store := newTransformTestManagerWithStore(t)
			body := &messagespb.UpdateMessageBody{
				PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{42}}}},
				Assignments: []*messagespb.UpdateAssignment{{FieldId: 105, Literal: &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_SetNull{SetNull: true}}}},
			}
			update := message.NewUpdateMessageBuilderV2().WithVChannel("v1").WithHeader(&messagespb.UpdateMessageHeader{CollectionId: 1, SchemaVersion: proto.Int32(7), PartitionId: 10}).WithBody(body).MustBuildMutable().WithTimeTick(110).WithLastConfirmed(rmq.NewRmqID(100)).IntoImmutableMessage(rmq.NewRmqID(110))
			m.ObserveMessage(t.Context(), newTestDeleteMessage(t, "v1", 100, 10, 42))
			m.ObserveMessage(t.Context(), update)
			m.ObserveMessage(t.Context(), newTestDeleteMessage(t, "v1", 120, 10, 73))
			encoded := make([]*streamingpb.TransformLogEntry, len(m.pending))
			for i, staged := range m.pending {
				encoded[i] = staged.entry
			}
			require.NotNil(t, encoded[0].GetDelete())
			require.Nil(t, encoded[0].GetUpdate())
			require.Nil(t, encoded[1].GetDelete())
			require.True(t, proto.Equal(body, &messagespb.UpdateMessageBody{PrimaryKeys: encoded[1].GetUpdate().GetBlocks()[0].PrimaryKeys, Assignments: encoded[1].GetUpdate().GetBlocks()[0].Assignments}))
			require.NotNil(t, encoded[2].GetDelete())
			require.Nil(t, encoded[2].GetUpdate())
			check := func(m *Manager) {
				after := uint64(0)
				var total uint64
				for i, tt := range []uint64{100, 110, 120} {
					b, err := m.ReadTransform(t.Context(), "v1", after, 120, ReadLimits{MaxRows: 1})
					require.NoError(t, err)
					require.Len(t, b.Entries, 1)
					e := b.Entries[0]
					require.Equal(t, tt, e.GetTimeTick())
					require.Equal(t, uint64(proto.Size(encoded[i])), b.Bytes)
					if i == 1 {
						require.True(t, proto.Equal(body, &messagespb.UpdateMessageBody{PrimaryKeys: e.GetUpdate().GetBlocks()[0].PrimaryKeys, Assignments: e.GetUpdate().GetBlocks()[0].Assignments}))
					} else {
						require.NotNil(t, e.GetDelete().GetBlocks()[0])
					}
					total += b.Bytes
					after = b.CoveredThrough
				}
				require.Equal(t, total, m.TransformStats("v1", 0, 120).Bytes)
			}
			check(m)
			require.NoError(t, paramtable.Get().Save(key, strconv.FormatBool(!enabled)))
			require.NoError(t, persistSummary(t.Context(), m))
			sections, _, err := store.ReadChunk(t.Context(), 0, store.Term())
			require.NoError(t, err)
			require.Len(t, sections["v1"].Transform, 3)
			for i, r := range encoded {
				require.True(t, proto.Equal(r, sections["v1"].Transform[i]))
			}
			restored := newTestManager(t, store, 1<<30)
			require.NoError(t, restored.Restore(t.Context()))
			check(restored)
		})
	}
}

func TestUpdateSplitRequestReadKeepsCommitWhole(t *testing.T) {
	m, store := newTransformTestManagerWithStore(t)
	source := message.AsImmutableTxnMessage(newTestIdempotentTxnMessage(t, "v1", 100, "", [][]int64{{1}, {2}}))
	builder := message.NewImmutableTxnMessageBuilder(message.MustAsImmutableBeginTxnMessageV2(source.Begin()))
	for i := int64(1); i <= 2; i++ {
		body := &messagespb.UpdateMessageBody{PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{i}}}}, Assignments: []*messagespb.UpdateAssignment{{FieldId: 105, Literal: &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_SetNull{SetNull: true}}}}}
		msg := message.NewUpdateMessageBuilderV2().WithVChannel("v1").WithHeader(&messagespb.UpdateMessageHeader{CollectionId: 1, SchemaVersion: proto.Int32(7), PartitionId: 10}).WithBody(body).MustBuildMutable().WithTimeTick(uint64(90 + i)).WithLastConfirmed(rmq.NewRmqID(89)).IntoImmutableMessage(rmq.NewRmqID(90 + i))
		builder.Add(msg)
	}
	txn, err := builder.Build(message.MustAsImmutableCommitTxnMessageV2(source.Commit()))
	require.NoError(t, err)
	m.ObserveMessage(t.Context(), txn)
	m.ObserveMessage(t.Context(), newTestDeleteMessage(t, "v1", 110, 10, 3))
	check := func(m *Manager) {
		batch, err := m.ReadTransform(t.Context(), "v1", 0, 110, ReadLimits{MaxRows: 1, MaxBytes: 1})
		require.NoError(t, err)
		require.Len(t, batch.Entries, 1)
		require.Equal(t, txn.TimeTick(), batch.CoveredThrough)
		entry := batch.Entries[0]
		require.Nil(t, entry.GetDelete())
		require.Len(t, entry.GetUpdate().GetBlocks(), 2)
		for i, b := range entry.GetUpdate().GetBlocks() {
			require.Equal(t, []int64{int64(i + 1)}, b.GetPrimaryKeys().GetIntId().GetData())
			require.EqualValues(t, 7, b.GetSchemaVersion())
			require.EqualValues(t, 10, b.GetPartitionId())
		}
		keys, size := transformEntrySize(entry)
		require.EqualValues(t, 2, keys)
		require.Equal(t, size, batch.Bytes)
		next, err := m.ReadTransform(t.Context(), "v1", batch.CoveredThrough, 110, ReadLimits{MaxRows: 1})
		require.NoError(t, err)
		require.Len(t, next.Entries, 1)
		require.NotNil(t, next.Entries[0].GetDelete())
		require.Equal(t, uint64(110), next.CoveredThrough)
	}
	check(m)
	sc := m.seal()
	require.NotNil(t, sc)
	check(m)
	require.NoError(t, m.writeChunk(t.Context(), sc))
	require.NoError(t, persistSummary(t.Context(), m))
	check(m)
	restored := newTestManager(t, store, 1<<30)
	require.NoError(t, restored.Restore(t.Context()))
	check(restored)
}
