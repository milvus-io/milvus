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

package dml

import (
	"context"
	"errors"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestSplitWriteRetriesOnlyRejectedPhysicalTransactions(t *testing.T) {
	var msgs []message.MutableMessage
	for _, ch := range []string{"s", "s", "u"} {
		msgs = append(msgs, message.NewInsertMessageBuilderV2().WithHeader(&message.InsertMessageHeaderV2{}).WithBody(&messagespb.InsertMessageBody{}).WithVChannel(ch).MustBuildMutable())
	}
	r := &splitWriteRows{}
	require.True(t, r.include("s", 0))
	require.True(t, r.include("u", 1))
	require.True(t, r.include("s", 2))
	for _, failure := range []error{status.NewRoutingStale("tag"), status.NewShardFenced("source")} {
		resp := types.AppendResponses{Responses: []types.AppendResponse{{Error: failure}, {Error: failure}, {}}}
		rejected, err := splitRejections(msgs, resp)
		require.NoError(t, err)
		require.Equal(t, map[string]bool{"s": true}, rejected)
	}
	r.retry(map[string]bool{"s": true})
	require.True(t, r.include("t1", 0))
	require.False(t, r.include("u", 1))
	require.True(t, r.include("t2", 2))
	r.retry(map[string]bool{"t2": true})
	require.False(t, r.include("child-of-t1", 0))
	require.True(t, r.include("child-of-t2", 2))
	require.True(t, ((*splitWriteRows)(nil)).include("other", 1))
	ambiguous := errors.New("transport disconnected")
	for _, test := range []struct {
		response []types.AppendResponse
		want     error
	}{
		{[]types.AppendResponse{{Error: status.NewShardFenced("source")}, {Error: status.NewShardFenced("source")}, {Error: ambiguous}}, ambiguous},
		{[]types.AppendResponse{{Error: status.NewRoutingStale("source")}, {}, {}}, merr.ErrServiceWriteOutcomeUnknown},
	} {
		rejected, err := splitRejections(msgs, types.AppendResponses{Responses: test.response})
		require.Empty(t, rejected)
		require.ErrorIs(t, err, test.want)
	}
	_, err := splitRejections(msgs, types.AppendResponses{})
	require.Error(t, err)
	rejected, err := splitRejections(msgs, types.NewAppendResponseN(3))
	require.NoError(t, err)
	require.Empty(t, rejected)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = refreshSplitRoute(ctx, nil, 9, 20)
	require.ErrorIs(t, err, context.Canceled)
	cache := NewMockCache(t)
	info := &collectionInfo{CollID: 9, VChannels: []string{"t1", "t2"}}
	cache.EXPECT().RemoveCollectionsByID(mock.Anything, int64(9)).Return(nil).Once()
	cache.EXPECT().GetCollectionInfo(mock.Anything, "", "", int64(9)).Return(info, nil).Once()
	got, err := refreshSplitRoute(t.Context(), cache, 9, 0)
	require.NoError(t, err)
	require.Same(t, info, got)
}

type splitRefusalWAL struct {
	streaming.WALAccesser
	append func([]message.MutableMessage) types.AppendResponses
}

func (w *splitRefusalWAL) AppendMessages(_ context.Context, msgs ...message.MutableMessage) types.AppendResponses {
	return w.append(msgs)
}
func (w *splitRefusalWAL) AppendMessagesWithOptions(_ context.Context, msgs []message.MutableMessage, _ ...streaming.AppendOption) types.AppendResponses {
	return w.append(msgs)
}

// Exercise the normal task and packer before and after a source fence. Both
// children's messages go to one WAL transaction while the sibling can commit.
func TestMutationsRepackAfterSourceFence(t *testing.T) {
	mq := &paramtable.Get().MQCfg.Type
	previous := mq.SwapTempValue("pulsar")
	t.Cleanup(func() { mq.SwapTempValue(previous) })
	names := []string{"s", "u", "a", "b"}
	info := []*etcdpb.CollectionShardInfo{{State: etcdpb.ShardState_ShardPreparingSplit}, {Residues: []uint32{1, 3}}, {State: etcdpb.ShardState_ShardPreparingTarget, PhysicalWriteVchannel: "s", Residues: []uint32{0}}, {State: etcdpb.ShardState_ShardPreparingTarget, PhysicalWriteVchannel: "s", Residues: []uint32{2}}}
	table, err := routing.Compile(names, info, 4)
	require.NoError(t, err)
	preparing := routing.NewWriteRoute(table)
	active, err := routing.Compile([]string{"u", "a", "b"}, []*etcdpb.CollectionShardInfo{{Residues: []uint32{1, 3}}, {Residues: []uint32{0}}, {Residues: []uint32{2}}}, 4)
	require.NoError(t, err)
	final := routing.NewWriteRoute(active)
	ids := make([]int64, 32)
	for i := range ids {
		ids[i] = int64(100 + i)
	}
	for _, operation := range []string{"insert", "keyed insert", "upsert", "delete"} {
		t.Run(operation, func(t *testing.T) {
			ut := partialUpdateCASRealPackTestTask(t, ids, ids, ids)
			cache := NewMockCache(t)
			cache.EXPECT().GetPartitionID(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(int64(12), nil).Maybe()
			cache.EXPECT().RemoveCollectionsByID(mock.Anything, ut.collectionID).Return(nil).Once()
			cache.EXPECT().GetCollectionInfo(mock.Anything, "", "", ut.collectionID).Return(&collectionInfo{CollID: ut.collectionID, VChannels: final.Channels, WriteRoute: final}, nil).Once()
			alloc := mockey.Mock((*allocator.IDAllocator).Alloc).Return(int64(1000), int64(2000), nil).Build()
			defer alloc.UnPatch()
			committed := make(map[message.MessageType][]int64)
			var attempt int
			wal := &splitRefusalWAL{append: func(msgs []message.MutableMessage) types.AppendResponses {
				seen := make(map[string]bool)
				result := types.NewAppendResponseN(len(msgs))
				for i, msg := range msgs {
					var pks []int64
					var ord *uint32
					var label string
					switch msg.MessageType() {
					case message.MessageTypeInsert:
						wire := message.MustAsMutableInsertMessageV2(msg)
						pks = wire.MustBody().GetRows().GetPrimaryKeys().GetIntId().GetData()
						ord = wire.Header().SplitTargetOrdinal
						label = wire.Header().GetSplitTargetVchannel()
					case message.MessageTypeUpsert:
						wire := message.MustAsMutableUpsertMessageV2(msg)
						pks = wire.MustBody().GetRows().GetPrimaryKeys().GetIntId().GetData()
						ord = wire.Header().SplitTargetOrdinal
						label = wire.Header().GetSplitTargetVchannel()
						var delPKs []int64
						for _, effect := range wire.MustBody().GetDeleteEffects() {
							delPKs = append(delPKs, effect.GetPrimaryKeys().GetIntId().GetData()...)
						}
						require.Equal(t, pks, delPKs)
					case message.MessageTypeDelete:
						wire := message.MustAsMutableDeleteMessageV1(msg)
						pks = wire.MustBody().PrimaryKeys.GetIntId().GetData()
						ord = wire.Header().SplitTargetOrdinal
						label = wire.Header().GetSplitTargetVchannel()
					}
					require.NotEmpty(t, pks)
					for _, pk := range pks {
						h, err := typeutil.Hash32Int64(pk)
						require.NoError(t, err)
						want := active.LocateByHash(h).LogicalVChannel
						seen[want] = true
						if attempt == 0 && want != "u" {
							require.Equal(t, "s", msg.VChannel())
							require.Equal(t, want, label)
							require.NotNil(t, ord)
							require.Equal(t, table.LocateByHash(h).SplitTargetOrdinal, *ord)
							result.Responses[i].Error = status.NewShardFenced("retry on active children")
							continue
						}
						require.Nil(t, ord)
						require.Equal(t, want, msg.VChannel())
						if attempt == 1 && want == "u" {
							require.Equal(t, "keyed insert", operation)
							continue
						}
						committed[msg.MessageType()] = append(committed[msg.MessageType()], pk)
					}
				}
				require.True(t, seen["a"])
				require.True(t, seen["b"])
				require.Equal(t, attempt == 0 || operation == "keyed insert", seen["u"])
				attempt++
				return result
			}}
			p := mockey.Mock(streaming.WAL).Return(wal).Build()
			defer p.UnPatch()
			switch operation {
			case "insert", "keyed insert":
				it := &InsertTask{baseTask: baseTask{MetaCache: cache}, ctx: t.Context(), collectionID: ut.collectionID, vChannels: names, writeRoute: preparing, schema: ut.schema.CollectionSchema, insertMsg: ut.upsertMsg.InsertMsg, result: ut.result}
				if operation == "keyed insert" {
					it.idempotencyEnabled = true
					it.idempotencyKey = "same-operation"
				}
				require.NoError(t, it.Execute(t.Context()))
				require.NoError(t, merr.Error(it.result.Status))
			case "upsert":
				ut.MetaCache = cache
				ut.vChannels = names
				ut.writeRoute = preparing
				ut.req.PartialUpdate = false
				ut.partialState = nil
				ut.partialUpdateCASGroups = nil
				require.NoError(t, ut.Execute(t.Context()))
			case "delete":
				dt := &DeleteTask{baseTask: baseTask{MetaCache: cache}, ctx: t.Context(), ts: 123, collectionID: ut.collectionID, req: &milvuspb.DeleteRequest{CollectionName: "c", Expr: "pk >= 100"}, vChannels: preparing.Channels, writeRoute: preparing, primaryKeys: partialUpdateCASIDs(ids), idAllocator: &mockIDAllocatorInterface{}}
				require.NoError(t, dt.Execute(t.Context()))
				require.EqualValues(t, len(ids), dt.count)
			}
			require.Equal(t, 2, attempt)
			switch operation {
			case "insert", "keyed insert":
				require.ElementsMatch(t, ids, committed[message.MessageTypeInsert])
			case "upsert":
				require.ElementsMatch(t, ids, committed[message.MessageTypeUpsert])
			case "delete":
				require.ElementsMatch(t, ids, committed[message.MessageTypeDelete])
			}
		})
	}
}
