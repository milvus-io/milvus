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
	"slices"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mq/msgstream"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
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
	_, err = refreshSplitRoute(ctx, nil, 9, 20, 0)
	require.ErrorIs(t, err, context.Canceled)
	cache := NewMockCache(t)
	info := &collectionInfo{CollID: 9, VChannels: []string{"t1", "t2"}}
	cache.EXPECT().RemoveCollectionsByID(mock.Anything, int64(9)).Return(nil).Once()
	cache.EXPECT().GetCollectionInfo(mock.Anything, "", "", int64(9)).Return(info, nil).Once()
	got, err := refreshSplitRoute(t.Context(), cache, 9, 0, 0)
	require.NoError(t, err)
	require.Same(t, info, got)
}

type splitRefusalWAL struct {
	streaming.WALAccesser
	schemaClient streaming.SchemaClient
	append       func([]message.MutableMessage) types.AppendResponses
}

func (w *splitRefusalWAL) SchemaClient() streaming.SchemaClient {
	if w.schemaClient != nil {
		return w.schemaClient
	}
	return &testNoopSplitSchemaClient{}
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
	info := []*etcdpb.CollectionShardInfo{{State: etcdpb.ShardState_ShardSplitSourcePreparing}, {Residues: []uint32{1, 3}}, {State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{0}}, {State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{2}}}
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
	for _, operation := range []string{"insert", "upsert", "delete"} {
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
					splitTarget := message.SplitTargetOf(msg)
					switch msg.MessageType() {
					case message.MessageTypeInsert:
						wire := message.MustAsMutableInsertMessageV2(msg)
						pks = wire.MustBody().GetRows().GetPrimaryKeys().GetIntId().GetData()
					case message.MessageTypeUpsert:
						wire := message.MustAsMutableUpsertMessageV2(msg)
						pks = wire.MustBody().GetRows().GetPrimaryKeys().GetIntId().GetData()
						var delPKs []int64
						for _, effect := range wire.MustBody().GetDeleteEffects() {
							delPKs = append(delPKs, effect.GetPrimaryKeys().GetIntId().GetData()...)
						}
						require.Equal(t, pks, delPKs)
					case message.MessageTypeDelete:
						wire := message.MustAsMutableDeleteMessageV1(msg)
						pks = wire.MustBody().PrimaryKeys.GetIntId().GetData()
					}
					require.NotEmpty(t, pks)
					for _, pk := range pks {
						h, err := typeutil.Hash32Int64(pk)
						require.NoError(t, err)
						want := active.LocateByHash(h).LogicalVChannel
						seen[want] = true
						if attempt == 0 && want != "u" {
							require.Equal(t, "s", msg.VChannel())
							require.NotNil(t, splitTarget)
							require.Equal(t, want, splitTarget.GetVchannel())
							require.Equal(t, table.LocateByHash(h).SplitTargetOrdinal, splitTarget.GetOrdinal())
							result.Responses[i].Error = status.NewShardFenced("retry on active children")
							continue
						}
						require.Nil(t, splitTarget)
						require.Equal(t, want, msg.VChannel())
						committed[msg.MessageType()] = append(committed[msg.MessageType()], pk)
					}
				}
				require.True(t, seen["a"])
				if operation != "delete" || attempt > 0 {
					require.True(t, seen["b"])
				} else {
					// Delete sends at most one message per physical vchannel ("s") per wave,
					// so once wave 0 hits ShardFenced on "s" for "a", wave 1 ("b" on "s")
					// is held back and repacked directly onto "b" after route refresh.
					require.False(t, seen["b"])
				}
				require.Equal(t, attempt == 0, seen["u"])
				attempt++
				return result
			}}
			p := mockey.Mock(streaming.WAL).Return(wal).Build()
			defer p.UnPatch()
			switch operation {
			case "insert":
				it := &InsertTask{baseTask: baseTask{MetaCache: cache}, ctx: t.Context(), collectionID: ut.collectionID, vChannels: names, writeRoute: preparing, schema: ut.schema.CollectionSchema, insertMsg: ut.upsertMsg.InsertMsg, result: ut.result}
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
			case "insert":
				require.ElementsMatch(t, ids, committed[message.MessageTypeInsert])
			case "upsert":
				require.ElementsMatch(t, ids, committed[message.MessageTypeUpsert])
			case "delete":
				require.ElementsMatch(t, ids, committed[message.MessageTypeDelete])
			}
		})
	}
}

// Run one ARRAY_APPEND through the ordinary Strong read, field merge, packer,
// split result accounting and retry loop. The WAL boundary distinguishes a
// definitely refused source transaction from a lost reply to a committed one.
func TestSplitRelativeUpdateHonorsCommitOutcome(t *testing.T) {
	names := []string{"s", "u", "a", "b"}
	preparing, err := routing.Compile(names, []*etcdpb.CollectionShardInfo{
		{State: etcdpb.ShardState_ShardSplitSourcePreparing},
		{Residues: []uint32{1, 3}},
		{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{0}},
		{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{2}},
	}, 4)
	require.NoError(t, err)
	active, err := routing.Compile([]string{"u", "a", "b"}, []*etcdpb.CollectionShardInfo{
		{Residues: []uint32{1, 3}}, {Residues: []uint32{0}}, {Residues: []uint32{2}},
	}, 4)
	require.NoError(t, err)
	keys := map[string]int64{}
	for pk := int64(1); len(keys) < 3; pk++ {
		hash, err := typeutil.Hash32Int64(pk)
		require.NoError(t, err)
		keys[active.LocateByHash(hash).LogicalVChannel] = pk
	}
	ids := []int64{keys["u"], keys["a"], keys["b"]}
	for _, tc := range []struct {
		name     string
		response error
		wantErr  error
	}{
		{"fence", status.NewShardFenced("source"), nil},
		{"stale", status.NewRoutingStale("source"), nil},
		{"lost reply", context.DeadlineExceeded, context.DeadlineExceeded},
		{"unknown commit", status.NewTransactionNotFound(42), merr.ErrServiceWriteOutcomeUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := partialUpdateAutoIDInsertTestTask(t, false)
			pkField := task.schema.Fields[0]
			pkField.AutoID = false
			tags := arrayIntFieldSchema("tags", false, 16)
			task.schema = mustNewSchemaInfo(&schemapb.CollectionSchema{Name: task.req.CollectionName, Fields: []*schemapb.FieldSchema{pkField, tags}})
			task.vChannels, task.writeRoute = names, routing.NewWriteRoute(preparing)
			task.req.NumRows = uint32(len(ids))
			task.upsertMsg.InsertMsg.NumRows = uint64(len(ids))
			task.req.FieldsData = []*schemapb.FieldData{partialUpdateCASPKFieldData(ids), arrayLongFieldData("tags", [][]int64{{42}, {42}, {42}})}
			task.req.FieldOps = []*schemapb.FieldPartialUpdateOp{{FieldName: "tags", Op: schemapb.FieldPartialUpdateOp_ARRAY_APPEND}}
			task.upsertMsg.InsertMsg.FieldsData = task.req.FieldsData
			task.partialUpdateOriginalFields = cloneFieldDataList(task.req.FieldsData)
			plans, _, err := resolveFieldPartialUpdateOps(task.req, task.schema)
			require.NoError(t, err)
			task.fieldPartialUpdatePlans = plans
			cache := NewMockCache(t)
			task.MetaCache = cache
			cache.EXPECT().GetPartitionID(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(int64(12), nil).Maybe()
			cache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(task.collectionID, nil).Maybe()
			if tc.wantErr == nil {
				route := routing.NewWriteRoute(active)
				cache.EXPECT().RemoveCollectionsByID(mock.Anything, task.collectionID).Return(nil).Once()
				cache.EXPECT().GetCollectionInfo(mock.Anything, "", "", task.collectionID).Return(&collectionInfo{CollID: task.collectionID, VChannels: route.Channels, WriteRoute: route}, nil).Once()
			}
			next := int64(1000)
			alloc := mockey.Mock((*allocator.IDAllocator).Alloc).To(func(_ *allocator.IDAllocator, count uint32) (int64, int64, error) {
				begin := next
				next += int64(count)
				return begin, next, nil
			}).Build()
			defer alloc.UnPatch()
			wal := newPartialUpdateCASTestWAL(t, 9)
			old := streaming.WAL()
			streaming.SetWALForTest(wal)
			defer streaming.SetWALForTest(old)
			stored := make(map[int64][]int64)
			var reads [][]int64
			read := mockey.Mock(retrieveByPKs).To(func(_ context.Context, _ *UpsertTask, requested *schemapb.IDs, _ []string) (*milvuspb.QueryResults, segcore.StorageCost, error) {
				pks := requested.GetIntId().Data
				reads = append(reads, slices.Clone(pks))
				rows := make([][]int64, len(pks))
				for i, pk := range pks {
					rows[i] = slices.Clone(stored[pk])
				}
				for _, proof := range task.partialUpdateCASGroups {
					proof.ReadTs = uint64(100 + len(reads))
				}
				field := arrayLongFieldData("tags", rows)
				field.FieldId = tags.FieldID
				return &milvuspb.QueryResults{Status: merr.Success(), FieldsData: []*schemapb.FieldData{partialUpdateCASPKFieldData(pks), field}}, segcore.StorageCost{}, nil
			}).Build()
			defer read.UnPatch()
			var commits []int64
			wal.appendHook = func(_ context.Context, msgs ...message.MutableMessage) streaming.AppendResponses {
				out := types.NewAppendResponseN(len(msgs))
				for i, msg := range msgs {
					if msg.VChannel() == "s" {
						out.Responses[i].Error = tc.response
						if tc.wantErr == nil {
							continue
						}
					} else {
						out.Responses[i].AppendResult = &types.AppendResult{TimeTick: 200}
					}
					if msg.MessageType() != message.MessageTypeUpsert {
						continue
					}
					rows := message.MustAsMutableUpsertMessageV2(msg).MustBody().GetRows()
					cols := rows.GetColumns()
					for j, pk := range rows.GetPrimaryKeys().GetIntId().GetData() {
						commits = append(commits, pk)
						stored[pk] = slices.Clone(cols[0].GetScalars().GetArrayData().Data[j].GetLongData().Data)
					}
				}
				if wal.appendCalls == 1 && tc.wantErr == nil {
					// An intervening write on S must survive the new target read.
					for _, pk := range ids[1:] {
						stored[pk] = []int64{19}
					}
				}
				return out
			}
			ctx := t.Context()
			require.NoError(t, task.prepareUpsert(ctx))
			require.NoError(t, task.insertPreExecute(ctx))
			require.NoError(t, task.deletePreExecute(ctx))
			err = task.Execute(ctx)
			require.ElementsMatch(t, ids, commits, "each PK must commit once")
			require.Equal(t, []int64{42}, stored[ids[0]])
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				require.Equal(t, 1, wal.appendCalls)
				require.Len(t, reads, 1)
				for _, pk := range ids[1:] {
					require.Equal(t, []int64{42}, stored[pk])
				}
				return
			}
			require.NoError(t, err)
			require.Equal(t, 2, wal.appendCalls)
			require.Len(t, reads, 2)
			require.ElementsMatch(t, ids[1:], reads[1], "only source rows may be read again")
			for _, pk := range ids[1:] {
				require.Equal(t, []int64{19, 42}, stored[pk])
			}
		})
	}
}

func TestResolveWriteSchemaRefreshesAfterRetiredShard(t *testing.T) {
	active, err := routing.Compile([]string{"a", "b"}, []*etcdpb.CollectionShardInfo{{Residues: []uint32{0}}, {Residues: []uint32{1}}}, 2)
	require.NoError(t, err)
	route := routing.NewWriteRoute(active)
	stale := &collectionInfo{CollID: 15, VChannels: []string{"s"}}
	fresh := &collectionInfo{CollID: 15, VChannels: []string{"a", "b"}, WriteRoute: route, ReadShardEpoch: 2}
	wantSchema := mustNewSchemaInfo(&schemapb.CollectionSchema{Name: "c", Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}})

	var channels []string
	patch := mockey.Mock((*collectionInfo).GetWriteSchema).To(func(info *collectionInfo, _ context.Context) (*schemaInfo, error) {
		channels = append(channels, info.VChannels[0])
		if info.VChannels[0] == "s" {
			return nil, status.NewShardFenced("retired source shard")
		}
		return wantSchema, nil
	}).Build()
	defer patch.UnPatch()

	cache := NewMockCache(t)
	cache.EXPECT().RemoveCollectionsByID(mock.Anything, int64(15)).Return(nil).Once()
	cache.EXPECT().GetCollectionInfo(mock.Anything, "default", "", int64(15)).Return(fresh, nil).Once()

	gotInfo, gotSchema, err := resolveWriteSchemaWithSplitRefresh(t.Context(), cache, "default", 15, stale)
	require.NoError(t, err)
	require.Same(t, fresh, gotInfo)
	require.Same(t, wantSchema, gotSchema)
	require.Equal(t, []string{"s", "a"}, channels)
}

func TestResolveWriteSchemaRetriesAcrossSwitchWindow(t *testing.T) {
	origBase, origMax := metacache.SplitRefusalRetryBaseDelay, metacache.SplitRefusalRetryMaxDelay
	origStalled := metacache.SplitRefusalRetryMaxStalledAttempts
	metacache.SplitRefusalRetryBaseDelay = time.Microsecond
	metacache.SplitRefusalRetryMaxDelay = time.Microsecond
	metacache.SplitRefusalRetryMaxStalledAttempts = 3
	t.Cleanup(func() {
		metacache.SplitRefusalRetryBaseDelay, metacache.SplitRefusalRetryMaxDelay = origBase, origMax
		metacache.SplitRefusalRetryMaxStalledAttempts = origStalled
	})

	active, err := routing.Compile([]string{"a", "b"}, []*etcdpb.CollectionShardInfo{{Residues: []uint32{0}}, {Residues: []uint32{1}}}, 2)
	require.NoError(t, err)
	route := routing.NewWriteRoute(active)
	stale := &collectionInfo{CollID: 15, UpdateTimestamp: 10, VChannels: []string{"s"}}
	fresh := &collectionInfo{CollID: 15, UpdateTimestamp: 20, VChannels: []string{"a", "b"}, WriteRoute: route, ReadShardEpoch: 2}
	wantSchema := mustNewSchemaInfo(&schemapb.CollectionSchema{
		Name:   "c",
		Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}},
	})

	patch := mockey.Mock((*collectionInfo).GetWriteSchema).To(func(info *collectionInfo, _ context.Context) (*schemaInfo, error) {
		if info.VChannels[0] == "s" {
			return nil, status.NewShardFenced("fenced source during switch window")
		}
		return wantSchema, nil
	}).Build()
	defer patch.UnPatch()

	t.Run("converges after multiple pre-callback fetches", func(t *testing.T) {
		cache := NewMockCache(t)
		var removed int
		cache.EXPECT().RemoveCollectionsByID(mock.Anything, int64(15)).RunAndReturn(func(context.Context, int64) []string {
			removed++
			return nil
		}).Times(3)
		cache.EXPECT().GetCollectionInfo(mock.Anything, "default", "", int64(15)).RunAndReturn(func(context.Context, string, string, int64) (*collectionInfo, error) {
			if removed >= 3 {
				return fresh, nil
			}
			return stale, nil
		}).Times(6)

		gotInfo, gotSchema, err := resolveWriteSchemaWithSplitRefresh(t.Context(), cache, "default", 15, stale)
		require.NoError(t, err)
		require.Same(t, fresh, gotInfo)
		require.Same(t, wantSchema, gotSchema)
	})

	t.Run("returns retriable ErrServiceNotReady when switch stalls", func(t *testing.T) {
		cache := NewMockCache(t)
		cache.EXPECT().RemoveCollectionsByID(mock.Anything, int64(15)).Return(nil).Times(4)
		cache.EXPECT().GetCollectionInfo(mock.Anything, "default", "", int64(15)).Return(stale, nil).Times(8)

		_, _, err := resolveWriteSchemaWithSplitRefresh(t.Context(), cache, "default", 15, stale)
		require.ErrorIs(t, err, merr.ErrServiceNotReady)
	})
}

func TestSplitRouteRetryBoundsStalledAndTotalAttempts(t *testing.T) {
	origBase, origMax := metacache.SplitRefusalRetryBaseDelay, metacache.SplitRefusalRetryMaxDelay
	origStalled, origTotal := metacache.SplitRefusalRetryMaxStalledAttempts, metacache.SplitRefusalRetryMaxTotalAttempts
	metacache.SplitRefusalRetryBaseDelay = time.Microsecond
	metacache.SplitRefusalRetryMaxDelay = time.Microsecond
	metacache.SplitRefusalRetryMaxStalledAttempts = 3
	metacache.SplitRefusalRetryMaxTotalAttempts = 5
	t.Cleanup(func() {
		metacache.SplitRefusalRetryBaseDelay, metacache.SplitRefusalRetryMaxDelay = origBase, origMax
		metacache.SplitRefusalRetryMaxStalledAttempts, metacache.SplitRefusalRetryMaxTotalAttempts = origStalled, origTotal
	})

	t.Run("stops after stalled update timestamp cap", func(t *testing.T) {
		cache := NewMockCache(t)
		stalled := &collectionInfo{CollID: 21, UpdateTimestamp: 100}
		cache.EXPECT().RemoveCollectionsByID(mock.Anything, int64(21)).Return(nil).Times(4)
		cache.EXPECT().GetCollectionInfo(mock.Anything, "", "", int64(21)).Return(stalled, nil).Times(7)

		var retry splitRouteRetry
		for i := 0; i < 3; i++ {
			got, err := retry.refresh(t.Context(), cache, 21)
			require.NoError(t, err)
			require.Same(t, stalled, got)
		}
		_, err := retry.refresh(t.Context(), cache, 21)
		require.ErrorIs(t, err, merr.ErrServiceNotReady)
	})

	t.Run("resets stalled count on advance and stops at total cap", func(t *testing.T) {
		cache := NewMockCache(t)
		var ts uint64 = 100
		cache.EXPECT().RemoveCollectionsByID(mock.Anything, int64(22)).Return(nil).Once()
		cache.EXPECT().GetCollectionInfo(mock.Anything, "", "", int64(22)).RunAndReturn(func(context.Context, string, string, int64) (*collectionInfo, error) {
			ts++
			return &collectionInfo{CollID: 22, UpdateTimestamp: ts}, nil
		}).Times(5)

		var retry splitRouteRetry
		for i := 0; i < 5; i++ {
			_, err := retry.refresh(t.Context(), cache, 22)
			require.NoError(t, err)
		}
		_, err := retry.refresh(t.Context(), cache, 22)
		require.ErrorIs(t, err, merr.ErrServiceNotReady)
	})

	t.Run("insert delete and upsert fail fast when routing stalls", func(t *testing.T) {
		names := []string{"s", "u", "a", "b"}
		table, err := routing.Compile(names, []*etcdpb.CollectionShardInfo{
			{State: etcdpb.ShardState_ShardSplitSourcePreparing},
			{Residues: []uint32{1, 3}},
			{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{0}},
			{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{2}},
		}, 4)
		require.NoError(t, err)
		preparing := routing.NewWriteRoute(table)
		ids := []int64{100, 101, 102, 103}
		stalled := &collectionInfo{CollID: 1, VChannels: names, WriteRoute: preparing, UpdateTimestamp: 55}
		wal := &splitRefusalWAL{append: func(msgs []message.MutableMessage) types.AppendResponses {
			resp := types.NewAppendResponseN(len(msgs))
			for i := range msgs {
				resp.Responses[i].Error = status.NewShardFenced("stalled fence")
			}
			return resp
		}}
		patch := mockey.Mock(streaming.WAL).Return(wal).Build()
		defer patch.UnPatch()

		for _, op := range []string{"insert", "delete", "upsert"} {
			t.Run(op, func(t *testing.T) {
				ut := partialUpdateCASRealPackTestTask(t, ids, ids, ids)
				stalledInfo := *stalled
				stalledInfo.CollID = ut.collectionID
				cache := NewMockCache(t)
				cache.EXPECT().GetPartitionID(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(int64(12), nil).Maybe()
				cache.EXPECT().RemoveCollectionsByID(mock.Anything, ut.collectionID).Return(nil).Times(4)
				cache.EXPECT().GetCollectionInfo(mock.Anything, "", "", ut.collectionID).Return(&stalledInfo, nil).Times(7)

				switch op {
				case "insert":
					it := &InsertTask{baseTask: baseTask{MetaCache: cache}, ctx: t.Context(), collectionID: ut.collectionID, vChannels: names, writeRoute: preparing, schema: ut.schema.CollectionSchema, insertMsg: ut.upsertMsg.InsertMsg, result: ut.result}
					err := it.Execute(t.Context())
					require.ErrorIs(t, err, merr.ErrServiceNotReady)
					require.ErrorIs(t, merr.Error(it.result.Status), merr.ErrServiceNotReady)
				case "delete":
					dt := &DeleteTask{baseTask: baseTask{MetaCache: cache}, ctx: t.Context(), ts: 123, collectionID: ut.collectionID, req: &milvuspb.DeleteRequest{CollectionName: "c", Expr: "pk >= 100"}, vChannels: preparing.Channels, writeRoute: preparing, primaryKeys: partialUpdateCASIDs(ids), idAllocator: &mockIDAllocatorInterface{}}
					require.ErrorIs(t, dt.Execute(t.Context()), merr.ErrServiceNotReady)
				case "upsert":
					ut.MetaCache = cache
					ut.vChannels = names
					ut.writeRoute = preparing
					ut.req.PartialUpdate = false
					ut.partialState = nil
					ut.partialUpdateCASGroups = nil
					require.ErrorIs(t, ut.Execute(t.Context()), merr.ErrServiceNotReady)
				}
			})
		}
	})
}

func TestSplitRouteRefreshSkipsEvictionWhenCacheAlreadyAdvanced(t *testing.T) {
	origBase, origMax := metacache.SplitRefusalRetryBaseDelay, metacache.SplitRefusalRetryMaxDelay
	metacache.SplitRefusalRetryBaseDelay, metacache.SplitRefusalRetryMaxDelay = time.Microsecond, time.Microsecond
	t.Cleanup(func() { metacache.SplitRefusalRetryBaseDelay, metacache.SplitRefusalRetryMaxDelay = origBase, origMax })

	t.Run("refreshSplitRoute reuses already-advanced cache without RemoveCollectionsByID", func(t *testing.T) {
		cache := NewMockCache(t)
		advanced := &collectionInfo{CollID: 77, UpdateTimestamp: 200, VChannels: []string{"a", "b"}}
		cache.EXPECT().GetCollectionInfo(mock.Anything, "", "", int64(77)).Return(advanced, nil).Once()

		retry := newSplitRouteRetry(100)
		got, err := retry.refresh(t.Context(), cache, 77)
		require.NoError(t, err)
		require.Same(t, advanced, got)
		require.Equal(t, uint64(200), retry.inner.KnownUpdateTS())
	})

	t.Run("resolveWriteSchemaWithSplitRefresh reuses already-advanced cache without RemoveCollectionsByID", func(t *testing.T) {
		stale := &collectionInfo{CollID: 88, UpdateTimestamp: 100, VChannels: []string{"s"}}
		fresh := &collectionInfo{CollID: 88, UpdateTimestamp: 200, VChannels: []string{"a", "b"}}
		wantSchema := mustNewSchemaInfo(&schemapb.CollectionSchema{
			Name:   "c",
			Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}},
		})
		patch := mockey.Mock((*collectionInfo).GetWriteSchema).To(func(info *collectionInfo, _ context.Context) (*schemaInfo, error) {
			if info.VChannels[0] == "s" {
				return nil, status.NewShardFenced("retired source shard")
			}
			return wantSchema, nil
		}).Build()
		defer patch.UnPatch()

		cache := NewMockCache(t)
		cache.EXPECT().GetCollectionInfo(mock.Anything, "default", "", int64(88)).Return(fresh, nil).Once()

		gotInfo, gotSchema, err := resolveWriteSchemaWithSplitRefresh(t.Context(), cache, "default", 88, stale)
		require.NoError(t, err)
		require.Same(t, fresh, gotInfo)
		require.Same(t, wantSchema, gotSchema)
	})
}

func TestDeleteWaveMidSplitFenceRetriesRemainingOffsets(t *testing.T) {
	origBase, origMax := metacache.SplitRefusalRetryBaseDelay, metacache.SplitRefusalRetryMaxDelay
	metacache.SplitRefusalRetryBaseDelay, metacache.SplitRefusalRetryMaxDelay = time.Microsecond, time.Microsecond
	t.Cleanup(func() { metacache.SplitRefusalRetryBaseDelay, metacache.SplitRefusalRetryMaxDelay = origBase, origMax })

	names := []string{"s", "u", "a", "b"}
	table, err := routing.Compile(names, []*etcdpb.CollectionShardInfo{
		{State: etcdpb.ShardState_ShardSplitSourcePreparing},
		{Residues: []uint32{1, 3}},
		{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{0}},
		{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{2}},
	}, 4)
	require.NoError(t, err)
	preparing := routing.NewWriteRoute(table)
	active, err := routing.Compile([]string{"u", "a", "b"}, []*etcdpb.CollectionShardInfo{
		{Residues: []uint32{1, 3}},
		{Residues: []uint32{0}},
		{Residues: []uint32{2}},
	}, 4)
	require.NoError(t, err)
	final := routing.NewWriteRoute(active)

	var ids []int64
	for pk := int64(1); len(ids) < 16; pk++ {
		ids = append(ids, pk)
	}
	cache := NewMockCache(t)
	// Known UpdateTimestamp=10 -> cache already holds 20 -> zero RemoveCollectionsByID calls!
	cache.EXPECT().GetCollectionInfo(mock.Anything, "", "", int64(99)).Return(&collectionInfo{
		CollID:          99,
		UpdateTimestamp: 20,
		VChannels:       final.Channels,
		WriteRoute:      final,
	}, nil).Once()

	var committed []int64
	callIdx := 0
	wal := &splitRefusalWAL{append: func(msgs []message.MutableMessage) types.AppendResponses {
		resp := types.NewAppendResponseN(len(msgs))
		for i, msg := range msgs {
			pks := message.MustAsMutableDeleteMessageV1(msg).MustBody().PrimaryKeys.GetIntId().GetData()
			if callIdx == 1 && msg.VChannel() == "s" {
				// Wave 0 ("u" + "s" for "a") succeeded; wave 1 ("s" for "b") hits fence!
				resp.Responses[i].Error = status.NewShardFenced("fenced between waves")
				continue
			}
			resp.Responses[i].AppendResult = &types.AppendResult{TimeTick: uint64(300 + callIdx)}
			committed = append(committed, pks...)
		}
		callIdx++
		return resp
	}}
	patch := mockey.Mock(streaming.WAL).Return(wal).Build()
	defer patch.UnPatch()

	dt := &DeleteTask{
		baseTask:      baseTask{MetaCache: cache},
		ctx:           t.Context(),
		ts:            123,
		collectionID:  99,
		routeUpdateTS: 10,
		req:           &milvuspb.DeleteRequest{CollectionName: "c", Expr: "pk >= 1"},
		vChannels:     preparing.Channels,
		writeRoute:    preparing,
		primaryKeys:   partialUpdateCASIDs(ids),
		idAllocator:   &mockIDAllocatorInterface{},
	}
	require.NoError(t, dt.Execute(t.Context()))
	require.Equal(t, 3, callIdx)
	require.EqualValues(t, len(ids), dt.count)
	require.Equal(t, uint64(302), dt.sessionTS)
	require.ElementsMatch(t, ids, committed)
}

func TestSplitRejectionsRejectsOutcomeUnknownShardFenced(t *testing.T) {
	var msgs []message.MutableMessage
	for _, ch := range []string{"s", "u"} {
		msgs = append(msgs, message.NewInsertMessageBuilderV2().
			WithHeader(&message.InsertMessageHeaderV2{}).
			WithBody(&messagespb.InsertMessageBody{}).
			WithVChannel(ch).
			MustBuildMutable())
	}
	for _, cause := range []error{status.NewShardFenced("s"), status.NewRoutingStale("s")} {
		unknownErr := status.MarkAppendOutcomeUnknown(cause)
		require.False(t, isSplitRefusal(unknownErr))
		refused, err := splitRejections(msgs, types.AppendResponses{
			Responses: []types.AppendResponse{{Error: unknownErr}, {}},
		})
		require.Empty(t, refused)
		require.ErrorIs(t, err, merr.ErrServiceWriteOutcomeUnknown)
		require.False(t, merr.IsRetryableErr(err))
	}
}

func TestIdempotentInsertMergesDuplicateResultsAcrossSplitRetryRounds(t *testing.T) {
	mq := &paramtable.Get().MQCfg.Type
	previous := mq.SwapTempValue("pulsar")
	t.Cleanup(func() { mq.SwapTempValue(previous) })

	names := []string{"s", "u", "a", "b"}
	prepTable, err := routing.Compile(names, []*etcdpb.CollectionShardInfo{
		{State: etcdpb.ShardState_ShardSplitSourcePreparing},
		{Residues: []uint32{1, 3}},
		{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{0}},
		{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{2}},
	}, 4)
	require.NoError(t, err)
	preparing := routing.NewWriteRoute(prepTable)
	activeTable, err := routing.Compile([]string{"u", "a", "b"}, []*etcdpb.CollectionShardInfo{
		{Residues: []uint32{1, 3}},
		{Residues: []uint32{0}},
		{Residues: []uint32{2}},
	}, 4)
	require.NoError(t, err)
	final := routing.NewWriteRoute(activeTable)

	// Pick one PK for "u", one for "a", one for "b".
	byTarget := map[string]int64{}
	for pk := int64(200); len(byTarget) < 3; pk++ {
		h, err := typeutil.Hash32Int64(pk)
		require.NoError(t, err)
		target := activeTable.LocateByHash(h).LogicalVChannel
		if _, ok := byTarget[target]; !ok {
			byTarget[target] = pk
		}
	}
	ids := []int64{byTarget["u"], byTarget["a"], byTarget["b"]}

	t.Run("merges deduplicated sibling IDs from round 0 with fresh target IDs from round 1", func(t *testing.T) {
		ut := partialUpdateCASRealPackTestTask(t, ids, ids, ids)
		cache := NewMockCache(t)
		cache.EXPECT().GetPartitionID(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(int64(12), nil).Maybe()
		cache.EXPECT().RemoveCollectionsByID(mock.Anything, ut.collectionID).Return(nil).Once()
		cache.EXPECT().GetCollectionInfo(mock.Anything, "", "", ut.collectionID).Return(&collectionInfo{
			CollID: ut.collectionID, VChannels: final.Channels, WriteRoute: final,
		}, nil).Once()
		alloc := mockey.Mock((*allocator.IDAllocator).Alloc).Return(int64(1000), int64(2000), nil).Build()
		defer alloc.UnPatch()

		dupExtra, err := anypb.New(&messagespb.IdempotentInsertResult{
			RowOffsets: []uint32{0},
			Ids:        &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{999999}}}},
		})
		require.NoError(t, err)

		round := 0
		wal := &splitRefusalWAL{append: func(msgs []message.MutableMessage) types.AppendResponses {
			resp := types.NewAppendResponseN(len(msgs))
			for i, msg := range msgs {
				if round == 0 && msg.VChannel() == "s" {
					resp.Responses[i].Error = status.NewShardFenced("s fenced")
					continue
				}
				if round == 0 && msg.VChannel() == "u" {
					resp.Responses[i].AppendResult = &types.AppendResult{TimeTick: 150, Extra: dupExtra}
					continue
				}
				resp.Responses[i].AppendResult = &types.AppendResult{TimeTick: 180}
			}
			round++
			return resp
		}}
		p := mockey.Mock(streaming.WAL).Return(wal).Build()
		defer p.UnPatch()

		// PreExecute initializes result.Timestamp to EndTs() (which exceeds an older
		// deduplicated WAL TimeTick on retry); Execute must overwrite it with the WAL
		// MaxTimeTick across committed rounds rather than clamping up to EndTs().
		ut.result.Timestamp = 9999
		it := &InsertTask{
			baseTask:           baseTask{MetaCache: cache},
			ctx:                t.Context(),
			collectionID:       ut.collectionID,
			vChannels:          names,
			writeRoute:         preparing,
			schema:             ut.schema.CollectionSchema,
			insertMsg:          ut.upsertMsg.InsertMsg,
			result:             ut.result,
			idempotencyKey:     "ik-split-merge",
			idempotencyEnabled: true,
		}
		require.NoError(t, it.Execute(t.Context()))
		require.NoError(t, merr.Error(it.result.GetStatus()))
		require.Equal(t, []int64{999999, byTarget["a"], byTarget["b"]}, it.result.GetIDs().GetIntId().GetData())
		require.Equal(t, uint64(180), it.result.GetTimestamp())
	})

	t.Run("detects payload shape mismatch from round 0 deduplicated sibling", func(t *testing.T) {
		ut := partialUpdateCASRealPackTestTask(t, ids, ids, ids)
		cache := NewMockCache(t)
		cache.EXPECT().GetPartitionID(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(int64(12), nil).Maybe()
		cache.EXPECT().RemoveCollectionsByID(mock.Anything, ut.collectionID).Return(nil).Once()
		cache.EXPECT().GetCollectionInfo(mock.Anything, "", "", ut.collectionID).Return(&collectionInfo{
			CollID: ut.collectionID, VChannels: final.Channels, WriteRoute: final,
		}, nil).Once()
		alloc := mockey.Mock((*allocator.IDAllocator).Alloc).Return(int64(1000), int64(2000), nil).Build()
		defer alloc.UnPatch()

		badExtra, err := anypb.New(&messagespb.IdempotentInsertResult{
			RowOffsets: []uint32{99},
			Ids:        &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{999999}}}},
		})
		require.NoError(t, err)

		round := 0
		wal := &splitRefusalWAL{append: func(msgs []message.MutableMessage) types.AppendResponses {
			resp := types.NewAppendResponseN(len(msgs))
			for i, msg := range msgs {
				if round == 0 && msg.VChannel() == "s" {
					resp.Responses[i].Error = status.NewShardFenced("s fenced")
				} else if round == 0 && msg.VChannel() == "u" {
					resp.Responses[i].AppendResult = &types.AppendResult{TimeTick: 150, Extra: badExtra}
				} else {
					resp.Responses[i].AppendResult = &types.AppendResult{TimeTick: 180}
				}
			}
			round++
			return resp
		}}
		p := mockey.Mock(streaming.WAL).Return(wal).Build()
		defer p.UnPatch()

		it := &InsertTask{
			baseTask:           baseTask{MetaCache: cache},
			ctx:                t.Context(),
			collectionID:       ut.collectionID,
			vChannels:          names,
			writeRoute:         preparing,
			schema:             ut.schema.CollectionSchema,
			insertMsg:          ut.upsertMsg.InsertMsg,
			result:             ut.result,
			idempotencyKey:     "ik-reused-bad-shape",
			idempotencyEnabled: true,
		}
		require.NoError(t, it.Execute(t.Context()))
		require.ErrorIs(t, merr.Error(it.result.GetStatus()), merr.ErrParameterInvalid)
	})
}

func TestPartialSiblingCommitProjectsRetryableErrorsToOutcomeUnknown(t *testing.T) {
	mq := &paramtable.Get().MQCfg.Type
	previous := mq.SwapTempValue("pulsar")
	t.Cleanup(func() { mq.SwapTempValue(previous) })

	origBase, origMax := metacache.SplitRefusalRetryBaseDelay, metacache.SplitRefusalRetryMaxDelay
	origStalled := metacache.SplitRefusalRetryMaxStalledAttempts
	metacache.SplitRefusalRetryBaseDelay = time.Microsecond
	metacache.SplitRefusalRetryMaxDelay = time.Microsecond
	metacache.SplitRefusalRetryMaxStalledAttempts = 2
	t.Cleanup(func() {
		metacache.SplitRefusalRetryBaseDelay, metacache.SplitRefusalRetryMaxDelay = origBase, origMax
		metacache.SplitRefusalRetryMaxStalledAttempts = origStalled
	})

	names := []string{"s", "u", "a", "b"}
	prepTable, err := routing.Compile(names, []*etcdpb.CollectionShardInfo{
		{State: etcdpb.ShardState_ShardSplitSourcePreparing},
		{Residues: []uint32{1, 3}},
		{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{0}},
		{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{2}},
	}, 4)
	require.NoError(t, err)
	preparing := routing.NewWriteRoute(prepTable)
	activeTable, err := routing.Compile([]string{"u", "a", "b"}, []*etcdpb.CollectionShardInfo{
		{Residues: []uint32{1, 3}},
		{Residues: []uint32{0}},
		{Residues: []uint32{2}},
	}, 4)
	require.NoError(t, err)
	final := routing.NewWriteRoute(activeTable)

	byTarget := map[string]int64{}
	for pk := int64(300); len(byTarget) < 3; pk++ {
		h, err := typeutil.Hash32Int64(pk)
		require.NoError(t, err)
		target := activeTable.LocateByHash(h).LogicalVChannel
		if _, ok := byTarget[target]; !ok {
			byTarget[target] = pk
		}
	}
	ids := []int64{byTarget["u"], byTarget["a"], byTarget["b"]}

	next := int64(1000)
	alloc := mockey.Mock((*allocator.IDAllocator).Alloc).To(func(_ *allocator.IDAllocator, count uint32) (int64, int64, error) {
		begin := next
		next += int64(count)
		return begin, next, nil
	}).Build()
	defer alloc.UnPatch()

	t.Run("stalled refresh after partial sibling commit projects to OutcomeUnknown except keyed insert", func(t *testing.T) {
		wal := &splitRefusalWAL{append: func(msgs []message.MutableMessage) types.AppendResponses {
			resp := types.NewAppendResponseN(len(msgs))
			for i, msg := range msgs {
				if msg.VChannel() == "s" {
					resp.Responses[i].Error = status.NewShardFenced("s fenced")
				} else {
					resp.Responses[i].AppendResult = &types.AppendResult{TimeTick: 111}
				}
			}
			return resp
		}}
		p := mockey.Mock(streaming.WAL).Return(wal).Build()
		defer p.UnPatch()

		for _, tc := range []struct {
			name string
			key  string
			want error
		}{
			{"unkeyed insert", "", merr.ErrServiceWriteOutcomeUnknown},
			{"keyed insert", "safe-ik", merr.ErrServiceNotReady},
			{"full upsert", "", merr.ErrServiceWriteOutcomeUnknown},
			{"delete", "", merr.ErrServiceWriteOutcomeUnknown},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ut := partialUpdateCASRealPackTestTask(t, ids, ids, ids)
				stalled := &collectionInfo{CollID: ut.collectionID, VChannels: names, WriteRoute: preparing, UpdateTimestamp: 55}
				cache := NewMockCache(t)
				cache.EXPECT().GetPartitionID(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(int64(12), nil).Maybe()
				cache.EXPECT().RemoveCollectionsByID(mock.Anything, ut.collectionID).Return(nil).Maybe()
				cache.EXPECT().GetCollectionInfo(mock.Anything, "", "", ut.collectionID).Return(stalled, nil).Maybe()

				var gotErr error
				switch tc.name {
				case "unkeyed insert", "keyed insert":
					it := &InsertTask{
						baseTask:           baseTask{MetaCache: cache},
						ctx:                t.Context(),
						collectionID:       ut.collectionID,
						vChannels:          names,
						writeRoute:         preparing,
						schema:             ut.schema.CollectionSchema,
						insertMsg:          ut.upsertMsg.InsertMsg,
						result:             ut.result,
						idempotencyKey:     tc.key,
						idempotencyEnabled: tc.key != "",
					}
					gotErr = it.Execute(t.Context())
					require.ErrorIs(t, merr.Error(it.result.GetStatus()), tc.want)
				case "full upsert":
					ut.MetaCache = cache
					ut.vChannels = names
					ut.writeRoute = preparing
					ut.req.PartialUpdate = false
					ut.partialState = nil
					ut.partialUpdateCASGroups = nil
					gotErr = ut.Execute(t.Context())
				case "delete":
					dt := &DeleteTask{
						baseTask: baseTask{MetaCache: cache}, ctx: t.Context(), ts: 123,
						collectionID: ut.collectionID, req: &milvuspb.DeleteRequest{CollectionName: "c", Expr: "pk >= 1"},
						vChannels: preparing.Channels, writeRoute: preparing, primaryKeys: partialUpdateCASIDs(ids),
						idAllocator: &mockIDAllocatorInterface{},
					}
					gotErr = dt.Execute(t.Context())
				}
				require.ErrorIs(t, gotErr, tc.want)
				require.Equal(t, tc.key != "", merr.IsRetryableErr(gotErr))
			})
		}
	})

	t.Run("round 1 retryable append error after partial sibling commit projects to OutcomeUnknown except keyed insert", func(t *testing.T) {
		for _, cause := range []struct {
			label   string
			err     error
			keyWant error
		}{
			{"rate_limit", merr.ErrServiceRateLimit, merr.ErrServiceRateLimit},
			{"schema_mismatch", status.NewSchemaVersionMismatch("schema changed on target"), merr.ErrCollectionSchemaMismatch},
		} {
			for _, tc := range []struct {
				name string
				key  string
				want error
			}{
				{"unkeyed insert", "", merr.ErrServiceWriteOutcomeUnknown},
				{"keyed insert", "safe-ik", cause.keyWant},
				{"full upsert", "", merr.ErrServiceWriteOutcomeUnknown},
			} {
				t.Run(cause.label+"/"+tc.name, func(t *testing.T) {
					ut := partialUpdateCASRealPackTestTask(t, ids, ids, ids)
					cache := NewMockCache(t)
					cache.EXPECT().GetPartitionID(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(int64(12), nil).Maybe()
					cache.EXPECT().RemoveCollectionsByID(mock.Anything, ut.collectionID).Return(nil).Maybe()
					cache.EXPECT().GetCollectionInfo(mock.Anything, "", "", ut.collectionID).Return(&collectionInfo{
						CollID: ut.collectionID, VChannels: final.Channels, WriteRoute: final, UpdateTimestamp: 99,
					}, nil).Once()

					round := 0
					wal := &splitRefusalWAL{append: func(msgs []message.MutableMessage) types.AppendResponses {
						resp := types.NewAppendResponseN(len(msgs))
						for i, msg := range msgs {
							if round == 0 {
								if msg.VChannel() == "s" {
									resp.Responses[i].Error = status.NewShardFenced("s fenced")
								} else {
									resp.Responses[i].AppendResult = &types.AppendResult{TimeTick: 111}
								}
							} else {
								resp.Responses[i].Error = cause.err
							}
						}
						round++
						return resp
					}}
					p := mockey.Mock(streaming.WAL).Return(wal).Build()
					defer p.UnPatch()

					switch tc.name {
					case "unkeyed insert", "keyed insert":
						it := &InsertTask{
							baseTask:           baseTask{MetaCache: cache},
							ctx:                t.Context(),
							collectionID:       ut.collectionID,
							vChannels:          names,
							writeRoute:         preparing,
							schema:             ut.schema.CollectionSchema,
							insertMsg:          ut.upsertMsg.InsertMsg,
							result:             ut.result,
							idempotencyKey:     tc.key,
							idempotencyEnabled: tc.key != "",
						}
						require.NoError(t, it.Execute(t.Context()))
						stErr := merr.Error(it.result.GetStatus())
						require.ErrorIs(t, stErr, tc.want)
						require.Equal(t, tc.key != "", triggersAutomaticClientReplay(stErr))
					case "full upsert":
						ut.MetaCache = cache
						ut.vChannels = names
						ut.writeRoute = preparing
						ut.req.PartialUpdate = false
						ut.partialState = nil
						ut.partialUpdateCASGroups = nil
						gotErr := ut.Execute(t.Context())
						require.ErrorIs(t, gotErr, tc.want)
						require.False(t, triggersAutomaticClientReplay(gotErr))
						require.ErrorIs(t, merr.Error(ut.Result().GetStatus()), tc.want)
					}
				})
			}
		}
	})

	t.Run("partial upsert projects retryable reread and exhausted CAS after sibling commit", func(t *testing.T) {
		for _, mode := range []string{"reread_not_ready", "exhausted_replace_cas"} {
			t.Run(mode, func(t *testing.T) {
				task := partialUpdateAutoIDInsertTestTask(t, false)
				pkField := task.schema.Fields[0]
				pkField.AutoID = false
				tags := arrayIntFieldSchema("tags", false, 16)
				task.schema = mustNewSchemaInfo(&schemapb.CollectionSchema{Name: task.req.CollectionName, Fields: []*schemapb.FieldSchema{pkField, tags}})
				task.vChannels, task.writeRoute = names, preparing
				task.req.NumRows = uint32(len(ids))
				task.upsertMsg.InsertMsg.NumRows = uint64(len(ids))
				task.req.FieldsData = []*schemapb.FieldData{partialUpdateCASPKFieldData(ids), arrayLongFieldData("tags", [][]int64{{1}, {2}, {3}})}
				task.req.FieldOps = []*schemapb.FieldPartialUpdateOp{{FieldName: "tags", Op: schemapb.FieldPartialUpdateOp_REPLACE}}
				task.upsertMsg.InsertMsg.FieldsData = task.req.FieldsData
				task.partialUpdateOriginalFields = cloneFieldDataList(task.req.FieldsData)
				plans, _, err := resolveFieldPartialUpdateOps(task.req, task.schema)
				require.NoError(t, err)
				task.fieldPartialUpdatePlans = plans

				cache := NewMockCache(t)
				task.MetaCache = cache
				cache.EXPECT().GetPartitionID(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(int64(12), nil).Maybe()
				cache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(task.collectionID, nil).Maybe()
				cache.EXPECT().RemoveCollectionsByID(mock.Anything, task.collectionID).Return(nil).Once()
				cache.EXPECT().GetCollectionInfo(mock.Anything, "", "", task.collectionID).Return(&collectionInfo{
					CollID: task.collectionID, VChannels: final.Channels, WriteRoute: final, UpdateTimestamp: 99,
				}, nil).Once()

				wal := newPartialUpdateCASTestWAL(t, 9)
				old := streaming.WAL()
				streaming.SetWALForTest(wal)
				defer streaming.SetWALForTest(old)

				readCalls := 0
				read := mockey.Mock(retrieveByPKs).To(func(_ context.Context, _ *UpsertTask, requested *schemapb.IDs, _ []string) (*milvuspb.QueryResults, segcore.StorageCost, error) {
					readCalls++
					if mode == "reread_not_ready" && readCalls > 1 {
						return nil, segcore.StorageCost{}, merr.ErrQueryViewNotReady
					}
					pks := requested.GetIntId().Data
					rows := make([][]int64, len(pks))
					for _, proof := range task.partialUpdateCASGroups {
						proof.ReadTs = uint64(100 + readCalls)
					}
					field := arrayLongFieldData("tags", rows)
					field.FieldId = tags.FieldID
					return &milvuspb.QueryResults{Status: merr.Success(), FieldsData: []*schemapb.FieldData{partialUpdateCASPKFieldData(pks), field}}, segcore.StorageCost{}, nil
				}).Build()
				defer read.UnPatch()

				wal.appendHook = func(_ context.Context, msgs ...message.MutableMessage) streaming.AppendResponses {
					out := types.NewAppendResponseN(len(msgs))
					for i, msg := range msgs {
						if wal.appendCalls == 1 {
							if msg.VChannel() == "s" {
								out.Responses[i].Error = status.NewShardFenced("s fenced")
							} else {
								out.Responses[i].AppendResult = &types.AppendResult{TimeTick: 200}
							}
						} else {
							out.Responses[i].Error = status.NewPartialUpdateRetryable("persistent CAS conflict on children")
						}
					}
					return out
				}

				ctx := t.Context()
				require.NoError(t, task.prepareUpsert(ctx))
				require.NoError(t, task.insertPreExecute(ctx))
				require.NoError(t, task.deletePreExecute(ctx))
				gotErr := task.Execute(ctx)
				require.ErrorIs(t, gotErr, merr.ErrServiceWriteOutcomeUnknown)
				require.False(t, merr.IsRetryableErr(gotErr))
			})
		}
	})

	t.Run("delete repack retryable error after partial sibling commit projects to OutcomeUnknown", func(t *testing.T) {
		cache := NewMockCache(t)
		cache.EXPECT().RemoveCollectionsByID(mock.Anything, int64(99)).Return(nil).Once()
		cache.EXPECT().GetCollectionInfo(mock.Anything, "", "", int64(99)).Return(&collectionInfo{
			CollID: 99, VChannels: final.Channels, WriteRoute: final, UpdateTimestamp: 99,
		}, nil).Once()

		wal := &splitRefusalWAL{append: func(msgs []message.MutableMessage) types.AppendResponses {
			resp := types.NewAppendResponseN(len(msgs))
			for i, msg := range msgs {
				if msg.VChannel() == "s" {
					resp.Responses[i].Error = status.NewShardFenced("s fenced")
				} else {
					resp.Responses[i].AppendResult = &types.AppendResult{TimeTick: 200}
				}
			}
			return resp
		}}
		p := mockey.Mock(streaming.WAL).Return(wal).Build()
		defer p.UnPatch()

		packCalls := 0
		pPack := mockey.Mock(packDeleteMessages).To(func(context.Context, *schemapb.IDs, []string, allocator.Interface, typeutil.Timestamp, int64, string, int64, string, string, *routing.WriteRoute, *splitWriteRows) ([]*msgstream.DeleteMsg, int64, error) {
			packCalls++
			if packCalls > 1 {
				return nil, 0, merr.ErrServiceUnavailable
			}
			return []*msgstream.DeleteMsg{
				{DeleteRequest: &msgpb.DeleteRequest{CollectionID: 99, NumRows: 1, ShardName: "u", PrimaryKeys: partialUpdateCASIDs([]int64{ids[0]}), Timestamps: []uint64{1}}},
				{DeleteRequest: &msgpb.DeleteRequest{CollectionID: 99, NumRows: 1, ShardName: "a", PrimaryKeys: partialUpdateCASIDs([]int64{ids[1]}), Timestamps: []uint64{1}}},
			}, 2, nil
		}).Build()
		defer pPack.UnPatch()

		dt := &DeleteTask{
			baseTask: baseTask{MetaCache: cache}, ctx: t.Context(), ts: 123,
			collectionID: 99, req: &milvuspb.DeleteRequest{CollectionName: "c", Expr: "pk >= 1"},
			vChannels: preparing.Channels, writeRoute: preparing, primaryKeys: partialUpdateCASIDs(ids),
		}
		gotErr := dt.Execute(t.Context())
		require.ErrorIs(t, gotErr, merr.ErrServiceWriteOutcomeUnknown)
		require.False(t, merr.IsRetryableErr(gotErr))
	})

	t.Run("delete wave 1 schema mismatch after wave 0 commits projects to OutcomeUnknown", func(t *testing.T) {
		waveCall := 0
		wal := &splitRefusalWAL{append: func(msgs []message.MutableMessage) types.AppendResponses {
			resp := types.NewAppendResponseN(len(msgs))
			if waveCall == 0 {
				for i := range msgs {
					resp.Responses[i].AppendResult = &types.AppendResult{TimeTick: 300}
				}
			} else {
				for i := range msgs {
					resp.Responses[i].Error = status.NewSchemaVersionMismatch("schema mismatch on wave 1")
				}
			}
			waveCall++
			return resp
		}}
		p := mockey.Mock(streaming.WAL).Return(wal).Build()
		defer p.UnPatch()

		pPack := mockey.Mock(packDeleteMessages).Return([]*msgstream.DeleteMsg{
			{DeleteRequest: &msgpb.DeleteRequest{CollectionID: 99, NumRows: 1, ShardName: "a", PrimaryKeys: partialUpdateCASIDs([]int64{ids[0]}), Timestamps: []uint64{1}}},
			{DeleteRequest: &msgpb.DeleteRequest{CollectionID: 99, NumRows: 1, ShardName: "b", PrimaryKeys: partialUpdateCASIDs([]int64{ids[1]}), Timestamps: []uint64{1}}},
		}, int64(2), nil).Build()
		defer pPack.UnPatch()

		dt := &DeleteTask{
			ctx: t.Context(), ts: 123, collectionID: 99,
			req:         &milvuspb.DeleteRequest{CollectionName: "c", Expr: "pk >= 1"},
			vChannels:   preparing.Channels,
			writeRoute:  preparing,
			primaryKeys: partialUpdateCASIDs(ids),
		}
		gotErr := dt.Execute(t.Context())
		require.ErrorIs(t, gotErr, merr.ErrServiceWriteOutcomeUnknown)
		require.False(t, merr.IsRetryableErr(gotErr))
	})
}

func TestMidRequestSplitIdempotentAutoIDRestabilizesPendingRowsWithoutDropOrDuplicate(t *testing.T) {
	paramtable.Init()
	resetProxyIdempotencyParams(t)
	mq := &paramtable.Get().MQCfg.Type
	prevMQ := mq.SwapTempValue("pulsar")
	t.Cleanup(func() { mq.SwapTempValue(prevMQ) })
	metacache.MockWriteSchemaForTest(t)

	ctx := t.Context()
	schema, err := newSchemaInfo(&schemapb.CollectionSchema{
		Name: "mid_split_autoid",
		Fields: []*schemapb.FieldSchema{
			{Name: "pk", FieldID: 101, DataType: schemapb.DataType_Int64, IsPrimaryKey: true, AutoID: true},
			{Name: "value", FieldID: 102, DataType: schemapb.DataType_Int64},
		},
	})
	require.NoError(t, err)

	// Pre-split: 2 unsplit shards ["s", "u"]. Post-split: "s" -> ("t1"{0}, "t2"{2}), "u"{1,3}, ShardModulus=4.
	preChannels := []string{"s", "u"}
	postNames := []string{"u", "t1", "t2"}
	postTable, err := routing.Compile(postNames, []*etcdpb.CollectionShardInfo{
		{Residues: []uint32{1, 3}},
		{Residues: []uint32{0}},
		{Residues: []uint32{2}},
	}, 4)
	require.NoError(t, err)
	postRoute := routing.NewWriteRoute(postTable)

	preInfo := &collectionInfo{CollID: 100, DBName: "db", Schema: schema, VChannels: preChannels, UpdateTimestamp: 10}
	postInfo := &collectionInfo{CollID: 100, DBName: "db", Schema: schema, VChannels: postNames, WriteRoute: postRoute, UpdateTimestamp: 20}

	idAllocator := newInsertTaskIdempotencyIDAllocator(t, ctx)

	// Attempt 1: PreExecute runs at pre-split (M=2); Execute hits SHARD_FENCED on "s" (while "u" commits),
	// refreshes to post-split (M=4), restabilizes pending offsets in place, commits "t1", and fails transiently on "t2".
	cache1 := NewMockCache(t)
	cache1.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(int64(100), nil)
	cache1.EXPECT().GetCollectionInfo(mock.Anything, "db", "mid_split_autoid", int64(100)).Return(preInfo, nil).Once()
	cache1.EXPECT().GetPartitionInfo(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(&metacache.PartitionInfo{Name: "_default", PartitionID: 1}, nil)
	cache1.EXPECT().GetPartitionID(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(int64(1), nil).Maybe()
	cache1.EXPECT().GetCollectionInfo(mock.Anything, "", "", int64(100)).Return(preInfo, nil).Once()
	cache1.EXPECT().RemoveCollectionsByID(mock.Anything, int64(100)).Return(nil).Once()
	cache1.EXPECT().GetCollectionInfo(mock.Anything, "", "", int64(100)).Return(postInfo, nil).Once()

	type committedShard struct {
		pks        []int64
		offsets    []uint32
		timeTick   uint64
		dedupCount int
	}
	persisted := make(map[string]*committedShard)

	makeTask := func(c Cache, endTS uint64) *InsertTask {
		vals := []int64{1000, 1001, 1002, 1003, 1004, 1005, 1006, 1007}
		it := &InsertTask{
			baseTask:       baseTask{MetaCache: c},
			ctx:            ctx,
			idAllocator:    idAllocator,
			idempotencyKey: "explicit-mid-split-key",
			insertMsg: &BaseInsertTask{
				BaseMsg: msgstream.BaseMsg{
					BeginTimestamp: 100,
					EndTimestamp:   endTS,
				},
				InsertRequest: &msgpb.InsertRequest{
					Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_Insert},
					DbName:         "db",
					CollectionName: "mid_split_autoid",
					Version:        msgpb.InsertDataVersion_ColumnBased,
					NumRows:        uint64(len(vals)),
					FieldsData:     []*schemapb.FieldData{int64FieldData("value", 102, vals)},
				},
			},
		}
		return it
	}

	attempt1Round := 0
	wal1 := &splitRefusalWAL{append: func(msgs []message.MutableMessage) types.AppendResponses {
		resp := types.NewAppendResponseN(len(msgs))
		for i, msg := range msgs {
			wire := message.MustAsMutableInsertMessageV2(msg)
			body := wire.MustBody()
			pks := slices.Clone(body.GetRows().GetPrimaryKeys().GetIntId().GetData())
			offsets := slices.Clone(body.GetRows().GetRequestRowMapping().GetRowOffsets())
			if attempt1Round == 0 {
				if msg.VChannel() == "s" {
					resp.Responses[i].Error = status.NewShardFenced("s fenced before attempt 1 execute")
					continue
				}
				require.Equal(t, "u", msg.VChannel())
				persisted["u"] = &committedShard{pks: pks, offsets: offsets, timeTick: 321}
				resp.Responses[i].AppendResult = &types.AppendResult{TimeTick: 321}
				continue
			}
			switch msg.VChannel() {
			case "t1":
				persisted["t1"] = &committedShard{pks: pks, offsets: offsets, timeTick: 333}
				resp.Responses[i].AppendResult = &types.AppendResult{TimeTick: 333}
			case "t2":
				resp.Responses[i].Error = merr.ErrServiceRateLimit
			default:
				t.Fatalf("unexpected vchannel in round 1: %s", msg.VChannel())
			}
		}
		attempt1Round++
		return resp
	}}
	p1 := mockey.Mock(streaming.WAL).Return(wal1).Build()
	task1 := makeTask(cache1, 5000)
	require.NoError(t, task1.PreExecute(ctx))
	preExecuteUOffsets := make(map[int]int64)
	for off := 1; off < 8; off += 2 {
		preExecuteUOffsets[off] = task1.insertMsg.RowIDs[off]
	}
	require.NoError(t, task1.Execute(ctx))
	p1.UnPatch()
	require.ErrorIs(t, merr.Error(task1.Result().GetStatus()), merr.ErrServiceRateLimit)
	// Committed sibling "u" RowIDs were never mutated during in-Execute restabilization.
	for off, wantPK := range preExecuteUOffsets {
		require.Equal(t, wantPK, task1.insertMsg.RowIDs[off])
	}
	require.Contains(t, persisted, "u")
	require.Contains(t, persisted, "t1")
	require.NotContains(t, persisted, "t2")

	// Attempt 2: Client retries the same IdempotencyKey with a fresh task (higher EndTs=9999) under post-split route.
	cache2 := NewMockCache(t)
	cache2.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(int64(100), nil)
	cache2.EXPECT().GetCollectionInfo(mock.Anything, "db", "mid_split_autoid", int64(100)).Return(postInfo, nil).Once()
	cache2.EXPECT().GetPartitionInfo(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(&metacache.PartitionInfo{Name: "_default", PartitionID: 1}, nil)
	cache2.EXPECT().GetPartitionID(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(int64(1), nil).Maybe()

	wal2 := &splitRefusalWAL{append: func(msgs []message.MutableMessage) types.AppendResponses {
		resp := types.NewAppendResponseN(len(msgs))
		for i, msg := range msgs {
			wire := message.MustAsMutableInsertMessageV2(msg)
			body := wire.MustBody()
			pks := slices.Clone(body.GetRows().GetPrimaryKeys().GetIntId().GetData())
			offsets := slices.Clone(body.GetRows().GetRequestRowMapping().GetRowOffsets())
			if prev, exists := persisted[msg.VChannel()]; exists {
				// WAL dedup window hit: incoming RowOffsets MUST match Attempt 1's committed offsets!
				require.Equal(t, prev.offsets, offsets, "vchannel %s offset mismatch would drop/duplicate rows", msg.VChannel())
				prev.dedupCount++
				extra, extraErr := anypb.New(&messagespb.IdempotentInsertResult{
					Ids:        &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: prev.pks}}},
					RowOffsets: prev.offsets,
				})
				require.NoError(t, extraErr)
				resp.Responses[i].AppendResult = &types.AppendResult{TimeTick: prev.timeTick, Extra: extra}
				continue
			}
			require.Equal(t, "t2", msg.VChannel())
			persisted["t2"] = &committedShard{pks: pks, offsets: offsets, timeTick: 345}
			resp.Responses[i].AppendResult = &types.AppendResult{TimeTick: 345}
		}
		return resp
	}}
	p2 := mockey.Mock(streaming.WAL).Return(wal2).Build()
	defer p2.UnPatch()

	task2 := makeTask(cache2, 9999)
	require.NoError(t, task2.PreExecute(ctx))
	require.NoError(t, task2.Execute(ctx))
	require.True(t, merr.Ok(task2.Result().GetStatus()))
	// Committed WAL MaxTimeTick (345) overwrites PreExecute's placeholder EndTs (9999).
	require.Equal(t, uint64(345), task2.Result().GetTimestamp())
	require.Equal(t, 1, persisted["u"].dedupCount)
	require.Equal(t, 1, persisted["t1"].dedupCount)

	// Reconstruct the full persisted table across u + t1 + t2: every row 0..7 is persisted once
	// and task2.Result().IDs matches the exact persisted PK at every offset!
	finalIDs := task2.Result().GetIDs().GetIntId().GetData()
	require.Len(t, finalIDs, 8)
	seenOffsets := make(map[uint32]int64)
	for _, shard := range persisted {
		for j, off := range shard.offsets {
			require.Equal(t, shard.pks[j], finalIDs[off], "offset %d returned wrong PK", off)
			seenOffsets[off] = shard.pks[j]
		}
	}
	require.Len(t, seenOffsets, 8)
}

func TestPartialUpsertMixedSplitRefusalAndCASConflictRefreshesRouteBeforeRebuild(t *testing.T) {
	origBase, origMax := metacache.SplitRefusalRetryBaseDelay, metacache.SplitRefusalRetryMaxDelay
	metacache.SplitRefusalRetryBaseDelay = time.Microsecond
	metacache.SplitRefusalRetryMaxDelay = time.Microsecond
	t.Cleanup(func() {
		metacache.SplitRefusalRetryBaseDelay, metacache.SplitRefusalRetryMaxDelay = origBase, origMax
	})
	nextAlloc := int64(50000)
	alloc := mockey.Mock((*allocator.IDAllocator).Alloc).To(func(_ *allocator.IDAllocator, count uint32) (int64, int64, error) {
		begin := nextAlloc
		nextAlloc += int64(count)
		return begin, nextAlloc, nil
	}).Build()
	defer alloc.UnPatch()

	names := []string{"s", "u", "a", "b"}
	info := []*etcdpb.CollectionShardInfo{
		{State: etcdpb.ShardState_ShardSplitSourcePreparing},
		{Residues: []uint32{1, 3}},
		{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{0}},
		{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{2}},
	}
	table, err := routing.Compile(names, info, 4)
	require.NoError(t, err)
	preparing := routing.NewWriteRoute(table)
	active, err := routing.Compile([]string{"u", "a", "b"}, []*etcdpb.CollectionShardInfo{
		{Residues: []uint32{1, 3}}, {Residues: []uint32{0}}, {Residues: []uint32{2}},
	}, 4)
	require.NoError(t, err)
	final := routing.NewWriteRoute(active)

	var sPK, uPK int64
	for cand := int64(1); cand < 1000 && (sPK == 0 || uPK == 0); cand++ {
		h, hashErr := typeutil.Hash32Int64(cand)
		require.NoError(t, hashErr)
		if active.LocateByHash(h).LogicalVChannel == "u" && uPK == 0 {
			uPK = cand
		} else if active.LocateByHash(h).LogicalVChannel == "a" && sPK == 0 {
			sPK = cand
		}
	}
	ids := []int64{sPK, uPK}

	t.Run("replace waits for switch without burning CAS budget and commits on refreshed route", func(t *testing.T) {
		task := partialUpdateAutoIDInsertTestTask(t, false)
		pkField := task.schema.Fields[0]
		pkField.AutoID = false
		tags := arrayIntFieldSchema("tags", false, 16)
		task.schema = mustNewSchemaInfo(&schemapb.CollectionSchema{Name: task.req.CollectionName, Fields: []*schemapb.FieldSchema{pkField, tags}})
		task.vChannels, task.writeRoute, task.routeUpdateTS = names, preparing, 10
		task.req.NumRows = uint32(len(ids))
		task.upsertMsg.InsertMsg.NumRows = uint64(len(ids))
		task.req.FieldsData = []*schemapb.FieldData{partialUpdateCASPKFieldData(ids), arrayLongFieldData("tags", [][]int64{{10}, {20}})}
		task.req.FieldOps = []*schemapb.FieldPartialUpdateOp{{FieldName: "tags", Op: schemapb.FieldPartialUpdateOp_REPLACE}}
		task.upsertMsg.InsertMsg.FieldsData = task.req.FieldsData
		task.partialUpdateOriginalFields = cloneFieldDataList(task.req.FieldsData)
		plans, _, planErr := resolveFieldPartialUpdateOps(task.req, task.schema)
		require.NoError(t, planErr)
		task.fieldPartialUpdatePlans = plans

		cache := NewMockCache(t)
		task.MetaCache = cache
		cache.EXPECT().GetPartitionID(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(int64(12), nil).Maybe()
		cache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(task.collectionID, nil).Maybe()
		stalled := &collectionInfo{CollID: task.collectionID, VChannels: names, WriteRoute: preparing, UpdateTimestamp: 10}
		switched := &collectionInfo{CollID: task.collectionID, VChannels: final.Channels, WriteRoute: final, UpdateTimestamp: 20, ReadShardEpoch: 1}
		refreshCalls := 0
		cache.EXPECT().RemoveCollectionsByID(mock.Anything, task.collectionID).Return(nil)
		cache.EXPECT().GetCollectionInfo(mock.Anything, "", "", task.collectionID).RunAndReturn(func(context.Context, string, string, int64) (*collectionInfo, error) {
			refreshCalls++
			// First 6 calls are 3 RefreshCollectionOnce pairs (cached check + post-evict fetch):
			// 2 stalled rounds at UpdateTimestamp=10 followed by UpdateTimestamp=20.
			if refreshCalls < 6 {
				return stalled, nil
			}
			return switched, nil
		})

		wal := newPartialUpdateCASTestWAL(t, 9)
		old := streaming.WAL()
		streaming.SetWALForTest(wal)
		defer streaming.SetWALForTest(old)

		readCalls := 0
		read := mockey.Mock(retrieveByPKs).To(func(_ context.Context, _ *UpsertTask, requested *schemapb.IDs, _ []string) (*milvuspb.QueryResults, segcore.StorageCost, error) {
			readCalls++
			pks := requested.GetIntId().Data
			rows := make([][]int64, len(pks))
			for _, proof := range task.partialUpdateCASGroups {
				proof.ReadTs = uint64(200 + readCalls)
			}
			field := arrayLongFieldData("tags", rows)
			field.FieldId = tags.FieldID
			return &milvuspb.QueryResults{Status: merr.Success(), FieldsData: []*schemapb.FieldData{partialUpdateCASPKFieldData(pks), field}}, segcore.StorageCost{}, nil
		}).Build()
		defer read.UnPatch()

		var seenRound2Channels []string
		wal.appendHook = func(_ context.Context, msgs ...message.MutableMessage) streaming.AppendResponses {
			out := types.NewAppendResponseN(len(msgs))
			for i, msg := range msgs {
				if wal.appendCalls == 1 {
					if msg.VChannel() == "s" {
						out.Responses[i].Error = status.NewShardFenced("s fenced")
					} else {
						out.Responses[i].Error = status.NewPartialUpdateRetryable("u concurrent CAS conflict")
					}
					continue
				}
				seenRound2Channels = append(seenRound2Channels, msg.VChannel())
				out.Responses[i].AppendResult = &types.AppendResult{TimeTick: 444}
			}
			return out
		}

		ctx := t.Context()
		require.NoError(t, task.prepareUpsert(ctx))
		require.NoError(t, task.insertPreExecute(ctx))
		require.NoError(t, task.deletePreExecute(ctx))
		require.NoError(t, task.Execute(ctx))
		require.NoError(t, task.PostExecute(ctx))
		require.True(t, merr.Ok(task.Result().GetStatus()))
		require.Equal(t, uint64(444), task.Result().GetTimestamp())
		require.ElementsMatch(t, []string{"a", "u"}, seenRound2Channels)
		require.Equal(t, 2, readCalls, "route converged before rereading so only 1 CAS reread occurred")
	})

	t.Run("relative partial update mixed split refusal and CAS conflict fails non-retriably with synced status", func(t *testing.T) {
		task := partialUpdateAutoIDInsertTestTask(t, false)
		pkField := task.schema.Fields[0]
		pkField.AutoID = false
		tags := arrayIntFieldSchema("tags", false, 16)
		task.schema = mustNewSchemaInfo(&schemapb.CollectionSchema{Name: task.req.CollectionName, Fields: []*schemapb.FieldSchema{pkField, tags}})
		task.vChannels, task.writeRoute, task.routeUpdateTS = names, preparing, 10
		task.req.NumRows = uint32(len(ids))
		task.upsertMsg.InsertMsg.NumRows = uint64(len(ids))
		task.req.FieldsData = []*schemapb.FieldData{partialUpdateCASPKFieldData(ids), arrayLongFieldData("tags", [][]int64{{10}, {20}})}
		task.req.FieldOps = []*schemapb.FieldPartialUpdateOp{{FieldName: "tags", Op: schemapb.FieldPartialUpdateOp_ARRAY_APPEND}}
		task.upsertMsg.InsertMsg.FieldsData = task.req.FieldsData
		task.partialUpdateOriginalFields = cloneFieldDataList(task.req.FieldsData)
		plans, _, planErr := resolveFieldPartialUpdateOps(task.req, task.schema)
		require.NoError(t, planErr)
		task.fieldPartialUpdatePlans = plans

		cache := NewMockCache(t)
		task.MetaCache = cache
		cache.EXPECT().GetPartitionID(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(int64(12), nil).Maybe()

		wal := newPartialUpdateCASTestWAL(t, 9)
		old := streaming.WAL()
		streaming.SetWALForTest(wal)
		defer streaming.SetWALForTest(old)

		read := mockey.Mock(retrieveByPKs).To(func(_ context.Context, _ *UpsertTask, requested *schemapb.IDs, _ []string) (*milvuspb.QueryResults, segcore.StorageCost, error) {
			pks := requested.GetIntId().Data
			rows := make([][]int64, len(pks))
			for _, proof := range task.partialUpdateCASGroups {
				proof.ReadTs = 200
			}
			field := arrayLongFieldData("tags", rows)
			field.FieldId = tags.FieldID
			return &milvuspb.QueryResults{Status: merr.Success(), FieldsData: []*schemapb.FieldData{partialUpdateCASPKFieldData(pks), field}}, segcore.StorageCost{}, nil
		}).Build()
		defer read.UnPatch()

		wal.appendHook = func(_ context.Context, msgs ...message.MutableMessage) streaming.AppendResponses {
			out := types.NewAppendResponseN(len(msgs))
			for i, msg := range msgs {
				if msg.VChannel() == "s" {
					out.Responses[i].Error = status.NewShardFenced("s fenced")
				} else {
					out.Responses[i].Error = status.NewPartialUpdateRetryable("u CAS conflict")
				}
			}
			return out
		}

		ctx := t.Context()
		require.NoError(t, task.prepareUpsert(ctx))
		require.NoError(t, task.insertPreExecute(ctx))
		require.NoError(t, task.deletePreExecute(ctx))
		gotErr := task.Execute(ctx)
		require.ErrorIs(t, gotErr, merr.ErrCollectionPartialUpdateConflict)
		require.False(t, merr.IsRetryableErr(gotErr))
		require.ErrorIs(t, merr.Error(task.Result().GetStatus()), merr.ErrCollectionPartialUpdateConflict)
	})

	t.Run("terminal CAS attempt with mixed split refusal and CAS conflict aborts immediately without stalled route refresh", func(t *testing.T) {
		task := partialUpdateAutoIDInsertTestTask(t, false)
		pkField := task.schema.Fields[0]
		pkField.AutoID = false
		tags := arrayIntFieldSchema("tags", false, 16)
		task.schema = mustNewSchemaInfo(&schemapb.CollectionSchema{Name: task.req.CollectionName, Fields: []*schemapb.FieldSchema{pkField, tags}})
		task.vChannels, task.writeRoute, task.routeUpdateTS = names, preparing, 10
		task.req.NumRows = uint32(len(ids))
		task.upsertMsg.InsertMsg.NumRows = uint64(len(ids))
		task.req.FieldsData = []*schemapb.FieldData{partialUpdateCASPKFieldData(ids), arrayLongFieldData("tags", [][]int64{{10}, {20}})}
		task.req.FieldOps = []*schemapb.FieldPartialUpdateOp{{FieldName: "tags", Op: schemapb.FieldPartialUpdateOp_REPLACE}}
		task.upsertMsg.InsertMsg.FieldsData = task.req.FieldsData
		task.partialUpdateOriginalFields = cloneFieldDataList(task.req.FieldsData)
		plans, _, planErr := resolveFieldPartialUpdateOps(task.req, task.schema)
		require.NoError(t, planErr)
		task.fieldPartialUpdatePlans = plans

		cache := NewMockCache(t)
		task.MetaCache = cache
		cache.EXPECT().GetPartitionID(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(int64(12), nil).Maybe()

		wal := newPartialUpdateCASTestWAL(t, 9)
		old := streaming.WAL()
		streaming.SetWALForTest(wal)
		defer streaming.SetWALForTest(old)

		read := mockey.Mock(retrieveByPKs).To(func(_ context.Context, _ *UpsertTask, requested *schemapb.IDs, _ []string) (*milvuspb.QueryResults, segcore.StorageCost, error) {
			pks := requested.GetIntId().Data
			rows := make([][]int64, len(pks))
			for _, proof := range task.partialUpdateCASGroups {
				proof.ReadTs = 200
			}
			field := arrayLongFieldData("tags", rows)
			field.FieldId = tags.FieldID
			return &milvuspb.QueryResults{Status: merr.Success(), FieldsData: []*schemapb.FieldData{partialUpdateCASPKFieldData(pks), field}}, segcore.StorageCost{}, nil
		}).Build()
		defer read.UnPatch()

		wal.appendHook = func(_ context.Context, msgs ...message.MutableMessage) streaming.AppendResponses {
			out := types.NewAppendResponseN(len(msgs))
			for i, msg := range msgs {
				// First N-1 attempts hit pure CAS conflict; final attempt hits mixed SHARD_FENCED + CAS conflict.
				// Because no CAS retry remains, appendUpsertAttempt must NOT call cache refresh at all.
				if wal.appendCalls == partialUpdateCASMaxRetryAttempts && msg.VChannel() == "s" {
					out.Responses[i].Error = status.NewShardFenced("s fenced on final CAS attempt")
				} else {
					out.Responses[i].Error = status.NewPartialUpdateRetryable("u CAS conflict")
				}
			}
			return out
		}

		ctx := t.Context()
		require.NoError(t, task.prepareUpsert(ctx))
		require.NoError(t, task.insertPreExecute(ctx))
		require.NoError(t, task.deletePreExecute(ctx))
		gotErr := task.Execute(ctx)
		require.ErrorIs(t, gotErr, merr.ErrServiceUnavailable)
		require.Equal(t, partialUpdateCASMaxRetryAttempts, wal.appendCalls)
		require.ErrorIs(t, merr.Error(task.Result().GetStatus()), merr.ErrServiceUnavailable)
	})
}

func TestSameRoundPartialCommitAfterSplitRefusalProjectsOutcomeUnknown(t *testing.T) {
	origBase, origMax := metacache.SplitRefusalRetryBaseDelay, metacache.SplitRefusalRetryMaxDelay
	metacache.SplitRefusalRetryBaseDelay = time.Microsecond
	metacache.SplitRefusalRetryMaxDelay = time.Microsecond
	defer func() {
		metacache.SplitRefusalRetryBaseDelay = origBase
		metacache.SplitRefusalRetryMaxDelay = origMax
	}()

	// Single source shard S splitting into targets a and b.
	names := []string{"s", "a", "b"}
	prepTable, err := routing.Compile(names, []*etcdpb.CollectionShardInfo{
		{State: etcdpb.ShardState_ShardSplitSourcePreparing},
		{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{0}},
		{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{1}},
	}, 2)
	require.NoError(t, err)
	preparing := routing.NewWriteRoute(prepTable)
	activeTable, err := routing.Compile([]string{"a", "b"}, []*etcdpb.CollectionShardInfo{
		{Residues: []uint32{0}},
		{Residues: []uint32{1}},
	}, 2)
	require.NoError(t, err)
	final := routing.NewWriteRoute(activeTable)

	// Pick two keys landing on distinct target shards a and b.
	var kA, kB int64
	for k := int64(1); k < 1000 && (kA == 0 || kB == 0); k++ {
		h, hErr := typeutil.Hash32Int64(k)
		require.NoError(t, hErr)
		ch := activeTable.LocateByHash(h).LogicalVChannel
		if ch == "a" && kA == 0 {
			kA = k
		} else if ch == "b" && kB == 0 {
			kB = k
		}
	}
	require.NotZero(t, kA)
	require.NotZero(t, kB)
	ids := []int64{kA, kB}

	// Verify evaluateSplitAppend preserves ErrServiceWriteOutcomeUnknown precedence over
	// other errors while recording same-round commits regardless of response ordering.
	m0 := message.NewInsertMessageBuilderV2().WithHeader(&message.InsertMessageHeaderV2{}).WithBody(&messagespb.InsertMessageBody{}).WithVChannel("a").MustBuildMutable()
	m1 := message.NewInsertMessageBuilderV2().WithHeader(&message.InsertMessageHeaderV2{}).WithBody(&messagespb.InsertMessageBody{}).WithVChannel("b").MustBuildMutable()
	m2 := message.NewInsertMessageBuilderV2().WithHeader(&message.InsertMessageHeaderV2{}).WithBody(&messagespb.InsertMessageBody{}).WithVChannel("c").MustBuildMutable()
	precOut := evaluateSplitAppend([]message.MutableMessage{m0, m1, m2}, types.AppendResponses{
		Responses: []types.AppendResponse{
			{Error: status.NewSchemaVersionMismatch("mismatch")},
			{Error: status.MarkAppendOutcomeUnknown(errors.New("lost ack"))},
			{AppendResult: &types.AppendResult{TimeTick: 10}},
		},
	}, false)
	require.True(t, precOut.hasCommitted)
	require.ErrorIs(t, precOut.err, merr.ErrServiceWriteOutcomeUnknown)
	require.Contains(t, precOut.err.Error(), "vchannel=b")

	for _, okFirst := range []bool{true, false} {
		orderName := "T1_ok_T2_mismatch"
		if !okFirst {
			orderName = "T1_mismatch_T2_ok"
		}
		for _, tc := range []struct {
			name string
			key  string
			want error
		}{
			{"unkeyed_insert", "", merr.ErrServiceWriteOutcomeUnknown},
			{"keyed_insert", "safe-ik", merr.ErrCollectionSchemaMismatch},
			{"full_upsert", "", merr.ErrServiceWriteOutcomeUnknown},
			{"post_split_delete", "", merr.ErrServiceWriteOutcomeUnknown},
		} {
			t.Run(orderName+"/"+tc.name, func(t *testing.T) {
				ut := partialUpdateCASRealPackTestTask(t, ids, ids, ids)
				cache := NewMockCache(t)
				cache.EXPECT().GetPartitionID(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(int64(12), nil).Maybe()
				cache.EXPECT().RemoveCollectionsByID(mock.Anything, ut.collectionID).Return(nil).Maybe()
				cache.EXPECT().GetCollectionInfo(mock.Anything, "", "", ut.collectionID).Return(&collectionInfo{
					CollID: ut.collectionID, VChannels: final.Channels, WriteRoute: final, UpdateTimestamp: 99,
				}, nil).Once()

				round := 0
				wal := &splitRefusalWAL{append: func(msgs []message.MutableMessage) types.AppendResponses {
					resp := types.NewAppendResponseN(len(msgs))
					if round == 0 {
						for i := range msgs {
							resp.Responses[i].Error = status.NewShardFenced("s fenced")
						}
					} else {
						require.Len(t, msgs, 2)
						okIdx, errIdx := 0, 1
						if !okFirst {
							okIdx, errIdx = 1, 0
						}
						resp.Responses[okIdx].AppendResult = &types.AppendResult{TimeTick: 321}
						resp.Responses[errIdx].Error = status.NewSchemaVersionMismatch("schema changed on sibling target")
					}
					round++
					return resp
				}}
				p := mockey.Mock(streaming.WAL).Return(wal).Build()
				defer p.UnPatch()

				switch tc.name {
				case "unkeyed_insert", "keyed_insert":
					it := &InsertTask{
						baseTask:           baseTask{MetaCache: cache},
						ctx:                t.Context(),
						collectionID:       ut.collectionID,
						vChannels:          names,
						writeRoute:         preparing,
						schema:             ut.schema.CollectionSchema,
						insertMsg:          ut.upsertMsg.InsertMsg,
						result:             ut.result,
						idempotencyKey:     tc.key,
						idempotencyEnabled: tc.key != "",
					}
					require.NoError(t, it.Execute(t.Context()))
					stErr := merr.Error(it.result.GetStatus())
					require.ErrorIs(t, stErr, tc.want)
					require.Equal(t, tc.key != "", triggersAutomaticClientReplay(stErr))
				case "full_upsert":
					ut.MetaCache = cache
					ut.vChannels = names
					ut.writeRoute = preparing
					ut.req.PartialUpdate = false
					ut.partialState = nil
					ut.partialUpdateCASGroups = nil
					gotErr := ut.Execute(t.Context())
					require.ErrorIs(t, gotErr, tc.want)
					require.False(t, triggersAutomaticClientReplay(gotErr))
					require.ErrorIs(t, merr.Error(ut.Result().GetStatus()), tc.want)
				case "post_split_delete":
					dt := &DeleteTask{
						baseTask: baseTask{MetaCache: cache}, ctx: t.Context(), ts: 123,
						collectionID: ut.collectionID, req: &milvuspb.DeleteRequest{CollectionName: "c", Expr: "pk >= 1"},
						vChannels: preparing.Channels, writeRoute: preparing, primaryKeys: partialUpdateCASIDs(ids),
						idAllocator: &mockIDAllocatorInterface{},
					}
					gotErr := dt.Execute(t.Context())
					require.ErrorIs(t, gotErr, tc.want)
					require.False(t, triggersAutomaticClientReplay(gotErr))
				}
			})
		}
	}

	t.Run("delete split retry preserves sibling IgnoreOperation and allocates post-append fresh TSO", func(t *testing.T) {
		names4 := []string{"s", "u", "a", "b"}
		prepTable4, pErr := routing.Compile(names4, []*etcdpb.CollectionShardInfo{
			{State: etcdpb.ShardState_ShardSplitSourcePreparing},
			{Residues: []uint32{1, 3}},
			{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{0}},
			{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{2}},
		}, 4)
		require.NoError(t, pErr)
		prep4 := routing.NewWriteRoute(prepTable4)
		finTable4, fErr := routing.Compile([]string{"u", "a", "b"}, []*etcdpb.CollectionShardInfo{
			{Residues: []uint32{1, 3}},
			{Residues: []uint32{0}},
			{Residues: []uint32{2}},
		}, 4)
		require.NoError(t, fErr)
		fin4 := routing.NewWriteRoute(finTable4)

		var kU, kS int64
		for k := int64(1); k < 1000 && (kU == 0 || kS == 0); k++ {
			h, hErr := typeutil.Hash32Int64(k)
			require.NoError(t, hErr)
			ch := finTable4.LocateByHash(h).LogicalVChannel
			if ch == "u" && kU == 0 {
				kU = k
			} else if ch != "u" && kS == 0 {
				kS = k
			}
		}
		cache := NewMockCache(t)
		cache.EXPECT().RemoveCollectionsByID(mock.Anything, int64(77)).Return(nil).Maybe()
		cache.EXPECT().GetCollectionInfo(mock.Anything, "", "", int64(77)).Return(&collectionInfo{
			CollID: 77, VChannels: fin4.Channels, WriteRoute: fin4, UpdateTimestamp: 50,
		}, nil).Once()

		round := 0
		wal := &splitRefusalWAL{append: func(msgs []message.MutableMessage) types.AppendResponses {
			resp := types.NewAppendResponseN(len(msgs))
			for i, msg := range msgs {
				if round == 0 {
					if msg.VChannel() == "u" {
						resp.Responses[i].Error = status.NewIgnoreOperation("no matching pks on u")
					} else {
						resp.Responses[i].Error = status.NewShardFenced("s fenced")
					}
				} else {
					require.NotEqual(t, "u", msg.VChannel(), "ignored sibling must not be retried")
					resp.Responses[i].AppendResult = &types.AppendResult{TimeTick: 400}
				}
			}
			round++
			return resp
		}}
		p := mockey.Mock(streaming.WAL).Return(wal).Build()
		defer p.UnPatch()

		tso := &stubTsoAllocator{alloc: func(context.Context) (Timestamp, error) {
			return 900, nil
		}}
		dt := &DeleteTask{
			baseTask: baseTask{MetaCache: cache}, ctx: t.Context(), ts: 100,
			collectionID: 77, req: &milvuspb.DeleteRequest{CollectionName: "c", Expr: "pk >= 1"},
			vChannels: prep4.Channels, writeRoute: prep4, primaryKeys: partialUpdateCASIDs([]int64{kU, kS}),
			idAllocator: &mockIDAllocatorInterface{}, tsoAllocator: tso,
		}
		require.NoError(t, dt.Execute(t.Context()))
		require.Equal(t, int64(2), dt.count)
		require.Equal(t, 1, tso.calls)
		require.Equal(t, uint64(900), dt.sessionTS)
	})
}

func TestColdCacheGetCollectionIDCanceledDuringSplitRefusalRetry(t *testing.T) {
	paramtable.Init()
	origBase, origMax := metacache.SplitRefusalRetryBaseDelay, metacache.SplitRefusalRetryMaxDelay
	metacache.SplitRefusalRetryBaseDelay = 500 * time.Millisecond
	metacache.SplitRefusalRetryMaxDelay = 500 * time.Millisecond
	defer func() {
		metacache.SplitRefusalRetryBaseDelay = origBase
		metacache.SplitRefusalRetryMaxDelay = origMax
	}()

	for _, op := range []string{"insert", "upsert"} {
		t.Run(op, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			root := mocks.NewMockMixCoordClient(t)
			descCalls := 0
			root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Call.Run(func(mock.Arguments) {
				descCalls++
				if descCalls == 1 {
					go func() {
						time.Sleep(15 * time.Millisecond)
						cancel()
					}()
				}
			}).Return(nil, status.NewShardFenced("source shard fenced during cold fill"))
			cache, err := metacache.NewMetaCache(root)
			require.NoError(t, err)
			defer cache.Close()

			start := time.Now()
			var preErr error
			if op == "insert" {
				it := &InsertTask{
					baseTask: baseTask{MetaCache: cache},
					ctx:      ctx,
					insertMsg: &BaseInsertTask{
						InsertRequest: &msgpb.InsertRequest{
							Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_Insert},
							DbName:         "default",
							CollectionName: "cold_coll",
							Version:        msgpb.InsertDataVersion_ColumnBased,
							NumRows:        1,
							FieldsData:     []*schemapb.FieldData{partialUpdateCASPKFieldData([]int64{1})},
						},
					},
				}
				preErr = it.PreExecute(ctx)
			} else {
				ut := &UpsertTask{
					baseTask: baseTask{MetaCache: cache},
					ctx:      ctx,
					req: &milvuspb.UpsertRequest{
						Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_Upsert},
						DbName:         "default",
						CollectionName: "cold_coll",
						NumRows:        1,
						FieldsData:     []*schemapb.FieldData{partialUpdateCASPKFieldData([]int64{1})},
					},
					upsertMsg: &msgstream.UpsertMsg{
						InsertMsg: &msgstream.InsertMsg{InsertRequest: &msgpb.InsertRequest{}},
						DeleteMsg: &msgstream.DeleteMsg{DeleteRequest: &msgpb.DeleteRequest{}},
					},
				}
				preErr = ut.PreExecute(ctx)
			}
			require.ErrorIs(t, preErr, context.Canceled)
			require.Less(t, time.Since(start), 400*time.Millisecond, "cold-cache GetCollectionID must abort promptly on ctx cancellation instead of blocking through SplitRefusalRetry")
		})
	}
}

type snSplitSchemaClient struct {
	streaming.SchemaClient
	stateFn func(context.Context, string) (streaming.CurrentWriteState, error)
}

func (c *snSplitSchemaClient) GetCurrentWriteState(ctx context.Context, vchannel string) (streaming.CurrentWriteState, error) {
	return c.stateFn(ctx, vchannel)
}

func TestRoutingStalePatchesWriteRouteFromSingleShardSNInOneHopWithoutRootCoord(t *testing.T) {
	mq := &paramtable.Get().MQCfg.Type
	previous := mq.SwapTempValue("pulsar")
	t.Cleanup(func() { mq.SwapTempValue(previous) })

	ids := make([]int64, 16)
	for i := range ids {
		ids[i] = int64(500 + i)
	}

	for _, operation := range []string{"insert", "upsert", "delete"} {
		t.Run(operation, func(t *testing.T) {
			ut := partialUpdateCASRealPackTestTask(t, ids, ids, ids)
			root := mocks.NewMockMixCoordClient(t)
			cache, err := metacache.NewMetaCache(root)
			require.NoError(t, err)
			defer cache.Close()

			dbName := ut.upsertMsg.InsertMsg.GetDbName()
			if dbName == "" {
				dbName = "default"
			}
			// Seed initial unsplit 2-shard collection ["s", "u"] via one DescribeCollection;
			// subsequent ROUTING_STALE retry MUST NOT issue any further DescribeCollection RPC!
			root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
				Status:               merr.Success(),
				DbName:               dbName,
				CollectionID:         ut.collectionID,
				Schema:               ut.schema.CollectionSchema,
				ShardsNum:            2,
				VirtualChannelNames:  []string{"s", "u"},
				PhysicalChannelNames: []string{"p0", "p1"},
				UpdateTimestamp:      10,
			}, nil).Once()
			root.EXPECT().ShowPartitions(mock.Anything, mock.Anything).Return(&milvuspb.ShowPartitionsResponse{
				Status:               merr.Success(),
				PartitionNames:       []string{"_default"},
				PartitionIDs:         []int64{12},
				CreatedTimestamps:    []uint64{1},
				CreatedUtcTimestamps: []uint64{1},
			}, nil).Maybe()

			pSchemaVer := mockey.Mock((*snSplitSchemaClient).GetSchemaVersion).Return(ut.schema, nil).Build()
			defer pSchemaVer.UnPatch()

			var snCalls int
			snClient := &snSplitSchemaClient{
				stateFn: func(_ context.Context, vchannel string) (streaming.CurrentWriteState, error) {
					snCalls++
					require.Equal(t, "s", vchannel)
					return streaming.CurrentWriteState{
						Schema:        ut.schema,
						VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING,
						Split: &streamingpb.VChannelSplitState{
							SplitTaskId:          88,
							SourceVchannel:       "s",
							TargetVchannels:      []string{"a", "b"},
							ShardModulus:         4,
							FirstTargetResidues:  []uint32{0},
							SecondTargetResidues: []uint32{2},
						},
					}, nil
				},
			}

			alloc := mockey.Mock((*allocator.IDAllocator).Alloc).Return(int64(1000), int64(2000), nil).Build()
			defer alloc.UnPatch()

			var attempt int
			var committed []int64
			wal := &splitRefusalWAL{
				schemaClient: snClient,
				append: func(msgs []message.MutableMessage) types.AppendResponses {
					resp := types.NewAppendResponseN(len(msgs))
					for i, msg := range msgs {
						st := message.SplitTargetOf(msg)
						if attempt == 0 && msg.VChannel() == "s" {
							require.Nil(t, st, "attempt 0 sends untagged DML before learning Preparing state")
							resp.Responses[i].Error = status.NewRoutingStale("s entered SPLIT_SOURCE_PREPARING")
							continue
						}
						if msg.VChannel() == "s" {
							require.NotNil(t, st, "attempt 1 must tag _st from SN write state")
							require.Contains(t, []string{"a", "b"}, st.GetVchannel())
						} else {
							require.Equal(t, "u", msg.VChannel())
							require.Nil(t, st)
						}
						switch msg.MessageType() {
						case message.MessageTypeInsert:
							committed = append(committed, message.MustAsMutableInsertMessageV2(msg).MustBody().GetRows().GetPrimaryKeys().GetIntId().GetData()...)
						case message.MessageTypeUpsert:
							committed = append(committed, message.MustAsMutableUpsertMessageV2(msg).MustBody().GetRows().GetPrimaryKeys().GetIntId().GetData()...)
						case message.MessageTypeDelete:
							committed = append(committed, message.MustAsMutableDeleteMessageV1(msg).MustBody().GetPrimaryKeys().GetIntId().GetData()...)
						}
						resp.Responses[i].AppendResult = &types.AppendResult{TimeTick: 300}
					}
					attempt++
					return resp
				},
			}
			pWAL := mockey.Mock(streaming.WAL).Return(wal).Build()
			defer pWAL.UnPatch()

			initial, err := cache.GetCollectionInfo(t.Context(), dbName, ut.schema.GetName(), ut.collectionID)
			require.NoError(t, err)
			require.Nil(t, initial.WriteRoute)

			switch operation {
			case "insert":
				it := &InsertTask{
					baseTask:      baseTask{MetaCache: cache},
					ctx:           t.Context(),
					collectionID:  ut.collectionID,
					routeUpdateTS: initial.UpdateTimestamp,
					vChannels:     initial.VChannels,
					writeRoute:    initial.WriteRoute,
					schema:        ut.schema.CollectionSchema,
					insertMsg:     ut.upsertMsg.InsertMsg,
					result:        ut.result,
				}
				require.NoError(t, it.Execute(t.Context()))
			case "upsert":
				ut.MetaCache = cache
				ut.routeUpdateTS = initial.UpdateTimestamp
				ut.vChannels = initial.VChannels
				ut.writeRoute = initial.WriteRoute
				ut.req.PartialUpdate = false
				ut.partialState = nil
				ut.partialUpdateCASGroups = nil
				require.NoError(t, ut.Execute(t.Context()))
			case "delete":
				dt := &DeleteTask{
					baseTask:      baseTask{MetaCache: cache},
					ctx:           t.Context(),
					ts:            123,
					collectionID:  ut.collectionID,
					routeUpdateTS: initial.UpdateTimestamp,
					req:           &milvuspb.DeleteRequest{DbName: dbName, CollectionName: ut.schema.GetName(), Expr: "pk >= 500"},
					vChannels:     initial.VChannels,
					writeRoute:    initial.WriteRoute,
					primaryKeys:   partialUpdateCASIDs(ids),
					idAllocator:   &mockIDAllocatorInterface{},
				}
				require.NoError(t, dt.Execute(t.Context()))
			}
			require.Equal(t, 1, snCalls)
			require.ElementsMatch(t, ids, committed)

			// Verify MetaCache was patched in place while preserving DQL ReadVChannels = ["s", "u"].
			cachedAfter, err := cache.GetCollectionInfo(t.Context(), dbName, ut.schema.GetName(), ut.collectionID)
			require.NoError(t, err)
			require.NotNil(t, cachedAfter.WriteRoute)
			require.Equal(t, []string{"s", "u"}, cachedAfter.ReadVChannels)
		})
	}
}

func TestSplitRouteRetrySNFallbackBranches(t *testing.T) {
	origBase, origMax := metacache.SplitRefusalRetryBaseDelay, metacache.SplitRefusalRetryMaxDelay
	metacache.SplitRefusalRetryBaseDelay = time.Microsecond
	metacache.SplitRefusalRetryMaxDelay = time.Microsecond
	t.Cleanup(func() {
		metacache.SplitRefusalRetryBaseDelay, metacache.SplitRefusalRetryMaxDelay = origBase, origMax
	})

	split := &streamingpb.VChannelSplitState{
		SplitTaskId:          1,
		SourceVchannel:       "s",
		TargetVchannels:      []string{"a", "b"},
		ShardModulus:         2,
		FirstTargetResidues:  []uint32{0},
		SecondTargetResidues: []uint32{1},
	}
	baseInfo := &collectionInfo{CollID: 19, VChannels: []string{"s"}, UpdateTimestamp: 10}
	patchedInfo, _, err := baseInfo.WithPreparingShardSplit(split)
	require.NoError(t, err)
	switchedInfo := &collectionInfo{CollID: 19, VChannels: []string{"a", "b"}, UpdateTimestamp: 20}

	var snState streaming.CurrentWriteState
	var snErr error
	wal := &splitRefusalWAL{
		schemaClient: &snSplitSchemaClient{
			stateFn: func(context.Context, string) (streaming.CurrentWriteState, error) {
				return snState, snErr
			},
		},
	}
	pWAL := mockey.Mock(streaming.WAL).Return(wal).Build()
	defer pWAL.UnPatch()

	staleErrs := map[string]error{"s": status.NewRoutingStale("stale")}

	// 1. SN returns non-preparing state -> refreshRefused falls back to coord refresh.
	snState = streaming.CurrentWriteState{VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_NORMAL}
	cache1 := NewMockCache(t)
	cache1.EXPECT().GetCollectionInfo(mock.Anything, "", "", int64(19)).Return(switchedInfo, nil).Once()
	r1 := newSplitRouteRetry(10)
	got, err := r1.refreshRefused(t.Context(), cache1, 19, []string{"s"}, nil, staleErrs)
	require.NoError(t, err)
	require.Same(t, switchedInfo, got)

	// 2. currentRoute already has the preparing split (!changed) -> falls back to coord refresh.
	snState = streaming.CurrentWriteState{
		VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING,
		Split:         split,
	}
	cache2 := NewMockCache(t)
	cache2.EXPECT().GetCollectionInfo(mock.Anything, "", "", int64(19)).Return(switchedInfo, nil).Once()
	r2 := newSplitRouteRetry(10)
	got, err = r2.refreshRefused(t.Context(), cache2, 19, []string{"s"}, patchedInfo.WriteRoute, staleErrs)
	require.NoError(t, err)
	require.Same(t, switchedInfo, got)

	// 3. PatchPreparingShardSplit fails on incompatible split -> falls back to coord refresh.
	snState = streaming.CurrentWriteState{
		VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING,
		Split: &streamingpb.VChannelSplitState{
			SourceVchannel:  "unknown_src",
			TargetVchannels: []string{"a", "b"},
			ShardModulus:    2,
		},
	}
	cache3 := NewMockCache(t)
	cache3.EXPECT().GetCollectionInfo(mock.Anything, "", "", int64(19)).Return(switchedInfo, nil).Once()
	r3 := newSplitRouteRetry(10)
	got, err = r3.refreshRefused(t.Context(), cache3, 19, []string{"s"}, nil, staleErrs)
	require.NoError(t, err)
	require.Same(t, switchedInfo, got)

	// 4. refreshUnsupportedSplitRefusal falls back to RemoveCollectionsByID when SN is non-preparing or patch fails.
	cache4 := NewMockCache(t)
	cache4.EXPECT().RemoveCollectionsByID(mock.Anything, int64(19)).Return(nil).Times(2)
	refreshUnsupportedSplitRefusal(t.Context(), cache4, 19, baseInfo, []string{"s"}, false)
	snState = streaming.CurrentWriteState{VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_NORMAL}
	refreshUnsupportedSplitRefusal(t.Context(), cache4, 19, baseInfo, []string{"s"}, false)
}
