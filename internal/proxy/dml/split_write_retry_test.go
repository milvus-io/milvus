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

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/internal/util/segcore"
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
