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
	"io"
	"strconv"
	"strings"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestUpdateTaskType(t *testing.T) {
	msgType := (&UpdateTask{}).Type()
	require.Equal(t, commonpb.MsgType_Update, msgType)
	require.Equal(t, "Update", msgType.String())
}

func TestBuildUpdateMessagesMaxInsertSize(t *testing.T) {
	paramtable.Init()
	p := paramtable.Get()
	set := func(t *testing.T, item *paramtable.ParamItem, value string) {
		old := item.SwapTempValue(value)
		t.Cleanup(func() { item.SwapTempValue(old) })
	}
	set(t, &p.QuotaConfig.MaxInsertSize, "-1")

	keys := make([]int64, 256)
	for i := range keys {
		keys[i] = int64(i)
	}
	ids := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: keys}}}
	value := &schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: strings.Repeat("v", 256)}}
	assignments := []*messagespb.UpdateAssignment{{
		FieldId: 101,
		Literal: &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: value}},
	}}
	const partitionID int64 = 20
	build := func(channels []string) ([]message.MutableMessage, error) {
		return buildUpdateMessages(10, 7, partitionID, channels, ids, assignments, nil)
	}

	for _, tc := range []struct {
		name     string
		channels []string
	}{
		{"across channels", []string{"ch0", "ch1"}},
		{"within one channel", []string{"ch0"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			msgs, err := build(tc.channels)
			require.NoError(t, err)
			require.Len(t, msgs, len(tc.channels))
			total := 0
			for _, msg := range msgs {
				require.Equal(t, partitionID, message.MustAsMutableUpdateMessageV2(msg).Header().GetPartitionId())
				total += proto.Size(msg.IntoMessageProto())
			}

			set(t, &p.QuotaConfig.MaxInsertSize, strconv.Itoa(total))
			atLimit, err := build(tc.channels)
			require.NoError(t, err)
			require.Len(t, atLimit, len(msgs))

			for _, limit := range []int{total - 1, 0} {
				set(t, &p.QuotaConfig.MaxInsertSize, strconv.Itoa(limit))
				overLimit, err := build(tc.channels)
				require.ErrorIs(t, err, merr.ErrParameterTooLarge)
				require.Nil(t, overLimit)
			}
		})
	}
}

func TestPKUpdatePreExecuteCollectionInfo(t *testing.T) {
	paramtable.Init()
	req := &milvuspb.UpdateRequest{
		DbName: "default", CollectionName: "people",
		PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}},
		Assignments: []*milvuspb.UpdateAssignment{{FieldName: "age", Literal: updateScalar(&schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: 35}})}},
	}
	t.Run("lookup failure", func(t *testing.T) {
		p := mockey.Mock((*metacache.MetaCache).GetCollectionInfo).Return(nil, context.Canceled).Build()
		defer p.UnPatch()
		task := NewUpdateTask(t.Context(), newTestCache(), req)
		require.ErrorIs(t, task.PreExecute(t.Context()), context.Canceled)
		require.Empty(t, task.msgs)
		require.Nil(t, task.Result())
	})
	t.Run("route by collection metadata", func(t *testing.T) {
		schema := mustNewSchemaInfo(updateTestSchema(&schemapb.FieldSchema{FieldID: 101, Name: "age", DataType: schemapb.DataType_Int32}))
		info := &metacache.CollectionInfo{CollID: 10, Schema: schema, VChannels: []string{"p_10v0"}}
		p := mockey.Mock((*metacache.MetaCache).GetCollectionInfo).Return(info, nil).Build()
		defer p.UnPatch()
		q := mockey.Mock((*metacache.CollectionInfo).GetWriteSchema).Return(schema, nil).Build()
		defer q.UnPatch()
		task := NewUpdateTask(t.Context(), newTestCache(), req)
		require.NoError(t, task.PreExecute(t.Context()))
		require.Same(t, info, task.info)
		require.Len(t, task.msgs, 1)
		require.Equal(t, "p_10v0", task.msgs[0].VChannel())
		require.Equal(t, int64(10), message.MustAsMutableUpdateMessageV2(task.msgs[0]).Header().GetCollectionId())
	})
}

func TestPKUpdateWriteSchemaTarget(t *testing.T) {
	paramtable.Init()
	for _, mode := range []string{"write lookup failed", "alias changed to external", "alias changed to internal"} {
		t.Run(mode, func(t *testing.T) {
			read := mustNewSchemaInfo(updateTestSchema(&schemapb.FieldSchema{FieldID: 101, Name: "age", DataType: schemapb.DataType_Int32}))
			old := &metacache.CollectionInfo{CollID: 10, Schema: read, VChannels: []string{"p_10v0"}}
			newTarget := &metacache.CollectionInfo{CollID: 20, Schema: read, VChannels: []string{"p_20v0"}}
			target := old
			defer mockey.Mock((*metacache.MetaCache).GetCollectionInfo).To(func(_ *metacache.MetaCache, _ context.Context, _, name string, _ int64) (*metacache.CollectionInfo, error) {
				require.Equal(t, "alias", name)
				return target, nil
			}).Build().UnPatch()
			raw := updateTestSchema(&schemapb.FieldSchema{FieldID: 102, Name: "age", DataType: schemapb.DataType_Int32})
			raw.Version = 7
			if mode == "alias changed to external" {
				raw.Fields[1].ExternalField = "age"
				raw.ExternalSource = "milvus-table://a"
			}
			write := mustNewSchemaInfo(raw)
			lookups := 0
			defer mockey.Mock((*metacache.CollectionInfo).GetWriteSchema).To(func(info *metacache.CollectionInfo, _ context.Context) (*schemaInfo, error) {
				lookups++
				require.Same(t, newTarget, info)
				if mode == "write lookup failed" {
					return nil, context.Canceled
				}
				return write, nil
			}).Build().UnPatch()
			task := NewUpdateTask(t.Context(), newTestCache(), &milvuspb.UpdateRequest{
				CollectionName: "alias",
				PrimaryKeys:    partialUpdateCASIDs([]int64{7}),
				Assignments: []*milvuspb.UpdateAssignment{{
					FieldName: "age",
					Literal:   updateScalar(&schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: 18}}),
				}},
			})
			require.NoError(t, task.OnEnqueue())
			target = newTarget
			count := 0
			defer mockey.Mock(typeutil.CreateSchemaHelper).To(func(_ *schemapb.CollectionSchema) (*typeutil.SchemaHelper, error) {
				count++
				return nil, context.Canceled
			}).Build().UnPatch()
			err := task.PreExecute(t.Context())
			require.Equal(t, 1, lookups)
			require.Zero(t, count)
			switch mode {
			case "write lookup failed":
				require.ErrorIs(t, err, context.Canceled)
				require.Empty(t, task.msgs)
			case "alias changed to external":
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
				require.ErrorContains(t, err, "external collection alias")
				require.Empty(t, task.msgs)
			default:
				require.NoError(t, err)
				require.Len(t, task.msgs, 1)
				u := message.MustAsMutableUpdateMessageV2(task.msgs[0])
				require.Equal(t, "p_20v0", u.VChannel())
				require.EqualValues(t, 20, u.Header().GetCollectionId())
				require.EqualValues(t, 7, u.Header().GetSchemaVersion())
				require.EqualValues(t, -1, u.Header().GetPartitionId())
				require.EqualValues(t, 102, u.MustBody().GetAssignments()[0].GetFieldId())
			}
		})
	}
}

func TestPKUpdateAppendOutcomes(t *testing.T) {
	mismatch := status.NewSchemaVersionMismatch("schema changed")
	ambiguous := status.MarkAppendOutcomeUnknown(io.ErrUnexpectedEOF)
	missing := status.NewTransactionNotFound(42)
	for _, tc := range []struct {
		name     string
		errs     []error
		want     error
		mismatch bool
	}{
		{"schema only", []error{nil, mismatch}, merr.ErrCollectionSchemaMismatch, true},
		{"schema before missing", []error{mismatch, missing}, merr.ErrServiceWriteOutcomeUnknown, true},
		{"schema before unknown", []error{mismatch, ambiguous}, merr.ErrServiceWriteOutcomeUnknown, true},
		{"unknown before schema", []error{ambiguous, mismatch}, merr.ErrServiceWriteOutcomeUnknown, true},
		{"ordinary transport", []error{nil, io.ErrUnexpectedEOF}, io.ErrUnexpectedEOF, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newPartialUpdateCASTestWAL(t, 1)
			w.appendHook = func(_ context.Context, msgs ...message.MutableMessage) streaming.AppendResponses {
				require.Len(t, msgs, 2)
				var res streaming.AppendResponses
				for _, e := range tc.errs {
					res.Responses = append(res.Responses, streaming.AppendResponse{Error: e})
				}
				return res
			}
			old := streaming.WAL()
			streaming.SetWALForTest(w)
			t.Cleanup(func() { streaming.SetWALForTest(old) })
			cache := NewMockCache(t)
			if tc.mismatch {
				cache.EXPECT().RemoveCollectionsByID(t.Context(), int64(10)).Return(nil).Once()
			}
			task := NewUpdateTask(t.Context(), cache, &milvuspb.UpdateRequest{})
			task.info = &collectionInfo{CollID: 10}
			for _, ch := range []string{"p_10v0", "p_10v1"} {
				task.msgs = append(task.msgs, message.NewUpdateMessageBuilderV2().WithVChannel(ch).WithHeader(&message.UpdateMessageHeader{CollectionId: 10, PartitionId: -1}).WithBody(&message.UpdateMessageBody{}).MustBuildMutable())
			}
			err := task.Execute(t.Context())
			require.ErrorIs(t, err, tc.want)
			if tc.want == merr.ErrServiceWriteOutcomeUnknown {
				assertWriteOutcomeUnknownStatus(t, merr.Status(err))
			}
			require.Nil(t, task.Result())
			require.Equal(t, 1, w.appendCalls)
		})
	}
}

func TestPKUpdateMessageSizeAndRouting(t *testing.T) {
	paramtable.Init()
	ids := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}}}}
	assignments := []*messagespb.UpdateAssignment{{FieldId: 101, Literal: updateNull()}, {FieldId: 102, Literal: updateScalar(&schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: strings.Repeat("x", 32)}})}}
	channels := []string{"p0_10v0", "p1_10v1"}
	msgs, err := buildUpdateMessages(10, 7, -1, channels, ids, assignments, nil)
	require.NoError(t, err)
	require.Len(t, msgs, 2)
	seen := map[int64]bool{}
	hashes, err := typeutil.HashPK2Channels(ids, channels)
	require.NoError(t, err)
	for _, msg := range msgs {
		u := message.MustAsMutableUpdateMessageV2(msg)
		require.EqualValues(t, 7, u.Header().GetSchemaVersion())
		require.EqualValues(t, -1, u.Header().GetPartitionId())
		b := u.MustBody()
		require.Len(t, b.Assignments, 2)
		for i := range assignments {
			require.True(t, proto.Equal(b.Assignments[i], assignments[i]))
		}
		for _, pk := range b.GetPrimaryKeys().GetIntId().GetData() {
			require.False(t, seen[pk])
			seen[pk] = true
			require.Equal(t, channels[hashes[pk-1]], msg.VChannel())
		}
	}
	require.Len(t, seen, 10)
	stringsIDs := &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"a", strings.Repeat("b", 4096)}}}}
	msgs, err = buildUpdateMessages(10, 7, -1, channels[:1], stringsIDs, assignments, nil)
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	require.True(t, proto.Equal(stringsIDs, message.MustAsMutableUpdateMessageV2(msgs[0]).MustBody().PrimaryKeys))

	msgs, err = buildUpdateMessages(10, 7, -1, channels[:1], partialUpdateCASIDs(nil), assignments, nil)
	require.NoError(t, err)
	require.Empty(t, msgs)
	_, err = buildUpdateMessages(10, 7, -1, nil, ids, assignments, nil)
	require.ErrorIs(t, err, common.ErrRoutingTableNoValues)
}

func TestPKUpdateDeduplication(t *testing.T) {
	for _, tc := range []struct {
		name              string
		submitted, unique *schemapb.IDs
	}{
		{"int64", partialUpdateCASIDs([]int64{10, 10, 20}), partialUpdateCASIDs([]int64{10, 20})},
		{"varchar", partialUpdateCASStringIDs([]string{"x", "y", "x"}), partialUpdateCASStringIDs([]string{"x", "y"})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := proto.Clone(tc.submitted)
			got := deduplicateUpdatePKs(tc.submitted)
			require.True(t, proto.Equal(tc.unique, got))
			require.True(t, proto.Equal(before, tc.submitted))
		})
	}
}

func TestPKUpdateRejectsSplitCollections(t *testing.T) {
	paramtable.Init()
	req := &milvuspb.UpdateRequest{
		DbName:         "default",
		CollectionName: "people",
		PrimaryKeys:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}},
		Assignments:    []*milvuspb.UpdateAssignment{{FieldName: "age", Literal: updateScalar(&schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: 35}})}},
	}

	t.Run("PreExecute rejects cached split WriteRoute", func(t *testing.T) {
		schema := mustNewSchemaInfo(updateTestSchema(&schemapb.FieldSchema{FieldID: 101, Name: "age", DataType: schemapb.DataType_Int32}))
		table, err := routing.Compile(
			[]string{"p_10v1", "p_10v2"},
			[]*etcdpb.CollectionShardInfo{{Residues: []uint32{0}}, {Residues: []uint32{1}}},
			2,
		)
		require.NoError(t, err)
		route := routing.NewWriteRoute(table)
		info := &metacache.CollectionInfo{CollID: 10, Schema: schema, VChannels: []string{"p_10v1", "p_10v2"}, WriteRoute: route}
		cache := NewMockCache(t)
		cache.EXPECT().GetCollectionInfo(t.Context(), "default", "people", int64(0)).Return(info, nil).Once()
		task := NewUpdateTask(t.Context(), cache, req)
		err = task.PreExecute(t.Context())
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "PK-update does not support split collections")
		require.Equal(t, merr.InputError, merr.GetErrorType(err))
	})

	t.Run("PreExecute invalidates cache and rejects on GetWriteSchema split refusal", func(t *testing.T) {
		schema := mustNewSchemaInfo(updateTestSchema(&schemapb.FieldSchema{FieldID: 101, Name: "age", DataType: schemapb.DataType_Int32}))
		info := &metacache.CollectionInfo{CollID: 10, Schema: schema, VChannels: []string{"p_10v0"}}
		splitErr := status.NewShardFenced("p_10v0")
		require.True(t, isSplitRefusal(splitErr))
		defer mockey.Mock((*metacache.CollectionInfo).GetWriteSchema).Return(nil, splitErr).Build().UnPatch()

		cache := NewMockCache(t)
		cache.EXPECT().GetCollectionInfo(t.Context(), "default", "people", int64(0)).Return(info, nil).Once()
		cache.EXPECT().RemoveCollectionsByID(t.Context(), int64(10)).Return(nil).Once()
		task := NewUpdateTask(t.Context(), cache, req)
		err := task.PreExecute(t.Context())
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "PK-update does not support split collections")
	})

	t.Run("Execute invalidates cache and returns ErrParameterInvalid on WAL split refusal", func(t *testing.T) {
		splitErr := status.NewShardFenced("p_10v0")
		require.True(t, isSplitRefusal(splitErr))
		w := newPartialUpdateCASTestWAL(t, 1)
		w.appendHook = func(_ context.Context, msgs ...message.MutableMessage) streaming.AppendResponses {
			require.Len(t, msgs, 1)
			return streaming.AppendResponses{Responses: []streaming.AppendResponse{{Error: splitErr}}}
		}
		old := streaming.WAL()
		streaming.SetWALForTest(w)
		t.Cleanup(func() { streaming.SetWALForTest(old) })

		cache := NewMockCache(t)
		cache.EXPECT().RemoveCollectionsByID(t.Context(), int64(10)).Return(nil).Once()
		task := NewUpdateTask(t.Context(), cache, req)
		task.info = &collectionInfo{CollID: 10}
		task.msgs = []message.MutableMessage{
			message.NewUpdateMessageBuilderV2().
				WithVChannel("p_10v0").
				WithHeader(&message.UpdateMessageHeader{CollectionId: 10, PartitionId: -1}).
				WithBody(&message.UpdateMessageBody{}).
				MustBuildMutable(),
		}
		err := task.Execute(t.Context())
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "PK-update does not support split collections")
		require.Equal(t, merr.InputError, merr.GetErrorType(err))
		require.Nil(t, task.Result())
	})

	t.Run("Execute returns ErrServiceWriteOutcomeUnknown when split refusal follows partial shard commit", func(t *testing.T) {
		splitErr := status.NewShardFenced("p_10v1")
		w := newPartialUpdateCASTestWAL(t, 1)
		w.appendHook = func(_ context.Context, msgs ...message.MutableMessage) streaming.AppendResponses {
			require.Len(t, msgs, 2)
			return streaming.AppendResponses{Responses: []streaming.AppendResponse{
				{Error: nil},
				{Error: splitErr},
			}}
		}
		old := streaming.WAL()
		streaming.SetWALForTest(w)
		t.Cleanup(func() { streaming.SetWALForTest(old) })

		cache := NewMockCache(t)
		cache.EXPECT().RemoveCollectionsByID(t.Context(), int64(10)).Return(nil).Once()
		task := NewUpdateTask(t.Context(), cache, req)
		task.info = &collectionInfo{CollID: 10}
		for _, ch := range []string{"p_10v0", "p_10v1"} {
			task.msgs = append(task.msgs, message.NewUpdateMessageBuilderV2().
				WithVChannel(ch).
				WithHeader(&message.UpdateMessageHeader{CollectionId: 10, PartitionId: -1}).
				WithBody(&message.UpdateMessageBody{}).
				MustBuildMutable())
		}
		err := task.Execute(t.Context())
		require.ErrorIs(t, err, merr.ErrServiceWriteOutcomeUnknown)
		assertWriteOutcomeUnknownStatus(t, merr.Status(err))
		require.Nil(t, task.Result())
	})

	t.Run("Execute prioritizes ambiguous outcome regardless of shard order", func(t *testing.T) {
		w := newPartialUpdateCASTestWAL(t, 1)
		w.appendHook = func(_ context.Context, msgs ...message.MutableMessage) streaming.AppendResponses {
			require.Len(t, msgs, 2)
			return streaming.AppendResponses{Responses: []streaming.AppendResponse{
				{Error: status.NewRoutingStale("p_10v0")},
				{Error: status.NewTransactionNotFound(99)},
			}}
		}
		old := streaming.WAL()
		streaming.SetWALForTest(w)
		t.Cleanup(func() { streaming.SetWALForTest(old) })

		cache := NewMockCache(t)
		cache.EXPECT().RemoveCollectionsByID(t.Context(), int64(10)).Return(nil).Once()
		task := NewUpdateTask(t.Context(), cache, req)
		task.info = &collectionInfo{CollID: 10}
		for _, ch := range []string{"p_10v0", "p_10v1"} {
			task.msgs = append(task.msgs, message.NewUpdateMessageBuilderV2().
				WithVChannel(ch).
				WithHeader(&message.UpdateMessageHeader{CollectionId: 10, PartitionId: -1}).
				WithBody(&message.UpdateMessageBody{}).
				MustBuildMutable())
		}
		err := task.Execute(t.Context())
		require.ErrorIs(t, err, merr.ErrServiceWriteOutcomeUnknown)
		assertWriteOutcomeUnknownStatus(t, merr.Status(err))
	})

	t.Run("Execute patches cache from SN on RoutingStale without DescribeCollection", func(t *testing.T) {
		realCache := newTestCache()
		schema := mustNewSchemaInfo(updateTestSchema(&schemapb.FieldSchema{FieldID: 101, Name: "age", DataType: schemapb.DataType_Int32}))
		var patchedSource string
		seedPatch := mockey.Mock((*metacache.MetaCache).ApplyPreparingShardSplit).To(func(_ *metacache.MetaCache, _ context.Context, _ string, collID int64, split *streamingpb.VChannelSplitState) (*metacache.CollectionInfo, bool, error) {
			require.EqualValues(t, 10, collID)
			patchedSource = split.GetSourceVchannel()
			return &metacache.CollectionInfo{CollID: 10, Schema: schema, VChannels: []string{"p_10v0"}}, true, nil
		}).Build()
		defer seedPatch.UnPatch()

		w2 := newPartialUpdateCASTestWAL(t, 1)
		w2.schemaClient = &snSplitSchemaClient{
			stateFn: func(_ context.Context, vchannel string) (streaming.CurrentWriteState, error) {
				return streaming.CurrentWriteState{
					VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING,
					Split: &streamingpb.VChannelSplitState{
						SplitTaskId:          1,
						SourceVchannel:       vchannel,
						TargetVchannels:      []string{"p1_10v1", "p2_10v2"},
						ShardModulus:         2,
						FirstTargetResidues:  []uint32{0},
						SecondTargetResidues: []uint32{1},
					},
				}, nil
			},
		}
		w2.appendHook = func(_ context.Context, msgs ...message.MutableMessage) streaming.AppendResponses {
			return streaming.AppendResponses{Responses: []streaming.AppendResponse{{Error: status.NewRoutingStale("p_10v0")}}}
		}
		old := streaming.WAL()
		streaming.SetWALForTest(w2)
		t.Cleanup(func() { streaming.SetWALForTest(old) })

		task2 := NewUpdateTask(t.Context(), realCache, req)
		task2.info = &collectionInfo{CollID: 10, VChannels: []string{"p_10v0"}}
		task2.msgs = []message.MutableMessage{
			message.NewUpdateMessageBuilderV2().
				WithVChannel("p_10v0").
				WithHeader(&message.UpdateMessageHeader{CollectionId: 10, PartitionId: -1}).
				WithBody(&message.UpdateMessageBody{}).
				MustBuildMutable(),
		}
		err := task2.Execute(t.Context())
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.Equal(t, "p_10v0", patchedSource)
	})
}
