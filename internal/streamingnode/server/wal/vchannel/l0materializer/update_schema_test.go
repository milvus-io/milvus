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

package l0materializer

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/messageack"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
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

type materializeFunc func(MaterializeRequest) error

func (w materializeFunc) Materialize(_ context.Context, r MaterializeRequest) error { return w(r) }

func TestUpdateGroupsAcrossSchemaVersions(t *testing.T) {
	first := materializeSchema(schemapb.DataType_Int64)
	first.Version = 7
	first.Fields = append(first.Fields, &schemapb.FieldSchema{FieldID: 105, DataType: schemapb.DataType_Int64})
	next := proto.Clone(first).(*schemapb.CollectionSchema)
	next.Version = 8
	next.Fields = append(next.Fields, &schemapb.FieldSchema{FieldID: 106, DataType: schemapb.DataType_Int64})
	var calls []uint64
	lookup := func(tt uint64) *schemapb.CollectionSchema {
		calls = append(calls, tt)
		if tt < 150 {
			return first
		}
		return next
	}
	e := func(tt uint64, v int32) *streamingpb.TransformLogEntry {
		return messageutil.BuildTransformLogEntry(schemaLookupUpdate(tt, v), messageutil.TransformEntryOption{})
	}
	a, b := e(100, 7), e(200, 8)
	b.GetUpdate().Blocks[0].Assignments[0].FieldId = 106
	d := messageutil.BuildTransformLogEntry(walDelete(105), messageutil.TransformEntryOption{})
	req := MaterializeRequest{VChannel: "p_1v0", SchemaAt: lookup, Entries: []*streamingpb.TransformLogEntry{a, a, d, b}}
	groups, err := splitMaterializeGroups(req, 1)
	require.NoError(t, err)
	require.Len(t, groups, 2)
	require.Equal(t, []uint64{100, 200}, calls)
	var gotTicks []uint64
	var fieldIDs []int64
	for _, g := range groups {
		if len(g.delta.Layout.Fields) == 0 {
			continue
		}
		for _, r := range g.delta.Rows {
			gotTicks = append(gotTicks, r.TimeTick)
		}
		for _, field := range g.delta.Layout.Fields {
			fieldIDs = append(fieldIDs, field.ID)
		}
	}
	require.Equal(t, []uint64{100, 100, 200}, gotTicks, "version transition dropped an update")
	require.Equal(t, []int64{105, 106}, fieldIDs, "historical field union lost")
	req.MaxRows = 1
	req.Entries = []*streamingpb.TransformLogEntry{a, a, b}
	groups, err = splitMaterializeGroups(req, 1)
	require.NoError(t, err)
	require.Len(t, groups, 2)
	require.Len(t, groups[0].delta.Rows, 2)
	require.Len(t, groups[0].delta.Layout.Fields, 1)
	require.EqualValues(t, 105, groups[0].delta.Layout.Fields[0].ID)
	require.Len(t, groups[1].delta.Layout.Fields, 1)
	require.EqualValues(t, 106, groups[1].delta.Layout.Fields[0].ID)
	req.Entries = []*streamingpb.TransformLogEntry{d}
	req.SchemaAt = nil
	_, err = splitMaterializeGroups(req, 1)
	require.NoError(t, err)
	req.Entries = []*streamingpb.TransformLogEntry{b}
	_, err = splitMaterializeGroups(req, 1)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	req.SchemaAt = lookup
	b.GetUpdate().Blocks[0].SchemaVersion = proto.Int32(7)
	_, err = splitMaterializeGroups(req, 1)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestMissingUpdateSchemaPoisonsMaterializer(t *testing.T) {
	m, tasks, _ := testWALMaterializer(t, 0, 1)
	m.vchannel = "p_1v0"
	tr := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	m.writer = materializeFunc(func(req MaterializeRequest) error { _, err := splitMaterializeGroups(req, 1); return err })
	var calls int
	m.schemaAt = func(tt uint64) *schemapb.CollectionSchema { calls++; return nil }
	walObserve(m, tr, schemaLookupUpdate(100, 7))
	require.Len(t, *tasks, 1)
	require.Zero(t, calls)
	require.ErrorIs(t, (*tasks)[0].Execute(t.Context()), merr.ErrDataIntegrity)
	require.Equal(t, 1, calls)
	require.Nil(t, m.task)
	require.ErrorIs(t, m.terminalErr, merr.ErrDataIntegrity)
	require.Zero(t, m.MaterializedTimeTick())
	require.Zero(t, tr.CompletedPoint().TimeTick)
}

func TestSummaryMaterializerPassesSchema(t *testing.T) {
	mgr := walsummary.NewManager(walsummary.ManagerConfig{})
	mgr.ObserveMessage(t.Context(), schemaLookupUpdate(100, 7))
	schema := materializeSchema(schemapb.DataType_Int64)
	schema.Version = 7
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: 105, DataType: schemapb.DataType_Int64})
	var calls []uint64
	m := New(Config{VChannel: "p_1v0", Reader: mgr, SchemaAt: func(tt uint64) *schemapb.CollectionSchema { calls = append(calls, tt); return schema }, Materializer: materializeFunc(func(req MaterializeRequest) error {
		require.Empty(t, calls)
		groups, err := splitMaterializeGroups(req, 1)
		require.Len(t, groups, 1)
		return err
	})})
	m.materializeUpperBound = 100
	m.requestedThrough = 100
	require.NoError(t, m.materialize(t.Context(), 100, false))
	require.Equal(t, []uint64{100}, calls)
	require.EqualValues(t, 100, m.MaterializedTimeTick())
}

func TestWALTaskBudgetPreservesTransaction(t *testing.T) {
	params := paramtable.Get()
	key := params.StreamingCfg.FlushL0MaxTaskBytes.Key
	t.Cleanup(func() { params.Reset(key) })
	require.EqualValues(t, 64<<20, params.StreamingCfg.FlushL0MaxTaskBytes.GetAsSize())
	for _, value := range []string{"1", "64m", "0", "-1", "invalid"} {
		t.Run(value, func(t *testing.T) {
			m, tasks, batches := testWALMaterializer(t, 0, 16<<20)
			tr := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
			walObserve(m, tr, walTxn(t, walDelete(110), walDelete(111)))
			walObserve(m, tr, walDelete(310))
			require.Empty(t, *tasks)
			require.NoError(t, params.Save(key, value))
			walObserve(m, tr, walFlush(320))
			require.Len(t, *tasks, 1)
			require.NoError(t, (*tasks)[0].Execute(t.Context()))
			require.Len(t, (*batches)[0].Entries[0].GetDelete().GetBlocks(), 2)
			if value == "1" {
				require.EqualValues(t, 300, m.MaterializedTimeTick())
				require.Len(t, *tasks, 2)
				require.NoError(t, (*tasks)[1].Execute(t.Context()))
			} else {
				require.Len(t, *tasks, 1)
			}
			require.EqualValues(t, 320, m.MaterializedTimeTick())
			require.Zero(t, m.pendingBytes)
		})
	}
}

func TestMissingPrimaryKeyPoisonsMaterializer(t *testing.T) {
	m, tasks, _ := testWALMaterializer(t, 0, 1)
	m.vchannel = "p_1v0"
	tr := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	m.writer = materializeFunc(func(req MaterializeRequest) error { _, err := splitMaterializeGroups(req, 1); return err })
	var calls int
	m.schemaAt = func(tt uint64) *schemapb.CollectionSchema {
		calls++
		return &schemapb.CollectionSchema{Version: 7, Fields: []*schemapb.FieldSchema{{FieldID: 101, DataType: schemapb.DataType_Int64}}}
	}
	walObserve(m, tr, schemaLookupUpdate(100, 7))
	walObserve(m, tr, schemaLookupUpdate(110, 7))
	require.Len(t, *tasks, 1)
	require.Zero(t, calls)
	require.ErrorIs(t, (*tasks)[0].Execute(t.Context()), merr.ErrDataIntegrity)
	require.Equal(t, 1, calls)
	require.Nil(t, m.task)
	require.Empty(t, m.pending)
	require.Zero(t, m.pendingBytes)
	require.Len(t, *tasks, 1)
	require.ErrorIs(t, m.terminalErr, merr.ErrDataIntegrity)
	require.Zero(t, m.MaterializedTimeTick())
	require.Zero(t, tr.CompletedPoint().TimeTick)
}
