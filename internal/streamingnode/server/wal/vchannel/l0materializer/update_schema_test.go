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
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func schemaLookupUpdate(tt uint64, version int32) message.ImmutableMessage {
	return updateForPartition("p_1v0", tt, version, 10, 1)
}

func updateForPartition(vc string, tt uint64, version int32, partition int64, keys ...int64) message.ImmutableMessage {
	return message.NewUpdateMessageBuilderV2().WithVChannel(vc).
		WithHeader(&messagespb.UpdateMessageHeader{CollectionId: 1, PartitionId: partition, SchemaVersion: proto.Int32(version)}).
		WithBody(&messagespb.UpdateMessageBody{
			PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: keys}}},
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
	require.Len(t, b.GetUpdate().GetBlocks(), 1)
	require.Len(t, b.GetUpdate().Blocks[0].GetAssignments(), 1)
	block := b.GetUpdate().Blocks[0]
	block.PrimaryKeys = &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{8, 9}}}}
	block.Assignments[0].FieldId = 106
	block.Assignments[0].Literal = &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 27}}}}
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
			require.Len(t, r.Assignments, 1)
			pks, field, value := []int64{1}, int64(105), int64(18)
			if r.TimeTick == 200 {
				pks, field, value = []int64{8, 9}, 106, 27
			}
			require.Equal(t, pks, r.PrimaryKeys.GetIntId().GetData())
			require.Equal(t, field, r.Assignments[0].GetFieldId())
			require.Equal(t, value, r.Assignments[0].GetLiteral().GetScalarValue().GetLongData())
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

func TestInvalidUpdateSchemaStopsMaterialization(t *testing.T) {
	for name, schema := range map[string]*schemapb.CollectionSchema{
		"missing schema":      nil,
		"missing primary key": {Version: 7, Fields: []*schemapb.FieldSchema{{FieldID: 105, DataType: schemapb.DataType_Int64}}},
	} {
		t.Run(name, func(t *testing.T) {
			m, tasks, _ := testMaterializer(t, 0)
			m.vchannel = "p_1v0"
			m.materializer = materializeFunc(func(req MaterializeRequest) error {
				_, err := splitMaterializeGroups(req, 1)
				return err
			})
			var calls, fatal int
			m.schemaAt = func(tt uint64) *schemapb.CollectionSchema {
				calls++
				require.EqualValues(t, 100, tt)
				return schema
			}
			m.onFatal = func(err error) {
				fatal++
				require.ErrorIs(t, err, merr.ErrDataIntegrity)
			}
			observeTransform(t, m, schemaLookupUpdate(100, 7))
			require.Len(t, *tasks, 1)
			require.Zero(t, calls)
			require.ErrorIs(t, (*tasks)[0].Execute(t.Context()), merr.ErrDataIntegrity)
			require.Equal(t, 1, calls)
			require.Equal(t, 1, fatal)
			require.Nil(t, m.task)
			require.ErrorIs(t, m.terminalErr, merr.ErrDataIntegrity)
			observeTransform(t, m, schemaLookupUpdate(110, 7))
			require.Len(t, *tasks, 1)
			require.Zero(t, m.MaterializedTimeTick())
		})
	}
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
	require.NoError(t, m.materialize(t.Context(), &materializeTask{materializer: m, target: 100}))
	require.Equal(t, []uint64{100}, calls)
	require.EqualValues(t, 100, m.MaterializedTimeTick())
}
