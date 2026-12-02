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

package shard

import (
	"context"
	"fmt"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/shards"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/fastpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type sizeAdmissionManager struct {
	admissionBenchmarkManager
	size uint64
}

func (m *sizeAdmissionManager) AssignSegments(requests []*shards.AssignSegmentRequest) ([]*shards.AssignSegmentResult, error) {
	m.size = requests[0].ModifiedMetrics.BinarySize
	return m.admissionBenchmarkManager.AssignSegments(requests)
}

func TestSinglePartitionAdmissionDoesNotDecodeColumnsOrTrustHeaderSize(t *testing.T) {
	paramtable.Init()
	item := &paramtable.Get().FunctionCfg.EnableWriteBeforeMaterialization
	old := item.SwapTempValue("false")
	defer item.SwapTempValue(old)
	for _, typ := range []message.MessageType{message.MessageTypeInsert, message.MessageTypeUpsert} {
		t.Run(typ.String(), func(t *testing.T) {
			rows := &message.InsertRows{PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{7}}}}, RowIdsEncoding: &message.InsertRows_RowIds{RowIds: &schemapb.LongArray{Data: []int64{1 << 50}}}, Columns: []*schemapb.FieldData{{FieldId: 101, Type: schemapb.DataType_FloatVector, Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: 1024, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: make([]float32, 1024)}}}}}}}
			partitions := []*message.PartitionSegmentAssignment{{PartitionId: 2, Rows: 1, BinarySize: 1}}
			var msg message.MutableMessage
			var patch *mockey.MockBuilder
			switch typ {
			case message.MessageTypeInsert:
				msg = message.NewInsertMessageBuilderV2().WithVChannel("p_1v0").WithHeader(&message.InsertMessageHeaderV2{CollectionId: 1, SchemaVersion: proto.Int32(1), Partitions: partitions}).WithBody(&message.InsertMessageBody{Rows: rows}).MustBuildMutable()
				patch = mockey.Mock(mockey.GetMethod(message.MustAsMutableInsertMessageV2(msg), "Body")).Return((*message.InsertMessageBody)(nil), merr.ErrIoPermissionDenied)
			case message.MessageTypeUpsert:
				msg = message.NewUpsertMessageBuilderV2().WithVChannel("p_1v0").WithHeader(&message.UpsertMessageHeader{CollectionId: 1, SchemaVersion: proto.Int32(1), Partitions: partitions}).WithBody(&message.UpsertMessageBody{Rows: rows}).MustBuildMutable()
				patch = mockey.Mock(mockey.GetMethod(message.MustAsMutableUpsertMessageV2(msg), "Body")).Return((*message.UpsertMessageBody)(nil), merr.ErrIoPermissionDenied)
			}
			bodyPatch := patch.Build()
			defer bodyPatch.UnPatch()
			manager := &sizeAdmissionManager{admissionBenchmarkManager: admissionBenchmarkManager{schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}}}}
			impl := &shardInterceptor{shardManager: manager}
			appended := false
			_, err := impl.handleInsertOrUpsert(t.Context(), msg.WithTimeTick(10), func(context.Context, message.MutableMessage) (message.MessageID, error) {
				appended = true
				return nil, nil
			})
			require.NoError(t, err)
			require.True(t, appended)
			require.Greater(t, manager.size, uint64(4096))
			require.Zero(t, bodyPatch.Times())
		})
	}
}

type partitionSizeAdmissionManager struct {
	admissionBenchmarkManager
	requests []*shards.AssignSegmentRequest
}

func (m *partitionSizeAdmissionManager) AssignSegments(requests []*shards.AssignSegmentRequest) ([]*shards.AssignSegmentResult, error) {
	m.requests = requests
	return m.admissionBenchmarkManager.AssignSegments(requests)
}

func TestReceiverAccountingWithoutProducerSizes(t *testing.T) {
	paramtable.Init()
	item := &paramtable.Get().FunctionCfg.EnableWriteBeforeMaterialization
	old := item.SwapTempValue("false")
	defer item.SwapTempValue(old)
	for _, kind := range []string{"dense", "nullable", "sparse"} {
		for _, partitions := range []int{1, 2} {
			for _, typ := range []message.MessageType{message.MessageTypeInsert, message.MessageTypeUpsert} {
				t.Run(fmt.Sprintf("%s/partitions_%d/%s", kind, partitions, typ), func(t *testing.T) {
					keys := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{7, 8, 7, 9}}}}
					primary := &schemapb.FieldSchema{FieldID: 100, IsPrimaryKey: true, DataType: schemapb.DataType_Int64}
					column := &schemapb.FieldData{FieldId: 101, Type: schemapb.DataType_FloatVector, Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: 2, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{1, 2, 3, 4, 5, 6, 7, 8}}}}}}
					switch kind {
					case "nullable":
						column.ValidData = []bool{true, false, true, false}
						column.GetVectors().GetFloatVector().Data = []float32{1, 2, 3, 4}
					case "sparse":
						column.Type = schemapb.DataType_SparseFloatVector
						column.Field = &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: 128, Data: &schemapb.VectorField_SparseFloatVector{SparseFloatVector: &schemapb.SparseFloatArray{Dim: 128, Contents: [][]byte{{1, 0, 0, 0, 0, 0, 128, 63}, {}, {2, 0, 0, 0, 0, 0, 128, 63}, {}}}}}}
					}
					source := &msgpb.InsertRequest{NumRows: 4, Version: msgpb.InsertDataVersion_ColumnBased, RowIDs: []int64{1 << 50, 1<<50 + 1, 1<<50 + 2, 1<<50 + 3}, Timestamps: []uint64{10, 10, 10, 10}, FieldsData: []*schemapb.FieldData{column, message.UpsertPrimaryKeyColumn(primary, keys)}}
					// Compare admission with omitted sizes against the former producer header.
					sizer, err := fastpb.NewInsertRowsSizer(source)
					require.NoError(t, err)
					assignments := make([]*message.PartitionSegmentAssignment, partitions)
					rows := &message.InsertRows{PrimaryKeys: keys, RowIdsEncoding: &message.InsertRows_RowIds{RowIds: &schemapb.LongArray{Data: source.RowIDs}}}
					if partitions > 1 {
						rows.PartitionIndexes = []uint32{0, 1, 0, 1}
					}
					for i := range assignments {
						sizer.AddPartition()
						assignments[i] = &message.PartitionSegmentAssignment{PartitionId: int64(i + 2), Rows: uint64(4 / partitions)}
					}
					for row := range source.RowIDs {
						require.NoError(t, sizer.AddRow(row, row%partitions))
					}
					expected, err := sizer.Sizes()
					require.NoError(t, err)
					view := &msgpb.InsertRequest{NumRows: 4, Version: source.Version, RowIDs: source.RowIDs, Timestamps: source.Timestamps, FieldsData: []*schemapb.FieldData{column}}
					var msg message.MutableMessage
					if typ == message.MessageTypeInsert {
						encoder, err := fastpb.NewInsertMessageViewEncoder(&message.InsertMessageBody{Rows: rows}, view, []int{0, 1, 2, 3})
						require.NoError(t, err)
						msg = message.NewInsertMessageBuilderV2().WithVChannel("p_1v0").WithHeader(&message.InsertMessageHeaderV2{CollectionId: 1, SchemaVersion: proto.Int32(1), Partitions: assignments}).WithBodyEncoder(encoder).MustBuildMutable()
					} else {
						encoder, err := fastpb.NewUpsertViewEncoder(&message.UpsertMessageBody{Rows: rows}, view, []int{0, 1, 2, 3})
						require.NoError(t, err)
						msg = message.NewUpsertMessageBuilderV2().WithVChannel("p_1v0").WithHeader(&message.UpsertMessageHeader{CollectionId: 1, SchemaVersion: proto.Int32(1), Partitions: assignments}).WithBodyEncoder(encoder).MustBuildMutable()
					}
					manager := &partitionSizeAdmissionManager{admissionBenchmarkManager: admissionBenchmarkManager{schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{primary}}}}
					impl := &shardInterceptor{shardManager: manager}
					_, err = impl.handleInsertOrUpsert(t.Context(), msg.WithTimeTick(10), func(context.Context, message.MutableMessage) (message.MessageID, error) { return nil, nil })
					require.NoError(t, err)
					require.Len(t, manager.requests, partitions)
					header, err := message.ReadInsertOrUpsertHeader(msg)
					require.NoError(t, err)
					withoutSizes := manager.requests
					for i, request := range withoutSizes {
						require.Positive(t, request.ModifiedMetrics.BinarySize)
						require.EqualValues(t, 4/partitions, request.ModifiedMetrics.Rows)
						require.Equal(t, request.ModifiedMetrics.BinarySize, header.Partitions[i].BinarySize)
					}
					// Sparse dimensions may be normalized again at admission, so a
					// producer estimate need not equal the receiver's canonical size.
					if typ == message.MessageTypeInsert {
						typed := message.MustAsMutableInsertMessageV2(msg)
						h := typed.Header()
						for i, p := range h.Partitions {
							p.BinarySize = expected[i]
							p.SegmentAssignment = nil
						}
						typed.OverwriteHeader(h)
					} else {
						typed := message.MustAsMutableUpsertMessageV2(msg)
						h := typed.Header()
						for i, p := range h.Partitions {
							p.BinarySize = expected[i]
							p.SegmentAssignment = nil
						}
						typed.OverwriteHeader(h)
					}
					_, err = impl.handleInsertOrUpsert(t.Context(), msg, func(context.Context, message.MutableMessage) (message.MessageID, error) { return nil, nil })
					require.NoError(t, err)
					require.Equal(t, withoutSizes, manager.requests, "removing producer sizes must preserve segment accounting")
				})
			}
		}
	}
}
