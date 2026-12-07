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
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/server/wal/interceptors/shard/mock_shards"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/shards"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	upsertfixture "github.com/milvus-io/milvus/pkg/v3/streaming/util/message/testutils"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type upsertSchemaManager struct {
	*mock_shards.MockShardManager
	schema                  *schemapb.CollectionSchema
	deleteRows, deleteBytes uint64
}

func (m *upsertSchemaManager) GetCollectionSchemaSnapshot(int64) *schemapb.CollectionSchema {
	return m.schema
}

func (m *upsertSchemaManager) RecordDelete(vchannel string, tick, rows, size uint64) {
	m.deleteRows += rows
	m.deleteBytes += size
}

func (m *upsertSchemaManager) AssignSegments(requests []*shards.AssignSegmentRequest, beforeCommit func([]int64) error) ([]*shards.AssignSegmentResult, error) {
	results := make([]*shards.AssignSegmentResult, 0, len(requests))
	segmentIDs := make([]int64, 0, len(requests))
	for _, request := range requests {
		result, err := m.AssignSegment(request)
		if err != nil {
			for _, assigned := range results {
				assigned.Ack()
			}
			return nil, err
		}
		results = append(results, result)
		segmentIDs = append(segmentIDs, result.SegmentID)
	}
	if beforeCommit != nil {
		if err := beforeCommit(segmentIDs); err != nil {
			for _, assigned := range results {
				assigned.Ack()
			}
			return nil, err
		}
	}
	return results, nil
}

func upsertForTest(vc string) message.MutableMessage {
	version := int32(1)
	return message.NewUpsertMessageBuilderV2().WithVChannel(vc).WithHeader(&message.UpsertMessageHeader{CollectionId: 1, SchemaVersion: &version, Partitions: []*message.PartitionSegmentAssignment{{PartitionId: 2, Rows: 1}}, DeleteRows: 1}).WithBody(upsertfixture.Body(&msgpb.InsertRequest{Version: msgpb.InsertDataVersion_ColumnBased, CollectionID: 1, PartitionID: 2, NumRows: 1, RowIDs: []int64{7}, FieldsData: []*schemapb.FieldData{{FieldId: 100, Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{7}}}}}}}}, &msgpb.DeleteRequest{CollectionID: 1, PartitionID: -1, NumRows: 1, PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{7}}}}})).MustBuildMutable().WithTimeTick(10)
}

func TestBodyDecodeErrorClassification(t *testing.T) {
	require.True(t, status.AsStreamingError(insertOrUpsertBodyDecodeError(t.Context(), message.ErrMalformedBody)).IsUnrecoverable())
	require.ErrorIs(t, insertOrUpsertBodyDecodeError(t.Context(), context.DeadlineExceeded), context.DeadlineExceeded)
}

func TestMutableInsertOrUpsertBodyRespectsContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var seenCtx context.Context
	mutable := mutableInsertOrUpsert{
		ctx:     ctx,
		header:  &message.InsertOrUpsertHeader{CollectionId: 1},
		primary: &schemapb.FieldSchema{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		readRows: func(callCtx context.Context) (*message.InsertRows, error) {
			seenCtx = callCtx
			return nil, callCtx.Err()
		},
	}
	_, err := mutable.Body(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.Same(t, ctx, seenCtx)
}

func TestInsertV2UsesSharedAssignmentWithoutDeleteAccounting(t *testing.T) {
	paramtable.Init()
	gate := &paramtable.Get().FunctionCfg.EnableWriteBeforeMaterialization
	previous := gate.SwapTempValue("false")
	t.Cleanup(func() { gate.SwapTempValue(previous) })
	upsert := message.MustAsMutableUpsertMessageV2(upsertForTest("p_1v0"))
	header := upsert.Header()
	msg := message.NewInsertMessageBuilderV2().WithVChannel("p_1v0").
		WithHeader(&message.InsertMessageHeaderV2{CollectionId: header.CollectionId, SchemaVersion: header.SchemaVersion, Partitions: header.Partitions}).
		WithBody(&message.InsertMessageBody{Rows: upsert.MustBody().GetRows()}).MustBuildMutable().WithTimeTick(10)
	manager := mock_shards.NewMockShardManager(t)
	manager.EXPECT().CheckIfCollectionSchemaVersionMatch(mock.Anything).Return(int32(1), nil).Once()
	assignment := &shards.AssignSegmentResult{SegmentID: 123, Acknowledge: atomic.NewInt32(1)}
	manager.EXPECT().AssignSegment(mock.MatchedBy(func(request *shards.AssignSegmentRequest) bool {
		return request.CollectionID == 1 && request.PartitionID == 2 && request.TimeTick == 10 && request.ModifiedMetrics.Rows == 1 && request.ModifiedMetrics.BinarySize > 0
	})).Return(assignment, nil).Once()
	schemaManager := &upsertSchemaManager{MockShardManager: manager, schema: &schemapb.CollectionSchema{Version: 1, Fields: []*schemapb.FieldSchema{{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}}}
	interceptor := &shardInterceptor{shardManager: schemaManager}
	interceptor.initOpTable()
	id := walimplstest.NewTestMessageID(10)
	result, err := interceptor.DoAppend(t.Context(), msg, func(_ context.Context, appended message.MutableMessage) (message.MessageID, error) {
		typed := message.MustAsMutableInsertMessageV2(appended)
		require.Equal(t, int64(123), typed.Header().GetPartitions()[0].GetSegmentAssignment().GetSegmentId())
		require.Equal(t, []int64{7}, typed.MustBody().GetRows().GetPrimaryKeys().GetIntId().GetData())
		return id, nil
	})
	require.NoError(t, err)
	require.Equal(t, id, result)
	require.Zero(t, assignment.Acknowledge.Load())
	require.Zero(t, schemaManager.deleteRows)
	require.Zero(t, schemaManager.deleteBytes)
}

func TestInsertOrUpsertColumnDecodeFailurePrecedesAccounting(t *testing.T) {
	paramtable.Init()
	gate := &paramtable.Get().FunctionCfg.EnableWriteBeforeMaterialization
	old := gate.SwapTempValue("false")
	defer gate.SwapTempValue(old)
	base := mock_shards.NewMockShardManager(t)
	base.EXPECT().CheckIfCollectionSchemaVersionMatch(mock.Anything).Return(int32(1), nil).Once()
	original := upsertForTest("p_1v0")
	body := message.MustAsMutableUpsertMessageV2(original).MustBody()
	rows, err := proto.Marshal(body.Rows)
	require.NoError(t, err)
	column := protowire.AppendTag(nil, 5, protowire.VarintType)
	column = protowire.AppendVarint(column, 101)
	column = protowire.AppendTag(column, 4, protowire.BytesType)
	column = protowire.AppendBytes(column, []byte{0xff}) // Invalid nested vector; projection skips its values.
	rows = protowire.AppendTag(rows, 4, protowire.BytesType)
	rows = protowire.AppendBytes(rows, column)
	payload, err := proto.Marshal(&message.UpsertMessageBody{DeleteEffects: body.DeleteEffects})
	require.NoError(t, err)
	payload = protowire.AppendTag(payload, 1, protowire.BytesType)
	payload = protowire.AppendBytes(payload, rows)
	msg := message.NewMutableMessageBeforeAppend(payload, original.IntoMessageProto().Properties).WithTimeTick(10)
	_, err = message.ReadInsertOrUpsertProjection(t.Context(), msg)
	require.NoError(t, err)
	manager := &upsertSchemaManager{MockShardManager: base, schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}}}
	impl := &shardInterceptor{shardManager: manager}
	_, err = impl.handleInsertOrUpsert(t.Context(), msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		t.Fatal("malformed column reached backend append")
		return nil, nil
	})
	require.True(t, status.AsStreamingError(err).IsUnrecoverable())
	require.ErrorContains(t, err, "invalid column encoding")
	require.Zero(t, manager.deleteRows)
}
