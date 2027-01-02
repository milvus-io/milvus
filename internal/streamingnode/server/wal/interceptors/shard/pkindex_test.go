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
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/server/wal/interceptors/shard/mock_shards"
	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/dedup"
	"github.com/milvus-io/milvus/internal/pkindex/engine"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/redo"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/shards"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
)

type testMemoryEngine struct {
	mu   sync.RWMutex
	data map[string][]byte
}

func newTestMemoryEngine() *testMemoryEngine {
	return &testMemoryEngine{data: make(map[string][]byte)}
}

func (e *testMemoryEngine) MultiGet(_ context.Context, keys [][]byte) ([][]byte, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	values := make([][]byte, len(keys))
	for i, key := range keys {
		if value, ok := e.data[string(key)]; ok {
			values[i] = value
		}
	}
	return values, nil
}

func (e *testMemoryEngine) Write(_ context.Context, muts []engine.Mutation) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, mut := range muts {
		if mut.Delete {
			delete(e.data, string(mut.Key))
			continue
		}
		e.data[string(mut.Key)] = append([]byte(nil), mut.Value...)
	}
	return nil
}

type testPKIndexLookup struct {
	mu                sync.RWMutex
	targets           map[string]interceptors.PKIndexTarget
	reportedCorrupted []string
}

func (l *testPKIndexLookup) ReportCorrupted(vchannel string, _ error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.reportedCorrupted = append(l.reportedCorrupted, vchannel)
}

func newTestPKIndexLookup() *testPKIndexLookup {
	return &testPKIndexLookup{targets: make(map[string]interceptors.PKIndexTarget)}
}

func (l *testPKIndexLookup) add(vchannel string, dt schemapb.DataType, cfg dedup.Config) dedup.Decider {
	dec := dedup.New(vchannel, newTestMemoryEngine(), cfg)
	l.mu.Lock()
	l.targets[vchannel] = interceptors.PKIndexTarget{Decider: dec, PKDataType: dt}
	l.mu.Unlock()
	return dec
}

func (l *testPKIndexLookup) Lookup(vchannel string) (interceptors.PKIndexTarget, bool, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	t, ok := l.targets[vchannel]
	return t, ok, nil
}

func (l *testPKIndexLookup) closeAll() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, t := range l.targets {
		if t.Decider != nil {
			t.Decider.Close()
		}
	}
}

func pkTestSchema(dt schemapb.DataType) *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name:    "pk_test_col",
		Version: 0,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: dt, IsPrimaryKey: true, AutoID: false},
			{FieldID: 101, Name: "val", DataType: schemapb.DataType_Int64},
		},
	}
}

func newPKTestInsertV2(vchannel string, collectionID, partitionID int64, pks []int64, vals []int64) message.MutableMessage {
	rowIDs := make([]int64, len(pks))
	for i := range pks {
		rowIDs[i] = int64(1000 + i)
	}
	var columns []*schemapb.FieldData
	if len(vals) > 0 {
		columns = []*schemapb.FieldData{{
			FieldId: 101,
			Type:    schemapb.DataType_Int64,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: vals}}},
			},
		}}
	}
	return message.NewInsertMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.InsertMessageHeaderV2{
			CollectionId:  collectionID,
			Partitions:    []*message.PartitionSegmentAssignment{{PartitionId: partitionID, Rows: uint64(len(pks))}},
			SchemaVersion: proto.Int32(0),
		}).
		WithBody(&message.InsertMessageBody{
			Rows: &message.InsertRows{
				PrimaryKeys:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: pks}}},
				RowIdsEncoding: &message.InsertRows_RowIds{RowIds: &schemapb.LongArray{Data: rowIDs}},
				Columns:        columns,
			},
		}).
		MustBuildMutable()
}

func newPKTestVarCharInsertV2(vchannel string, collectionID, partitionID int64, pks []string) message.MutableMessage {
	rowIDs := make([]int64, len(pks))
	for i := range pks {
		rowIDs[i] = int64(2000 + i)
	}
	return message.NewInsertMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.InsertMessageHeaderV2{
			CollectionId:  collectionID,
			Partitions:    []*message.PartitionSegmentAssignment{{PartitionId: partitionID, Rows: uint64(len(pks))}},
			SchemaVersion: proto.Int32(0),
		}).
		WithBody(&message.InsertMessageBody{
			Rows: &message.InsertRows{
				PrimaryKeys:    &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: pks}}},
				RowIdsEncoding: &message.InsertRows_RowIds{RowIds: &schemapb.LongArray{Data: rowIDs}},
			},
		}).
		MustBuildMutable()
}

func newPKTestUpsertV2WithVals(vchannel string, collectionID, partitionID int64, pks []int64, vals []int64, effects []*messagespb.UpsertDeleteEffect, cas *messagespb.PartialUpdateCAS) message.MutableMessage {
	rowIDs := make([]int64, len(pks))
	for i := range pks {
		rowIDs[i] = int64(3000 + i)
	}
	var columns []*schemapb.FieldData
	if len(vals) > 0 {
		columns = []*schemapb.FieldData{{
			FieldId: 101,
			Type:    schemapb.DataType_Int64,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: vals}}},
			},
		}}
	}
	var deleteRows uint64
	for _, e := range effects {
		if e.GetAllInsertedKeys() != nil {
			deleteRows += uint64(len(pks))
		} else {
			deleteRows += uint64(message.UpsertPrimaryKeyCount(e.GetPrimaryKeys()))
		}
	}
	builder := message.NewUpsertMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.UpsertMessageHeader{
			CollectionId:  collectionID,
			Partitions:    []*message.PartitionSegmentAssignment{{PartitionId: partitionID, Rows: uint64(len(pks))}},
			SchemaVersion: proto.Int32(0),
			DeleteRows:    deleteRows,
		}).
		WithBody(&message.UpsertMessageBody{
			Rows: &message.InsertRows{
				PrimaryKeys:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: pks}}},
				RowIdsEncoding: &message.InsertRows_RowIds{RowIds: &schemapb.LongArray{Data: rowIDs}},
				Columns:        columns,
			},
			DeleteEffects:    effects,
			PartialUpdateCas: cas,
		})
	if cas != nil {
		builder = builder.WithProperty("_puc", "")
	}
	return builder.MustBuildMutable()
}

func newPKTestUpsertV2(vchannel string, collectionID, partitionID int64, pks []int64, effects []*messagespb.UpsertDeleteEffect, cas *messagespb.PartialUpdateCAS) message.MutableMessage {
	return newPKTestUpsertV2WithVals(vchannel, collectionID, partitionID, pks, nil, effects, cas)
}

func newPKTestVarCharUpsertV2(vchannel string, collectionID, partitionID int64, pks []string, effects []*messagespb.UpsertDeleteEffect) message.MutableMessage {
	rowIDs := make([]int64, len(pks))
	for i := range pks {
		rowIDs[i] = int64(4000 + i)
	}
	var deleteRows uint64
	for _, e := range effects {
		if e.GetAllInsertedKeys() != nil {
			deleteRows += uint64(len(pks))
		} else {
			deleteRows += uint64(message.UpsertPrimaryKeyCount(e.GetPrimaryKeys()))
		}
	}
	return message.NewUpsertMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.UpsertMessageHeader{
			CollectionId:  collectionID,
			Partitions:    []*message.PartitionSegmentAssignment{{PartitionId: partitionID, Rows: uint64(len(pks))}},
			SchemaVersion: proto.Int32(0),
			DeleteRows:    deleteRows,
		}).
		WithBody(&message.UpsertMessageBody{
			Rows: &message.InsertRows{
				PrimaryKeys:    &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: pks}}},
				RowIdsEncoding: &message.InsertRows_RowIds{RowIds: &schemapb.LongArray{Data: rowIDs}},
			},
			DeleteEffects: effects,
		}).
		MustBuildMutable()
}

func counterValue(t *testing.T, c interface{ Write(*dto.Metric) error }) float64 {
	t.Helper()
	var m dto.Metric
	require.NoError(t, c.Write(&m))
	return m.GetCounter().GetValue()
}

func newPKTestShardInterceptor(t *testing.T, vchannel string, dt schemapb.DataType) (*shardInterceptor, *testPKIndexLookup, *mock_shards.MockShardManager) {
	t.Helper()
	paramtable.Init()
	gate := &paramtable.Get().FunctionCfg.EnableWriteBeforeMaterialization
	oldGate := gate.SwapTempValue("false")
	t.Cleanup(func() { gate.SwapTempValue(oldGate) })
	sm := mock_shards.NewMockShardManager(t)
	sm.EXPECT().Logger().Return(mlog.With()).Maybe()
	lookup := newTestPKIndexLookup()
	t.Cleanup(lookup.closeAll)
	if vchannel != "" {
		lookup.add(vchannel, dt, dedup.Config{})
	}
	param := &interceptors.InterceptorBuildParam{
		ShardManager:  sm,
		PKIndexLookup: lookup,
	}
	impl := NewInterceptorBuilder().Build(param).(*shardInterceptor)
	t.Cleanup(func() { impl.Close() })
	require.NotNil(t, impl.pkIndex)
	require.Same(t, impl.pkIndex, param.PKIndexGuard)
	return impl, lookup, sm
}

// runPKWrite simulates lock(PKIndexGuard) -> timetick(assignTT) -> shard(DoAppend) -> appendOp.
func runPKWrite(
	ctx context.Context,
	impl *shardInterceptor,
	msg message.MutableMessage,
	tt uint64,
	appendOp interceptors.Append,
) (message.MessageID, error) {
	ctx, release, err := impl.pkIndex.Acquire(ctx, msg)
	if err != nil {
		return nil, err
	}
	var retErr error
	defer func() { release(retErr) }()
	if tt > 0 {
		msg.WithTimeTick(tt)
	}
	id, err := impl.DoAppend(ctx, msg, appendOp)
	retErr = err
	return id, err
}

func TestPKIndexNilLookupLeavesGuardNil(t *testing.T) {
	paramtable.Init()
	sm := mock_shards.NewMockShardManager(t)
	param := &interceptors.InterceptorBuildParam{ShardManager: sm}
	impl := NewInterceptorBuilder().Build(param).(*shardInterceptor)
	defer impl.Close()

	assert.Nil(t, impl.pkIndex)
	assert.Nil(t, param.PKIndexGuard)
}

func TestPKIndexAdmissionRejections(t *testing.T) {
	const vch = "p_admit_v0"
	impl, lookup, _ := newPKTestShardInterceptor(t, vch, schemapb.DataType_Int64)
	ctx := context.Background()

	t.Run("transactional insert rejected", func(t *testing.T) {
		msg := newPKTestInsertV2(vch, 1, 10, []int64{1}, nil).WithTxnContext(message.TxnContext{TxnID: 1})
		_, _, err := impl.pkIndex.Acquire(ctx, msg)
		require.Error(t, err)
		assert.True(t, status.AsStreamingError(err).IsUnrecoverable())
	})

	t.Run("transactional upsert rejected", func(t *testing.T) {
		msg := newPKTestUpsertV2(vch, 1, 10, []int64{1}, nil, nil).WithTxnContext(message.TxnContext{TxnID: 2})
		_, _, err := impl.pkIndex.Acquire(ctx, msg)
		require.Error(t, err)
		assert.True(t, status.AsStreamingError(err).IsUnrecoverable())
	})

	t.Run("legacy insert v1 rejected", func(t *testing.T) {
		msg := message.NewInsertMessageBuilderV1().
			WithVChannel(vch).
			WithHeader(&messagespb.InsertMessageHeader{CollectionId: 1, Partitions: []*messagespb.PartitionSegmentAssignment{{PartitionId: 10, Rows: 1}}}).
			WithBody(&msgpb.InsertRequest{}).
			MustBuildMutable()
		_, _, err := impl.pkIndex.Acquire(ctx, msg)
		require.Error(t, err)
		assert.True(t, status.AsStreamingError(err).IsUnrecoverable())
	})

	t.Run("intra-batch duplicate int64 pk rejected as PrimaryKeyDuplicate on Insert and InvalidArgument on Upsert without leaking pk value", func(t *testing.T) {
		msg := newPKTestInsertV2(vch, 1, 10, []int64{987654321, 6, 987654321}, nil)
		_, _, err := impl.pkIndex.Acquire(ctx, msg)
		require.Error(t, err)
		assert.True(t, status.AsStreamingError(err).IsPrimaryKeyDuplicate())
		assert.True(t, status.AsStreamingError(err).IsUnrecoverable())
		assert.NotContains(t, err.Error(), "987654321")
		assert.Contains(t, err.Error(), "row 0 and 2")

		upsertMsg := newPKTestUpsertV2(vch, 1, 10, []int64{987654321, 6, 987654321}, nil, nil)
		_, _, err = impl.pkIndex.Acquire(ctx, upsertMsg)
		require.Error(t, err)
		assert.True(t, status.AsStreamingError(err).IsInvalidArgument())
		assert.NotContains(t, err.Error(), "987654321")
	})

	t.Run("intra-batch duplicate varchar pk rejected as PrimaryKeyDuplicate on Insert and InvalidArgument on Upsert without leaking pk value", func(t *testing.T) {
		const vchStr = "p_admit_str_v0"
		lookup.add(vchStr, schemapb.DataType_VarChar, dedup.Config{})
		msg := newPKTestVarCharInsertV2(vchStr, 2, 10, []string{"secret-pk-val", "b", "secret-pk-val"})
		_, _, err := impl.pkIndex.Acquire(ctx, msg)
		require.Error(t, err)
		assert.True(t, status.AsStreamingError(err).IsPrimaryKeyDuplicate())
		assert.NotContains(t, err.Error(), "secret-pk-val")
		assert.Contains(t, err.Error(), "row 0 and 2")

		upsertStr := newPKTestVarCharUpsertV2(vchStr, 2, 10, []string{"secret-pk-val", "b", "secret-pk-val"}, nil)
		_, _, err = impl.pkIndex.Acquire(ctx, upsertStr)
		require.Error(t, err)
		assert.True(t, status.AsStreamingError(err).IsInvalidArgument())
		assert.NotContains(t, err.Error(), "secret-pk-val")
	})

	t.Run("pk data type mismatch rejected", func(t *testing.T) {
		msg := newPKTestVarCharInsertV2(vch, 1, 10, []string{"wrong"})
		_, _, err := impl.pkIndex.Acquire(ctx, msg)
		require.Error(t, err)
		assert.True(t, status.AsStreamingError(err).IsUnrecoverable())
	})

	t.Run("replicated insert/delete and unregistered vchannel pass through", func(t *testing.T) {
		repDel := newPKTestDeleteV1(vch, 1, common.AllPartitionsID, []int64{999}).WithReplicateHeader(&message.ReplicateHeader{
			ClusterID: "src", MessageID: walimplstest.NewTestMessageID(1), LastConfirmedMessageID: walimplstest.NewTestMessageID(1), VChannel: vch,
		})
		_, rel, err := impl.pkIndex.Acquire(ctx, repDel)
		require.NoError(t, err)
		rel(nil)

		repMsg := newPKTestInsertV2(vch, 1, 10, []int64{1, 1}, nil).WithReplicateHeader(&message.ReplicateHeader{
			ClusterID: "src", MessageID: walimplstest.NewTestMessageID(1), LastConfirmedMessageID: walimplstest.NewTestMessageID(1), VChannel: vch,
		})
		_, rel, err = impl.pkIndex.Acquire(ctx, repMsg)
		require.NoError(t, err)
		rel(nil)

		otherMsg := newPKTestInsertV2("p_unregistered_v0", 99, 10, []int64{1, 1}, nil)
		_, rel, err = impl.pkIndex.Acquire(ctx, otherMsg)
		require.NoError(t, err)
		rel(nil)
	})

	t.Run("secondary role bypasses PKIndexGuard so replicate handles violation", func(t *testing.T) {
		const vchSec = "p_secondary_v0"
		ready := make(chan struct{}) // never closed; would return WaitRequiredError if not bypassed
		lookup.add(vchSec, schemapb.DataType_Int64, dedup.Config{Ready: ready})
		prevRole := impl.pkIndex.replicateRole
		impl.pkIndex.replicateRole = func() replicateutil.Role { return replicateutil.RoleSecondary }
		t.Cleanup(func() { impl.pkIndex.replicateRole = prevRole })

		// Even with duplicate PKs and an unready index, RoleSecondary passes straight through.
		secMsg := newPKTestInsertV2(vchSec, 1, 10, []int64{7, 7}, nil)
		_, rel, err := impl.pkIndex.Acquire(ctx, secMsg)
		require.NoError(t, err)
		rel(nil)
	})
}

func mockSuccessfulShardAssign(sm *mock_shards.MockShardManager, collectionID int64, schema *schemapb.CollectionSchema, segID int64) {
	sm.EXPECT().CheckIfCollectionSchemaVersionMatch(mock.Anything).Return(int32(0), nil)
	sm.EXPECT().GetCollectionSchemaSnapshot(collectionID).Return(schema)
	sm.EXPECT().AssignSegments(mock.Anything).RunAndReturn(
		func(reqs []*shards.AssignSegmentRequest) ([]*shards.AssignSegmentResult, error) {
			res := make([]*shards.AssignSegmentResult, len(reqs))
			for i := range res {
				res[i] = &shards.AssignSegmentResult{SegmentID: segID + int64(i), Acknowledge: atomic.NewInt32(1)}
			}
			return res, nil
		},
	)
}

func TestPKIndexUpsertV2DeletePruningAndMetrics(t *testing.T) {
	const vch = "p_promote_v0"
	schema := pkTestSchema(schemapb.DataType_Int64)
	impl, _, sm := newPKTestShardInterceptor(t, vch, schemapb.DataType_Int64)
	mockSuccessfulShardAssign(sm, 1, schema, 500)

	var recordedDeleteRows []uint64
	sm.EXPECT().RecordDelete(vch, mock.Anything, mock.Anything, mock.Anything).Run(
		func(_ string, _ uint64, rows uint64, bytes uint64) {
			assert.Greater(t, bytes, uint64(0))
			recordedDeleteRows = append(recordedDeleteRows, rows)
		},
	)

	nodeID := paramtable.GetStringNodeID()
	beforeCompanion := counterValue(t, metrics.StreamingNodePKIndexCompanionDeleteKeysTotal.WithLabelValues(nodeID))
	beforeHit := counterValue(t, metrics.StreamingNodePKIndexProbedKeysTotal.WithLabelValues(nodeID, "hit"))
	beforeMiss := counterValue(t, metrics.StreamingNodePKIndexProbedKeysTotal.WithLabelValues(nodeID, "miss"))

	ctx := context.Background()

	// Write 1: Insert V2 of brand-new keys [1, 2] -> stays Insert V2, no RecordDelete.
	msg1 := newPKTestInsertV2(vch, 1, 10, []int64{1, 2}, []int64{100, 200})
	_, err := runPKWrite(ctx, impl, msg1, 10, func(_ context.Context, m message.MutableMessage) (message.MessageID, error) {
		assert.Equal(t, message.MessageTypeInsert, m.MessageType())
		return walimplstest.NewTestMessageID(1), nil
	})
	require.NoError(t, err)
	assert.Empty(t, recordedDeleteRows)

	// Write 2: Upsert V2 of all-absent keys [50, 51] carrying unconditional PartitionId delete effect ->
	// pruned to empty DeleteEffects (DeleteRows == 0), zero RecordDelete.
	absentPartEffect := &messagespb.UpsertDeleteEffect{
		Scope:     &messagespb.UpsertDeleteEffect_PartitionId{PartitionId: 10},
		KeySource: &messagespb.UpsertDeleteEffect_PrimaryKeys{PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{50, 51}}}}},
	}
	msg2 := newPKTestUpsertV2WithVals(vch, 1, 10, []int64{50, 51}, []int64{500, 510}, []*messagespb.UpsertDeleteEffect{absentPartEffect}, nil)
	_, err = runPKWrite(ctx, impl, msg2, 15, func(c context.Context, m message.MutableMessage) (message.MessageID, error) {
		require.Equal(t, message.MessageTypeUpsert, m.MessageType())
		upsert := message.MustAsMutableUpsertMessageV2(m)
		assert.Equal(t, uint64(0), upsert.Header().GetDeleteRows())
		body, err := upsert.Body(c)
		require.NoError(t, err)
		assert.Empty(t, body.GetDeleteEffects())
		assert.Equal(t, []int64{500, 510}, body.GetRows().GetColumns()[0].GetScalars().GetLongData().GetData())
		return walimplstest.NewTestMessageID(2), nil
	})
	require.NoError(t, err)
	assert.Empty(t, recordedDeleteRows, "pruned zero-hit Upsert must not call RecordDelete")

	// Write 3: Upsert V2 of overlapping key 2 and new key 3 carrying PartitionId delete [2, 3] ->
	// pruned to ONLY AllPartitions delete [2].
	mixedPartEffect := &messagespb.UpsertDeleteEffect{
		Scope:     &messagespb.UpsertDeleteEffect_PartitionId{PartitionId: 10},
		KeySource: &messagespb.UpsertDeleteEffect_PrimaryKeys{PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{2, 3}}}}},
	}
	msg3 := newPKTestUpsertV2WithVals(vch, 1, 10, []int64{2, 3}, []int64{201, 301}, []*messagespb.UpsertDeleteEffect{mixedPartEffect}, nil)
	_, err = runPKWrite(ctx, impl, msg3, 20, func(c context.Context, m message.MutableMessage) (message.MessageID, error) {
		require.Equal(t, message.MessageTypeUpsert, m.MessageType())
		upsert := message.MustAsMutableUpsertMessageV2(m)
		assert.Equal(t, uint64(1), upsert.Header().GetDeleteRows())
		require.Len(t, upsert.Header().GetPartitions(), 1)
		assert.Equal(t, int64(500), upsert.Header().GetPartitions()[0].GetSegmentAssignment().GetSegmentId())
		assert.Greater(t, upsert.Header().GetPartitions()[0].GetBinarySize(), uint64(0))

		body, err := upsert.Body(c)
		require.NoError(t, err)
		require.Len(t, body.GetDeleteEffects(), 1)
		assert.NotNil(t, body.GetDeleteEffects()[0].GetAllPartitions())
		assert.Equal(t, []int64{2}, body.GetDeleteEffects()[0].GetPrimaryKeys().GetIntId().GetData())
		assert.Equal(t, []int64{201, 301}, body.GetRows().GetColumns()[0].GetScalars().GetLongData().GetData())
		return walimplstest.NewTestMessageID(3), nil
	})
	require.NoError(t, err)
	assert.Equal(t, []uint64{1}, recordedDeleteRows)

	// Write 4: Upsert V2 where all inserted keys [1, 2] already exist with PartitionId delete ->
	// upgraded to AllPartitions and compacted on wire as AllInsertedKeys.
	fullPartEffect := &messagespb.UpsertDeleteEffect{
		Scope:     &messagespb.UpsertDeleteEffect_PartitionId{PartitionId: 10},
		KeySource: &messagespb.UpsertDeleteEffect_PrimaryKeys{PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2}}}}},
	}
	msg4 := newPKTestUpsertV2WithVals(vch, 1, 10, []int64{1, 2}, []int64{102, 202}, []*messagespb.UpsertDeleteEffect{fullPartEffect}, nil)
	_, err = runPKWrite(ctx, impl, msg4, 30, func(_ context.Context, m message.MutableMessage) (message.MessageID, error) {
		require.Equal(t, message.MessageTypeUpsert, m.MessageType())
		wireBody := &message.UpsertMessageBody{}
		require.NoError(t, proto.Unmarshal(m.Payload(), wireBody))
		require.Len(t, wireBody.GetDeleteEffects(), 1)
		assert.NotNil(t, wireBody.GetDeleteEffects()[0].GetAllPartitions())
		assert.NotNil(t, wireBody.GetDeleteEffects()[0].GetAllInsertedKeys())
		return walimplstest.NewTestMessageID(4), nil
	})
	require.NoError(t, err)
	assert.Equal(t, []uint64{1, 2}, recordedDeleteRows)

	assert.Equal(t, beforeCompanion+3, counterValue(t, metrics.StreamingNodePKIndexCompanionDeleteKeysTotal.WithLabelValues(nodeID)))
	assert.Equal(t, beforeHit+3, counterValue(t, metrics.StreamingNodePKIndexProbedKeysTotal.WithLabelValues(nodeID, "hit")))
	assert.Equal(t, beforeMiss+5, counterValue(t, metrics.StreamingNodePKIndexProbedKeysTotal.WithLabelValues(nodeID, "miss")))
}

func TestPKIndexInsertV2DuplicateErrorAndMetrics(t *testing.T) {
	const vch = "p_dup_err_v0"
	schema := pkTestSchema(schemapb.DataType_Int64)
	impl, lookup, sm := newPKTestShardInterceptor(t, vch, schemapb.DataType_Int64)
	mockSuccessfulShardAssign(sm, 1, schema, 550)
	target, ok, err := lookup.Lookup(vch)
	require.NoError(t, err)
	require.True(t, ok)

	nodeID := paramtable.GetStringNodeID()
	beforeHit := counterValue(t, metrics.StreamingNodePKIndexProbedKeysTotal.WithLabelValues(nodeID, "hit"))
	beforeMiss := counterValue(t, metrics.StreamingNodePKIndexProbedKeysTotal.WithLabelValues(nodeID, "miss"))
	beforeRejected := counterValue(t, metrics.StreamingNodePKIndexDuplicateRejectedTotal.WithLabelValues(nodeID))

	ctx := context.Background()

	// Seed keys [10, 20].
	msg1 := newPKTestInsertV2(vch, 1, 10, []int64{10, 20}, []int64{100, 200})
	_, err = runPKWrite(ctx, impl, msg1, 10, func(_ context.Context, m message.MutableMessage) (message.MessageID, error) {
		assert.Equal(t, message.MessageTypeInsert, m.MessageType())
		return walimplstest.NewTestMessageID(1), nil
	})
	require.NoError(t, err)
	require.Equal(t, 2, dedup.InflightLenForTest(target.Decider))

	// Insert rejects colliding batch [99, 20, 10] atomically before appendOp; no raw PK leaked.
	msg2 := newPKTestInsertV2(vch, 1, 10, []int64{99, 20, 10}, []int64{990, 201, 101})
	_, err = runPKWrite(ctx, impl, msg2, 20, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		t.Fatal("appendOp must not run on duplicate rejection")
		return nil, nil
	})
	require.Error(t, err)
	se := status.AsStreamingError(err)
	assert.True(t, se.IsPrimaryKeyDuplicate())
	assert.True(t, se.IsUnrecoverable())
	assert.Contains(t, se.Cause, "2 conflicting row(s)")
	assert.Contains(t, se.Cause, "first at batch offset 1")
	assert.NotContains(t, se.Cause, "20")
	assert.NotContains(t, se.Cause, "99")
	assert.Equal(t, 2, dedup.InflightLenForTest(target.Decider), "rejected batch must release key 99 immediately")

	// Key 99 from the rejected batch was never written, so inserting 99 alone now succeeds.
	msg3 := newPKTestInsertV2(vch, 1, 10, []int64{99}, []int64{999})
	_, err = runPKWrite(ctx, impl, msg3, 30, func(_ context.Context, m message.MutableMessage) (message.MessageID, error) {
		assert.Equal(t, message.MessageTypeInsert, m.MessageType())
		return walimplstest.NewTestMessageID(3), nil
	})
	require.NoError(t, err)

	// Hits: msg1(0) + msg2(2) + msg3(0) = 2
	// Misses: msg1(2) + msg2(1) + msg3(1) = 4
	// Rejected: msg2(1) = 1
	assert.Equal(t, beforeHit+2, counterValue(t, metrics.StreamingNodePKIndexProbedKeysTotal.WithLabelValues(nodeID, "hit")))
	assert.Equal(t, beforeMiss+4, counterValue(t, metrics.StreamingNodePKIndexProbedKeysTotal.WithLabelValues(nodeID, "miss")))
	assert.Equal(t, beforeRejected+1, counterValue(t, metrics.StreamingNodePKIndexDuplicateRejectedTotal.WithLabelValues(nodeID)))
}

func TestPKIndexUpsertV2PruningAndEdgeCases(t *testing.T) {
	const vch = "p_upsert_merge_v0"
	schema := pkTestSchema(schemapb.DataType_Int64)
	impl, lookup, sm := newPKTestShardInterceptor(t, vch, schemapb.DataType_Int64)
	mockSuccessfulShardAssign(sm, 1, schema, 600)
	sm.EXPECT().RecordDelete(vch, mock.Anything, mock.Anything, mock.Anything).Maybe()

	ctx := context.Background()
	// Seed PKs [1, 2, 3].
	seed := newPKTestInsertV2(vch, 1, 10, []int64{1, 2, 3}, nil)
	_, err := runPKWrite(ctx, impl, seed, 10, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		return walimplstest.NewTestMessageID(1), nil
	})
	require.NoError(t, err)

	// Case A: Existing AllPartitions matches companion [1, 2] exactly -> zero-copy passthrough.
	allEffect := &messagespb.UpsertDeleteEffect{
		Scope:     &messagespb.UpsertDeleteEffect_AllPartitions{AllPartitions: &messagespb.UpsertAllPartitions{}},
		KeySource: &messagespb.UpsertDeleteEffect_PrimaryKeys{PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2}}}}},
	}
	msgA := newPKTestUpsertV2(vch, 1, 10, []int64{1, 2}, []*messagespb.UpsertDeleteEffect{allEffect}, nil)
	bodyBeforeA := append([]byte(nil), msgA.Payload()...)
	_, err = runPKWrite(ctx, impl, msgA, 20, func(_ context.Context, m message.MutableMessage) (message.MessageID, error) {
		assert.Same(t, msgA, m, "exact AllPartitions Upsert V2 must not derive a new message")
		assert.Equal(t, bodyBeforeA, m.Payload(), "exact AllPartitions Upsert V2 must not rewrite body")
		assert.Equal(t, uint64(2), message.MustAsMutableUpsertMessageV2(m).Header().GetDeleteRows())
		return walimplstest.NewTestMessageID(2), nil
	})
	require.NoError(t, err)

	// Case B: Existing single-partition delete effect for [1, 2] (subset of rows) ->
	// replaced by ONLY AllPartitions [1, 2] (no redundant PartitionId effect left behind).
	partEffect := &messagespb.UpsertDeleteEffect{
		Scope:     &messagespb.UpsertDeleteEffect_PartitionId{PartitionId: 10},
		KeySource: &messagespb.UpsertDeleteEffect_PrimaryKeys{PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2}}}}},
	}
	msgB := newPKTestUpsertV2(vch, 1, 10, []int64{1, 2}, []*messagespb.UpsertDeleteEffect{partEffect}, nil)
	_, err = runPKWrite(ctx, impl, msgB, 30, func(c context.Context, m message.MutableMessage) (message.MessageID, error) {
		upsert := message.MustAsMutableUpsertMessageV2(m)
		assert.Equal(t, uint64(2), upsert.Header().GetDeleteRows())
		body, err := upsert.Body(c)
		require.NoError(t, err)
		require.Len(t, body.GetDeleteEffects(), 1)
		assert.NotNil(t, body.GetDeleteEffects()[0].GetAllPartitions())
		assert.Equal(t, []int64{1, 2}, body.GetDeleteEffects()[0].GetPrimaryKeys().GetIntId().GetData())
		return walimplstest.NewTestMessageID(3), nil
	})
	require.NoError(t, err)

	// Case C: Existing AllPartitions [1, 90] (90 is absent) + PartialUpdateCAS ->
	// pruned to ONLY AllPartitions [1], PartialUpdateCAS and _puc preserved intact.
	overbroadAll := &messagespb.UpsertDeleteEffect{
		Scope:     &messagespb.UpsertDeleteEffect_AllPartitions{AllPartitions: &messagespb.UpsertAllPartitions{}},
		KeySource: &messagespb.UpsertDeleteEffect_PrimaryKeys{PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 90}}}}},
	}
	cas := &messagespb.PartialUpdateCAS{ReadTs: 25, ObservedPchannelTerm: 1}
	msgC := newPKTestUpsertV2(vch, 1, 10, []int64{1, 90}, []*messagespb.UpsertDeleteEffect{overbroadAll}, cas)
	_, err = runPKWrite(ctx, impl, msgC, 40, func(c context.Context, m message.MutableMessage) (message.MessageID, error) {
		upsert := message.MustAsMutableUpsertMessageV2(m)
		assert.Equal(t, uint64(1), upsert.Header().GetDeleteRows())
		assert.True(t, message.HasPartialUpdateCAS(m))
		body, err := upsert.Body(c)
		require.NoError(t, err)
		require.Len(t, body.GetDeleteEffects(), 1)
		assert.NotNil(t, body.GetDeleteEffects()[0].GetAllPartitions())
		assert.Equal(t, []int64{1}, body.GetDeleteEffects()[0].GetPrimaryKeys().GetIntId().GetData())
		assert.True(t, proto.Equal(cas, body.GetPartialUpdateCas()))
		return walimplstest.NewTestMessageID(4), nil
	})
	require.NoError(t, err)

	// Case D: All-absent keys [91, 92] with AllPartitions delete effect + PartialUpdateCAS ->
	// pruned to empty DeleteEffects (DeleteRows=0), PartialUpdateCAS and _puc preserved intact.
	absentAll := &messagespb.UpsertDeleteEffect{
		Scope:     &messagespb.UpsertDeleteEffect_AllPartitions{AllPartitions: &messagespb.UpsertAllPartitions{}},
		KeySource: &messagespb.UpsertDeleteEffect_PrimaryKeys{PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{91, 92}}}}},
	}
	msgD := newPKTestUpsertV2(vch, 1, 10, []int64{91, 92}, []*messagespb.UpsertDeleteEffect{absentAll}, cas)
	_, err = runPKWrite(ctx, impl, msgD, 45, func(c context.Context, m message.MutableMessage) (message.MessageID, error) {
		upsert := message.MustAsMutableUpsertMessageV2(m)
		assert.Equal(t, uint64(0), upsert.Header().GetDeleteRows())
		assert.True(t, message.HasPartialUpdateCAS(m))
		body, err := upsert.Body(c)
		require.NoError(t, err)
		assert.Empty(t, body.GetDeleteEffects())
		assert.True(t, proto.Equal(cas, body.GetPartialUpdateCas()))
		return walimplstest.NewTestMessageID(5), nil
	})
	require.NoError(t, err)

	// Case E: Already-empty DeleteEffects on all-absent keys [93] -> zero-copy passthrough.
	msgE := newPKTestUpsertV2(vch, 1, 10, []int64{93}, nil, nil)
	_, err = runPKWrite(ctx, impl, msgE, 50, func(_ context.Context, m message.MutableMessage) (message.MessageID, error) {
		assert.Same(t, msgE, m, "already-empty absent Upsert V2 must pass zero-copy")
		return walimplstest.NewTestMessageID(6), nil
	})
	require.NoError(t, err)

	// Case F: Foreign delete key [777] outside rows.PrimaryKeys (partition-scoped or AllPartitions)
	// and unrecognized delete-effect scopes are explicitly rejected as unrecoverable without
	// leaking key locks or inflightSet entries; subsequent writes on [1] and [94] must succeed.
	target, ok, err := lookup.Lookup(vch)
	require.NoError(t, err)
	require.True(t, ok)
	inflightBeforeF := dedup.InflightLenForTest(target.Decider)

	foreignPart := &messagespb.UpsertDeleteEffect{
		Scope:     &messagespb.UpsertDeleteEffect_PartitionId{PartitionId: 10},
		KeySource: &messagespb.UpsertDeleteEffect_PrimaryKeys{PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{777}}}}},
	}
	msgF := newPKTestUpsertV2(vch, 1, 10, []int64{1, 94}, []*messagespb.UpsertDeleteEffect{foreignPart}, nil)
	_, err = runPKWrite(ctx, impl, msgF, 55, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		t.Fatal("appendOp must not be called for Upsert V2 with foreign delete key")
		return nil, nil
	})
	require.Error(t, err)
	assert.True(t, status.AsStreamingError(err).IsUnrecoverable())
	assert.NotContains(t, err.Error(), "777")

	foreignAll := &messagespb.UpsertDeleteEffect{
		Scope:     &messagespb.UpsertDeleteEffect_AllPartitions{AllPartitions: &messagespb.UpsertAllPartitions{}},
		KeySource: &messagespb.UpsertDeleteEffect_PrimaryKeys{PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 777}}}}},
	}
	msgFAll := newPKTestUpsertV2(vch, 1, 10, []int64{1, 94}, []*messagespb.UpsertDeleteEffect{foreignAll}, nil)
	_, err = runPKWrite(ctx, impl, msgFAll, 56, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		t.Fatal("appendOp must not be called for Upsert V2 with AllPartitions foreign delete key")
		return nil, nil
	})
	require.Error(t, err)
	assert.True(t, status.AsStreamingError(err).IsUnrecoverable())

	unknownScope := &messagespb.UpsertDeleteEffect{
		KeySource: &messagespb.UpsertDeleteEffect_PrimaryKeys{PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}}},
	}
	msgFScope := newPKTestUpsertV2(vch, 1, 10, []int64{1, 94}, []*messagespb.UpsertDeleteEffect{unknownScope}, nil)
	_, err = runPKWrite(ctx, impl, msgFScope, 57, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		t.Fatal("appendOp must not be called for Upsert V2 with unrecognized delete-effect scope")
		return nil, nil
	})
	require.Error(t, err)
	assert.True(t, status.AsStreamingError(err).IsUnrecoverable())

	assert.Equal(t, inflightBeforeF, dedup.InflightLenForTest(target.Decider), "rejected foreign-delete Upserts must not leak inflightSet entries")

	// Verify key locks and inflightSet remain clean: Insert [94] and Upsert [1] both succeed.
	_, err = runPKWrite(ctx, impl, newPKTestInsertV2(vch, 1, 10, []int64{94}, nil), 58, func(_ context.Context, m message.MutableMessage) (message.MessageID, error) {
		assert.Equal(t, message.MessageTypeInsert, m.MessageType())
		return walimplstest.NewTestMessageID(7), nil
	})
	require.NoError(t, err, "Insert of key 94 after rejected foreign-delete Upsert must succeed")

	_, err = runPKWrite(ctx, impl, newPKTestUpsertV2(vch, 1, 10, []int64{1}, nil, nil), 59, func(c context.Context, m message.MutableMessage) (message.MessageID, error) {
		upsert := message.MustAsMutableUpsertMessageV2(m)
		assert.Equal(t, uint64(1), upsert.Header().GetDeleteRows())
		body, err := upsert.Body(c)
		require.NoError(t, err)
		require.Len(t, body.GetDeleteEffects(), 1)
		assert.Equal(t, []int64{1}, body.GetDeleteEffects()[0].GetPrimaryKeys().GetIntId().GetData())
		return walimplstest.NewTestMessageID(8), nil
	})
	require.NoError(t, err, "Upsert of key 1 after rejected foreign-delete Upsert must succeed")

	// Case G: VarChar PK Upsert pruning (absent -> empty, mixed -> AllPartitions subset, exact -> zero-copy, foreign -> rejected).
	const vchStr = "p_upsert_str_v0"
	lookup.add(vchStr, schemapb.DataType_VarChar, dedup.Config{})
	strSchema := pkTestSchema(schemapb.DataType_VarChar)
	smStr := mock_shards.NewMockShardManager(t)
	smStr.EXPECT().Logger().Return(mlog.With()).Maybe()
	mockSuccessfulShardAssign(smStr, 2, strSchema, 650)
	smStr.EXPECT().RecordDelete(vchStr, mock.Anything, mock.Anything, mock.Anything).Maybe()
	impl.shardManager = smStr

	_, err = runPKWrite(ctx, impl, newPKTestVarCharInsertV2(vchStr, 2, 10, []string{"a"}), 60, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		return walimplstest.NewTestMessageID(9), nil
	})
	require.NoError(t, err)

	strMixedEffect := &messagespb.UpsertDeleteEffect{
		Scope:     &messagespb.UpsertDeleteEffect_PartitionId{PartitionId: 10},
		KeySource: &messagespb.UpsertDeleteEffect_PrimaryKeys{PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"a", "b"}}}}},
	}
	_, err = runPKWrite(ctx, impl, newPKTestVarCharUpsertV2(vchStr, 2, 10, []string{"a", "b"}, []*messagespb.UpsertDeleteEffect{strMixedEffect}), 65, func(c context.Context, m message.MutableMessage) (message.MessageID, error) {
		upsert := message.MustAsMutableUpsertMessageV2(m)
		assert.Equal(t, uint64(1), upsert.Header().GetDeleteRows())
		body, err := upsert.Body(c)
		require.NoError(t, err)
		require.Len(t, body.GetDeleteEffects(), 1)
		assert.NotNil(t, body.GetDeleteEffects()[0].GetAllPartitions())
		assert.Equal(t, []string{"a"}, body.GetDeleteEffects()[0].GetPrimaryKeys().GetStrId().GetData())
		return walimplstest.NewTestMessageID(10), nil
	})
	require.NoError(t, err)

	strExactEffect := &messagespb.UpsertDeleteEffect{
		Scope:     &messagespb.UpsertDeleteEffect_AllPartitions{AllPartitions: &messagespb.UpsertAllPartitions{}},
		KeySource: &messagespb.UpsertDeleteEffect_PrimaryKeys{PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"a", "b"}}}}},
	}
	strExactMsg := newPKTestVarCharUpsertV2(vchStr, 2, 10, []string{"a", "b"}, []*messagespb.UpsertDeleteEffect{strExactEffect})
	_, err = runPKWrite(ctx, impl, strExactMsg, 70, func(_ context.Context, m message.MutableMessage) (message.MessageID, error) {
		assert.Same(t, strExactMsg, m, "exact VarChar AllPartitions Upsert V2 must pass zero-copy")
		return walimplstest.NewTestMessageID(11), nil
	})
	require.NoError(t, err)

	strForeignEffect := &messagespb.UpsertDeleteEffect{
		Scope:     &messagespb.UpsertDeleteEffect_PartitionId{PartitionId: 10},
		KeySource: &messagespb.UpsertDeleteEffect_PrimaryKeys{PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"foreign"}}}}},
	}
	_, err = runPKWrite(ctx, impl, newPKTestVarCharUpsertV2(vchStr, 2, 10, []string{"a", "c"}, []*messagespb.UpsertDeleteEffect{strForeignEffect}), 75, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		t.Fatal("appendOp must not be called for VarChar Upsert V2 with foreign delete key")
		return nil, nil
	})
	require.Error(t, err)
	assert.True(t, status.AsStreamingError(err).IsUnrecoverable())
	assert.NotContains(t, err.Error(), "foreign")
}

func TestPKIndexDerivedMessageUntouchedOnErrors(t *testing.T) {
	const vch = "p_derive_err_v0"
	schema := pkTestSchema(schemapb.DataType_Int64)
	impl, lookup, sm := newPKTestShardInterceptor(t, vch, schemapb.DataType_Int64)
	target, ok, err := lookup.Lookup(vch)
	require.NoError(t, err)
	require.True(t, ok)
	ctx := context.Background()

	// Seed key 1 and observe it so inflight starts at 0.
	mockSuccessfulShardAssign(sm, 1, schema, 700)
	seed := newPKTestInsertV2(vch, 1, 10, []int64{1}, nil)
	_, err = runPKWrite(ctx, impl, seed, 10, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		return walimplstest.NewTestMessageID(1), nil
	})
	require.NoError(t, err)
	require.NoError(t, dedup.ObserveForTest(ctx, target.Decider, 10, 700, []dedup.PK{dedup.Int64PK(1)}, nil))
	require.Equal(t, 0, dedup.InflightLenForTest(target.Decider))

	nodeID := paramtable.GetStringNodeID()
	newPartUpsert := func(pks []int64) message.MutableMessage {
		partEffect := &messagespb.UpsertDeleteEffect{
			Scope:     &messagespb.UpsertDeleteEffect_PartitionId{PartitionId: 10},
			KeySource: &messagespb.UpsertDeleteEffect_PrimaryKeys{PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: pks}}}},
		}
		return newPKTestUpsertV2(vch, 1, 10, pks, []*messagespb.UpsertDeleteEffect{partEffect}, nil)
	}

	t.Run("ErrRedo leaves original Upsert V2 untouched and marks NotAppended", func(t *testing.T) {
		smRedo := mock_shards.NewMockShardManager(t)
		smRedo.EXPECT().Logger().Return(mlog.With()).Maybe()
		smRedo.EXPECT().CheckIfCollectionSchemaVersionMatch(mock.Anything).Return(int32(0), nil)
		smRedo.EXPECT().GetCollectionSchemaSnapshot(int64(1)).Return(schema)
		smRedo.EXPECT().AssignSegments(mock.Anything).Return(nil, shards.ErrTimeTickTooOld)
		impl.shardManager = smRedo

		beforeCompanion := counterValue(t, metrics.StreamingNodePKIndexCompanionDeleteKeysTotal.WithLabelValues(nodeID))
		msg := newPartUpsert([]int64{1, 2})
		origPayload := append([]byte(nil), msg.IntoMessageProto().Payload...)

		_, err := runPKWrite(ctx, impl, msg, 20, func(context.Context, message.MutableMessage) (message.MessageID, error) {
			t.Fatal("appendOp must not run on ErrRedo")
			return nil, nil
		})
		require.ErrorIs(t, err, redo.ErrRedo)
		assert.Equal(t, uint64(2), message.MustAsMutableUpsertMessageV2(msg).Header().GetDeleteRows())
		assert.Equal(t, origPayload, msg.IntoMessageProto().Payload)
		assert.Equal(t, 0, dedup.InflightLenForTest(target.Decider), "ErrRedo must call NotAppended")
		assert.Equal(t, beforeCompanion, counterValue(t, metrics.StreamingNodePKIndexCompanionDeleteKeysTotal.WithLabelValues(nodeID)))
	})

	t.Run("AssignSegments failure leaves original Upsert V2 untouched and marks NotAppended", func(t *testing.T) {
		smErr := mock_shards.NewMockShardManager(t)
		smErr.EXPECT().Logger().Return(mlog.With()).Maybe()
		smErr.EXPECT().CheckIfCollectionSchemaVersionMatch(mock.Anything).Return(int32(0), nil)
		smErr.EXPECT().GetCollectionSchemaSnapshot(int64(1)).Return(schema)
		smErr.EXPECT().AssignSegments(mock.Anything).Return(nil, shards.ErrPartitionNotFound)
		impl.shardManager = smErr

		beforeCompanion := counterValue(t, metrics.StreamingNodePKIndexCompanionDeleteKeysTotal.WithLabelValues(nodeID))
		msg := newPartUpsert([]int64{1, 3})
		origPayload := append([]byte(nil), msg.IntoMessageProto().Payload...)

		_, err := runPKWrite(ctx, impl, msg, 30, func(context.Context, message.MutableMessage) (message.MessageID, error) {
			t.Fatal("appendOp must not run on AssignSegments rejection")
			return nil, nil
		})
		require.Error(t, err)
		assert.True(t, status.AsStreamingError(err).IsUnrecoverable())
		assert.Equal(t, uint64(2), message.MustAsMutableUpsertMessageV2(msg).Header().GetDeleteRows())
		assert.Equal(t, origPayload, msg.IntoMessageProto().Payload)
		assert.Equal(t, 0, dedup.InflightLenForTest(target.Decider), "rejectedBeforeAppend must call NotAppended")
		assert.Equal(t, beforeCompanion, counterValue(t, metrics.StreamingNodePKIndexCompanionDeleteKeysTotal.WithLabelValues(nodeID)))
	})

	t.Run("SchemaVersionMismatch after timetick marks NotAppended", func(t *testing.T) {
		smSchema := mock_shards.NewMockShardManager(t)
		smSchema.EXPECT().Logger().Return(mlog.With()).Maybe()
		smSchema.EXPECT().CheckIfCollectionSchemaVersionMatch(mock.Anything).Return(int32(5), shards.ErrCollectionSchemaVersionNotMatch)
		impl.shardManager = smSchema

		msg := newPartUpsert([]int64{1, 4})
		_, err := runPKWrite(ctx, impl, msg, 40, func(context.Context, message.MutableMessage) (message.MessageID, error) {
			t.Fatal("appendOp must not run on schema mismatch")
			return nil, nil
		})
		require.Error(t, err)
		assert.True(t, status.AsStreamingError(err).IsSchemaVersionMismatch())
		assert.Equal(t, 0, dedup.InflightLenForTest(target.Decider))
	})

	t.Run("WAL append failure after dispatch leaves original Upsert V2 untouched and marks NotAppended", func(t *testing.T) {
		smFail := mock_shards.NewMockShardManager(t)
		smFail.EXPECT().Logger().Return(mlog.With()).Maybe()
		mockSuccessfulShardAssign(smFail, 1, schema, 720)
		smFail.EXPECT().RecordDelete(vch, mock.Anything, mock.Anything, mock.Anything).Maybe()
		impl.shardManager = smFail

		beforeCompanion := counterValue(t, metrics.StreamingNodePKIndexCompanionDeleteKeysTotal.WithLabelValues(nodeID))
		msg := newPartUpsert([]int64{1, 5})
		origPayload := append([]byte(nil), msg.IntoMessageProto().Payload...)

		_, err := runPKWrite(ctx, impl, msg, 50, func(_ context.Context, m message.MutableMessage) (message.MessageID, error) {
			assert.Equal(t, message.MessageTypeUpsert, m.MessageType())
			assert.Equal(t, uint64(1), message.MustAsMutableUpsertMessageV2(m).Header().GetDeleteRows())
			return nil, errors.New("wal write timeout")
		})
		require.Error(t, err)
		assert.Equal(t, uint64(2), message.MustAsMutableUpsertMessageV2(msg).Header().GetDeleteRows(), "original Upsert V2 is never mutated")
		assert.Equal(t, origPayload, msg.IntoMessageProto().Payload)
		assert.Equal(t, 0, dedup.InflightLenForTest(target.Decider), "post-dispatch failure must call NotAppended (wal_adaptor fences/invalidates WAL)")
		assert.Equal(t, beforeCompanion, counterValue(t, metrics.StreamingNodePKIndexCompanionDeleteKeysTotal.WithLabelValues(nodeID)))
	})
}

func TestPKIndexWaitRequiredAndClosedMapping(t *testing.T) {
	t.Run("ready channel unblocks Wait", func(t *testing.T) {
		const vch = "p_wait_ready_v0"
		impl, lookup, _ := newPKTestShardInterceptor(t, "", 0)
		ready := make(chan struct{})
		dec := lookup.add(vch, schemapb.DataType_Int64, dedup.Config{Ready: ready})

		msg := newPKTestInsertV2(vch, 1, 10, []int64{1}, nil)
		_, _, err := impl.pkIndex.Acquire(context.Background(), msg)
		var waitReq *redo.WaitRequiredError
		require.ErrorAs(t, err, &waitReq)

		waited := make(chan error, 1)
		go func() { waited <- waitReq.Wait(context.Background()) }()
		select {
		case err := <-waited:
			t.Fatalf("Wait returned before ready closed: %v", err)
		case <-time.After(10 * time.Millisecond):
		}
		close(ready)
		require.NoError(t, <-waited)

		// Closed decider during Acquire maps to retryable INNER (not PChannel-wide OnShutdownError).
		dec.Close()
		_, _, err = impl.pkIndex.Acquire(context.Background(), msg)
		require.Error(t, err)
		se := status.AsStreamingError(err)
		assert.False(t, se.IsOnShutdown())
		assert.False(t, se.IsUnrecoverable())
	})

	t.Run("closing single vchannel during Wait returns nil for redo re-check", func(t *testing.T) {
		const vch = "p_wait_drop_v0"
		impl, lookup, _ := newPKTestShardInterceptor(t, "", 0)
		ready := make(chan struct{})
		dec := lookup.add(vch, schemapb.DataType_Int64, dedup.Config{Ready: ready})

		msg := newPKTestInsertV2(vch, 1, 10, []int64{1}, nil)
		_, _, err := impl.pkIndex.Acquire(context.Background(), msg)
		var waitReq *redo.WaitRequiredError
		require.ErrorAs(t, err, &waitReq)

		waited := make(chan error, 1)
		go func() { waited <- waitReq.Wait(context.Background()) }()
		dec.Close()
		require.NoError(t, <-waited, "single-vchannel close during Wait must return nil so redo re-checks collection existence")
	})
}

type failingProbeEngine struct {
	err        error
	onMultiGet func()
}

func (e failingProbeEngine) MultiGet(context.Context, [][]byte) ([][]byte, error) {
	if e.onMultiGet != nil {
		e.onMultiGet()
	}
	return nil, e.err
}

func (e failingProbeEngine) Write(context.Context, []engine.Mutation) error {
	return nil
}

func TestPKIndexAcquireErrorClassification(t *testing.T) {
	cases := []struct {
		name          string
		probeErr      error
		wantCode      streamingpb.StreamingCode
		unrecoverable bool
	}{
		{
			name:          "ErrCorrupted maps to UnrecoverableError",
			probeErr:      errors.Mark(errors.New("sst block checksum mismatch"), pkindex.ErrCorrupted),
			wantCode:      streamingpb.StreamingCode_STREAMING_CODE_UNRECOVERABLE,
			unrecoverable: true,
		},
		{
			name:          "ErrIO maps to UnrecoverableError",
			probeErr:      pkindex.MarkIO(errors.New("eio"), "read sst"),
			wantCode:      streamingpb.StreamingCode_STREAMING_CODE_UNRECOVERABLE,
			unrecoverable: true,
		},
		{
			name:          "uncategorized internal error maps to UnrecoverableError",
			probeErr:      errors.New("engine returned wrong value count"),
			wantCode:      streamingpb.StreamingCode_STREAMING_CODE_UNRECOVERABLE,
			unrecoverable: true,
		},
		{
			name:          "ErrUnavailable maps to retryable INNER",
			probeErr:      errors.Mark(engine.ErrClosed, pkindex.ErrUnavailable),
			wantCode:      streamingpb.StreamingCode_STREAMING_CODE_INNER,
			unrecoverable: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			const vch = "p_err_class_v0"
			impl, lookup, _ := newPKTestShardInterceptor(t, "", 0)
			dec := dedup.New(vch, failingProbeEngine{err: tc.probeErr}, dedup.Config{})
			t.Cleanup(dec.Close)
			lookup.mu.Lock()
			lookup.targets[vch] = interceptors.PKIndexTarget{Decider: dec, PKDataType: schemapb.DataType_Int64}
			lookup.mu.Unlock()

			msg := newPKTestInsertV2(vch, 1, 10, []int64{1}, nil)
			_, _, err := impl.pkIndex.Acquire(context.Background(), msg)
			require.Error(t, err)
			se := status.AsStreamingError(err)
			require.NotNil(t, se)
			assert.Equal(t, tc.wantCode, se.Code)
			assert.Equal(t, tc.unrecoverable, se.IsUnrecoverable())
			assert.False(t, se.IsOnShutdown())
			lookup.mu.RLock()
			reported := append([]string(nil), lookup.reportedCorrupted...)
			lookup.mu.RUnlock()
			if errors.Is(tc.probeErr, pkindex.ErrCorrupted) {
				assert.Equal(t, []string{vch}, reported)
			} else {
				assert.Empty(t, reported)
			}
		})
	}

	t.Run("canceled context during Decide maps to OnShutdownError", func(t *testing.T) {
		const vch = "p_err_class_cancel_v0"
		impl, lookup, _ := newPKTestShardInterceptor(t, "", 0)
		ctx, cancel := context.WithCancel(context.Background())
		var multiGetCalled atomic.Bool
		dec := dedup.New(vch, failingProbeEngine{
			err: errors.New("probe interrupted by cancellation"),
			onMultiGet: func() {
				multiGetCalled.Store(true)
				cancel()
			},
		}, dedup.Config{})
		t.Cleanup(dec.Close)
		lookup.mu.Lock()
		lookup.targets[vch] = interceptors.PKIndexTarget{Decider: dec, PKDataType: schemapb.DataType_Int64}
		lookup.mu.Unlock()

		msg := newPKTestInsertV2(vch, 1, 10, []int64{1}, nil)
		_, _, err := impl.pkIndex.Acquire(ctx, msg)
		require.Error(t, err)
		assert.True(t, multiGetCalled.Load(), "Decide/MultiGet must run before ctx cancellation is observed")
		assert.True(t, status.AsStreamingError(err).IsOnShutdown())
		assert.False(t, status.IsCanceled(err), "must not wrap context.Canceled so local ResumableProducer resumes on new WAL")
	})
}

type errPKIndexLookup struct {
	err error
}

func (l errPKIndexLookup) Lookup(string) (interceptors.PKIndexTarget, bool, error) {
	return interceptors.PKIndexTarget{}, false, l.err
}

type openingPKIndexLookup struct {
	*testPKIndexLookup
	pending []struct {
		vchannel string
		indexID  int64
		tt       uint64
	}
	dropped []struct {
		vchannel string
		indexIDs []int64
		tt       uint64
	}
	barriers []struct {
		vchannel string
		tt       uint64
	}
}

func (l *openingPKIndexLookup) OnCreateIndexPending(vchannel string, indexID int64, tt uint64) {
	l.pending = append(l.pending, struct {
		vchannel string
		indexID  int64
		tt       uint64
	}{vchannel: vchannel, indexID: indexID, tt: tt})
}

func (l *openingPKIndexLookup) OnBackfillPrepared(string, int64, uint64) {}

func (l *openingPKIndexLookup) OnDropIndexAppended(vchannel string, indexIDs []int64, tt uint64) {
	l.dropped = append(l.dropped, struct {
		vchannel string
		indexIDs []int64
		tt       uint64
	}{vchannel: vchannel, indexIDs: indexIDs, tt: tt})
}

func (l *openingPKIndexLookup) OnObserveBarrier(vchannel string, tt uint64) {
	l.barriers = append(l.barriers, struct {
		vchannel string
		tt       uint64
	}{vchannel: vchannel, tt: tt})
}

type fakePendingWaitErr struct {
	waitCalled bool
	waitErr    error
}

func (e *fakePendingWaitErr) Error() string { return "pending enable" }
func (e *fakePendingWaitErr) Wait(context.Context) error {
	e.waitCalled = true
	return e.waitErr
}

func TestPKIndexLookupErrorMapsToStreamingStatus(t *testing.T) {
	const vch = "ch1_1v0"
	adapter := newPKIndexAdapter(&interceptors.InterceptorBuildParam{
		PKIndexLookup: errPKIndexLookup{err: errors.Mark(errors.New("closed"), pkindex.ErrUnavailable)},
	})
	_, _, err := adapter.Acquire(context.Background(), newPKTestInsertV2(vch, 1, 10, []int64{1}, nil))
	require.Error(t, err)
	se := status.AsStreamingError(err)
	require.NotNil(t, se)
	assert.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_INNER, se.Code)
}

func TestPKIndexAcquireConvertsPendingWaitToWaitRequiredError(t *testing.T) {
	const vch = "ch1_1v0"
	waitErr := &fakePendingWaitErr{}
	adapter := newPKIndexAdapter(&interceptors.InterceptorBuildParam{
		PKIndexLookup: errPKIndexLookup{err: waitErr},
	})
	_, _, err := adapter.Acquire(context.Background(), newPKTestInsertV2(vch, 1, 10, []int64{1}, nil))
	var reqWait *redo.WaitRequiredError
	require.ErrorAs(t, err, &reqWait)
	require.NoError(t, reqWait.Wait(context.Background()))
	assert.True(t, waitErr.waitCalled)

	// Closed engine during wait returns nil so redo re-enters safely.
	waitErrClosed := &fakePendingWaitErr{waitErr: engine.ErrClosed}
	adapter2 := newPKIndexAdapter(&interceptors.InterceptorBuildParam{
		PKIndexLookup: errPKIndexLookup{err: waitErrClosed},
	})
	_, _, err = adapter2.Acquire(context.Background(), newPKTestInsertV2(vch, 1, 10, []int64{1}, nil))
	require.ErrorAs(t, err, &reqWait)
	require.NoError(t, reqWait.Wait(context.Background()))
	assert.True(t, waitErrClosed.waitCalled)
}

func TestShardCreateIndexAndDropIndexNotifyPKIndex(t *testing.T) {
	const (
		vch     = "ch1_1v0"
		colID   = int64(1)
		indexID = int64(42)
	)
	lookup := &openingPKIndexLookup{
		testPKIndexLookup: newTestPKIndexLookup(),
	}
	t.Cleanup(lookup.closeAll)

	sm := mock_shards.NewMockShardManager(t)
	param := &interceptors.InterceptorBuildParam{
		ShardManager:  sm,
		PKIndexLookup: lookup,
	}
	impl := NewInterceptorBuilder().Build(param).(*shardInterceptor)

	newCreateIdx := func() message.MutableMessage {
		return message.NewCreateIndexMessageBuilderV2().
			WithVChannel(vch).
			WithHeader(&message.CreateIndexMessageHeader{
				CollectionId: colID,
				FieldId:      100,
				IndexId:      indexID,
				IndexType:    common.KVIndexType,
			}).
			WithBody(&message.CreateIndexMessageBody{}).
			MustBuildMutable()
	}

	// Failed append does not mark pending.
	_, err := impl.DoAppend(context.Background(), newCreateIdx(), func(context.Context, message.MutableMessage) (message.MessageID, error) {
		return nil, errors.New("append failed")
	})
	require.Error(t, err)
	assert.Empty(t, lookup.pending)

	// Successful native append marks pending with indexID and timetick.
	_, err = impl.DoAppend(context.Background(), newCreateIdx(), func(_ context.Context, m message.MutableMessage) (message.MessageID, error) {
		m.WithTimeTick(60)
		return walimplstest.NewTestMessageID(1), nil
	})
	require.NoError(t, err)
	require.Len(t, lookup.pending, 1)
	assert.Equal(t, vch, lookup.pending[0].vchannel)
	assert.Equal(t, indexID, lookup.pending[0].indexID)
	assert.Equal(t, uint64(60), lookup.pending[0].tt)

	// Replicated CreateIndex also marks pending (protects SwitchOver before observe).
	repCreate := newCreateIdx().WithReplicateHeader(&message.ReplicateHeader{
		ClusterID:              "src",
		VChannel:               vch,
		TimeTick:               65,
		MessageID:              walimplstest.NewTestMessageID(1),
		LastConfirmedMessageID: walimplstest.NewTestMessageID(1),
	})
	_, err = impl.DoAppend(context.Background(), repCreate, func(_ context.Context, m message.MutableMessage) (message.MessageID, error) {
		m.WithTimeTick(66)
		return walimplstest.NewTestMessageID(2), nil
	})
	require.NoError(t, err)
	require.Len(t, lookup.pending, 2)
	assert.Equal(t, uint64(66), lookup.pending[1].tt)

	// DropIndex notifies OnDropIndexAppended with timetick after append succeeds.
	dropMsg := message.NewDropIndexMessageBuilderV2().
		WithVChannel(vch).
		WithHeader(&message.DropIndexMessageHeader{
			CollectionId: colID,
			IndexIds:     []int64{indexID},
			IndexType:    common.KVIndexType,
		}).
		WithBody(&message.DropIndexMessageBody{}).
		MustBuildMutable()
	_, err = impl.DoAppend(context.Background(), dropMsg, func(_ context.Context, m message.MutableMessage) (message.MessageID, error) {
		m.WithTimeTick(70)
		return walimplstest.NewTestMessageID(3), nil
	})
	require.NoError(t, err)
	require.Len(t, lookup.dropped, 1)
	assert.Equal(t, []int64{indexID}, lookup.dropped[0].indexIDs)
	assert.Equal(t, uint64(70), lookup.dropped[0].tt)

	// TruncateCollection notifies OnObserveBarrier only after append succeeds.
	sm.EXPECT().FlushAndFenceSegmentAllocUntil(colID, mock.Anything).Return([]int64{100}, nil).Twice()
	newTruncate := func(tt uint64) message.MutableMessage {
		return message.NewTruncateCollectionMessageBuilderV2().
			WithVChannel(vch).
			WithHeader(&message.TruncateCollectionMessageHeader{CollectionId: colID}).
			WithBody(&message.TruncateCollectionMessageBody{}).
			MustBuildMutable().
			WithTimeTick(tt)
	}
	_, err = impl.DoAppend(context.Background(), newTruncate(75), func(context.Context, message.MutableMessage) (message.MessageID, error) {
		return nil, errors.New("truncate append failed")
	})
	require.Error(t, err)
	assert.Empty(t, lookup.barriers)

	_, err = impl.DoAppend(context.Background(), newTruncate(80), func(_ context.Context, m message.MutableMessage) (message.MessageID, error) {
		return walimplstest.NewTestMessageID(4), nil
	})
	require.NoError(t, err)
	require.Len(t, lookup.barriers, 1)
	assert.Equal(t, vch, lookup.barriers[0].vchannel)
	assert.Equal(t, uint64(80), lookup.barriers[0].tt)
}

func newPKTestDeleteV1(vchannel string, colID, partID int64, pks []int64) message.MutableMessage {
	ts := make([]uint64, len(pks))
	for i := range pks {
		ts[i] = uint64(i + 1)
	}
	return message.NewDeleteMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&message.DeleteMessageHeader{CollectionId: colID, Rows: uint64(len(pks))}).
		WithBody(&msgpb.DeleteRequest{
			CollectionID: colID,
			PartitionID:  partID,
			PrimaryKeys:  &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: pks}}},
			Timestamps:   ts,
			NumRows:      int64(len(pks)),
		}).
		MustBuildMutable()
}

func TestPKIndexDeleteFilteringAndRejections(t *testing.T) {
	const vch = "ch_del_1v0"
	impl, lookup, sm := newPKTestShardInterceptor(t, vch, schemapb.DataType_Int64)
	schema := pkTestSchema(schemapb.DataType_Int64)
	target, _, err := lookup.Lookup(vch)
	require.NoError(t, err)
	ctx := context.Background()
	nodeID := paramtable.GetStringNodeID()

	// Seed pk=1 in P10 (observed in engine), pk=2 in P20 (in-flight).
	mockSuccessfulShardAssign(sm, 1, schema, 700)
	_, err = runPKWrite(ctx, impl, newPKTestInsertV2(vch, 1, 10, []int64{1}, nil), 10, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		return walimplstest.NewTestMessageID(1), nil
	})
	require.NoError(t, err)
	require.NoError(t, dedup.ObservePartitionForTest(ctx, target.Decider, 10, 700, 10, []dedup.PK{dedup.Int64PK(1)}, nil))

	_, err = runPKWrite(ctx, impl, newPKTestInsertV2(vch, 1, 20, []int64{2}, nil), 11, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		return walimplstest.NewTestMessageID(2), nil
	})
	require.NoError(t, err)

	t.Run("SerializedExprPlan rejected even for AllPartitionsID", func(t *testing.T) {
		exprMsg := message.NewDeleteMessageBuilderV1().
			WithVChannel(vch).
			WithHeader(&message.DeleteMessageHeader{CollectionId: 1, Rows: 1}).
			WithBody(&msgpb.DeleteRequest{
				CollectionID:       1,
				PartitionID:        common.AllPartitionsID,
				SerializedExprPlan: []byte("expr"),
			}).
			MustBuildMutable()
		_, _, err := impl.pkIndex.Acquire(ctx, exprMsg)
		require.Error(t, err)
		assert.True(t, status.AsStreamingError(err).IsUnrecoverable())
	})

	t.Run("AllPartitionsID transactional delete is rejected", func(t *testing.T) {
		txnAll := newPKTestDeleteV1(vch, 1, common.AllPartitionsID, []int64{1}).WithTxnContext(message.TxnContext{TxnID: 1})
		_, _, err := impl.pkIndex.Acquire(ctx, txnAll)
		require.Error(t, err)
		assert.True(t, status.AsStreamingError(err).IsUnrecoverable())
	})

	t.Run("single-partition transactional delete is rejected", func(t *testing.T) {
		txnSingle := newPKTestDeleteV1(vch, 1, 10, []int64{1}).WithTxnContext(message.TxnContext{TxnID: 2})
		_, _, err := impl.pkIndex.Acquire(ctx, txnSingle)
		require.Error(t, err)
		assert.True(t, status.AsStreamingError(err).IsUnrecoverable())
	})

	t.Run("dropped collection checked before 0-match IgnoreOperation", func(t *testing.T) {
		smDrop := mock_shards.NewMockShardManager(t)
		smDrop.EXPECT().CheckIfCollectionExists(int64(1)).Return(shards.ErrCollectionNotFound)
		impl.shardManager = smDrop
		before := counterValue(t, metrics.StreamingNodePKIndexDeleteFilteredKeysTotal.WithLabelValues(nodeID))
		_, err := runPKWrite(ctx, impl, newPKTestDeleteV1(vch, 1, 10, []int64{999}), 15, func(context.Context, message.MutableMessage) (message.MessageID, error) {
			t.Fatal("appendOp must not run")
			return nil, nil
		})
		require.Error(t, err)
		assert.True(t, status.AsStreamingError(err).IsUnrecoverable())
		assert.False(t, status.AsStreamingError(err).IsIgnoredOperation())
		assert.Equal(t, before, counterValue(t, metrics.StreamingNodePKIndexDeleteFilteredKeysTotal.WithLabelValues(nodeID)))
	})

	t.Run("0-match single-partition delete returns IgnoreOperation without RecordDelete and increments metric", func(t *testing.T) {
		smOK := mock_shards.NewMockShardManager(t)
		smOK.EXPECT().CheckIfCollectionExists(int64(1)).Return(nil)
		impl.shardManager = smOK
		before := counterValue(t, metrics.StreamingNodePKIndexDeleteFilteredKeysTotal.WithLabelValues(nodeID))
		_, err := runPKWrite(ctx, impl, newPKTestDeleteV1(vch, 1, 10, []int64{2, 999}), 16, func(context.Context, message.MutableMessage) (message.MessageID, error) {
			t.Fatal("appendOp must not run on 0-match delete")
			return nil, nil
		})
		require.Error(t, err)
		assert.True(t, status.AsStreamingError(err).IsIgnoredOperation())
		assert.Equal(t, before+2, counterValue(t, metrics.StreamingNodePKIndexDeleteFilteredKeysTotal.WithLabelValues(nodeID)))
	})

	t.Run("partial-match with intra-batch dups filters body and commits subset", func(t *testing.T) {
		smOK := mock_shards.NewMockShardManager(t)
		smOK.EXPECT().CheckIfCollectionExists(int64(1)).Return(nil)
		smOK.EXPECT().RecordDelete(vch, uint64(20), uint64(1), mock.Anything).Once()
		impl.shardManager = smOK
		before := counterValue(t, metrics.StreamingNodePKIndexDeleteFilteredKeysTotal.WithLabelValues(nodeID))

		orig := newPKTestDeleteV1(vch, 1, 10, []int64{1, 2, 1, 999})
		var appendedMsg message.MutableMessage
		_, err := runPKWrite(ctx, impl, orig, 20, func(_ context.Context, m message.MutableMessage) (message.MessageID, error) {
			appendedMsg = m
			return walimplstest.NewTestMessageID(20), nil
		})
		require.NoError(t, err)
		require.NotNil(t, appendedMsg)
		require.NotSame(t, orig, appendedMsg)
		fBody, err := message.MustAsMutableDeleteMessageV1(appendedMsg).Body(ctx)
		require.NoError(t, err)
		assert.Equal(t, []int64{1}, fBody.GetPrimaryKeys().GetIntId().GetData())
		assert.Equal(t, int64(1), fBody.GetNumRows())
		assert.Equal(t, uint64(1), message.MustAsMutableDeleteMessageV1(appendedMsg).Header().GetRows())
		assert.Equal(t, before+3, counterValue(t, metrics.StreamingNodePKIndexDeleteFilteredKeysTotal.WithLabelValues(nodeID)))
		// pk=2 (in-flight from tt=11) + pk=1 (committed KindDelete at tt=20) remain; unmatched pk=999 dropped.
		assert.Equal(t, 2, dedup.InflightLenForTest(target.Decider))
	})

	t.Run("full-match without dups passes zero-copy and downstream failure does not bump metric", func(t *testing.T) {
		smOK := mock_shards.NewMockShardManager(t)
		smOK.EXPECT().CheckIfCollectionExists(int64(1)).Return(nil)
		smOK.EXPECT().RecordDelete(vch, uint64(25), uint64(1), mock.Anything).Once()
		impl.shardManager = smOK
		before := counterValue(t, metrics.StreamingNodePKIndexDeleteFilteredKeysTotal.WithLabelValues(nodeID))

		orig := newPKTestDeleteV1(vch, 1, 20, []int64{2})
		var appendedMsg message.MutableMessage
		_, err := runPKWrite(ctx, impl, orig, 25, func(_ context.Context, m message.MutableMessage) (message.MessageID, error) {
			appendedMsg = m
			return nil, errors.New("physical wal error")
		})
		require.Error(t, err)
		assert.Same(t, orig, appendedMsg, "full-match without dups must pass original msg zero-copy")
		assert.Equal(t, before, counterValue(t, metrics.StreamingNodePKIndexDeleteFilteredKeysTotal.WithLabelValues(nodeID)))
	})
}

func newPKTestVarCharDeleteV1(vchannel string, colID, partID int64, pks []string) message.MutableMessage {
	ts := make([]uint64, len(pks))
	for i := range pks {
		ts[i] = uint64(i + 1)
	}
	return message.NewDeleteMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&message.DeleteMessageHeader{CollectionId: colID, Rows: uint64(len(pks))}).
		WithBody(&msgpb.DeleteRequest{
			CollectionID: colID,
			PartitionID:  partID,
			PrimaryKeys:  &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: pks}}},
			Timestamps:   ts,
			NumRows:      int64(len(pks)),
		}).
		MustBuildMutable()
}

func TestPKIndexAllPartitionsDeleteFiltering(t *testing.T) {
	const vch = "ch_allpart_del_1v0"
	impl, lookup, sm := newPKTestShardInterceptor(t, vch, schemapb.DataType_Int64)
	schema := pkTestSchema(schemapb.DataType_Int64)
	target, _, err := lookup.Lookup(vch)
	require.NoError(t, err)
	ctx := context.Background()
	nodeID := paramtable.GetStringNodeID()

	// Seed pk=1 in P10 (engine), pk=2 in P20 (engine), pk=3 in P30 (in-flight).
	mockSuccessfulShardAssign(sm, 1, schema, 800)
	_, err = runPKWrite(ctx, impl, newPKTestInsertV2(vch, 1, 10, []int64{1}, nil), 10, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		return walimplstest.NewTestMessageID(1), nil
	})
	require.NoError(t, err)
	require.NoError(t, dedup.ObservePartitionForTest(ctx, target.Decider, 10, 800, 10, []dedup.PK{dedup.Int64PK(1)}, nil))

	_, err = runPKWrite(ctx, impl, newPKTestInsertV2(vch, 1, 20, []int64{2}, nil), 11, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		return walimplstest.NewTestMessageID(2), nil
	})
	require.NoError(t, err)
	require.NoError(t, dedup.ObservePartitionForTest(ctx, target.Decider, 11, 801, 20, []dedup.PK{dedup.Int64PK(2)}, nil))

	_, err = runPKWrite(ctx, impl, newPKTestInsertV2(vch, 1, 30, []int64{3}, nil), 12, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		return walimplstest.NewTestMessageID(3), nil
	})
	require.NoError(t, err)

	t.Run("dropped collection checked before 0-match AllPartitions IgnoreOperation", func(t *testing.T) {
		smDrop := mock_shards.NewMockShardManager(t)
		smDrop.EXPECT().CheckIfCollectionExists(int64(1)).Return(shards.ErrCollectionNotFound)
		impl.shardManager = smDrop
		before := counterValue(t, metrics.StreamingNodePKIndexDeleteFilteredKeysTotal.WithLabelValues(nodeID))
		_, err := runPKWrite(ctx, impl, newPKTestDeleteV1(vch, 1, common.AllPartitionsID, []int64{999}), 15, func(context.Context, message.MutableMessage) (message.MessageID, error) {
			t.Fatal("appendOp must not run")
			return nil, nil
		})
		require.Error(t, err)
		assert.True(t, status.AsStreamingError(err).IsUnrecoverable())
		assert.False(t, status.AsStreamingError(err).IsIgnoredOperation())
		assert.Equal(t, before, counterValue(t, metrics.StreamingNodePKIndexDeleteFilteredKeysTotal.WithLabelValues(nodeID)))
	})

	t.Run("all-absent AllPartitions delete skips append with IgnoreOperation and releases lock immediately", func(t *testing.T) {
		smOK := mock_shards.NewMockShardManager(t)
		smOK.EXPECT().CheckIfCollectionExists(int64(1)).Return(nil)
		impl.shardManager = smOK
		before := counterValue(t, metrics.StreamingNodePKIndexDeleteFilteredKeysTotal.WithLabelValues(nodeID))
		_, err := runPKWrite(ctx, impl, newPKTestDeleteV1(vch, 1, common.AllPartitionsID, []int64{888, 999}), 16, func(context.Context, message.MutableMessage) (message.MessageID, error) {
			t.Fatal("appendOp must not run on 0-match AllPartitions delete")
			return nil, nil
		})
		require.Error(t, err)
		assert.True(t, status.AsStreamingError(err).IsIgnoredOperation())
		assert.Equal(t, before+2, counterValue(t, metrics.StreamingNodePKIndexDeleteFilteredKeysTotal.WithLabelValues(nodeID)))
		assert.Equal(t, 1, dedup.InflightLenForTest(target.Decider), "only in-flight pk=3 remains")
	})

	t.Run("partial-present AllPartitions delete across partitions prunes absent keys and dups", func(t *testing.T) {
		smOK := mock_shards.NewMockShardManager(t)
		smOK.EXPECT().CheckIfCollectionExists(int64(1)).Return(nil)
		smOK.EXPECT().RecordDelete(vch, uint64(20), uint64(2), mock.Anything).Once()
		impl.shardManager = smOK
		before := counterValue(t, metrics.StreamingNodePKIndexDeleteFilteredKeysTotal.WithLabelValues(nodeID))

		// pk=1 (P10 engine), pk=999 (absent), pk=3 (P30 in-flight), pk=1 (dup), pk=888 (absent).
		orig := newPKTestDeleteV1(vch, 1, common.AllPartitionsID, []int64{1, 999, 3, 1, 888})
		var appendedMsg message.MutableMessage
		_, err := runPKWrite(ctx, impl, orig, 20, func(_ context.Context, m message.MutableMessage) (message.MessageID, error) {
			appendedMsg = m
			return walimplstest.NewTestMessageID(20), nil
		})
		require.NoError(t, err)
		require.NotNil(t, appendedMsg)
		require.NotSame(t, orig, appendedMsg)
		assert.Equal(t, uint64(5), message.MustAsMutableDeleteMessageV1(orig).Header().GetRows(), "original msg untouched")
		fBody, err := message.MustAsMutableDeleteMessageV1(appendedMsg).Body(ctx)
		require.NoError(t, err)
		assert.Equal(t, common.AllPartitionsID, fBody.GetPartitionID())
		assert.Equal(t, []int64{1, 3}, fBody.GetPrimaryKeys().GetIntId().GetData())
		assert.Equal(t, int64(2), fBody.GetNumRows())
		assert.Equal(t, uint64(2), message.MustAsMutableDeleteMessageV1(appendedMsg).Header().GetRows())
		assert.Equal(t, before+3, counterValue(t, metrics.StreamingNodePKIndexDeleteFilteredKeysTotal.WithLabelValues(nodeID)))
		// Inflight holds pk=3@12 (Put) + pk=1@20 (Delete) + pk=3@20 (Delete) = 3; absent 999, 888 dropped.
		assert.Equal(t, 3, dedup.InflightLenForTest(target.Decider))
	})

	t.Run("immediate Insert after AllPartitions delete succeeds without observe for both engine and inflight keys", func(t *testing.T) {
		smIns := mock_shards.NewMockShardManager(t)
		smIns.EXPECT().Logger().Return(mlog.With()).Maybe()
		mockSuccessfulShardAssign(smIns, 1, schema, 802)
		impl.shardManager = smIns

		// Neither pk=1 (was in engine) nor pk=3 (was in inflightSet) has been observed after the Delete@20.
		// Immediate Insert for [1, 3] must see KindDelete in inflightSet and succeed without ErrDuplicatePrimaryKey.
		_, err := runPKWrite(ctx, impl, newPKTestInsertV2(vch, 1, 10, []int64{1, 3}, nil), 21, func(context.Context, message.MutableMessage) (message.MessageID, error) {
			return walimplstest.NewTestMessageID(21), nil
		})
		require.NoError(t, err)

		// Another Insert of pk=1 immediately afterward must now reject as duplicate.
		_, err = runPKWrite(ctx, impl, newPKTestInsertV2(vch, 1, 10, []int64{1}, nil), 22, func(context.Context, message.MutableMessage) (message.MessageID, error) {
			t.Fatal("appendOp must not run on duplicate insert")
			return nil, nil
		})
		require.Error(t, err)
		assert.True(t, status.AsStreamingError(err).IsPrimaryKeyDuplicate())
	})
	t.Run("all-present AllPartitions delete without dups passes zero-copy", func(t *testing.T) {
		smOK := mock_shards.NewMockShardManager(t)
		smOK.EXPECT().CheckIfCollectionExists(int64(1)).Return(nil)
		smOK.EXPECT().RecordDelete(vch, uint64(25), uint64(1), mock.Anything).Once()
		impl.shardManager = smOK
		before := counterValue(t, metrics.StreamingNodePKIndexDeleteFilteredKeysTotal.WithLabelValues(nodeID))

		orig := newPKTestDeleteV1(vch, 1, common.AllPartitionsID, []int64{2})
		var appendedMsg message.MutableMessage
		_, err := runPKWrite(ctx, impl, orig, 25, func(_ context.Context, m message.MutableMessage) (message.MessageID, error) {
			appendedMsg = m
			return walimplstest.NewTestMessageID(25), nil
		})
		require.NoError(t, err)
		assert.Same(t, orig, appendedMsg, "full-match without dups must pass original msg zero-copy")
		assert.Equal(t, before, counterValue(t, metrics.StreamingNodePKIndexDeleteFilteredKeysTotal.WithLabelValues(nodeID)))
	})

	t.Run("replicated AllPartitions delete bypasses PKIndexGuard even if index is unready", func(t *testing.T) {
		const vchRep = "ch_allpart_rep_v0"
		ready := make(chan struct{})
		lookup.add(vchRep, schemapb.DataType_Int64, dedup.Config{Ready: ready})
		repDel := newPKTestDeleteV1(vchRep, 1, common.AllPartitionsID, []int64{999}).WithReplicateHeader(&message.ReplicateHeader{
			ClusterID: "src", MessageID: walimplstest.NewTestMessageID(1), LastConfirmedMessageID: walimplstest.NewTestMessageID(1), VChannel: vchRep,
		})
		_, rel, err := impl.pkIndex.Acquire(ctx, repDel)
		require.NoError(t, err)
		rel(nil)
	})

	t.Run("unready index returns WaitRequiredError for AllPartitions delete", func(t *testing.T) {
		const vchWait = "ch_allpart_wait_v0"
		ready := make(chan struct{})
		lookup.add(vchWait, schemapb.DataType_Int64, dedup.Config{Ready: ready})
		delMsg := newPKTestDeleteV1(vchWait, 1, common.AllPartitionsID, []int64{1})
		_, _, err := impl.pkIndex.Acquire(ctx, delMsg)
		var waitReq *redo.WaitRequiredError
		require.ErrorAs(t, err, &waitReq)
		close(ready)
		require.NoError(t, waitReq.Wait(ctx))
	})

	t.Run("varchar AllPartitions delete skip and partial filter", func(t *testing.T) {
		const vchStr = "ch_allpart_str_v0"
		strDec := lookup.add(vchStr, schemapb.DataType_VarChar, dedup.Config{})
		strSchema := pkTestSchema(schemapb.DataType_VarChar)

		smStr := mock_shards.NewMockShardManager(t)
		smStr.EXPECT().Logger().Return(mlog.With()).Maybe()
		mockSuccessfulShardAssign(smStr, 2, strSchema, 900)
		smStr.EXPECT().CheckIfCollectionExists(int64(2)).Return(nil).Times(2)
		smStr.EXPECT().RecordDelete(vchStr, uint64(31), uint64(1), mock.Anything).Once()
		impl.shardManager = smStr

		_, err := runPKWrite(ctx, impl, newPKTestVarCharInsertV2(vchStr, 2, 10, []string{"k1"}), 30, func(context.Context, message.MutableMessage) (message.MessageID, error) {
			return walimplstest.NewTestMessageID(30), nil
		})
		require.NoError(t, err)
		require.NoError(t, dedup.ObservePartitionForTest(ctx, strDec, 30, 900, 10, []dedup.PK{dedup.VarCharPK("k1")}, nil))

		// 0-match VarChar AllPartitions delete -> IgnoreOperation.
		_, err = runPKWrite(ctx, impl, newPKTestVarCharDeleteV1(vchStr, 2, common.AllPartitionsID, []string{"missing"}), 31, func(context.Context, message.MutableMessage) (message.MessageID, error) {
			t.Fatal("appendOp must not run on 0-match varchar delete")
			return nil, nil
		})
		require.Error(t, err)
		assert.True(t, status.AsStreamingError(err).IsIgnoredOperation())

		// Partial-match VarChar AllPartitions delete -> keeps ["k1"].
		var filteredMsg message.MutableMessage
		_, err = runPKWrite(ctx, impl, newPKTestVarCharDeleteV1(vchStr, 2, common.AllPartitionsID, []string{"missing", "k1"}), 31, func(_ context.Context, m message.MutableMessage) (message.MessageID, error) {
			filteredMsg = m
			return walimplstest.NewTestMessageID(31), nil
		})
		require.NoError(t, err)
		fBody, err := message.MustAsMutableDeleteMessageV1(filteredMsg).Body(ctx)
		require.NoError(t, err)
		assert.Equal(t, []string{"k1"}, fBody.GetPrimaryKeys().GetStrId().GetData())
	})
}

func TestPKIndexConcurrentInsertAndAllPartitionsDeleteRace(t *testing.T) {
	const vch = "ch_race_allpart_v0"
	schema := pkTestSchema(schemapb.DataType_Int64)
	impl, lookup, sm := newPKTestShardInterceptor(t, vch, schemapb.DataType_Int64)
	target, _, err := lookup.Lookup(vch)
	require.NoError(t, err)

	mockSuccessfulShardAssign(sm, 1, schema, 1000)
	sm.EXPECT().CheckIfCollectionExists(int64(1)).Return(nil).Maybe()
	sm.EXPECT().RecordDelete(vch, mock.Anything, mock.Anything, mock.Anything).Maybe()

	ctx := context.Background()
	var tt atomic.Uint64
	var persistedDeletes atomic.Int64
	var wg sync.WaitGroup
	const workers = 8
	const rounds = 40

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for r := 0; r < rounds; r++ {
				// Choose key and operation independently so inserts and AllPartitions
				// deletes concurrently contend on the same PKs {0, 1, 2, 3}.
				pk := int64(r % 4)
				if id%2 == 0 {
					msg := newPKTestInsertV2(vch, 1, 10, []int64{pk}, []int64{int64(r)})
					curTT := tt.Inc()
					_, err := runPKWrite(ctx, impl, msg, curTT, func(context.Context, message.MutableMessage) (message.MessageID, error) {
						return walimplstest.NewTestMessageID(int64(curTT)), nil
					})
					if err != nil {
						assert.True(t, status.AsStreamingError(err).IsPrimaryKeyDuplicate(), "unexpected insert error: %v", err)
					}
				} else {
					msg := newPKTestDeleteV1(vch, 1, common.AllPartitionsID, []int64{pk, pk + 100})
					curTT := tt.Inc()
					_, err := runPKWrite(ctx, impl, msg, curTT, func(_ context.Context, m message.MutableMessage) (message.MessageID, error) {
						persistedDeletes.Add(1)
						body, bErr := message.MustAsMutableDeleteMessageV1(m).Body(ctx)
						if assert.NoError(t, bErr) {
							// pk+100 is never inserted so it must always be pruned when delete is persisted.
							assert.Equal(t, []int64{pk}, body.GetPrimaryKeys().GetIntId().GetData())
						}
						return walimplstest.NewTestMessageID(int64(curTT)), nil
					})
					if err != nil {
						assert.True(t, status.AsStreamingError(err).IsIgnoredOperation(), "unexpected delete error: %v", err)
					}
				}
			}
		}(w)
	}
	wg.Wait()
	assert.Positive(t, persistedDeletes.Load(), "concurrent inserts and AllPartitions deletes must contend on overlapping PKs")

	// Observe past max TT to drain all committed in-flight entries and verify zero leaks.
	finalTT := tt.Load() + 1
	require.NoError(t, dedup.ObservePartitionForTest(ctx, target.Decider, finalTT, 0, 0, nil, []dedup.PK{
		dedup.Int64PK(0), dedup.Int64PK(1), dedup.Int64PK(2), dedup.Int64PK(3),
	}))
	assert.Equal(t, 0, dedup.InflightLenForTest(target.Decider))
}

type recordingBackfillDDLHandler struct {
	*testPKIndexLookup
	mu            sync.Mutex
	preparedCalls []struct {
		vch     string
		indexID int64
		tt      uint64
	}
	pendingCalls []struct {
		vch     string
		indexID int64
		tt      uint64
	}
}

func (h *recordingBackfillDDLHandler) OnCreateIndexPending(vchannel string, indexID int64, tt uint64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.pendingCalls = append(h.pendingCalls, struct {
		vch     string
		indexID int64
		tt      uint64
	}{vchannel, indexID, tt})
}

func (h *recordingBackfillDDLHandler) OnBackfillPrepared(vchannel string, indexID int64, tt uint64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.preparedCalls = append(h.preparedCalls, struct {
		vch     string
		indexID int64
		tt      uint64
	}{vchannel, indexID, tt})
}

func (h *recordingBackfillDDLHandler) OnDropIndexAppended(string, []int64, uint64) {}

func TestBackfillingWriteGuard(t *testing.T) {
	const vch = "p_bf_guard_v0"
	impl, lookup, sm := newPKTestShardInterceptor(t, "", schemapb.DataType_Int64)
	lookup.mu.Lock()
	lookup.targets[vch] = interceptors.PKIndexTarget{Backfilling: true}
	lookup.mu.Unlock()
	ctx := context.Background()

	t.Run("ordinary Insert V2 passes through without probing", func(t *testing.T) {
		msg := newPKTestInsertV2(vch, 1, 10, []int64{1, 2}, nil)
		_, release, err := impl.pkIndex.Acquire(ctx, msg)
		require.NoError(t, err)
		require.NotNil(t, release)
		release(nil)
	})

	t.Run("ordinary Upsert V2 passes through without probing", func(t *testing.T) {
		msg := newPKTestUpsertV2(vch, 1, 10, []int64{1}, nil, nil)
		_, release, err := impl.pkIndex.Acquire(ctx, msg)
		require.NoError(t, err)
		release(nil)
	})

	t.Run("PK-list Delete passes through without probing", func(t *testing.T) {
		msg := newPKTestDeleteV1(vch, 1, 10, []int64{1, 2})
		_, release, err := impl.pkIndex.Acquire(ctx, msg)
		require.NoError(t, err)
		release(nil)
	})

	t.Run("SerializedExprPlan Delete rejected with UnrecoverableError", func(t *testing.T) {
		msg := message.NewDeleteMessageBuilderV1().
			WithVChannel(vch).
			WithHeader(&message.DeleteMessageHeader{CollectionId: 1}).
			WithBody(&msgpb.DeleteRequest{
				CollectionID:       1,
				PartitionID:        common.AllPartitionsID,
				SerializedExprPlan: []byte("expr"),
			}).
			MustBuildMutable()
		_, _, err := impl.pkIndex.Acquire(ctx, msg)
		require.Error(t, err)
		assert.True(t, status.AsStreamingError(err).IsUnrecoverable())
	})

	t.Run("transactional Insert, Upsert, and Delete rejected with UnrecoverableError", func(t *testing.T) {
		txn := message.TxnContext{TxnID: 9}
		for _, msg := range []message.MutableMessage{
			newPKTestInsertV2(vch, 1, 10, []int64{1}, nil).WithTxnContext(txn),
			newPKTestUpsertV2(vch, 1, 10, []int64{1}, nil, nil).WithTxnContext(txn),
			newPKTestDeleteV1(vch, 1, common.AllPartitionsID, []int64{1}).WithTxnContext(txn),
		} {
			_, _, err := impl.pkIndex.Acquire(ctx, msg)
			require.Error(t, err)
			assert.True(t, status.AsStreamingError(err).IsUnrecoverable())
		}
	})

	t.Run("legacy Insert V1 rejected with UnrecoverableError", func(t *testing.T) {
		msg := message.NewInsertMessageBuilderV1().
			WithVChannel(vch).
			WithHeader(&message.InsertMessageHeader{CollectionId: 1}).
			WithBody(&msgpb.InsertRequest{CollectionID: 1}).
			MustBuildMutable()
		_, _, err := impl.pkIndex.Acquire(ctx, msg)
		require.Error(t, err)
		assert.True(t, status.AsStreamingError(err).IsUnrecoverable())
	})

	t.Run("PreparePKIndexBackfill and ActivatePKIndex handlers wire flush and DDL hooks", func(t *testing.T) {
		rec := &recordingBackfillDDLHandler{testPKIndexLookup: newTestPKIndexLookup()}
		param := &interceptors.InterceptorBuildParam{
			ShardManager:  sm,
			PKIndexLookup: rec,
		}
		shardImpl := NewInterceptorBuilder().Build(param).(*shardInterceptor)
		defer shardImpl.Close()

		sm.EXPECT().FlushAndFenceSegmentAllocUntil(int64(1), uint64(100)).Return([]int64{10}, nil).Once()
		prepMsg := message.NewPreparePKIndexBackfillMessageBuilderV2().
			WithVChannel(vch).
			WithHeader(&message.PreparePKIndexBackfillMessageHeader{
				DbId:         1,
				CollectionId: 1,
				FieldId:      100,
				IndexId:      55,
				JobId:        99,
			}).
			WithBody(&message.PreparePKIndexBackfillMessageBody{}).
			MustBuildMutable().
			WithTimeTick(100)
		_, err := shardImpl.DoAppend(ctx, prepMsg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
			return walimplstest.NewTestMessageID(100), nil
		})
		require.NoError(t, err)
		require.Len(t, rec.preparedCalls, 1)
		assert.Equal(t, vch, rec.preparedCalls[0].vch)
		assert.Equal(t, int64(55), rec.preparedCalls[0].indexID)
		assert.Equal(t, uint64(100), rec.preparedCalls[0].tt)

		actMsg := message.NewActivatePKIndexMessageBuilderV2().
			WithVChannel(vch).
			WithHeader(&message.ActivatePKIndexMessageHeader{
				DbId:         1,
				CollectionId: 1,
				FieldId:      100,
				IndexId:      55,
				JobId:        99,
			}).
			WithBody(&message.ActivatePKIndexMessageBody{}).
			MustBuildMutable().
			WithTimeTick(200)
		_, err = shardImpl.DoAppend(ctx, actMsg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
			return walimplstest.NewTestMessageID(200), nil
		})
		require.NoError(t, err)
		require.Len(t, rec.pendingCalls, 1)
		assert.Equal(t, vch, rec.pendingCalls[0].vch)
		assert.Equal(t, int64(55), rec.pendingCalls[0].indexID)
		assert.Equal(t, uint64(200), rec.pendingCalls[0].tt)
	})
}
