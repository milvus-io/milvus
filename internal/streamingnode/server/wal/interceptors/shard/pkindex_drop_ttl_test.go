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
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/server/wal/interceptors/shard/mock_shards"
	"github.com/milvus-io/milvus/internal/pkindex/codec"
	"github.com/milvus-io/milvus/internal/pkindex/dedup"
	"github.com/milvus-io/milvus/internal/pkindex/engine"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/shards"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func TestShardDropPartitionNotifiesObserveBarrier(t *testing.T) {
	const (
		vch    = "ch1_drop_part_1v0"
		colID  = int64(1)
		partID = int64(10)
	)
	lookup := &openingPKIndexLookup{
		testPKIndexLookup: newTestPKIndexLookup(),
	}
	t.Cleanup(lookup.closeAll)

	sm := mock_shards.NewMockShardManager(t)
	sm.EXPECT().CheckIfPartitionExists(shards.PartitionUniqueKey{CollectionID: colID, PartitionID: partID}).Return(nil).Twice()
	sm.EXPECT().DropPartition(mock.Anything).Once()

	param := &interceptors.InterceptorBuildParam{
		ShardManager:  sm,
		PKIndexLookup: lookup,
	}
	impl := NewInterceptorBuilder().Build(param).(*shardInterceptor)

	newDropPart := func(tt uint64) message.MutableMessage {
		return message.NewDropPartitionMessageBuilderV1().
			WithVChannel(vch).
			WithHeader(&message.DropPartitionMessageHeader{CollectionId: colID, PartitionId: partID}).
			WithBody(&msgpb.DropPartitionRequest{CollectionID: colID, PartitionID: partID}).
			MustBuildMutable().
			WithTimeTick(tt)
	}

	// Failed append does not arm an observe barrier.
	_, err := impl.DoAppend(context.Background(), newDropPart(85), func(context.Context, message.MutableMessage) (message.MessageID, error) {
		return nil, errors.New("drop partition append failed")
	})
	require.Error(t, err)
	assert.Empty(t, lookup.barriers)

	// Successful append arms OnObserveBarrier at the message timetick.
	_, err = impl.DoAppend(context.Background(), newDropPart(90), func(context.Context, message.MutableMessage) (message.MessageID, error) {
		return walimplstest.NewTestMessageID(10), nil
	})
	require.NoError(t, err)
	require.Len(t, lookup.barriers, 1)
	assert.Equal(t, vch, lookup.barriers[0].vchannel)
	assert.Equal(t, uint64(90), lookup.barriers[0].tt)
}

func newPKTestInsertV2WithTTLField(vchannel string, colID, partID int64, pks []int64, ttlFieldID int64, tsData []int64, validData []bool) message.MutableMessage {
	rowIDs := make([]int64, len(pks))
	for i := range pks {
		rowIDs[i] = int64(5000 + i)
	}
	var columns []*schemapb.FieldData
	if ttlFieldID != 0 {
		columns = []*schemapb.FieldData{{
			FieldId:   ttlFieldID,
			Type:      schemapb.DataType_Timestamptz,
			ValidData: validData,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_TimestamptzData{
						TimestamptzData: &schemapb.TimestamptzArray{Data: tsData},
					},
				},
			},
		}}
	}
	return message.NewInsertMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.InsertMessageHeaderV2{
			CollectionId:  colID,
			Partitions:    []*message.PartitionSegmentAssignment{{PartitionId: partID, Rows: uint64(len(pks))}},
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

func newPKTestUpsertV2WithTTLField(vchannel string, colID, partID int64, pks []int64, ttlFieldID int64, tsData []int64, validData []bool) message.MutableMessage {
	rowIDs := make([]int64, len(pks))
	for i := range pks {
		rowIDs[i] = int64(6000 + i)
	}
	var columns []*schemapb.FieldData
	if ttlFieldID != 0 {
		columns = []*schemapb.FieldData{{
			FieldId:   ttlFieldID,
			Type:      schemapb.DataType_Timestamptz,
			ValidData: validData,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_TimestamptzData{
						TimestamptzData: &schemapb.TimestamptzArray{Data: tsData},
					},
				},
			},
		}}
	}
	return message.NewUpsertMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.UpsertMessageHeader{
			CollectionId:  colID,
			Partitions:    []*message.PartitionSegmentAssignment{{PartitionId: partID, Rows: uint64(len(pks))}},
			SchemaVersion: proto.Int32(0),
			DeleteRows:    uint64(len(pks)),
		}).
		WithBody(&message.UpsertMessageBody{
			Rows: &message.InsertRows{
				PrimaryKeys:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: pks}}},
				RowIdsEncoding: &message.InsertRows_RowIds{RowIds: &schemapb.LongArray{Data: rowIDs}},
				Columns:        columns,
			},
			DeleteEffects: []*messagespb.UpsertDeleteEffect{{
				Scope:     &messagespb.UpsertDeleteEffect_PartitionId{PartitionId: partID},
				KeySource: &messagespb.UpsertDeleteEffect_PrimaryKeys{PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: pks}}}},
			}},
		}).
		MustBuildMutable()
}

func TestPKIndexAcquireTTLFieldExtractionAndDecision(t *testing.T) {
	const (
		vch        = "ch1_ttl_field_1v0"
		colID      = int64(1)
		partID     = int64(10)
		ttlFieldID = int64(102)
	)
	baseTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	ttNow := tsoutil.ComposeTSByTime(baseTime)
	ttLater := tsoutil.ComposeTSByTime(baseTime.Add(20 * time.Second))
	futureUs := baseTime.Add(10 * time.Second).UnixMicro()
	pastUs := baseTime.Add(-10 * time.Second).UnixMicro()

	eng := newTestMemoryEngine()
	dec := dedup.New(vch, eng, dedup.Config{TTLMode: dedup.TTLModeField})
	t.Cleanup(dec.Close)
	dec.Observe(ttNow, nil)

	lookup := newTestPKIndexLookup()
	lookup.targets[vch] = interceptors.PKIndexTarget{
		Decider:    dec,
		PKDataType: schemapb.DataType_Int64,
		TTLField:   &dedup.TTLFieldSpec{FieldID: ttlFieldID, Nullable: true},
	}

	adapter := newPKIndexAdapter(&interceptors.InterceptorBuildParam{PKIndexLookup: lookup})

	// 1. Insert pk=1 (future), pk=2 (NULL), pk=3 (past), pk=4 (0), pk=5 (-1000).
	msg1 := newPKTestInsertV2WithTTLField(vch, colID, partID,
		[]int64{1, 2, 3, 4, 5}, ttlFieldID,
		[]int64{futureUs, 0, pastUs, 0, -1000},
		[]bool{true, false, true, true, true})
	msg1.WithTimeTick(ttNow + 1)
	_, rel1, err := adapter.Acquire(context.Background(), msg1)
	require.NoError(t, err)
	rel1(nil)

	// 2. Before expiry: pk=1 (future) and pk=2 (NULL) reject duplicate Insert.
	for _, dupPK := range []int64{1, 2} {
		dupMsg := newPKTestInsertV2WithTTLField(vch, colID, partID, []int64{dupPK}, ttlFieldID, []int64{futureUs}, []bool{true})
		_, _, err := adapter.Acquire(context.Background(), dupMsg)
		require.Error(t, err)
		se := status.AsStreamingError(err)
		require.NotNil(t, se)
		assert.True(t, se.IsPrimaryKeyDuplicate(), "pk=%d should reject as duplicate before expiry", dupPK)
	}

	// Already-expired PKs (3=past, 4=0, 5=-1000) can be re-inserted immediately,
	// carrying companionDeletePKs=[3,4,5] so Insert upgrades to Upsert V2.
	msgReinsertExpired := newPKTestInsertV2WithTTLField(vch, colID, partID,
		[]int64{3, 4, 5}, ttlFieldID, []int64{futureUs, futureUs, futureUs}, []bool{true, true, true})
	msgReinsertExpired.WithTimeTick(ttNow + 2)
	ctxExp, relExp, err := adapter.Acquire(context.Background(), msgReinsertExpired)
	require.NoError(t, err)
	expAttempt := getPKIndexAttempt(ctxExp)
	require.NotNil(t, expAttempt)
	assert.Equal(t, []dedup.PK{dedup.Int64PK(3), dedup.Int64PK(4), dedup.Int64PK(5)}, expAttempt.companionDeletePKs)
	rewrittenExp, _, err := adapter.buildUpsertWithCompanionDeletes(ctxExp, msgReinsertExpired, func() (*message.InsertOrUpsertProjection, error) {
		return message.ReadInsertOrUpsertProjection(ctxExp, msgReinsertExpired)
	})
	require.NoError(t, err)
	require.NotNil(t, rewrittenExp, "Insert hitting expired PKs must upgrade to Upsert V2")
	assert.Equal(t, message.MessageTypeUpsert, rewrittenExp.MessageType())
	assert.Equal(t, uint64(3), message.MustAsMutableUpsertMessageV2(rewrittenExp).Header().GetDeleteRows())
	relExp(nil)

	// Insert of truly absent pk=88 has empty companionDeletePKs and passes through zero-copy.
	msgAbsent := newPKTestInsertV2WithTTLField(vch, colID, partID, []int64{88}, ttlFieldID, []int64{futureUs}, []bool{true})
	msgAbsent.WithTimeTick(ttNow + 3)
	ctxAbs, relAbs, err := adapter.Acquire(context.Background(), msgAbsent)
	require.NoError(t, err)
	absAttempt := getPKIndexAttempt(ctxAbs)
	require.NotNil(t, absAttempt)
	assert.Empty(t, absAttempt.companionDeletePKs)
	rewrittenAbs, _, err := adapter.buildUpsertWithCompanionDeletes(ctxAbs, msgAbsent, func() (*message.InsertOrUpsertProjection, error) {
		return message.ReadInsertOrUpsertProjection(ctxAbs, msgAbsent)
	})
	require.NoError(t, err)
	assert.Nil(t, rewrittenAbs, "Insert of absent PK must stay zero-copy Insert V2")
	relAbs(nil)

	// 3. Advance WAL clock past futureUs: pk=1 expires, pk=2 (NULL) stays live.
	// Note: observing ttLater retires earlier in-flight entries (ttNow+1) once
	// written to engine, so mirror pk=1 (futureUs) and pk=2 (NULL) into eng first
	// (Rule A: engine first, then Observe).
	require.NoError(t, eng.Write(context.Background(), []engine.Mutation{
		{Key: dedup.Int64PK(1).Encode(), Value: codec.EncodePKEntry(codec.PKEntry{PartitionID: partID, HasExpireAt: true, ExpireAtUs: futureUs})},
		{Key: dedup.Int64PK(2).Encode(), Value: codec.EncodePKEntry(codec.PKEntry{PartitionID: partID})},
	}))
	dec.Observe(ttLater, []dedup.PK{dedup.Int64PK(1), dedup.Int64PK(2)})

	// Delete of expired pk=1 is TTL-agnostic (NOT skipped as 0-match).
	delExpired := newPKTestDeleteV1(vch, colID, partID, []int64{1})
	ctxDel, relDel, err := adapter.Acquire(context.Background(), delExpired)
	require.NoError(t, err)
	delAttempt := getPKIndexAttempt(ctxDel)
	require.NotNil(t, delAttempt)
	assert.False(t, delAttempt.deleteSkip, "explicit Delete of expired pk=1 must not be skipped")
	relDel(errors.New("abort test delete"))

	// Upsert of expired pk=1 is TTL-agnostic and preserves its companion delete!
	upsertExpired := newPKTestUpsertV2WithTTLField(vch, colID, partID, []int64{1}, ttlFieldID, []int64{0}, []bool{false})
	upsertExpired.WithTimeTick(ttLater + 1)
	ctxUp, relUp, err := adapter.Acquire(context.Background(), upsertExpired)
	require.NoError(t, err)
	attempt := getPKIndexAttempt(ctxUp)
	require.NotNil(t, attempt)
	assert.Equal(t, []dedup.PK{dedup.Int64PK(1)}, attempt.companionDeletePKs, "Upsert of expired pk=1 must preserve companion delete")
	relUp(nil)

	// pk=2 (NULL) still rejects duplicate Insert even after clock advances.
	dupNull := newPKTestInsertV2WithTTLField(vch, colID, partID, []int64{2}, ttlFieldID, []int64{futureUs}, []bool{true})
	_, _, err = adapter.Acquire(context.Background(), dupNull)
	require.Error(t, err)
	assert.True(t, status.AsStreamingError(err).IsPrimaryKeyDuplicate())

	// 4. Non-nullable ttl_field missing from message returns UnrecoverableError.
	lookup.targets[vch] = interceptors.PKIndexTarget{
		Decider:    dec,
		PKDataType: schemapb.DataType_Int64,
		TTLField:   &dedup.TTLFieldSpec{FieldID: ttlFieldID, Nullable: false},
	}
	missingColMsg := newPKTestInsertV2WithTTLField(vch, colID, partID, []int64{99}, 0, nil, nil)
	_, _, err = adapter.Acquire(context.Background(), missingColMsg)
	require.Error(t, err)
	se := status.AsStreamingError(err)
	require.NotNil(t, se)
	assert.True(t, se.IsUnrecoverable(), "missing non-nullable ttl_field must return UnrecoverableError")
}
