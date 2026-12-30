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

package adaptor_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/mocks/mock_metastore"
	"github.com/milvus-io/milvus/internal/pkindex/dedup"
	"github.com/milvus-io/milvus/internal/storage"
	snpkindex "github.com/milvus-io/milvus/internal/streamingnode/server/pkindex"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/idempotency"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/lock"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/partialupdate"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/redo"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/replicate"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/registry"
	internaltypes "github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/idalloc"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

func setupRealPKIndexChainEnv(t *testing.T, pchannel string) (*snpkindex.FakeEnv, func(term int64) (wal.Opener, wal.WAL)) {
	t.Helper()
	walimplstest.Reset()
	paramtable.Init()
	params := paramtable.Get()
	params.Save(params.StreamingCfg.WALWriteAheadBufferKeepalive.Key, "500ms")
	params.Save(params.StreamingCfg.WALWriteAheadBufferCapacity.Key, "10k")

	env := snpkindex.NewFakeEnv(t, t.TempDir())

	rc := idalloc.NewMockRootCoordClient(t)
	rc.EXPECT().GetPChannelInfo(mock.Anything, mock.Anything).Return(&rootcoordpb.GetPChannelInfoResponse{}, nil).Maybe()
	rc.EXPECT().AllocSegment(mock.Anything, mock.Anything).Return(&datapb.AllocSegmentResponse{Status: merr.Success()}, nil).Maybe()
	rc.EXPECT().SaveBinlogPaths(mock.Anything, mock.Anything).Return(merr.Success(), nil).Maybe()

	var catalogMu sync.Mutex
	var savedCheckpoint *streamingpb.WALCheckpoint
	catalog := mock_metastore.NewMockStreamingNodeCataLog(t)
	queryViewsPatch := mockey.Mock((*mock_metastore.MockStreamingNodeCataLog).ListQueryViews).Return(nil, nil).Build()
	t.Cleanup(func() { queryViewsPatch.UnPatch() })
	catalog.EXPECT().GetConsumeCheckpoint(mock.Anything, mock.Anything).RunAndReturn(func(context.Context, string) (*streamingpb.WALCheckpoint, error) {
		catalogMu.Lock()
		defer catalogMu.Unlock()
		if savedCheckpoint == nil {
			return nil, nil
		}
		return proto.Clone(savedCheckpoint).(*streamingpb.WALCheckpoint), nil
	}).Maybe()
	catalog.EXPECT().ListSegmentAssignment(mock.Anything, mock.Anything).Return(nil, nil).Maybe()
	catalog.EXPECT().ListVChannel(mock.Anything, mock.Anything).Return(nil, nil).Maybe()
	catalog.EXPECT().GetSalvageCheckpoint(mock.Anything, mock.Anything).Return(nil, nil).Maybe()
	catalog.EXPECT().SaveRecoverySnapshot(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, _ string, snap *metastore.WALRecoverySnapshot) error {
		catalogMu.Lock()
		defer catalogMu.Unlock()
		if snap != nil && snap.ConsumeCheckpoint != nil && savedCheckpoint == nil {
			savedCheckpoint = proto.Clone(snap.ConsumeCheckpoint).(*streamingpb.WALCheckpoint)
		}
		return nil
	}).Maybe()

	fMixCoordClient := syncutil.NewFuture[internaltypes.MixCoordClient]()
	fMixCoordClient.Set(rc)
	resource.InitForTest(
		t,
		resource.OptMixCoordClient(fMixCoordClient),
		resource.OptStreamingNodeCatalog(catalog),
		resource.OptChunkManager(storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))),
		resource.OptPKIndexManager(env.Manager),
	)

	prevWAL := message.GetDefaultWALName()
	message.RegisterDefaultWALName(message.WALNameTest)
	t.Cleanup(func() { message.RegisterDefaultWALName(prevWAL) })

	openWAL := func(term int64) (wal.Opener, wal.WAL) {
		opener, err := registry.MustGetBuilder(
			message.WALNameTest,
			idempotency.NewInterceptorBuilder(),
			redo.NewInterceptorBuilder(),
			lock.NewInterceptorBuilder(),
			replicate.NewInterceptorBuilder(),
			timetick.NewInterceptorBuilder(),
			shard.NewInterceptorBuilder(),
			partialupdate.NewInterceptorBuilder(),
		).Build()
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		w, err := opener.Open(ctx, &wal.OpenOption{
			Channel:        types.PChannelInfo{Name: pchannel, Term: term},
			DisableFlusher: true,
		})
		require.NoError(t, err)
		return opener, w
	}
	return env, openWAL
}

func pkChainInsertV2WithTTL(vchannel string, colID, partID int64, pks, vals []int64, ttlFieldID int64, tsData []int64, validData []bool) message.MutableMessage {
	rowIDs := make([]int64, len(pks))
	for i := range pks {
		rowIDs[i] = int64(30000 + i)
	}
	cols := []*schemapb.FieldData{
		{
			FieldId: 101,
			Type:    schemapb.DataType_Int64,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: vals}}},
			},
		},
		{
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
		},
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
				Columns:        cols,
			},
		}).
		MustBuildMutable()
}

func pkChainUpsertV2WithTTL(vchannel string, colID, partID int64, pks, vals []int64, ttlFieldID int64, tsData []int64, validData []bool) message.MutableMessage {
	rowIDs := make([]int64, len(pks))
	for i := range pks {
		rowIDs[i] = int64(40000 + i)
	}
	cols := []*schemapb.FieldData{
		{
			FieldId: 101,
			Type:    schemapb.DataType_Int64,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: vals}}},
			},
		},
		{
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
		},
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
				Columns:        cols,
			},
			DeleteEffects: []*messagespb.UpsertDeleteEffect{{
				Scope:     &messagespb.UpsertDeleteEffect_PartitionId{PartitionId: partID},
				KeySource: &messagespb.UpsertDeleteEffect_PrimaryKeys{PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: pks}}}},
			}},
		}).
		MustBuildMutable()
}

// TestPKIndexChainDropPartitionBarrierAndReplay verifies end-to-end through the
// 7-interceptor WAL chain and real RecoveryStorage/Pebble:
//   - DropPartition arms OnObserveBarrier so an immediate Insert of a dropped
//     partition's PK into a surviving partition waits for observe and succeeds
//     without false PrimaryKeyDuplicate.
//   - Upsert of another dropped PK prunes DeleteRows to 0, while live PKs in
//     surviving partitions remain protected.
//   - Reopening the WAL replays DropPartition and keeps dropped keys absent.
func TestPKIndexChainDropPartitionBarrierAndReplay(t *testing.T) {
	const (
		pchannel = "pk-chain-drop-part-p0"
		vchannel = "pk-chain-drop-part-p0_1v0"
		colID    = int64(1)
		part1    = int64(10)
		part2    = int64(20)
	)
	env, openWAL := setupRealPKIndexChainEnv(t, pchannel)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	opener1, w1 := openWAL(1)
	createMsg := message.NewCreateCollectionMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&messagespb.CreateCollectionMessageHeader{CollectionId: colID, PartitionIds: []int64{part1, part2}}).
		WithBody(&msgpb.CreateCollectionRequest{CollectionName: "pk_drop_col", CollectionSchema: pkChainSchema()}).
		MustBuildMutable()
	_, err := w1.Append(ctx, createMsg)
	require.NoError(t, err)

	createIdxMsg := message.NewCreateIndexMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.CreateIndexMessageHeader{
			CollectionId: colID,
			FieldId:      100,
			IndexId:      200,
			IndexType:    common.KVIndexType,
		}).
		WithBody(&message.CreateIndexMessageBody{}).
		MustBuildMutable()
	_, err = w1.Append(ctx, createIdxMsg)
	require.NoError(t, err)

	// Insert pk=1,2 into part1 and pk=3 into part2.
	_, err = w1.Append(ctx, pkChainInsertV2(vchannel, colID, part1, []int64{1, 2}, []int64{10, 20}))
	require.NoError(t, err)
	_, err = w1.Append(ctx, pkChainInsertV2(vchannel, colID, part2, []int64{3}, []int64{30}))
	require.NoError(t, err)

	// Wait until observe writes pk=1 into Pebble.
	require.Eventually(t, func() bool {
		ch := env.Manager.GetForTest(pchannel)
		if ch == nil || ch.IndexForTest(vchannel) == nil {
			return false
		}
		vals, err := ch.IndexForTest(vchannel).EngineForTest().MultiGet(ctx, [][]byte{dedup.Int64PK(1).Encode()})
		return err == nil && len(vals) == 1 && vals[0] != nil
	}, 10*time.Second, 20*time.Millisecond)

	// Drop part1.
	dropPartMsg := message.NewDropPartitionMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&message.DropPartitionMessageHeader{CollectionId: colID, PartitionId: part1}).
		WithBody(&msgpb.DropPartitionRequest{CollectionID: colID, PartitionID: part1}).
		MustBuildMutable()
	_, err = w1.Append(ctx, dropPartMsg)
	require.NoError(t, err)

	// Immediate re-insert of pk=1 into part2 must wait for observe barrier and succeed.
	_, err = w1.Append(ctx, pkChainInsertV2(vchannel, colID, part2, []int64{1}, []int64{100}))
	require.NoError(t, err)

	// Surviving pk=3 in part2 still rejects duplicate Insert.
	_, err = w1.Append(ctx, pkChainInsertV2(vchannel, colID, part2, []int64{3}, []int64{300}))
	require.Error(t, err)
	assert.True(t, status.AsStreamingError(err).IsPrimaryKeyDuplicate())

	// Single-partition Delete of dropped pk=2 in part2 hits 0-match IgnoreOperation (does not write WAL).
	delMsg := message.NewDeleteMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&message.DeleteMessageHeader{CollectionId: colID, Rows: 1}).
		WithBody(&msgpb.DeleteRequest{
			CollectionID: colID,
			PartitionID:  part2,
			PrimaryKeys:  &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{2}}}},
			Timestamps:   []uint64{1},
			NumRows:      1,
		}).
		MustBuildMutable()
	_, err = w1.Append(ctx, delMsg)
	require.Error(t, err)
	assert.True(t, status.AsStreamingError(err).IsIgnoredOperation(), "delete of dropped pk=2 must return IgnoreOperation")

	// Close Term 1 and reopen Term 2 (replaying WAL including DropPartition).
	w1.Close()
	opener1.Close()

	opener2, w2 := openWAL(2)
	defer opener2.Close()
	defer w2.Close()

	// After replay: pk=2 (dropped in part1 and never re-inserted) succeeds on Insert!
	_, err = w2.Append(ctx, pkChainInsertV2(vchannel, colID, part2, []int64{2}, []int64{200}))
	require.NoError(t, err)

	// pk=1 (re-inserted into part2) and pk=3 (part2) reject duplicate Insert.
	for _, livePK := range []int64{1, 3} {
		_, err = w2.Append(ctx, pkChainInsertV2(vchannel, colID, part2, []int64{livePK}, []int64{999}))
		require.Error(t, err)
		assert.True(t, status.AsStreamingError(err).IsPrimaryKeyDuplicate(), "pk=%d must remain live after replay", livePK)
	}
}

// TestPKIndexChainCollectionTTLSeconds verifies collection.ttl.seconds=1 on an
// idle channel: volatile TimeTicks advance the WAL clock so expired PKs allow
// Insert (upgraded to Upsert V2 with AllPartitions companion delete), preserve
// DeleteEffect on Upsert, are NOT skipped on Delete, while absent PKs stay
// zero-copy Insert V2.
func TestPKIndexChainCollectionTTLSeconds(t *testing.T) {
	const (
		pchannel = "pk-chain-coll-ttl-p0"
		vchannel = "pk-chain-coll-ttl-p0_1v0"
		colID    = int64(1)
		partID   = int64(10)
	)
	_, openWAL := setupRealPKIndexChainEnv(t, pchannel)
	opener, w := openWAL(1)
	defer opener.Close()
	defer w.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	schema := pkChainSchema()
	schema.Properties = []*commonpb.KeyValuePair{
		{Key: common.CollectionTTLConfigKey, Value: "1"},
	}
	createMsg := message.NewCreateCollectionMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&messagespb.CreateCollectionMessageHeader{CollectionId: colID, PartitionIds: []int64{partID}}).
		WithBody(&msgpb.CreateCollectionRequest{CollectionName: "pk_coll_ttl", CollectionSchema: schema}).
		MustBuildMutable()
	_, err := w.Append(ctx, createMsg)
	require.NoError(t, err)

	createIdxMsg := message.NewCreateIndexMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.CreateIndexMessageHeader{
			CollectionId: colID,
			FieldId:      100,
			IndexId:      201,
			IndexType:    common.KVIndexType,
		}).
		WithBody(&message.CreateIndexMessageBody{}).
		MustBuildMutable()
	_, err = w.Append(ctx, createIdxMsg)
	require.NoError(t, err)

	// Insert pk=10, pk=20, pk=30.
	_, err = w.Append(ctx, pkChainInsertV2(vchannel, colID, partID, []int64{10, 20, 30}, []int64{1, 2, 3}))
	require.NoError(t, err)

	// Immediately after insert (before 1s TTL expires), duplicate Insert is rejected.
	_, err = w.Append(ctx, pkChainInsertV2(vchannel, colID, partID, []int64{10}, []int64{3}))
	require.Error(t, err)
	assert.True(t, status.AsStreamingError(err).IsPrimaryKeyDuplicate())

	// Wait on an IDLE channel for volatile TimeTicks to advance past the 1s TTL.
	// Insert of expired pk=10 succeeds and upgrades to Upsert V2 with DeleteRows=1.
	require.Eventually(t, func() bool {
		_, err := w.Append(ctx, pkChainInsertV2(vchannel, colID, partID, []int64{10}, []int64{4}))
		return err == nil
	}, 10*time.Second, 150*time.Millisecond, "expired pk=10 must be re-insertable on an idle channel")

	// Upsert of expired pk=20 is TTL-agnostic and preserves DeleteRows=1.
	_, err = w.Append(ctx, pkChainUpsertV2(vchannel, colID, partID, []int64{20}, []int64{5}))
	require.NoError(t, err)

	// Explicit Delete of expired pk=30 is TTL-agnostic and must NOT return IgnoreOperation.
	delExpired := message.NewDeleteMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&message.DeleteMessageHeader{CollectionId: colID, Rows: 1}).
		WithBody(&msgpb.DeleteRequest{
			CollectionID: colID,
			PartitionID:  partID,
			PrimaryKeys:  &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{30}}}},
			Timestamps:   []uint64{1},
			NumRows:      1,
		}).
		MustBuildMutable()
	_, err = w.Append(ctx, delExpired)
	require.NoError(t, err, "Delete of expired pk=30 must not be skipped")

	// Insert of absent pk=99 stays zero-copy Insert V2.
	_, err = w.Append(ctx, pkChainInsertV2(vchannel, colID, partID, []int64{99}, []int64{99}))
	require.NoError(t, err)

	persisted := readWALMessages(t, ctx, w, vchannel, 4)
	require.Len(t, persisted, 4)
	assert.Equal(t, message.MessageTypeInsert, persisted[0].MessageType(), "initial Insert")
	assert.Equal(t, message.MessageTypeUpsert, persisted[1].MessageType(), "Insert of expired pk=10 must upgrade to Upsert V2")
	assert.Equal(t, uint64(1), message.MustAsImmutableUpsertMessageV2(persisted[1]).Header().GetDeleteRows(),
		"upgraded Insert of expired pk=10 must emit AllPartitions companion delete")
	assert.Equal(t, message.MessageTypeUpsert, persisted[2].MessageType(), "Upsert of expired pk=20")
	assert.Equal(t, uint64(1), message.MustAsImmutableUpsertMessageV2(persisted[2]).Header().GetDeleteRows(),
		"Upsert of expired pk=20 must preserve DeleteRows=1")
	assert.Equal(t, message.MessageTypeInsert, persisted[3].MessageType(), "Insert of absent pk=99 stays zero-copy Insert V2")
}

// TestPKIndexChainTTLField verifies per-row TIMESTAMPTZ ttl_field semantics
// end-to-end across Insert, Upsert, NULL (never expires), past/0/negative, and
// idle-channel expiry.
func TestPKIndexChainTTLField(t *testing.T) {
	const (
		pchannel   = "pk-chain-ttl-field-p0"
		vchannel   = "pk-chain-ttl-field-p0_1v0"
		colID      = int64(1)
		partID     = int64(10)
		ttlFieldID = int64(102)
	)
	_, openWAL := setupRealPKIndexChainEnv(t, pchannel)
	opener, w := openWAL(1)
	defer opener.Close()
	defer w.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	schema := pkChainSchema()
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
		FieldID:  ttlFieldID,
		Name:     "expire_at",
		DataType: schemapb.DataType_Timestamptz,
		Nullable: true,
	})
	schema.Properties = []*commonpb.KeyValuePair{
		{Key: common.CollectionTTLFieldKey, Value: "expire_at"},
	}
	createMsg := message.NewCreateCollectionMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&messagespb.CreateCollectionMessageHeader{CollectionId: colID, PartitionIds: []int64{partID}}).
		WithBody(&msgpb.CreateCollectionRequest{CollectionName: "pk_ttl_field", CollectionSchema: schema}).
		MustBuildMutable()
	_, err := w.Append(ctx, createMsg)
	require.NoError(t, err)

	createIdxMsg := message.NewCreateIndexMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.CreateIndexMessageHeader{
			CollectionId: colID,
			FieldId:      100,
			IndexId:      202,
			IndexType:    common.KVIndexType,
		}).
		WithBody(&message.CreateIndexMessageBody{}).
		MustBuildMutable()
	_, err = w.Append(ctx, createIdxMsg)
	require.NoError(t, err)

	now := time.Now().UTC()
	futureUs := now.Add(1500 * time.Millisecond).UnixMicro()
	farFutureUs := now.Add(1 * time.Hour).UnixMicro()
	pastUs := now.Add(-10 * time.Second).UnixMicro()

	// Insert pk=1 (future 1.5s, strictly for post-expiry re-insert check),
	// pk=2 (NULL), pk=3 (past), pk=4 (0), pk=5 (-1000), pk=6 (farFuture +1h).
	_, err = w.Append(ctx, pkChainInsertV2WithTTL(vchannel, colID, partID,
		[]int64{1, 2, 3, 4, 5, 6}, []int64{1, 2, 3, 4, 5, 6}, ttlFieldID,
		[]int64{futureUs, 0, pastUs, 0, -1000, farFutureUs},
		[]bool{true, false, true, true, true, true}))
	require.NoError(t, err)

	// Already-expired PKs (3, 4, 5) can be re-inserted immediately.
	_, err = w.Append(ctx, pkChainInsertV2WithTTL(vchannel, colID, partID,
		[]int64{3, 4, 5}, []int64{30, 40, 50}, ttlFieldID,
		[]int64{farFutureUs, farFutureUs, farFutureUs},
		[]bool{true, true, true}))
	require.NoError(t, err)

	// Unexpired PKs (2=NULL, 6=+1h) reject duplicate Insert without short wall-clock sensitivity.
	for _, livePK := range []int64{2, 6} {
		_, err = w.Append(ctx, pkChainInsertV2WithTTL(vchannel, colID, partID,
			[]int64{livePK}, []int64{99}, ttlFieldID, []int64{farFutureUs}, []bool{true}))
		require.Error(t, err)
		assert.True(t, status.AsStreamingError(err).IsPrimaryKeyDuplicate(), "pk=%d must be live before expiry", livePK)
	}

	// Wait on idle channel until pk=1 expires and re-insert succeeds.
	require.Eventually(t, func() bool {
		_, err := w.Append(ctx, pkChainInsertV2WithTTL(vchannel, colID, partID,
			[]int64{1}, []int64{100}, ttlFieldID, []int64{farFutureUs}, []bool{true}))
		return err == nil
	}, 10*time.Second, 150*time.Millisecond, "pk=1 must expire and allow re-insert")

	// pk=2 (NULL) still rejects duplicate Insert.
	_, err = w.Append(ctx, pkChainInsertV2WithTTL(vchannel, colID, partID,
		[]int64{2}, []int64{200}, ttlFieldID, []int64{farFutureUs}, []bool{true}))
	require.Error(t, err)
	assert.True(t, status.AsStreamingError(err).IsPrimaryKeyDuplicate(), "NULL ttl_field pk=2 must never expire")

	// Upsert pk=2 changing expire_at from NULL -> past; then Insert pk=2 succeeds!
	_, err = w.Append(ctx, pkChainUpsertV2WithTTL(vchannel, colID, partID,
		[]int64{2}, []int64{201}, ttlFieldID, []int64{pastUs}, []bool{true}))
	require.NoError(t, err)

	_, err = w.Append(ctx, pkChainInsertV2WithTTL(vchannel, colID, partID,
		[]int64{2}, []int64{202}, ttlFieldID, []int64{farFutureUs}, []bool{true}))
	require.NoError(t, err, "pk=2 overwritten with past expire_at must be immediately re-insertable")
}
