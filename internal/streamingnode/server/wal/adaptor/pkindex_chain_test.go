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
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/mocks/mock_metastore"
	"github.com/milvus-io/milvus/internal/pkindex/dedup"
	"github.com/milvus-io/milvus/internal/pkindex/engine"
	"github.com/milvus-io/milvus/internal/storage"
	snpkindex "github.com/milvus-io/milvus/internal/streamingnode/server/pkindex"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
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
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	msgadaptor "github.com/milvus-io/milvus/pkg/v3/streaming/util/message/adaptor"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/options"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	walimplsregistry "github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/registry"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

type chainMemoryEngine struct {
	mu   sync.RWMutex
	data map[string][]byte
}

func (e *chainMemoryEngine) MultiGet(_ context.Context, keys [][]byte) ([][]byte, error) {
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

func (e *chainMemoryEngine) Write(_ context.Context, muts []engine.Mutation) error {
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

type chainPKIndexLookup struct {
	mu      sync.RWMutex
	targets map[string]interceptors.PKIndexTarget
}

func newChainPKIndexLookup(vchannel string, dt schemapb.DataType) *chainPKIndexLookup {
	eng := &chainMemoryEngine{data: make(map[string][]byte)}
	return &chainPKIndexLookup{
		targets: map[string]interceptors.PKIndexTarget{
			vchannel: {
				Decider:    dedup.New(vchannel, eng, dedup.Config{}),
				PKDataType: dt,
			},
		},
	}
}

func (l *chainPKIndexLookup) Lookup(vchannel string) (interceptors.PKIndexTarget, bool, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	t, ok := l.targets[vchannel]
	return t, ok, nil
}

func (l *chainPKIndexLookup) closeAll() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, t := range l.targets {
		t.Decider.Close()
	}
}

type pkLookupInjectingBuilder struct {
	lookup interceptors.PKIndexLookup
	inner  interceptors.InterceptorBuilder
}

func (b pkLookupInjectingBuilder) Build(param *interceptors.InterceptorBuildParam) interceptors.Interceptor {
	param.PKIndexLookup = b.lookup
	return b.inner.Build(param)
}

func openPKIndexTestWAL(t *testing.T, pchannel, vchannel string) wal.WAL {
	t.Helper()
	w, _ := openPKIndexTestWALWithLookup(t, pchannel, vchannel)
	return w
}

func openPKIndexTestWALWithLookup(t *testing.T, pchannel, vchannel string) (wal.WAL, *chainPKIndexLookup) {
	t.Helper()
	walimplstest.Reset()
	initResourceForTest(t)

	lookup := newChainPKIndexLookup(vchannel, schemapb.DataType_Int64)
	t.Cleanup(lookup.closeAll)

	prevWAL := message.GetDefaultWALName()
	message.RegisterDefaultWALName(message.WALNameTest)
	t.Cleanup(func() { message.RegisterDefaultWALName(prevWAL) })

	opener, err := registry.MustGetBuilder(
		message.WALNameTest,
		idempotency.NewInterceptorBuilder(),
		redo.NewInterceptorBuilder(),
		lock.NewInterceptorBuilder(),
		replicate.NewInterceptorBuilder(),
		timetick.NewInterceptorBuilder(),
		pkLookupInjectingBuilder{lookup: lookup, inner: shard.NewInterceptorBuilder()},
		partialupdate.NewInterceptorBuilder(),
	).Build()
	require.NoError(t, err)
	t.Cleanup(func() { opener.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	w, err := opener.Open(ctx, &wal.OpenOption{
		Channel:        types.PChannelInfo{Name: pchannel, Term: 1},
		DisableFlusher: true,
	})
	require.NoError(t, err)
	t.Cleanup(func() { w.Close() })
	return w, lookup
}

func pkChainSchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name:    "pk_chain_col",
		Version: 0,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, AutoID: false},
			{FieldID: 101, Name: "val", DataType: schemapb.DataType_Int64},
		},
	}
}

func pkChainInsertV2(vchannel string, colID, partID int64, pks, vals []int64, idemKey ...message.IdempotencyKey) message.MutableMessage {
	rowIDs := make([]int64, len(pks))
	for i := range pks {
		rowIDs[i] = int64(10000 + i)
	}
	var rowMapping *messagespb.RequestRowMapping
	if len(idemKey) > 0 && idemKey[0] != "" {
		offsets := make([]uint32, len(pks))
		for i := range pks {
			offsets[i] = uint32(i)
		}
		rowMapping = &messagespb.RequestRowMapping{RowOffsets: offsets}
	}
	builder := message.NewInsertMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.InsertMessageHeaderV2{
			CollectionId:  colID,
			Partitions:    []*message.PartitionSegmentAssignment{{PartitionId: partID, Rows: uint64(len(pks))}},
			SchemaVersion: proto.Int32(0),
		}).
		WithBody(&message.InsertMessageBody{
			Rows: &message.InsertRows{
				PrimaryKeys:       &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: pks}}},
				RowIdsEncoding:    &message.InsertRows_RowIds{RowIds: &schemapb.LongArray{Data: rowIDs}},
				RequestRowMapping: rowMapping,
				Columns: []*schemapb.FieldData{{
					FieldId: 101,
					Type:    schemapb.DataType_Int64,
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: vals}}},
					},
				}},
			},
		})
	if len(idemKey) > 0 && idemKey[0] != "" {
		builder = builder.WithIdempotencyKey(idemKey[0])
	}
	return builder.MustBuildMutable()
}

// pkChainUpsertV2 builds an Upsert V2 with a default single-partition delete
// effect covering all inserted pks (matching standard Proxy Full Upsert output).
func pkChainUpsertV2(vchannel string, colID, partID int64, pks, vals []int64, idemKey ...message.IdempotencyKey) message.MutableMessage {
	rowIDs := make([]int64, len(pks))
	for i := range pks {
		rowIDs[i] = int64(20000 + i)
	}
	var rowMapping *messagespb.RequestRowMapping
	if len(idemKey) > 0 && idemKey[0] != "" {
		offsets := make([]uint32, len(pks))
		for i := range pks {
			offsets[i] = uint32(i)
		}
		rowMapping = &messagespb.RequestRowMapping{RowOffsets: offsets}
	}
	partEffect := &messagespb.UpsertDeleteEffect{
		Scope:     &messagespb.UpsertDeleteEffect_PartitionId{PartitionId: partID},
		KeySource: &messagespb.UpsertDeleteEffect_PrimaryKeys{PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: pks}}}},
	}
	builder := message.NewUpsertMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.UpsertMessageHeader{
			CollectionId:  colID,
			Partitions:    []*message.PartitionSegmentAssignment{{PartitionId: partID, Rows: uint64(len(pks))}},
			SchemaVersion: proto.Int32(0),
			DeleteRows:    uint64(len(pks)),
		}).
		WithBody(&message.UpsertMessageBody{
			Rows: &message.InsertRows{
				PrimaryKeys:       &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: pks}}},
				RowIdsEncoding:    &message.InsertRows_RowIds{RowIds: &schemapb.LongArray{Data: rowIDs}},
				RequestRowMapping: rowMapping,
				Columns: []*schemapb.FieldData{{
					FieldId: 101,
					Type:    schemapb.DataType_Int64,
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: vals}}},
					},
				}},
			},
			DeleteEffects: []*messagespb.UpsertDeleteEffect{partEffect},
		})
	if len(idemKey) > 0 && idemKey[0] != "" {
		builder = builder.WithIdempotencyKey(idemKey[0])
	}
	return builder.MustBuildMutable()
}

// readWALMessagesUntilTail scans the WAL from the beginning through a freshly
// persisted TimeTick sentinel >= tailTT so callers asserting exact message
// counts catch any unexpected trailing persisted record (such as an un-ignored
// 0-match Delete or leaked duplicate Insert).
func readWALMessagesUntilTail(
	t *testing.T,
	ctx context.Context,
	w wal.WAL,
	vchannel string,
	includeDelete bool,
) []message.ImmutableMessage {
	t.Helper()
	tailTT, err := resource.Resource().TSOAllocator().Allocate(ctx)
	require.NoError(t, err)

	inspector := resource.Resource().TimeTickInspector()
	var msgs []message.ImmutableMessage
	done := make(chan struct{})
	syncDone := make(chan struct{})
	syncExited := make(chan struct{})
	go func() {
		defer close(syncExited)
		inspector.TriggerSync(w.Channel(), true)
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-syncDone:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				inspector.TriggerSync(w.Channel(), true)
			}
		}
	}()
	scanner, err := w.Read(ctx, wal.ReadOption{
		VChannel:      vchannel,
		DeliverPolicy: options.DeliverPolicyAll(),
		MesasgeHandler: msgadaptor.ChanMessageHandler(func() chan message.ImmutableMessage {
			ch := make(chan message.ImmutableMessage, 64)
			go func() {
				defer close(done)
				for m := range ch {
					switch m.MessageType() {
					case message.MessageTypeInsert, message.MessageTypeUpsert:
						msgs = append(msgs, m)
					case message.MessageTypeDelete:
						if includeDelete {
							msgs = append(msgs, m)
						}
					case message.MessageTypeTimeTick:
						if m.IsPersisted() && m.TimeTick() >= tailTT {
							return
						}
					}
				}
			}()
			return ch
		}()),
	})
	require.NoError(t, err)
	select {
	case <-done:
		close(syncDone)
		<-syncExited
		scanner.Close()
	case <-ctx.Done():
		close(syncDone)
		<-syncExited
		scanner.Close()
		<-done
		t.Fatalf("timed out waiting for WAL scan to reach TimeTick >= %d, got %d messages", tailTT, len(msgs))
	}
	return msgs
}

func readWALMessages(t *testing.T, ctx context.Context, w wal.WAL, vchannel string) []message.ImmutableMessage {
	t.Helper()
	return readWALMessagesUntilTail(t, ctx, w, vchannel, false)
}

func TestPKIndexChainInsertPromotionUpsertMergeAndQueryMVCC(t *testing.T) {
	const (
		pchannel = "pk-chain-p0"
		vchannel = "pk-chain-p0_1v0"
		colID    = int64(1)
		partID   = int64(10)
	)
	w := openPKIndexTestWAL(t, pchannel, vchannel)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Create collection.
	createMsg := message.NewCreateCollectionMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&messagespb.CreateCollectionMessageHeader{CollectionId: colID, PartitionIds: []int64{partID}}).
		WithBody(&msgpb.CreateCollectionRequest{CollectionName: "pk_chain_col", CollectionSchema: pkChainSchema()}).
		MustBuildMutable()
	_, err := w.Append(ctx, createMsg)
	require.NoError(t, err)

	inspector := resource.Resource().TimeTickInspector()
	mvccMgr := inspector.MustGetOperator(w.Channel()).MVCCManager()
	waitQueryMVCC := func(minTT uint64) uint64 {
		var transformTT uint64
		require.Eventually(t, func() bool {
			inspector.TriggerSync(w.Channel(), true)
			snap, ready := mvccMgr.QueryMVCC().Snapshot(vchannel, minTT)
			if !ready {
				return false
			}
			transformTT = snap.TransformingTimetick
			return true
		}, 10*time.Second, 10*time.Millisecond)
		return transformTT
	}

	// 1. Insert V2 of brand-new keys [1, 2] stays Insert V2; does not advance TransformingTimetick past res1.
	res1, err := w.Append(ctx, pkChainInsertV2(vchannel, colID, partID, []int64{1, 2}, []int64{10, 20}))
	require.NoError(t, err)
	transformAfterInsert := waitQueryMVCC(res1.TimeTick)
	assert.Less(t, transformAfterInsert, res1.TimeTick, "pure Insert V2 must not advance TransformingTimetick")

	// 2. Upsert V2 of all-absent keys [50, 51] (carrying unconditional PartitionId delete effects)
	// prunes DeleteEffects to empty (DeleteRows=0) without mutating the original message;
	// TimeTick consumes the rewritten Upsert V2 so TransformingTimetick does NOT advance past resAbsent.
	msgAbsent := pkChainUpsertV2(vchannel, colID, partID, []int64{50, 51}, []int64{500, 510})
	resAbsent, err := w.Append(ctx, msgAbsent)
	require.NoError(t, err)
	assert.Equal(t, uint64(2), message.MustAsMutableUpsertMessageV2(msgAbsent).Header().GetDeleteRows(), "caller's original Upsert V2 must remain untouched")
	transformAfterAbsentUpsert := waitQueryMVCC(resAbsent.TimeTick)
	assert.Less(t, transformAfterAbsentUpsert, resAbsent.TimeTick, "pruned zero-delete Upsert V2 must not advance TransformingTimetick")

	// 3. Upsert V2 of overlapping key 2 and absent key 3 prunes absent key 3 and upgrades key 2 to AllPartitions.
	msg2 := pkChainUpsertV2(vchannel, colID, partID, []int64{2, 3}, []int64{21, 31})
	res2, err := w.Append(ctx, msg2)
	require.NoError(t, err)
	assert.Equal(t, uint64(2), message.MustAsMutableUpsertMessageV2(msg2).Header().GetDeleteRows(), "caller's original Upsert V2 must remain untouched")
	transformAfterOverlappingUpsert := waitQueryMVCC(res2.TimeTick)
	assert.GreaterOrEqual(t, transformAfterOverlappingUpsert, res2.TimeTick, "Upsert V2 with surviving delete effects must advance TransformingTimetick")

	// 4. Intra-batch duplicate PK is rejected with PrimaryKeyDuplicate on Insert and InvalidArgument on Upsert.
	_, err = w.Append(ctx, pkChainInsertV2(vchannel, colID, partID, []int64{9, 9}, []int64{90, 91}))
	require.Error(t, err)
	assert.True(t, status.AsStreamingError(err).IsPrimaryKeyDuplicate())

	_, err = w.Append(ctx, pkChainUpsertV2(vchannel, colID, partID, []int64{9, 9}, []int64{90, 91}))
	require.Error(t, err)
	assert.True(t, status.AsStreamingError(err).IsInvalidArgument())

	// 5. Transactional Insert V2 and legacy Insert V1 are rejected as unrecoverable.
	txnMsg := pkChainInsertV2(vchannel, colID, partID, []int64{10}, []int64{100}).WithTxnContext(message.TxnContext{TxnID: 1})
	_, err = w.Append(ctx, txnMsg)
	require.Error(t, err)
	assert.True(t, status.AsStreamingError(err).IsUnrecoverable())

	legacyV1 := message.NewInsertMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&messagespb.InsertMessageHeader{CollectionId: colID, Partitions: []*messagespb.PartitionSegmentAssignment{{PartitionId: partID, Rows: 1}}}).
		WithBody(&msgpb.InsertRequest{}).
		MustBuildMutable()
	_, err = w.Append(ctx, legacyV1)
	require.Error(t, err)
	assert.True(t, status.AsStreamingError(err).IsUnrecoverable())

	// 6. Idempotency retry on a rewritten Upsert V2 returns the original AppendResult without duplicating writes.
	idemKey := message.NewCollectionScopedIdempotencyKey(colID, "pkindex-idem-1")
	res3a, err := w.Append(ctx, pkChainUpsertV2(vchannel, colID, partID, []int64{3}, []int64{32}, idemKey))
	require.NoError(t, err)
	res3b, err := w.Append(ctx, pkChainUpsertV2(vchannel, colID, partID, []int64{3}, []int64{32}, idemKey))
	require.NoError(t, err)
	assert.Equal(t, res3a.MessageID, res3b.MessageID)
	assert.Equal(t, res3a.TimeTick, res3b.TimeTick)

	// 7. Upsert V2 with a single-partition delete effect for [1] (existing) and [4] (absent)
	// replaces the partition-scoped effect with ONLY AllPartitions [1].
	res4, err := w.Append(ctx, pkChainUpsertV2(vchannel, colID, partID, []int64{1, 4}, []int64{11, 41}))
	require.NoError(t, err)
	assert.Greater(t, res4.TimeTick, res3a.TimeTick)

	// Verify exact messages persisted in the WAL/WAB.
	persisted := readWALMessages(t, ctx, w, vchannel)
	require.Len(t, persisted, 5)

	// Msg 0: Insert V2 (no duplicates).
	assert.Equal(t, res1.MessageID, persisted[0].MessageID())
	assert.Equal(t, message.MessageTypeInsert, persisted[0].MessageType())
	assert.Equal(t, message.VersionV2, persisted[0].Version())

	// Msg 1: Pruned all-absent Upsert V2 with DeleteRows=0 and empty DeleteEffects.
	assert.Equal(t, resAbsent.MessageID, persisted[1].MessageID())
	assert.Equal(t, message.MessageTypeUpsert, persisted[1].MessageType())
	uAbsent := message.MustAsImmutableUpsertMessageV2(persisted[1])
	assert.Equal(t, uint64(0), uAbsent.Header().GetDeleteRows())
	bAbsent, err := uAbsent.Body(ctx)
	require.NoError(t, err)
	assert.Empty(t, bAbsent.GetDeleteEffects())
	assert.Equal(t, []int64{500, 510}, bAbsent.GetRows().GetColumns()[0].GetScalars().GetLongData().GetData())

	// Msg 2: Pruned Upsert V2 with ONLY AllPartitions delete [2] (absent key 3 pruned).
	assert.Equal(t, res2.MessageID, persisted[2].MessageID())
	assert.Equal(t, message.MessageTypeUpsert, persisted[2].MessageType())
	u1 := message.MustAsImmutableUpsertMessageV2(persisted[2])
	assert.Equal(t, uint64(1), u1.Header().GetDeleteRows())
	b1, err := u1.Body(ctx)
	require.NoError(t, err)
	require.Len(t, b1.GetDeleteEffects(), 1)
	assert.NotNil(t, b1.GetDeleteEffects()[0].GetAllPartitions())
	assert.Equal(t, []int64{2}, b1.GetDeleteEffects()[0].GetPrimaryKeys().GetIntId().GetData())
	assert.Equal(t, []int64{21, 31}, b1.GetRows().GetColumns()[0].GetScalars().GetLongData().GetData())

	// Msg 3: Idempotent Upsert V2 with AllPartitions delete [3].
	assert.Equal(t, res3a.MessageID, persisted[3].MessageID())
	assert.Equal(t, message.MessageTypeUpsert, persisted[3].MessageType())
	u2 := message.MustAsImmutableUpsertMessageV2(persisted[3])
	assert.Equal(t, uint64(1), u2.Header().GetDeleteRows())

	// Msg 4: Upsert V2 replacing partition-scoped [1, 4] with ONLY AllPartitions [1].
	assert.Equal(t, res4.MessageID, persisted[4].MessageID())
	assert.Equal(t, message.MessageTypeUpsert, persisted[4].MessageType())
	u3 := message.MustAsImmutableUpsertMessageV2(persisted[4])
	assert.Equal(t, uint64(1), u3.Header().GetDeleteRows())
	b3, err := u3.Body(ctx)
	require.NoError(t, err)
	require.Len(t, b3.GetDeleteEffects(), 1)
	assert.NotNil(t, b3.GetDeleteEffects()[0].GetAllPartitions())
	assert.Equal(t, []int64{1}, b3.GetDeleteEffects()[0].GetPrimaryKeys().GetIntId().GetData())
}

func TestPKIndexChainConcurrentSamePKAndFlush(t *testing.T) {
	const (
		pchannel = "pk-chain-conc-p0"
		vchannel = "pk-chain-conc-p0_1v0"
		colID    = int64(1)
		partID   = int64(10)
		writers  = 8
	)
	w := openPKIndexTestWAL(t, pchannel, vchannel)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	createMsg := message.NewCreateCollectionMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&messagespb.CreateCollectionMessageHeader{CollectionId: colID, PartitionIds: []int64{partID}}).
		WithBody(&msgpb.CreateCollectionRequest{CollectionName: "pk_chain_col", CollectionSchema: pkChainSchema()}).
		MustBuildMutable()
	_, err := w.Append(ctx, createMsg)
	require.NoError(t, err)

	// All writers concurrently Upsert the exact same PK=42 while a ManualFlush runs concurrently.
	var wg sync.WaitGroup
	errs := make(chan error, writers+1)
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(v int64) {
			defer wg.Done()
			_, err := w.Append(ctx, pkChainUpsertV2(vchannel, colID, partID, []int64{42}, []int64{v}))
			errs <- err
		}(int64(i))
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		flushMsg := message.NewManualFlushMessageBuilderV2().
			WithVChannel(vchannel).
			WithHeader(&message.ManualFlushMessageHeader{CollectionId: colID}).
			WithBody(&message.ManualFlushMessageBody{}).
			MustBuildMutable()
		_, err := w.Append(ctx, flushMsg)
		errs <- err
	}()
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}

	// Exactly 1 message (the earliest) pruned its DeleteEffects to 0; the remaining writers-1 kept DeleteRows=1.
	persisted := readWALMessages(t, ctx, w, vchannel)
	require.Len(t, persisted, writers)
	zeroDeleteCount := 0
	oneDeleteCount := 0
	for i, m := range persisted {
		require.Equal(t, message.MessageTypeUpsert, m.MessageType())
		u := message.MustAsImmutableUpsertMessageV2(m)
		if u.Header().GetDeleteRows() == 0 {
			zeroDeleteCount++
			assert.Equal(t, 0, i, "only the first Upsert of key 42 may prune DeleteRows to 0")
		} else {
			oneDeleteCount++
			assert.Equal(t, uint64(1), u.Header().GetDeleteRows())
		}
	}
	assert.Equal(t, 1, zeroDeleteCount)
	assert.Equal(t, writers-1, oneDeleteCount)
}

// TestPKIndexChainRecoveryOpenAndReopen exercises the production wiring
// end-to-end: RecoveryStorage recovers and owns the pkindex, opener adapts
// RecoverySnapshot.PKIndex into PKIndexLookup, CreateCollection opens the
// index on the write path, live observe applies persisted writes into Pebble,
// and reopening the WAL replays the WAL to recover the index state.
func TestPKIndexChainRecoveryOpenAndReopen(t *testing.T) {
	const (
		pchannel = "pk-chain-recovery-p0"
		vchannel = "pk-chain-recovery-p0_1v0"
		colID    = int64(1)
		partID   = int64(10)
	)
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
			// Retain the initial checkpoint so Term 2 replays Term 1's WAL
			// (CreateCollection + Inserts) from the beginning.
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

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Term 1: create collection, enable KV primary key index, and insert pk=10 twice.
	opener1, w1 := openWAL(1)
	createMsg := message.NewCreateCollectionMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&messagespb.CreateCollectionMessageHeader{CollectionId: colID, PartitionIds: []int64{partID}}).
		WithBody(&msgpb.CreateCollectionRequest{CollectionName: "pk_chain_col", CollectionSchema: pkChainSchema()}).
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

	_, err = w1.Append(ctx, pkChainInsertV2(vchannel, colID, partID, []int64{10}, []int64{100}))
	require.NoError(t, err)
	_, err = w1.Append(ctx, pkChainUpsertV2(vchannel, colID, partID, []int64{10}, []int64{200}))
	require.NoError(t, err)

	// Wait for RecoveryStorage observe to apply pk=10 into Pebble.
	require.Eventually(t, func() bool {
		ch := env.Manager.GetForTest(pchannel)
		if ch == nil {
			return false
		}
		idx := ch.IndexForTest(vchannel)
		if idx == nil {
			return false
		}
		vals, err := idx.EngineForTest().MultiGet(ctx, [][]byte{dedup.Int64PK(10).Encode()})
		return err == nil && len(vals) == 1 && vals[0] != nil
	}, 10*time.Second, 20*time.Millisecond, "observe must apply pk=10 into the real Pebble engine")

	w1.Close()
	opener1.Close()
	assert.Nil(t, env.Manager.GetForTest(pchannel), "closing WAL releases its PChannelIndexManager")

	// Term 2: reopen WAL. RecoveryStorage replays the WAL from start and rebuilds the index.
	opener2, w2 := openWAL(2)
	defer opener2.Close()
	defer w2.Close()

	// After reopen, Insert of pk=10 is rejected, Upsert of pk=10 keeps DeleteRows=1,
	// while Insert of unseen pk=99 succeeds as Insert V2.
	_, err = w2.Append(ctx, pkChainInsertV2(vchannel, colID, partID, []int64{10}, []int64{250}))
	require.Error(t, err)
	assert.True(t, status.AsStreamingError(err).IsPrimaryKeyDuplicate())
	_, err = w2.Append(ctx, pkChainUpsertV2(vchannel, colID, partID, []int64{10}, []int64{300}))
	require.NoError(t, err)
	_, err = w2.Append(ctx, pkChainInsertV2(vchannel, colID, partID, []int64{99}, []int64{999}))
	require.NoError(t, err)

	// TruncateCollection arms an observe barrier and resets the index in place;
	// an immediate Insert of pk=10 waits for observe to reset and succeeds as Insert V2.
	truncMsg := message.NewTruncateCollectionMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.TruncateCollectionMessageHeader{CollectionId: colID}).
		WithBody(&message.TruncateCollectionMessageBody{}).
		MustBuildMutable()
	_, err = w2.Append(ctx, truncMsg)
	require.NoError(t, err)

	_, err = w2.Append(ctx, pkChainInsertV2(vchannel, colID, partID, []int64{10}, []int64{400}))
	require.NoError(t, err)

	// DropIndex disables deduplication immediately on append.
	dropIdxMsg := message.NewDropIndexMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.DropIndexMessageHeader{
			CollectionId: colID,
			IndexIds:     []int64{200},
			IndexType:    common.KVIndexType,
		}).
		WithBody(&message.DropIndexMessageBody{}).
		MustBuildMutable()
	_, err = w2.Append(ctx, dropIdxMsg)
	require.NoError(t, err)

	// Duplicate pk=10 after DropIndex must pass through as Insert V2.
	_, err = w2.Append(ctx, pkChainInsertV2(vchannel, colID, partID, []int64{10}, []int64{500}))
	require.NoError(t, err)

	persisted := readWALMessages(t, ctx, w2, vchannel)
	require.Len(t, persisted, 6)
	assert.Equal(t, message.MessageTypeInsert, persisted[0].MessageType(), "term 1 first pk=10")
	assert.Equal(t, message.MessageTypeUpsert, persisted[1].MessageType(), "term 1 second pk=10 upsert")
	assert.Equal(t, uint64(1), message.MustAsImmutableUpsertMessageV2(persisted[1]).Header().GetDeleteRows())
	assert.Equal(t, message.MessageTypeUpsert, persisted[2].MessageType(), "term 2 pk=10 upsert after recovery replay")
	assert.Equal(t, uint64(1), message.MustAsImmutableUpsertMessageV2(persisted[2]).Header().GetDeleteRows())
	assert.Equal(t, message.MessageTypeInsert, persisted[3].MessageType(), "term 2 new pk=99 stays Insert V2")
	assert.Equal(t, message.MessageTypeInsert, persisted[4].MessageType(), "after truncate pk=10 stays Insert V2")
	assert.Equal(t, message.MessageTypeInsert, persisted[5].MessageType(), "after DropIndex duplicate pk=10 stays Insert V2")
}

// TestPKIndexChainRecoveryWithManifestCheckpointAndWALDelta verifies the joint
// restart contract: Term 1 persists a committed PKIndex SST manifest and
// advances the WAL recovery checkpoint past pk=10, then appends an uncommitted
// WAL delta (pk=20) after the manifest checkpoint. Term 2 cold-starts from an
// empty local PKIndex directory using the persisted checkpoint > 0, downloads
// and installs the committed SST manifest (covering pk=10) while replaying the
// post-checkpoint WAL delta (covering pk=20), and promotes both on new writes
// while leaving unseen pk=99 as Insert V2.
func TestPKIndexChainRecoveryWithManifestCheckpointAndWALDelta(t *testing.T) {
	const (
		pchannel = "pk-chain-manifest-delta-p0"
		vchannel = "pk-chain-manifest-delta-p0_1v0"
		colID    = int64(1)
		partID   = int64(10)
	)
	walimplstest.Reset()
	paramtable.Init()
	params := paramtable.Get()
	params.Save(params.StreamingCfg.WALWriteAheadBufferKeepalive.Key, "500ms")
	params.Save(params.StreamingCfg.WALWriteAheadBufferCapacity.Key, "10k")
	params.Save(params.StreamingCfg.WALRecoveryPersistInterval.Key, "50ms")
	t.Cleanup(func() {
		params.Reset(params.StreamingCfg.WALRecoveryPersistInterval.Key)
	})

	shared := engine.NewSharedResources(engine.SharedConfig{CacheBytes: 8 << 20})
	t.Cleanup(shared.Release)
	var nextID atomic.Int64
	nextID.Store(2000)
	store := snpkindex.NewFakeStore()
	committer := snpkindex.NewFakeCommitter()
	committer.SetAssignedTerm(1)
	sched := nodescheduler.New(2)
	t.Cleanup(sched.Close)
	pkParams := snpkindex.Params{
		ReuploadAfter: time.Hour,
		ActiveBytes:   math.MaxUint64,
		TailBytes:     math.MaxUint64,
		SoftWatermark: math.MaxUint64,
		BackoffBase:   time.Millisecond,
		MaxBackoff:    10 * time.Millisecond,
		StallTimeout:  time.Hour,
	}
	newMgr := func(root string) *snpkindex.Manager {
		mgr := snpkindex.NewManager(snpkindex.ManagerConfig{
			Root:            root,
			Shared:          shared,
			AllocID:         func(context.Context) (int64, error) { return nextID.Add(1), nil },
			Store:           store,
			StorageRootPath: "root",
			Committer:       committer,
			Sched:           sched,
			Params:          func() snpkindex.Params { return pkParams },
		})
		t.Cleanup(mgr.Close)
		return mgr
	}

	rc := idalloc.NewMockRootCoordClient(t)
	rc.EXPECT().GetPChannelInfo(mock.Anything, mock.Anything).Return(&rootcoordpb.GetPChannelInfoResponse{}, nil).Maybe()
	rc.EXPECT().AllocSegment(mock.Anything, mock.Anything).Return(&datapb.AllocSegmentResponse{Status: merr.Success()}, nil).Maybe()
	rc.EXPECT().SaveBinlogPaths(mock.Anything, mock.Anything).Return(merr.Success(), nil).Maybe()

	var catalogMu sync.Mutex
	var savedCheckpoint *streamingpb.WALCheckpoint
	savedVChannels := make(map[string]*streamingpb.VChannelMeta)
	savedSegments := make(map[int64]*streamingpb.SegmentAssignmentMeta)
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
	catalog.EXPECT().ListSegmentAssignment(mock.Anything, mock.Anything).RunAndReturn(func(context.Context, string) ([]*streamingpb.SegmentAssignmentMeta, error) {
		catalogMu.Lock()
		defer catalogMu.Unlock()
		out := make([]*streamingpb.SegmentAssignmentMeta, 0, len(savedSegments))
		for _, seg := range savedSegments {
			out = append(out, proto.Clone(seg).(*streamingpb.SegmentAssignmentMeta))
		}
		return out, nil
	}).Maybe()
	catalog.EXPECT().ListVChannel(mock.Anything, mock.Anything).RunAndReturn(func(context.Context, string) ([]*streamingpb.VChannelMeta, error) {
		catalogMu.Lock()
		defer catalogMu.Unlock()
		out := make([]*streamingpb.VChannelMeta, 0, len(savedVChannels))
		for _, vc := range savedVChannels {
			out = append(out, proto.Clone(vc).(*streamingpb.VChannelMeta))
		}
		return out, nil
	}).Maybe()
	catalog.EXPECT().GetSalvageCheckpoint(mock.Anything, mock.Anything).Return(nil, nil).Maybe()
	catalog.EXPECT().SaveRecoverySnapshot(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, _ string, snap *metastore.WALRecoverySnapshot) error {
		catalogMu.Lock()
		defer catalogMu.Unlock()
		if snap == nil {
			return nil
		}
		if snap.ConsumeCheckpoint != nil {
			savedCheckpoint = proto.Clone(snap.ConsumeCheckpoint).(*streamingpb.WALCheckpoint)
		}
		for k, v := range snap.VChannels {
			savedVChannels[k] = proto.Clone(v).(*streamingpb.VChannelMeta)
		}
		for k, v := range snap.VChannelBaseMetas {
			base := proto.Clone(v).(*streamingpb.VChannelMeta)
			if prev := savedVChannels[k]; prev != nil && prev.GetCollectionInfo() != nil &&
				base.GetCollectionInfo() != nil && len(base.GetCollectionInfo().GetSchemas()) == 0 {
				base.CollectionInfo.Schemas = prev.GetCollectionInfo().GetSchemas()
			}
			savedVChannels[k] = base
		}
		for k, v := range snap.SegmentAssignments {
			savedSegments[k] = proto.Clone(v).(*streamingpb.SegmentAssignmentMeta)
		}
		return nil
	}).Maybe()

	chunkMgr := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	initResources := func(mgr *snpkindex.Manager) {
		fMixCoordClient := syncutil.NewFuture[internaltypes.MixCoordClient]()
		fMixCoordClient.Set(rc)
		resource.InitForTest(
			t,
			resource.OptMixCoordClient(fMixCoordClient),
			resource.OptStreamingNodeCatalog(catalog),
			resource.OptChunkManager(chunkMgr),
			resource.OptPKIndexManager(mgr),
		)
	}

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

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Term 1: create collection and insert pk=10, then hand over PKIndex to
	// commit an SST manifest covering pk=10 and persist VChannelMeta.
	mgr1 := newMgr(t.TempDir())
	initResources(mgr1)
	opener1, w1 := openWAL(1)
	createMsg := message.NewCreateCollectionMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&messagespb.CreateCollectionMessageHeader{CollectionId: colID, PartitionIds: []int64{partID}}).
		WithBody(&msgpb.CreateCollectionRequest{CollectionName: "pk_chain_manifest_col", CollectionSchema: pkChainSchema()}).
		MustBuildMutable()
	_, err := w1.Append(ctx, createMsg)
	require.NoError(t, err)

	const indexID = int64(200)
	createIdxMsg := message.NewCreateIndexMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.CreateIndexMessageHeader{
			CollectionId: colID,
			FieldId:      100,
			IndexId:      indexID,
			IndexType:    common.KVIndexType,
		}).
		WithBody(&message.CreateIndexMessageBody{}).
		MustBuildMutable()
	_, err = w1.Append(ctx, createIdxMsg)
	require.NoError(t, err)

	ins10Res, err := w1.Append(ctx, pkChainInsertV2(vchannel, colID, partID, []int64{10}, []int64{100}))
	require.NoError(t, err)

	// Wait for observe to apply pk=10 into Pebble and for RecoveryStorage to
	// persist VChannelMeta, then request a PKIndex handover to commit an SST
	// manifest covering pk=10.
	require.Eventually(t, func() bool {
		ch := mgr1.GetForTest(pchannel)
		if ch == nil {
			return false
		}
		idx := ch.IndexForTest(vchannel)
		if idx == nil {
			return false
		}
		vals, err := idx.EngineForTest().MultiGet(ctx, [][]byte{dedup.Int64PK(10).Encode()})
		if err != nil || len(vals) != 1 || vals[0] == nil {
			return false
		}
		catalogMu.Lock()
		defer catalogMu.Unlock()
		return len(savedVChannels) == 1 &&
			savedVChannels[vchannel].GetCollectionInfo().GetPkIndex() != nil &&
			savedCheckpoint != nil
	}, 10*time.Second, 20*time.Millisecond, "observe must apply pk=10 and persist VChannelMeta")

	// Request a PKIndex handover covering pk=10 and append pk=11 so the next
	// persisted TimeTick wakes the handover driver without triggering an L1
	// segment binlog flush (which walimplstest does not support).
	mgr1.GetForTest(pchannel).RequestFlush(vchannel, ins10Res.TimeTick)
	_, err = w1.Append(ctx, pkChainInsertV2(vchannel, colID, partID, []int64{11}, []int64{110}))
	require.NoError(t, err)

	var manifestTT uint64
	require.Eventually(t, func() bool {
		answers, err := committer.GetRecoveryManifests(ctx, []snpkindex.VChannelRef{{CollectionID: colID, IndexID: indexID, VChannel: vchannel}})
		if err != nil || len(answers) != 1 || !answers[0].Found {
			return false
		}
		view, err := committer.ReadManifest(ctx, answers[0].BodyKey)
		if err != nil || view.CheckpointTimeTick < ins10Res.TimeTick || len(view.SSTs) == 0 {
			return false
		}
		manifestTT = view.CheckpointTimeTick
		return true
	}, 15*time.Second, 20*time.Millisecond, "handover must commit an SST manifest covering pk=10")

	// Append an uncommitted WAL delta (pk=20) strictly after the manifest
	// checkpoint. No second handover runs, so pk=20 lives only in WAL while
	// pk=10 lives in the committed SST manifest before the checkpoint.
	ins20Res, err := w1.Append(ctx, pkChainInsertV2(vchannel, colID, partID, []int64{20}, []int64{200}))
	require.NoError(t, err)
	require.Greater(t, ins20Res.TimeTick, manifestTT)

	require.Eventually(t, func() bool {
		ch := mgr1.GetForTest(pchannel)
		if ch == nil {
			return false
		}
		idx := ch.IndexForTest(vchannel)
		if idx == nil {
			return false
		}
		vals, err := idx.EngineForTest().MultiGet(ctx, [][]byte{dedup.Int64PK(20).Encode()})
		return err == nil && len(vals) == 1 && vals[0] != nil
	}, 10*time.Second, 20*time.Millisecond, "observe must apply post-checkpoint delta pk=20")

	answers, err := committer.GetRecoveryManifests(ctx, []snpkindex.VChannelRef{{CollectionID: colID, IndexID: indexID, VChannel: vchannel}})
	require.NoError(t, err)
	require.Len(t, answers, 1)
	require.True(t, answers[0].Found)
	assert.Equal(t, int64(1), answers[0].Version, "no second handover should have committed pk=20")

	w1.Close()
	opener1.Close()
	mgr1.Close()

	// Advance the persisted WAL checkpoint to manifestTT (starting at
	// ins10Res.MessageID; RecoveryStorage skips messages with tt <= manifestTT,
	// so Term 2 replays only the uncommitted post-checkpoint WAL delta pk=20
	// and never replays CreateCollection or pk=10).
	catalogMu.Lock()
	savedCheckpoint = &streamingpb.WALCheckpoint{
		MessageId:     ins10Res.MessageID.IntoProto(),
		TimeTick:      manifestTT,
		RecoveryMagic: savedCheckpoint.GetRecoveryMagic(),
	}
	catalogMu.Unlock()

	// Term 2: cold-start with a brand-new empty local PKIndex directory so
	// pk=10 must be downloaded and installed from the committed SST manifest
	// while pk=20 must be recovered from the post-checkpoint WAL delta.
	committer.SetAssignedTerm(2)
	mgr2 := newMgr(t.TempDir())
	initResources(mgr2)
	opener2, w2 := openWAL(2)
	defer opener2.Close()
	defer w2.Close()

	_, err = w2.Append(ctx, pkChainInsertV2(vchannel, colID, partID, []int64{10}, []int64{250}))
	require.Error(t, err)
	assert.True(t, status.AsStreamingError(err).IsPrimaryKeyDuplicate())
	_, err = w2.Append(ctx, pkChainInsertV2(vchannel, colID, partID, []int64{20}, []int64{350}))
	require.Error(t, err)
	assert.True(t, status.AsStreamingError(err).IsPrimaryKeyDuplicate())

	_, err = w2.Append(ctx, pkChainUpsertV2(vchannel, colID, partID, []int64{10}, []int64{300}))
	require.NoError(t, err)
	_, err = w2.Append(ctx, pkChainUpsertV2(vchannel, colID, partID, []int64{20}, []int64{400}))
	require.NoError(t, err)
	_, err = w2.Append(ctx, pkChainUpsertV2(vchannel, colID, partID, []int64{99}, []int64{999}))
	require.NoError(t, err)

	// WAL contains: Term 1 Insert(10), Term 1 Insert(11), Term 1 Insert(20),
	// Term 2 Upsert(10, DeleteRows=1), Term 2 Upsert(20, DeleteRows=1), Term 2 Upsert(99, DeleteRows=0).
	persisted := readWALMessages(t, ctx, w2, vchannel)
	require.Len(t, persisted, 6)
	assert.Equal(t, message.MessageTypeInsert, persisted[0].MessageType(), "term 1 pk=10")
	assert.Equal(t, message.MessageTypeInsert, persisted[1].MessageType(), "term 1 pk=11")
	assert.Equal(t, message.MessageTypeInsert, persisted[2].MessageType(), "term 1 uncommitted delta pk=20")
	assert.Equal(t, message.MessageTypeUpsert, persisted[3].MessageType(), "term 2 pk=10 matched installed SST manifest")
	assert.Equal(t, uint64(1), message.MustAsImmutableUpsertMessageV2(persisted[3]).Header().GetDeleteRows())
	assert.Equal(t, message.MessageTypeUpsert, persisted[4].MessageType(), "term 2 pk=20 matched post-checkpoint WAL delta replay")
	assert.Equal(t, uint64(1), message.MustAsImmutableUpsertMessageV2(persisted[4]).Header().GetDeleteRows())
	assert.Equal(t, message.MessageTypeUpsert, persisted[5].MessageType(), "term 2 unseen pk=99 pruned to zero delete rows")
	assert.Equal(t, uint64(0), message.MustAsImmutableUpsertMessageV2(persisted[5]).Header().GetDeleteRows())
}

// TestPKIndexChainFencedHandoverKeepsWALWritable verifies that when a
// cooperative WAL transfer bumps the assigned writer term before sealing the
// old writer, a fenced PKIndex handover stops manifest publication and keeps
// the LastAcked checkpoint constraint without marking the WAL unavailable.
func TestPKIndexChainFencedHandoverKeepsWALWritable(t *testing.T) {
	const (
		pchannel = "pk-chain-fenced-p0"
		vchannel = "pk-chain-fenced-p0_1v0"
		colID    = int64(1)
		partID   = int64(10)
	)
	walimplstest.Reset()
	paramtable.Init()
	params := paramtable.Get()
	params.Save(params.StreamingCfg.WALWriteAheadBufferKeepalive.Key, "500ms")
	params.Save(params.StreamingCfg.WALWriteAheadBufferCapacity.Key, "10k")

	shared := engine.NewSharedResources(engine.SharedConfig{CacheBytes: 8 << 20})
	t.Cleanup(shared.Release)
	var nextID atomic.Int64
	nextID.Store(3000)
	store := snpkindex.NewFakeStore()
	committer := snpkindex.NewFakeCommitter()
	committer.SetAssignedTerm(1)
	sched := nodescheduler.New(2)
	t.Cleanup(sched.Close)
	pkParams := snpkindex.Params{
		ReuploadAfter: time.Hour,
		ActiveBytes:   math.MaxUint64,
		TailBytes:     math.MaxUint64,
		SoftWatermark: math.MaxUint64,
		BackoffBase:   time.Millisecond,
		MaxBackoff:    10 * time.Millisecond,
		StallTimeout:  time.Hour,
	}
	mgr := snpkindex.NewManager(snpkindex.ManagerConfig{
		Root:            t.TempDir(),
		Shared:          shared,
		AllocID:         func(context.Context) (int64, error) { return nextID.Add(1), nil },
		Store:           store,
		StorageRootPath: "root",
		Committer:       committer,
		Sched:           sched,
		Params:          func() snpkindex.Params { return pkParams },
	})
	t.Cleanup(mgr.Close)

	rc := idalloc.NewMockRootCoordClient(t)
	rc.EXPECT().GetPChannelInfo(mock.Anything, mock.Anything).Return(&rootcoordpb.GetPChannelInfoResponse{}, nil).Maybe()
	rc.EXPECT().AllocSegment(mock.Anything, mock.Anything).Return(&datapb.AllocSegmentResponse{Status: merr.Success()}, nil).Maybe()
	rc.EXPECT().SaveBinlogPaths(mock.Anything, mock.Anything).Return(merr.Success(), nil).Maybe()

	catalog := mock_metastore.NewMockStreamingNodeCataLog(t)
	queryViewsPatch := mockey.Mock((*mock_metastore.MockStreamingNodeCataLog).ListQueryViews).Return(nil, nil).Build()
	t.Cleanup(func() { queryViewsPatch.UnPatch() })
	catalog.EXPECT().GetConsumeCheckpoint(mock.Anything, mock.Anything).Return(nil, nil).Maybe()
	catalog.EXPECT().ListSegmentAssignment(mock.Anything, mock.Anything).Return(nil, nil).Maybe()
	catalog.EXPECT().ListVChannel(mock.Anything, mock.Anything).Return(nil, nil).Maybe()
	catalog.EXPECT().GetSalvageCheckpoint(mock.Anything, mock.Anything).Return(nil, nil).Maybe()
	catalog.EXPECT().SaveRecoverySnapshot(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()

	fMixCoordClient := syncutil.NewFuture[internaltypes.MixCoordClient]()
	fMixCoordClient.Set(rc)
	resource.InitForTest(
		t,
		resource.OptMixCoordClient(fMixCoordClient),
		resource.OptStreamingNodeCatalog(catalog),
		resource.OptChunkManager(storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))),
		resource.OptPKIndexManager(mgr),
	)

	prevWAL := message.GetDefaultWALName()
	message.RegisterDefaultWALName(message.WALNameTest)
	t.Cleanup(func() { message.RegisterDefaultWALName(prevWAL) })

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
	defer opener.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	w, err := opener.Open(ctx, &wal.OpenOption{
		Channel:        types.PChannelInfo{Name: pchannel, Term: 1},
		DisableFlusher: true,
	})
	require.NoError(t, err)
	defer w.Close()

	createMsg := message.NewCreateCollectionMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&messagespb.CreateCollectionMessageHeader{CollectionId: colID, PartitionIds: []int64{partID}}).
		WithBody(&msgpb.CreateCollectionRequest{CollectionName: "pk_chain_fenced_col", CollectionSchema: pkChainSchema()}).
		MustBuildMutable()
	_, err = w.Append(ctx, createMsg)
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
	_, err = w.Append(ctx, createIdxMsg)
	require.NoError(t, err)

	ins10Res, err := w.Append(ctx, pkChainInsertV2(vchannel, colID, partID, []int64{10}, []int64{100}))
	require.NoError(t, err)

	// Simulate streamingcoord persisting the next writer term (2) while the
	// source writer (term 1) is still serving writes awaiting Seal.
	committer.SetAssignedTerm(2)

	nodeID := paramtable.GetStringNodeID()
	fencedCounter := metrics.StreamingNodePKIndexHandoverFailuresTotal.WithLabelValues(nodeID, "commit", "fenced")
	beforeFenced := testutil.ToFloat64(fencedCounter)

	ch := mgr.GetForTest(pchannel)
	require.NotNil(t, ch)
	ch.RequestFlush(vchannel, ins10Res.TimeTick)
	_, err = w.Append(ctx, pkChainInsertV2(vchannel, colID, partID, []int64{11}, []int64{110}))
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		return testutil.ToFloat64(fencedCounter) >= beforeFenced+1
	}, 10*time.Second, 20*time.Millisecond, "handover must observe ErrFenced after term advances")

	// Recovery may have read LastAcked while the index was clean. It cannot
	// move backwards, but it must stay below the first uncommitted insert.
	assert.Less(t, ch.LastAcked(), ins10Res.TimeTick)
	idx := ch.IndexForTest(vchannel)
	require.NotNil(t, idx)
	assert.Zero(t, idx.LastCommittedTimeTick(), "the fenced handover must not commit the index")

	// The source writer must remain writable until Seal.
	_, err = w.Append(ctx, pkChainUpsertV2(vchannel, colID, partID, []int64{10}, []int64{200}))
	require.NoError(t, err, "fenced PKIndex handover must not mark the WAL unavailable")
	_, err = w.Append(ctx, pkChainInsertV2(vchannel, colID, partID, []int64{99}, []int64{999}))
	require.NoError(t, err, "source WAL must stay writable until Seal")

	persisted := readWALMessages(t, ctx, w, vchannel)
	require.Len(t, persisted, 4)
	assert.Equal(t, message.MessageTypeInsert, persisted[0].MessageType(), "first pk=10")
	assert.Equal(t, message.MessageTypeInsert, persisted[1].MessageType(), "pk=11")
	assert.Equal(t, message.MessageTypeUpsert, persisted[2].MessageType(), "duplicate pk=10 still carries AllPartitions delete after fenced handover")
	assert.Equal(t, uint64(1), message.MustAsImmutableUpsertMessageV2(persisted[2]).Header().GetDeleteRows())
	assert.Equal(t, message.MessageTypeInsert, persisted[3].MessageType(), "new pk=99 stays Insert V2")
}

func pkChainDeleteV1(vchannel string, colID, partID int64, pks []int64) message.MutableMessage {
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

// TestPKIndexChainMultiWaveAutocommitDeleteEndToEnd exercises sequential
// multi-wave autocommit Deletes on a pkindex-enabled vchannel backed by real
// RecoveryStorage + Pebble snpkindex.Manager:
//   - Insert PKs [1, 2, 3] in P1 and [4] in P2.
//   - Wave 0: AllPartitions autocommit Delete [1, 2] -> full-match [1, 2] persisted.
//   - Wave 1: AllPartitions autocommit Delete [2, 3] (cross-wave dup PK 2) -> PK 2
//     already deleted by Wave 0, pruned to [3] before WAL append.
//   - Wave 2: Single-partition autocommit Delete(P1, [4]) -> verified as a
//     0-match no-op (PK 4 lives in P2), returning IgnoreOperation without writing to WAL.
//   - Wave 3: AllPartitions autocommit Delete [1, 2, 999] -> all absent, returning
//     IgnoreOperation without writing to WAL.
//   - After observe finishes: pkindex engine holds only PK 4; re-inserting PK 1
//     stays Insert V2 while re-inserting PK 4 promotes to Upsert V2.
//   - Verify zero BeginTxn/CommitTxn/RollbackTxn/Txn records in both consumer WAL
//     and raw physical walimplstest log, and persisted Delete bodies match strictly.
func TestPKIndexChainMultiWaveAutocommitDeleteEndToEnd(t *testing.T) {
	const (
		pchannel = "pk-chain-multiwave-del-p0"
		vchannel = "pk-chain-multiwave-del-p0_1v0"
		colID    = int64(1)
		part1    = int64(10)
		part2    = int64(20)
	)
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

	catalog := mock_metastore.NewMockStreamingNodeCataLog(t)
	queryViewsPatch := mockey.Mock((*mock_metastore.MockStreamingNodeCataLog).ListQueryViews).Return(nil, nil).Build()
	t.Cleanup(func() { queryViewsPatch.UnPatch() })
	catalog.EXPECT().GetConsumeCheckpoint(mock.Anything, mock.Anything).Return(nil, nil).Maybe()
	catalog.EXPECT().ListSegmentAssignment(mock.Anything, mock.Anything).Return(nil, nil).Maybe()
	catalog.EXPECT().ListVChannel(mock.Anything, mock.Anything).Return(nil, nil).Maybe()
	catalog.EXPECT().GetSalvageCheckpoint(mock.Anything, mock.Anything).Return(nil, nil).Maybe()
	catalog.EXPECT().SaveRecoverySnapshot(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()

	fMixCoordClient := syncutil.NewFuture[internaltypes.MixCoordClient]()
	fMixCoordClient.Set(rc)
	resource.InitForTest(
		t,
		resource.OptMixCoordClient(fMixCoordClient),
		resource.OptStreamingNodeCatalog(catalog),
		resource.OptChunkManager(storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))),
		resource.OptPKIndexManager(env.Manager),
	)
	t.Cleanup(func() { resource.Resource().TimeTickInspector().Close() })

	prevWAL := message.GetDefaultWALName()
	message.RegisterDefaultWALName(message.WALNameTest)
	t.Cleanup(func() { message.RegisterDefaultWALName(prevWAL) })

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
	t.Cleanup(func() { opener.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	w, err := opener.Open(ctx, &wal.OpenOption{
		Channel:        types.PChannelInfo{Name: pchannel, Term: 1},
		DisableFlusher: true,
	})
	require.NoError(t, err)
	t.Cleanup(func() { w.Close() })

	// Create collection with two partitions and enable KV primary key index.
	createMsg := message.NewCreateCollectionMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&messagespb.CreateCollectionMessageHeader{CollectionId: colID, PartitionIds: []int64{part1, part2}}).
		WithBody(&msgpb.CreateCollectionRequest{CollectionName: "pk_chain_multiwave_del_col", CollectionSchema: pkChainSchema()}).
		MustBuildMutable()
	_, err = w.Append(ctx, createMsg)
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
	_, err = w.Append(ctx, createIdxMsg)
	require.NoError(t, err)

	// Insert PKs [1, 2, 3] into P1 and [4] into P2.
	_, err = w.Append(ctx, pkChainInsertV2(vchannel, colID, part1, []int64{1, 2, 3}, []int64{10, 20, 30}))
	require.NoError(t, err)
	_, err = w.Append(ctx, pkChainInsertV2(vchannel, colID, part2, []int64{4}, []int64{40}))
	require.NoError(t, err)

	// Multi-wave autocommit Deletes (no WAL txn).
	wave0Res, err := w.Append(ctx, pkChainDeleteV1(vchannel, colID, common.AllPartitionsID, []int64{1, 2}))
	require.NoError(t, err)

	wave1Res, err := w.Append(ctx, pkChainDeleteV1(vchannel, colID, common.AllPartitionsID, []int64{2, 3}))
	require.NoError(t, err)
	assert.Greater(t, wave1Res.TimeTick, wave0Res.TimeTick)

	// Wave 2: Single-partition Delete(P1, [4]) where PK 4 is in P2 -> 0-match IgnoreOperation.
	_, err = w.Append(ctx, pkChainDeleteV1(vchannel, colID, part1, []int64{4}))
	require.Error(t, err)
	assert.True(t, status.AsStreamingError(err).IsIgnoredOperation())

	// Wave 3: AllPartitions Delete([1, 2, 999]) where all PKs are deleted or never existed -> 0-match IgnoreOperation.
	_, err = w.Append(ctx, pkChainDeleteV1(vchannel, colID, common.AllPartitionsID, []int64{1, 2, 999}))
	require.Error(t, err)
	assert.True(t, status.AsStreamingError(err).IsIgnoredOperation())

	inspector := resource.Resource().TimeTickInspector()

	// Wait for RecoveryStorage observe to apply inserts and persisted Delete waves into Pebble.
	require.Eventually(t, func() bool {
		inspector.TriggerSync(w.Channel(), true)
		ch := env.Manager.GetForTest(pchannel)
		if ch == nil || ch.LastObserved() < wave1Res.TimeTick {
			return false
		}
		idx := ch.IndexForTest(vchannel)
		if idx == nil || dedup.InflightLenForTest(idx.Decider()) != 0 {
			return false
		}
		vals, err := idx.EngineForTest().MultiGet(ctx, [][]byte{
			dedup.Int64PK(1).Encode(),
			dedup.Int64PK(2).Encode(),
			dedup.Int64PK(3).Encode(),
			dedup.Int64PK(4).Encode(),
		})
		if err != nil || len(vals) != 4 {
			return false
		}
		return vals[0] == nil && vals[1] == nil && vals[2] == nil && vals[3] != nil
	}, 10*time.Second, 20*time.Millisecond, "observe must apply multi-wave AllPartitions deletes into the pkindex engine")

	// Verify subsequent writes see the updated pkindex state:
	// PK 1 was deleted (Insert succeeds as Insert V2); PK 4 survived 0-match single-partition delete (Insert rejects, Upsert overwrites with DeleteRows=1).
	reins1Res, err := w.Append(ctx, pkChainInsertV2(vchannel, colID, part1, []int64{1}, []int64{100}))
	require.NoError(t, err)
	_, err = w.Append(ctx, pkChainInsertV2(vchannel, colID, part2, []int64{4}, []int64{400}))
	require.Error(t, err)
	assert.True(t, status.AsStreamingError(err).IsPrimaryKeyDuplicate())
	reins4Res, err := w.Append(ctx, pkChainUpsertV2(vchannel, colID, part2, []int64{4}, []int64{400}))
	require.NoError(t, err)

	postCheckTT, err := resource.Resource().TSOAllocator().Allocate(ctx)
	require.NoError(t, err)

	// Scan consumer-visible WAL stream up to a persisted TimeTick >= postCheckTT.
	var dmlMsgs []message.ImmutableMessage
	var txnMsgCount int
	scanDone := make(chan struct{})
	syncDone := make(chan struct{})
	go func() {
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-syncDone:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				inspector.TriggerSync(w.Channel(), true)
			}
		}
	}()
	scanner, err := w.Read(ctx, wal.ReadOption{
		VChannel:      vchannel,
		DeliverPolicy: options.DeliverPolicyAll(),
		MesasgeHandler: msgadaptor.ChanMessageHandler(func() chan message.ImmutableMessage {
			ch := make(chan message.ImmutableMessage, 64)
			go func() {
				defer close(scanDone)
				for m := range ch {
					switch m.MessageType() {
					case message.MessageTypeBeginTxn, message.MessageTypeCommitTxn, message.MessageTypeRollbackTxn, message.MessageTypeTxn:
						txnMsgCount++
					case message.MessageTypeInsert, message.MessageTypeUpsert, message.MessageTypeDelete:
						dmlMsgs = append(dmlMsgs, m)
					case message.MessageTypeTimeTick:
						if m.IsPersisted() && m.TimeTick() >= postCheckTT {
							return
						}
					}
				}
			}()
			return ch
		}()),
	})
	require.NoError(t, err)
	select {
	case <-scanDone:
		close(syncDone)
		scanner.Close()
	case <-ctx.Done():
		close(syncDone)
		scanner.Close()
		<-scanDone
		t.Fatalf("timed out waiting for WAL scan to reach TimeTick >= %d", postCheckTT)
	}

	assert.Zero(t, txnMsgCount, "WAL consumer stream must contain zero BeginTxn/CommitTxn/RollbackTxn/Txn messages")
	require.Len(t, dmlMsgs, 6, "WAL must contain 2 initial Inserts + 2 persisted autocommit Delete waves + 2 follow-up writes")

	assert.Equal(t, message.MessageTypeInsert, dmlMsgs[0].MessageType())
	assert.Equal(t, message.MessageTypeInsert, dmlMsgs[1].MessageType())

	// Wave 0 persisted Delete: autocommit, AllPartitions [1, 2].
	require.Equal(t, message.MessageTypeDelete, dmlMsgs[2].MessageType())
	assert.Equal(t, wave0Res.MessageID, dmlMsgs[2].MessageID())
	assert.Nil(t, dmlMsgs[2].TxnContext())
	delWave0 := message.MustAsImmutableDeleteMessageV1(dmlMsgs[2])
	assert.Equal(t, uint64(2), delWave0.Header().GetRows())
	bodyWave0, err := delWave0.Body(ctx)
	require.NoError(t, err)
	assert.Equal(t, common.AllPartitionsID, bodyWave0.GetPartitionID())
	assert.Equal(t, []int64{1, 2}, bodyWave0.GetPrimaryKeys().GetIntId().GetData())

	// Wave 1 persisted Delete: autocommit, AllPartitions [2, 3] pruned to [3] (PK 2 already deleted in Wave 0).
	require.Equal(t, message.MessageTypeDelete, dmlMsgs[3].MessageType())
	assert.Equal(t, wave1Res.MessageID, dmlMsgs[3].MessageID())
	assert.Nil(t, dmlMsgs[3].TxnContext())
	delWave1 := message.MustAsImmutableDeleteMessageV1(dmlMsgs[3])
	assert.Equal(t, uint64(1), delWave1.Header().GetRows())
	bodyWave1, err := delWave1.Body(ctx)
	require.NoError(t, err)
	assert.Equal(t, common.AllPartitionsID, bodyWave1.GetPartitionID())
	assert.Equal(t, []int64{3}, bodyWave1.GetPrimaryKeys().GetIntId().GetData())

	// Post-delete re-writes: PK 1 stays Insert V2; PK 4 upserts with DeleteRows=1.
	assert.Equal(t, reins1Res.MessageID, dmlMsgs[4].MessageID())
	assert.Equal(t, message.MessageTypeInsert, dmlMsgs[4].MessageType(), "re-insert of AllPartitions-deleted PK 1 stays Insert V2")
	assert.Equal(t, reins4Res.MessageID, dmlMsgs[5].MessageID())
	assert.Equal(t, message.MessageTypeUpsert, dmlMsgs[5].MessageType(), "upsert of surviving PK 4 carries DeleteRows=1")
	assert.Equal(t, uint64(1), message.MustAsImmutableUpsertMessageV2(dmlMsgs[5]).Header().GetDeleteRows())

	// Also verify the raw physical WAL log contains zero BeginTxn/CommitTxn/RollbackTxn records.
	rawOpener, err := walimplsregistry.MustGetBuilder(message.WALNameTest).Build()
	require.NoError(t, err)
	defer rawOpener.Close()
	rawWAL, err := rawOpener.Open(ctx, &walimpls.OpenOption{
		Channel: types.PChannelInfo{Name: pchannel, Term: 1, AccessMode: types.AccessModeRO},
	})
	require.NoError(t, err)
	defer rawWAL.Close()
	rawScanner, err := rawWAL.Read(ctx, walimpls.ReadOption{
		Name:          "raw-multiwave-delete-verify",
		DeliverPolicy: options.DeliverPolicyAll(),
	})
	require.NoError(t, err)
	defer rawScanner.Close()

	rawTxnRecords := 0
	for {
		select {
		case <-ctx.Done():
			t.Fatalf("timed out reading raw WAL up to TimeTick >= %d", postCheckTT)
		case m, ok := <-rawScanner.Chan():
			require.True(t, ok, "raw WAL scanner closed before reaching postCheckTT")
			switch m.MessageType() {
			case message.MessageTypeBeginTxn, message.MessageTypeCommitTxn, message.MessageTypeRollbackTxn:
				rawTxnRecords++
			case message.MessageTypeTimeTick:
				if m.TimeTick() >= postCheckTT {
					assert.Zero(t, rawTxnRecords, "raw physical WAL must contain zero BeginTxn/CommitTxn/RollbackTxn records")
					return
				}
			}
		}
	}
}

func readWALAllDMLMessages(t *testing.T, ctx context.Context, w wal.WAL, vchannel string) []message.ImmutableMessage {
	t.Helper()
	return readWALMessagesUntilTail(t, ctx, w, vchannel, true)
}

// TestPKIndexChainSinglePartitionDeleteEndToEnd exercises D14 across the full
// 7-interceptor chain: multi-partition inserts, 0-match IgnoreOperation,
// partial-match + intra-batch dedup filtering, full-match zero-copy, and
// subsequent re-insert seeing the deleted key as brand-new (Insert V2).
func TestPKIndexChainSinglePartitionDeleteEndToEnd(t *testing.T) {
	const (
		pchannel = "pk-chain-del-p0"
		vchannel = "pk-chain-del-p0_1v0"
		colID    = int64(1)
		part1    = int64(10)
		part2    = int64(20)
	)
	w := openPKIndexTestWAL(t, pchannel, vchannel)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	createMsg := message.NewCreateCollectionMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&messagespb.CreateCollectionMessageHeader{CollectionId: colID, PartitionIds: []int64{part1, part2}}).
		WithBody(&msgpb.CreateCollectionRequest{CollectionName: "pk_chain_del_col", CollectionSchema: pkChainSchema()}).
		MustBuildMutable()
	_, err := w.Append(ctx, createMsg)
	require.NoError(t, err)

	// 1. Insert pk=1,2 in part1 and pk=3 in part2.
	_, err = w.Append(ctx, pkChainInsertV2(vchannel, colID, part1, []int64{1, 2}, []int64{10, 20}))
	require.NoError(t, err)
	_, err = w.Append(ctx, pkChainInsertV2(vchannel, colID, part2, []int64{3}, []int64{30}))
	require.NoError(t, err)

	// 2. 0-match single-partition Delete(part1, [3, 999]) -> IgnoreOperation (not written to WAL!).
	_, err = w.Append(ctx, pkChainDeleteV1(vchannel, colID, part1, []int64{3, 999}))
	require.Error(t, err)
	assert.True(t, status.AsStreamingError(err).IsIgnoredOperation())

	// 3. Partial-match + dup Delete(part1, [1, 3, 1, 999]) -> filtered Delete(part1, [1]) in WAL!
	origPartial := pkChainDeleteV1(vchannel, colID, part1, []int64{1, 3, 1, 999})
	_, err = w.Append(ctx, origPartial)
	require.NoError(t, err)
	assert.Equal(t, uint64(4), message.MustAsMutableDeleteMessageV1(origPartial).Header().GetRows(), "original Delete msg stays immutable")

	// 4. Re-inserting pk=1 right away (while Delete(part1, [1]) is still in-flight!) sees KindDelete -> stays Insert V2!
	_, err = w.Append(ctx, pkChainInsertV2(vchannel, colID, part2, []int64{1}, []int64{100}))
	require.NoError(t, err)

	// 5. pk=3 is still in part2 -> Delete(part2, [3]) full-matches and enters WAL verbatim.
	_, err = w.Append(ctx, pkChainDeleteV1(vchannel, colID, part2, []int64{3}))
	require.NoError(t, err)

	// 6. Verify exact 5 persisted DML messages in WAL (0-match Delete is absent!).
	persisted := readWALAllDMLMessages(t, ctx, w, vchannel)
	require.Len(t, persisted, 5)
	assert.Equal(t, message.MessageTypeInsert, persisted[0].MessageType()) // [1,2] in part1
	assert.Equal(t, message.MessageTypeInsert, persisted[1].MessageType()) // [3] in part2
	require.Equal(t, message.MessageTypeDelete, persisted[2].MessageType())
	del2 := message.MustAsImmutableDeleteMessageV1(persisted[2])
	assert.Equal(t, uint64(1), del2.Header().GetRows())
	b2, err := del2.Body(ctx)
	require.NoError(t, err)
	assert.Equal(t, []int64{1}, b2.GetPrimaryKeys().GetIntId().GetData())
	assert.Equal(t, part1, b2.GetPartitionID())
	assert.Equal(t, message.MessageTypeInsert, persisted[3].MessageType(), "re-insert of deleted pk=1 stays Insert V2 without false companion delete")
	require.Equal(t, message.MessageTypeDelete, persisted[4].MessageType())
	del4 := message.MustAsImmutableDeleteMessageV1(persisted[4])
	assert.Equal(t, uint64(1), del4.Header().GetRows())
	b4, err := del4.Body(ctx)
	require.NoError(t, err)
	assert.Equal(t, []int64{3}, b4.GetPrimaryKeys().GetIntId().GetData())
	assert.Equal(t, part2, b4.GetPartitionID())
}

// TestPKIndexChainDuplicateErrorModeIdempotencyAndConcurrency verifies:
//  1. Default/explicit ERROR rejects duplicate PK atomically (0 rows written).
//  2. Idempotency-key (_ik) hit returns cached success BEFORE PKIndexGuard runs.
//  3. Concurrent ERROR-mode inserts on the same PK allow exactly 1 winner and reject N-1.
func TestPKIndexChainDuplicateErrorModeIdempotencyAndConcurrency(t *testing.T) {
	const (
		pchannel = "pk-chain-dup-err-p0"
		vchannel = "pk-chain-dup-err-p0_1v0"
		colID    = int64(1)
		partID   = int64(10)
		writers  = 8
	)
	w := openPKIndexTestWAL(t, pchannel, vchannel)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	createMsg := message.NewCreateCollectionMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&messagespb.CreateCollectionMessageHeader{CollectionId: colID, PartitionIds: []int64{partID}}).
		WithBody(&msgpb.CreateCollectionRequest{CollectionName: "pk_chain_col", CollectionSchema: pkChainSchema()}).
		MustBuildMutable()
	_, err := w.Append(ctx, createMsg)
	require.NoError(t, err)

	// 1. Insert [1, 2] with _ik succeeds; retrying the exact same _ik returns cached success
	//    via the outermost idempotency interceptor before PKIndexGuard sees a duplicate.
	idemKey := message.NewCollectionScopedIdempotencyKey(colID, "err-mode-idem-1")
	res1, err := w.Append(ctx, pkChainInsertV2(vchannel, colID, partID, []int64{1, 2}, []int64{10, 20}, idemKey))
	require.NoError(t, err)
	res1Retry, err := w.Append(ctx, pkChainInsertV2(vchannel, colID, partID, []int64{1, 2}, []int64{10, 20}, idemKey))
	require.NoError(t, err)
	assert.Equal(t, res1.MessageID, res1Retry.MessageID)
	assert.Equal(t, res1.TimeTick, res1Retry.TimeTick)

	// 2. Without _ik (or new _ik), colliding batch [99, 2] is rejected atomically (0 rows written).
	_, err = w.Append(ctx, pkChainInsertV2(vchannel, colID, partID, []int64{99, 2}, []int64{990, 21}))
	require.Error(t, err)
	assert.True(t, status.AsStreamingError(err).IsPrimaryKeyDuplicate())

	// Key 99 was not written, so inserting 99 succeeds.
	_, err = w.Append(ctx, pkChainInsertV2(vchannel, colID, partID, []int64{99}, []int64{999}))
	require.NoError(t, err)

	// 3. Concurrent Insert writers on the same PK=42: exactly 1 succeeds, writers-1 get PrimaryKeyDuplicate.
	var wg sync.WaitGroup
	var succeeded atomic.Int32
	var dupRejected atomic.Int32
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(v int64) {
			defer wg.Done()
			_, err := w.Append(ctx, pkChainInsertV2(vchannel, colID, partID, []int64{42}, []int64{v}))
			if err == nil {
				succeeded.Add(1)
				return
			}
			if status.AsStreamingError(err).IsPrimaryKeyDuplicate() {
				dupRejected.Add(1)
				return
			}
			t.Errorf("unexpected error from concurrent insert: %v", err)
		}(int64(i))
	}
	wg.Wait()
	assert.Equal(t, int32(1), succeeded.Load())
	assert.Equal(t, int32(writers-1), dupRejected.Load())

	// Total persisted DML messages: [1,2], [99], and the single winning [42] = 3.
	persisted := readWALMessages(t, ctx, w, vchannel)
	require.Len(t, persisted, 3)
	for _, m := range persisted {
		assert.Equal(t, message.MessageTypeInsert, m.MessageType())
	}
}

// TestPKIndexChainAllPartitionsDeleteImmediateReinsert verifies back-to-back
// Insert -> AllPartitions Delete -> immediate Insert across the full 7-interceptor
// chain WITHOUT waiting for observe (LastObserved), covering both:
//  1. First Insert already observed in engine, Delete NOT yet observed (KindDelete shadows engine).
//  2. First Insert still in inflightSet, neither Insert nor Delete observed yet.
func TestPKIndexChainAllPartitionsDeleteImmediateReinsert(t *testing.T) {
	const (
		pchannel = "pk-chain-allpart-reins-p0"
		vchannel = "pk-chain-allpart-reins-p0_1v0"
		colID    = int64(1)
		part1    = int64(10)
		part2    = int64(20)
	)
	w, lookup := openPKIndexTestWALWithLookup(t, pchannel, vchannel)
	target, ok, err := lookup.Lookup(vchannel)
	require.NoError(t, err)
	require.True(t, ok)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	createMsg := message.NewCreateCollectionMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&messagespb.CreateCollectionMessageHeader{CollectionId: colID, PartitionIds: []int64{part1, part2}}).
		WithBody(&msgpb.CreateCollectionRequest{CollectionName: "pk_chain_allpart_reins_col", CollectionSchema: pkChainSchema()}).
		MustBuildMutable()
	_, err = w.Append(ctx, createMsg)
	require.NoError(t, err)

	// Window 1: Insert pk=10 into P1, observe it into engine (inflightSet becomes empty),
	// then AllPartitions Delete(pk=10) WITHOUT observing the Delete, then immediately Insert(pk=10).
	ins10Res, err := w.Append(ctx, pkChainInsertV2(vchannel, colID, part1, []int64{10}, []int64{100}))
	require.NoError(t, err)
	require.NoError(t, dedup.ObservePartitionForTest(ctx, target.Decider, ins10Res.TimeTick, 100, part1, []dedup.PK{dedup.Int64PK(10)}, nil))
	require.Equal(t, 0, dedup.InflightLenForTest(target.Decider))

	_, err = w.Append(ctx, pkChainDeleteV1(vchannel, colID, common.AllPartitionsID, []int64{10}))
	require.NoError(t, err)
	// Delete is NOT observed; pk=10 is still in engine, shadowed by KindDelete in inflightSet.
	_, err = w.Append(ctx, pkChainInsertV2(vchannel, colID, part2, []int64{10}, []int64{101}))
	require.NoError(t, err, "immediate Insert after AllPartitions Delete (engine-backed) must not falsely reject as duplicate")

	// A second Insert of pk=10 right away MUST now fail with PrimaryKeyDuplicate.
	_, err = w.Append(ctx, pkChainInsertV2(vchannel, colID, part1, []int64{10}, []int64{102}))
	require.Error(t, err)
	assert.True(t, status.AsStreamingError(err).IsPrimaryKeyDuplicate())

	// Window 2: Insert pk=20 into P1 (stays in inflightSet, NOT observed),
	// immediately AllPartitions Delete(pk=20) (still NOT observed),
	// immediately Insert(pk=20) (still NOT observed) -> must succeed without false duplicate!
	_, err = w.Append(ctx, pkChainInsertV2(vchannel, colID, part1, []int64{20}, []int64{200}))
	require.NoError(t, err)
	_, err = w.Append(ctx, pkChainDeleteV1(vchannel, colID, common.AllPartitionsID, []int64{20}))
	require.NoError(t, err)
	_, err = w.Append(ctx, pkChainInsertV2(vchannel, colID, part2, []int64{20}, []int64{201}))
	require.NoError(t, err, "immediate Insert after AllPartitions Delete (inflight-backed) must not falsely reject as duplicate")

	// Partial-match + intra-batch dup AllPartitions Delete([20, 999, 20]) filters to [20],
	// and immediate follow-up AllPartitions Delete([20, 999]) returns 0-match IgnoreOperation.
	_, err = w.Append(ctx, pkChainDeleteV1(vchannel, colID, common.AllPartitionsID, []int64{20, 999, 20}))
	require.NoError(t, err)
	_, err = w.Append(ctx, pkChainDeleteV1(vchannel, colID, common.AllPartitionsID, []int64{20, 999}))
	require.Error(t, err)
	assert.True(t, status.AsStreamingError(err).IsIgnoredOperation())

	// Verify exact 7 persisted DML messages in WAL (rejected duplicate Insert and 0-match Delete are absent).
	persisted := readWALAllDMLMessages(t, ctx, w, vchannel)
	require.Len(t, persisted, 7)
	assert.Equal(t, message.MessageTypeInsert, persisted[0].MessageType()) // pk=10 in P1
	assert.Equal(t, message.MessageTypeDelete, persisted[1].MessageType()) // AllPartitions [10]
	assert.Equal(t, message.MessageTypeInsert, persisted[2].MessageType()) // re-insert pk=10 in P2
	assert.Equal(t, message.MessageTypeInsert, persisted[3].MessageType()) // pk=20 in P1
	assert.Equal(t, message.MessageTypeDelete, persisted[4].MessageType()) // AllPartitions [20]
	assert.Equal(t, message.MessageTypeInsert, persisted[5].MessageType()) // re-insert pk=20 in P2
	require.Equal(t, message.MessageTypeDelete, persisted[6].MessageType())
	del6 := message.MustAsImmutableDeleteMessageV1(persisted[6])
	assert.Equal(t, uint64(1), del6.Header().GetRows())
	b6, err := del6.Body(ctx)
	require.NoError(t, err)
	assert.Equal(t, common.AllPartitionsID, b6.GetPartitionID())
	assert.Equal(t, []int64{20}, b6.GetPrimaryKeys().GetIntId().GetData())
}
