package message

import (
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
)

func isolatedProjectionCache(t *testing.T) *bodyCacheManager {
	t.Helper()
	previous := globalBodyCache
	manager := newBodyCacheManager(128<<20, time.Hour, time.Hour)
	globalBodyCache = func() *bodyCacheManager { return manager }
	t.Cleanup(func() { globalBodyCache = previous; manager.close() })
	return manager
}

func TestWideScalarProjectionCacheAcrossSegmentSelections(t *testing.T) {
	for _, kind := range []MessageType{MessageTypeInsert, MessageTypeUpsert} {
		t.Run(kind.String(), func(t *testing.T) {
			manager := isolatedProjectionCache(t)
			const count, columns = 65536, 128
			ids, values, partitions := make([]int64, count), make([]int64, count), make([]uint32, count)
			for i := range ids {
				ids[i], values[i], partitions[i] = int64(i+1), int64(i%7), uint32(i%2)
			}
			rows := &InsertRows{PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}}}, RowIdsEncoding: &InsertRows_RowIds{RowIds: &schemapb.LongArray{Data: ids}}, PartitionIndexes: partitions}
			for i := 0; i < columns; i++ {
				rows.Columns = append(rows.Columns, &schemapb.FieldData{FieldId: int64(101 + i), Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: values}}}}})
			}
			assignments := []*PartitionSegmentAssignment{{PartitionId: 10, Rows: count / 2, SegmentAssignment: &SegmentAssignment{SegmentId: 100}}, {PartitionId: 20, Rows: count / 2, SegmentAssignment: &SegmentAssignment{SegmentId: 200}}}
			var mutable MutableMessage
			if kind == MessageTypeInsert {
				mutable = NewInsertMessageBuilderV2().WithVChannel("v1").WithHeader(&InsertMessageHeaderV2{CollectionId: 1, Partitions: assignments}).WithBody(&InsertMessageBody{Rows: rows}).MustBuildMutable()
			} else {
				mutable = NewUpsertMessageBuilderV2().WithVChannel("v1").WithHeader(&UpsertMessageHeader{CollectionId: 1, Partitions: assignments}).WithBody(&UpsertMessageBody{Rows: rows}).MustBuildMutable()
			}
			plaintext := mutable.Payload()
			cipherHeader, err := EncodeProto(&messagespb.CipherHeader{EzId: 1, CollectionId: 1})
			require.NoError(t, err)
			mutable.Properties().ToRawMap()[messageCipherHeader] = cipherHeader
			decrypt := mockey.Mock((*mockDecryptor).Decrypt).Return(plaintext, nil).Build()
			defer decrypt.UnPatch()
			cipher := mockey.Mock(getCipher).Return(&mockCipher{}, nil).Build()
			defer cipher.UnPatch()
			decryptor := mockey.Mock((*mockCipher).GetDecryptor).Return(&mockDecryptor{}, nil).Build()
			defer decryptor.UnPatch()
			raw := NewImmutableMesasge(nil, appendHeaderTrailer([]byte("encrypted WAL payload"), messageParts(mutable).headerBytes), mutable.Properties().ToRawMap())
			first, err := ReadInsertOrUpsertRowSelections(t.Context(), raw)
			require.NoError(t, err)
			second, err := ReadInsertOrUpsertRowSelections(t.Context(), raw)
			require.NoError(t, err)
			require.Len(t, first[0], count/2)
			require.Len(t, second[1], count/2)
			require.EqualValues(t, 0, first[0][0])
			require.EqualValues(t, 1, second[1][0])
			require.Same(t, &first[0][0], &second[0][0])
			require.Equal(t, 1, decrypt.Times(), "two receiving segment selections share one projection decode")
			projection, err := ReadInsertOrUpsertProjection(t.Context(), raw)
			require.NoError(t, err)
			for _, column := range projection.GetRows().GetColumns() {
				require.Nil(t, column.Field)
			}

			// Concurrent consumers share the resident projection as well.
			var wg sync.WaitGroup
			got := make([]*InsertOrUpsertProjection, 8)
			errs := make([]error, len(got))
			for i := range got {
				wg.Add(1)
				go func(i int) { defer wg.Done(); got[i], errs[i] = ReadInsertOrUpsertProjection(t.Context(), raw) }(i)
			}
			wg.Wait()
			for i := range got {
				require.NoError(t, errs[i])
				require.Same(t, projection, got[i])
			}
			require.Equal(t, 1, decrypt.Times())

			slot := raw.(*immutableMessageImpl).bodyCache.insertOrUpsertProjectionCache
			payloadSlot := raw.(*immutableMessageImpl).bodyCache.decryptedPayloadCache
			shard := &manager.shards[slot.shard]
			shard.mu.Lock()
			manager.remove(shard, slot)
			payloadBytes := payloadSlot.bytes
			shard.mu.Unlock()
			require.Equal(t, payloadBytes, manager.bytes.Load(), "decrypted payload remains accounted in globalBodyCache")
			rebuilt, err := ReadInsertOrUpsertRowSelections(t.Context(), raw)
			require.NoError(t, err)
			require.Equal(t, first, rebuilt)
			require.NotSame(t, &first[0][0], &rebuilt[0][0])
			require.Equal(t, 1, decrypt.Times(), "cached decrypted payload avoids re-decrypting after projection cache eviction")

			// Evicting both projection and decrypted payload frees all cache bytes and permits re-decryption.
			shard.mu.Lock()
			manager.remove(shard, slot)
			manager.remove(shard, payloadSlot)
			shard.mu.Unlock()
			require.Zero(t, manager.bytes.Load())
			rebuiltAfterPayloadEvict, err := ReadInsertOrUpsertRowSelections(t.Context(), raw)
			require.NoError(t, err)
			require.Equal(t, first, rebuiltAfterPayloadEvict)
			require.Equal(t, 2, decrypt.Times(), "evicting decrypted payload permits reconstruction without invalidating existing readers")
		})
	}
}

func TestProjectionReservesOnlyNullableVectorMappings(t *testing.T) {
	isolatedProjectionCache(t)
	const count = 1024
	valid := make([]bool, count)
	for i := range valid {
		valid[i] = i%2 == 0
	}
	for _, kind := range []schemapb.DataType{schemapb.DataType_Int64, schemapb.DataType_FloatVector, schemapb.DataType_ArrayOfVector} {
		t.Run(kind.String(), func(t *testing.T) {
			var baseline int64
			for _, location := range []string{"none", "legacy", "field", "both"} {
				t.Run(location, func(t *testing.T) {
					field := &schemapb.FieldData{FieldId: 101, Type: kind}
					if kind == schemapb.DataType_Int64 {
						field.Field = &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{}}
					} else {
						vector := &schemapb.VectorField{Dim: 2}
						if kind == schemapb.DataType_ArrayOfVector {
							vector.Data = &schemapb.VectorField_VectorArray{VectorArray: &schemapb.VectorArray{}}
						}
						field.Field = &schemapb.FieldData_Vectors{Vectors: vector}
					}
					if location == "legacy" || location == "both" {
						field.ValidData = valid
					}
					if location == "field" || location == "both" {
						if field.GetScalars() != nil {
							field.GetScalars().ValidData = valid
						} else {
							field.GetVectors().ValidData = valid
						}
					}
					rows := &InsertRows{RowIdsEncoding: &InsertRows_RowIds{RowIds: &schemapb.LongArray{Data: make([]int64, count)}}, Columns: []*schemapb.FieldData{field}}
					raw := NewUpsertMessageBuilderV2().WithVChannel("v1").WithHeader(&UpsertMessageHeader{}).WithBody(&UpsertMessageBody{Rows: rows}).MustBuildMutable().WithTimeTick(1).WithLastConfirmedUseMessageID().IntoImmutableMessage(nil)
					projection, err := ReadInsertOrUpsertProjection(t.Context(), raw)
					require.NoError(t, err)
					require.Nil(t, projection.GetRows().GetColumns()[0].Field)
					slot := raw.(*immutableMessageImpl).bodyCache.insertOrUpsertProjectionCache
					charged := slot.bytes
					if location == "none" {
						baseline = charged
					}
					if kind == schemapb.DataType_FloatVector && location != "none" {
						require.Equal(t, int64(2*8*count), charged-baseline, "reserve a single mapping even with both validity locations")
						positions, err := ReadInsertOrUpsertCompactRows(t.Context(), raw, 101, valid)
						require.NoError(t, err)
						require.EqualValues(t, 0, positions[0])
						require.EqualValues(t, -1, positions[1])
						require.Equal(t, charged, slot.bytes, "mapping allocation was already reserved")
					} else {
						require.Equal(t, baseline, charged, "scalar and vector-array columns do not allocate compact mappings")
					}
					// No validity values or ordinary column values are retained by projection.
					require.True(t, proto.Equal(projection.GetRows().GetColumns()[0], &schemapb.FieldData{FieldId: 101, Type: kind}))
				})
			}
		})
	}
}
