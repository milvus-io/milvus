package shard

import (
	"context"
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/server/wal/interceptors/shard/mock_shards"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func recordBudgetContext(ctx context.Context, budget int) context.Context {
	return interceptors.PrepareRecordBudget(interceptors.WithRecordBudget(ctx, func() int { return budget }))
}

func TestDMLRecordBudgetCoversEncodedAssignments(t *testing.T) {
	for _, count := range []int{1, 10, 1024, 3000} {
		for _, replicated := range []bool{false, true} {
			t.Run(strconv.Itoa(count)+"/replicated="+strconv.FormatBool(replicated), func(t *testing.T) {
				partitions := make([]*message.PartitionSegmentAssignment, count)
				for i := range partitions {
					partitions[i] = &message.PartitionSegmentAssignment{PartitionId: math.MaxInt64 - int64(i), Rows: 1}
					if replicated {
						partitions[i].BinarySize = 127
						partitions[i].SegmentAssignment = &message.SegmentAssignment{SegmentId: 127}
					}
				}
				for _, upsert := range []bool{false, true} {
					var msg message.MutableMessage
					if upsert {
						msg = message.NewUpsertMessageBuilderV2().WithVChannel("v").WithHeader(&message.UpsertMessageHeader{CollectionId: 1, Partitions: partitions}).WithBody(&message.UpsertMessageBody{}).MustBuildMutable()
					} else {
						msg = message.NewInsertMessageBuilderV2().WithVChannel("v").WithHeader(&message.InsertMessageHeaderV2{CollectionId: 1, Partitions: partitions}).WithBody(&message.InsertMessageBody{}).MustBuildMutable()
					}
					if replicated {
						msg.WithReplicateHeader(&message.ReplicateHeader{ClusterID: "source", MessageID: walimplstest.NewTestMessageID(2), LastConfirmedMessageID: walimplstest.NewTestMessageID(1), TimeTick: 2})
					}
					before := msg.Properties().ToRawMap()["_h"]
					final := message.CloneMutableMessage(msg)
					fill := func(parts []*message.PartitionSegmentAssignment) {
						for _, p := range parts {
							p.BinarySize = math.MaxUint64
							p.SegmentAssignment = &message.SegmentAssignment{SegmentId: math.MaxInt64}
						}
					}
					if upsert {
						typed := message.MustAsMutableUpsertMessageV2(final)
						header := typed.Header()
						fill(header.Partitions)
						typed.OverwriteHeader(header)
					} else {
						typed := message.MustAsMutableInsertMessageV2(final)
						header := typed.Header()
						fill(header.Partitions)
						typed.OverwriteHeader(header)
					}
					final.WithTimeTick(math.MaxUint64).WithLastConfirmed(walimplstest.NewTestMessageID(math.MaxInt64)).WithWALTerm(math.MaxInt64)
					accepted := false
					for _, budget := range []int{4096, 8192, 192 * 1024, 2 * 1024 * 1024} {
						if checkDMLRecordBudget(recordBudgetContext(t.Context(), budget), msg, partitions) == nil {
							remaining, err := interceptors.RecordPayloadBudget(final, budget)
							require.NoError(t, err, "an admitted header must fit after real protobuf/Base64 encoding")
							require.Positive(t, remaining)
							accepted = true
						}
					}
					require.True(t, accepted)
					require.Equal(t, before, msg.Properties().ToRawMap()["_h"])
					require.NoError(t, checkDMLRecordBudget(recordBudgetContext(t.Context(), 0), msg, partitions))
				}
			})
		}
	}
}

func TestDMLBudgetRejectsBeforeAccounting(t *testing.T) {
	paramtable.Init()
	gate := &paramtable.Get().FunctionCfg.EnableWriteBeforeMaterialization
	old := gate.SwapTempValue("false")
	t.Cleanup(func() { gate.SwapTempValue(old) })
	for _, kind := range []string{"insert", "upsert", "delete"} {
		for _, replicated := range []bool{false, true} {
			t.Run(kind+"/replicated="+strconv.FormatBool(replicated), func(t *testing.T) {
				base := mock_shards.NewMockShardManager(t)
				manager := &upsertSchemaManager{MockShardManager: base, schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}}}
				interceptor := &shardInterceptor{shardManager: manager}
				interceptor.initOpTable()
				msg := upsertForTest("p_1v0")
				if kind == "delete" {
					base.EXPECT().CheckIfCollectionExists(int64(1)).Return(nil).Once()
					msg = message.NewDeleteMessageBuilderV1().WithVChannel("p_1v0").WithHeader(&message.DeleteMessageHeader{CollectionId: 1, Rows: 1}).WithBody(&msgpb.DeleteRequest{}).MustBuildMutable().WithTimeTick(10)
				} else {
					base.EXPECT().CheckIfCollectionSchemaVersionMatch(mock.Anything).Return(int32(1), nil).Once()
					if kind == "insert" {
						u := message.MustAsMutableUpsertMessageV2(msg)
						h := u.Header()
						msg = message.NewInsertMessageBuilderV2().WithVChannel(msg.VChannel()).WithHeader(&message.InsertMessageHeaderV2{CollectionId: h.CollectionId, Partitions: h.Partitions, SchemaVersion: h.SchemaVersion}).WithBody(&message.InsertMessageBody{Rows: u.MustBody().Rows}).MustBuildMutable().WithTimeTick(10)
					}
				}
				if replicated {
					msg.WithReplicateHeader(&message.ReplicateHeader{ClusterID: "source", MessageID: walimplstest.NewTestMessageID(2), LastConfirmedMessageID: walimplstest.NewTestMessageID(1), TimeTick: 2})
				}
				padLen := 1500
				if replicated {
					padLen = 1800
				}
				msg.Properties().ToRawMap()["padding"] = strings.Repeat("p", padLen)
				remaining, err := interceptors.RecordPayloadBudget(msg, 4096)
				require.NoError(t, err, "the current header fits; assignment/metadata headroom does not")
				require.Positive(t, remaining)
				_, err = interceptor.DoAppend(recordBudgetContext(t.Context(), 4096), msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
					t.Fatal("rejected header reached downstream CAS tracking or append")
					return nil, nil
				})
				require.ErrorContains(t, err, "properties")
				require.Zero(t, manager.deleteRows)
				require.Zero(t, manager.deleteBytes)
				base.AssertNotCalled(t, "AssignSegment", mock.Anything)
			})
		}
	}
}

func TestPrimaryAdmittedDMLPassesSecondaryAdmissionAtSameBudget(t *testing.T) {
	const vchannel = "by-dev-rootcoord-dml_0_450000000000000000v0"
	fillCases := []struct {
		name       string
		binarySize uint64
		segmentID  int64
	}{
		{name: "small", binarySize: 127, segmentID: 127},
		{name: "realistic", binarySize: 65536, segmentID: 450000000000000000},
		{name: "max", binarySize: math.MaxUint64, segmentID: math.MaxInt64},
	}

	for _, count := range []int{1, 10, 1024, 3000} {
		for _, upsert := range []bool{false, true} {
			for _, fc := range fillCases {
				name := strconv.Itoa(count) + "/upsert=" + strconv.FormatBool(upsert) + "/" + fc.name
				t.Run(name, func(t *testing.T) {
					partitions := make([]*message.PartitionSegmentAssignment, count)
					for i := range partitions {
						partitions[i] = &message.PartitionSegmentAssignment{PartitionId: math.MaxInt64 - int64(i), Rows: 1}
					}
					var primary message.MutableMessage
					if upsert {
						primary = message.NewUpsertMessageBuilderV2().WithVChannel(vchannel).WithHeader(&message.UpsertMessageHeader{CollectionId: 1, Partitions: partitions}).WithBody(&message.UpsertMessageBody{}).MustBuildMutable()
					} else {
						primary = message.NewInsertMessageBuilderV2().WithVChannel(vchannel).WithHeader(&message.InsertMessageHeaderV2{CollectionId: 1, Partitions: partitions}).WithBody(&message.InsertMessageBody{}).MustBuildMutable()
					}
					primary.WithTimeTick(500).WithLastConfirmed(walimplstest.NewTestMessageID(1)).WithWALTerm(1)

					// Compute the exact minimum budget admitted by the primary.
					const probe = 16 * 1024 * 1024
					rem, err := interceptors.RecordPayloadBudget(primary, probe)
					require.NoError(t, err)
					used := probe - rem
					budget := used + count*64 + paramtable.WALRecordPropertyGrowthReserve + 1

					require.Error(t, checkDMLRecordBudget(recordBudgetContext(t.Context(), budget-1), primary, partitions), "budget-1 must be rejected on primary")
					require.NoError(t, checkDMLRecordBudget(recordBudgetContext(t.Context(), budget), primary, partitions), "exact threshold budget must be admitted on primary")

					// Primary writes local binary size and segment assignment.
					for _, p := range partitions {
						p.BinarySize = fc.binarySize
						p.SegmentAssignment = &message.SegmentAssignment{SegmentId: fc.segmentID}
					}
					if upsert {
						typed := message.MustAsMutableUpsertMessageV2(primary)
						h := typed.Header()
						h.Partitions = partitions
						typed.OverwriteHeader(h)
					} else {
						typed := message.MustAsMutableInsertMessageV2(primary)
						h := typed.Header()
						h.Partitions = partitions
						typed.OverwriteHeader(h)
					}
					primaryRem, err := interceptors.RecordPayloadBudget(primary, budget)
					require.NoError(t, err)
					require.Positive(t, primaryRem)

					// Replicate to a secondary cluster with the exact same budget.
					replicated := message.MustNewReplicateMessage("primary-cluster", message.ImmutableMessageToMilvusMessage("test", primary.IntoImmutableMessage(walimplstest.NewTestMessageID(2))))
					replicated.WithTimeTick(600).WithLastConfirmed(walimplstest.NewTestMessageID(10)).WithWALTerm(2)

					var secondaryPartitions []*message.PartitionSegmentAssignment
					if upsert {
						secondaryPartitions = message.MustAsMutableUpsertMessageV2(replicated).Header().GetPartitions()
					} else {
						secondaryPartitions = message.MustAsMutableInsertMessageV2(replicated).Header().GetPartitions()
					}
					require.NoError(t, checkDMLRecordBudget(recordBudgetContext(t.Context(), budget), replicated, secondaryPartitions), "primary-admitted record must pass secondary admission at the same budget")

					// Secondary overwrites with worst-case sizes and must still fit.
					for _, p := range secondaryPartitions {
						p.BinarySize = math.MaxUint64
						p.SegmentAssignment = &message.SegmentAssignment{SegmentId: math.MaxInt64}
					}
					if upsert {
						typed := message.MustAsMutableUpsertMessageV2(replicated)
						h := typed.Header()
						h.Partitions = secondaryPartitions
						typed.OverwriteHeader(h)
					} else {
						typed := message.MustAsMutableInsertMessageV2(replicated)
						h := typed.Header()
						h.Partitions = secondaryPartitions
						typed.OverwriteHeader(h)
					}
					secondaryRem, err := interceptors.RecordPayloadBudget(replicated, budget)
					require.NoError(t, err)
					require.Positive(t, secondaryRem)
				})
			}
		}
	}
}
