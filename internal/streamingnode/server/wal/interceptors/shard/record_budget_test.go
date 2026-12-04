package shard

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/server/wal/interceptors/shard/mock_shards"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/shards"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/recovery"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

func recordBudgetContext(ctx context.Context, budget int) context.Context {
	return interceptors.PrepareRecordBudget(interceptors.WithRecordBudget(ctx, func() int { return budget }))
}

func newRealBudgetShardManager(t *testing.T, vchannel string, segmentID int64) shards.ShardManager {
	t.Helper()
	paramtable.Init()
	resource.InitForTest(t)
	channel := types.PChannelInfo{Name: "p_1", Term: 1}
	manager := shards.RecoverShardManager(&shards.ShardManagerRecoverParam{
		ChannelInfo: channel,
		WAL:         syncutil.NewFuture[wal.WAL](),
		InitialRecoverSnapshot: &recovery.RecoverySnapshot{
			Checkpoint: &recovery.WALCheckpoint{TimeTick: 1},
			WritePathRecovery: &moduleapi.WritePathRecoveryModuleSnapshot{
				VChannels: map[string]moduleapi.VChannelWritePathRecoveryState{
					vchannel: {
						VChannel:     vchannel,
						CollectionID: 1,
						PartitionIDs: []int64{2},
						Schema: &schemapb.CollectionSchema{
							Version: 1,
							Fields: []*schemapb.FieldSchema{
								{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
							},
						},
					},
				},
				GrowingSegments: map[int64]moduleapi.SegmentWritePathRecoveryState{
					segmentID: {
						CollectionID: 1,
						PartitionID:  2,
						VChannel:     vchannel,
						SegmentID:    segmentID,
						Stat: &streamingpb.SegmentAssignmentStat{
							MaxBinarySize:         1024 * 1024,
							ModifiedBinarySize:    0,
							CreateSegmentTimeTick: 1,
						},
					},
				},
			},
		},
	})
	t.Cleanup(manager.Close)
	return manager
}

func TestReplicatedUpsertNearLimitAndOversizedLeavesAccountingUnchanged(t *testing.T) {
	const (
		vchannel  = "p_1v0"
		segmentID = int64(450000000000000123)
		budget    = paramtable.MinWALRecordBudget
	)
	gate := &paramtable.Get().FunctionCfg.EnableWriteBeforeMaterialization
	old := gate.SwapTempValue("false")
	t.Cleanup(func() { gate.SwapTempValue(old) })

	buildReplicatedUpsert := func(clusterID string, padding int) message.MutableMessage {
		msg := upsertForTest(vchannel)
		msg.WithReplicateHeader(&message.ReplicateHeader{
			ClusterID:              clusterID,
			VChannel:               vchannel,
			MessageID:              walimplstest.NewTestMessageID(2),
			LastConfirmedMessageID: walimplstest.NewTestMessageID(1),
			TimeTick:               10,
		})
		if padding > 0 {
			msg.Properties().ToRawMap()["padding"] = strings.Repeat("p", padding)
		}
		return msg.WithWALTerm(1)
	}

	longClusterID := strings.Repeat("c", 250)

	// Case 1: Fitting replicated Upsert under the static PropertiesBudget must
	// be admitted even with a long ClusterID, while leaving a full static chunk size.
	t.Run("fitting_under_properties_budget", func(t *testing.T) {
		fitMgr := newRealBudgetShardManager(t, vchannel, segmentID)
		fitInterceptor := &shardInterceptor{shardManager: fitMgr}
		fitInterceptor.initOpTable()
		fitMsg := buildReplicatedUpsert(longClusterID, 2500)
		appended := false
		_, err := fitInterceptor.DoAppend(recordBudgetContext(t.Context(), budget), fitMsg, func(_ context.Context, appendedMsg message.MutableMessage) (message.MessageID, error) {
			appended = true
			require.NoError(t, interceptors.CheckProperties(appendedMsg, budget))
			require.GreaterOrEqual(t, interceptors.ChunkPayloadSize(budget), budget/2)
			return walimplstest.NewTestMessageID(11), nil
		})
		require.NoError(t, err)
		require.True(t, appended)
		statsAfterFit := resource.Resource().SegmentStatsManager().GetStatsOfSegment(segmentID)
		require.EqualValues(t, 1, statsAfterFit.Modified.Rows)
		require.Positive(t, statsAfterFit.Modified.BinarySize)
	})

	// Case 2: Oversized replicated Upsert exceeding PropertiesBudget must be
	// rejected without mutating segment or delete accounting.
	t.Run("oversized_rejected_without_accounting", func(t *testing.T) {
		rejectMgr := newRealBudgetShardManager(t, vchannel, segmentID)
		rejectInterceptor := &shardInterceptor{shardManager: rejectMgr}
		rejectInterceptor.initOpTable()
		statsBefore := resource.Resource().SegmentStatsManager().GetStatsOfSegment(segmentID)

		oversizedMsg := buildReplicatedUpsert(longClusterID, 4000)
		_, err := rejectInterceptor.DoAppend(recordBudgetContext(t.Context(), budget), oversizedMsg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
			t.Fatal("oversized replicated Upsert must not reach append")
			return nil, nil
		})
		require.ErrorContains(t, err, "properties")
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())
		statsAfterReject := resource.Resource().SegmentStatsManager().GetStatsOfSegment(segmentID)
		require.Equal(t, statsBefore, statsAfterReject, "rejected Upsert must leave segment accounting unchanged")
	})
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
					base.EXPECT().AssignSegment(mock.Anything).Return(&shards.AssignSegmentResult{SegmentID: 123, Acknowledge: atomic.NewInt32(1)}, nil).Once()
					if kind == "insert" {
						u := message.MustAsMutableUpsertMessageV2(msg)
						h := u.Header()
						msg = message.NewInsertMessageBuilderV2().WithVChannel(msg.VChannel()).WithHeader(&message.InsertMessageHeaderV2{CollectionId: h.CollectionId, Partitions: h.Partitions, SchemaVersion: h.SchemaVersion}).WithBody(&message.InsertMessageBody{Rows: u.MustBody().Rows}).MustBuildMutable().WithTimeTick(10)
					}
				}
				if replicated {
					msg.WithReplicateHeader(&message.ReplicateHeader{ClusterID: "source", MessageID: walimplstest.NewTestMessageID(2), LastConfirmedMessageID: walimplstest.NewTestMessageID(1), TimeTick: 2})
				}
				msg.Properties().ToRawMap()["padding"] = strings.Repeat("p", 4100)
				_, err := interceptor.DoAppend(recordBudgetContext(t.Context(), paramtable.MinWALRecordBudget), msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
					t.Fatal("rejected header reached downstream CAS tracking or append")
					return nil, nil
				})
				require.ErrorContains(t, err, "properties")
				require.True(t, status.AsStreamingError(err).IsUnrecoverable())
				require.Zero(t, manager.deleteRows)
				require.Zero(t, manager.deleteBytes)
			})
		}
	}
}

func TestPrimaryAdmittedDMLPassesSecondaryAdmissionAtSameBudget(t *testing.T) {
	const (
		sourceVChannel = "p_1v0"
		segmentID      = int64(450000000000000123)
	)
	targetVChannel := strings.Repeat("target-", 30) + "p_1v0"
	paramtable.Init()
	gate := &paramtable.Get().FunctionCfg.EnableWriteBeforeMaterialization
	oldGate := gate.SwapTempValue("false")
	t.Cleanup(func() { gate.SwapTempValue(oldGate) })

	for _, budget := range []int{paramtable.MinWALRecordBudget, 2*1024*1024 - 64*1024} {
		for _, clusterID := range []string{"primary", strings.Repeat("c", 250)} {
			for _, kind := range []string{"insert", "upsert", "delete"} {
				name := strconv.Itoa(budget) + "/" + kind + "/clusterLen=" + strconv.Itoa(len(clusterID))
				t.Run(name, func(t *testing.T) {
					buildPrimary := func(padding int) message.MutableMessage {
						var msg message.MutableMessage
						if kind == "delete" {
							msg = message.NewDeleteMessageBuilderV1().WithVChannel(sourceVChannel).WithHeader(&message.DeleteMessageHeader{CollectionId: 1, Rows: 1}).WithBody(&msgpb.DeleteRequest{}).MustBuildMutable().WithTimeTick(10)
						} else {
							msg = upsertForTest(sourceVChannel)
							if kind == "insert" {
								u := message.MustAsMutableUpsertMessageV2(msg)
								h := u.Header()
								msg = message.NewInsertMessageBuilderV2().WithVChannel(sourceVChannel).WithHeader(&message.InsertMessageHeaderV2{CollectionId: h.CollectionId, Partitions: h.Partitions, SchemaVersion: h.SchemaVersion}).WithBody(&message.InsertMessageBody{Rows: u.MustBody().Rows}).MustBuildMutable().WithTimeTick(10)
							}
						}
						if padding > 0 {
							msg.Properties().ToRawMap()["padding"] = strings.Repeat("p", padding)
						}
						return msg.WithLastConfirmed(walimplstest.NewTestMessageID(1)).WithWALTerm(1)
					}

					// Primary budget is PropertiesBudget(budget)/2; choose padding
					// right near that limit (leaving room for base DML properties)
					// and verify oversized padding is rejected without accounting.
					primaryLimit := interceptors.PropertiesBudget(budget) / 2
					nearLimitPadding := (primaryLimit - 1024) / 2
					oversizedPadding := primaryLimit / 2

					t.Run("primary_rejects_above_limit", func(t *testing.T) {
						mgr := newRealBudgetShardManager(t, sourceVChannel, segmentID)
						interceptor := &shardInterceptor{shardManager: mgr}
						interceptor.initOpTable()
						before := resource.Resource().SegmentStatsManager().GetStatsOfSegment(segmentID)
						_, err := interceptor.DoAppend(recordBudgetContext(t.Context(), budget), buildPrimary(oversizedPadding), func(context.Context, message.MutableMessage) (message.MessageID, error) {
							t.Fatal("primary write above property limit must not reach append")
							return nil, nil
						})
						require.ErrorContains(t, err, "properties")
						require.True(t, status.AsStreamingError(err).IsUnrecoverable())
						require.Equal(t, before, resource.Resource().SegmentStatsManager().GetStatsOfSegment(segmentID))
					})

					var persisted message.ImmutableMessage
					t.Run("primary_admits_near_limit", func(t *testing.T) {
						mgr := newRealBudgetShardManager(t, sourceVChannel, segmentID)
						interceptor := &shardInterceptor{shardManager: mgr}
						interceptor.initOpTable()
						_, err := interceptor.DoAppend(recordBudgetContext(t.Context(), budget), buildPrimary(nearLimitPadding), func(_ context.Context, appended message.MutableMessage) (message.MessageID, error) {
							persisted = appended.IntoImmutableMessage(walimplstest.NewTestMessageID(2))
							return walimplstest.NewTestMessageID(2), nil
						})
						require.NoError(t, err)
						require.NotNil(t, persisted)
					})

					// Secondary remaps _vc to a much longer target VChannel and attaches
					// _rh; it must still pass at the exact same record budget while
					// preserving the static chunk payload size.
					t.Run("secondary_admits_with_remapped_vchannel", func(t *testing.T) {
						mgr := newRealBudgetShardManager(t, targetVChannel, segmentID)
						interceptor := &shardInterceptor{shardManager: mgr}
						interceptor.initOpTable()
						replicated := message.MustNewReplicateMessage(clusterID, message.ImmutableMessageToMilvusMessage("test", persisted))
						replicated.OverwriteReplicateVChannel(targetVChannel)
						replicated.WithTimeTick(20).WithLastConfirmed(walimplstest.NewTestMessageID(10)).WithWALTerm(2)
						appended := false
						_, err := interceptor.DoAppend(recordBudgetContext(t.Context(), budget), replicated, func(_ context.Context, final message.MutableMessage) (message.MessageID, error) {
							appended = true
							require.NoError(t, interceptors.CheckProperties(final, budget))
							require.GreaterOrEqual(t, interceptors.ChunkPayloadSize(budget), budget/2)
							return walimplstest.NewTestMessageID(20), nil
						})
						require.NoError(t, err)
						require.True(t, appended)
					})
				})
			}
		}
	}
}

func TestMultiPartitionDMLFitsDefaultRecordBudget(t *testing.T) {
	const (
		defaultBudget  = 2*1024*1024 - 64*1024
		partitionCount = 1024
		sourceVChannel = "by-dev-rootcoord-dml_0_470897097226212322v0"
		targetVChannel = "secondary-cluster-rootcoord-dml_0_470897097226212322v0"
		baseID         = int64(470897097226212323)
	)
	partitions := make([]*message.PartitionSegmentAssignment, partitionCount)
	for i := range partitions {
		partitions[i] = &message.PartitionSegmentAssignment{
			PartitionId:       baseID + int64(i),
			Rows:              10,
			BinarySize:        5120,
			SegmentAssignment: &message.SegmentAssignment{SegmentId: baseID + 100000 + int64(i)},
		}
	}
	version := int32(1)
	for _, kind := range []string{"insert", "upsert"} {
		t.Run(kind, func(t *testing.T) {
			var msg message.MutableMessage
			if kind == "insert" {
				msg = message.NewInsertMessageBuilderV2().
					WithVChannel(sourceVChannel).
					WithHeader(&message.InsertMessageHeaderV2{CollectionId: baseID, SchemaVersion: &version, Partitions: partitions}).
					WithBody(&message.InsertMessageBody{}).
					MustBuildMutable()
			} else {
				msg = message.NewUpsertMessageBuilderV2().
					WithVChannel(sourceVChannel).
					WithHeader(&message.UpsertMessageHeader{CollectionId: baseID, SchemaVersion: &version, Partitions: partitions, DeleteRows: 1024}).
					WithBody(&message.UpsertMessageBody{}).
					MustBuildMutable()
			}
			msg.WithTimeTick(10).WithLastConfirmed(walimplstest.NewTestMessageID(1)).WithWALTerm(1)
			require.NoError(t, interceptors.CheckProperties(msg, defaultBudget))

			replicated := message.MustNewReplicateMessage(strings.Repeat("c", 250), message.ImmutableMessageToMilvusMessage("test", msg.IntoImmutableMessage(walimplstest.NewTestMessageID(2))))
			replicated.OverwriteReplicateVChannel(targetVChannel)
			replicated.WithTimeTick(20).WithLastConfirmed(walimplstest.NewTestMessageID(10)).WithWALTerm(2)
			require.NoError(t, interceptors.CheckProperties(replicated, defaultBudget))
		})
	}
}

func TestCreateSnapshotRejectsOversizedBeforeFencing(t *testing.T) {
	base := mock_shards.NewMockShardManager(t)
	interceptor := &shardInterceptor{shardManager: base}
	interceptor.initOpTable()

	msg := message.NewCreateSnapshotMessageBuilderV2().
		WithVChannel("p_1v0").
		WithHeader(&message.CreateSnapshotMessageHeader{
			CollectionId: 1,
			Name:         "snap",
			Description:  strings.Repeat("d", 10*1024),
		}).
		WithBody(&message.CreateSnapshotMessageBody{}).
		MustBuildMutable().
		WithTimeTick(10)

	// FlushAndFenceSegmentAllocUntil has no mock expectation, so fencing before
	// rejecting fails the test immediately.
	_, err := interceptor.DoAppend(recordBudgetContext(t.Context(), paramtable.MinWALRecordBudget), msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		t.Fatal("oversized CreateSnapshot must not reach append")
		return nil, nil
	})
	require.ErrorContains(t, err, "properties")
	require.True(t, status.AsStreamingError(err).IsUnrecoverable())
}

func TestLegacyInsertChecksAssignedHeaderBeforeAccounting(t *testing.T) {
	paramtable.Init()
	gate := &paramtable.Get().FunctionCfg.EnableWriteBeforeMaterialization
	old := gate.SwapTempValue("false")
	t.Cleanup(func() { gate.SwapTempValue(old) })

	const budget = paramtable.MinWALRecordBudget // PropertiesBudget=8192, primary DML limit=4096
	buildLegacy := func(padding int) message.MutableMessage {
		msg := message.NewInsertMessageBuilderV1().
			WithVChannel("p_1v0").
			WithHeader(&message.InsertMessageHeader{
				CollectionId: 1,
				Partitions: []*message.PartitionSegmentAssignment{
					{PartitionId: 2, Rows: 1},
				},
			}).
			WithBody(&msgpb.InsertRequest{CollectionID: 1, PartitionID: 2, NumRows: 1}).
			MustBuildMutable().
			WithTimeTick(10)
		msg.Properties().ToRawMap()["padding"] = strings.Repeat("p", padding)
		return msg
	}

	// Find a padding value that passes before SegmentAssignment is filled,
	// but exceeds the primary DML limit once the worst-case SegmentId is written.
	var boundaryPadding int
	for p := 1800; p < 2048; p++ {
		raw := buildLegacy(p)
		if interceptors.CheckProperties(raw, budget) != nil {
			continue
		}
		assigned := buildLegacy(p)
		typed := message.MustAsMutableInsertMessageV1(assigned)
		h := typed.Header()
		h.Partitions[0].BinarySize = uint64(assigned.EstimateSize())
		h.Partitions[0].SegmentAssignment = &message.SegmentAssignment{SegmentId: 470897097226151296}
		typed.OverwriteHeader(h)
		if interceptors.CheckProperties(assigned, budget) != nil {
			boundaryPadding = p
			break
		}
	}
	require.Positive(t, boundaryPadding, "must find a boundary padding whose assigned header overflows budget")

	base := mock_shards.NewMockShardManager(t)
	base.EXPECT().CheckIfCollectionSchemaVersionMatch(mock.Anything).Return(int32(0), nil).Once()
	// AssignSegment has no expectation: rejection must happen before charging stats.
	interceptor := &shardInterceptor{shardManager: base}
	interceptor.initOpTable()

	_, err := interceptor.DoAppend(recordBudgetContext(t.Context(), budget), buildLegacy(boundaryPadding), func(context.Context, message.MutableMessage) (message.MessageID, error) {
		t.Fatal("legacy Insert overflowing after assignment must not reach append")
		return nil, nil
	})
	require.ErrorContains(t, err, "properties")
	require.True(t, status.AsStreamingError(err).IsUnrecoverable())
}
