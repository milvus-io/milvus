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

	// Measure the exact final encoded properties cost after segment assignment.
	var finalCost int
	t.Run("measure", func(t *testing.T) {
		probeMgr := newRealBudgetShardManager(t, vchannel, segmentID)
		probeInterceptor := &shardInterceptor{shardManager: probeMgr}
		probeInterceptor.initOpTable()
		probeMsg := buildReplicatedUpsert(longClusterID, 0)
		const probeBudget = 1024 * 1024
		_, err := probeInterceptor.DoAppend(recordBudgetContext(t.Context(), probeBudget), probeMsg, func(_ context.Context, appended message.MutableMessage) (message.MessageID, error) {
			rem, err := interceptors.RecordPayloadBudget(appended, probeBudget)
			require.NoError(t, err)
			finalCost = probeBudget - rem
			return walimplstest.NewTestMessageID(10), nil
		})
		require.NoError(t, err)
		require.Positive(t, finalCost)
	})

	// Case 1: Fitting replicated Upsert right at the physical limit (1 byte left)
	// must be admitted even with a long ClusterID.
	t.Run("fitting_near_limit", func(t *testing.T) {
		fitMgr := newRealBudgetShardManager(t, vchannel, segmentID)
		fitInterceptor := &shardInterceptor{shardManager: fitMgr}
		fitInterceptor.initOpTable()
		fitMsg := buildReplicatedUpsert(longClusterID, 0)
		appended := false
		_, err := fitInterceptor.DoAppend(recordBudgetContext(t.Context(), finalCost+1), fitMsg, func(_ context.Context, appendedMsg message.MutableMessage) (message.MessageID, error) {
			appended = true
			rem, err := interceptors.RecordPayloadBudget(appendedMsg, finalCost+1)
			require.NoError(t, err)
			require.Equal(t, 1, rem)
			return walimplstest.NewTestMessageID(11), nil
		})
		require.NoError(t, err)
		require.True(t, appended)
		statsAfterFit := resource.Resource().SegmentStatsManager().GetStatsOfSegment(segmentID)
		require.EqualValues(t, 1, statsAfterFit.Modified.Rows)
		require.Positive(t, statsAfterFit.Modified.BinarySize)
	})

	// Case 2 & 3: Oversized replicated Upsert at exact finalCost (0 bytes left)
	// and genuinely oversized header with large padding must be rejected without
	// mutating segment or delete accounting.
	t.Run("oversized_rejected_without_accounting", func(t *testing.T) {
		rejectMgr := newRealBudgetShardManager(t, vchannel, segmentID)
		rejectInterceptor := &shardInterceptor{shardManager: rejectMgr}
		rejectInterceptor.initOpTable()
		oversizedMsg := buildReplicatedUpsert(longClusterID, 0)
		statsBefore := resource.Resource().SegmentStatsManager().GetStatsOfSegment(segmentID)
		_, err := rejectInterceptor.DoAppend(recordBudgetContext(t.Context(), finalCost), oversizedMsg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
			t.Fatal("oversized replicated Upsert must not reach append")
			return nil, nil
		})
		require.ErrorContains(t, err, "properties")
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())
		statsAfterReject := resource.Resource().SegmentStatsManager().GetStatsOfSegment(segmentID)
		require.Equal(t, statsBefore, statsAfterReject, "rejected Upsert must leave segment accounting unchanged")

		hugeMsg := buildReplicatedUpsert(longClusterID, 2500)
		_, err = rejectInterceptor.DoAppend(recordBudgetContext(t.Context(), 4096), hugeMsg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
			t.Fatal("huge header must not reach append")
			return nil, nil
		})
		require.ErrorContains(t, err, "properties")
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())
		require.Equal(t, statsBefore, resource.Resource().SegmentStatsManager().GetStatsOfSegment(segmentID))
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
				msg.Properties().ToRawMap()["padding"] = strings.Repeat("p", 2100)
				_, err := interceptor.DoAppend(recordBudgetContext(t.Context(), 4096), msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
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
		vchannel  = "p_1v0"
		segmentID = int64(450000000000000123)
	)
	paramtable.Init()
	gate := &paramtable.Get().FunctionCfg.EnableWriteBeforeMaterialization
	oldGate := gate.SwapTempValue("false")
	t.Cleanup(func() { gate.SwapTempValue(oldGate) })

	for _, clusterID := range []string{"primary", strings.Repeat("c", 250)} {
		for _, kind := range []string{"insert", "upsert", "delete"} {
			t.Run(kind+"/clusterLen="+strconv.Itoa(len(clusterID)), func(t *testing.T) {
				clusterParam := &paramtable.Get().CommonCfg.ClusterPrefix
				oldCluster := clusterParam.SwapTempValue(clusterID)
				defer clusterParam.SwapTempValue(oldCluster)

				buildPrimary := func() message.MutableMessage {
					if kind == "delete" {
						return message.NewDeleteMessageBuilderV1().WithVChannel(vchannel).WithHeader(&message.DeleteMessageHeader{CollectionId: 1, Rows: 1}).WithBody(&msgpb.DeleteRequest{}).MustBuildMutable().WithTimeTick(10).WithLastConfirmed(walimplstest.NewTestMessageID(1)).WithWALTerm(1)
					}
					msg := upsertForTest(vchannel)
					if kind == "insert" {
						u := message.MustAsMutableUpsertMessageV2(msg)
						h := u.Header()
						msg = message.NewInsertMessageBuilderV2().WithVChannel(vchannel).WithHeader(&message.InsertMessageHeaderV2{CollectionId: h.CollectionId, Partitions: h.Partitions, SchemaVersion: h.SchemaVersion}).WithBody(&message.InsertMessageBody{Rows: u.MustBody().Rows}).MustBuildMutable().WithTimeTick(10)
					}
					return msg.WithLastConfirmed(walimplstest.NewTestMessageID(1)).WithWALTerm(1)
				}

				// Measure the exact final budget consumed on primary (including
				// replication headroom reserved inside RecordPayloadBudget).
				var primaryCost int
				t.Run("measure", func(t *testing.T) {
					mgr := newRealBudgetShardManager(t, vchannel, segmentID)
					interceptor := &shardInterceptor{shardManager: mgr}
					interceptor.initOpTable()
					const probe = 1024 * 1024
					_, err := interceptor.DoAppend(recordBudgetContext(t.Context(), probe), buildPrimary(), func(_ context.Context, appended message.MutableMessage) (message.MessageID, error) {
						rem, err := interceptors.RecordPayloadBudget(appended, probe)
						require.NoError(t, err)
						primaryCost = probe - rem
						return walimplstest.NewTestMessageID(2), nil
					})
					require.NoError(t, err)
				})

				budget := primaryCost + 1

				// Primary rejects at budget-1 without mutating segment accounting.
				t.Run("primary_rejects_below_threshold", func(t *testing.T) {
					mgr := newRealBudgetShardManager(t, vchannel, segmentID)
					interceptor := &shardInterceptor{shardManager: mgr}
					interceptor.initOpTable()
					before := resource.Resource().SegmentStatsManager().GetStatsOfSegment(segmentID)
					_, err := interceptor.DoAppend(recordBudgetContext(t.Context(), budget-1), buildPrimary(), func(context.Context, message.MutableMessage) (message.MessageID, error) {
						t.Fatal("primary write below threshold must not reach append")
						return nil, nil
					})
					require.ErrorContains(t, err, "properties")
					require.True(t, status.AsStreamingError(err).IsUnrecoverable())
					require.Equal(t, before, resource.Resource().SegmentStatsManager().GetStatsOfSegment(segmentID))
				})

				// Primary admits at exact threshold budget, and secondary admits the
				// replicated copy at the exact same budget.
				var persisted message.ImmutableMessage
				t.Run("primary_admits_at_threshold", func(t *testing.T) {
					mgr := newRealBudgetShardManager(t, vchannel, segmentID)
					interceptor := &shardInterceptor{shardManager: mgr}
					interceptor.initOpTable()
					_, err := interceptor.DoAppend(recordBudgetContext(t.Context(), budget), buildPrimary(), func(_ context.Context, appended message.MutableMessage) (message.MessageID, error) {
						persisted = appended.IntoImmutableMessage(walimplstest.NewTestMessageID(2))
						return walimplstest.NewTestMessageID(2), nil
					})
					require.NoError(t, err)
					require.NotNil(t, persisted)
				})

				t.Run("secondary_admits_at_same_budget", func(t *testing.T) {
					mgr := newRealBudgetShardManager(t, vchannel, segmentID)
					interceptor := &shardInterceptor{shardManager: mgr}
					interceptor.initOpTable()
					replicated := message.MustNewReplicateMessage(clusterID, message.ImmutableMessageToMilvusMessage("test", persisted))
					replicated.WithTimeTick(20).WithLastConfirmed(walimplstest.NewTestMessageID(10)).WithWALTerm(2)
					appended := false
					_, err := interceptor.DoAppend(recordBudgetContext(t.Context(), budget), replicated, func(_ context.Context, final message.MutableMessage) (message.MessageID, error) {
						appended = true
						rem, err := interceptors.RecordPayloadBudget(final, budget)
						require.NoError(t, err)
						require.Positive(t, rem)
						return walimplstest.NewTestMessageID(20), nil
					})
					require.NoError(t, err)
					require.True(t, appended)
				})
			})
		}
	}
}
