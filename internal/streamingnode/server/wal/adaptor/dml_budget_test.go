package adaptor

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	upsertfixture "github.com/milvus-io/milvus/pkg/v3/streaming/util/message/testutils"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestDMLRecordBudgetStableAcrossConfigRefresh(t *testing.T) {
	persisted := 0
	w, _ := newBudgetDDLWAL(t, 1, 2*paramtable.MinWALRecordBudget, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		persisted++
		return finishFenceTestAppend(ctx, 2), nil
	})
	gate := &paramtable.Get().FunctionCfg.EnableWriteBeforeMaterialization
	previous := gate.SwapTempValue("false")
	t.Cleanup(func() { gate.SwapTempValue(previous) })
	build := func() message.MutableMessage {
		version := int32(1)
		primary := &schemapb.FieldData{
			FieldId: 100, Type: schemapb.DataType_Int64,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{7}}},
			}},
		}
		rows := upsertfixture.Body(&msgpb.InsertRequest{Version: msgpb.InsertDataVersion_ColumnBased, CollectionID: 10, PartitionID: 20, NumRows: 1, RowIDs: []int64{7}, FieldsData: []*schemapb.FieldData{primary}}, nil).Rows
		msg := message.NewInsertMessageBuilderV2().WithVChannel("v").WithHeader(&message.InsertMessageHeaderV2{CollectionId: 10, SchemaVersion: &version, Partitions: []*message.PartitionSegmentAssignment{{PartitionId: 20, Rows: 1}}}).WithBody(&message.InsertMessageBody{Rows: rows}).MustBuildMutable().WithTimeTick(500).WithLastConfirmed(walimplstest.NewTestMessageID(1))
		msg.Properties().ToRawMap()["padding"] = strings.Repeat("p", 2500)
		return msg
	}
	refresh := budgetTestInterceptor(func(ctx context.Context, msg message.MutableMessage, append interceptors.Append) (message.MessageID, error) {
		require.Equal(t, budgetSegmentIDs(1)[0], message.MustAsMutableInsertMessageV2(msg).Header().Partitions[0].SegmentAssignment.SegmentId)
		require.NoError(t, paramtable.Get().Save(paramtable.Get().PulsarCfg.MessageReserveSize.Key, strconv.Itoa(262144-paramtable.MinWALRecordBudget)))
		w.chunkPayloadSizeAt.Store(0)
		err := interceptors.CheckProperties(msg, w.chunkPayloadSize())
		require.Error(t, err, "the refreshed budget would reject after accounting")
		return append(ctx, msg)
	})
	w.interceptorBuildResult.Interceptor = interceptors.NewChainedInterceptor(w.interceptorBuildResult.Interceptor, refresh)
	_, err := w.Append(t.Context(), build())
	require.NoError(t, err)
	require.Equal(t, 1, persisted)
	before := resource.Resource().SegmentStatsManager().GetStatsOfSegment(budgetSegmentIDs(1)[0])
	_, err = w.Append(t.Context(), build())
	require.ErrorContains(t, err, "properties")
	require.Equal(t, 1, persisted)
	after := resource.Resource().SegmentStatsManager().GetStatsOfSegment(budgetSegmentIDs(1)[0])
	require.Equal(t, before, after, "a rejected next attempt must leave accounting unchanged")
}
