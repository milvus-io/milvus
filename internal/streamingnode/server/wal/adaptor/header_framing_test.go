package adaptor

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/options"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestCatchupScannerRoundTripsOversizedHeaders(t *testing.T) {
	const limit = paramtable.MinWALRecordBudget
	ids := make([]int64, limit)
	partitions := make([]*message.PartitionSegmentAssignment, 4096)
	for i := range ids {
		ids[i] = int64(i + 1000)
	}
	for i := range partitions {
		partitions[i] = &message.PartitionSegmentAssignment{PartitionId: ids[i], Rows: 1, SegmentAssignment: &message.SegmentAssignment{SegmentId: ids[i] + 1}}
	}
	legacy := &message.InsertMessageHeader{CollectionId: 7, IdempotentResult: message.NewIdempotentInsertResult(make([]uint32, 2*limit), nil)}
	legacyInsert := message.NewInsertMessageBuilderV1().WithVChannel("v").WithHeader(legacy).WithBody(&msgpb.InsertRequest{NumRows: 1}).MustBuildMutable()
	legacyBody := legacyInsert.Payload()
	legacyProps := legacyInsert.IntoMessageProto().Properties
	delete(legacyProps, "_bf")
	var err error
	legacyProps["_h"], err = message.EncodeProto(legacy)
	require.NoError(t, err)
	insertHeader := &message.InsertMessageHeaderV2{CollectionId: 7, Partitions: partitions}
	upsertHeader := &message.UpsertMessageHeader{CollectionId: 7, Partitions: partitions}
	manual := &message.ManualFlushMessageHeader{SegmentIds: ids}
	alter := &message.AlterCollectionMessageHeader{FlushedSegmentIds: ids}
	truncate := &message.TruncateCollectionMessageHeader{SegmentIds: ids}
	barrier := &message.MVCCBarrierMessageHeader{Vchannels: make([]string, 4096)}
	for i := range barrier.Vchannels {
		barrier.Vchannels[i] = "channel_" + strconv.Itoa(i)
	}
	cases := []struct {
		msg       message.MutableMessage
		header    proto.Message
		decode    func(message.ImmutableMessage) proto.Message
		replicate bool
	}{
		{message.NewInsertMessageBuilderV2().WithHeader(insertHeader).WithBody(&message.InsertMessageBody{}).WithVChannel("v").MustBuildMutable(), insertHeader, func(m message.ImmutableMessage) proto.Message {
			return message.MustAsImmutableInsertMessageV2(m).Header()
		}, true},
		{message.NewUpsertMessageBuilderV2().WithHeader(upsertHeader).WithBody(&message.UpsertMessageBody{}).WithVChannel("v").MustBuildMutable(), upsertHeader, func(m message.ImmutableMessage) proto.Message {
			return message.MustAsImmutableUpsertMessageV2(m).Header()
		}, true},
		{message.NewMutableMessageBeforeAppend(legacyBody, legacyProps), legacy, func(m message.ImmutableMessage) proto.Message {
			return message.MustAsImmutableInsertMessageV1(m).Header()
		}, true},
		{message.NewManualFlushMessageBuilderV2().WithHeader(manual).WithBody(&message.ManualFlushMessageBody{}).WithVChannel("v").MustBuildMutable(), manual, func(m message.ImmutableMessage) proto.Message {
			return message.MustAsImmutableManualFlushMessageV2(m).Header()
		}, false},
		{message.NewTruncateCollectionMessageBuilderV2().WithHeader(truncate).WithBody(&message.TruncateCollectionMessageBody{}).WithVChannel("v").MustBuildMutable(), truncate, func(m message.ImmutableMessage) proto.Message {
			return message.MustAsImmutableTruncateCollectionMessageV2(m).Header()
		}, false},
		{message.NewAlterCollectionMessageBuilderV2().WithHeader(alter).WithBody(&message.AlterCollectionMessageBody{}).WithVChannel("v").MustBuildMutable(), alter, func(m message.ImmutableMessage) proto.Message {
			return message.MustAsImmutableAlterCollectionMessageV2(m).Header()
		}, false},
		{message.NewMVCCBarrierMessageBuilderV2().WithHeader(barrier).WithBody(&message.MVCCBarrierMessageBody{}).WithAllVChannel().MustBuildMutable(), barrier, func(m message.ImmutableMessage) proto.Message {
			return message.MustAsImmutableMVCCBarrierMessageV2(m).Header()
		}, false},
	}
	for _, tc := range cases {
		t.Run(tc.msg.MessageTypeWithVersion().String(), func(t *testing.T) {
			id := walimplstest.NewTestMessageID(1)
			m := tc.msg.WithTimeTick(123).WithLastConfirmedUseMessageID()
			inputs := []message.MutableMessage{m}
			if tc.replicate {
				replica := message.MustNewReplicateMessage("source", m.IntoImmutableMessage(id).IntoImmutableMessageProto())
				inputs = append(inputs, replica.WithTimeTick(124).WithLastConfirmedUseMessageID())
			}
			for _, input := range inputs {
				var physical []message.ImmutableMessage
				w := newFenceTestWAL(t, &chunkRetryTestWALImpls{newFirstTimeTickWALImpls(func(_ context.Context, c message.MutableMessage) (message.MessageID, error) {
					recordID := walimplstest.NewTestMessageID(int64(len(physical) + 1))
					wire := c.IntoMessageProto()
					require.LessOrEqual(t, len(wire.Payload), limit)
					require.True(t, message.IsChunkedPayload(c))
					physical = append(physical, message.NewImmutableMesasge(recordID, wire.Payload, wire.Properties))
					return recordID, nil
				})})
				params := paramtable.Get()
				require.NoError(t, params.Save(params.PulsarCfg.MaxMessageSize.Key, "262144"))
				require.NoError(t, params.Save(params.PulsarCfg.MessageReserveSize.Key, strconv.Itoa(262144-limit)))
				t.Cleanup(func() {
					params.Reset(params.PulsarCfg.MaxMessageSize.Key)
					params.Reset(params.PulsarCfg.MessageReserveSize.Key)
				})
				first, err := w.appendWithOptionalChunking(utility.WithWALCipherPlaintext(t.Context()), input)
				require.NoError(t, err)
				require.Greater(t, len(physical), 1)
				got := runTraceTestCatchupScanner(t, physical...)
				require.Len(t, got, 1)
				require.True(t, first.EQ(got[0].MessageID()))
				require.True(t, proto.Equal(tc.header, tc.decode(got[0])))
				require.Equal(t, input.Payload(), got[0].Payload())
				require.Equal(t, input.ReplicateHeader() != nil, got[0].ReplicateHeader() != nil)
			}
		})
	}
}

func TestCatchupScannerStopsOnCorruptedFrame(t *testing.T) {
	resource.InitForTest(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	s := &catchupScanner{switchableScannerImpl: switchableScannerImpl{innerWAL: newFirstTimeTickWALImpls(nil), logger: mlog.With()}, deliverPolicy: options.DeliverPolicyAll()}
	upstream := make(chan message.ImmutableMessage, 1)
	upstream <- message.NewImmutableMesasge(walimplstest.NewTestMessageID(1), nil, map[string]string{"_bf": "1"})
	scanner := &traceTestScanner{ch: upstream}
	patch := mockey.Mock((*catchupScanner).createReaderWithBackoff).Return(scanner, nil).Build()
	defer patch.UnPatch()
	_, err := s.Do(ctx)
	require.ErrorIs(t, err, message.ErrCorruptedFrame)
	require.Equal(t, 1, patch.Times())
}
