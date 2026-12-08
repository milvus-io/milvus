package producer

import (
	"context"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/client/handler/mock_producer"
	"github.com/milvus-io/milvus/internal/streamingnode/client/handler"
	handlerproducer "github.com/milvus-io/milvus/internal/streamingnode/client/handler/producer"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestRowWriteDecodeFailureStopsResumableProducer(t *testing.T) {
	raw := message.NewUpsertMessageBuilderV2().WithVChannel("test-v").WithHeader(&message.UpsertMessageHeader{}).WithBody(&message.UpsertMessageBody{Rows: &message.InsertRows{
		PrimaryKeys:       &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{11}}}},
		RequestRowMapping: &messagespb.RequestRowMapping{RowOffsets: []uint32{0, 1}},
	}}).MustBuildMutable()
	_, mappingErr := message.BuildInsertOrUpsertResult(t.Context(), raw)
	require.Error(t, mappingErr)
	for _, cause := range []error{mappingErr, merr.ErrIoPermissionDenied, message.ErrMalformedBody} {
		t.Run(cause.Error(), func(t *testing.T) {
			classified := status.RowWriteDecodeError(t.Context(), cause)
			wire := status.NewGRPCStatusFromStreamingError(status.AsStreamingError(classified)).Err()
			received := status.ConvertStreamingError("Produce", wire)
			p := mock_producer.NewMockProducer(t)
			p.EXPECT().Available().Return(make(chan struct{})).Maybe()
			p.EXPECT().IsAvailable().Return(true).Maybe()
			p.EXPECT().Close().Return().Maybe()
			p.EXPECT().Append(mock.Anything, mock.Anything).Return(nil, received).Once()
			rp := NewResumableProducer(func(context.Context, *handler.ProducerOptions) (handlerproducer.Producer, error) { return p, nil }, &ProducerOptions{PChannel: "test"})
			defer rp.Close()
			_, err := rp.produceInternal(t.Context(), raw)
			require.True(t, status.AsStreamingError(err).IsUnrecoverable())
		})
	}
}
