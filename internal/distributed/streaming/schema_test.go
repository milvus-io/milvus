package streaming

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/client/mock_handler"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
)

func TestWALSchemaClientUsesHandlerDiscovery(t *testing.T) {
	mockey.PatchConvey("schema API shares the WAL handler client", t, func() {
		handler := &mock_handler.MockHandlerClient{}
		c := newSchemaClient(handler, 0)
		defer c.close()
		w := &walAccesserImpl{handlerClient: handler, schemaClient: c}
		var callErr error
		mockey.Mock((*mock_handler.MockHandlerClient).GetCollectionSchema).To(func(_ *mock_handler.MockHandlerClient, _ context.Context, actual *streamingpb.StreamingNodeGetCollectionSchemaRequest) (*streamingpb.StreamingNodeGetCollectionSchemaResponse, error) {
			require.Equal(t, "p_1v0", actual.Vchannel)
			require.Nil(t, actual.Pchannel, "assignment belongs to the handler client")
			if callErr != nil {
				return nil, callErr
			}
			var version int32
			switch selector := actual.Selector.(type) {
			case *streamingpb.StreamingNodeGetCollectionSchemaRequest_CurrentWrite:
				require.True(t, selector.CurrentWrite)
				version = 5
			case *streamingpb.StreamingNodeGetCollectionSchemaRequest_SchemaVersion:
				version = selector.SchemaVersion
			default:
				t.Fatal("missing schema selector")
			}
			return &streamingpb.StreamingNodeGetCollectionSchemaResponse{Schema: &schemapb.CollectionSchema{Version: version}}, nil
		}).Build()
		response, err := w.SchemaClient().GetCurrentWriteSchema(context.Background(), GetCurrentWriteSchemaRequest{VChannel: "p_1v0"})
		require.NoError(t, err)
		require.EqualValues(t, 5, response.Version)
		for _, version := range []int32{0, 3} {
			response, err = w.SchemaClient().GetSchemaVersion(context.Background(), GetSchemaVersionRequest{VChannel: "p_1v0", Version: version})
			require.NoError(t, err)
			require.Equal(t, version, response.Version)
		}
		response, err = w.SchemaClient().GetCurrentWriteSchema(t.Context(), GetCurrentWriteSchemaRequest{VChannel: "p_1v0"})
		require.NoError(t, err)
		require.EqualValues(t, 5, response.Version)
		response, err = w.SchemaClient().GetSchemaVersion(t.Context(), GetSchemaVersionRequest{VChannel: "p_1v0", Version: 0})
		require.NoError(t, err)
		require.Zero(t, response.Version)
		callErr = status.NewUnrecoverableError("schema retired")
		response, err = w.SchemaClient().GetSchemaVersion(context.Background(), GetSchemaVersionRequest{VChannel: "p_1v0", Version: 0})
		require.Nil(t, response)
		require.ErrorIs(t, err, callErr)
	})
}

func TestWALSchemaClientGetCurrentWriteStateCachesSchemaAndRefreshesStaleVersion(t *testing.T) {
	mockey.PatchConvey("GetCurrentWriteState returns live split state and updates cached write schema", t, func() {
		handler := &mock_handler.MockHandlerClient{}
		c := newSchemaClient(handler, 0)
		defer c.close()
		w := &walAccesserImpl{handlerClient: handler, schemaClient: c}

		currentVer := int32(1)
		mockey.Mock((*mock_handler.MockHandlerClient).GetCollectionSchema).To(func(_ *mock_handler.MockHandlerClient, _ context.Context, actual *streamingpb.StreamingNodeGetCollectionSchemaRequest) (*streamingpb.StreamingNodeGetCollectionSchemaResponse, error) {
			require.True(t, actual.GetCurrentWrite())
			return &streamingpb.StreamingNodeGetCollectionSchemaResponse{
				Schema:        &schemapb.CollectionSchema{Name: "c", Version: currentVer},
				VchannelState: streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING,
				Split: &streamingpb.VChannelSplitState{
					SplitTaskId:          77,
					SourceVchannel:       actual.GetVchannel(),
					TargetVchannels:      []string{"p1_1v2", "p2_1v3"},
					ShardModulus:         2,
					FirstTargetResidues:  []uint32{0},
					SecondTargetResidues: []uint32{1},
				},
			}, nil
		}).Build()

		// Prime cached write version at 1.
		s1, err := w.SchemaClient().GetCurrentWriteSchema(t.Context(), GetCurrentWriteSchemaRequest{VChannel: "p_1v0"})
		require.NoError(t, err)
		require.EqualValues(t, 1, s1.Version)

		// Bump live SN write schema version to 2; GetCurrentWriteState returns live split state and invalidates stale v1 write pointer.
		currentVer = 2
		ws, err := w.SchemaClient().GetCurrentWriteState(t.Context(), "p_1v0")
		require.NoError(t, err)
		require.EqualValues(t, 2, ws.Schema.Version)
		require.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING, ws.VChannelState)
		require.EqualValues(t, 2, ws.Split.GetShardModulus())
		require.Equal(t, []uint32{0}, ws.Split.GetFirstTargetResidues())
		require.Equal(t, []uint32{1}, ws.Split.GetSecondTargetResidues())

		// Error cases: invalid vchannel, canceled ctx, closed client.
		_, err = w.SchemaClient().GetCurrentWriteState(t.Context(), "invalid")
		require.Error(t, err)
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		_, err = w.SchemaClient().GetCurrentWriteState(canceled, "p_1v0")
		require.ErrorIs(t, err, context.Canceled)
		c.close()
		_, err = w.SchemaClient().GetCurrentWriteState(t.Context(), "p_1v0")
		require.ErrorIs(t, err, ErrWALAccesserClosed)
	})
}
