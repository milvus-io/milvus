package streamingnode

import (
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/kv/mocks"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestGetVChannelWithSchemas(t *testing.T) {
	kv := mocks.NewMetaKv(t)
	reader := NewCataLog(kv).(*catalog)
	key := buildVChannelKey("p", "v1")
	base := "/root/" + key
	encode := func(msg proto.Message) string {
		data, err := proto.Marshal(msg)
		require.NoError(t, err)
		return string(data)
	}
	meta := encode(&streamingpb.VChannelMeta{
		Vchannel: "v1", CheckpointTimeTick: 20,
		CollectionInfo: &streamingpb.CollectionInfoOfVChannel{CollectionId: 101},
	})
	schema := func(ts uint64, version int32) string {
		return encode(&streamingpb.CollectionSchemaOfVChannel{
			CheckpointTimeTick: ts, Schema: &schemapb.CollectionSchema{Version: version},
		})
	}
	// Include a partially published schema and malformed neighbors sharing
	// the physical prefix. Only this VChannel's published history is visible.
	kv.EXPECT().LoadWithPrefix(mock.Anything, key).Return(
		[]string{base, base + "/schema/20", base + "/schema/3", base + "/schema/30", base + "0", base + "0/schema/5"},
		[]string{meta, schema(20, 1), schema(3, 0), schema(30, 2), "bad", "bad"}, nil,
	).Once()
	got, err := reader.GetVChannelWithSchemas(t.Context(), "p", "v1")
	require.NoError(t, err)
	require.EqualValues(t, 101, got.GetCollectionInfo().GetCollectionId())
	history := got.GetCollectionInfo().GetSchemas()
	require.Len(t, history, 2)
	require.EqualValues(t, 0, history[0].GetSchema().GetVersion())
	require.EqualValues(t, 1, history[1].GetSchema().GetVersion())

	kv.EXPECT().LoadWithPrefix(mock.Anything, key).Return(
		[]string{base + "/schema/3", base + "0"}, []string{schema(3, 0), "bad"}, nil,
	).Once()
	got, err = reader.GetVChannelWithSchemas(t.Context(), "p", "v1")
	require.NoError(t, err)
	require.Nil(t, got, "an orphan schema cannot publish a VChannel")

	kv.EXPECT().LoadWithPrefix(mock.Anything, key).Return([]string{base}, []string{meta}, nil).Once()
	_, err = reader.GetVChannelWithSchemas(t.Context(), "p", "v1")
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	invalid := encode(&streamingpb.VChannelMeta{Vchannel: "v1", CheckpointTimeTick: 20})
	kv.EXPECT().LoadWithPrefix(mock.Anything, key).Return(
		[]string{base, base + "/schema/3"}, []string{invalid, schema(3, 0)}, nil,
	).Once()
	_, err = reader.GetVChannelWithSchemas(t.Context(), "p", "v1")
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	failure := merr.WrapErrServiceUnavailableMsg("catalog unavailable")
	kv.EXPECT().LoadWithPrefix(mock.Anything, key).Return(nil, nil, failure).Once()
	_, err = reader.GetVChannelWithSchemas(t.Context(), "p", "v1")
	require.ErrorIs(t, err, failure)
}
