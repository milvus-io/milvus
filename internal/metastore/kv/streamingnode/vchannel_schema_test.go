package streamingnode

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type schemaPrefixKV struct {
	kv.MetaKv
	keys, values []string
	err          error
	prefixes     []string
}

func (s *schemaPrefixKV) LoadWithPrefix(_ context.Context, prefix string) ([]string, []string, error) {
	s.prefixes = append(s.prefixes, prefix)
	return s.keys, s.values, s.err
}

func TestGetVChannelWithSchemas(t *testing.T) {
	key := buildVChannelKey("p", "v1")
	base := "/root/" + key
	read := func(keys, values []string, loadErr error) (*streamingpb.VChannelMeta, error) {
		t.Helper()
		store := &schemaPrefixKV{keys: keys, values: values, err: loadErr}
		reader := NewCataLog(store).(*catalog)
		got, err := reader.GetVChannelWithSchemas(t.Context(), "p", "v1")
		require.Equal(t, []string{key}, store.prefixes)
		return got, err
	}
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
	got, err := read(
		[]string{base, base + "/schema/20", base + "/schema/3", base + "/schema/30", base + "0", base + "0/schema/5"},
		[]string{meta, schema(20, 1), schema(3, 0), schema(30, 2), "bad", "bad"}, nil,
	)
	require.NoError(t, err)
	require.EqualValues(t, 101, got.GetCollectionInfo().GetCollectionId())
	history := got.GetCollectionInfo().GetSchemas()
	require.Len(t, history, 2)
	require.EqualValues(t, 0, history[0].GetSchema().GetVersion())
	require.EqualValues(t, 1, history[1].GetSchema().GetVersion())

	got, err = read(
		[]string{base + "/schema/3", base + "0"}, []string{schema(3, 0), "bad"}, nil,
	)
	require.NoError(t, err)
	require.Nil(t, got, "an orphan schema cannot publish a VChannel")

	_, err = read([]string{base}, []string{meta}, nil)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	invalid := encode(&streamingpb.VChannelMeta{Vchannel: "v1", CheckpointTimeTick: 20})
	_, err = read(
		[]string{base, base + "/schema/3"}, []string{invalid, schema(3, 0)}, nil,
	)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	failure := merr.WrapErrServiceUnavailableMsg("catalog unavailable")
	_, err = read(nil, nil, failure)
	require.ErrorIs(t, err, failure)
}
