package proxy

import (
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestCollectionPinResolvesIdentityBeforeForwarding(t *testing.T) {
	cache, coord := NewMockCache(t), mocks.NewMockMixCoordClient(t)
	node := &Proxy{metaCache: cache, mixCoord: coord}
	pin := func(name string) (*querypb.CollectionPinResponse, error) {
		return node.CollectionPin(t.Context(), "shop", name, querypb.CollectionPinRequest_Pin, 1500)
	}

	node.UpdateStateCode(commonpb.StateCode_Abnormal)
	_, err := pin("items")
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	_, err = pin("")
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	cache.EXPECT().GetCollectionID(t.Context(), "shop", "items").Return(0, merr.ErrCollectionNotFound).Once()
	_, err = pin("items")
	require.ErrorIs(t, err, merr.ErrCollectionNotFound)

	cache.EXPECT().GetCollectionID(t.Context(), "shop", "items").Return(42, nil).Once()
	want := &querypb.CollectionPinResponse{Status: merr.Success(), State: "warming"}
	coord.EXPECT().CollectionPin(t.Context(), mock.MatchedBy(func(req *querypb.CollectionPinRequest) bool {
		return req.GetCollectionID() == 42 && req.GetAction() == querypb.CollectionPinRequest_Pin && req.GetDurationMs() == 1500
	})).Return(want, nil).Once()
	got, err := pin("items")
	require.NoError(t, err)
	require.Same(t, want, got)
}
