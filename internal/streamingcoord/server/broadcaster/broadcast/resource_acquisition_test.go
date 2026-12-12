package broadcast

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	kvstreaming "github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestAcquireRequiresRecoveredBroadcaster(t *testing.T) {
	ResetBroadcaster()
	defer ResetBroadcaster()
	_, err := AcquireResourceKeys(t.Context())
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	closePatch := mockey.Mock((*mock_broadcaster.MockBroadcaster).Close).Return().Build()
	t.Cleanup(func() { closePatch.UnPatch() })
	Register(mock_broadcaster.NewMockBroadcaster(t))
	_, err = AcquireResourceKeys(t.Context())
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	ResetBroadcaster()
	paramtable.Init()
	catalog := kvstreaming.NewCataLog(nil)
	patch := mockey.Mock(mockey.GetMethod(catalog, "ListBroadcastTask")).Return(nil, nil).Build()
	defer patch.UnPatch()
	resource.InitForTest(resource.OptStreamingCatalog(catalog))
	bm, err := broadcaster.RecoverBroadcaster(t.Context())
	require.NoError(t, err)

	Register(bm)
	release, err := AcquireResourceKeys(t.Context(), message.NewExclusiveCollectionNameResourceKey("db", "c1"))
	require.NoError(t, err)
	require.NotNil(t, release)
	release.Release()
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = AcquireResourceKeys(canceled)
	require.ErrorIs(t, err, context.Canceled)
}
